# Agent Rules & Enforcement Table (`fraktor-ng-rs`)

このファイルは、TAKT 配下・TAKT 外を問わず本リポジトリで作業する全エージェント向けの単一入口である。
移植規約の詳細正本は `.takt/facets/knowledge/fraktor-porting-rules.md`、Rust 構造規約の要約は `.takt/workflows/rules/fraktor-coding-rules.md`、チェッカー定義の正本は `tools/syn-check/README.md` にある。

## PR 前チェック（ローカル＝CI 同一コマンド）

- 非 Rust 変更（台帳・文書・スクリプト）: `bash scripts/check_fast_gates.sh` で差分に関わるゲートを実行する。全件を実行するときは `--all` を付ける。
- Rust 変更を含む PR 全体: `bash scripts/check_pr.sh`（既定並列数 `FRAKTOR_JOBS=2`）
- 環境前提（未準備時はスクリプト冒頭が自動検知して案内する）: `uv`、`npm ci`（`node_modules/`）、`pekko/`（未配置なら `tools/pekko-source/prepare_pekko_source.sh` が自動取得）、`rustup target add thumbv7em-none-eabihf`

## ルールと強制手段の対応表

| ルール | 強制手段（実在するローカル＝CI コマンド） | レベル | 例外ルール |
|---|---|---|---|
| PR 前に軽量ゲート（Python テスト・台帳・差異表・ライセンス・src hygiene・`check:aislop`）を通す | ローカルは `bash scripts/check_fast_gates.sh` で差分に応じて実行する。CI は `--skip-aislop` と独立した `npm run check:aislop` ステップで全件を実行する | Level 1 / 2 | 例外なし |
| Rust 構造規約（`type-per-file`, `mod-file`, `module-wiring`, `use-placement`, `tests-location`, `port-adaptor-boundary`, `cfg-std-forbid`, `ambiguous-suffix`, `rustdoc`）を守る | `tools/syn-check`（`scripts/check_pr.sh` / CI `syn checker`） | Level 2 | 抑制は無い。`syn-check:` のコメントはそれ自体が違反で、何も抑制しない（#1044）。規則に当たったら構造で直す。module-wiring の組み込みの例外は、crate 分割後も `fraktor_actor::kernel::…` などの公開パスを保つための再公開に限る。出所ごとの一覧が、再公開してよい crate を持つ（#931 の S10-3、#950）。`fraktor-actor-port` の7ファイルのトップレベル17件（#931 の S1、#940 の11件と S4、#943 の5件と S6b、#942 の1件）は `fraktor-actor-kernel` が再公開する（kernel を分ける PR までは `fraktor-actor` も）。`fraktor-actor` は、`fraktor-actor-kernel` から `src/lib.rs` の `pub use fraktor_actor_kernel::kernel;` と、`src/adaptor.rs` のトップレベルの `TerminationWaitError`（`kernel::actor_system`）と ask の9件（`kernel::pattern` の7件、`kernel::actor` の2件）を再公開する（依存は `{ path = "../fraktor-actor-kernel" }` の1つで、`std` が `fraktor-actor-kernel/blocking-api` を有効にする。元帥の項目1985 の回答 `e38154` と項目2000 の回答 `e38169` で承認）。ほかに、`fraktor-actor` が `fraktor-actor-adaptor-std` から `src/adaptor.rs` のトップレベルで再公開する10件（#931 の S6b、#946。依存は optional で、`std` の feature が有効にする。元帥の項目1946 の回答 `e37173` で承認）が対象。S4 の5件はオーナーが項目1894 の回答 `e36563` で、S6b の `src/kernel/scheduler.rs` の `TickOutcome` の1件は元帥の項目1910 の回答 `e36713` で承認した。S6c（#1010）で、2つの crate を責務ごとのまとまりに分けた。型が2つ以上のまとまりの型は、出所が `fraktor_actor_port::<まとまり>::<型>` のように3つの区切りになり、27件の数は変わらない（オーナーの裁定、元帥の項目1953 の回答 `e37245`）。S7（#947）で、`src/adaptor.rs` の `pub use crate::kernel::actor_system::TerminationWaitError;` の1件を、kernel からの再公開として足した（オーナーの承認、元帥の項目1955 の回答 `e37300`。パスの全体の完全一致だけ。kernel を分ける PR で消す）。一覧と条件は `tools/syn-check/src/rules/module_wiring/port_reexport.rs` と `tools/syn-check/notes/module-wiring.md`。一覧や再公開してよい crate を広げるには人間の承認が要る |
| `crates/*/src` 非テスト本番コードに `let _ =`・レビュー進行語句（英語/日本語 `項目N`・`再レビュー`）・素の `#[allow(dead_code)]` / `#[allow(unused_imports)]` を書かず、`#[cfg_attr(..., allow(dead_code\|unused_imports))]` を増やさない。kernel（`src/kernel.rs` と `src/kernel/**` の非テスト）は doc のリンクを含めて `crate::adaptor` / `fraktor_actor::adaptor` を名指ししない（#931 の S2、#941。S10 で crate の境が守るまでのつなぎ） | `uv run python3 scripts/check_src_hygiene.py`（`scripts/check_fast_gates.sh` / CI）＋一時的な未使用には `#[expect(..., reason = "...")]` を使い `cargo clippy -- -D warnings` で自動検出 | Level 2 | `cfg_attr` 既存分のみ `scripts/src-hygiene-allow-baseline.json` で上限固定（新規増加禁止）。素の `#[allow]`・レビュー語句・`let _ =` は例外なし |
| `kernel`（非テスト）は `std`・`#[cfg(feature = "std")]`・`use alloc::sync::{Arc, Weak}` を直接使わず、`crate::kernel::sync::{Arc, Weak}` と `no_std` / `thumbv7em` 互換を保つ（trait object 化は `Arc::from(Box::new(v) as Box<dyn ...>)`） | `tools/syn-check` `cfg-std-forbid`（AST 検査、`kernel/sync.rs` のみ除外）＋ `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`（`thumbv6m` は `#243` で導入予定） | Level 2 | 無し（`syn-check:` の抑制コメントは違反になる。#1044） |
| 関数長・ファイル長・引数数・AI slop（meta-comment・`print()` 残置など）を上限内に収める | `npm run check:aislop`（`scripts/check_fast_gates.sh` / CI `check:aislop`） | Level 2 | `scripts/aislop-accepted.json` への登録は人間判断・理由必須 |
| `ledger/nodes.yaml` と `docs/pekko-differences.md` の整合・`一時的` 行の状態（`open` / `closed...`）と重複禁止・`tests_not_counted` 理由の `#N`/`docs/` 参照・1 対 1 報告を保つ | `ledger/tools/pekko_baseline.py`・`relocate_nodes.py`・`report_ledger_1to1.py`・`scripts/check_pekko_differences.py`（`scripts/check_fast_gates.sh` / CI） | Level 2 | 例外なし（差異解消 PR では `docs/pekko-differences.md` の状態も `closed（#PR）` へ同時更新する） |
| ライセンスヘッダ（SPDX）と起源マニフェストを保つ | `uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv`（`scripts/check_fast_gates.sh` / CI） | Level 2 | `docs/design/issue-206-known-exceptions.md`（人間承認必須） |
| アクターのセル所有個体状態は全ライフサイクル遷移（初期化・失敗・再起動・終了）で一括リセットする | `CellLocalState::reset_incarnation`（`crates/fraktor-actor-kernel/src/kernel/executor/actor_cell.rs`）を全遷移境界から呼ぶ（Level 1）＋ライフサイクル回帰テスト（Level 3） | Level 1 / 3 | 例外なし（個別遷移へ場当たり的にリセットを散らさない） |
| `Arc` 循環参照を作らない・ロック保持中に外部オブジェクトを `drop`／コールバック実行しない | 閉区間ロック `LockCell::with` の維持（Level 1）＋クロージャ／登録表に `Arc` を渡す PR では `Weak::upgrade().is_none()` リーク検証と `Drop` 再入テストを必須化（参考: `scheduler_trait_test.rs`・`atomic_cancellable_test.rs`） | Level 1（既存維持）/ Level 3・4 | 設計判断として不可避な共有辺は設計文書に明記 |
| Pekko v2.0.0 意味論優先・テスト先行（RED 確認）・リッチドメインモデル・ドメインプリミティブ・公開 API 差分確認 | レビュー判定（判断を伴う設計規約）＋ `scripts/pub_api_diff.py` による公開 API 差分可視化 | Level 4 | 詳細は `.takt/facets/knowledge/fraktor-porting-rules.md`・`.takt/workflows/rules/fraktor-coding-rules.md` |

## ルール表の運用

1. アーキテクチャや型によって物理的に起こせなくなったルールは、この表から削除する。
2. 表に載っているのに強制手段が無いルールで再発が起きた場合は、修正と同一 PR で Level 1〜3 の強制手段へ引き上げる。
3. 例外を置く場合は、該当行に理由・期限（または追跡 issue）・人間承認を明記する。
