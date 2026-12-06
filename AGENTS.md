# Agent Rules & Enforcement Table (`fraktor-rs`)

このファイルは、TAKT 配下・TAKT 外を問わず本リポジトリで作業する全エージェント向けの単一入口である。
移植規約の詳細正本は `.takt/facets/knowledge/fraktor-porting-rules.md`、Rust 構造規約の要約は `.takt/workflows/rules/fraktor-coding-rules.md`、チェッカー定義の正本は `tools/syn-check/README.md` にある。

## PR 前チェック（ローカル＝CI 同一コマンド）

- 非 Rust 変更（台帳・文書・スクリプト）: `bash scripts/check_fast_gates.sh` で差分に関わるゲートを実行する。全件を実行するときは `--all` を付ける。
- Rust 変更を含む PR 全体: `bash scripts/check_pr.sh`（既定並列数 `FRAKTOR_JOBS=2`）。既定では変えた crate とそれに依存する crate だけを検査し、workspace 全体は `--all` か PR の CI で確かめる。マシン全体で同時に進むのは `~/.config/heavy-queue/slots` の数（無ければ 3）本までで、残りは順番を待って位置を表示する。この数を書き換えると、並んでいる札にもすぐ効く。`FRAKTOR_CHECK_PR_SLOTS` は、その数より少なく頼むときだけ効く。列はマシンの `heavy-queue`（`scripts/check_pr_queue.py` の写し）と共有し、`heavy-queue run --exclusive` の計測が走る間は待つ。実行中と順番待ちの一覧は `python3 scripts/check_pr_queue.py status`
- 環境前提（未準備時はスクリプト冒頭が自動検知して案内する）: `uv`、`npm ci`（`node_modules/`）、`pekko/`（未配置なら `tools/pekko-source/prepare_pekko_source.sh` が自動取得）、`rustup target add thumbv7em-none-eabihf`

## ルールと強制手段の対応表

| ルール | 強制手段（実在するローカル＝CI コマンド） | レベル | 例外ルール |
|---|---|---|---|
| PR 前に軽量ゲート（Python テスト・台帳・差異表・ライセンス・src hygiene・`check:aislop`）を通す | ローカルは `bash scripts/check_fast_gates.sh` で差分に応じて実行する。CI は `--skip-aislop` と独立した `npm run check:aislop` ステップで全件を実行する | Level 1 / 2 | 例外なし |
| Rust 構造規約（`type-per-file`, `mod-file`, `module-wiring`, `use-placement`, `tests-location`, `port-adaptor-boundary`, `cfg-std-forbid`, `ambiguous-suffix`, `rustdoc`）を守る | `tools/syn-check`（`scripts/check_pr.sh` / CI `syn checker`） | Level 2 | 抑制は無い。`syn-check:` のコメントはそれ自体が違反で、何も抑制しない（#1044）。規則に当たったら構造で直す。module-wiring が許す再エクスポートは、末端モジュールの直属の親が子を `mod x; pub use x::X;` で配線する形だけ（型のパスが `y::x::X` でなく `y::X` になる）。親子関係の無い再エクスポートは、別の crate からのものも、便利さを理由にしても、例外なしで禁止（#1045 で許す一覧と prelude の例外を外した）。crate の中のコードと試験と `tools` の検証用の crate は、型を定義の元の crate のパスで名指しする。利用者向けの再エクスポートはオーナーが後で定義する |
| `crates/*/src` 非テスト本番コードに `let _ =`・レビュー進行語句（英語/日本語 `項目N`・`再レビュー`）・素の `#[allow(dead_code)]` / `#[allow(unused_imports)]` を書かず、`#[cfg_attr(..., allow(dead_code\|unused_imports))]` を増やさない。kernel（`src/kernel.rs` と `src/kernel/**` の非テスト）は doc のリンクを含めて `crate::adaptor` / `fraktor_actor::adaptor` を名指ししない（#931 の S2、#941。S10 で crate の境が守るまでのつなぎ） | `uv run python3 scripts/check_src_hygiene.py`（`scripts/check_fast_gates.sh` / CI）＋一時的な未使用には `#[expect(..., reason = "...")]` を使い `cargo clippy -- -D warnings` で自動検出 | Level 2 | `cfg_attr` 既存分のみ `scripts/src-hygiene-allow-baseline.json` で上限固定（新規増加禁止）。素の `#[allow]`・レビュー語句・`let _ =` は例外なし |
| `kernel`（非テスト）は `std`・`#[cfg(feature = "std")]`・`use alloc::sync::{Arc, Weak}` を直接使わず、`crate::kernel::sync::{Arc, Weak}` と `no_std` / `thumbv7em` 互換を保つ（trait object 化は `Arc::from(Box::new(v) as Box<dyn ...>)`） | `tools/syn-check` `cfg-std-forbid`（AST 検査、`kernel/sync.rs` のみ除外）＋ `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`（`thumbv6m` は `#243` で導入予定） | Level 2 | 無し（`syn-check:` の抑制コメントは違反になる。#1044） |
| 関数長・ファイル長・引数数・AI slop（meta-comment・`print()` 残置など）を上限内に収める | `npm run check:aislop`（`scripts/check_fast_gates.sh` / CI `check:aislop`） | Level 2 | `scripts/aislop-accepted.json` への登録は人間判断・理由必須 |
| `ledger/nodes.yaml` と `docs/pekko-differences.md` の整合・`一時的` 行の状態（`open` / `closed...`）と重複禁止・`tests_not_counted` 理由の `#N`/`docs/` 参照・1 対 1 報告を保つ | `ledger/tools/pekko_baseline.py`・`relocate_nodes.py`・`report_ledger_1to1.py`・`scripts/check_pekko_differences.py`（`scripts/check_fast_gates.sh` / CI） | Level 2 | 例外なし（差異解消 PR では `docs/pekko-differences.md` の状態も `closed（#PR）` へ同時更新する） |
| `.github/workflows` は、`pull_request` の `edited` で起動するなら全ジョブの `if:` で `github.event.changes.base` を見る、ボットが起こすイベント（`issue_comment`・`pull_request_review`・`pull_request_review_comment`）で起動するなら workflow の concurrency の group に PR の番号を入れる、Windows のランナーの複数行の `run` は `shell: bash` にする（#697・#1154・#1249・#1034） | `scripts/check_workflows.py`（`scripts/check_fast_gates.sh` / CI） | Level 2 | 例外なし |
| ライセンスヘッダ（SPDX）と起源マニフェストを保つ | `uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` と、変えた `.rs` の原典の帰属を base と比べる `uv run --with pyyaml python3 tools/license-headers/check_changed_origins.py`（`scripts/check_fast_gates.sh` / CI） | Level 2 | `docs/design/issue-206-known-exceptions.md`（人間承認必須）。帰属の検査には例外の仕組みが無く、表示を替える正当な理由があれば中将経由で元帥に上げる |
| アクターのセル所有個体状態は全ライフサイクル遷移（初期化・失敗・再起動・終了）で一括リセットする | `CellLocalState::reset_incarnation`（`crates/fraktor-actor-kernel/src/kernel/executor/actor_cell.rs`）を全遷移境界から呼ぶ（Level 1）＋ライフサイクル回帰テスト（Level 3） | Level 1 / 3 | 例外なし（個別遷移へ場当たり的にリセットを散らさない） |
| `Arc` 循環参照を作らない・ロック保持中に外部オブジェクトを `drop`／コールバック実行しない | 閉区間ロック `LockCell::with` の維持（Level 1）＋クロージャ／登録表に `Arc` を渡す PR では `Weak::upgrade().is_none()` リーク検証と `Drop` 再入テストを必須化（参考: `scheduler_trait_test.rs`・`atomic_cancellable_test.rs`）＋ガードを持ったままの `wake`・閉包・型引数の `Clone`／`PartialEq` などの呼び出しは `tools/syn-check` `lock-callback`（#1266。#1287 から既定で有効で、`scripts/check_pr.sh` と CI の `syn checker` が違反で落とす。代入で置き換えて落とす古い値と、`with` の区間の中で呼ぶ引数の閉包も見る。`LockCell::with` の閉包に値で持ち込んで中で落とす形は #1424。`tools/syn-check/notes/lock-callback.md`） | Level 1（既存維持）/ Level 2 / Level 3・4 | 設計判断として不可避な共有辺は設計文書に明記 |
| bug を閉じる PR は本文の見出し「未然に防げなかった理由（シフトレフト）」に、閉じる bug ごとに `段 #N:`（設計／Spec／Quint／静的検査／試験の強さ／レビュー／CI・運用）と、`足す検査 #N:`（この PR の差分のパスを `` ` `` で囲むか、別の issue の番号）か `足さない理由 #N:` を書く | `scripts/bug_pr_shift_left.py`（`.github/workflows/bug-pr-mbt.yml` の step。見出しが無い・段が無い・足す検査が空や「なし」なら落ちる） | Level 2 | `足さない理由` は CI を通し、run の要約と notice に出たものを人が確かめる。分類と型の定義は `docs/design/bug-shift-left.md` |
| レビューのスレッドは直しを push してから解決する。直しを主張する返信は `対応済み`・`対応しました`・`対処しました`・`修正済み`・`修正しました`・`直しました` のどれかで始め（`対応済み` を使う）、push した直しのコミットの SHA を書く。ほかの語（`修正完了` など）で直しを主張しない。説明だけの返信（直さない・別 issue に切り出す）は `確認しました` で始める（#1340・#1289・#1321） | 自動：`scripts/check_thread_fix_commits.py`（CI `Review Thread Resolution` の merge_group の `Check resolved threads' fix commits`。落ちると merge group の `Check unresolved comments` が failure になる）。見るのは、解決したスレッドの返信のうち、人が書いたもの（ボットの返信と、スレッドの起点の指摘は見ない）で、上の6語（workflow が `--fix-words` で渡す）で始まるものだけで、SHA を書いていること、その SHA がキューに入った PR の head までに push されていることを確かめる。返信が 100 件を超えるスレッドは読み切れないので落とす。ほかの語で始まる直しの主張と、解決が push の後だったか（解決の後、キューに入る前に push した場合は通る）は見ないので、返信の手順で守る | Level 2（6語の返信の SHA と push）／ Level 4（ほかの語・解決の時刻） | 2026-12-07T00:00Z より前に書いた返信は、SHA が無くても落とさない（そのとき開いていた PR を止めないため。項目2226） |
| Pekko v2.0.0 意味論優先・テスト先行（RED 確認）・リッチドメインモデル・ドメインプリミティブ・公開 API 差分確認 | レビュー判定（判断を伴う設計規約）＋ `scripts/pub_api_diff.py` による公開 API 差分可視化 | Level 4 | 詳細は `.takt/facets/knowledge/fraktor-porting-rules.md`・`.takt/workflows/rules/fraktor-coding-rules.md` |

## ルール表の運用

1. アーキテクチャや型によって物理的に起こせなくなったルールは、この表から削除する。
2. 表に載っているのに強制手段が無いルールで再発が起きた場合は、修正と同一 PR で Level 1〜3 の強制手段へ引き上げる。
3. 例外を置く場合は、該当行に理由・期限（または追跡 issue）・人間承認を明記する。
