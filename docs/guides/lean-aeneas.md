# Lean 4 / Aeneas による形式検証ガイド

`fraktor-rs` で Lean 4 と Charon / Aeneas を用いて証明を書くときの対象範囲、定理の作法、証明の書き方、計算時間の上限、実行手順をまとめる。
道具の版構成・試行結果・CI の置き方は [docs/design/lean-pilot.md](../design/lean-pilot.md) を参照する。

## 1. 位置づけと対象範囲

- Lean 4 の証明はリポジトリの `tools/lean/` にまとめる。証明の対象ファイルまたは証明自体を変更した PR で、非必須ジョブとして検証を回す（Mathlib はキャッシュを利用する）。新しい対象は `tools/lean/targets/<Name>.json` を 1 つ足して登録する。ファイル名がターゲットの名前と `lean_lib` の名前になり、`tools/lean/lakefile.lean` と `.github/workflows/lean-verify.yml` は編集しない（並行する PR が同じ行を触らないように、#2426）。
  - 書く欄：`rust_paths`（変わったら再抽出と証明を流す Rust のパス）、`lean_paths`（証明のパス）、`axioms_file`（`tools/lean` からのパス、無ければ `null`）、`extract`（Charon・Aeneas の引数と生成物、手書きだけなら `null`）、`depends_on`（import するほかのターゲット）。`src_dir`（`lean_lib` の `srcDir`）と `"default_target": false`（引数なしの `lake build` から外す）は要るときだけ書く。
  - Lake は `lakefile.lean` が変わるまで設定を使い回すので、`tools/lean/scripts/build.sh` はターゲットのファイルが変わったときだけ `lake -R` で流して設定を作り直す。`scripts/check_lean_targets.py` は、`lakefile.lean` にターゲットの `lean_lib` を書くことと、廃止した `tools/lean/targets.json` を置くことを落とす。
  - 出どころ：オーナー決定（2026-12-07、項目2276）、#2426、`scripts/lean_verify_ci.py`、`tools/lean/lakefile.lean`
- **対象にするもの**：判定のドメインモデル（値オブジェクト・規則を Rust の純粋な型と関数にしたもの。actor kernel の判定は `crates/fraktor-actor-kernel-domain` へ切り出す）。`tools/` や `scripts/` の判定ロジックもドメインモデルを導入して証明対象にしてよい（`tools/syn-check/judge`・`tools/ledger-domain` など）。
- **Aeneas で扱える Rust**：Aeneas は `&mut` を後ろ向きの関数（backward function）として値の受け渡しに翻訳するため、可変状態（`&mut self`）と入れ子でないループを持つ safe Rust を扱える。
- **対象外とするもの**：内部可変性（`Cell`・`RefCell`・ロック）、`unsafe`、シグネチャの入れ子借用、並行処理・actor の寿命。並行と actor の寿命は Quint と MBT が受け持つ。
  - 出どころ：オーナー（2026-12-05、2026-12-06「純粋関数でなくてもLeanにできますよ」、2026-12-07「内部可変性は証明から外してよい」「tools,scriptsのプログラムにドメインモデルを導入してそれを定理証明にかけてしまえば」）

## 2. 定理の文の出どころ（マスターは Quint）

- **振る舞いのマスターは Quint である**。新規・今後の Lean の定理の文（`Spec.lean`）は、Quint Verify が通った `.qnt` の不変条件と action（事前・事後条件）を翻訳して作る。Pekko 原典から直接書かない（なお、本規約より前に作成された既存の `Bits`・`RoundUp` の定理は Quint ではなく Rust 関数の性質から書かれている。[docs/design/verification-chain.md](../design/verification-chain.md) を参照）。
- 対応する `.qnt` が無い場合は、先に `.qnt` に足して Quint Verify を通す。原典の `file:line` は `.qnt` 側に書く。
- `Proofs.lean` の冒頭に、翻訳元の `.qnt` のファイルパスと不変条件・action の名前を書く。
  - 出どころ：オーナー（2026-12-07「振る舞いのマスターはQuintになりますね。Quint Verify済みのqntファイルから命題を翻訳するイメージ」）
- 値オブジェクトの状態遷移は `&mut self` が目標だが、原典から写した結果が `&self` で新しい値を返す不変スタイルであってもよい。証明や切り出しのために形を変えようとして振る舞いを変えない。
  - 出どころ：オーナー（2026-12-07「これは仕方ないです。着地してから、随時Rustらしく最適化すればいい」）

## 3. 抽出

- ループは `-loops-to-rec` で抽出する（既定の不動点表現は証明支援が未熟なため）。証明は `unfold` と `step` を基本とする。
  - 出どころ：オーナー（2026-12-07、原典 [Aeneas tips-and-tricks.md](https://github.com/AeneasVerif/aeneas/blob/main/documentation/tips-and-tricks.md)）

## 4. 証明の書き方

原典：[AeneasVerif/aeneas `documentation/tips-and-tricks.md`](https://github.com/AeneasVerif/aeneas/blob/main/documentation/tips-and-tricks.md)（着手前に全文を読むこと）。以下は要点である。

1. 書く前に、非形式の証明の筋をコメントに書く。
2. `if`・`match` は fold 定理つきの補助関数に切り出して小さく分ける。
3. 大きな `exact <..., fun x => by ...>` を書かない。`refine <..., ?_, ?_>` または `apply` でゴールを分け、`·` で 1 つずつ証明する。
4. 関数が `match`・`if` で始まるときは、`step` の前に `split` を入れる（入れないと証明中の定理を自身に適用して termination error になる）。
5. `Nat` の引き算は 0 で止まるため、引き算は `Int` にするか、前提 `(h : a ≥ b)` を付けるか、`z + y = x` の形に書き換える。
6. `simp_all` は必要な仮説を消すことがあるため、`simp [h1, h2]` または `simp [*]` を使う。
7. `grind` よりも `agrind` を使う。`agrind` が落ちたら `simp [*]; agrind` を試す。
8. **`omega` は使わない**（機械整数・`U32.max`・リストの長さを扱えない）。`scalar_tac`・`agrind` を使う。
9. 生成されたモデルの名前を並べた大きな `simp only [...]` を書かない（再抽出で名前が変わると壊れる）。`simp [*]`・`agrind`・絞った書き換えを使い、未使用の `simp` 引数は消す。
10. `Aeneas.Std` の定義（`Slice`・`Array`・`UScalar`・`core.*` 等）を `unfold` しない。`unfold` したくなったら補題不足の合図なので、既存補題を grep で探し、無ければ補題を足す。
11. 後ろの条件が前の条件に依存する事後条件は `a ∧ b` ではなく `∃ (_ : a), b` で書く。
12. `step*?` で展開した証明を出し、局所の `agrind` 補題を足して `step*` を回し直すことで短くする。

- 出どころ：オーナー（2026-12-07「ここは気を付けてね」、Aeneas `tips-and-tricks.md`）

## 5. 時間の目安と上限

| 関数の大きさ | 検査時間の目安 | 超えたら |
|---|---|---|
| `bind` 3〜5 | 0.5〜2 秒 | — |
| `bind` 10〜15 | 2〜10 秒 | — |
| `bind` 20 以上 | 10〜60 秒 | 分割を検討する |
| 60 秒超 | — | 分割する（fold 定理・補助補題） |

- `set_option maxHeartbeats ... in` と `maxRecDepth` は最後の手段とし、既定にしない。`1,000,000` heartbeats 以上が必要なら上限を増やさず証明を組み直す。
- 遅くなる兆し：`step` を約 25 回以上連続させる、仕様の量化子が深い、`grind` を使っている、仮説の多い大きな `simp`、大きな関数内の `simp_all`。
  - 出どころ：オーナー（2026-12-07、Aeneas `tips-and-tricks.md`）

## 6. ローカル実行時の計算資源保護

- Lean（`lake build`・`lake env lean`・Charon・Aeneas）は必ず `tools/lean/scripts/build.sh` を通して `heavy-queue run --kind lean --` の札の中で実行する（Mac 全体で Lean は同時 1 本。ほかの種類の札・通常の札とは並んで走る）。例外は `scripts/check_pr.sh` の Lean の段の `lake build` と公理の監査で、札の外から `heavy-queue-lean-verify` を 1 回呼び、遠隔の機械のコンテナで流す（送れないときは `heavy-queue-lean-verify` が `heavy-queue run --kind lean` の札で Mac に戻す）。
- **単体ファイル検査（`lake env lean`）も含め、列の外での直接実行は例外なく禁止されている**（#1697・#1938）。`lean` の札（または独占の札 `--exclusive`）の外で直接 `lake build` や手書き `.lean` の `lake env lean` を呼ぶと、`tools/lean/lakefile.lean` と `tools/lean/HeavyQueueGuard.lean` の番人が即座にエラーで止める。なお、Aeneas が生成したファイルだけを `lake env lean` に直接渡す形（および `.aeneas/charon`・`aeneas` の直接呼び出し）は番人では止められないため（#1724）、運用上も必ず `tools/lean/scripts/build.sh` を経由する。
  - 出どころ：元帥裁定（2026-12-07、#1697・#1938、`AGENTS.md`）
