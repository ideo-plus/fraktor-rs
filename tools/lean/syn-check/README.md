# syn-check の判定を Lean で証明する試作（#1591）

lock-callback の (a)「ガードが生きている間の代入で、行き先が `dyn` か閉包を持つ欄なら違反」だけを、規則のデータと小さな判定エンジンに分け、エンジンが危ない形を見逃さず、直した形を落とさないことを Lean 4 で証明した。CI の必須には入れていない。

## 分け方

| 場所 | 中身 |
|---|---|
| `tools/syn-check/judge/src/replaced_drop.rs` | 規則のデータ `LOCK_CALLBACK`（`Rule` の値）と、それを読む判定エンジン `judge`。小さな構文（`Assign`・`Place`・`Step`・`TyNode`・`Binding`・`Context`）もここ。依存なし。`while` と添字と `match` だけで書く |
| `tools/syn-check/src/rules/lock_callback/lowering.rs` | syn の AST から小さな構文への変換。エンジンの外で、証明しない（既存の試験とフィクスチャで確かめる） |
| `SynCheck/Judge.lean` | Aeneas の出力（手を入れていない）。`extract.sh` で作り直す |
| `SynCheck/Model.lean` | エンジンの各関数が計算するものを、リストの関数で書いたもの |
| `SynCheck/Refine.lean` | 訳したエンジンが、どの規則のデータでも `Model` のとおりに計算すること（`judge_spec`）。ループごとの補題 |
| `SynCheck/Spec.lean` | 規則の意味。危ない形 `Dangerous` と直した形 `Fixed`。規則のデータにもエンジンのループにも触れずに書く |
| `SynCheck/Properties.lean` | `LOCK_CALLBACK` で、報告は危ない形だけ・危ない形はすべて報告・直した形は報告しない |
| `Axioms.lean` | 定理の使う公理を出す |
| `mutants.py` | エンジンか規則のデータを1か所ずつ壊し、証明が通らないことを確かめる |

## 定理

`Spec.lean` の言葉で述べる。`Dangerous cx a f` は、代入 `a` がガードの生きている間（`live`）にあり、欄 `f` の宣言のどれかが `dyn`・閉包の trait で縛った型引数・閉包の境界を持ち、`f` が代入の行き先に至る欄の名前か、行き先が書き込むガードの束縛（同じ名前の最も内側の `let` で、ガード・ガードを借りた値・`with` の区間の引数のどれか）が通った欄であること。

- `engine_reports_only_dangerous`：エンジンが欄 `f` を返すなら `Dangerous cx a f`（誤検知がない）。
- `engine_misses_nothing`：`Dangerous cx a f` なら、エンジンはどれかの欄を返す（見逃しがない）。
- `engine_passes_fixed`：直した形ならエンジンは何も返さない。直した形は、ガードの外へ出した代入（`live = false`）、ガードの束縛そのものの付け替え（`slot = other.lock()`）、行き先の欄がどれも外のコードを持たない、行き先の根がガードを持たない束縛、の4つ。
- 3つとも `⦃ ⦄` の形で、エンジンが必ず値を返す（範囲外の添字・あふれ・止まらないループが無い）ことも含む。

使う公理は `propext`・`Classical.choice`・`Quot.sound` だけ。`sorry` と `native_decide` は無い。

## 壊したエンジン

`python3 mutants.py` が、下の 10 通りをそれぞれ訳し直して `lake build` する。10 通りとも証明が通らない。何も変えない対照は通る。

| 名前 | 壊し方 | 落ちる所 |
|---|---|---|
| `live-inverted` | ガードの生死の条件を逆にする | `Refine` |
| `data-not-only-live` | データ：ガードの外の代入も報告する | `Properties` |
| `data-no-trait-objects` | データ：`dyn` を外のコードとみなさない | `Properties` |
| `data-no-fnonce` | データ：`FnOnce` を閉包の trait から外す | `Properties` |
| `data-no-guard-fields` | データ：束ねたガードが通った欄を見ない | `Properties` |
| `data-value-as-guard` | データ：`with` の引数の代わりにただの値をガードとみなす | `Properties` |
| `rebind-reported` | 束縛そのものへの代入を、書き込みとみなす | `Refine` |
| `through-method-call` | メソッド呼び出しを経た場所も束縛への書き込みとみなす | `Refine` |
| `first-field-only` | 行き先の最初の欄だけを見る | `Refine` |
| `generic-name-ignored` | 型引数の名前を比べない | `Refine` |

コードを壊すと `Refine`（エンジンが `Model` を計算する）で、データを壊すと `Properties`（データが意味に合う）で落ちる。

## 流し方

道具は Aeneas の試作（`~/lean-pilot-20261206`）の Charon・Aeneas・Lean 4.36.0・ビルド済みの Mathlib を使い回す。`lakefile.lean` の `require` と `packagesDir` は、その場所を指す（CI で回す形にするのは、`tools/lean/` の CI のジョブができてから）。

```sh
bash extract.sh                                   # judge を Lean に訳す（.extract/Judge.lean）
cp .extract/Judge.lean SynCheck/Judge.lean        # 訳し直したときだけ
lake build                                        # 証明を確かめる
lake env lean Axioms.lean                         # 使う公理
python3 mutants.py                                # 壊したエンジンが落ちること
```
