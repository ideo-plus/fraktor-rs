# #225　別ファイルに移したケースを台帳と実行結果で照合する

対象は main `3204849`。判定の入口は三つある。CI は記載とファイルを照合する。TAKT は単体テストを実行した証拠のないまま green に進めない。件数の規則を既存台帳に適用する際には、末尾の13ノードについて判断が一つ残る。

## PR #223 が定めた契約と現在の動作

内部 API を呼ぶ移植テストは、クレート内の `src/**/*_test.rs` に置ける。各要素は原典の「見出し: ケース名」と移植先パスの組で、欄の省略は空配列と同じ。原典のケース名はテストの直前にコメントする。ported と passing は主ファイルと別ファイルの合計である。現行仕様はこの例外を含むノードの already_green による自動記録を禁じている。[PR #223](https://github.com/j5ik2o/fraktor-ng-rs/pull/223)・[台帳仕様47、242–249行](../decisions/ledger-schema-draft.md)・[移植規約](../../.takt/facets/knowledge/fraktor-porting-rules.md)

- `ledger/tools/pekko_baseline.py:248–251` の cmd_check_ledger は check_nodes（186行、基準タグ）と check_lineage（216行、退役と引き継ぎ）を呼ぶ。YAML に欄が残ってもどちらも参照しない。issue で6例とも終了値0だったのはこの入口と relocate_nodes、report_ledger_1to1 の計3本である。[issue #225](https://github.com/j5ik2o/fraktor-ng-rs/issues/225)
- `verify_red.py:349–352,385–407` は前の応答から対象を決めて結合テストを1本実行し、_classify（328行）へ渡す。別ファイルの成功数は得られない。FrequencySketch の原典の見出しは count_original_cases（243行）の対応外でもあり、件数の偶然の不一致を自動記録の禁止に使えない。
- `verify_green.py:231–249` はクレート全体を実行する。仕様248行の実行範囲の説明と実装が異なる。クレートの終了値だけでは指定した単体テストが登録され、無視されずに通ったことを確認できない。

## 実装の分担（muse）

**静的検査。** ledger/tools に3入口が共有する検査関数を置く。cmd_check_ledger は現役 nodes 全件の違反を既存の errors に加え、ノード ID、欄、期待値と実測値を表示して1を返す。違反がなければ0。既存のタグと引き継ぎの検査も実行する。

1. 欄が無ければ空配列、明示した null・整数・辞書は違反。各要素は辞書で case と file は空白だけでない文字列。ノード内では前後の空白を除いた見出しとケース名の組を一意にする。見出しが違えば同名ケースを区別できる。
2. file はリポジトリ相対で、解決後も rust.crate の src 内の実在する単体テストファイルを指し、主ファイルと異なること。テスト関数の直前の連続した行コメントで、完全な組を1行に書くか、同じコメント群に `under "<見出し>"` と引用符で囲んだ完全なケース名を別行で書く。空行や別関数をまたぐ一致、ファイル冒頭の説明、部分一致は証拠にならない。対応する #[test] 関数はちょうど1個で、別の要素と共有しない。この書式を本実装で台帳仕様246行にも反映する。
3. 原典との突合は欄が非空のときに行う。基準 commit のノード ID のファイルから、同じ見出しのスコープ内のケース宣言を確認する。現例は Scala の `"FrequencySketch" must {` の中の `"…" in {`。別スコープの名前、コメント中の文字列は数えない。対応不能・原典欠落を成功にしない。CI の Pekko baseline ステップには原典の準備がないので、基準ファイルに従う既存の tools/pekko-source/prepare_pekko_source.sh で原典を用意し、source_tag で確認する。テストは一時ディレクトリの固定原典を使う。
4. 主ファイル登録済みのノードは、欄の有無を問わず「主ファイルの #[test] 数 ＋ 配列長 ＝ cases.ported」を検査する。コメント・文字列リテラル内の属性例を数えない。ファイルが読めない場合、件数が整数でない場合も診断する。未着手で主ファイルも移植件数もないノードは比較する対象がない。主ファイルなしに別ファイルを記録することは違反。passing は静的な属性数から推定しない。既存の部分移植・補助テストとこの等式の衝突は次節のとおり。

**verify_red。** main の原典確認後、cargo と mark_red の前に応答の node を台帳で一意に引く。登録済みの crate・主ファイルと応答の整合を確認する。壊れた対象には専用の classification（例 ledger_rejected）を write_result で保存し、理由を stdout の JSON にも返す。非空の正しい配列にも専用の手動検証の分類を返す。いずれも既存 workflow の最後の when(true) で ABORT し、台帳に書かない。unclassifiable は classify-red へ進むため使えない。古い already_green 結果を残さない。record_already_green.main でも書き込み直前に対象の欄を読み直し、実行後に欄が追加・破損したら記録を拒否して workflow を停止する。通常の新規移植で台帳に主ファイルがまだ無い場合は従来の応答経路で検証する。

**verify_green。** main は既存の resolve_crate の優先順を保つ。保存した応答に node があればその行と crate の一致を確かめ、台帳から red を一意に選んだ場合は同じ ID を使う。crate だけを明示した呼び出しでは、そのクレートの登録ノードを対象にする。台帳の読取失敗・対象の不整合・静的違反は all_pass=false。各別ファイルの関数について cargo test -p <crate> --lib -- --list の登録名と突合し、関数名の末尾一致が一意な完全修飾名を得る。各名を --lib <完全修飾名> -- --exact で実行し、終了0、対象の成功1件、失敗・無視0件をすべて要求する。0件成功や同名候補複数は失敗。各結果を gates に入れ、従来の全クレート test・clippy・fmt・syn_checker・aislop と合わせて all_pass を返す。非空の例でもこの入口は実行の証拠を作れる。自動記録の禁止は維持する。

## 固定例と期待（Sonnet）

`ledger/tools/pekko_baseline_test.py`、`verify_red_test.py`、`verify_green_test.py` の既存の入口テストに置く。CI が直接呼ぶファイル名を使う。基準タグが正常な小さな台帳で、クレート c、主ファイル crates/c/tests/s.rs に #[test] を2個、ported=passing=total=4 とする。原典 S.scala に A must と B must の各見出しで overflow を1件ずつ、ほかに主ファイル分の2件を宣言する。配列には A must: overflow と B must: overflow を置き、crates/c/src/a_test.rs と b_test.rs の各関数 a_overflow、b_overflow の直前にそれぞれ1行・分割形式のコメントを置く。各行はこの正常例から独立に変える。

| 入力の変更 | check-ledger の違反（終了1） | verify_red の分類 | verify_green の all_pass |
|---|---|---|---|
| A の file を missing_test.rs にする | ファイル欠落 | ledger_rejected | false |
| A の要素を3件目として追加 | case 重複、2+3≠4 | ledger_rejected | false |
| A の overflow を ghost にする | 原典・直前コメントと不一致 | ledger_rejected | false |
| 欄を削除 | 2+0≠4 | ledger_rejected | false |
| A の file に主ファイルのパスを書く | 単体テストの配置に違反 | ledger_rejected | false |
| 配列を整数 2 に置換 | 型違反 | ledger_rejected | false |

正常例は check-ledger=0、verify_red は手動検証の分類で台帳不変、verify_green は2関数とも各1件成功かつ既存ゲート通過で true。通常経路も、全4件を主ファイルに置いた欄省略・空配列で check-ledger=0、既存の原典件数判定が可能な入力なら already_green、全ゲート成功で true を固定する。原典とコメントの検査を独立に試すため、ghost をコメントにも書いた例と、原典名は正しいが別関数のコメントにしかない例も落とす。整数以外に null、要素の鍵欠落、cargo が終了0でも filtered out／ignored の例を入れる。異常時は台帳のバイト列不変、verify_red の保存結果の差し替えも確認する。

## main のデータへの影響と判断事項

全1,271ノードを読み、主ファイルのある78件について行頭の #[test] 属性の数と配列長を合計し ported と照合した。別ファイルを宣言するのは FrequencySketchSpec のみ（ledger/nodes.yaml:2977–2982）。主20＋外2＝22。原典 v2.0.0 の23・273行と291・401行が各組に対応し、単体テスト側のコメントは frequency_sketch_value_test.rs:215–221 と fast_frequency_sketch_test.rs:113–119。分割形式を認めると両方が一致する。以下は静的な件数差であり、Rust テストの失敗を示す値ではない。

| ノード（ID の末尾） | status | 主ファイルの属性数 | ported |
|---|---|---:|---:|
| ActorLifeCycleSpec.scala | unported | 7 | 6 |
| ActorSystemSpec.scala | unported | 3 | 1 |
| ActorWithBoundedStashSpec.scala | green | 6 | 5 |
| ByteStringSpec.scala | red | 62 | 42 |
| EventStreamSpec.scala | unported | 18 | 16 |
| FunctionRefSpec.scala | green | 11 | 8 |
| HotSwapSpec.scala | green | 12 | 7 |
| ListenerSpec.scala | green | 2 | 1 |
| LocalActorRefProviderSpec.scala | unported | 8 | 6 |
| LoggingAdapterTest.java | unported | 4 | 1 |
| PropsCreationSpec.scala | green | 6 | 5 |
| SupervisorMiscSpec.scala | green | 7 | 6 |
| TestFSMRefSpec.scala | unported | 6 | 5 |

**テスト前の判断は1件。** この13件を含めて、原典に対応する件数をどう確定するか。たとえば listener_spec.rs:189–195 は2本目を原典外の補助ケースと明記し、ActorSystemSpec は引き継ぎ1件の部分移植である。生の属性数で ported を上書きすると移植済み件数を誤る。上表は issue の等式をそのまま適用した結果であり、この13件をすべて壊れた台帳とは認定できない。欄のない行を検査から外すと削除例が通る。検査を緩める判断はここでは行わず、既存ノードの件数規則と両立する扱いを決裁に戻す。6例と新旧の正常例はこの判断から独立に固定できる。

Quint は使わない。今回追加する判定は、同じ入力ファイルと実行結果に対する照合である。状態や遷移先を増やさず、既存の停止分岐と書き込み直前の再検査を入口テストで確かめられる。
