# Pekko 移植の規約（fraktor-ng-rs）

Pekko v2.0.0 のテストを正とし、決定文書を優先する。

## 移植の作法
- 速さより Pekko の意味論を優先する。JVM・Scala の癖はそのまま写し、外す・弱めるときだけ伺う（docs/decisions/pekko-semantics-first.md）
- Scala・Java と Rust の対応は（docs/decisions/scala-java-to-rust-correspondence.md）を引く
- テスト先行。red を確認していない実装は書かない
- 実装ステップはテストファイルを編集しない。テストが誤りなら、実装でごまかさず triage へ差し戻して報告する
- 移植したテストを弱めない（アサーション削除、ケースの丸め、近似は、意味論がプラットフォーム依存の場合だけ。その場合も除外提案を人間に出す）
- untyped（classic）を先に作り、typed はその上に作る
- 旧 fraktor-rs のコードは持ち込まない
## 台帳とゴール
- 進捗の正は `ledger/nodes.yaml`。ノードはテストクラス1件。id は Pekko リポジトリ相対パス
- 1 run で1ゴールのノードを1件ずつ処理する
- unported → red → green の順に進める。`do_not_port` とケース除外は人間だけが決める。エージェントは提案まで。承認なく台帳に書かない
- 未承認の提案はレポートに残し needs_human で終わる。run 外で人間が `cases.excluded` に `approved_by` と `approved_at` を書いたら再 run で反映する。`do_not_port` も人間が status に直接書く
- `not_built`（作らない区分）も人間だけが決める。Rust の言語機能・標準ライブラリ・既存 API で代替するケースは、理由・代替例・承認を1件ずつ記録する
- ケースの実数を `cases` に記録する
- 完了判定は `ledger/tools/rollup.py --goal <ゴールID>` の終了コードで行う
## クレート構成
- ライブラリ本体の Pekko モジュールは1対1で `crates/` のクレートにする
- 移植テストは `tests/` にノードごとに1ファイル置き、冒頭に出典を書く。内部 API の単体テストは `src/` の `*_test.rs` に置き、関数の直前に出典の見出しとケース名を記す
- 台帳の `rust.cases_outside_test_file` に `{case, file, test}` を書く。`case` は「見出し: ケース名」、`file` はリポジトリ相対パス、`test` はファイル内のモジュール相対の関数名
- 主ファイルで数えない関数は1本ずつ `rust.tests_not_counted` に `{test, kind, reason}` を書く。`test` は同じ形式の関数名、`kind` は `auxiliary`・`deferred`・`split`。理由と根拠、分割時の代表関数などの詳細は[台帳仕様](../../../docs/decisions/ledger-schema-draft.md)を参照
- 各クレートは kernel（非依存）と adaptor（std 実装）に分ける。kernel は Clock や Scheduler の port 越しに触れ、実装は adaptor が持つ
- write_scope の外は書かない。範囲外が必要なら報告して止まる
- tools/syn-check を正とし、実装前に `fraktor-coding-rules` で規則を示す
## 所有権モデル（accepted）
- 既定は executor の単独所有＋ハンドル型。ActorRef の等しさとハッシュは、id と世代で決まる。複数スレッドの dispatcher では、送り先に Arc<Mailbox> を持ってよい（docs/decisions/ownership-model-arc-overhead.md）。Context は保持させず処理時に `&mut` で貸し出す
- Arc / Rc は、共有せざるを得ない場所（制御プレーン、スレッド境界の送信端、Weak 戻り辺）に限る。Rc はシャード内のみ
- 親子・DeathWatch・購読は、共有ポインタではなく所有テーブル／登録表で表す
