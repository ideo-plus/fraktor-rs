# #1044：syn-check の抑制を無くし、足すことを CI で拒む

## 目標

オーナーの決まり（2026-12-04）：syn-check の抑制（allow）は割れ窓で、設計が悪いことの印である。承認があっても外す。理由は、規則の目的がその箇所に当てはまらない設計上の根拠でなければならず、規則が禁じることをしたい（例：再エクスポートしたい）は理由にならない。

この issue では次を行う。

- main の crates の抑制を 0 件にする。
- 抑制を足すこと、理由や規則を差し替えることを、CI で拒む。
- 検査と抑制を同じ変更で変えても、抑制が通らないようにする。

## 抑制を外す設計

4 か所を外す設計は、公開のパスを変えるので、オーナーの判断を待っている（項目1975）。sync.rs:31 と lock_cell.rs:57 の 2 か所は、#985 の B（PR #1048）が消す。

### kernel.rs:22、kernel.rs:46、kernel/util.rs:19

3 か所とも、#546（項目919）が作った `kernel::util` から生じている。

| 案 | 構造 | 残る公開のパス | 消える公開のパス |
|---|---|---|---|
| A（推奨） | `util` を解き、10 モジュールを `kernel` の直下に戻す | `kernel::<m>` | `kernel::util::<m>` |
| B | `util` を別の名前にし、再エクスポートを消す | 新しい名前の `kernel::<名前>::<m>` | `kernel::<m>` と `kernel::util::<m>` |

A では、中のコードが今使っている `kernel::<m>` が、そのまま定義の元を指す。型名（`type_name`、`Message::payload_type_name()`、dead letter の表示）から `::util::` が消える。B は 39 ファイルの書き換えになり、`util` を言い換える名前も決まらない。

A の受け入れの条件は、残る公開のパスで利用側がコンパイルできること、変わる型名と payload と dead letter の表示を試験で確かめること、試験の件数が減らないこと（`tests/kernel_util_compatibility.rs` の 11 件は、型名を確かめる中身に書き換える）である。

### lib.rs:16（`pub use linkme;`）

`library_extension!` の展開が、登録する crate から linkme を名指すために置いた再エクスポートである。オーナーの承認（e34765）があるが、外す対象である。候補の比較は別の節にまとめる（問2、ブランチで整理中）。

## 抑制を拒む仕組み

### 抑制の仕組みを消す

syn-check から抑制の仕組みを消した。台帳も上限も持たない。

- `syn-check:` で始まるコメントは、規則も理由も問わず、ルール `suppression` の違反になる。行のコメント、行末のコメント、ブロックのコメント、doc コメントのどれでも、大文字でも同じである。
- このルールは `--rules` で何を選んでも動く。切り替えるオプションは無い。
- 違反を抑える処理そのものが無いので、コメントを書いても何も抑制されない。

台帳を置く案と比べた。台帳は、外すまでの記録と、件数の上限と、承認の根拠の照合を要する。台帳と上限と検査は同じリポジトリにあり、同じ変更で書き換えられる。0 件にできるなら、仕組みごと消す方が守る面が小さい。

### CI の 3 つの段

`check` ジョブの `syn checker` の前に、2 つの段を足した。ジョブの結果は `syn checker` の段の結果を見るので、前の段が落ちると `syn checker` が飛ばされ、必須の Fraktor CI Gate が落ちる。

| 段 | 何を見るか | 何に強いか |
|---|---|---|
| No syn-check suppression comments | `git grep` で crates の `syn-check:` のコメントを探す | syn-check の版によらない。syn-check を差し替える途中でも効く |
| syn checker at the base | base の commit の syn-check を作り、この変更の crates に流す（`scripts/syn_check_at_base.sh`） | 検査を緩めて、同じ変更でその緩みに頼るもの |
| syn checker | この変更の syn-check を、この変更の crates に流す | 規則を新しく足す、厳しくするもの |

base は、PR では `pull_request.base.sha`、マージキューでは `merge_group.base_sha`、main への push では `before`、手動の実行では入力の `syn-check-base`（空なら `origin/main` の先頭）である。

### 負の対照

| 対照 | 示す場所 |
|---|---|
| 無断の追加 | `tools/syn-check/tests/suppression.rs` の `a_comment_added_without_approval_is_a_violation_and_suppresses_nothing` |
| 理由の書き換え（承認の記載を書き足したもの、#401 の記載に付け替えたもの） | 同 `a_reason_that_claims_approval_suppresses_nothing` |
| 規則の足し | 同 `a_rule_added_to_a_comment_suppresses_nothing`、`allow_file_with_several_rules_suppresses_nothing` |
| 書き方の違い | 同 `every_spelling_of_a_comment_is_a_violation` |
| tests-location の抑制（#995 の形） | `tests/tests_location.rs` の 3 件 |
| 検査と抑制を同じ変更で変えたもの | ブランチ実行（下記） |

最後の対照は、禁止を入れた版を base にし、その上で syn-check に抑制の仕組みを戻し、crates に抑制を足したブランチを、`syn-check-base` に base を渡して流す。この変更の syn-check は通すが、`syn checker at the base` と `No syn-check suppression comments` が落ちることを示す。

## 残る穴

リポジトリの中の検査だけでは、次は防げない。人間の設定が要る。

1. **ci.yml の段を消す変更。** ワークフローは変更の側の版が動くので、同じ変更で段を消せば、検査は動かない。組織の plan は Free で、ruleset の required workflow は使えない。
2. **2 つの変更に分けること。** 先に検査を緩める変更を入れ、次の変更で抑制を足すと、2 つ目の base は緩んだ検査になる。1 つ目の変更は、それだけで見えるので、レビューで止める必要がある。

どちらも、CODEOWNERS で次のパスにレビューの担当を置き、ブランチ保護で code owner のレビューを必須にすれば防げる。

- `.github/workflows/`（ワークフローと、その呼び出し先）
- `scripts/syn_check_at_base.sh`
- `tools/syn-check/`
- `.github/CODEOWNERS` 自身

レビューの担当は、PR の作者とは別の、書き込みの権限を持つ人でなければならない。PR の作者は自分の PR を承認できないので、作者と同じアカウントを担当にすると、どの PR もマージできなくなる。担当を確保できるかと、設定を入れるかは、中将が個別に上げる。

## この仕組みの代償

検査を緩める変更は、緩みに頼る crates の変更と同じ PR に入れられない。たとえば module-wiring の再公開の一覧（`port_reexport.rs`）に承認を得た 1 件を足すときは、一覧を足す PR を先にマージし、その後で crates の PR を出す。#931 の S1、S4、S6b は一覧と crates を同じ PR で変えていたが、この形は通らなくなる。

## 順序

1. 4 か所を外す PR（問1・問2 の回答の後）。
2. #985 の B（PR #1048）。sync.rs と lock_cell.rs の抑制が消える。
3. この禁止の PR。crates の抑制が 0 件になってから入れる。#995 はこの後に追従する。
