# 設計：本文の編集で Fraktor CI Gate が隠れないようにする（Issue #785）

[Issue #785](https://github.com/ideo-plus/fraktor-rs/issues/785) の設計メモ。

## 何が起きていたか

`Main PR CI` は `pull_request` の `edited` を受けていた（#694）。
本文やタイトルだけの編集では、両方のジョブを飛ばしていた。
飛ばした gate は、`Fraktor CI Gate` とは別の名前で出していた。

それでも、編集のたびに `Main PR CI` の check suite が head の上に新しくできる。
GitHub は、必須のチェックを、その workflow の最新の suite から読む。
その suite には `Fraktor CI Gate` が無い。
そのため、前の suite の成功が数えられなくなり、緑の PR がキューに入れなかった。
Cursor Bugbot が本文に要約を書き足すときも、同じことが起きる。

## 変えたこと

| ファイル | 変更 |
|:---|:---|
| `.github/workflows/main-pr-ci.yml` | `edited` を受けない。gate の名前は、いつも `Fraktor CI Gate` |
| `.github/workflows/main-pr-base-change.yml` | 新設。`edited` を受ける。base が変わったときだけ、head に commit status `Fraktor CI Gate` を failure で付ける |

- 本文やタイトルだけの編集では、`Main PR CI` の suite ができない。
  `Main PR base change` の suite はできるが、ジョブは飛ばされ、必須の名前は出さない。
  別の workflow の suite は、`Main PR CI` の gate を隠さない。
- base を付け替えたあとは、新しい HEAD を push するまで BLOCKED になる。
  status は SHA に付くので、PR を close して reopen しても消えない。
  push すると、新しい base で GitHub が作った試験マージの上で `Main PR CI` が流れ、#764 の守りも働く。
  新しい HEAD には status が無いので、`Main PR CI` の結果だけで決まる。
- `merge_group` の経路と、必須の3件の名前は変えていない。

## 付け替えで CI を流さない理由

GitHub は、base を付け替えても `refs/pull/N/merge` を作り直さない。

- #800 は、main の祖先にあたる古い base（455c086）から main へ付け替えた。
  15 分以上たっても、試験マージの第1親は 455c086 のままだった。
  #764 の守りは「第1親が main の歴史の中にある」ことしか見ないので通り、古い base の試験マージで成功した（run 47162627039）。
  今までの `edited` の経路でも、この偽の成功は起きていた。この変更で塞がる。
- #808 は、main から分かれた base から付け替えた。5 分以上たっても作り直されず、#764 の守りで落ちた（run 47165392256）。

付け替え先の試験マージは、push されるまで GitHub の側に無い。
そのため、付け替えたら必須の gate を落として push を促す。

## status の判定（実測）

job の token で付けた commit status は、同じ名前の check run といっしょに必須の判定に使われる。

| check run | status | 結果 | status を付けた run |
|:---|:---|:---|:---|
| success | failure | BLOCKED | 47159634663（#788） |
| failure | success | BLOCKED | 47159642191（#789） |
| success | success | CLEAN | 47159980978（#788） |
| success | pending | BLOCKED | 47160142746（#788） |

`workflow_dispatch` で流した `Main PR CI` の suite は、必須の判定に使われない。
同じ head で failure にしても #788 は CLEAN のままで（run 47157488120）、success にしても #789 は BLOCKED のままだった（run 47157496794）。
このため、付け替えのときに `Main PR CI` を dispatch で流し直す案は採らなかった。

## 残る窓

付け替えから status が付くまで、runner が拾う時間だけかかる（#797 で 62 秒、#796 で 50 秒）。
その間は、古い base の成功で CLEAN に見える。
この窓でキューに入っても、`merge_group` が実際のマージで必須の3件を検査し直すので、main は守られる。

## 残ること

- この変更より前に skipped の suite ができた PR は、新しい HEAD を push するまで BLOCKED のまま。
- fork の PR では token が読み取り専用なので、status を付けられず、付け替えのあとも古い成功が残る。そのときも `merge_group` が検査し直す。
- `Quint Verify` は前から `edited` を受けておらず、付け替えでは流れない。付け替えのあとの push で流れる。
