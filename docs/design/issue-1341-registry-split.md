# MBT・Quint の登録を1件1ファイルにする（#1341）

## 何が困っていたか

MBT と Quint の登録は、3つの JSON にまとめて書いていた。

- `ledger/mbt-targets.json`：MBT の対象（`targets`）と、外した対象の理由（`retired`）
- `mbt-replays.json`：`.qnt` ごとの Rust の再生
- `quint-verify.json`：Apalache で検査する `.qnt`

担当が並行して登録を足すと、どの PR も同じファイルの末尾の近くに追記する。そのため互いに競合し、main の取り込みと CI のやり直しが毎回起きた（#1319、#1323、#1297 など）。

## 形

登録は1件を1ファイルにする。ファイル名がその登録の ID になる。

| 登録 | 置き場所 | 中身 |
|---|---|---|
| MBT の対象 | `ledger/mbt-targets/<対象 ID>.json` | 対象の行。`mbt-targets.json` の `targets` の値と同じ |
| 外した対象 | `ledger/mbt-targets/retired/<対象 ID>.json` | 外した理由。`retired` の値と同じ |
| Rust の再生 | `mbt-replays/<再生 ID>.json` | 再生の行に、再生する `.qnt` のパスを `spec` として足したもの |
| Quint の検査 | `quint-verify/<.qnt のファイル名（拡張子なし）>.json` | `quint-verify.json` の `specs` の要素と同じ |

別々の登録を足す2本の PR は、別々のファイルを足すだけなので競合しない。同じ ID を足した2本は同じパスを足すので、git が競合として止める。中身が違う同じ ID を、黙ってどちらかに寄せることはない。

git の merge driver（`union` など）で解く案は採らなかった。GitHub のマージとマージキューは `.gitattributes` の独自の merge driver を使わない。また `union` で JSON の行を混ぜると、カンマや括弧が壊れる。

## 読む道具

`scripts/mbt_registry.py` が、まとめたファイルとディレクトリの両方を読み、まとめたファイルと同じ形で返す。その上の道具は、返る形が変わらないので判定を変えていない。

- `scripts/mbt_test_selection.py`
- `scripts/report_qnt_gaps.py`（基線のコミットも同じ読み方をする）
- `scripts/bug_pr_mbt.py` と `scripts/bug_pr_mbt_routes.py`（base と head のコミットを読む）

同じ ID がまとめたファイルとディレクトリの両方にあれば、エラーにする。`quint-verify/` のファイル名が `spec` のファイル名と違う場合も、エラーにする。

Quint の検査の共有 action（`j5ik2o/ci/actions/quint-verify`）は、マニフェストを1つだけ読む。そこで `quint-verify.yml` は、`python3 scripts/mbt_registry.py quint-manifest "$RUNNER_TEMP/quint-verify.json"` でマニフェストを組み立ててから action に渡す。

以前は、`quint-verify.json` が変わると action が全部の `.qnt` を検査した。組み立てたマニフェストはリポジトリの外にあるので、action の差分には出ない。そこで `changes` の job が、`quint-verify.json`・`quint-verify/`・`scripts/mbt_registry.py` の変更を `registry_changed` として出す。そのとき base-ref を空で渡し、action に全部の `.qnt` を検査させる（`select_entries` の「base-ref is empty; falling back to all specs」）。

`with:` に空の値を書くと、action の既定の値ではなく空の値が渡る。根拠は、runner が既定の値を入れるのは `with:` に鍵が無いときだけであること（`actions/runner` の `src/Runner.Worker/ActionRunner.cs`、`if (!inputs.ContainsKey(key))`）。

## 移行の手順

開いている PR の多くが、まとめたファイルに追記している。それらを壊さないように、2段で移す。

1. **読む道具の切り替え（この PR）。** まとめたファイル3つは一字も変えない。読む道具が両方を読むようになるだけなので、追記している PR は競合しないで、そのまま通る。
2. **新しい登録はディレクトリへ（1 のマージから）。** 新しい PR は、まとめたファイルに追記せず、上の表のディレクトリにファイルを足す。開いている PR も、競合したときには追記をファイルに移し、まとめたファイルを main の版に戻せばよい。
3. **まとめたファイルの中身を移す（別の PR、#1347）。** まとめたファイルに触れる開いた PR が無くなったら、`python3 scripts/mbt_registry.py split` を流して、3つのファイルの中身をディレクトリへ移し、ファイルを消す。`split` は、移した後の登録が移す前と一致しないとエラーにする。同じ PR で、まとめたファイルがあったら読む道具がエラーにするようにする。そうしないと、消したファイルを競合の解消で戻しても、黙って読まれ続ける。

3 の PR の時点でまとめたファイルに追記している PR は、modify/delete の競合になる。その PR は、追記をファイルに移せば直る。

## 確かめ方

`scripts/mbt_registry_test.py` が次を確かめる。fast gates の python に入れた。

- 本物の3つのファイルを一時のリポジトリで `split` にかけ、移す前と後で読む道具の結果が一致する。比べるのは、`mbt_registry.py dump`、`mbt_test_selection` の再生と対象、`bug_pr_mbt_routes` の経路（コミットから読む）、Quint のマニフェスト。
- 別々の登録をファイルで足した2つのブランチは、`git merge-tree` で競合しない。負の対照として、同じ2つの登録をまとめたファイルに追記すると競合する。同じ ID を足した2つのブランチも競合する。
- 重なった ID、`spec` が無い再生、名前の合わない Quint の登録をエラーにする。

組み立てたマニフェストで共有 action が選ぶ `.qnt` は、action の `run_verify.py`（`e6ce088`）の `select_entries` を手元で呼んで確かめた。base-ref が空のときは 25 本のすべてを選ぶ。base-ref があり `.qnt` の変更が無いときは何も選ばない。`switch.qnt` だけが変わったときは、それだけを選ぶ。
