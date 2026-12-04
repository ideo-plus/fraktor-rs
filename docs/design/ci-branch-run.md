# ブランチだけで CI を流す

PR はマージするために作る。修正の前に試験が落ちる（RED）ことを確かめるような検証では PR を作らず、ブランチに対して `.github/workflows/ci.yml` を手動で流す（`workflow_dispatch`）。

## ブランチの名前

`probe/<issue>-<短い名前>` とする（例：`probe/123-example-red`）。このブランチの PR は作らない。push しただけでは、どのワークフローも動かない。

## 流し方

```sh
gh workflow run ci.yml -R ideo-plus/fraktor-rs --ref probe/123-example-red -f jobs=check
```

`jobs` には `all`（既定）・`check`・`quint`・`no-std-reentry`・`kernel-no-std`・`windows` のどれかを渡す。`quint` は、仕様の検査・MBT・フィクスチャの検査の3つのジョブを並べて流す。各ジョブの中身は PR のときと同じである。手動の起動は、デフォルトブランチの ci.yml にこの定義があるときに使える。ブランチ側の ci.yml も読まれるので、古いブランチでは先に main を取り込む。

## 結果の読み方

```sh
gh run list -R ideo-plus/fraktor-rs --workflow ci.yml --branch probe/123-example-red --event workflow_dispatch -L 1 --json url,headSha,conclusion
```

run 名は `CI branch run <ブランチ> <SHA> jobs=<jobs>` になる。落ちたときは `gh run view <id> --log-failed` で、狙った試験が狙った理由で落ちたかを確かめる。

PR の run とは次の点が違う。

- 試験するのはブランチの先端である。main との試験用マージは作らない。
- PR だけのステップ（試験用マージの親の検査、公開 API の追加の一覧）は飛ばす。
- 必須チェック（Fraktor CI Gate、Quint Verify Gate、Check unresolved comments）は出さない。出すのは main-pr-ci.yml・quint-verify.yml・review-thread-resolution.yml で、どれも手動の ci.yml では動かない。手動の結果は、PR とマージキューの判定に数えない。
