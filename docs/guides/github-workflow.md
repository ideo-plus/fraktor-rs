# Issue・PR・CI・マージキュー・ローカル検査の作法

`fraktor-rs` リポジトリにおける GitHub 運用（Issue・PR・レビュー・CI・マージキュー）とローカル検査の共通規約をまとめる。
強制チェックの一覧と `scripts/check_pr.sh` の動作仕様は [AGENTS.md](../../AGENTS.md) を正本とする。

## 1. Issue の作成と管理

- **テンプレート厳守**：
  - 不具合は [.github/ISSUE_TEMPLATE/bug_report.md](../../.github/ISSUE_TEMPLATE/bug_report.md) の見出し（`起票のきっかけ`／`再現手順`／`期待される動作`／`実際の動作`／`影響範囲`／`受け入れ条件`／`やらないこと`／`検証方法・完了の証拠`／`制約`／`未然に防げなかった理由（シフトレフト）`）を、この名前と順で使う。
  - 機能追加・改善・試験・設計・文書は [.github/ISSUE_TEMPLATE/enhancement_request.md](../../.github/ISSUE_TEMPLATE/enhancement_request.md) の見出し（`起票のきっかけ`／`背景・目的`／`受け入れ条件`／`やらないこと`／`検証方法・完了の証拠`／`制約`）を、この名前と順で使う。
  - 独自の見出しに置き換えない。書く内容が無い見出しは「（なし）」とする。起票後に `gh issue view` で見出しを確認する。
  - 出どころ：オーナー（2026-12-05「issueはテンプレートに沿って作れ。以後」、2026-12-06「issue作るときにテンプレートを無視しないで」）
- **ラベル必須**：
  - 不具合は `bug` と `severity:critical` / `severity:major` / `severity:minor` を付ける。`regression` は「前に正しく動いていたものを壊した」場合のみに付け、初回移植のずれには付けない。
  - その他は `test`（試験・MBT・負の対照・RED）、`ci`、`architecture`（crate 構造・依存の向き）、`enhancement`、`documentation`、`question`、`ledger-*` など既存のラベルを必ず付ける。
  - 出どころ：オーナー（2026-12-04「gh issueはちゃんとラベルつけてね」）、元帥（2026-11-29、項目762）
- **マイルストーン必須**：
  - `2: actor（classic）の Pekko 互換`（actor の移植・bug・MBT）
  - `3: 基盤：crate 構造・CI・検証の仕組み`（crate 構造・CI・検証基盤・文書）
  - `4: actor-typed の Pekko 互換`
  - `gh issue create --milestone <題>` または `gh issue edit <N> --milestone <題>` で付与する。
  - 出どころ：オーナー（2026-12-05「gh issueにマイルストーンがないな。作ってほしい」）
- **着手前の Issue 照合と積み残しの切り出し**：
  - CI や設定の変更であっても着手前に対応する GitHub Issue を照合し、無ければ起票して PR 本文に `Closes #<N>` を書く。
  - PR で直しきれないもの・範囲外・後回しにしたレビュー指摘・未測の確認は、その都度 GitHub Issue を作成し（再現条件・残す検査・元 PR への `Refs`）、メモだけに残して終わりにしない。
  - 出どころ：元帥（2026-12-03、#711）、オーナー（2026-12-04「積み残しが発生するならissue作って」）
- **リンク表記**：
  - PR や issue に言及するときは番号だけでなく開けるリンクを付ける（例：`[ideo-plus/fraktor-rs#123](https://github.com/ideo-plus/fraktor-rs/pull/123)`）。
  - 出どころ：オーナー（2026-11-25）

## 2. PR の作成・言語・コミット

- **日本語原則**：
  - PR のタイトル・見出し・説明・ドラフト・コメント・レビュー・返信は日本語で書く（コード識別子・コマンド・出力・URL・原文引用は元の表記のまま）。見出しは「変更の理由」「変更内容」「検証」「影響範囲」などを使い、`Why`・`What changed`・`Verification`・`Blast Radius` 等の英文固定見出しを使わない。
  - なお Rust の doc コメント（`///`・`//!`）は英語（`syn-check` `rustdoc`）。
  - 出どころ：オーナー（2026-11-28「日本語にしろ」、2026-12-04、元帥項目1874）
- **PR の目的と draft**：
  - PR はマージするためだけに作る。検証（probe・RED・計測・試験）のための PR は作らない。
  - マージされて困る変更や保留中の PR は draft のままにし、ready（draft 解除）にしない。
  - 出どころ：オーナー（2026-12-04「マージされて困るものは、draft解除するな」「検証のためにPRを使うな」）
- **本文は `gh pr create` 時点で書き切る**：
  - PR 作成後に本文を編集すると、CI の起動や必須チェックの rollup に影響することがある（#1210・#1221・#1251）。修正が必要なら次の push の前に行い、CI が緑になった後に本文を触らない。編集によって CI が始まらなくなった場合は、本文を触らず新しい HEAD を 1 回 push する。
  - 出どころ：開発記録（2026-11-28・2026-12-05、#785・#1210・#1221）
- **コミットメッセージとコードコメント**：
  - コミットメッセージでは issue 番号を `(#N)` の形にし、`Closes` 等の閉じる語を付けない（閉じる指定は PR 本文の `Closes #<N>` に書く）。
  - レビューの経過はコードのコメントに書かず、設計文書または PR に書く。
  - 出どころ：開発規約（`AGENTS.md`・`.takt/workflows/rules/fraktor-coding-rules.md`）
- **push はまとめて 1 回**：
  - 細切れに push せず、修正をまとめて 1 回で push する。起票前・push 前に最新 `origin/main` との競合を `git merge-tree` で確認する。
  - 出どころ：副元帥（2026-11-27）、開発規約（2026-12-05）

## 3. レビュー対応とスレッド解決

機械検査の詳細は [AGENTS.md](../../AGENTS.md)（`scripts/check_thread_fix_commits.py`）を正本とする。

- **順序は「直す → 検査 → push → 返信して解決」**：
  - 修正を push する前にスレッドを解決すると、`Check unresolved comments` が通って古い HEAD のままマージキューに入り、修正が漏れた状態で squash される（#1258・#1298・#1321）。必ず push してから返信・解決する。
  - 出どころ：開発事故からの再発防止（2026-12-06、#1340）
- **解決するスレッドへの返信形式**：
  - 直した場合：`対応済み`（または `対応しました`・`対処しました`・`修正済み`・`修正しました`・`直しました`）で始め、push 済みの修正コミットの SHA を書く（例：`対応済み：remove_key は write の中で値を複製してから消す（1f667e72d）。`）。ほかの語で直しを主張しない。
  - 直さない・別 issue 切り出し・誤検出の場合：`確認しました` で始め、上記の 6 語で始めない（例：`確認しました（別 issue）：#1450 に切り出した。`）。
  - 出どころ：CI 導入（2026-12-07、項目2226・#1484、`scripts/check_thread_fix_commits.py`）
- **ボットの要約・トップレベルコメントへの返信と RTR 再評価**：
  - CodeRabbit・Cursor Bugbot 等のレビュー要約やトップレベルコメントにも、`対応済み：` など承認の語で始まる返信を付ける（`対応しない` で始めると数えられず `Check unresolved comments` が落ちる）。
  - `review-thread-resolution.yml` は `issue_comment` では起動しないため、トップレベルへの返信は `gh pr review <N> --comment --body '対応済み：...'` を使う。誤って通常のコメントで返した場合や、スレッドを解決した直後は、`gh workflow run review-thread-resolution.yml -f pr_number=<N>` を 1 回実行して再評価を起こす。
  - ボットのコメントを削除して関門を通すことは禁止。
  - 出どころ：開発記録・元帥・副元帥（2026-11-26・2026-12-05・2026-12-06、#1169・#1204）

## 4. CI・ブランチ CI・probe ブランチ・API 制限

- **必須チェック失敗時の即応**：
  - 必須チェック（`Fraktor CI Gate`・`Quint Verify Gate`・`Check unresolved comments`）が 1 つでも失敗したら、他のチェック完了を待たずにログを確認して修正に着手する。
  - 出どころ：オーナー（2026-11-26、PR #222）
- **probe ブランチとブランチ CI**：
  - 既存のブランチ CI 手順は [docs/design/ci-branch-run.md](../design/ci-branch-run.md) に定義されているが、その後のオーナー指示（2026-12-05）により、修正前の RED 確認のためだけの `probe/*` ブランチは原則作らない。試験がバグを捕まえることは同じ PR 内の負の対照（壊した版を退ける）で示し、検証は PR の CI に任せる（`docs/design/ci-branch-run.md` の `probe/*` 手順との差異は整理待ち）。
  - やむを得ず PR 前にブランチ CI（`gh workflow run ci.yml --ref <ブランチ>`）を使う場合は原則 `jobs=all` にせず、確認したい 1 ジョブだけに `-f jobs=<ジョブ名>` で絞り、同じブランチで同じ `jobs` を再実行した古い run は最新を残して取り消す（異なる `jobs` の run は取り消さない）。ただし、crate 分割等で `scripts/compare_test_runs.py` による試験一覧比較を行う場合は [docs/design/ci-branch-run.md](../design/ci-branch-run.md) に従い `jobs=all` を使う。
  - 用済みの `probe/*` ブランチは、関連 PR のマージ後に `gh api -X DELETE repos/ideo-plus/fraktor-rs/git/refs/heads/<ブランチ>` で削除する。
  - 出どころ：オーナー（2026-12-05「probeなしでもCIがあるでしょ」「probe/*ブランチ 用済みは破棄してね」）、開発記録（2026-12-05）、`docs/design/ci-branch-run.md`
- **GitHub API レート制限対策**：
  - `gh pr checks --watch` や `gh run watch` の監視間隔は 120 秒以上にする（既定の 10 秒で使わない）。
  - 短い間隔のループで `gh` を呼ばない。まとめて取得できる情報は GraphQL で読む。
  - 403（rate limit）が出たら `gh api rate_limit` で reset 時刻を確認し、その時刻まで再試行しない。
  - 出どころ：開発記録（2026-12-05、REST 上限 5000/時 枯渇の再発防止）

## 5. マージキューと auto-merge

- **auto-merge を外さない**：
  - 本番 PR は作成後すぐ `gh pr merge <N> --auto --squash` を入れる（緑になるのを待たない）。
  - 保留・待機・停止の指示があっても `gh pr merge --disable-auto` で auto-merge を外さない。
  - 出どころ：オーナー（2026-12-04「auto-merge OFFするな」）
- **`main` 取り込みの基準**：
  - マージキューがキュー投入時点の `main` と合わせて `merge_group` CI を流すため、`main` が進んだだけでは PR に `main` を取り込まない。取り込むのは競合（`DIRTY`・`UNMERGEABLE`）が出たときのみ。
  - 出どころ：元帥（2026-12-06 `msg_f8800f2a14f5`）
- **キュー内で競合（`UNMERGEABLE`）したときの直し方**：
  1. 先行 PR の失敗による一時的な `UNMERGEABLE` もあるため、まず `git merge-tree` で `origin/main` と本当に競合しているか確認する。
  2. キューにいる間は push が拒否されるため、GraphQL の `dequeuePullRequest` で外す（直すための dequeue は auto-merge を外す禁止の対象外）。
  3. 最新の `origin/main` を取り込んで競合を解消し（`docs/design/issue-206-file-origin.tsv` は `main` 側を採る）、検査を通して 1 回 push する。
  4. 直ちに `gh pr merge <N> --auto --squash` を入れ直し、キューに戻ったことを `gh pr view` で確認する。
  - 出どころ：開発記録（2026-12-06、#1297・#1320）

## 6. ローカル検査と作業環境の衛生

- **PR 前のローカル検査**：
  - PR 作成前と競合解消後に `scripts/check_pr.sh`（または `heavy-queue-remote-check`）を通す。`main` を取り込んだだけでは流し直さない。
  - 実行方法・`heavy-queue`・`heavy-queue-remote-check` の仕様は [AGENTS.md](../../AGENTS.md) を正本とする。
  - `bug` を閉じる PR の検査で優先枠を使う場合は `heavy-queue-remote-check --priority bug:#<閉じる issue>` を使う（`heavy-queue run` で包まない。包むと Mac の枠を占有したまま Spark を待ち、フォールバック時などに止まる `j5ik2o/heavy-queue#8` の原因になるため）。
  - 出どころ：オーナー（2026-12-05「ローカルのテストスクリプトでCIでやるようなことをチェックしてから、PR作ればいいじゃん」）、元帥（2026-12-06 `msg_f8800f2a14f5`）、項目2298（2026-12-07、#1626・#1657）
- **重い処理は `heavy-queue run` で包む**：
  - `cargo` のビルドと試験、Quint、aislop、Lean（`lake build`・Charon・Aeneas）、性能計測、ベンチ、Docker ビルドは `heavy-queue run -- <コマンド>` で実行する（計測・ベンチは `--exclusive`）。順番待ちの外で重い処理を裏で流しっぱなしにしない。
  - `heavy-queue run` の入れ子は、新しく並ばずに親の枠のまま動く。ただし通常の枠の中から `--exclusive` を付けて呼ぶとエラーになるため、`--exclusive` が必要な処理は外側の `heavy-queue run` に付ける（また `env -i` 等で環境変数 `HEAVY_QUEUE_HELD` が引き継がれないと親の枠を使えず並び直してデッドロックし得る）。`heavy-queue-remote-check` を `heavy-queue run` の中で呼んではいけない件（`j5ik2o/heavy-queue#8`）とは別の挙動である。
  - 待機が長時間になる場合は `nohup ... > <ログ> 2>&1 &` で切り離して流し、停止するときは自分が起動した PID のみを指定する（`pkill -f` は他の作業ツリーのプロセスを巻き込むため禁止）。
  - 出どころ：元帥・副元帥（2026-12-06 `msg_f44a958edae8`、2026-12-07）、`j5ik2o/heavy-queue`（`--help`・#8・PR #10）、事故再発防止（2026-12-03）
- **`target/` と `CARGO_TARGET_DIR`**：
  - 共有の `CARGO_TARGET_DIR` は使わず（`unset CARGO_TARGET_DIR`）、作業ツリー内の `target/` を使う（共有すると `verify_green_test.py` 等の一時 crate に引き継がれて失敗するため）。
  - `check_pr.sh` を通して push した直後に、`rm -rf "$(git rev-parse --show-toplevel)/target"` で作業ツリーの `target/` を削除し、ディスク容量を圧迫しない。
  - 出どころ：オーナー（2026-12-05「終わったら消せばいいのでは」）、元帥（2026-12-06）
- **削除コマンドの安全策**：
  - 試し・再現・計測で一時ファイルを削除するスクリプトは、`set -euo pipefail` の下で `T=$(mktemp -d) || exit 1` を作り、`rm -rf "${T:?}/..."` のように一時ディレクトリ配下の絶対パスのみを対象にする。
  - 出どころ：副元帥（2026-11-29、`.takt/workflows/rules/fraktor-coding-rules.md`）
