# .takt/ を再び使えるようにするための棚卸し（途中経過）

状態：作業の途中で止めた記録。issue は未起票。push していない。

確かめた日：2026-12-04。takt は 0.77.0（`takt --version`）。基準のコミットは main の 4a7800b87。

## 確かめたこと

- `takt workflow doctor` は、3つのワークフローとも、利用者の全体設定のままでは落ちる。
  - 出力：`Mixed provider configuration detected: ... provider at config.yaml:provider (global)`。
  - 原因は `~/.takt/config.yaml` である。2026-12-03 12:08 に `provider: mock` と `language: en` の2行に書き換わっている。元の内容は `config.yaml.bak-*` に残る。
  - repo の外なので、今回は触っていない。直すかどうかは人間が決める。
- 全体設定を `TAKT_CONFIG_DIR` で一時ディレクトリに切り替えると、3つとも `Workflow OK` になる。中身は `language: ja` と、`~/.takt/runtime.yaml` の写しである。
  - 実行例：`TAKT_CONFIG_DIR=<一時ディレクトリ> takt workflow doctor fraktor-port-node`
- `takt workflow inspect fraktor-port-node` で、project の facet と builtin の facet がすべて解決することを確かめた。builtin の facet は research-digger、mini-core、development-core-write-tests、testing-review、loop-monitor-reviewers-fix などである。
- `takt prompt <workflow>` は Phase 3 で `reportContent is required for report-based judgment` を出して止まる。builtin の default と mini-core も同じなので、プレビューの制限であり repo の不具合ではない。
- Rust をビルドする段（verify_red、verify_green、mini-core の implement）は走らせていない。ローカルの Rust ビルドは停止中である。

## ファイルの一覧と食い違い

| ファイル | 役割 | 今のリポジトリや takt 0.77.0 との食い違い |
|---|---|---|
| `.takt/.gitignore` | 版管理する範囲を許可リストで決める | 無し。ただし `steps/`、`facets/personas/`、`facets/policies/` は、許可はあるが実体が無い |
| `.takt/config.yaml` | project 設定。言語、同時数、system コマンドと prepare の許可、rate limit の切替先、merge.workflow、manager.workflows を持つ | コメントの日付と経緯（2026-11-13、issue #34）が古い。0.77.0 の設定の形で読めるかは、doctor が通るところまでしか確かめていない |
| `.takt/runtime.yaml` | provider の profile と assignment を持つ。既定は interim-ollama | 暫定の assignment（interim-claude、interim-ollama）と、codex の上限（2026-11-17 に回復の見込み）のコメントが古い。opencode のモデル名（dgx/deepseek-v4.1-flash、ollama/glm-5.3:cloud、ollama/kimi-k3:cloud）が今も使えるかは未確認 |
| `.takt/workflows/fraktor-porting-ng.yaml` | ゴール単位の親ワークフロー。fraktor-port-node を呼んで、ゴールの完了まで繰り返す | doctor は通る。参照先の docs/decisions/takt-workflow-design.md、tools/pekko-source/prepare_pekko_source.sh、ledger/tools/goal_complete_gate.py はある |
| `.takt/workflows/fraktor-port-node.yaml` | ノード1件の移植。triage、port-test、verify_red、develop（mini-core）、verify_green、equivalence-review、ledger-update の順に進む | doctor は通る。ledger/tools の参照先（verify_red.py、verify_green.py、save_port_test_response.py、record_already_green.py、rollup.py、pekko_baseline.py）はある。停止中の分岐（rust_build_paused、#817）は入っている |
| `.takt/workflows/merge-review-fix-simple-thread-gate.yaml` | takt merge 用。builtin を写し、未解決のレビュースレッドが 0 件のときだけ merge に進む関門を足したもの | 元は 0.75.0 の builtin である。0.77.0 の builtin は、同期に成功したら push に進み、レビューは AI が競合を解いたときだけ行う形に変わった。mergeResyncBudget の式も `maxSteps * max(2, concurrency-1)` に変わった（taskWorkflowExecution.js:99）ので、max_steps 86 の根拠（75 + 10 + 1）が古い。merge_pr は `gh pr merge <url> --<method>` で直にマージする（dist/infra/github/pr.js:1189）。今の main の Merge Queue と auto-merge に合うかは未照合 |
| `.takt/workflows/rules/fraktor-coding-rules.md` | syn チェッカーの規則の要約。workflow 全体の rule として全文がプロンプトに載る | 新しい強制手段が載っていない。check_src_hygiene.py（`let _ =`、レビューの経過の語句、素の allow、kernel から adaptor を名指ししない）、tools/no-test-support-verify、tools/no-std-reentry-verify が該当する。cfg-std-forbid に「no_std の要否は未決定」と「#[cfg(test)] は対象外」とあるが、今は製品コードの cfg(test) を禁止している。port-adaptor-boundary が #931 の crate 分割より前の書き方である |
| `.takt/facets/knowledge/fraktor-porting-rules.md` | 移植の規約の要約。2,000 字の予算は tools/takt-facets/knowledge_budget_test.py が守る | 「各クレートは kernel と adaptor（std 実装）に分ける」が #931 の目標（fraktor-actor-port、kernel、adaptor-std、adaptor-tokio、バンドルの fraktor-actor）と食い違う。予算に余白が少ないので、学びの追記先には向かない |
| `.takt/facets/instructions/fraktor-triage.md` | triage の手順 | 大きな食い違いは見ていない。細かい照合は未了 |
| `.takt/facets/instructions/fraktor-port-test.md` | port-test の差分（write-tests-first を継承） | 試験の置き場と cfg(test) の禁止、ファイルを動かすときの compare_test_runs.py との照合は未照合 |
| `.takt/facets/instructions/fraktor-classify-red.md` | verify_red が分類できないときの判断 | 未照合 |
| `.takt/facets/instructions/fraktor-review-equivalence.md` | 等価性レビューの差分（testing-review を継承） | 未照合 |
| `.takt/facets/instructions/fraktor-ledger-update.md` | 台帳の更新と完了の判定 | 未照合 |
| `.takt/facets/instructions/fraktor-loop-judge.md` | develop と equivalence-review の loop judge | 未照合 |
| `.takt/facets/instructions/fraktor-verify-red-loop-judge.md` | port-test と verify_red の loop judge | 未照合 |
| `.takt/facets/instructions/fraktor-verify-green-loop-judge.md` | develop と verify_green の loop judge | 未照合 |
| `.takt/facets/instructions/fraktor-goal-complete-loop-judge.md` | 完了関門の loop judge | 未照合 |
| `.takt/facets/output-contracts/triage-report.md` | triage の報告の形 | 未照合 |
| `.takt/facets/output-contracts/equivalence-review.md` | 等価性レビューの報告の形 | 未照合 |
| `.takt/facets/output-contracts/ledger-report.md` | 台帳更新の報告の形 | 未照合 |
| `.takt/facets/output-contracts/verify-report.md` | 検証の報告の形 | 未照合 |

## 次にやること

1. 対象と完了の条件を書いた issue を立てる（ラベルは documentation と enhancement）。
2. merge の段を照合する。merge_pr が直にマージする実装（pr.js:1189 付近）と、Merge Queue、必須チェック（Fraktor CI Gate、Quint Verify Gate、Check unresolved comments）、auto-merge の運用を、takt 0.77.0 のソースで比べる。until: merge は残す前提で、MERGED と閉じる issue の CLOSED の確認まで含む形を決める。
3. merge ワークフローに 0.77.0 の builtin の差分を取り込み、max_steps を新しい式で見直す。
4. 規則の要約と移植の規約を、#931 の crate の構成と、今の強制手段に合わせる。
5. 学びを反映する。一次資料（fraktor-migration-intake、bugfix-common、931-stage-common、orca-work-principles、ci-branch-run、issue-931-crate-split、pekko-differences、AGENTS.md）で要約を照合する。knowledge は 2,000 字の予算があるので、置き場は別に設ける（policy か workflow の rule）。
6. 残りの instruction と output-contract を照合する。
7. doctor（`TAKT_CONFIG_DIR` で切り替えたもの）と、knowledge_budget_test.py、review_threads_gate_test.py を流す。
8. 反映しないものは、理由と一緒に PR に書く。

## 再開の地点（2 回目の停止、2026-12-04）

issue は #1009（documentation、enhancement）。`.takt/` と `tools/merge-gate/` は、まだ編集していない。`tools/merge-gate/merge_queue_gate.py` は未着手で、下の設計まで決めてある。範囲の外に置くことは、中将から4つの条件つきで承認を得た（msg_e74fafb68379）。

- Python だけで書く。
- 試験で本物の PR をキューに入れない。gh の応答は、記録したものか差し替えで与える。
- キュー待ち、キューから外れた、失敗は、どれも完了にしない。
- 範囲の外に置く理由を、PR の本文に書く。

### takt 0.77.0 のソース（v0.77.0 = ea758d8c7）で確かめたこと

- `takt_merge_goal_pr` の `until` は引数である（`src/features/manager/mergeGoalPr.ts`）。`until: merge` は `merge.workflow` を、`until: prepare` は `merge.prepare_workflow` を走らせる。後者の既定は `merge-prepare` で、マージはしない。
- workflow が終わると、takt は `fetchPrStatus` を引き直す（`src/features/merge/index.ts:432-436`）。成功で終わっても MERGED でなければ、結果は `prepared` になる。だから、キューの待ちは workflow の中、COMPLETE の前に置く。
- `merge_pr` は `gh pr merge <url> --squash --match-head-commit <HEAD>` を呼ぶ（`src/infra/github/pr.ts:1764`）。goal の PR では `--delete-branch` を付けない。Merge Queue のある main では、gh は直接マージせずにキューへ入れる。そのため、今の写しは「TAKT merged this PR」とコメントしたうえで、`prepared` で終わる。
- `wait` は、毎回すべての `system_inputs` を引き直す（`SystemStepExecutor.ts` の `acquireInputs`）。キューへの投入は、`wait` の無い別の段に置く。
- `command` 入力は、文字列の埋め込みをしない。`json` は、終了コードが 0 のときだけ付く（`system-command-input.ts`）。
- `when()` の `&&` と `||` は短絡する（`when-evaluator.ts`）。ただし、無い鍵を読むと失敗する。
- `pr_status` は `merged` を持つが、キューの状態と Closes の対象は持たない。
- `doctor` と `inspect` は、ローダーを呼ぶだけで、daemon もタスクも起動しない（`src/app/cli/program.ts` の preAction、`features/workflowAuthoring/doctor.ts`）。`TAKT_CONFIG_DIR` で、全体設定の場所が変わる（`src/infra/config/paths.ts:45`）。
- policy と knowledge の本文の上限は、今も 2,000 字である（`InstructionBuilder.ts:28`）。`workflows/rules/` の rule は全文が載るが、届くのは `all_steps.rules` で宣言した workflow だけである。
- 0.77.0 の builtin `merge-review-fix-simple` では、同期に成功したら push へ進む。review は、AI が競合を解いたときだけ行う。builtin の名前のときだけ、予算として `maxSteps * max(2, concurrency-1)` が足される（`taskWorkflowExecution.js:99`）。

### GitHub で確かめたこと（読み取りだけ）

- リポジトリは ideo-plus/fraktor-rs である。`deleteBranchOnMerge` は false。main の ruleset に、merge_queue（SQUASH、ALLGREEN、check_response_timeout 60 分）がある。
- キューに入った PR は、`autoMergeRequest: null` で、`mergeQueueEntry` を持つ（#1005、#1006 で `AWAITING_CHECKS`）。マージされた PR は、`state: MERGED` になり、Closes の対象が CLOSED になる（#1003 で #987、#988、#989）。

### merge_queue_gate.py の設計（未実装）

- サブコマンドは2つ。
  - `enqueue`：clone の HEAD から open の PR を特定する。`review_threads_gate.resolve_target` に `state` の引数を足して使う。そのうえで、`gh pr merge <N> --repo o/n --auto --squash --match-head-commit <HEAD>` を呼ぶ。gh が失敗しても、状態を読んで、auto-merge が有効か、キューに入っているか、MERGED なら、投入済みとして扱う（冪等）。終了コードは、成功で 0（JSON は `pr_number`、`head_sha`、`enqueued`）、失敗で 1（理由は stderr）。
  - `status`：`gh pr list --state all --head <branch>` を引き、HEAD の oid が一致する PR を1件に決める。GraphQL で、`state`、`autoMergeRequest`、`mergeQueueEntry{state}`、`closingIssuesReferences{number state}` を1回だけ取る。取れたかどうかによらず、いつも終了コード 0 で、鍵のそろった JSON を出す。鍵は `pr_number`、`phase`、`pr_state`、`auto_merge`、`queue_state`、`closing_issues`、`open_closing_issues`、`reason` である。
- `phase` の分け方（純粋な関数にして、記録した応答で試験する）
  - MERGED で、Closes の対象がすべて CLOSED → `done`。対象が無いときも `done` にし、PR の本文にその扱いを書く。
  - MERGED だが、まだ OPEN の対象がある → `waiting`。
  - OPEN で、`mergeQueueEntry` か `autoMergeRequest` がある → `waiting`。
  - OPEN で両方が無い（キューから外れた、auto-merge が外れた）→ `stopped`。
  - CLOSED（マージされずに閉じた）→ `stopped`。
  - 取得に失敗した → `unknown`（待ち続ける）。
- 試験の `merge_queue_gate_test.py` は、`review_threads_gate_test.py` と同じ形にする（gh と git を差し替える）。#1003（`done`）、#1005（`waiting`）、#995（`stopped`）の、記録した応答を使う。

### merge-review-fix-simple-thread-gate.yaml の作り直し（未実装）

- 0.77.0 の builtin を写し直す。冒頭のコメントで、builtin との差分を次の (a)〜(h) だけと宣言する。
  - (a) name と description。
  - (b) 冒頭のコメント。
  - (c) max_steps を 227 にする。75 + 75 × 2（concurrency 2 のときの予算）+ 2（関門と待ちの段）。concurrency を 4 以上にするなら見直す。
  - (d) wait_ci の最後の規則を check_review_threads へ向ける。
  - (e) check_review_threads と unresolved_review_threads を足す（今と同じ）。
  - (f) merge の段を、`merge_queue_gate.py enqueue` の command に替える。そのあとに、`wait_merge_queue` を置く。`status` を引き直し、`interval_ms` は 120000、`max_retries` は 90（3 時間）にする。`until` は `when(exit_code != 0 || phase == "done" || phase == "stopped")` にする。そのあとに、`merge_queue_unfinished` を置く（日本語のコメントを残して ABORT する。auto-merge は外さない）。merge_failed の本文は、enqueue の stderr を出す形にする。
  - (g) merged のコメントを、日本語で「MERGED と Closes の対象の CLOSED を確かめた」にする。
  - (h) `all_steps.rules` に `fraktor-coding-rules` を足す。CI の修正の段と、子の review-fix-simple にも規則が届くようにするためである。doctor で受け付けられるかを確かめる。
- 影響範囲に、review が AI による競合の解消の後だけになったことを書く。

### 学びの置き場（決めた方針）

- コードの決まりは、`workflows/rules/fraktor-coding-rules.md` の1か所にまとめる。全文がプロンプトに載る。
  - Port & Adaptor の今の構成と目標。今の crates/ は fraktor-actor、fraktor-actor-port、fraktor-testkit の3つ。目標は issue-931 §6。
  - cfg(test) の禁止。オーナーの裁定（2026-12-04）。tests-location の項に書き足す。許すのは、試験ファイルを指す宣言と、crate の根の試験用の `extern crate std;` だけ。抑制もしない。検査器は #995 で直しているが、まだ draft である。
  - src の衛生（check_src_hygiene.py）。
  - 秘密に見える値を文字のまま置かない。
  - ライセンスのヘッダー。
  - 試験を動かすときの compare_test_runs.py。
  - 状態と順序の変更の Quint と MBT（1:1、変異ごとに最初の食い違いを名指す、修正前に落ちる、各 action に届く）。
  - mktemp と、並列は4本まで。
- 移植の規約（knowledge、2,000 字以内）には、次を入れる。
  - 原典の読み方（`git -C ~/Sources/github.com/j5ik2o/pekko show v2.0.0:<path>`）。
  - 一時的なずれは、issue を立て、`docs/pekko-differences.md` に足してから入れる。
  - crate の構成の行を直す。
  - 直したら `knowledge_budget_test.py` を流す。
- 反映しないもの（PR に理由を書く）
  - PR の題と見出し、issue のラベル、コミットの (#N)：PR、issue、コミットは takt と人が作る。step の agent は作らない。
  - 大きな仕事の分け方：ゴールを立てる側の判断である。
  - probe のブランチ：Rust の検証は、停止中の分岐で ABORT する。
  - Orca に固有の手順。
  - builtin の default と simple には rule が届かない。この欠けは、反映しないものとして書く。

### 次にやること

1. `merge_queue_gate.py` と試験を書き、流す。`review_threads_gate_test.py` も流す。
2. merge の workflow を作り直し、`TAKT_CONFIG_DIR` で隔離した、自前の最小の全体設定で doctor を流す（`~/.takt/runtime.yaml` の写しは使わない）。
3. rules、knowledge、config.yaml、runtime.yaml のコメント、`docs/decisions/takt-workflow-design.md` の merge の記述を直す。
4. この棚卸しを最終の形に直す（停止の記録を外し、機械に固有の発見は中将への報告へ回す）。
5. main を取り込み、push を1回にまとめる。PR は Closes #1009 で、すぐ auto-merge を入れる。CI、レビュー、MERGED、#1009 の CLOSED まで受け持つ。
