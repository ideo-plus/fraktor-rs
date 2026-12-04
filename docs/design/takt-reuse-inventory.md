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
