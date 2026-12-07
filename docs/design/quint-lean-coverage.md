# Quint の不変条件・遷移と Lean の定理の対応表（Quint → Lean 棚卸し）

- 作成日：2026-12-07。基準コミット：`origin/main`（`789d6352b`）。
- 位置づけ：`docs/design/verification-chain.md` の「Quint の不変条件と Lean の定理の対応表（未作成）」に当たる正本。
- 向き：**Quint → Lean**（振る舞いのマスターは Quint であり、CI の `Quint Verify` を通っている `.qnt` の不変条件と遷移関係から Lean の命題へ翻訳する）。
- 数え方の台本：`scripts/quint_lean_inventory.py`（本表の件数・一覧はすべて台本の出力から機械集計しており、手数えはしていない）。

## 1. 集計サマリ（台本出力より自動集計）

### 1.1 リポジトリ全体の `.qnt` と `tools/lean/`

| 区分 | 件数 | 備考 |
|---|---:|---|
| リポジトリ全 `.qnt` ファイル | 100 | `git ls-files '*.qnt'` |
| うち CI `Quint Verify` 対象（`quint-verify/*.json`） | 56 | **本対応表の起点（Quint → Lean 翻訳対象）** |
| うち `crates/*/specs/*.qnt`（`quint-check-specs.sh` のみ、未登録） | 38 | 型検査・`run`・短シミュレーションのみ。第5節に一覧 |
| うち `docs/design/**/*.qnt`（設計用、CI 未登録） | 6 | 第5節に一覧 |
| Quint Verify 56本の葉不変条件（`val`、`temporal` 含む） | 238 | `temporal` は 0 件 |
| Quint Verify 56本の `action` 総数 | 724 | うちドメイン遷移 427 件（残りは `init` / `step` / `bug*` 負の対照 / 補助 `action`） |
| 全 100 本の葉不変条件 / `action` 総数 | 418 / 1289 | `temporal` は 0 件 |
| `tools/lean/` の `theorem` / `lemma` 総数 | 145 | `.qnt` 由来 3 件（＋補助補題 5 件）、**マスター外 137 件** |

### 1.2 分類件数（Quint Verify 56本の葉不変条件 238件・ドメイン遷移 427件）

- **L**：Lean の定理がある（かつ `.qnt` からの翻訳であるかを確認済み）
- **P**：純粋な判定の性質で、Lean で証明すべきだがまだ無い（Aeneas で抜く Rust 関数を記載）
- **M**：並行・順序・寿命の性質で、Quint と MBT が受け持つ（Lean に向かない理由を記載）
- **?**：判断がつかない（理由を記載）

- 基準値：`P 基準値: 244`（不変条件 112・遷移 132。超えると CI が落ちる。Lean 証明追加で `P` を `L` へ移したら同じ PR で下げる）

| 分類 | 葉不変条件（238件） | ドメイン遷移 action（427件） | 合計（665件） |
|---|---:|---:|---:|
| **L** | 4 | 1 | 5 |
| **P** | 112 | 132 | 244 |
| **M** | 118 | 289 | 407 |
| **?** | 4 | 5 | 9 |
| 合計 | 238 | 427 | 665 |

### 1.3 P（Lean で証明すべき未着手項目）と項目2312（J1〜J8）の照合

項目2312（`work/reports/domain-model-ranking-20261207.md`）の bug 効き目順位 J1〜J8 と、Quint Verify 済みの P 項目を照合した。

| 項目2312順位 | 判定束 | Quint Verify 済み `.qnt`（P を含むもの） | P 不変条件 | P 遷移 | 備考（項目2312との差） |
|---|---|---|---:|---:|---|
| 1位 | J2 監督（再起動許可と戦略選び） | `death_pact_supervision.qnt`, `escalate_supervision.qnt`, `failure_cause.qnt`, `pool_routee_supervision.qnt`, `post_restart_supervision.qnt` | 9 | 12 | 最重要。`RestartHistory::request_permission` と `choose_decision` が4本の QV `.qnt` に対応 |
| 2位 | J5 ask の始め方と返信の完了 | `ask_pipe_timeout.qnt`, `ask_reply.qnt`, `pipe_to_and_forward.qnt`, `scatter_gather_reply.qnt` | 10 | 17 | `ask_reply` / `pipe_to_and_forward` / `scatter_gather_reply` も QV 登録済み（`ask_start` は未 QV 登録） |
| 3位 | J4 タイマ期限の上限と wheel の期限 | `actor_timers.qnt`, `executor_timer_deadline.qnt`, `receive_timeout.qnt`, `repeating_message_scheduler.qnt` | 14 | 18 | `actor_timers` / `executor_timer_deadline` / `repeating_message_scheduler` も QV 登録済み |
| 4位 | J1 FSM タイマの印・終了・遷移 | `fsm_termination.qnt`, `fsm_timing.qnt`, `fsm_transition.qnt` | 19 | 23 | `fsm_timing.qnt` も QV 登録済み |
| 5位 | J7 断られた封筒の行き先と mailbox 状態語 | `closed_mailbox_routing.qnt`, `control_aware_mailbox.qnt`, `mailbox_dead_letter_routing.qnt` | 11 | 10 | `control_aware_mailbox.qnt` も QV 登録済み |
| 6位 | J3 子の表と停止待ち | （なし） | 0 | 0 | QV 済みの `top_level_attach.qnt` はライフサイクル主体のため M（`actor_termination`/`constructor_children` は未 QV 登録） |
| 7位 | J6 パス・名前・UID 照合 | `selection_incarnation.qnt` | 4 | 3 | `selection_incarnation.qnt` が QV 済み（`UidSelector`/`SingleChild` は #1638 で抽出・#1666 で原典直訳の Lean 証明済みだが `.qnt` 由来ではない） |
| 8位 | J8 子と購読者の順（全順序） | `actor_event_bus_order.qnt`, `listeners_order.qnt` | 4 | 7 | `actor_event_bus_order.qnt`・`listeners_order.qnt` が QV 済み |
| 順位外 | - J1〜J8 外の純粋状態機械（`hot_swap`, `dead_letter_listener`, `stash_buffer`, `bounded_stash`, `watch_with_registration`, `receive_while`, `test_latch`, `watch_handle`, `token_bucket` 残り） | `stash_buffer.qnt`, `bounded_stash.qnt`, `dead_letter_listener.qnt`, `death_watch_debug.qnt`, `hot_swap.qnt`, `token_bucket.qnt`, `watch_with_registration.qnt`, `receive_while.qnt`, `test_latch.qnt`, `watch_handle.qnt` | 41 | 42 | 純粋 ADT / 状態機械として Aeneas 適合度は高いが、bug 件数は J1〜J8 より少ない |

## 2. Quint Verify 対象 56 本の全体一覧（起点）

| # | `.qnt` ファイル | Quint Verify | 検証対象 `main` / `invariant` | 葉不変条件 (L/P/M/?) | 遷移 action (L/P/M/?) | 項目2312 | 対象 Rust 実装 / 役割 |
|---:|---|---|---|---|---|---|---|
| 1 | `crates/fraktor-actor-typed/specs/stash_buffer.qnt` | 対象（CI通過） | `stash_buffer` / `invariant` | 4 (0/4/0/0) | 4 (0/4/0/0) | - | `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`try_stash`, `clear`, `unstash_all`) |
| 2 | `crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt` | 対象（CI通過） | `stash_buffer_lending` / `invariant` | 3 (0/0/0/3) | 5 (0/0/0/5) | - | `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`head`, `for_each`, `exists`) |
| 3 | `crates/fraktor-actor/specs/actor_event_bus_order.qnt` | 対象（CI通過） | `actor_event_bus_order` / `invariant` | 3 (0/3/0/0) | 5 (0/5/0/0) | J8 | `crates/fraktor-actor-kernel/src/kernel/event/actor_event_bus.rs` (`add`, `remove`, `dissociate`) と `ActorRef::cmp` |
| 4 | `crates/fraktor-actor/specs/actor_system_close.qnt` | 対象（CI通過） | `actor_system_close` / `invariant` | 1 (0/0/1/0) | 4 (0/0/4/0) | - | close 待機ループと非同期終了フック応答の並行・時間順序（Quint + MBT 受け持ち） |
| 5 | `crates/fraktor-actor/specs/actor_timers.qnt` | 対象（CI通過） | `actor_timers` / `invariant` | 8 (0/3/5/0) | 11 (0/4/7/0) | J4 | `crates/fraktor-actor-kernel/src/kernel/actor/timer_scheduler_impl.rs` (単発・繰返しタイマ世代判定とライフサイクル取消) |
| 6 | `crates/fraktor-actor/specs/ask_pipe_timeout.qnt` | 対象（CI通過） | `ask_pipe_timeout` / `invariant` | 1 (0/1/0/0) | 4 (0/4/0/0) | J5 | `crates/fraktor-actor-kernel/src/kernel/pattern/ask_protocol.rs` / `temporary_reply.rs` (`finish`, `pipe`, `time_out`) |
| 7 | `crates/fraktor-actor/specs/ask_reply.qnt` | 対象（CI通過） | `ask_reply` / `invariant` | 3 (0/3/0/0) | 5 (0/5/0/0) | J5 | `crates/fraktor-actor-kernel/src/kernel/pattern/temporary_reply.rs` (一時返信アクタの完了・重複返信無視・watch 状態遷移) |
| 8 | `crates/fraktor-actor/specs/bounded_stash.qnt` | 対象（CI通過） | `bounded_stash` / `invariant` | 4 (0/3/1/0) | 9 (0/5/4/0) | - | `crates/fraktor-actor-kernel/src/kernel/actor/` (bounded stash 状態遷移・最古溢れ判定) |
| 9 | `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` | 対象（CI通過） | `closed_mailbox_routing` / `invariant` | 2 (0/2/0/0) | 3 (0/3/0/0) | J7 | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (閉じたメールボックス宛システムメッセージ振り分け表) |
| 10 | `crates/fraktor-actor/specs/control_aware_mailbox.qnt` | 対象（CI通過） | `control_aware_mailbox` / `invariant` | 6 (0/6/0/0) | 4 (0/4/0/0) | J7 | `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs` / `bounded_control_aware_queue.rs` (制御メッセージ優先・FIFO・容量上限) |
| 11 | `crates/fraktor-actor/specs/coordinated_shutdown_system.qnt` | 対象（CI通過） | `coordinated_shutdown_system` / `invariant` | 1 (0/0/1/0) | 4 (0/0/4/0) | - | 複数フェーズとアクタ停止待ちの非同期終了調停（ライフサイクル順序のため Quint + MBT） |
| 12 | `crates/fraktor-actor/specs/dead_letter_listener.qnt` | 対象（CI通過） | `dead_letter_listener` / `invariant` | 6 (0/6/0/0) | 6 (0/5/1/0) | - | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`) |
| 13 | `crates/fraktor-actor/specs/death_pact_supervision.qnt` | 対象（CI通過） | `death_pact_supervision` / `invariant` | 5 (0/4/1/0) | 9 (0/4/5/0) | J2 | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) / `restart_history.rs` (`request_permission`) |
| 14 | `crates/fraktor-actor/specs/death_watch_debug.qnt` | 対象（CI通過） | `death_watch_debug` / `invariant` | 2 (0/1/1/0) | 5 (0/2/3/0) | - | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (watch 登録デバッグログ条件) |
| 15 | `crates/fraktor-actor/specs/dispatch_failure_reporting.qnt` | 対象（CI通過） | `dispatch_failure_reporting` / `invariant` | 1 (0/0/1/0) | 3 (0/0/3/0) | - | スレッドローカル再入ガードとパニック巻き戻し寿命（Quint + MBT 受け持ち） |
| 16 | `crates/fraktor-actor/specs/escalate_supervision.qnt` | 対象（CI通過） | `escalate_supervision` / `invariant` | 4 (0/2/2/0) | 5 (0/2/3/0) | J2 | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) |
| 17 | `crates/fraktor-actor/specs/event_stream_init.qnt` | 対象（CI通過） | `event_stream_init` / `invariant` | 9 (0/0/9/0) | 6 (0/0/6/0) | - | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） |
| 18 | `crates/fraktor-actor/specs/event_stream_unsubscriber.qnt` | 対象（CI通過） | `event_stream_unsubscriber` / `invariant` | 5 (0/0/5/0) | 13 (0/0/13/0) | - | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） |
| 19 | `crates/fraktor-actor/specs/execution_permit.qnt` | 対象（CI通過） | `execution_permit` / `invariant` | 10 (0/0/10/0) | 12 (0/0/12/0) | - | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） |
| 20 | `crates/fraktor-actor/specs/executor_timer_deadline.qnt` | 対象（CI通過） | `executor_timer_deadline` / `invariant` | 3 (0/3/0/0) | 8 (0/5/3/0) | J4 | `crates/fraktor-actor-kernel/src/kernel/scheduler/wheel_state.rs` (wheel 期限計算と短タイマ公称回数・クロック切替順序) |
| 21 | `crates/fraktor-actor/specs/failure_catcher_replacement.qnt` | 対象（CI通過） | `failure_catcher_replacement` / `invariant` | 1 (0/0/1/0) | 4 (0/0/4/0) | - | ロック外での旧 catcher の `Drop` 再入と置換順序（Quint + MBT 受け持ち） |
| 22 | `crates/fraktor-actor/specs/failure_cause.qnt` | 対象（CI通過） | `failure_cause` / `invariant` | 2 (0/1/0/1) | 7 (0/2/5/0) | J2 | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision` / `PostRestart` 原因ラップ) |
| 23 | `crates/fraktor-actor/specs/fatal_stop_unwind.qnt` | 対象（CI通過） | `fatal_stop_unwind` / `invariant` | 4 (0/0/4/0) | 7 (0/0/7/0) | - | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） |
| 24 | `crates/fraktor-actor/specs/fsm_handle_reentry.qnt` | 対象（CI通過） | `fsm_handle_reentry` / `invariant` | 2 (0/0/2/0) | 6 (0/0/6/0) | - | ロック解放後のスナップショット可視性とユーザコード再入（Quint + MBT 受け持ち） |
| 25 | `crates/fraktor-actor/specs/fsm_termination.qnt` | 対象（CI通過） | `fsm_termination` / `invariant` | 4 (0/4/0/0) | 7 (0/7/0/0) | J1 | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`) |
| 26 | `crates/fraktor-actor/specs/fsm_timing.qnt` | 対象（CI通過） | `fsm_timing` / `invariant` | 13 (0/11/2/0) | 29 (0/11/18/0) | J1 | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `fsm_timer_flush.rs` (FSM 状態/名前付きタイマの印・世代判定とライフサイクル) |
| 27 | `crates/fraktor-actor/specs/fsm_transition.qnt` | 対象（CI通過） | `fsm_transition` / `invariant` | 9 (0/4/5/0) | 9 (0/5/4/0) | J1 | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`make_transition`) |
| 28 | `crates/fraktor-actor/specs/hot_swap.qnt` | 対象（CI通過） | `hot_swap` / `invariant` | 11 (0/11/0/0) | 10 (0/10/0/0) | - | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`) |
| 29 | `crates/fraktor-actor/specs/index_reentry.qnt` | 対象（CI通過） | `index_reentry` / `invariant` | 3 (0/0/3/0) | 8 (0/0/8/0) | - | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） |
| 30 | `crates/fraktor-actor/specs/listeners_order.qnt` | 対象（CI通過） | `listeners_order` / `invariant` | 1 (0/1/0/0) | 2 (0/2/0/0) | J8 | `crates/fraktor-actor-kernel/src/kernel/actor_ref/actor_ref_value.rs` (`Ord::cmp` 全順序) |
| 31 | `crates/fraktor-actor/specs/lock_owner.qnt` | 対象（CI通過） | `lock_owner` / `invariant` | 5 (0/0/5/0) | 7 (0/0/7/0) | - | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） |
| 32 | `crates/fraktor-actor/specs/mailbox_close_drain.qnt` | 対象（CI通過） | `mailbox_close_drain` / `invariant` | 5 (0/0/5/0) | 20 (0/0/20/0) | J7 | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） |
| 33 | `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | 対象（CI通過） | `mailbox_dead_letter_routing` / `invariant` | 3 (0/3/0/0) | 5 (0/3/2/0) | J7 | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (溢れ・停止時 dead-letter 振り分け表) |
| 34 | `crates/fraktor-actor/specs/pipe_to_and_forward.qnt` | 対象（CI通過） | `pipe_to_and_forward` / `invariant` | 8 (0/4/4/0) | 9 (0/4/5/0) | J5 | `crates/fraktor-actor-kernel/src/kernel/pattern/pipe.rs` / `actor_context.rs` (`pipe_to` 成否ラップ・`forward` sender 保存とアクタ連鎖配信) |
| 35 | `crates/fraktor-actor/specs/pool_routee_supervision.qnt` | 対象（CI通過） | `pool_routee_supervision` / `invariant` | 1 (0/1/0/0) | 3 (0/3/0/0) | J2 | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`, pool supervision 方針) |
| 36 | `crates/fraktor-actor/specs/post_restart_supervision.qnt` | 対象（CI通過） | `post_restart_supervision` / `invariant` | 4 (0/1/3/0) | 10 (0/1/9/0) | J2 | `crates/fraktor-actor-kernel/src/kernel/actor_ref/uid_selector.rs` (`admits`) / `executor_value.rs` (`choose_decision`) |
| 37 | `crates/fraktor-actor/specs/receive_timeout.qnt` | 対象（CI通過） | `receive_timeout` / `invariant` | 11 (0/6/5/0) | 13 (0/6/7/0) | J4 | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械) |
| 38 | `crates/fraktor-actor/specs/repeating_message_scheduler.qnt` | 対象（CI通過） | `repeating_message_scheduler` / `invariant` | 2 (0/2/0/0) | 7 (0/3/4/0) | J4 | `crates/fraktor-actor-kernel/src/kernel/scheduler/repeat_control.rs` / `repeating_message_task.rs` (繰返し送信の停止検知後再登録禁止) |
| 39 | `crates/fraktor-actor/specs/router_select_reentry.qnt` | 対象（CI通過） | `router_select_reentry` / `invariant` | 2 (0/0/2/0) | 3 (0/0/3/0) | - | ルーティング選択時のロック外ユーザコード再入と入れ子送信（Quint + MBT 受け持ち） |
| 40 | `crates/fraktor-actor/specs/scatter_gather_reply.qnt` | 対象（CI通過） | `scatter_gather_reply` / `invariant` | 4 (0/2/2/0) | 11 (0/4/7/0) | J5 | `crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_reply.rs` (ScatterGather 返信状態遷移とタイムアウト・システム停止順序) |
| 41 | `crates/fraktor-actor/specs/selection_incarnation.qnt` | 対象（CI通過） | `selection_incarnation` / `invariant` | 4 (0/4/0/0) | 6 (0/3/3/0) | J6 | `crates/fraktor-actor-kernel/src/kernel/actor_ref/uid_selector.rs` (`admits`) / `single_child.rs` (`pick`) ※#1666 で原典直訳の ChildSelection 証明はマージ済みだが `.qnt` 由来ではない |
| 42 | `crates/fraktor-actor/specs/switch.qnt` | 対象（CI通過） | `switch` / `invariant` | 3 (0/0/3/0) | 7 (0/0/7/0) | - | 原子 `Switch` と `ReentrantMonitor` の並行排他・再入フレーム（Quint + MBT 受け持ち） |
| 43 | `crates/fraktor-actor/specs/system_replay_tail.qnt` | 対象（CI通過） | `system_replay_tail` / `invariant` | 2 (0/0/2/0) | 4 (0/0/4/0) | J7 | suspend/resume/stop によるシステムメッセージ滞留リプレイのライフサイクル順（Quint + MBT 受け持ち） |
| 44 | `crates/fraktor-actor/specs/system_scheduler_drive.qnt` | 対象（CI通過） | `system_scheduler_drive` / `invariant` | 3 (0/0/3/0) | 7 (0/0/7/0) | - | `run_one` / `run_until_idle` のスケジューラ駆動と配信ループ順序（Quint + MBT 受け持ち） |
| 45 | `crates/fraktor-actor/specs/system_termination.qnt` | 対象（CI通過） | `system_termination` / `receiveReentryInvariant` | 2 (0/0/2/0) | 21 (0/0/21/0) | - | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） |
| 46 | `crates/fraktor-actor/specs/termination_callback_end.qnt` | 対象（CI通過） | `termination_callback_end` / `invariant` | 4 (0/0/4/0) | 7 (0/0/7/0) | - | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） |
| 47 | `crates/fraktor-actor/specs/token_bucket.qnt` | 対象（CI通過） | `token_bucket` / `invariant` | 5 (4/1/0/0) | 2 (1/0/1/0) | - | `crates/fraktor-actor-kernel/src/kernel/token_bucket/token_bucket_value.rs` (`offer`, `new`, `init`) |
| 48 | `crates/fraktor-actor/specs/tokio_tick_shutdown.qnt` | 対象（CI通過） | `tokio_tick_shutdown` / `invariant` | 3 (0/0/3/0) | 11 (0/0/11/0) | - | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） |
| 49 | `crates/fraktor-actor/specs/top_level_attach.qnt` | 対象（CI通過） | `top_level_attach` / `invariant` | 7 (0/0/7/0) | 12 (0/0/12/0) | J3 | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） |
| 50 | `crates/fraktor-actor/specs/watch_with_registration.qnt` | 対象（CI通過） | `watch_with_registration` / `invariant` | 1 (0/1/0/0) | 6 (0/5/1/0) | - | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (watch / watchWith 登録状態遷移) |
| 51 | `crates/fraktor-testkit/specs/dead_letter_warning_subscription.qnt` | 対象（CI通過） | `dead_letter_warning_subscription` / `invariant` | 1 (0/0/1/0) | 5 (0/0/5/0) | - | TestEventListener の購読開始・停止と unsubscriber 解除の統合ライフサイクル（Quint + MBT 受け持ち） |
| 52 | `crates/fraktor-testkit/specs/receive_while.qnt` | 対象（CI通過） | `receive_while` / `invariant` | 4 (0/4/0/0) | 5 (0/3/2/0) | - | `crates/fraktor-testkit/src/test_kit/test_kit_base.rs` (`receive_while` の純粋フィルタ・上限判定ループ) |
| 53 | `crates/fraktor-testkit/specs/test_actor_auto_receive.qnt` | 対象（CI通過） | `test_actor_auto_receive` / `invariant` | 4 (0/0/4/0) | 11 (0/0/11/0) | - | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） |
| 54 | `crates/fraktor-testkit/specs/test_latch.qnt` | 対象（CI通過） | `test_latch` / `invariant` | 9 (0/5/4/0) | 9 (0/4/5/0) | - | `crates/fraktor-testkit/src/test_kit/test_latch.rs` (`count_down`, `open`, `reset` の純粋カウンタ部) |
| 55 | `crates/fraktor-testkit/specs/test_probe_poison_pill.qnt` | 対象（CI通過） | `test_probe_poison_pill` / `invariant` | 4 (0/0/4/0) | 5 (0/0/5/0) | - | TestProbe への PoisonPill 停止と別スレッド送信のライフサイクル（Quint + MBT 受け持ち） |
| 56 | `crates/fraktor-testkit/specs/watch_handle.qnt` | 対象（CI通過） | `watch_handle` / `invariant` | 6 (0/5/1/0) | 7 (0/4/3/0) | - | `crates/fraktor-testkit/src/coroner/watch_handle.rs` (`Outcome` 単調遷移と `cancel`/`expire_unless_cancelled`) |

## 3. Quint Verify 56 本の不変条件・遷移関係 → Lean 命題対応表

各仕様について、(a) 検証対象 `invariant` を構成する全葉不変条件、(b) ドメイン遷移 `action`（`init`・`step`・`bug*` 負の対照・補助 `action` は末尾に件数と名前を併記）の順に、分類（L/P/M/?）・根拠・Hoare 形式可否・翻訳した Lean の命題の文（`theorem` の形、証明不要）を挙げる。

### 3.1 `crates/fraktor-actor-typed/specs/stash_buffer.qnt`（Quint Verify: 対象 / `main=stash_buffer` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `withinCapacity` (`crates/fraktor-actor-typed/specs/stash_buffer.qnt:147`) | **P** | `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`try_stash`, `clear`, `unstash_all`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem stash_buffer_within_capacity (s : State) (h : Inv s) : step s ⦃ s' => withinCapacity s' ⦄` |
| `firstInFirstOut` (`crates/fraktor-actor-typed/specs/stash_buffer.qnt:148`) | **P** | `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`try_stash`, `clear`, `unstash_all`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem stash_buffer_first_in_first_out (s : State) (h : Inv s) : step s ⦃ s' => firstInFirstOut s' ⦄` |
| `callTakesAtMostItsStartSize` (`crates/fraktor-actor-typed/specs/stash_buffer.qnt:149`) | **P** | `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`try_stash`, `clear`, `unstash_all`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem stash_buffer_call_takes_at_most_its_start_size (s : State) (h : Inv s) : step s ⦃ s' => callTakesAtMostItsStartSize s' ⦄` |
| `clearedNeverDelivered` (`crates/fraktor-actor-typed/specs/stash_buffer.qnt:150`) | **P** | `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`try_stash`, `clear`, `unstash_all`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem stash_buffer_cleared_never_delivered (s : State) (h : Inv s) : step s ⦃ s' => clearedNeverDelivered s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `stash` (`crates/fraktor-actor-typed/specs/stash_buffer.qnt:113`) | **P** | `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`try_stash`, `clear`, `unstash_all`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_stash(s)}` `stash` `{Post_stash(s, s')}` の Hoare 三つ組で書ける | `theorem stash_buffer_stash_spec (s : State) (hpre : Pre_stash s) : stash s ⦃ s' => Post_stash s s' ⦄` |
| `clear` (`crates/fraktor-actor-typed/specs/stash_buffer.qnt:114`) | **P** | `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`try_stash`, `clear`, `unstash_all`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_clear(s)}` `clear` `{Post_clear(s, s')}` の Hoare 三つ組で書ける | `theorem stash_buffer_clear_spec (s : State) (hpre : Pre_clear s) : clear s ⦃ s' => Post_clear s s' ⦄` |
| `call` (`crates/fraktor-actor-typed/specs/stash_buffer.qnt:118`) | **P** | `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`try_stash`, `clear`, `unstash_all`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_call(s)}` `call` `{Post_call(s, s')}` の Hoare 三つ組で書ける | `theorem stash_buffer_call_spec (s : State) (hpre : Pre_call s) : call s ⦃ s' => Post_call s s' ⦄` |
| `unstash` (`crates/fraktor-actor-typed/specs/stash_buffer.qnt:133`) | **P** | `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`try_stash`, `clear`, `unstash_all`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_unstash(s)}` `unstash` `{Post_unstash(s, s')}` の Hoare 三つ組で書ける | `theorem stash_buffer_unstash_spec (s : State) (hpre : Pre_unstash s) : unstash s ⦃ s' => Post_unstash s s' ⦄` |

- その他の `action`（計 4 件）: helper: `keepCall`(:88), `keep`(:92) / init: `init`(:101) / step: `step`(:142)

### 3.2 `crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt`（Quint Verify: 対象 / `main=stash_buffer_lending` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `noMessageLost` (`crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt:124`) | **?** | 貸出表自体は純粋化できるが、Rust 側はクロージャ再入・借用境界の制御で MBT 受け持ちとの境目（候補: `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`head`, `for_each`, `exists`)）（https://github.com/ideo-plus/fraktor-rs/issues/1708） | `theorem stash_buffer_lending_no_message_lost (s : State) (h : Inv s) : step s ⦃ s' => noMessageLost s' ⦄`（境界要判断） |
| `lentWhileLoaned` (`crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt:127`) | **?** | 貸出表自体は純粋化できるが、Rust 側はクロージャ再入・借用境界の制御で MBT 受け持ちとの境目（候補: `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`head`, `for_each`, `exists`)）（https://github.com/ideo-plus/fraktor-rs/issues/1708） | `theorem stash_buffer_lending_lent_while_loaned (s : State) (h : Inv s) : step s ⦃ s' => lentWhileLoaned s' ⦄`（境界要判断） |
| `takenNeverLent` (`crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt:128`) | **?** | 貸出表自体は純粋化できるが、Rust 側はクロージャ再入・借用境界の制御で MBT 受け持ちとの境目（候補: `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`head`, `for_each`, `exists`)）（https://github.com/ideo-plus/fraktor-rs/issues/1708） | `theorem stash_buffer_lending_taken_never_lent (s : State) (h : Inv s) : step s ⦃ s' => takenNeverLent s' ⦄`（境界要判断） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `stash` (`crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt:50`) | **?** | 貸出表自体は純粋化できるが、Rust 側はクロージャ再入・借用境界の制御で MBT 受け持ちとの境目（候補: `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`head`, `for_each`, `exists`)）（https://github.com/ideo-plus/fraktor-rs/issues/1708） | 条件付き可：状態表のみ抽出すれば `{Pre_stash(s)}` `stash` `{Post_stash(s, s')}` で書けるが再入/寿命境界が要分離 | `theorem stash_buffer_lending_stash_spec (s : State) (hpre : Pre_stash s) : stash s ⦃ s' => Post_stash s s' ⦄`（要切り出し判断） |
| `lend` (`crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt:62`) | **?** | 貸出表自体は純粋化できるが、Rust 側はクロージャ再入・借用境界の制御で MBT 受け持ちとの境目（候補: `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`head`, `for_each`, `exists`)）（https://github.com/ideo-plus/fraktor-rs/issues/1708） | 条件付き可：状態表のみ抽出すれば `{Pre_lend(s)}` `lend` `{Post_lend(s, s')}` で書けるが再入/寿命境界が要分離 | `theorem stash_buffer_lending_lend_spec (s : State) (hpre : Pre_lend s) : lend s ⦃ s' => Post_lend s s' ⦄`（要切り出し判断） |
| `giveBack` (`crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt:77`) | **?** | 貸出表自体は純粋化できるが、Rust 側はクロージャ再入・借用境界の制御で MBT 受け持ちとの境目（候補: `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`head`, `for_each`, `exists`)）（https://github.com/ideo-plus/fraktor-rs/issues/1708） | 条件付き可：状態表のみ抽出すれば `{Pre_giveBack(s)}` `giveBack` `{Post_giveBack(s, s')}` で書けるが再入/寿命境界が要分離 | `theorem stash_buffer_lending_give_back_spec (s : State) (hpre : Pre_giveBack s) : giveBack s ⦃ s' => Post_giveBack s s' ⦄`（要切り出し判断） |
| `takeHead` (`crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt:89`) | **?** | 貸出表自体は純粋化できるが、Rust 側はクロージャ再入・借用境界の制御で MBT 受け持ちとの境目（候補: `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`head`, `for_each`, `exists`)）（https://github.com/ideo-plus/fraktor-rs/issues/1708） | 条件付き可：状態表のみ抽出すれば `{Pre_takeHead(s)}` `takeHead` `{Post_takeHead(s, s')}` で書けるが再入/寿命境界が要分離 | `theorem stash_buffer_lending_take_head_spec (s : State) (hpre : Pre_takeHead s) : takeHead s ⦃ s' => Post_takeHead s s' ⦄`（要切り出し判断） |
| `clear` (`crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt:105`) | **?** | 貸出表自体は純粋化できるが、Rust 側はクロージャ再入・借用境界の制御で MBT 受け持ちとの境目（候補: `crates/fraktor-actor-typed/src/stash/stash_buffer.rs` (`head`, `for_each`, `exists`)）（https://github.com/ideo-plus/fraktor-rs/issues/1708） | 条件付き可：状態表のみ抽出すれば `{Pre_clear(s)}` `clear` `{Post_clear(s, s')}` で書けるが再入/寿命境界が要分離 | `theorem stash_buffer_lending_clear_spec (s : State) (hpre : Pre_clear s) : clear s ⦃ s' => Post_clear s s' ⦄`（要切り出し判断） |

- その他の `action`（計 3 件）: helper: `keepRest`(:39) / init: `init`(:41) / step: `step`(:114)

### 3.3 `crates/fraktor-actor/specs/actor_event_bus_order.qnt`（Quint Verify: 対象 / `main=actor_event_bus_order` / `invariant=invariant` / 項目2312: J8）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `publishFollowsTheOrder` (`crates/fraktor-actor/specs/actor_event_bus_order.qnt:170`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/actor_event_bus.rs` (`add`, `remove`, `dissociate`) と `ActorRef::cmp`（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem actor_event_bus_order_publish_follows_the_order (s : State) (h : Inv s) : step s ⦃ s' => publishFollowsTheOrder s' ⦄` |
| `dissociatedOnBothSides` (`crates/fraktor-actor/specs/actor_event_bus_order.qnt:173`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/actor_event_bus.rs` (`add`, `remove`, `dissociate`) と `ActorRef::cmp`（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem actor_event_bus_order_dissociated_on_both_sides (s : State) (h : Inv s) : step s ⦃ s' => dissociatedOnBothSides s' ⦄` |
| `unsubscribeUnwatches` (`crates/fraktor-actor/specs/actor_event_bus_order.qnt:212`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/actor_event_bus.rs` (`remove`, `unsubscribe`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem actor_event_bus_order_unsubscribe_unwatches (s : State) (h : Inv s) : step s ⦃ s' => unsubscribeUnwatches s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `subscribe` (`crates/fraktor-actor/specs/actor_event_bus_order.qnt:87`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/actor_event_bus.rs` (`add`, `remove`, `dissociate`) と `ActorRef::cmp`（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_subscribe(s)}` `subscribe` `{Post_subscribe(s, s')}` の Hoare 三つ組で書ける | `theorem actor_event_bus_order_subscribe_spec (s : State) (hpre : Pre_subscribe s) : subscribe s ⦃ s' => Post_subscribe s s' ⦄` |
| `unsubscribe` (`crates/fraktor-actor/specs/actor_event_bus_order.qnt:104`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/actor_event_bus.rs` (`add`, `remove`, `dissociate`) と `ActorRef::cmp`（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_unsubscribe(s)}` `unsubscribe` `{Post_unsubscribe(s, s')}` の Hoare 三つ組で書ける | `theorem actor_event_bus_order_unsubscribe_spec (s : State) (hpre : Pre_unsubscribe s) : unsubscribe s ⦃ s' => Post_unsubscribe s s' ⦄` |
| `stopWith` (`crates/fraktor-actor/specs/actor_event_bus_order.qnt:118`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/actor_event_bus.rs` (`add`, `remove`, `dissociate`) と `ActorRef::cmp`（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_stopWith(s)}` `stopWith` `{Post_stopWith(s, s')}` の Hoare 三つ組で書ける | `theorem actor_event_bus_order_stop_with_spec (s : State) (hpre : Pre_stopWith s) : stopWith s ⦃ s' => Post_stopWith s s' ⦄` |
| `stop` (`crates/fraktor-actor/specs/actor_event_bus_order.qnt:135`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/actor_event_bus.rs` (`add`, `remove`, `dissociate`) と `ActorRef::cmp`（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_stop(s)}` `stop` `{Post_stop(s, s')}` の Hoare 三つ組で書ける | `theorem actor_event_bus_order_stop_spec (s : State) (hpre : Pre_stop s) : stop s ⦃ s' => Post_stop s s' ⦄` |
| `unsubscribeWith` (`crates/fraktor-actor/specs/actor_event_bus_order.qnt:123`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/actor_event_bus.rs` (`remove`, `unsubscribe`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可（Hoare：`Pre: subs 登録済み → Post: 該当組除去時に unwatch 発行`） | `theorem actor_event_bus_order_unsubscribe_with_spec (s : State) (hpre : Pre_unsubscribeWith s) : unsubscribeWith s ⦃ s' => Post_unsubscribeWith s s' ⦄` |

- その他の `action`（計 6 件）: bug: `bugStopKeepsClassifier`(:138), `bugSubscribe`(:141), `stepBugSubscriptionOrder`(:157), `stepBugStopKeepsClassifier`(:163) / init: `init`(:70) / step: `step`(:151)

### 3.4 `crates/fraktor-actor/specs/actor_system_close.qnt`（Quint Verify: 対象 / `main=actor_system_close` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/actor_system_close.qnt:88`) | **M** | close 待機ループと非同期終了フック応答の並行・時間順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem actor_system_close_invariant : Reachable s → invariant s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `callClose` (`crates/fraktor-actor/specs/actor_system_close.qnt:41`) | **M** | close 待機ループと非同期終了フック応答の並行・時間順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `callClose` + MBT 再生で検証） |
| `answer` (`crates/fraktor-actor/specs/actor_system_close.qnt:49`) | **M** | close 待機ループと非同期終了フック応答の並行・時間順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `answer` + MBT 再生で検証） |
| `closeLoop` (`crates/fraktor-actor/specs/actor_system_close.qnt:56`) | **M** | close 待機ループと非同期終了フック応答の並行・時間順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `closeLoop` + MBT 再生で検証） |
| `returned` (`crates/fraktor-actor/specs/actor_system_close.qnt:77`) | **M** | close 待機ループと非同期終了フック応答の並行・時間順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `returned` + MBT 再生で検証） |

- その他の `action`（計 2 件）: init: `init`(:35) / step: `step`(:82)

### 3.5 `crates/fraktor-actor/specs/actor_timers.qnt`（Quint Verify: 対象 / `main=actor_timers` / `invariant=invariant` / 項目2312: J4）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `noActiveTimersInPreRestart` (`crates/fraktor-actor/specs/actor_timers.qnt:394`) | **M** | preRestart/postStop/停止・PoisonPill 境界のタイマ取消と配信順序のライフサイクル性質のため Quint + MBT 受け持ち | `theorem actor_timers_no_active_timers_in_pre_restart (s : State) (h : Inv s) : step s ⦃ s' => noActiveTimersInPreRestart s' ⦄` |
| `preRestartReceivesUnwrappedMessage` (`crates/fraktor-actor/specs/actor_timers.qnt:398`) | **M** | preRestart/postStop/停止・PoisonPill 境界のタイマ取消と配信順序のライフサイクル性質のため Quint + MBT 受け持ち | `theorem actor_timers_pre_restart_receives_unwrapped_message (s : State) (h : Inv s) : step s ⦃ s' => preRestartReceivesUnwrappedMessage s' ⦄` |
| `noActiveTimersInPostStop` (`crates/fraktor-actor/specs/actor_timers.qnt:402`) | **M** | preRestart/postStop/停止・PoisonPill 境界のタイマ取消と配信順序のライフサイクル性質のため Quint + MBT 受け持ち | `theorem actor_timers_no_active_timers_in_post_stop (s : State) (h : Inv s) : step s ⦃ s' => noActiveTimersInPostStop s' ⦄` |
| `stoppedActorHasNoTimers` (`crates/fraktor-actor/specs/actor_timers.qnt:406`) | **M** | preRestart/postStop/停止・PoisonPill 境界のタイマ取消と配信順序のライフサイクル性質のため Quint + MBT 受け持ち | `theorem actor_timers_stopped_actor_has_no_timers (s : State) (h : Inv s) : step s ⦃ s' => stoppedActorHasNoTimers s' ⦄` |
| `noStaleDelivery` (`crates/fraktor-actor/specs/actor_timers.qnt:410`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/timer_scheduler_impl.rs` (`start_single_timer`, `start_timer_with_fixed_delay`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem actor_timers_no_stale_delivery (s : State) (h : Inv s) : step s ⦃ s' => noStaleDelivery s' ⦄` |
| `singleTimerRemovedOnDelivery` (`crates/fraktor-actor/specs/actor_timers.qnt:414`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/timer_scheduler_impl.rs` (`start_single_timer`, `start_timer_with_fixed_delay`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem actor_timers_single_timer_removed_on_delivery (s : State) (h : Inv s) : step s ⦃ s' => singleTimerRemovedOnDelivery s' ⦄` |
| `stashedTimerNotWrapped` (`crates/fraktor-actor/specs/actor_timers.qnt:418`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/timer_scheduler_impl.rs` (`start_single_timer`, `start_timer_with_fixed_delay`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem actor_timers_stashed_timer_not_wrapped (s : State) (h : Inv s) : step s ⦃ s' => stashedTimerNotWrapped s' ⦄` |
| `poisonPillNeverDeliveredToUserReceive` (`crates/fraktor-actor/specs/actor_timers.qnt:426`) | **M** | preRestart/postStop/停止・PoisonPill 境界のタイマ取消と配信順序のライフサイクル性質のため Quint + MBT 受け持ち | `theorem actor_timers_poison_pill_never_delivered_to_user_receive (s : State) (h : Inv s) : step s ⦃ s' => poisonPillNeverDeliveredToUserReceive s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `startTimer` (`crates/fraktor-actor/specs/actor_timers.qnt:124`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/timer_scheduler_impl.rs` (`start_single_timer`, `start_timer_with_fixed_delay`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_startTimer(s)}` `startTimer` `{Post_startTimer(s, s')}` の Hoare 三つ組で書ける | `theorem actor_timers_start_timer_spec (s : State) (hpre : Pre_startTimer s) : startTimer s ⦃ s' => Post_startTimer s s' ⦄` |
| `startSingle` (`crates/fraktor-actor/specs/actor_timers.qnt:136`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/timer_scheduler_impl.rs` (`start_single_timer`, `start_timer_with_fixed_delay`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_startSingle(s)}` `startSingle` `{Post_startSingle(s, s')}` の Hoare 三つ組で書ける | `theorem actor_timers_start_single_spec (s : State) (hpre : Pre_startSingle s) : startSingle s ⦃ s' => Post_startSingle s s' ⦄` |
| `startRepeating` (`crates/fraktor-actor/specs/actor_timers.qnt:139`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/timer_scheduler_impl.rs` (`start_single_timer`, `start_timer_with_fixed_delay`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_startRepeating(s)}` `startRepeating` `{Post_startRepeating(s, s')}` の Hoare 三つ組で書ける | `theorem actor_timers_start_repeating_spec (s : State) (hpre : Pre_startRepeating s) : startRepeating s ⦃ s' => Post_startRepeating s s' ⦄` |
| `fireTimer` (`crates/fraktor-actor/specs/actor_timers.qnt:143`) | **M** | タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | 不可（部分可）：タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | `theorem actor_timers_fire_timer_spec (s : State) (hpre : Pre_fireTimer s) : fireTimer s ⦃ s' => Post_fireTimer s s' ⦄` |
| `cancelTimer` (`crates/fraktor-actor/specs/actor_timers.qnt:157`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/timer_scheduler_impl.rs` (`start_single_timer`, `start_timer_with_fixed_delay`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_cancelTimer(s)}` `cancelTimer` `{Post_cancelTimer(s, s')}` の Hoare 三つ組で書ける | `theorem actor_timers_cancel_timer_spec (s : State) (hpre : Pre_cancelTimer s) : cancelTimer s ⦃ s' => Post_cancelTimer s s' ⦄` |
| `deliverNext` (`crates/fraktor-actor/specs/actor_timers.qnt:167`) | **M** | タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | 不可（部分可）：タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | `theorem actor_timers_deliver_next_spec (s : State) (hpre : Pre_deliverNext s) : deliverNext s ⦃ s' => Post_deliverNext s s' ⦄` |
| `deliverTimerAndFail` (`crates/fraktor-actor/specs/actor_timers.qnt:268`) | **M** | タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | 不可（部分可）：タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | `theorem actor_timers_deliver_timer_and_fail_spec (s : State) (hpre : Pre_deliverTimerAndFail s) : deliverTimerAndFail s ⦃ s' => Post_deliverTimerAndFail s s' ⦄` |
| `triggerRestart` (`crates/fraktor-actor/specs/actor_timers.qnt:315`) | **M** | タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | 不可（部分可）：タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | `theorem actor_timers_trigger_restart_spec (s : State) (hpre : Pre_triggerRestart s) : triggerRestart s ⦃ s' => Post_triggerRestart s s' ⦄` |
| `stopActor` (`crates/fraktor-actor/specs/actor_timers.qnt:335`) | **M** | タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | 不可（部分可）：タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | `theorem actor_timers_stop_actor_spec (s : State) (hpre : Pre_stopActor s) : stopActor s ⦃ s' => Post_stopActor s s' ⦄` |
| `enterStashing` (`crates/fraktor-actor/specs/actor_timers.qnt:348`) | **M** | タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | 不可（部分可）：タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | `theorem actor_timers_enter_stashing_spec (s : State) (hpre : Pre_enterStashing s) : enterStashing s ⦃ s' => Post_enterStashing s s' ⦄` |
| `stopStashingAndUnstashAll` (`crates/fraktor-actor/specs/actor_timers.qnt:360`) | **M** | タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | 不可（部分可）：タイマ発火・配信・再起動・停止・stash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | `theorem actor_timers_stop_stashing_and_unstash_all_spec (s : State) (hpre : Pre_stopStashingAndUnstashAll s) : stopStashingAndUnstashAll s ⦃ s' => Post_stopStashingAndUnstashAll s s' ⦄` |

- その他の `action`（計 3 件）: init: `initWith`(:117), `init`(:121) / step: `step`(:372)

### 3.6 `crates/fraktor-actor/specs/ask_pipe_timeout.qnt`（Quint Verify: 対象 / `main=ask_pipe_timeout` / `invariant=invariant` / 項目2312: J5）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/ask_pipe_timeout.qnt:64`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/ask_protocol.rs` / `temporary_reply.rs` (`finish`, `pipe`, `time_out`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | `theorem ask_pipe_timeout_invariant (s : State) (h : Inv s) : step s ⦃ s' => invariant s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `pipeFirst` (`crates/fraktor-actor/specs/ask_pipe_timeout.qnt:51`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/ask_protocol.rs` / `temporary_reply.rs` (`finish`, `pipe`, `time_out`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_pipeFirst(s)}` `pipeFirst` `{Post_pipeFirst(s, s')}` の Hoare 三つ組で書ける | `theorem ask_pipe_timeout_pipe_first_spec (s : State) (hpre : Pre_pipeFirst s) : pipeFirst s ⦃ s' => Post_pipeFirst s s' ⦄` |
| `pipeSecond` (`crates/fraktor-actor/specs/ask_pipe_timeout.qnt:52`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/ask_protocol.rs` / `temporary_reply.rs` (`finish`, `pipe`, `time_out`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_pipeSecond(s)}` `pipeSecond` `{Post_pipeSecond(s, s')}` の Hoare 三つ組で書ける | `theorem ask_pipe_timeout_pipe_second_spec (s : State) (hpre : Pre_pipeSecond s) : pipeSecond s ⦃ s' => Post_pipeSecond s s' ⦄` |
| `reply` (`crates/fraktor-actor/specs/ask_pipe_timeout.qnt:53`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/ask_protocol.rs` / `temporary_reply.rs` (`finish`, `pipe`, `time_out`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_reply(s)}` `reply` `{Post_reply(s, s')}` の Hoare 三つ組で書ける | `theorem ask_pipe_timeout_reply_spec (s : State) (hpre : Pre_reply s) : reply s ⦃ s' => Post_reply s s' ⦄` |
| `expire` (`crates/fraktor-actor/specs/ask_pipe_timeout.qnt:54`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/ask_protocol.rs` / `temporary_reply.rs` (`finish`, `pipe`, `time_out`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_expire(s)}` `expire` `{Post_expire(s, s')}` の Hoare 三つ組で書ける | `theorem ask_pipe_timeout_expire_spec (s : State) (hpre : Pre_expire s) : expire s ⦃ s' => Post_expire s s' ⦄` |

- その他の `action`（計 3 件）: helper: `transition`(:25) / init: `init`(:20) / step: `step`(:55)

### 3.7 `crates/fraktor-actor/specs/ask_reply.qnt`（Quint Verify: 対象 / `main=ask_reply` / `invariant=invariant` / 項目2312: J5）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `resultInvariant` (`crates/fraktor-actor/specs/ask_reply.qnt:46`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/temporary_reply.rs` (`finish`, `stop`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | `theorem ask_reply_result_invariant (s : State) (h : Inv s) : step s ⦃ s' => resultInvariant s' ⦄` |
| `transitionInvariant` (`crates/fraktor-actor/specs/ask_reply.qnt:49`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/temporary_reply.rs` (`finish`, `stop`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | `theorem ask_reply_transition_invariant (s : State) (h : Inv s) : step s ⦃ s' => transitionInvariant s' ⦄` |
| `watchInvariant` (`crates/fraktor-actor/specs/ask_reply.qnt:55`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/temporary_reply.rs` (`finish`, `stop`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | `theorem ask_reply_watch_invariant (s : State) (h : Inv s) : step s ⦃ s' => watchInvariant s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `reply` (`crates/fraktor-actor/specs/ask_reply.qnt:33`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/temporary_reply.rs` (`finish`, `stop`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_reply(s)}` `reply` `{Post_reply(s, s')}` の Hoare 三つ組で書ける | `theorem ask_reply_reply_spec (s : State) (hpre : Pre_reply s) : reply s ⦃ s' => Post_reply s s' ⦄` |
| `stopFromSystem` (`crates/fraktor-actor/specs/ask_reply.qnt:34`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/temporary_reply.rs` (`finish`, `stop`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_stopFromSystem(s)}` `stopFromSystem` `{Post_stopFromSystem(s, s')}` の Hoare 三つ組で書ける | `theorem ask_reply_stop_from_system_spec (s : State) (hpre : Pre_stopFromSystem s) : stopFromSystem s ⦃ s' => Post_stopFromSystem s s' ⦄` |
| `stopFromContext` (`crates/fraktor-actor/specs/ask_reply.qnt:35`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/temporary_reply.rs` (`finish`, `stop`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_stopFromContext(s)}` `stopFromContext` `{Post_stopFromContext(s, s')}` の Hoare 三つ組で書ける | `theorem ask_reply_stop_from_context_spec (s : State) (hpre : Pre_stopFromContext s) : stopFromContext s ⦃ s' => Post_stopFromContext s s' ⦄` |
| `watch` (`crates/fraktor-actor/specs/ask_reply.qnt:37`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/temporary_reply.rs` (`finish`, `stop`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_watch(s)}` `watch` `{Post_watch(s, s')}` の Hoare 三つ組で書ける | `theorem ask_reply_watch_spec (s : State) (hpre : Pre_watch s) : watch s ⦃ s' => Post_watch s s' ⦄` |
| `unwatch` (`crates/fraktor-actor/specs/ask_reply.qnt:43`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/temporary_reply.rs` (`finish`, `stop`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_unwatch(s)}` `unwatch` `{Post_unwatch(s, s')}` の Hoare 三つ組で書ける | `theorem ask_reply_unwatch_spec (s : State) (hpre : Pre_unwatch s) : unwatch s ⦃ s' => Post_unwatch s s' ⦄` |

- その他の `action`（計 3 件）: init: `init`(:16) / helper: `transition`(:22) / step: `step`(:44)

### 3.8 `crates/fraktor-actor/specs/bounded_stash.qnt`（Quint Verify: 対象 / `main=bounded_stash` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `stashWithinCapacity` (`crates/fraktor-actor/specs/bounded_stash.qnt:235`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/` (bounded stash 状態遷移・最古溢れ判定)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem bounded_stash_stash_within_capacity (s : State) (h : Inv s) : step s ⦃ s' => stashWithinCapacity s' ⦄` |
| `noLossNoDuplication` (`crates/fraktor-actor/specs/bounded_stash.qnt:236`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/` (bounded stash 状態遷移・最古溢れ判定)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem bounded_stash_no_loss_no_duplication (s : State) (h : Inv s) : step s ⦃ s' => noLossNoDuplication s' ⦄` |
| `deadLettersAreOldestOnOverflow` (`crates/fraktor-actor/specs/bounded_stash.qnt:237`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/` (bounded stash 状態遷移・最古溢れ判定)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem bounded_stash_dead_letters_are_oldest_on_overflow (s : State) (h : Inv s) : step s ⦃ s' => deadLettersAreOldestOnOverflow s' ⦄` |
| `overflowedTerminatedCanBeReceived` (`crates/fraktor-actor/specs/bounded_stash.qnt:238`) | **M** | 溢れた Terminated の再送登録とアクタ停止のライフサイクル（Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem bounded_stash_overflowed_terminated_can_be_received : Reachable s → overflowedTerminatedCanBeReceived s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `tell` (`crates/fraktor-actor/specs/bounded_stash.qnt:55`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/` (bounded stash 状態遷移・最古溢れ判定)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_tell(s)}` `tell` `{Post_tell(s, s')}` の Hoare 三つ組で書ける | `theorem bounded_stash_tell_spec (s : State) (hpre : Pre_tell s) : tell s ⦃ s' => Post_tell s s' ⦄` |
| `stashTerminated` (`crates/fraktor-actor/specs/bounded_stash.qnt:70`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/` (bounded stash 状態遷移・最古溢れ判定)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_stashTerminated(s)}` `stashTerminated` `{Post_stashTerminated(s, s')}` の Hoare 三つ組で書ける | `theorem bounded_stash_stash_terminated_spec (s : State) (hpre : Pre_stashTerminated s) : stashTerminated s ⦃ s' => Post_stashTerminated s s' ⦄` |
| `stashNext` (`crates/fraktor-actor/specs/bounded_stash.qnt:86`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/` (bounded stash 状態遷移・最古溢れ判定)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_stashNext(s)}` `stashNext` `{Post_stashNext(s, s')}` の Hoare 三つ組で書ける | `theorem bounded_stash_stash_next_spec (s : State) (hpre : Pre_stashNext s) : stashNext s ⦃ s' => Post_stashNext s s' ⦄` |
| `unstashAllWith` (`crates/fraktor-actor/specs/bounded_stash.qnt:123`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/` (bounded stash 状態遷移・最古溢れ判定)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_unstashAllWith(s)}` `unstashAllWith` `{Post_unstashAllWith(s, s')}` の Hoare 三つ組で書ける | `theorem bounded_stash_unstash_all_with_spec (s : State) (hpre : Pre_unstashAllWith s) : unstashAllWith s ⦃ s' => Post_unstashAllWith s s' ⦄` |
| `unstashAll` (`crates/fraktor-actor/specs/bounded_stash.qnt:144`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/` (bounded stash 状態遷移・最古溢れ判定)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_unstashAll(s)}` `unstashAll` `{Post_unstashAll(s, s')}` の Hoare 三つ組で書ける | `theorem bounded_stash_unstash_all_spec (s : State) (hpre : Pre_unstashAll s) : unstashAll s ⦃ s' => Post_unstashAll s s' ⦄` |
| `handleOne` (`crates/fraktor-actor/specs/bounded_stash.qnt:148`) | **M** | メールボックス実行ループの配送ステップ（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `handleOne` + MBT 再生で検証） |
| `resendTerminated` (`crates/fraktor-actor/specs/bounded_stash.qnt:163`) | **M** | 終了監視からの非同期 Terminated 再送ライフサイクル（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `resendTerminated` + MBT 再生で検証） |
| `stopWith` (`crates/fraktor-actor/specs/bounded_stash.qnt:183`) | **M** | アクタ停止時のスタッシュ排出ライフサイクル（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopWith` + MBT 再生で検証） |
| `stop` (`crates/fraktor-actor/specs/bounded_stash.qnt:203`) | **M** | アクタ停止時のスタッシュ排出ライフサイクル（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stop` + MBT 再生で検証） |

- その他の `action`（計 6 件）: bug: `stashNextBugOffByOne`(:103), `unstashAllBugNewest`(:145), `unstashAllBugLosesTerminated`(:146), `stopBugDropsStash`(:206) / init: `init`(:40) / step: `step`(:220)

### 3.9 `crates/fraktor-actor/specs/closed_mailbox_routing.qnt`（Quint Verify: 対象 / `main=closed_mailbox_routing` / `invariant=invariant` / 項目2312: J7）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `closedWatchAnswered` (`crates/fraktor-actor/specs/closed_mailbox_routing.qnt:72`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (閉じたメールボックス宛システムメッセージ振り分け表)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | `theorem closed_mailbox_routing_closed_watch_answered (s : State) (h : Inv s) : step s ⦃ s' => closedWatchAnswered s' ⦄` |
| `resentStopSuppressed` (`crates/fraktor-actor/specs/closed_mailbox_routing.qnt:73`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (閉じたメールボックス宛システムメッセージ振り分け表)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | `theorem closed_mailbox_routing_resent_stop_suppressed (s : State) (h : Inv s) : step s ⦃ s' => resentStopSuppressed s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `stopChild` (`crates/fraktor-actor/specs/closed_mailbox_routing.qnt:37`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (閉じたメールボックス宛システムメッセージ振り分け表)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | 可：`{Pre_stopChild(s)}` `stopChild` `{Post_stopChild(s, s')}` の Hoare 三つ組で書ける | `theorem closed_mailbox_routing_stop_child_spec (s : State) (hpre : Pre_stopChild s) : stopChild s ⦃ s' => Post_stopChild s s' ⦄` |
| `watchClosed` (`crates/fraktor-actor/specs/closed_mailbox_routing.qnt:48`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (閉じたメールボックス宛システムメッセージ振り分け表)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | 可：`{Pre_watchClosed(s)}` `watchClosed` `{Post_watchClosed(s, s')}` の Hoare 三つ組で書ける | `theorem closed_mailbox_routing_watch_closed_spec (s : State) (hpre : Pre_watchClosed s) : watchClosed s ⦃ s' => Post_watchClosed s s' ⦄` |
| `stopClosed` (`crates/fraktor-actor/specs/closed_mailbox_routing.qnt:62`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (閉じたメールボックス宛システムメッセージ振り分け表)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | 可：`{Pre_stopClosed(s)}` `stopClosed` `{Post_stopClosed(s, s')}` の Hoare 三つ組で書ける | `theorem closed_mailbox_routing_stop_closed_spec (s : State) (hpre : Pre_stopClosed s) : stopClosed s ⦃ s' => Post_stopClosed s s' ⦄` |

- その他の `action`（計 5 件）: init: `initWith`(:28), `init`(:33), `initDropClosedSend`(:34), `initDropResentStop`(:35) / step: `step`(:67)

### 3.10 `crates/fraktor-actor/specs/control_aware_mailbox.qnt`（Quint Verify: 対象 / `main=control_aware_mailbox` / `invariant=invariant` / 項目2312: J7）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `sizeWithinCapacity` (`crates/fraktor-actor/specs/control_aware_mailbox.qnt:221`) | **P** | `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs` / `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_control_aware_queue.rs` (`enqueue`, `dequeue`)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | `theorem control_aware_mailbox_size_within_capacity (s : State) (h : Inv s) : step s ⦃ s' => sizeWithinCapacity s' ⦄` |
| `enqueuedOwnNumber` (`crates/fraktor-actor/specs/control_aware_mailbox.qnt:257`) | **P** | `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs` / `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_control_aware_queue.rs` (`enqueue`, `dequeue`)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | `theorem control_aware_mailbox_enqueued_own_number (s : State) (h : Inv s) : step s ⦃ s' => enqueuedOwnNumber s' ⦄` |
| `controlPriorityRespected` (`crates/fraktor-actor/specs/control_aware_mailbox.qnt:224`) | **P** | `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs` / `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_control_aware_queue.rs` (`enqueue`, `dequeue`)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | `theorem control_aware_mailbox_control_priority_respected (s : State) (h : Inv s) : step s ⦃ s' => controlPriorityRespected s' ⦄` |
| `controlFifoPreserved` (`crates/fraktor-actor/specs/control_aware_mailbox.qnt:230`) | **P** | `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs` / `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_control_aware_queue.rs` (`enqueue`, `dequeue`)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | `theorem control_aware_mailbox_control_fifo_preserved (s : State) (h : Inv s) : step s ⦃ s' => controlFifoPreserved s' ⦄` |
| `normalFifoPreserved` (`crates/fraktor-actor/specs/control_aware_mailbox.qnt:232`) | **P** | `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs` / `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_control_aware_queue.rs` (`enqueue`, `dequeue`)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | `theorem control_aware_mailbox_normal_fifo_preserved (s : State) (h : Inv s) : step s ⦃ s' => normalFifoPreserved s' ⦄` |
| `noMessageLostOrDuplicated` (`crates/fraktor-actor/specs/control_aware_mailbox.qnt:251`) | **P** | `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs` / `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_control_aware_queue.rs` (`enqueue`, `dequeue`)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | `theorem control_aware_mailbox_no_message_lost_or_duplicated (s : State) (h : Inv s) : step s ⦃ s' => noMessageLostOrDuplicated s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `takeOut` (`crates/fraktor-actor/specs/control_aware_mailbox.qnt:76`) | **P** | `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs` / `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_control_aware_queue.rs` (`enqueue`, `dequeue`)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | 可：`{Pre_takeOut(s)}` `takeOut` `{Post_takeOut(s, s')}` の Hoare 三つ組で書ける | `theorem control_aware_mailbox_take_out_spec (s : State) (hpre : Pre_takeOut s) : takeOut s ⦃ s' => Post_takeOut s s' ⦄` |
| `enqueueControl` (`crates/fraktor-actor/specs/control_aware_mailbox.qnt:87`) | **P** | `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs` / `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_control_aware_queue.rs` (`enqueue`, `dequeue`)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | 可：`{Pre_enqueueControl(s)}` `enqueueControl` `{Post_enqueueControl(s, s')}` の Hoare 三つ組で書ける | `theorem control_aware_mailbox_enqueue_control_spec (s : State) (hpre : Pre_enqueueControl s) : enqueueControl s ⦃ s' => Post_enqueueControl s s' ⦄` |
| `enqueueNormal` (`crates/fraktor-actor/specs/control_aware_mailbox.qnt:108`) | **P** | `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs` / `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_control_aware_queue.rs` (`enqueue`, `dequeue`)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | 可：`{Pre_enqueueNormal(s)}` `enqueueNormal` `{Post_enqueueNormal(s, s')}` の Hoare 三つ組で書ける | `theorem control_aware_mailbox_enqueue_normal_spec (s : State) (hpre : Pre_enqueueNormal s) : enqueueNormal s ⦃ s' => Post_enqueueNormal s s' ⦄` |
| `dequeue` (`crates/fraktor-actor/specs/control_aware_mailbox.qnt:129`) | **P** | `crates/fraktor-actor-kernel/src/kernel/dispatch/control_aware_queue.rs` / `crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_control_aware_queue.rs` (`enqueue`, `dequeue`)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | 可：`{Pre_dequeue(s)}` `dequeue` `{Post_dequeue(s, s')}` の Hoare 三つ組で書ける | `theorem control_aware_mailbox_dequeue_spec (s : State) (hpre : Pre_dequeue s) : dequeue s ⦃ s' => Post_dequeue s s' ⦄` |

- その他の `action`（計 8 件）: init: `init`(:35), `initUnbounded`(:51) / helper: `keepOut`(:68) / bug: `dequeueBugNormalFirst`(:153), `enqueueControlBugExceedsCapacity`(:167), `enqueueControlBugReusesRejectedId`(:185), `dequeueBugControlLifo`(:202) / step: `step`(:215)

### 3.11 `crates/fraktor-actor/specs/coordinated_shutdown_system.qnt`（Quint Verify: 対象 / `main=coordinated_shutdown_system` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/coordinated_shutdown_system.qnt:95`) | **M** | 複数フェーズとアクタ停止待ちの非同期終了調停（ライフサイクル順序のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem coordinated_shutdown_system_invariant : Reachable s → invariant s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `terminate` (`crates/fraktor-actor/specs/coordinated_shutdown_system.qnt:67`) | **M** | 複数フェーズとアクタ停止待ちの非同期終了調停（ライフサイクル順序のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `terminate` + MBT 再生で検証） |
| `runCustom` (`crates/fraktor-actor/specs/coordinated_shutdown_system.qnt:74`) | **M** | 複数フェーズとアクタ停止待ちの非同期終了調停（ライフサイクル順序のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `runCustom` + MBT 再生で検証） |
| `stopActor` (`crates/fraktor-actor/specs/coordinated_shutdown_system.qnt:79`) | **M** | 複数フェーズとアクタ停止待ちの非同期終了調停（ライフサイクル順序のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopActor` + MBT 再生で検証） |
| `idle` (`crates/fraktor-actor/specs/coordinated_shutdown_system.qnt:86`) | **M** | 複数フェーズとアクタ停止待ちの非同期終了調停（ライフサイクル順序のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `idle` + MBT 再生で検証） |

- その他の `action`（計 7 件）: init: `initWith`(:51), `initWaiting`(:62), `initNoTask`(:63), `initNotRunByTerminate`(:64), `initUnwired`(:65), `init`(:93) / step: `step`(:91)

### 3.12 `crates/fraktor-actor/specs/dead_letter_listener.qnt`（Quint Verify: 対象 / `main=dead_letter_listener` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `countIsUnsuppressedSeen` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:245`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem dead_letter_listener_count_is_unsuppressed_seen (s : State) (h : Inv s) : step s ⦃ s' => countIsUnsuppressedSeen s' ⦄` |
| `noLogWhileSuspended` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:247`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem dead_letter_listener_no_log_while_suspended (s : State) (h : Inv s) : step s ⦃ s' => noLogWhileSuspended s' ⦄` |
| `suspendAtLimit` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:249`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem dead_letter_listener_suspend_at_limit (s : State) (h : Inv s) : step s ⦃ s' => suspendAtLimit s' ⦄` |
| `resumeResetsCount` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:251`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem dead_letter_listener_resume_resets_count (s : State) (h : Inv s) : step s ⦃ s' => resumeResetsCount s' ⦄` |
| `deadlineIsStrict` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:253`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem dead_letter_listener_deadline_is_strict (s : State) (h : Inv s) : step s ⦃ s' => deadlineIsStrict s' ⦄` |
| `resumeNotLoggedIsExact` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:256`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem dead_letter_listener_resume_not_logged_is_exact (s : State) (h : Inv s) : step s ⦃ s' => resumeNotLoggedIsExact s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `receiveCounted` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:145`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_receiveCounted(s)}` `receiveCounted` `{Post_receiveCounted(s, s')}` の Hoare 三つ組で書ける | `theorem dead_letter_listener_receive_counted_spec (s : State) (hpre : Pre_receiveCounted s) : receiveCounted s ⦃ s' => Post_receiveCounted s s' ⦄` |
| `receiveDeadLetter` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:206`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_receiveDeadLetter(s)}` `receiveDeadLetter` `{Post_receiveDeadLetter(s, s')}` の Hoare 三つ組で書ける | `theorem dead_letter_listener_receive_dead_letter_spec (s : State) (hpre : Pre_receiveDeadLetter s) : receiveDeadLetter s ⦃ s' => Post_receiveDeadLetter s s' ⦄` |
| `receiveDropped` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:207`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_receiveDropped(s)}` `receiveDropped` `{Post_receiveDropped(s, s')}` の Hoare 三つ組で書ける | `theorem dead_letter_listener_receive_dropped_spec (s : State) (hpre : Pre_receiveDropped s) : receiveDropped s ⦃ s' => Post_receiveDropped s s' ⦄` |
| `receiveUnhandled` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:208`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_receiveUnhandled(s)}` `receiveUnhandled` `{Post_receiveUnhandled(s, s')}` の Hoare 三つ組で書ける | `theorem dead_letter_listener_receive_unhandled_spec (s : State) (hpre : Pre_receiveUnhandled s) : receiveUnhandled s ⦃ s' => Post_receiveUnhandled s s' ⦄` |
| `receiveSuppressed` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:211`) | **P** | `crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs` (`on_event`, `limit_value`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_receiveSuppressed(s)}` `receiveSuppressed` `{Post_receiveSuppressed(s, s')}` の Hoare 三つ組で書ける | `theorem dead_letter_listener_receive_suppressed_spec (s : State) (hpre : Pre_receiveSuppressed s) : receiveSuppressed s ⦃ s' => Post_receiveSuppressed s s' ⦄` |
| `tick` (`crates/fraktor-actor/specs/dead_letter_listener.qnt:224`) | **M** | 外部時計進行ステップ（Lean では `now` 引数の全称量化で表現） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `tick` + MBT 再生で検証） |

- その他の `action`（計 3 件）: init: `initWith`(:116), `init`(:136) / step: `step`(:238)

### 3.13 `crates/fraktor-actor/specs/death_pact_supervision.qnt`（Quint Verify: 対象 / `main=death_pact_supervision` / `invariant=invariant` / 項目2312: J2）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invI1Exclusivity` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:287`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) / `restart_history.rs` (`request_permission`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | `theorem death_pact_supervision_inv_i1_exclusivity (s : State) (h : Inv s) : step s ⦃ s' => invI1Exclusivity s' ⦄` |
| `invI2WatchWithNonDestructive` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:292`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) / `restart_history.rs` (`request_permission`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | `theorem death_pact_supervision_inv_i2_watch_with_non_destructive (s : State) (h : Inv s) : step s ⦃ s' => invI2WatchWithNonDestructive s' ⦄` |
| `invI3DefaultStopsDeathPact` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:297`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) / `restart_history.rs` (`request_permission`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | `theorem death_pact_supervision_inv_i3_default_stops_death_pact (s : State) (h : Inv s) : step s ⦃ s' => invI3DefaultStopsDeathPact s' ⦄` |
| `invI4StopPropagation` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:302`) | **M** | 停止した監視アクタから上位オブザーバへの非同期 Terminated 伝播（Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem death_pact_supervision_inv_i4_stop_propagation : Reachable s → invI4StopPropagation s`） |
| `invI5CustomRestartBudget` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:307`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) / `restart_history.rs` (`request_permission`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | `theorem death_pact_supervision_inv_i5_custom_restart_budget (s : State) (h : Inv s) : step s ⦃ s' => invI5CustomRestartBudget s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `watchedTerminates` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:131`) | **M** | 被監視アクタ終了イベント発生（ライフサイクル、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `watchedTerminates` + MBT 再生で検証） |
| `monitorHandlesTerminated` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:143`) | **M** | 通常受信による Terminated 処理（アクタ実行経路、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `monitorHandlesTerminated` + MBT 再生で検証） |
| `monitorUnhandledTerminated` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:154`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) / `restart_history.rs` (`request_permission`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_monitorUnhandledTerminated(s)}` `monitorUnhandledTerminated` `{Post_monitorUnhandledTerminated(s, s')}` の Hoare 三つ組で書ける | `theorem death_pact_supervision_monitor_unhandled_terminated_spec (s : State) (hpre : Pre_monitorUnhandledTerminated s) : monitorUnhandledTerminated s ⦃ s' => Post_monitorUnhandledTerminated s s' ⦄` |
| `monitorUnhandledCustom` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:182`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) / `restart_history.rs` (`request_permission`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_monitorUnhandledCustom(s)}` `monitorUnhandledCustom` `{Post_monitorUnhandledCustom(s, s')}` の Hoare 三つ組で書ける | `theorem death_pact_supervision_monitor_unhandled_custom_spec (s : State) (hpre : Pre_monitorUnhandledCustom s) : monitorUnhandledCustom s ⦃ s' => Post_monitorUnhandledCustom s s' ⦄` |
| `supervisorDecide` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:192`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) / `restart_history.rs` (`request_permission`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_supervisorDecide(s)}` `supervisorDecide` `{Post_supervisorDecide(s, s')}` の Hoare 三つ組で書ける | `theorem death_pact_supervision_supervisor_decide_spec (s : State) (hpre : Pre_supervisorDecide s) : supervisorDecide s ⦃ s' => Post_supervisorDecide s s' ⦄` |
| `monitorRestart` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:226`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) / `restart_history.rs` (`request_permission`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_monitorRestart(s)}` `monitorRestart` `{Post_monitorRestart(s, s')}` の Hoare 三つ組で書ける | `theorem death_pact_supervision_monitor_restart_spec (s : State) (hpre : Pre_monitorRestart s) : monitorRestart s ⦃ s' => Post_monitorRestart s s' ⦄` |
| `monitorStop` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:242`) | **M** | アクタ停止完了と通知予約（ライフサイクル、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `monitorStop` + MBT 再生で検証） |
| `notifyObserver` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:256`) | **M** | オブザーバへの非同期 Terminated 配信（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `notifyObserver` + MBT 再生で検証） |
| `idle` (`crates/fraktor-actor/specs/death_pact_supervision.qnt:266`) | **M** | 無操作ステップ（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `idle` + MBT 再生で検証） |

- その他の `action`（計 6 件）: bug: `initCurrentBug`(:128) / init: `initConfig`(:109), `initMode`(:119), `init`(:127), `initDefaultRestartsDeathPact`(:129) / step: `step`(:274)

### 3.14 `crates/fraktor-actor/specs/death_watch_debug.qnt`（Quint Verify: 対象 / `main=death_watch_debug` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/death_watch_debug.qnt:143`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` の watch 登録・解除デバッグログ発行判定（純粋論理式）（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem death_watch_debug_invariant (s : State) (h : Inv s) : step s ⦃ s' => invariant s' ⦄` |
| `supervisionInvariant` (`crates/fraktor-actor/specs/death_watch_debug.qnt:132`) | **M** | 親子ライフサイクルのログ出力順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem death_watch_debug_supervision_invariant : Reachable s → supervisionInvariant s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `addWatch` (`crates/fraktor-actor/specs/death_watch_debug.qnt:89`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` の watch 登録状態遷移（純粋フラグ更新）（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_addWatch(s)}` `addWatch` `{Post_addWatch(s, s')}` の Hoare 三つ組で書ける | `theorem death_watch_debug_add_watch_spec (s : State) (hpre : Pre_addWatch s) : addWatch s ⦃ s' => Post_addWatch s s' ⦄` |
| `removeWatch` (`crates/fraktor-actor/specs/death_watch_debug.qnt:90`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` の watch 解除状態遷移（純粋フラグ更新）（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_removeWatch(s)}` `removeWatch` `{Post_removeWatch(s, s')}` の Hoare 三つ組で書ける | `theorem death_watch_debug_remove_watch_spec (s : State) (hpre : Pre_removeWatch s) : removeWatch s ⦃ s' => Post_removeWatch s s' ⦄` |
| `startParentWithChild` (`crates/fraktor-actor/specs/death_watch_debug.qnt:101`) | **M** | 親子ライフサイクルのログ出力順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `startParentWithChild` + MBT 再生で検証） |
| `spawnFromMessage` (`crates/fraktor-actor/specs/death_watch_debug.qnt:110`) | **M** | 親子ライフサイクルのログ出力順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `spawnFromMessage` + MBT 再生で検証） |
| `stopThenSpawn` (`crates/fraktor-actor/specs/death_watch_debug.qnt:120`) | **M** | 親子ライフサイクルのログ出力順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopThenSpawn` + MBT 再生で検証） |

- その他の `action`（計 11 件）: init: `initWith`(:62), `initEnabled`(:66), `initDisabled`(:67), `initMissingLogs`(:68), `initSupervisionWith`(:70), `initSupervision`(:74), `initSupervisionDisabled`(:75), `initNoSupervise`(:76), `initLogWhileStopping`(:77), `init`(:79) / step: `step`(:128)

### 3.15 `crates/fraktor-actor/specs/dispatch_failure_reporting.qnt`（Quint Verify: 対象 / `main=dispatch_failure_reporting` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/dispatch_failure_reporting.qnt:77`) | **M** | スレッドローカル再入ガードとパニック巻き戻し寿命（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem dispatch_failure_reporting_invariant : Reachable s → invariant s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `report` (`crates/fraktor-actor/specs/dispatch_failure_reporting.qnt:45`) | **M** | スレッドローカル再入ガードとパニック巻き戻し寿命（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `report` + MBT 再生で検証） |
| `finish` (`crates/fraktor-actor/specs/dispatch_failure_reporting.qnt:56`) | **M** | スレッドローカル再入ガードとパニック巻き戻し寿命（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `finish` + MBT 再生で検証） |
| `unwind` (`crates/fraktor-actor/specs/dispatch_failure_reporting.qnt:63`) | **M** | スレッドローカル再入ガードとパニック巻き戻し寿命（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `unwind` + MBT 再生で検証） |

- その他の `action`（計 3 件）: helper: `record`(:39) / init: `init`(:32) / step: `step`(:69)

### 3.16 `crates/fraktor-actor/specs/escalate_supervision.qnt`（Quint Verify: 対象 / `main=escalate_supervision` / `invariant=invariant` / 項目2312: J2）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `onlyLocalDecisionsPublish` (`crates/fraktor-actor/specs/escalate_supervision.qnt:198`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | `theorem escalate_supervision_only_local_decisions_publish (s : State) (h : Inv s) : step s ⦃ s' => onlyLocalDecisionsPublish s' ⦄` |
| `everyTopLevelEndRunsTheHook` (`crates/fraktor-actor/specs/escalate_supervision.qnt:201`) | **M** | `/user` ガーディアンの終了フック呼び出し回数とアクタ寿命（Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem escalate_supervision_every_top_level_end_runs_the_hook : Reachable s → everyTopLevelEndRunsTheHook s`） |
| `everyCauseWasRaised` (`crates/fraktor-actor/specs/escalate_supervision.qnt:203`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | `theorem escalate_supervision_every_cause_was_raised (s : State) (h : Inv s) : step s ⦃ s' => everyCauseWasRaised s' ⦄` |
| `treeIsConsistent` (`crates/fraktor-actor/specs/escalate_supervision.qnt:205`) | **M** | 親子アクタ木の生存関係（ライフサイクル、Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem escalate_supervision_tree_is_consistent : Reachable s → treeIsConsistent s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `failC` (`crates/fraktor-actor/specs/escalate_supervision.qnt:150`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_failC(s)}` `failC` `{Post_failC(s, s')}` の Hoare 三つ組で書ける | `theorem escalate_supervision_fail_c_spec (s : State) (hpre : Pre_failC s) : failC s ⦃ s' => Post_failC s s' ⦄` |
| `failP` (`crates/fraktor-actor/specs/escalate_supervision.qnt:156`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_failP(s)}` `failP` `{Post_failP(s, s')}` の Hoare 三つ組で書ける | `theorem escalate_supervision_fail_p_spec (s : State) (hpre : Pre_failP s) : failP s ⦃ s' => Post_failP s s' ⦄` |
| `stopP` (`crates/fraktor-actor/specs/escalate_supervision.qnt:162`) | **M** | 親アクタ停止ライフサイクル（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopP` + MBT 再生で検証） |
| `spawnP` (`crates/fraktor-actor/specs/escalate_supervision.qnt:168`) | **M** | 親アクタ生成ライフサイクル（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `spawnP` + MBT 再生で検証） |
| `spawnC` (`crates/fraktor-actor/specs/escalate_supervision.qnt:174`) | **M** | 子アクタ生成ライフサイクル（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `spawnC` + MBT 再生で検証） |

- その他の `action`（計 4 件）: helper: `setWorld`(:142) / init: `initWith`(:179), `init`(:185) / step: `step`(:189)

### 3.17 `crates/fraktor-actor/specs/event_stream_init.qnt`（Quint Verify: 対象 / `main=event_stream_init` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `atMostOneWinner` (`crates/fraktor-actor/specs/event_stream_init.qnt:404`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_init_at_most_one_winner : Reachable s → atMostOneWinner s`） |
| `atMostOneInitDebug` (`crates/fraktor-actor/specs/event_stream_init.qnt:405`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_init_at_most_one_init_debug : Reachable s → atMostOneInitDebug s`） |
| `slotHoldsWinner` (`crates/fraktor-actor/specs/event_stream_init.qnt:406`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_init_slot_holds_winner : Reachable s → slotHoldsWinner s`） |
| `onlyWinnerRegisters` (`crates/fraktor-actor/specs/event_stream_init.qnt:409`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_init_only_winner_registers : Reachable s → onlyWinnerRegisters s`） |
| `noInstallWithoutBoundary` (`crates/fraktor-actor/specs/event_stream_init.qnt:413`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_init_no_install_without_boundary : Reachable s → noInstallWithoutBoundary s`） |
| `loserDebugMatchesSlot` (`crates/fraktor-actor/specs/event_stream_init.qnt:417`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_init_loser_debug_matches_slot : Reachable s → loserDebugMatchesSlot s`） |
| `loserDebugCountMatchesLosers` (`crates/fraktor-actor/specs/event_stream_init.qnt:422`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_init_loser_debug_count_matches_losers : Reachable s → loserDebugCountMatchesLosers s`） |
| `initDebugCountMatchesWinners` (`crates/fraktor-actor/specs/event_stream_init.qnt:424`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_init_init_debug_count_matches_winners : Reachable s → initDebugCountMatchesWinners s`） |
| `noLostRegistration` (`crates/fraktor-actor/specs/event_stream_init.qnt:425`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_init_no_lost_registration : Reachable s → noLostRegistration s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `initNoBoundary` (`crates/fraktor-actor/specs/event_stream_init.qnt:112`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `initNoBoundary` + MBT 再生で検証） |
| `initInstall` (`crates/fraktor-actor/specs/event_stream_init.qnt:130`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `initInstall` + MBT 再生で検証） |
| `initSnapshotAndRegister` (`crates/fraktor-actor/specs/event_stream_init.qnt:150`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `initSnapshotAndRegister` + MBT 再生で検証） |
| `initReject` (`crates/fraktor-actor/specs/event_stream_init.qnt:168`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `initReject` + MBT 再生で検証） |
| `subscribeAdd` (`crates/fraktor-actor/specs/event_stream_init.qnt:186`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `subscribeAdd` + MBT 再生で検証） |
| `subscribeRegister` (`crates/fraktor-actor/specs/event_stream_init.qnt:223`) | **M** | 複数呼び出し元の並行 CAS 初期化と購読競合のインターリービング（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `subscribeRegister` + MBT 再生で検証） |

- その他の `action`（計 11 件）: bug: `bugCheckEmpty`(:247), `bugStoreAfterCheck`(:264), `bugSnapshotBeforeInstall`(:280), `bugInstallFromSnapshot`(:297), `bugInstallBeforeBoundaryCheck`(:318), `stepBugCheckStoreSplit`(:349), `stepBugReverseSnapshot`(:364), `stepBugNoBoundaryGuard`(:378) / init: `initWith`(:92), `init`(:106) / step: `step`(:334)

### 3.18 `crates/fraktor-actor/specs/event_stream_unsubscriber.qnt`（Quint Verify: 対象 / `main=event_stream_unsubscriber` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `noStoppedSubscriber` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:418`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_unsubscriber_no_stopped_subscriber : Reachable s → noStoppedSubscriber s`） |
| `liveSubscribersAreWatched` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:421`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_unsubscriber_live_subscribers_are_watched : Reachable s → liveSubscribersAreWatched s`） |
| `noWatchWithoutSubscription` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:427`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_unsubscriber_no_watch_without_subscription : Reachable s → noWatchWithoutSubscription s`） |
| `watchedAreAlive` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:429`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_unsubscriber_watched_are_alive : Reachable s → watchedAreAlive s`） |
| `noRefusedLend` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:432`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem event_stream_unsubscriber_no_refused_lend : Reachable s → noRefusedLend s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `listenerSubscribesBeforeStart` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:98`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `listenerSubscribesBeforeStart` + MBT 再生で検証） |
| `startUnsubscriber` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:117`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `startUnsubscriber` + MBT 再生で検証） |
| `startSystem` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:134`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `startSystem` + MBT 再生で検証） |
| `subscribeOnSystemStream` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:152`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `subscribeOnSystemStream` + MBT 再生で検証） |
| `subscribe` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:170`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `subscribe` + MBT 再生で検証） |
| `unsubscribe` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:185`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `unsubscribe` + MBT 再生で検証） |
| `post` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:202`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `post` + MBT 再生で検証） |
| `stop` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:259`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stop` + MBT 再生で検証） |
| `deliverHead` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:279`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `deliverHead` + MBT 再生で検証） |
| `deliverNoticeWith` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:304`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `deliverNoticeWith` + MBT 再生で検証） |
| `deliverNotice` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:309`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `deliverNotice` + MBT 再生で検証） |
| `deliverTerminatedWith` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:320`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `deliverTerminatedWith` + MBT 再生で検証） |
| `deliverTerminated` (`crates/fraktor-actor/specs/event_stream_unsubscriber.qnt:334`) | **M** | EventStream と Unsubscriber アクター間の並行 watch/unwatch・ロック解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `deliverTerminated` + MBT 再生で検証） |

- その他の `action`（計 18 件）: bug: `lockToWatchBug`(:219), `watchAndUnlockBug`(:236), `deliverNoticeOwnedOnlyBug`(:313), `stepBugNoRegisterRecheck`(:354), `stepBugNoUnregisterRecheck`(:355), `stepBugLockToWatch`(:356), `stepBugOwnedOnly`(:357), `stepBugLockToWatchRegister`(:362), `stepBugOwnedOnlyForeignRegister`(:375), `stepBugSystemWithoutUnsubscriber`(:401), `stepBugSystemWithoutListener`(:402), `stepBugSystemKeepsStoppedSubscriber`(:403) / init: `init`(:75) / step: `stepWith`(:336), `step`(:351), `stepSystemWith`(:388), `stepSystemStart`(:399), `stepSystemStartOff`(:400)

### 3.19 `crates/fraktor-actor/specs/execution_permit.qnt`（Quint Verify: 対象 / `main=execution_permit` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `oneDriver` (`crates/fraktor-actor/specs/execution_permit.qnt:386`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem execution_permit_one_driver : Reachable s → oneDriver s`） |
| `ownerMatchesRecord` (`crates/fraktor-actor/specs/execution_permit.qnt:389`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem execution_permit_owner_matches_record : Reachable s → ownerMatchesRecord s`） |
| `recordNamesATake` (`crates/fraktor-actor/specs/execution_permit.qnt:392`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem execution_permit_record_names_a_take : Reachable s → recordNamesATake s`） |
| `framesMatchRecord` (`crates/fraktor-actor/specs/execution_permit.qnt:398`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem execution_permit_frames_match_record : Reachable s → framesMatchRecord s`） |
| `deadLettersAnswer` (`crates/fraktor-actor/specs/execution_permit.qnt:404`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem execution_permit_dead_letters_answer : Reachable s → deadLettersAnswer s`） |
| `waiterHoldsNothing` (`crates/fraktor-actor/specs/execution_permit.qnt:408`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem execution_permit_waiter_holds_nothing : Reachable s → waiterHoldsNothing s`） |
| `noWaitCycle` (`crates/fraktor-actor/specs/execution_permit.qnt:411`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem execution_permit_no_wait_cycle : Reachable s → noWaitCycle s`） |
| `noFreePermitWithWaiters` (`crates/fraktor-actor/specs/execution_permit.qnt:417`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem execution_permit_no_free_permit_with_waiters : Reachable s → noFreePermitWithWaiters s`） |
| `waitersMatchWaiting` (`crates/fraktor-actor/specs/execution_permit.qnt:421`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem execution_permit_waiters_match_waiting : Reachable s → waitersMatchWaiting s`） |
| `noWaitOnASleeper` (`crates/fraktor-actor/specs/execution_permit.qnt:426`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem execution_permit_no_wait_on_a_sleeper : Reachable s → noWaitOnASleeper s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `push` (`crates/fraktor-actor/specs/execution_permit.qnt:122`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `push` + MBT 再生で検証） |
| `callWith` (`crates/fraktor-actor/specs/execution_permit.qnt:130`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `callWith` + MBT 再生で検証） |
| `call` (`crates/fraktor-actor/specs/execution_permit.qnt:173`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `call` + MBT 再生で検証） |
| `sleep` (`crates/fraktor-actor/specs/execution_permit.qnt:190`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sleep` + MBT 再生で検証） |
| `wake` (`crates/fraktor-actor/specs/execution_permit.qnt:215`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `wake` + MBT 再生で検証） |
| `giveBack` (`crates/fraktor-actor/specs/execution_permit.qnt:263`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `giveBack` + MBT 再生で検証） |
| `leaveWith` (`crates/fraktor-actor/specs/execution_permit.qnt:287`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `leaveWith` + MBT 再生で検証） |
| `leave` (`crates/fraktor-actor/specs/execution_permit.qnt:289`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `leave` + MBT 再生で検証） |
| `unwindAll` (`crates/fraktor-actor/specs/execution_permit.qnt:302`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `unwindAll` + MBT 再生で検証） |
| `readDeadLettersWith` (`crates/fraktor-actor/specs/execution_permit.qnt:329`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `readDeadLettersWith` + MBT 再生で検証） |
| `readDeadLetters` (`crates/fraktor-actor/specs/execution_permit.qnt:341`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `readDeadLetters` + MBT 再生で検証） |
| `publicationSecondLend` (`crates/fraktor-actor/specs/execution_permit.qnt:348`) | **M** | 複数スレッドの実行許可排他・待機キュー・デッドロック回避（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `publicationSecondLend` + MBT 再生で検証） |

- その他の `action`（計 14 件）: bug: `bugCallWaitingWhileHolding`(:175), `bugSleepHolding`(:193), `bugLeaveBarging`(:291), `bugReadDeadLettersBorrowing`(:343) / helper: `keepWaits`(:114) / init: `initWith`(:93), `initRefusing`(:110), `init`(:112), `initAny`(:117) / step: `stepPublicationWith`(:363), `stepPublication`(:373), `stepPublicationFromAnotherContext`(:375), `stepPublicationWithoutReuse`(:377), `step`(:379)

### 3.20 `crates/fraktor-actor/specs/executor_timer_deadline.qnt`（Quint Verify: 対象 / `main=executor_timer_deadline` / `invariant=invariant` / 項目2312: J4）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `sameDelayOnSameWheel` (`crates/fraktor-actor/specs/executor_timer_deadline.qnt:154`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/wheel_state.rs` (`reserve`, `poll`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem executor_timer_deadline_same_delay_on_same_wheel (s : State) (h : Inv s) : step s ⦃ s' => sameDelayOnSameWheel s' ⦄` |
| `shortTimerNeedsALaterReading` (`crates/fraktor-actor/specs/executor_timer_deadline.qnt:159`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/wheel_state.rs` (`reserve`, `poll`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem executor_timer_deadline_short_timer_needs_a_later_reading (s : State) (h : Inv s) : step s ⦃ s' => shortTimerNeedsALaterReading s' ⦄` |
| `shortTimerKeepsNominalOccurrences` (`crates/fraktor-actor/specs/executor_timer_deadline.qnt:164`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/wheel_state.rs` (`reserve`, `poll`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem executor_timer_deadline_short_timer_keeps_nominal_occurrences (s : State) (h : Inv s) : step s ⦃ s' => shortTimerKeepsNominalOccurrences s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `startWheel` (`crates/fraktor-actor/specs/executor_timer_deadline.qnt:47`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/wheel_state.rs` (`reserve`, `poll`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_startWheel(s)}` `startWheel` `{Post_startWheel(s, s')}` の Hoare 三つ組で書ける | `theorem executor_timer_deadline_start_wheel_spec (s : State) (hpre : Pre_startWheel s) : startWheel s ⦃ s' => Post_startWheel s s' ⦄` |
| `reservePair` (`crates/fraktor-actor/specs/executor_timer_deadline.qnt:52`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/wheel_state.rs` (`reserve`, `poll`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_reservePair(s)}` `reservePair` `{Post_reservePair(s, s')}` の Hoare 三つ組で書ける | `theorem executor_timer_deadline_reserve_pair_spec (s : State) (hpre : Pre_reservePair s) : reservePair s ⦃ s' => Post_reservePair s s' ⦄` |
| `armShort` (`crates/fraktor-actor/specs/executor_timer_deadline.qnt:61`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/wheel_state.rs` (`reserve`, `poll`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_armShort(s)}` `armShort` `{Post_armShort(s, s')}` の Hoare 三つ組で書ける | `theorem executor_timer_deadline_arm_short_spec (s : State) (hpre : Pre_armShort s) : armShort s ⦃ s' => Post_armShort s s' ⦄` |
| `poll` (`crates/fraktor-actor/specs/executor_timer_deadline.qnt:79`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/wheel_state.rs` (`reserve`, `poll`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_poll(s)}` `poll` `{Post_poll(s, s')}` の Hoare 三つ組で書ける | `theorem executor_timer_deadline_poll_spec (s : State) (hpre : Pre_poll s) : poll s ⦃ s' => Post_poll s s' ⦄` |
| `cancel` (`crates/fraktor-actor/specs/executor_timer_deadline.qnt:93`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/wheel_state.rs` (`reserve`, `poll`, `cancel`)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_cancel(s)}` `cancel` `{Post_cancel(s, s')}` の Hoare 三つ組で書ける | `theorem executor_timer_deadline_cancel_spec (s : State) (hpre : Pre_cancel s) : cancel s ⦃ s' => Post_cancel s s' ⦄` |
| `advance` (`crates/fraktor-actor/specs/executor_timer_deadline.qnt:95`) | **M** | クロック進行と tick 中のクロック差し替えの時間順序・並行制御のため Quint + MBT 受け持ち | 不可（部分可）：クロック進行と tick 中のクロック差し替えの時間順序・並行制御のため Quint + MBT 受け持ち | `theorem executor_timer_deadline_advance_spec (s : State) (hpre : Pre_advance s) : advance s ⦃ s' => Post_advance s s' ⦄` |
| `replaceClock` (`crates/fraktor-actor/specs/executor_timer_deadline.qnt:127`) | **M** | クロック進行と tick 中のクロック差し替えの時間順序・並行制御のため Quint + MBT 受け持ち | 不可（部分可）：クロック進行と tick 中のクロック差し替えの時間順序・並行制御のため Quint + MBT 受け持ち | `theorem executor_timer_deadline_replace_clock_spec (s : State) (hpre : Pre_replaceClock s) : replaceClock s ⦃ s' => Post_replaceClock s s' ⦄` |
| `switchClockDuringTick` (`crates/fraktor-actor/specs/executor_timer_deadline.qnt:131`) | **M** | クロック進行と tick 中のクロック差し替えの時間順序・並行制御のため Quint + MBT 受け持ち | 不可（部分可）：クロック進行と tick 中のクロック差し替えの時間順序・並行制御のため Quint + MBT 受け持ち | `theorem executor_timer_deadline_switch_clock_during_tick_spec (s : State) (hpre : Pre_switchClockDuringTick s) : switchClockDuringTick s ⦃ s' => Post_switchClockDuringTick s s' ⦄` |

- その他の `action`（計 3 件）: init: `initWithTick`(:42), `init`(:45) / step: `step`(:144)

### 3.21 `crates/fraktor-actor/specs/failure_catcher_replacement.qnt`（Quint Verify: 対象 / `main=failure_catcher_replacement` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/failure_catcher_replacement.qnt:75`) | **M** | ロック外での旧 catcher の `Drop` 再入と置換順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem failure_catcher_replacement_invariant : Reachable s → invariant s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `install` (`crates/fraktor-actor/specs/failure_catcher_replacement.qnt:41`) | **M** | ロック外での旧 catcher の `Drop` 再入と置換順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `install` + MBT 再生で検証） |
| `dropRetired` (`crates/fraktor-actor/specs/failure_catcher_replacement.qnt:48`) | **M** | ロック外での旧 catcher の `Drop` 再入と置換順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `dropRetired` + MBT 再生で検証） |
| `reenter` (`crates/fraktor-actor/specs/failure_catcher_replacement.qnt:57`) | **M** | ロック外での旧 catcher の `Drop` 再入と置換順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `reenter` + MBT 再生で検証） |
| `finish` (`crates/fraktor-actor/specs/failure_catcher_replacement.qnt:64`) | **M** | ロック外での旧 catcher の `Drop` 再入と置換順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `finish` + MBT 再生で検証） |

- その他の `action`（計 2 件）: init: `init`(:35) / step: `step`(:71)

### 3.22 `crates/fraktor-actor/specs/failure_cause.qnt`（Quint Verify: 対象 / `main=failure_cause` / `invariant=invariant` / 項目2312: J2）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `hooksSeeDecidedCauses` (`crates/fraktor-actor/specs/failure_cause.qnt:143`) | **?** | 原因値の引き回し自体は純粋だが、親子再起動フック呼び出し順序（ライフサイクル）と密結合（https://github.com/ideo-plus/fraktor-rs/issues/1708） | `theorem failure_cause_hooks_see_decided_causes (s : State) (h : Inv s) : step s ⦃ s' => hooksSeeDecidedCauses s' ⦄`（境界要判断） |
| `postRestartWrapsADecidedCause` (`crates/fraktor-actor/specs/failure_cause.qnt:149`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` の `PostRestart` 原因ラップ純粋判定（https://github.com/ideo-plus/fraktor-rs/issues/1702） | `theorem failure_cause_post_restart_wraps_a_decided_cause (s : State) (h : Inv s) : step s ⦃ s' => postRestartWrapsADecidedCause s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `childThrows` (`crates/fraktor-actor/specs/failure_cause.qnt:69`) | **M** | 親子再起動フック間の失敗原因伝播ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `childThrows` + MBT 再生で検証） |
| `decideAtP` (`crates/fraktor-actor/specs/failure_cause.qnt:75`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) の親監督判定（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_decideAtP(s)}` `decideAtP` `{Post_decideAtP(s, s')}` の Hoare 三つ組で書ける | `theorem failure_cause_decide_at_p_spec (s : State) (hpre : Pre_decideAtP s) : decideAtP s ⦃ s' => Post_decideAtP s s' ⦄` |
| `decideAtG` (`crates/fraktor-actor/specs/failure_cause.qnt:89`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) のガーディアン監督判定（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_decideAtG(s)}` `decideAtG` `{Post_decideAtG(s, s')}` の Hoare 三つ組で書ける | `theorem failure_cause_decide_at_g_spec (s : State) (hpre : Pre_decideAtG s) : decideAtG s ⦃ s' => Post_decideAtG s s' ⦄` |
| `restartParent` (`crates/fraktor-actor/specs/failure_cause.qnt:101`) | **M** | 親子再起動フック間の失敗原因伝播ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `restartParent` + MBT 再生で検証） |
| `restartChild` (`crates/fraktor-actor/specs/failure_cause.qnt:113`) | **M** | 親子再起動フック間の失敗原因伝播ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `restartChild` + MBT 再生で検証） |
| `stopChild` (`crates/fraktor-actor/specs/failure_cause.qnt:129`) | **M** | 親子再起動フック間の失敗原因伝播ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopChild` + MBT 再生で検証） |
| `stopParent` (`crates/fraktor-actor/specs/failure_cause.qnt:134`) | **M** | 親子再起動フック間の失敗原因伝播ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopParent` + MBT 再生で検証） |

- その他の `action`（計 3 件）: init: `initWith`(:54), `init`(:55) / step: `step`(:155)

### 3.23 `crates/fraktor-actor/specs/fatal_stop_unwind.qnt`（Quint Verify: 対象 / `main=fatal_stop_unwind` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `endIsReachable` (`crates/fraktor-actor/specs/fatal_stop_unwind.qnt:125`) | **M** | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem fatal_stop_unwind_end_is_reachable : Reachable s → endIsReachable s`） |
| `noForeignDropUnderLock` (`crates/fraktor-actor/specs/fatal_stop_unwind.qnt:126`) | **M** | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem fatal_stop_unwind_no_foreign_drop_under_lock : Reachable s → noForeignDropUnderLock s`） |
| `boundaryClosesAfterTheDrop` (`crates/fraktor-actor/specs/fatal_stop_unwind.qnt:127`) | **M** | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem fatal_stop_unwind_boundary_closes_after_the_drop : Reachable s → boundaryClosesAfterTheDrop s`） |
| `completesAfterTheBoundary` (`crates/fraktor-actor/specs/fatal_stop_unwind.qnt:128`) | **M** | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem fatal_stop_unwind_completes_after_the_boundary : Reachable s → completesAfterTheBoundary s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `failFatally` (`crates/fraktor-actor/specs/fatal_stop_unwind.qnt:63`) | **M** | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `failFatally` + MBT 再生で検証） |
| `drive` (`crates/fraktor-actor/specs/fatal_stop_unwind.qnt:70`) | **M** | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `drive` + MBT 再生で検証） |
| `release` (`crates/fraktor-actor/specs/fatal_stop_unwind.qnt:75`) | **M** | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `release` + MBT 再生で検証） |
| `dropCell` (`crates/fraktor-actor/specs/fatal_stop_unwind.qnt:81`) | **M** | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `dropCell` + MBT 再生で検証） |
| `unwind` (`crates/fraktor-actor/specs/fatal_stop_unwind.qnt:95`) | **M** | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `unwind` + MBT 再生で検証） |
| `closeBoundary` (`crates/fraktor-actor/specs/fatal_stop_unwind.qnt:111`) | **M** | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `closeBoundary` + MBT 再生で検証） |
| `complete` (`crates/fraktor-actor/specs/fatal_stop_unwind.qnt:116`) | **M** | 致死失敗時のセル `Drop` パニック巻き戻しとロック外解放順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `complete` + MBT 再生で検証） |

- その他の `action`（計 5 件）: bug: `unwindBugLeavesFatalClear`(:100), `dropCellBugUnderLock`(:106) / init: `initWith`(:53), `init`(:58) / step: `step`(:121)

### 3.24 `crates/fraktor-actor/specs/fsm_handle_reentry.qnt`（Quint Verify: 対象 / `main=fsm_handle_reentry` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `noUserCodeUnderTheLock` (`crates/fraktor-actor/specs/fsm_handle_reentry.qnt:134`) | **M** | ロック解放後のスナップショット可視性とユーザコード再入（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem fsm_handle_reentry_no_user_code_under_the_lock : Reachable s → noUserCodeUnderTheLock s`） |
| `userCodeReadsTheSnapshotBeforeTheCall` (`crates/fraktor-actor/specs/fsm_handle_reentry.qnt:137`) | **M** | ロック解放後のスナップショット可視性とユーザコード再入（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem fsm_handle_reentry_user_code_reads_the_snapshot_before_the_call : Reachable s → userCodeReadsTheSnapshotBeforeTheCall s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `userCodeReads` (`crates/fraktor-actor/specs/fsm_handle_reentry.qnt:53`) | **M** | ロック解放後のスナップショット可視性とユーザコード再入（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `userCodeReads` + MBT 再生で検証） |
| `install` (`crates/fraktor-actor/specs/fsm_handle_reentry.qnt:62`) | **M** | ロック解放後のスナップショット可視性とユーザコード再入（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `install` + MBT 再生で検証） |
| `write` (`crates/fraktor-actor/specs/fsm_handle_reentry.qnt:73`) | **M** | ロック解放後のスナップショット可視性とユーザコード再入（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `write` + MBT 再生で検証） |
| `readName` (`crates/fraktor-actor/specs/fsm_handle_reentry.qnt:91`) | **M** | ロック解放後のスナップショット可視性とユーザコード再入（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `readName` + MBT 再生で検証） |
| `readData` (`crates/fraktor-actor/specs/fsm_handle_reentry.qnt:101`) | **M** | ロック解放後のスナップショット可視性とユーザコード再入（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `readData` + MBT 再生で検証） |
| `hasState` (`crates/fraktor-actor/specs/fsm_handle_reentry.qnt:112`) | **M** | ロック解放後のスナップショット可視性とユーザコード再入（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `hasState` + MBT 再生で検証） |

- その他の `action`（計 3 件）: helper: `unchangedSnapshot`(:84) / init: `init`(:37) / step: `step`(:121)

### 3.25 `crates/fraktor-actor/specs/fsm_termination.qnt`（Quint Verify: 対象 / `main=fsm_termination` / `invariant=invariant` / 項目2312: J1）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `oncePerReason` (`crates/fraktor-actor/specs/fsm_termination.qnt:149`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_termination_once_per_reason (s : State) (h : Inv s) : step s ⦃ s' => oncePerReason s' ⦄` |
| `handlerSawKeptState` (`crates/fraktor-actor/specs/fsm_termination.qnt:152`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_termination_handler_saw_kept_state (s : State) (h : Inv s) : step s ⦃ s' => handlerSawKeptState s' ⦄` |
| `stoppedCalledHandler` (`crates/fraktor-actor/specs/fsm_termination.qnt:155`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_termination_stopped_called_handler (s : State) (h : Inv s) : step s ⦃ s' => stoppedCalledHandler s' ⦄` |
| `stoppedShowsNothing` (`crates/fraktor-actor/specs/fsm_termination.qnt:157`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_termination_stopped_shows_nothing (s : State) (h : Inv s) : step s ⦃ s' => stoppedShowsNothing s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `terminate` (`crates/fraktor-actor/specs/fsm_termination.qnt:44`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_terminate(s)}` `terminate` `{Post_terminate(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_termination_terminate_spec (s : State) (hpre : Pre_terminate s) : terminate s ⦃ s' => Post_terminate s s' ⦄` |
| `stopFromState` (`crates/fraktor-actor/specs/fsm_termination.qnt:63`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_stopFromState(s)}` `stopFromState` `{Post_stopFromState(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_termination_stop_from_state_spec (s : State) (hpre : Pre_stopFromState s) : stopFromState s ⦃ s' => Post_stopFromState s s' ⦄` |
| `stopWithData` (`crates/fraktor-actor/specs/fsm_termination.qnt:66`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_stopWithData(s)}` `stopWithData` `{Post_stopWithData(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_termination_stop_with_data_spec (s : State) (hpre : Pre_stopWithData s) : stopWithData s ⦃ s' => Post_stopWithData s s' ⦄` |
| `stopExternally` (`crates/fraktor-actor/specs/fsm_termination.qnt:69`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_stopExternally(s)}` `stopExternally` `{Post_stopExternally(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_termination_stop_externally_spec (s : State) (hpre : Pre_stopExternally s) : stopExternally s ⦃ s' => Post_stopExternally s s' ⦄` |
| `gotoMissing` (`crates/fraktor-actor/specs/fsm_termination.qnt:73`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_gotoMissing(s)}` `gotoMissing` `{Post_gotoMissing(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_termination_goto_missing_spec (s : State) (hpre : Pre_gotoMissing s) : gotoMissing s ⦃ s' => Post_gotoMissing s s' ⦄` |
| `tick` (`crates/fraktor-actor/specs/fsm_termination.qnt:76`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_tick(s)}` `tick` `{Post_tick(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_termination_tick_spec (s : State) (hpre : Pre_tick s) : tick s ⦃ s' => Post_tick s s' ⦄` |
| `bump` (`crates/fraktor-actor/specs/fsm_termination.qnt:87`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`terminate`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_bump(s)}` `bump` `{Post_bump(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_termination_bump_spec (s : State) (hpre : Pre_bump s) : bump s ⦃ s' => Post_bump s s' ⦄` |

- その他の `action`（計 5 件）: bug: `stopExternallyBugIgnoresGuard`(:100), `stopWithDataBugOldData`(:111), `bumpBugKeepsReason`(:128) / init: `init`(:34) / step: `step`(:138)

### 3.26 `crates/fraktor-actor/specs/fsm_timing.qnt`（Quint Verify: 対象 / `main=fsm_timing` / `invariant=invariant` / 項目2312: J1）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `namedDispatchMatches` (`crates/fraktor-actor/specs/fsm_timing.qnt:1104`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_timing_named_dispatch_matches (s : State) (h : Inv s) : step s ⦃ s' => namedDispatchMatches s' ⦄` |
| `armedMatchesSelection` (`crates/fraktor-actor/specs/fsm_timing.qnt:1038`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_timing_armed_matches_selection (s : State) (h : Inv s) : step s ⦃ s' => armedMatchesSelection s' ⦄` |
| `infiniteNeverArms` (`crates/fraktor-actor/specs/fsm_timing.qnt:1065`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_timing_infinite_never_arms (s : State) (h : Inv s) : step s ⦃ s' => infiniteNeverArms s' ⦄` |
| `staleStateNeverFires` (`crates/fraktor-actor/specs/fsm_timing.qnt:1067`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_timing_stale_state_never_fires (s : State) (h : Inv s) : step s ⦃ s' => staleStateNeverFires s' ⦄` |
| `matchingStateMarkIsAccepted` (`crates/fraktor-actor/specs/fsm_timing.qnt:1071`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_timing_matching_state_mark_is_accepted (s : State) (h : Inv s) : step s ⦃ s' => matchingStateMarkIsAccepted s' ⦄` |
| `currentGenStateMarkIsLive` (`crates/fraktor-actor/specs/fsm_timing.qnt:1078`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_timing_current_gen_state_mark_is_live (s : State) (h : Inv s) : step s ⦃ s' => currentGenStateMarkIsLive s' ⦄` |
| `staleNamedNeverFires` (`crates/fraktor-actor/specs/fsm_timing.qnt:1082`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_timing_stale_named_never_fires (s : State) (h : Inv s) : step s ⦃ s' => staleNamedNeverFires s' ⦄` |
| `stoppedNeverArms` (`crates/fraktor-actor/specs/fsm_timing.qnt:1086`) | **M** | アクタ停止ライフサイクル後のタイマ再武装・発火禁止の順序性質のため Quint + MBT 受け持ち | `theorem fsm_timing_stopped_never_arms (s : State) (h : Inv s) : step s ⦃ s' => stoppedNeverArms s' ⦄` |
| `stoppedNeverFires` (`crates/fraktor-actor/specs/fsm_timing.qnt:1087`) | **M** | アクタ停止ライフサイクル後のタイマ再武装・発火禁止の順序性質のため Quint + MBT 受け持ち | `theorem fsm_timing_stopped_never_fires (s : State) (h : Inv s) : step s ⦃ s' => stoppedNeverFires s' ⦄` |
| `stateTimerFiresOnce` (`crates/fraktor-actor/specs/fsm_timing.qnt:1089`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_timing_state_timer_fires_once (s : State) (h : Inv s) : step s ⦃ s' => stateTimerFiresOnce s' ⦄` |
| `singleLeavesTable` (`crates/fraktor-actor/specs/fsm_timing.qnt:1093`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_timing_single_leaves_table (s : State) (h : Inv s) : step s ⦃ s' => singleLeavesTable s' ⦄` |
| `singleFiresOnce` (`crates/fraktor-actor/specs/fsm_timing.qnt:1097`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_timing_single_fires_once (s : State) (h : Inv s) : step s ⦃ s' => singleFiresOnce s' ⦄` |
| `repeatStaysInTable` (`crates/fraktor-actor/specs/fsm_timing.qnt:1100`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_timing_repeat_stays_in_table (s : State) (h : Inv s) : step s ⦃ s' => repeatStaysInTable s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `applyTransitionWith` (`crates/fraktor-actor/specs/fsm_timing.qnt:349`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_applyTransitionWith(s)}` `applyTransitionWith` `{Post_applyTransitionWith(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_timing_apply_transition_with_spec (s : State) (hpre : Pre_applyTransitionWith s) : applyTransitionWith s ⦃ s' => Post_applyTransitionWith s s' ⦄` |
| `applyTransition` (`crates/fraktor-actor/specs/fsm_timing.qnt:401`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_applyTransition(s)}` `applyTransition` `{Post_applyTransition(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_timing_apply_transition_spec (s : State) (hpre : Pre_applyTransition s) : applyTransition s ⦃ s' => Post_applyTransition s s' ⦄` |
| `receiveOrdinaryWith` (`crates/fraktor-actor/specs/fsm_timing.qnt:417`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_receive_ordinary_with_spec (s : State) (hpre : Pre_receiveOrdinaryWith s) : receiveOrdinaryWith s ⦃ s' => Post_receiveOrdinaryWith s s' ⦄` |
| `receiveOrdinary` (`crates/fraktor-actor/specs/fsm_timing.qnt:440`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_receive_ordinary_spec (s : State) (hpre : Pre_receiveOrdinary s) : receiveOrdinary s ⦃ s' => Post_receiveOrdinary s s' ⦄` |
| `startNamedTimerWith` (`crates/fraktor-actor/specs/fsm_timing.qnt:446`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_startNamedTimerWith(s)}` `startNamedTimerWith` `{Post_startNamedTimerWith(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_timing_start_named_timer_with_spec (s : State) (hpre : Pre_startNamedTimerWith s) : startNamedTimerWith s ⦃ s' => Post_startNamedTimerWith s s' ⦄` |
| `startNamedTimer` (`crates/fraktor-actor/specs/fsm_timing.qnt:466`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_startNamedTimer(s)}` `startNamedTimer` `{Post_startNamedTimer(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_timing_start_named_timer_spec (s : State) (hpre : Pre_startNamedTimer s) : startNamedTimer s ⦃ s' => Post_startNamedTimer s s' ⦄` |
| `cancelNamedTimerWith` (`crates/fraktor-actor/specs/fsm_timing.qnt:470`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_cancelNamedTimerWith(s)}` `cancelNamedTimerWith` `{Post_cancelNamedTimerWith(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_timing_cancel_named_timer_with_spec (s : State) (hpre : Pre_cancelNamedTimerWith s) : cancelNamedTimerWith s ⦃ s' => Post_cancelNamedTimerWith s s' ⦄` |
| `cancelNamedTimer` (`crates/fraktor-actor/specs/fsm_timing.qnt:490`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_cancelNamedTimer(s)}` `cancelNamedTimer` `{Post_cancelNamedTimer(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_timing_cancel_named_timer_spec (s : State) (hpre : Pre_cancelNamedTimer s) : cancelNamedTimer s ⦃ s' => Post_cancelNamedTimer s s' ⦄` |
| `namedTimerDue` (`crates/fraktor-actor/specs/fsm_timing.qnt:495`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_named_timer_due_spec (s : State) (hpre : Pre_namedTimerDue s) : namedTimerDue s ⦃ s' => Post_namedTimerDue s s' ⦄` |
| `stateTimerDueWith` (`crates/fraktor-actor/specs/fsm_timing.qnt:527`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_state_timer_due_with_spec (s : State) (hpre : Pre_stateTimerDueWith s) : stateTimerDueWith s ⦃ s' => Post_stateTimerDueWith s s' ⦄` |
| `stateTimerDue` (`crates/fraktor-actor/specs/fsm_timing.qnt:559`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_state_timer_due_spec (s : State) (hpre : Pre_stateTimerDue s) : stateTimerDue s ⦃ s' => Post_stateTimerDue s s' ⦄` |
| `acceptNamedWith` (`crates/fraktor-actor/specs/fsm_timing.qnt:563`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_acceptNamedWith(s)}` `acceptNamedWith` `{Post_acceptNamedWith(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_timing_accept_named_with_spec (s : State) (hpre : Pre_acceptNamedWith s) : acceptNamedWith s ⦃ s' => Post_acceptNamedWith s s' ⦄` |
| `dropNamed` (`crates/fraktor-actor/specs/fsm_timing.qnt:604`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_dropNamed(s)}` `dropNamed` `{Post_dropNamed(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_timing_drop_named_spec (s : State) (hpre : Pre_dropNamed s) : dropNamed s ⦃ s' => Post_dropNamed s s' ⦄` |
| `receiveNamedMark` (`crates/fraktor-actor/specs/fsm_timing.qnt:628`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_receive_named_mark_spec (s : State) (hpre : Pre_receiveNamedMark s) : receiveNamedMark s ⦃ s' => Post_receiveNamedMark s s' ⦄` |
| `acceptState` (`crates/fraktor-actor/specs/fsm_timing.qnt:637`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_acceptState(s)}` `acceptState` `{Post_acceptState(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_timing_accept_state_spec (s : State) (hpre : Pre_acceptState s) : acceptState s ⦃ s' => Post_acceptState s s' ⦄` |
| `dropState` (`crates/fraktor-actor/specs/fsm_timing.qnt:662`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_dropState(s)}` `dropState` `{Post_dropState(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_timing_drop_state_spec (s : State) (hpre : Pre_dropState s) : dropState s ⦃ s' => Post_dropState s s' ⦄` |
| `receiveStateMark` (`crates/fraktor-actor/specs/fsm_timing.qnt:684`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_receive_state_mark_spec (s : State) (hpre : Pre_receiveStateMark s) : receiveStateMark s ⦃ s' => Post_receiveStateMark s s' ⦄` |
| `restartWith` (`crates/fraktor-actor/specs/fsm_timing.qnt:698`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_restart_with_spec (s : State) (hpre : Pre_restartWith s) : restartWith s ⦃ s' => Post_restartWith s s' ⦄` |
| `restartActor` (`crates/fraktor-actor/specs/fsm_timing.qnt:732`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_restart_actor_spec (s : State) (hpre : Pre_restartActor s) : restartActor s ⦃ s' => Post_restartActor s s' ⦄` |
| `stopWithTiming` (`crates/fraktor-actor/specs/fsm_timing.qnt:736`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_stop_with_timing_spec (s : State) (hpre : Pre_stopWithTiming s) : stopWithTiming s ⦃ s' => Post_stopWithTiming s s' ⦄` |
| `stopWith` (`crates/fraktor-actor/specs/fsm_timing.qnt:770`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_stop_with_spec (s : State) (hpre : Pre_stopWith s) : stopWith s ⦃ s' => Post_stopWith s s' ⦄` |
| `stopActor` (`crates/fraktor-actor/specs/fsm_timing.qnt:773`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_stop_actor_spec (s : State) (hpre : Pre_stopActor s) : stopActor s ⦃ s' => Post_stopActor s s' ⦄` |
| `receiveStopWith` (`crates/fraktor-actor/specs/fsm_timing.qnt:776`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_receive_stop_with_spec (s : State) (hpre : Pre_receiveStopWith s) : receiveStopWith s ⦃ s' => Post_receiveStopWith s s' ⦄` |
| `receiveStop` (`crates/fraktor-actor/specs/fsm_timing.qnt:782`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_receive_stop_spec (s : State) (hpre : Pre_receiveStop s) : receiveStop s ⦃ s' => Post_receiveStop s s' ⦄` |
| `startTimedPoisonPill` (`crates/fraktor-actor/specs/fsm_timing.qnt:815`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_start_timed_poison_pill_spec (s : State) (hpre : Pre_startTimedPoisonPill s) : startTimedPoisonPill s ⦃ s' => Post_startTimedPoisonPill s s' ⦄` |
| `startZeroRepeat` (`crates/fraktor-actor/specs/fsm_timing.qnt:832`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_start_zero_repeat_spec (s : State) (hpre : Pre_startZeroRepeat s) : startZeroRepeat s ⦃ s' => Post_startZeroRepeat s s' ⦄` |
| `cancelInFailingHandler` (`crates/fraktor-actor/specs/fsm_timing.qnt:842`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_cancel_in_failing_handler_spec (s : State) (hpre : Pre_cancelInFailingHandler s) : cancelInFailingHandler s ⦃ s' => Post_cancelInFailingHandler s s' ⦄` |
| `advanceTimedClock` (`crates/fraktor-actor/specs/fsm_timing.qnt:851`) | **M** | メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：メッセージ受信・タイマ満了・再起動・停止・失敗ハンドラ・クロック進行のライフサイクル／時間順序のため Quint + MBT 受け持ち | `theorem fsm_timing_advance_timed_clock_spec (s : State) (hpre : Pre_advanceTimedClock s) : advanceTimedClock s ⦃ s' => Post_advanceTimedClock s s' ⦄` |
| `setStateTimed` (`crates/fraktor-actor/specs/fsm_timing.qnt:866`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_mark.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/fsm_timer_flush.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_setStateTimed(s)}` `setStateTimed` `{Post_setStateTimed(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_timing_set_state_timed_spec (s : State) (hpre : Pre_setStateTimed s) : setStateTimed s ⦃ s' => Post_setStateTimed s s' ⦄` |

- その他の `action`（計 21 件）: init: `initWithTick`(:259), `init`(:296) / helper: `keepLifecycle`(:298), `keepTimers`(:304), `keepMarks`(:311), `keepStateMachine`(:316), `keepStaleFlags`(:332), `keepFireLog`(:338), `keepNegativeControlGhosts`(:909) / step: `keepTimersDuringTimedStep`(:792), `step`(:999) / bug: `bugForMaxIgnored`(:926), `bugStayDropsDefaultTimeout`(:934), `bugUnhandledDoesNotRearm`(:943), `bugSameStateGotoDoesNotRearm`(:951), `bugNoOverrideNeverArms`(:960), `bugUnhandledOnlyNeverArms`(:969), `bugStayKeepsOldTimer`(:979), `bugRestartReusesInstanceId`(:984), `bugNamedMarkKeepsGeneration`(:989), `bugStateTimerFiresTwice`(:997)

### 3.27 `crates/fraktor-actor/specs/fsm_transition.qnt`（Quint Verify: 対象 / `main=fsm_transition` / `invariant=invariant` / 項目2312: J1）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `notifiedAreLiveListeners` (`crates/fraktor-actor/specs/fsm_transition.qnt:202`) | **M** | 停止リスナへの非同期 Terminated 通知と配信順序の競合（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem fsm_transition_notified_are_live_listeners : Reachable s → notifiedAreLiveListeners s`） |
| `stayNotifiesNobody` (`crates/fraktor-actor/specs/fsm_transition.qnt:203`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`make_transition` の Stay 分岐)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_transition_stay_notifies_nobody (s : State) (h : Inv s) : step s ⦃ s' => stayNotifiesNobody s' ⦄` |
| `stoppedAreOutAfterNotice` (`crates/fraktor-actor/specs/fsm_transition.qnt:206`) | **M** | 停止リスナへの非同期 Terminated 通知と配信順序の競合（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem fsm_transition_stopped_are_out_after_notice : Reachable s → stoppedAreOutAfterNotice s`） |
| `noLiveDeliveryToStopped` (`crates/fraktor-actor/specs/fsm_transition.qnt:207`) | **M** | 停止リスナへの非同期 Terminated 通知と配信順序の競合（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem fsm_transition_no_live_delivery_to_stopped : Reachable s → noLiveDeliveryToStopped s`） |
| `subscribeAnswersCurrent` (`crates/fraktor-actor/specs/fsm_transition.qnt:209`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (購読時の現在状態応答判定)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_transition_subscribe_answers_current (s : State) (h : Inv s) : step s ⦃ s' => subscribeAnswersCurrent s' ⦄` |
| `nextStateDataClearedAfterTransition` (`crates/fraktor-actor/specs/fsm_transition.qnt:448`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`make_transition`, `next_state_data`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_transition_next_state_data_cleared_after_transition (s : State) (h : Inv s) : step s ⦃ s' => nextStateDataClearedAfterTransition s' ⦄` |
| `onTransitionSawPrevAndNextData` (`crates/fraktor-actor/specs/fsm_transition.qnt:450`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`make_transition`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | `theorem fsm_transition_on_transition_saw_prev_and_next_data (s : State) (h : Inv s) : step s ⦃ s' => onTransitionSawPrevAndNextData s' ⦄` |
| `unstashedDeliveredInNewState` (`crates/fraktor-actor/specs/fsm_transition.qnt:453`) | **M** | unstash 後の再配信順序と状態遷移ライフサイクルの結合は Quint + MBT 受け持ち | `theorem fsm_transition_unstashed_delivered_in_new_state (s : State) (h : Inv s) : step s ⦃ s' => unstashedDeliveredInNewState s' ⦄` |
| `pendingUnstashedOnlyInNewState` (`crates/fraktor-actor/specs/fsm_transition.qnt:455`) | **M** | unstash 保留キューと新状態配信の順序は Quint + MBT 受け持ち | `theorem fsm_transition_pending_unstashed_only_in_new_state (s : State) (h : Inv s) : step s ⦃ s' => pendingUnstashedOnlyInNewState s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `subscribe` (`crates/fraktor-actor/specs/fsm_transition.qnt:51`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` の購読登録と現在状態応答遷移（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_subscribe(s)}` `subscribe` `{Post_subscribe(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_transition_subscribe_spec (s : State) (hpre : Pre_subscribe s) : subscribe s ⦃ s' => Post_subscribe s s' ⦄` |
| `unsubscribe` (`crates/fraktor-actor/specs/fsm_transition.qnt:76`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` の購読解除遷移（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_unsubscribe(s)}` `unsubscribe` `{Post_unsubscribe(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_transition_unsubscribe_spec (s : State) (hpre : Pre_unsubscribe s) : unsubscribe s ⦃ s' => Post_unsubscribe s s' ⦄` |
| `stopListener` (`crates/fraktor-actor/specs/fsm_transition.qnt:90`) | **M** | 停止リスナへの非同期 Terminated 通知と配信順序の競合（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopListener` + MBT 再生で検証） |
| `processNotice` (`crates/fraktor-actor/specs/fsm_transition.qnt:105`) | **M** | 停止リスナへの非同期 Terminated 通知と配信順序の競合（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `processNotice` + MBT 再生で検証） |
| `tick` (`crates/fraktor-actor/specs/fsm_transition.qnt:123`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`make_transition`) の状態遷移通知（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_tick(s)}` `tick` `{Post_tick(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_transition_tick_spec (s : State) (hpre : Pre_tick s) : tick s ⦃ s' => Post_tick s s' ⦄` |
| `stay` (`crates/fraktor-actor/specs/fsm_transition.qnt:138`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`make_transition`) の Stay 無通知遷移（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可：`{Pre_stay(s)}` `stay` `{Post_stay(s, s')}` の Hoare 三つ組で書ける | `theorem fsm_transition_stay_spec (s : State) (hpre : Pre_stay s) : stay s ⦃ s' => Post_stay s s' ⦄` |
| `stashWork` (`crates/fraktor-actor/specs/fsm_transition.qnt:241`) | **M** | stash 蓄積と再配信順序のため Quint + MBT 受け持ち | 部分可（Hoare 形式で書けるが stash 蓄積と再配信の順序検証は Quint + MBT 受け持ち） | `theorem fsm_transition_stash_work_spec (s : State) (hpre : Pre_stashWork s) : stashWork s ⦃ s' => Post_stashWork s s' ⦄` |
| `unstashAndGoto` (`crates/fraktor-actor/specs/fsm_transition.qnt:269`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition.rs` (`make_transition`)（https://github.com/ideo-plus/fraktor-rs/issues/1705） | 可（Hoare：`Pre: 状態遷移要求 → Post: 新状態へ遷移し unstash 対象を新状態配信へ移す`） | `theorem fsm_transition_unstash_and_goto_spec (s : State) (hpre : Pre_unstashAndGoto s) : unstashAndGoto s ⦃ s' => Post_unstashAndGoto s s' ⦄` |
| `deliverUnstashed` (`crates/fraktor-actor/specs/fsm_transition.qnt:296`) | **M** | unstash 再配信のライフサイクル順序のため Quint + MBT 受け持ち | 部分可（Hoare 形式で書けるが unstash 再配信のライフサイクル順序は Quint + MBT 受け持ち） | `theorem fsm_transition_deliver_unstashed_spec (s : State) (hpre : Pre_deliverUnstashed s) : deliverUnstashed s ⦃ s' => Post_deliverUnstashed s s' ⦄` |

- その他の `action`（計 4 件）: bug: `stayBugNotifies`(:153), `processNoticeBugKeeps`(:168) / init: `init`(:37) / step: `step`(:186)

### 3.28 `crates/fraktor-actor/specs/hot_swap.qnt`（Quint Verify: 対象 / `main=hot_swap` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `liveStackNonEmpty` (`crates/fraktor-actor/specs/hot_swap.qnt:295`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem hot_swap_live_stack_non_empty (s : State) (h : Inv s) : step s ⦃ s' => liveStackNonEmpty s' ⦄` |
| `stoppedStackEmpty` (`crates/fraktor-actor/specs/hot_swap.qnt:298`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem hot_swap_stopped_stack_empty (s : State) (h : Inv s) : step s ⦃ s' => stoppedStackEmpty s' ⦄` |
| `validBehaviorsOnStack` (`crates/fraktor-actor/specs/hot_swap.qnt:301`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem hot_swap_valid_behaviors_on_stack (s : State) (h : Inv s) : step s ⦃ s' => validBehaviorsOnStack s' ⦄` |
| `activeFrameMatchesPhase` (`crates/fraktor-actor/specs/hot_swap.qnt:304`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem hot_swap_active_frame_matches_phase (s : State) (h : Inv s) : step s ⦃ s' => activeFrameMatchesPhase s' ⦄` |
| `dispatchMatchesStackHead` (`crates/fraktor-actor/specs/hot_swap.qnt:308`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem hot_swap_dispatch_matches_stack_head (s : State) (h : Inv s) : step s ⦃ s' => dispatchMatchesStackHead s' ⦄` |
| `discardOldPreservesLowerFrames` (`crates/fraktor-actor/specs/hot_swap.qnt:311`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem hot_swap_discard_old_preserves_lower_frames (s : State) (h : Inv s) : step s ⦃ s' => discardOldPreservesLowerFrames s' ⦄` |
| `pushPreservesAllPreviousFrames` (`crates/fraktor-actor/specs/hot_swap.qnt:318`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem hot_swap_push_preserves_all_previous_frames (s : State) (h : Inv s) : step s ⦃ s' => pushPreservesAllPreviousFrames s' ⦄` |
| `unbecomeRevertsToTailOrInit` (`crates/fraktor-actor/specs/hot_swap.qnt:325`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem hot_swap_unbecome_reverts_to_tail_or_init (s : State) (h : Inv s) : step s ⦃ s' => unbecomeRevertsToTailOrInit s' ⦄` |
| `finishConstructPreservesCtorBecome` (`crates/fraktor-actor/specs/hot_swap.qnt:331`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem hot_swap_finish_construct_preserves_ctor_become (s : State) (h : Inv s) : step s ⦃ s' => finishConstructPreservesCtorBecome s' ⦄` |
| `restartClearsBehaviorStack` (`crates/fraktor-actor/specs/hot_swap.qnt:337`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem hot_swap_restart_clears_behavior_stack (s : State) (h : Inv s) : step s ⦃ s' => restartClearsBehaviorStack s' ⦄` |
| `resumePreservesBehaviorStack` (`crates/fraktor-actor/specs/hot_swap.qnt:340`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem hot_swap_resume_preserves_behavior_stack (s : State) (h : Inv s) : step s ⦃ s' => resumePreservesBehaviorStack s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `ctorBecomeWith` (`crates/fraktor-actor/specs/hot_swap.qnt:114`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_ctorBecomeWith(s)}` `ctorBecomeWith` `{Post_ctorBecomeWith(s, s')}` の Hoare 三つ組で書ける | `theorem hot_swap_ctor_become_with_spec (s : State) (hpre : Pre_ctorBecomeWith s) : ctorBecomeWith s ⦃ s' => Post_ctorBecomeWith s s' ⦄` |
| `finishConstructWith` (`crates/fraktor-actor/specs/hot_swap.qnt:134`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_finishConstructWith(s)}` `finishConstructWith` `{Post_finishConstructWith(s, s')}` の Hoare 三つ組で書ける | `theorem hot_swap_finish_construct_with_spec (s : State) (hpre : Pre_finishConstructWith s) : finishConstructWith s ⦃ s' => Post_finishConstructWith s s' ⦄` |
| `beginReceiveWith` (`crates/fraktor-actor/specs/hot_swap.qnt:149`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_beginReceiveWith(s)}` `beginReceiveWith` `{Post_beginReceiveWith(s, s')}` の Hoare 三つ組で書ける | `theorem hot_swap_begin_receive_with_spec (s : State) (hpre : Pre_beginReceiveWith s) : beginReceiveWith s ⦃ s' => Post_beginReceiveWith s s' ⦄` |
| `becomeInReceiveWith` (`crates/fraktor-actor/specs/hot_swap.qnt:168`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_becomeInReceiveWith(s)}` `becomeInReceiveWith` `{Post_becomeInReceiveWith(s, s')}` の Hoare 三つ組で書ける | `theorem hot_swap_become_in_receive_with_spec (s : State) (hpre : Pre_becomeInReceiveWith s) : becomeInReceiveWith s ⦃ s' => Post_becomeInReceiveWith s s' ⦄` |
| `unbecomeInReceiveWith` (`crates/fraktor-actor/specs/hot_swap.qnt:189`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_unbecomeInReceiveWith(s)}` `unbecomeInReceiveWith` `{Post_unbecomeInReceiveWith(s, s')}` の Hoare 三つ組で書ける | `theorem hot_swap_unbecome_in_receive_with_spec (s : State) (hpre : Pre_unbecomeInReceiveWith s) : unbecomeInReceiveWith s ⦃ s' => Post_unbecomeInReceiveWith s s' ⦄` |
| `finishReceive` (`crates/fraktor-actor/specs/hot_swap.qnt:205`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_finishReceive(s)}` `finishReceive` `{Post_finishReceive(s, s')}` の Hoare 三つ組で書ける | `theorem hot_swap_finish_receive_spec (s : State) (hpre : Pre_finishReceive s) : finishReceive s ⦃ s' => Post_finishReceive s s' ⦄` |
| `failAndRestartWith` (`crates/fraktor-actor/specs/hot_swap.qnt:222`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_failAndRestartWith(s)}` `failAndRestartWith` `{Post_failAndRestartWith(s, s')}` の Hoare 三つ組で書ける | `theorem hot_swap_fail_and_restart_with_spec (s : State) (hpre : Pre_failAndRestartWith s) : failAndRestartWith s ⦃ s' => Post_failAndRestartWith s s' ⦄` |
| `failAndResumeWith` (`crates/fraktor-actor/specs/hot_swap.qnt:238`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_failAndResumeWith(s)}` `failAndResumeWith` `{Post_failAndResumeWith(s, s')}` の Hoare 三つ組で書ける | `theorem hot_swap_fail_and_resume_with_spec (s : State) (hpre : Pre_failAndResumeWith s) : failAndResumeWith s ⦃ s' => Post_failAndResumeWith s s' ⦄` |
| `failAndResume` (`crates/fraktor-actor/specs/hot_swap.qnt:252`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_failAndResume(s)}` `failAndResume` `{Post_failAndResume(s, s')}` の Hoare 三つ組で書ける | `theorem hot_swap_fail_and_resume_spec (s : State) (hpre : Pre_failAndResume s) : failAndResume s ⦃ s' => Post_failAndResume s s' ⦄` |
| `stopActor` (`crates/fraktor-actor/specs/hot_swap.qnt:256`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/behavior_stack.rs` (`new`, `change`, `push`, `pop`, `take_running`, `finish_running`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_stopActor(s)}` `stopActor` `{Post_stopActor(s, s')}` の Hoare 三つ組で書ける | `theorem hot_swap_stop_actor_spec (s : State) (hpre : Pre_stopActor s) : stopActor s ⦃ s' => Post_stopActor s s' ⦄` |

- その他の `action`（計 3 件）: init: `init`(:100) / step: `stepBy`(:273), `step`(:287)

### 3.29 `crates/fraktor-actor/specs/index_reentry.qnt`（Quint Verify: 対象 / `main=index_reentry` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `noUserCodeUnderTheLock` (`crates/fraktor-actor/specs/index_reentry.qnt:195`) | **M** | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem index_reentry_no_user_code_under_the_lock : Reachable s → noUserCodeUnderTheLock s`） |
| `snapshotIsCurrentUntilAWrite` (`crates/fraktor-actor/specs/index_reentry.qnt:198`) | **M** | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem index_reentry_snapshot_is_current_until_a_write : Reachable s → snapshotIsCurrentUntilAWrite s`） |
| `userCodeSeesItsKey` (`crates/fraktor-actor/specs/index_reentry.qnt:200`) | **M** | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem index_reentry_user_code_sees_its_key : Reachable s → userCodeSeesItsKey s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `enterUserCode` (`crates/fraktor-actor/specs/index_reentry.qnt:53`) | **M** | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `enterUserCode` + MBT 再生で検証） |
| `writeWithoutUserCode` (`crates/fraktor-actor/specs/index_reentry.qnt:67`) | **M** | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `writeWithoutUserCode` + MBT 再生で検証） |
| `begin` (`crates/fraktor-actor/specs/index_reentry.qnt:80`) | **M** | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `begin` + MBT 再生で検証） |
| `nestedRead` (`crates/fraktor-actor/specs/index_reentry.qnt:99`) | **M** | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `nestedRead` + MBT 再生で検証） |
| `nestedPut` (`crates/fraktor-actor/specs/index_reentry.qnt:111`) | **M** | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `nestedPut` + MBT 再生で検証） |
| `nestedRemove` (`crates/fraktor-actor/specs/index_reentry.qnt:121`) | **M** | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `nestedRemove` + MBT 再生で検証） |
| `finish` (`crates/fraktor-actor/specs/index_reentry.qnt:135`) | **M** | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `finish` + MBT 再生で検証） |
| `retry` (`crates/fraktor-actor/specs/index_reentry.qnt:154`) | **M** | 不変テーブル公開・ロック外ユーザコード再入・CAS 再試行（並行制御のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `retry` + MBT 再生で検証） |

- その他の `action`（計 4 件）: bug: `beginBugUnderTheLock`(:165) / helper: `unchangedOuter`(:87) / init: `init`(:37) / step: `step`(:181)

### 3.30 `crates/fraktor-actor/specs/listeners_order.qnt`（Quint Verify: 対象 / `main=listeners_order` / `invariant=invariant` / 項目2312: J8）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `walkFollowsTheOrder` (`crates/fraktor-actor/specs/listeners_order.qnt:74`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor_ref/actor_ref_value.rs` (`Ord::cmp` 全順序)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem listeners_order_walk_follows_the_order (s : State) (h : Inv s) : step s ⦃ s' => walkFollowsTheOrder s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `listen` (`crates/fraktor-actor/specs/listeners_order.qnt:42`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor_ref/actor_ref_value.rs` (`Ord::cmp` 全順序)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_listen(s)}` `listen` `{Post_listen(s, s')}` の Hoare 三つ組で書ける | `theorem listeners_order_listen_spec (s : State) (hpre : Pre_listen s) : listen s ⦃ s' => Post_listen s s' ⦄` |
| `deafen` (`crates/fraktor-actor/specs/listeners_order.qnt:50`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor_ref/actor_ref_value.rs` (`Ord::cmp` 全順序)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_deafen(s)}` `deafen` `{Post_deafen(s, s')}` の Hoare 三つ組で書ける | `theorem listeners_order_deafen_spec (s : State) (hpre : Pre_deafen s) : deafen s ⦃ s' => Post_deafen s s' ⦄` |

- その他の `action`（計 4 件）: bug: `bugListen`(:57), `stepBugRegistrationOrder`(:68) / init: `init`(:35) / step: `step`(:63)

### 3.31 `crates/fraktor-actor/specs/lock_owner.qnt`（Quint Verify: 対象 / `main=lock_owner` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `cellRecordNamesTheHolder` (`crates/fraktor-actor/specs/lock_owner.qnt:190`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem lock_owner_cell_record_names_the_holder : Reachable s → cellRecordNamesTheHolder s`） |
| `monitorRecordNamesTheHolder` (`crates/fraktor-actor/specs/lock_owner.qnt:191`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem lock_owner_monitor_record_names_the_holder : Reachable s → monitorRecordNamesTheHolder s`） |
| `cellOpensOnce` (`crates/fraktor-actor/specs/lock_owner.qnt:194`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem lock_owner_cell_opens_once : Reachable s → cellOpensOnce s`） |
| `depthCountsTheSections` (`crates/fraktor-actor/specs/lock_owner.qnt:195`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem lock_owner_depth_counts_the_sections : Reachable s → depthCountsTheSections s`） |
| `waitersHoldNothing` (`crates/fraktor-actor/specs/lock_owner.qnt:197`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem lock_owner_waiters_hold_nothing : Reachable s → waitersHoldNothing s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `enterCell` (`crates/fraktor-actor/specs/lock_owner.qnt:68`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `enterCell` + MBT 再生で検証） |
| `reenterCell` (`crates/fraktor-actor/specs/lock_owner.qnt:90`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `reenterCell` + MBT 再生で検証） |
| `leaveCell` (`crates/fraktor-actor/specs/lock_owner.qnt:103`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `leaveCell` + MBT 再生で検証） |
| `returnFromCell` (`crates/fraktor-actor/specs/lock_owner.qnt:122`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `returnFromCell` + MBT 再生で検証） |
| `unwindFromCell` (`crates/fraktor-actor/specs/lock_owner.qnt:123`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `unwindFromCell` + MBT 再生で検証） |
| `enterMonitor` (`crates/fraktor-actor/specs/lock_owner.qnt:126`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `enterMonitor` + MBT 再生で検証） |
| `leaveMonitor` (`crates/fraktor-actor/specs/lock_owner.qnt:147`) | **M** | `LockCell` / `ReentrantMonitor` のスレッド所有権と待機排他（並行・ロックのため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `leaveMonitor` + MBT 再生で検証） |

- その他の `action`（計 4 件）: helper: `unchangedCell`(:59), `unchangedMonitor`(:60) / init: `init`(:41) / step: `step`(:175)

### 3.32 `crates/fraktor-actor/specs/mailbox_close_drain.qnt`（Quint Verify: 対象 / `main=mailbox_close_drain` / `invariant=invariant` / 項目2312: J7）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `systemMessagesExactlyOnce` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:182`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem mailbox_close_drain_system_messages_exactly_once : Reachable s → systemMessagesExactlyOnce s`） |
| `placementOrder` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:195`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem mailbox_close_drain_placement_order : Reachable s → placementOrder s`） |
| `fifoWithinEachPlacement` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:202`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem mailbox_close_drain_fifo_within_each_placement : Reachable s → fifoWithinEachPlacement s`） |
| `noInvocationAfterSeal` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:210`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem mailbox_close_drain_no_invocation_after_seal : Reachable s → noInvocationAfterSeal s`） |
| `doneHasPublishedEverything` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:220`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem mailbox_close_drain_done_has_published_everything : Reachable s → doneHasPublishedEverything s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `start` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:49`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `start` + MBT 再生で検証） |
| `baseline` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:57`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `baseline` + MBT 再生で検証） |
| `noTail` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:58`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `noTail` + MBT 再生で検証） |
| `current` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:60`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `current` + MBT 再生で検証） |
| `withChild` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:61`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `withChild` + MBT 再生で検証） |
| `withOpenUnwind` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:62`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `withOpenUnwind` + MBT 再生で検証） |
| `drain` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:63`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `drain` + MBT 再生で検証） |
| `handle` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:78`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `handle` + MBT 再生で検証） |
| `childFinishes` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:87`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `childFinishes` + MBT 再生で検証） |
| `sendDuringFailingInvocation` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:97`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendDuringFailingInvocation` + MBT 再生で検証） |
| `restoreOnOpenUnwind` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:107`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `restoreOnOpenUnwind` + MBT 再生で検証） |
| `sendBeforeSeal` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:114`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendBeforeSeal` + MBT 再生で検証） |
| `finishHook` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:120`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `finishHook` + MBT 再生で検証） |
| `seal` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:125`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `seal` + MBT 再生で検証） |
| `cleanSystem` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:133`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `cleanSystem` + MBT 再生で検証） |
| `cleanNormal` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:139`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `cleanNormal` + MBT 再生で検証） |
| `finishCleanup` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:146`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `finishCleanup` + MBT 再生で検証） |
| `routeTail` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:153`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `routeTail` + MBT 再生で検証） |
| `finishRun` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:159`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `finishRun` + MBT 再生で検証） |
| `sendAfterSeal` (`crates/fraktor-actor/specs/mailbox_close_drain.qnt:166`) | **M** | メールボックス閉鎖・バッチ排出・子停止待ち・unwind 復元のライフサイクル順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendAfterSeal` + MBT 再生で検証） |

- その他の `action`（計 2 件）: init: `init`(:59) / step: `step`(:172)

### 3.33 `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt`（Quint Verify: 対象 / `main=mailbox_dead_letter_routing` / `invariant=invariant` / 項目2312: J7）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt:101`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (溢れ・停止時 dead-letter 振り分け表)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | `theorem mailbox_dead_letter_routing_invariant (s : State) (h : Inv s) : step s ⦃ s' => invariant s' ⦄` |
| `eachTellAccountedFor` (`crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt:97`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (溢れ・停止時 dead-letter 振り分け表)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | `theorem mailbox_dead_letter_routing_each_tell_accounted_for (s : State) (h : Inv s) : step s ⦃ s' => eachTellAccountedFor s' ⦄` |
| `rejectedOnSender` (`crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt:92`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (溢れ・停止時 dead-letter 振り分け表)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | `theorem mailbox_dead_letter_routing_rejected_on_sender (s : State) (h : Inv s) : step s ⦃ s' => rejectedOnSender s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `tellAccepted` (`crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt:39`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (溢れ・停止時 dead-letter 振り分け表)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | 可：`{Pre_tellAccepted(s)}` `tellAccepted` `{Post_tellAccepted(s, s')}` の Hoare 三つ組で書ける | `theorem mailbox_dead_letter_routing_tell_accepted_spec (s : State) (hpre : Pre_tellAccepted s) : tellAccepted s ⦃ s' => Post_tellAccepted s s' ⦄` |
| `tellOverflow` (`crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt:53`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (溢れ・停止時 dead-letter 振り分け表)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | 可：`{Pre_tellOverflow(s)}` `tellOverflow` `{Post_tellOverflow(s, s')}` の Hoare 三つ組で書ける | `theorem mailbox_dead_letter_routing_tell_overflow_spec (s : State) (hpre : Pre_tellOverflow s) : tellOverflow s ⦃ s' => Post_tellOverflow s s' ⦄` |
| `tellStopped` (`crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt:64`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` / `mailbox_status.rs` (溢れ・停止時 dead-letter 振り分け表)（https://github.com/ideo-plus/fraktor-rs/issues/1706） | 可：`{Pre_tellStopped(s)}` `tellStopped` `{Post_tellStopped(s, s')}` の Hoare 三つ組で書ける | `theorem mailbox_dead_letter_routing_tell_stopped_spec (s : State) (hpre : Pre_tellStopped s) : tellStopped s ⦃ s' => Post_tellStopped s s' ⦄` |
| `drain` (`crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt:80`) | **M** | メールボックス排出実行ループ（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `drain` + MBT 再生で検証） |
| `stop` (`crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt:85`) | **M** | アクタ停止と閉鎖境界（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stop` + MBT 再生で検証） |

- その他の `action`（計 5 件）: init: `initWith`(:25), `init`(:30), `initDropOverflow`(:31), `initDeferStopped`(:32) / step: `step`(:90)

### 3.34 `crates/fraktor-actor/specs/pipe_to_and_forward.qnt`（Quint Verify: 対象 / `main=pipe_to_and_forward` / `invariant=invariant` / 項目2312: J5）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `validForwardHop` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:455`) | **M** | 複数アクタ連鎖の生存・停止時 dead-letter・非同期返信到達の順序性質のため Quint + MBT 受け持ち | `theorem pipe_to_and_forward_valid_forward_hop (s : State) (h : Inv s) : step s ⦃ s' => validForwardHop s' ⦄` |
| `chainHolderAlive` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:499`) | **M** | 複数アクタ連鎖の生存・停止時 dead-letter・非同期返信到達の順序性質のため Quint + MBT 受け持ち | `theorem pipe_to_and_forward_chain_holder_alive (s : State) (h : Inv s) : step s ⦃ s' => chainHolderAlive s' ⦄` |
| `stopDeadLettersChainMessage` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:502`) | **M** | 複数アクタ連鎖の生存・停止時 dead-letter・非同期返信到達の順序性質のため Quint + MBT 受け持ち | `theorem pipe_to_and_forward_stop_dead_letters_chain_message (s : State) (h : Inv s) : step s ⦃ s' => stopDeadLettersChainMessage s' ⦄` |
| `askReplyPipedWithoutSender` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:510`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/pipe.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs` (`pipe_to`, `forward`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | `theorem pipe_to_and_forward_ask_reply_piped_without_sender (s : State) (h : Inv s) : step s ⦃ s' => askReplyPipedWithoutSender s' ⦄` |
| `pipeSuccessDeliversValueAndSender` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:458`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/pipe.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs` (`pipe_to`, `forward`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | `theorem pipe_to_and_forward_pipe_success_delivers_value_and_sender (s : State) (h : Inv s) : step s ⦃ s' => pipeSuccessDeliversValueAndSender s' ⦄` |
| `pipeFailureWrapsStatusFailureAndSender` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:469`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/pipe.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs` (`pipe_to`, `forward`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | `theorem pipe_to_and_forward_pipe_failure_wraps_status_failure_and_sender (s : State) (h : Inv s) : step s ⦃ s' => pipeFailureWrapsStatusFailureAndSender s' ⦄` |
| `forwardPreservesOriginalSender` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:480`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/pipe.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs` (`pipe_to`, `forward`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | `theorem pipe_to_and_forward_forward_preserves_original_sender (s : State) (h : Inv s) : step s ⦃ s' => forwardPreservesOriginalSender s' ⦄` |
| `replyReachesOriginalSender` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:488`) | **M** | 複数アクタ連鎖の生存・停止時 dead-letter・非同期返信到達の順序性質のため Quint + MBT 受け持ち | `theorem pipe_to_and_forward_reply_reaches_original_sender (s : State) (h : Inv s) : step s ⦃ s' => replyReachesOriginalSender s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `startPipe` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:130`) | **M** | 非同期パイプ起動・アクタ間連鎖送信・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：非同期パイプ起動・アクタ間連鎖送信・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem pipe_to_and_forward_start_pipe_spec (s : State) (hpre : Pre_startPipe s) : startPipe s ⦃ s' => Post_startPipe s s' ⦄` |
| `completePipeSuccessWith` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:158`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/pipe.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs` (`pipe_to`, `forward`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_completePipeSuccessWith(s)}` `completePipeSuccessWith` `{Post_completePipeSuccessWith(s, s')}` の Hoare 三つ組で書ける | `theorem pipe_to_and_forward_complete_pipe_success_with_spec (s : State) (hpre : Pre_completePipeSuccessWith s) : completePipeSuccessWith s ⦃ s' => Post_completePipeSuccessWith s s' ⦄` |
| `completePipeFailureWith` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:191`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/pipe.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs` (`pipe_to`, `forward`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_completePipeFailureWith(s)}` `completePipeFailureWith` `{Post_completePipeFailureWith(s, s')}` の Hoare 三つ組で書ける | `theorem pipe_to_and_forward_complete_pipe_failure_with_spec (s : State) (hpre : Pre_completePipeFailureWith s) : completePipeFailureWith s ⦃ s' => Post_completePipeFailureWith s s' ⦄` |
| `sendTellChain` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:231`) | **M** | 非同期パイプ起動・アクタ間連鎖送信・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：非同期パイプ起動・アクタ間連鎖送信・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem pipe_to_and_forward_send_tell_chain_spec (s : State) (hpre : Pre_sendTellChain s) : sendTellChain s ⦃ s' => Post_sendTellChain s s' ⦄` |
| `sendAskChain` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:263`) | **M** | 非同期パイプ起動・アクタ間連鎖送信・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：非同期パイプ起動・アクタ間連鎖送信・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem pipe_to_and_forward_send_ask_chain_spec (s : State) (hpre : Pre_sendAskChain s) : sendAskChain s ⦃ s' => Post_sendAskChain s s' ⦄` |
| `forwardHopWith` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:293`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/pipe.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs` (`pipe_to`, `forward`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_forwardHopWith(s)}` `forwardHopWith` `{Post_forwardHopWith(s, s')}` の Hoare 三つ組で書ける | `theorem pipe_to_and_forward_forward_hop_with_spec (s : State) (hpre : Pre_forwardHopWith s) : forwardHopWith s ⦃ s' => Post_forwardHopWith s s' ⦄` |
| `replierReply` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:325`) | **M** | 非同期パイプ起動・アクタ間連鎖送信・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：非同期パイプ起動・アクタ間連鎖送信・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem pipe_to_and_forward_replier_reply_spec (s : State) (hpre : Pre_replierReply s) : replierReply s ⦃ s' => Post_replierReply s s' ⦄` |
| `stopActor` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:362`) | **M** | 非同期パイプ起動・アクタ間連鎖送信・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：非同期パイプ起動・アクタ間連鎖送信・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem pipe_to_and_forward_stop_actor_spec (s : State) (hpre : Pre_stopActor s) : stopActor s ⦃ s' => Post_stopActor s s' ⦄` |
| `pipeAskReply` (`crates/fraktor-actor/specs/pipe_to_and_forward.qnt:394`) | **P** | `crates/fraktor-actor-kernel/src/kernel/pattern/pipe.rs` / `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs` (`pipe_to`, `forward`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_pipeAskReply(s)}` `pipeAskReply` `{Post_pipeAskReply(s, s')}` の Hoare 三つ組で書ける | `theorem pipe_to_and_forward_pipe_ask_reply_spec (s : State) (hpre : Pre_pipeAskReply s) : pipeAskReply s ⦃ s' => Post_pipeAskReply s s' ⦄` |

- その他の `action`（計 5 件）: init: `init`(:105) / step: `startPipeStep`(:425), `sendTellChainStep`(:431), `stopActorStep`(:436), `step`(:441)

### 3.35 `crates/fraktor-actor/specs/pool_routee_supervision.qnt`（Quint Verify: 対象 / `main=pool_routee_supervision` / `invariant=invariant` / 項目2312: J2）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/pool_routee_supervision.qnt:88`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`, pool supervision 方針)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | `theorem pool_routee_supervision_invariant (s : State) (h : Inv s) : step s ⦃ s' => invariant s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `grow` (`crates/fraktor-actor/specs/pool_routee_supervision.qnt:67`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`, pool supervision 方針)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_grow(s)}` `grow` `{Post_grow(s, s')}` の Hoare 三つ組で書ける | `theorem pool_routee_supervision_grow_spec (s : State) (hpre : Pre_grow s) : grow s ⦃ s' => Post_grow s s' ⦄` |
| `failFirst` (`crates/fraktor-actor/specs/pool_routee_supervision.qnt:83`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`, pool supervision 方針)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_failFirst(s)}` `failFirst` `{Post_failFirst(s, s')}` の Hoare 三つ組で書ける | `theorem pool_routee_supervision_fail_first_spec (s : State) (hpre : Pre_failFirst s) : failFirst s ⦃ s' => Post_failFirst s s' ⦄` |
| `failLast` (`crates/fraktor-actor/specs/pool_routee_supervision.qnt:84`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`, pool supervision 方針)（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_failLast(s)}` `failLast` `{Post_failLast(s, s')}` の Hoare 三つ組で書ける | `theorem pool_routee_supervision_fail_last_spec (s : State) (hpre : Pre_failLast s) : failLast s ⦃ s' => Post_failLast s s' ⦄` |

- その他の `action`（計 5 件）: init: `initWith`(:62), `init`(:63), `initRestartInPool`(:64), `initGrownRestartsAlone`(:65) / step: `step`(:86)

### 3.36 `crates/fraktor-actor/specs/post_restart_supervision.qnt`（Quint Verify: 対象 / `main=post_restart_supervision` / `invariant=invariant` / 項目2312: J2）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:204`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem post_restart_supervision_invariant : Reachable s → invariant s`） |
| `onlySupervisorIssuesStop` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:200`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem post_restart_supervision_only_supervisor_issues_stop : Reachable s → onlySupervisorIssuesStop s`） |
| `replayBeforeDelivery` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:202`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem post_restart_supervision_replay_before_delivery : Reachable s → replayBeforeDelivery s`） |
| `currentUidOnly` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:203`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor_ref/uid_selector.rs` (`admits`) / 親 UID 照合判定（https://github.com/ideo-plus/fraktor-rs/issues/1702） | `theorem post_restart_supervision_current_uid_only (s : State) (h : Inv s) : step s ⦃ s' => currentUidOnly s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `receiveFailure` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:120`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `receiveFailure` + MBT 再生で検証） |
| `receiveUserMessage` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:126`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `receiveUserMessage` + MBT 再生で検証） |
| `parentHandles` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:131`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (`choose_decision`) の親監督処理（UID 照合＋判定）（https://github.com/ideo-plus/fraktor-rs/issues/1702） | 可：`{Pre_parentHandles(s)}` `parentHandles` `{Post_parentHandles(s, s')}` の Hoare 三つ組で書ける | `theorem post_restart_supervision_parent_handles_spec (s : State) (hpre : Pre_parentHandles s) : parentHandles s ⦃ s' => Post_parentHandles s s' ⦄` |
| `runRecreate` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:136`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `runRecreate` + MBT 再生で検証） |
| `lastChildEndsWithFailedRestart` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:154`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `lastChildEndsWithFailedRestart` + MBT 再生で検証） |
| `replayKeptRecreate` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:159`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `replayKeptRecreate` + MBT 再生で検証） |
| `handleTerminate` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:164`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `handleTerminate` + MBT 再生で検証） |
| `handleResume` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:180`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `handleResume` + MBT 再生で検証） |
| `chooseDecision` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:207`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `chooseDecision` + MBT 再生で検証） |
| `followUpWithoutCause` (`crates/fraktor-actor/specs/post_restart_supervision.qnt:234`) | **M** | 親子キューのリプレイ順と停止発行元の非同期ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `followUpWithoutCause` + MBT 再生で検証） |

- その他の `action`（計 8 件）: init: `initWith`(:52), `init`(:53), `initG2`(:149), `initWithOldFailure`(:220), `initWithoutInstance`(:226), `initG2ForSampling`(:254), `initOldUidForSampling`(:255) / step: `step`(:212)

### 3.37 `crates/fraktor-actor/specs/receive_timeout.qnt`（Quint Verify: 対象 / `main=receive_timeout` / `invariant=invariant` / 項目2312: J4）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `scheduledOnlyWhenFinite` (`crates/fraktor-actor/specs/receive_timeout.qnt:413`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem receive_timeout_scheduled_only_when_finite (s : State) (h : Inv s) : step s ⦃ s' => scheduledOnlyWhenFinite s' ⦄` |
| `firedAreDeliveredOrQueued` (`crates/fraktor-actor/specs/receive_timeout.qnt:414`) | **M** | 発火済みタイムアウトのメールボックス配送・破棄の保存則（実行ループのため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem receive_timeout_fired_are_delivered_or_queued : Reachable s → firedAreDeliveredOrQueued s`） |
| `droppedOnlyWhenStopped` (`crates/fraktor-actor/specs/receive_timeout.qnt:415`) | **M** | アクタ停止とキュー破棄のライフサイクル（Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem receive_timeout_dropped_only_when_stopped : Reachable s → droppedOnlyWhenStopped s`） |
| `liveActorDropsNothing` (`crates/fraktor-actor/specs/receive_timeout.qnt:416`) | **M** | 生存中アクタの配送保証（メールボックス実行系のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem receive_timeout_live_actor_drops_nothing : Reachable s → liveActorDropsNothing s`） |
| `oneMessagePerFiring` (`crates/fraktor-actor/specs/receive_timeout.qnt:420`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem receive_timeout_one_message_per_firing (s : State) (h : Inv s) : step s ⦃ s' => oneMessagePerFiring s' ⦄` |
| `notInfluencingKeepsDeadline` (`crates/fraktor-actor/specs/receive_timeout.qnt:425`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem receive_timeout_not_influencing_keeps_deadline (s : State) (h : Inv s) : step s ⦃ s' => notInfluencingKeepsDeadline s' ⦄` |
| `stoppedHasNoDeadline` (`crates/fraktor-actor/specs/receive_timeout.qnt:429`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem receive_timeout_stopped_has_no_deadline (s : State) (h : Inv s) : step s ⦃ s' => stoppedHasNoDeadline s' ⦄` |
| `childTerminatedKeepsTask` (`crates/fraktor-actor/specs/receive_timeout.qnt:432`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem receive_timeout_child_terminated_keeps_task (s : State) (h : Inv s) : step s ⦃ s' => childTerminatedKeepsTask s' ⦄` |
| `receiveTimeoutHasNoSender` (`crates/fraktor-actor/specs/receive_timeout.qnt:437`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem receive_timeout_receive_timeout_has_no_sender (s : State) (h : Inv s) : step s ⦃ s' => receiveTimeoutHasNoSender s' ⦄` |
| `poisonPillDropsBothZeroTimeouts` (`crates/fraktor-actor/specs/receive_timeout.qnt:438`) | **M** | PoisonPill 停止と 0 タイムアウトのインターリービング（Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem receive_timeout_poison_pill_drops_both_zero_timeouts : Reachable s → poisonPillDropsBothZeroTimeouts s`） |
| `fsmStartupStateTimeoutFirst` (`crates/fraktor-actor/specs/receive_timeout.qnt:441`) | **M** | FSM 起動時の StateTimeout と ReceiveTimeout(0) の配送順（Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem receive_timeout_fsm_startup_state_timeout_first : Reachable s → fsmStartupStateTimeoutFirst s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `setTimeout` (`crates/fraktor-actor/specs/receive_timeout.qnt:127`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_setTimeout(s)}` `setTimeout` `{Post_setTimeout(s, s')}` の Hoare 三つ組で書ける | `theorem receive_timeout_set_timeout_spec (s : State) (hpre : Pre_setTimeout s) : setTimeout s ⦃ s' => Post_setTimeout s s' ⦄` |
| `processInfluencing` (`crates/fraktor-actor/specs/receive_timeout.qnt:143`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_processInfluencing(s)}` `processInfluencing` `{Post_processInfluencing(s, s')}` の Hoare 三つ組で書ける | `theorem receive_timeout_process_influencing_spec (s : State) (hpre : Pre_processInfluencing s) : processInfluencing s ⦃ s' => Post_processInfluencing s s' ⦄` |
| `processNotInfluencing` (`crates/fraktor-actor/specs/receive_timeout.qnt:159`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_processNotInfluencing(s)}` `processNotInfluencing` `{Post_processNotInfluencing(s, s')}` の Hoare 三つ組で書ける | `theorem receive_timeout_process_not_influencing_spec (s : State) (hpre : Pre_processNotInfluencing s) : processNotInfluencing s ⦃ s' => Post_processNotInfluencing s s' ⦄` |
| `deadlineComes` (`crates/fraktor-actor/specs/receive_timeout.qnt:175`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_deadlineComes(s)}` `deadlineComes` `{Post_deadlineComes(s, s')}` の Hoare 三つ組で書ける | `theorem receive_timeout_deadline_comes_spec (s : State) (hpre : Pre_deadlineComes s) : deadlineComes s ⦃ s' => Post_deadlineComes s s' ⦄` |
| `fireWith` (`crates/fraktor-actor/specs/receive_timeout.qnt:177`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_fireWith(s)}` `fireWith` `{Post_fireWith(s, s')}` の Hoare 三つ組で書ける | `theorem receive_timeout_fire_with_spec (s : State) (hpre : Pre_fireWith s) : fireWith s ⦃ s' => Post_fireWith s s' ⦄` |
| `childTerminated` (`crates/fraktor-actor/specs/receive_timeout.qnt:196`) | **M** | 子終了フックとタイムアウト設定の相互作用（ライフサイクル、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `childTerminated` + MBT 再生で検証） |
| `processReceiveTimeout` (`crates/fraktor-actor/specs/receive_timeout.qnt:214`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor/receive_timeout.rs` / `receive_timeout_setting.rs` (タイムアウト設定・世代・再武装状態機械)（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_processReceiveTimeout(s)}` `processReceiveTimeout` `{Post_processReceiveTimeout(s, s')}` の Hoare 三つ組で書ける | `theorem receive_timeout_process_receive_timeout_spec (s : State) (hpre : Pre_processReceiveTimeout s) : processReceiveTimeout s ⦃ s' => Post_processReceiveTimeout s s' ⦄` |
| `stop` (`crates/fraktor-actor/specs/receive_timeout.qnt:231`) | **M** | アクタ停止ライフサイクル（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stop` + MBT 再生で検証） |
| `poisonPillAtZeroTimeout` (`crates/fraktor-actor/specs/receive_timeout.qnt:248`) | **M** | PoisonPill 停止シナリオ（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `poisonPillAtZeroTimeout` + MBT 再生で検証） |
| `stopAfterZeroTimeouts` (`crates/fraktor-actor/specs/receive_timeout.qnt:250`) | **M** | 0 タイムアウト後の停止シナリオ（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopAfterZeroTimeouts` + MBT 再生で検証） |
| `fsmWithZeroTimeouts` (`crates/fraktor-actor/specs/receive_timeout.qnt:273`) | **M** | FSM 起動シナリオ（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `fsmWithZeroTimeouts` + MBT 再生で検証） |
| `deliverStartupTimeouts` (`crates/fraktor-actor/specs/receive_timeout.qnt:275`) | **M** | FSM 起動時タイムアウト配送順（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `deliverStartupTimeouts` + MBT 再生で検証） |
| `restart` (`crates/fraktor-actor/specs/receive_timeout.qnt:298`) | **M** | アクタ再起動ライフサイクル（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `restart` + MBT 再生で検証） |

- その他の `action`（計 9 件）: bug: `processReceiveTimeoutBugDiscards`(:315), `deadlineComesBugKeeps`(:331), `childTerminatedBugChecks`(:351), `deadlineComesBugSelfSender`(:369), `processNotInfluencingBugCancels`(:373) / helper: `remember`(:109), `checkedAndRemember`(:117) / init: `init`(:89) / step: `step`(:388)

### 3.38 `crates/fraktor-actor/specs/repeating_message_scheduler.qnt`（Quint Verify: 対象 / `main=repeating_message_scheduler` / `invariant=invariant` / 項目2312: J4）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/repeating_message_scheduler.qnt:112`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/repeat_control.rs` / `crates/fraktor-actor-kernel/src/kernel/scheduler/repeating_message_task.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem repeating_message_scheduler_invariant (s : State) (h : Inv s) : step s ⦃ s' => invariant s' ⦄` |
| `noRescheduleAfterDetection` (`crates/fraktor-actor/specs/repeating_message_scheduler.qnt:110`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/repeat_control.rs` / `crates/fraktor-actor-kernel/src/kernel/scheduler/repeating_message_task.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1704） | `theorem repeating_message_scheduler_no_reschedule_after_detection (s : State) (h : Inv s) : step s ⦃ s' => noRescheduleAfterDetection s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `schedule` (`crates/fraktor-actor/specs/repeating_message_scheduler.qnt:42`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/repeat_control.rs` / `crates/fraktor-actor-kernel/src/kernel/scheduler/repeating_message_task.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_schedule(s)}` `schedule` `{Post_schedule(s, s')}` の Hoare 三つ組で書ける | `theorem repeating_message_scheduler_schedule_spec (s : State) (hpre : Pre_schedule s) : schedule s ⦃ s' => Post_schedule s s' ⦄` |
| `dropHandle` (`crates/fraktor-actor/specs/repeating_message_scheduler.qnt:49`) | **M** | ハンドル破棄寿命・アクタ終了・周期進行の並行／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：ハンドル破棄寿命・アクタ終了・周期進行の並行／時間順序のため Quint + MBT 受け持ち | `theorem repeating_message_scheduler_drop_handle_spec (s : State) (hpre : Pre_dropHandle s) : dropHandle s ⦃ s' => Post_dropHandle s s' ⦄` |
| `cancel` (`crates/fraktor-actor/specs/repeating_message_scheduler.qnt:54`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/repeat_control.rs` / `crates/fraktor-actor-kernel/src/kernel/scheduler/repeating_message_task.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_cancel(s)}` `cancel` `{Post_cancel(s, s')}` の Hoare 三つ組で書ける | `theorem repeating_message_scheduler_cancel_spec (s : State) (hpre : Pre_cancel s) : cancel s ⦃ s' => Post_cancel s s' ⦄` |
| `terminate` (`crates/fraktor-actor/specs/repeating_message_scheduler.qnt:60`) | **M** | ハンドル破棄寿命・アクタ終了・周期進行の並行／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：ハンドル破棄寿命・アクタ終了・周期進行の並行／時間順序のため Quint + MBT 受け持ち | `theorem repeating_message_scheduler_terminate_spec (s : State) (hpre : Pre_terminate s) : terminate s ⦃ s' => Post_terminate s s' ⦄` |
| `advancePeriod` (`crates/fraktor-actor/specs/repeating_message_scheduler.qnt:65`) | **M** | ハンドル破棄寿命・アクタ終了・周期進行の並行／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：ハンドル破棄寿命・アクタ終了・周期進行の並行／時間順序のため Quint + MBT 受け持ち | `theorem repeating_message_scheduler_advance_period_spec (s : State) (hpre : Pre_advancePeriod s) : advancePeriod s ⦃ s' => Post_advancePeriod s s' ⦄` |
| `checkTermination` (`crates/fraktor-actor/specs/repeating_message_scheduler.qnt:76`) | **P** | `crates/fraktor-actor-kernel/src/kernel/scheduler/repeat_control.rs` / `crates/fraktor-actor-kernel/src/kernel/scheduler/repeating_message_task.rs`（https://github.com/ideo-plus/fraktor-rs/issues/1704） | 可：`{Pre_checkTermination(s)}` `checkTermination` `{Post_checkTermination(s, s')}` の Hoare 三つ組で書ける | `theorem repeating_message_scheduler_check_termination_spec (s : State) (hpre : Pre_checkTermination s) : checkTermination s ⦃ s' => Post_checkTermination s s' ⦄` |
| `endRound` (`crates/fraktor-actor/specs/repeating_message_scheduler.qnt:82`) | **M** | ハンドル破棄寿命・アクタ終了・周期進行の並行／時間順序のため Quint + MBT 受け持ち | 不可（部分可）：ハンドル破棄寿命・アクタ終了・周期進行の並行／時間順序のため Quint + MBT 受け持ち | `theorem repeating_message_scheduler_end_round_spec (s : State) (hpre : Pre_endRound s) : endRound s ⦃ s' => Post_endRound s s' ⦄` |

- その他の `action`（計 5 件）: init: `initMode`(:34), `init`(:40) / bug: `stopBugUpgradesTheHandle`(:88), `stopBugUpgradeFails`(:96) / step: `step`(:103)

### 3.39 `crates/fraktor-actor/specs/router_select_reentry.qnt`（Quint Verify: 対象 / `main=router_select_reentry` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `noUserCodeUnderTheLock` (`crates/fraktor-actor/specs/router_select_reentry.qnt:78`) | **M** | ルーティング選択時のロック外ユーザコード再入と入れ子送信（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem router_select_reentry_no_user_code_under_the_lock : Reachable s → noUserCodeUnderTheLock s`） |
| `nestedSendIsDelivered` (`crates/fraktor-actor/specs/router_select_reentry.qnt:80`) | **M** | ルーティング選択時のロック外ユーザコード再入と入れ子送信（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem router_select_reentry_nested_send_is_delivered : Reachable s → nestedSendIsDelivered s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `route` (`crates/fraktor-actor/specs/router_select_reentry.qnt:39`) | **M** | ルーティング選択時のロック外ユーザコード再入と入れ子送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `route` + MBT 再生で検証） |
| `addRoutee` (`crates/fraktor-actor/specs/router_select_reentry.qnt:48`) | **M** | ルーティング選択時のロック外ユーザコード再入と入れ子送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `addRoutee` + MBT 再生で検証） |
| `clearRoutees` (`crates/fraktor-actor/specs/router_select_reentry.qnt:59`) | **M** | ルーティング選択時のロック外ユーザコード再入と入れ子送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `clearRoutees` + MBT 再生で検証） |

- その他の `action`（計 2 件）: init: `init`(:28) / step: `step`(:68)

### 3.40 `crates/fraktor-actor/specs/scatter_gather_reply.qnt`（Quint Verify: 対象 / `main=scatter_gather_reply` / `invariant=invariant` / 項目2312: J5）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `timerInvariant` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:150`) | **M** | タイマ登録・クロック進行およびシステム停止の並行・ライフサイクル順序のため Quint + MBT 受け持ち | `theorem scatter_gather_reply_timer_invariant (s : State) (h : Inv s) : step s ⦃ s' => timerInvariant s' ⦄` |
| `transitionInvariant` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:156`) | **P** | `crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_reply.rs` (`reply`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | `theorem scatter_gather_reply_transition_invariant (s : State) (h : Inv s) : step s ⦃ s' => transitionInvariant s' ⦄` |
| `noticeInvariant` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:182`) | **P** | `crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_reply.rs` (`reply`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | `theorem scatter_gather_reply_notice_invariant (s : State) (h : Inv s) : step s ⦃ s' => noticeInvariant s' ⦄` |
| `systemInvariant` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:188`) | **M** | タイマ登録・クロック進行およびシステム停止の並行・ライフサイクル順序のため Quint + MBT 受け持ち | `theorem scatter_gather_reply_system_invariant (s : State) (h : Inv s) : step s ⦃ s' => systemInvariant s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `startRemote` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:56`) | **M** | リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem scatter_gather_reply_start_remote_spec (s : State) (hpre : Pre_startRemote s) : startRemote s ⦃ s' => Post_startRemote s s' ⦄` |
| `startWithoutAsk` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:62`) | **M** | リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem scatter_gather_reply_start_without_ask_spec (s : State) (hpre : Pre_startWithoutAsk s) : startWithoutAsk s ⦃ s' => Post_startWithoutAsk s s' ⦄` |
| `replaceClock` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:84`) | **M** | リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem scatter_gather_reply_replace_clock_spec (s : State) (hpre : Pre_replaceClock s) : replaceClock s ⦃ s' => Post_replaceClock s s' ⦄` |
| `advance` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:89`) | **M** | リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem scatter_gather_reply_advance_spec (s : State) (hpre : Pre_advance s) : advance s ⦃ s' => Post_advance s s' ⦄` |
| `reply` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:96`) | **P** | `crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_reply.rs` (`reply`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_reply(s)}` `reply` `{Post_reply(s, s')}` の Hoare 三つ組で書ける | `theorem scatter_gather_reply_reply_spec (s : State) (hpre : Pre_reply s) : reply s ⦃ s' => Post_reply s s' ⦄` |
| `replyAt` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:99`) | **P** | `crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_reply.rs` (`reply`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_replyAt(s)}` `replyAt` `{Post_replyAt(s, s')}` の Hoare 三つ組で書ける | `theorem scatter_gather_reply_reply_at_spec (s : State) (hpre : Pre_replyAt s) : replyAt s ⦃ s' => Post_replyAt s s' ⦄` |
| `watch` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:106`) | **P** | `crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_reply.rs` (`reply`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_watch(s)}` `watch` `{Post_watch(s, s')}` の Hoare 三つ組で書ける | `theorem scatter_gather_reply_watch_spec (s : State) (hpre : Pre_watch s) : watch s ⦃ s' => Post_watch s s' ⦄` |
| `unwatch` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:112`) | **P** | `crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_reply.rs` (`reply`, `watch`, `unwatch`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | 可：`{Pre_unwatch(s)}` `unwatch` `{Post_unwatch(s, s')}` の Hoare 三つ組で書ける | `theorem scatter_gather_reply_unwatch_spec (s : State) (hpre : Pre_unwatch s) : unwatch s ⦃ s' => Post_unwatch s s' ⦄` |
| `terminate` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:121`) | **M** | リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem scatter_gather_reply_terminate_spec (s : State) (hpre : Pre_terminate s) : terminate s ⦃ s' => Post_terminate s s' ⦄` |
| `stopFromSystem` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:126`) | **M** | リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem scatter_gather_reply_stop_from_system_spec (s : State) (hpre : Pre_stopFromSystem s) : stopFromSystem s ⦃ s' => Post_stopFromSystem s s' ⦄` |
| `stopFromContext` (`crates/fraktor-actor/specs/scatter_gather_reply.qnt:127`) | **M** | リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | 不可（部分可）：リモート起動・クロック差し替え・時間進行・停止ライフサイクルのため Quint + MBT 受け持ち | `theorem scatter_gather_reply_stop_from_context_spec (s : State) (hpre : Pre_stopFromContext s) : stopFromContext s ⦃ s' => Post_stopFromContext s s' ⦄` |

- その他の `action`（計 3 件）: init: `init`(:50) / helper: `transition`(:68) / step: `step`(:129)

### 3.41 `crates/fraktor-actor/specs/selection_incarnation.qnt`（Quint Verify: 対象 / `main=selection_incarnation` / `invariant=invariant` / 項目2312: J6）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/selection_incarnation.qnt:137`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor_ref/uid_selector.rs` (`admits`) / `single_child.rs` (`pick`) ※Lean 証明 PR #1666 は OPEN（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem selection_incarnation_invariant (s : State) (h : Inv s) : step s ⦃ s' => invariant s' ⦄` |
| `onlyTheLiveIncarnationReceives` (`crates/fraktor-actor/specs/selection_incarnation.qnt:128`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor_ref/uid_selector.rs` (`admits`) / `single_child.rs` (`pick`) ※Lean 証明 PR #1666 は OPEN（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem selection_incarnation_only_the_live_incarnation_receives (s : State) (h : Inv s) : step s ⦃ s' => onlyTheLiveIncarnationReceives s' ⦄` |
| `heldReachesItsOwnAnchor` (`crates/fraktor-actor/specs/selection_incarnation.qnt:131`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor_ref/uid_selector.rs` (`admits`) / `single_child.rs` (`pick`) ※Lean 証明 PR #1666 は OPEN（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem selection_incarnation_held_reaches_its_own_anchor (s : State) (h : Inv s) : step s ⦃ s' => heldReachesItsOwnAnchor s' ⦄` |
| `uidReachesItsOwnIncarnation` (`crates/fraktor-actor/specs/selection_incarnation.qnt:135`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor_ref/uid_selector.rs` (`admits`) / `single_child.rs` (`pick`) ※Lean 証明 PR #1666 は OPEN（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem selection_incarnation_uid_reaches_its_own_incarnation (s : State) (h : Inv s) : step s ⦃ s' => uidReachesItsOwnIncarnation s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `spawn` (`crates/fraktor-actor/specs/selection_incarnation.qnt:47`) | **M** | アクタ生成ライフサイクル（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `spawn` + MBT 再生で検証） |
| `stop` (`crates/fraktor-actor/specs/selection_incarnation.qnt:59`) | **M** | アクタ停止ライフサイクル（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stop` + MBT 再生で検証） |
| `makeSelection` (`crates/fraktor-actor/specs/selection_incarnation.qnt:71`) | **M** | 現世代アンカーの取得（ライフサイクル、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `makeSelection` + MBT 再生で検証） |
| `sendTo` (`crates/fraktor-actor/specs/selection_incarnation.qnt:81`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor_ref/uid_selector.rs` (`admits`) / `single_child.rs` (`pick`) ※Lean 証明 PR #1666 は OPEN（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_sendTo(s)}` `sendTo` `{Post_sendTo(s, s')}` の Hoare 三つ組で書ける | `theorem selection_incarnation_send_to_spec (s : State) (hpre : Pre_sendTo s) : sendTo s ⦃ s' => Post_sendTo s s' ⦄` |
| `sendHeld` (`crates/fraktor-actor/specs/selection_incarnation.qnt:91`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor_ref/uid_selector.rs` (`admits`) / `single_child.rs` (`pick`) ※Lean 証明 PR #1666 は OPEN（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_sendHeld(s)}` `sendHeld` `{Post_sendHeld(s, s')}` の Hoare 三つ組で書ける | `theorem selection_incarnation_send_held_spec (s : State) (hpre : Pre_sendHeld s) : sendHeld s ⦃ s' => Post_sendHeld s s' ⦄` |
| `sendByUid` (`crates/fraktor-actor/specs/selection_incarnation.qnt:97`) | **P** | `crates/fraktor-actor-kernel/src/kernel/actor_ref/uid_selector.rs` (`admits`) / `single_child.rs` (`pick`) ※Lean 証明 PR #1666 は OPEN（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_sendByUid(s)}` `sendByUid` `{Post_sendByUid(s, s')}` の Hoare 三つ組で書ける | `theorem selection_incarnation_send_by_uid_spec (s : State) (hpre : Pre_sendByUid s) : sendByUid s ⦃ s' => Post_sendByUid s s' ⦄` |

- その他の `action`（計 6 件）: bug: `bugSendHeld`(:102), `bugSendByUid`(:107), `stepBugHeld`(:117), `stepBugUid`(:122) / init: `init`(:37) / step: `step`(:112)

### 3.42 `crates/fraktor-actor/specs/switch.qnt`（Quint Verify: 対象 / `main=switch` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `heldWhileInside` (`crates/fraktor-actor/specs/switch.qnt:137`) | **M** | 原子 `Switch` と `ReentrantMonitor` の並行排他・再入フレーム（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem switch_held_while_inside : Reachable s → heldWhileInside s`） |
| `depthIsBounded` (`crates/fraktor-actor/specs/switch.qnt:138`) | **M** | 原子 `Switch` と `ReentrantMonitor` の並行排他・再入フレーム（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem switch_depth_is_bounded : Reachable s → depthIsBounded s`） |
| `noForeignChangeWhileLocked` (`crates/fraktor-actor/specs/switch.qnt:141`) | **M** | 原子 `Switch` と `ReentrantMonitor` の並行排他・再入フレーム（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem switch_no_foreign_change_while_locked : Reachable s → noForeignChangeWhileLocked s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `leave` (`crates/fraktor-actor/specs/switch.qnt:53`) | **M** | 原子 `Switch` と `ReentrantMonitor` の並行排他・再入フレーム（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `leave` + MBT 再生で検証） |
| `acquire` (`crates/fraktor-actor/specs/switch.qnt:66`) | **M** | 原子 `Switch` と `ReentrantMonitor` の並行排他・再入フレーム（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `acquire` + MBT 再生で検証） |
| `release` (`crates/fraktor-actor/specs/switch.qnt:77`) | **M** | 原子 `Switch` と `ReentrantMonitor` の並行排他・再入フレーム（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `release` + MBT 再生で検証） |
| `flipAndAct` (`crates/fraktor-actor/specs/switch.qnt:81`) | **M** | 原子 `Switch` と `ReentrantMonitor` の並行排他・再入フレーム（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `flipAndAct` + MBT 再生で検証） |
| `actionSucceeds` (`crates/fraktor-actor/specs/switch.qnt:92`) | **M** | 原子 `Switch` と `ReentrantMonitor` の並行排他・再入フレーム（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `actionSucceeds` + MBT 再生で検証） |
| `actionFails` (`crates/fraktor-actor/specs/switch.qnt:96`) | **M** | 原子 `Switch` と `ReentrantMonitor` の並行排他・再入フレーム（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `actionFails` + MBT 再生で検証） |
| `flip` (`crates/fraktor-actor/specs/switch.qnt:103`) | **M** | 原子 `Switch` と `ReentrantMonitor` の並行排他・再入フレーム（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `flip` + MBT 再生で検証） |

- その他の `action`（計 4 件）: bug: `releaseBugFreesTheMonitor`(:115) / init: `init`(:32), `initOff`(:144) / step: `step`(:127)

### 3.43 `crates/fraktor-actor/specs/system_replay_tail.qnt`（Quint Verify: 対象 / `main=system_replay_tail` / `invariant=invariant` / 項目2312: J7）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/system_replay_tail.qnt:100`) | **M** | suspend/resume/stop によるシステムメッセージ滞留リプレイのライフサイクル順（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem system_replay_tail_invariant : Reachable s → invariant s`） |
| `tailRouted` (`crates/fraktor-actor/specs/system_replay_tail.qnt:99`) | **M** | suspend/resume/stop によるシステムメッセージ滞留リプレイのライフサイクル順（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem system_replay_tail_tail_routed : Reachable s → tailRouted s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `suspend` (`crates/fraktor-actor/specs/system_replay_tail.qnt:43`) | **M** | suspend/resume/stop によるシステムメッセージ滞留リプレイのライフサイクル順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `suspend` + MBT 再生で検証） |
| `setAside` (`crates/fraktor-actor/specs/system_replay_tail.qnt:48`) | **M** | suspend/resume/stop によるシステムメッセージ滞留リプレイのライフサイクル順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `setAside` + MBT 再生で検証） |
| `resume` (`crates/fraktor-actor/specs/system_replay_tail.qnt:81`) | **M** | suspend/resume/stop によるシステムメッセージ滞留リプレイのライフサイクル順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `resume` + MBT 再生で検証） |
| `stop` (`crates/fraktor-actor/specs/system_replay_tail.qnt:86`) | **M** | suspend/resume/stop によるシステムメッセージ滞留リプレイのライフサイクル順（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stop` + MBT 再生で検証） |

- その他の `action`（計 4 件）: init: `initWith`(:35), `init`(:40), `initDropTail`(:41) / step: `step`(:91)

### 3.44 `crates/fraktor-actor/specs/system_scheduler_drive.qnt`（Quint Verify: 対象 / `main=system_scheduler_drive` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `drivesFireDueWork` (`crates/fraktor-actor/specs/system_scheduler_drive.qnt:184`) | **M** | `run_one` / `run_until_idle` のスケジューラ駆動と配信ループ順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem system_scheduler_drive_drives_fire_due_work : Reachable s → drivesFireDueWork s`） |
| `idleLeavesNothing` (`crates/fraktor-actor/specs/system_scheduler_drive.qnt:186`) | **M** | `run_one` / `run_until_idle` のスケジューラ駆動と配信ループ順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem system_scheduler_drive_idle_leaves_nothing : Reachable s → idleLeavesNothing s`） |
| `runOneDeliversWhatFired` (`crates/fraktor-actor/specs/system_scheduler_drive.qnt:188`) | **M** | `run_one` / `run_until_idle` のスケジューラ駆動と配信ループ順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem system_scheduler_drive_run_one_delivers_what_fired : Reachable s → runOneDeliversWhatFired s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `scheduleWork` (`crates/fraktor-actor/specs/system_scheduler_drive.qnt:72`) | **M** | `run_one` / `run_until_idle` のスケジューラ駆動と配信ループ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `scheduleWork` + MBT 再生で検証） |
| `tellStart` (`crates/fraktor-actor/specs/system_scheduler_drive.qnt:84`) | **M** | `run_one` / `run_until_idle` のスケジューラ駆動と配信ループ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `tellStart` + MBT 再生で検証） |
| `tell` (`crates/fraktor-actor/specs/system_scheduler_drive.qnt:96`) | **M** | `run_one` / `run_until_idle` のスケジューラ駆動と配信ループ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `tell` + MBT 再生で検証） |
| `elapse` (`crates/fraktor-actor/specs/system_scheduler_drive.qnt:108`) | **M** | `run_one` / `run_until_idle` のスケジューラ駆動と配信ループ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `elapse` + MBT 再生で検証） |
| `runOneWith` (`crates/fraktor-actor/specs/system_scheduler_drive.qnt:124`) | **M** | `run_one` / `run_until_idle` のスケジューラ駆動と配信ループ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `runOneWith` + MBT 再生で検証） |
| `runOne` (`crates/fraktor-actor/specs/system_scheduler_drive.qnt:142`) | **M** | `run_one` / `run_until_idle` のスケジューラ駆動と配信ループ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `runOne` + MBT 再生で検証） |
| `runUntilIdle` (`crates/fraktor-actor/specs/system_scheduler_drive.qnt:154`) | **M** | `run_one` / `run_until_idle` のスケジューラ駆動と配信ループ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `runUntilIdle` + MBT 再生で検証） |

- その他の `action`（計 5 件）: bug: `bugDriveWithoutScheduler`(:254), `bugFireAfterDelivery`(:275) / init: `initState`(:59), `init`(:70) / step: `step`(:170)

### 3.45 `crates/fraktor-actor/specs/system_termination.qnt`（Quint Verify: 対象 / `main=system_termination` / `invariant=receiveReentryInvariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `receiveReentryInvariant` (`crates/fraktor-actor/specs/system_termination.qnt:277`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem system_termination_receive_reentry_invariant : Reachable s → receiveReentryInvariant s`） |
| `endAfterTheReceive` (`crates/fraktor-actor/specs/system_termination.qnt:261`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem system_termination_end_after_the_receive : Reachable s → endAfterTheReceive s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `request` (`crates/fraktor-actor/specs/system_termination.qnt:86`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `request` + MBT 再生で検証） |
| `postStop` (`crates/fraktor-actor/specs/system_termination.qnt:92`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `postStop` + MBT 再生で検証） |
| `closeRef` (`crates/fraktor-actor/specs/system_termination.qnt:99`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `closeRef` + MBT 再生で検証） |
| `registerHook` (`crates/fraktor-actor/specs/system_termination.qnt:104`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `registerHook` + MBT 再生で検証） |
| `hookDieBeforeUser` (`crates/fraktor-actor/specs/system_termination.qnt:111`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `hookDieBeforeUser` + MBT 再生で検証） |
| `enterSgTerminating` (`crates/fraktor-actor/specs/system_termination.qnt:117`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `enterSgTerminating` + MBT 再生で検証） |
| `hookFinish` (`crates/fraktor-actor/specs/system_termination.qnt:124`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `hookFinish` + MBT 再生で検証） |
| `hookDieWhileWaiting` (`crates/fraktor-actor/specs/system_termination.qnt:133`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `hookDieWhileWaiting` + MBT 再生で検証） |
| `stopSystemChild` (`crates/fraktor-actor/specs/system_termination.qnt:143`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopSystemChild` + MBT 再生で検証） |
| `completeSgHooks` (`crates/fraktor-actor/specs/system_termination.qnt:148`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `completeSgHooks` + MBT 再生で検証） |
| `finish` (`crates/fraktor-actor/specs/system_termination.qnt:154`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `finish` + MBT 再生で検証） |
| `register` (`crates/fraktor-actor/specs/system_termination.qnt:166`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `register` + MBT 再生で検証） |
| `registerCallback` (`crates/fraktor-actor/specs/system_termination.qnt:174`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `registerCallback` + MBT 再生で検証） |
| `runCallbacks` (`crates/fraktor-actor/specs/system_termination.qnt:177`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `runCallbacks` + MBT 再生で検証） |
| `callbacksReturn` (`crates/fraktor-actor/specs/system_termination.qnt:184`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `callbacksReturn` + MBT 再生で検証） |
| `completeWhenTerminated` (`crates/fraktor-actor/specs/system_termination.qnt:190`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `completeWhenTerminated` + MBT 再生で検証） |
| `drive` (`crates/fraktor-actor/specs/system_termination.qnt:199`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `drive` + MBT 再生で検証） |
| `reenterTerminate` (`crates/fraktor-actor/specs/system_termination.qnt:205`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `reenterTerminate` + MBT 再生で検証） |
| `reenterRegister` (`crates/fraktor-actor/specs/system_termination.qnt:219`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `reenterRegister` + MBT 再生で検証） |
| `release` (`crates/fraktor-actor/specs/system_termination.qnt:236`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `release` + MBT 再生で検証） |
| `settleReserved` (`crates/fraktor-actor/specs/system_termination.qnt:242`) | **M** | `receive`・終了コールバックからの再入終了と複数終了経路の調停（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `settleReserved` + MBT 再生で検証） |

- その他の `action`（計 8 件）: bug: `reenterTerminateBugAtOnce`(:213), `reenterRegisterBugAccepted`(:221), `registerCallbackBugDroppedInTheLock`(:230) / helper: `keepRegistrations`(:77), `keepEnd`(:78), `keepRegion`(:79) / init: `init`(:80) / step: `step`(:247)

### 3.46 `crates/fraktor-actor/specs/termination_callback_end.qnt`（Quint Verify: 対象 / `main=termination_callback_end` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `completedOnlyAfterTheCallbacks` (`crates/fraktor-actor/specs/termination_callback_end.qnt:205`) | **M** | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem termination_callback_end_completed_only_after_the_callbacks : Reachable s → completedOnlyAfterTheCallbacks s`） |
| `everyAcceptedNoticeRuns` (`crates/fraktor-actor/specs/termination_callback_end.qnt:207`) | **M** | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem termination_callback_end_every_accepted_notice_runs : Reachable s → everyAcceptedNoticeRuns s`） |
| `noticesRunOnce` (`crates/fraktor-actor/specs/termination_callback_end.qnt:209`) | **M** | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem termination_callback_end_notices_run_once : Reachable s → noticesRunOnce s`） |
| `wokenOnce` (`crates/fraktor-actor/specs/termination_callback_end.qnt:210`) | **M** | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem termination_callback_end_woken_once : Reachable s → wokenOnce s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `stopFirst` (`crates/fraktor-actor/specs/termination_callback_end.qnt:69`) | **M** | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopFirst` + MBT 再生で検証） |
| `stopSecond` (`crates/fraktor-actor/specs/termination_callback_end.qnt:82`) | **M** | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopSecond` + MBT 再生で検証） |
| `stopUser` (`crates/fraktor-actor/specs/termination_callback_end.qnt:95`) | **M** | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopUser` + MBT 再生で検証） |
| `nestedRun` (`crates/fraktor-actor/specs/termination_callback_end.qnt:110`) | **M** | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `nestedRun` + MBT 再生で検証） |
| `terminate` (`crates/fraktor-actor/specs/termination_callback_end.qnt:140`) | **M** | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `terminate` + MBT 再生で検証） |
| `callbackReturns` (`crates/fraktor-actor/specs/termination_callback_end.qnt:170`) | **M** | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `callbackReturns` + MBT 再生で検証） |
| `drive` (`crates/fraktor-actor/specs/termination_callback_end.qnt:187`) | **M** | 終了コールバック完了待ち・通知重複防止・ウェイクアップ順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `drive` + MBT 再生で検証） |

- その他の `action`（計 5 件）: bug: `nestedRunBugEnds`(:125), `terminateBugEnds`(:155) / helper: `keepEnd`(:62) / init: `init`(:48) / step: `step`(:200)

### 3.47 `crates/fraktor-actor/specs/token_bucket.qnt`（Quint Verify: 対象 / `main=token_bucket` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `availableWithinCapacity` (`crates/fraktor-actor/specs/token_bucket.qnt:110`) | **L** | `tools/lean/TokenBucket/Proofs.lean:156` (`offer_keeps_state`), `:318` (`offer_qnt_invariants`) — `.qnt` からの直接翻訳（冒頭注釈・定理注釈で確認済み） | `theorem offer_keeps_state : TokenBucket.offer inst s cost ⦃ p => 0 ≤ p.2.available_tokens.val ∧ p.2.available_tokens.val ≤ p.2.capacity.val ∧ ... ⦄`（既設） |
| `lastUpdateOnGrid` (`crates/fraktor-actor/specs/token_bucket.qnt:111`) | **L** | `tools/lean/TokenBucket/Proofs.lean:318` (`offer_qnt_invariants`) — `.qnt` からの直接翻訳（1ステップ格子保存） | `theorem offer_qnt_invariants : ... ⦃ p => ... ∧ (∃ k ≥ 0, p.2.last_update.val = s.last_update.val + k * period) ∧ ... ⦄`（既設） |
| `delayNonNegative` (`crates/fraktor-actor/specs/token_bucket.qnt:112`) | **L** | `tools/lean/TokenBucket/Proofs.lean:318` (`offer_qnt_invariants`) — `.qnt` からの直接翻訳 | `theorem offer_qnt_invariants : ... ⦃ p => ∃ d, p.1 = Ok d ∧ ... ∧ 0 ≤ d.val ∧ ... ⦄`（既設） |
| `delayIsEarliest` (`crates/fraktor-actor/specs/token_bucket.qnt:113`) | **L** | `tools/lean/TokenBucket/Proofs.lean:318` (`offer_qnt_invariants`) — `.qnt` からの直接翻訳 | `theorem offer_qnt_invariants : ... ⦃ p => ... ∧ (d = 0 ∨ (rem - 1) * period < d ∧ d ≤ rem * period) ⦄`（既設） |
| `arrivalCountMatchesElapsed` (`crates/fraktor-actor/specs/token_bucket.qnt:115`) | **P** | `crates/fraktor-actor-kernel/src/kernel/token_bucket/token_bucket_value.rs:100` (`offer`) — `offer_step` 内部で `ta.val = Q` を証明済みだが `offer_qnt_invariants` の事後条件には未露出（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem token_bucket_arrival_count_matches_elapsed (s : State) (h : Inv s) : step s ⦃ s' => arrivalCountMatchesElapsed s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `offerWith` (`crates/fraktor-actor/specs/token_bucket.qnt:60`) | **L** | `tools/lean/TokenBucket/Proofs.lean:208` (`offer_step`), `:74` (`tail_exact`) — `.qnt` の `offerWith("none", cost)` を直接翻訳 | 可：`{started ∧ now ≥ lastUpdate ∧ 0 ≤ avail ≤ cap}` `offer(cost)` `{avail' ∧ lastUpdate' ∧ delay'}`（`offer_step` で証明済み） | `theorem offer_step : TokenBucket.offer inst s cost ⦃ p => (cost ≤ A ∧ ok 0 ∧ ...) ∨ (A < cost ∧ ∃ d, ok d ∧ ...) ⦄`（既設） |
| `advanceBy` (`crates/fraktor-actor/specs/token_bucket.qnt:84`) | **M** | 外部時計進行ステップ（Rust 関数でなく `offer_step` の全称量化前提 `s.last_update ≤ now` として表現） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `advanceBy` + MBT 再生で検証） |

- その他の `action`（計 5 件）: init: `initAt`(:31), `init`(:43) / step: `advanceStep`(:98), `offerStep`(:103), `step`(:108)

### 3.48 `crates/fraktor-actor/specs/tokio_tick_shutdown.qnt`（Quint Verify: 対象 / `main=tokio_tick_shutdown` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `joined` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:122`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem tokio_tick_shutdown_joined : Reachable s → joined s`） |
| `closeWakesSleep` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:123`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem tokio_tick_shutdown_close_wakes_sleep : Reachable s → closeWakesSleep s`） |
| `cancellationKeepsWorkerFree` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:125`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem tokio_tick_shutdown_cancellation_keeps_worker_free : Reachable s → cancellationKeepsWorkerFree s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `sleepElapsed` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:52`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sleepElapsed` + MBT 再生で検証） |
| `requestShutdown` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:57`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `requestShutdown` + MBT 再生で検証） |
| `stopReady` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:63`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopReady` + MBT 再生で検証） |
| `wakeSleeper` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:68`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `wakeSleeper` + MBT 再生で検証） |
| `returnShutdown` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:73`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `returnShutdown` + MBT 再生で検証） |
| `actorDriveIdles` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:78`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `actorDriveIdles` + MBT 再生で検証） |
| `cancelIdleDrive` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:83`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `cancelIdleDrive` + MBT 再生で検証） |
| `handOffTermination` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:88`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `handOffTermination` + MBT 再生で検証） |
| `awaitReply` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:99`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `awaitReply` + MBT 再生で検証） |
| `replyToCallback` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:105`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `replyToCallback` + MBT 再生で検証） |
| `finishCallback` (`crates/fraktor-actor/specs/tokio_tick_shutdown.qnt:110`) | **M** | Tokio 非同期ランタイムの sleep 起床・キャンセル・join 並行順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `finishCallback` + MBT 再生で検証） |

- その他の `action`（計 8 件）: bug: `dropBugTerminatesInline`(:94) / init: `initWith`(:33), `init`(:38), `initReturnEarly`(:39), `initLoseWake`(:40) / step: `beginStep`(:42), `stepSleeps`(:47), `step`(:115)

### 3.49 `crates/fraktor-actor/specs/top_level_attach.qnt`（Quint Verify: 対象 / `main=top_level_attach` / `invariant=invariant` / 項目2312: J3）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `waitsForTheGuardian` (`crates/fraktor-actor/specs/top_level_attach.qnt:155`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem top_level_attach_waits_for_the_guardian : Reachable s → waitsForTheGuardian s`） |
| `queueFailureFailsInitialization` (`crates/fraktor-actor/specs/top_level_attach.qnt:157`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem top_level_attach_queue_failure_fails_initialization : Reachable s → queueFailureFailsInitialization s`） |
| `routeeRefusalFailsTheGuardian` (`crates/fraktor-actor/specs/top_level_attach.qnt:164`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem top_level_attach_routee_refusal_fails_the_guardian : Reachable s → routeeRefusalFailsTheGuardian s`） |
| `onlyARefusedRouteeStopsTheSystem` (`crates/fraktor-actor/specs/top_level_attach.qnt:172`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem top_level_attach_only_a_refused_routee_stops_the_system : Reachable s → onlyARefusedRouteeStopsTheSystem s`） |
| `healthyActorStartsOnce` (`crates/fraktor-actor/specs/top_level_attach.qnt:174`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem top_level_attach_healthy_actor_starts_once : Reachable s → healthyActorStartsOnce s`） |
| `keepsTheOrder` (`crates/fraktor-actor/specs/top_level_attach.qnt:180`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem top_level_attach_keeps_the_order : Reachable s → keepsTheOrder s`） |
| `queueBuiltInTheGuardianTurn` (`crates/fraktor-actor/specs/top_level_attach.qnt:200`) | **M** | `/user` ガーディアン番での独自 mailbox キュー生成タイミング・起動順序のため Quint + MBT 受け持ち | `theorem top_level_attach_queue_built_in_the_guardian_turn (s : State) (h : Inv s) : step s ⦃ s' => queueBuiltInTheGuardianTurn s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `attachUsing` (`crates/fraktor-actor/specs/top_level_attach.qnt:52`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `attachUsing` + MBT 再生で検証） |
| `attachWith` (`crates/fraktor-actor/specs/top_level_attach.qnt:66`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `attachWith` + MBT 再生で検証） |
| `attachSystemUsing` (`crates/fraktor-actor/specs/top_level_attach.qnt:69`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `attachSystemUsing` + MBT 再生で検証） |
| `attachSystemWith` (`crates/fraktor-actor/specs/top_level_attach.qnt:71`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `attachSystemWith` + MBT 再生で検証） |
| `attachPoolUsing` (`crates/fraktor-actor/specs/top_level_attach.qnt:75`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `attachPoolUsing` + MBT 再生で検証） |
| `attachPoolWith` (`crates/fraktor-actor/specs/top_level_attach.qnt:89`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `attachPoolWith` + MBT 再生で検証） |
| `attachSystemPoolUsing` (`crates/fraktor-actor/specs/top_level_attach.qnt:92`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `attachSystemPoolUsing` + MBT 再生で検証） |
| `attachSystemPoolWith` (`crates/fraktor-actor/specs/top_level_attach.qnt:94`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `attachSystemPoolWith` + MBT 再生で検証） |
| `attach` (`crates/fraktor-actor/specs/top_level_attach.qnt:96`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `attach` + MBT 再生で検証） |
| `tell` (`crates/fraktor-actor/specs/top_level_attach.qnt:111`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `tell` + MBT 再生で検証） |
| `driveUsing` (`crates/fraktor-actor/specs/top_level_attach.qnt:128`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `driveUsing` + MBT 再生で検証） |
| `drive` (`crates/fraktor-actor/specs/top_level_attach.qnt:151`) | **M** | `/user` ガーディアン配下への非同期アタッチ・起動失敗・FIFO 順序（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `drive` + MBT 再生で検証） |

- その他の `action`（計 2 件）: init: `init`(:43) / step: `step`(:153)

### 3.50 `crates/fraktor-actor/specs/watch_with_registration.qnt`（Quint Verify: 対象 / `main=watch_with_registration` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-actor/specs/watch_with_registration.qnt:99`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (watch / watchWith 登録状態遷移)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem watch_with_registration_invariant (s : State) (h : Inv s) : step s ⦃ s' => invariant s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `request` (`crates/fraktor-actor/specs/watch_with_registration.qnt:58`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (watch / watchWith 登録状態遷移)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_request(s)}` `request` `{Post_request(s, s')}` の Hoare 三つ組で書ける | `theorem watch_with_registration_request_spec (s : State) (hpre : Pre_request s) : request s ⦃ s' => Post_request s s' ⦄` |
| `watch` (`crates/fraktor-actor/specs/watch_with_registration.qnt:73`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (watch / watchWith 登録状態遷移)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_watch(s)}` `watch` `{Post_watch(s, s')}` の Hoare 三つ組で書ける | `theorem watch_with_registration_watch_spec (s : State) (hpre : Pre_watch s) : watch s ⦃ s' => Post_watch s s' ⦄` |
| `watchWithFirst` (`crates/fraktor-actor/specs/watch_with_registration.qnt:74`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (watch / watchWith 登録状態遷移)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_watchWithFirst(s)}` `watchWithFirst` `{Post_watchWithFirst(s, s')}` の Hoare 三つ組で書ける | `theorem watch_with_registration_watch_with_first_spec (s : State) (hpre : Pre_watchWithFirst s) : watchWithFirst s ⦃ s' => Post_watchWithFirst s s' ⦄` |
| `watchWithSecond` (`crates/fraktor-actor/specs/watch_with_registration.qnt:75`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (watch / watchWith 登録状態遷移)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_watchWithSecond(s)}` `watchWithSecond` `{Post_watchWithSecond(s, s')}` の Hoare 三つ組で書ける | `theorem watch_with_registration_watch_with_second_spec (s : State) (hpre : Pre_watchWithSecond s) : watchWithSecond s ⦃ s' => Post_watchWithSecond s s' ⦄` |
| `unwatch` (`crates/fraktor-actor/specs/watch_with_registration.qnt:77`) | **P** | `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs` (watch / watchWith 登録状態遷移)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_unwatch(s)}` `unwatch` `{Post_unwatch(s, s')}` の Hoare 三つ組で書ける | `theorem watch_with_registration_unwatch_spec (s : State) (hpre : Pre_unwatch s) : unwatch s ⦃ s' => Post_unwatch s s' ⦄` |
| `stopTarget` (`crates/fraktor-actor/specs/watch_with_registration.qnt:90`) | **M** | 被監視アクタ停止と通知配送（ライフサイクル、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopTarget` + MBT 再生で検証） |

- その他の `action`（計 2 件）: init: `init`(:49) / step: `step`(:97)

### 3.51 `crates/fraktor-testkit/specs/dead_letter_warning_subscription.qnt`（Quint Verify: 対象 / `main=dead_letter_warning_subscription` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `invariant` (`crates/fraktor-testkit/specs/dead_letter_warning_subscription.qnt:57`) | **M** | TestEventListener の購読開始・停止と unsubscriber 解除の統合ライフサイクル（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem dead_letter_warning_subscription_invariant : Reachable s → invariant s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `start` (`crates/fraktor-testkit/specs/dead_letter_warning_subscription.qnt:22`) | **M** | TestEventListener の購読開始・停止と unsubscriber 解除の統合ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `start` + MBT 再生で検証） |
| `publishDirect` (`crates/fraktor-testkit/specs/dead_letter_warning_subscription.qnt:27`) | **M** | TestEventListener の購読開始・停止と unsubscriber 解除の統合ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `publishDirect` + MBT 再生で検証） |
| `publishRouted` (`crates/fraktor-testkit/specs/dead_letter_warning_subscription.qnt:36`) | **M** | TestEventListener の購読開始・停止と unsubscriber 解除の統合ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `publishRouted` + MBT 再生で検証） |
| `stop` (`crates/fraktor-testkit/specs/dead_letter_warning_subscription.qnt:45`) | **M** | TestEventListener の購読開始・停止と unsubscriber 解除の統合ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stop` + MBT 再生で検証） |
| `publishAfterStop` (`crates/fraktor-testkit/specs/dead_letter_warning_subscription.qnt:50`) | **M** | TestEventListener の購読開始・停止と unsubscriber 解除の統合ライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `publishAfterStop` + MBT 再生で検証） |

- その他の `action`（計 2 件）: init: `init`(:17) / step: `step`(:55)

### 3.52 `crates/fraktor-testkit/specs/receive_while.qnt`（Quint Verify: 対象 / `main=receive_while` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `nothingLostOrReordered` (`crates/fraktor-testkit/specs/receive_while.qnt:114`) | **P** | `crates/fraktor-testkit/src/test_kit/test_kit_base.rs` (`receive_while` の純粋フィルタ・上限判定ループ)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem receive_while_nothing_lost_or_reordered (s : State) (h : Inv s) : step s ⦃ s' => nothingLostOrReordered s' ⦄` |
| `pickedOnlyAccepted` (`crates/fraktor-testkit/specs/receive_while.qnt:115`) | **P** | `crates/fraktor-testkit/src/test_kit/test_kit_base.rs` (`receive_while` の純粋フィルタ・上限判定ループ)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem receive_while_picked_only_accepted (s : State) (h : Inv s) : step s ⦃ s' => pickedOnlyAccepted s' ⦄` |
| `withinLimit` (`crates/fraktor-testkit/specs/receive_while.qnt:116`) | **P** | `crates/fraktor-testkit/src/test_kit/test_kit_base.rs` (`receive_while` の純粋フィルタ・上限判定ループ)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem receive_while_within_limit (s : State) (h : Inv s) : step s ⦃ s' => withinLimit s' ⦄` |
| `lastIsLastPicked` (`crates/fraktor-testkit/specs/receive_while.qnt:119`) | **P** | `crates/fraktor-testkit/src/test_kit/test_kit_base.rs` (`receive_while` の純粋フィルタ・上限判定ループ)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem receive_while_last_is_last_picked (s : State) (h : Inv s) : step s ⦃ s' => lastIsLastPicked s' ⦄` |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `arrive` (`crates/fraktor-testkit/specs/receive_while.qnt:42`) | **M** | 外部からの非同期メッセージ到着（環境ステップ、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `arrive` + MBT 再生で検証） |
| `takeAccepted` (`crates/fraktor-testkit/specs/receive_while.qnt:56`) | **P** | `crates/fraktor-testkit/src/test_kit/test_kit_base.rs` (`receive_while` の純粋フィルタ・上限判定ループ)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_takeAccepted(s)}` `takeAccepted` `{Post_takeAccepted(s, s')}` の Hoare 三つ組で書ける | `theorem receive_while_take_accepted_spec (s : State) (hpre : Pre_takeAccepted s) : takeAccepted s ⦃ s' => Post_takeAccepted s s' ⦄` |
| `limitReached` (`crates/fraktor-testkit/specs/receive_while.qnt:71`) | **P** | `crates/fraktor-testkit/src/test_kit/test_kit_base.rs` (`receive_while` の純粋フィルタ・上限判定ループ)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_limitReached(s)}` `limitReached` `{Post_limitReached(s, s')}` の Hoare 三つ組で書ける | `theorem receive_while_limit_reached_spec (s : State) (hpre : Pre_limitReached s) : limitReached s ⦃ s' => Post_limitReached s s' ⦄` |
| `putBackRejected` (`crates/fraktor-testkit/specs/receive_while.qnt:84`) | **P** | `crates/fraktor-testkit/src/test_kit/test_kit_base.rs` (`receive_while` の純粋フィルタ・上限判定ループ)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_putBackRejected(s)}` `putBackRejected` `{Post_putBackRejected(s, s')}` の Hoare 三つ組で書ける | `theorem receive_while_put_back_rejected_spec (s : State) (hpre : Pre_putBackRejected s) : putBackRejected s ⦃ s' => Post_putBackRejected s s' ⦄` |
| `timeOut` (`crates/fraktor-testkit/specs/receive_while.qnt:98`) | **M** | 待機タイムアウト満了（外部時計・非同期待機、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `timeOut` + MBT 再生で検証） |

- その他の `action`（計 3 件）: init: `init`(:26), `initWith`(:125) / step: `step`(:110)

### 3.53 `crates/fraktor-testkit/specs/test_actor_auto_receive.qnt`（Quint Verify: 対象 / `main=test_actor_auto_receive` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `lettersOnlyAfterTheStop` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:167`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_actor_auto_receive_letters_only_after_the_stop : Reachable s → lettersOnlyAfterTheStop s`） |
| `queueLeftToDeadLetters` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:168`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_actor_auto_receive_queue_left_to_dead_letters : Reachable s → queueLeftToDeadLetters s`） |
| `watcherToldOnce` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:169`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_actor_auto_receive_watcher_told_once : Reachable s → watcherToldOnce s`） |
| `senderNeverFails` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:170`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_actor_auto_receive_sender_never_fails : Reachable s → senderNeverFails s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `watchTarget` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:54`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `watchTarget` + MBT 再生で検証） |
| `sendMessage` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:63`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendMessage` + MBT 再生で検証） |
| `sendIdentify` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:73`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendIdentify` + MBT 再生で検証） |
| `stop` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:84`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stop` + MBT 再生で検証） |
| `sendKill` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:93`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendKill` + MBT 再生で検証） |
| `sendPoisonPill` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:95`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendPoisonPill` + MBT 再生で検証） |
| `stopTarget` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:97`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopTarget` + MBT 再生で検証） |
| `sendIdentifyFromAnotherThread` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:99`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendIdentifyFromAnotherThread` + MBT 再生で検証） |
| `sendKillFromAnotherThread` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:101`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendKillFromAnotherThread` + MBT 再生で検証） |
| `idle` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:105`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `idle` + MBT 再生で検証） |
| `stopWithAMessageInHand` (`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt:115`) | **M** | TestActor の自動受信・停止時キュー排出・別スレッド送信（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopWithAMessageInHand` + MBT 再生で検証） |

- その他の `action`（計 5 件）: bug: `stopBugKeepsTheQueue`(:128), `sendFromAnotherThreadBugSenderFails`(:140), `stopWithAMessageInHandBugKeepsIt`(:151) / init: `init`(:42) / step: `step`(:162)

### 3.54 `crates/fraktor-testkit/specs/test_latch.qnt`（Quint Verify: 対象 / `main=test_latch` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `counterInRange` (`crates/fraktor-testkit/specs/test_latch.qnt:119`) | **P** | `crates/fraktor-testkit/src/test_kit/test_latch.rs` (`count_down`, `open`, `reset` の純粋カウンタ部)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem test_latch_counter_in_range (s : State) (h : Inv s) : step s ⦃ s' => counterInRange s' ⦄` |
| `countDownSaturates` (`crates/fraktor-testkit/specs/test_latch.qnt:120`) | **P** | `crates/fraktor-testkit/src/test_kit/test_latch.rs` (`count_down`, `open`, `reset` の純粋カウンタ部)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem test_latch_count_down_saturates (s : State) (h : Inv s) : step s ⦃ s' => countDownSaturates s' ⦄` |
| `openMeansZero` (`crates/fraktor-testkit/specs/test_latch.qnt:121`) | **P** | `crates/fraktor-testkit/src/test_kit/test_latch.rs` (`count_down`, `open`, `reset` の純粋カウンタ部)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem test_latch_open_means_zero (s : State) (h : Inv s) : step s ⦃ s' => openMeansZero s' ⦄` |
| `resetRestoresCount` (`crates/fraktor-testkit/specs/test_latch.qnt:122`) | **P** | `crates/fraktor-testkit/src/test_kit/test_latch.rs` (`count_down`, `open`, `reset` の純粋カウンタ部)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem test_latch_reset_restores_count (s : State) (h : Inv s) : step s ⦃ s' => resetRestoresCount s' ⦄` |
| `openedAtMatchesCounter` (`crates/fraktor-testkit/specs/test_latch.qnt:123`) | **P** | `crates/fraktor-testkit/src/test_kit/test_latch.rs` (`count_down`, `open`, `reset` の純粋カウンタ部)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem test_latch_opened_at_matches_counter (s : State) (h : Inv s) : step s ⦃ s' => openedAtMatchesCounter s' ⦄` |
| `returnedOnlyWhenOpenedInTime` (`crates/fraktor-testkit/specs/test_latch.qnt:124`) | **M** | 待機スレッドの時計読み取りと open 通知の並行競合（Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_latch_returned_only_when_opened_in_time : Reachable s → returnedOnlyWhenOpenedInTime s`） |
| `timedOutOnlyWhenNotOpenedInTime` (`crates/fraktor-testkit/specs/test_latch.qnt:125`) | **M** | 待機スレッドのタイムアウト判定と並行 open の競合（Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_latch_timed_out_only_when_not_opened_in_time : Reachable s → timedOutOnlyWhenNotOpenedInTime s`） |
| `noTimeoutWhenOpenedInTime` (`crates/fraktor-testkit/specs/test_latch.qnt:129`) | **M** | 期限内 open と待機解除の並行インターリービング（Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_latch_no_timeout_when_opened_in_time : Reachable s → noTimeoutWhenOpenedInTime s`） |
| `noWaitingAfterLateOpening` (`crates/fraktor-testkit/specs/test_latch.qnt:132`) | **M** | 期限後 open 観測時の待機終了（並行・Condvar 同期のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_latch_no_waiting_after_late_opening : Reachable s → noWaitingAfterLateOpening s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `latchOp` (`crates/fraktor-testkit/specs/test_latch.qnt:54`) | **P** | `crates/fraktor-testkit/src/test_kit/test_latch.rs` (`count_down`, `open`, `reset` の純粋カウンタ部)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_latchOp(s)}` `latchOp` `{Post_latchOp(s, s')}` の Hoare 三つ組で書ける | `theorem test_latch_latch_op_spec (s : State) (hpre : Pre_latchOp s) : latchOp s ⦃ s' => Post_latchOp s s' ⦄` |
| `countDown` (`crates/fraktor-testkit/specs/test_latch.qnt:68`) | **P** | `crates/fraktor-testkit/src/test_kit/test_latch.rs` (`count_down`, `open`, `reset` の純粋カウンタ部)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_countDown(s)}` `countDown` `{Post_countDown(s, s')}` の Hoare 三つ組で書ける | `theorem test_latch_count_down_spec (s : State) (hpre : Pre_countDown s) : countDown s ⦃ s' => Post_countDown s s' ⦄` |
| `openLatch` (`crates/fraktor-testkit/specs/test_latch.qnt:69`) | **P** | `crates/fraktor-testkit/src/test_kit/test_latch.rs` (`count_down`, `open`, `reset` の純粋カウンタ部)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_openLatch(s)}` `openLatch` `{Post_openLatch(s, s')}` の Hoare 三つ組で書ける | `theorem test_latch_open_latch_spec (s : State) (hpre : Pre_openLatch s) : openLatch s ⦃ s' => Post_openLatch s s' ⦄` |
| `reset` (`crates/fraktor-testkit/specs/test_latch.qnt:70`) | **P** | `crates/fraktor-testkit/src/test_kit/test_latch.rs` (`count_down`, `open`, `reset` の純粋カウンタ部)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_reset(s)}` `reset` `{Post_reset(s, s')}` の Hoare 三つ組で書ける | `theorem test_latch_reset_spec (s : State) (hpre : Pre_reset s) : reset s ⦃ s' => Post_reset s s' ⦄` |
| `startReady` (`crates/fraktor-testkit/specs/test_latch.qnt:72`) | **M** | 待機スレッド開始（並行同期、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `startReady` + MBT 再生で検証） |
| `readClock` (`crates/fraktor-testkit/specs/test_latch.qnt:84`) | **M** | 並行時計読み取り（環境ステップ、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `readClock` + MBT 再生で検証） |
| `readLatchAndDecide` (`crates/fraktor-testkit/specs/test_latch.qnt:94`) | **M** | ロック取得と待機/タイムアウト判定の並行ステップ（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `readLatchAndDecide` + MBT 再生で検証） |
| `readyCheck` (`crates/fraktor-testkit/specs/test_latch.qnt:106`) | **M** | `readClock` + `readLatchAndDecide` の合成待機ステップ（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `readyCheck` + MBT 再生で検証） |
| `tick` (`crates/fraktor-testkit/specs/test_latch.qnt:109`) | **M** | 外部時計進行ステップ（Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `tick` + MBT 再生で検証） |

- その他の `action`（計 3 件）: init: `init`(:37), `initWith`(:137) / step: `step`(:117)

### 3.55 `crates/fraktor-testkit/specs/test_probe_poison_pill.qnt`（Quint Verify: 対象 / `main=test_probe_poison_pill` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `pillNeverQueued` (`crates/fraktor-testkit/specs/test_probe_poison_pill.qnt:88`) | **M** | TestProbe への PoisonPill 停止と別スレッド送信のライフサイクル（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_probe_poison_pill_pill_never_queued : Reachable s → pillNeverQueued s`） |
| `stoppedByTheFirstPill` (`crates/fraktor-testkit/specs/test_probe_poison_pill.qnt:89`) | **M** | TestProbe への PoisonPill 停止と別スレッド送信のライフサイクル（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_probe_poison_pill_stopped_by_the_first_pill : Reachable s → stoppedByTheFirstPill s`） |
| `watcherToldOnce` (`crates/fraktor-testkit/specs/test_probe_poison_pill.qnt:90`) | **M** | TestProbe への PoisonPill 停止と別スレッド送信のライフサイクル（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_probe_poison_pill_watcher_told_once : Reachable s → watcherToldOnce s`） |
| `senderNeverFails` (`crates/fraktor-testkit/specs/test_probe_poison_pill.qnt:91`) | **M** | TestProbe への PoisonPill 停止と別スレッド送信のライフサイクル（Quint + MBT 受け持ち） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem test_probe_poison_pill_sender_never_fails : Reachable s → senderNeverFails s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `watchTarget` (`crates/fraktor-testkit/specs/test_probe_poison_pill.qnt:43`) | **M** | TestProbe への PoisonPill 停止と別スレッド送信のライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `watchTarget` + MBT 再生で検証） |
| `sendMessage` (`crates/fraktor-testkit/specs/test_probe_poison_pill.qnt:51`) | **M** | TestProbe への PoisonPill 停止と別スレッド送信のライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendMessage` + MBT 再生で検証） |
| `stopByPill` (`crates/fraktor-testkit/specs/test_probe_poison_pill.qnt:58`) | **M** | TestProbe への PoisonPill 停止と別スレッド送信のライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `stopByPill` + MBT 再生で検証） |
| `sendPoisonPill` (`crates/fraktor-testkit/specs/test_probe_poison_pill.qnt:67`) | **M** | TestProbe への PoisonPill 停止と別スレッド送信のライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendPoisonPill` + MBT 再生で検証） |
| `sendPoisonPillFromAnotherThread` (`crates/fraktor-testkit/specs/test_probe_poison_pill.qnt:69`) | **M** | TestProbe への PoisonPill 停止と別スレッド送信のライフサイクル（Quint + MBT 受け持ち） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `sendPoisonPillFromAnotherThread` + MBT 再生で検証） |

- その他の `action`（計 4 件）: bug: `sendPoisonPillBugQueuesPill`(:71), `sendPoisonPillFromAnotherThreadBugSenderFails`(:79) / init: `init`(:33) / step: `step`(:86)

### 3.56 `crates/fraktor-testkit/specs/watch_handle.qnt`（Quint Verify: 対象 / `main=watch_handle` / `invariant=invariant` / 項目2312: -）

#### 不変条件（`val`）

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|
| `outcomeNeverChanges` (`crates/fraktor-testkit/specs/watch_handle.qnt:106`) | **P** | `crates/fraktor-testkit/src/coroner/watch_handle.rs` (`Outcome` 単調遷移と `cancel`/`expire_unless_cancelled`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem watch_handle_outcome_never_changes (s : State) (h : Inv s) : step s ⦃ s' => outcomeNeverChanges s' ⦄` |
| `reportOnlyWhenExpired` (`crates/fraktor-testkit/specs/watch_handle.qnt:107`) | **P** | `crates/fraktor-testkit/src/coroner/watch_handle.rs` (`Outcome` 単調遷移と `cancel`/`expire_unless_cancelled`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem watch_handle_report_only_when_expired (s : State) (h : Inv s) : step s ⦃ s' => reportOnlyWhenExpired s' ⦄` |
| `cancelledWritesNothing` (`crates/fraktor-testkit/specs/watch_handle.qnt:108`) | **P** | `crates/fraktor-testkit/src/coroner/watch_handle.rs` (`Outcome` 単調遷移と `cancel`/`expire_unless_cancelled`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem watch_handle_cancelled_writes_nothing (s : State) (h : Inv s) : step s ⦃ s' => cancelledWritesNothing s' ⦄` |
| `finishedConsistent` (`crates/fraktor-testkit/specs/watch_handle.qnt:109`) | **P** | `crates/fraktor-testkit/src/coroner/watch_handle.rs` (`Outcome` 単調遷移と `cancel`/`expire_unless_cancelled`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem watch_handle_finished_consistent (s : State) (h : Inv s) : step s ⦃ s' => finishedConsistent s' ⦄` |
| `cancelDecides` (`crates/fraktor-testkit/specs/watch_handle.qnt:110`) | **P** | `crates/fraktor-testkit/src/coroner/watch_handle.rs` (`Outcome` 単調遷移と `cancel`/`expire_unless_cancelled`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | `theorem watch_handle_cancel_decides (s : State) (h : Inv s) : step s ⦃ s' => cancelDecides s' ⦄` |
| `cancelWaitsForFinish` (`crates/fraktor-testkit/specs/watch_handle.qnt:111`) | **M** | `Condvar` による完了待機同期（並行同期のため Quint + MBT） | （Lean 対象外: Quint + MBT 受け持ち。命題化する場合 `theorem watch_handle_cancel_waits_for_finish : Reachable s → cancelWaitsForFinish s`） |

#### 遷移関係（ドメイン遷移 `action`）

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare の形（事前・事後条件）に書けるか | 翻訳した Lean 命題（`theorem` 形式） |
|---|---|---|---|---|
| `start` (`crates/fraktor-testkit/specs/watch_handle.qnt:35`) | **P** | `crates/fraktor-testkit/src/coroner/watch_handle.rs` (`Outcome` 単調遷移と `cancel`/`expire_unless_cancelled`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_start(s)}` `start` `{Post_start(s, s')}` の Hoare 三つ組で書ける | `theorem watch_handle_start_spec (s : State) (hpre : Pre_start s) : start s ⦃ s' => Post_start s s' ⦄` |
| `cancelRequest` (`crates/fraktor-testkit/specs/watch_handle.qnt:43`) | **P** | `crates/fraktor-testkit/src/coroner/watch_handle.rs` (`Outcome` 単調遷移と `cancel`/`expire_unless_cancelled`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_cancelRequest(s)}` `cancelRequest` `{Post_cancelRequest(s, s')}` の Hoare 三つ組で書ける | `theorem watch_handle_cancel_request_spec (s : State) (hpre : Pre_cancelRequest s) : cancelRequest s ⦃ s' => Post_cancelRequest s s' ⦄` |
| `cancelReturnFinished` (`crates/fraktor-testkit/specs/watch_handle.qnt:54`) | **M** | `Condvar` 待機後の完了返却（並行同期、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `cancelReturnFinished` + MBT 再生で検証） |
| `cancelReturnTimedOut` (`crates/fraktor-testkit/specs/watch_handle.qnt:63`) | **M** | `Condvar` 待機タイムアウト返却（並行同期、Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `cancelReturnTimedOut` + MBT 再生で検証） |
| `expire` (`crates/fraktor-testkit/specs/watch_handle.qnt:72`) | **P** | `crates/fraktor-testkit/src/coroner/watch_handle.rs` (`Outcome` 単調遷移と `cancel`/`expire_unless_cancelled`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_expire(s)}` `expire` `{Post_expire(s, s')}` の Hoare 三つ組で書ける | `theorem watch_handle_expire_spec (s : State) (hpre : Pre_expire s) : expire s ⦃ s' => Post_expire s s' ⦄` |
| `writeReport` (`crates/fraktor-testkit/specs/watch_handle.qnt:82`) | **M** | Coroner レポート出力 IO（副作用のため Quint + MBT） | 不可（非純粋）：並行インターリービング・ロック・非同期寿命を伴うため単一純粋関数の Hoare 三つ組に落ちない | （Lean 対象外: Quint 遷移 `writeReport` + MBT 再生で検証） |
| `finish` (`crates/fraktor-testkit/specs/watch_handle.qnt:92`) | **P** | `crates/fraktor-testkit/src/coroner/watch_handle.rs` (`Outcome` 単調遷移と `cancel`/`expire_unless_cancelled`)（https://github.com/ideo-plus/fraktor-rs/issues/1707） | 可：`{Pre_finish(s)}` `finish` `{Post_finish(s, s')}` の Hoare 三つ組で書ける | `theorem watch_handle_finish_spec (s : State) (hpre : Pre_finish s) : finish s ⦃ s' => Post_finish s s' ⦄` |

- その他の `action`（計 2 件）: init: `init`(:23) / step: `step`(:101)

## 4. `tools/lean/` の全定理棚卸し（マスター由来 vs マスターの外）

`tools/lean/` 配下には全 **145 件** の `theorem` / `lemma` がある。

### 4.1 `.qnt`（マスター）を翻訳した Lean の定理（3 本＋補助補題 5 本）

| Lean 定理（file:line） | 対応する `.qnt` の不変条件・action | `.qnt` からの翻訳と言えるか（確認結果） |
|---|---|---|
| `offer_keeps_state` (`tools/lean/TokenBucket/Proofs.lean:156`) | `crates/fraktor-actor/specs/token_bucket.qnt:110` (`availableWithinCapacity`) | 言える。`Proofs.lean:154` の注釈が `availableWithinCapacity` を名指しし、wrap-around を含む全時計値で `0 ≤ available ≤ capacity` を証明。 |
| `offer_step` (`tools/lean/TokenBucket/Proofs.lean:208`) | `crates/fraktor-actor/specs/token_bucket.qnt:60` (`offerWith("none", cost)`) | 言える。`Proofs.lean:204` の注釈が `offerWith("none", cost)` と `afterArrival` を名指しし、遷移の事前・事後関係をそのまま証明。 |
| `offer_qnt_invariants` (`tools/lean/TokenBucket/Proofs.lean:318`) | `crates/fraktor-actor/specs/token_bucket.qnt:110-114` (`availableWithinCapacity`, `lastUpdateOnGrid`, `delayNonNegative`, `delayIsEarliest`) | 言える。`Proofs.lean:315` の注釈が4つの不変条件を名指しし、`offer_step` から直接導出。ただし5つ目の `arrivalCountMatchesElapsed`（`:115`）は事後条件に未掲載。 |

補助補題（上記3定理の証明部品、`tools/lean/TokenBucket/Proofs.lean`）: `sat_add_val` (`tools/lean/TokenBucket/Proofs.lean:12`), `bmod_small` (`tools/lean/TokenBucket/Proofs.lean:32`), `tail` (`tools/lean/TokenBucket/Proofs.lean:38`), `tail_exact` (`tools/lean/TokenBucket/Proofs.lean:74`), `ediv_eq_of_bounds` (`tools/lean/TokenBucket/Proofs.lean:186`)

### 4.2 マスターの外の定理（`.qnt` に元が無い Lean の定理：137 件）

以下の定理は `.qnt` から翻訳したものではなく、Rust の実装関数または静的検査器の仕様から直接書かれている。Quint を振る舞いのマスターとする鎖に載せるなら、先に `.qnt` 側へ対応仕様を起こすか、「実装・道具の単体証明（マスターの外）」として枠を分ける必要がある。

| Lean 定理（file:line） | スイート | `.qnt` に元が無い理由 |
|---|---|---|
| `lz_le` (`tools/lean/FraktorBits/Proofs.lean:9`) | `FraktorBits` | `docs/design/specs/frequency_sketch.qnt` は `CounterMatrix` のみで `Bits::ceiling_power_of_two` / `power_of_two_exponent` の `.qnt` は存在しない |
| `lz_val` (`tools/lean/FraktorBits/Proofs.lean:12`) | `FraktorBits` | `docs/design/specs/frequency_sketch.qnt` は `CounterMatrix` のみで `Bits::ceiling_power_of_two` / `power_of_two_exponent` の `.qnt` は存在しない |
| `exponent_spec` (`tools/lean/FraktorBits/Proofs.lean:18`) | `FraktorBits` | `docs/design/specs/frequency_sketch.qnt` は `CounterMatrix` のみで `Bits::ceiling_power_of_two` / `power_of_two_exponent` の `.qnt` は存在しない |
| `sub_one_toNat` (`tools/lean/FraktorBits/Proofs.lean:33`) | `FraktorBits` | `docs/design/specs/frequency_sketch.qnt` は `CounterMatrix` のみで `Bits::ceiling_power_of_two` / `power_of_two_exponent` の `.qnt` は存在しない |
| `shl_one_val` (`tools/lean/FraktorBits/Proofs.lean:43`) | `FraktorBits` | `docs/design/specs/frequency_sketch.qnt` は `CounterMatrix` のみで `Bits::ceiling_power_of_two` / `power_of_two_exponent` の `.qnt` は存在しない |
| `shift_nat` (`tools/lean/FraktorBits/Proofs.lean:56`) | `FraktorBits` | `docs/design/specs/frequency_sketch.qnt` は `CounterMatrix` のみで `Bits::ceiling_power_of_two` / `power_of_two_exponent` の `.qnt` は存在しない |
| `ceiling_spec` (`tools/lean/FraktorBits/Proofs.lean:69`) | `FraktorBits` | `docs/design/specs/frequency_sketch.qnt` は `CounterMatrix` のみで `Bits::ceiling_power_of_two` / `power_of_two_exponent` の `.qnt` は存在しない |
| `toNanos_zero` (`tools/lean/RoundUp/Proofs.lean:9`) | `RoundUp` | `round_up` 関数単独の `.qnt` は存在しない（Rust 関数仕様から直接作成） |
| `ceil_bounds` (`tools/lean/RoundUp/Proofs.lean:12`) | `RoundUp` | `round_up` 関数単独の `.qnt` は存在しない（Rust 関数仕様から直接作成） |
| `round_up_spec` (`tools/lean/RoundUp/Proofs.lean:22`) | `RoundUp` | `round_up` 関数単独の `.qnt` は存在しない（Rust 関数仕様から直接作成） |
| `roundUp_on_grid` (`tools/lean/RoundUpModel.lean:10`) | `RoundUpModel` | `round_up` 関数単独の `.qnt` は存在しない（Rust 関数仕様から直接作成） |
| `roundUp_saturates` (`tools/lean/RoundUpModel.lean:23`) | `RoundUpModel` | `round_up` 関数単独の `.qnt` は存在しない（Rust 関数仕様から直接作成） |
| `offer_negative` (`tools/lean/TokenBucket/Proofs.lean:19`) | `TokenBucket` | `token_bucket.qnt` は非負コスト (`0..12`) のみモデル化し、負コスト `Err(NegativeCost)` は `.qnt` に無い |
| `closure_iff` (`tools/lean/syn-check/SynCheck/Properties.lean:12`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `guardKind_iff` (`tools/lean/syn-check/SynCheck/Properties.lean:15`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `fieldHoldsForeign_iff` (`tools/lean/syn-check/SynCheck/Properties.lean:18`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `foreignOnTheWay_some` (`tools/lean/syn-check/SynCheck/Properties.lean:32`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `foreignOnTheWay_none` (`tools/lean/syn-check/SynCheck/Properties.lean:44`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `firstForeign_some` (`tools/lean/syn-check/SynCheck/Properties.lean:58`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `firstForeign_none` (`tools/lean/syn-check/SynCheck/Properties.lean:63`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `innermost_iff` (`tools/lean/syn-check/SynCheck/Properties.lean:67`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `innermost_spec_iff` (`tools/lean/syn-check/SynCheck/Properties.lean:101`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `bare_iff` (`tools/lean/syn-check/SynCheck/Properties.lean:108`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `placeStep_iff` (`tools/lean/syn-check/SynCheck/Properties.lean:119`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `writtenBinding_iff` (`tools/lean/syn-check/SynCheck/Properties.lean:122`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `foreignThroughGuard_some` (`tools/lean/syn-check/SynCheck/Properties.lean:162`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `foreignThroughGuard_none` (`tools/lean/syn-check/SynCheck/Properties.lean:177`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `reported_is_dangerous` (`tools/lean/syn-check/SynCheck/Properties.lean:201`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `dangerous_is_reported` (`tools/lean/syn-check/SynCheck/Properties.lean:222`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `fixed_is_not_reported` (`tools/lean/syn-check/SynCheck/Properties.lean:240`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `engine_reports_only_dangerous` (`tools/lean/syn-check/SynCheck/Properties.lean:263`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `engine_misses_nothing` (`tools/lean/syn-check/SynCheck/Properties.lean:269`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `engine_passes_fixed` (`tools/lean/syn-check/SynCheck/Properties.lean:277`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `deref_val` (`tools/lean/syn-check/SynCheck/Refine.lean:13`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `same_kind_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:17`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `find_drop_step` (`tools/lean/syn-check/SynCheck/Refine.lean:20`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `findSome_drop_step` (`tools/lean/syn-check/SynCheck/Refine.lean:24`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `all_drop_step` (`tools/lean/syn-check/SynCheck/Refine.lean:30`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `same_trait_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:35`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `any_drop_step` (`tools/lean/syn-check/SynCheck/Refine.lean:38`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `is_closure_trait_loop_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:44`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `is_closure_trait_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:59`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `is_guard_kind_loop_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:65`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `is_guard_kind_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:79`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `bounds_have_closure_loop_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:86`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `bounds_have_closure_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:101`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `generic_matches_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:107`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `generic_is_closure_loop_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:115`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `generic_is_closure_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:130`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `node_is_foreign_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:136`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `ty_holds_foreign_loop_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:142`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `ty_holds_foreign_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:157`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `decl_matches_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:163`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `field_holds_foreign_loop_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:173`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `field_holds_foreign_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:188`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `first_foreign_loop_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:193`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `first_foreign_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:209`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `foreign_on_the_way_loop_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:215`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `is_bare_path_loop_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:233`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `is_bare_path_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:250`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `innermost_lt` (`tools/lean/syn-check/SynCheck/Refine.lean:254`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `innermost_loop_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:265`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `innermost_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:285`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `rootBinding_lt` (`tools/lean/syn-check/SynCheck/Refine.lean:292`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `written_binding_loop_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:307`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `writtenBinding_lt` (`tools/lean/syn-check/SynCheck/Refine.lean:347`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `written_binding_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:357`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `foreign_through_guard_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:372`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `foreign_on_the_way_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:392`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `judge_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:398`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `hash_zero_is_any` (`tools/lean/ChildSelection/Proofs.lean:60`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `get_eq` (`tools/lean/ChildSelection/Proofs.lean:95`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `admits_eq` (`tools/lean/ChildSelection/Proofs.lean:97`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `from_raw_eq` (`tools/lean/ChildSelection/Proofs.lean:102`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `any_eq` (`tools/lean/ChildSelection/Proofs.lean:104`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `from_current_eq` (`tools/lean/ChildSelection/Proofs.lean:108`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `sees_children_eq` (`tools/lean/ChildSelection/Proofs.lean:113`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `pick_eq` (`tools/lean/ChildSelection/Proofs.lean:121`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `pick_any_eq` (`tools/lean/ChildSelection/Proofs.lean:128`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `pick_from_eq` (`tools/lean/ChildSelection/Proofs.lean:134`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `from_current_sees` (`tools/lean/ChildSelection/Proofs.lean:141`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `other_uid_reaches_nobody` (`tools/lean/ChildSelection/Proofs.lean:148`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `terminated_reaches_nobody` (`tools/lean/ChildSelection/Proofs.lean:154`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `one_incarnation` (`tools/lean/ChildSelection/Proofs.lean:160`) | `ChildSelection` | Pekko v2.0.0 の `Children.getSingleChild` / `ActorSelection.deliverSelection` から直接仕様化（#1666、`selection_incarnation.qnt` からの翻訳ではない） |
| `strictly_approved_count_spec` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:20`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `or_zero_spec` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:28`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `sum_mismatch_spec` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:35`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `green_problems_spec` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:54`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `green_problems_flags` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:74`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `is_negative_spec` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:87`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `is_non_null_non_integer_spec` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:93`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `exceeds_spec` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:99`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `total_equals_spec` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:104`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `ported_required_spec` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:110`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `ported_differs_from_equation_spec` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:119`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `ignored_green_tests_spec` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:127`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `green_count_facts` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:146`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `GreenFacts.done` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:180`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `green_counts_clean` (`tools/lean/ledger-domain/LedgerDomain/CountSpec.lean:208`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `not_built_done` (`tools/lean/ledger-domain/LedgerDomain/Done.lean:17`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `mixed_done` (`tools/lean/ledger-domain/LedgerDomain/Done.lean:33`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `green_done_has_no_ignored_tests` (`tools/lean/ledger-domain/LedgerDomain/Done.lean:49`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `rollup_done_but_counts_reject` (`tools/lean/ledger-domain/LedgerDomain/Gaps.lean:20`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `excluded_without_reason` (`tools/lean/ledger-domain/LedgerDomain/Gaps.lean:52`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `saturating_add_one_ne_zero` (`tools/lean/ledger-domain/LedgerDomain/Goal.lean:13`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `add_spec` (`tools/lean/ledger-domain/LedgerDomain/Goal.lean:22`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `fold_spec` (`tools/lean/ledger-domain/LedgerDomain/Goal.lean:39`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `start_spec` (`tools/lean/ledger-domain/LedgerDomain/Goal.lean:58`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `is_complete_spec` (`tools/lean/ledger-domain/LedgerDomain/Goal.lean:63`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `goal_complete_iff` (`tools/lean/ledger-domain/LedgerDomain/Goal.lean:76`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `ite_ok_false_eq_ok_true` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:21`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `ite_else_ok_false_eq_ok_true` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:25`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `ite_ok_then` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:29`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `ite_ok_else` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:35`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `is_empty_ok` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:42`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `is_empty_eq_ok_true` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:49`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `is_empty_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:55`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `clean_eq` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:77`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `is_zero_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:82`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `is_truthy_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:88`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `of_not_built_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:102`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `integer_counts_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:153`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `excluded_len_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:160`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `excluded_not_list_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:166`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `excluded_invalid_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:172`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `excluded_duplicate_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:178`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `excluded_cross_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:184`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `mixed_negative_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:190`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `mixed_ported_differs_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:201`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `mixed_sum_mismatch_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:210`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `MixedFacts.done` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:229`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `of_mixed_facts_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:254`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `of_mixed_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:273`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `of_mixed_total` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:279`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `counts_as_done_spec` (`tools/lean/ledger-domain/LedgerDomain/Spec.lean:290`) | `ledger-domain` | `tools/ledger-domain` の台帳完了集計ドメインモデルの正当性証明（#1684、アクタ振る舞いの `.qnt` は存在しない） |
| `ownerMatches_iff` (`tools/lean/syn-check/SynCheck/Properties.lean:18`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |
| `owner_matches_spec` (`tools/lean/syn-check/SynCheck/Refine.lean:163`) | `syn-check` | `tools/syn-check` の lock-callback 静的検査器の正当性証明（アクタ振る舞いの `.qnt` は存在しない） |


## 5. Quint Verify 未登録の `.qnt` 一覧（44 本）

これらは CI の `Quint Verify`（Apalache モデル検査、`quint-verify/*.json`）の**対象外**であり、Lean への翻訳起点にはまだ入れない。`crates/*/specs/*.qnt` の 0 本は `scripts/quint-check-specs.sh`（型検査・`run`・短シミュレーション）のみ通過しており、Lean へ進む前に `quint-verify/` への登録を先に済ませる必要がある。

| # | `.qnt` ファイル | 区分 | Quint Verify | 葉不変条件数 | `action` 総数 |
|---:|---|---|---|---:|---:|
| 1 | `crates/fraktor-actor/specs/actor_selection_ask.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 12 |
| 2 | `crates/fraktor-actor/specs/actor_termination.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 39 | 23 |
| 3 | `crates/fraktor-actor/specs/ask_start.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 12 |
| 4 | `crates/fraktor-actor/specs/boundary_close.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 10 |
| 5 | `crates/fraktor-actor/specs/bounded_death_watch.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 9 |
| 6 | `crates/fraktor-actor/specs/bounded_push_wait.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 5 | 15 |
| 7 | `crates/fraktor-actor/specs/child_terminated_siblings.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 6 |
| 8 | `crates/fraktor-actor/specs/condition_one_clones.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 3 | 5 |
| 9 | `crates/fraktor-actor/specs/constructor_children.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 4 | 12 |
| 10 | `crates/fraktor-actor/specs/coordinated_shutdown_tasks.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 7 | 9 |
| 11 | `crates/fraktor-actor/specs/custom_guardian.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 4 | 10 |
| 12 | `crates/fraktor-actor/specs/death_watch.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 10 | 14 |
| 13 | `crates/fraktor-actor/specs/debug_subscriber_failure.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 16 |
| 14 | `crates/fraktor-actor/specs/event_bus_cleanup.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 2 | 8 |
| 15 | `crates/fraktor-actor/specs/event_sink_replacement.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 6 |
| 16 | `crates/fraktor-actor/specs/event_stream_logging.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 5 | 17 |
| 17 | `crates/fraktor-actor/specs/event_stream_subscriptions.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 2 | 8 |
| 18 | `crates/fraktor-actor/specs/event_stream_unsubscribe_order.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 2 | 9 |
| 19 | `crates/fraktor-actor/specs/fatal_delivery.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 9 |
| 20 | `crates/fraktor-actor/specs/fatal_delivery_contexts.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 5 |
| 21 | `crates/fraktor-actor/specs/function_ref.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 8 | 37 |
| 22 | `crates/fraktor-actor/specs/guardian_delivery.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 19 |
| 23 | `crates/fraktor-actor/specs/mailbox_scheduling.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 18 | 43 |
| 24 | `crates/fraktor-actor/specs/mailbox_selection.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 12 |
| 25 | `crates/fraktor-actor/specs/retry.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 4 | 9 |
| 26 | `crates/fraktor-actor/specs/routed_startup.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 10 |
| 27 | `crates/fraktor-actor/specs/router_mailbox_selection.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 10 |
| 28 | `crates/fraktor-actor/specs/terminate_from_receive.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 7 |
| 29 | `crates/fraktor-actor/specs/test_actor_ref.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 9 | 44 |
| 30 | `crates/fraktor-actor/specs/test_actor_ref_held.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 3 | 15 |
| 31 | `crates/fraktor-actor/specs/test_fsm_ref.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 10 | 39 |
| 32 | `crates/fraktor-actor/specs/test_fsm_ref_decision.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 7 | 13 |
| 33 | `crates/fraktor-actor/specs/unsubscriber_delivery_order.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 4 |
| 34 | `crates/fraktor-actor/specs/unsubscriber_turn_order.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 9 |
| 35 | `crates/fraktor-actor/specs/user_guardian_supervision.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 1 | 6 |
| 36 | `crates/fraktor-testkit/specs/console_reporter.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 11 | 20 |
| 37 | `crates/fraktor-testkit/specs/metrics_registry.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 2 | 9 |
| 38 | `crates/fraktor-testkit/specs/test_actor_ignore.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 2 | 5 |
| 39 | `docs/design/issue-333/child_order.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 0 | 2 |
| 40 | `docs/design/specs/dead_letter_listener_test.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 6 | 22 |
| 41 | `docs/design/specs/double_linked_list.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 0 | 12 |
| 42 | `docs/design/specs/double_linked_list_test.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 0 | 0 |
| 43 | `docs/design/specs/frequency_sketch.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 0 | 3 |
| 44 | `docs/design/specs/frequency_sketch_test.qnt` | `docs/design/` (設計用・CI 外) | 未登録 | 0 | 0 |

## 6. 表と実物の食い違い・P 増加を CI で落とす検査（`#1416` 型運用）

並行する PR が同じ集計表を書き換えて競合したり、別の PR が `main` へ足した不変条件・遷移・Lean 定理で無関係な PR が `merge_group` で巻き込まれて落ちるのを防ぐため、`#1416`（`ledger/tools/spec_port_gaps_guard.py`・`.github/workflows/spec-port-gaps.yml`）と同じ役割分担を採用する。

### 6.1 役割分担（PR ごとの検査 vs 毎日の定時検査・作り直し PR）

| 実行場所 | 実行コマンド / workflow | 検査内容 |
|---|---|---|
| 通常 PR（`pull_request` / `merge_group` / 手元） | `scripts/quint_lean_coverage_guard.py`（`check_fast_gates.sh`） | `docs/design/quint-lean-coverage.md` を定時の作り直し PR 以外が変更していないことを検査する（初回導入 PR のように `base` に表が無い場合は許可）。 |
| 通常 PR（`pull_request` / `merge_group` / 手元） | `scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md`（`check_fast_gates.sh`、CI では `--check-closed` 付き） | **その PR が新たに足した** Quint Verify 対象の葉不変条件・ドメイン遷移・`tools/lean/` 定理だけに絞り、表の行または PR 本文・コミット文の明示行（`Lean #<issue>：<項目名>` または `Lean 対象外：<項目名>（理由）`）があることを検査する。ファイル本文の `#N` は数えず、他の PR が `main` へ足した分では落とさない。 |
| 毎日の定時検査・作り直し PR | `.github/workflows/quint-lean-coverage.yml`（毎日 09:30 JST / `workflow_dispatch`、権限はこの workflow のみ `issues: write`）および作り直し PR（ブランチ `chore/quint-lean-coverage-refresh-*`・題 `chore(lean): Quint→Lean 対応表を作り直す`） | `scripts/quint_lean_daily_report.py --check-closed --upsert-issue`（または `--full --check-closed`）でリポジトリ全体の網羅性・`L` 行の定理実在と `sorry` 禁止・`P` 行の Rust パス実在・`M` 行の理由必須・`P`/`?` 行の開いた issue URL・`P 基準値` ラチェット・一時除外リスト `GRANDFATHERED_OPEN_PRS` の消し忘れを検査する。落ちたら単一の追跡 issue を自動起票・更新し、差分の起点 PR 候補と `Lean 対象外` の行一覧を毎日載せる。 |

### 6.2 PR ごとの検査が見る範囲と明示行の書式

実装：`scripts/quint_lean_pr_scope.py`（`base` 解決は `scripts/quint_lean_coverage_guard.py` で `ledger/tools/spec_port_gaps_guard.py` と同一優先順）。

1. **`pull_request`（GitHub Actions）**：
   - `base` はテストマージコミット `HEAD` の第 1 親（`first_parent`）。対象差分は `base..HEAD`（作業ツリー含む）で新たに増えた QV 葉不変条件・QV ドメイン遷移・`tools/lean/**/*.lean` の `theorem`/`lemma`。
   - 明示行の探索元は `base..HEAD` のコミットメッセージと `GITHUB_EVENT_PATH` の PR 本文・タイトルのみ（`.qnt` / `.lean` ファイル本文の `#N` コメントは数えない）。
2. **`merge_group`（GitHub Actions）**：
   - `base` は環境変数 `MBT_BASE_SHA`。`git rev-list --first-parent --reverse base..HEAD` でキュー内の PR コミットを 1 本ずつ独立に走査し、各コミット `c` の差分（`c^1..c`）についてそのコミット自身のメッセージだけで判定する。
3. **明示行の書式（`MBT #N：` と同形式）**：
   - `Lean #<issue>：<項目名>`（複数項目は `,`・`、`・空白区切り可）：項目名がこの PR の新規追加項目に一致すること、かつ CI（`--check-closed`）で `#<issue>` が **OPEN** であることを確かめる。issue 状態の取得は `scripts/check_ignored_tests.py` と同一の `issue_states`（GraphQL 50 件バッチ＋3 回リトライ）を使い、GitHub API を読めない場合は `Indeterminate`（終了コード 2）で**落とす（fail-closed）**。
   - `Lean 対象外：<項目名>（理由）`：項目名が一致し、括弧内の理由が空でないことを確かめる。
   - 表（`docs/design/quint-lean-coverage.md`）に既に行がある項目はそのまま通る。
4. **一度きりの一時除外リスト（`GRANDFATHERED_OPEN_PRS`）**：
   - `python3 scripts/quint_lean_probe_open_prs.py --exclude-pr 1710 --ignore-exemptions` で全 open PR（下書き含む）へ当て込み、検査で落ちた 7 本（`#1681`, `#1721`, `#1729`, `#1738`, `#1770`, `#1808`, `#1817`）を `scripts/quint_lean_pr_scope.py` に名指しで載せ、`pull_request` / `merge_group` で一度きり通す。
   - 消し忘れ防止（一覧の PR がすべて閉じたら一覧を空にするよう求めて落とす検査）は毎日の定時 workflow（`scripts/quint_lean_daily_report.py`）だけに置き、PR ごとの検査や `merge_group` には置かない。

### 6.3 負の対照の試験（`scripts/quint_lean_inventory_test.py`）

- **別 PR の追加で落ちないこと**：`test_ignores_unclassified_item_added_by_other_pr_in_base`。
- **ファイル本文の `#N` だけでは通らないこと**：`test_fails_when_only_file_body_has_issue_ref`。
- **閉じた issue を指す行で落ちること**：`test_fails_when_explicit_lean_line_cites_closed_issue`。
- **項目名が実物と違う行で落ちること**：`test_fails_when_explicit_lean_line_has_mismatched_item_name`。
- **対象外の理由が空で落ちること**：`test_fails_when_exempt_line_has_empty_reason`。
- **一時除外一覧の PR は通ること**：`test_passes_for_grandfathered_open_pr_in_pull_request_and_merge_group`。
- **API 取得失敗時は `Indeterminate` で落とすこと**：`test_api_failure_raises_indeterminate`。
- **毎日定時レポートの一時除外消し忘れ検知と `Lean 対象外` 集計**：`QuintLeanDailyReportTest`。
- **作り直し PR 以外の表編集拒否と全体ラチェット検査**：`QuintLeanCoverageGuardTest`・`QuintLeanCoverageCheckTest`。

### 6.4 毎日の定時検査・作り直し PR が落ちたとき（ラチェット増加時）の突き止め・issue 化手順

毎日の定時 workflow（`.github/workflows/quint-lean-coverage.yml`）が落ちると、単一の追跡 issue（題：`ci(lean): Quint→Lean 対応表の定時検査で差分・ラチェット超過を検出`）が自動起票または更新され、エラー一覧・差分の起点 PR 候補・一時除外リストの状態・`Lean 対象外` の行一覧が本文へ記録される。

1. **失敗項目と対象ファイルを手元で再確認する**：
   ```bash
   python3 scripts/quint_lean_daily_report.py --check-closed
   ```
2. **どの PR が足したかを `git log` で突き止める**：
   - 不変条件・遷移名や Lean 定理名で検索する：
     ```bash
     git log -S '<不変条件名または定理名>' --oneline -- '<対象ファイルパス>'
     ```
   - `quint-verify/` への新規登録で一括追加された場合は登録ファイルの追加コミットを引く：
     ```bash
     git log --diff-filter=A --oneline -- quint-verify/<spec>.json
     ```
   コミット題の末尾 `(#<PR番号>)` から起点 PR を特定する。
3. **分類と追跡 issue を確定する**：
   - 新規項目が `M`（並行・順序・寿命）なら理由を書いて `M` 行として表へ足す（`P` 件数は増えない）。
   - 新規項目が `L`（Lean 証明済み）なら定理名と `.qnt` 由来確認を書いて `L` 行へ移し、`P` が減った分だけ `P 基準値` を下げる。
   - 新規項目が `P`（純粋判定で Lean 未証明）で `P 基準値` を超えた場合は、該当する束の追跡 issue（J2 `#1702` / J5 `#1703` / J4 `#1704` / J1 `#1705` / J7 `#1706` / その他 `#1707`）に追記するか、新規の束なら `.github/ISSUE_TEMPLATE/` のテンプレートで enhancement issue（マイルストーン「基盤：crate 構造・CI・検証の仕組み」、本文に起点 PR・対象 `.qnt`・抽出先 Rust 関数を明記）を起票する。
   - 一時除外リスト `GRANDFATHERED_OPEN_PRS` がすべて閉じたと報告された場合は、`scripts/quint_lean_pr_scope.py` の同集合を空にする。
4. **作り直し PR を更新して通す**：
   - ブランチ `chore/quint-lean-coverage-refresh-<run_id>-<attempt>`、コミット題 `chore(lean): Quint→Lean 対応表を作り直す` で `docs/design/quint-lean-coverage.md` を更新し、`python3 scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md --full --check-closed` が通ることを確かめてマージする。
