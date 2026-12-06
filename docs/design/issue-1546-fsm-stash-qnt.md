# FSM の Stash 結合と `nextStateData` ライフサイクルの Quint 拡張（#1546）

固定の原典：Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。
- `actor/src/main/scala/org/apache/pekko/actor/FSM.scala`（`nextStateData` L719–725、`makeTransition` L886–914）
- `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTransitionSpec.scala`（L143 `make previous and next state data available in onTransition`、L180 `not leak memory in nextState`）
- `actor-tests/src/test/java/org/apache/pekko/actor/AbstractFSMWithStashActorTest.java`（L34–82 `canCreateFSMWithStash`）

## 方針

既存の `crates/fraktor-actor/specs/fsm_transition.qnt`（`quint-verify/fsm_transition.json` 登録済み）を拡張し、既存の遷移リスナー契約（`subscribe`・`unsubscribe`・`stopListener`・`processNotice`・`tick`・`stay`）を保ったまま以下を追加した：

1. **`stateData` / `nextStateData` のライフサイクル**（`FSM.scala:719-725, 893-899`）：
   - `tick`・`unstashAndGoto` で `onTransition` 中に観測した `(transitionPrevData, transitionNextData)` を記録し、遷移終了時には必ず `nextStateData' = NoData` へクリアする。
   - `stay`・`stashWork` では `onTransition` を走らせず、`nextStateData` は `NoData` のまま。
2. **FSM と Stash の結合**（`AbstractFSMWithStashActorTest.java:34-82`）：
   - `stashWork`：開始状態（`state == 0`）で `stash()` + `stay()` を行う（状態空間抑制のため退避上限 2）。
   - `unstashAndGoto`：`state == 0` かつ `stash.length() > 0` で `unstashAll()` + `goto(1)` を行い、退避列を FIFO のまま `mailbox` 先頭へ移して新状態（`state == 1`）へ遷移する。
   - `deliverUnstashed`：`mailbox` 先頭の退避メッセージを現在の `state` で配送する。Pekko の `unstashAll()` はメールボックス先頭へ戻すため、`tick`・`stay`・`stashWork` は `mailbox.length() == 0` でガードし、退避済みメッセージが後続の外部メッセージより先に新状態で処理されることを表す。

## 追加した不変条件

既存の 5 不変条件に加え、以下 4 条件を `invariant` へ組み込んだ：
- `nextStateDataClearedAfterTransition`：遷移後の状態では常に `nextStateData == NoData`（メモリリーク防止）。
- `onTransitionSawPrevAndNextData`：`tickLast` 直後は `transitionPrevData != transitionNextData` かつ `transitionNextData == stateData`。
- `unstashedDeliveredInNewState`：退避メッセージが旧状態（`0`）で配送されたことはない（`not(deliveredInOldState)`）。
- `pendingUnstashedOnlyInNewState`：未配送の退避メッセージが存在する間は `state == 1`。

## テストと負の対照

- 正のテスト 5 本：`stopThenTickThenProcessTest`・`stayDoesNotNotifyTest`・`subscribeStoppedListenerTest`・`nextStateDataLifecycleTest`・`stashAndUnstashAllOnTransitionTest`（全 9 アクションの到達 witness 付き）。
- 負の対照 4 本：
  1. `bugStayNotifiesTest`（既存：`stay` で通知してしまう欠陥）
  2. `bugKeepsStoppedListenerTest`（既存：停止リスナーを残す欠陥）
  3. `bugNextStateDataLeakTest`（新規：遷移後に `nextStateData` を `SomeData` のまま残す欠陥 → `nextStateDataClearedAfterTransition` 違反）
  4. `bugUnstashInOldStateTest`（新規：退避メッセージを旧状態 `0` で処理してしまう欠陥 → `unstashedDeliveredInNewState` 違反）

## 登録

- `quint-verify/fsm_transition.json`（既存・1 件 1 ファイル）を継続使用（`spec`・`main`・`invariant` 変更なし）。
