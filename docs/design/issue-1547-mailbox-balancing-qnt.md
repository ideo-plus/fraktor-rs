# ControlAware 優先順序と BalancingDispatcher 共有消費の Quint 仕様（#1547）

固定の原典：Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。
- `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala`（`ControlAwareMessageQueueSemantics` L897–916、`UnboundedControlAwareMailbox` L934–951、`BoundedControlAwareMailbox` L957–1055）
- `actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala`（共有 `messageQueue`・`SharingMailbox.cleanUp`・`team` L46–125）
- `actor-tests/src/test/scala/org/apache/pekko/actor/ActorMailboxSpec.scala`（L292–316、L440–460）

## 方針

`#1547` の方針に従い、状態空間を小さく保ち 1:1 MBT を組みやすくするため 2 本の新規 `.qnt` に分離した：

1. **`crates/fraktor-actor/specs/control_aware_mailbox.qnt`**（`quint-verify/control_aware_mailbox.json`）
   - `controlQueue` と `normalQueue` の 2 本のキューを持ち、有界モード（`CAP = 3`）では Pekko `BoundedControlAwareMailbox.MessageQueue`（L973–1040）と同じく 2 キュー合計サイズで容量制限し、満杯超過は `deadLetters` へ送る。
   - `dequeue` は `controlQueue` が空でない限り必ず `controlQueue` 先頭を取り出し、空のときのみ `normalQueue` 先頭を取り出す。
   - 不変条件：`sizeWithinCapacity`・`controlPriorityRespected`・`controlFifoPreserved`・`normalFifoPreserved`・`noMessageLostOrDuplicated`。
   - 負の対照 3 本：`bugNormalBeforeControlTest`（通常を先に取り出す）・`bugExceedsCapacityTest`（有界上限超過）・`bugControlLifoTest`（制御メッセージの LIFO 取り出し）。

2. **`crates/fraktor-actor/specs/balancing_mailbox.qnt`**（`quint-verify/balancing_mailbox.json`）
   - 複数アクター（`A1`, `A2`, `A3`）が 1 本の共有キュー `queue` を消費する。
   - `unregister(who)` は Pekko `SharingMailbox.cleanUp`（`BalancingDispatcher.scala:78-104`）どおり共有キューを破棄せず残りのチームメンバーが継続消費する。
   - 不変条件：`noDoubleConsumption`（同一メッセージの二重消費禁止）・`noLostMessages`（取りこぼし禁止・`queue ∪ consumed ∪ deadLetters == produced` かつ互いに素）・`queueWithinCapacity`・`perActorFifoOrder`。
   - 負の対照 2 本：`bugDoubleConsumeTest`（2 アクターが同一メッセージを二重消費）・`bugUnregisterScrapsQueueTest`（1 アクター離脱で共有キューを破棄）。

## 登録

- `quint-verify/control_aware_mailbox.json`（1 件 1 ファイル）
- `quint-verify/balancing_mailbox.json`（1 件 1 ファイル）
