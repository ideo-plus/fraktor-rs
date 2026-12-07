# 設計メモ：#1385 `BoundedBlockingQueue`・`BoundedPriorityMailbox`・`BoundedStablePriorityMailbox`

- **対象 Issue**: [#1385](https://github.com/ideo-plus/fraktor-rs/issues/1385)
- **原典（Pekko `v2.0.0`）**:
  - `actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala`（全 299 行）
  - `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:780-846`（`BoundedPriorityMailbox`・`BoundedStablePriorityMailbox`）
  - `actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala`（62 件。既移植 21 件、残り 41 件）
- **PR の分け方**: PR 1 はキューの本体と Spec の 41 件（Refs #1385）。PR 2 は優先度つきの 2 つのメールボックス（Closes #1385）。

最初の版（Neon が原典だけから書いた版）からの変更点は、§6 にまとめた。

## 1. 結論

原典の `BoundedBlockingQueue` を kernel の `kernel::bounded_blocking_queue` に写した。背後のキューを外から受け取る形にしたので、区分 B の 8 件も除外せずに移せた。Spec の 62 件は、すべて `BoundedBlockingQueue` に対して `#[ignore]` なしで通る。既移植の 21 件は、これまでどおりメールボックスのキュー（`BoundedQueue`・`BlockingBoundedQueue`）に対しても流す。

| 論点（#1385） | 決めたこと | 移せるようになったケース |
|---|---|---|
| 背後のキューを受け取るか | 受け取る。`new(max_capacity, backing: Option<B>, locks, conditions)`。`B: BackingQueue<E>` | `Constructor` L50・L56・L74、`drainTo` L544・L551 |
| 反復子の取り消し | 型では防がない。`BoundedBlockingQueueIterator::remove` は、直前の `next` が無ければ panic する | `iterator` L652・L663 |
| `null` の置き換え | 背後のキューと排出先を `Option` で受け、`None` は原典の `null` と同じく拒否（panic）する。要素の `null` は、`E = Option<T>` を入れられることで示す（`poll` は `Option<Option<T>>` を返し、空の印と要素は混ざらない） | `Constructor` L50、`drainTo` L537、`put` L93・`offer` L247 |

## 2. 型と置き場所

| 場所 | 型 | 原典 |
|---|---|---|
| `fraktor-actor-port/src/queue_condition.rs` | `QueueCondition`（trait） | `java.util.concurrent.locks.Condition` |
| `fraktor-actor-port/src/queue_condition_factory.rs` | `QueueConditionFactory`（trait） | `lock.newCondition()` |
| `fraktor-actor-port/src/condition_ticket.rs` | `ConditionTicket` | （待ち手の名札。下の §3.2） |
| `fraktor-actor-adaptor-std/src/condvar_queue_condition.rs` | `CondvarQueueCondition` | `ReentrantLock` の condition（`std::sync::Condvar` で実装） |
| `fraktor-actor-adaptor-std/src/condvar_queue_condition_factory.rs` | `CondvarQueueConditionFactory` | 同上 |
| `fraktor-actor-kernel/src/kernel/bounded_blocking_queue/blocking_queue.rs` | `BoundedBlockingQueue<E, B>` | `BoundedBlockingQueue` |
| `…/bounded_blocking_queue/backing_queue.rs` | `BackingQueue<E>`（trait。`VecDeque<E>` に実装） | `backing: java.util.Queue` |
| `…/bounded_blocking_queue/drain_target.rs` | `DrainTarget<E>`（trait。`Vec`・`VecDeque`・`&BoundedBlockingQueue` に実装） | `drainTo` の `Collection` |
| `…/bounded_blocking_queue/snapshot_iterator.rs` | `BoundedBlockingQueueIterator` | `iterator()` の無名クラス |

kernel は `QueueCondition` の port にだけ依存し、`Condvar` は adaptor-std に置いた。kernel の `no_std` は崩れない。1 ファイルに公開の型は 1 つで、syn-check の抑制は使っていない。

公開の操作は原典の名前を Rust の書き方に直したもの：`put`・`take`・`offer`（`Result<(), E>`。満杯なら要素を返す。原典の `false`）・`offer_timeout`・`poll`・`poll_timeout`（`None` が原典の `null`）・`remove`・`contains`・`clear`・`remaining_capacity`・`len`・`is_empty`・`peek`・`drain_to`・`drain_to_max`・`contains_all`・`remove_all`・`retain_all`・`to_vec`（`toArray`）・`iterator`。

## 3. ロックと待ち

### 3.1 ロックの中で利用者のコードを走らせない（I16）

原典は、背後のキューの呼び出しと要素の等しさ（`equals`）を、`ReentrantLock` を持ったまま行う。fraktor の kernel では、`LockCell::with` の閉包の中で利用者のコードを走らせない（`docs/design/issue-234-multithread-executor.md` の I16。例外なし）。背後のキュー `B` と要素の `PartialEq` は利用者のコードなので、`with` の中では呼べない。

そこで、背後のキューを「貸し出す」形にした。`LockCell<Option<B>>` の中身を取り出した呼び手だけが、ロックの外で背後のキューを操作し、終わったら戻す（`Holding` の `Drop`。panic で巻き戻るときも戻す）。取り出せなかった呼び手は、戻るまで待つ。この貸し出しがキューのロックに当たる。`with` の中で行うのは値の出し入れだけで、I16 を例外なしで守る。アクターのセルを取り出してから `receive` を回す形（I16 の文書）と同じ考え方である。

- 原典と同じく、背後のキュー・要素の等しさ・2 つの condition は、キューを借りている呼び手だけが、原典がロックの下で呼ぶのと同じ順で呼ぶ。Spec が記録する呼び出しの順（`getSize`・`offer`・`poll`・`signal`・`await`）は原典と同じになる。
- 原典のロックは再入できるが、この貸し出しは再入できない。キューを借りている呼び手が、背後のキュー・要素の等しさ・排出先の中から同じキューを呼ぶと、実行の host が呼び手を見分けられるときは `OwnerRecord` で見分けて panic する（`LockCell` の再入の panic と同じ扱い）。見分けられない host では戻らない（`LockCell` と同じ）。
- 待っている呼び手は空回りで待つ（`hint::spin_loop`）。借りている呼び手は condition で眠る前に必ず返すので、空回りが続くのは背後のキューの 1 回の操作のあいだだけである。`SpinLockFactory` の `LockCell` と同じ性質である。

### 3.2 `Condition.await` を 2 つに分けた理由

Java の `await` は、ロックを離すことと待ち始めることを 1 手で行う。kernel のロックは閉じた区間を渡す形なので、区間の途中でロックを離せない。そこで `QueueCondition` は待ちを 2 つに分ける。

1. キューを借りたまま `enroll` で待ち手に加わり、名札（`ConditionTicket`）を受け取る。
2. キューを返してから、名札で `await_signal`（`await`）か `await_signal_for`（`awaitNanos`。残り時間を返す）で待つ。

`signal` と `signal_all` も、キューを借りたまま呼ぶ（原典がロックの下で呼ぶのと同じ）。1 と 2 のあいだに来た通知は、加わっている名札に届き、2 はすぐに戻る。通知は失われない。`CondvarQueueCondition` の単体試験 `a_signal_between_enroll_and_await_is_not_lost` がこれを確かめる。通知は、先に加わった待ち手から届く（Java の `ReentrantLock` の condition と同じ）。期限の切れた待ち手は待ち手から抜け、後の通知は次の待ち手に届く。

時計は condition が持つ。`await_signal_for` は原典の `awaitNanos` と同じく残り時間を返すので、kernel は時計を読まない。Spec の `manualTimeControl`・`advanceTime` は、試験の condition が自分の時計で答える形で写せた。

## 4. 例外の写し方

共通の決まり（回復できない例外は panic）に従い、原典が `IllegalArgumentException`・`NullPointerException`・`IllegalStateException`・`require` の失敗を投げる所では panic する。試験は `#[should_panic(expected = …)]` で見る。

| 原典 | Rust |
|---|---|
| `new(_, null)`（L32） | `backing` が `None` で panic「Backing Queue may not be null」 |
| `require(maxCapacity > 0)`・`require(b.size() == 0)`・`require(b.remainingCapacity >= maxCapacity)`（L34-39。背後が `BlockingQueue` かどうかで順が違うのも写した） | panic（`requirement failed: …`）。`BackingQueue::remaining_capacity` が `Some` なら `BlockingQueue` の側の順 |
| `drainTo(null)`・`drainTo(this)`・`drainTo(backing)`（L192-194） | panic。自分と背後のキューは、記憶域のアドレス（`storage_address`）で見分ける（原典の `eq`） |
| 反復子の `remove()` を `next()` の前に、または続けて 2 回（L262） | panic「IllegalStateException: …」 |
| `put(null)`・`offer(null)` | 型で起こらない。要素は値で受け、`E = Option<T>` なら `None` も要素として入る（§1） |

原典の `offer` の `false` は、満杯で投入しなかったことを伝える回復できる結果なので、`Err(element)` に写した（要素を呼び手に返す）。

## 5. 試験

### 5.1 Spec の 62 件

`crates/fraktor-actor/tests/bounded_queue_spec.rs` の `mod bounded_blocking_queue` に、原典の `QueueSetupHelper` を写した。

- `TestBackingQueue`：原典の `TestBackingQueue`。`poll`・`offer`・`size` を記録する。ハンドルは記憶域を共有するので、試験は原典の `backingQueue.offer` のように直接入れられる。`is_empty` は `BackingQueue` の既定のとおり `size` を呼ぶ（Java の `LinkedList.isEmpty` と同じ）ので、`take` の `getSize` も記録される。
- `TestCondition`：原典の `TestCondition`。`signal` と待ち（`enroll` の時点）を記録し、`signalAll` は記録しない。`manual_time_control` と `advance_time` も原典どおり。
- `Pending`：原典の `Future`（スレッドを 1 本ずつ起こす `DefaultExecutionContext`）と `mustBlockFor`。

区分 B・C の 41 件と、既移植の 21 件の両方を、原典の本文どおりに書いた（要素・容量・期待値・記録の順の確かめを含む）。

### 5.2 Quint と MBT

`crates/fraktor-actor/specs/bounded_blocking_queue.qnt` は、待ち手と 2 つの condition の状態を写す。状態は「どの呼び手も、戻ったか condition で待っている」所で取り、通知で起きた呼び手が確かめ直す手を `wakePutter`・`wakeTaker` として分けた。

- invariant：`bounded`（容量を超えない）、`noLostWakeup`（落ち着いた所で、待っている putter は満杯を、taker は空を見ている）、`oneWokenAtATime`。
- 負の対照：`bugSignalDroppedTest`（`take` が notFull を通知しない）、`bugPollNoSignalTest`、`bugPutNoSignalTest`、`bugNoRecheckTest`（起きた putter が大きさを確かめ直さない）。
- 再生：`crates/fraktor-actor/tests/bounded_blocking_queue_mbt_test.rs` が、正の run 10 本を本物のキューとスレッドで再生し、変異 4 つの run を状態の食い違いとして退ける。登録は `mbt-replays/bounded-blocking-queue*.json`、`quint-verify/bounded_blocking_queue.json`、`ledger/mbt-targets/test-1385.json`。

`clear` は待っている putter が 1 つ以下のときだけ取る。2 つを同時に起こすと、どちらが先にキューを借りるかはスケジューラが決め、再生の順が決まらないからである。

## 6. 最初の版からの変更

| 最初の版 | 変えたこと | 理由 |
|---|---|---|
| 失敗を `Result<_, BoundedBlockingQueueError>` で返す | panic にした | 共通の決まり（回復できない例外は panic） |
| `QueueCondition::wait_unbounded(&mut spin::MutexGuard)` | `enroll` と `await_signal`・`await_signal_for` に分けた | port は依存を持たず、kernel のロックは閉じた区間で、ガードを渡せない（§3.2） |
| 背後のキューと要素の等しさをロックの中で呼ぶ | 貸し出しの形にした | I16（§3.1） |
| `drain_to_queue_self()` という専用の口 | `&BoundedBlockingQueue` を `DrainTarget` にし、自分を排出先として渡せる形にした | 原典の `drainTo(queue)` をそのまま書けるように |
| ケースの本文（時間の比べ、記録の順の確かめの欠け、要素・容量の違い） | 原典の本文から書き直した | 原典に合わせる |
| 優先度つきメールボックスの `enqueue` を `offer_timeout` で待たせる | PR 2 で、`enqueue_classified` は待たずに入れ、待ちは `wait_for_room` で行う | メールボックスは門の中で待ってはならない（`MessageQueue::wait_for_room` の文書） |
