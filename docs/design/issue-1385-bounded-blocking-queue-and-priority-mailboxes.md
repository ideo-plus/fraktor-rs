# 設計メモ：#1385 `BoundedBlockingQueue`・`BoundedPriorityMailbox`・`BoundedStablePriorityMailbox`（`BoundedBlockingQueueSpec` 残り 41 件）

- **対象 Issue**: [#1385](https://github.com/ideo-plus/fraktor-rs/issues/1385)（解けるケース数：**41 件**、`BoundedBlockingQueueSpec` 21/62 → 62/62 `green`）
- **原典（Pekko `v2.0.0`）**:
  - `pekko/actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala`（全 299 行）
  - `pekko/actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:780-846`（`BoundedPriorityMailbox`・`BoundedStablePriorityMailbox`）
  - `pekko/actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala`（残 41 件：区分 B 8 件＋区分 C 33 件）
- **参照した既存文書**:
  - `docs/design/issue-189-bounded-queue-test-cases.md`（既移植 21 件と残 41 件の分類表）
  - `docs/decisions/pekko-semantics-first.md`・`docs/decisions/scala-java-to-rust-correspondence.md`

---

## 1. `#1385` の 3 つの設計論点に対する決定（区分 B 8 件を除外せず全件移す）

`#1385` が挙げた 3 つの論点すべてについて、**原典どおりに写せるものは除外・`not_built` にせず写す**（`pekko-semantics-first.md:14`）方針で設計する：

| 論点 | 採用設計 | 救済する区分 B ケース |
|---|---|---|
| **1. 背後のキューの注入** | `BackingQueue<E>` trait を定義し、`BoundedBlockingQueue::new(max_capacity: usize, backing: Option<B>)` で外から受け取る。`drain_to(target: Option<&mut C>)` も外部コレクションを受け取り、ポインタ同一性（`core::ptr::eq`）で自身・背後キューへの排出を拒否する | `Constructor` L50・L56・L74、`drainTo` L537・L544・L551（計 6 件） |
| **2. `Iterator::remove`** | `BoundedBlockingQueue::iterator(&self)` はスナップショット配列を持つ `BoundedBlockingQueueIterator<'a, E, B>` を返し、`next(&mut self)` と `remove(&mut self) -> Result<(), IllegalStateException>` を持つ（`last: Option<usize>` が `None` なら拒否、成功後に `None` へ戻し二重削除を拒否して `not_full.signal()`） | `iterator` L652・L663（計 2 件） |
| **3. `null` の `Option::None` 置換** | `new(cap, None)` は `Err(BoundedBlockingQueueError::NullBackingQueue)`、`drain_to(None)` は `Err(BoundedBlockingQueueError::NullTarget)` で拒否する。要素の `put` / `offer` / `remove` / `contains` は既存の値渡し＋取り出し `Option<E>`（`issue-189-bounded-queue-test-cases.md:42`）を維持する | `Constructor` L50、`drainTo` L537 |

これにより、区分 B（8 件）と区分 C（33 件）の **41 件すべてを除外なしで移植**し、`BoundedBlockingQueueSpec` を 62/62 `green` にできる。

---

## 2. モジュール構成と型設計（1 ファイル 1 型・`syn-check` 準拠）

### 2.1 `BoundedBlockingQueue`（`crates/fraktor-actor-kernel/src/kernel/util/` または `crates/fraktor-actor/src/util/`）

`fraktor-actor-kernel` は `#![no_std]` のため、待機条件（`notEmpty`・`notFull`）を Port trait `QueueCondition` として切り出すことで、`kernel` の `no_std` 互換と `std`（`Condvar`）およびテスト用モック条件（`signal` 回数観測・spurious wakeup 注入・`manualTimeControl`）を同時に満たす。

1. `backing_queue.rs` — `pub trait BackingQueue<E>`:
   - `fn offer(&mut self, element: E) -> bool;`
   - `fn poll(&mut self) -> Option<E>;`
   - `fn peek(&self) -> Option<&E>;`
   - `fn len(&self) -> usize;`
   - `fn is_empty(&self) -> bool { self.len() == 0 }`
   - `fn clear(&mut self);`
   - `fn remove(&mut self, target: &E) -> bool where E: PartialEq;`
   - `fn contains(&self, target: &E) -> bool where E: PartialEq;`
   - `fn contains_all(&self, items: &[E]) -> bool where E: PartialEq;`
   - `fn remove_all(&mut self, items: &[E]) -> bool where E: PartialEq;`
   - `fn retain_all(&mut self, items: &[E]) -> bool where E: PartialEq;`
   - `fn snapshot(&self) -> Vec<E> where E: Clone;`
   - `fn remaining_capacity(&self) -> Option<usize> { None }`（有界な背後キューのみ `Some(rem)` を返し、`BoundedBlockingQueue.scala:36` の `b.remainingCapacity >= maxCapacity` 検査に使う）
   - `fn identity_ptr(&self) -> *const () { (self as *const Self).cast() }`（`drain_to` の `c eq backing` 検査 `BoundedBlockingQueue.scala:194` 用）
   - 標準実装：`VecDeque<E>` に `BackingQueue<E>` を実装し、優先度キュー `PriorityBackingQueue<E>`・`StablePriorityBackingQueue<E>` も実装する。
2. `queue_condition.rs` — `pub trait QueueCondition: Send + Sync`:
   - 原典 `BoundedBlockingQueue.scala:42-48`（`createNotEmptyCondition` / `createNotFullCondition`）に対応。
   - `fn signal(&self);`
   - `fn signal_all(&self);`
   - `fn wait_unbounded(&self, lock: &mut spin::MutexGuard<'_, ...>)` または `Condvar` ベース（`std` では `std::sync::Mutex` + `std::sync::Condvar` の `StdCondition`、テストでは `signal` / `signal_all` / `await` / `await_nanos` を記録・制御できる `TestCondition` を注入可能にする）。
   - **ロック保持中のコールバック禁止（`AGENTS.md` `lock-callback`）**: `Condition::signal` / `signal_all` は通知フラグだけを立てて実 wakeup はロック外で行うか、`std::sync::Condvar::notify_one`（OS プリミティブ）に限定し、利用者クロージャをロック内で呼ばない。
3. `bounded_blocking_queue_error.rs` — `pub enum BoundedBlockingQueueError`:
   - `NullBackingQueue`（L32: `"Backing Queue may not be null"`）
   - `NonPositiveCapacity`（L34, L39: `maxCapacity > 0`）
   - `NonEmptyBackingQueue`（L35, L38: `b.size() == 0`）
   - `InsufficientBackingCapacity`（L36: `b.remainingCapacity >= maxCapacity`）
   - `NullTarget`（L192: `drainTo(null)`）
   - `DrainToSelf`（L193: `c eq this`）
   - `DrainToBacking`（L194: `c eq backing`）
   - `IllegalIteratorState`（L262: `next()` 前の `remove()` または連続 `remove()`）
4. `bounded_blocking_queue.rs` — `pub struct BoundedBlockingQueue<E, B>`:
   - `new(max_capacity: usize, backing: Option<B>) -> Result<Self, BoundedBlockingQueueError>`
   - `with_conditions(max_capacity: usize, backing: Option<B>, not_empty: ..., not_full: ...) -> Result<Self, BoundedBlockingQueueError>`（テスト用フック注入口）
   - `put(&self, e: E)`（L50-66: 満杯なら `not_full.await()` をループ、投入成功で `not_empty.signal()`）
   - `take(&self) -> E`（L68-84: 空なら `not_empty.await()` をループ、取り出し成功で `not_full.signal()`）
   - `offer(&self, e: E) -> bool`（L86-97: 満杯なら `false`、成功で `not_empty.signal()`）
   - `offer_timeout(&self, e: E, timeout: Duration) -> bool`（L99-113: 空きがあれば即時投入＋`not_empty.signal()`、なければ `remaining > 0` の間 `not_full.await_nanos`）
   - `poll(&self) -> Option<E>`（L132-142: 常に `backing.poll()` を呼び、要素が取れたら `not_full.signal()`）
   - `poll_timeout(&self, timeout: Duration) -> Option<E>`（L115-130: まず `backing.poll()` を呼び、`None` かつ `remaining > 0` なら `not_empty.await_nanos` でループ、取れたら `not_full.signal()`）
   - `remove(&self, target: &E) -> bool`（L144-153: `backing.remove(target)` 成功で `not_full.signal()`）
   - `contains(&self, target: &E) -> bool`（L155-160）
   - `clear(&self)`（L162-168: `backing.clear()`＋`not_full.signal_all()`）
   - `remaining_capacity(&self) -> usize`（L170-175: `max_capacity - backing.len()`）
   - `len(&self) -> usize` / `is_empty(&self) -> bool`（L177-181, L288-292）
   - `peek(&self) -> Option<E>`（L183-187、`E: Clone`）
   - `drain_to(&self, target: Option<&mut Vec<E>>) -> Result<usize, BoundedBlockingQueueError>`・`drain_to_max(&self, target: Option<&mut Vec<E>>, max_elements: usize)`（L189-212: `n > 0` で `not_full.signal_all()`。汎用コレクション `DrainTarget<E>` にして自身／背後キューの `identity_ptr()` 検査を行う）
   - `contains_all(&self, items: &[E]) -> bool`（L214-218）
   - `remove_all(&self, items: &[E]) -> bool`（L220-230: 変化があれば `len < max_capacity` で `not_full.signal()`、`len > 0` で `not_empty.signal()`）
   - `retain_all(&self, items: &[E]) -> bool`（L232-242: 同上）
   - `iterator(&self) -> BoundedBlockingQueueIterator<'_, E, B>`（L244-280: ロック下でスナップショットを作り、`remove()` 時は再ロックして同一要素を削除＋`not_full.signal()`）

### 2.2 `BoundedPriorityMailbox` と `BoundedStablePriorityMailbox`（`Mailbox.scala:780-846`）

- `BoundedPriorityMailbox`（`crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_priority_mailbox.rs`）:
  - 比較器 `Arc<dyn Fn(&Envelope, &Envelope) -> Ordering + Send + Sync>`、`capacity: usize`、`push_time_out: Duration`。
  - 内部キューは `BoundedBlockingQueue<Envelope, PriorityBackingQueue<Envelope>>`。
  - `MessageQueue` を実装し、`enqueue` は `offer_timeout(envelope, self.push_time_out)`、`dequeue` は `poll()`、`number_of_messages` は `len()`、`has_messages` は `!is_empty()`、`clean_up` は `drain_to` で dead letters へ流す。
- `BoundedStablePriorityMailbox`（`crates/fraktor-actor-kernel/src/kernel/dispatch/bounded_stable_priority_mailbox.rs`）:
  - 同優先度要素の FIFO 順序を保つ `StablePriorityBackingQueue<Envelope>`（単調増加する `u64` シーケンス番号でタイブレーク）を背後に持つ `BoundedBlockingQueue`。

---

## 3. 移植ケース本文（残 41 ケース、すべて `#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]` 付き）

対象ファイル: `crates/fraktor-actor/tests/bounded_queue_spec.rs`

```rust
// --- #1385: BoundedBlockingQueueSpec 残 41 ケース（Pekko v2.0.0） ---

// Constructor: L50 (区分 B)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn constructor_rejects_null_backing_queue() {
  let err = BoundedBlockingQueue::<String, VecDeque<String>>::new(1, None)
    .expect_err("null (None) backing queue must be rejected (BoundedBlockingQueue.scala:32)");
  assert_eq!(err, BoundedBlockingQueueError::NullBackingQueue);
}

// Constructor: L56 (区分 B)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn constructor_rejects_non_empty_backing_queue() {
  let mut backing = VecDeque::new();
  backing.push_back(String::from("Hello"));
  let err = BoundedBlockingQueue::new(2, Some(backing))
    .expect_err("non-empty backing queue must be rejected (BoundedBlockingQueue.scala:35,38)");
  assert_eq!(err, BoundedBlockingQueueError::NonEmptyBackingQueue);
}

// Constructor: L68 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn constructor_rejects_zero_capacity() {
  let err = BoundedBlockingQueue::<String, VecDeque<String>>::new(0, Some(VecDeque::new()))
    .expect_err("capacity 0 must be rejected (BoundedBlockingQueue.scala:34,39)");
  assert_eq!(err, BoundedBlockingQueueError::NonPositiveCapacity);
}

// Constructor: L74 (区分 B)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn constructor_rejects_backing_queue_smaller_than_capacity() {
  let small_backing = BoundedBackingQueue::<String>::new(1);
  let err = BoundedBlockingQueue::new(2, Some(small_backing))
    .expect_err("backing remainingCapacity < maxCapacity must be rejected (BoundedBlockingQueue.scala:36)");
  assert_eq!(err, BoundedBlockingQueueError::InsufficientBackingCapacity);
}

// remainingCapacity: L83 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn remaining_capacity_reflects_backing_queue_size() {
  let queue = BoundedBlockingQueue::new(3, Some(VecDeque::new())).unwrap();
  assert_eq!(queue.remaining_capacity(), 3);
  assert!(queue.offer(String::from("Hello")));
  assert_eq!(queue.remaining_capacity(), 2);
  assert_eq!(queue.poll().as_deref(), Some("Hello"));
  assert_eq!(queue.remaining_capacity(), 3);
}

// put: L107 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn put_signals_not_empty_after_inserting() {
  let (queue, not_empty, _not_full) = queue_with_recording_conditions::<String>(2);
  queue.put(String::from("Hello"));
  assert_eq!(not_empty.signal_count(), 1);
}

// take: L185 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn take_blocks_on_not_empty_when_empty() {
  let queue = Arc::new(BoundedBlockingQueue::<String, _>::new(1, Some(VecDeque::new())).unwrap());
  let q = Arc::clone(&queue);
  let (done_tx, done_rx) = std::sync::mpsc::channel();
  let handle = std::thread::spawn(move || {
    let v = q.take();
    done_tx.send(v).unwrap();
  });
  assert!(done_rx.recv_timeout(Duration::from_millis(80)).is_err(), "take must stay blocked while empty");
  queue.put(String::from("unblock"));
  assert_eq!(done_rx.recv_timeout(Duration::from_secs(2)).unwrap(), "unblock");
  handle.join().unwrap();
}

// take: L201 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn take_resumes_and_returns_element_when_put_inserts() {
  let queue = Arc::new(BoundedBlockingQueue::<String, _>::new(1, Some(VecDeque::new())).unwrap());
  let q = Arc::clone(&queue);
  let handle = std::thread::spawn(move || q.take());
  std::thread::sleep(Duration::from_millis(40));
  queue.put(String::from("Hello"));
  assert_eq!(handle.join().unwrap(), "Hello");
}

// take: L220 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn take_rechecks_empty_after_spurious_not_empty_wakeup() {
  let (queue, not_empty, _not_full) = queue_with_recording_conditions::<String>(1);
  let queue = Arc::new(queue);
  let q = Arc::clone(&queue);
  let (done_tx, done_rx) = std::sync::mpsc::channel();
  let handle = std::thread::spawn(move || {
    done_tx.send(q.take()).unwrap();
  });
  std::thread::sleep(Duration::from_millis(30));
  not_empty.signal(); // spurious wakeup while still empty
  assert!(done_rx.recv_timeout(Duration::from_millis(60)).is_err(), "take must re-wait when still empty");
  queue.put(String::from("Hello"));
  assert_eq!(done_rx.recv_timeout(Duration::from_secs(2)).unwrap(), "Hello");
  handle.join().unwrap();
}

// offer: L268 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn offer_signals_not_empty_on_success() {
  let (queue, not_empty, _not_full) = queue_with_recording_conditions::<String>(2);
  assert!(queue.offer(String::from("Hello")));
  assert_eq!(not_empty.signal_count(), 1);
}

// offer with timeout: L282 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn offer_with_timeout_signals_not_empty_when_not_full() {
  let (queue, not_empty, _not_full) = queue_with_recording_conditions::<String>(2);
  assert!(queue.offer_timeout(String::from("Hello"), Duration::from_secs(1)));
  assert_eq!(not_empty.signal_count(), 1);
}

// poll: L374 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn poll_calls_backing_poll_even_when_empty() {
  let spy = SpyBackingQueue::<String>::new();
  let poll_calls = spy.poll_calls_counter();
  let queue = BoundedBlockingQueue::new(1, Some(spy)).unwrap();
  assert_eq!(queue.poll(), None);
  assert_eq!(poll_calls.load(Ordering::SeqCst), 1);
}

// poll: L387 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn poll_signals_not_full_when_removing_an_element() {
  let (queue, not_empty, not_full) = queue_with_recording_conditions::<String>(2);
  queue.put(String::from("Hello"));
  assert_eq!(not_empty.signal_count(), 1);
  assert_eq!(queue.poll().as_deref(), Some("Hello"));
  assert_eq!(not_full.signal_count(), 1);
}

// poll with timeout: L396 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn poll_with_timeout_returns_immediately_when_not_empty() {
  let queue = BoundedBlockingQueue::new(2, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  assert_eq!(queue.poll_timeout(Duration::from_secs(1)).as_deref(), Some("Hello"));
}

// poll with timeout: L403 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn poll_with_timeout_signals_not_full_when_removing_an_element() {
  let (queue, _not_empty, not_full) = queue_with_recording_conditions::<String>(2);
  queue.put(String::from("Hello"));
  assert_eq!(queue.poll_timeout(Duration::from_secs(1)).as_deref(), Some("Hello"));
  assert_eq!(not_full.signal_count(), 1);
}

// poll with timeout: L411 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn poll_with_timeout_waits_at_least_the_timeout_when_empty() {
  let queue = BoundedBlockingQueue::<String, _>::new(1, Some(VecDeque::new())).unwrap();
  let start = Instant::now();
  assert_eq!(queue.poll_timeout(Duration::from_millis(80)), None);
  assert!(start.elapsed() >= Duration::from_millis(70));
}

// poll with timeout: L431 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn poll_with_timeout_calls_backing_poll_before_waiting() {
  let spy = SpyBackingQueue::<String>::new();
  let poll_calls = spy.poll_calls_counter();
  let queue = BoundedBlockingQueue::new(1, Some(spy)).unwrap();
  assert_eq!(queue.poll_timeout(Duration::from_millis(10)), None);
  assert!(poll_calls.load(Ordering::SeqCst) >= 1);
}

// poll with timeout: L438 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn poll_with_timeout_returns_none_after_timeout_expires() {
  let queue = BoundedBlockingQueue::<String, _>::new(1, Some(VecDeque::new())).unwrap();
  assert_eq!(queue.poll_timeout(Duration::from_millis(30)), None);
}

// poll with timeout: L444 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn poll_with_timeout_returns_early_when_element_inserted() {
  let queue = Arc::new(BoundedBlockingQueue::<String, _>::new(1, Some(VecDeque::new())).unwrap());
  let q = Arc::clone(&queue);
  let handle = std::thread::spawn(move || q.poll_timeout(Duration::from_secs(3)));
  std::thread::sleep(Duration::from_millis(30));
  queue.put(String::from("Hello"));
  assert_eq!(handle.join().unwrap().as_deref(), Some("Hello"));
}

// remove: L468 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn remove_returns_false_when_empty() {
  let queue = BoundedBlockingQueue::<String, _>::new(2, Some(VecDeque::new())).unwrap();
  assert!(!queue.remove(&String::from("Hello")));
}

// remove: L473 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn remove_returns_false_when_element_not_present() {
  let queue = BoundedBlockingQueue::new(2, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  assert!(!queue.remove(&String::from("World")));
}

// remove: L479 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn remove_returns_true_and_removes_present_element() {
  let queue = BoundedBlockingQueue::new(2, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  assert!(queue.remove(&String::from("Hello")));
  assert!(queue.is_empty());
}

// remove: L485 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn remove_signals_not_full_on_success() {
  let (queue, _not_empty, not_full) = queue_with_recording_conditions::<String>(2);
  queue.put(String::from("Hello"));
  assert!(queue.remove(&String::from("Hello")));
  assert_eq!(not_full.signal_count(), 1);
}

// contains: L494 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn contains_returns_false_when_empty() {
  let queue = BoundedBlockingQueue::<String, _>::new(2, Some(VecDeque::new())).unwrap();
  assert!(!queue.contains(&String::from("Hello")));
}

// contains: L499 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn contains_returns_false_when_element_absent() {
  let queue = BoundedBlockingQueue::new(2, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  assert!(!queue.contains(&String::from("World")));
}

// contains: L505 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn contains_returns_true_when_element_present() {
  let queue = BoundedBlockingQueue::new(2, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  assert!(queue.contains(&String::from("Hello")));
}

// peek: L522 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn peek_returns_head_element() {
  let queue = BoundedBlockingQueue::new(2, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  assert_eq!(queue.peek().as_deref(), Some("Hello"));
}

// peek: L528 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn peek_does_not_remove_head_element() {
  let queue = BoundedBlockingQueue::new(2, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  assert_eq!(queue.peek().as_deref(), Some("Hello"));
  assert_eq!(queue.len(), 1);
  assert_eq!(queue.poll().as_deref(), Some("Hello"));
}

// drainTo: L537 (区分 B)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn drain_to_rejects_null_target() {
  let queue = BoundedBlockingQueue::<String, _>::new(2, Some(VecDeque::new())).unwrap();
  let err = queue.drain_to(None::<&mut Vec<String>>).expect_err("None target must be rejected (L192)");
  assert_eq!(err, BoundedBlockingQueueError::NullTarget);
}

// drainTo: L544 (区分 B)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn drain_to_rejects_draining_into_self() {
  let queue = BoundedBlockingQueue::<String, _>::new(2, Some(VecDeque::new())).unwrap();
  let err = queue.drain_to_queue_self().expect_err("drainTo(this) must be rejected (L193)");
  assert_eq!(err, BoundedBlockingQueueError::DrainToSelf);
}

// drainTo: L551 (区分 B)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn drain_to_rejects_draining_into_backing_queue() {
  let backing = SharedBackingQueue::<String>::new();
  let mut alias = backing.clone();
  let queue = BoundedBlockingQueue::new(2, Some(backing)).unwrap();
  let err = queue.drain_to(Some(&mut alias)).expect_err("drainTo(backing) must be rejected (L194)");
  assert_eq!(err, BoundedBlockingQueueError::DrainToBacking);
}

// containsAll: L577 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn contains_all_returns_false_when_missing_elements() {
  let queue = BoundedBlockingQueue::new(3, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  assert!(!queue.contains_all(&[String::from("Hello"), String::from("World")]));
}

// containsAll: L584 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn contains_all_returns_true_for_exact_match() {
  let queue = BoundedBlockingQueue::new(3, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  queue.put(String::from("World"));
  assert!(queue.contains_all(&[String::from("Hello"), String::from("World")]));
}

// containsAll: L591 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn contains_all_returns_true_when_queue_has_extra_elements() {
  let queue = BoundedBlockingQueue::new(3, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  queue.put(String::from("World"));
  queue.put(String::from("Extra"));
  assert!(queue.contains_all(&[String::from("Hello"), String::from("World")]));
}

// removeAll: L601 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn remove_all_removes_matching_elements_and_restores_capacity() {
  let queue = BoundedBlockingQueue::new(3, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  queue.put(String::from("World"));
  assert!(queue.remove_all(&[String::from("Hello")]));
  assert_eq!(queue.remaining_capacity(), 2);
  assert_eq!(queue.poll().as_deref(), Some("World"));
}

// removeAll: L612 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn remove_all_returns_false_when_no_elements_match() {
  let queue = BoundedBlockingQueue::new(3, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  assert!(!queue.remove_all(&[String::from("Missing")]));
  assert_eq!(queue.len(), 1);
}

// retainAll: L623 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn retain_all_keeps_only_specified_elements_and_restores_capacity() {
  let queue = BoundedBlockingQueue::new(3, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  queue.put(String::from("World"));
  assert!(queue.retain_all(&[String::from("World")]));
  assert_eq!(queue.remaining_capacity(), 2);
  assert_eq!(queue.poll().as_deref(), Some("World"));
}

// retainAll: L635 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn retain_all_returns_false_when_all_elements_retained() {
  let queue = BoundedBlockingQueue::new(3, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  assert!(!queue.retain_all(&[String::from("Hello"), String::from("Other")]));
  assert_eq!(queue.len(), 1);
}

// iterator: L647 (区分 C)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn iterator_on_empty_queue_has_no_next() {
  let queue = BoundedBlockingQueue::<String, _>::new(2, Some(VecDeque::new())).unwrap();
  let iter = queue.iterator();
  assert!(!iter.has_next());
}

// iterator: L652 (区分 B)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn iterator_rejects_remove_before_next() {
  let queue = BoundedBlockingQueue::new(2, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  let mut iter = queue.iterator();
  assert_eq!(iter.remove(), Err(BoundedBlockingQueueError::IllegalIteratorState));
}

// iterator: L663 (区分 B)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1385"]
fn iterator_rejects_second_remove_without_next() {
  let queue = BoundedBlockingQueue::new(2, Some(VecDeque::new())).unwrap();
  queue.put(String::from("Hello"));
  let mut iter = queue.iterator();
  assert_eq!(iter.next().as_deref(), Some("Hello"));
  assert_eq!(iter.remove(), Ok(()));
  assert_eq!(iter.remove(), Err(BoundedBlockingQueueError::IllegalIteratorState));
}
```
