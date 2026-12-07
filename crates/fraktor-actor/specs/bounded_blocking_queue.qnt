// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.


// bounded_blocking_queue: the waits of Pekko v2.0.0's BoundedBlockingQueue on
// its two conditions, notFull and notEmpty:
//   - actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala
//       (:50-66 put, :68-84 take, :86-97 offer, :132-142 poll,
//        :162-168 clear)
//   - actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala
//       (:124 and :201 a waiter wakes when the queue changes, :144 and :220
//        a woken waiter checks the size again)
//
// A state is taken where no caller is between two of its steps: every caller
// either has returned or waits on a condition. A signal moves the waiter that
// enrolled first from `parked*` to `woken*`; the step `wakePutter` or
// `wakeTaker` lets it check the queue again, as `putElement()` and
// `takeElement()` do after `await()`. Only one caller is woken at a time
// (`clear` with at most one parked putter), so the order in which woken
// callers take the queue does not depend on the scheduler.
//
// Design memo: docs/design/issue-1385-bounded-blocking-queue-and-priority-mailboxes.md.
module bounded_blocking_queue {
  pure val Capacity: int = 2
  pure val MaxValues: int = 6
  pure val MaxTakers: int = 4

  type Queue = {
    queue: List[int],
    parkedPutters: List[int],
    wokenPutters: List[int],
    parkedTakers: List[int],
    wokenTakers: List[int],
    received: int -> int,
  }

  // The elements, head first.
  var queue: List[int]
  // The putters waiting on notFull, each by the value it puts, in the order
  // they enrolled.
  var parkedPutters: List[int]
  // The putters a signal woke, which have not checked the queue again.
  var wokenPutters: List[int]
  // The takers waiting on notEmpty, each by its number, in enrolment order.
  var parkedTakers: List[int]
  var wokenTakers: List[int]
  // The value each taker that returned received.
  var received: int -> int
  // What the last `poll` returned; -1 for an empty queue (null).
  var lastPolled: int
  // Whether the last `offer` was accepted.
  var lastOfferAccepted: bool
  var nextValue: int
  var nextTaker: int
  var lastAction: str
  // The elements before the last step (ghost, for the invariants of a step).
  var preQueue: List[int]

  // --- The defects the negative controls take, each named once ---

  // take does not signal notFull.
  pure def dropsNotFullSignal(bug: str): bool = bug == "signal_dropped"
  // poll does not signal notFull.
  pure def pollDropsNotFullSignal(bug: str): bool = bug == "poll_no_signal" or dropsNotFullSignal(bug)
  // put does not signal notEmpty.
  pure def dropsNotEmptySignal(bug: str): bool = bug == "put_no_signal"
  // A woken putter offers without checking the size again.
  pure def skipsRecheck(bug: str): bool = bug == "no_recheck"
  // A sender whose push time-out is up gives up although the queue has room.
  pure def givesUpAtDeadline(bug: str): bool = bug == "gives_up_at_deadline"
  // A removal whose equality panics drops the elements.
  pure def panicEmpties(bug: str): bool = bug == "panic_empties"

  val current: Queue = {
    queue: queue,
    parkedPutters: parkedPutters,
    wokenPutters: wokenPutters,
    parkedTakers: parkedTakers,
    wokenTakers: wokenTakers,
    received: received,
  }

  val quiescent: bool = wokenPutters.length() == 0 and wokenTakers.length() == 0

  // Java's `Condition.signal`: the waiter that enrolled first wakes.
  pure def signalNotFull(s: Queue): Queue =
    if (s.parkedPutters.length() == 0) s
    else { ...s, parkedPutters: s.parkedPutters.tail(), wokenPutters: s.wokenPutters.append(s.parkedPutters.head()) }

  pure def signalNotEmpty(s: Queue): Queue =
    if (s.parkedTakers.length() == 0) s
    else { ...s, parkedTakers: s.parkedTakers.tail(), wokenTakers: s.wokenTakers.append(s.parkedTakers.head()) }

  // Java's `Condition.signalAll`.
  pure def signalAllNotFull(s: Queue): Queue =
    { ...s, parkedPutters: List(), wokenPutters: s.wokenPutters.concat(s.parkedPutters) }

  // An element goes in and notEmpty is signalled (put, offer, a woken put).
  pure def insert(s: Queue, value: int, bug: str): Queue = {
    val inserted = { ...s, queue: s.queue.append(value) }
    if (dropsNotEmptySignal(bug)) inserted else signalNotEmpty(inserted)
  }

  // The head goes to `taker` and notFull is signalled (take, a woken take).
  pure def takeHead(s: Queue, taker: int, bug: str): Queue = {
    val taken = { ...s, queue: s.queue.tail(), received: s.received.put(taker, s.queue.head()) }
    if (dropsNotFullSignal(bug)) taken else signalNotFull(taken)
  }

  action become(s: Queue, name: str, polled: int, accepted: bool, values: int, takers: int): bool = all {
    queue' = s.queue,
    parkedPutters' = s.parkedPutters,
    wokenPutters' = s.wokenPutters,
    parkedTakers' = s.parkedTakers,
    wokenTakers' = s.wokenTakers,
    received' = s.received,
    lastPolled' = polled,
    lastOfferAccepted' = accepted,
    nextValue' = values,
    nextTaker' = takers,
    lastAction' = name,
    preQueue' = queue,
  }

  action init: bool = all {
    queue' = List(),
    parkedPutters' = List(),
    wokenPutters' = List(),
    parkedTakers' = List(),
    wokenTakers' = List(),
    received' = Map(),
    lastPolled' = -1,
    lastOfferAccepted' = false,
    nextValue' = 0,
    nextTaker' = 0,
    lastAction' = "init",
    preQueue' = List(),
  }

  // put(e) (:50-66): inserts when the size is below the capacity, else
  // waits on notFull.
  action putWith(bug: str): bool = all {
    quiescent,
    nextValue < MaxValues,
    val after =
      if (queue.length() < Capacity) insert(current, nextValue, bug)
      else { ...current, parkedPutters: parkedPutters.append(nextValue) }
    become(after, "put", lastPolled, lastOfferAccepted, nextValue + 1, nextTaker),
  }

  // take() (:68-84): takes the head when the queue is not empty, else waits
  // on notEmpty.
  action takeWith(bug: str): bool = all {
    quiescent,
    nextTaker < MaxTakers,
    val after =
      if (queue.length() > 0) takeHead(current, nextTaker, bug)
      else { ...current, parkedTakers: parkedTakers.append(nextTaker) }
    become(after, "take", lastPolled, lastOfferAccepted, nextValue, nextTaker + 1),
  }

  // offer(e) (:86-97): inserts when there is room, else refuses at once.
  action offer: bool = all {
    quiescent,
    nextValue < MaxValues,
    val accepted = queue.length() < Capacity
    val after = if (accepted) insert(current, nextValue, "none") else current
    become(after, "offer", lastPolled, accepted, nextValue + 1, nextTaker),
  }

  // poll() (:132-142): takes the head, or answers null at once.
  action pollWith(bug: str): bool = all {
    quiescent,
    if (queue.length() > 0) {
      val taken = { ...current, queue: queue.tail() }
      val after = if (pollDropsNotFullSignal(bug)) taken else signalNotFull(taken)
      become(after, "poll", queue.head(), lastOfferAccepted, nextValue, nextTaker)
    } else become(current, "poll", -1, lastOfferAccepted, nextValue, nextTaker),
  }

  // clear() (:162-168): empties the queue and signals every putter. Taken
  // only with at most one parked putter, so that one caller is woken.
  action clear: bool = all {
    quiescent,
    parkedPutters.length() <= 1,
    become(signalAllNotFull({ ...current, queue: List() }), "clear", lastPolled, lastOfferAccepted, nextValue, nextTaker),
  }

  // A signal from outside the queue, as the Spec's `notFull.signal()` and
  // `notEmpty.signal()` (:144, :220, :341).
  action signalNotFullFromOutside: bool = all {
    quiescent,
    become(signalNotFull(current), "signalNotFullFromOutside", lastPolled, lastOfferAccepted, nextValue, nextTaker),
  }

  action signalNotEmptyFromOutside: bool = all {
    quiescent,
    become(signalNotEmpty(current), "signalNotEmptyFromOutside", lastPolled, lastOfferAccepted, nextValue, nextTaker),
  }

  // The woken putter checks the size again (`putElement()` after
  // `notFull.await()`): it inserts when there is room and waits again,
  // enrolling anew, when there is none.
  action wakePutterWith(bug: str): bool = all {
    wokenPutters.length() > 0,
    val value = wokenPutters.head()
    val rest = { ...current, wokenPutters: wokenPutters.tail() }
    val after =
      if (queue.length() < Capacity or skipsRecheck(bug)) insert(rest, value, bug)
      else { ...rest, parkedPutters: parkedPutters.append(value) }
    become(after, "wakePutter", lastPolled, lastOfferAccepted, nextValue, nextTaker),
  }

  // The woken taker checks the queue again (`takeElement()` after
  // `notEmpty.await()`).
  action wakeTakerWith(bug: str): bool = all {
    wokenTakers.length() > 0,
    val taker = wokenTakers.head()
    val rest = { ...current, wokenTakers: wokenTakers.tail() }
    val after =
      if (queue.length() > 0) takeHead(rest, taker, bug)
      else { ...rest, parkedTakers: parkedTakers.append(taker) }
    become(after, "wakeTaker", lastPolled, lastOfferAccepted, nextValue, nextTaker),
  }

  action putElement: bool = putWith("none")
  action takeElement: bool = takeWith("none")
  action pollElement: bool = pollWith("none")
  action wakePutter: bool = wakePutterWith("none")
  action wakeTaker: bool = wakeTakerWith("none")

  // A sender of a mailbox whose offer was refused and whose push time-out is
  // up offers once more (`offer(e, timeout, unit)` at :99-113 checks the
  // size before the time left): it takes room it finds, and gives up only on
  // a full queue.
  action lateRetryWith(bug: str): bool = all {
    quiescent,
    nextValue < MaxValues,
    val accepted = queue.length() < Capacity and not(givesUpAtDeadline(bug))
    val after = if (accepted) insert(current, nextValue, "none") else current
    become(after, "lateRetry", lastPolled, accepted, nextValue + 1, nextTaker),
  }

  // `remove(e)` (:144-153) whose element equality panics: the call unwinds,
  // and the queue keeps every element.
  action panickingRemoveWith(bug: str): bool = all {
    quiescent,
    queue.length() > 0,
    val after = if (panicEmpties(bug)) { ...current, queue: List() } else current
    become(after, "panickingRemove", lastPolled, lastOfferAccepted, nextValue, nextTaker),
  }

  action lateRetry: bool = lateRetryWith("none")
  action panickingRemove: bool = panickingRemoveWith("none")

  action step: bool = any {
    putElement,
    takeElement,
    offer,
    pollElement,
    clear,
    signalNotFullFromOutside,
    signalNotEmptyFromOutside,
    wakePutter,
    wakeTaker,
    lateRetry,
    panickingRemove,
  }

  // --- Invariants ---

  val bounded: bool = queue.length() <= Capacity

  // No waiter sleeps through a change it waits for: once every caller has
  // returned or waits, a parked putter sees a full queue and a parked taker
  // an empty one.
  val noLostWakeup: bool =
    quiescent implies (
      (parkedPutters.length() > 0 implies queue.length() == Capacity)
        and (parkedTakers.length() > 0 implies queue.length() == 0)
    )

  // A woken waiter is the only one running: at most one is woken at a time.
  val oneWokenAtATime: bool = wokenPutters.length() + wokenTakers.length() <= 1

  // A late retry takes room exactly when the queue had room before it.
  val lateRetryTakesRoom: bool =
    lastAction == "lateRetry" implies (lastOfferAccepted == (preQueue.length() < Capacity))

  // A removal whose equality panics leaves the elements as they were.
  val panickingRemoveKeepsElements: bool =
    lastAction == "panickingRemove" implies queue == preQueue

  val invariant: bool =
    bounded and noLostWakeup and oneWokenAtATime and lateRetryTakesRoom and panickingRemoveKeepsElements

  // --- Runs ---

  run putThenTakeTest =
    init
      .then(putElement)
      .then(putElement)
      .then(takeElement)
      .then(takeElement)
      .expect(queue == List() and received == Map(0 -> 0, 1 -> 1) and invariant)

  // Spec :124 (put blocks until the backing queue has space).
  run putBlocksUntilTakeTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .expect(parkedPutters == List(2) and invariant)
      .then(takeElement)
      .then(wakePutter)
      .expect(queue == List(1, 2) and parkedPutters == List() and invariant)

  // Spec :201 (take blocks until the backing queue is non-empty).
  run takeBlocksUntilPutTest =
    init
      .then(takeElement)
      .expect(parkedTakers == List(0) and invariant)
      .then(putElement)
      .then(wakeTaker)
      .expect(received == Map(0 -> 0) and queue == List() and invariant)

  // Spec :254 (offer does not block if the queue is full).
  run offerRefusesWhenFullTest =
    init
      .then(offer)
      .then(offer)
      .then(offer)
      .expect(not(lastOfferAccepted) and queue == List(0, 1) and invariant)
      .then(pollElement)
      .expect(lastPolled == 0 and invariant)
      .then(pollElement)
      .then(pollElement)
      .expect(lastPolled == -1 and invariant)

  run pollWakesPutterTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(pollElement)
      .then(wakePutter)
      .expect(lastPolled == 0 and queue == List(1, 2) and invariant)

  // Spec :144 (put checks the backing queue size before offering).
  run wokenPutterChecksAgainTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(signalNotFullFromOutside)
      .then(wakePutter)
      .expect(parkedPutters == List(2) and queue == List(0, 1) and invariant)

  // Spec :220 (take checks the backing queue size before polling).
  run wokenTakerChecksAgainTest =
    init
      .then(takeElement)
      .then(signalNotEmptyFromOutside)
      .then(wakeTaker)
      .expect(parkedTakers == List(0) and invariant)
      .then(putElement)
      .then(wakeTaker)
      .expect(received == Map(0 -> 0) and invariant)

  run clearWakesPutterTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(clear)
      .then(wakePutter)
      .expect(queue == List(2) and parkedPutters == List() and invariant)

  // The putter that enrolled first is woken first.
  run puttersWakeInEnrolmentOrderTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .expect(parkedPutters == List(2, 3) and invariant)
      .then(takeElement)
      .then(wakePutter)
      .then(takeElement)
      .then(wakePutter)
      .expect(queue == List(2, 3) and received == Map(0 -> 0, 1 -> 1) and invariant)

  run takersWakeInEnrolmentOrderTest =
    init
      .then(takeElement)
      .then(takeElement)
      .then(putElement)
      .then(wakeTaker)
      .then(putElement)
      .then(wakeTaker)
      .expect(received == Map(0 -> 0, 1 -> 1) and parkedTakers == List() and invariant)

  // A sender whose time is up still takes the room a take made.
  run lateRetryTakesRoomTest =
    init
      .then(putElement)
      .then(putElement)
      .then(takeElement)
      .then(lateRetry)
      .expect(lastOfferAccepted and queue == List(1, 2) and invariant)

  run lateRetryGivesUpWhenFullTest =
    init
      .then(putElement)
      .then(putElement)
      .then(lateRetry)
      .expect(not(lastOfferAccepted) and queue == List(0, 1) and invariant)

  run panickingRemoveKeepsElementsTest =
    init
      .then(putElement)
      .then(putElement)
      .then(panickingRemove)
      .expect(queue == List(0, 1) and invariant)
      .then(takeElement)
      .expect(received == Map(0 -> 0) and invariant)

  // --- Negative controls (the invariant is not vacuous) ---

  run bugSignalDroppedTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(takeWith("signal_dropped"))
      .expect(parkedPutters == List(2) and not(noLostWakeup) and not(invariant))

  run bugPollNoSignalTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(pollWith("poll_no_signal"))
      .expect(parkedPutters == List(2) and not(noLostWakeup) and not(invariant))

  run bugPutNoSignalTest =
    init
      .then(takeElement)
      .then(putWith("put_no_signal"))
      .expect(parkedTakers == List(0) and not(noLostWakeup) and not(invariant))

  run bugNoRecheckTest =
    init
      .then(putElement)
      .then(putElement)
      .then(putElement)
      .then(signalNotFullFromOutside)
      .then(wakePutterWith("no_recheck"))
      .expect(queue.length() == 3 and not(bounded) and not(invariant))

  run bugGivesUpAtDeadlineTest =
    init
      .then(putElement)
      .then(putElement)
      .then(takeElement)
      .then(lateRetryWith("gives_up_at_deadline"))
      .expect(not(lastOfferAccepted) and not(lateRetryTakesRoom) and not(invariant))

  run bugPanicEmptiesTest =
    init
      .then(putElement)
      .then(putElement)
      .then(panickingRemoveWith("panic_empties"))
      .expect(queue == List() and not(panickingRemoveKeepsElements) and not(invariant))
}
