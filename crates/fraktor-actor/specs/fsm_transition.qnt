// FSM transition listeners (crates/fraktor-actor-kernel/src/kernel/actor/fsm.rs).
//
// The model of the listener contract that issue #194 ports from Pekko's
// FSMTransitionSpec (design docs/design/issue-194-specs.md sections 3
// and 5). Two listeners (1 and 2) are enough: the properties are about
// membership in the listener set, not about counts above two.
//
// `stopListener` and `processNotice` are separate actions on purpose:
// between the stop and the processing of its notice a transition may
// still be sent to the stopped listener, where it goes to dead letters.
// That delivery is not a live delivery (F5, restated by the design
// review M3), so `liveNotified` excludes listeners whose stop is
// pending, while `sentToStopped` records that the send happened.
//
// Subscribing a listener that has already stopped enqueues its notice
// at once (the port's `watch` does). The listener still enters the set,
// as Pekko v2.0.0's `addListener` adds it before it watches
// (FSM.scala 790-808, 834-848), and leaves it when that notice is
// processed. Until then a transition is sent to it and goes to dead
// letters. A subscribe answers with `CurrentState`; only a listener that
// has not stopped receives it, so `currentSent` records live replies.
module fsm_transition {
  var state: int
  var listeners: Set[int]
  var pending: Set[int]
  var gone: Set[int]
  var lastFrom: int
  var lastTo: int
  var liveNotified: Set[int]
  var sentToStopped: Set[int]
  var currentSent: Set[int]
  var tickLast: bool
  var stayLast: bool

  pure val allListeners = Set(1, 2)

  action init = all {
    state' = 0,
    listeners' = Set(),
    pending' = Set(),
    gone' = Set(),
    lastFrom' = 0,
    lastTo' = 0,
    liveNotified' = Set(),
    sentToStopped' = Set(),
    currentSent' = Set(),
    tickLast' = false,
    stayLast' = false,
  }

  action subscribe(l: int): bool = all {
    listeners' = listeners.union(Set(l)),
    if (gone.contains(l)) all {
      // Already stopped and its notice processed: watching it again
      // enqueues a new notice at once, and the reply is dead-lettered.
      pending' = pending.union(Set(l)),
      currentSent' = currentSent,
    } else if (pending.contains(l)) all {
      // Stopped, notice not yet processed: the reply is dead-lettered.
      pending' = pending,
      currentSent' = currentSent,
    } else all {
      pending' = pending,
      currentSent' = currentSent.union(Set(l)),
    },
    state' = state,
    gone' = gone,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    tickLast' = false,
    stayLast' = false,
  }

  action unsubscribe(l: int): bool = all {
    listeners' = listeners.exclude(Set(l)),
    state' = state,
    pending' = pending,
    gone' = gone,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = false,
  }

  action stopListener(l: int): bool = all {
    listeners.contains(l),
    pending' = pending.union(Set(l)),
    state' = state,
    listeners' = listeners,
    gone' = gone,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = false,
  }

  action processNotice = all {
    pending.size() > 0,
    listeners' = listeners.exclude(pending),
    gone' = gone.union(pending),
    pending' = Set(),
    state' = state,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = false,
  }

  // A reported transition (goto, including to the same state): every
  // listener in the set is sent the notice; the ones whose stop is
  // pending receive it as a dead letter, not as a live delivery.
  action tick = all {
    lastFrom' = state,
    lastTo' = 1 - state,
    state' = 1 - state,
    liveNotified' = listeners.exclude(pending),
    sentToStopped' = listeners.intersect(pending),
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    currentSent' = currentSent,
    tickLast' = true,
    stayLast' = false,
  }

  // A stay: no notice is sent at all (F1).
  action stay = all {
    liveNotified' = Set(),
    sentToStopped' = Set(),
    state' = state,
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = true,
  }

  // The defect that notifies on stay as well.
  action stayBugNotifies = all {
    lastFrom' = state,
    lastTo' = state,
    liveNotified' = listeners.exclude(pending),
    sentToStopped' = listeners.intersect(pending),
    state' = state,
    listeners' = listeners,
    pending' = pending,
    gone' = gone,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = true,
  }

  // The defect that never removes a stopped listener.
  action processNoticeBugKeeps = all {
    pending.size() > 0,
    gone' = gone.union(pending),
    pending' = Set(),
    listeners' = listeners,
    state' = state,
    lastFrom' = lastFrom,
    lastTo' = lastTo,
    liveNotified' = liveNotified,
    sentToStopped' = sentToStopped,
    currentSent' = currentSent,
    tickLast' = false,
    stayLast' = false,
  }

  // The listener is a nondet pick so that an `--mbt` trace names it
  // (`mbt::nondetPicks`); the successors are the same as listing
  // `subscribe(1), subscribe(2), ...` one by one.
  action step = {
    nondet l = allListeners.oneOf()
    any {
      init,
      subscribe(l),
      unsubscribe(l),
      stopListener(l),
      processNotice, tick, stay,
    }
  }

  // F2/F4: a reported transition reaches exactly the live listeners.
  // `liveNotified` records the recipients of the most recent action, so
  // the delivery properties are stated for the state right after a
  // transition (`tickLast`) or a stay (`stayLast`); every other action
  // clears both marks.
  val notifiedAreLiveListeners = tickLast implies liveNotified == listeners.exclude(pending)
  val stayNotifiesNobody = stayLast implies liveNotified == Set()
  // F5 (restated): once the notice is processed the stopped listener
  // is out of the set, and a stopped listener never counts as live.
  val stoppedAreOutAfterNotice = gone.intersect(listeners) == Set() or pending != Set()
  val noLiveDeliveryToStopped = tickLast implies liveNotified.intersect(gone) == Set()
  // F4: a subscribe is answered with the current state.
  val subscribeAnswersCurrent = listeners.intersect(currentSent) == listeners

  val invariant = notifiedAreLiveListeners
    and stayNotifiesNobody
    and stoppedAreOutAfterNotice
    and noLiveDeliveryToStopped
    and subscribeAnswersCurrent

  run stopThenTickThenProcessTest =
    init
      .then(subscribe(1))
      .then(stopListener(1))
      .then(tick)
      .expect(liveNotified == Set() and sentToStopped == Set(1))
      .then(processNotice)
      .expect(listeners == Set() and gone == Set(1))

  run stayDoesNotNotifyTest =
    init
      .then(subscribe(1))
      .then(stay)
      .expect(liveNotified == Set() and lastFrom == 0 and lastTo == 0)

  // The boundary a resubscribed stopped listener leaves open: it is in
  // the set while its new notice waits, a transition is only sent to it,
  // and processing the notice takes it out.
  run subscribeStoppedListenerTest =
    init
      .then(subscribe(1))
      .then(stopListener(1))
      .then(processNotice)
      .then(subscribe(1))
      .expect(listeners == Set(1) and pending == Set(1))
      .then(tick)
      .expect(liveNotified == Set() and sentToStopped == Set(1))
      .then(processNotice)
      .expect(listeners == Set() and pending == Set())

  run bugStayNotifiesTest =
    init
      .then(subscribe(1))
      .then(stayBugNotifies)
      .expect(not(liveNotified == Set()))

  run bugKeepsStoppedListenerTest =
    init
      .then(subscribe(1))
      .then(stopListener(1))
      .then(processNoticeBugKeeps)
      .expect(not(gone.intersect(listeners) == Set()))
}
