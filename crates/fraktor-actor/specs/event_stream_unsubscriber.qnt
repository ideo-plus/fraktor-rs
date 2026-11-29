// event_stream_unsubscriber: the watch protocol of the system event
// stream's unsubscriber after #431 / #441 (design
// docs/design/issue-431-441-system-start.md). This models the shape the
// fix is meant to have, not the code on main: on main the system starts no
// unsubscriber. Recheck the correspondence table in the design when the
// production change lands.
//
// Pekko: ActorSystemImpl._start starts the DeadLetterListener when
// log-dead-letters > 0, then eventStream.startUnsubscriber()
// (ActorSystem.scala:1099-1101). EventStream registers each subscriber with
// the unsubscriber by a message (Register / UnregisterIfNoMoreSubscribedChannels,
// EventStream.scala:142-172), the unsubscriber watches on its own turn and
// rechecks hasSubscriptions on unregister (EventStreamUnsubscriber.scala:39-65),
// and a Terminated unsubscribes the actor from every channel.
//
// The port watches at once when the executor is free (the caller holds no
// lend), and posts a notice to the shard boundary when the executor is
// already lent (a subscribe from inside receive or pre_start); the executor
// carries the notice out in deliver and rechecks the subscription first.
// `inside` picks the branch. Subscriber 0 is the dead letter listener, the
// only subscriber that exists before the unsubscriber starts; 1 and 2 are
// ordinary subscribers of the same system. A subscriber of another system is
// outside the model (the port does not register it at all).
//
// Unsubscribing is modelled as removing every subscription of the actor,
// which is the only case that reaches the unregister path (a partial
// unsubscribe returns early on has_subscriptions in the code).
module event_stream_unsubscriber {
  type Kind = Register | Unregister
  type Notice = { kind: Kind, s: int }

  pure val LISTENER = 0
  pure val SUBSCRIBERS = Set(0, 1, 2)
  pure val MAX_PENDING = 3

  var started: bool
  var alive: Set[int]
  var subscribed: Set[int]
  var watched: Set[int]
  // Notices posted to the shard boundary, delivered in order.
  var pending: List[Notice]
  // Terminated notices addressed to the unsubscriber, delivered in order.
  var terminatedQ: List[int]
  // A watch taken while the executor is already lent: the "already
  // borrowed" panic of the first prototype (synchronous watch only).
  var panicked: bool
  var lastAction: str

  action init = all {
    started' = false,
    alive' = SUBSCRIBERS,
    subscribed' = Set(),
    watched' = Set(),
    pending' = List(),
    terminatedQ' = List(),
    panicked' = false,
    lastAction' = "init",
  }

  // executor.watch: a live target is recorded once (watching is
  // idempotent); a target that has already stopped answers at once with a
  // Terminated (executor_value.rs, watch: enqueue_termination).
  def watchedAfterWatch(s: int): Set[int] =
    if (alive.contains(s)) watched.union(Set(s)) else watched

  def terminatedAfterWatch(s: int): List[int] =
    if (alive.contains(s)) terminatedQ else terminatedQ.append(s)

  // The listener subscribes before the unsubscriber exists (Pekko's order).
  action listenerSubscribesBeforeStart = all {
    not(started),
    not(subscribed.contains(LISTENER)),
    subscribed' = subscribed.union(Set(LISTENER)),
    started' = started,
    alive' = alive,
    watched' = watched,
    pending' = pending,
    terminatedQ' = terminatedQ,
    panicked' = panicked,
    lastAction' = "listenerSubscribesBeforeStart",
  }

  // start_unsubscriber from with_setup: no lend is held, so every subscriber
  // already in the table is watched at once (activate_unsubscriber); one
  // that has already stopped is answered with a Terminated, as any watch is.
  action startUnsubscriber = all {
    not(started),
    started' = true,
    watched' = watched.union(subscribed.intersect(alive)),
    alive' = alive,
    subscribed' = subscribed,
    pending' = pending,
    terminatedQ' = subscribed.exclude(alive).fold(terminatedQ, (q, s) => q.append(s)),
    panicked' = panicked,
    lastAction' = "startUnsubscriber",
  }

  action subscribeWith(s: int, inside: bool, postWhenInside: bool): bool = all {
    started,
    pending.length() < MAX_PENDING,
    subscribed' = subscribed.union(Set(s)),
    if (inside and postWhenInside) all {
      pending' = pending.append({ kind: Register, s: s }),
      watched' = watched,
      terminatedQ' = terminatedQ,
      panicked' = panicked,
    } else all {
      pending' = pending,
      watched' = watchedAfterWatch(s),
      terminatedQ' = terminatedAfterWatch(s),
      panicked' = (panicked or inside),
    },
    started' = started,
    alive' = alive,
    lastAction' = "subscribe",
  }

  action subscribe(s: int, inside: bool): bool = subscribeWith(s, inside, true)

  // Prototype A: watch synchronously even when the executor is lent.
  action subscribeBugSyncInside(s: int, inside: bool): bool = subscribeWith(s, inside, false)

  action unsubscribe(s: int, inside: bool): bool = all {
    started,
    subscribed.contains(s),
    pending.length() < MAX_PENDING,
    subscribed' = subscribed.exclude(Set(s)),
    if (inside) all {
      pending' = pending.append({ kind: Unregister, s: s }),
      watched' = watched,
    } else all {
      pending' = pending,
      watched' = watched.exclude(Set(s)),
    },
    started' = started,
    alive' = alive,
    terminatedQ' = terminatedQ,
    panicked' = panicked,
    lastAction' = "unsubscribe",
  }

  // An actor stops; its watcher (the unsubscriber) is told once, and the
  // watch is consumed.
  action stop(s: int): bool = all {
    alive.contains(s),
    alive' = alive.exclude(Set(s)),
    watched' = watched.exclude(Set(s)),
    terminatedQ' = if (watched.contains(s)) terminatedQ.append(s) else terminatedQ,
    started' = started,
    subscribed' = subscribed,
    pending' = pending,
    panicked' = panicked,
    lastAction' = "stop",
  }

  // executor.deliver carries out the posted notice. With the rechecks on,
  // Register watches only a subscriber that is still subscribed, and
  // Unregister unwatches only one that has no subscription left
  // (EventStreamUnsubscriber.scala:49-57 for the second).
  action deliverHead(n: Notice, recheckRegister: bool, recheckUnregister: bool): bool = all {
    pending' = pending.tail(),
    match n.kind {
      | Register =>
        if (not(recheckRegister) or subscribed.contains(n.s)) all {
          watched' = watchedAfterWatch(n.s),
          terminatedQ' = terminatedAfterWatch(n.s),
        } else all {
          watched' = watched,
          terminatedQ' = terminatedQ,
        }
      | Unregister => all {
        watched' = if (not(recheckUnregister) or not(subscribed.contains(n.s))) watched.exclude(Set(n.s)) else watched,
        terminatedQ' = terminatedQ,
      }
    },
    started' = started,
    alive' = alive,
    subscribed' = subscribed,
    panicked' = panicked,
    lastAction' = "deliverNotice",
  }

  action deliverNoticeWith(recheckRegister: bool, recheckUnregister: bool): bool = all {
    pending.length() > 0,
    deliverHead(pending.head(), recheckRegister, recheckUnregister),
  }

  action deliverNotice = deliverNoticeWith(true, true)

  // The unsubscriber receives Terminated and removes every subscription of
  // the actor from the bus (bus.unsubscribe_all, no further notice).
  action deliverTerminated = all {
    terminatedQ.length() > 0,
    subscribed' = subscribed.exclude(Set(terminatedQ.head())),
    terminatedQ' = terminatedQ.tail(),
    started' = started,
    alive' = alive,
    watched' = watched,
    pending' = pending,
    panicked' = panicked,
    lastAction' = "deliverTerminated",
  }

  action stepWith(recheckRegister: bool, recheckUnregister: bool, postWhenInside: bool): bool = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet inside = Set(true, false).oneOf()
    any {
      listenerSubscribesBeforeStart,
      startUnsubscriber,
      subscribeWith(s, inside, postWhenInside),
      unsubscribe(s, inside),
      stop(s),
      deliverNoticeWith(recheckRegister, recheckUnregister),
      deliverTerminated,
    }
  }

  action step = stepWith(true, true, true)

  // The broken versions, for `quint run --step=...` by hand (design §5).
  action stepBugNoRegisterRecheck = stepWith(false, true, true)
  action stepBugNoUnregisterRecheck = stepWith(true, false, true)
  action stepBugSyncInside = stepWith(true, true, false)

  // Nothing is in flight: every posted notice and every Terminated has
  // been delivered.
  val quiescent = pending.length() == 0 and terminatedQ.length() == 0

  // #431: a subscriber that stopped is no longer subscribed once the
  // notices are delivered.
  val noStoppedSubscriber = (started and quiescent) implies subscribed.subseteq(alive)

  // Every live subscriber is watched, so its stop will unsubscribe it.
  val liveSubscribersAreWatched = (started and quiescent) implies subscribed.intersect(alive).subseteq(watched)

  // The unsubscriber does not keep watching an actor that has no
  // subscription left (Pekko unwatches on UnregisterIfNoMoreSubscribedChannels).
  val noWatchWithoutSubscription = (started and quiescent) implies watched.subseteq(subscribed)

  val watchedAreAlive = watched.subseteq(alive)

  val noReentrantWatch = not(panicked)

  val invariant = noStoppedSubscriber and liveSubscribersAreWatched and noWatchWithoutSubscription
    and watchedAreAlive and noReentrantWatch

  // Witnesses for `quint run --witnesses` (design §5 (b)).
  val sawStartUnsubscriber = lastAction == "startUnsubscriber"
  val sawListenerBeforeStart = lastAction == "listenerSubscribesBeforeStart"
  val sawPostedNotice = pending.length() > 0
  val sawDeliverNotice = lastAction == "deliverNotice"
  val sawDeliverTerminated = lastAction == "deliverTerminated"
  val sawStop = lastAction == "stop"
  val sawUnsubscribe = lastAction == "unsubscribe"
  // The quiescent invariants are not vacuous: they are checked in states
  // with a live subscriber and in states after a subscriber stopped.
  val sawQuiescentWithSubscriber = started and quiescent and subscribed.size() > 0
  val sawQuiescentAfterAStop = started and quiescent and alive.size() < SUBSCRIBERS.size()

  // The listener is watched from the start, whichever comes first.
  run listenerIsWatchedFromTheStartTest =
    init
      .then(listenerSubscribesBeforeStart)
      .then(startUnsubscriber)
      .expect(watched == Set(LISTENER) and invariant)

  // EventStreamSpec "unsubscribe an actor on its termination", from outside.
  run stoppedSubscriberIsRemovedTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, false))
      .then(stop(1))
      .then(deliverTerminated)
      .expect(subscribed == Set() and quiescent and invariant)

  // A subscribe from pre_start posts the notice; the stop still removes it.
  run subscribeFromInsideIsRemovedOnStopTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, true))
      .then(deliverNotice)
      .then(stop(1))
      .then(deliverTerminated)
      .expect(subscribed == Set() and not(panicked) and invariant)

  // EventStreamSpec "when it subscribes already in terminated state".
  run alreadyTerminatedSubscriberIsRemovedTest =
    init
      .then(startUnsubscriber)
      .then(stop(2))
      .then(subscribe(2, false))
      .then(deliverTerminated)
      .expect(subscribed == Set() and invariant)

  // A subscriber that stops while its Register is still posted.
  run stopBeforeTheRegisterIsDeliveredTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, true))
      .then(stop(1))
      .then(deliverNotice)
      .then(deliverTerminated)
      .expect(subscribed == Set() and invariant)

  // (a) Without the recheck on Register, a posted Register that arrives
  // after an unsubscribe leaves a watch with no subscription.
  run bugNoRegisterRecheckLeaksAWatchTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, true))
      .then(unsubscribe(1, false))
      .then(deliverNoticeWith(false, true))
      .expect(not(noWatchWithoutSubscription))

  // (a) Without the recheck on Unregister, a posted Unregister that
  // arrives after a new subscribe drops the watch, and the stopped
  // subscriber stays subscribed (the #431 symptom).
  run bugNoUnregisterRecheckKeepsAStoppedSubscriberTest =
    init
      .then(startUnsubscriber)
      .then(subscribe(1, false))
      .then(unsubscribe(1, true))
      .then(subscribe(1, false))
      .then(deliverNoticeWith(true, false))
      .then(stop(1))
      .expect(not(noStoppedSubscriber))

  // (a) Prototype A: a synchronous watch from inside the executor.
  run bugSyncInsidePanicsTest =
    init
      .then(startUnsubscriber)
      .then(subscribeBugSyncInside(1, true))
      .expect(not(noReentrantWatch))
}
