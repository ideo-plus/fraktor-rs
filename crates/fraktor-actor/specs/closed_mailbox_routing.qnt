// Pekko v2.0.0: Mailbox.systemEnqueue hands a system message for a closed
// mailbox to the dead letter mailbox (Mailbox.scala:500-505), which sends
// DeadLetter(msg, receiver, receiver) to deadLetters (Mailboxes.scala:61-63).
// DeadLetterActorRef answers a Watch with DeathWatchNotification(watchee,
// false, false) to the watcher (ActorRef.scala:711, 717-722) and publishes a
// DeadLetterSuppression such as Terminate as SuppressedDeadLetter(msg,
// receiver, deadLetters) (ActorRef.scala:688-696). Children.stop sends
// Terminate to the child's ref even after the child has closed
// (Children.scala:132-145, Dispatch.scala:168-169).
// One parent and one child. The parent stops the child, then watches it or
// stops it again; each action is observed once the system is idle. A plain
// DeadLetter for a closed mailbox (Resume, Recreate, ...) has no send from
// the public API and is left to the kernel's tests.
module closed_mailbox_routing {
  type Mode = Normal | DropClosedSend | DropResentStop
  type Who = Child | DeadLetters
  type Letter = { kind: str, suppressed: bool, sender: Who, recipient: Who }
  type Observation = { notices: List[bool], letters: List[Letter], stopped: bool }
  type State = {
    mode: Mode,
    watching: bool,
    watches: int,
    resentStops: int,
    observed: Observation,
  }
  var s: State

  action initWith(mode: Mode): bool = s' = {
    mode: mode, watching: false, watches: 0, resentStops: 0,
    observed: { notices: List(), letters: List(), stopped: false },
  }

  action init = initWith(Normal)
  action initDropClosedSend = initWith(DropClosedSend)
  action initDropResentStop = initWith(DropResentStop)

  action stopChild = all {
    not(s.observed.stopped),
    s' = { ...s, observed: { ...s.observed, stopped: true } },
  }

  pure def watch(st: State): State = {
    val sent = { ...st, watches: st.watches + 1 }
    if (st.mode == DropClosedSend) { ...sent, watching: true }
    else { ...sent, observed: { ...st.observed, notices: st.observed.notices.append(false) } }
  }

  action watchClosed = all {
    s.observed.stopped, not(s.watching),
    s' = watch(s),
  }

  pure val suppressedTerminate: Letter =
    { kind: "Terminate()", suppressed: true, sender: Child, recipient: DeadLetters }

  pure def resendStop(st: State): State = {
    val sent = { ...st, resentStops: st.resentStops + 1 }
    if (st.mode == DropResentStop) sent
    else { ...sent, observed: { ...st.observed, letters: st.observed.letters.append(suppressedTerminate) } }
  }

  action stopClosed = all {
    s.observed.stopped,
    s' = resendStop(s),
  }

  action step = any { stopChild, watchClosed, stopClosed }

  pure def each(items: List[a], value: a, times: int): bool =
    items.length() == times and items.indices().forall(i => items[i] == value)

  val closedWatchAnswered = not(s.watching) and each(s.observed.notices, false, s.watches)
  val resentStopSuppressed = each(s.observed.letters, suppressedTerminate, s.resentStops)
  val invariant = closedWatchAnswered and resentStopSuppressed

  val stopTaken = s.observed.stopped
  val watchTaken = s.watches > 0
  val resentStopTaken = s.resentStops > 0

  run closedChildTest =
    init.then(stopChild).then(watchClosed).then(stopClosed).then(stopClosed)
      .expect(invariant and s.observed.notices == List(false) and s.observed.letters.length() == 2)

  run droppedClosedWatchTest =
    initDropClosedSend.then(stopChild).then(watchClosed)
      .expect(not(closedWatchAnswered) and s.observed.notices == List())

  run droppedResentStopTest =
    initDropResentStop.then(stopChild).then(stopClosed)
      .expect(not(resentStopSuppressed) and s.observed.letters == List())
}
