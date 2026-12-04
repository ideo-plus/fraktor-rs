// Pekko v2.0.0: BoundedQueueBasedMessageQueue.enqueue and
// Mailboxes.onDeadLetterMailboxEnqueue send rejected envelopes to dead letters
// inline. DeadLetterActorRef publishes them to the event stream.
// One mailbox of capacity two, five plain user messages, manual draining and
// a quiescent stop. Each tell is observed when it returns, with no other sender
// or dispatcher running concurrently.
module mailbox_dead_letter_routing {
  type Mode = Normal | DropOverflow | DeferStopped
  type Publication = { id: int, onSender: bool }
  type Observation = { handled: List[int], deadLetters: List[Publication], stopped: bool }
  type State = {
    mode: Mode,
    nextId: int,
    queued: List[int],
    overflowed: List[int],
    refused: List[int],
    deferred: List[int],
    observed: Observation,
  }
  var s: State

  pure val Capacity = 2
  pure val MaxTells = 5

  action initWith(mode: Mode): bool = s' = {
    mode: mode, nextId: 0, queued: List(), overflowed: List(), refused: List(), deferred: List(),
    observed: { handled: List(), deadLetters: List(), stopped: false },
  }

  action init = initWith(Normal)
  action initDropOverflow = initWith(DropOverflow)
  action initDeferStopped = initWith(DeferStopped)

  pure def canTell(st: State): bool = st.nextId < MaxTells

  pure def accept(st: State): State =
    { ...st, nextId: st.nextId + 1, queued: st.queued.append(st.nextId) }

  action tellAccepted = all {
    canTell(s), not(s.observed.stopped), s.queued.length() < Capacity,
    s' = accept(s),
  }

  pure def publish(st: State, id: int): State = {
    ...st, observed: { ...st.observed, deadLetters: st.observed.deadLetters.append({ id: id, onSender: true }) },
  }

  pure def overflow(st: State): State = {
    val rejected = { ...st, nextId: st.nextId + 1, overflowed: st.overflowed.append(st.nextId) }
    if (st.mode == DropOverflow) rejected else publish(rejected, st.nextId)
  }

  action tellOverflow = all {
    canTell(s), not(s.observed.stopped), s.queued.length() == Capacity,
    s' = overflow(s),
  }

  pure def refuse(st: State): State = {
    val rejected = { ...st, nextId: st.nextId + 1, refused: st.refused.append(st.nextId) }
    if (st.mode == DeferStopped) { ...rejected, deferred: st.deferred.append(st.nextId) }
    else publish(rejected, st.nextId)
  }

  action tellStopped = all {
    canTell(s), s.observed.stopped,
    s' = refuse(s),
  }

  pure def publications(ids: List[int], onSender: bool): List[Publication] =
    ids.foldl(List(), (letters, id) => letters.append({ id: id, onSender: onSender }))

  pure def dispatch(st: State): State = {
    ...st, queued: List(), deferred: List(), observed: {
      ...st.observed,
      handled: st.observed.handled.concat(st.queued),
      deadLetters: st.observed.deadLetters.concat(publications(st.deferred, false)),
    },
  }

  action drain = all {
    s.queued.length() > 0 or s.deferred.length() > 0,
    s' = dispatch(s),
  }

  action stop = all {
    not(s.observed.stopped), s.queued.length() == 0,
    s' = { ...s, observed: { ...s.observed, stopped: true } },
  }

  action step = any { tellAccepted, tellOverflow, tellStopped, drain, stop }

  val rejectedOnSender =
    s.observed.deadLetters == publications(s.overflowed.concat(s.refused), true)

  val accountedFor = s.queued.concat(s.observed.handled)
    .concat(s.observed.deadLetters.foldl(List(), (ids, letter) => ids.append(letter.id)))
  val eachTellAccountedFor =
    accountedFor.length() == s.nextId and
      accountedFor.foldl(Set(), (ids, id) => ids.union(Set(id))) == 0.to(MaxTells - 1).filter(id => id < s.nextId)

  val invariant = s.queued.length() <= Capacity and eachTellAccountedFor and rejectedOnSender

  val acceptedTellTaken = s.queued.length() > 0
  val overflowTellTaken = s.overflowed.length() > 0
  val stoppedTellTaken = s.refused.length() > 0
  val drainTaken = s.observed.handled.length() > 0
  val stopTaken = s.observed.stopped

  run overflowAndRecoveryTest =
    init.then(tellAccepted).then(tellAccepted).then(tellOverflow).then(tellOverflow)
      .then(drain).then(tellAccepted).then(drain)
      .expect(invariant and s.observed.handled == List(0, 1, 4))

  run tellAfterStopTest =
    init.then(stop).then(tellStopped).then(tellStopped).expect(invariant)

  run droppedOverflowTest =
    initDropOverflow.then(tellAccepted).then(tellAccepted).then(tellOverflow)
      .expect(not(rejectedOnSender) and s.observed.deadLetters == List())

  run deferredStoppedTellTest =
    initDeferStopped.then(stop).then(tellStopped)
      .expect(not(rejectedOnSender) and s.observed.deadLetters == List())
      .then(drain)
      .expect(not(rejectedOnSender) and s.observed.deadLetters == publications(List(0), false))
}
