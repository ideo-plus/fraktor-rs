// Observable lifecycle of a scatter-gather request with one askable routee
// and one watcher, or with no askable routees.
// The sandbox drains actor work between actions. The clock is manual, with
// integral seconds. Replacing it changes the clock domain, not elapsed time.
// ReplyAt advances the clock inside a routee before it sends its reply.
// Based on the pending/completed ask, deadline and cancellation behavior in
// the approved scatter_gather.qnt (SHA-256
// 0fbdef3f9d878b3b5510189e4784ca1eebb0abb833ade9b8b593d107f896ea07).
// The added actions are clock replacement, time advance, Watch, Unwatch and
// reply. Aggregate races between routees are covered by the original model.
// StopFromSystem and StopFromContext stop only the reply address (#775).
// Both end a pending address as Pekko's PromiseActorRef.stop does
// (pattern/AskSupport.scala L654-678): the ask fails with
// ActorKilledException("Stopped"), which reaches the asker once (#772), and
// the watcher is told once. StartRemoteRoutee starts the same ask with the
// routee, which is the watcher, and the asker in another system, so both
// outlive the termination. Terminate stops the gathering system while the ask
// may be pending: the deadline of the ask rides on the scheduler of the
// routee's system (AskSupport.scala L379, L725; ScatterGatherFirstCompleted.scala
// L67-69), so the address stays as it is and still expires at its deadline
// (#705, #1452). The runs terminate only after StartRemoteRoutee: an asker
// inside the gathering system stops with it.
module scatter_gather_reply {
  type Outcome = Pending | Replied | TimedOut | NoRoutees | Closed

  type Action =
    Start | StartSeveral | StartNoRoutee | StartRemoteRoutee | Advance({ reading: int })
    | ReplaceClock({ reading: int }) | Watch | Unwatch | Reply | ReplyAt({ reading: int }) | Terminate
    | StopFromSystem | StopFromContext

  type ReplyState = {
    now: int,
    deadline: int,
    timerKey: int,
    outcome: Outcome,
    replies: int,
    watching: bool,
    notices: int,
    systemTerminated: bool
  }

  var s: ReplyState
  var before: ReplyState
  var lastAction: Action

  pure val start = {
    now: 10, deadline: 15, timerKey: 1, outcome: Pending,
    replies: 0, watching: false, notices: 0, systemTerminated: false
  }

  pure val noRoutees = { ...start, deadline: 0, timerKey: 0, outcome: NoRoutees, replies: 1 }

  action init: bool = all {
    s' = start,
    before' = start,
    lastAction' = Start,
  }

  action startRemote: bool = all {
    s' = start,
    before' = start,
    lastAction' = StartRemoteRoutee,
  }

  action startWithoutAsk(kind: Action): bool = all {
    s' = noRoutees,
    before' = noRoutees,
    lastAction' = kind,
  }

  action transition(updated: ReplyState, label: Action): bool = all {
    s' = updated,
    before' = s,
    lastAction' = label,
  }

  pure def complete(r: ReplyState, outcome: Outcome): ReplyState = {
    ...r,
    deadline: 0,
    timerKey: 0,
    outcome: outcome,
    replies: r.replies + 1,
    watching: false,
    notices: r.notices + (if (r.watching) 1 else 0)
  }

  action replaceClock(reading: int): bool = {
    val deadline = if (s.outcome == Pending) reading + (s.deadline - s.now) else 0
    transition({ ...s, now: reading, deadline: deadline }, ReplaceClock({ reading: reading }))
  }

  action advance(reading: int): bool = all {
    reading >= s.now,
    val moved = { ...s, now: reading }
    val updated = if (s.outcome == Pending and reading >= s.deadline) complete(moved, TimedOut) else moved
    transition(updated, Advance({ reading: reading })),
  }

  action reply: bool =
    transition(if (s.outcome == Pending) complete(s, Replied) else s, Reply)

  action replyAt(reading: int): bool = all {
    reading >= s.now,
    val moved = { ...s, now: reading }
    val outcome = if (reading >= s.deadline) TimedOut else Replied
    transition(if (s.outcome == Pending) complete(moved, outcome) else moved, ReplyAt({ reading: reading })),
  }

  action watch: bool = {
    val updated = if (s.outcome == Pending) { ...s, watching: true }
                  else { ...s, notices: s.notices + 1 }
    transition(updated, Watch)
  }

  action unwatch: bool = transition({ ...s, watching: false }, Unwatch)

  // Stopping a pending reply address fails the ask with "Stopped": the
  // failure reaches the asker once, the timer goes, and a watcher is told
  // once. An address that has already ended stays as it is.
  pure def stop(r: ReplyState): ReplyState =
    if (r.outcome == Pending) complete(r, Closed) else r

  // The gathering system terminates. The deadline lives on the routee's
  // system, so the reply address stays as it is.
  action terminate: bool = transition({ ...s, systemTerminated: true }, Terminate)

  action stopFromSystem: bool = transition(stop(s), StopFromSystem)
  action stopFromContext: bool = transition(stop(s), StopFromContext)

  action step: bool = any {
    all {
      nondet reading = Set(0, 1, 10, 100).oneOf()
      replaceClock(reading)
    },
    all {
      nondet delta = Set(0, 1, 2, 5).oneOf()
      advance(s.now + delta)
    },
    all {
      nondet delta = Set(0, 1, 2, 5).oneOf()
      replyAt(s.now + delta)
    },
    reply,
    watch,
    unwatch,
    terminate,
    stopFromSystem,
    stopFromContext,
  }

  val timerInvariant: bool =
    if (s.outcome == Pending)
      s.timerKey == 1 and s.deadline > s.now and s.replies == 0 and s.notices == 0
    else
      s.timerKey == 0 and s.deadline == 0 and s.replies == 1 and not(s.watching)

  val transitionInvariant: bool = match lastAction {
    | Start => s == start
    | StartSeveral => s == noRoutees
    | StartNoRoutee => s == noRoutees
    | StartRemoteRoutee => s == start
    | ReplaceClock(_) => all {
        s.timerKey == before.timerKey,
        s.outcome == before.outcome,
        s.watching == before.watching,
        before.outcome == Pending implies s.deadline - s.now == before.deadline - before.now,
      }
    | Advance(pick) =>
        if (before.outcome == Pending and pick.reading >= before.deadline) s.outcome == TimedOut
        else s.outcome == before.outcome
    | Watch => s.watching == (before.outcome == Pending) and s.outcome == before.outcome
    | Unwatch => not(s.watching) and s.outcome == before.outcome
    | Reply => s.outcome == (if (before.outcome == Pending) Replied else before.outcome)
    | ReplyAt(pick) =>
        if (before.outcome == Pending)
          s.outcome == (if (pick.reading >= before.deadline) TimedOut else Replied)
        else s.outcome == before.outcome
    | Terminate => s == { ...before, systemTerminated: true }
    | StopFromSystem => s.outcome == (if (before.outcome == Pending) Closed else before.outcome)
    | StopFromContext => s.outcome == (if (before.outcome == Pending) Closed else before.outcome)
  }

  val noticeInvariant: bool = {
    val completing = before.outcome == Pending and s.outcome != Pending and before.watching
    val watchingEnded = lastAction == Watch and before.outcome != Pending
    s.notices == before.notices + (if (completing or watchingEnded) 1 else 0)
  }

  val systemInvariant: bool =
    s.systemTerminated == (before.systemTerminated or lastAction == Terminate)

  val invariant: bool = timerInvariant and transitionInvariant and noticeInvariant and systemInvariant

  run clockExpiresTest = init
    .then(advance(12))
    .then(replaceClock(100)).expect(s.deadline == 103 and s.timerKey == 1)
    .then(advance(102)).expect(s.outcome == Pending)
    .then(replaceClock(4)).expect(s.deadline == 5 and s.timerKey == 1)
    .then(advance(5)).expect(s.outcome == TimedOut and s.timerKey == 0)
    .then(reply).expect(s.replies == 1 and invariant)

  run clockCancelsTest = init
    .then(advance(12))
    .then(replaceClock(1)).expect(s.deadline == 4 and s.timerKey == 1)
    .then(replaceClock(100)).expect(s.deadline == 103 and s.timerKey == 1)
    .then(reply).expect(s.outcome == Replied and s.timerKey == 0)
    .then(advance(104)).expect(s.replies == 1 and invariant)

  run replyAtDeadlineTest = init
    .then(advance(12))
    .then(watch)
    .then(replaceClock(100)).expect(s.deadline == 103)
    .then(replyAt(103)).expect(s.outcome == TimedOut and s.notices == 1 and invariant)
    .then(reply).expect(s.replies == 1 and s.notices == 1 and invariant)

  run onlySeveralRouteesTest = startWithoutAsk(StartSeveral)
    .then(advance(15)).expect(s.outcome == NoRoutees and invariant)

  run onlyNoRouteeTest = startWithoutAsk(StartNoRoutee)
    .then(advance(15)).expect(s.outcome == NoRoutees and invariant)

  run watchReplyTest = init
    .then(watch).expect(s.watching and s.notices == 0)
    .then(watch).expect(s.notices == 0)
    .then(reply).expect(s.notices == 1 and not(s.watching))
    .then(reply).expect(s.notices == 1)
    .then(watch).expect(s.notices == 2 and invariant)

  run watchTimeoutTest = init
    .then(watch).expect(s.watching and s.notices == 0)
    .then(advance(14)).expect(s.notices == 0)
    .then(replaceClock(100)).expect(s.deadline == 101 and s.notices == 0)
    .then(advance(101)).expect(s.outcome == TimedOut and s.notices == 1)
    .then(reply).expect(s.notices == 1 and invariant)

  run unwatchBeforeTimeoutTest = init
    .then(watch)
    .then(unwatch).expect(not(s.watching))
    .then(advance(15)).expect(s.outcome == TimedOut and s.notices == 0 and invariant)

  run terminateLeavesDeadlineTest = startRemote
    .then(watch).expect(s.watching and s.notices == 0)
    .then(terminate).expect(s.outcome == Pending and s.timerKey == 1 and s.replies == 0 and s.notices == 0 and invariant)
    .then(advance(14)).expect(s.outcome == Pending and invariant)
    .then(advance(15)).expect(s.outcome == TimedOut and s.replies == 1 and s.notices == 1 and invariant)
    .then(watch).expect(s.notices == 2 and invariant)

  run terminateThenReplyTest = startRemote
    .then(terminate).expect(s.outcome == Pending and invariant)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and s.notices == 0 and invariant)
    .then(watch).expect(s.notices == 1 and invariant)

  run terminateAfterReplyTest = startRemote
    .then(watch)
    .then(reply).expect(s.outcome == Replied and s.notices == 1)
    .then(terminate).expect(s.outcome == Replied and s.notices == 1 and invariant)

  run stopFromSystemTest = init
    .then(watch).expect(s.watching and s.notices == 0)
    .then(stopFromSystem).expect(s.outcome == Closed and s.timerKey == 0 and s.replies == 1 and s.notices == 1 and invariant)
    .then(reply).expect(s.outcome == Closed and s.replies == 1 and s.notices == 1 and invariant)
    .then(advance(20)).expect(s.replies == 1 and s.notices == 1 and invariant)
    .then(stopFromSystem).expect(s.replies == 1 and s.notices == 1 and invariant)
    .then(watch).expect(s.notices == 2 and invariant)

  run stopFromContextTest = startRemote
    .then(watch)
    .then(stopFromContext).expect(s.outcome == Closed and s.timerKey == 0 and s.replies == 1 and s.notices == 1 and invariant)
    .then(reply)
    .then(advance(20))
    .then(stopFromContext).expect(s.outcome == Closed and s.replies == 1 and s.notices == 1 and invariant)

  run stopReplyWithoutWatcherTest = init
    .then(stopFromContext).expect(s.outcome == Closed and s.replies == 1 and s.notices == 0 and invariant)
    .then(watch).expect(s.notices == 1 and invariant)

  run stopReplyAfterTimeoutTest = init
    .then(watch)
    .then(advance(15)).expect(s.outcome == TimedOut and s.notices == 1)
    .then(stopFromContext).expect(s.outcome == TimedOut and s.replies == 1 and s.notices == 1 and invariant)
    .then(stopFromSystem).expect(s.outcome == TimedOut and s.replies == 1 and s.notices == 1 and invariant)

  run unwatchBeforeReplyTest = init
    .then(watch)
    .then(unwatch).expect(not(s.watching))
    .then(reply).expect(s.outcome == Replied and s.notices == 0 and invariant)
}
