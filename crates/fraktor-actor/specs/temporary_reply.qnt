// Observable lifecycle of a temporary reply address, Pekko's PromiseActorRef
// (pattern/AskSupport.scala), with one watcher. The address is an ask's, piped
// to one recipient and without a deadline, or a scatter-gather request's, with
// one askable routee or with no askable routees. Both kinds end in one way:
// a reply, an expiry and a stop each decide the outcome once and tell the
// watcher once (AskSupport.scala L654-678, L742-745), so no entry can end the
// address without telling its watcher (#705, #772, #775).
// The sandbox drains actor work between actions. The clock of a scatter-gather
// is manual, with integral seconds. Replacing it changes the clock domain, not
// elapsed time. ReplyAt advances the clock inside a routee before it sends its
// reply. The aggregate races between routees are covered by
// scatter_gather.qnt.
// StopFromSystem and StopFromContext stop only the reply address (#775): the
// ask fails with ActorKilledException("Stopped"), which reaches the asker once
// (#772), and the watcher is told once.
// The deadline of a scatter-gather's ask rides on the scheduler of the
// routee's system (AskSupport.scala L379, L725; ScatterGatherFirstCompleted.scala
// L67-69). StartRemoteRoutee puts the routee, which is the watcher, and the
// asker in another system, so Terminate, which stops the gathering system,
// leaves the address as it is (#705, #1452). StartRemoteDeadline puts only the
// routee in another system, and the watcher and the asker in the gathering
// system. TerminateDeadlineSystem stops the routee's system: Pekko's scheduler
// close runs no ask timeout (LightArrayRevolverScheduler.scala L188-210), so a
// pending address loses its deadline and stays pending past it, and a later
// reply still completes it (#1452).
// A reply to an ask's address once the ask has ended goes to dead letters,
// one each, as PromiseActorRef.! sends it (AskSupport.scala L615-630, #2030).
// A Status.Failure reply fails a pending address with its cause and also goes
// to dead letters once the ask has ended (AskSupport.scala L621-629, #1907).
// askDeadLetters counts them. A scatter-gather's address sends a late reply
// to dead letters through ScatterGatherReply.post, which this model does not
// count.
module temporary_reply {
  type Kind = Ask | Gather

  // Where the routee lives: with the pool (Local), in another system with the
  // watcher and the asker (RemoteRoutee), or alone in another system
  // (RemoteDeadline).
  type Layout = Local | RemoteRoutee | RemoteDeadline

  type Outcome = Pending | Replied | Failed | TimedOut | NoRoutees | Stopped

  type Action =
    StartAsk | Start | StartSeveral | StartNoRoutee | StartRemoteRoutee | StartRemoteDeadline
    | Advance({ reading: int }) | ReplaceClock({ reading: int }) | Watch | Unwatch | Reply | ReplyFailure
    | ReplyAt({ reading: int }) | Terminate | TerminateDeadlineSystem | StopFromSystem | StopFromContext

  type ReplyState = {
    kind: Kind,
    layout: Layout,
    now: int,
    deadline: int,
    timerKey: int,
    outcome: Outcome,
    replies: int,
    watching: bool,
    notices: int,
    systemTerminated: bool,
    deadlineSystemTerminated: bool,
    askDeadLetters: int
  }

  var s: ReplyState
  var before: ReplyState
  var lastAction: Action

  pure val ask = {
    kind: Ask, layout: Local, now: 0, deadline: 0, timerKey: 0, outcome: Pending, replies: 0,
    watching: false, notices: 0, systemTerminated: false, deadlineSystemTerminated: false, askDeadLetters: 0
  }

  pure val gather = { ...ask, kind: Gather, now: 10, deadline: 15, timerKey: 1 }

  pure val remoteRoutee = { ...gather, layout: RemoteRoutee }

  pure val remoteDeadline = { ...gather, layout: RemoteDeadline }

  pure val noRoutees = { ...gather, deadline: 0, timerKey: 0, outcome: NoRoutees, replies: 1 }

  action begin(initial: ReplyState, kind: Action): bool = all {
    s' = initial,
    before' = initial,
    lastAction' = kind,
  }

  action init: bool = any {
    begin(ask, StartAsk),
    begin(gather, Start),
    begin(remoteRoutee, StartRemoteRoutee),
    begin(remoteDeadline, StartRemoteDeadline),
  }

  action transition(updated: ReplyState, label: Action): bool = all {
    s' = updated,
    before' = s,
    lastAction' = label,
  }

  // The one way an address ends: the outcome is decided once, the deadline
  // goes, the asker hears the outcome once, and a watcher is told once.
  pure def complete(r: ReplyState, outcome: Outcome): ReplyState = {
    ...r,
    deadline: 0,
    timerKey: 0,
    outcome: outcome,
    replies: r.replies + 1,
    watching: false,
    notices: r.notices + (if (r.watching) 1 else 0)
  }

  pure def armed(r: ReplyState): bool = r.outcome == Pending and r.timerKey == 1

  // Stopping a pending address fails the ask with "Stopped". An address that
  // has ended stays as it is.
  pure def stop(r: ReplyState): ReplyState =
    if (r.outcome == Pending) complete(r, Stopped) else r

  action replaceClock(reading: int): bool = all {
    s.kind == Gather,
    not(s.deadlineSystemTerminated),
    val deadline = if (armed(s)) reading + (s.deadline - s.now) else 0
    transition({ ...s, now: reading, deadline: deadline }, ReplaceClock({ reading: reading })),
  }

  action advance(reading: int): bool = all {
    s.kind == Gather,
    reading >= s.now,
    val moved = { ...s, now: reading }
    val updated = if (armed(s) and reading >= s.deadline) complete(moved, TimedOut) else moved
    transition(updated, Advance({ reading: reading })),
  }

  // A reply that finds an ask's address ended is one dead letter.
  pure def lateReply(r: ReplyState): ReplyState =
    if (r.kind == Ask) { ...r, askDeadLetters: r.askDeadLetters + 1 } else r

  action reply: bool =
    transition(if (s.outcome == Pending) complete(s, Replied) else lateReply(s), Reply)

  // A Status.Failure reply fails a pending address with its cause, and goes to
  // dead letters when an ask's address has already ended (AskSupport.scala L615-630).
  action replyFailure: bool =
    transition(if (s.outcome == Pending) complete(s, Failed) else lateReply(s), ReplyFailure)

  action replyAt(reading: int): bool = all {
    s.kind == Gather,
    not(s.deadlineSystemTerminated),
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

  // The gathering system terminates while the routee, the watcher and the
  // asker live on in another system. The deadline lives on the routee's
  // system, so the reply address stays as it is.
  action terminate: bool = all {
    s.layout == RemoteRoutee,
    transition({ ...s, systemTerminated: true }, Terminate),
  }

  // The routee's system, which keeps the deadline, terminates while the
  // watcher and the asker live on in the gathering system. Its scheduler drops
  // the deadline without running it, so a pending address stays pending.
  action terminateDeadlineSystem: bool = all {
    s.layout == RemoteDeadline,
    val updated = if (armed(s)) { ...s, deadline: 0, timerKey: 0 } else s
    transition({ ...updated, deadlineSystemTerminated: true }, TerminateDeadlineSystem),
  }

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
    replyFailure,
    watch,
    unwatch,
    terminate,
    terminateDeadlineSystem,
    stopFromSystem,
    stopFromContext,
  }

  val timerInvariant: bool =
    if (s.outcome == Pending) all {
      s.replies == 0,
      s.notices == 0,
      if (s.timerKey == 1) s.deadline > s.now else s.deadline == 0,
      s.kind == Ask implies s.timerKey == 0,
      (s.kind == Gather and not(s.deadlineSystemTerminated)) implies s.timerKey == 1,
    } else all {
      s.timerKey == 0,
      s.deadline == 0,
      s.replies == 1,
      not(s.watching),
    }

  val transitionInvariant: bool = match lastAction {
    | StartAsk => s == ask
    | Start => s == gather
    | StartSeveral => s == noRoutees
    | StartNoRoutee => s == noRoutees
    | StartRemoteRoutee => s == remoteRoutee
    | StartRemoteDeadline => s == remoteDeadline
    | ReplaceClock(_) => all {
        s.timerKey == before.timerKey,
        s.outcome == before.outcome,
        s.watching == before.watching,
        armed(before) implies s.deadline - s.now == before.deadline - before.now,
      }
    | Advance(pick) =>
        if (armed(before) and pick.reading >= before.deadline) s.outcome == TimedOut
        else s.outcome == before.outcome
    | Watch => s.watching == (before.outcome == Pending) and s.outcome == before.outcome
    | Unwatch => not(s.watching) and s.outcome == before.outcome
    | Reply => s.outcome == (if (before.outcome == Pending) Replied else before.outcome)
    | ReplyFailure => s.outcome == (if (before.outcome == Pending) Failed else before.outcome)
    | ReplyAt(pick) =>
        if (before.outcome == Pending)
          s.outcome == (if (pick.reading >= before.deadline) TimedOut else Replied)
        else s.outcome == before.outcome
    | Terminate => s == { ...before, systemTerminated: true }
    | TerminateDeadlineSystem => all {
        s.outcome == before.outcome,
        s.timerKey == 0,
        s.replies == before.replies,
        s.notices == before.notices,
        s.deadlineSystemTerminated,
      }
    | StopFromSystem => s.outcome == (if (before.outcome == Pending) Stopped else before.outcome)
    | StopFromContext => s.outcome == (if (before.outcome == Pending) Stopped else before.outcome)
  }

  val noticeInvariant: bool = {
    val completing = before.outcome == Pending and s.outcome != Pending and before.watching
    val watchingEnded = lastAction == Watch and before.outcome != Pending
    s.notices == before.notices + (if (completing or watchingEnded) 1 else 0)
  }

  val systemInvariant: bool = all {
    s.kind == before.kind,
    s.layout == before.layout,
    s.systemTerminated == (before.systemTerminated or lastAction == Terminate),
    s.deadlineSystemTerminated == (before.deadlineSystemTerminated or lastAction == TerminateDeadlineSystem),
  }

  // Each reply or Status.Failure that finds an ask's address ended is one dead
  // letter, and nothing else is.
  val askDeadLetterInvariant: bool =
    s.askDeadLetters == before.askDeadLetters
      + (if ((lastAction == Reply or lastAction == ReplyFailure) and before.kind == Ask and before.outcome != Pending) 1 else 0)

  val invariant: bool =
    timerInvariant and transitionInvariant and noticeInvariant and systemInvariant and askDeadLetterInvariant

  // The ask's reply address.

  run askStopFromSystemTest = begin(ask, StartAsk)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(stopFromSystem).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)
    .then(reply).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and s.askDeadLetters == 1 and invariant)
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)

  run askReplyAfterReplyTest = begin(ask, StartAsk)
    .then(reply).expect(s.outcome == Replied and s.askDeadLetters == 0 and invariant)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and s.askDeadLetters == 1 and invariant)
    .then(reply).expect(s.askDeadLetters == 2 and invariant)

  run askStopFromContextTest = begin(ask, StartAsk)
    .then(watch)
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)
    .then(watch).expect(s.notices == 2 and invariant)

  run askStopAfterReplyTest = begin(ask, StartAsk)
    .then(watch)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and s.notices == 1)
    .then(stopFromSystem)
    .then(stopFromContext).expect(s.outcome == Replied and s.replies == 1 and s.notices == 1 and invariant)

  run askUnwatchBeforeStopTest = begin(ask, StartAsk)
    .then(watch)
    .then(unwatch)
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 0 and invariant)

  run askReplyFailureTest = begin(ask, StartAsk)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(replyFailure).expect(s.outcome == Failed and s.replies == 1 and s.notices == 1 and s.askDeadLetters == 0 and invariant)
    .then(reply).expect(s.outcome == Failed and s.replies == 1 and s.notices == 1 and s.askDeadLetters == 1 and invariant)
    .then(replyFailure).expect(s.outcome == Failed and s.replies == 1 and s.notices == 1 and s.askDeadLetters == 2 and invariant)
    .then(stopFromSystem).expect(s.outcome == Failed and s.replies == 1 and s.notices == 1 and invariant)

  run askReplyFailureAfterReplyTest = begin(ask, StartAsk)
    .then(reply).expect(s.outcome == Replied and s.askDeadLetters == 0 and invariant)
    .then(replyFailure).expect(s.outcome == Replied and s.replies == 1 and s.askDeadLetters == 1 and invariant)

  // The scatter-gather's reply address.

  run clockExpiresTest = begin(gather, Start)
    .then(advance(12))
    .then(replaceClock(100)).expect(s.deadline == 103 and s.timerKey == 1)
    .then(advance(102)).expect(s.outcome == Pending)
    .then(replaceClock(4)).expect(s.deadline == 5 and s.timerKey == 1)
    .then(advance(5)).expect(s.outcome == TimedOut and s.timerKey == 0)
    .then(reply).expect(s.replies == 1 and invariant)

  run clockCancelsTest = begin(gather, Start)
    .then(advance(12))
    .then(replaceClock(1)).expect(s.deadline == 4 and s.timerKey == 1)
    .then(replaceClock(100)).expect(s.deadline == 103 and s.timerKey == 1)
    .then(reply).expect(s.outcome == Replied and s.timerKey == 0)
    .then(advance(104)).expect(s.replies == 1 and invariant)

  run replyAtDeadlineTest = begin(gather, Start)
    .then(advance(12))
    .then(watch)
    .then(replaceClock(100)).expect(s.deadline == 103)
    .then(replyAt(103)).expect(s.outcome == TimedOut and s.notices == 1 and invariant)
    .then(reply).expect(s.replies == 1 and s.notices == 1 and invariant)

  run onlySeveralRouteesTest = begin(noRoutees, StartSeveral)
    .then(advance(15)).expect(s.outcome == NoRoutees and invariant)

  run onlyNoRouteeTest = begin(noRoutees, StartNoRoutee)
    .then(advance(15)).expect(s.outcome == NoRoutees and invariant)

  run watchReplyTest = begin(gather, Start)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(watch).expect(s.notices == 0)
    .then(reply).expect(s.notices == 1 and not(s.watching))
    .then(reply).expect(s.notices == 1)
    .then(watch).expect(s.notices == 2 and invariant)

  run watchTimeoutTest = begin(gather, Start)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(advance(14)).expect(s.notices == 0)
    .then(replaceClock(100)).expect(s.deadline == 101 and s.notices == 0)
    .then(advance(101)).expect(s.outcome == TimedOut and s.notices == 1)
    .then(reply).expect(s.notices == 1 and invariant)

  run unwatchBeforeTimeoutTest = begin(gather, Start)
    .then(watch)
    .then(unwatch).expect(not(s.watching))
    .then(advance(15)).expect(s.outcome == TimedOut and s.notices == 0 and invariant)

  run unwatchBeforeReplyTest = begin(gather, Start)
    .then(watch)
    .then(unwatch).expect(not(s.watching))
    .then(reply).expect(s.outcome == Replied and s.notices == 0 and invariant)

  run terminateLeavesDeadlineTest = begin(remoteRoutee, StartRemoteRoutee)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(terminate).expect(s.outcome == Pending and s.timerKey == 1 and s.replies == 0 and s.notices == 0 and invariant)
    .then(advance(14)).expect(s.outcome == Pending and invariant)
    .then(advance(15)).expect(s.outcome == TimedOut and s.replies == 1 and s.notices == 1 and invariant)
    .then(watch).expect(s.notices == 2 and invariant)

  run terminateThenReplyTest = begin(remoteRoutee, StartRemoteRoutee)
    .then(terminate).expect(s.outcome == Pending and invariant)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and s.notices == 0 and invariant)
    .then(watch).expect(s.notices == 1 and invariant)

  run terminateAfterReplyTest = begin(remoteRoutee, StartRemoteRoutee)
    .then(watch)
    .then(reply).expect(s.outcome == Replied and s.notices == 1)
    .then(terminate).expect(s.outcome == Replied and s.notices == 1 and invariant)

  run deadlineSystemEndsPendingTest = begin(remoteDeadline, StartRemoteDeadline)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(terminateDeadlineSystem).expect(s.outcome == Pending and s.timerKey == 0 and s.deadline == 0 and invariant)
    .then(advance(20)).expect(s.outcome == Pending and s.replies == 0 and s.notices == 0 and invariant)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and s.notices == 1 and invariant)
    .then(watch).expect(s.notices == 2 and invariant)

  run deadlineSystemAfterExpiryTest = begin(remoteDeadline, StartRemoteDeadline)
    .then(watch)
    .then(advance(15)).expect(s.outcome == TimedOut and s.notices == 1)
    .then(terminateDeadlineSystem).expect(s.outcome == TimedOut and s.replies == 1 and s.notices == 1 and invariant)

  run stopFromSystemTest = begin(gather, Start)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(stopFromSystem).expect(s.outcome == Stopped and s.timerKey == 0 and s.replies == 1 and s.notices == 1 and invariant)
    .then(reply).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)
    .then(advance(20)).expect(s.replies == 1 and s.notices == 1 and invariant)
    .then(stopFromSystem).expect(s.replies == 1 and s.notices == 1 and invariant)
    .then(watch).expect(s.notices == 2 and invariant)

  run stopFromContextTest = begin(remoteRoutee, StartRemoteRoutee)
    .then(watch)
    .then(stopFromContext).expect(s.outcome == Stopped and s.timerKey == 0 and s.replies == 1 and s.notices == 1 and invariant)
    .then(reply)
    .then(advance(20))
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)

  run stopReplyWithoutWatcherTest = begin(gather, Start)
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 0 and invariant)
    .then(watch).expect(s.notices == 1 and invariant)

  run stopReplyAfterTimeoutTest = begin(gather, Start)
    .then(watch)
    .then(advance(15)).expect(s.outcome == TimedOut and s.notices == 1)
    .then(stopFromContext).expect(s.outcome == TimedOut and s.replies == 1 and s.notices == 1 and invariant)
    .then(stopFromSystem).expect(s.outcome == TimedOut and s.replies == 1 and s.notices == 1 and invariant)

  run gatherReplyFailureTest = begin(gather, Start)
    .then(watch).expect(s.watching and s.notices == 0)
    .then(replyFailure).expect(s.outcome == Failed and s.timerKey == 0 and s.replies == 1 and s.notices == 1 and invariant)
    .then(advance(20)).expect(s.outcome == Failed and s.replies == 1 and s.notices == 1 and invariant)

  // Negative controls (#1907): broken transitions kept out of `step`, each
  // checked with `not(invariant)` so `quint test` proves the invariant rejects
  // double completion, misclassified Status.Failure, dropped late replies, and
  // missed watcher notices.

  action bugDoubleReply: bool =
    transition(complete(s, Replied), Reply)

  action bugDoubleFailureOverwritesReply: bool =
    transition(complete(s, Failed), ReplyFailure)

  action bugFailureAsReplied: bool =
    transition(if (s.outcome == Pending) complete(s, Replied) else lateReply(s), ReplyFailure)

  action bugDropLateAskReply: bool =
    transition(if (s.outcome == Pending) complete(s, Replied) else s, Reply)

  action bugStopSkipsWatcherNotice: bool =
    transition({ ...stop(s), notices: s.notices }, StopFromSystem)

  run bugDoubleReplyViolatesInvariantTest = begin(ask, StartAsk)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and invariant)
    .then(bugDoubleReply).expect(s.replies == 2 and not(invariant))

  run bugDoubleFailureOverwritesReplyViolatesInvariantTest = begin(ask, StartAsk)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and invariant)
    .then(bugDoubleFailureOverwritesReply).expect(s.outcome == Failed and s.replies == 2 and not(invariant))

  run bugFailureAsRepliedViolatesInvariantTest = begin(ask, StartAsk)
    .then(bugFailureAsReplied).expect(s.outcome == Replied and not(invariant))

  run bugDropLateAskReplyViolatesInvariantTest = begin(ask, StartAsk)
    .then(reply).expect(s.outcome == Replied and s.askDeadLetters == 0 and invariant)
    .then(bugDropLateAskReply).expect(s.askDeadLetters == 0 and not(invariant))

  run bugStopSkipsWatcherNoticeViolatesInvariantTest = begin(ask, StartAsk)
    .then(watch)
    .then(bugStopSkipsWatcherNotice).expect(s.outcome == Stopped and s.notices == 0 and not(invariant))
}
