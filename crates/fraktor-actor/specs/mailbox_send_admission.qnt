// #2325: a sender of a normal message puts it on the queue of a mailbox
// without the mailbox's gate, and a close drains what the queue holds.
//
// Pekko v2.0.0's `Mailbox.enqueue` takes no lock
// (actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:106); a
// closed mailbox turns a message away, and what was queued before the close
// goes to dead letters with `cleanUp` (Mailbox.scala:199-, :354-). Here a
// sender announces itself, reads whether the mailbox is closed, puts its
// message on the queue only while it is open, and retires. A close turns the
// mailbox closed, waits until every announced sender has retired, and then
// drains the queue. The announcement, the closed check, the close and the
// closer's read of the count are sequentially consistent, which the model
// takes as one step each.
//
// After each send the sender reserves the mailbox: it reads whether a run
// would have work and sets the scheduled bit, and only the reservation that
// turned the bit on hands a run out. The run takes messages while the
// mailbox is open and lowers the bit when it ends.
//
// Every sender sends one message, named after it. A message ends handled by
// the run, drained by the close, or refused to dead letters, once.
module mailbox_send_admission {
  type SenderPhase = Idle | Announced | Admitted | Pushed | Reserving | Done | Refused
  type CloserPhase = Open | Sealed | Drained
  type RunPhase = NoRun | Submitted | Running
  // Where a sender's message is.
  type Fate = Unsent | Queued | Handled | DrainedOut | DeadLetter

  pure val SENDERS = Set("s1", "s2")
  // What one announcement adds to the count, and one retirement takes off.
  pure val COUNTS = 1

  var closed: bool
  var announced: int
  var queue: List[str]
  var senders: str -> SenderPhase
  var fate: str -> Fate
  var closer: CloserPhase
  var scheduled: bool
  var runPhase: RunPhase
  var activeRuns: int

  action init = all {
    closed' = false,
    announced' = 0,
    queue' = List(),
    senders' = SENDERS.mapBy(_ => Idle),
    fate' = SENDERS.mapBy(_ => Unsent),
    closer' = Open,
    scheduled' = false,
    runPhase' = NoRun,
    activeRuns' = 0,
  }

  action unchangedRun = all { scheduled' = scheduled, runPhase' = runPhase, activeRuns' = activeRuns }
  action unchangedCloser = all { closed' = closed, closer' = closer }

  // ---- a sender ------------------------------------------------------------

  action announce(s: str): bool = all {
    senders.get(s) == Idle,
    announced' = announced + COUNTS,
    senders' = senders.set(s, Announced),
    queue' = queue, fate' = fate,
    unchangedRun, unchangedCloser,
  }

  // A closed mailbox turns the message away: the sender retires and hands it
  // to dead letters.
  action check(s: str): bool = all {
    senders.get(s) == Announced,
    if (closed) all {
      announced' = announced - COUNTS,
      senders' = senders.set(s, Refused),
      fate' = fate.set(s, DeadLetter),
    } else all {
      announced' = announced,
      senders' = senders.set(s, Admitted),
      fate' = fate,
    },
    queue' = queue,
    unchangedRun, unchangedCloser,
  }

  action push(s: str): bool = all {
    senders.get(s) == Admitted,
    queue' = queue.append(s),
    fate' = fate.set(s, Queued),
    senders' = senders.set(s, Pushed),
    announced' = announced,
    unchangedRun, unchangedCloser,
  }

  action retire(s: str): bool = all {
    senders.get(s) == Pushed,
    announced' = announced - COUNTS,
    senders' = senders.set(s, Reserving),
    queue' = queue, fate' = fate,
    unchangedRun, unchangedCloser,
  }

  // The reservation: an open mailbox whose queue holds a message, with the
  // scheduled bit down, hands out one run.
  action reserve(s: str): bool = all {
    senders.get(s) == Reserving,
    senders' = senders.set(s, Done),
    if (not(closed) and queue.length() > 0 and not(scheduled)) all {
      scheduled' = true,
      runPhase' = Submitted,
      activeRuns' = activeRuns + 1,
    } else unchangedRun,
    announced' = announced, queue' = queue, fate' = fate,
    unchangedCloser,
  }

  // ---- the run ------------------------------------------------------------

  action startRun = all {
    runPhase == Submitted,
    runPhase' = Running,
    scheduled' = scheduled, activeRuns' = activeRuns,
    announced' = announced, queue' = queue, senders' = senders, fate' = fate,
    unchangedCloser,
  }

  action takeMessage = all {
    runPhase == Running,
    not(closed),
    queue.length() > 0,
    fate' = fate.set(queue.head(), Handled),
    queue' = queue.tail(),
    announced' = announced, senders' = senders,
    unchangedRun, unchangedCloser,
  }

  action endRun = all {
    runPhase == Running,
    runPhase' = NoRun,
    scheduled' = false,
    activeRuns' = activeRuns - 1,
    announced' = announced, queue' = queue, senders' = senders, fate' = fate,
    unchangedCloser,
  }

  // ---- the close ----------------------------------------------------------

  action seal = all {
    closer == Open,
    closed' = true,
    closer' = Sealed,
    announced' = announced, queue' = queue, senders' = senders, fate' = fate,
    unchangedRun,
  }

  // The drain waits until every announced sender has retired.
  action drain = all {
    closer == Sealed,
    announced == 0,
    closer' = Drained,
    fate' = SENDERS.mapBy(s => if (fate.get(s) == Queued) DrainedOut else fate.get(s)),
    queue' = List(),
    closed' = closed,
    announced' = announced, senders' = senders,
    unchangedRun,
  }

  action step = {
    nondet s = SENDERS.oneOf()
    any { announce(s), check(s), push(s), retire(s), reserve(s), startRun, takeMessage, endRun, seal, drain }
  }

  // ---- invariants ----------------------------------------------------------

  pure def onTheWay(phase: SenderPhase): bool = phase == Announced or phase == Admitted or phase == Pushed

  pure def beforeThePush(phase: SenderPhase): bool = phase == Idle or phase == Announced or phase == Admitted

  // The count is the number of senders between their announcement and their
  // retirement.
  val announcedCounted =
    announced == SENDERS.fold(0, (n, s) => if (onTheWay(senders.get(s))) n + 1 else n)

  // No message reaches the queue after the drain.
  val nothingQueuedAfterDrain = closer == Drained implies queue.length() == 0

  // A message that left its sender is in exactly one place: the queue (as
  // many entries as queued messages), handled by the run, drained by the
  // close, or refused to dead letters; one that has not is nowhere.
  val noMessageLost = all {
    SENDERS.forall(s => beforeThePush(senders.get(s)) iff fate.get(s) == Unsent),
    SENDERS.forall(s => senders.get(s) == Refused iff fate.get(s) == DeadLetter),
    queue.length() == SENDERS.fold(0, (n, s) => if (fate.get(s) == Queued) n + 1 else n),
  }

  // A refused message never reached the queue, and the mailbox was closed.
  val refusedOnlyWhenClosed = SENDERS.exists(s => fate.get(s) == DeadLetter) implies closed

  // At most one run is handed out at a time.
  val oneRunAtATime = activeRuns <= 1 and (activeRuns == 1 iff scheduled)

  val invariant = all {
    announcedCounted,
    nothingQueuedAfterDrain,
    noMessageLost,
    refusedOnlyWhenClosed,
    oneRunAtATime,
  }

  // ---- runs ---------------------------------------------------------------

  // A sender that announced itself before the close puts its message on the
  // queue, and the drain waits for it and takes it.
  run drainWaitsForAnAnnouncedSenderTest =
    init.then(announce("s1")).then(check("s1")).then(seal)
      .then(drain).fail()

  run drainTakesTheMessageOfAnAnnouncedSenderTest =
    init.then(announce("s1")).then(check("s1")).then(seal).then(push("s1")).then(retire("s1")).then(drain)
      .expect(fate.get("s1") == DrainedOut and queue.length() == 0 and invariant)

  // A sender that announces itself after the close finds it closed.
  run aSenderAfterTheCloseIsRefusedTest =
    init.then(seal).then(announce("s2")).then(check("s2"))
      .expect(fate.get("s2") == DeadLetter and announced == 0 and invariant)

  // Two senders race to reserve; one run is handed out.
  run racingSendersHandOutOneRunTest =
    init.then(announce("s1")).then(check("s1")).then(push("s1")).then(retire("s1"))
      .then(announce("s2")).then(check("s2")).then(push("s2")).then(retire("s2"))
      .then(reserve("s1")).then(reserve("s2"))
      .expect(activeRuns == 1 and scheduled and invariant)

  // The run takes the messages in the order they reached the queue.
  run theRunTakesMessagesInOrderTest =
    init.then(announce("s1")).then(check("s1")).then(push("s1")).then(retire("s1")).then(reserve("s1"))
      .then(announce("s2")).then(check("s2")).then(push("s2")).then(retire("s2"))
      .then(startRun).then(takeMessage)
      .expect(fate.get("s1") == Handled and queue == List("s2") and invariant)

  // A closed mailbox hands its run nothing; the queued message is drained.
  run aClosedMailboxHandsTheRunNothingTest =
    init.then(announce("s1")).then(check("s1")).then(push("s1")).then(retire("s1")).then(reserve("s1"))
      .then(seal).then(startRun).then(takeMessage).fail()
}
