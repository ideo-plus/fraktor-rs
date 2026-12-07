// The messages a test actor receives by itself, and the queue it leaves to
// dead letters when it stops (#1192), from Pekko v2.0.0 only. A test probe's
// ref is the plain `TestActor` of `TestKit.scala:117-150`, started by
// `systemActorOf` (`:188-198`), so `ActorCell.autoReceiveMessage`
// (`ActorCell.scala:587-599`) handles `Kill`, `PoisonPill`, and `Identify`
// before `TestActor.receive` sees them: none of them enters the queue.
//
// `Identify` to a running target is answered with an `ActorIdentity` naming
// the target; to a stopped one, by dead letters with an `ActorIdentity` naming
// no actor (`EmptyLocalActorRef.specialHandle`). `Kill` throws
// `ActorKilledException`, which the system guardian's default decider stops
// (`FaultHandling.scala:218-220`); `PoisonPill` and `ActorSystem.stop` stop the
// target too. Once it stops, `TestActor.postStop` (`TestKit.scala:144-149`)
// sends each message left in its queue to dead letters, and a watcher that
// watches it holds one Terminated for it. A plain message to a stopped target
// goes to dead letters directly.
//
// The observer sends every message, watches the target, and listens to the
// dead letters addressed to the target.
//
// `Identify` and `Kill` may come from a thread that is not driving the system
// while another thread drives it (#1257). In Pekko they still go to the
// target's mailbox, so the sender never fails, the identity comes back and the
// target stops as with a message sent from the driving thread.
//
// The target may stop while it handles a message, with another message
// waiting behind it in its mailbox (#1257). In Pekko `postStop` runs once
// `receive` has returned, so the message in hand is in the queue and goes to
// dead letters with it, and the message behind it is left in the mailbox of a
// stopped actor, which goes to dead letters too.
//
// Both reach dead letters before the watcher's Terminated (#1213):
// `FaultHandling.finishTerminate` (`dungeon/FaultHandling.scala:247-269`) runs
// `postStop`, then detaches the mailbox, whose clean-up sends what is left to
// dead letters, and only then tells the watchers. `lettersBeforeTerminated` is
// the number of dead letters the observer holds when the Terminated reaches
// it. A `Kill` stops the target through its supervisor, the system guardian,
// whose `logFailure` (`FaultHandling.scala:404-422`) publishes an `Error`
// ("Kill") from the target's path; `killErrors` counts them. No other stop
// logs one.
module test_actor_auto_receive {
  var running: bool
  var watched: bool
  var queued: int
  var deadLetters: int
  var terminated: int
  var identified: int
  var unidentified: int
  var sent: int
  var senderFailed: bool
  var lettersBeforeTerminated: int
  var killErrors: int
  var stoppedByKill: bool
  var liveIdentifies: int
  var stoppedIdentifies: int
  var autoPilotActive: bool
  var autoPilotHandled: int
  var expectedAutoPilotHandled: int
  var spawnedChildren: int
  var supervisedChildren: int
  var expectedSupervisedChildren: int
  var expectedQueued: int

  action init = all {
    running' = true,
    watched' = false,
    queued' = 0,
    deadLetters' = 0,
    terminated' = 0,
    identified' = 0,
    unidentified' = 0,
    sent' = 0,
    senderFailed' = false,
    lettersBeforeTerminated' = 0,
    killErrors' = 0,
    stoppedByKill' = false,
    liveIdentifies' = 0,
    stoppedIdentifies' = 0,
    autoPilotActive' = false,
    autoPilotHandled' = 0,
    expectedAutoPilotHandled' = 0,
    spawnedChildren' = 0,
    supervisedChildren' = 0,
    expectedSupervisedChildren' = 0,
    expectedQueued' = 0,
  }

  action watchTarget = all {
    running,
    not(watched),
    watched' = true,
    running' = running, queued' = queued, deadLetters' = deadLetters, terminated' = terminated,
    identified' = identified, unidentified' = unidentified, sent' = sent,
    senderFailed' = senderFailed,
    lettersBeforeTerminated' = lettersBeforeTerminated, killErrors' = killErrors,
    stoppedByKill' = stoppedByKill, liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren, expectedQueued' = expectedQueued,
  }

  action sendMessage = all {
    sent < 4,
    sent' = sent + 1,
    queued' = if (running) queued + 1 else queued,
    expectedQueued' = if (running) expectedQueued + 1 else expectedQueued,
    deadLetters' = if (running) deadLetters else deadLetters + 1,
    autoPilotHandled' = if (running and autoPilotActive) autoPilotHandled + 1 else autoPilotHandled,
    expectedAutoPilotHandled' = if (running and autoPilotActive) expectedAutoPilotHandled + 1 else expectedAutoPilotHandled,
    running' = running, watched' = watched, terminated' = terminated,
    identified' = identified, unidentified' = unidentified,
    senderFailed' = senderFailed,
    lettersBeforeTerminated' = lettersBeforeTerminated, killErrors' = killErrors,
    stoppedByKill' = stoppedByKill, liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren,
  }

  action sendIdentify = all {
    sent < 4,
    sent' = sent + 1,
    identified' = if (running) identified + 1 else identified,
    unidentified' = if (running) unidentified else unidentified + 1,
    liveIdentifies' = if (running) liveIdentifies + 1 else liveIdentifies,
    stoppedIdentifies' = if (running) stoppedIdentifies else stoppedIdentifies + 1,
    queued' = queued,
    running' = running, watched' = watched, deadLetters' = deadLetters, terminated' = terminated,
    senderFailed' = senderFailed,
    lettersBeforeTerminated' = lettersBeforeTerminated, killErrors' = killErrors,
    stoppedByKill' = stoppedByKill,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren, expectedQueued' = expectedQueued,
  }

  // TestKit.scala:130: SetAutoPilot installs an AutoPilot without entering the queue.
  action setAutoPilot = all {
    running,
    not(autoPilotActive),
    autoPilotActive' = true,
    running' = running, watched' = watched, queued' = queued, deadLetters' = deadLetters,
    terminated' = terminated, identified' = identified, unidentified' = unidentified, sent' = sent,
    senderFailed' = senderFailed, lettersBeforeTerminated' = lettersBeforeTerminated,
    killErrors' = killErrors, stoppedByKill' = stoppedByKill,
    liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotHandled' = autoPilotHandled, expectedAutoPilotHandled' = expectedAutoPilotHandled,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren, expectedQueued' = expectedQueued,
  }

  // TestKit.scala:136-141, TestProbeSpec.scala:126-149: an AutoPilot returns NoAutoPilot
  // on a stop message, still letting the message enter the queue, and stops handling later ones.
  action sendAutoPilotStop = all {
    running,
    autoPilotActive,
    sent < 4,
    sent' = sent + 1,
    queued' = queued + 1,
    expectedQueued' = expectedQueued + 1,
    autoPilotActive' = false,
    autoPilotHandled' = autoPilotHandled + 1,
    expectedAutoPilotHandled' = expectedAutoPilotHandled + 1,
    running' = running, watched' = watched, deadLetters' = deadLetters, terminated' = terminated,
    identified' = identified, unidentified' = unidentified, senderFailed' = senderFailed,
    lettersBeforeTerminated' = lettersBeforeTerminated, killErrors' = killErrors,
    stoppedByKill' = stoppedByKill, liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren,
  }

  // TestKit.scala:131-134,884-916, TestProbeSpec.scala:59-91: childActorOf spawns a child,
  // optionally registers a supervisor strategy, and consumes the returned child ref.
  action spawnChild(withStrategy: bool): bool = all {
    running,
    sent < 4,
    sent' = sent + 1,
    spawnedChildren' = spawnedChildren + 1,
    supervisedChildren' = if (withStrategy) supervisedChildren + 1 else supervisedChildren,
    expectedSupervisedChildren' = if (withStrategy) expectedSupervisedChildren + 1 else expectedSupervisedChildren,
    queued' = queued, expectedQueued' = expectedQueued,
    running' = running, watched' = watched, deadLetters' = deadLetters, terminated' = terminated,
    identified' = identified, unidentified' = unidentified, senderFailed' = senderFailed,
    lettersBeforeTerminated' = lettersBeforeTerminated, killErrors' = killErrors,
    stoppedByKill' = stoppedByKill, liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
  }

  // The stop of a running target, which logs `errors` failures on its way.
  action stopLogging(errors: int, byKill: bool): bool = all {
    running,
    running' = false,
    deadLetters' = deadLetters + queued,
    terminated' = if (watched) terminated + 1 else terminated,
    lettersBeforeTerminated' = if (watched) deadLetters + queued else 0,
    killErrors' = killErrors + errors,
    stoppedByKill' = byKill,
    queued' = queued, watched' = watched, identified' = identified, unidentified' = unidentified, sent' = sent,
    senderFailed' = senderFailed,
    liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren, expectedQueued' = expectedQueued,
  }

  // The stop of a running target that does not fail it.
  action stop = stopLogging(0, false)

  action sendKill = stopLogging(1, true)

  action sendPoisonPill = stop

  action stopTarget = stop

  action sendIdentifyFromAnotherThread = sendIdentify

  action sendKillFromAnotherThread = stopLogging(1, true)

  // Every send is spent. Nothing changes from here: the stopped target only
  // leaves later messages to dead letters, which the bound on `sent` cuts off.
  action idle = all {
    sent >= 4,
    running' = running, watched' = watched, queued' = queued, deadLetters' = deadLetters,
    terminated' = terminated, identified' = identified, unidentified' = unidentified, sent' = sent,
    senderFailed' = senderFailed,
    lettersBeforeTerminated' = lettersBeforeTerminated, killErrors' = killErrors,
    stoppedByKill' = stoppedByKill, liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren, expectedQueued' = expectedQueued,
  }

  // A message reaches the running target, which stops while it handles it,
  // after a second message has been sent to it. The message in hand enters
  // the queue once the handling returns; both reach dead letters.
  action stopWithAMessageInHand = all {
    running,
    sent < 4,
    sent' = sent + 1,
    running' = false,
    queued' = queued + 1,
    expectedQueued' = expectedQueued + 1,
    deadLetters' = deadLetters + queued + 2,
    terminated' = if (watched) terminated + 1 else terminated,
    lettersBeforeTerminated' = if (watched) deadLetters + queued + 2 else 0,
    watched' = watched, identified' = identified, unidentified' = unidentified, senderFailed' = senderFailed,
    killErrors' = killErrors, stoppedByKill' = false,
    liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren,
  }

  // The behavior before #1192: the stopped target keeps its queue from dead
  // letters.
  action stopBugKeepsTheQueue = all {
    running,
    running' = false,
    terminated' = if (watched) terminated + 1 else terminated,
    deadLetters' = deadLetters,
    queued' = queued, watched' = watched, identified' = identified, unidentified' = unidentified, sent' = sent,
    senderFailed' = senderFailed,
    lettersBeforeTerminated' = if (watched) deadLetters else 0, killErrors' = killErrors,
    stoppedByKill' = false, liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren, expectedQueued' = expectedQueued,
  }

  // The first form of #1192 (#1257): a sender that does not drive the system
  // enters it while another thread drives it and fails; the target neither
  // answers nor stops.
  action sendFromAnotherThreadBugSenderFails = all {
    sent < 4,
    sent' = sent + 1,
    senderFailed' = true,
    running' = running, watched' = watched, queued' = queued, deadLetters' = deadLetters,
    terminated' = terminated, identified' = identified, unidentified' = unidentified,
    lettersBeforeTerminated' = lettersBeforeTerminated, killErrors' = killErrors,
    stoppedByKill' = stoppedByKill, liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren, expectedQueued' = expectedQueued,
  }

  // The first form of #1192 (#1257): the message in hand enters the queue
  // after the stop took its copy, and the message behind it stays pending;
  // neither reaches dead letters.
  action stopWithAMessageInHandBugKeepsIt = all {
    running,
    sent < 4,
    sent' = sent + 1,
    running' = false,
    queued' = queued + 1,
    expectedQueued' = expectedQueued + 1,
    deadLetters' = queued + deadLetters,
    terminated' = if (watched) terminated + 1 else terminated,
    lettersBeforeTerminated' = if (watched) queued + deadLetters else 0,
    watched' = watched, identified' = identified, unidentified' = unidentified, senderFailed' = senderFailed,
    killErrors' = killErrors, stoppedByKill' = false,
    liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren,
  }

  // #1850: Kill stops without logging Error("Kill").
  action sendKillBugSilent = stopLogging(0, true)

  // #1850: Identify to a running target does not answer with ActorIdentity.
  action sendIdentifyBugNoReply = all {
    sent < 4,
    sent' = sent + 1,
    identified' = identified,
    unidentified' = if (running) unidentified else unidentified + 1,
    liveIdentifies' = if (running) liveIdentifies + 1 else liveIdentifies,
    stoppedIdentifies' = if (running) stoppedIdentifies else stoppedIdentifies + 1,
    queued' = queued,
    running' = running, watched' = watched, deadLetters' = deadLetters, terminated' = terminated,
    senderFailed' = senderFailed, lettersBeforeTerminated' = lettersBeforeTerminated,
    killErrors' = killErrors, stoppedByKill' = stoppedByKill,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren, expectedQueued' = expectedQueued,
  }

  // #1851: AutoPilot keeps running even after returning NoAutoPilot.
  action sendMessageBugAutoPilotContinues = all {
    running,
    not(autoPilotActive),
    sent < 4,
    sent' = sent + 1,
    queued' = queued + 1,
    expectedQueued' = expectedQueued + 1,
    autoPilotHandled' = autoPilotHandled + 1,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
    running' = running, watched' = watched, deadLetters' = deadLetters, terminated' = terminated,
    identified' = identified, unidentified' = unidentified, senderFailed' = senderFailed,
    lettersBeforeTerminated' = lettersBeforeTerminated, killErrors' = killErrors,
    stoppedByKill' = stoppedByKill, liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren,
  }

  // #1851: Spawn ignores the supplied supervisor strategy.
  action spawnChildBugIgnoresStrategy = all {
    running,
    sent < 4,
    sent' = sent + 1,
    queued' = queued,
    expectedQueued' = expectedQueued,
    spawnedChildren' = spawnedChildren + 1,
    supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren + 1,
    running' = running, watched' = watched, deadLetters' = deadLetters, terminated' = terminated,
    identified' = identified, unidentified' = unidentified, senderFailed' = senderFailed,
    lettersBeforeTerminated' = lettersBeforeTerminated, killErrors' = killErrors,
    stoppedByKill' = stoppedByKill, liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
  }

  action step = any {
    watchTarget, sendMessage, sendIdentify, setAutoPilot, sendAutoPilotStop,
    spawnChild(true), spawnChild(false),
    sendKill, sendPoisonPill, stopTarget,
    sendIdentifyFromAnotherThread, sendKillFromAnotherThread, stopWithAMessageInHand, idle,
  }

  val lettersOnlyAfterTheStop = running implies deadLetters == 0
  val queueLeftToDeadLetters = not(running) implies deadLetters >= queued
  val watcherToldOnce = terminated == (if (watched and not(running)) 1 else 0)
  val senderNeverFails = not(senderFailed)
  val queueBeforeTerminated = terminated > 0 implies lettersBeforeTerminated >= queued
  val killLogsOneError = killErrors == (if (stoppedByKill) 1 else 0)
  val identifyAnswered = identified == liveIdentifies and unidentified == stoppedIdentifies
  val queueMatchesContract = queued == expectedQueued
  val autoPilotMatchesContract = autoPilotHandled == expectedAutoPilotHandled
  val supervisedMatchesContract =
    supervisedChildren == expectedSupervisedChildren and supervisedChildren <= spawnedChildren
  val invariant =
    lettersOnlyAfterTheStop and queueLeftToDeadLetters and watcherToldOnce and senderNeverFails
      and queueBeforeTerminated and killLogsOneError and identifyAnswered
      and queueMatchesContract and autoPilotMatchesContract and supervisedMatchesContract

  run identifyIsAnsweredByTheTargetTest =
    init
      .then(sendIdentify)
      .then(sendMessage)
      .then(sendPoisonPill)
      .then(sendIdentify)
      .expect(not(running) and identified == 1 and unidentified == 1 and deadLetters == 1)

  run killStopsTheWatchedTargetTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendMessage)
      .then(sendKill)
      .then(sendMessage)
      .expect(not(running) and terminated == 1 and deadLetters == 3 and lettersBeforeTerminated == 2 and killErrors == 1)

  run stopLeavesTheQueueToDeadLettersTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendIdentify)
      .then(stopTarget)
      .expect(not(running) and terminated == 1 and identified == 1 and deadLetters == 1 and lettersBeforeTerminated == 1 and killErrors == 0)

  run identifyFromAnotherThreadIsAnsweredTest =
    init
      .then(sendMessage)
      .then(sendIdentifyFromAnotherThread)
      .then(sendMessage)
      .expect(running and identified == 1 and deadLetters == 0 and not(senderFailed))

  run killFromAnotherThreadStopsTheWatchedTargetTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendKillFromAnotherThread)
      .then(sendMessage)
      .expect(not(running) and terminated == 1 and deadLetters == 2 and lettersBeforeTerminated == 1 and killErrors == 1 and not(senderFailed))

  run messageInHandGoesToDeadLettersTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(stopWithAMessageInHand)
      .then(sendMessage)
      .expect(not(running) and terminated == 1 and deadLetters == 4 and lettersBeforeTerminated == 3)

  // The behavior before #1213: the function reference that stood for the
  // test actor told its watchers before it sent its queue to dead letters.
  action stopBugTerminatedFirst = all {
    running,
    running' = false,
    deadLetters' = queued + deadLetters,
    terminated' = if (watched) terminated + 1 else terminated,
    lettersBeforeTerminated' = if (watched) deadLetters else 0,
    killErrors' = killErrors,
    stoppedByKill' = false, liveIdentifies' = liveIdentifies, stoppedIdentifies' = stoppedIdentifies,
    autoPilotActive' = autoPilotActive, autoPilotHandled' = autoPilotHandled,
    expectedAutoPilotHandled' = expectedAutoPilotHandled,
    spawnedChildren' = spawnedChildren, supervisedChildren' = supervisedChildren,
    expectedSupervisedChildren' = expectedSupervisedChildren, expectedQueued' = expectedQueued,
    queued' = queued, watched' = watched, identified' = identified, unidentified' = unidentified, sent' = sent,
    senderFailed' = senderFailed,
  }

  run autoPilotChainsUntilNoAutoPilotTest =
    init
      .then(setAutoPilot)
      .then(sendMessage)
      .then(sendAutoPilotStop)
      .then(sendMessage)
      .expect(running and not(autoPilotActive) and autoPilotHandled == 2 and queued == 3 and invariant)

  run spawnChildWithStrategyTest =
    init
      .then(spawnChild(true))
      .then(spawnChild(false))
      .expect(running and spawnedChildren == 2 and supervisedChildren == 1 and queued == 0 and invariant)

  run bugTerminatedFirstTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(stopBugTerminatedFirst)
      .expect(not(running) and deadLetters == 1 and lettersBeforeTerminated == 0 and not(queueBeforeTerminated) and not(invariant))

  run bugQueueIsKeptTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(stopBugKeepsTheQueue)
      .expect(not(running) and deadLetters == 0 and not(queueLeftToDeadLetters) and not(queueBeforeTerminated) and not(invariant))

  run bugSenderEntersTheSystemTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendFromAnotherThreadBugSenderFails)
      .expect(running and senderFailed and terminated == 0 and not(senderNeverFails) and not(invariant))

  run bugMessageInHandIsKeptTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(stopWithAMessageInHandBugKeepsIt)
      .expect(not(running) and deadLetters == 1 and not(queueLeftToDeadLetters) and not(invariant))

  run bugKillIsSilentTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendKillBugSilent)
      .expect(not(running) and stoppedByKill and killErrors == 0 and not(killLogsOneError) and not(invariant))

  run bugIdentifyNoReplyTest =
    init
      .then(sendIdentifyBugNoReply)
      .expect(running and liveIdentifies == 1 and identified == 0 and not(identifyAnswered) and not(invariant))

  run bugAutoPilotContinuesAfterStopTest =
    init
      .then(setAutoPilot)
      .then(sendAutoPilotStop)
      .then(sendMessageBugAutoPilotContinues)
      .expect(running and not(autoPilotActive) and autoPilotHandled == 2 and not(autoPilotMatchesContract) and not(invariant))

  run bugSpawnIgnoresStrategyTest =
    init
      .then(spawnChildBugIgnoresStrategy)
      .expect(running and spawnedChildren == 1 and supervisedChildren == 0 and not(supervisedMatchesContract) and not(invariant))
}
