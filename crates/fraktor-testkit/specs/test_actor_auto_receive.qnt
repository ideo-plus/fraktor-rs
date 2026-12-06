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
  }

  action watchTarget = all {
    running,
    not(watched),
    watched' = true,
    running' = running, queued' = queued, deadLetters' = deadLetters, terminated' = terminated,
    identified' = identified, unidentified' = unidentified, sent' = sent,
    senderFailed' = senderFailed,
  }

  action sendMessage = all {
    sent < 4,
    sent' = sent + 1,
    queued' = if (running) queued + 1 else queued,
    deadLetters' = if (running) deadLetters else deadLetters + 1,
    running' = running, watched' = watched, terminated' = terminated,
    identified' = identified, unidentified' = unidentified,
    senderFailed' = senderFailed,
  }

  action sendIdentify = all {
    sent < 4,
    sent' = sent + 1,
    identified' = if (running) identified + 1 else identified,
    unidentified' = if (running) unidentified else unidentified + 1,
    queued' = queued,
    running' = running, watched' = watched, deadLetters' = deadLetters, terminated' = terminated,
    senderFailed' = senderFailed,
  }

  // The stop of a running target, whatever stops it.
  action stop = all {
    running,
    running' = false,
    deadLetters' = deadLetters + queued,
    terminated' = if (watched) terminated + 1 else terminated,
    queued' = queued, watched' = watched, identified' = identified, unidentified' = unidentified, sent' = sent,
    senderFailed' = senderFailed,
  }

  action sendKill = stop

  action sendPoisonPill = stop

  action stopTarget = stop

  action sendIdentifyFromAnotherThread = sendIdentify

  action sendKillFromAnotherThread = stop

  // Every send is spent. Nothing changes from here: the stopped target only
  // leaves later messages to dead letters, which the bound on `sent` cuts off.
  action idle = all {
    sent >= 4,
    running' = running, watched' = watched, queued' = queued, deadLetters' = deadLetters,
    terminated' = terminated, identified' = identified, unidentified' = unidentified, sent' = sent,
    senderFailed' = senderFailed,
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
    deadLetters' = deadLetters + queued + 2,
    terminated' = if (watched) terminated + 1 else terminated,
    watched' = watched, identified' = identified, unidentified' = unidentified, senderFailed' = senderFailed,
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
    deadLetters' = queued + deadLetters,
    terminated' = if (watched) terminated + 1 else terminated,
    watched' = watched, identified' = identified, unidentified' = unidentified, senderFailed' = senderFailed,
  }

  action step = any {
    watchTarget, sendMessage, sendIdentify, sendKill, sendPoisonPill, stopTarget,
    sendIdentifyFromAnotherThread, sendKillFromAnotherThread, stopWithAMessageInHand, idle,
  }

  val lettersOnlyAfterTheStop = running implies deadLetters == 0
  val queueLeftToDeadLetters = not(running) implies deadLetters >= queued
  val watcherToldOnce = terminated == (if (watched and not(running)) 1 else 0)
  val senderNeverFails = not(senderFailed)
  val invariant = lettersOnlyAfterTheStop and queueLeftToDeadLetters and watcherToldOnce and senderNeverFails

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
      .expect(not(running) and terminated == 1 and deadLetters == 3)

  run stopLeavesTheQueueToDeadLettersTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendIdentify)
      .then(stopTarget)
      .expect(not(running) and terminated == 1 and identified == 1 and deadLetters == 1)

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
      .expect(not(running) and terminated == 1 and deadLetters == 2 and not(senderFailed))

  run messageInHandGoesToDeadLettersTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(stopWithAMessageInHand)
      .then(sendMessage)
      .expect(not(running) and terminated == 1 and deadLetters == 4)

  run bugQueueIsKeptTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(stopBugKeepsTheQueue)
      .expect(not(running) and deadLetters == 0 and not(queueLeftToDeadLetters) and not(invariant))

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
}
