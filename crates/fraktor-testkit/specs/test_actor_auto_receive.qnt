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
module test_actor_auto_receive {
  var running: bool
  var watched: bool
  var queued: int
  var deadLetters: int
  var terminated: int
  var identified: int
  var unidentified: int
  var sent: int

  action init = all {
    running' = true,
    watched' = false,
    queued' = 0,
    deadLetters' = 0,
    terminated' = 0,
    identified' = 0,
    unidentified' = 0,
    sent' = 0,
  }

  action watchTarget = all {
    running,
    not(watched),
    watched' = true,
    running' = running, queued' = queued, deadLetters' = deadLetters, terminated' = terminated,
    identified' = identified, unidentified' = unidentified, sent' = sent,
  }

  action sendMessage = all {
    sent < 4,
    sent' = sent + 1,
    queued' = if (running) queued + 1 else queued,
    deadLetters' = if (running) deadLetters else deadLetters + 1,
    running' = running, watched' = watched, terminated' = terminated,
    identified' = identified, unidentified' = unidentified,
  }

  action sendIdentify = all {
    sent < 4,
    sent' = sent + 1,
    identified' = if (running) identified + 1 else identified,
    unidentified' = if (running) unidentified else unidentified + 1,
    queued' = queued,
    running' = running, watched' = watched, deadLetters' = deadLetters, terminated' = terminated,
  }

  // The stop of a running target, whatever stops it.
  action stop = all {
    running,
    running' = false,
    deadLetters' = deadLetters + queued,
    terminated' = if (watched) terminated + 1 else terminated,
    queued' = queued, watched' = watched, identified' = identified, unidentified' = unidentified, sent' = sent,
  }

  action sendKill = stop

  action sendPoisonPill = stop

  action stopTarget = stop

  action step = any { watchTarget, sendMessage, sendIdentify, sendKill, sendPoisonPill, stopTarget }

  val lettersOnlyAfterTheStop = running implies deadLetters == 0
  val queueLeftToDeadLetters = not(running) implies deadLetters >= queued
  val watcherToldOnce = terminated == (if (watched and not(running)) 1 else 0)
  val invariant = lettersOnlyAfterTheStop and queueLeftToDeadLetters and watcherToldOnce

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
}
