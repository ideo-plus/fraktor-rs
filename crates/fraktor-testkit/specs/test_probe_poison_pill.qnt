// The stop of a test probe by PoisonPill (#1166), from Pekko v2.0.0 only:
// `ActorCell.autoReceiveMessage` stops the actor on `PoisonPill`
// (`ActorCell.scala:587-599`), and a test probe's ref is the plain
// `TestActor` of `TestKit.scala:117-150`, started by `systemActorOf`
// (`:188-198`). The pill never reaches `TestActor.receive`, so it never
// enters the probe's queue.
//
// A watcher probe may watch the target probe while the target runs. A plain
// message to a running target enters its queue; to a stopped one it goes to
// dead letters and the queue does not change. The first PoisonPill stops the
// target, and a watcher that watches it then holds one Terminated for it. A
// later pill reaches a stopped target and changes nothing.
//
// `sendPoisonPillBugQueuesPill` is the behavior before #1166: the pill is
// queued as a message and the target keeps running. It is not a `step`.
module test_probe_poison_pill {
  var running: bool
  var watched: bool
  var queued: int
  var pillQueued: bool
  var terminated: int
  var pills: int

  action init = all {
    running' = true,
    watched' = false,
    queued' = 0,
    pillQueued' = false,
    terminated' = 0,
    pills' = 0,
  }

  action watchTarget = all {
    running,
    not(watched),
    watched' = true,
    running' = running, queued' = queued, pillQueued' = pillQueued, terminated' = terminated, pills' = pills,
  }

  action sendMessage = all {
    queued < 3,
    queued' = if (running) queued + 1 else queued,
    running' = running, watched' = watched, pillQueued' = pillQueued, terminated' = terminated, pills' = pills,
  }

  action sendPoisonPill = all {
    pills < 2,
    pills' = pills + 1,
    running' = false,
    terminated' = if (running and watched) terminated + 1 else terminated,
    pillQueued' = pillQueued,
    watched' = watched, queued' = queued,
  }

  action sendPoisonPillBugQueuesPill = all {
    pills < 2,
    pills' = pills + 1,
    pillQueued' = (pillQueued or running),
    running' = running, watched' = watched, queued' = queued, terminated' = terminated,
  }

  action step = any { watchTarget, sendMessage, sendPoisonPill }

  val pillNeverQueued = not(pillQueued)
  val stoppedByTheFirstPill = pills > 0 implies not(running)
  val watcherToldOnce = terminated == (if (watched and not(running)) 1 else 0)
  val invariant = pillNeverQueued and stoppedByTheFirstPill and watcherToldOnce

  run poisonPillStopsTheWatchedProbeTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendPoisonPill)
      .then(sendMessage)
      .then(sendPoisonPill)
      .expect(not(running) and queued == 1 and terminated == 1 and not(pillQueued))

  run poisonPillStopsAnUnwatchedProbeTest =
    init
      .then(sendPoisonPill)
      .then(sendMessage)
      .expect(not(running) and queued == 0 and terminated == 0)

  run bugPillIsAMessageTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendPoisonPillBugQueuesPill)
      .expect(running and pillQueued and terminated == 0 and not(pillNeverQueued) and not(stoppedByTheFirstPill) and not(invariant))
}
