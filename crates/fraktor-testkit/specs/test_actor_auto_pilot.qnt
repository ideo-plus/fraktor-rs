// TestActor AutoPilot lifecycle and queue forwarding
// (crates/fraktor-testkit/src/test_kit/test_actor.rs), clean-room model from
// Pekko v2.0.0 TestKit.scala:130-142 and TestProbeSpec.scala:126-149:
//
// - `SetAutoPilot` installs a pilot in mailbox order (replacing any existing
//   pilot and dropping the previous pilot).
// - For every non-control message, `TestActor` runs the installed pilot first
//   (via `self.pilot.take()`), then consults the ignore filter, and finally
//   queues the message if not ignored.
// - Returning `KeepRunning` keeps the pilot installed; returning `NoAutoPilot`
//   removes and drops the pilot while still letting the triggering message
//   enter the queue.
// - Rust-specific abnormal transitions:
//   1. In-flight / deferred callback & re-entrancy: a pilot that sends a
//      follow-up message to the probe itself inside `run()` does not deadlock
//      or alias `self.pilot`; the triggering message is queued first and the
//      follow-up message is handled on the next mailbox turn.
//   2. Unexecuted Drop: replacing a pilot, returning `NoAutoPilot`, or
//      stopping the probe drops the installed pilot exactly once
//      (`installedPilots == droppedPilots + activePilots`).
module test_actor_auto_pilot {
  // 0 = None, 1 = PilotA, 2 = PilotB
  pure val PILOT_NONE = 0
  pure val PILOT_A = 1
  pure val PILOT_B = 2

  var running: bool
  var pilotKind: int
  var ignoreFiltered: bool
  var sent: int
  var ignoredMessages: int
  var queued: List[str]
  var forwardedA: List[str]
  var forwardedB: List[str]
  var installedPilots: int
  var droppedPilots: int
  var expectedPilotKind: int
  var ops: int

  action init = all {
    running' = true,
    pilotKind' = PILOT_NONE,
    ignoreFiltered' = false,
    sent' = 0,
    ignoredMessages' = 0,
    queued' = [],
    forwardedA' = [],
    forwardedB' = [],
    installedPilots' = 0,
    droppedPilots' = 0,
    expectedPilotKind' = PILOT_NONE,
    ops' = 0,
  }

  action installPilot(kind: int): bool = all {
    running,
    kind == PILOT_A or kind == PILOT_B,
    ops < 8,
    val hadPilot = pilotKind != PILOT_NONE
    all {
      pilotKind' = kind,
      installedPilots' = installedPilots + 1,
      droppedPilots' = if (hadPilot) droppedPilots + 1 else droppedPilots,
      running' = running,
      ignoreFiltered' = ignoreFiltered,
      sent' = sent,
      ignoredMessages' = ignoredMessages,
      queued' = queued,
      forwardedA' = forwardedA,
      forwardedB' = forwardedB,
      expectedPilotKind' = kind,
      ops' = ops + 1,
    }
  }

  action setIgnoreFilter(active: bool): bool = all {
    running,
    ops < 8,
    ignoreFiltered' = active,
    running' = running,
    pilotKind' = pilotKind,
    sent' = sent,
    ignoredMessages' = ignoredMessages,
    queued' = queued,
    forwardedA' = forwardedA,
    forwardedB' = forwardedB,
    installedPilots' = installedPilots,
    droppedPilots' = droppedPilots,
    expectedPilotKind' = expectedPilotKind,
    ops' = ops + 1,
  }

  // Plain message: pilot forwards (if active), message enters queue unless ignored.
  action sendPlain(ignored: bool): bool = all {
    running,
    ops < 8,
    not(ignored) or ignoreFiltered,
    val payload = if (ignored) "ignored" else "plain"
    all {
      sent' = sent + 1,
      ignoredMessages' = if (ignored) ignoredMessages + 1 else ignoredMessages,
      queued' = if (ignored) queued else queued.append(payload),
      forwardedA' = if (pilotKind == PILOT_A) forwardedA.append(payload) else forwardedA,
      forwardedB' = if (pilotKind == PILOT_B) forwardedB.append(payload) else forwardedB,
      running' = running,
      pilotKind' = pilotKind,
      ignoreFiltered' = ignoreFiltered,
      installedPilots' = installedPilots,
      droppedPilots' = droppedPilots,
      expectedPilotKind' = expectedPilotKind,
      ops' = ops + 1,
    }
  }

  // Stop message for the active pilot: pilot returns NoAutoPilot (does not
  // forward, drops itself), and the message still enters the queue.
  action sendStopToPilot = all {
    running,
    pilotKind != PILOT_NONE,
    ops < 8,
    sent' = sent + 1,
    ignoredMessages' = ignoredMessages,
    queued' = queued.append("stop-pilot"),
    pilotKind' = PILOT_NONE,
    droppedPilots' = droppedPilots + 1,
    running' = running,
    ignoreFiltered' = ignoreFiltered,
    forwardedA' = forwardedA,
    forwardedB' = forwardedB,
    installedPilots' = installedPilots,
    expectedPilotKind' = PILOT_NONE,
    ops' = ops + 1,
  }

  // Rust abnormal transitions 1 & 3 (in-flight deferred / callback re-entrancy):
  // active pilot sends a follow-up message to the probe itself inside `run()`
  // and returns KeepRunning. Both the triggering message and the follow-up
  // enter the queue, and the pilot forwards both turns.
  action sendTriggerSelfMessage = all {
    running,
    pilotKind != PILOT_NONE,
    ops < 8,
    val messages = ["trigger-self", "self-followup"]
    all {
      sent' = sent + 2,
      ignoredMessages' = ignoredMessages,
      queued' = queued.concat(messages),
      forwardedA' = if (pilotKind == PILOT_A) forwardedA.concat(messages) else forwardedA,
      forwardedB' = if (pilotKind == PILOT_B) forwardedB.concat(messages) else forwardedB,
      running' = running,
      pilotKind' = pilotKind,
      ignoreFiltered' = ignoreFiltered,
      installedPilots' = installedPilots,
      droppedPilots' = droppedPilots,
      expectedPilotKind' = expectedPilotKind,
      ops' = ops + 1,
    }
  }

  // Rust abnormal transition 2 (Drop): stopping the probe drops any active pilot.
  action stopProbe = all {
    running,
    ops < 8,
    val hadPilot = pilotKind != PILOT_NONE
    all {
      running' = false,
      pilotKind' = PILOT_NONE,
      droppedPilots' = if (hadPilot) droppedPilots + 1 else droppedPilots,
      ignoreFiltered' = ignoreFiltered,
      sent' = sent,
      ignoredMessages' = ignoredMessages,
      queued' = queued,
      forwardedA' = forwardedA,
      forwardedB' = forwardedB,
      installedPilots' = installedPilots,
      expectedPilotKind' = PILOT_NONE,
      ops' = ops + 1,
    }
  }

  action idle = all {
    ops >= 8 or not(running),
    running' = running,
    pilotKind' = pilotKind,
    ignoreFiltered' = ignoreFiltered,
    sent' = sent,
    ignoredMessages' = ignoredMessages,
    queued' = queued,
    forwardedA' = forwardedA,
    forwardedB' = forwardedB,
    installedPilots' = installedPilots,
    droppedPilots' = droppedPilots,
    expectedPilotKind' = expectedPilotKind,
    ops' = ops,
  }

  action sendAfterStop = all { not(running), idle }

  action step = any {
    installPilot(PILOT_A),
    installPilot(PILOT_B),
    setIgnoreFilter(true),
    setIgnoreFilter(false),
    sendPlain(false),
    sendPlain(true),
    sendStopToPilot,
    sendTriggerSelfMessage,
    stopProbe,
    idle,
  }

  val activePilots = if (pilotKind == PILOT_NONE) 0 else 1
  val pilotDropAccounting = installedPilots == droppedPilots + activePilots
  val pilotActivityMatchesContract = pilotKind == expectedPilotKind
  val noPilotWhenStopped = not(running) implies pilotKind == PILOT_NONE
  val forwardedWithinSent = forwardedA.length() + forwardedB.length() <= sent
  val queuedMatchesFilter = queued.length() == sent - ignoredMessages

  val invariant =
    pilotDropAccounting
      and pilotActivityMatchesContract
      and noPilotWhenStopped
      and forwardedWithinSent
      and queuedMatchesFilter

  // Pekko TestProbeSpec.scala:126 ("have an AutoPilot")
  run haveAnAutoPilotTest =
    init
      .then(installPilot(PILOT_A))
      .then(sendPlain(false))
      .then(sendPlain(false))
      .then(sendStopToPilot)
      .then(sendPlain(false))
      .expect(pilotKind == PILOT_NONE and forwardedA == ["plain", "plain"]
        and queued == ["plain", "plain", "stop-pilot", "plain"] and droppedPilots == 1 and invariant)

  // Replacing an active pilot drops the old one and routes subsequent messages to the new pilot.
  run replaceAutoPilotTest =
    init
      .then(installPilot(PILOT_A))
      .then(sendPlain(false))
      .then(installPilot(PILOT_B))
      .then(sendPlain(false))
      .then(sendStopToPilot)
      .expect(pilotKind == PILOT_NONE and forwardedA == ["plain"] and forwardedB == ["plain"]
        and queued == ["plain", "plain", "stop-pilot"] and installedPilots == 2 and droppedPilots == 2 and invariant)

  // Pilot runs before ignore filter: ignored message is forwarded by pilot, not queued.
  run pilotRunsBeforeIgnoreFilterTest =
    init
      .then(installPilot(PILOT_A))
      .then(setIgnoreFilter(true))
      .then(sendPlain(true))
      .then(sendPlain(false))
      .expect(forwardedA == ["ignored", "plain"] and queued == ["plain"] and invariant)

  // Rust abnormal transitions 1 & 3: pilot sends a follow-up to self inside run().
  run pilotSelfSendReentrancyTest =
    init
      .then(installPilot(PILOT_A))
      .then(sendTriggerSelfMessage)
      .then(sendStopToPilot)
      .expect(pilotKind == PILOT_NONE and forwardedA == ["trigger-self", "self-followup"]
        and queued == ["trigger-self", "self-followup", "stop-pilot"] and droppedPilots == 1 and invariant)

  // Rust abnormal transition 2: stopping the probe drops the installed pilot.
  run stopProbeDropsActivePilotTest =
    init
      .then(installPilot(PILOT_A))
      .then(sendPlain(false))
      .then(stopProbe)
      .then(sendAfterStop)
      .expect(not(running) and pilotKind == PILOT_NONE and installedPilots == 1 and droppedPilots == 1
        and forwardedA == ["plain"] and queued == ["plain"] and invariant)
}
