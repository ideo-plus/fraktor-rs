// SPDX-License-Identifier: Apache-2.0
//
// Models one top-level actor that ActorSystem.actorOf attaches below /user
// (Pekko v2.0.0 ActorSystem.scala:944-958, dungeon/Children.scala:63-66).
// The handle returns at once and the actor waits unstarted, keeping what it
// is sent (RepointableActorRef.scala:95-104). The user guardian starts it
// when it takes the Supervise in its turn (ActorCell.scala:730-733). A
// mailbox queue that throws fails the actor's initialization there instead
// of refusing the actorOf: the guardian logs the ActorInitializationException
// once and stops the actor (RepointableActorRef.scala:112-121,
// dungeon/Dispatch.scala:117-125). The checks that refuse the call itself
// (name, state, configuration) do not change and are not modelled here.

module top_level_attach {
  type Phase = Detached | Refused | Waiting | Running | Failed
  type Mode = Fixed | RefuseQueue | SkipInitFailure
  type Observation = {
    returned: bool,
    started: int,
    initFailures: int,
    terminated: bool,
    delivered: List[int],
    deadLetters: List[int],
  }

  var phase: Phase
  var queueFails: bool
  var pending: List[int]
  var obs: Observation

  pure val idle: Observation =
    { returned: false, started: 0, initFailures: 0, terminated: false, delivered: [], deadLetters: [] }

  action init = all {
    phase' = Detached,
    queueFails' = false,
    pending' = [],
    obs' = idle,
  }

  // The caller attaches the actor; `fails` says whether its queue throws.
  action attachUsing(fails: bool, mode: Mode): bool = all {
    phase == Detached,
    queueFails' = fails,
    pending' = pending,
    if (fails and mode == RefuseQueue) all {
      phase' = Refused,
      obs' = obs,
    } else all {
      phase' = Waiting,
      obs' = { ...obs, returned: true },
    },
  }

  action attachWith(fails: bool): bool = attachUsing(fails, Fixed)

  action attach = {
    nondet fails = Set(false, true).oneOf()
    attachWith(fails)
  }

  // The caller sends the next message. A live actor keeps it until the
  // system is driven; a stopped one sends it to dead letters at once.
  val nextMessage = pending.length() + obs.delivered.length() + obs.deadLetters.length() + 1

  action tell = all {
    Set(Waiting, Running, Failed).contains(phase),
    nextMessage <= 3,
    phase' = phase,
    queueFails' = queueFails,
    if (phase == Failed) all {
      pending' = pending,
      obs' = { ...obs, deadLetters: obs.deadLetters.append(nextMessage) },
    } else all {
      pending' = pending.append(nextMessage),
      obs' = obs,
    },
  }

  // The system runs until idle: the guardian takes the Supervise, the actor
  // starts or fails its initialization, and what it holds is handled.
  action driveUsing(mode: Mode): bool = all {
    Set(Waiting, Running, Failed).contains(phase),
    queueFails' = queueFails,
    pending' = [],
    match phase {
      | Waiting =>
        if (queueFails and mode != SkipInitFailure) all {
          phase' = Failed,
          obs' = { ...obs, initFailures: obs.initFailures + 1, terminated: true,
                   deadLetters: obs.deadLetters.concat(pending) },
        } else all {
          phase' = Running,
          obs' = { ...obs, started: obs.started + 1, delivered: obs.delivered.concat(pending) },
        }
      | Running => all { phase' = Running, obs' = { ...obs, delivered: obs.delivered.concat(pending) } }
      | _ => all { phase' = Failed, obs' = { ...obs, deadLetters: obs.deadLetters.concat(pending) } }
    },
  }

  action drive = driveUsing(Fixed)

  action step = any { attach, tell, drive }

  val waitsForTheGuardian = phase == Waiting implies (obs.started == 0 and obs.delivered == [] and obs.deadLetters == [])

  val queueFailureFailsInitialization = queueFails implies all {
    obs.returned,
    obs.started == 0,
    obs.delivered == [],
    phase == Waiting or (obs.initFailures == 1 and obs.terminated),
  }

  val healthyActorStartsOnce = not(queueFails) implies all {
    obs.initFailures == 0,
    not(obs.terminated),
    obs.started == (if (phase == Running) 1 else 0),
  }

  val keepsTheOrder = all {
    obs.delivered.indices().forall(i => obs.delivered[i] == i + 1),
    obs.deadLetters.indices().forall(i => obs.deadLetters[i] == i + 1),
  }

  val invariant = all {
    waitsForTheGuardian, queueFailureFailsInitialization, healthyActorStartsOnce, keepsTheOrder,
  }

  run startsInTheGuardianTurnTest =
    init.then(attachWith(false)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.started == 0 and obs.delivered == [])
      .then(drive).expect(invariant and obs.started == 1 and obs.delivered == [1])
      .then(tell)
      .then(drive).expect(invariant and obs.delivered == [1, 2])

  run queueFailureReturnsTheHandleTest =
    init.then(attachWith(true)).expect(invariant and obs.returned and obs.initFailures == 0)

  run queueFailureFailsInitializationTest =
    init.then(attachWith(true)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.initFailures == 0)
      .then(drive).expect(invariant and obs.initFailures == 1 and obs.terminated and obs.deadLetters == [1])
      .then(tell).expect(invariant and obs.deadLetters == [1, 2])
      .then(drive).expect(invariant and obs.started == 0 and obs.deadLetters == [1, 2])
}
