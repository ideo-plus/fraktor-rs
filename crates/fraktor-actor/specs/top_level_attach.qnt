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
// dungeon/Dispatch.scala:117-125). A pool creates its routees when the
// guardian starts its head (routing/RoutedActorCell.scala:114-128), outside
// that catchFailures, so a refused routee fails the guardian itself and the
// root guardian shuts the system down (ActorRefProvider.scala:525-529).
// The queue the actor's own mailbox type names is built in that turn too,
// by newCell, and what was kept moves into it (UnstartedCell.replaceWith,
// RepointableActorRef.scala:211-238); `queueBuilt` counts those builds for
// an actor that is not a pool.
// systemActorOf attaches the actor below /system in the same way
// (ActorSystem.scala:941-942), so the system guardian's turn behaves alike;
// the `attachSystem*` actions name that entry for the replay. The checks
// that refuse the call itself (name, state, configuration) do not change and
// are not modelled here.

module top_level_attach {
  type Phase = Detached | Refused | Waiting | Running | Failed | Down
  type Mode = Fixed | RefuseQueue | SkipInitFailure | RefusePool | BuildAtAttach
  type Observation = {
    returned: bool,
    started: int,
    initFailures: int,
    terminated: bool,
    delivered: List[int],
    deadLetters: List[int],
    systemDown: bool,
    queueBuilt: int,
  }

  var phase: Phase
  var queueFails: bool
  var routeeRefused: bool
  var pooled: bool
  var pending: List[int]
  var obs: Observation

  pure val idle: Observation =
    {
      returned: false, started: 0, initFailures: 0, terminated: false, delivered: [], deadLetters: [], systemDown: false,
      queueBuilt: 0,
    }

  action init = all {
    phase' = Detached,
    queueFails' = false,
    routeeRefused' = false,
    pooled' = false,
    pending' = [],
    obs' = idle,
  }

  // The caller attaches the actor; `fails` says whether its queue throws.
  action attachUsing(fails: bool, mode: Mode): bool = all {
    phase == Detached,
    queueFails' = fails,
    routeeRefused' = false,
    pooled' = false,
    pending' = pending,
    if (fails and mode == RefuseQueue) all {
      phase' = Refused,
      obs' = { ...obs, queueBuilt: 1 },
    } else all {
      phase' = Waiting,
      obs' = { ...obs, returned: true, queueBuilt: if (mode == BuildAtAttach) 1 else 0 },
    },
  }

  action attachWith(fails: bool): bool = attachUsing(fails, Fixed)

  // systemActorOf attaches the actor below /system.
  action attachSystemUsing(fails: bool, mode: Mode): bool = attachUsing(fails, mode)

  action attachSystemWith(fails: bool): bool = attachSystemUsing(fails, Fixed)

  // The caller attaches a pool of one routee; `refused` says whether the
  // deployment for the routee's path is refused.
  action attachPoolUsing(refused: bool, mode: Mode): bool = all {
    phase == Detached,
    queueFails' = false,
    routeeRefused' = refused,
    pooled' = true,
    pending' = pending,
    if (refused and mode == RefusePool) all {
      phase' = Refused,
      obs' = obs,
    } else all {
      phase' = Waiting,
      obs' = { ...obs, returned: true },
    },
  }

  action attachPoolWith(refused: bool): bool = attachPoolUsing(refused, Fixed)

  // systemActorOf attaches a pool of one routee below /system.
  action attachSystemPoolUsing(refused: bool, mode: Mode): bool = attachPoolUsing(refused, mode)

  action attachSystemPoolWith(refused: bool): bool = attachSystemPoolUsing(refused, Fixed)

  action attach = {
    nondet fails = Set(false, true).oneOf()
    nondet pool = Set(false, true).oneOf()
    nondet below = Set("user", "system").oneOf()
    if (below == "system") {
      if (pool) attachSystemPoolWith(fails) else attachSystemWith(fails)
    } else {
      if (pool) attachPoolWith(fails) else attachWith(fails)
    }
  }

  // The caller sends the next message. A live actor keeps it until the
  // system is driven; a stopped one sends it to dead letters at once.
  val nextMessage = pending.length() + obs.delivered.length() + obs.deadLetters.length() + 1

  action tell = all {
    Set(Waiting, Running, Failed).contains(phase),
    nextMessage <= 3,
    phase' = phase,
    queueFails' = queueFails,
    routeeRefused' = routeeRefused,
    pooled' = pooled,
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
    routeeRefused' = routeeRefused,
    pooled' = pooled,
    pending' = [],
    val built = if (pooled) obs.queueBuilt else 1
    match phase {
      | Waiting =>
        if (routeeRefused) all {
          phase' = Down,
          obs' = { ...obs, terminated: true, systemDown: true, deadLetters: obs.deadLetters.concat(pending) },
        } else if (queueFails and mode != SkipInitFailure) all {
          phase' = Failed,
          obs' = { ...obs, initFailures: obs.initFailures + 1, terminated: true,
                   deadLetters: obs.deadLetters.concat(pending), queueBuilt: built },
        } else all {
          phase' = Running,
          obs' = { ...obs, started: obs.started + 1, delivered: obs.delivered.concat(pending), queueBuilt: built },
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

  val routeeRefusalFailsTheGuardian = routeeRefused implies all {
    obs.returned,
    obs.started == 0,
    obs.delivered == [],
    obs.initFailures == 0,
    phase == Waiting or (obs.systemDown and obs.terminated),
  }

  val onlyARefusedRouteeStopsTheSystem = obs.systemDown implies routeeRefused

  val healthyActorStartsOnce = not(queueFails or routeeRefused) implies all {
    obs.initFailures == 0,
    not(obs.terminated),
    obs.started == (if (phase == Running) 1 else 0),
  }

  val keepsTheOrder = all {
    obs.delivered.indices().forall(i => obs.delivered[i] == i + 1),
    obs.deadLetters.indices().forall(i => obs.deadLetters[i] == i + 1),
  }

  val queueBuiltInTheGuardianTurn = all {
    phase == Waiting implies obs.queueBuilt == 0,
    obs.queueBuilt <= 1,
  }

  val invariant = all {
    queueBuiltInTheGuardianTurn,
    waitsForTheGuardian, queueFailureFailsInitialization, routeeRefusalFailsTheGuardian,
    onlyARefusedRouteeStopsTheSystem, healthyActorStartsOnce, keepsTheOrder,
  }

  run startsInTheGuardianTurnTest =
    init.then(attachWith(false)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.started == 0 and obs.delivered == [])
      .then(drive).expect(invariant and obs.started == 1 and obs.delivered == [1])
      .then(tell)
      .then(drive).expect(invariant and obs.delivered == [1, 2])

  run queueFailureReturnsTheHandleTest =
    init.then(attachWith(true)).expect(invariant and obs.returned and obs.initFailures == 0)

  run queueIsBuiltInTheGuardianTurnTest =
    init.then(attachWith(false)).expect(invariant and obs.queueBuilt == 0)
      .then(tell).expect(invariant and obs.queueBuilt == 0)
      .then(drive).expect(invariant and obs.queueBuilt == 1 and obs.delivered == [1])

  run queueFailureFailsInitializationTest =
    init.then(attachWith(true)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.initFailures == 0)
      .then(drive).expect(invariant and obs.initFailures == 1 and obs.terminated and obs.deadLetters == [1])
      .then(tell).expect(invariant and obs.deadLetters == [1, 2])
      .then(drive).expect(invariant and obs.started == 0 and obs.deadLetters == [1, 2])

  run poolStartsInTheGuardianTurnTest =
    init.then(attachPoolWith(false)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.started == 0 and obs.delivered == [])
      .then(drive).expect(invariant and obs.started == 1 and obs.delivered == [1] and not(obs.systemDown))

  run routeeRefusalReturnsTheHandleTest =
    init.then(attachPoolWith(true)).expect(invariant and obs.returned and not(obs.systemDown))

  run routeeRefusalFailsTheGuardianTest =
    init.then(attachPoolWith(true)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and not(obs.systemDown))
      .then(drive).expect(invariant and obs.systemDown and obs.terminated and obs.started == 0
        and obs.deadLetters == [1])

  run systemStartsInTheGuardianTurnTest =
    init.then(attachSystemWith(false)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.started == 0 and obs.delivered == [])
      .then(drive).expect(invariant and obs.started == 1 and obs.delivered == [1])

  run systemQueueFailureReturnsTheHandleTest =
    init.then(attachSystemWith(true)).expect(invariant and obs.returned and obs.initFailures == 0)

  run systemQueueFailureFailsInitializationTest =
    init.then(attachSystemWith(true)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and obs.initFailures == 0)
      .then(drive).expect(invariant and obs.initFailures == 1 and obs.terminated and obs.deadLetters == [1])

  run systemRouteeRefusalFailsTheGuardianTest =
    init.then(attachSystemPoolWith(true)).expect(invariant and phase == Waiting and obs.returned)
      .then(tell).expect(invariant and not(obs.systemDown))
      .then(drive).expect(invariant and obs.systemDown and obs.terminated and obs.started == 0
        and obs.deadLetters == [1])
}
