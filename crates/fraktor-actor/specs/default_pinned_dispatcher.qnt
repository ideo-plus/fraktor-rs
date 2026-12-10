// -*- mode: Bluespec; -*-
//
// Specification of Pekko v2.0.0 default-dispatcher `PinnedDispatcher` support
// (Issue #1566).
//
// Pekko v2.0.0 references:
// - `Dispatchers.scala:270` (`PinnedDispatcherConfigurator` accepts any id,
//   including `pekko.actor.default-dispatcher`)
// - `Dispatchers.scala:139` (`defaultGlobalDispatcher`)
// - `Dispatchers.scala:364-386` (`PinnedDispatcherConfigurator.dispatcher()`
//   creates a dedicated pinned dispatcher per actor)
//
// Rust abnormal transitions modeled:
// 1. In-flight actor execution (`inFlightActor`) while another actor spawns/stops.
// 2. Build failure / Drop rollback (`failBuildAndRollback`) releasing the allocated
//    pinned slot without leaking (`leakedSlots == 0`).
// 3. Re-entrant actor spawn from an in-flight callback (`reenterSpawnActor2`).

module default_pinned_dispatcher {

  pure val THROUGHPUT_DEFAULT: int = 5
  pure val THROUGHPUT_PINNED: int = 999

  type PinnedDefaultState = {
    defaultMode: str,
    kindOfDefault: str,
    bootstrapPresent: bool,
    bootstrapActive: bool,
    defaultThroughput: int,
    guardianSlot: int,
    deadLetterSlot: int,
    actor1Slot: int,
    actor2Slot: int,
    nextSlot: int,
    inFlightActor: int,
    rollbackCount: int,
    reentryCount: int,
    leakedSlots: int,
    lastAction: str
  }

  pure def isPinnedMode(mode: str): bool =
    mode == "Pinned" or mode == "AliasedPinned"

  pure def allowsBootstrapOverride(mode: str): bool =
    mode == "Default" or mode == "Shared"

  var state: PinnedDefaultState

  action init: bool = {
    state' = {
      defaultMode: "Default",
      kindOfDefault: "Default",
      bootstrapPresent: false,
      bootstrapActive: false,
      defaultThroughput: THROUGHPUT_DEFAULT,
      guardianSlot: 0,
      deadLetterSlot: 0,
      actor1Slot: 0,
      actor2Slot: 0,
      nextSlot: 2,
      inFlightActor: 0,
      rollbackCount: 0,
      reentryCount: 0,
      leakedSlots: 0,
      lastAction: "init"
    }
  }

  action configureDefaultPinned(withBootstrap: bool): bool = all {
    state.defaultMode == "Default",
    state.deadLetterSlot == 0,
    state.actor1Slot == 0,
    state.actor2Slot == 0,
    state' = {
      ...state,
      defaultMode: "Pinned",
      kindOfDefault: "Pinned",
      bootstrapPresent: withBootstrap,
      bootstrapActive: false,
      defaultThroughput: THROUGHPUT_PINNED,
      guardianSlot: 1,
      lastAction: "configureDefaultPinned"
    }
  }

  action configureAliasedPinned(withBootstrap: bool): bool = all {
    state.defaultMode == "Default",
    state.deadLetterSlot == 0,
    state.actor1Slot == 0,
    state.actor2Slot == 0,
    state' = {
      ...state,
      defaultMode: "AliasedPinned",
      kindOfDefault: "Pinned",
      bootstrapPresent: withBootstrap,
      bootstrapActive: false,
      defaultThroughput: THROUGHPUT_PINNED,
      guardianSlot: 1,
      lastAction: "configureAliasedPinned"
    }
  }

  action configureDefaultShared(withBootstrap: bool): bool = all {
    state.defaultMode == "Default",
    state.deadLetterSlot == 0,
    state.actor1Slot == 0,
    state.actor2Slot == 0,
    state' = {
      ...state,
      defaultMode: "Shared",
      kindOfDefault: "Default",
      bootstrapPresent: withBootstrap,
      bootstrapActive: withBootstrap,
      defaultThroughput: THROUGHPUT_DEFAULT,
      guardianSlot: 1,
      lastAction: "configureDefaultShared"
    }
  }

  action reregisterDefaultShared: bool = all {
    state.defaultMode == "Pinned",
    state.deadLetterSlot == 0,
    state.actor1Slot == 0,
    state.actor2Slot == 0,
    state.inFlightActor == 0,
    state' = {
      ...state,
      defaultMode: "Shared",
      kindOfDefault: "Default",
      bootstrapActive: state.bootstrapPresent,
      defaultThroughput: THROUGHPUT_DEFAULT,
      guardianSlot: 1,
      lastAction: "reregisterDefaultShared"
    }
  }

  action startDeadLetterListener: bool = all {
    state.defaultMode != "Default",
    state.deadLetterSlot == 0,
    if (isPinnedMode(state.defaultMode)) {
      state' = {
        ...state,
        deadLetterSlot: state.nextSlot,
        nextSlot: state.nextSlot + 1,
        lastAction: "startDeadLetterListener"
      }
    } else {
      state' = {
        ...state,
        deadLetterSlot: 1,
        lastAction: "startDeadLetterListener"
      }
    }
  }

  action spawnActor1: bool = all {
    state.defaultMode != "Default",
    state.actor1Slot == 0,
    if (isPinnedMode(state.defaultMode)) {
      state' = {
        ...state,
        actor1Slot: state.nextSlot,
        nextSlot: state.nextSlot + 1,
        lastAction: "spawnActor1"
      }
    } else {
      state' = {
        ...state,
        actor1Slot: 1,
        lastAction: "spawnActor1"
      }
    }
  }

  action spawnActor2: bool = all {
    state.defaultMode != "Default",
    state.actor2Slot == 0,
    if (isPinnedMode(state.defaultMode)) {
      state' = {
        ...state,
        actor2Slot: state.nextSlot,
        nextSlot: state.nextSlot + 1,
        lastAction: "spawnActor2"
      }
    } else {
      state' = {
        ...state,
        actor2Slot: 1,
        lastAction: "spawnActor2"
      }
    }
  }

  // Rust abnormal transition 1: in-flight actor turn.
  action beginInFlight(actorIdx: int): bool = all {
    state.inFlightActor == 0,
    (actorIdx == 1 and state.actor1Slot > 0)
      or (actorIdx == 2 and state.actor2Slot > 0)
      or (actorIdx == 3 and state.deadLetterSlot > 0),
    state' = {
      ...state,
      inFlightActor: actorIdx,
      lastAction: "beginInFlight"
    }
  }

  action completeInFlight: bool = all {
    state.inFlightActor != 0,
    state' = {
      ...state,
      inFlightActor: 0,
      lastAction: "completeInFlight"
    }
  }

  // Rust abnormal transition 2: mailbox build fails / drops and rolls back its pinned slot.
  action failBuildAndRollback: bool = all {
    isPinnedMode(state.defaultMode),
    state' = {
      ...state,
      nextSlot: state.nextSlot + 1,
      rollbackCount: state.rollbackCount + 1,
      lastAction: "failBuildAndRollback"
    }
  }

  // Rust abnormal transition 3: callback re-entry spawns actor2 while actor1 is in-flight.
  action reenterSpawnActor2: bool = all {
    isPinnedMode(state.defaultMode),
    state.inFlightActor == 1,
    state.actor2Slot == 0,
    state' = {
      ...state,
      actor2Slot: state.nextSlot,
      nextSlot: state.nextSlot + 1,
      reentryCount: state.reentryCount + 1,
      lastAction: "reenterSpawnActor2"
    }
  }

  action stopActor1: bool = all {
    state.actor1Slot > 0,
    state.inFlightActor != 1,
    state' = {
      ...state,
      actor1Slot: 0,
      lastAction: "stopActor1"
    }
  }

  action stopActor2: bool = all {
    state.actor2Slot > 0,
    state.inFlightActor != 2,
    state' = {
      ...state,
      actor2Slot: 0,
      lastAction: "stopActor2"
    }
  }

  action stopDeadLetterListener: bool = all {
    state.deadLetterSlot > 0,
    state.inFlightActor != 3,
    state' = {
      ...state,
      deadLetterSlot: 0,
      lastAction: "stopDeadLetterListener"
    }
  }

  action step: bool = any {
    nondet withBootstrap = oneOf(Set(false, true))
    any {
      configureDefaultPinned(withBootstrap),
      configureAliasedPinned(withBootstrap),
      configureDefaultShared(withBootstrap),
    },
    reregisterDefaultShared,
    startDeadLetterListener,
    spawnActor1,
    spawnActor2,
    nondet actorIdx = oneOf(Set(1, 2, 3))
    beginInFlight(actorIdx),
    completeInFlight,
    failBuildAndRollback,
    reenterSpawnActor2,
    stopActor1,
    stopActor2,
    stopDeadLetterListener,
  }

  // --- Invariants ---

  val kindMatchesRegistration: bool =
    if (isPinnedMode(state.defaultMode)) {
      state.kindOfDefault == "Pinned"
        and state.defaultThroughput == THROUGHPUT_PINNED
        and not(state.bootstrapActive)
    } else {
      state.kindOfDefault == "Default"
        and state.defaultThroughput == THROUGHPUT_DEFAULT
        and (state.bootstrapActive == (state.defaultMode == "Shared" and state.bootstrapPresent))
    }

  val guardianHasDefaultSlotWhenConfigured: bool =
    if (state.defaultMode == "Default") state.guardianSlot == 0
    else state.guardianSlot == 1

  val pinnedDefaultActorsHaveDedicatedDistinctSlots: bool =
    if (isPinnedMode(state.defaultMode)) {
      (state.deadLetterSlot == 0 or state.deadLetterSlot >= 2)
        and (state.actor1Slot == 0 or state.actor1Slot >= 2)
        and (state.actor2Slot == 0 or state.actor2Slot >= 2)
        and (state.deadLetterSlot == 0 or state.actor1Slot == 0 or state.deadLetterSlot != state.actor1Slot)
        and (state.deadLetterSlot == 0 or state.actor2Slot == 0 or state.deadLetterSlot != state.actor2Slot)
        and (state.actor1Slot == 0 or state.actor2Slot == 0 or state.actor1Slot != state.actor2Slot)
    } else {
      (state.deadLetterSlot == 0 or state.deadLetterSlot == 1)
        and (state.actor1Slot == 0 or state.actor1Slot == 1)
        and (state.actor2Slot == 0 or state.actor2Slot == 1)
    }

  val noLeakedSlotsOnStopOrRollback: bool =
    state.leakedSlots == 0

  val inFlightSlotIsLive: bool =
    (state.inFlightActor == 0)
      or (state.inFlightActor == 1 and state.actor1Slot > 0)
      or (state.inFlightActor == 2 and state.actor2Slot > 0)
      or (state.inFlightActor == 3 and state.deadLetterSlot > 0)

  val invariant: bool = all {
    kindMatchesRegistration,
    guardianHasDefaultSlotWhenConfigured,
    pinnedDefaultActorsHaveDedicatedDistinctSlots,
    noLeakedSlotsOnStopOrRollback,
    inFlightSlotIsLive,
  }

  // --- Positive scenario runs for 1:1 Rust MBT ---

  run defaultPinnedWithDeadLetterAndActorsTest =
    init
      .then(configureDefaultPinned(false))
      .then(startDeadLetterListener)
      .then(spawnActor1)
      .then(spawnActor2)
      .then(beginInFlight(1))
      .then(completeInFlight)
      .then(stopActor1)

  run defaultPinnedIgnoresBootstrapAndReregisterTest =
    init
      .then(configureDefaultPinned(true))
      .then(reregisterDefaultShared)
      .then(startDeadLetterListener)
      .then(spawnActor1)

  run aliasedPinnedWithDeadLetterTest =
    init
      .then(configureAliasedPinned(true))
      .then(startDeadLetterListener)
      .then(spawnActor1)
      .then(stopDeadLetterListener)

  run abnormalInFlightReentryAndRollbackTest =
    init
      .then(configureDefaultPinned(false))
      .then(spawnActor1)
      .then(beginInFlight(1))
      .then(reenterSpawnActor2)
      .then(completeInFlight)
      .then(failBuildAndRollback)
      .then(stopActor2)

  // --- Negative-control mutants (Apalache [violation] + Rust MBT rejection) ---

  // Mutant 1 (pre-#1566): kind_of(default_id) returns "Default" even when pinned.
  action bugDefaultKindAlwaysDefault: bool = all {
    state.defaultMode == "Default",
    state' = {
      ...state,
      defaultMode: "Pinned",
      kindOfDefault: "Default",
      bootstrapPresent: false,
      bootstrapActive: false,
      defaultThroughput: THROUGHPUT_PINNED,
      guardianSlot: 1,
      lastAction: "configureDefaultPinned"
    }
  }

  action stepBugDefaultKindAlwaysDefault: bool = any {
    step,
    bugDefaultKindAlwaysDefault,
  }

  run bugDefaultKindAlwaysDefaultTest =
    init.then(bugDefaultKindAlwaysDefault)

  // Mutant 2 (pre-#1566): deadLetterListener uses shared slot 1 instead of a dedicated pinned slot.
  action bugDeadLetterNotPinned: bool = all {
    isPinnedMode(state.defaultMode),
    state.deadLetterSlot == 0,
    state' = {
      ...state,
      deadLetterSlot: 1,
      lastAction: "startDeadLetterListener"
    }
  }

  action stepBugDeadLetterNotPinned: bool = any {
    step,
    bugDeadLetterNotPinned,
  }

  run bugDeadLetterNotPinnedTest =
    init
      .then(configureDefaultPinned(false))
      .then(bugDeadLetterNotPinned)

  // Mutant 3 (abnormal transition 2): failed build leaks its pinned slot instead of rolling back.
  action bugFailedBuildLeaksSlot: bool = all {
    isPinnedMode(state.defaultMode),
    state' = {
      ...state,
      nextSlot: state.nextSlot + 1,
      rollbackCount: state.rollbackCount + 1,
      leakedSlots: state.leakedSlots + 1,
      lastAction: "failBuildAndRollback"
    }
  }

  action stepBugFailedBuildLeaksSlot: bool = any {
    step,
    bugFailedBuildLeaksSlot,
  }

  run bugFailedBuildLeaksSlotTest =
    init
      .then(configureDefaultPinned(false))
      .then(bugFailedBuildLeaksSlot)
}
