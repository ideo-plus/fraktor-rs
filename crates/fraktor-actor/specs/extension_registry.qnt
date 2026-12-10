// SPDX-License-Identifier: Apache-2.0
// Pekko v2.0.0 sources: ActorSystem.scala:722-741,1090-1112,1199-1290
// and ExtensionSpec.scala:71-110,123-162. IDs are resolved before registration.
// Two callers share one lazy ID. Factory completion is a separate step from
// admitting either caller's result. The model covers calls within CreationTimeout.
module extension_registry {
  type Entry = Empty | Creating | Ready(int) | Failed(int)
  type Reply = NoReply | Instance(int) | InitError(int) | Unregistered | Present | Absent
  type Registry = {
    entry: Entry,
    factories: int,
    owner: Reply,
    queued: str,
    contender: Reply,
    observed: Reply,
  }
  type Startup = { attempted: List[int], failure: bool, terminated: bool }
  type State = { mode: str, registry: Registry, startup: Startup }

  var state: State

  action init = state' = {
    mode: "fresh",
    registry: { entry: Empty, factories: 0, owner: NoReply, queued: "none", contender: NoReply, observed: NoReply },
    startup: { attempted: [], failure: false, terminated: false },
  }

  action open = all {
    state.mode == "fresh",
    state' = { ...state, mode: "live" },
  }

  action begin = all {
    state.mode == "live",
    state.registry.entry == Empty,
    state' = { ...state, registry: {
      ...state.registry, entry: Creating, factories: state.registry.factories + 1, observed: NoReply,
    } },
  }

  pure def reply(entry: Entry, request: str): Reply = match entry {
    | Empty => if (request == "has") Absent else Unregistered
    | Creating => NoReply
    | Ready(instance) => if (request == "has") Present else Instance(instance)
    | Failed(error) => InitError(error)
  }

  action queue(request: str): bool = all {
    state.registry.entry == Creating,
    state.registry.queued == "none",
    state' = { ...state, registry: { ...state.registry, queued: request } },
  }

  action complete(succeeds: bool): bool = all {
    state.registry.entry == Creating,
    val token = state.registry.factories
    val entry = if (succeeds) Ready(token) else Failed(token)
    state' = { ...state, registry: { ...state.registry, entry: entry, owner: reply(entry, "register") } },
  }

  action resolve = all {
    state.registry.queued != "none",
    state.registry.entry != Creating,
    state' = { ...state, registry: {
      ...state.registry,
      contender: reply(state.registry.entry, state.registry.queued),
      queued: "none",
    } },
  }

  action call(request: str): bool = all {
    state.mode == "live",
    state.registry.entry != Creating,
    state.registry.queued == "none",
    request == "register" implies state.registry.entry != Empty,
    state' = { ...state, registry: { ...state.registry, observed: reply(state.registry.entry, request) } },
  }

  // 1 is the shared ID, 2 fails, and 3 and 4 distinguish the two columns.
  pure val startupPlans = Set(
    ([], [1]), ([1, 1, 3], [1, 4]), ([1, 1, 3], [1, 2, 4]), ([1, 2, 3], [1, 4]),
  )

  pure def countId(ids: List[int], id: int): int =
    ids.foldl(0, (count, other) => if (id == other) count + 1 else count)

  pure def createAtStartup(attempted: List[int], id: int): List[int] =
    if (countId(attempted, 2) > 0 or countId(attempted, id) > 0) attempted else attempted.append(id)

  action boot(libraryIds: List[int], listedIds: List[int]): bool = all {
    state.mode == "fresh",
    val attempted = libraryIds.concat(listedIds).foldl([], (history, id) => createAtStartup(history, id))
    val failed = countId(attempted, 2) > 0
    state' = { ...state, mode: "startup", startup: { attempted: attempted, failure: failed, terminated: failed } },
  }

  action bootLinked = boot([1, 1], [])

  // The startup caller can observe its result and the termination notification again.
  action observeStartup = all {
    state.mode == "startup",
    state' = state,
  }

  action step = {
    nondet request = Set("register", "lookup", "has").oneOf()
    nondet succeeds = Set(true, false).oneOf()
    nondet plan = startupPlans.oneOf()
    any {
      open, begin, queue(request), complete(succeeds), resolve, call(request),
      boot(plan._1, plan._2), bootLinked, observeStartup,
    }
  }

  val singleFactory = state.registry.factories == (if (state.registry.entry == Empty) 0 else 1)
  val unpublishedWhileCreating = state.registry.entry == Creating implies all {
    state.registry.owner == NoReply,
    state.registry.contender == NoReply,
  }
  val callersAgree = match state.registry.entry {
    | Empty => state.registry.owner == NoReply
    | Creating => state.registry.owner == NoReply
    | Ready(instance) => all {
      state.registry.owner == Instance(instance),
      Set(NoReply, Present, Instance(instance)).contains(state.registry.contender),
    }
    | Failed(error) => all {
      state.registry.owner == InitError(error),
      Set(NoReply, InitError(error)).contains(state.registry.contender),
    }
  }
  val readsAgree = state.registry.observed == NoReply or
    Set("register", "lookup", "has").exists(request => state.registry.observed == reply(state.registry.entry, request))
  val startupCreatesEachIdOnce =
    Set(1, 2, 3, 4).forall(id => countId(state.startup.attempted, id) <= 1)
  val startupStopsAtFailure = if (state.startup.failure)
    state.startup.attempted.nth(state.startup.attempted.length() - 1) == 2
    else true
  val startupResultMatchesFactory = state.startup.failure == (countId(state.startup.attempted, 2) > 0)
  val startupFailureTerminates = state.startup.failure == state.startup.terminated
  val invariant = all {
    singleFactory, unpublishedWhileCreating, callersAgree, readsAgree,
    startupCreatesEachIdOnce, startupStopsAtFailure, startupResultMatchesFactory, startupFailureTerminates,
  }

  run concurrentRegistrationTest = init
    .then(open).then(call("has")).expect(state.registry.observed == Absent)
    .then(call("lookup")).expect(state.registry.observed == Unregistered)
    .then(begin).then(queue("register")).expect(unpublishedWhileCreating)
    .then(complete(true)).then(resolve).expect(state.registry.contender == Instance(1) and invariant)
    .then(call("register")).expect(state.registry.observed == Instance(1))
    .then(call("lookup")).expect(state.registry.observed == Instance(1))
    .then(call("has")).expect(state.registry.observed == Present and invariant)

  run failedRegistrationTest = init
    .then(open).then(begin).then(queue("register")).then(complete(false))
    .then(resolve).expect(state.registry.contender == InitError(1) and invariant)
    .then(call("register")).expect(state.registry.observed == InitError(1) and invariant)
    .then(call("lookup")).expect(state.registry.observed == InitError(1))
    .then(call("has")).expect(state.registry.observed == InitError(1) and invariant)

  run concurrentLookupTest = init
    .then(open).then(begin).then(queue("lookup")).then(complete(true))
    .then(resolve).expect(state.registry.contender == Instance(1) and invariant)

  run concurrentMembershipTest = init
    .then(open).then(begin).then(queue("has")).then(complete(false))
    .then(resolve).expect(state.registry.contender == InitError(1) and invariant)

  run autoloadLibraryTest = init.then(bootLinked)
    .expect(state.startup == { attempted: [1], failure: false, terminated: false })

  run autoloadListedTest = init.then(boot([], [1]))
    .expect(state.startup == { attempted: [1], failure: false, terminated: false })

  run duplicateStartupTest = init.then(boot([1, 1, 3], [1, 4]))
    .expect(state.startup == { attempted: [1, 3, 4], failure: false, terminated: false })

  run listedStartupFailureTest = init.then(boot([1, 1, 3], [1, 2, 4])).then(observeStartup)
    .expect(state.startup == { attempted: [1, 3, 2], failure: true, terminated: true })

  run libraryStartupFailureTest = init.then(boot([1, 2, 3], [1, 4])).then(observeStartup)
    .expect(state.startup == { attempted: [1, 2], failure: true, terminated: true })
}
