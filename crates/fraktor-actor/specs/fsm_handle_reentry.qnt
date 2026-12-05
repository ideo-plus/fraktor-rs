// FsmHandle (crates/fraktor-actor-kernel/src/kernel/actor/test_support/fsm_handle.rs), #1285.
//
// The handle a test reads a state machine through holds the snapshot of the
// machine's state name and data behind a lock. Every call that copies or
// compares the user's values (the state's `Clone` and `PartialEq`, the data's
// `Clone`, and the data cloner) runs that code with the lock released, so the
// code may read the same handle, as Pekko's `TestFSMRef.stateName` and
// `stateData` read the actor's fields without a lock.
//
// Each call is one step: its user code runs once and reads the handle's state
// name and data (`nested`). A write runs its user code on the values it is
// given before it publishes them, so the user code reads the snapshot written
// before it. 0 stands for no snapshot.
module fsm_handle_reentry {
  pure val States = Set(1, 2)
  pure val Data = Set(10, 20)
  // The states that have a state function, as the machine reports them when
  // it attaches.
  pure val Named = Set(1)

  var installed: bool
  var snapName: int
  var snapData: int
  // Whether the last call ran its user code while holding the lock.
  var holdsLock: bool
  // What the last call's user code read from the handle, and the snapshot
  // the handle held before the call.
  var nestedName: int
  var nestedData: int
  var beforeName: int
  var beforeData: int
  // What the last read answered.
  var lastName: int
  var lastData: int
  var lastFound: bool

  action init = all {
    installed' = false,
    snapName' = 0,
    snapData' = 0,
    holdsLock' = false,
    nestedName' = 0,
    nestedData' = 0,
    beforeName' = 0,
    beforeData' = 0,
    lastName' = 0,
    lastData' = 0,
    lastFound' = false,
  }

  // The user code runs with the lock released and reads the handle, which
  // answers the snapshot `name` and `data`.
  action userCodeReads(name: int, data: int): bool = all {
    holdsLock' = false,
    nestedName' = name,
    nestedData' = data,
    beforeName' = snapName,
    beforeData' = snapData,
  }

  // The machine attaches: the snapshot becomes its starting state.
  action install(s: int, d: int): bool = all {
    userCodeReads(snapName, snapData),
    installed' = true,
    snapName' = s,
    snapData' = d,
    lastName' = lastName,
    lastData' = lastData,
    lastFound' = lastFound,
  }

  // The machine writes its state after a move.
  action write(s: int, d: int): bool = all {
    installed,
    userCodeReads(snapName, snapData),
    installed' = installed,
    snapName' = s,
    snapData' = d,
    lastName' = lastName,
    lastData' = lastData,
    lastFound' = lastFound,
  }

  action unchangedSnapshot: bool = all {
    installed' = installed,
    snapName' = snapName,
    snapData' = snapData,
  }

  // The test reads the state name; the state's `Clone` reads the handle.
  action readName: bool = all {
    installed,
    userCodeReads(snapName, snapData),
    unchangedSnapshot,
    lastName' = snapName,
    lastData' = lastData,
    lastFound' = lastFound,
  }

  // The test reads the data; the data's `Clone` reads the handle.
  action readData: bool = all {
    installed,
    userCodeReads(snapName, snapData),
    unchangedSnapshot,
    lastName' = lastName,
    lastData' = snapData,
    lastFound' = lastFound,
  }

  // A caller asks whether a state has a state function; the state's
  // `PartialEq` reads the handle.
  action hasState(s: int): bool = all {
    installed,
    userCodeReads(snapName, snapData),
    unchangedSnapshot,
    lastName' = lastName,
    lastData' = lastData,
    lastFound' = Named.contains(s),
  }

  action step = {
    nondet s = States.oneOf()
    nondet d = Data.oneOf()
    any {
      install(s, d),
      write(s, d),
      readName,
      readData,
      hasState(s),
    }
  }

  // User code never runs while its caller holds the lock.
  val noUserCodeUnderTheLock = not(holdsLock)
  // User code reads the snapshot the handle held before the call: a write
  // publishes its values only after its user code has run.
  val userCodeReadsTheSnapshotBeforeTheCall = nestedName == beforeName and nestedData == beforeData
  val invariant = noUserCodeUnderTheLock and userCodeReadsTheSnapshotBeforeTheCall

  run writeReadsThePreviousSnapshotTest =
    init
      .then(install(1, 10))
      .then(all { assert(nestedName == 0 and nestedData == 0), write(2, 20) })
      .then(all { assert(nestedName == 1 and nestedData == 10), readName })
      .expect(lastName == 2 and nestedName == 2 and nestedData == 20 and not(holdsLock))

  run readsReturnWhileUserCodeReadsTest =
    init
      .then(install(2, 20))
      .then(readData)
      .then(all { assert(lastData == 20 and nestedName == 2), hasState(2) })
      .expect(not(lastFound) and nestedData == 20)
}
