// Index (crates/fraktor-actor-kernel/src/kernel/index/index_value.rs), #1283.
//
// The index publishes immutable tables, and its lock guards only the pointer
// to the current one. An outer write takes a snapshot under the lock,
// releases it, runs user code (the comparator) on the snapshot, and publishes
// its next table only if no other write was published since the snapshot;
// otherwise it takes a new snapshot and runs again. The user code may read
// or write the same index meanwhile (the nested actions).
//
// Each key holds at most the one value, so the comparator runs exactly once
// per attempt of an outer write whose key is in its snapshot, and not at all
// when the key is absent. `present` is the set of keys that hold the value,
// and `version` counts the published tables.
module index_reentry {
  type Phase = Idle | InUserCode
  type OpKind = Put | Remove

  pure val Keys = Set(1, 2)
  pure val Kinds = Set(Put, Remove)

  var present: Set[int]
  var version: int
  var phase: Phase
  var opKind: OpKind
  var opKey: int
  // The version and the table of the outer write's snapshot.
  var seen: int
  var seenPresent: Set[int]
  // Whether the outer caller holds the lock while its user code runs.
  var holdsLock: bool
  // What the last finished outer write, nested write and nested read
  // answered.
  var lastResult: bool
  var lastNested: bool
  var lastRead: bool

  action init = all {
    present' = Set(),
    version' = 0,
    phase' = Idle,
    opKind' = Put,
    opKey' = 1,
    seen' = 0,
    seenPresent' = Set(),
    holdsLock' = false,
    lastResult' = false,
    lastNested' = false,
    lastRead' = false,
  }

  // An outer write takes a snapshot that holds its key, releases the lock
  // and calls the comparator.
  action enterUserCode(kind: OpKind, key: int): bool = all {
    phase' = InUserCode,
    opKind' = kind,
    opKey' = key,
    seen' = version,
    seenPresent' = present,
    holdsLock' = false,
    present' = present,
    version' = version,
    lastResult' = lastResult,
  }

  // An outer write whose key is absent from its snapshot calls no user code:
  // a put publishes at once, and a remove answers false.
  action writeWithoutUserCode(kind: OpKind, key: int): bool = all {
    phase' = Idle,
    opKind' = kind,
    opKey' = key,
    seen' = seen,
    seenPresent' = seenPresent,
    holdsLock' = holdsLock,
    match kind {
      | Put => all { present' = present.union(Set(key)), version' = version + 1, lastResult' = true }
      | Remove => all { present' = present, version' = version, lastResult' = false }
    },
  }

  action begin(kind: OpKind, key: int): bool = all {
    phase == Idle,
    if (present.contains(key)) enterUserCode(kind, key) else writeWithoutUserCode(kind, key),
    lastNested' = lastNested,
    lastRead' = lastRead,
  }

  action unchangedOuter: bool = all {
    phase' = phase,
    opKind' = opKind,
    opKey' = opKey,
    seen' = seen,
    seenPresent' = seenPresent,
    holdsLock' = holdsLock,
    lastResult' = lastResult,
  }

  // The comparator reads the same index. It would spin forever if its caller
  // held the lock.
  action nestedRead(key: int): bool = all {
    phase == InUserCode,
    not(holdsLock),
    lastRead' = present.contains(key),
    present' = present,
    version' = version,
    lastNested' = lastNested,
    unchangedOuter,
  }

  // The comparator writes to the same index. The nested write is a whole
  // write of its own; it publishes when it changes the table.
  action nestedPut(key: int): bool = all {
    phase == InUserCode,
    not(holdsLock),
    present' = present.union(Set(key)),
    version' = if (present.contains(key)) version else version + 1,
    lastNested' = not(present.contains(key)),
    lastRead' = lastRead,
    unchangedOuter,
  }

  action nestedRemove(key: int): bool = all {
    phase == InUserCode,
    not(holdsLock),
    present' = present.exclude(Set(key)),
    version' = if (present.contains(key)) version + 1 else version,
    lastNested' = present.contains(key),
    lastRead' = lastRead,
    unchangedOuter,
  }

  // The comparator returns and the outer write ends. A put of the value its
  // key already holds changes nothing and answers false whatever was
  // published meanwhile. A remove publishes the snapshot without the key, and
  // only when the snapshot is still the current table.
  action finish: bool = all {
    phase == InUserCode,
    opKind == Put or seen == version,
    phase' = Idle,
    match opKind {
      | Put => all { present' = present, version' = version, lastResult' = false }
      | Remove => all { present' = seenPresent.exclude(Set(opKey)), version' = version + 1, lastResult' = true }
    },
    opKind' = opKind,
    opKey' = opKey,
    seen' = seen,
    seenPresent' = seenPresent,
    holdsLock' = holdsLock,
    lastNested' = lastNested,
    lastRead' = lastRead,
  }

  // A remove whose snapshot is no longer the current table takes a new
  // snapshot and runs again.
  action retry: bool = all {
    phase == InUserCode,
    opKind == Remove,
    seen != version,
    if (present.contains(opKey)) enterUserCode(Remove, opKey) else writeWithoutUserCode(Remove, opKey),
    lastNested' = lastNested,
    lastRead' = lastRead,
  }

  // The index before #1283: an outer write keeps the lock while it calls
  // the comparator.
  action beginBugUnderTheLock(kind: OpKind, key: int): bool = all {
    phase == Idle,
    present.contains(key),
    holdsLock' = true,
    phase' = InUserCode,
    opKind' = kind,
    opKey' = key,
    seen' = version,
    seenPresent' = present,
    present' = present,
    version' = version,
    lastResult' = lastResult,
    lastNested' = lastNested,
    lastRead' = lastRead,
  }

  action step = {
    nondet kind = Kinds.oneOf()
    nondet key = Keys.oneOf()
    any {
      begin(kind, key),
      nestedRead(key),
      nestedPut(key),
      nestedRemove(key),
      finish,
      retry,
    }
  }

  // User code never runs while its caller holds the lock.
  val noUserCodeUnderTheLock = phase == InUserCode implies not(holdsLock)
  // While no write was published since the snapshot, the snapshot is the
  // current table.
  val snapshotIsCurrentUntilAWrite = (phase == InUserCode and seen == version) implies seenPresent == present
  // An outer write in user code has its key in its snapshot.
  val userCodeSeesItsKey = phase == InUserCode implies seenPresent.contains(opKey)
  val invariant = noUserCodeUnderTheLock and snapshotIsCurrentUntilAWrite and userCodeSeesItsKey

  run nestedReadFromTheComparatorReturnsTest =
    init
      .then(begin(Put, 1))
      .then(begin(Put, 1))
      .then(all { assert(phase == InUserCode and not(holdsLock)), nestedRead(1) })
      .then(all { assert(lastRead), finish })
      .expect(phase == Idle and not(lastResult) and present == Set(1))

  run removeRunsAgainAfterANestedPutTest =
    init
      .then(begin(Put, 1))
      .then(begin(Remove, 1))
      .then(nestedPut(2))
      .then(all { assert(lastNested and seen != version), retry })
      .then(all { assert(phase == InUserCode), finish })
      .expect(phase == Idle and lastResult and present == Set(2))

  run removeAnswersFalseAfterANestedRemoveTest =
    init
      .then(begin(Put, 1))
      .then(begin(Remove, 1))
      .then(nestedRemove(1))
      .then(all { assert(lastNested), retry })
      .expect(phase == Idle and not(lastResult) and present == Set())

  run putOfAnAbsentKeyCallsNoUserCodeTest =
    init
      .then(begin(Put, 2))
      .then(begin(Remove, 1))
      .expect(phase == Idle and not(lastResult) and present == Set(2))

  run bugUserCodeUnderTheLockTest =
    init
      .then(begin(Put, 1))
      .then(beginBugUnderTheLock(Put, 1))
      .expect(phase == InUserCode and holdsLock and not(noUserCodeUnderTheLock) and not(invariant))
}
