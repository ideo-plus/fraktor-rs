// The execution permit of a system (#688, #689;
// crates/fraktor-actor/src/kernel/executor/gated_executor.rs and
// crates/fraktor-actor/src/adaptor/held_permits.rs).
//
// A thread here is an execution context. A `std` build tells threads apart
// by the thread local of `held_permits.rs`. A `no_std` build tells contexts
// apart by the one the boundary names (`ShardBoundary::reentry_context_id`):
// the gate records that context as the holder while it holds the permit,
// and a call reuses the permit only when its context is the holder. Both
// keep `takenAt` below. The runs are replayed against both builds by
// tools/no-std-reentry-verify/tests/execution_permit_mbt.rs, and random
// traces of `step` against the `std` build by
// crates/fraktor-actor/src/kernel/executor/execution_permit_mbt_test.rs.
//
// Each system has one permit. A thread that calls into a system either
// takes the permit, reuses the permit it already holds further out on its
// own call stack, or is refused at once when another thread holds it
// (`already borrowed: re-entrant or concurrent use`, until stage 5, #256).
// A call that returns or unwinds gives back only what it took: a reuse
// gives back nothing, and the call that took the permit releases it.
//
// A thread's call stack is `depth` frames deep. Frame `i` of thread `t`
// calls into system `frameSys(t, i)`, and `frameTake(t, i)` says whether
// that call took the permit or reuses one taken further out. `takenAt` is
// the record of the permits each thread holds, the thread local of
// `held_permits.rs`, which the implementation reads to choose between
// taking and reusing: the frame that took the permit of a system, or
// `NOT_HELD`. The invariants tie it to the owner of each permit and to the
// frames on the stack. Two threads and two
// systems are the least that show a refusal and a call through another
// system, and three frames the least that show both inside one stack.
module execution_permit {
  // Threads and systems are 1 and 2; 0 is "none" for the owner.
  pure val threads = Set(1, 2)
  pure val systems = Set(1, 2)
  pure val slots = Set(0, 1, 2)
  pure val maxDepth = 3

  // The outcome of the last step, for the runs below.
  pure val TAKEN = 1
  pure val REUSED = 2
  pure val REFUSED = 3
  pure val RETURNED = 4

  var depth: int -> int
  var frameSys: (int, int) -> int
  var frameTake: (int, int) -> bool
  var takenAt: (int, int) -> int
  var owner: int -> int
  var last: int
  // The thread and the system of the last step, for the replay of
  // tools/no-std-reentry-verify: 0 when the step names none. An unwind
  // returns like a leave and names no system.
  var lastThread: int
  var lastSystem: int

  pure val NOT_HELD = maxDepth

  def held(t: int, s: int): bool = takenAt.get((t, s)) != NOT_HELD

  action init = all {
    depth' = threads.mapBy(_ => 0),
    frameSys' = tuples(threads, slots).mapBy(_ => 1),
    frameTake' = tuples(threads, slots).mapBy(_ => false),
    takenAt' = tuples(threads, systems).mapBy(_ => NOT_HELD),
    owner' = systems.mapBy(_ => 0),
    last' = 0,
    lastThread' = 0,
    lastSystem' = 0,
  }

  action push(t: int, s: int, take: bool): bool = all {
    depth' = depth.set(t, depth.get(t) + 1),
    frameSys' = frameSys.set((t, depth.get(t)), s),
    frameTake' = frameTake.set((t, depth.get(t)), take),
  }

  // A call into `s` from thread `t` (`Executor::lend`).
  action call(t: int, s: int): bool = all {
    depth.get(t) < maxDepth,
    lastThread' = t,
    lastSystem' = s,
    if (held(t, s)) all {
      push(t, s, false),
      takenAt' = takenAt,
      owner' = owner,
      last' = REUSED,
    } else if (owner.get(s) == 0) all {
      push(t, s, true),
      takenAt' = takenAt.set((t, s), depth.get(t)),
      owner' = owner.set(s, t),
      last' = TAKEN,
    } else all {
      depth' = depth,
      frameSys' = frameSys,
      frameTake' = frameTake,
      takenAt' = takenAt,
      owner' = owner,
      last' = REFUSED,
    },
  }

  // The innermost call of `t` returns or unwinds.
  action leave(t: int): bool = all {
    depth.get(t) > 0,
    val top = depth.get(t) - 1
    val took = frameTake.get((t, top))
    val s = frameSys.get((t, top))
    all {
      depth' = depth.set(t, top),
      frameSys' = frameSys,
      frameTake' = frameTake,
      takenAt' = if (took) takenAt.set((t, s), NOT_HELD) else takenAt,
      owner' = if (took) owner.set(s, 0) else owner,
      last' = RETURNED,
      lastThread' = t,
      lastSystem' = s,
    },
  }

  // A panic unwinds every call of `t`.
  action unwindAll(t: int): bool = all {
    depth.get(t) > 0,
    depth' = depth.set(t, 0),
    frameSys' = frameSys,
    frameTake' = frameTake,
    takenAt' = tuples(threads, systems).mapBy(p => if (p._1 == t) NOT_HELD else takenAt.get(p)),
    owner' = systems.mapBy(s => if (held(t, s)) 0 else owner.get(s)),
    last' = RETURNED,
    lastThread' = t,
    lastSystem' = 0,
  }

  action step = {
    nondet t = threads.oneOf()
    nondet s = systems.oneOf()
    any { call(t, s), leave(t), unwindAll(t) }
  }

  // At most one thread drives a system.
  val oneDriver = systems.forall(s => not(held(1, s) and held(2, s)))

  // The owner of a permit is the thread whose record holds it.
  val ownerMatchesRecord = tuples(threads, systems).forall(p => (owner.get(p._2) == p._1) == held(p._1, p._2))

  // A held permit names a taking frame of its system on the stack.
  val recordNamesATake = threads.forall(t => systems.forall(s => slots.forall(i =>
    takenAt.get((t, s)) == i implies (i < depth.get(t) and frameTake.get((t, i)) and frameSys.get((t, i)) == s)
  )))

  // Every frame on the stack is the take the record names, or a reuse
  // above it.
  val framesMatchRecord = threads.forall(t => systems.forall(s => slots.forall(i =>
    (i < depth.get(t) and frameSys.get((t, i)) == s)
      implies (if (frameTake.get((t, i))) takenAt.get((t, s)) == i else takenAt.get((t, s)) < i)
  )))

  val invariant = oneDriver and ownerMatchesRecord and recordNamesATake and framesMatchRecord

  // Each run below has a Rust counterpart in
  // crates/fraktor-actor/tests/system_reentry_test.rs that drives the real
  // executor through the same steps, and every run is replayed step by step
  // against both builds from the fixture
  // tools/no-std-reentry-verify/tests/execution_permit_traces.json
  // (scripts/execution_permit_traces.py).

  // Reentry from receive on the same thread is reused
  // (`run_one_from_receive_delivers_to_another_actor_before_the_receive_returns`).
  run sameThreadReentryIsReusedTest =
    init.then(call(1, 1)).expect(last == TAKEN)
      .then(call(1, 1)).expect(last == REUSED)
      .then(leave(1)).expect(owner.get(1) == 1)
      .then(leave(1)).expect(owner.get(1) == 0)

  // Another thread is refused while the first one drives the system
  // (`another_thread_is_refused_while_a_receive_drives_the_system`).
  run anotherThreadIsRefusedTest =
    init.then(call(1, 1))
      .then(call(2, 1)).expect(last == REFUSED and owner.get(1) == 1 and depth.get(2) == 0)

  // A call through another system reaches the first system again
  // (`reentry_through_another_system_reaches_the_first_system_again`).
  run reentryThroughAnotherSystemTest =
    init.then(call(1, 1)).then(call(1, 2)).expect(last == TAKEN)
      .then(call(1, 1)).expect(last == REUSED and owner.get(1) == 1 and owner.get(2) == 1)

  // An unwind gives every permit back, so another thread can take it
  // (`the_system_is_free_again_after_a_nested_call_unwinds`).
  run unwindReturnsThePermitTest =
    init.then(call(1, 1)).then(call(1, 1)).then(call(1, 2))
      .then(unwindAll(1)).expect(owner.get(1) == 0 and owner.get(2) == 0)
      .then(call(2, 1)).expect(last == TAKEN)

  // Two threads, each inside its own calls, meet on both systems: a permit
  // given back by a return is taken by the other thread, and each thread
  // keeps reusing only the permits it holds
  // (`the_hold_ends_when_the_call_returns` and
  // `another_context_is_refused_while_a_receive_runs` in
  // tools/no-std-reentry-verify/tests/declared_context.rs).
  run interleavedThreadsTest =
    init.then(call(1, 1)).expect(last == TAKEN)
      .then(call(1, 2)).expect(last == TAKEN)
      .then(call(2, 2)).expect(last == REFUSED)
      .then(call(2, 1)).expect(last == REFUSED)
      .then(leave(1)).expect(owner.get(2) == 0)
      .then(call(2, 2)).expect(last == TAKEN)
      .then(call(1, 1)).expect(last == REUSED)
      .then(call(1, 2)).expect(last == REFUSED)
      .then(call(2, 2)).expect(last == REUSED)
      .then(leave(2)).then(leave(2)).expect(owner.get(2) == 0)
      .then(call(1, 2)).expect(last == TAKEN and owner.get(1) == 1 and owner.get(2) == 1 and invariant)
}
