// The execution permit of a system (#688, #689;
// crates/fraktor-actor-kernel/src/kernel/executor/gated_executor.rs and
// crates/fraktor-actor/src/adaptor/held_permits.rs).
//
// A thread here is an execution context. A `std` build tells threads apart
// by the thread local of `held_permits.rs`. A `no_std` build tells contexts
// apart by the one the boundary names (`ShardBoundary::reentry_context_id`):
// the gate records that context as the holder while it holds the permit,
// and a call reuses the permit only when its context is the holder. Both
// keep `takenAt` below. The reentry and dead-letter runs are replayed against
// both builds by tools/no-std-reentry-verify/tests/execution_permit_mbt.rs.
// The kernel MBT in execution_permit_mbt_test.rs replays random traces of
// `step` and a fixed publication trace on the threaded test host.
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
  // The outcomes of `readDeadLetters` below, which leaves the stacks and
  // the permits as they are. Only the broken version reaches READ_REFUSED.
  pure val READ = 5
  pure val READ_REFUSED = 6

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

  // A read of the system's dead letters from `t`, through the handle an
  // actor took with `context.system()` before it stopped (#430, Pekko's
  // `ActorLifeCycleSpec` "have a non null context after termination"). The
  // handle the executor owns is read without the permit, so a read from a
  // thread while another one drives the system answers at once. With
  // `borrows`, the read goes through the permit, as before #430: it reuses a
  // permit its thread holds and is refused while another thread holds it.
  action readDeadLettersWith(t: int, s: int, borrows: bool): bool = all {
    depth' = depth,
    frameSys' = frameSys,
    frameTake' = frameTake,
    takenAt' = takenAt,
    owner' = owner,
    last' = if (borrows and owner.get(s) != 0 and owner.get(s) != t) READ_REFUSED else READ,
    lastThread' = t,
    lastSystem' = s,
  }

  action readDeadLetters(t: int, s: int): bool = readDeadLettersWith(t, s, false)

  action bugReadDeadLettersBorrowing(t: int, s: int): bool = readDeadLettersWith(t, s, true)

  // The second loan of a publication (Executor::try_lend, #688 C8).
  // While the permit is held, its holder can finish publication inline.
  // Another context gets no loan, so publication is deferred.
  action publicationSecondLend(t: int, s: int, reuse: bool): bool = all {
    owner.get(s) != 0,
    depth' = depth,
    frameSys' = frameSys,
    frameTake' = frameTake,
    takenAt' = takenAt,
    owner' = owner,
    last' = if (reuse and held(t, s)) REUSED else REFUSED,
    lastThread' = t,
    lastSystem' = s,
  }

  // Thread 1 enters system 1 and leaves after `caller` tries the second loan.
  // The singleton picks carry both IDs into the replay.
  action stepPublicationWith(caller: int, reuse: bool): bool = {
    nondet t = Set(if (last == TAKEN) caller else 1).oneOf()
    nondet s = Set(1).oneOf()
    any {
      all { last == 0, call(t, s) },
      all { last == TAKEN, publicationSecondLend(t, s, reuse) },
      all { last == REUSED or last == REFUSED, leave(t) },
    }
  }

  action stepPublication = stepPublicationWith(1, true)

  action stepPublicationFromAnotherContext = stepPublicationWith(2, true)

  action stepPublicationWithoutReuse = stepPublicationWith(1, false)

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

  // A read of the dead letters is never refused (#430).
  val deadLettersAnswer = last != READ_REFUSED

  val invariant = oneDriver and ownerMatchesRecord and recordNamesATake and framesMatchRecord and deadLettersAnswer

  // The runs of `call`, `leave` and `unwindAll` below have a Rust
  // counterpart in crates/fraktor-actor/tests/system_reentry_test.rs that
  // drives the real executor through the same steps. Every run that is not a
  // broken version is replayed step by step against both builds from the
  // fixture tools/no-std-reentry-verify/tests/execution_permit_traces.json
  // (scripts/execution_permit_traces.py), and the broken version of
  // `readDeadLetters` from a fixture of its own.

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

  // A handle kept from a stopped actor reads the dead letters while another
  // thread drives the system, from its own thread and from the driver
  // (`a_handle_from_a_stopped_actor_reads_dead_letters_on_another_thread`).
  run deadLettersFromAnotherThreadTest =
    init.then(readDeadLetters(2, 1)).expect(last == READ)
      .then(call(1, 1)).expect(last == TAKEN)
      .then(readDeadLetters(2, 1)).expect(last == READ and owner.get(1) == 1)
      .then(readDeadLetters(1, 1)).expect(last == READ)
      .then(leave(1)).expect(owner.get(1) == 0 and invariant)

  // The broken version breaks the invariant.
  run bugReadDeadLettersBorrowingTest =
    init.then(call(1, 1)).then(bugReadDeadLettersBorrowing(2, 1)).expect(not(deadLettersAnswer))

  run publicationSecondLendTest = {
    nondet caller = threads.oneOf()
    val expected = if (caller == 1) REUSED else REFUSED
    init.then(stepPublicationWith(caller, true)).expect(last == TAKEN)
      .then(stepPublicationWith(caller, true)).expect(last == expected and owner.get(1) == 1)
      .then(stepPublicationWith(caller, true)).expect(last == RETURNED and owner.get(1) == 0 and invariant)
  }
}
