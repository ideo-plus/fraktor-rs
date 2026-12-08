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
//
// The PR's Quint Verify explores 3 steps (`quint-verify/execution_permit.json`,
// #259): with the calling-thread run of #259 the state space grew, and 4 steps
// took 175 s against 47 s before. What only 4 or more steps reach is left to
// the full verification (5 steps) and to `quint run`: for example a thread
// whose calling-thread run holds one permit, takes a second on a pool, sleeps
// in it, and has another thread wait for the first (the counterexample that
// fixed `canSleep`, `bugSleepIgnoringCallingThreadTest`). The runs
// `withinThreeSteps*Test` show every action of `step` within 3 steps.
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
  // A call into a system that runs on a pool (#256): it waits for the
  // permit instead of being refused, and the holder hands the permit to the
  // waiter that came first when it gives the permit back.
  pure val WAITING = 7
  pure val HANDED = 8
  // A caller that waits for work without holding the permit
  // (`await_envelope`, #256), and its waking.
  pure val SLEPT = 9
  // A run of a calling-thread mailbox that finds the permit held by another
  // thread: it takes nothing and leaves the run to that thread (#259, #1831).
  pure val DEFERRED = 10
  // The broken version of a call that is refused while a calling-thread run
  // of another thread holds the permit, instead of waiting for it.
  pure val CT_REFUSED = 11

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
  // The systems whose callers wait for the permit: those that run on a pool
  // (#256, stage 5a of #234). A call into another system is refused at once.
  var pooled: Set[int]
  // The system each thread waits for, or 0. A waiting thread does nothing
  // until the permit is handed to it.
  var waiting: int -> int
  // The threads that wait for each system's permit, first come first.
  // The thread that waits for each system's permit, or 0. With two threads
  // at most one waits for a system: its holder cannot wait for it, so the
  // first come is the only one, and a slot stands for the queue.
  var waiters: int -> int
  // The system each thread sleeps in while it waits for work, or 0
  // (`await_envelope`). A sleeping thread does nothing until it wakes.
  var sleeping: int -> int
  // The thread whose calling-thread run took each system's permit on its
  // sender's thread, or 0 (#259). While one holds the permit of a system
  // without a pool, a caller from another thread waits for it as for a
  // system on a pool, as Pekko's `CallingThreadDispatcher` waits for the
  // actor's lock (`CallingThreadDispatcher.scala:310-336`); the holder's
  // permit counts as one others wait for (W1).
  var ctOwner: int -> int

  pure val NOT_HELD = maxDepth

  def held(t: int, s: int): bool = takenAt.get((t, s)) != NOT_HELD

  // W1 looks at the permits of systems with waiters only: a system without
  // them makes no one wait, so its permit closes no circle of waits.
  def holdsAWaitedPermit(t: int): bool = systems.exists(s => (pooled.contains(s) or ctOwner.get(s) == t) and held(t, s))

  // Whether a caller of `s` that holds no waited permit waits for it.
  def waitedFor(s: int): bool = pooled.contains(s) or ctOwner.get(s) != 0

  def idle(t: int): bool = waiting.get(t) == 0 and sleeping.get(t) == 0

  action initWith(pool: Set[int]): bool = all {
    pooled' = pool,
    waiting' = threads.mapBy(_ => 0),
    waiters' = systems.mapBy(_ => 0),
    sleeping' = threads.mapBy(_ => 0),
    ctOwner' = systems.mapBy(_ => 0),
    depth' = threads.mapBy(_ => 0),
    frameSys' = tuples(threads, slots).mapBy(_ => 1),
    frameTake' = tuples(threads, slots).mapBy(_ => false),
    takenAt' = tuples(threads, systems).mapBy(_ => NOT_HELD),
    owner' = systems.mapBy(_ => 0),
    last' = 0,
    lastThread' = 0,
    lastSystem' = 0,
  }

  // A system that refuses another thread at once: one without a pool, as
  // every system was before #256, and every system of a no_std build.
  action initRefusing = initWith(Set())

  action init = initAny

  action keepWaits = all {
    pooled' = pooled, waiting' = waiting, waiters' = waiters, sleeping' = sleeping, ctOwner' = ctOwner,
  }

  // Any systems may run on a pool, for the random runs.
  action initAny = {
    nondet pool = systems.powerset().oneOf()
    initWith(pool)
  }

  action push(t: int, s: int, take: bool): bool = all {
    depth' = depth.set(t, depth.get(t) + 1),
    frameSys' = frameSys.set((t, depth.get(t)), s),
    frameTake' = frameTake.set((t, depth.get(t)), take),
  }

  // A call into `s` from thread `t` (`Executor::lend`). With `mayWaitHolding`,
  // the broken version, a thread waits even while it holds another permit.
  // With `ignoresCallingThread`, the broken version, a caller is refused
  // while a calling-thread run holds the permit of a system without a pool.
  action callWith(t: int, s: int, mayWaitHolding: bool, ignoresCallingThread: bool): bool = all {
    idle(t),
    depth.get(t) < maxDepth,
    lastThread' = t,
    lastSystem' = s,
    pooled' = pooled,
    sleeping' = sleeping,
    ctOwner' = ctOwner,
    if (held(t, s)) all {
      push(t, s, false),
      takenAt' = takenAt,
      owner' = owner,
      last' = REUSED,
      waiting' = waiting,
      waiters' = waiters,
    } else if (owner.get(s) == 0) all {
      push(t, s, true),
      takenAt' = takenAt.set((t, s), depth.get(t)),
      owner' = owner.set(s, t),
      last' = TAKEN,
      waiting' = waiting,
      waiters' = waiters,
    } else if (ignoresCallingThread and not(pooled.contains(s)) and ctOwner.get(s) != 0 and not(holdsAWaitedPermit(t))) all {
      depth' = depth,
      frameSys' = frameSys,
      frameTake' = frameTake,
      takenAt' = takenAt,
      owner' = owner,
      last' = CT_REFUSED,
      waiting' = waiting,
      waiters' = waiters,
    } else if (waitedFor(s) and (mayWaitHolding or not(holdsAWaitedPermit(t)))) all {
      // W1: only a thread that holds no permit waits.
      depth' = depth,
      frameSys' = frameSys,
      frameTake' = frameTake,
      takenAt' = takenAt,
      owner' = owner,
      last' = WAITING,
      waiting' = waiting.set(t, s),
      waiters' = waiters.set(s, t),
    } else all {
      depth' = depth,
      frameSys' = frameSys,
      frameTake' = frameTake,
      takenAt' = takenAt,
      owner' = owner,
      last' = REFUSED,
      waiting' = waiting,
      waiters' = waiters,
    },
  }

  action call(t: int, s: int): bool = callWith(t, s, false, false)

  action bugCallWaitingWhileHolding(t: int, s: int): bool = callWith(t, s, true, false)

  action bugCallIgnoringCallingThreadRun(t: int, s: int): bool = callWith(t, s, false, true)

  // A run of a calling-thread mailbox on thread `t`, the sender's thread, for
  // an actor of `s` (`Executor::try_lend_calling_thread`). It reuses a permit
  // `t` holds, takes a free one and marks it as its own, and otherwise takes
  // nothing: the thread that holds the permit runs it later (#1831).
  action callCallingThread(t: int, s: int): bool = all {
    idle(t),
    depth.get(t) < maxDepth,
    lastThread' = t,
    lastSystem' = s,
    pooled' = pooled,
    sleeping' = sleeping,
    waiting' = waiting,
    waiters' = waiters,
    if (held(t, s)) all {
      push(t, s, false),
      takenAt' = takenAt,
      owner' = owner,
      ctOwner' = ctOwner,
      last' = REUSED,
    } else if (owner.get(s) == 0) all {
      push(t, s, true),
      takenAt' = takenAt.set((t, s), depth.get(t)),
      owner' = owner.set(s, t),
      ctOwner' = ctOwner.set(s, t),
      last' = TAKEN,
    } else all {
      depth' = depth,
      frameSys' = frameSys,
      frameTake' = frameTake,
      takenAt' = takenAt,
      owner' = owner,
      ctOwner' = ctOwner,
      last' = DEFERRED,
    },
  }

  // A thread waits for work in the system of its innermost call
  // (`await_envelope`) when that call took the permit of a system with
  // waiters and it holds no other such permit (`sleep_released`): it gives
  // the permit back as a leave does, so that a waiter takes it, and sleeps.
  // `wake` takes it back. The permits of outer calls into systems without
  // waiters stay held: no one waits for them.
  def canSleep(t: int): bool = idle(t) and depth.get(t) > 0 and {
    val top = depth.get(t) - 1
    val s = frameSys.get((t, top))
    frameTake.get((t, top)) and pooled.contains(s)
      and systems.forall(other => (other != s and (pooled.contains(other) or ctOwner.get(other) == t))
        implies not(held(t, other)))
  }

  action sleep(t: int): bool = all { canSleep(t), giveBack(t, false, true) }

  // The broken version of `canSleep` from before #259 counts only the
  // permits of systems on a pool as waited for, so a thread whose
  // calling-thread run holds a permit gives back another and sleeps, while a
  // caller waits for the first (`quint verify`'s counterexample, fixed to
  // match `GatedExecutor::sleep_released`).
  def canSleepIgnoringCallingThread(t: int): bool = idle(t) and depth.get(t) > 0 and {
    val top = depth.get(t) - 1
    val s = frameSys.get((t, top))
    frameTake.get((t, top)) and pooled.contains(s)
      and systems.forall(other => (other != s and pooled.contains(other)) implies not(held(t, other)))
  }

  action bugSleepIgnoringCallingThread(t: int): bool = all {
    canSleepIgnoringCallingThread(t), giveBack(t, false, true),
  }

  // The broken version sleeps holding the permit.
  action bugSleepHolding(t: int): bool = all {
    canSleep(t),
    val s = frameSys.get((t, depth.get(t) - 1))
    all {
      depth' = depth,
      frameSys' = frameSys,
      frameTake' = frameTake,
      takenAt' = takenAt,
      owner' = owner,
      waiting' = waiting,
      waiters' = waiters,
      pooled' = pooled,
      ctOwner' = ctOwner,
      sleeping' = sleeping.set(t, s),
      last' = SLEPT,
      lastThread' = t,
      lastSystem' = s,
    },
  }

  // A sleeping thread wakes and takes the permit back, or waits for it
  // behind the callers that came first. A thread that slept holding it
  // (the broken version) still holds it.
  action wake(t: int): bool = all {
    waiting.get(t) == 0,
    sleeping.get(t) != 0,
    ctOwner' = ctOwner,
    val s = sleeping.get(t)
    if (held(t, s)) all {
      depth' = depth,
      frameSys' = frameSys,
      frameTake' = frameTake,
      takenAt' = takenAt,
      owner' = owner,
      waiting' = waiting,
      waiters' = waiters,
      pooled' = pooled,
      sleeping' = sleeping.set(t, 0),
      last' = REUSED,
      lastThread' = t,
      lastSystem' = s,
    } else all {
      sleeping' = sleeping.set(t, 0),
      pooled' = pooled,
      lastThread' = t,
      lastSystem' = s,
      if (owner.get(s) == 0) all {
        push(t, s, true),
        takenAt' = takenAt.set((t, s), depth.get(t)),
        owner' = owner.set(s, t),
        last' = TAKEN,
        waiting' = waiting,
        waiters' = waiters,
      } else all {
        depth' = depth,
        frameSys' = frameSys,
        frameTake' = frameTake,
        takenAt' = takenAt,
        owner' = owner,
        last' = WAITING,
        waiting' = waiting.set(t, s),
        waiters' = waiters.set(s, t),
      },
    },
  }

  // Who holds `s` after its holder gives it back: the first waiter, or no one.
  def nextOwner(s: int): int = waiters.get(s)

  // The innermost call of `t` returns or unwinds. A permit it gives back
  // goes to the first thread that waits for it, whose call then takes it;
  // with `barges`, the broken version, it is left free for anyone.
  action giveBack(t: int, barges: bool, sleeps: bool): bool = all {
    idle(t),
    depth.get(t) > 0,
    pooled' = pooled,
    val top = depth.get(t) - 1
    val took = frameTake.get((t, top))
    val s = frameSys.get((t, top))
    val w = if (took and not(barges)) nextOwner(s) else 0
    all {
      takenAt' = if (w != 0) takenAt.set((t, s), NOT_HELD).set((w, s), depth.get(w))
        else if (took) takenAt.set((t, s), NOT_HELD) else takenAt,
      owner' = if (took) owner.set(s, w) else owner,
      // The run that took the permit gives it back; a waiter it is handed
      // to holds it as an ordinary call.
      ctOwner' = if (took) ctOwner.set(s, 0) else ctOwner,
      depth' = if (w != 0) depth.set(t, top).set(w, depth.get(w) + 1) else depth.set(t, top),
      frameSys' = if (w != 0) frameSys.set((w, depth.get(w)), s) else frameSys,
      frameTake' = if (w != 0) frameTake.set((w, depth.get(w)), true) else frameTake,
      waiting' = if (w != 0) waiting.set(w, 0) else waiting,
      waiters' = if (w != 0) waiters.set(s, 0) else waiters,
      sleeping' = if (sleeps) sleeping.set(t, s) else sleeping,
      last' = if (sleeps) SLEPT else if (w != 0) HANDED else RETURNED,
      lastThread' = t,
      lastSystem' = s,
    },
  }

  action leaveWith(t: int, barges: bool): bool = giveBack(t, barges, false)

  action leave(t: int): bool = leaveWith(t, false)

  action bugLeaveBarging(t: int): bool = leaveWith(t, true)

  // The thread that is handed `s` when `t` unwinds, or 0.
  def heirOn(t: int, s: int): int = if (held(t, s)) nextOwner(s) else 0

  // Whether `u` is handed a permit when `t` unwinds: the one system it
  // waits for, when `t` holds it.
  def handed(t: int, u: int): bool = u != t and waiting.get(u) != 0 and held(t, waiting.get(u))

  // A panic unwinds every call of `t`, and each permit it gives back goes
  // to the first thread that waits for it, as a leave does.
  action unwindAll(t: int): bool = all {
    idle(t),
    depth.get(t) > 0,
    pooled' = pooled,
    sleeping' = sleeping,
    depth' = threads.mapBy(u => if (u == t) 0 else if (handed(t, u)) depth.get(u) + 1 else depth.get(u)),
    frameSys' = tuples(threads, slots).mapBy(p =>
      if (handed(t, p._1) and p._2 == depth.get(p._1)) waiting.get(p._1) else frameSys.get(p)),
    frameTake' = tuples(threads, slots).mapBy(p =>
      if (handed(t, p._1) and p._2 == depth.get(p._1)) true else frameTake.get(p)),
    takenAt' = tuples(threads, systems).mapBy(p =>
      if (p._1 == t) NOT_HELD else if (heirOn(t, p._2) == p._1) depth.get(p._1) else takenAt.get(p)),
    owner' = systems.mapBy(s => if (held(t, s)) heirOn(t, s) else owner.get(s)),
    ctOwner' = systems.mapBy(s => if (held(t, s)) 0 else ctOwner.get(s)),
    waiting' = threads.mapBy(u => if (handed(t, u)) 0 else waiting.get(u)),
    waiters' = systems.mapBy(s => if (heirOn(t, s) != 0) 0 else waiters.get(s)),
    last' = if (systems.exists(s => heirOn(t, s) != 0)) HANDED else RETURNED,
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
    keepWaits,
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
    keepWaits,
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

  // A system with a pool, for the fixed replay of a calling-thread run that
  // sleeps. The pick keeps the name the replay reads.
  action initPooledOne = {
    nondet pool = Set(Set(1)).oneOf()
    initWith(pool)
  }

  // Thread 1's calling-thread run takes the permit of the pooled system 1,
  // thread 2 waits for it, and thread 1 sleeps: the run holds that one
  // permit, so the sleep hands it to thread 2 (#259). Random traces rarely
  // reach this order; the replay of this step fixes it.
  action stepCallingThreadSleep = {
    nondet t = Set(if (last == TAKEN) 2 else 1).oneOf()
    nondet s = Set(1).oneOf()
    any {
      all { last == 0, callCallingThread(t, s) },
      all { last == TAKEN, call(t, s) },
      all { last == WAITING, sleep(t) },
    }
  }

  // A deadline-bounded wait probe (`Executor::try_lend`, #2008).
  // With `usesTryLend`, the caller never blocks waiting for a permit held by
  // another thread (returns REFUSED immediately when busy, TAKEN when free,
  // REUSED when already held by `t`). With `not(usesTryLend)`, the broken
  // version calls `Executor::lend` (`call`), entering WAITING on a pooled
  // system and stalling past its deadline.
  action deadlineWaitProbeWith(t: int, s: int, usesTryLend: bool): bool =
    if (usesTryLend) all {
      idle(t),
      keepWaits,
      depth' = depth,
      frameSys' = frameSys,
      frameTake' = frameTake,
      takenAt' = takenAt,
      owner' = owner,
      last' = if (held(t, s)) REUSED else if (owner.get(s) == 0) TAKEN else REFUSED,
      lastThread' = t,
      lastSystem' = s,
    } else call(t, s)

  action tryLendProbe(t: int, s: int): bool = deadlineWaitProbeWith(t, s, true)

  // Thread 1 (pool worker) holds system 1's permit while running a factory,
  // thread 2 (deadline wait) probes system 1, then thread 1 leaves.
  action stepDeadlineWaitWith(usesTryLend: bool): bool = {
    nondet t = Set(if (last == TAKEN) 2 else 1).oneOf()
    nondet s = Set(1).oneOf()
    any {
      all { last == 0, call(t, s) },
      all { last == TAKEN, deadlineWaitProbeWith(t, s, usesTryLend) },
      all { last == REFUSED, leave(t) },
    }
  }

  action stepDeadlineWait = stepDeadlineWaitWith(true)

  action stepDeadlineWaitBlocking = stepDeadlineWaitWith(false)

  action step = {
    nondet t = threads.oneOf()
    nondet s = systems.oneOf()
    any { call(t, s), callCallingThread(t, s), leave(t), unwindAll(t), sleep(t), wake(t) }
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

  // W1 (#256): a thread waits only while it holds no permit of a system
  // with waiters.
  val waiterHoldsNothing = threads.forall(t => waiting.get(t) != 0 implies not(holdsAWaitedPermit(t)))

  // No two threads wait for each other's permits.
  val noWaitCycle = tuples(threads, threads).forall(p =>
    not(waiting.get(p._1) != 0 and owner.get(waiting.get(p._1)) == p._2
      and waiting.get(p._2) != 0 and owner.get(waiting.get(p._2)) == p._1))

  // A permit someone waits for is held: the holder hands it over and does
  // not leave it free for a thread that comes later (#256).
  val noFreePermitWithWaiters = systems.forall(s => owner.get(s) == 0 implies waiters.get(s) == 0)

  // A thread is on the list of the system it waits for, once, and only a
  // system on a pool has waiters.
  val waitersMatchWaiting = systems.forall(s => threads.forall(t => (waiting.get(t) == s) == (waiters.get(s) == t)))
    and systems.forall(s => waiters.get(s) != 0 implies waitedFor(s))

  // Nobody waits for a permit whose holder sleeps: the holder would wake only
  // for work the waiter may be the one to bring (#256).
  val noWaitOnASleeper = threads.forall(t =>
    waiting.get(t) != 0 implies sleeping.get(owner.get(waiting.get(t))) == 0)

  // A caller is never refused while a calling-thread run of another thread
  // holds the permit and the caller holds no waited permit (#259).
  val callingThreadRunIsWaitedFor = last != CT_REFUSED

  // Only a calling-thread run's own thread is recorded as its holder.
  val ctOwnerHolds = systems.forall(s => ctOwner.get(s) != 0 implies owner.get(s) == ctOwner.get(s))

  // A deadline-bounded wait on thread 2 never blocks waiting for system 1's
  // permit while a pool worker holds it (#2008).
  val InvDeadlineWaitNeverBlocksOnPermit = waiting.get(2) == 0 and waiters.get(1) == 0

  val invariant = oneDriver and ownerMatchesRecord and recordNamesATake and framesMatchRecord and deadLettersAnswer
    and waiterHoldsNothing and noWaitCycle and noFreePermitWithWaiters and waitersMatchWaiting and noWaitOnASleeper
    and callingThreadRunIsWaitedFor and ctOwnerHolds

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
    initRefusing.then(call(1, 1)).expect(last == TAKEN)
      .then(call(1, 1)).expect(last == REUSED)
      .then(leave(1)).expect(owner.get(1) == 1)
      .then(leave(1)).expect(owner.get(1) == 0)

  // Another thread is refused while the first one drives the system
  // (`another_thread_is_refused_while_a_receive_drives_the_system`).
  run anotherThreadIsRefusedTest =
    initRefusing.then(call(1, 1))
      .then(call(2, 1)).expect(last == REFUSED and owner.get(1) == 1 and depth.get(2) == 0)

  // A call through another system reaches the first system again
  // (`reentry_through_another_system_reaches_the_first_system_again`).
  run reentryThroughAnotherSystemTest =
    initRefusing.then(call(1, 1)).then(call(1, 2)).expect(last == TAKEN)
      .then(call(1, 1)).expect(last == REUSED and owner.get(1) == 1 and owner.get(2) == 1)

  // An unwind gives every permit back, so another thread can take it
  // (`the_system_is_free_again_after_a_nested_call_unwinds`).
  run unwindReturnsThePermitTest =
    initRefusing.then(call(1, 1)).then(call(1, 1)).then(call(1, 2))
      .then(unwindAll(1)).expect(owner.get(1) == 0 and owner.get(2) == 0)
      .then(call(2, 1)).expect(last == TAKEN)

  // Two threads, each inside its own calls, meet on both systems: a permit
  // given back by a return is taken by the other thread, and each thread
  // keeps reusing only the permits it holds
  // (`the_hold_ends_when_the_call_returns` and
  // `another_context_is_refused_while_a_receive_runs` in
  // tools/no-std-reentry-verify/tests/declared_context.rs).
  run interleavedThreadsTest =
    initRefusing.then(call(1, 1)).expect(last == TAKEN)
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
    initRefusing.then(readDeadLetters(2, 1)).expect(last == READ)
      .then(call(1, 1)).expect(last == TAKEN)
      .then(readDeadLetters(2, 1)).expect(last == READ and owner.get(1) == 1)
      .then(readDeadLetters(1, 1)).expect(last == READ)
      .then(leave(1)).expect(owner.get(1) == 0 and invariant)

  // The broken version breaks the invariant.
  run bugReadDeadLettersBorrowingTest =
    initRefusing.then(call(1, 1)).then(bugReadDeadLettersBorrowing(2, 1)).expect(not(deadLettersAnswer))

  run publicationSecondLendTest = {
    nondet caller = threads.oneOf()
    val expected = if (caller == 1) REUSED else REFUSED
    initRefusing.then(stepPublicationWith(caller, true)).expect(last == TAKEN)
      .then(stepPublicationWith(caller, true)).expect(last == expected and owner.get(1) == 1)
      .then(stepPublicationWith(caller, true)).expect(last == RETURNED and owner.get(1) == 0 and invariant)
  }

  // A thread waits for the permit of a system on a pool and is handed it
  // when the holder returns.
  run waitOnAPoolTest =
    initWith(Set(1)).then(call(1, 1)).expect(last == TAKEN)
      .then(call(2, 1)).expect(last == WAITING and waiting.get(2) == 1 and depth.get(2) == 0)
      .then(leave(1)).expect(last == HANDED and owner.get(1) == 2 and depth.get(2) == 1 and waiting.get(2) == 0)
      .then(leave(2)).expect(last == RETURNED and owner.get(1) == 0 and invariant)

  // W1: a thread that holds a permit is refused instead of waiting, so two
  // threads never wait for each other.
  run aHolderIsRefusedOnAPoolTest =
    initWith(Set(1, 2)).then(call(1, 1)).then(call(2, 2))
      .then(call(1, 2)).expect(last == REFUSED and waiting.get(1) == 0)
      .then(call(2, 1)).expect(last == REFUSED and waiting.get(2) == 0 and invariant)

  // The holder that gives the permit back to a waiter cannot take it again
  // ahead of the waiter: it waits behind.
  run theHolderWaitsBehindTheWaiterTest =
    initWith(Set(1)).then(call(1, 1)).then(call(2, 1))
      .then(leave(1)).expect(owner.get(1) == 2)
      .then(call(1, 1)).expect(last == WAITING and waiters.get(1) == 1)
      .then(leave(2)).expect(last == HANDED and owner.get(1) == 1 and invariant)

  // A holder that unwinds hands each permit to its first waiter.
  run anUnwindHandsThePermitOverTest =
    initWith(Set(1)).then(call(1, 1)).then(call(1, 1)).then(call(2, 1))
      .then(unwindAll(1)).expect(last == HANDED and owner.get(1) == 2 and depth.get(1) == 0 and invariant)

  // A system without a pool still refuses another thread at once.
  run aSystemWithoutAPoolStillRefusesTest =
    initWith(Set(2)).then(call(1, 1))
      .then(call(2, 1)).expect(last == REFUSED and waiting.get(2) == 0 and invariant)

  // The broken version that waits while holding a permit deadlocks.
  run bugCallWaitingWhileHoldingTest =
    initWith(Set(1, 2)).then(call(1, 1)).then(call(2, 2))
      .then(bugCallWaitingWhileHolding(1, 2)).expect(last == WAITING)
      .then(bugCallWaitingWhileHolding(2, 1)).expect(last == WAITING and not(noWaitCycle))

  // The broken version that leaves a given-back permit free lets a later
  // caller overtake the waiter.
  run bugLeaveBargingTest =
    initWith(Set(1)).then(call(1, 1)).then(call(2, 1))
      .then(bugLeaveBarging(1)).expect(not(noFreePermitWithWaiters))

  // A caller that waits for work gives the permit to a waiter while it
  // sleeps, and waits behind it to take it back.
  run aSleeperGivesThePermitToAWaiterTest =
    initWith(Set(1)).then(call(1, 1)).then(call(2, 1)).expect(last == WAITING)
      .then(sleep(1)).expect(last == SLEPT and owner.get(1) == 2 and depth.get(1) == 0 and invariant)
      .then(wake(1)).expect(last == WAITING and waiting.get(1) == 1)
      .then(leave(2)).expect(last == HANDED and owner.get(1) == 1 and depth.get(1) == 1 and invariant)

  // A thread whose outer call holds a system without waiters sleeps in its
  // inner call into a system with waiters: it gives back only the inner
  // permit, and takes it back on waking.
  run aSleeperKeepsTheOuterPermitOfASystemWithoutWaitersTest =
    initWith(Set(2)).then(call(1, 1)).then(call(1, 2)).then(sleep(1))
      .expect(last == SLEPT and owner.get(1) == 1 and owner.get(2) == 0 and depth.get(1) == 1 and invariant)
      .then(wake(1)).expect(last == TAKEN and owner.get(2) == 1 and depth.get(1) == 2 and invariant)

  // A sleeper wakes and takes the permit back when no one holds it.
  run aSleeperTakesTheFreePermitBackTest =
    initWith(Set(1)).then(call(1, 1)).then(sleep(1)).expect(owner.get(1) == 0)
      .then(wake(1)).expect(last == TAKEN and owner.get(1) == 1 and invariant)

  // The broken version sleeps holding the permit, and the waiter waits for
  // a sleeper.
  run bugSleepHoldingStallsTheWaiterTest =
    initWith(Set(1)).then(call(1, 1)).then(bugSleepHolding(1))
      .then(call(2, 1)).expect(last == WAITING and not(noWaitOnASleeper))

  // #259: a caller waits while a calling-thread run of another thread holds
  // the permit of a system without a pool, and takes it when the run gives
  // it back.
  run aCallWaitsForACallingThreadRunTest =
    initRefusing
      .then(callCallingThread(2, 1))
      .then(call(1, 1))
      .then(leave(2))
      .expect(owner.get(1) == 1 and ctOwner.get(1) == 0 and last == HANDED and invariant)

  // A calling-thread run on a system with a pool holds one permit, so it
  // gives it to the waiter when it sleeps (#259).
  run aCallingThreadRunThatSleepsHandsThePermitOverTest =
    initPooledOne
      .then(stepCallingThreadSleep)
      .then(stepCallingThreadSleep)
      .expect(last == WAITING and waiting.get(2) == 1)
      .then(stepCallingThreadSleep)
      .expect(owner.get(1) == 2 and sleeping.get(1) == 1 and invariant)

  // A calling-thread run finds the permit held by another thread: it takes
  // nothing (#1831).
  run aCallingThreadRunDefersToTheHolderTest =
    initRefusing
      .then(call(1, 1))
      .then(callCallingThread(2, 1))
      .expect(owner.get(1) == 1 and last == DEFERRED and invariant)

  // W1: a thread whose calling-thread run holds one permit is refused the
  // other system's permit, held by the other thread's calling-thread run,
  // so the two never wait for each other.
  run callingThreadHoldersAreRefusedTest =
    initRefusing
      .then(callCallingThread(1, 1))
      .then(callCallingThread(2, 2))
      .then(call(1, 2))
      .expect(last == REFUSED and invariant)

  // The broken version is refused while the calling-thread run holds the
  // permit (#259 before the fix).
  run bugCallIgnoringCallingThreadRunTest =
    initRefusing
      .then(callCallingThread(2, 1))
      .then(bugCallIgnoringCallingThreadRun(1, 1))
      .expect(not(callingThreadRunIsWaitedFor) and not(invariant))

  // The broken version leaves the permit free when the calling-thread run
  // ends, and the waiter never takes it.
  run bugCallingThreadRunLeavesItFreeTest =
    initRefusing
      .then(callCallingThread(2, 1))
      .then(call(1, 1))
      .then(bugLeaveBarging(2))
      .expect(not(noFreePermitWithWaiters) and not(invariant))

  // Every action of `step` happens within 3 steps, the depth of the PR's
  // Quint Verify (#259).
  run withinThreeStepsCallingThreadTest =
    initRefusing
      .then(callCallingThread(2, 1))
      .then(call(1, 1))
      .then(leave(2))
      .expect(last == HANDED and invariant)

  run withinThreeStepsSleepTest =
    initWith(Set(1))
      .then(call(1, 1))
      .then(sleep(1))
      .then(wake(1))
      .expect(last == TAKEN and invariant)

  run withinThreeStepsUnwindTest =
    initRefusing
      .then(call(1, 1))
      .then(unwindAll(1))
      .expect(last == RETURNED and invariant)

  // The counterexample `quint verify` found at 4 steps: with the broken
  // `canSleep`, a thread sleeps while its calling-thread run holds another
  // permit, and a caller waits for that permit on a sleeper.
  run bugSleepIgnoringCallingThreadTest =
    initWith(Set(2))
      .then(callCallingThread(2, 1))
      .then(callCallingThread(2, 2))
      .then(bugSleepIgnoringCallingThread(2))
      .then(call(1, 1))
      .expect(not(noWaitOnASleeper) and not(invariant))

  // A deadline-bounded start wait probes with `try_lend` while a pool worker
  // holds the permit, so it never blocks and can reach its deadline (#2008).
  run deadlineWaitUsesTryLendTest =
    initPooledOne
      .then(call(1, 1)).expect(last == TAKEN and owner.get(1) == 1 and InvDeadlineWaitNeverBlocksOnPermit)
      .then(tryLendProbe(2, 1)).expect(last == REFUSED and owner.get(1) == 1 and InvDeadlineWaitNeverBlocksOnPermit and invariant)
      .then(leave(1)).expect(last == RETURNED and owner.get(1) == 0 and InvDeadlineWaitNeverBlocksOnPermit and invariant)
      .then(tryLendProbe(2, 1)).expect(last == TAKEN and owner.get(1) == 0 and InvDeadlineWaitNeverBlocksOnPermit and invariant)

  // Negative control: probing with blocking `lend` (`call`) on a pooled system
  // while the worker holds the permit violates `InvDeadlineWaitNeverBlocksOnPermit`.
  run bugDeadlineWaitBlocksOnPermitTest =
    initPooledOne
      .then(call(1, 1)).expect(last == TAKEN)
      .then(deadlineWaitProbeWith(2, 1, false)).expect(last == WAITING and not(InvDeadlineWaitNeverBlocksOnPermit))
}
