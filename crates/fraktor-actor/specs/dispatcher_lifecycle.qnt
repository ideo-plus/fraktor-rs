// -*- mode: Bluespec; -*-
// SPDX-License-Identifier: Apache-2.0
//
// The life of one thread pool dispatcher's executor (#1513): the count of its
// inhabitants, the shutdown it schedules once that count reaches zero, and
// the executor it makes again when work comes after a shutdown.
//
// Written from Pekko v2.0.0 alone (clean room):
// - `dispatch/AbstractDispatcher.scala:196-262`: `attach`, `detach`,
//   `unbatchedExecute` (a task is an inhabitant while it runs), `taskCleanup`,
//   `ifSensibleToDoSoThenScheduleShutdown` and `scheduleShutdownAction`
//   (a scheduler that refuses the timer, as after it closed, makes the
//   dispatcher shut down at once and return to UNSCHEDULED).
// - `dispatch/AbstractDispatcher.scala:287-305`: `shutdownAction`, a
//   `Scheduler.TaskRunOnClose`: SCHEDULED shuts down when no inhabitant is
//   left and returns to UNSCHEDULED, RESCHEDULED goes back to SCHEDULED and
//   schedules the timer again.
// - `dispatch/Dispatcher.scala:52-56, 146-150`: `LazyExecutorServiceDelegate`;
//   `shutdown` swaps in a fresh lazy delegate, so the next task makes a new
//   executor.
// - `reference.conf:617-618`: `shutdown-timeout = 1s`.
//
// The model keeps one dispatcher and at most `MAX_INHABITANTS` inhabitants
// (actors attached, or tasks running). `timers` is the number of shutdown
// actions waiting in the scheduler: the three schedule states hold exactly
// one of them while not UNSCHEDULED. `schedulerOpen` turns false when the
// system closes its scheduler or the scheduler is dropped.
// `terminate` is fraktor's system termination, which shuts every executor
// down after the scheduler closed (design doc §4.3 T7).
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1):
// - in-flight: the timer fires between any two other steps, including an
//   attach that has not yet asked for its executor (`use`).
// - unrun Drop: `dropTimer` is loss of the scheduler with a queued shutdown
//   action. The action is dropped unrun and future schedules are refused.
// - re-entry: shutting an executor down may drop the tasks it queued, whose
//   inhabitants then leave; `leave` may follow any shutdown step, and the
//   executor is shut down outside the lock that the decision took.
// - in-flight creation: the factory runs outside the lock, so two callers,
//   `first` and `second`, may ask for the executor while none exists. One
//   reserves the creation and runs the factory (`creating`). On a host that
//   can block a caller (`hostWaits`) the other registers as its waiter
//   (`waiting`), as callers of Pekko's `lazy val executor` block on its
//   monitor (`Dispatcher.scala:52-53`); a host with no wait signal or no
//   execution context cannot, so the other runs the factory too without the
//   reservation (`racing`), and the executor that comes second is shut down
//   unused. The factory returns or panics; a panic wakes the waiter, which
//   then makes the executor itself. The last inhabitant leaving, or
//   termination, ends the creation's generation: the factory calls go on
//   (`stale`) and their executors are shut down unused, the waiter is
//   refused, and a new creation may start at once.
//
// Broken modes, each the negative control of one invariant:
// - `noRecreate`: a shut down executor is not made again (no lazy delegate).
//   An inhabitant then finds no executor (`noStranded`).
// - `ignoreInhabitants`: the timer shuts down without looking at the
//   inhabitants (`noShutdownWithInhabitants`).
// - `forgetSchedule`: the last inhabitant leaves without scheduling a
//   shutdown, so an idle executor lives forever (`idleExecutorIsScheduled`).
// - `forgetWaiters`: a factory that panics leaves its waiter asleep with no
//   creation to wake it (`waitersFollowCreation`).
// - `racingCreate`: on a host that can wait, a caller that finds a creation in
//   flight reserves and runs the factory too (`oneCreationAtATime`).
// - `refuseWithoutWaiting`: on a host that cannot wait, a caller that finds a
//   creation in flight is refused, and its task is rejected (`noStranded`).
module dispatcher_lifecycle {
  pure val UNSCHEDULED = 0
  pure val SCHEDULED = 1
  pure val RESCHEDULED = 2
  pure val MAX_INHABITANTS = 2

  // Where a caller that asked for the executor is (`executor_for`).
  pure val IDLE = "idle"
  pure val CREATING = "creating"
  pure val STALE = "stale"
  pure val WAITING = "waiting"
  pure val RACING = "racing"
  pure val GOT = "got"
  pure val REFUSED = "refused"
  pure val PANICKED = "panicked"

  // The state of `DispatcherLifecycle` in
  // crates/fraktor-actor-kernel-domain/src/dispatch/dispatcher_lifecycle.rs.
  type Lifecycle = { inhabitants: int, schedule: int, live: bool }

  // What the caller does after a step: the `LifecycleStep` of the domain.
  type Outcome = { next: Lifecycle, step: str }

  var mode: str
  var inhabitants: int
  var schedule: int
  var live: bool
  var timers: int
  var schedulerOpen: bool
  var shutdowns: int
  var badShutdown: bool
  var badCreate: bool
  var stranded: bool
  var hostWaits: bool
  var first: str
  var second: str

  pure def stay(l: Lifecycle): Outcome = { next: l, step: "Nothing" }

  // `addInhabitants(+1)` of `register` and `unbatchedExecute`.
  pure def attach(l: Lifecycle): Outcome = stay({ ...l, inhabitants: l.inhabitants + 1 })

  // `ifSensibleToDoSoThenScheduleShutdown`, once no inhabitant is left.
  pure def onIdle(m: str, l: Lifecycle): Outcome =
    if (m == "forgetSchedule") stay(l)
    else if (l.schedule == UNSCHEDULED) { next: { ...l, schedule: SCHEDULED }, step: "ScheduleShutdown" }
    else if (l.schedule == SCHEDULED) stay({ ...l, schedule: RESCHEDULED })
    else stay(l)

  // `unregister` and `taskCleanup`: `addInhabitants(-1)`, then the schedule.
  pure def detach(m: str, l: Lifecycle): Outcome =
    if (l.inhabitants == 0) stay(l)
    else if (l.inhabitants == 1) onIdle(m, { ...l, inhabitants: 0 })
    else stay({ ...l, inhabitants: l.inhabitants - 1 })

  // `shutdown()` of an idle dispatcher whose executor exists.
  pure def shutIfIdle(l: Lifecycle): Outcome =
    if (l.inhabitants == 0 and l.live) { next: { ...l, live: false }, step: "ShutdownExecutor" }
    else stay(l)

  // `shutdownAction.run`.
  pure def timerFired(m: str, l: Lifecycle): Outcome =
    if (l.schedule == SCHEDULED)
      if (m == "ignoreInhabitants" and l.live) { next: { ...l, schedule: UNSCHEDULED, live: false }, step: "ShutdownExecutor" }
      else shutIfIdle({ ...l, schedule: UNSCHEDULED })
    else if (l.schedule == RESCHEDULED) { next: { ...l, schedule: SCHEDULED }, step: "ScheduleShutdown" }
    else stay(l)

  // The `IllegalStateException` branch of `scheduleShutdownAction`, and a
  // shutdown action dropped without running.
  pure def scheduleRefused(l: Lifecycle): Outcome = shutIfIdle({ ...l, schedule: UNSCHEDULED })

  // The lazy delegate: a caller that holds an inhabitant gets an executor,
  // made when none exists.
  pure def ensureExecutor(m: str, l: Lifecycle, made: int): Outcome =
    if (l.inhabitants == 0) stay(l)
    else if (l.live) stay(l)
    else if (m == "noRecreate" and made > 0) stay(l)
    else { next: { ...l, live: true }, step: "CreateExecutor" }

  // fraktor's system termination: every executor is shut down.
  pure def terminateLifecycle(l: Lifecycle): Outcome =
    if (l.live) { next: { ...l, live: false }, step: "ShutdownExecutor" } else stay(l)

  // A caller that finds a creation in flight waits for it on a host that can
  // block it, and races it on one that cannot.
  pure def joinCreation(m: str, waits: bool): str =
    if (m == "racingCreate") CREATING
    else if (waits) WAITING
    else if (m == "refuseWithoutWaiting") REFUSED
    else RACING

  // The end of a creation's generation: its factory calls go on unheeded,
  // and its waiter is refused.
  pure def retire(caller: str): str =
    if (caller == CREATING or caller == RACING) STALE else if (caller == WAITING) REFUSED else caller

  pure def inFactory(caller: str): bool = caller == CREATING or caller == RACING or caller == STALE

  val current: Lifecycle = { inhabitants: inhabitants, schedule: schedule, live: live }

  val creationInFlight: bool = first == CREATING or second == CREATING

  // Applies `o`, and the timer a `ScheduleShutdown` asks for: the scheduler
  // takes it while open, and refuses it once closed.
  // `advance` ends the generation: the last inhabitant left, or the system
  // terminated.
  action settleAdvancing(o: Outcome, timersLeft: int, open: bool, forced: bool, advance: bool): bool = {
    val refused = if (o.step == "ScheduleShutdown" and not(open)) scheduleRefused(o.next) else stay(o.next)
    val after = refused.next
    val shut = o.step == "ShutdownExecutor" or refused.step == "ShutdownExecutor"
    all {
      first' = if (advance) retire(first) else first,
      second' = if (advance) retire(second) else second,
      hostWaits' = hostWaits,
      inhabitants' = after.inhabitants,
      schedule' = after.schedule,
      live' = after.live,
      timers' = if (o.step == "ScheduleShutdown" and open) timersLeft + 1 else timersLeft,
      schedulerOpen' = open,
      shutdowns' = if (shut) shutdowns + 1 else shutdowns,
      badShutdown' = (badShutdown or (shut and not(forced) and after.inhabitants > 0)),
      badCreate' = (badCreate or (o.step == "CreateExecutor" and o.next.inhabitants == 0)),
      stranded' = stranded,
      mode' = mode,
    }
  }

  action settle(o: Outcome, timersLeft: int, open: bool, forced: bool): bool =
    settleAdvancing(o, timersLeft, open, forced, false)

  action initWith(m: str, waits: bool): bool = all {
    mode' = m,
    hostWaits' = waits,
    inhabitants' = 0,
    schedule' = UNSCHEDULED,
    live' = false,
    timers' = 0,
    schedulerOpen' = true,
    shutdowns' = 0,
    badShutdown' = false,
    badCreate' = false,
    stranded' = false,
    first' = IDLE,
    second' = IDLE,
  }

  // Either kind of host.
  action init = { nondet waits = Set(true, false).oneOf() initWith("fixed", waits) }
  action initWaitingHost = initWith("fixed", true)
  action initRacingHost = initWith("fixed", false)
  action initNoRecreate = initWith("noRecreate", true)
  action initIgnoreInhabitants = initWith("ignoreInhabitants", true)
  action initForgetSchedule = initWith("forgetSchedule", true)
  action initForgetWaiters = initWith("forgetWaiters", true)
  action initRacingCreate = initWith("racingCreate", true)
  action initRefuseWithoutWaiting = initWith("refuseWithoutWaiting", false)

  // An actor attaches, or a task is handed to the dispatcher.
  action arrive = all { inhabitants < MAX_INHABITANTS, settle(attach(current), timers, schedulerOpen, false) }

  // An inhabitant asks for the executor, to hand it a mailbox run or a task.
  action use = all {
    inhabitants > 0,
    not(creationInFlight),
    val o = ensureExecutor(mode, current, shutdowns)
    all {
      first' = first,
      second' = second,
      hostWaits' = hostWaits,
      inhabitants' = o.next.inhabitants,
      schedule' = o.next.schedule,
      live' = o.next.live,
      timers' = timers,
      schedulerOpen' = schedulerOpen,
      shutdowns' = shutdowns,
      badShutdown' = badShutdown,
      badCreate' = (badCreate or (o.step == "CreateExecutor" and o.next.inhabitants == 0)),
      stranded' = (stranded or not(o.next.live)),
      mode' = mode,
    },
  }

  // An actor detaches, or a task ends.
  action leave = all {
    inhabitants > 0,
    settleAdvancing(detach(mode, current), timers, schedulerOpen, false, inhabitants == 1),
  }

  // The scheduler runs the shutdown action after `shutdown-timeout`.
  action fire = all { timers > 0, settle(timerFired(mode, current), timers - 1, schedulerOpen, false) }

  // The scheduler is dropped with the shutdown action still pending.
  action dropTimer = all { timers > 0, settle(scheduleRefused(current), timers - 1, false, false) }

  // The system closes its scheduler, which runs the waiting action at once
  // (`TaskRunOnClose`); a timer it asks for again is refused.
  action closeScheduler = all {
    schedulerOpen,
    if (timers > 0) settle(timerFired(mode, current), timers - 1, false, false)
    else settle(stay(current), timers, false, false),
  }

  // The system shuts every executor down after closing its scheduler.
  action terminate = all {
    not(schedulerOpen),
    settleAdvancing(terminateLifecycle(current), timers, schedulerOpen, true, true),
  }

  // Only the callers and what their factory calls made change.
  action callersMove(f: str, s: str, made: Lifecycle, extraShutdowns: int, strand: bool): bool = all {
    first' = f,
    second' = s,
    hostWaits' = hostWaits,
    inhabitants' = made.inhabitants,
    schedule' = made.schedule,
    live' = made.live,
    timers' = timers,
    schedulerOpen' = schedulerOpen,
    shutdowns' = shutdowns + extraShutdowns,
    badShutdown' = badShutdown,
    badCreate' = (badCreate or (made.live and not(live) and made.inhabitants == 0)),
    stranded' = (stranded or strand),
    mode' = mode,
  }

  // A caller holding an inhabitant finds no executor and no creation, and
  // reserves the creation: it runs the factory outside the lock.
  action beginCreate(caller: str, other: str, isFirst: bool): bool = all {
    caller == IDLE,
    inhabitants > 0,
    not(live),
    other != CREATING,
    other != RACING,
    if (isFirst) callersMove(CREATING, second, current, 0, false) else callersMove(first, CREATING, current, 0, false),
  }

  // A caller holding an inhabitant finds the creation in flight, and waits
  // for it or races it.
  action awaitCreation(caller: str, other: str, isFirst: bool): bool = all {
    caller == IDLE,
    inhabitants > 0,
    other == CREATING,
    val joined = joinCreation(mode, hostWaits)
    val refused = joined == REFUSED
    if (isFirst) callersMove(joined, second, current, 0, refused) else callersMove(first, joined, current, 0, refused),
  }

  // The factory returns. A current call installs the executor and wakes the
  // waiter, which takes it, or takes the executor a racer installed first and
  // shuts its own down unused; a stale one shuts its executor down unused.
  action factoryReturns(caller: str, other: str, isFirst: bool): bool = all {
    inFactory(caller),
    if (caller == STALE) {
      if (isFirst) callersMove(REFUSED, second, current, 1, false) else callersMove(first, REFUSED, current, 1, false)
    } else if (live) {
      if (isFirst) callersMove(GOT, second, current, 1, false) else callersMove(first, GOT, current, 1, false)
    } else {
      val o = ensureExecutor(mode, current, shutdowns)
      val made = o.step == "CreateExecutor"
      val mine = if (made) GOT else REFUSED
      val theirs = if (other == WAITING) (if (made) GOT else REFUSED) else other
      if (isFirst) callersMove(mine, theirs, o.next, 0, not(made)) else callersMove(theirs, mine, o.next, 0, not(made))
    },
  }

  // The factory panics. A current creation's reservation is released and its
  // waiter woken; finding no executor and no creation, the waiter makes it.
  action factoryPanics(caller: str, other: str, isFirst: bool): bool = all {
    inFactory(caller),
    val woken = if (caller == CREATING and other == WAITING and mode != "forgetWaiters") CREATING else other
    if (isFirst) callersMove(PANICKED, woken, current, 0, false) else callersMove(woken, PANICKED, current, 0, false),
  }

  action firstCreates = beginCreate(first, second, true)
  action secondCreates = beginCreate(second, first, false)
  action firstJoins = awaitCreation(first, second, true)
  action secondJoins = awaitCreation(second, first, false)
  action firstMakes = factoryReturns(first, second, true)
  action secondMakes = factoryReturns(second, first, false)
  action firstPanics = factoryPanics(first, second, true)
  action secondPanics = factoryPanics(second, first, false)

  action step = any {
    arrive, use, leave, fire, dropTimer, closeScheduler, terminate,
    firstCreates, secondCreates, firstJoins, secondJoins, firstMakes, secondMakes, firstPanics, secondPanics,
  }

  // A shutdown action waits in the scheduler exactly while the dispatcher is
  // not UNSCHEDULED.
  val timersMatchSchedule: bool = (schedule == UNSCHEDULED) == (timers == 0) and timers <= 1

  // Only termination shuts an executor down while it has inhabitants.
  val noShutdownWithInhabitants: bool = not(badShutdown)

  // An executor is made only for a caller that holds an inhabitant.
  val noCreateWithoutInhabitant: bool = not(badCreate)

  // An inhabitant that asks for the executor always gets one.
  val noStranded: bool = not(stranded)

  // An idle executor is always on its way to shut down: its shutdown is
  // scheduled while the scheduler is open, and it is gone once closed.
  val idleExecutorIsScheduled: bool =
    (inhabitants == 0 and live) implies (schedulerOpen and schedule != UNSCHEDULED)

  // Once the scheduler closed, no shutdown is scheduled: it ran the waiting
  // action and refuses new ones.
  val closedIsUnscheduled: bool = schedulerOpen or schedule == UNSCHEDULED

  // A waiter sleeps only while a creation is in flight to wake it.
  val waitersFollowCreation: bool = (first == WAITING or second == WAITING) implies creationInFlight

  // One reservation per generation.
  val oneCreationAtATime: bool = not(first == CREATING and second == CREATING)

  // Only a host that cannot block a caller races a creation.
  val racingOnlyWithoutWaiting: bool = hostWaits implies (first != RACING and second != RACING)

  val invariant: bool = all {
    waitersFollowCreation,
    oneCreationAtATime,
    racingOnlyWithoutWaiting,
    timersMatchSchedule,
    closedIsUnscheduled,
    noShutdownWithInhabitants,
    noCreateWithoutInhabitant,
    noStranded,
    idleExecutorIsScheduled,
    inhabitants >= 0,
    inhabitants <= MAX_INHABITANTS,
  }

  // An actor comes and goes: the shutdown is scheduled and the timer shuts
  // the executor down.
  run idleShutsDownAfterTimeoutTest =
    initWaitingHost.then(arrive).then(use).then(leave).then(fire)
      .expect(not(live) and shutdowns == 1 and schedule == UNSCHEDULED and timers == 0 and invariant)

  // A new actor arrives before the timer fires: the timer finds an
  // inhabitant and leaves the executor running.
  run arrivalBeforeTimeoutKeepsExecutorTest =
    initWaitingHost.then(arrive).then(use).then(leave).then(arrive).then(use).then(fire)
      .expect(live and inhabitants == 1 and shutdowns == 0 and schedule == UNSCHEDULED and invariant)

  // The actor leaves again while the first timer waits: RESCHEDULED, and the
  // timer schedules itself once more before it shuts the executor down.
  run leavingTwiceReschedulesTest =
    initWaitingHost.then(arrive).then(use).then(leave).then(arrive).then(use).then(leave).then(fire).then(fire)
      .expect(not(live) and shutdowns == 1 and schedule == UNSCHEDULED and timers == 0 and invariant)

  // Work after a shutdown makes the executor again (LazyExecutorServiceDelegate).
  run workAfterShutdownRecreatesTest =
    initWaitingHost.then(arrive).then(use).then(leave).then(fire).then(arrive).then(use)
      .expect(live and inhabitants == 1 and shutdowns == 1 and invariant)

  // DispatcherShutdownSpec: the system terminates, then a task runs on the
  // dispatcher. It makes the executor again, and once it ends the closed
  // scheduler refuses the timer, so the executor shuts down at once.
  run taskAfterTerminateShutsDownTest =
    initWaitingHost.then(arrive).then(use).then(closeScheduler).then(leave).then(terminate).then(arrive).then(use).then(leave)
      .expect(not(live) and inhabitants == 0 and shutdowns == 2 and schedule == UNSCHEDULED and invariant)

  // The scheduler closes while the shutdown waits: it runs the action at once.
  run closingRunsTheWaitingShutdownTest =
    initWaitingHost.then(arrive).then(use).then(leave).then(closeScheduler)
      .expect(not(live) and shutdowns == 1 and timers == 0 and schedule == UNSCHEDULED and invariant)

  // The scheduler closes while a RESCHEDULED action waits: run on close, it
  // asks for the timer again, the closed scheduler refuses it, and the idle
  // executor shuts down at once.
  run closingWhileRescheduledShutsDownTest =
    initWaitingHost.then(arrive).then(use).then(leave).then(arrive).then(use).then(leave).then(closeScheduler)
      .expect(not(live) and shutdowns == 1 and timers == 0 and schedule == UNSCHEDULED and invariant)

  // Losing the scheduler drops the action unrun. Later work may still
  // create an executor, whose shutdown is immediate when it goes idle.
  run droppedTimerShutsDownTest =
    initWaitingHost.then(arrive).then(use).then(leave).then(dropTimer)
      .expect(not(live) and shutdowns == 1 and timers == 0 and not(schedulerOpen) and invariant)
      .then(arrive).then(use).then(leave)
      .expect(not(live) and shutdowns == 2 and timers == 0 and schedule == UNSCHEDULED and invariant)

  // A caller that asks while the executor is made waits for it and gets the
  // same executor.
  run concurrentCallerWaitsForCreationTest =
    initWaitingHost.then(arrive).then(firstCreates).then(secondJoins).then(firstMakes)
      .expect(live and first == GOT and second == GOT and shutdowns == 0 and invariant)

  // A factory that panics wakes its waiter, which makes the executor.
  run waiterCreatesAfterFactoryPanicTest =
    initWaitingHost.then(arrive).then(firstCreates).then(secondJoins).then(firstPanics)
      .expect(not(live) and first == PANICKED and second == CREATING and invariant)
      .then(secondMakes)
      .expect(live and second == GOT and shutdowns == 0 and invariant)

  // The last inhabitant leaves while the executor is made: the waiter is
  // refused, and the executor the factory returns is shut down unused.
  run lastLeaveRetiresCreationTest =
    initWaitingHost.then(arrive).then(firstCreates).then(secondJoins).then(leave)
      .expect(not(live) and first == STALE and second == REFUSED and inhabitants == 0 and invariant)
      .then(firstMakes)
      .expect(not(live) and first == REFUSED and shutdowns == 1 and invariant)

  // A factory of an ended generation that panics leaves the next creation
  // free to start.
  run stalePanicLeavesCreationFreeTest =
    initWaitingHost.then(arrive).then(firstCreates).then(leave).then(firstPanics).then(arrive).then(secondCreates).then(secondMakes)
      .expect(live and first == PANICKED and second == GOT and shutdowns == 0 and invariant)

  // The last inhabitant leaves while the executor is made, and a new one
  // arrives: a new creation starts while the stale factory call still runs.
  run newCreationBesideStaleCallTest =
    initWaitingHost.then(arrive).then(firstCreates).then(leave).then(arrive).then(secondCreates)
      .expect(first == STALE and second == CREATING and invariant)
      .then(firstMakes).then(secondMakes)
      .expect(live and first == REFUSED and second == GOT and shutdowns == 1 and invariant)

  // On a host that cannot wait, both callers run the factory; the second
  // executor is shut down unused, and both callers get the first.
  run racingCallersShareOneExecutorTest =
    initRacingHost.then(arrive).then(firstCreates).then(secondJoins).then(firstMakes).then(secondMakes)
      .expect(live and first == GOT and second == GOT and shutdowns == 1 and invariant)

  // The racer may install the executor before the reservation's holder.
  run racerInstallsFirstTest =
    initRacingHost.then(arrive).then(firstCreates).then(secondJoins).then(secondMakes).then(firstMakes)
      .expect(live and first == GOT and second == GOT and shutdowns == 1 and invariant)

  // The reservation's holder panics; the racer still makes the executor.
  run racerSurvivesReserverPanicTest =
    initRacingHost.then(arrive).then(firstCreates).then(secondJoins).then(firstPanics).then(secondMakes)
      .expect(live and first == PANICKED and second == GOT and shutdowns == 0 and invariant)

  // Termination ends the creation's generation too.
  run terminateRetiresCreationTest =
    initWaitingHost.then(arrive).then(firstCreates).then(closeScheduler).then(terminate)
      .expect(not(live) and first == STALE and inhabitants == 1 and invariant)
      .then(firstMakes)
      .expect(not(live) and first == REFUSED and shutdowns == 1 and invariant)

  run forgetWaitersStrandsWaiterTest =
    initForgetWaiters.then(arrive).then(firstCreates).then(secondJoins).then(firstPanics)
      .expect(not(invariant))

  run racingCreateMakesTwoTest =
    initRacingCreate.then(arrive).then(firstCreates).then(secondJoins)
      .expect(not(invariant))

  run refuseWithoutWaitingStrandsTest =
    initRefuseWithoutWaiting.then(arrive).then(firstCreates).then(secondJoins)
      .expect(not(invariant))

  run noRecreateStrandsTest =
    initNoRecreate.then(arrive).then(use).then(leave).then(fire).then(arrive).then(use)
      .expect(not(invariant))

  run ignoreInhabitantsShutsBusyTest =
    initIgnoreInhabitants.then(arrive).then(use).then(leave).then(arrive).then(fire)
      .expect(not(invariant))

  run forgetScheduleKeepsIdleTest =
    initForgetSchedule.then(arrive).then(use).then(leave)
      .expect(not(invariant))
}
