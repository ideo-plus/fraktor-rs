// SPDX-License-Identifier: Apache-2.0

// The tasks of CoordinatedShutdown and the run of its phases, from Pekko v2.0.0
// actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:
// register (604-613), the task states and cancel (422-486), and run (715-777).
// Three phases a(1) < b(2) < c(3); b's `enabled` and `recover` are chosen at
// init, a and c recover. Six registrations: 1 and 2 in a, 3 and 4 in b, 5 and 6
// in c. A phase starts its tasks when it opens and times out two ticks later.
// A task that completes when launched is a launch followed by `complete`.
module coordinated_shutdown_tasks {
  type Status = Unregistered | Pending | Cancelled | Running
  type Outcome = Incomplete | Succeeded | Failed
  type RunResult = Open | Done | TaskFailed | TimedOut
  type Task = { status: Status, outcome: Outcome }

  type Shutdown = {
    // The observable part, which the Rust replay compares.
    tasks: int -> Task,
    reason: int,
    active: int,
    result: RunResult,
    cancelled: bool,
    now: int,
    // The phase bookkeeping.
    enabledB: bool,
    recoverB: bool,
    from: int,
    next: int,
    batch: Set[int],
    deadline: int,
    opened: Set[int],
  }

  var state: Shutdown
  var before: Shutdown

  pure val ids = Set(1, 2, 3, 4, 5, 6)
  pure val phases = List(1, 2, 3)
  pure val timeout = 2
  pure def phaseOf(id: int): int = (id + 1) / 2

  pure def isEnabled(s: Shutdown, phase: int): bool = phase != 2 or s.enabledB
  pure def recovers(s: Shutdown, phase: int): bool = phase != 2 or s.recoverB

  action initWith(enabledB: bool, recoverB: bool): bool = {
    val initial = {
      tasks: ids.mapBy(_ => { status: Unregistered, outcome: Incomplete }),
      reason: 0, active: 0, result: Open, cancelled: false, now: 0,
      enabledB: enabledB, recoverB: recoverB, from: 0, next: 0, batch: Set(), deadline: 0, opened: Set(),
    }
    all { state' = initial, before' = initial }
  }

  action init = {
    nondet enabledB = Bool.oneOf()
    nondet recoverB = Bool.oneOf()
    initWith(enabledB, recoverB)
  }

  action transition(updated: Shutdown): bool = all { state' = updated, before' = state }

  // Opens the phases from `next` in order until one has a task to wait for:
  // a disabled phase is skipped, and a phase without a pending task ends at
  // once. Its pending tasks are taken when it opens and all of them start.
  pure def openPhases(s: Shutdown): Shutdown = {
    val opened = phases.foldl(s, (acc, phase) =>
      if (acc.active != 0 or phase < acc.next) acc
      else if (not(isEnabled(acc, phase))) { ...acc, next: phase + 1 }
      else {
        val batch = ids.filter(id => phaseOf(id) == phase and acc.tasks.get(id).status == Pending)
        val launched = acc.tasks.keys().mapBy(id =>
          if (batch.contains(id)) { ...acc.tasks.get(id), status: Running } else acc.tasks.get(id))
        val entered = { ...acc, next: phase + 1, tasks: launched, opened: acc.opened.union(Set(phase)) }
        if (batch == Set()) entered else { ...entered, active: phase, batch: batch, deadline: acc.now + timeout }
      })
    if (opened.active == 0 and opened.next > 3) { ...opened, result: Done } else opened
  }

  pure def closePhase(s: Shutdown): Shutdown = { ...s, active: 0, batch: Set(), deadline: 0 }

  // The first `run` keeps its reason and start; a later one changes nothing.
  // A start after the last phase stands for an unknown phase name.
  action start(reason: int, from: int): bool =
    transition(if (state.reason != 0) state
      else openPhases({ ...state, reason: reason, from: from, next: from }))

  action register(id: int): bool = all {
    state.tasks.get(id).status == Unregistered,
    transition({ ...state, tasks: state.tasks.set(id, { status: Pending, outcome: Incomplete }) }),
  }

  action cancel(id: int): bool = {
    val task = state.tasks.get(id)
    val wins = task.status == Pending or task.status == Cancelled
    all {
      task.status != Unregistered,
      transition({
        ...state,
        tasks: if (wins) state.tasks.set(id, { ...task, status: Cancelled }) else state.tasks,
        cancelled: wins,
      }),
    }
  }

  action complete(id: int, succeeded: bool): bool = {
    val task = state.tasks.get(id)
    val recorded = { ...state, tasks: state.tasks.set(id, { ...task, outcome: if (succeeded) Succeeded else Failed }) }
    val counts = state.result == Open and state.active == phaseOf(id) and state.batch.contains(id)
    val settled = recorded.batch.forall(other => recorded.tasks.get(other).outcome != Incomplete)
    all {
      task.status == Running and task.outcome == Incomplete,
      transition(
        if (not(counts)) recorded
        else if (not(succeeded) and not(recovers(state, state.active))) { ...closePhase(recorded), result: TaskFailed }
        else if (settled) openPhases(closePhase(recorded))
        else recorded),
    }
  }

  action tick = {
    val later = { ...state, now: state.now + 1 }
    val expires = later.result == Open and later.active != 0 and later.now >= later.deadline
    all {
      // Time is bounded, but a phase that has opened can always reach its deadline.
      state.now < 6 or (state.active != 0 and state.now < state.deadline),
      transition(
        if (not(expires)) later
        else if (recovers(later, later.active)) openPhases(closePhase(later))
        else { ...closePhase(later), result: TimedOut }),
    }
  }

  action step = {
    nondet id = ids.oneOf()
    nondet succeeded = Bool.oneOf()
    nondet reason = Set(1, 2).oneOf()
    nondet from = Set(1, 2, 4).oneOf()
    any { start(reason, from), register(id), cancel(id), complete(id, succeeded), tick }
  }

  val reasonIsKept = before.reason != 0 implies (state.reason == before.reason and state.from == before.from)
  val resultIsFinal = before.result != Open implies state.result == before.result

  val runsOnlyWhenItsPhaseOpens = ids.forall(id => {
    val phase = phaseOf(id)
    before.tasks.get(id).status != Running and state.tasks.get(id).status == Running implies all {
      before.result == Open,
      not(before.opened.contains(phase)),
      state.opened.contains(phase),
      phase >= state.from,
      isEnabled(state, phase),
    }
  })

  val cancelIsFinal = ids.forall(id => all {
    before.tasks.get(id).status == Cancelled implies state.tasks.get(id).status == Cancelled,
    before.tasks.get(id).status == Running implies state.tasks.get(id).status == Running,
  })

  val phasesOpenInOrder = phases.foldl(true, (ok, phase) => ok and (
    state.opened.contains(phase) implies
      phases.select(earlier => state.from <= earlier and earlier < phase and isEnabled(state, earlier))
        .foldl(true, (all_, earlier) => all_ and state.opened.contains(earlier) and state.active != earlier)))

  // A phase ends when all its tasks have, at its deadline, or at a failure it
  // does not recover from. A phase that
  // does not recover and ends without every task succeeding ends the run.
  val phaseEndsWhenSettled = before.active != 0 and state.active != before.active implies all {
    before.batch.forall(id => state.tasks.get(id).outcome != Incomplete) or state.now >= before.deadline
      or state.result == TaskFailed,
    not(recovers(state, before.active)) and before.batch.exists(id => state.tasks.get(id).outcome != Succeeded)
      implies all {
        if (before.batch.exists(id => state.tasks.get(id).outcome == Failed)) state.result == TaskFailed
        else state.result == TimedOut,
        state.opened == before.opened,
      },
  }

  // A run fails on a task only in a phase that does not recover, when a task
  // of the phase failed in this step.
  val failsOnlyWithoutRecover = before.result == Open and state.result == TaskFailed implies all {
    before.active != 0,
    not(recovers(state, before.active)),
    before.batch.exists(id => before.tasks.get(id).outcome == Incomplete and state.tasks.get(id).outcome == Failed),
  }

  val invariant = all {
    failsOnlyWithoutRecover,
    reasonIsKept,
    resultIsFinal,
    runsOnlyWhenItsPhaseOpens,
    cancelIsFinal,
    phasesOpenInOrder,
    phaseEndsWhenSettled,
  }

  // CoordinatedShutdownSpec "run ordered phases": b waits for both its tasks,
  // and a task that has started cannot be cancelled.
  run runOrderedPhasesTest =
    initWith(true, true)
      .then(register(1)).then(register(3)).then(register(4)).then(register(5))
      .then(start(1, 1)).expect(state.active == 1 and state.tasks.get(1).status == Running)
      .then(cancel(1)).expect(not(state.cancelled) and state.tasks.get(1).status == Running)
      .then(complete(1, true)).expect(state.active == 2 and state.tasks.get(4).status == Running)
      .then(complete(3, true)).expect(state.active == 2 and state.tasks.get(5).status == Pending)
      .then(complete(4, true)).expect(state.active == 3)
      .then(complete(5, true)).expect(state.result == Done and invariant)

  // "cancel shutdown tasks" and "re-register the same task if requested".
  run cancelShutdownTasksTest =
    initWith(true, true)
      .then(register(1)).then(register(2))
      .then(cancel(2)).expect(state.cancelled and state.tasks.get(2).status == Cancelled)
      .then(cancel(2)).expect(state.cancelled)
      .then(start(1, 1)).expect(state.tasks.get(1).status == Running and state.tasks.get(2).status == Cancelled)
      .then(complete(1, true)).expect(state.result == Done and invariant)

  // "honor registration and cancellation in later phases" and "be possible to
  // add tasks in later phase from task in earlier phase": while a runs, a
  // task added to b runs and one cancelled in b does not; a task added to a
  // phase that has opened never runs.
  run registerAndCancelWhileRunningTest =
    initWith(true, true)
      .then(register(1)).then(register(4))
      .then(start(1, 1))
      .then(register(3)).then(register(2))
      .then(cancel(4)).expect(state.cancelled and state.active == 1)
      .then(complete(1, true)).expect(state.active == 2 and state.batch == Set(3))
      .then(register(5)).expect(state.tasks.get(5).status == Pending)
      .then(complete(3, true))
      .then(complete(5, true)).expect(state.result == Done and state.tasks.get(2).status == Pending and invariant)

  // "run from a given phase" and "only run once".
  run runFromPhaseOnceTest =
    initWith(true, true)
      .then(register(1)).then(register(3)).then(register(5))
      .then(start(2, 2)).expect(state.active == 2 and state.tasks.get(1).status == Pending)
      .then(start(1, 1)).expect(state.reason == 2 and state.active == 2)
      .then(complete(3, true))
      .then(complete(5, true)).expect(state.result == Done and state.reason == 2 and invariant)
      .then(start(1, 1)).expect(state.result == Done and state.tasks.get(1).status == Pending)

  run startFromUnknownPhaseTest =
    initWith(true, true).then(register(1)).then(start(1, 4))
      .expect(state.result == Done and state.tasks.get(1).status == Pending and invariant)

  // "continue after timeout or failure".
  run continueAfterTimeoutOrFailureTest =
    initWith(true, true)
      .then(register(1)).then(register(2)).then(register(3)).then(register(5))
      .then(start(1, 1))
      .then(complete(1, false)).expect(state.active == 1)
      .then(complete(2, true)).expect(state.active == 2)
      .then(tick).expect(state.active == 2)
      .then(tick).expect(state.active == 3 and state.tasks.get(3).outcome == Incomplete)
      .then(complete(5, true)).expect(state.result == Done)
      .then(complete(3, true)).expect(state.result == Done and invariant)

  // "abort if recover=off".
  run abortAtDeadlineTest =
    initWith(true, false)
      .then(register(3)).then(register(5))
      .then(start(1, 1)).expect(state.active == 2)
      .then(tick).then(tick).expect(state.result == TimedOut and state.tasks.get(5).status == Pending)
      .then(complete(3, true)).expect(state.result == TimedOut and invariant)

  run abortOnFailureTest =
    initWith(true, false)
      .then(register(3)).then(register(4)).then(register(5))
      .then(start(1, 1))
      .then(complete(3, false)).expect(state.result == TaskFailed and state.tasks.get(5).status == Pending)
      .then(complete(4, true)).expect(state.result == TaskFailed and invariant)

  // A phase that opens late still reaches its deadline.
  run lateStartTimesOutTest =
    initWith(true, false)
      .then(register(3))
      .then(tick).then(tick).then(tick).then(tick).then(tick)
      .then(start(1, 2)).expect(state.active == 2 and state.now == 5)
      .then(tick).expect(state.result == Open and state.now == 6)
      .then(tick).expect(state.result == TimedOut and state.now == 7 and invariant)

  // "skip tasks in disabled phase".
  run skipDisabledPhaseTest =
    initWith(false, false)
      .then(register(3)).then(register(5))
      .then(start(1, 1)).expect(state.active == 3 and state.tasks.get(3).status == Pending)
      .then(complete(5, true)).expect(state.result == Done and invariant)
}
