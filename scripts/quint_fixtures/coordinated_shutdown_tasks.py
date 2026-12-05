"""The fixture of crates/fraktor-actor/specs/coordinated_shutdown_tasks.qnt (#727).

Every run of the spec. Each mutant breaks one invariant and keeps one run whose
steps stay enabled: its run ends at the step that tells the mutant from the spec.
"""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

RUNS = (
    "runOrderedPhasesTest",
    "cancelShutdownTasksTest",
    "registerAndCancelWhileRunningTest",
    "runFromPhaseOnceTest",
    "startFromUnknownPhaseTest",
    "continueAfterTimeoutOrFailureTest",
    "abortAtDeadlineTest",
    "abortOnFailureTest",
    "lateStartTimesOutTest",
    "skipDisabledPhaseTest",
)

# The part of the state the replay compares; the rest is the phase bookkeeping.
OBSERVED = ("tasks", "reason", "active", "result", "cancelled", "now")

FIXTURE = actor_fixture("coordinated_shutdown_tasks",
    runs=RUNS,
    fields=("state",),
    project=lambda field, value: {key: value[key] for key in OBSERVED},
    mutants=(
        # cancelIsFinal: a phase that opens also starts its cancelled tasks.
        Mutant("cancelled_task_runs", (
            ("ids.filter(id => phaseOf(id) == phase and acc.tasks.get(id).status == Pending)",
             "ids.filter(id => phaseOf(id) == phase and acc.tasks.get(id).status != Unregistered\n"
             "          and acc.tasks.get(id).status != Running)"),
            (".then(start(1, 1)).expect(state.tasks.get(1).status == Running and state.tasks.get(2).status == Cancelled)\n"
             "      .then(complete(1, true)).expect(state.result == Done and invariant)",
             ".then(start(1, 1))"),
        ), ("cancelShutdownTasksTest",)),
        # runsOnlyWhenItsPhaseOpens: a task added to the running phase joins it.
        Mutant("late_registration_joins_phase", (
            ("transition({ ...state, tasks: state.tasks.set(id, { status: Pending, outcome: Incomplete }) }),",
             "transition(if (phaseOf(id) == state.active)\n"
             "      { ...state, batch: state.batch.union(Set(id)), tasks: state.tasks.set(id, { status: Running, outcome: Incomplete }) }\n"
             "    else { ...state, tasks: state.tasks.set(id, { status: Pending, outcome: Incomplete }) }),"),
            (".then(register(3)).then(register(2))\n"
             "      .then(cancel(4)).expect(state.cancelled and state.active == 1)\n"
             "      .then(complete(1, true)).expect(state.active == 2 and state.batch == Set(3))\n"
             "      .then(register(5)).expect(state.tasks.get(5).status == Pending)\n"
             "      .then(complete(3, true))\n"
             "      .then(complete(5, true)).expect(state.result == Done and state.tasks.get(2).status == Pending and invariant)",
             ".then(register(3)).then(register(2))"),
        ), ("registerAndCancelWhileRunningTest",)),
        # phaseEndsWhenSettled: a phase that does not recover goes on at its deadline.
        Mutant("timeout_ignores_recover", (
            ("else if (recovers(later, later.active)) openPhases(closePhase(later))",
             "else if (true) openPhases(closePhase(later))"),
            (".then(tick).then(tick).expect(state.result == TimedOut and state.tasks.get(5).status == Pending)\n"
             "      .then(complete(3, true)).expect(state.result == TimedOut and invariant)",
             ".then(tick).then(tick)"),
        ), ("abortAtDeadlineTest",)),
        # phaseEndsWhenSettled: the next phase opens when the first task of a phase completes.
        Mutant("next_phase_after_first_completion", (
            ("val settled = recorded.batch.forall(", "val settled = recorded.batch.exists("),
            (".then(complete(3, true)).expect(state.active == 2 and state.tasks.get(5).status == Pending)\n"
             "      .then(complete(4, true)).expect(state.active == 3)\n"
             "      .then(complete(5, true)).expect(state.result == Done and invariant)",
             ".then(complete(3, true))"),
        ), ("runOrderedPhasesTest",)),
        # reasonIsKept: a second run while the first is open starts over with its reason.
        Mutant("second_run_restarts", (
            ("transition(if (state.reason != 0) state", "transition(if (state.result != Open) state"),
            (".then(start(1, 1)).expect(state.reason == 2 and state.active == 2)\n"
             "      .then(complete(3, true))\n"
             "      .then(complete(5, true)).expect(state.result == Done and state.reason == 2 and invariant)\n"
             "      .then(start(1, 1)).expect(state.result == Done and state.tasks.get(1).status == Pending)",
             ".then(start(1, 1))"),
        ), ("runFromPhaseOnceTest",)),
    ),
)
