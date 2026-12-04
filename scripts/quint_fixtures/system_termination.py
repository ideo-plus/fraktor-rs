"""The fixture of crates/fraktor-actor/specs/system_termination.qnt."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant

# The order of the runs of system_termination.qnt after a failure of the root
# guardian or of /system, and the order its user_first_on_failure mutant takes.
FAILURE_ORDER = """    .then(finish("systemChild")).then(finish("system"))
    .then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(finish("root"))"""
USER_FIRST_ORDER = """    .then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(finish("systemChild")).then(finish("system")).then(finish("root"))"""
REVERSED = "callbacks.foldl([], (reversed, c) => [c].concat(reversed))"


FIXTURE = Fixture(
    spec="crates/fraktor-actor/specs/system_termination.qnt",
    out="crates/fraktor-actor/tests/system_termination_traces.json",
    runs=(
        "individualTest",
        "ordinaryTest",
        "terminationHooksTest",
        "hookDiedBeforeUserTest",
        "hookDiedWhileWaitingTest",
        "duplicateHookRegistrationTest",
        "stopChildWhileWaitingTest",
        "systemFailureTest",
        "rootFailureTest",
    ),
    fields=("requested", "log", "hooks", "dead", "sgPhase", "outcome"),
    mutants=(
        # postStop no longer reaches the function ref: it is closed first.
        Mutant("no_handler", (('log.append("postStop").append("handler")', 'log.append("postStop")'),)),
        # The system ends its actors without their postStop (#271); the
        # leaf's function ref closes with it, unanswered.
        Mutant(
            "no_post_stop",
            (("requested != Idle, not(hookRan),", "requested == Individual, not(hookRan),"),
             ("requested != Idle, hookRan, not(closed),", "requested != Idle, hookRan or requested == System, not(closed),")),
            ("ordinaryTest", "terminationHooksTest"),
            (("ordinaryTest", ("postStop",)), ("terminationHooksTest", ("postStop",))),
        ),
        # The system guardian stops as soon as /user has ended, without
        # telling the hooks or waiting for them (#481); the hooks are left
        # unanswered, so the copy ends with no release.
        Mutant(
            "no_wait",
            (('sgPhase\' = if (hooks.size() == 0) "stopped" else "terminating",', 'sgPhase\' = "stopped",'),),
            ("terminationHooksTest",),
            (("terminationHooksTest", ('hookFinish("hookA")', 'hookFinish("hookB")', "completeSgHooks")),),
        ),
        # A hook that stops before /user ends stays registered (#481): the
        # system guardian waits for it at the end, and never stops.
        Mutant(
            "dead_hook_kept",
            (('sgPhase == "active",\n    hooks.contains(h),\n    hooks\' = hooks.exclude(Set(h)),',
              'sgPhase == "active",\n    hooks.contains(h),\n    hooks\' = hooks,'),),
            ("hookDiedBeforeUserTest",),
            (("hookDiedBeforeUserTest", ("completeSgHooks", 'finish("systemChild")', 'finish("system")',
                                         'finish("root")', "runCallbacks", "completeWhenTerminated")),),
        ),
        # The system guardian ignores a hook that stops while it waits for
        # the hooks (#936): it keeps waiting for that hook, and never stops.
        Mutant(
            "dead_hook_ignored_while_waiting",
            (('sgPhase == "terminating",\n    hooks.contains(h),\n    hooks\' = hooks.exclude(Set(h)), dead\' = dead.union(Set(h)),',
              'sgPhase == "terminating",\n    hooks.contains(h),\n    hooks\' = hooks, dead\' = dead.union(Set(h)),'),),
            ("hookDiedWhileWaitingTest",),
            (("hookDiedWhileWaitingTest", ("completeSgHooks", 'finish("systemChild")', 'finish("system")',
                                           'finish("root")', "runCallbacks", "completeWhenTerminated")),),
        ),
        # The system guardian stops its child while it waits for the hooks
        # (#634): the child ends with the hook below it, and the system
        # ends without the hook's answer.
        Mutant(
            "stop_child_while_waiting",
            (("""    sgPhase == "terminating",
    hooks' = hooks, sgPhase' = sgPhase, requested' = requested, log' = log, dead' = dead,""",
              """    sgPhase == "terminating",
    hooks' = Set(), sgPhase' = sgPhase, requested' = requested, log' = log.append("systemChild"),
    dead' = allHooks,"""),),
            ("stopChildWhileWaitingTest",),
            (("stopChildWhileWaitingTest", ('hookFinish("hookA")', 'finish("systemChild")')),),
        ),
        # whenTerminated completes normally after a failure of the root
        # guardian (#408).
        Mutant(
            "root_failure_succeeds",
            (('outcome\' = if (requested == RootFailure) "failed" else "ok",', 'outcome\' = "ok",'),),
            ("rootFailureTest",),
        ),
        # A failure of the root guardian or of /system stops /user first
        # (#409).
        Mutant(
            "user_first_on_failure",
            (("pure def systemFirst(r: Request): bool = failure(r)", "pure def systemFirst(r: Request): bool = false"),
             *((f".then(request({request}))\n{FAILURE_ORDER}",
                f".then(request({request}))\n{USER_FIRST_ORDER}")
               for request in ("SystemFailure", "RootFailure"))),
            ("systemFailureTest", "rootFailureTest"),
        ),
        # The termination callbacks run in the order they were registered
        # (#480).
        Mutant(
            "callbacks_in_registration_order",
            ((REVERSED, "callbacks"),),
            ("ordinaryTest",),
        ),
        # The termination callbacks run twice (#480).
        Mutant(
            "callbacks_twice",
            ((f"log.concat({REVERSED})",
              f"log.concat({REVERSED}).concat({REVERSED})"),),
            ("ordinaryTest",),
        ),
        # whenTerminated completes before the termination callbacks run
        # (#480, #741).
        Mutant(
            "completes_before_callbacks",
            (("    callbacksRan, outcome == \"\",", "    logged(log, \"root\"), outcome == \"\","),
             (".then(runCallbacks).then(completeWhenTerminated)\n    .then(registerCallback(\"cbC\"))",
              ".then(completeWhenTerminated).then(runCallbacks)\n    .then(registerCallback(\"cbC\"))")),
            ("ordinaryTest",),
        ),
    ),
)
