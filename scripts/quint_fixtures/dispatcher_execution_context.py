"""The fixture of crates/fraktor-actor/specs/dispatcher_execution_context.qnt (#1913)."""

from __future__ import annotations

from quint_fixtures import Mutant, actor_fixture

FIXTURE = actor_fixture(
    "dispatcher_execution_context",
    runs=(
        "poolExecutesOffCallerAndCatchesPanicTest",
        "retryOnceAcceptsAndDoubleRejectionPanicsTest",
        "shutdownRecreatesExecutorTest",
        "inlineModeRunsAndCatchesPanicTest",
    ),
    fields=(
        "executorMode",
        "shutDown",
        "pendingRejections",
        "callerBlocked",
        "callerPanicked",
        "lastLogSource",
        "lastLogMessage",
        "lastRanOffCaller",
        "lastOutcome",
        "executors",
        "lastRanOn",
    ),
    mutants=(
        # Pre-#1913 bug: task panic propagates to caller without TaskInvocation Error.
        Mutant(
            "panic_propagates_to_caller",
            (
                (
                    "      callerPanicked' = false,\n      lastLogSource' = if (panics) \"TaskInvocation\" else \"\",",
                    "      callerPanicked' = panics,\n      lastLogSource' = \"\",",
                ),
            ),
            runs=("poolExecutesOffCallerAndCatchesPanicTest",),
        ),
        # Pre-#1913 bug: report_failure uses pekko.actor.default-dispatcher instead of Dispatcher class name.
        Mutant(
            "report_failure_uses_dispatcher_id",
            (
                (
                    "    lastLogSource' = \"org.apache.pekko.dispatch.Dispatcher\",\n    lastLogMessage' = \"report-failure\",",
                    "    lastLogSource' = \"pekko.actor.default-dispatcher\",\n    lastLogMessage' = \"report-failure\",",
                ),
            ),
            runs=("poolExecutesOffCallerAndCatchesPanicTest",),
        ),
        # Pre-#1913 bug: pool mode runs task inline on caller thread.
        Mutant(
            "pool_runs_inline_on_caller",
            (
                (
                    "      lastRanOffCaller' = executorMode == \"pool\",",
                    "      lastRanOffCaller' = false,",
                ),
            ),
            runs=("poolExecutesOffCallerAndCatchesPanicTest",),
        ),
        # Before #1513: the executor the system shut down keeps serving tasks.
        Mutant(
            "shutdown_keeps_executor",
            (
                (
                    "    lastOutcome' = \"shutdown\",\n    executorLive' = false,",
                    "    lastOutcome' = \"shutdown\",\n    executorLive' = executorLive,",
                ),
                (
                    "      executorLive' = (executorMode == \"pool\" and not(shutDown)),",
                    "      executorLive' = (executorMode == \"pool\"),",
                ),
            ),
            runs=("shutdownRecreatesExecutorTest",),
            violates=("noTaskOnRetiredExecutor", "executeTask"),
        ),
    ),
)
