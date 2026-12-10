// SPDX-License-Identifier: Apache-2.0
// Default dispatcher execution context (#1913;
// crates/fraktor-actor-kernel/src/kernel/executor/dispatcher_execution_context.rs),
// read from Pekko v2.0.0:
// - `ActorSystem.executionContext` (`actor-typed/.../ActorSystem.scala:111`)
// - `Dispatcher.executeTask` (`actor/.../dispatch/Dispatcher.scala:103-113`)
// - `TaskInvocation.run` (`actor/.../dispatch/AbstractDispatcher.scala:58-64`)
// - `MessageDispatcher.reportFailure` (`actor/.../dispatch/AbstractDispatcher.scala:220-224`)
//
// In `pool` mode (a boundary with threads), `executeTask` hands work to the
// default dispatcher's executor without blocking the caller, retries once on
// `RejectedExecution`, reports `org.apache.pekko.dispatch.Dispatcher` with
// `"executeTask was rejected twice!"` and panics on a second rejection.
// A task panic is caught by `TaskInvocation.run` and reported with log source
// `"TaskInvocation"` without unwinding to the caller. Explicit `reportFailure`
// reports with log source `"org.apache.pekko.dispatch.Dispatcher"`.
// In `inline` mode (`no_std` boundary without threads), tasks run inline while
// still catching panics and reporting `"TaskInvocation"`.
// After the system shut the executor down, a task makes it again, as
// `Dispatcher.shutdown` swaps in a fresh `LazyExecutorServiceDelegate`
// (`Dispatcher.scala:52-56, 146-150`, #1513); the shutdown that follows the
// task is `dispatcher_lifecycle.qnt`'s.
module dispatcher_execution_context {
  var executorMode: str
  var shutDown: bool
  var pendingRejections: int
  var callerBlocked: bool
  var callerPanicked: bool
  var lastLogSource: str
  var lastLogMessage: str
  var lastRanOffCaller: bool
  var lastOutcome: str

  action init = all {
    executorMode' = "pool",
    shutDown' = false,
    pendingRejections' = 0,
    callerBlocked' = false,
    callerPanicked' = false,
    lastLogSource' = "",
    lastLogMessage' = "",
    lastRanOffCaller' = false,
    lastOutcome' = "",
  }

  action setMode(mode: str): bool = all {
    lastOutcome == "",
    mode == "pool" or mode == "inline",
    executorMode' = mode,
    shutDown' = shutDown,
    pendingRejections' = 0,
    callerBlocked' = false,
    callerPanicked' = false,
    lastLogSource' = "",
    lastLogMessage' = "",
    lastRanOffCaller' = false,
    lastOutcome' = "",
  }

  action armRejections(count: int): bool = all {
    executorMode == "pool",
    not(shutDown),
    count >= 0 and count <= 2,
    executorMode' = executorMode,
    shutDown' = shutDown,
    pendingRejections' = count,
    callerBlocked' = callerBlocked,
    callerPanicked' = callerPanicked,
    lastLogSource' = lastLogSource,
    lastLogMessage' = lastLogMessage,
    lastRanOffCaller' = lastRanOffCaller,
    lastOutcome' = lastOutcome,
  }

  action executeTask(panics: bool): bool = {
    val effectiveRejections = if (executorMode == "inline") 0 else pendingRejections
    if (effectiveRejections >= 2) all {
      executorMode' = executorMode,
      shutDown' = shutDown,
      pendingRejections' = pendingRejections - 2,
      callerBlocked' = false,
      callerPanicked' = true,
      lastLogSource' = "org.apache.pekko.dispatch.Dispatcher",
      lastLogMessage' = "executeTask was rejected twice!",
      lastRanOffCaller' = false,
      lastOutcome' = "rejected-twice",
    } else all {
      executorMode' = executorMode,
      shutDown' = shutDown,
      pendingRejections' = 0,
      callerBlocked' = false,
      callerPanicked' = false,
      lastLogSource' = if (panics) "TaskInvocation" else "",
      lastLogMessage' = if (panics) "task-panic" else "",
      lastRanOffCaller' = executorMode == "pool",
      lastOutcome' = if (panics) "task-panic" else "ok",
    }
  }

  action reportFailure: bool = all {
    executorMode' = executorMode,
    shutDown' = shutDown,
    pendingRejections' = pendingRejections,
    callerBlocked' = false,
    callerPanicked' = false,
    lastLogSource' = "org.apache.pekko.dispatch.Dispatcher",
    lastLogMessage' = "report-failure",
    lastRanOffCaller' = lastRanOffCaller,
    lastOutcome' = "report-failure",
  }

  action shutdown: bool = all {
    executorMode' = executorMode,
    shutDown' = true,
    pendingRejections' = 0,
    callerBlocked' = false,
    callerPanicked' = false,
    lastLogSource' = "",
    lastLogMessage' = "",
    lastRanOffCaller' = lastRanOffCaller,
    lastOutcome' = "shutdown",
  }

  action step = any {
    setMode("inline"),
    armRejections(1),
    armRejections(2),
    executeTask(false),
    executeTask(true),
    reportFailure,
    shutdown,
  }

  val invariant = all {
    not(callerBlocked),
    lastOutcome == "ok" implies all {
      not(callerPanicked),
      lastLogSource == "",
      executorMode == "pool" implies lastRanOffCaller,
    },
    lastOutcome == "task-panic" implies all {
      not(callerPanicked),
      lastLogSource == "TaskInvocation",
      executorMode == "pool" implies lastRanOffCaller,
    },
    lastOutcome == "rejected-twice" implies all {
      callerPanicked,
      lastLogSource == "org.apache.pekko.dispatch.Dispatcher",
      lastLogMessage == "executeTask was rejected twice!",
    },
    lastOutcome == "report-failure" implies all {
      not(callerPanicked),
      lastLogSource == "org.apache.pekko.dispatch.Dispatcher",
    },
  }

  run poolExecutesOffCallerAndCatchesPanicTest = init
    .then(executeTask(false))
    .then(executeTask(true))
    .then(reportFailure)
    .expect(invariant and lastLogSource == "org.apache.pekko.dispatch.Dispatcher")

  run retryOnceAcceptsAndDoubleRejectionPanicsTest = init
    .then(armRejections(1))
    .then(executeTask(false))
    .then(armRejections(2))
    .then(executeTask(false))
    .expect(invariant and callerPanicked and lastLogSource == "org.apache.pekko.dispatch.Dispatcher")

  run shutdownRecreatesExecutorTest = init
    .then(shutdown)
    .then(executeTask(false))
    .expect(invariant and not(callerPanicked) and lastOutcome == "ok" and lastRanOffCaller)

  run inlineModeRunsAndCatchesPanicTest = init
    .then(setMode("inline"))
    .then(executeTask(false))
    .then(executeTask(true))
    .expect(invariant and not(lastRanOffCaller) and lastLogSource == "TaskInvocation")
}
