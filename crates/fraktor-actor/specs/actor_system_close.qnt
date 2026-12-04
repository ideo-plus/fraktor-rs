// SPDX-License-Identifier: Apache-2.0
// #849: the wait of `ActorSystem::close`, read from Pekko v2.0.0 only.
//
// `close()` calls `terminate()` and then waits for `whenTerminated` at most
// `pekko.coordinated-shutdown.close-actor-system-timeout`, throwing
// `TimeoutException` when the limit passes first
// (`ActorSystem.scala:1137-1141`, `reference.conf:1305-1309`). While it
// waits, the dispatcher threads go on running the system, so an end that
// `terminate()` started is finished without the caller's help.
//
// One termination hook is registered. `terminate()` hands it the
// `TerminationHook` notice, and the hook does not answer before
// `terminate()` returns. Another thread may later answer for it; the answer
// is a message that waits until something runs the system. The port runs
// the system on the thread that drives it, so the wait of `close()` is that
// driver: each turn of its loop checks for the end, then for the limit, and
// then runs one message, sleeping a tick only when no message was waiting.
// `limit` counts those ticks.
//
// `log` is what an observer sees, in order: the hook's notice, the other
// thread's answer, the hook's `TerminationHookDone`, the end of the system,
// and what `close()` returned.
module actor_system_close {
  pure val limit = 1
  // Whether the wait runs the system. Pekko's dispatcher threads do.
  pure val drives = true

  var closer: str
  var queued: bool
  var answered: bool
  var terminated: bool
  var elapsed: int
  var log: List[str]

  action init = all {
    closer' = "idle", queued' = false, answered' = false, terminated' = false, elapsed' = 0, log' = [],
  }

  // `close()` calls `terminate()`, which hands the hook its notice and
  // returns with the hook still owing its answer.
  action callClose = all {
    closer == "idle",
    closer' = "waiting", log' = log.append("hook"),
    queued' = queued, answered' = answered, terminated' = terminated, elapsed' = elapsed,
  }

  // Another thread answers for the hook before the limit passes. The answer
  // waits for a driver.
  action answer = all {
    closer == "waiting", not(answered), elapsed < limit,
    answered' = true, queued' = true, log' = log.append("answer"),
    closer' = closer, terminated' = terminated, elapsed' = elapsed,
  }

  // One turn of the wait's loop.
  action closeLoop = all {
    closer == "waiting",
    if (terminated) all {
      closer' = "ok", log' = log.append("closeOk"),
      queued' = queued, answered' = answered, terminated' = terminated, elapsed' = elapsed,
    } else if (elapsed >= limit) all {
      closer' = "timedOut", log' = log.append("closeTimedOut"),
      queued' = queued, answered' = answered, terminated' = terminated, elapsed' = elapsed,
    } else if (queued and drives) all {
      // The answer reaches the hook, whose `TerminationHookDone` lets the
      // system branch stop, and the system ends.
      queued' = false, terminated' = true, log' = log.append("hookDone").append("terminated"),
      closer' = closer, answered' = answered, elapsed' = elapsed,
    } else all {
      elapsed' = elapsed + 1,
      closer' = closer, queued' = queued, answered' = answered, terminated' = terminated, log' = log,
    },
  }

  // `close()` has returned. Nothing changes after that, so the model never
  // runs out of steps.
  action returned = all {
    closer == "ok" or closer == "timedOut",
    closer' = closer, queued' = queued, answered' = answered, terminated' = terminated, elapsed' = elapsed, log' = log,
  }

  action step = any { callClose, answer, closeLoop, returned }

  def seen(e: str): bool = log.indices().exists(i => log[i] == e)
  def before(a: str, b: str): bool =
    log.indices().forall(j => log[j] == b implies log.indices().exists(i => i < j and log[i] == a))

  val invariant = all {
    // An answer that came before the limit ends the system within the wait.
    closer == "timedOut" implies not(answered),
    closer == "ok" implies terminated,
    terminated implies answered,
    before("hook", "answer"),
    before("answer", "hookDone"),
    before("terminated", "closeOk"),
    not(seen("closeOk") and seen("closeTimedOut")),
  }

  // The hook answers after `terminate()` has returned, and the wait runs the
  // answer to the end of the system.
  run closeDrivesToTheEndTest = init.then(callClose).then(answer).then(closeLoop).then(closeLoop)
    .expect(log == ["hook", "answer", "hookDone", "terminated", "closeOk"] and invariant)

  // Nobody answers, and the wait gives up at the limit.
  run closeTimesOutTest = init.then(callClose).then(closeLoop).then(closeLoop)
    .expect(log == ["hook", "closeTimedOut"] and closer == "timedOut" and invariant)
}
