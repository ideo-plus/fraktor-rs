// #707: an end of the system that a termination callback starts waits for
// that callback, and keeps the notices the callback queued.
//
// Pekko v2.0.0 completes `whenTerminated` only after the registered
// termination callbacks have run: `TerminationCallbacks` chains each callback
// after the previous one and completes `terminationFuture` once the last has
// returned (`ActorSystem.scala:1335-1363`). A reference that was stopped
// before the end has had its termination told: `sendTerminated` hands the
// notice to each watcher at the stop (`ActorRef.scala:899-927`), and nothing
// takes it back when the system ends.
//
// The port tells the stop of every reference to its termination callbacks
// (`WeakActorSystem::on_termination`). The callbacks run one notice at a
// time; a notice that arrives while one runs waits in a queue, and the
// callback driver runs it once the running callback returns. A callback may
// call back into the system on the same thread. Here the callback of `first`
// stops `second`, stops `/user` while an ordinary top-level actor still runs,
// and drives the system (`run`), which reserves the end once that actor has
// stopped. The reserved end is taken only where no callback is running, by a
// drive outside it: the system's own work after the callback returns, which
// Pekko's dispatcher does (item 2226, S4).
//
// #836: the callback may instead call `terminate` on the system it shares.
// Pekko's `terminate()` only starts the end (`ActorSystem.scala:1120-1148`),
// so the call reserves the end as a stop of `/user` does, and the callback may
// go on calling into the system before it returns. A run starts the end one
// way or the other, not both: after a stop of `/user` the stops of the
// top-level actors wait in the queue, and the driver leaves a reserved end
// to the next drive while work is queued, which the model does not track.
//
// `input` names what the replay does at each step. Every collection is a list
// of strings so the fixture the replay reads stays plain JSON.
module termination_callback_end {
  var input: str
  var stopped: List[str]
  var notified: List[str]
  var queue: List[str]
  var inCallback: bool
  var userStopping: bool
  var reserved: bool
  var completed: bool
  var wakes: List[str]

  pure def has(l: List[str], x: str): bool = l.indices().exists(i => l[i] == x)
  // The end of the system stops every reference still running, and their
  // callbacks run as part of the end, before it completes.
  pure def unstopped(l: List[str]): List[str] = ["first", "second"].select(r => not(has(l, r)))

  action init = all {
    input' = "ready",
    stopped' = [],
    notified' = [],
    queue' = [],
    inCallback' = false,
    userStopping' = false,
    reserved' = false,
    completed' = false,
    wakes' = [],
  }

  // The system ends: every queued notice has run by now, and the end
  // completes the future once, waking the one waiter.
  action keepEnd = all {
    completed' = completed,
    wakes' = wakes,
  }

  // From outside: stopping `first` runs its callback at once, which is where
  // the next inputs happen.
  action stopFirst = all {
    not(completed), not(has(stopped, "first")), not(inCallback),
    input' = "stop_first",
    stopped' = stopped.append("first"),
    notified' = notified.append("first"),
    queue' = queue,
    inCallback' = true,
    userStopping' = userStopping,
    reserved' = reserved,
    keepEnd,
  }

  // In the callback: stopping `second` queues its notice.
  action stopSecond = all {
    inCallback, not(has(stopped, "second")),
    input' = "stop_second",
    stopped' = stopped.append("second"),
    notified' = notified,
    queue' = queue.append("second"),
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = reserved,
    keepEnd,
  }

  // In the callback: stopping `/user` asks the top-level actor to stop.
  action stopUser = all {
    inCallback, not(userStopping), not(reserved),
    input' = "stop_user",
    stopped' = stopped,
    notified' = notified,
    queue' = queue,
    inCallback' = inCallback,
    userStopping' = true,
    reserved' = reserved,
    keepEnd,
  }

  // In the callback: a nested drive stops the top-level actor, and the end is
  // reserved. A callback is still running, so the end waits. A drive after
  // `terminate` leaves the reserved end as it is.
  action nestedRun = all {
    inCallback, userStopping or reserved,
    input' = "run",
    stopped' = stopped,
    notified' = notified,
    queue' = queue,
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = true,
    keepEnd,
  }

  // The defect of #707: the nested drive takes the reserved end while the
  // callback is still running. The end drops the queued notices and
  // completes the future before the callback returns.
  action nestedRunBugEnds = all {
    inCallback, userStopping, not(reserved),
    input' = "run",
    stopped' = stopped.concat(unstopped(stopped)),
    notified' = notified,
    queue' = [],
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = false,
    completed' = true,
    wakes' = wakes.append("wake"),
  }

  // In the callback: `terminate` reserves the end. A callback is still
  // running, so the end waits (#836).
  action terminate = all {
    inCallback, not(completed), not(reserved), not(userStopping),
    input' = "terminate",
    stopped' = stopped,
    notified' = notified,
    queue' = queue,
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = true,
    keepEnd,
  }

  // The defect of #836: `terminate` ends the system at once while the
  // callback is still running. The end drops the queued notices and
  // completes the future before the callback returns.
  action terminateBugEnds = all {
    inCallback, not(completed), not(reserved), not(userStopping),
    input' = "terminate",
    stopped' = stopped.concat(unstopped(stopped)),
    notified' = notified,
    queue' = [],
    inCallback' = inCallback,
    userStopping' = userStopping,
    reserved' = false,
    completed' = true,
    wakes' = wakes.append("wake"),
  }

  // The callback of `first` returns. The driver runs the queued notices; a
  // reserved end waits for the next drive.
  action callbackReturns = all {
    inCallback,
    input' = "return",
    stopped' = stopped,
    notified' = notified.concat(queue),
    queue' = [],
    inCallback' = false,
    userStopping' = userStopping,
    reserved' = reserved,
    keepEnd,
  }

  // From outside: a drive stops what is left if `/user` is stopping or the
  // end is reserved, and takes the end. A drive with nothing to do changes
  // nothing, so the model never runs out of steps.
  action drive = all {
    not(inCallback),
    input' = "drive",
    stopped' = if ((userStopping or reserved) and not(completed)) stopped.concat(unstopped(stopped)) else stopped,
    notified' = if ((userStopping or reserved) and not(completed)) notified.concat(unstopped(stopped)) else notified,
    queue' = queue,
    inCallback' = false,
    userStopping' = userStopping,
    reserved' = false,
    completed' = (completed or userStopping or reserved),
    wakes' = if ((userStopping or reserved) and not(completed)) wakes.append("wake") else wakes,
  }

  action step = any {
    stopFirst, stopSecond, stopUser, nestedRun, terminate, callbackReturns, drive,
  }

  // The future is never completed while a termination callback is running.
  val completedOnlyAfterTheCallbacks = not(completed) or not(inCallback)
  // Every reference stopped before the end has had its callbacks run.
  val everyAcceptedNoticeRuns = not(completed) or stopped.indices().forall(i => has(notified, stopped[i]))
  // Each notice runs once, and the end wakes its waiter once.
  val noticesRunOnce = notified.indices().forall(i => notified.indices().forall(j => i == j or notified[i] != notified[j]))
  val wokenOnce = wakes.length() <= 1

  val invariant = all {
    completedOnlyAfterTheCallbacks,
    everyAcceptedNoticeRuns,
    noticesRunOnce,
    wokenOnce,
  }

  // The order of #707: the end the callback starts completes on the drive after
  // it returns, and the notice of `second` runs before that.
  run endFromACallbackTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(stopUser)
    .then(nestedRun)
    .expect(not(completed) and wakes == [] and invariant)
    .then(callbackReturns)
    .expect(not(completed) and wakes == [] and invariant)
    .then(drive)
    .expect(notified == ["first", "second"] and completed and wakes == ["wake"] and invariant)

  // The same end without a queued notice.
  run endFromACallbackWithoutASiblingTest = init
    .then(stopFirst)
    .then(stopUser)
    .then(nestedRun)
    .expect(not(completed) and invariant)
    .then(callbackReturns)
    .expect(not(completed) and wakes == [] and invariant)
    .then(drive)
    .expect(notified == ["first", "second"] and completed and wakes == ["wake"] and invariant)

  // The callback stops `/user` but does not drive: the end comes with the
  // next drive outside.
  run endOnTheNextDriveTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(stopUser)
    .then(callbackReturns)
    .expect(notified == ["first", "second"] and not(completed) and invariant)
    .then(drive)
    .expect(completed and wakes == ["wake"] and invariant)

  // Control: a callback that stops another reference and does not end the
  // system (the case #702 already covers).
  run noEndTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(callbackReturns)
    .expect(notified == ["first", "second"] and not(completed) and wakes == [] and invariant)

  // #836: `terminate` from the callback completes the end on the drive after the
  // callback returns, and the notice of `second` runs before that.
  run terminateFromACallbackTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(terminate)
    .expect(not(completed) and wakes == [] and invariant)
    .then(callbackReturns)
    .expect(not(completed) and wakes == [] and invariant)
    .then(drive)
    .expect(notified == ["first", "second"] and completed and wakes == ["wake"] and invariant)

  // The same end without a queued notice: the end stops `second` itself.
  run terminateFromACallbackWithoutASiblingTest = init
    .then(stopFirst)
    .then(terminate)
    .expect(not(completed) and wakes == [] and invariant)
    .then(callbackReturns)
    .expect(not(completed) and wakes == [] and invariant)
    .then(drive)
    .expect(notified == ["first", "second"] and completed and wakes == ["wake"] and invariant)

  // The callback goes on after `terminate`: it stops `second` and drives the
  // system, and the end still waits for it to return.
  run terminateThenGoOnTest = init
    .then(stopFirst)
    .then(terminate)
    .then(stopSecond)
    .then(nestedRun)
    .expect(not(completed) and wakes == [] and invariant)
    .then(callbackReturns)
    .expect(not(completed) and wakes == [] and invariant)
    .then(drive)
    .expect(notified == ["first", "second"] and completed and wakes == ["wake"] and invariant)

  // The defect: the nested drive ends the system inside the callback.
  run bugEndsInsideTheCallbackTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(stopUser)
    .then(nestedRunBugEnds)
    .expect(not(completedOnlyAfterTheCallbacks) and not(everyAcceptedNoticeRuns))

  // The defect of #836: `terminate` ends the system inside the callback.
  run bugTerminateEndsInsideTheCallbackTest = init
    .then(stopFirst)
    .then(stopSecond)
    .then(terminateBugEnds)
    .expect(not(completedOnlyAfterTheCallbacks) and not(everyAcceptedNoticeRuns))
}
