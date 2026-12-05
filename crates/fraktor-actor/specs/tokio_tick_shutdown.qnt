// SPDX-License-Identifier: Apache-2.0
// The runtime stays alive and each step can return. A scheduler shutdown
// wakes the driver and joins its last step. Cancelling an idle actor driver
// lets another task on the runtime reply to a termination callback.
module tokio_tick_shutdown {
  type Phase = Ready | InStep | Sleeping | Finished | ActorIdle | DetachedCallback | WorkerCallback | CallbackReplied
  type Mode = JoinAndWake | ReturnEarly | LoseWake | InlineDrop
  type State = {
    phase: Phase,
    mode: Mode,
    requested: bool,
    notified: bool,
    returned: bool,
    log: List[str],
  }

  var s: State

  action initWith(mode: Mode): bool = s' = {
    phase: Ready, mode: mode, requested: false,
    notified: false, returned: false, log: List(),
  }

  action init = initWith(JoinAndWake)
  action initReturnEarly = initWith(ReturnEarly)
  action initLoseWake = initWith(LoseWake)
  action initInlineDrop = initWith(InlineDrop)

  action beginStep = all {
    s.phase == Ready, not(s.requested),
    s' = { ...s, phase: InStep, log: s.log.append("beginStep") },
  }

  action stepSleeps = all {
    s.phase == InStep,
    s' = { ...s, phase: Sleeping, log: s.log.append("stepSleeps") },
  }

  action sleepElapsed = all {
    s.phase == Sleeping, not(s.requested),
    s' = { ...s, phase: Ready },
  }

  action requestShutdown = all {
    not(s.requested),
    Set(Ready, InStep, Sleeping).contains(s.phase),
    s' = { ...s, requested: true, notified: s.mode != LoseWake, log: s.log.append("requestShutdown") },
  }

  action stopReady = all {
    s.phase == Ready, s.requested,
    s' = { ...s, phase: Finished, log: s.log.append("stopReady") },
  }

  action wakeSleeper = all {
    s.phase == Sleeping, s.requested, s.notified,
    s' = { ...s, phase: Finished, notified: false, log: s.log.append("wakeSleeper") },
  }

  action returnShutdown = all {
    s.requested, not(s.returned), s.phase == Finished or s.mode == ReturnEarly,
    s' = { ...s, returned: true, log: s.log.append("returnShutdown") },
  }

  action actorDriveIdles = all {
    s.phase == Ready, not(s.requested),
    s' = { ...s, phase: ActorIdle },
  }

  action cancelIdleDrive = all {
    s.phase == ActorIdle,
    s' = { ...s, phase: if (s.mode == InlineDrop) WorkerCallback else DetachedCallback },
  }

  action replyToCallback = all {
    s.phase == DetachedCallback,
    s' = { ...s, phase: CallbackReplied },
  }

  action finishCallback = all {
    s.phase == CallbackReplied,
    s' = { ...s, phase: Finished },
  }

  action step = any {
    beginStep, stepSleeps, sleepElapsed, requestShutdown, stopReady,
    wakeSleeper, returnShutdown, actorDriveIdles, cancelIdleDrive, replyToCallback, finishCallback,
    all { s.phase == Finished, s.returned or not(s.requested), s' = s },
  }

  val joined = s.returned implies s.phase == Finished
  val closeWakesSleep = (s.phase == Sleeping and s.requested) implies s.notified
  val cancellationKeepsWorkerFree = s.phase != WorkerCallback
  val invariant = joined and closeWakesSleep and cancellationKeepsWorkerFree

  def has(event: str): bool = s.log.indices().exists(i => s.log[i] == event)
  val readyClose = has("stopReady")
  val sleepClose = has("wakeSleeper")
  val completedClose = has("returnShutdown")

  run shutdownDuringStepTest =
    init.then(beginStep).then(requestShutdown).then(stepSleeps).then(wakeSleeper).then(returnShutdown)
      .expect(joined and closeWakesSleep and completedClose)

  run shutdownDuringSleepTest =
    init.then(beginStep).then(stepSleeps).then(requestShutdown).then(wakeSleeper).then(returnShutdown)
      .expect(joined and closeWakesSleep and completedClose)

  run shutdownBeforeStepTest =
    init.then(requestShutdown).then(stopReady).then(returnShutdown).expect(joined and readyClose)

  run returnsBeforeJoinTest =
    initReturnEarly.then(beginStep).then(requestShutdown).then(returnShutdown)
      .expect(not(joined) and s.phase == InStep)

  run losesWakeTest =
    initLoseWake.then(beginStep).then(stepSleeps).then(requestShutdown)
      .expect(not(closeWakesSleep) and s.phase == Sleeping)

  run abortIdleDriveTest =
    init.then(actorDriveIdles).then(cancelIdleDrive).then(replyToCallback).then(finishCallback)
      .expect(invariant and s.phase == Finished)

  run inlineDropBlocksReplyTest =
    initInlineDrop.then(actorDriveIdles).then(cancelIdleDrive)
      .expect(not(cancellationKeepsWorkerFree))
}
