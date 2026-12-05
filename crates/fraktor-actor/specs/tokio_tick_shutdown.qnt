// SPDX-License-Identifier: Apache-2.0
// A single scheduler driver and its caller. The runtime stays alive and
// each step can return. A successful shutdown joins the driver, including
// the step it was waiting for. A close requested during sleep wakes it.
module tokio_tick_shutdown {
  type Phase = Ready | InStep | Sleeping | Finished
  type Mode = JoinAndWake | ReturnEarly | LoseWake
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

  action step = any {
    beginStep, stepSleeps, sleepElapsed, requestShutdown, stopReady,
    wakeSleeper, returnShutdown, all { s.phase == Finished, s.returned, s' = s },
  }

  val joined = s.returned implies s.phase == Finished
  val closeWakesSleep = (s.phase == Sleeping and s.requested) implies s.notified
  val invariant = joined and closeWakesSleep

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
}
