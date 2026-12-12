// SPDX-License-Identifier: Apache-2.0
// #2548: FIFO async scheduling with stealable local queues, a shared FIFO,
// a local-run limit and a recheck when the last searcher leaves.
//
// Rust adaptor paths: a mailbox can submit again from its run (re-entry),
// shutdown / Drop can overlap a queued or in-flight run, and a panicking
// run ends in failure while its worker goes on, as a JDK worker survives a
// ForkJoinTask that completes exceptionally. A worker reads whether the
// pool is closed before it scans, and leaves only after a scan that began
// closed. Closing wakes every parked worker, and a worker that finds the
// pool closed does not park again.
module std_fork_join_executor {
  type Fault = Healthy | DropLocalOnShutdown | DropLocalOnPanic
             | DisableStealing | IgnoreLimit | SkipLastRecheck
             | ReadCloseAfterScan | RegisterIgnoresClose | CloseWakesNobody
  type Lifecycle = Open | Draining | Terminated
  type Status = Parked | Searching | SawEmpty | Ready | Running | Waiting | Dead
  type Source = Local | Shared | Steal | NoTask

  type Worker = {
    status: Status,
    local: List[int],
    current: int,
    waitingFor: int,
    streak: int,
    bypasses: int,
    closing: bool,
  }

  type Pool = {
    fault: Fault,
    lifecycle: Lifecycle,
    budget: int,
    workers: int -> Worker,
    shared: List[int],
    accepted: Set[int],
    done: Set[int],
    failed: Set[int],
  }

  pure val Workers = Set(0, 1)
  pure val Tasks = Set(1, 2, 3)
  pure val Limit = 1

  var s: Pool

  pure def blankWorker(status: Status): Worker =
    { status: status, local: List(), current: 0, waitingFor: 0, streak: 0, bypasses: 0, closing: false }

  pure def cold(fault: Fault): Pool = {
    fault: fault,
    lifecycle: Open,
    budget: Limit,
    workers: Workers.mapBy(_ => blankWorker(Parked)),
    shared: List(),
    accepted: Set(),
    done: Set(),
    failed: Set(),
  }

  pure def worker(st: Pool, w: int): Worker = st.workers.get(w)
  pure def setWorker(st: Pool, w: int, updated: Worker): Pool =
    { ...st, workers: st.workers.set(w, updated) }

  pure def setStatus(st: Pool, w: int, status: Status): Pool =
    setWorker(st, w, { ...worker(st, w), status: status })

  pure def searches(w: Worker): bool = w.status == Searching or w.status == SawEmpty
  pure def hasSearcher(st: Pool): bool = Workers.exists(w => searches(worker(st, w)))
  pure def nonempty(q: List[int]): bool = q.length() > 0
  pure def queued(st: Pool): bool =
    nonempty(st.shared) or Workers.exists(w => nonempty(worker(st, w).local))

  pure def shouldWake(workVisible: bool, hasParked: bool, searching: bool): bool =
    workVisible and hasParked and not(searching)

  pure def pollSharedFirst(streak: int, limit: int): bool = streak >= limit

  // Searching includes a worker with an unconsumed notification. Either
  // parked worker is eligible. Use the lower index to resolve this choice.
  pure def notify(st: Pool, workVisible: bool): Pool =
    if (shouldWake(workVisible, Workers.exists(w => worker(st, w).status == Parked), hasSearcher(st)))
      setStatus(st, if (worker(st, 0).status == Parked) 0 else 1, Searching)
    else st

  pure def source(st: Pool, w: int): Source =
    val own = worker(st, w)
    val due = st.fault != IgnoreLimit and pollSharedFirst(own.streak, st.budget)
    if (nonempty(st.shared) and (due or not(nonempty(own.local)))) Shared
    else if (nonempty(own.local)) Local
    else if (st.fault != DisableStealing and nonempty(worker(st, 1 - w).local)) Steal
    else NoTask

  pure def terminal(st: Pool): Set[int] = st.done.union(st.failed)
  pure def recyclable(st: Pool, task: int): bool =
    not(st.accepted.contains(task)) or (
      terminal(st).contains(task) and Workers.forall(w => worker(st, w).waitingFor != task)
    )

  // A slot can be reused after the previous run and all references to its
  // outcome have ended. This lets three slots represent a recurring load.
  pure def accept(st: Pool, t: int): Pool = {
    ...st,
    accepted: st.accepted.union(Set(t)),
    done: st.done.exclude(Set(t)),
    failed: st.failed.exclude(Set(t)),
  }

  pure def pushExternal(st: Pool, t: int): Pool =
    { ...accept(notify(st, true), t), shared: st.shared.append(t) }

  pure def pushLocal(st: Pool, w: int, t: int): Pool =
    val own = worker(st, w)
    val admitted = accept(notify(st, not(nonempty(own.local))), t)
    setWorker(admitted, w, { ...own, local: own.local.append(t) })

  action submitExternal(t: int): bool = all {
    s.lifecycle == Open,
    recyclable(s, t),
    s' = pushExternal(s, t),
  }

  action submitLocal(w: int, t: int): bool = all {
    s.lifecycle == Open,
    worker(s, w).status == Running,
    recyclable(s, t),
    s' = pushLocal(s, w, t),
  }

  pure def take(st: Pool, w: int, from: Source): Pool =
    val own = worker(st, w)
    val peer = worker(st, 1 - w)
    val id = match from {
      | Local => own.local[0]
      | Shared => st.shared[0]
      | Steal => peer.local[0]
      | NoTask => 0
    }
    val local = if (from == Local) own.local.tail() else own.local
    val shared = if (from == Shared) st.shared.tail() else st.shared
    val victim = if (from == Steal) peer.local.tail() else peer.local
    val remains = nonempty(local) or nonempty(shared) or nonempty(victim)
    val wakePeer = searches(own) and shouldWake(remains, peer.status == Parked, searches(peer))
    val claimant = {
      ...own,
      status: Running,
      local: local,
      current: id,
      streak: if (from != Local) 0
              else if (pollSharedFirst(own.streak, st.budget)) 1
              else own.streak + 1,
      bypasses: if (not(nonempty(shared)) or from == Shared) 0
                else if (from == Local) own.bypasses + 1
                else own.bypasses,
    }
    val other = {
      ...peer,
      status: if (wakePeer) Searching else peer.status,
      local: victim,
      bypasses: if (from == Shared) 0 else peer.bypasses,
    }
    { ...st, workers: st.workers.set(w, claimant).set(1 - w, other), shared: shared }

  pure def canLook(w: Worker): bool = w.status == Ready or w.status == Searching

  action claimTask(w: int): bool = all {
    canLook(worker(s, w)),
    val from = source(s, w)
    all { from != NoTask, s' = take(s, w, from) },
  }

  // Seeing all queues empty and relinquishing search responsibility can be
  // interleaved with a producer publishing new work. The worker reads
  // whether the pool is closed before the scan.
  action seeEmpty(w: int): bool = all {
    canLook(worker(s, w)),
    source(s, w) == NoTask,
    s' = setWorker(s, w, { ...worker(s, w), status: SawEmpty, closing: s.lifecycle != Open }),
  }

  pure def sawClose(st: Pool, own: Worker): bool =
    if (st.fault == ReadCloseAfterScan) st.lifecycle != Open else own.closing

  pure def afterScan(st: Pool, w: int): Pool =
    val own = worker(st, w)
    val peer = worker(st, 1 - w)
    val wake = st.fault != SkipLastRecheck and shouldWake(queued(st), true, searches(peer))
    val wakePeer = wake and w == 1 and peer.status == Parked
    // A closed pool refuses the registration, so the worker scans again.
    val refused = st.lifecycle != Open and st.fault != RegisterIgnoresClose
    val ownStatus = if (refused or (wake and not(wakePeer))) Searching else Parked
    val peerStatus = if (wakePeer) Searching else peer.status
    {
      ...st,
      workers: st.workers.set(w, { ...own, status: ownStatus, streak: 0 })
        .set(1 - w, { ...peer, status: peerStatus }),
    }

  action parkAfterScan(w: int): bool = all {
    worker(s, w).status == SawEmpty,
    not(sawClose(s, worker(s, w))),
    s' = afterScan(s, w),
  }

  // A scan that began closed and found nothing ends the worker.
  action retire(w: int): bool = all {
    worker(s, w).status == SawEmpty,
    sawClose(s, worker(s, w)),
    s' = setWorker(s, w, { ...blankWorker(Dead), local: worker(s, w).local }),
  }

  pure def released(st: Pool, w: int): Pool =
    val own = worker(st, w)
    val ready = setWorker(st, w, { ...own, status: Ready, current: 0 })
    { ...ready, done: ready.done.union(Set(own.current)) }

  action finish(w: int): bool = all {
    worker(s, w).status == Running,
    s' = released(s, w),
  }

  // Model one blocked callback waiting for a run it published. A pool with
  // both callbacks blocked indefinitely has no capacity to promise.
  action waitForLocal(w: int): bool = all {
    worker(s, w).status == Running,
    nonempty(worker(s, w).local),
    worker(s, 1 - w).status != Waiting,
    val own = worker(s, w)
    s' = setWorker(s, w, { ...own, status: Waiting, waitingFor: own.local[0] }),
  }

  pure def canResume(st: Pool, w: int): bool =
    worker(st, w).status == Waiting and terminal(st).contains(worker(st, w).waitingFor)

  action resume(w: int): bool = all {
    canResume(s, w),
    s' = setWorker(s, w, { ...worker(s, w), status: Running, waitingFor: 0 }),
  }

  // The run fails and the same worker goes on with its queue and streak.
  pure def afterPanic(st: Pool, w: int): Pool =
    val own = worker(st, w)
    val orphan = if (st.fault == DropLocalOnPanic) List() else own.local
    val failedRun = setWorker(st, w, { ...own, status: Ready, current: 0, local: orphan })
    { ...failedRun, failed: st.failed.union(Set(own.current)) }

  action panicWorker(w: int): bool = all {
    worker(s, w).status == Running,
    s' = afterPanic(s, w),
  }

  pure def wakeForClose(st: Pool, w: int): Worker =
    val own = worker(st, w)
    if (own.status == Parked and st.fault != CloseWakesNobody) { ...own, status: Searching } else own

  pure def close(st: Pool): Pool =
    val closing = { ...st, lifecycle: Draining, workers: Workers.mapBy(w => wakeForClose(st, w)) }
    if (st.fault == DropLocalOnShutdown)
      { ...closing, workers: Workers.mapBy(w => { ...worker(closing, w), local: List() }) }
    else closing

  // Release of the last handle closes admission through the same transition.
  action shutdown = all { s.lifecycle == Open, s' = close(s) }

  pure def quiescent(st: Pool): bool =
    not(queued(st)) and Workers.forall(w => worker(st, w).current == 0)

  // The pool has ended once every worker has left after the queues drained.
  action terminate = all {
    s.lifecycle == Draining,
    quiescent(s),
    Workers.forall(w => worker(s, w).status == Dead),
    s' = { ...s, lifecycle: Terminated },
  }

  pure def occurrences(q: List[int], id: int): int =
    q.foldl(0, (count, t) => count + (if (id == t) 1 else 0))

  def accounted(t: int): bool =
    (if (s.accepted.contains(t)) 1 else 0) ==
      occurrences(s.shared, t)
        + occurrences(worker(s, 0).local, t)
        + occurrences(worker(s, 1).local, t)
        + (if (worker(s, 0).current == t) 1 else 0)
        + (if (worker(s, 1).current == t) 1 else 0)
        + (if (s.done.contains(t)) 1 else 0)
        + (if (s.failed.contains(t)) 1 else 0)

  val acceptedIsNeverLost = Tasks.forall(t => accounted(t))

  val canMakeProgress = Workers.exists(w =>
    val own = worker(s, w)
    own.status == Running or canResume(s, w)
      or ((canLook(own) or own.status == SawEmpty) and source(s, w) != NoTask)
  )

  val noStrandedWork = quiescent(s) or canMakeProgress
  val shutdownDoesNotStopEarly =
    s.lifecycle != Terminated or (quiescent(s) and s.accepted == terminal(s))
  val sharedHeadDoesNotStarve = Workers.forall(w => worker(s, w).bypasses <= s.budget)
  // Nothing wakes a worker that parks after close, so it could never leave.
  val noWorkerSleepsAfterClose = s.lifecycle == Open or Workers.forall(w => worker(s, w).status != Parked)

  val invariant =
    acceptedIsNeverLost and noStrandedWork and shutdownDoesNotStopEarly and sharedHeadDoesNotStarve
      and noWorkerSleepsAfterClose

  action step = any {
    all {
      nondet t = oneOf(Tasks)
      submitExternal(t)
    },
    all {
      nondet w = oneOf(Workers)
      any {
        all {
          nondet t = oneOf(Tasks)
          submitLocal(w, t)
        },
        claimTask(w),
        seeEmpty(w),
        parkAfterScan(w),
        finish(w),
        waitForLocal(w),
        resume(w),
        panicWorker(w),
        retire(w),
      }
    },
    shutdown,
    terminate,
    s' = s,
  }

  // The checker starts from cold and from three reachable boundaries so its
  // step bound covers the races without unrolling the same setup each time.
  // The runs below check each boundary against its ordinary action trace.
  pure def localSeed(fault: Fault): Pool = {
    ...cold(fault),
    workers: Map(
      0 -> { ...blankWorker(Running), local: List(2), current: 1 },
      1 -> blankWorker(Searching),
    ),
    accepted: Set(1, 2),
  }

  pure def quotaSeed(fault: Fault): Pool = {
    ...cold(fault),
    workers: Map(
      0 -> { ...blankWorker(Ready), local: List(1), streak: 1, bypasses: 1 },
      1 -> blankWorker(Searching),
    ),
    shared: List(3),
    accepted: Tasks,
    done: Set(2),
  }

  pure def scanSeed(fault: Fault): Pool = {
    ...cold(fault),
    workers: Map(
      0 -> { ...blankWorker(Running), local: List(3), current: 2, streak: 1 },
      1 -> blankWorker(SawEmpty),
    ),
    accepted: Tasks,
    done: Set(1),
  }

  // Both workers scanned an open pool and found nothing, then a run was
  // submitted and the pool closed.
  pure def closeSeed(fault: Fault): Pool = {
    ...cold(fault),
    lifecycle: Draining,
    workers: Workers.mapBy(_ => blankWorker(SawEmpty)),
    shared: List(1),
    accepted: Set(1, 2),
    done: Set(2),
  }

  action initCold = s' = cold(Healthy)
  action init = any {
    initCold,
    s' = localSeed(Healthy),
    s' = quotaSeed(Healthy),
    s' = scanSeed(Healthy),
    s' = closeSeed(Healthy),
  }
  action initDropLocalOnShutdown = s' = localSeed(DropLocalOnShutdown)
  action initDropLocalOnPanic = s' = localSeed(DropLocalOnPanic)
  action initDisableStealing = s' = localSeed(DisableStealing)
  action initIgnoreLimit = s' = quotaSeed(IgnoreLimit)
  action initSkipLastRecheck = s' = scanSeed(SkipLastRecheck)
  action initReadCloseAfterScan = s' = closeSeed(ReadCloseAfterScan)
  action initRegisterIgnoresClose = s' = closeSeed(RegisterIgnoresClose)
  action initCloseWakesNobody = s' = cold(CloseWakesNobody)

  // Each mutant uses the same actions as step, starting just before its race.
  action shutdownStep = shutdown
  action panicStep = panicWorker(0)
  action waitingOwnerStep = waitForLocal(0)
  action quotaStep = claimTask(0)
  action scanRaceStep = any {
    waitForLocal(0),
    all { worker(s, 0).status == Waiting, parkAfterScan(1) },
  }
  action closeRaceStep = any { retire(0), retire(1), parkAfterScan(0), parkAfterScan(1) }
}

module std_fork_join_executor_test {
  import std_fork_join_executor.*

  action withLocal(fault: Fault): bool =
    (s' = cold(fault)).then(submitExternal(1)).then(claimTask(0)).then(submitLocal(0, 2))
      .expect(s == localSeed(fault))

  action withBusyOwner(fault: Fault): bool =
    withLocal(fault).then(waitForLocal(0))

  action withQuotaDue(fault: Fault): bool =
    withLocal(fault).then(submitExternal(3)).then(finish(0)).then(claimTask(0))
      .then(submitLocal(0, 1)).then(finish(0))
      .expect(s == quotaSeed(fault))

  // Both workers finish, scan an open pool, and see nothing. Then a run
  // is submitted and the pool closes before either worker parks or leaves.
  action withClosedScan(fault: Fault): bool =
    (s' = cold(fault)).then(submitExternal(1)).then(submitExternal(2)).then(claimTask(0)).then(claimTask(1))
      .then(finish(0)).then(finish(1)).then(seeEmpty(0)).then(seeEmpty(1)).then(submitExternal(1)).then(shutdown)
      .expect(s == closeSeed(fault))

  action leaveBoth: bool = seeEmpty(0).then(retire(0)).then(seeEmpty(1)).then(retire(1))

  action withWorkAfterEmpty(fault: Fault): bool =
    withLocal(fault).then(finish(0)).then(claimTask(0)).then(seeEmpty(1))
      .then(submitLocal(0, 3))
      .expect(s == scanSeed(fault))

  run ownerAndThiefTakeFifoTest =
    withLocal(Healthy).then(submitLocal(0, 3)).then(claimTask(1))
      .expect(worker(s, 1).current == 2 and worker(s, 0).local == List(3))
      .then(finish(0)).then(claimTask(0))
      .expect(worker(s, 0).current == 3 and invariant)

  run ownerTakesOldestLocalTest =
    withLocal(Healthy).then(submitLocal(0, 3)).then(finish(0)).then(claimTask(0))
      .expect(worker(s, 0).current == 2 and worker(s, 0).local == List(3) and invariant)

  run sharedQueueStartsAtItsHeadTest =
    initCold.then(submitExternal(1)).then(submitExternal(2)).then(claimTask(0))
      .expect(worker(s, 0).current == 1 and s.shared == List(2) and invariant)

  run shutdownDrainsLocalAndInFlightTest =
    withLocal(Healthy).then(shutdown).then(finish(0)).then(claimTask(0)).then(finish(0)).then(leaveBoth)
      .then(terminate)
      .expect(s.lifecycle == Terminated and s.done == Set(1, 2) and invariant)

  run anotherWorkerTakesPanicQueueTest =
    withLocal(Healthy).then(panicWorker(0)).then(claimTask(1)).then(finish(1))
      .expect(s.failed == Set(1) and s.done == Set(2) and worker(s, 0).status == Ready and invariant)

  run panickedWorkerGoesOnWithItsQueueTest =
    withLocal(Healthy).then(shutdown).then(panicWorker(0))
      .expect(worker(s, 0).status == Ready and worker(s, 0).local == List(2))
      .then(claimTask(0)).then(finish(0)).then(leaveBoth).then(terminate)
      .expect(s.failed == Set(1) and s.done == Set(2) and s.lifecycle == Terminated and invariant)

  run closeWakesEveryParkedWorkerTest =
    initCold.then(shutdown)
      .expect(Workers.forall(w => worker(s, w).status == Searching) and invariant)
      .then(leaveBoth).then(terminate)
      .expect(s.lifecycle == Terminated and invariant)

  run aClosedPoolRefusesToParkTest =
    withClosedScan(Healthy).then(parkAfterScan(0))
      .expect(worker(s, 0).status == Searching and invariant)
      .then(claimTask(0)).then(finish(0)).then(parkAfterScan(1)).then(leaveBoth).then(terminate)
      .expect(s.lifecycle == Terminated and s.done == Set(1, 2) and invariant)

  run aScanThatBeganOpenDoesNotEndTheWorkerTest =
    withClosedScan(Healthy)
      .expect(Workers.forall(w => not(sawClose(s, worker(s, w)))) and invariant)

  run waitingOwnerUnblocksWhenPeerFinishesTest =
    withBusyOwner(Healthy).then(claimTask(1)).then(finish(1)).then(resume(0)).then(finish(0))
      .expect(s.done == Set(1, 2) and invariant)

  run aReadySharedHeadGetsTheNextSlotTest =
    withQuotaDue(Healthy).then(claimTask(0))
      .expect(worker(s, 0).current == 3 and worker(s, 0).local == List(1) and invariant)

  run lastSearcherRechecksBeforeSleepingTest =
    withWorkAfterEmpty(Healthy).then(waitForLocal(0))
      .expect(worker(s, 1).status == SawEmpty)
      .then(parkAfterScan(1)).then(claimTask(1)).then(finish(1)).then(resume(0))
      .expect(s.done.contains(3) and invariant)

  run shutdownDropViolatesConservationTest =
    withLocal(DropLocalOnShutdown).expect(invariant).then(shutdown)
      .expect(not(acceptedIsNeverLost) and s.accepted.contains(2))

  run panicDropViolatesConservationTest =
    withLocal(DropLocalOnPanic).expect(invariant).then(panicWorker(0))
      .expect(not(acceptedIsNeverLost) and s.accepted.contains(2))

  run noStealStrandsBusyOwnersQueueTest =
    withLocal(DisableStealing).expect(invariant).then(waitForLocal(0))
      .expect(not(noStrandedWork) and queued(s))

  run noLimitBypassesSharedHeadTest =
    withQuotaDue(IgnoreLimit).expect(invariant).then(claimTask(0))
      .expect(not(sharedHeadDoesNotStarve) and s.shared == List(3))

  run missedWakeStrandsBusyOwnersQueueTest =
    withWorkAfterEmpty(SkipLastRecheck).then(waitForLocal(0)).expect(invariant)
      .then(parkAfterScan(1)).expect(not(noStrandedWork) and queued(s))

  run closeReadAfterScanStrandsWorkTest =
    withClosedScan(ReadCloseAfterScan).expect(invariant).then(retire(0)).then(retire(1))
      .expect(not(noStrandedWork) and queued(s))

  run parkingIntoAClosedPoolSleepsTest =
    withClosedScan(RegisterIgnoresClose).expect(invariant).then(parkAfterScan(0))
      .expect(not(noWorkerSleepsAfterClose))

  run closeThatWakesNobodyLeavesSleepersTest =
    (s' = cold(CloseWakesNobody)).expect(invariant).then(shutdown)
      .expect(not(noWorkerSleepsAfterClose))
}

// A public-API replay driver. The bounded checker above still uses three
// slots and a budget of one. Here the budget is three and task identities
// remain distinct so each admitted run can be checked in the fixture.
module std_fork_join_executor_chain {
  import std_fork_join_executor.*

  type Move =
    | Begin
    | Outside(int)
    | Inside({ worker: int, task: int })
    | Claim(int)
    | Complete(int)
    | Crash(int)
    | Wait(int)
    | Resume(int)
    | Scan(int)
    | Park(int)
    | Retire(int)
    | Close
    | End

  type Script = Chain | ScanRace | CloseWhileParked | CloseRace | Faulted

  type Replay = { cursor: int, move: Move, script: Script }
  var replay: Replay

  pure val HandOff = List(Outside(1), Claim(0), Inside({ worker: 0, task: 2 }), Claim(1))

  pure val ThreeLocalStarts = HandOff.concat(List(
    Inside({ worker: 0, task: 3 }),
    Inside({ worker: 0, task: 4 }),
    Inside({ worker: 0, task: 5 }),
    Inside({ worker: 0, task: 6 }),
    Outside(7),
    Complete(0),
    Claim(0), Complete(0),
    Claim(0), Complete(0),
    Claim(0),
  ))

  pure val ThroughQuota = ThreeLocalStarts.concat(List(Complete(0), Claim(0)))

  pure val LeaveBoth = List(Scan(0), Retire(0), Scan(1), Retire(1), End)

  pure def script(name: Script): List[Move] =
    match name {
      | Chain => ThreeLocalStarts.concat(List(
          Crash(0), Claim(0), Inside({ worker: 0, task: 8 }),
          Close, Complete(0), Claim(0), Complete(0), Claim(0), Complete(0),
          Scan(0), Retire(0), Complete(1), Scan(1), Retire(1), End
        ))
      | ScanRace => HandOff.concat(List(
          Complete(1), Scan(1), Inside({ worker: 0, task: 3 }), Wait(0), Park(1),
          Claim(1), Complete(1), Resume(0), Complete(0), Close
        )).concat(LeaveBoth)
      | CloseWhileParked => HandOff.concat(List(
          Complete(1), Scan(1), Park(1), Complete(0), Scan(0), Park(0), Close
        )).concat(LeaveBoth)
      | CloseRace => HandOff.concat(List(
          Complete(1), Scan(1), Complete(0), Scan(0), Close, Park(0), Park(1)
        )).concat(LeaveBoth)
      | Faulted => List()
    }

  pure def faulted(fault: Fault): List[Move] =
    match fault {
      | DropLocalOnShutdown => HandOff.concat(List(Inside({ worker: 0, task: 3 }), Close))
      | DropLocalOnPanic => HandOff.concat(List(Inside({ worker: 0, task: 3 }), Crash(0)))
      | DisableStealing => List(Outside(1), Claim(0), Inside({ worker: 0, task: 2 }), Wait(0))
      | IgnoreLimit => ThroughQuota
      | SkipLastRecheck => HandOff.concat(List(
          Complete(1), Scan(1), Inside({ worker: 0, task: 3 }), Wait(0), Park(1)
        ))
      | ReadCloseAfterScan => HandOff.concat(List(
          Complete(1), Scan(1), Complete(0), Scan(0), Outside(3), Close, Retire(0), Retire(1)
        ))
      | RegisterIgnoresClose => HandOff.concat(List(
          Complete(1), Scan(1), Complete(0), Scan(0), Close, Park(0)
        ))
      | CloseWakesNobody => HandOff.concat(List(
          Complete(1), Scan(1), Park(1), Complete(0), Scan(0), Park(0), Close
        ))
      | Healthy => List()
    }

  pure def plan(fault: Fault, name: Script): List[Move] =
    if (name == Faulted) faulted(fault) else script(name)

  action takeMove(move: Move): bool =
    match move {
      | Begin => s' = s
      | Outside(t) => submitExternal(t)
      | Inside(submission) => submitLocal(submission.worker, submission.task)
      | Claim(w) => claimTask(w)
      | Complete(w) => finish(w)
      | Crash(w) => panicWorker(w)
      | Wait(w) => waitForLocal(w)
      | Resume(w) => resume(w)
      | Scan(w) => seeEmpty(w)
      | Park(w) => parkAfterScan(w)
      | Retire(w) => retire(w)
      | Close => shutdown
      | End => terminate
    }

  action startReplay(fault: Fault, name: Script): bool = all {
    s' = { ...cold(fault), budget: 3 },
    replay' = { cursor: 0, move: Begin, script: name },
  }

  action initReplay = startReplay(Healthy, Chain)
  action initScanRaceReplay = startReplay(Healthy, ScanRace)
  action initCloseWhileParkedReplay = startReplay(Healthy, CloseWhileParked)
  action initCloseRaceReplay = startReplay(Healthy, CloseRace)
  action initDiscardAtCloseReplay = startReplay(DropLocalOnShutdown, Faulted)
  action initDiscardAtPanicReplay = startReplay(DropLocalOnPanic, Faulted)
  action initDisableStealingReplay = startReplay(DisableStealing, Faulted)
  action initIgnoreQuotaReplay = startReplay(IgnoreLimit, Faulted)
  action initSkipLastRecheckReplay = startReplay(SkipLastRecheck, Faulted)
  action initReadCloseAfterScanReplay = startReplay(ReadCloseAfterScan, Faulted)
  action initRegisterIgnoresCloseReplay = startReplay(RegisterIgnoresClose, Faulted)
  action initCloseWakesNobodyReplay = startReplay(CloseWakesNobody, Faulted)

  action advance =
    val moves = plan(s.fault, replay.script)
    all {
      replay.cursor < moves.length(),
      val move = moves[replay.cursor]
      all {
        takeMove(move),
        replay' = { ...replay, cursor: replay.cursor + 1, move: move },
      },
    }
  action stepReplay =
    if (replay.cursor < plan(s.fault, replay.script).length()) advance
    else all { s' = s, replay' = replay }

  val replayConserves = s.accepted.forall(t => accounted(t))
  val replayInvariant =
    replayConserves and noStrandedWork and shutdownDoesNotStopEarly and sharedHeadDoesNotStarve
      and noWorkerSleepsAfterClose
  val replayDrained =
    s.lifecycle == Terminated and s.done == Set(1, 2, 3, 4, 6, 7, 8) and s.failed == Set(5)
  val replayEnded = s.lifecycle == Terminated and replay.cursor == plan(s.fault, replay.script).length()

  action handOff = advance.then(advance).then(advance).then(advance)
  action throughThreeLocalStarts = handOff.then(advance).then(advance).then(advance).then(advance).then(advance)
    .then(advance).then(advance).then(advance).then(advance).then(advance).then(advance)

  run fifoForkJoinChainTest =
    initReplay.then(throughThreeLocalStarts)
      .expect(worker(s, 0).current == 5 and worker(s, 0).streak == 3 and replayInvariant)
      .then(advance).then(advance)
      .expect(worker(s, 0).current == 7 and worker(s, 0).local == List(6)
        and s.failed == Set(5) and replayInvariant)
      .then(advance).then(advance).then(advance).then(advance).then(advance)
      .then(advance).then(advance).then(advance).then(advance).then(advance).then(advance)
      .then(advance).then(advance)
      .expect(replayDrained and replayEnded and replayInvariant)

  run scanRaceReplayTest =
    initScanRaceReplay.then(handOff).then(advance).then(advance).then(advance).then(advance)
      .expect(worker(s, 0).status == Waiting and worker(s, 1).status == SawEmpty and replayInvariant)
      .then(advance).expect(worker(s, 1).status == Searching and replayInvariant)
      .then(advance).then(advance).then(advance).then(advance).then(advance)
      .then(advance).then(advance).then(advance).then(advance).then(advance)
      .expect(replayEnded and s.done == Set(1, 2, 3) and replayInvariant)

  run closeWhileParkedReplayTest =
    initCloseWhileParkedReplay.then(handOff).then(advance).then(advance).then(advance).then(advance).then(advance)
      .then(advance)
      .expect(Workers.forall(w => worker(s, w).status == Parked) and replayInvariant)
      .then(advance).expect(Workers.forall(w => worker(s, w).status == Searching) and replayInvariant)
      .then(advance).then(advance).then(advance).then(advance).then(advance)
      .expect(replayEnded and s.done == Set(1, 2) and replayInvariant)

  run closeRaceReplayTest =
    initCloseRaceReplay.then(handOff).then(advance).then(advance).then(advance).then(advance).then(advance)
      .expect(s.lifecycle == Draining and Workers.forall(w => worker(s, w).status == SawEmpty) and replayInvariant)
      .then(advance).then(advance)
      .expect(Workers.forall(w => worker(s, w).status == Searching) and replayInvariant)
      .then(advance).then(advance).then(advance).then(advance).then(advance)
      .expect(replayEnded and s.done == Set(1, 2) and replayInvariant)

  run discardAtCloseReplayTest =
    initDiscardAtCloseReplay.then(handOff).then(advance).expect(replayInvariant)
      .then(advance).expect(not(replayConserves))

  run discardAtPanicReplayTest =
    initDiscardAtPanicReplay.then(handOff).then(advance).expect(replayInvariant)
      .then(advance).expect(not(replayConserves))

  run disableStealingReplayTest =
    initDisableStealingReplay.then(advance).then(advance).then(advance).expect(replayInvariant)
      .then(advance).expect(not(noStrandedWork))

  run ignoreProductionQuotaReplayTest =
    initIgnoreQuotaReplay.then(throughThreeLocalStarts).then(advance).then(advance)
      .expect(not(sharedHeadDoesNotStarve) and worker(s, 0).current == 6 and s.shared == List(7))

  run skipLastRecheckReplayTest =
    initSkipLastRecheckReplay.then(handOff).then(advance).then(advance).then(advance).then(advance)
      .expect(replayInvariant).then(advance).expect(not(noStrandedWork))

  run readCloseAfterScanReplayTest =
    initReadCloseAfterScanReplay.then(handOff).then(advance).then(advance).then(advance).then(advance).then(advance)
      .then(advance).then(advance).expect(replayInvariant)
      .then(advance).expect(not(noStrandedWork) and s.shared == List(3))

  run registerIgnoresCloseReplayTest =
    initRegisterIgnoresCloseReplay.then(handOff).then(advance).then(advance).then(advance).then(advance).then(advance)
      .expect(replayInvariant)
      .then(advance).expect(not(noWorkerSleepsAfterClose))

  run closeWakesNobodyReplayTest =
    initCloseWakesNobodyReplay.then(handOff).then(advance).then(advance).then(advance).then(advance).then(advance)
      .then(advance).expect(replayInvariant)
      .then(advance).expect(not(noWorkerSleepsAfterClose))
}
