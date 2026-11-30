// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// One test actor, its ordinary FIFO and two independently collectable reads.
// An id names a fresh one-shot slot; ids are never recycled in a trace.
// Timer transitions project receive_timeout.qnt onto the state a read could
// disturb. See docs/design/issue-515-initialized-read-timeout.md.
module test_actor_ref {
  type Phase = Pending | RetryingCreate | Running | Suspended | Stopped
  type Kind = User | Timeout | Probe | Snapshot | Setting
  type Task = Empty | Scheduled | Fired
  type Status = Unused | Waiting | Ready | Returned | Expired | Rejected | Gone
  type Envelope = { kind: Kind, id: int, before: int, waitCreate: bool }
  type Timer = { setting: int, task: Task, epoch: int, version: int, index: int }
  type Answer = { id: int, kind: Kind, value: int, gen: int }
  type Slot = { status: Status, reply: Answer }
  type State = {
    phase: Phase, gen: int, value: int, ctd: bool, stopPending: bool,
    marked: bool, systemDown: bool, notified: bool, sent: int, done: int,
    fifo: List[Envelope], timer: Timer, slots: int -> Slot,
    issued: int, processed: int, probeState: int, probeGen: int, probeSetting: int,
    hooks: int,
  }
  // The oracle records what each request was entitled to at delivery, separately
  // from the slot its handler actually chose. A reader need not finish immediately.
  type Audit = { expected: int -> Answer, beforeStart: Set[int], orderOK: bool, seqOK: bool, timerOK: bool,
    hookOK: bool, noLeak: bool, directOK: bool, last: str }
  var s: State
  var audit: Audit

  pure val ids = Set(1, 2)
  pure val noAnswer = { id: 0, kind: Snapshot, value: -1, gen: -1 }
  pure val emptySlot = { status: Unused, reply: noAnswer }
  pure val emptyTimer = { setting: 0, task: Empty, epoch: 0, version: 0, index: 0 }
  pure def isRead(k: Kind): bool = k == Snapshot or k == Setting
  pure def internal(k: Kind): bool = isRead(k) or k == Probe
  pure def envelopeOf(k: Kind, id: int, before: int, pending: bool): Envelope =
    { kind: k, id: id, before: before, waitCreate: pending }

  action initWith(ctd: bool): bool = all {
    s' = { phase: Pending, gen: 0, value: 0, ctd: ctd, stopPending: false,
      marked: false, systemDown: false, notified: false, sent: 0, done: 0, fifo: List(), timer: emptyTimer,
      slots: ids.mapBy(_ => emptySlot), issued: 0, processed: 0,
      probeState: -1, probeGen: -1, probeSetting: -1, hooks: 0 },
    audit' = { expected: ids.mapBy(_ => noAnswer), beforeStart: Set(), orderOK: true, seqOK: true,
      timerOK: true, hookOK: true, noLeak: true, directOK: true, last: "init" },
  }
  action init = { nondet c = Set(true, false).oneOf()
    initWith(c) }

  action change(updated: State, name: str): bool = all {
    s' = updated, audit' = { ...audit, last: name },
  }
  // Epoch identifies a reservation; index identifies its FIFO tie-break entry.
  // Version counts changes abstractly, without modelling the exact increment count.
  pure def arm(t: Timer): Timer =
    if (t.setting == 0 and t.task == Empty) t
    else if (t.setting == 0) { ...t, task: Empty, index: 0, version: t.version + 1 }
    else { ...t, task: Scheduled, epoch: t.epoch + 1, version: t.version + 1, index: t.version + 1 }
  pure def afterCreate(t: Timer): Timer = arm({ ...t, setting: 10 })

  val creating = s.phase == Pending or s.phase == RetryingCreate
  action start = all { creating, not(s.stopPending),
    change({ ...s, phase: Running, timer: afterCreate(s.timer) }, "start") }
  action retryCreate = all { s.phase == Pending, not(s.stopPending),
    change({ ...s, phase: RetryingCreate }, "retryCreate") }
  action suspend = all { s.phase == Running, not(s.stopPending),
    change({ ...s, phase: Suspended }, "suspend") }
  action resume = all { s.phase == Suspended, not(s.stopPending),
    change({ ...s, phase: Running }, "resume") }

  action sendUser = all { s.phase != Stopped, s.fifo.length() < 4,
    change({ ...s, sent: s.sent + 1, fifo: s.fifo.append(envelopeOf(User, 0, 0, false)) }, "sendUser") }
  action sendProbe = all { s.phase != Stopped, s.fifo.length() < 4, s.issued < 4,
    change({ ...s, issued: s.issued + 1,
      fifo: s.fifo.append(envelopeOf(Probe, s.issued + 1, s.sent, false)) }, "sendProbe") }

  // ref/handle mismatch and enqueue refusal both end this request privately.
  // Full-queue refusal is injected, since the production queue is unbounded.
  action request(id: int, k: Kind, accept: bool): bool = all {
    isRead(k), s.slots.get(id).status == Unused,
    s.phase == Stopped or not(accept) or s.fifo.length() < 4,
    val status = if (s.phase == Stopped) Gone else if (accept) Waiting else Rejected
    val queue = if (status == Waiting) s.fifo.append(envelopeOf(k, id, s.sent, creating)) else s.fifo
    all {
      s' = { ...s, slots: s.slots.set(id, { ...emptySlot, status: status }), fifo: queue },
      audit' = { ...audit,
        beforeStart: if (creating and accept) audit.beforeStart.union(Set(id)) else audit.beforeStart,
        last: if (status == Gone) "readStopped" else if (status == Rejected) "reject"
          else if (creating) "requestBeforeStart" else "requestStarted" },
    },
  }
  // The setting can be changed in a system hook without reconciling the task.
  action uncheckedSetting(n: int): bool = all { s.phase == Running,
    change({ ...s, timer: { ...s.timer, setting: n, version: s.timer.version + 1 } }, "uncheckedSetting") }
  action fire = all { s.phase == Running, s.timer.task == Scheduled, s.fifo.length() < 4,
    change({ ...s, timer: { ...s.timer, task: Fired, index: 0 },
      fifo: s.fifo.append(envelopeOf(Timeout, 0, 0, false)) }, "fire") }

  type Fault = Correct | RearmRead | ReindexRead | RecheckInit | CrossReply | UseProbeCache
             | SettingCallsHook | LoseQueuedTimeout | DeliverSuspended
  pure def timeoutCount(q: List[Envelope]): int =
    q.foldl(0, (n, e) => if (e.kind == Timeout) n + 1 else n)
  pure def withoutAt(q: List[Envelope], at: int): List[Envelope] =
    range(0, q.length()).foldl(List(), (out, i) => if (i == at) out else out.append(q[i]))
  pure def captured(e: Envelope, x: State): Answer =
    { id: e.id, kind: e.kind, gen: x.gen, value: if (e.kind == Setting) x.timer.setting else x.value }
  pure def timerFor(e: Envelope, t: Timer, fault: Fault): Timer =
    if (not(isRead(e.kind)) or (e.waitCreate and fault != RecheckInit) or fault == RearmRead) arm(t)
    else if (fault == ReindexRead and t.task == Scheduled) { ...t, index: t.index + 1 }
    else t

  action deliverWith(at: int, fault: Fault, available: bool): bool = all {
    s.phase == Running or (fault == DeliverSuspended and s.phase == Suspended),
    not(s.stopPending), at >= 0, at < s.fifo.length(),
    val e = s.fifo[at]
    val read = isRead(e.kind)
    val probe = e.kind == Probe
    val current = captured(e, s)
    // -1 is an absent snapshot. Actor state is always nonnegative.
    val expected = if (e.kind == Snapshot and not(available)) { ...current, value: -1 } else current
    val actual = if (fault == UseProbeCache) { ...expected, value: s.probeState, gen: s.probeGen } else expected
    val dest = if (fault == CrossReply and read) 3 - e.id else e.id
    val canPublish = read and s.slots.get(dest).status == Waiting
    val slots = if (canPublish) s.slots.set(dest, { status: Ready, reply: actual }) else s.slots
    val entitled = if (read and s.slots.get(e.id).status == Waiting) audit.expected.set(e.id, expected) else audit.expected
    val timer = timerFor(e, s.timer, fault)
    val rest = withoutAt(s.fifo, at)
    val queue = if (fault == LoseQueuedTimeout) rest.foldl(List(), (out, m) => if (m.kind == Timeout) out else out.append(m)) else rest
    val calls = if (probe or e.kind == Snapshot or (fault == SettingCallsHook and e.kind == Setting)) 1 else 0
    val processed = if (probe) e.id else s.processed
    val preserves = timer == s.timer and timeoutCount(queue) == timeoutCount(s.fifo)
    val influences = if (s.timer.setting == 0) timer.task == Empty and timer.index == 0
      else timer.task == Scheduled and timer.epoch > s.timer.epoch
    all {
      s' = { ...s, fifo: queue, slots: slots, timer: timer, hooks: s.hooks + calls,
        done: s.done + (if (e.kind == User) 1 else 0),
        value: s.value + (if (e.kind == User) 1 else 0), processed: processed,
        probeState: if (probe and not(available)) -1 else if (probe) s.value else s.probeState, probeGen: if (probe) s.gen else s.probeGen,
        probeSetting: if (probe) s.timer.setting else s.probeSetting },
      audit' = { ...audit, expected: entitled,
        seqOK: audit.seqOK and processed >= s.processed,
        orderOK: audit.orderOK and (internal(e.kind) implies (s.phase == Running and s.done >= e.before and at == 0)),
        timerOK: audit.timerOK and (if (read and not(audit.beforeStart.contains(e.id))) preserves else influences),
        hookOK: audit.hookOK and (e.kind == Setting implies calls == 0),
        last: if (read and s.slots.get(e.id).status == Expired) "late"
          else if (e.kind == Snapshot and not(available)) "missingSnapshot"
          else if (e.kind == Snapshot) (if (e.waitCreate) "initSnapshot" else "startedSnapshot")
          else if (e.kind == Setting) (if (e.waitCreate) "initSetting" else "startedSetting")
          else if (probe) "deliverProbe"
          else if (e.kind == User) "deliverUser" else "deliverTimeout" },
    },
  }
  action deliverAt(at: int, fault: Fault): bool = deliverWith(at, fault, true)
  action noSnapshot = all { s.fifo.length() > 0, Set(Snapshot, Probe).contains(s.fifo[0].kind),
    deliverWith(0, Correct, false) }
  action deliverHead = deliverAt(0, Correct)
  val actorGone = s.marked or s.systemDown
  action finishRead(id: int): bool = all {
    val slot = s.slots.get(id)
    all {
      slot.status == Ready or (slot.status == Waiting and actorGone),
      val finished = if (actorGone) { ...emptySlot, status: Gone } else { ...slot, status: Returned }
      change({ ...s, slots: s.slots.set(id, finished) }, "finishRead"),
    },
  }
  // When the wait budget runs out, the same terminal check as result
  // collection takes precedence. Only this request consumes its outcome.
  action expire(id: int): bool = all {
    s.slots.get(id).status == Waiting,
    if (actorGone) finishRead(id)
    else change({ ...s, slots: s.slots.set(id, { ...emptySlot, status: Expired }) }, "expire"),
  }

  pure def closed(x: State, mark: bool): State =
    { ...x, phase: Stopped, fifo: List(), stopPending: false, marked: mark, timer: emptyTimer }
  action stopWith(mark: bool, publish: bool, name: str): bool = all {
    s' = closed(s, mark),
    audit' = { ...audit, noLeak: audit.noLeak and not(publish and s.fifo.indices().exists(i => internal(s.fifo[i].kind))),
      last: name },
  }
  action requestStop = all { s.phase != Stopped, not(s.stopPending),
    change({ ...s, stopPending: true }, "requestStop") }
  action processStop = all { s.stopPending, stopWith(true, false, "processStop") }
  // Bulk termination closes the mailbox and removes the registry entry
  // even if a pending cell never reached its per-handle stop hook.
  action terminateSystem = all { s.phase != Stopped,
    change({ ...closed(s, false), systemDown: true }, "terminateSystem") }
  action startFails = all { creating, stopWith(true, false, "startFails") }
  action restartFails = all { s.phase == Suspended, stopWith(true, false, "restartFails") }
  action restartWith(number: int): bool = all {
    s.phase == Suspended, not(s.stopPending),
    s' = { ...s, phase: Running, value: 0, gen: s.gen + 1, timer: afterCreate(s.timer), processed: number },
    audit' = { ...audit, seqOK: audit.seqOK and number >= s.processed, last: "restart" },
  }
  action restart = restartWith(s.processed)
  action notifyWatchers = all { s.marked, not(s.notified), change({ ...s, notified: true }, "notify") }

  action directWith(selfStop: bool, settle: bool): bool = all {
    s.phase == Running, not(s.stopPending),
    ids.forall(i => not(Set(Waiting, Ready).contains(s.slots.get(i).status))),
    val updated = { ...s, value: s.value + 1, stopPending: selfStop }
    val closeNow = selfStop and s.ctd and settle
    all {
      s' = if (closeNow) closed(updated, true) else updated,
      audit' = { ...audit, directOK: audit.directOK and ((selfStop and s.ctd) implies closeNow), last: "direct" },
    },
  }
  action step = any {
    start, retryCreate, startFails, sendUser, sendProbe, deliverHead, noSnapshot,
    suspend, resume, restart, restartFails, requestStop, processStop, notifyWatchers, terminateSystem, fire,
    nondet id = ids.oneOf()
    nondet k = Set(Snapshot, Setting).oneOf()
    nondet accept = Set(true, false).oneOf()
    request(id, k, accept),
    nondet id = ids.oneOf()
    expire(id),
    nondet id = ids.oneOf()
    finishRead(id),
    nondet n = Set(0, 10).oneOf()
    uncheckedSetting(n),
    nondet selfStop = Set(true, false).oneOf()
    directWith(selfStop, true),
    change(s, "idle"),
  }

  val sequenceMonotonic = audit.seqOK and s.processed <= s.issued
  val probesKeepOrder = audit.orderOK
  val readsSeeCurrent = ids.forall(i => {
    val slot = s.slots.get(i)
    Set(Ready, Returned).contains(slot.status) implies (slot.reply.id == i and slot.reply == audit.expected.get(i))
  })
  val readNeverStuck = ids.forall(id =>
    s.slots.get(id).status == Waiting implies (actorGone or s.fifo.indices().exists(i =>
      isRead(s.fifo[i].kind) and s.fifo[i].id == id)))
  val noProbeLeak = audit.noLeak
  val handleBeforeWatchers = s.notified implies s.marked
  val directStopSettles = audit.directOK
  val readTimeoutContract = audit.timerOK
  val settingSkipsHook = audit.hookOK
  // An earlier Expired result remains valid when the actor later stops.
  val expiryRequiresLiveActor = audit.last == "expire" implies not(actorGone)
  val invariant = sequenceMonotonic and probesKeepOrder and readsSeeCurrent and readNeverStuck
    and noProbeLeak and handleBeforeWatchers and directStopSettles and readTimeoutContract and settingSkipsHook
    and expiryRequiresLiveActor
  // Executable witnesses. Values after finish are the caller's owned copies.
  run readSeesProcessedMessagesTest =
    init.then(start).then(sendUser).then(sendUser).then(request(1, Snapshot, true)).then(sendUser)
      .then(deliverHead).then(deliverHead).then(deliverHead).then(finishRead(1))
      .expect(s.slots.get(1).reply.value == 2 and s.fifo.length() == 1 and s.processed == 0 and s.timer.epoch == 3 and invariant)

  run bothStartedReadsKeepDeadlineTest =
    init.then(start).then(request(1, Setting, true)).then(request(2, Snapshot, true))
      .then(deliverHead).then(deliverHead).then(finishRead(2)).then(finishRead(1))
      .expect(s.timer.epoch == 1 and s.slots.get(1).reply.value == 10 and s.hooks == 1 and invariant)

  run readsWaitForStartTest =
    init.then(request(1, Setting, true)).then(retryCreate).then(request(2, Snapshot, true))
      .then(start).then(deliverHead).expect(s.hooks == 0 and s.timer.epoch == 2)
      .then(deliverHead).then(finishRead(2)).then(finishRead(1))
      .expect(s.timer.epoch == 3 and s.issued == 0 and s.processed == 0 and s.hooks == 1 and invariant)

  // The public numbered probe still takes both values. A later typed read
  // must leave that earlier pair and its number intact, even after a tell.
  run probeWaitsForStartTest =
    init.then(sendProbe).then(start).then(deliverHead)
      .expect(s.processed == 1 and s.probeState == 0 and s.probeSetting == 10 and s.timer.epoch == 2)
      .then(sendUser).then(deliverHead).then(uncheckedSetting(0))
      .then(request(1, Snapshot, true)).then(request(2, Setting, true)).then(deliverHead).then(deliverHead)
      .expect(s.slots.get(1).reply.value == 1 and s.slots.get(2).reply.value == 0
        and s.issued == 1 and s.processed == 1 and s.probeState == 0 and s.probeSetting == 10 and invariant)

  run restartReadSeesNewInstanceTest =
    init.then(start).then(sendUser).then(deliverHead).then(sendProbe).then(deliverHead)
      .then(request(1, Snapshot, true)).then(deliverHead).then(suspend)
      .then(request(2, Snapshot, true)).then(restart).then(deliverHead)
      .then(sendProbe).then(deliverHead).then(finishRead(2)).then(finishRead(1))
      .expect(s.slots.get(1).reply.value == 1 and s.slots.get(1).reply.gen == 0
        and s.slots.get(2).reply.value == 0 and s.slots.get(2).reply.gen == 1
        and s.processed == 2 and s.probeGen == 1 and s.probeState == 0 and s.probeSetting == 10 and invariant)

  run resumeReadTest =
    init.then(start).then(suspend).then(request(1, Setting, true)).then(resume).then(deliverHead)
      .expect(s.gen == 0 and s.slots.get(1).reply.value == 10 and s.timer.epoch == 1 and invariant)

  run lateResponseTest =
    init.then(request(1, Snapshot, true)).then(start).then(request(2, Snapshot, true)).then(expire(1))
      .then(deliverHead).expect(s.slots.get(1).status == Expired and s.slots.get(2).status == Waiting)
      .then(deliverHead).then(finishRead(2)).expect(s.slots.get(2).reply.id == 2 and s.timer.epoch == 2 and invariant)

  run missingSnapshotIsLocalTest =
    init.then(start).then(request(1, Snapshot, true)).then(request(2, Setting, true))
      .then(noSnapshot).then(deliverHead).then(finishRead(1)).then(finishRead(2))
      .expect(s.slots.get(1).reply.value == -1 and s.slots.get(2).reply.value == 10
        and s.hooks == 1 and s.phase == Running and invariant)

  run terminateBeforeCreateTest =
    init.then(request(1, Snapshot, true)).then(terminateSystem).then(finishRead(1))
      .expect(not(s.marked) and s.systemDown and s.slots.get(1).status == Gone and invariant)

  run refusalAndStoppedReadTest =
    init.then(start).then(request(1, Setting, false)).then(requestStop).then(processStop)
      .then(request(2, Snapshot, true))
      .expect(s.slots.get(1).status == Rejected and s.slots.get(2).status == Gone and s.fifo == List() and invariant)

  run stopWithProbeInFlightTest =
    init.then(start).then(request(1, Snapshot, true)).then(deliverHead).then(sendProbe)
      .then(request(2, Setting, true)).then(requestStop).then(processStop)
      .then(finishRead(2)).then(finishRead(1)).then(notifyWatchers)
      .expect(ids.forall(i => s.slots.get(i).status == Gone) and s.notified and s.processed == 0 and invariant)

  run startFailureStopsTest =
    init.then(request(1, Setting, true)).then(startFails).then(finishRead(1))
      .expect(s.slots.get(1).status == Gone and s.hooks == 0 and invariant)

  run restartFailureStopsTest =
    init.then(start).then(suspend).then(request(1, Snapshot, true)).then(restartFails).then(finishRead(1))
      .expect(s.slots.get(1).status == Gone and s.gen == 0 and invariant)

  // Seed 0x1e37: the read was issued before Create; the normal stop
  // finished before the caller checked its budget.
  run stopBeforeExpiryTest =
    init.then(request(1, Snapshot, true)).then(retryCreate).then(requestStop)
      .then(sendUser).then(processStop).then(expire(1))
      .expect(s.marked and s.slots.get(1).status == Gone and s.slots.get(2).status == Unused and invariant)

  // Seed 0x6994: the second read observes a closed system immediately.
  // The already waiting reader collects its own stop error without a handle mark.
  run systemTerminationBeforeExpiryTest =
    init.then(start).then(requestStop).then(request(1, Setting, true)).then(terminateSystem)
      .then(request(2, Snapshot, true))
      .expect(s.slots.get(1).status == Waiting and s.slots.get(2).status == Gone)
      .then(expire(1)).expect(s.systemDown and not(s.marked) and ids.forall(i => s.slots.get(i).status == Gone) and invariant)

  run createFailureBeforeExpiryTest =
    init.then(request(1, Setting, true)).then(request(2, Snapshot, true)).then(expire(2))
      .then(startFails).then(expire(1))
      .expect(s.slots.get(1).status == Gone and s.slots.get(2).status == Expired and invariant)

  run restartFailureBeforeExpiryTest =
    init.then(start).then(suspend).then(request(1, Setting, true)).then(request(2, Snapshot, true))
      .then(restartFails).then(expire(2))
      .expect(s.slots.get(2).status == Gone and s.slots.get(1).status == Waiting)
      .then(finishRead(1)).expect(ids.forall(i => s.slots.get(i).status == Gone) and invariant)

  // Finite/Empty and Undefined/Scheduled can occur between a system hook
  // and the next influencing delivery. A read must not reconcile either.
  run uncheckedTimerTest =
    init.then(start).then(uncheckedSetting(0)).then(request(1, Setting, true)).then(deliverHead)
      .expect(s.slots.get(1).reply.value == 0 and s.timer.task == Scheduled and s.timer.epoch == 1)
      .then(sendUser).then(deliverHead).then(uncheckedSetting(10)).then(request(2, Snapshot, true)).then(deliverHead)
      .expect(s.timer.task == Empty and s.timer.epoch == 1 and invariant)

  run queuedTimeoutSurvivesReadTest =
    init.then(start).then(request(1, Setting, true)).then(fire).then(deliverHead)
      .expect(s.timer.task == Fired and timeoutCount(s.fifo) == 1 and s.timer.epoch == 1 and invariant)
      .then(deliverHead).expect(s.timer.task == Scheduled and s.timer.epoch == 2 and invariant)

  run directReceiveStopsOnCallingThreadTest =
    init.then(start).then(directWith(true, true))
      .expect((if (s.ctd) s.marked and s.phase == Stopped else s.stopPending and not(s.marked)) and invariant)

  // Inject one error on the same transitions used in step. Each trace must
  // falsify the indicated conjunct; these faulty transitions are excluded from step.
  run bugRearmStartedTest =
    init.then(start).then(request(1, Setting, true)).then(deliverAt(0, RearmRead)).expect(not(readTimeoutContract))
  run bugReindexOnlyTest =
    init.then(start).then(request(1, Snapshot, true)).then(deliverAt(0, ReindexRead))
      .expect(s.timer.epoch == 1 and not(readTimeoutContract))
  run bugRecheckAfterCreateTest =
    init.then(request(1, Setting, true)).then(start).then(deliverAt(0, RecheckInit)).expect(not(readTimeoutContract))
  run bugSettingHookBeforeStartTest =
    init.then(request(1, Setting, true)).then(start).then(deliverAt(0, SettingCallsHook)).expect(not(settingSkipsHook))
  run bugLateReplyWakesOtherTest =
    init.then(start).then(request(1, Snapshot, true)).then(expire(1)).then(request(2, Snapshot, true))
      .then(deliverAt(0, CrossReply)).expect(not(readsSeeCurrent))
  run bugReadWithoutProbeTest =
    init.then(start).then(sendProbe).then(deliverHead).then(sendUser).then(deliverHead)
      .then(request(1, Snapshot, true)).then(deliverAt(0, UseProbeCache)).expect(not(readsSeeCurrent))
  run bugDropQueuedTimeoutTest =
    init.then(start).then(request(1, Snapshot, true)).then(fire).then(deliverAt(0, LoseQueuedTimeout))
      .expect(not(readTimeoutContract))
  run bugReadDuringSuspendTest =
    init.then(start).then(suspend).then(request(1, Setting, true)).then(deliverAt(0, DeliverSuspended))
      .expect(not(probesKeepOrder))
  run bugProbeToDeadLettersTest =
    init.then(start).then(sendProbe).then(requestStop).then(stopWith(true, true, "bug")).expect(not(noProbeLeak))
  run bugStopWithoutMarkTest =
    init.then(start).then(request(1, Snapshot, true)).then(requestStop).then(stopWith(false, false, "bug"))
      .expect(not(readNeverStuck))
  run bugSequenceRewindTest =
    init.then(start).then(sendProbe).then(deliverHead).then(suspend).then(restartWith(0)).expect(not(sequenceMonotonic))
  run bugProbeOvertakesTest =
    init.then(start).then(sendUser).then(sendProbe).then(deliverAt(1, Correct)).expect(not(probesKeepOrder))
  run bugReadOvertakesTest =
    init.then(start).then(sendUser).then(request(1, Snapshot, true)).then(deliverAt(1, Correct)).expect(not(probesKeepOrder))
  run bugNotifyBeforeHandleTest =
    init.then(start).then(requestStop).then(change({ ...s, notified: true }, "bug")).expect(not(handleBeforeWatchers))
  run bugDirectSkipsSystemRunTest =
    initWith(true).then(start).then(directWith(true, false)).expect(not(directStopSettles))
}
