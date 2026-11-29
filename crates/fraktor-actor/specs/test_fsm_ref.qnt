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

// The state a `TestFsmRef` reads and sets on a running `Fsm`
// (crates/fraktor-actor/src/kernel/actor/fsm.rs): the snapshot of the
// state name and data, `set_state` from outside the machine, the table
// of named timers, and the state timer with its generation.
//
// The model of issue #181 (design docs/design/issue-181-testfsmref.md,
// sections 3 to 6). It does not repeat `fsm_transition.qnt`, which
// models the transition notices to listeners.
//
// Firing is split into two actions on purpose: `timerDue` and
// `stateTimerDue` issue a mark, and `receiveNamedMark` and
// `receiveStateMark` receive it later. Between the two, `sendEvent`,
// `setState`, `startTimer`, `cancelTimer`, and `restart` may run, so a
// mark can arrive after its timer was cancelled, replaced, or outlived
// by a received message. The receiver judges a mark by its generation
// only, as the machine does; the entry IDs `eid` and `sid` are the
// model's own monotonic identifiers, which the invariants use to tell
// a stale mark from a current one even when generations collide.
//
// Real time is not modelled: a timer is due whenever the step says so.
// Names are elements of a set, not strings with contents.
//
// Issue #390 (design docs/design/issue-181-testfsmref.md, section 10):
// `set_state` runs the move on the caller's thread and decides there
// whether a timeout over the limit panics, so the decision and the move
// are one step. The machine may start in state 9, which has no state
// function, so a call that leaves out the name can find no move to make.
// `bugQueueSetState` and `bugProcessSetState` are the shape before the
// fix: the caller decides from the snapshot at once and the move waits in
// the mailbox.
module test_fsm_ref {
  type Row = { gen: int, repeat: bool, eid: int }
  type NamedMark = { name: str, gen: int, eid: int }
  type StateMark = { gen: int, sid: int }
  // A `set_state` waiting in the mailbox, with the caller's decision on
  // the panic (only the shape before #390 queues one).
  type Pending = {
    useName: bool, name: int, useData: bool, nextData: int,
    withTimeout: bool, over: bool, decided: bool,
  }

  // setState defaults: 1 has none, 2 has a finite delay, 3 exceeds the limit; 9 has no function.
  pure val States = Set(1, 2, 3)
  pure val Targets = Set(1, 2, 3, 9)
  pure val Datas = Set(0, 1)
  pure val Names = Set("a", "b")
  pure val InitState = 1
  // The states a machine may start in: one with a state function and
  // one without.
  // From 9, sendEvent models fraktor reaching when_unhandled (#448).
  // Pekko FSM.scala:864 fails the state-function lookup before that handler.
  pure val StartStates = Set(1, 9)
  pure val InitData = 0
  pure val NoName = "-"

  // The machine.
  var state: int
  var data: int
  var timers: str -> Row
  var generation: int
  var stopReasonRecorded: bool
  var stActive: bool
  var stSid: int
  var scheduled: Set[StateMark]
  // The handle, which outlives a restart.
  var snapState: int
  var snapData: int
  var timerGen: int
  // Marks issued and not yet received.
  var namedMarks: Set[NamedMark]
  var stateMarks: Set[StateMark]
  // Model-only bookkeeping.
  var nextEid: int
  var nextSid: int
  var deadEids: Set[int]
  var firstLiveSid: int
  var staleNamedAccepted: bool
  var staleStateAccepted: bool
  var acceptedSingle: str
  // The state the machine was started in; a restart returns to it.
  var startState: int
  // #390: the `set_state` calls sent and not yet moved (only the bug
  // actions fill it), whether a caller's panic ever disagreed with the
  // move, and what the last `set_state` did ("-" after any other action).
  var pending: List[Pending]
  var panicMismatch: bool
  // The most recent action, observed only by coverage witnesses.
  var lastAction: str
  var sidBeforeCall: int
  var lastCall: str

  // Pekko's rule: a timeout over the limit throws after a move into a
  // state with a state function (`makeTransition`, then `scheduleOnce`).
  pure def callerPanics(withTimeout: bool, over: bool, target: int): bool =
    States.contains(target) and (if (withTimeout) over else target == 3)

  pure def moveTo(curState: int, curData: int, target: int, nextData: int): (int, int) =
    if (States.contains(target)) (target, nextData) else (curState, curData)

  pure def without(table: str -> Row, name: str): str -> Row =
    table.keys().exclude(Set(name)).mapBy(k => table.get(k))

  action initAt(start: int): bool = all {
    stopReasonRecorded' = false,
    state' = start,
    data' = InitData,
    timers' = Map(),
    generation' = 0,
    stActive' = false,
    stSid' = -1,
    scheduled' = Set(),
    snapState' = start,
    snapData' = InitData,
    timerGen' = 0,
    namedMarks' = Set(),
    stateMarks' = Set(),
    nextEid' = 0,
    nextSid' = 0,
    deadEids' = Set(),
    firstLiveSid' = 0,
    staleNamedAccepted' = false,
    staleStateAccepted' = false,
    lastAction' = "init",
    acceptedSingle' = NoName,
    startState' = start,
    pending' = List(),
    panicMismatch' = false,
    sidBeforeCall' = 0,
    lastCall' = "-",
  }

  action init = {
    nondet start = StartStates.oneOf()
    initAt(start)
  }

  // The state function's answer to an ordinary message, after the receive
  // cancelled the state timer and raised the generation (I5). `target`
  // and `nextData` cover goto, stay, and `using`; a target with no state
  // function changes nothing. The snapshot is written whenever the
  // machine sets `current` (I1).
  action receiveOrdinary(nextGeneration: int, target: int, nextData: int): bool = {
    val moved = moveTo(state, data, target, nextData)
    all {
      state' = moved._1,
      data' = moved._2,
      snapState' = moved._1,
      snapData' = moved._2,
      generation' = nextGeneration,
      stActive' = false,
      firstLiveSid' = nextSid,
      stSid' = stSid,
      scheduled' = scheduled.filter(m => m.sid != stSid),
    }
  }

  action keepTimers = all {
    timers' = timers,
    timerGen' = timerGen,
    nextEid' = nextEid,
    deadEids' = deadEids,
  }

  def firstTermination(target: int): bool = not(States.contains(target)) and not(stopReasonRecorded)

  action finishNamedTimers(target: int, remaining: str -> Row, removed: Set[int]): bool = all {
    stopReasonRecorded' = not(States.contains(target)),
    timers' = if (firstTermination(target)) Map() else remaining,
    deadEids' = deadEids.union(removed).union(
      if (firstTermination(target)) remaining.keys().map(k => remaining.get(k).eid) else Set()),
    timerGen' = timerGen,
    nextEid' = nextEid,
  }

  action keepMarks = all {
    namedMarks' = namedMarks,
    stateMarks' = stateMarks,
  }

  action keepCaller = all {
    startState' = startState,
    pending' = pending,
    panicMismatch' = panicMismatch,
    sidBeforeCall' = nextSid,
    lastCall' = "-",
  }

  action keepGhosts = all {
    nextSid' = nextSid,
    staleNamedAccepted' = staleNamedAccepted,
    staleStateAccepted' = staleStateAccepted,
    keepCaller,
  }

  action sendEvent(target: int, nextData: int): bool = all {
    receiveOrdinary(generation + 1, target, nextData),
    finishNamedTimers(target, timers, Set()),
    keepMarks,
    keepGhosts,
    lastAction' = "sendEvent",
    acceptedSingle' = NoName,
  }

  // Direct transition: keep the generation and all older outstanding deadlines.
  action applySetState(
    useName: bool, name: int, useData: bool, nextData: int,
    withTimeout: bool, over: bool, decided: bool,
  ): bool = {
    val target = if (useName) name else state
    val wanted = if (useData) nextData else data
    val moved = moveTo(state, data, target, wanted)
    val arms = States.contains(target) and (if (withTimeout) not(over) else target == 2)
    all {
      state' = moved._1,
      data' = moved._2,
      snapState' = moved._1,
      snapData' = moved._2,
      generation' = generation,
      stActive' = (arms or stActive),
      stSid' = if (arms) nextSid else stSid,
      scheduled' = if (arms) scheduled.union(Set({gen: generation, sid: nextSid}))
        else if (firstTermination(target)) scheduled.filter(m => m.sid != stSid) else scheduled,
      firstLiveSid' = firstLiveSid,
      nextSid' = if (arms) nextSid + 1 else nextSid,
      finishNamedTimers(target, timers, Set()),
      keepMarks,
      staleNamedAccepted' = staleNamedAccepted,
      staleStateAccepted' = staleStateAccepted,
      lastAction' = "setState",
      acceptedSingle' = NoName,
      startState' = startState,
      panicMismatch' = (panicMismatch or decided != callerPanics(withTimeout, over, target)),
      sidBeforeCall' = nextSid,
      lastCall' = if (not(States.contains(target))) "stayed" else if (decided) "moved-panicked" else "moved",
    }
  }

  // `set_state` after #390: the caller runs the move and decides the
  // panic in the same call, from the snapshot, which the move it has
  // just run leaves equal to the machine's state (I1). With no explicit
  // target the name stays fixed, so I11 cannot distinguish reading the
  // snapshot before this atomic move from reading it afterwards.
  action setStateWith(
    useName: bool, name: int, useData: bool, nextData: int, withTimeout: bool, over: bool,
  ): bool = all {
    applySetState(
      useName, name, useData, nextData, withTimeout, over,
      callerPanics(withTimeout, over, if (useName) name else snapState),
    ),
    pending' = pending,
  }

  action setState(useName: bool, name: int, useData: bool, nextData: int, withTimeout: bool): bool =
    setStateWith(useName, name, useData, nextData, withTimeout, false)

  action keepMachine = all {
    stopReasonRecorded' = stopReasonRecorded,
    state' = state,
    data' = data,
    snapState' = snapState,
    snapData' = snapData,
    generation' = generation,
    stActive' = stActive,
    stSid' = stSid,
    scheduled' = scheduled,
    firstLiveSid' = firstLiveSid,
  }

  // Starting a timer replaces the one of the same name; its generation
  // comes from the one counter of the machine (section 3.2). It touches
  // neither the state timer nor the machine's generation.
  action startTimerWith(name: str, repeat: bool, gen: int): bool = all {
    timers' = timers.put(name, { gen: gen, repeat: repeat, eid: nextEid }),
    timerGen' = timerGen + 1,
    nextEid' = nextEid + 1,
    deadEids' = if (timers.keys().contains(name)) deadEids.union(Set(timers.get(name).eid)) else deadEids,
    keepMachine,
    keepMarks,
    keepGhosts,
    lastAction' = "startTimer",
    acceptedSingle' = NoName,
  }

  action startTimer(name: str, repeat: bool): bool = startTimerWith(name, repeat, timerGen + 1)

  action cancelTimer(name: str): bool = all {
    timers' = without(timers, name),
    deadEids' = if (timers.keys().contains(name)) deadEids.union(Set(timers.get(name).eid)) else deadEids,
    timerGen' = timerGen,
    nextEid' = nextEid,
    keepMachine,
    keepMarks,
    keepGhosts,
    lastAction' = "cancelTimer",
    acceptedSingle' = NoName,
  }

  action timerDue(name: str): bool = all {
    timers.keys().contains(name),
    namedMarks' = namedMarks.union(Set({ name: name, gen: timers.get(name).gen, eid: timers.get(name).eid })),
    stateMarks' = stateMarks,
    keepMachine,
    keepTimers,
    keepGhosts,
    lastAction' = "timerDue",
    acceptedSingle' = NoName,
  }

  action issueStateMark(mark: StateMark): bool = all {
    scheduled.contains(mark),
    stateMarks' = stateMarks.union(Set(mark)),
    namedMarks' = namedMarks,
    scheduled' = scheduled.exclude(Set(mark)),
    stopReasonRecorded' = stopReasonRecorded,
    state' = state,
    data' = data,
    snapState' = snapState,
    snapData' = snapData,
    generation' = generation,
    stActive' = stActive,
    stSid' = stSid,
    firstLiveSid' = firstLiveSid,
    keepTimers,
    keepGhosts,
    lastAction' = "stateTimerDue",
    acceptedSingle' = NoName,
  }

  action stateTimerDue = {
    nondet mark = scheduled.oneOf()
    issueStateMark(mark)
  }

  // Accepting a named mark is an ordinary receive: it cancels the state
  // timer and raises the generation (I5), removes a single timer from the
  // table (I9), and hands the timer's message to the state function.
  action acceptNamed(m: NamedMark, target: int, nextData: int): bool = {
    val single = timers.keys().contains(m.name) and not(timers.get(m.name).repeat)
    all {
      receiveOrdinary(generation + 1, target, nextData),
      finishNamedTimers(target, if (single) without(timers, m.name) else timers,
        if (single) Set(m.eid) else Set()),
      namedMarks' = namedMarks.exclude(Set(m)),
      stateMarks' = stateMarks,
      nextSid' = nextSid,
      staleNamedAccepted' = (
        staleNamedAccepted
          or deadEids.contains(m.eid)
          or not(timers.keys().contains(m.name) and timers.get(m.name).eid == m.eid)
      ),
      staleStateAccepted' = staleStateAccepted,
      lastAction' = "acceptNamed",
      acceptedSingle' = if (single) m.name else NoName,
      keepCaller,
    }
  }

  action dropNamed(m: NamedMark): bool = all {
    namedMarks' = namedMarks.exclude(Set(m)),
    stateMarks' = stateMarks,
    keepMachine,
    keepTimers,
    keepGhosts,
    lastAction' = "dropNamed",
    acceptedSingle' = NoName,
  }

  // The receiver judges a named mark by its generation: the table must
  // hold the name with the mark's generation (I8).
  action receiveNamedMark(m: NamedMark, target: int, nextData: int): bool = all {
    namedMarks.contains(m),
    if (timers.keys().contains(m.name) and timers.get(m.name).gen == m.gen) acceptNamed(m, target, nextData)
    else dropNamed(m),
  }

  // Accepting the state mark checks the generation only. It neither
  // raises the generation nor empties the state timer's slot, so the
  // timer still reads as active until the next ordinary message (I5).
  action acceptState(m: StateMark, target: int, nextData: int): bool = {
    val moved = moveTo(state, data, target, nextData)
    all {
      state' = moved._1,
      data' = moved._2,
      snapState' = moved._1,
      snapData' = moved._2,
      generation' = generation,
      stActive' = stActive,
      stSid' = stSid,
      scheduled' = if (firstTermination(target)) scheduled.filter(m => m.sid != stSid) else scheduled,
      firstLiveSid' = firstLiveSid,
      finishNamedTimers(target, timers, Set()),
      namedMarks' = namedMarks,
      stateMarks' = stateMarks.exclude(Set(m)),
      nextSid' = nextSid,
      staleNamedAccepted' = staleNamedAccepted,
      staleStateAccepted' = (staleStateAccepted or m.sid < firstLiveSid),
      lastAction' = "acceptState",
      acceptedSingle' = NoName,
      keepCaller,
    }
  }

  action dropState(m: StateMark): bool = all {
    stateMarks' = stateMarks.exclude(Set(m)),
    namedMarks' = namedMarks,
    keepMachine,
    keepTimers,
    keepGhosts,
    lastAction' = "dropState",
    acceptedSingle' = NoName,
  }

  action receiveStateMark(m: StateMark, target: int, nextData: int): bool = all {
    stateMarks.contains(m),
    if (m.gen == generation) acceptState(m, target, nextData) else dropState(m),
  }

  // A failure in the state function: the failing message was received
  // first (the state timer cancelled, the generation raised), then the
  // new instance starts with the state it was started in and an empty
  // table. The counters on the handle are not reset (I10, section 3.2).
  action restart = all {
    stopReasonRecorded' = false,
    state' = startState,
    data' = InitData,
    snapState' = startState,
    snapData' = InitData,
    generation' = generation + 1,
    stActive' = false,
    stSid' = stSid,
    scheduled' = Set(),
    firstLiveSid' = nextSid,
    timers' = Map(),
    timerGen' = timerGen,
    nextEid' = nextEid,
    deadEids' = deadEids.union(timers.keys().map(k => timers.get(k).eid)),
    keepMarks,
    keepGhosts,
    lastAction' = "restart",
    acceptedSingle' = NoName,
  }

  // ---- The defects the negative controls run. ----

  // Accepts a state mark without the generation check.
  action bugStaleStateTimer(m: StateMark, target: int, nextData: int): bool = all {
    stateMarks.contains(m),
    acceptState(m, target, nextData),
  }

  // Cancels a timer without removing it from the table.
  action bugCancelKeepsTimer(name: str): bool = all {
    timers' = timers,
    deadEids' = if (timers.keys().contains(name)) deadEids.union(Set(timers.get(name).eid)) else deadEids,
    timerGen' = timerGen,
    nextEid' = nextEid,
    keepMachine,
    keepMarks,
    keepGhosts,
    lastAction' = "bugCancelKeepsTimer",
    acceptedSingle' = NoName,
  }

  // Judges on the sending side only: every mark that arrives is accepted.
  action bugSenderSideCheck(m: NamedMark, target: int, nextData: int): bool = all {
    namedMarks.contains(m),
    acceptNamed(m, target, nextData),
  }

  // Raises the generation only when the state name changes.
  action bugGenerationOnTransitionOnly(target: int, nextData: int): bool = {
    val moved = moveTo(state, data, target, nextData)
    all {
      receiveOrdinary(if (moved._1 != state) generation + 1 else generation, target, nextData),
      finishNamedTimers(target, timers, Set()),
      keepMarks,
      keepGhosts,
      lastAction' = "bugGenerationOnTransitionOnly",
      acceptedSingle' = NoName,
    }
  }

  // Numbers each table row afresh, so a re-started name gets the
  // generation its cancelled predecessor had.
  action bugPerEntryGeneration(name: str, repeat: bool): bool = startTimerWith(name, repeat, 1)

  // #390 before the fix: `set_state` sends the control message and
  // decides the panic from the snapshot at once; the move waits.
  action bugQueueSetState(
    useName: bool, name: int, useData: bool, nextData: int, withTimeout: bool, over: bool,
  ): bool = all {
    pending' = pending.append({
      useName: useName, name: name, useData: useData, nextData: nextData,
      withTimeout: withTimeout, over: over,
      decided: callerPanics(withTimeout, over, if (useName) name else snapState),
    }),
    keepMachine,
    keepTimers,
    keepMarks,
    nextSid' = nextSid,
    staleNamedAccepted' = staleNamedAccepted,
    staleStateAccepted' = staleStateAccepted,
    lastAction' = "bugQueueSetState",
    acceptedSingle' = NoName,
    startState' = startState,
    panicMismatch' = panicMismatch,
    sidBeforeCall' = nextSid,
    lastCall' = "-",
  }

  // The machine takes the oldest queued `set_state` (the settle).
  action bugProcessSetState = all {
    pending.length() > 0,
    val p = pending.head()
    all {
      applySetState(p.useName, p.name, p.useData, p.nextData, p.withTimeout, p.over, p.decided),
      pending' = pending.tail(),
    },
  }

  // The step with the shape before #390 added, for the negative control
  // in the simulator (design section 10.5).
  action bugStep = any {
    step,
    bugProcessSetState,
    nondet useName = Set(true, false).oneOf()
    nondet name = Targets.oneOf()
    nondet useData = Set(true, false).oneOf()
    nondet nextData = Datas.oneOf()
    nondet withTimeout = Set(true, false).oneOf()
    nondet over = Set(true, false).oneOf()
    bugQueueSetState(useName, name, useData, nextData, withTimeout, over),
  }

  action step = {
    nondet target = Targets.oneOf()
    nondet nextData = Datas.oneOf()
    nondet name = Names.oneOf()
    nondet repeat = Set(true, false).oneOf()
    nondet useName = Set(true, false).oneOf()
    nondet useData = Set(true, false).oneOf()
    nondet withTimeout = Set(true, false).oneOf()
    nondet over = Set(true, false).oneOf()
    any {
      sendEvent(target, nextData),
      setStateWith(useName, target, useData, nextData, withTimeout, over),
      startTimer(name, repeat),
      cancelTimer(name),
      timerDue(name),
      stateTimerDue,
      restart,
      all {
        namedMarks != Set(),
        nondet m = namedMarks.oneOf()
        receiveNamedMark(m, target, nextData),
      },
      all {
        stateMarks != Set(),
        nondet m = stateMarks.oneOf()
        receiveStateMark(m, target, nextData),
      },
    }
  }

  // I1: the handle's snapshot is the machine's current state and data.
  val snapshotMatches = snapState == state and snapData == data
  // I4: at most one timer per name, each from its own generation.
  val oneTimerPerName = timers.keys().subseteq(Names)
    and timers.keys().forall(a => timers.keys().forall(b => a != b implies timers.get(a).gen != timers.get(b).gen))
  // I5: a state timeout is handled only while no ordinary message has
  // been received since its timer was armed.
  val stateTimeoutOnlyWhileLive = not(staleStateAccepted)
  // I8: a cancelled or replaced timer's mark is never handled as an event.
  val staleMarksAreDropped = not(staleNamedAccepted)
  // I9: a single timer is out of the table once its mark is accepted.
  val singleLeavesTable = acceptedSingle != NoName implies not(timers.keys().contains(acceptedSingle))
  // I11 (#390): a caller's panic on a timeout over the limit agrees with
  // the move the call made, as Pekko's `setState` throws after its own
  // `makeTransition`.
  val callerPanicMatchesMove = not(panicMismatch)

  // Witnesses for the review's (b): each #390 branch happens.
  val witStartedWithoutFunction = startState == 9
  val witMovedAndPanicked = lastCall == "moved-panicked"
  val witMovedWithoutPanic = lastCall == "moved"
  val witStayed = lastCall == "stayed"
  val witLeftStartStateNine = startState == 9 and state != 9
  // ... and the existing branches still happen with the new start state.
  val witTimerStarted = timers != Map()
  val witNamedMarkIssued = namedMarks != Set()
  val witStateTimerArmed = stActive
  val witStateMarkIssued = stateMarks != Set()
  val witSingleAccepted = acceptedSingle != NoName

  val witDidSendEvent = lastAction == "sendEvent"
  val witDidSetState = lastAction == "setState"
  val witDidStartTimer = lastAction == "startTimer"
  val witDidCancelTimer = lastAction == "cancelTimer"
  val witDidTimerDue = lastAction == "timerDue"
  val witDidStateTimerDue = lastAction == "stateTimerDue"
  val witDidAcceptNamed = lastAction == "acceptNamed"
  val witDidDropNamed = lastAction == "dropNamed"
  val witDidAcceptState = lastAction == "acceptState"
  val witDidDropState = lastAction == "dropState"
  val witDidRestart = lastAction == "restart"

  val overLimitAllocatesNoTimer = lastCall == "moved-panicked" implies nextSid == sidBeforeCall

  val invariant = snapshotMatches
    and overLimitAllocatesNoTimer
    and oneTimerPerName
    and stateTimeoutOnlyWhileLive
    and staleMarksAreDropped
    and singleLeavesTable
    and callerPanicMatchesMove

  // ---- Runs. ----

  // I2: a left-out element keeps its current value, in both directions.
  run setStateKeepsLeftOutElementsTest =
    initAt(InitState)
      .then(setState(true, 2, false, 0, false))
      .expect(state == 2 and data == 0 and snapshotMatches)
      .then(setState(false, 0, true, 1, false))
      .expect(state == 2 and data == 1 and snapshotMatches)
      .then(setState(true, 9, true, 0, true))
      .expect(state == 2 and data == 1 and stActive)

  // I5: the state mark is accepted while live, and the slot still reads
  // as active afterwards; a stay then cancels it.
  run stateTimeoutFiresAndStaysActiveTest =
    initAt(InitState)
      .then(setState(false, 0, false, 0, true))
      .then(stateTimerDue)
      .then(receiveStateMark({ gen: 0, sid: 0 }, 2, 1))
      .expect(state == 2 and data == 1 and stActive and invariant)
      .then(sendEvent(2, 1))
      .expect(not(stActive) and invariant)

  // I5, I8: a message received after the mark was issued makes it stale.
  run staleStateMarkIsDroppedTest =
    initAt(InitState)
      .then(setState(false, 0, false, 0, true))
      .then(stateTimerDue)
      .then(sendEvent(1, 0))
      .then(receiveStateMark({ gen: 0, sid: 0 }, 2, 1))
      .expect(state == 1 and stateMarks == Set() and invariant)

  // I4, I8: the mark of a replaced timer is dropped; the new one's is not.
  run replacedTimerMarkIsDroppedTest =
    initAt(InitState)
      .then(startTimer("a", false))
      .then(timerDue("a"))
      .then(startTimer("a", false))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .expect(state == 1 and timers.keys().contains("a") and invariant)
      .then(timerDue("a"))
      .then(receiveNamedMark({ name: "a", gen: 2, eid: 1 }, 2, 1))
      .expect(state == 2 and not(timers.keys().contains("a")) and invariant)

  // I8: the mark of a cancelled timer is dropped.
  run cancelledTimerMarkIsDroppedTest =
    initAt(InitState)
      .then(startTimer("a", true))
      .then(timerDue("a"))
      .then(cancelTimer("a"))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .expect(state == 1 and namedMarks == Set() and timers == Map() and invariant)

  // I9: a repeating timer stays in the table after its mark is accepted.
  run repeatingTimerStaysTest =
    initAt(InitState)
      .then(startTimer("b", true))
      .then(timerDue("b"))
      .then(receiveNamedMark({ name: "b", gen: 1, eid: 0 }, 1, 0))
      .expect(timers.keys().contains("b") and invariant)

  // I10: after a restart the old marks are dropped, a re-started name
  // gets a fresh generation, and the state starts over.
  run restartDropsOldMarksTest =
    initAt(InitState)
      .then(setState(true, 2, true, 1, true))
      .then(startTimer("a", false))
      .then(stateTimerDue)
      .then(timerDue("a"))
      .then(restart)
      .expect(state == InitState and data == InitData and timers == Map() and invariant)
      .then(startTimer("a", false))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .then(receiveStateMark({ gen: 0, sid: 0 }, 2, 1))
      .expect(state == InitState and timers.keys().contains("a") and invariant)

  run bugStaleStateTimerTest =
    initAt(InitState)
      .then(setState(false, 0, false, 0, true))
      .then(stateTimerDue)
      .then(sendEvent(1, 0))
      .then(bugStaleStateTimer({ gen: 0, sid: 0 }, 2, 1))
      .expect(not(stateTimeoutOnlyWhileLive))

  run bugCancelKeepsTimerTest =
    initAt(InitState)
      .then(startTimer("a", false))
      .then(timerDue("a"))
      .then(bugCancelKeepsTimer("a"))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .expect(not(staleMarksAreDropped))

  run bugSenderSideCheckTest =
    initAt(InitState)
      .then(startTimer("a", true))
      .then(timerDue("a"))
      .then(cancelTimer("a"))
      .then(bugSenderSideCheck({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .expect(not(staleMarksAreDropped))

  run bugGenerationOnTransitionOnlyTest =
    initAt(InitState)
      .then(setState(false, 0, false, 0, true))
      .then(stateTimerDue)
      .then(bugGenerationOnTransitionOnly(1, 0))
      .then(receiveStateMark({ gen: 0, sid: 0 }, 2, 1))
      .expect(not(stateTimeoutOnlyWhileLive))

  run bugPerEntryGenerationTest =
    initAt(InitState)
      .then(bugPerEntryGeneration("a", false))
      .then(timerDue("a"))
      .then(cancelTimer("a"))
      .then(bugPerEntryGeneration("a", false))
      .then(receiveNamedMark({ name: "a", gen: 1, eid: 0 }, 2, 1))
      .expect(not(staleMarksAreDropped))

  // I11 (#390): the issue's input. The machine starts in 9, which has no
  // state function; `set_state(1)` moves it at once, so a following call
  // that leaves out the name with a timeout over the limit moves into 1
  // and panics, and the state reads 1 with no state timer armed.
  run setStateFromAStateWithoutFunctionTest =
    initAt(9)
      .then(setState(true, 1, false, 0, false))
      .expect(state == 1 and snapState == 1 and invariant)
      .then(setStateWith(false, 0, false, 0, true, true))
      .expect(lastCall == "moved-panicked" and state == 1 and not(stActive) and invariant)

  // I11: over the limit into a state with no state function: no move,
  // no panic (Pekko's `makeTransition` goes to `terminate`).
  run overLimitIntoMissingStateDoesNotPanicTest =
    initAt(1)
      .then(setStateWith(true, 9, false, 0, true, true))
      .expect(lastCall == "stayed" and state == 1 and not(stActive) and invariant)

  // I10: a restart returns to the state the machine was started in.
  run restartReturnsToTheStartStateTest =
    initAt(9)
      .then(setState(true, 2, true, 1, false))
      .then(restart)
      .expect(state == 9 and data == InitData and invariant)

  // I11, negative control: the shape before #390 decides the second
  // call's panic from the snapshot 9 while the first move still waits,
  // so it does not panic although the move it makes is into 1.
  run bugQueuedSetStateTest =
    initAt(9)
      .then(bugQueueSetState(true, 1, false, 0, false, false))
      .then(bugQueueSetState(false, 0, false, 0, true, true))
      .then(bugProcessSetState)
      .then(bugProcessSetState)
      .expect(state == 1 and not(callerPanicMatchesMove))

  run oldDeadlineSurvivesSetStateTest =
    initAt(1)
      .then(setState(true, 2, false, 0, true))
      .then(setState(true, 1, false, 0, false))
      .expect(stActive and scheduled == Set({gen: 0, sid: 0}))
      .then(stateTimerDue)
      .then(receiveStateMark({gen: 0, sid: 0}, 2, 1))
      .expect(data == 1 and invariant)

  run destinationDefaultAloneTest =
    initAt(1)
      .then(setState(true, 2, false, 0, false))
      .expect(stActive and stSid == 0)
      .then(stateTimerDue)
      .then(receiveStateMark({gen: 0, sid: 0}, 1, 1))
      .expect(state == 1 and data == 1 and invariant)

  run explicitTimeoutOverridesOverLimitDefaultTest =
    initAt(1)
      .then(setState(true, 3, false, 0, true))
      .expect(lastCall == "moved" and stActive and scheduled.size() == 1 and invariant)

  run destinationDefaultAndOldDeadlineTest =
    initAt(1)
      .then(setState(true, 1, false, 0, true))
      .then(setState(true, 2, false, 0, false))
      .expect(stSid == 1 and scheduled.size() == 2)
      .then(issueStateMark({gen: 0, sid: 0}))
      .then(receiveStateMark({gen: 0, sid: 0}, 2, 1))
      .expect(data == 1 and invariant)
      .then(stateTimerDue)
      .then(receiveStateMark({gen: 0, sid: 1}, 2, 0))
      .expect(data == 0 and invariant)

  run overLimitDefaultPreservesOldDeadlineTest =
    initAt(1)
      .then(setState(true, 1, false, 0, true))
      .then(setState(true, 3, false, 0, false))
      .expect(lastCall == "moved-panicked" and snapState == 3 and stSid == 0 and stActive and invariant)
      .then(issueStateMark({gen: 0, sid: 0}))
      .then(receiveStateMark({gen: 0, sid: 0}, 3, 1))
      .expect(state == 3 and data == 1 and invariant)

  run ordinaryBeforeBothDeadlinesTest =
    initAt(1)
      .then(setState(true, 1, false, 0, true))
      .then(setState(true, 1, false, 0, true))
      .then(sendEvent(1, 0))
      .expect(scheduled == Set({gen: 0, sid: 0}) and not(stActive))
      .then(issueStateMark({gen: 0, sid: 0}))
      .then(receiveStateMark({gen: 0, sid: 0}, 2, 1))
      .expect(state == 1 and data == 0 and lastAction == "dropState" and invariant)

  run missingStateTerminatesOnceTest =
    initAt(1)
      .then(setState(true, 1, false, 0, true))
      .then(setState(true, 1, false, 0, true))
      .then(startTimer("a", false))
      .then(setState(true, 9, true, 1, false))
      .expect(state == 1 and data == 0 and stActive and stSid == 1
        and scheduled == Set({gen: 0, sid: 0}) and timers == Map() and stopReasonRecorded)
      .then(startTimer("b", false))
      .then(setState(true, 9, false, 0, false))
      .expect(timers.keys() == Set("b") and stopReasonRecorded)
      .then(issueStateMark({gen: 0, sid: 0}))
      .then(receiveStateMark({gen: 0, sid: 0}, 1, 1))
      .expect(data == 1 and not(stopReasonRecorded))
      .then(setState(true, 9, false, 0, false))
      .expect(timers == Map() and stopReasonRecorded and invariant)
}
