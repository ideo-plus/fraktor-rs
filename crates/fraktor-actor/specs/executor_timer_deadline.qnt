// SPDX-License-Identifier: Apache-2.0

// Deadline arithmetic shared by the public wheel and the Executor (#587).
// The short FixedRate row models one timer before and after polling (#588).
// Time is an integer. Clock readings between replacements only increase.
// The FSM lifecycle and mailbox delivery are covered by fsm_timing.qnt.
module executor_timer_deadline {
  pure val DefaultTick = 10
  pure val MaxTicks = 2147483647
  type Phase = Unstarted | Started(int)
  type Deadline = Refused | Accepted(int)
  type Pair = NoPair | Reserved({ delay: int, schedulerAt: Deadline, receiveAt: Deadline })
  type Repeat = Off | Armed({
    period: int,
    firstExpected: int,
    nextExpected: int,
    deadline: int,
    sent: int,
    lastSentAt: int,
  })
  type State = { now: int, tick: int, phase: Phase, pair: Pair, repeat: Repeat, switchedTickFired: bool }
  var s: State

  pure def phaseAt(phase: Phase, at: int): int =
    match phase {
      | Unstarted => at
      | Started(origin) => origin
    }

  pure def rounded(delay: int, tick: int): int = (delay + tick - 1) / tick * tick

  pure def wheelDeadline(origin: int, at: int, delay: int, tick: int): int =
    origin + rounded(at - origin, tick) + rounded(delay, tick)

  pure def fitsOnWheel(delay: int, tick: int): bool = (delay + tick - 1) / tick <= MaxTicks

  pure def maxInt(a: int, b: int): int = if (a > b) a else b

  pure def moveDeadline(deadline: int, before: int, after: int): int =
    after + maxInt(deadline - before, 0)

  action initWithTick(tick: int): bool =
    s' = { now: 0, tick: tick, phase: Unstarted, pair: NoPair, repeat: Off, switchedTickFired: false }

  action init = initWithTick(DefaultTick)

  action startWheel = all {
    s.phase == Unstarted,
    s' = { ...s, phase: Started(s.now) },
  }

  action reservePair(delay: int): bool = {
    val origin = phaseAt(s.phase, s.now)
    val schedulerAt = wheelDeadline(origin, s.now, delay, s.tick)
    val receiveAt = wheelDeadline(origin, s.now, delay, s.tick)
    val scheduler = if (fitsOnWheel(delay, s.tick)) Accepted(schedulerAt) else Refused
    val receive = if (fitsOnWheel(delay, s.tick)) Accepted(receiveAt) else Refused
    s' = { ...s, phase: Started(origin), pair: Reserved({ delay: delay, schedulerAt: scheduler, receiveAt: receive }) }
  }

  action armShort(period: int): bool = {
    val origin = phaseAt(s.phase, s.now)
    val expected = s.now + period
    all {
      s.repeat == Off,
      period > 0 and period < s.tick,
      s' = { ...s, phase: Started(origin), repeat: Armed({
        period: period, firstExpected: expected, nextExpected: expected,
        deadline: wheelDeadline(origin, s.now, period, s.tick), sent: 0, lastSentAt: s.now,
      }) },
    }
  }

  val due = match s.repeat {
    | Off => false
    | Armed(timer) => timer.deadline <= s.now
  }

  action poll = match s.repeat {
    | Off => all { false, s' = s }
    | Armed(timer) => {
      val expected = timer.nextExpected + timer.period
      val deadline = s.now + maxInt(expected - s.now, 1)
      all {
        due,
        s' = { ...s, repeat: Armed({ ...timer,
          nextExpected: expected, deadline: deadline, sent: timer.sent + 1, lastSentAt: s.now,
        }) },
      }
    }
  }

  action cancel = all { s.repeat != Off, s' = { ...s, repeat: Off } }

  action advance(by: int): bool = s' = { ...s, now: s.now + by }

  pure def moveReservation(deadline: Deadline, before: int, after: int): Deadline =
    match deadline {
      | Refused => Refused
      | Accepted(value) => Accepted(moveDeadline(value, before, after))
    }

  pure def withClock(state: State, at: int): State = {
    val shift = at - state.now
    val phase = match state.phase {
      | Unstarted => Unstarted
      | Started(origin) => Started(origin + shift)
    }
    val pair = match state.pair {
      | NoPair => NoPair
      | Reserved(pair) => Reserved({
        ...pair,
        schedulerAt: moveReservation(pair.schedulerAt, state.now, at),
        receiveAt: moveReservation(pair.receiveAt, state.now, at),
      })
    }
    val repeat = match state.repeat {
      | Off => Off
      | Armed(timer) => Armed({ ...timer,
        firstExpected: timer.firstExpected + shift, nextExpected: timer.nextExpected + shift,
        deadline: moveDeadline(timer.deadline, state.now, at), lastSentAt: timer.lastSentAt + shift,
      })
    }
    { ...state, now: at, phase: phase, pair: pair, repeat: repeat }
  }

  action replaceClock(at: int): bool = s' = withClock(s, at)

  // The tick samples the old clock before the switch, then uses the new reading
  // to check the pending task's rebased deadline.
  action switchClockDuringTick(at: int): bool = {
    val moved = withClock(s, at)
    val tickReading = at
    val fired = match moved.pair {
      | NoPair => false
      | Reserved(pair) => match pair.schedulerAt {
        | Refused => false
        | Accepted(deadline) => deadline <= tickReading
      }
    }
    s' = { ...moved, switchedTickFired: fired }
  }

  action step = any {
    startWheel,
    { nondet delay = Set(1, 10, 11).oneOf(); reservePair(delay) },
    { nondet period = Set(1, 3, 9).oneOf(); armShort(period) },
    { nondet by = Set(1, 3, 10, 35).oneOf(); advance(by) },
    { nondet at = Set(0, 1, 100).oneOf(); replaceClock(at) },
    poll,
    cancel,
  }

  val sameDelayOnSameWheel = match s.pair {
    | NoPair => true
    | Reserved(pair) => pair.schedulerAt == pair.receiveAt
  }

  val shortTimerNeedsALaterReading = match s.repeat {
    | Off => true
    | Armed(timer) => timer.sent > 0 implies timer.deadline > timer.lastSentAt
  }

  val shortTimerKeepsNominalOccurrences = match s.repeat {
    | Off => true
    | Armed(timer) => timer.nextExpected == timer.firstExpected + timer.sent * timer.period
  }

  val invariant = sameDelayOnSameWheel and shortTimerNeedsALaterReading and shortTimerKeepsNominalOccurrences

  run sharedPhaseTest = init
    .then(startWheel).then(advance(3)).then(reservePair(10))
    .expect(s.pair == Reserved({ delay: 10, schedulerAt: Accepted(20), receiveAt: Accepted(20) }) and invariant)

  run executorStartsWheelAndClockSwitchPreservesPhaseTest = init
    .then(armShort(3)).then(advance(3)).then(replaceClock(100)).then(reservePair(10))
    .expect(s.pair == Reserved({ delay: 10, schedulerAt: Accepted(117), receiveAt: Accepted(117) }) and invariant)
    .then(advance(7)).then(poll).expect(not(due) and invariant)

  run shortPeriodCatchUpAndCancelTest = init
    .then(armShort(3)).then(advance(9)).expect(not(due))
    .then(advance(1)).then(poll).expect(not(due) and invariant)
    .then(advance(1)).then(poll).expect(not(due) and invariant)
    .then(cancel).then(advance(100)).expect(not(due) and invariant)

  run roundsReceiveTimeoutTest = init
    .then(reservePair(1))
    .expect(s.pair == Reserved({ delay: 1, schedulerAt: Accepted(10), receiveAt: Accepted(10) }))

  run clockSwitchDuringTickTest = init
    .then(reservePair(10)).then(advance(9)).then(switchClockDuringTick(0))
    .expect(not(s.switchedTickFired))

  run acceptsConfiguredLimitTest = initWithTick(20)
    .then(reservePair(MaxTicks * 20))
    .expect(s.pair == Reserved({ delay: MaxTicks * 20, schedulerAt: Accepted(MaxTicks * 20),
      receiveAt: Accepted(MaxTicks * 20) }))

  run rejectsAboveConfiguredLimitTest = initWithTick(20)
    .then(reservePair((MaxTicks + 1) * 20))
    .expect(s.pair == Reserved({ delay: (MaxTicks + 1) * 20, schedulerAt: Refused, receiveAt: Refused }))
}
