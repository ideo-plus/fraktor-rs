// SPDX-License-Identifier: Apache-2.0

// Deadline arithmetic shared by the public wheel and the Executor (#587).
// The short FixedRate row models one timer before and after polling (#588).
// Time is an integer. Clock readings between replacements only increase.
// The FSM lifecycle and mailbox delivery are covered by fsm_timing.qnt.
module executor_timer_deadline {
  pure val Tick = 10
  type Phase = Unstarted | Started(int)
  type Pair = NoPair | Reserved({ schedulerAt: int, receiveAt: int })
  type Repeat = Off | Armed({
    period: int,
    firstExpected: int,
    nextExpected: int,
    deadline: int,
    sent: int,
    lastSentAt: int,
  })
  type State = { now: int, phase: Phase, pair: Pair, repeat: Repeat }
  var s: State

  pure def phaseAt(phase: Phase, at: int): int =
    match phase {
      | Unstarted => at
      | Started(origin) => origin
    }

  pure def rounded(delay: int): int = (delay + Tick - 1) / Tick * Tick

  pure def wheelDeadline(origin: int, at: int, delay: int): int =
    origin + rounded(at - origin) + rounded(delay)

  pure def maxInt(a: int, b: int): int = if (a > b) a else b

  pure def moveDeadline(deadline: int, before: int, after: int): int =
    after + maxInt(deadline - before, 0)

  action init = s' = { now: 0, phase: Unstarted, pair: NoPair, repeat: Off }

  action startWheel = all {
    s.phase == Unstarted,
    s' = { ...s, phase: Started(s.now) },
  }

  action reservePair(delay: int): bool = {
    val origin = phaseAt(s.phase, s.now)
    val schedulerAt = wheelDeadline(origin, s.now, delay)
    val receiveAt = wheelDeadline(origin, s.now, delay)
    s' = { ...s, phase: Started(origin), pair: Reserved({ schedulerAt: schedulerAt, receiveAt: receiveAt }) }
  }

  action armShort(period: int): bool = {
    val origin = phaseAt(s.phase, s.now)
    val expected = s.now + period
    all {
      s.repeat == Off,
      period > 0 and period < Tick,
      s' = { ...s, phase: Started(origin), repeat: Armed({
        period: period, firstExpected: expected, nextExpected: expected,
        deadline: wheelDeadline(origin, s.now, period), sent: 0, lastSentAt: s.now,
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

  action replaceClock(at: int): bool = {
    val shift = at - s.now
    val phase = match s.phase {
      | Unstarted => Unstarted
      | Started(origin) => Started(origin + shift)
    }
    val pair = match s.pair {
      | NoPair => NoPair
      | Reserved(pair) => Reserved({
        schedulerAt: moveDeadline(pair.schedulerAt, s.now, at),
        receiveAt: moveDeadline(pair.receiveAt, s.now, at),
      })
    }
    val repeat = match s.repeat {
      | Off => Off
      | Armed(timer) => Armed({ ...timer,
        firstExpected: timer.firstExpected + shift, nextExpected: timer.nextExpected + shift,
        deadline: moveDeadline(timer.deadline, s.now, at), lastSentAt: timer.lastSentAt + shift,
      })
    }
    s' = { now: at, phase: phase, pair: pair, repeat: repeat }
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
    .expect(s.pair == Reserved({ schedulerAt: 20, receiveAt: 20 }) and invariant)

  run executorStartsWheelAndClockSwitchPreservesPhaseTest = init
    .then(armShort(3)).then(advance(3)).then(replaceClock(100)).then(reservePair(10))
    .expect(s.pair == Reserved({ schedulerAt: 117, receiveAt: 117 }) and invariant)
    .then(advance(7)).then(poll).expect(not(due) and invariant)

  run shortPeriodCatchUpAndCancelTest = init
    .then(armShort(3)).then(advance(9)).expect(not(due))
    .then(advance(1)).then(poll).expect(not(due) and invariant)
    .then(advance(1)).then(poll).expect(not(due) and invariant)
    .then(cancel).then(advance(100)).expect(not(due) and invariant)
}
