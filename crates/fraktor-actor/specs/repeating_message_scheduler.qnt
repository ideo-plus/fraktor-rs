// SPDX-License-Identifier: Apache-2.0

// One recipient and one repeating reservation. The first delivery and each
// subsequent delivery are separated by one period. Each period is polled once.
module repeating_message_scheduler {
  type Deliveries = { live: int, dead: int }
  type State = {
    rate: bool,
    registered: bool,
    retained: bool,
    pending: bool,
    terminated: bool,
    periods: int,
    deliveries: Deliveries,
  }
  var s: State

  action initMode(rate: bool): bool = s' = {
    rate: rate, registered: false, retained: false, pending: false,
    terminated: false, periods: 0, deliveries: { live: 0, dead: 0 },
  }

  action init = any { initMode(false), initMode(true) }

  action schedule = all {
    not(s.registered),
    not(s.terminated),
    s' = { ...s, registered: true, retained: true, pending: true },
  }

  action dropHandle = all {
    s.retained,
    s' = { ...s, retained: false },
  }

  action cancel = all {
    s.retained,
    s.pending,
    s' = { ...s, pending: false },
  }

  action terminate = all {
    not(s.terminated),
    s' = { ...s, terminated: true },
  }

  action advancePeriod = all {
    s.periods < 8,
    s' = { ...s, periods: s.periods + 1,
      pending: s.pending and not(s.terminated),
      deliveries: {
        live: s.deliveries.live + (if (s.pending and not(s.terminated)) 1 else 0),
        dead: s.deliveries.dead + (if (s.pending and s.terminated) 1 else 0),
      },
    },
  }

  action step = any { schedule, dropHandle, cancel, terminate, advancePeriod, s' = s }

  val invariant = s.deliveries.dead <= 1

  run fixedDelayDroppedHandleTest = initMode(false)
    .then(schedule).then(dropHandle).then(advancePeriod).then(advancePeriod)
    .then(terminate).then(advancePeriod).then(advancePeriod).then(advancePeriod)
    .expect(invariant and s.deliveries == { live: 2, dead: 1 })

  run fixedRateDroppedHandleTest = initMode(true)
    .then(schedule).then(dropHandle).then(advancePeriod).then(advancePeriod)
    .then(terminate).then(advancePeriod).then(advancePeriod).then(advancePeriod)
    .expect(invariant and s.deliveries == { live: 2, dead: 1 })

  run explicitCancellationTest = initMode(false)
    .then(schedule).then(advancePeriod).then(cancel).then(dropHandle)
    .then(terminate).then(advancePeriod).then(advancePeriod)
    .expect(invariant and s.deliveries == { live: 1, dead: 0 })
}
