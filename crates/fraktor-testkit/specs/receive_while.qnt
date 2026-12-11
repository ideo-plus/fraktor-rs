// receive_while (crates/fraktor-testkit/src/test_kit/test_kit_base.rs),
// from Pekko v2.0.0 `TestKit.scala:786` (`TestKitBase.receiveWhile`).
//
// Messages are integers; `pick` accepts the even ones. The call takes the head
// of the queue while it is accepted and fewer than LIMIT have been picked. A
// rejected head goes back to the front of the queue. Each wait uses
// `min(stop - now, idle)` when the queue is empty. A queued head is polled
// immediately, even with a zero wait. `maxBudget` bounds time since the call
// started. `idleBudget` (-1 for `Duration.Inf`) bounds each empty wait.
// Accepting a message resets `idleElapsed`. If a tick reaches either deadline,
// the empty wait ends before another arrival can enter the call. Later arrivals
// stay queued. LIMIT -1 is "no limit". With LIMIT 0 the call keeps its
// previous last message.
//
// The `*Bug*` actions are broken transitions not connected to `step`; they
// serve as negative controls showing that `invariant` catches dropped rejected
// messages (`m15_ctrl_drop_rejected`), exceeding `limit`, and misclassified
// `max`/`idle` timeouts.
module receive_while {
  pure val MESSAGES = Set(1, 2, 3, 4)

  var queue: List[int]
  var picked: List[int]
  var done: bool
  // Every message that ever arrived, in arrival order.
  var arrived: List[int]
  // The last message the kit reports as taken (-1 is "none").
  var last: int
  // The last message before the call, and the limit of the call.
  var lastBefore: int
  var limit: int
  // Total (`max`) and per-wait (`idle`, -1 = unbounded) timeout budgets,
  // elapsed counters, and why the call ended ("none" while running).
  var maxBudget: int
  var idleBudget: int
  var elapsed: int
  var idleElapsed: int
  var endReason: str

  pure def accepts(m: int): bool = m % 2 == 0
  def underLimit: bool = limit < 0 or picked.length() < limit
  val waitingForMessage = not(done) and underLimit and queue.length() == 0
  val beforeDeadlines = elapsed < maxBudget and (idleBudget < 0 or idleElapsed < idleBudget)

  action init = {
    nondet first = MESSAGES.oneOf()
    nondet second = MESSAGES.oneOf()
    nondet previous = Set(-1).union(MESSAGES).oneOf()
    nondet l = (-1).to(3).oneOf()
    nondet maxB = Set(1, 2).oneOf()
    nondet idleB = Set(-1, 1, 2).oneOf()
    all {
      queue' = [first, second],
      arrived' = [first, second],
      picked' = [],
      done' = false,
      last' = previous,
      lastBefore' = previous,
      limit' = l,
      maxBudget' = maxB,
      idleBudget' = idleB,
      elapsed' = 0,
      idleElapsed' = 0,
      endReason' = "none",
    }
  }

  action arrive = {
    nondet m = MESSAGES.oneOf()
    enqueue(m)
  }

  action enqueue(m: int): bool = all {
    arrived.length() < 5,
    not(waitingForMessage) or beforeDeadlines,
    queue' = queue.append(m),
    arrived' = arrived.append(m),
    picked' = picked,
    done' = done,
    last' = last,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
    endReason' = endReason,
  }

  action tick = all {
    waitingForMessage,
    beforeDeadlines,
    elapsed' = elapsed + 1,
    idleElapsed' = idleElapsed + 1,
    queue' = queue,
    picked' = picked,
    done' = done,
    arrived' = arrived,
    last' = last,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    endReason' = endReason,
  }

  // Taking an accepted message resets the idle wait timer while keeping total
  // elapsed time against `maxBudget`.
  action takeAccepted = all {
    not(done),
    underLimit,
    queue.length() > 0,
    accepts(queue.head()),
    picked' = picked.append(queue.head()),
    last' = queue.head(),
    queue' = queue.tail(),
    idleElapsed' = 0,
    done' = done,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    endReason' = endReason,
  }

  // The loop condition fails: the limit is reached (at once when it is 0).
  action limitReached = all {
    not(done),
    not(underLimit),
    done' = true,
    endReason' = "limit",
    queue' = queue,
    picked' = picked,
    last' = last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // The rejected head is taken and put back at the front: the queue is unchanged.
  action putBackRejected = all {
    not(done),
    underLimit,
    queue.length() > 0,
    not(accepts(queue.head())),
    queue' = queue,
    done' = true,
    endReason' = "rejected",
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // The total `max` deadline (`stop - now`) has expired.
  action timeOutMax = all {
    waitingForMessage,
    elapsed >= maxBudget,
    done' = true,
    endReason' = "max",
    queue' = queue,
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // The per-wait `idle` deadline expired strictly before `max` (only when
  // `idle` is finite).
  action timeOutIdle = all {
    waitingForMessage,
    idleBudget >= 0,
    idleElapsed >= idleBudget,
    elapsed < maxBudget,
    done' = true,
    endReason' = "idle",
    queue' = queue,
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  action step = any { arrive, tick, takeAccepted, limitReached, putBackRejected, timeOutMax, timeOutIdle }

  // Negative-control broken transitions (never wired into `step`).

  // m15_ctrl_drop_rejected: drops the rejected head instead of putting it back.
  action putBackRejectedBugDropsRejected = all {
    not(done),
    underLimit,
    queue.length() > 0,
    not(accepts(queue.head())),
    queue' = queue.tail(),
    done' = true,
    endReason' = "rejected",
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // Takes an accepted message even after reaching `limit`.
  action takeAcceptedBugPastLimit = all {
    not(done),
    queue.length() > 0,
    accepts(queue.head()),
    picked' = picked.append(queue.head()),
    last' = queue.head(),
    queue' = queue.tail(),
    idleElapsed' = 0,
    done' = done,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    endReason' = endReason,
  }

  // Ends with `max` timeout before `maxBudget` has elapsed.
  action timeOutMaxBugBeforeDeadline = all {
    not(done),
    underLimit,
    elapsed < maxBudget,
    done' = true,
    endReason' = "max",
    queue' = queue,
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // Ends with `idle` timeout even when `idle` is unbounded (`Duration.Inf`).
  action timeOutIdleBugWhenUnbounded = all {
    not(done),
    underLimit,
    idleBudget < 0,
    done' = true,
    endReason' = "idle",
    queue' = queue,
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // Ends with `idle` timeout before `idleBudget` has elapsed since the last
  // accepted message.
  action timeOutIdleBugBeforeIdleDeadline = all {
    not(done),
    underLimit,
    idleBudget >= 0,
    idleElapsed < idleBudget,
    done' = true,
    endReason' = "idle",
    queue' = queue,
    picked' = picked,
    last' = if (picked.length() == 0) -1 else last,
    arrived' = arrived,
    lastBefore' = lastBefore,
    limit' = limit,
    maxBudget' = maxBudget,
    idleBudget' = idleBudget,
    elapsed' = elapsed,
    idleElapsed' = idleElapsed,
  }

  // Nothing is lost or reordered: what was picked, followed by what is still
  // queued, is exactly what arrived.
  val nothingLostOrReordered = picked.concat(queue) == arrived
  val pickedOnlyAccepted = picked.indices().forall(i => accepts(picked[i]))
  val withinLimit = limit < 0 or picked.length() <= limit
  // While running and after a wait, `last` is the last picked message, or none.
  // A limit of 0 ends the call before any wait, so `last` stays as before.
  val lastIsLastPicked =
    if (picked.length() > 0) last == picked[picked.length() - 1]
    else if (limit == 0 or not(done)) last == lastBefore
    else last == -1
  val timeoutMatchesDeadlines = and {
    elapsed >= 0,
    elapsed <= maxBudget,
    idleElapsed >= 0,
    idleElapsed <= elapsed,
    idleBudget >= 0 implies idleElapsed <= idleBudget,
    not(done) iff endReason == "none",
    endReason == "limit" implies not(underLimit),
    endReason == "rejected" implies (underLimit and queue.length() > 0 and not(accepts(queue.head()))),
    endReason == "max" implies (underLimit and elapsed >= maxBudget),
    endReason == "idle" implies (underLimit and idleBudget >= 0 and idleElapsed >= idleBudget and elapsed < maxBudget),
  }
  val invariant = and {
    nothingLostOrReordered,
    pickedOnlyAccepted,
    withinLimit,
    lastIsLastPicked,
    timeoutMatchesDeadlines,
  }

  action initWithTimeouts(messages: List[int], l: int, maxB: int, idleB: int): bool = all {
    queue' = messages,
    arrived' = messages,
    picked' = [],
    done' = false,
    last' = 9,
    lastBefore' = 9,
    limit' = l,
    maxBudget' = maxB,
    idleBudget' = idleB,
    elapsed' = 0,
    idleElapsed' = 0,
    endReason' = "none",
  }

  action initWith(messages: List[int], l: int): bool =
    initWithTimeouts(messages, l, 1, -1)

  run rejectedStaysAtHeadTest =
    initWith([2, 3], -1).then(takeAccepted).then(putBackRejected)
      .expect(picked == [2] and queue == [3] and done and endReason == "rejected" and last == 2 and invariant)

  run limitEndsTheCallTest =
    initWith([2, 4, 6], 2).then(takeAccepted).then(takeAccepted).then(limitReached)
      .expect(picked == [2, 4] and queue == [6] and done and endReason == "limit" and last == 4 and invariant)

  run timeOutKeepsTheQueueTest =
    initWith([], -1).then(tick).then(timeOutMax)
      .expect(picked == [] and queue == [] and done and endReason == "max" and last == -1 and invariant)

  run zeroLimitKeepsTheLastMessageTest =
    initWith([2], 0).then(limitReached)
      .expect(picked == [] and queue == [2] and done and endReason == "limit" and last == 9 and invariant)

  run idleTimeOutEndsBeforeMaxTest =
    initWithTimeouts([], -1, 2, 1).then(tick).then(timeOutIdle).then(enqueue(2))
      .expect(picked == [] and queue == [2] and done and endReason == "idle" and elapsed == 1 and idleElapsed == 1 and last == -1 and invariant)

  run queuedHeadPreventsTickTest =
    initWithTimeouts([2], -1, 2, 1).then(tick.fail())

  run idleExpiryPrecedesArrivalTest =
    initWithTimeouts([], -1, 2, 1).then(tick).then(arrive.fail())

  run zeroIdlePollsTheQueuedHeadTest =
    initWithTimeouts([2], -1, 2, 0).then(takeAccepted).then(timeOutIdle)
      .expect(picked == [2] and done and endReason == "idle" and elapsed == 0 and last == 2 and invariant)

  run acceptedMessageResetsIdleUntilMaxTest =
    initWithTimeouts([], -1, 2, 2).then(tick).then(enqueue(2)).then(takeAccepted).then(tick).then(timeOutMax)
      .expect(picked == [2] and queue == [] and done and endReason == "max" and elapsed == 2 and idleElapsed == 1 and last == 2 and invariant)

  // Negative controls: each broken transition must violate `invariant`.

  run bugDropRejectedViolatesInvariantTest =
    initWithTimeouts([2, 3], -1, 2, 1).then(takeAccepted).then(putBackRejectedBugDropsRejected)
      .expect(picked == [2] and queue == [] and done and not(nothingLostOrReordered) and not(invariant))

  run bugTakePastLimitViolatesInvariantTest =
    initWithTimeouts([2, 4, 2], 1, 2, -1).then(takeAccepted).then(takeAcceptedBugPastLimit)
      .expect(picked == [2, 4] and not(withinLimit) and not(invariant))

  run bugMaxTimeoutBeforeDeadlineViolatesInvariantTest =
    initWithTimeouts([], -1, 2, 1).then(tick).then(timeOutMaxBugBeforeDeadline)
      .expect(done and endReason == "max" and elapsed == 1 and not(timeoutMatchesDeadlines) and not(invariant))

  run bugIdleTimeoutWhenUnboundedViolatesInvariantTest =
    initWithTimeouts([], -1, 2, -1).then(tick).then(timeOutIdleBugWhenUnbounded)
      .expect(done and endReason == "idle" and idleBudget == -1 and not(timeoutMatchesDeadlines) and not(invariant))

  run bugIdleTimeoutBeforeIdleDeadlineViolatesInvariantTest =
    initWithTimeouts([], -1, 2, 2).then(tick).then(enqueue(2)).then(takeAccepted).then(timeOutIdleBugBeforeIdleDeadline)
      .expect(done and endReason == "idle" and idleElapsed == 0 and not(timeoutMatchesDeadlines) and not(invariant))
}
