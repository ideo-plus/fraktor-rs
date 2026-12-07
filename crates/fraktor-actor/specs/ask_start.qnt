// One ask from outside the actor system, to a recipient that may already be
// terminated, with a zero or a positive timeout. Each action ends after the
// actor system drains the resulting messages.
// Pekko's AskableActorRef.internalAsk (AskSupport.scala L370-380) looks at the
// recipient first: to one already terminated (dead letters, an empty
// reference, a stopped actor) it sends the question, which reaches dead
// letters, and fails at once with AskTimeoutException. Otherwise a
// non-positive timeout fails with IllegalArgumentException and sends nothing,
// and a positive one sends the question and expires with AskTimeoutException
// when no reply comes (L712-737).
module ask_start {
  type Recipient = Live | Stopped | Empty | DeadLetters
  type Timeout = Zero | Positive
  type Outcome = NotAsked | Pending | Replied | RecipientTerminated | NotSent | TimedOut
  type Action = InitLive | InitEmpty | InitDeadLetters | Stop | AskZero | AskPositive | Reply | Expire | Idle
  type AskState = { recipient: Recipient, outcome: Outcome, delivered: int, deadLetters: int }

  var s: AskState
  var lastAction: Action

  action start(recipient: Recipient, label: Action): bool = all {
    s' = { recipient: recipient, outcome: NotAsked, delivered: 0, deadLetters: 0 },
    lastAction' = label,
  }

  action initLive: bool = start(Live, InitLive)
  action initEmpty: bool = start(Empty, InitEmpty)
  action initDeadLetters: bool = start(DeadLetters, InitDeadLetters)
  action init: bool = any { initLive, initEmpty, initDeadLetters }

  action transition(updated: AskState, label: Action): bool = all {
    s' = updated,
    lastAction' = label,
  }

  pure def ask(r: AskState, timeout: Timeout): AskState =
    if (r.recipient != Live) { ...r, outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }
    else if (timeout == Zero) { ...r, outcome: NotSent }
    else { ...r, outcome: Pending, delivered: r.delivered + 1 }

  action stop: bool = all { s.recipient == Live, transition({ ...s, recipient: Stopped }, Stop) }
  action askZero: bool = all { s.outcome == NotAsked, transition(ask(s, Zero), AskZero) }
  action askPositive: bool = all { s.outcome == NotAsked, transition(ask(s, Positive), AskPositive) }
  action reply: bool = all { s.outcome == Pending, transition({ ...s, outcome: Replied }, Reply) }
  action expire: bool = all { s.outcome == Pending, transition({ ...s, outcome: TimedOut }, Expire) }
  // A decided ask to a recipient that is no longer live stays as it is.
  action idle: bool = all {
    s.recipient != Live,
    s.outcome != NotAsked and s.outcome != Pending,
    transition(s, Idle),
  }
  action step: bool = any { stop, askZero, askPositive, reply, expire, idle }

  val invariant: bool = all {
    s.delivered + s.deadLetters <= 1,
    s.outcome == NotAsked implies s.delivered + s.deadLetters == 0,
    s.outcome == RecipientTerminated implies s.deadLetters == 1,
    s.outcome == NotSent implies s.delivered + s.deadLetters == 0,
    Set(Pending, Replied, TimedOut).contains(s.outcome) implies s.delivered == 1,
  }

  run deadLettersFailAtOnceTest = initDeadLetters
    .then(askPositive).expect(s.outcome == RecipientTerminated and s.deadLetters == 1 and invariant)

  run emptyReferenceFailsAtOnceTest = initEmpty
    .then(askPositive).expect(s.outcome == RecipientTerminated and s.deadLetters == 1 and invariant)

  run stoppedRecipientFailsBeforeTheTimeoutIsCheckedTest = initLive
    .then(stop)
    .then(askZero).expect(s.outcome == RecipientTerminated and s.deadLetters == 1 and invariant)

  run zeroTimeoutIsNotSentTest = initLive
    .then(askZero).expect(s.outcome == NotSent and s.delivered == 0 and s.deadLetters == 0 and invariant)

  run positiveTimeoutExpiresTest = initLive
    .then(askPositive).expect(s.outcome == Pending and s.delivered == 1)
    .then(stop).expect(s.outcome == Pending)
    .then(expire).expect(s.outcome == TimedOut and invariant)

  run positiveTimeoutRepliedTest = initLive
    .then(askPositive)
    .then(reply).expect(s.outcome == Replied and s.delivered == 1 and invariant)
}
