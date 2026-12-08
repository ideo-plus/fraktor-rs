// One ask from outside the actor system, to a recipient that may already be
// terminated or unsupported, with a negative, zero, or positive timeout. Each
// action ends after the actor system drains the resulting messages.
// Pekko's AskableActorRef.internalAsk (AskSupport.scala L370-383) matches the
// recipient first: an unsupported reference (not an InternalActorRef, e.g.
// null in AskSpec.scala L61) fails at once with IllegalArgumentException and
// sends nothing; a terminated InternalActorRef (dead letters, an empty
// reference, a stopped actor) sends the question, which reaches dead letters,
// and fails at once with AskTimeoutException. Otherwise a non-positive timeout
// (<= 0, AskSpec.scala L72, L83) fails with IllegalArgumentException and sends
// nothing, and a positive one sends the question and expires with
// AskTimeoutException when no reply comes (L712-737).
// An ask through a selection (AskableActorSelection.internalAsk, L455-466)
// checks that its anchor is an InternalActorRef first, then checks the timeout
// (<= 0 fails with IllegalArgumentException and sends nothing). A positive one
// builds a PromiseActorRef, whose scheduleOnce throws IllegalStateException on
// the stopped scheduler of a terminated system before the question is sent
// (L728, LightArrayRevolverScheduler.scala L180-186, L225-238). The port
// refuses the ask with ScheduleError::SchedulerShutDown, as its scheduler does.
module ask_start {
  type Recipient = Live | Stopped | Empty | DeadLetters | Unsupported
  type Timeout = Negative | Zero | Positive
  type Outcome = NotAsked | Pending | Replied | RecipientTerminated | NotSent | UnsupportedRecipient | TimedOut | Refused
  type Action = InitLive | InitEmpty | InitDeadLetters | InitUnsupported | Stop | TerminateSystem
    | AskNegative | AskZero | AskPositive | SelectNegative | SelectZero | SelectPositive | Reply | Expire | Idle
  type AskState = { recipient: Recipient, systemTerminated: bool, outcome: Outcome, delivered: int, deadLetters: int }

  var s: AskState
  var lastAction: Action

  action start(recipient: Recipient, label: Action): bool = all {
    s' = { recipient: recipient, systemTerminated: false, outcome: NotAsked, delivered: 0, deadLetters: 0 },
    lastAction' = label,
  }

  action initLive: bool = start(Live, InitLive)
  action initEmpty: bool = start(Empty, InitEmpty)
  action initDeadLetters: bool = start(DeadLetters, InitDeadLetters)
  action initUnsupported: bool = start(Unsupported, InitUnsupported)
  action init: bool = any { initLive, initEmpty, initDeadLetters, initUnsupported }

  action transition(updated: AskState, label: Action): bool = all {
    s' = updated,
    lastAction' = label,
  }

  pure def ask(r: AskState, timeout: Timeout): AskState =
    if (r.recipient == Unsupported) { ...r, outcome: UnsupportedRecipient }
    else if (r.recipient != Live) { ...r, outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }
    else if (timeout != Positive) { ...r, outcome: NotSent }
    else { ...r, outcome: Pending, delivered: r.delivered + 1 }

  pure def askSelection(r: AskState, timeout: Timeout): AskState =
    if (r.recipient == Unsupported) { ...r, outcome: UnsupportedRecipient }
    else if (timeout != Positive) { ...r, outcome: NotSent }
    else if (r.systemTerminated) { ...r, outcome: Refused }
    else { ...r, outcome: Pending, delivered: r.delivered + 1 }

  action stop: bool = all { s.recipient == Live, transition({ ...s, recipient: Stopped }, Stop) }
  // The system's termination stops its live recipient. The selection asks
  // after it name that recipient's path.
  action terminateSystem: bool = all {
    s.recipient == Live,
    s.outcome == NotAsked,
    transition({ ...s, recipient: Stopped, systemTerminated: true }, TerminateSystem),
  }
  action askNegative: bool = all {
    s.outcome == NotAsked,
    not(s.systemTerminated),
    transition(ask(s, Negative), AskNegative),
  }
  action askZero: bool = all { s.outcome == NotAsked, not(s.systemTerminated), transition(ask(s, Zero), AskZero) }
  action askPositive: bool = all {
    s.outcome == NotAsked,
    not(s.systemTerminated),
    transition(ask(s, Positive), AskPositive),
  }
  action selectNegative: bool = all {
    s.outcome == NotAsked,
    s.recipient == Live or s.recipient == Unsupported or s.systemTerminated,
    transition(askSelection(s, Negative), SelectNegative),
  }
  action selectZero: bool = all {
    s.outcome == NotAsked,
    s.recipient == Live or s.recipient == Unsupported or s.systemTerminated,
    transition(askSelection(s, Zero), SelectZero),
  }
  action selectPositive: bool = all {
    s.outcome == NotAsked,
    s.recipient == Live or s.recipient == Unsupported or s.systemTerminated,
    transition(askSelection(s, Positive), SelectPositive),
  }
  action reply: bool = all { s.outcome == Pending, transition({ ...s, outcome: Replied }, Reply) }
  action expire: bool = all { s.outcome == Pending, transition({ ...s, outcome: TimedOut }, Expire) }
  // A decided ask to a recipient that is no longer live stays as it is.
  action idle: bool = all {
    s.recipient != Live,
    s.outcome != NotAsked and s.outcome != Pending,
    transition(s, Idle),
  }
  action step: bool = any {
    stop, terminateSystem, askNegative, askZero, askPositive, selectNegative, selectZero, selectPositive, reply, expire, idle
  }

  // Negative-control defect actions (not in step): each models a broken ask
  // start that must violate invariant (#1299, #1300, #1646, #1902).
  action askBugZeroSends: bool = all {
    s.outcome == NotAsked,
    not(s.systemTerminated),
    transition({ ...s, outcome: Pending, delivered: s.delivered + 1 }, AskZero),
  }
  action askBugNegativeSends: bool = all {
    s.outcome == NotAsked,
    not(s.systemTerminated),
    transition({ ...s, outcome: Pending, delivered: s.delivered + 1 }, AskNegative),
  }
  action askBugUnsupportedToDeadLetters: bool = all {
    s.outcome == NotAsked,
    s.recipient == Unsupported,
    transition({ ...s, outcome: RecipientTerminated, deadLetters: s.deadLetters + 1 }, AskPositive),
  }
  action askBugTimeoutBeforeStopped: bool = all {
    s.outcome == NotAsked,
    s.recipient == Stopped,
    transition({ ...s, outcome: NotSent }, AskZero),
  }
  action askBugTerminatedWaits: bool = all {
    s.outcome == NotAsked,
    s.recipient == DeadLetters,
    transition({ ...s, outcome: Pending, deadLetters: s.deadLetters + 1 }, AskPositive),
  }
  action selectBugAfterTerminationWaits: bool = all {
    s.outcome == NotAsked,
    s.systemTerminated,
    transition({ ...s, outcome: Pending }, SelectPositive),
  }

  val terminatedRecipient: bool = Set(Stopped, Empty, DeadLetters).contains(s.recipient)

  val invariant: bool = all {
    s.delivered + s.deadLetters <= 1,
    s.outcome == NotAsked implies s.delivered + s.deadLetters == 0,
    s.outcome == RecipientTerminated implies s.deadLetters == 1,
    s.outcome == NotSent implies s.delivered + s.deadLetters == 0,
    s.outcome == UnsupportedRecipient implies s.recipient == Unsupported and s.delivered + s.deadLetters == 0,
    s.outcome == Refused implies s.systemTerminated and s.delivered + s.deadLetters == 0,
    Set(Pending, Replied, TimedOut).contains(s.outcome) implies s.delivered == 1,
    s.recipient == Unsupported implies s.delivered + s.deadLetters == 0,
    Set(AskNegative, AskZero).contains(lastAction) and s.recipient == Live implies s.outcome == NotSent,
    Set(AskNegative, AskZero, AskPositive).contains(lastAction) and terminatedRecipient implies s.outcome == RecipientTerminated,
    Set(AskNegative, AskZero, AskPositive, SelectNegative, SelectZero, SelectPositive).contains(lastAction)
      and s.recipient == Unsupported implies s.outcome == UnsupportedRecipient,
    Set(SelectNegative, SelectZero).contains(lastAction) and s.recipient != Unsupported implies s.outcome == NotSent,
    lastAction == SelectPositive and s.systemTerminated and s.recipient != Unsupported implies s.outcome == Refused,
  }

  run deadLettersFailAtOnceTest = initDeadLetters
    .then(askPositive).expect(s.outcome == RecipientTerminated and s.deadLetters == 1 and invariant)

  run emptyReferenceFailsAtOnceTest = initEmpty
    .then(askPositive).expect(s.outcome == RecipientTerminated and s.deadLetters == 1 and invariant)

  run unsupportedRecipientFailsAtOnceWithoutSendingTest = initUnsupported
    .then(askPositive).expect(s.outcome == UnsupportedRecipient and s.delivered == 0 and s.deadLetters == 0 and invariant)

  run stoppedRecipientFailsBeforeTheTimeoutIsCheckedTest = initLive
    .then(stop)
    .then(askZero).expect(s.outcome == RecipientTerminated and s.deadLetters == 1 and invariant)

  run zeroTimeoutIsNotSentTest = initLive
    .then(askZero).expect(s.outcome == NotSent and s.delivered == 0 and s.deadLetters == 0 and invariant)

  run negativeTimeoutIsNotSentTest = initLive
    .then(askNegative).expect(s.outcome == NotSent and s.delivered == 0 and s.deadLetters == 0 and invariant)

  run positiveTimeoutExpiresTest = initLive
    .then(askPositive).expect(s.outcome == Pending and s.delivered == 1)
    .then(stop).expect(s.outcome == Pending)
    .then(expire).expect(s.outcome == TimedOut and invariant)

  run positiveTimeoutRepliedTest = initLive
    .then(askPositive)
    .then(reply).expect(s.outcome == Replied and s.delivered == 1 and invariant)

  run selectionPositiveRepliedTest = initLive
    .then(selectPositive).expect(s.outcome == Pending and s.delivered == 1)
    .then(reply).expect(s.outcome == Replied and invariant)

  run selectionUnsupportedAnchorFailsAtOnceWithoutSendingTest = initUnsupported
    .then(selectPositive).expect(s.outcome == UnsupportedRecipient and s.delivered == 0 and s.deadLetters == 0 and invariant)

  run selectionAfterTerminationIsRefusedTest = initLive
    .then(terminateSystem).expect(s.recipient == Stopped and s.systemTerminated)
    .then(selectPositive).expect(s.outcome == Refused and s.delivered == 0 and s.deadLetters == 0 and invariant)

  run selectionZeroAfterTerminationIsNotSentTest = initLive
    .then(terminateSystem)
    .then(selectZero).expect(s.outcome == NotSent and s.delivered == 0 and s.deadLetters == 0 and invariant)

  run selectionNegativeAfterTerminationIsNotSentTest = initLive
    .then(terminateSystem)
    .then(selectNegative).expect(s.outcome == NotSent and s.delivered == 0 and s.deadLetters == 0 and invariant)

  // Negative controls (#1902): each broken start violates invariant.
  run bugZeroTimeoutSendsTest = initLive
    .then(askBugZeroSends).expect(not(invariant))

  run bugNegativeTimeoutSendsTest = initLive
    .then(askBugNegativeSends).expect(not(invariant))

  run bugUnsupportedRecipientSendsToDeadLettersTest = initUnsupported
    .then(askBugUnsupportedToDeadLetters).expect(not(invariant))

  run bugStoppedCheckedAfterTimeoutTest = initLive
    .then(stop)
    .then(askBugTimeoutBeforeStopped).expect(not(invariant))

  run bugDeadLettersWaitTest = initDeadLetters
    .then(askBugTerminatedWaits).expect(not(invariant))

  run bugSelectionAfterTerminationWaitsTest = initLive
    .then(terminateSystem)
    .then(selectBugAfterTerminationWaits).expect(not(invariant))
}
