// One live local selection. Replies are delivered explicitly by the test.
// The actor clock jumps past the timeout measured from its old reading.
// No ask deadline elapses on the host's monotonic clock during either trace.
module actor_selection_ask {
  type AskResult = NoAsk | AwaitingReply | WaitLimit | DeadlineExpired | Reply(str)
  type ResolveResult = NoResolve | IdentifyQueued | WaitLimitWithIdentifyQueued | IdentifiedTarget
  type Observation = {
    timed: AskResult,
    untimed: AskResult,
    distinctSenders: bool,
    resolution: ResolveResult,
  }
  type Command = Init({ seconds: int })
    | AskTimed({ seconds: int }) | AskUntimed | ReplaceClock({ seconds: int })
    | ReplyTimed({ message: str }) | ReplyUntimed({ message: str }) | PollTimed
    | Resolve({ seconds: int }) | PollResolve | DeliverIdentify

  pure val InitialClock = 10
  pure val ReplacementClock = 120
  pure val AskTimeout = 60
  pure val TimedReply = "timed reply"
  pure val UntimedReply = "untimed reply"

  var observed: Observation
  var command: Command
  var actorClock: int

  action init = all {
    actorClock' = InitialClock,
    command' = Init({ seconds: InitialClock }),
    observed' = { timed: NoAsk, untimed: NoAsk, distinctSenders: false, resolution: NoResolve },
  }

  action record(operation: Command, observation: Observation): bool = all {
    command' = operation,
    observed' = observation,
    actorClock' = actorClock,
  }

  action askTimed = all {
    actorClock == InitialClock,
    observed.resolution == NoResolve,
    observed.timed == NoAsk,
    record(AskTimed({ seconds: AskTimeout }),
      { ...observed, timed: AwaitingReply, distinctSenders: observed.untimed != NoAsk }),
  }

  action askUntimed = all {
    actorClock == InitialClock,
    observed.resolution == NoResolve,
    observed.untimed == NoAsk,
    record(AskUntimed, { ...observed, untimed: AwaitingReply, distinctSenders: observed.timed != NoAsk }),
  }

  action resolve = all {
    actorClock == InitialClock,
    observed.timed == NoAsk and observed.untimed == NoAsk and observed.resolution == NoResolve,
    record(Resolve({ seconds: AskTimeout }), { ...observed, resolution: IdentifyQueued }),
  }

  action replaceClock = all {
    actorClock == InitialClock,
    observed.timed != NoAsk or observed.untimed != NoAsk or observed.resolution == IdentifyQueued,
    actorClock' = ReplacementClock,
    command' = ReplaceClock({ seconds: ReplacementClock }),
    observed' = observed,
  }

  action replyUntimed = all {
    actorClock == ReplacementClock,
    observed.untimed == AwaitingReply,
    record(ReplyUntimed({ message: UntimedReply }), { ...observed, untimed: Reply(UntimedReply) }),
  }

  action pollTimed = all {
    actorClock == ReplacementClock,
    observed.timed == AwaitingReply,
    record(PollTimed, { ...observed, timed: WaitLimit }),
  }

  action replyTimed = all {
    actorClock == ReplacementClock,
    observed.timed == AwaitingReply or observed.timed == WaitLimit,
    record(ReplyTimed({ message: TimedReply }), { ...observed, timed: Reply(TimedReply) }),
  }

  action pollResolve = all {
    actorClock == ReplacementClock,
    observed.resolution == IdentifyQueued,
    record(PollResolve, { ...observed, resolution: WaitLimitWithIdentifyQueued }),
  }

  action deliverIdentify = all {
    actorClock == ReplacementClock,
    observed.resolution == IdentifyQueued or observed.resolution == WaitLimitWithIdentifyQueued,
    record(DeliverIdentify, { ...observed, resolution: IdentifiedTarget }),
  }

  // After the clock is replaced, an ask or a resolution that no longer waits stays as it is.
  action idle = all {
    actorClock == ReplacementClock,
    observed.untimed != AwaitingReply,
    observed.timed != AwaitingReply and observed.timed != WaitLimit,
    observed.resolution != IdentifyQueued and observed.resolution != WaitLimitWithIdentifyQueued,
    observed' = observed,
    command' = command,
    actorClock' = actorClock,
  }

  action step = any {
    askTimed, askUntimed, resolve, replaceClock, replyUntimed, pollTimed, replyTimed, pollResolve, deliverIdentify,
    idle,
  }

  val invariant = all {
    ReplacementClock > InitialClock + AskTimeout,
    observed.distinctSenders == (observed.timed != NoAsk and observed.untimed != NoAsk),
    observed.timed.in(Set(NoAsk, AwaitingReply, WaitLimit, Reply(TimedReply))),
    observed.untimed.in(Set(NoAsk, AwaitingReply, Reply(UntimedReply))),
    (observed.resolution != NoResolve) implies (observed.timed == NoAsk and observed.untimed == NoAsk),
  }

  run repliesAcrossClockReplacementTest = init
    .then(askTimed)
    .then(askUntimed)
    .then(replaceClock)
    .then(replyUntimed)
    .then(pollTimed)
    .expect(observed.timed == WaitLimit and observed.untimed == Reply(UntimedReply))
    .then(replyTimed)
    .expect(invariant and observed.distinctSenders and observed.timed == Reply(TimedReply))

  run identifyAfterZeroWaitTest = init
    .then(resolve)
    .then(replaceClock)
    .then(pollResolve)
    .expect(observed.resolution == WaitLimitWithIdentifyQueued)
    .then(deliverIdentify)
    .expect(invariant and observed.resolution == IdentifiedTarget)
}
