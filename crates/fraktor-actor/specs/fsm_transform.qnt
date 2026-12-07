// FSM state function transformation (crates/fraktor-actor-kernel/src/kernel/actor/fsm_transform_helper.rs).
//
// The model of Pekko v2.0.0's `FSM.transform(func).using(andThen)`
// (FSM.scala 530-535), which is `func.andThen(andThen.orElse { case x => x })`,
// that #1659 ports. In state 0 the machine has the composed function, whose
// `func` answers `stay` to `go` and leaves every other event unhandled, and
// whose `andThen` turns every answer into `goto(1)`; a later state function
// of state 0 answers what the composed one leaves. State 1 stays on every
// event.
//
// The compared state: the state, how many times `andThen` ran, and how many
// events the later function of state 0 answered.
module fsm_transform {
  var state: int
  var andThenCalls: int
  var fellThrough: int

  action init = all {
    state' = 0,
    andThenCalls' = 0,
    fellThrough' = 0,
  }

  // `go`: in state 0, `func` answers `stay`, which `andThen` turns into
  // `goto(1)`; in state 1, the machine stays.
  action sendGo = all {
    state' = if (state == 0) 1 else state,
    andThenCalls' = if (state == 0) andThenCalls + 1 else andThenCalls,
    fellThrough' = fellThrough,
  }

  // Any other event: in state 0, `func` does not handle it, so `andThen` is
  // not called and the later function answers; in state 1, the machine stays.
  action sendOther = all {
    state' = state,
    andThenCalls' = andThenCalls,
    fellThrough' = if (state == 0) fellThrough + 1 else fellThrough,
  }

  // Defects the replay must reject.

  // `andThen` also runs for an event `func` does not handle.
  action sendOtherBugCallsAndThen = all {
    state' = if (state == 0) 1 else state,
    andThenCalls' = if (state == 0) andThenCalls + 1 else andThenCalls,
    fellThrough' = fellThrough,
  }

  // `using` drops `andThen` and keeps `func`'s answer.
  action sendGoBugIgnoresAndThen = all {
    state' = state,
    andThenCalls' = andThenCalls,
    fellThrough' = fellThrough,
  }

  action step = any {
    init,
    sendGo,
    sendOther,
  }

  // `andThen` runs at most once, for the one answer that leaves state 0.
  val andThenOnlyLeavesZero = andThenCalls <= 1 and (andThenCalls == 1 iff state == 1)
  val invariant = andThenOnlyLeavesZero

  run goIsTransformedTest =
    init.then(sendGo).expect(state == 1 and andThenCalls == 1 and fellThrough == 0)

  run unhandledFallsThroughTest =
    init.then(sendOther).expect(state == 0 and andThenCalls == 0 and fellThrough == 1)

  run bugCallsAndThenTest =
    init.then(sendOtherBugCallsAndThen).expect(state == 1 and fellThrough == 0)

  run bugIgnoresAndThenTest =
    init.then(sendGoBugIgnoresAndThen).expect(state == 0)
}
