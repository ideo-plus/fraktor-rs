// Which behavior a typed actor sends PostStop to when it fails while a stash
// hands its behavior the messages it unstashes (#1713).
//
// Pekko v2.0.0's `StashBufferImpl.interpretUnstashedMessages` wraps a failure
// of the behavior that handles an unstashed message in an `UnstashException`
// that carries that behavior. An unstash further out wraps it again on the way
// out, so the outermost unstash's behavior is the one `ActorAdapter`
// installs before it rethrows the cause, and `PostStop` reaches it. A failure
// outside any unstash leaves the actor's behavior as it was.
//
// fraktor's typed crate cannot catch a panic, so the stash keeps the behavior
// with the actor before it hands it a message and forgets it once the message
// is handled. An unstash nested in a message that an outer unstash hands out
// keeps nothing, as the outer one already keeps its behavior. The actor
// installs the kept behavior when it stops. `expected` is the behavior Pekko
// would send PostStop to, found from the unstashes in progress; `postStop` is
// the one the kept behavior leads to.
module stash_unstash_failure {
  pure val MaxId = 6
  pure val MaxDepth = 2

  // An unstash in progress: the behavior it runs now, whether that behavior
  // is handling a message, and whether this unstash keeps the behavior.
  type Frame = { behavior: int, handling: bool, keeps: bool }

  var behavior: int
  var kept: int
  var frames: List[Frame]
  var started: bool
  var failed: bool
  var postStop: int
  var expected: int
  var handlers: List[int]
  var nextId: int

  pure def top(list: List[Frame]): Frame = list[list.length() - 1]
  pure def withTop(list: List[Frame], frame: Frame): List[Frame] = list.slice(0, list.length() - 1).append(frame)
  // The behavior of the outermost unstash that is handling a message.
  pure def outermostHandling(list: List[Frame]): int =
    list.foldl(0, (found, frame) => if (found == 0 and frame.handling) frame.behavior else found)

  action keepOutcome = all { failed' = failed, postStop' = postStop, expected' = expected }

  action init = all {
    behavior' = 1,
    kept' = 0,
    frames' = [],
    started' = false,
    failed' = false,
    postStop' = 0,
    expected' = 0,
    handlers' = [],
    nextId' = 2,
  }

  // The actor's behavior, or the behavior handling a message of the
  // innermost unstash, unstashes with a new behavior.
  action unstash = all {
    not(failed),
    nextId <= MaxId,
    frames.length() < MaxDepth,
    if (frames.length() == 0) not(started) else top(frames).handling,
    frames' = frames.append({ behavior: nextId, handling: false, keeps: false }),
    nextId' = nextId + 1,
    started' = true,
    behavior' = behavior,
    kept' = kept,
    handlers' = handlers,
    keepOutcome,
  }

  // The innermost unstash hands its behavior the next message.
  action handle = all {
    not(failed),
    frames.length() > 0,
    not(top(frames).handling),
    val keeps = kept == 0
    all {
      frames' = withTop(frames, { ...top(frames), handling: true, keeps: keeps }),
      kept' = if (keeps) top(frames).behavior else kept,
    },
    handlers' = handlers.append(top(frames).behavior),
    behavior' = behavior,
    started' = started,
    nextId' = nextId,
    keepOutcome,
  }

  // The behavior handling the message returns: a new behavior when
  // `switch`, `same` otherwise.
  action handled(switch: bool): bool = all {
    not(failed),
    frames.length() > 0,
    top(frames).handling,
    not(switch) or nextId <= MaxId,
    val after = if (switch) nextId else top(frames).behavior
    frames' = withTop(frames, { behavior: after, handling: false, keeps: false }),
    kept' = if (top(frames).keeps) 0 else kept,
    nextId' = if (switch) nextId + 1 else nextId,
    behavior' = behavior,
    started' = started,
    handlers' = handlers,
    keepOutcome,
  }

  // The innermost unstash has handed out its messages. The outermost one
  // returns its behavior to the actor.
  action finishUnstash = all {
    not(failed),
    frames.length() > 0,
    not(top(frames).handling),
    frames' = frames.slice(0, frames.length() - 1),
    behavior' = if (frames.length() == 1) top(frames).behavior else behavior,
    kept' = kept,
    started' = started,
    nextId' = nextId,
    handlers' = handlers,
    keepOutcome,
  }

  // A behavior fails: inside the innermost unstash's message when one is
  // handling, and in a later message to the actor otherwise. The actor
  // installs the kept behavior and stops.
  action crash = all {
    not(failed),
    frames.length() == 0 or top(frames).handling,
    val installed = if (kept != 0) kept else behavior
    all {
      behavior' = installed,
      postStop' = installed,
    },
    expected' = if (outermostHandling(frames) != 0) outermostHandling(frames) else behavior,
    failed' = true,
    frames' = [],
    kept' = 0,
    started' = started,
    nextId' = nextId,
    handlers' = handlers,
  }

  action step = any {
    unstash,
    handle,
    nondet switch = Set(true, false).oneOf()
    handled(switch),
    finishUnstash,
    crash,
  }

  // The behavior kept is that of the outermost unstash handling a message.
  val keptOutermost = failed or kept == outermostHandling(frames)
  // PostStop reaches the behavior Pekko sends it to.
  val postStopAsPekko = not(failed) or postStop == expected
  val invariant = keptOutermost and postStopAsPekko

  // `StashSpec` "signal PostStop to the latest unstashed behavior on
  // failure": two messages move on to new behaviors, and the third fails.
  run failWhileUnstashingTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(handled(true))
      .then(handle)
      .then(crash)
      .expect(handlers == [2, 3, 4] and postStop == 4 and expected == 4)

  // A failure in an unstash nested in a message of an outer unstash reaches
  // the outer unstash's behavior.
  run failInNestedUnstashTest =
    init
      .then(unstash)
      .then(handle)
      .then(unstash)
      .then(handle)
      .then(crash)
      .expect(handlers == [2, 3] and postStop == 2 and expected == 2)

  // After a nested unstash returns, a failure of the outer behavior still
  // reaches it.
  run failAfterNestedUnstashTest =
    init
      .then(unstash)
      .then(handle)
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(finishUnstash)
      .then(handled(false))
      .then(handle)
      .then(crash)
      .expect(handlers == [2, 3, 2] and postStop == 2 and expected == 2)

  // Once the unstash returns, a later failure reaches the actor's behavior,
  // not the one the unstash kept.
  run failAfterUnstashTest =
    init
      .then(unstash)
      .then(handle)
      .then(handled(true))
      .then(finishUnstash)
      .then(crash)
      .expect(handlers == [2] and behavior == 3 and postStop == 3 and expected == 3)
}
