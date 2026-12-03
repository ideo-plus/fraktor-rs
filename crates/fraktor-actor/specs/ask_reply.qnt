// One ask without a deadline, piped to one recipient, and one watcher.
// Each action ends after the actor system drains the resulting messages.
// A stop ends the pending ask with ActorKilledException("Stopped") as in
// Pekko's PromiseActorRef.stop (AskSupport.scala L654-678, L711).
module ask_reply {
  type Outcome = Pending | Replied | Stopped
  type Action = Start | Reply | Watch | Unwatch | StopFromSystem | StopFromContext
  type ReplyState = { outcome: Outcome, replies: int, watching: bool, notices: int }

  var s: ReplyState
  var before: ReplyState
  var lastAction: Action

  pure val pending = { outcome: Pending, replies: 0, watching: false, notices: 0 }

  action init: bool = all {
    s' = pending,
    before' = pending,
    lastAction' = Start,
  }

  action transition(updated: ReplyState, label: Action): bool = all {
    s' = updated,
    before' = s,
    lastAction' = label,
  }

  pure def complete(r: ReplyState, outcome: Outcome): ReplyState =
    if (r.outcome == Pending)
      { outcome: outcome, replies: r.replies + 1, watching: false, notices: r.notices + (if (r.watching) 1 else 0) }
    else r

  action reply: bool = transition(complete(s, Replied), Reply)
  action stopFromSystem: bool = transition(complete(s, Stopped), StopFromSystem)
  action stopFromContext: bool = transition(complete(s, Stopped), StopFromContext)

  action watch: bool = {
    val updated = if (s.outcome == Pending) { ...s, watching: true }
                  else { ...s, notices: s.notices + 1 }
    transition(updated, Watch)
  }

  action unwatch: bool = transition({ ...s, watching: false }, Unwatch)
  action step: bool = any { reply, stopFromSystem, stopFromContext, watch, unwatch }

  val resultInvariant: bool =
    s.replies == (if (s.outcome == Pending) 0 else 1)

  val transitionInvariant: bool =
    if (before.outcome != Pending) s.outcome == before.outcome
    else if (lastAction == StopFromSystem or lastAction == StopFromContext) s.outcome == Stopped
    else if (lastAction == Reply) s.outcome == Replied
    else s.outcome == Pending

  val watchInvariant: bool = {
    val completing = before.outcome == Pending and s.outcome != Pending and before.watching
    val watchingEnded = lastAction == Watch and before.outcome != Pending
    all {
      s.watching == (s.outcome == Pending and lastAction != Unwatch and (before.watching or lastAction == Watch)),
      s.notices == before.notices + (if (completing or watchingEnded) 1 else 0),
    }
  }

  val invariant: bool = resultInvariant and transitionInvariant and watchInvariant

  run stopFromSystemTest = init
    .then(watch).expect(s.watching and s.notices == 0)
    .then(stopFromSystem).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)
    .then(reply).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)

  run stopFromContextTest = init
    .then(watch)
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 1 and invariant)
    .then(watch).expect(s.notices == 2 and invariant)

  run stopAfterReplyTest = init
    .then(watch)
    .then(reply).expect(s.outcome == Replied and s.replies == 1 and s.notices == 1)
    .then(stopFromSystem)
    .then(stopFromContext).expect(s.outcome == Replied and s.replies == 1 and s.notices == 1 and invariant)

  run unwatchBeforeStopTest = init
    .then(watch)
    .then(unwatch)
    .then(stopFromContext).expect(s.outcome == Stopped and s.replies == 1 and s.notices == 0 and invariant)
}
