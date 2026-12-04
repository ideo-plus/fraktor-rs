// One initialized leaf owns a live function ref. Its postStop records entry
// and tells the ref once. Individual stop and system shutdown share this finish.
//
// The system also ends when its root guardian or /system fails. Then /system
// stops first and /user after it: the root guardian stops a failed child and
// stops itself once a watched child has ended (ActorRefProvider.scala:325-328,
// :525-529, :617-618), and /system does not tell its hooks.
//
// Once the root has ended, the termination callbacks run once each, in the
// reverse of their registration, and `whenTerminated` completes after the
// last one (ActorSystem.scala:1031-1033, :1335-1363). It fails only when the
// root guardian failed (ActorRefProvider.scala:483-488). A registration made
// after the callbacks have run is refused.
module system_termination {
  type Request = Idle | Individual | System | SystemFailure | RootFailure
  pure val events = Set("leaf", "sibling", "parent", "user", "systemChild", "system", "root")
  pure val systemEvents = Set("systemChild", "system", "root")
  pure val allHooks = Set("hookA", "hookB")
  pure val allCallbacks = Set("cbA", "cbB", "cbC")
  pure val refusal = Map("cbA" -> "refused:cbA", "cbB" -> "refused:cbB", "cbC" -> "refused:cbC")
  pure def failure(r: Request): bool = r == SystemFailure or r == RootFailure
  pure def systemFirst(r: Request): bool = failure(r)
  pure def predecessors(r: Request, e: str): Set[str] =
    if (systemFirst(r))
      Map("systemChild" -> Set(), "system" -> Set("systemChild"), "leaf" -> Set("system"),
          "sibling" -> Set("system"), "parent" -> Set("leaf", "sibling"), "user" -> Set("parent"),
          "root" -> Set("user")).get(e)
    else
      Map("parent" -> Set("leaf", "sibling"), "user" -> Set("parent"),
          "systemChild" -> Set("user"), "system" -> Set("systemChild"),
          "root" -> Set("system"), "leaf" -> Set(), "sibling" -> Set()).get(e)

  var requested: Request
  var log: List[str]
  var hooks: Set[str]
  // Registration requests processed while the guardian is active.
  var registrations: Set[str]
  // The hooks that have stopped.
  var dead: Set[str]
  var sgPhase: str
  // The termination callbacks, in the order they were registered.
  var callbacks: List[str]
  var callbacksRan: bool
  // The outcome of `whenTerminated`: "" while it is pending, "ok" or "failed".
  var outcome: str
  val closed = log.indices().exists(i => log[i] == "closeRef")
  val hookRan = log.indices().exists(i => log[i] == "postStop")
  val userFinished = log.indices().exists(i => log[i] == "user")
  pure def logged(l: List[str], e: str): bool = l.indices().exists(i => l[i] == e)
  pure def before(l: List[str], a: str, b: str): bool =
    l.indices().exists(i => l.indices().exists(j => i < j and l[i] == a and l[j] == b))
  action keepRegistrations = registrations' = registrations
  action keepEnd = all { callbacks' = callbacks, callbacksRan' = callbacksRan, outcome' = outcome }
  action init = all {
    requested' = Idle, log' = [], hooks' = Set(), registrations' = Set(), dead' = Set(), sgPhase' = "active",
    callbacks' = [], callbacksRan' = false, outcome' = "",
  }
  // A failure of the root guardian or of /system stops /system at once,
  // without telling its hooks.
  action request(r: Request): bool = all {
    requested == Idle, r != Idle,
    requested' = r, log' = log, dead' = dead, keepRegistrations, keepEnd,
    hooks' = if (failure(r)) Set() else hooks,
    sgPhase' = if (failure(r)) "stopped" else sgPhase,
  }
  action postStop = all {
    requested != Idle, not(hookRan),
    not(systemFirst(requested)) or logged(log, "system"),
    // An ordinary tell invokes the handler synchronously while the ref is open.
    log' = if (closed) log.append("postStop") else log.append("postStop").append("handler"),
    requested' = requested, hooks' = hooks, sgPhase' = sgPhase, dead' = dead, keepRegistrations, keepEnd,
  }
  action closeRef = all {
    requested != Idle, hookRan, not(closed),
    log' = log.append("closeRef"), requested' = requested, hooks' = hooks, sgPhase' = sgPhase, dead' = dead,
    keepRegistrations, keepEnd,
  }
  action registerHook(h: str): bool = all {
    sgPhase == "active",
    allHooks.contains(h), not(dead.contains(h)),
    registrations' = registrations.union(Set(h)),
    hooks' = hooks.union(Set(h)), dead' = dead,
    sgPhase' = sgPhase, requested' = requested, log' = log, keepEnd,
  }
  action hookDieBeforeUser(h: str): bool = all {
    sgPhase == "active",
    hooks.contains(h),
    hooks' = hooks.exclude(Set(h)), dead' = dead.union(Set(h)),
    sgPhase' = sgPhase, requested' = requested, log' = log, keepRegistrations, keepEnd,
  }
  action enterSgTerminating = all {
    requested == System,
    userFinished,
    sgPhase == "active",
    sgPhase' = if (hooks.size() == 0) "stopped" else "terminating",
    hooks' = hooks, requested' = requested, log' = log, dead' = dead, keepRegistrations, keepEnd,
  }
  action hookFinish(h: str): bool = all {
    sgPhase == "terminating",
    hooks.contains(h),
    hooks' = hooks.exclude(Set(h)), dead' = dead,
    sgPhase' = sgPhase, requested' = requested, log' = log, keepRegistrations, keepEnd,
  }
  // A hook that stops while the system guardian waits for it counts as done:
  // `terminating` takes its `Terminated` as it takes `TerminationHookDone`
  // (ActorRefProvider.scala:363-371).
  action hookDieWhileWaiting(h: str): bool = all {
    sgPhase == "terminating",
    hooks.contains(h),
    hooks' = hooks.exclude(Set(h)), dead' = dead.union(Set(h)),
    sgPhase' = sgPhase, requested' = requested, log' = log, keepRegistrations, keepEnd,
  }
  // ActorSystem.stop of a child of /system sends it StopChild. The system
  // guardian handles StopChild only in `receive`; while it waits for the hooks
  // (`terminating`) the message is unhandled and the child stays alive
  // (ActorRefProvider.scala:345-366).
  action stopSystemChild = all {
    sgPhase == "terminating",
    hooks' = hooks, sgPhase' = sgPhase, requested' = requested, log' = log, dead' = dead,
    keepRegistrations, keepEnd,
  }
  action completeSgHooks = all {
    sgPhase == "terminating",
    hooks.size() == 0,
    sgPhase' = "stopped",
    hooks' = hooks, requested' = requested, log' = log, dead' = dead, keepRegistrations, keepEnd,
  }
  action finish(e: str): bool = all {
    requested != Idle, requested != Individual or e == "leaf",
    e != "leaf" or closed,
    not(systemEvents.contains(e)) or sgPhase == "stopped",
    not(log.indices().exists(i => log[i] == e)),
    predecessors(requested, e).forall(p => log.indices().exists(i => log[i] == p)),
    log' = log.append(e), requested' = requested, hooks' = hooks, sgPhase' = sgPhase,
    dead' = if (e == "systemChild") allHooks else dead,
    keepRegistrations, keepEnd,
  }
  // `registerOnTermination`: refused once the callbacks have run.
  action registerCallback(c: str): bool = all {
    allCallbacks.contains(c), not(callbacks.indices().exists(i => callbacks[i] == c)),
    not(logged(log, refusal.get(c))),
    callbacks' = if (callbacksRan) callbacks else callbacks.append(c),
    log' = if (callbacksRan) log.append(refusal.get(c)) else log,
    requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    callbacksRan' = callbacksRan, outcome' = outcome, keepRegistrations,
  }
  action runCallbacks = all {
    logged(log, "root"), not(callbacksRan),
    log' = log.concat(callbacks.foldl([], (reversed, c) => [c].concat(reversed))),
    callbacksRan' = true,
    requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    callbacks' = callbacks, outcome' = outcome, keepRegistrations,
  }
  action completeWhenTerminated = all {
    callbacksRan, outcome == "",
    outcome' = if (requested == RootFailure) "failed" else "ok",
    log' = log.append("whenTerminated"),
    requested' = requested, hooks' = hooks, dead' = dead, sgPhase' = sgPhase,
    callbacks' = callbacks, callbacksRan' = callbacksRan, keepRegistrations,
  }
  action step = any {
    request(Individual), request(System), request(SystemFailure), request(RootFailure),
    postStop, closeRef, enterSgTerminating, stopSystemChild, completeSgHooks,
    runCallbacks, completeWhenTerminated,
    nondet c = allCallbacks.oneOf()
    registerCallback(c),
    nondet h = allHooks.oneOf()
    any { registerHook(h), hookDieBeforeUser(h), hookFinish(h), hookDieWhileWaiting(h) },
    nondet e = events.oneOf()
    finish(e),
  }
  val invariant = all {
    sgPhase == "active" or sgPhase == "terminating" or sgPhase == "stopped",
    sgPhase == "active" implies hooks == registrations.exclude(dead),
    sgPhase == "terminating" implies (requested == System and userFinished),
    sgPhase == "stopped" implies (hooks.size() == 0 and (failure(requested) or (requested == System and userFinished))),
    hooks.forall(h => not(dead.contains(h))),
    (requested == SystemFailure or requested == RootFailure) implies
      (logged(log, "user") implies before(log, "system", "user")),
    outcome != "" implies (callbacksRan and (outcome == "failed") == (requested == RootFailure)),
    callbacksRan implies callbacks.indices().forall(i => callbacks.indices().forall(j =>
      i < j implies before(log, callbacks[j], callbacks[i]))),
    log.indices().forall(i => all {
      requested != Idle,
      (0.to(i - 1)).forall(j => log[j] != log[i]),
      events.contains(log[i]) implies
        predecessors(requested, log[i]).forall(p => (0.to(i - 1)).exists(j => log[j] == p)),
      systemEvents.contains(log[i]) implies (sgPhase == "stopped" and hooks.size() == 0),
      log[i] == "closeRef" implies (0.to(i - 1)).exists(j => log[j] == "handler"),
      log[i] == "handler" implies (i > 0 and log[i - 1] == "postStop"),
      log[i] == "leaf" implies (0.to(i - 1)).exists(j => log[j] == "closeRef"),
    }),
  }
  val pending = requested != Idle and log.length() == 0
  val complete = outcome != ""
  val individualComplete = requested == Individual and log == ["postStop", "handler", "closeRef", "leaf"]
  val siblingFirst = log.length() > 0 and log[0] == "sibling"
  run individualTest = init.then(request(Individual)).then(postStop).then(closeRef)
    .then(finish("leaf")).expect(individualComplete and invariant)
  run ordinaryTest = init
    .then(registerCallback("cbA")).then(registerCallback("cbB"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(completeWhenTerminated)
    .then(registerCallback("cbC"))
    .expect(complete and outcome == "ok" and invariant
      and log.slice(log.length() - 4, log.length()) == ["cbB", "cbA", "whenTerminated", "refused:cbC"])
  run terminationHooksTest = init
    .then(registerHook("hookA")).then(registerHook("hookB"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(hookFinish("hookA")).then(hookFinish("hookB")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(completeWhenTerminated)
    .expect(complete and invariant)
  run hookDiedBeforeUserTest = init
    .then(registerHook("hookA")).then(registerHook("hookB"))
    .then(hookDieBeforeUser("hookA"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(hookFinish("hookB")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(completeWhenTerminated)
    .expect(complete and invariant)
  run hookDiedWhileWaitingTest = init
    .then(registerHook("hookA")).then(registerHook("hookB"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(hookFinish("hookA")).then(hookDieWhileWaiting("hookB")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(completeWhenTerminated)
    .expect(complete and invariant)
  run duplicateHookRegistrationTest = init
    .then(registerHook("hookA")).then(registerHook("hookA"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(hookFinish("hookA")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(completeWhenTerminated)
    .expect(complete and invariant)
  run stopChildWhileWaitingTest = init
    .then(registerHook("hookA"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating).then(stopSystemChild)
    .then(hookFinish("hookA")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).then(runCallbacks).then(completeWhenTerminated)
    .expect(complete and invariant)
  run systemFailureTest = init
    .then(registerCallback("cbA")).then(registerCallback("cbB")).then(registerHook("hookA"))
    .then(request(SystemFailure))
    .then(finish("systemChild")).then(finish("system"))
    .then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(finish("root")).then(runCallbacks).then(completeWhenTerminated)
    .expect(complete and outcome == "ok" and invariant)
  run rootFailureTest = init
    .then(registerCallback("cbA")).then(registerCallback("cbB")).then(registerHook("hookA"))
    .then(request(RootFailure))
    .then(finish("systemChild")).then(finish("system"))
    .then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(finish("root")).then(runCallbacks).then(completeWhenTerminated)
    .expect(complete and outcome == "failed" and invariant)
}
