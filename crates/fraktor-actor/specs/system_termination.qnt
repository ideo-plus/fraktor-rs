// One initialized leaf owns a live function ref. Its postStop records entry
// and tells the ref once. Individual stop and system shutdown share this finish.
module system_termination {
  type Request = Idle | Individual | System
  pure val events = Set("leaf", "sibling", "parent", "user", "systemChild", "system", "root")
  pure val systemEvents = Set("systemChild", "system", "root")
  pure val allHooks = Set("hookA", "hookB")
  pure def predecessors(e: str): Set[str] =
    Map("parent" -> Set("leaf", "sibling"), "user" -> Set("parent"),
        "systemChild" -> Set("user"), "system" -> Set("systemChild"),
        "root" -> Set("system"), "leaf" -> Set(), "sibling" -> Set()).get(e)

  var requested: Request
  var log: List[str]
  var hooks: Set[str]
  // The hooks that have stopped.
  var dead: Set[str]
  var sgPhase: str
  val closed = log.indices().exists(i => log[i] == "closeRef")
  val hookRan = log.indices().exists(i => log[i] == "postStop")
  val userFinished = log.indices().exists(i => log[i] == "user")
  action init = all { requested' = Idle, log' = [], hooks' = Set(), dead' = Set(), sgPhase' = "active" }
  action request(r: Request): bool = all {
    requested == Idle, r != Idle,
    requested' = r, log' = log, hooks' = hooks, sgPhase' = sgPhase, dead' = dead,
  }
  action postStop = all {
    requested != Idle, not(hookRan),
    // An ordinary tell invokes the handler synchronously while the ref is open.
    log' = if (closed) log.append("postStop") else log.append("postStop").append("handler"),
    requested' = requested, hooks' = hooks, sgPhase' = sgPhase, dead' = dead,
  }
  action closeRef = all {
    requested != Idle, hookRan, not(closed),
    log' = log.append("closeRef"), requested' = requested, hooks' = hooks, sgPhase' = sgPhase, dead' = dead,
  }
  action registerHook(h: str): bool = all {
    sgPhase == "active",
    allHooks.contains(h), not(dead.contains(h)),
    hooks' = hooks.union(Set(h)), dead' = dead,
    sgPhase' = sgPhase, requested' = requested, log' = log,
  }
  action hookDieBeforeUser(h: str): bool = all {
    sgPhase == "active",
    hooks.contains(h),
    hooks' = hooks.exclude(Set(h)), dead' = dead.union(Set(h)),
    sgPhase' = sgPhase, requested' = requested, log' = log,
  }
  action enterSgTerminating = all {
    requested == System,
    userFinished,
    sgPhase == "active",
    sgPhase' = if (hooks.size() == 0) "stopped" else "terminating",
    hooks' = hooks, requested' = requested, log' = log, dead' = dead,
  }
  action hookFinish(h: str): bool = all {
    sgPhase == "terminating",
    hooks.contains(h),
    hooks' = hooks.exclude(Set(h)), dead' = dead,
    sgPhase' = sgPhase, requested' = requested, log' = log,
  }
  // ActorSystem.stop of a child of /system sends it StopChild. The system
  // guardian handles StopChild only in `receive`; while it waits for the hooks
  // (`terminating`) the message is unhandled and the child stays alive
  // (ActorRefProvider.scala:345-366).
  action stopSystemChild = all {
    sgPhase == "terminating",
    hooks' = hooks, sgPhase' = sgPhase, requested' = requested, log' = log, dead' = dead,
  }
  action completeSgHooks = all {
    sgPhase == "terminating",
    hooks.size() == 0,
    sgPhase' = "stopped",
    hooks' = hooks, requested' = requested, log' = log, dead' = dead,
  }
  action finish(e: str): bool = all {
    requested == System or (requested == Individual and e == "leaf"),
    e != "leaf" or closed,
    not(systemEvents.contains(e)) or sgPhase == "stopped",
    not(log.indices().exists(i => log[i] == e)),
    predecessors(e).forall(p => log.indices().exists(i => log[i] == p)),
    log' = log.append(e), requested' = requested, hooks' = hooks, sgPhase' = sgPhase, dead' = dead,
  }
  action step = any {
    request(Individual), request(System), postStop, closeRef,
    enterSgTerminating, stopSystemChild, completeSgHooks,
    nondet h = allHooks.oneOf()
    any { registerHook(h), hookDieBeforeUser(h), hookFinish(h) },
    nondet e = events.oneOf()
    finish(e),
  }
  val invariant = all {
    sgPhase == "active" or sgPhase == "terminating" or sgPhase == "stopped",
    sgPhase == "terminating" implies (requested == System and userFinished),
    sgPhase == "stopped" implies (requested == System and userFinished and hooks.size() == 0),
    hooks.forall(h => not(dead.contains(h))),
    log.indices().forall(i => all {
      requested != Idle,
      (0.to(i - 1)).forall(j => log[j] != log[i]),
      events.contains(log[i]) implies
        predecessors(log[i]).forall(p => (0.to(i - 1)).exists(j => log[j] == p)),
      systemEvents.contains(log[i]) implies (sgPhase == "stopped" and hooks.size() == 0),
      log[i] == "closeRef" implies (0.to(i - 1)).exists(j => log[j] == "handler"),
      log[i] == "handler" implies (i > 0 and log[i - 1] == "postStop"),
      log[i] == "leaf" implies (0.to(i - 1)).exists(j => log[j] == "closeRef"),
    }),
  }
  val pending = requested != Idle and log.length() == 0
  val complete = log.indices().exists(i => log[i] == "root")
  val individualComplete = requested == Individual and log == ["postStop", "handler", "closeRef", "leaf"]
  val siblingFirst = log.length() > 0 and log[0] == "sibling"
  run individualTest = init.then(request(Individual)).then(postStop).then(closeRef)
    .then(finish("leaf")).expect(individualComplete and invariant)
  run ordinaryTest = init.then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).expect(complete and invariant)
  run terminationHooksTest = init
    .then(registerHook("hookA")).then(registerHook("hookB"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(hookFinish("hookA")).then(hookFinish("hookB")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).expect(complete and invariant)
  run hookDiedBeforeUserTest = init
    .then(registerHook("hookA")).then(hookDieBeforeUser("hookA"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).expect(complete and invariant)
  run duplicateHookRegistrationTest = init
    .then(registerHook("hookA")).then(registerHook("hookA"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating)
    .then(hookFinish("hookA")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).expect(complete and invariant)
  run stopChildWhileWaitingTest = init
    .then(registerHook("hookA"))
    .then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(enterSgTerminating).then(stopSystemChild)
    .then(hookFinish("hookA")).then(completeSgHooks)
    .then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).expect(complete and invariant)
}
