// One initialized leaf owns a live function ref. Its postStop records entry
// and tells the ref once. Individual stop and system shutdown share this finish.
module system_termination {
  type Request = Idle | Individual | System
  pure val events = Set("leaf", "sibling", "parent", "user", "systemChild", "system", "root")
  pure def predecessors(e: str): Set[str] =
    Map("parent" -> Set("leaf", "sibling"), "user" -> Set("parent"),
        "systemChild" -> Set("user"), "system" -> Set("systemChild"),
        "root" -> Set("system"), "leaf" -> Set(), "sibling" -> Set()).get(e)

  var requested: Request
  var log: List[str]
  val closed = log.indices().exists(i => log[i] == "closeRef")
  val hookRan = log.indices().exists(i => log[i] == "postStop")
  action init = all { requested' = Idle, log' = [] }
  action request(r: Request): bool = all { requested == Idle, r != Idle, requested' = r, log' = log }
  action postStop = all {
    requested != Idle, not(hookRan),
    // An ordinary tell invokes the handler synchronously while the ref is open.
    log' = if (closed) log.append("postStop") else log.append("postStop").append("handler"),
    requested' = requested,
  }
  action closeRef = all {
    requested != Idle, hookRan, not(closed),
    log' = log.append("closeRef"), requested' = requested,
  }
  action finish(e: str): bool = all {
    requested == System or (requested == Individual and e == "leaf"),
    e != "leaf" or closed,
    not(log.indices().exists(i => log[i] == e)),
    predecessors(e).forall(p => log.indices().exists(i => log[i] == p)),
    log' = log.append(e), requested' = requested,
  }
  action step = any {
    request(Individual), request(System), postStop, closeRef,
    nondet e = events.oneOf()
    finish(e),
  }
  val invariant = log.indices().forall(i => all {
    requested != Idle,
    (0.to(i - 1)).forall(j => log[j] != log[i]),
    events.contains(log[i]) implies
      predecessors(log[i]).forall(p => (0.to(i - 1)).exists(j => log[j] == p)),
    log[i] == "closeRef" implies (0.to(i - 1)).exists(j => log[j] == "handler"),
    log[i] == "handler" implies (i > 0 and log[i - 1] == "postStop"),
    log[i] == "leaf" implies (0.to(i - 1)).exists(j => log[j] == "closeRef"),
  })
  val pending = requested != Idle and log.length() == 0
  val complete = log.indices().exists(i => log[i] == "root")
  val individualComplete = requested == Individual and log == ["postStop", "handler", "closeRef", "leaf"]
  val siblingFirst = log.length() > 0 and log[0] == "sibling"
  run individualTest = init.then(request(Individual)).then(postStop).then(closeRef)
    .then(finish("leaf")).expect(individualComplete and invariant)
  run ordinaryTest = init.then(request(System)).then(postStop).then(closeRef)
    .then(finish("leaf")).then(finish("sibling")).then(finish("parent"))
    .then(finish("user")).then(finish("systemChild")).then(finish("system"))
    .then(finish("root")).expect(complete and invariant)
}
