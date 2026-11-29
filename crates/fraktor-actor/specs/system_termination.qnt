// Normal termination of initialized instances. Events denote completion.
// Each step abstracts one mailbox finish or one guardian transition.
module system_termination {
  pure val events = Set("leaf", "sibling", "parent", "user", "systemChild", "system", "root")
  pure def predecessors(e: str): Set[str] =
    Map("parent" -> Set("leaf", "sibling"), "user" -> Set("parent"),
        "systemChild" -> Set("user"), "system" -> Set("systemChild"),
        "root" -> Set("system"), "leaf" -> Set(), "sibling" -> Set()).get(e)

  var requested: bool
  var log: List[str]
  action init = all { requested' = false, log' = [] }
  action request = all { not(requested), requested' = true, log' = log }
  action finish(e: str): bool = all {
    requested, not(log.indices().exists(i => log[i] == e)),
    predecessors(e).forall(p => log.indices().exists(i => log[i] == p)),
    log' = log.append(e), requested' = requested,
  }
  action step = any { request, nondet e = events.oneOf()
                               finish(e) }
  val invariant = log.indices().forall(i => all {
    requested,
    (0.to(i - 1)).forall(j => log[j] != log[i]),
    predecessors(log[i]).forall(p => (0.to(i - 1)).exists(j => log[j] == p)),
  })
  val pending = requested and log.length() == 0
  val complete = log.length() == 7
  val siblingFirst = log.length() > 0 and log[0] == "sibling"
  run ordinaryTest = init.then(request).then(finish("leaf")).then(finish("sibling"))
    .then(finish("parent")).then(finish("user")).then(finish("systemChild"))
    .then(finish("system")).then(finish("root")).expect(complete and invariant)
}
