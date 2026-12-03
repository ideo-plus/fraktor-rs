// SPDX-License-Identifier: Apache-2.0
// Pekko v2.0.0: Mailboxes.scala:157-212 and reference.conf:703-731.
// Each step creates one actor from a fixed configuration and observes either
// rejection or delivery of first, control, and last. Bounded queues hold two.
module mailbox_selection {
  type Request = {
    name: str,
    mailbox: str,
    namedDispatcher: bool,
    dispatcherKind: str,
    actorNeed: str,
    dispatcherNeed: str,
    actorBinding: str,
    dispatcherBinding: str,
  }
  type Mode = Fixed | NoFallback | SkipExplicitDispatcherCheck

  pure def request(name: str): Request = {
    name: name, mailbox: "", namedDispatcher: false, dispatcherKind: "",
    actorNeed: "", dispatcherNeed: "", actorBinding: "", dispatcherBinding: "",
  }

  pure val fifo = ["first", "control", "last"]
  pure val boundedFifo = ["first", "control"]
  pure val priority = ["control", "first", "last"]
  pure val boundedPriority = ["control", "first"]
  pure val rejected = ["rejected"]

  pure val cases = [
    (request("default"), fifo),
    ({ ...request("explicit-mailbox"), mailbox: "control", namedDispatcher: true, dispatcherKind: "bounded" }, priority),
    ({ ...request("explicit-dispatcher"), namedDispatcher: true, dispatcherKind: "bounded-control",
       actorNeed: "bounded" }, boundedPriority),
    ({ ...request("actor-binding"), actorNeed: "control" }, priority),
    ({ ...request("both-needs"), actorNeed: "bounded", actorBinding: "bounded-control",
       dispatcherNeed: "control" }, boundedPriority),
    ({ ...request("fallback-incompatible"), actorNeed: "deque", dispatcherNeed: "bounded",
       dispatcherBinding: "bounded-deque" }, boundedFifo),
    ({ ...request("fallback-undefined"), actorNeed: "control", actorBinding: "missing",
       dispatcherNeed: "bounded", dispatcherBinding: "bounded-control" }, boundedPriority),
    ({ ...request("default-dispatcher-requirement"), dispatcherKind: "unbounded", dispatcherNeed: "bounded" }, boundedFifo),
    ({ ...request("missing-binding"), actorNeed: "unknown" }, rejected),
    ({ ...request("actor-mismatch"), mailbox: "unbounded", actorNeed: "deque" }, rejected),
    ({ ...request("dispatcher-mismatch"), mailbox: "unbounded-deque", actorNeed: "deque",
       dispatcherNeed: "bounded" }, rejected),
    ({ ...request("conflicting-requirements"), actorNeed: "deque", dispatcherNeed: "control" }, rejected),
  ]

  pure def boundQueue(need: str, override: str): str =
    if (override != "") override
    else if (need == "deque") "unbounded-deque"
    else if (Set("bounded", "control").contains(need)) need
    else "missing"

  pure def satisfies(queue: str, need: str): bool =
    need == ""
      or (need == "deque" and Set("unbounded-deque", "bounded-deque").contains(queue))
      or (need == "bounded" and Set("bounded", "bounded-deque", "bounded-control").contains(queue))
      or (need == "control" and Set("control", "bounded-control").contains(queue))

  pure def verified(queue: str, actor: str, dispatcher: str): str =
    if (queue == "missing" or not(satisfies(queue, actor) and satisfies(queue, dispatcher))) "missing"
    else queue

  pure def chooseQueue(r: Request, mode: Mode): str = {
    val explicit = if (r.mailbox != "") r.mailbox else if (r.namedDispatcher) r.dispatcherKind else ""
    val actorQueue = verified(boundQueue(r.actorNeed, r.actorBinding), r.actorNeed, r.dispatcherNeed)
    if (explicit != "") {
      val dispatcher = if (mode == SkipExplicitDispatcherCheck) "" else r.dispatcherNeed
      verified(explicit, r.actorNeed, dispatcher)
    } else if (r.actorNeed != "" and (actorQueue != "missing" or mode == NoFallback)) actorQueue
    else if (r.dispatcherNeed != "") verified(boundQueue(r.dispatcherNeed, r.dispatcherBinding), r.actorNeed, r.dispatcherNeed)
    else if (r.actorNeed != "") "missing"
    else "unbounded"
  }

  pure def delivery(queue: str): List[str] =
    if (queue == "missing") rejected
    else if (queue == "bounded-control") boundedPriority
    else if (queue == "control") priority
    else if (Set("bounded", "bounded-deque").contains(queue)) boundedFifo
    else fifo

  var cursor: int
  var input: Request
  var observed: List[str]

  action init = all { cursor' = 0, input' = request(""), observed' = [] }

  action create(mode: Mode): bool = all {
    cursor < cases.length(),
    input' = cases.nth(cursor)._1,
    observed' = delivery(chooseQueue(cases.nth(cursor)._1, mode)),
    cursor' = cursor + 1,
  }

  action step = create(Fixed)
  action withoutFallback = create(NoFallback)
  action withoutDispatcherCheck = create(SkipExplicitDispatcherCheck)

  val invariant = if (cursor == 0) true else observed == cases.nth(cursor - 1)._2
  val complete = cursor == cases.length()

  run selectsMailboxesTest = init.then(cases.length().reps(_ => step.expect(invariant))).expect(complete)
}
