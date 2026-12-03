// SPDX-License-Identifier: Apache-2.0
// Pekko v2.0.0: Mailboxes.scala:157-212 and reference.conf:703-731.
// The control-aware traits inherit multiple consumer semantics (Mailbox.scala:538,897,918-923).
module mailbox_queue_selection {
  type Request = {
    name: str,
    mailbox: str,
    namedDispatcher: bool,
    balancing: bool,
    dispatcherKind: str,
    actorNeed: str,
    dispatcherNeed: str,
    actorBinding: str,
    dispatcherBinding: str,
  }
  type Mode = Fixed | NoFallback | SkipExplicitDispatcherCheck | RejectBalancingControl

  pure def request(name: str): Request = {
    name: name, mailbox: "", namedDispatcher: false, balancing: false, dispatcherKind: "",
    actorNeed: "", dispatcherNeed: "", actorBinding: "", dispatcherBinding: "",
  }

  pure val fifo = ["first", "control", "last"]
  pure val boundedFifo = ["first", "control"]
  pure val priority = ["control", "first", "last"]
  pure val boundedPriority = ["control", "first"]
  pure val rejected = ["rejected"]
  pure val controlRequirements = Set("control", "unbounded-control", "bounded-control")

  pure def boundQueue(need: str, override: str): str =
    if (override != "") override
    else if (need == "deque") "unbounded-deque"
    else if (need == "unbounded-control") "control"
    else if (need == "multiple-consumer") "unbounded"
    else if (Set("bounded", "control", "bounded-control").contains(need)) need
    else "missing"

  pure def satisfies(queue: str, need: str): bool =
    need == "" or need == "multiple-consumer"
      or (need == "deque" and Set("unbounded-deque", "bounded-deque").contains(queue))
      or (need == "bounded" and Set("bounded", "bounded-deque", "bounded-control").contains(queue))
      or (need == "control" and Set("control", "bounded-control").contains(queue))
      or (need == "unbounded-control" and queue == "control")
      or (need == "bounded-control" and queue == "bounded-control")

  pure def verified(queue: str, actor: str, dispatcher: str): str =
    if (queue == "missing" or not(satisfies(queue, actor) and satisfies(queue, dispatcher))) "missing"
    else queue

  pure def chooseQueue(r: Request, mode: Mode): str = {
    val explicit = if (r.mailbox != "") r.mailbox else if (r.namedDispatcher) r.dispatcherKind else ""
    val dispatcher = if (r.balancing and r.dispatcherNeed == "") "multiple-consumer" else r.dispatcherNeed
    val canBalance = dispatcher == "multiple-consumer"
      or (mode != RejectBalancingControl and controlRequirements.contains(dispatcher))
    val actorQueue = verified(boundQueue(r.actorNeed, r.actorBinding), r.actorNeed, dispatcher)
    if (r.balancing and not(canBalance)) "missing"
    else if (explicit != "") {
      val required = if (mode == SkipExplicitDispatcherCheck) "" else dispatcher
      verified(explicit, r.actorNeed, required)
    } else if (r.actorNeed != "" and (actorQueue != "missing" or mode == NoFallback)) actorQueue
    else if (dispatcher != "") verified(boundQueue(dispatcher, r.dispatcherBinding), r.actorNeed, dispatcher)
    else if (r.actorNeed != "") "missing"
    else "unbounded"
  }

  pure def delivery(queue: str): List[str] =
    if (queue == "missing") rejected
    else if (queue == "bounded-control") boundedPriority
    else if (queue == "control") priority
    else if (Set("bounded", "bounded-deque").contains(queue)) boundedFifo
    else fifo
}

// Each step creates one actor from a fixed configuration and observes either
// rejection or delivery of first, control, and last. Bounded queues hold two.
module mailbox_selection {
  import mailbox_queue_selection.*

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
    ({ ...request("balancing-control"), namedDispatcher: true, balancing: true, dispatcherNeed: "control" }, priority),
    ({ ...request("balancing-unbounded-control"), namedDispatcher: true, balancing: true,
       dispatcherNeed: "unbounded-control" }, priority),
    ({ ...request("balancing-bounded-control"), namedDispatcher: true, balancing: true,
       dispatcherNeed: "bounded-control" }, boundedPriority),
    ({ ...request("balancing-incompatible-need"), namedDispatcher: true, balancing: true,
       dispatcherNeed: "bounded" }, rejected),
  ]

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
  action withoutBalancingControl = create(RejectBalancingControl)

  val invariant = if (cursor == 0) true else observed == cases.nth(cursor - 1)._2
  val complete = cursor == cases.length()

  run selectsMailboxesTest = init.then(cases.length().reps(_ => step.expect(invariant))).expect(complete)
}
