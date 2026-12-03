// SPDX-License-Identifier: Apache-2.0
// Pekko v2.0.0: ActorRefProvider.scala:739-754 and Mailboxes.scala:157-200,314-321.
module router_mailbox_selection {
  import mailbox_queue_selection as selection from "./mailbox_selection"

  type Input = {
    name: str,
    pool: bool,
    mailbox: str,
    headNeedsControl: bool,
    routeeDispatcherNeedsControl: bool,
    routeeActorNeedsControl: bool,
  }

  type MailboxObservation = {
    mailboxCapacity: int,
    stashCapacity: int,
    delivered: List[str],
  }

  type Mode = Fixed | DropHeadMailbox | SkipHeadCheck | SkipRouteeDispatcherCheck | SkipRouteeActorCheck

  pure def request(name: str): Input = {
    name: name, pool: true, mailbox: "", headNeedsControl: false,
    routeeDispatcherNeedsControl: false, routeeActorNeedsControl: false,
  }

  pure val headDefault = { mailboxCapacity: 3, stashCapacity: 5, delivered: selection::fifo }
  pure val routeeDefault = { mailboxCapacity: 4, stashCapacity: 7, delivered: selection::priority }
  pure val sharedControl = { mailboxCapacity: 2, stashCapacity: 19, delivered: selection::boundedPriority }
  pure val sharedBounded = { ...sharedControl, delivered: selection::boundedFifo }

  // Each case gives the expected mailboxes in creation order. An empty list is a refusal.
  pure val cases = [
    ({ ...request("pool-shared-control"), mailbox: "bounded-control",
       routeeDispatcherNeedsControl: true, routeeActorNeedsControl: true }, [sharedControl, sharedControl]),
    ({ ...request("pool-shared-bounded"), mailbox: "bounded" }, [sharedBounded, sharedBounded]),
    (request("pool-without-mailbox"), [headDefault, routeeDefault]),
    ({ ...request("pool-stash-falls-back"), mailbox: "control-fallback" },
      [{ ...sharedControl, stashCapacity: 5 }, { ...sharedControl, stashCapacity: 7 }]),
    ({ ...request("pool-explicit-default-mailbox"), mailbox: "default", headNeedsControl: true },
      [{ ...sharedControl, stashCapacity: 5 }, { ...sharedControl, stashCapacity: 7 }]),
    ({ ...request("pool-head-dispatcher-rejects"), mailbox: "bounded", headNeedsControl: true }, []),
    ({ ...request("pool-routee-dispatcher-rejects"), mailbox: "bounded", routeeDispatcherNeedsControl: true }, []),
    ({ ...request("pool-routee-actor-rejects"), mailbox: "bounded", routeeActorNeedsControl: true }, []),
    ({ ...request("group-head-shared"), pool: false, mailbox: "bounded-control" }, [sharedControl]),
    ({ ...request("group-head-rejects"), pool: false, mailbox: "bounded", headNeedsControl: true }, []),
  ]

  pure def mailboxKind(mailbox: str): str =
    if (Set("control-fallback", "default").contains(mailbox)) "bounded-control" else mailbox

  pure def observeMailbox(queue: str, mailbox: str, dispatcherCapacity: int, dispatcherStash: int): MailboxObservation = {
    val capacity = if (mailbox == "") dispatcherCapacity else 2
    val stash = if (Set("bounded", "bounded-control").contains(mailbox)) 19 else dispatcherStash
    val delivered = if (capacity == 2) selection::delivery(queue)
      else if (queue == "bounded-control") selection::priority
      else selection::fifo
    { mailboxCapacity: capacity, stashCapacity: stash, delivered: delivered }
  }

  pure def createRouter(r: Input, mode: Mode): List[MailboxObservation] = {
    val headMailbox = if (mode == DropHeadMailbox) "" else r.mailbox
    val headQueue = selection::chooseQueue({
      ...selection::request(r.name),
      mailbox: mailboxKind(headMailbox),
      namedDispatcher: true,
      dispatcherKind: if (r.headNeedsControl) "bounded-control" else "bounded",
      dispatcherNeed: if (r.headNeedsControl) "bounded-control" else "",
    }, if (mode == SkipHeadCheck) selection::SkipExplicitDispatcherCheck else selection::Fixed)
    val routeeQueue = selection::chooseQueue({
      ...selection::request(r.name),
      mailbox: mailboxKind(r.mailbox),
      namedDispatcher: true,
      dispatcherKind: "bounded-control",
      dispatcherNeed: if (r.routeeDispatcherNeedsControl) "bounded-control" else "",
      actorNeed: if (r.routeeActorNeedsControl and mode != SkipRouteeActorCheck) "control" else "",
    }, if (mode == SkipRouteeDispatcherCheck) selection::SkipExplicitDispatcherCheck else selection::Fixed)
    val headObservation = observeMailbox(headQueue, headMailbox, 3, 5)
    if (headQueue == "missing") []
    else if (not(r.pool)) [headObservation]
    else if (routeeQueue == "missing") []
    else [headObservation, observeMailbox(routeeQueue, r.mailbox, 4, 7)]
  }

  var cursor: int
  var input: Input
  var observed: List[MailboxObservation]

  action init = all { cursor' = 0, input' = request(""), observed' = [] }

  action create(mode: Mode): bool = all {
    cursor < cases.length(),
    cursor' = cursor + 1,
    input' = cases.nth(cursor)._1,
    observed' = createRouter(cases.nth(cursor)._1, mode),
  }

  action step = create(Fixed)
  action withoutHeadMailbox = create(DropHeadMailbox)
  action withoutHeadCheck = create(SkipHeadCheck)
  action withoutRouteeDispatcherCheck = create(SkipRouteeDispatcherCheck)
  action withoutRouteeActorCheck = create(SkipRouteeActorCheck)

  val complete = cursor == cases.length()
  val invariant = if (cursor == 0) true else observed == cases.nth(cursor - 1)._2

  run selectsRouterMailboxesTest = init.then(cases.length().reps(_ => step.expect(invariant))).expect(complete)
}
