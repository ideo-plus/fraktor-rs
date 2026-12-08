// SPDX-License-Identifier: Apache-2.0
//
// selection_incarnation: which incarnation a selection delivers to when the
// actor at a path is stopped and created again (Issues #1434, #1503 and
// #1306, Pekko v2.0.0 actor/ActorSelection.scala:180-262 and
// actor/dungeon/Children.scala:230-243).
//
// One path `/user/anchor` holds at most one incarnation at a time; each
// incarnation `k` creates a child `child` as it starts. Pekko's
// `deliverSelection` walks from the anchor's own cell, so a selection made
// by incarnation `k` (`context.actorSelection("child")`) reaches the child
// of `k` only while `k` lives; once `k` stopped, its cell has no children and
// the message goes to dead letters, even after a later incarnation took the
// path. `getSingleChild` splits a `#uid` off the element, so a string path
// `/user/anchor/child#<uid>` reaches the child only when its uid is the one
// named.
//
// `ActorSelection(anchorRef, path)` (#1306) anchors a selection at any
// handle, also one a caller kept after its incarnation stopped. Built from
// the handle of incarnation `k`, `"child"` walks from the cell of `k` as
// `context.actorSelection` does, `""` sends to `k` itself, and `".."` from
// the child of `k` goes to the parent that created it (`getParent`). Each
// reaches incarnation `k` only while `k` lives and dead letters after.
// Anchored at `/user/anchor/missing`, a path that resolved to no actor (an
// `EmptyLocalActorRef`), `".."` does not walk: the empty reference takes it
// as a dead letter (`ActorRef.scala` `EmptyLocalActorRef.specialHandle`).
//
// `delivered` is where the last send went: 0 for dead letters, `k` for the
// anchor or the child of incarnation `k`, -1 when the last action sent
// nothing. `named` is the incarnation the last send addressed by the uid a
// string path carried or by the handle of `k` it was anchored at, 0 when the
// last action was not such a send.
//
// A creation draws its identifier before it takes the path (#1952). When
// incarnation `k + 1` draws it on another thread before incarnation `k`
// creates its child, the child carries the larger identifier; `drewEarly`
// holds each such `k + 1`. `getParent` is the parent
// the child was created by (`ActorRef.scala:387`), so this changes nothing
// for `..`.
//
// Broken shapes before the fix: the walk looked children up by the anchor's
// path (#1434), the uid after `#` was dropped from an addressed path and
// kept in the name of a relative one (#1503), `..` from a stopped handle
// went to whatever lived at the parent's path (#1306), and then to the
// incarnation at the parent's path whose identifier was smaller than the
// child's (#1952). The `bug` actions deliver to whichever incarnation lives
// at the path, or for `bugIdOrderSendToParent` to the live one that drew
// its identifier before the child.
module selection_incarnation {
  pure val MAX_INCARNATIONS = 3

  var live: int
  var held: int
  var created: int
  var delivered: int
  var named: int
  var lastAction: str
  var drewEarly: Set[int]

  action init = all {
    live' = 0,
    held' = 0,
    created' = 0,
    delivered' = -1,
    named' = 0,
    lastAction' = "init",
    drewEarly' = Set(),
  }

  // A new incarnation takes the free path and creates its child.
  action spawn = all {
    live == 0,
    created < MAX_INCARNATIONS,
    live' = created + 1,
    created' = created + 1,
    held' = held,
    delivered' = -1,
    named' = 0,
    lastAction' = "spawn",
    drewEarly' = drewEarly,
  }

  // A new incarnation takes the free path, and the next one draws its
  // identifier on another thread before this one creates its child.
  action spawnDrawingNext = all {
    live == 0,
    created < MAX_INCARNATIONS,
    live' = created + 1,
    created' = created + 1,
    held' = held,
    delivered' = -1,
    named' = 0,
    lastAction' = "spawnDrawingNext",
    drewEarly' = drewEarly.union(Set(created + 2)),
  }

  // The live incarnation stops with its child, freeing the path.
  action stop = all {
    live > 0,
    live' = 0,
    created' = created,
    held' = held,
    delivered' = -1,
    named' = 0,
    lastAction' = "stop",
    drewEarly' = drewEarly,
  }

  // The live incarnation makes `context.actorSelection("child")` and hands
  // it out, replacing the selection held before.
  action makeSelection = all {
    live > 0,
    held' = live,
    live' = live,
    created' = created,
    delivered' = -1,
    named' = 0,
    lastAction' = "makeSelection",
    drewEarly' = drewEarly,
  }

  // `ActorSelection(<handle of k>, "child")`, made from outside, also after
  // `k` stopped, replacing the selection held before.
  action makeSelectionFromRef(k: int): bool = all {
    k > 0,
    k <= created,
    held' = k,
    live' = live,
    created' = created,
    delivered' = -1,
    named' = 0,
    lastAction' = "makeSelectionFromRef",
    drewEarly' = drewEarly,
  }

  action sendTo(target: int, uid: int, name: str): bool = all {
    live' = live,
    held' = held,
    created' = created,
    delivered' = target,
    named' = uid,
    lastAction' = name,
    drewEarly' = drewEarly,
  }

  // The held selection reaches the child of its own anchor while it lives.
  action sendHeld = all {
    held > 0,
    sendTo(if (held == live) held else 0, 0, "sendHeld"),
  }

  // `/user/anchor/child#<uid of the child of k>` reaches that child only.
  action sendByUid(k: int): bool = all {
    k <= created,
    sendTo(if (k == live) k else 0, k, "sendByUid"),
  }

  // `ActorSelection(<handle of k>, "")` sends to `k` itself.
  action sendDirect(k: int): bool = all {
    k > 0,
    k <= created,
    sendTo(if (k == live) k else 0, k, "sendDirect"),
  }

  // `ActorSelection(<handle of the child of k>, "..")` goes to `k`.
  action sendToParent(k: int): bool = all {
    k > 0,
    k <= created,
    sendTo(if (k == live) k else 0, k, "sendToParent"),
  }

  // `ActorSelection(<resolved /user/anchor/missing>, "..")`.
  action sendUpFromMissing = sendTo(0, 0, "sendUpFromMissing")

  action bugSendHeld = all {
    held > 0,
    sendTo(live, 0, "bugSendHeld"),
  }

  action bugSendByUid(k: int): bool = all {
    k <= created,
    sendTo(live, k, "bugSendByUid"),
  }

  action bugSendUpFromMissing = sendTo(live, 0, "bugSendUpFromMissing")

  action bugSendToParent(k: int): bool = all {
    k > 0,
    k <= created,
    sendTo(live, k, "bugSendToParent"),
  }

  // The live incarnation takes `..` from the child of `k` when it is `k`,
  // or when it drew its identifier before that child was created.
  action bugIdOrderSendToParent(k: int): bool = all {
    k > 0,
    k <= created,
    sendTo(if (k == live or (live == k + 1 and drewEarly.contains(live))) live else 0, k, "bugIdOrderSendToParent"),
  }

  action step = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, spawnDrawingNext, stop, makeSelection, makeSelectionFromRef(k), sendHeld, sendByUid(k), sendDirect(k), sendToParent(k), sendUpFromMissing }
  }

  action stepBugHeld = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, spawnDrawingNext, stop, makeSelection, makeSelectionFromRef(k), bugSendHeld, sendByUid(k), sendDirect(k), sendToParent(k), sendUpFromMissing }
  }

  action stepBugUid = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, spawnDrawingNext, stop, makeSelection, makeSelectionFromRef(k), sendHeld, bugSendByUid(k), sendDirect(k), sendToParent(k), sendUpFromMissing }
  }

  action stepBugMissing = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, spawnDrawingNext, stop, makeSelection, makeSelectionFromRef(k), sendHeld, sendByUid(k), sendDirect(k), sendToParent(k), bugSendUpFromMissing }
  }

  action stepBugIdOrder = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, spawnDrawingNext, stop, makeSelection, makeSelectionFromRef(k), sendHeld, sendByUid(k), sendDirect(k), bugIdOrderSendToParent(k), sendUpFromMissing }
  }

  action stepBugParent = {
    nondet k = 1.to(MAX_INCARNATIONS).oneOf()
    any { spawn, spawnDrawingNext, stop, makeSelection, makeSelectionFromRef(k), sendHeld, sendByUid(k), sendDirect(k), bugSendToParent(k), sendUpFromMissing }
  }

  // A send reaches no incarnation but the live one.
  val onlyTheLiveIncarnationReceives = delivered > 0 implies delivered == live

  // A held selection never reaches a child of another incarnation.
  val heldReachesItsOwnAnchor =
    (lastAction == "sendHeld" or lastAction == "bugSendHeld") and delivered > 0 implies delivered == held

  // A string path with a uid, or a selection anchored at the handle of an
  // incarnation, never reaches another incarnation.
  val uidReachesItsOwnIncarnation = named > 0 and delivered > 0 implies delivered == named

  // A selection anchored at a path that resolved to no actor reaches no one.
  val missingAnchorReachesNoOne =
    (lastAction == "sendUpFromMissing" or lastAction == "bugSendUpFromMissing") implies delivered <= 0

  val invariant = all {
    onlyTheLiveIncarnationReceives,
    missingAnchorReachesNoOne,
    heldReachesItsOwnAnchor,
    uidReachesItsOwnIncarnation,
    live <= created,
    held <= created,
  }

  // The stale selection of a stopped incarnation goes to dead letters after
  // a later incarnation took the path; its own selection reaches its child.
  run staleSelectionReachesDeadLettersTest =
    init
      .then(spawn)
      .then(makeSelection)
      .then(sendHeld)
      .expect(delivered == 1 and invariant)
      .then(stop)
      .then(spawn)
      .then(sendHeld)
      .expect(delivered == 0 and live == 2 and invariant)
      .then(makeSelection)
      .then(sendHeld)
      .expect(delivered == 2 and invariant)

  // The uid in the string path picks the incarnation.
  run uidNamesTheIncarnationTest =
    init
      .then(spawn)
      .then(stop)
      .then(spawn)
      .then(sendByUid(1))
      .expect(delivered == 0 and invariant)
      .then(sendByUid(2))
      .expect(delivered == 2 and invariant)

  // A selection built from the kept handle of a stopped incarnation reaches
  // dead letters after a later incarnation took the path, whether it walks
  // down, sends to the anchor itself or steps up from its child.
  run selectionFromAStoppedHandleReachesDeadLettersTest =
    init
      .then(spawn)
      .then(makeSelectionFromRef(1))
      .then(sendHeld)
      .expect(delivered == 1 and invariant)
      .then(sendDirect(1))
      .expect(delivered == 1 and invariant)
      .then(sendToParent(1))
      .expect(delivered == 1 and invariant)
      .then(stop)
      .then(spawn)
      .then(sendHeld)
      .expect(delivered == 0 and invariant)
      .then(makeSelectionFromRef(1))
      .then(sendHeld)
      .expect(delivered == 0 and invariant)
      .then(sendDirect(1))
      .expect(delivered == 0 and invariant)
      .then(sendToParent(1))
      .expect(delivered == 0 and invariant)
      .then(sendToParent(2))
      .expect(delivered == 2 and invariant)
      .then(sendUpFromMissing)
      .expect(delivered == 0 and invariant)

  // `..` from the child of a stopped incarnation goes to dead letters, also
  // when the later incarnation drew its identifier before that child.
  run parentDrawnBeforeTheChildIsNotItsParentTest =
    init
      .then(spawnDrawingNext)
      .then(sendToParent(1))
      .expect(delivered == 1 and invariant)
      .then(stop)
      .then(spawn)
      .then(sendToParent(1))
      .expect(delivered == 0 and live == 2 and drewEarly.contains(2) and invariant)
      .then(sendToParent(2))
      .expect(delivered == 2 and invariant)

  // Negative controls: the broken walk reaches the later incarnation.
  run bugHeldReachesTheLaterIncarnationTest =
    init
      .then(spawn)
      .then(makeSelection)
      .then(stop)
      .then(spawn)
      .then(bugSendHeld)
      .expect(delivered == 2 and held == 1 and not(heldReachesItsOwnAnchor))

  run bugUidReachesTheLaterIncarnationTest =
    init
      .then(spawn)
      .then(stop)
      .then(spawn)
      .then(bugSendByUid(1))
      .expect(delivered == 2 and live == 2 and not(uidReachesItsOwnIncarnation))

  run bugParentReachesTheLaterIncarnationTest =
    init
      .then(spawn)
      .then(stop)
      .then(spawn)
      .then(bugSendToParent(1))
      .expect(delivered == 2 and live == 2 and not(uidReachesItsOwnIncarnation))

  run bugIdOrderParentReachesTheEarlyDrawnIncarnationTest =
    init
      .then(spawnDrawingNext)
      .then(stop)
      .then(spawn)
      .then(bugIdOrderSendToParent(1))
      .expect(delivered == 2 and live == 2 and not(uidReachesItsOwnIncarnation))

  run bugMissingAnchorReachesTheLiveIncarnationTest =
    init
      .then(spawn)
      .then(bugSendUpFromMissing)
      .expect(delivered == 1 and not(missingAnchorReachesNoOne))
}
