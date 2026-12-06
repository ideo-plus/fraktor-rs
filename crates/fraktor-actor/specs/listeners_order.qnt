// SPDX-License-Identifier: Apache-2.0
//
// listeners_order: the order in which a broadcaster walks its listeners
// (Issue #1510, Pekko v2.0.0 routing/Listeners.scala:40-60).
//
// Pekko keeps the listeners in a `TreeSet[ActorRef]`. `Listen` adds a
// listener, `Deafen` removes it, and both `WithListeners` and `gossip` walk
// the set in the order of `ActorRef.compareTo` (actor/ActorRef.scala:127-131),
// whatever the order the listeners registered in. A listener that is already
// in the set is not added twice.
//
// Each listener is named by its rank under `ActorRef.compareTo`: listener `a`
// orders before listener `b` exactly when `a < b`. `walk` is the order in
// which `WithListeners` visits the listeners.
//
// Broken shape before #1510: `Subscribers` appended a new listener to the end
// of a `Vec`, so the walk followed the registration order.
module listeners_order {
  pure val LISTENERS = Set(0, 1, 2, 3, 4)

  var walk: List[int]
  var lastAction: str

  pure def holds(l: List[int], a: int): bool = l.indices().exists(i => l[i] == a)

  pure def insertInOrder(l: List[int], a: int): List[int] =
    l.select(x => x < a).append(a).concat(l.select(x => x > a))

  action init = all {
    walk' = [],
    lastAction' = "init",
  }

  // `Listen(a)`: the TreeSet keeps `a` at its place in the order.
  action listen(a: int): bool = all {
    walk' = if (holds(walk, a)) walk else insertInOrder(walk, a),
    lastAction' = "listen",
  }

  // `Deafen(a)`: the TreeSet drops `a`, if present.
  action deafen(a: int): bool = all {
    walk' = walk.select(x => x != a),
    lastAction' = "deafen",
  }

  // The broken shape: a new listener goes to the end of the walk.
  action bugListen(a: int): bool = all {
    walk' = if (holds(walk, a)) walk else walk.append(a),
    lastAction' = "bugListen",
  }

  action step = {
    nondet a = LISTENERS.oneOf()
    any { listen(a), deafen(a) }
  }

  action stepBugRegistrationOrder = {
    nondet a = LISTENERS.oneOf()
    any { bugListen(a), deafen(a) }
  }

  // The walk follows `ActorRef.compareTo` and visits each listener once.
  val walkFollowsTheOrder = walk.indices().forall(i => walk.indices().forall(j => i < j implies walk[i] < walk[j]))

  val invariant = walkFollowsTheOrder

  // Reachability witnesses.
  val sawListen = lastAction == "listen"
  val sawDeafen = lastAction == "deafen"
  val sawThreeListeners = walk.length() >= 3

  // Positive scenario: listeners that register against the order are walked
  // in the order, and a second `Listen` adds nothing.
  run listenersAreWalkedInTheOrderTest =
    init
      .then(listen(3))
      .then(listen(0))
      .then(listen(4))
      .then(listen(1))
      .then(listen(0))
      .expect(walk == [0, 1, 3, 4] and invariant)
      .then(deafen(3))
      .expect(walk == [0, 1, 4] and invariant)
      .then(listen(2))
      .expect(walk == [0, 1, 2, 4] and invariant)

  // Negative control: appending walks the listeners in registration order.
  run bugRegistrationOrderBreaksTheOrderTest =
    init
      .then(bugListen(3))
      .then(bugListen(0))
      .expect(walk == [3, 0] and not(invariant))

  // Registering in the order hides the broken shape.
  run bugRegistrationOrderInOrderIsUnseenTest =
    init
      .then(bugListen(0))
      .then(bugListen(1))
      .expect(walk == [0, 1] and invariant)
}
