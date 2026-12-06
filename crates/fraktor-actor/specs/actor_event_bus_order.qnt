// SPDX-License-Identifier: Apache-2.0
//
// actor_event_bus_order: the order in which an actor event bus delivers an
// event to the subscribers of its classifier (Issue #1554, Pekko v2.0.0
// event/EventBus.scala:279-300 and :395-400).
//
// `ManagedActorClassification` keeps a `Map[ActorRef, TreeSet[ActorRef]]` from
// each classifier actor to its subscribers. `subscribe` adds the subscriber to
// the classifier's set, `unsubscribe` removes it, and `publish` sends the
// event to the set with `refs.foreach { _ ! event }`, so the subscribers
// receive it in the order of `ActorRef.compareTo` (actor/ActorRef.scala:127-131),
// whatever the order of the subscriptions. A pair the set already holds is not
// added twice, and the sets of two classifiers do not affect each other.
//
// Each subscriber is named by its rank under `ActorRef.compareTo`.
//
// The delivery of one event to classifier `c` is kept as its recipients
// (`members` holds `(c, s)`) and the pairs it delivers in order (`before`
// holds `(c, x, y)` when `x` receives before `y`). A delivery that reaches
// each subscriber once is a strict total order on its recipients, and that
// order is exactly the set of such pairs, so the two variables say the same
// as the list of the delivery. The invariant that every pair runs up the
// rank says that the whole delivery is in rank order. The relation is kept
// instead of lists because Apalache checks sets of tuples much faster than
// the `select` and `concat` of lists (see listeners_order.qnt).
//
// Broken shape before #1554: the bus kept the pairs in a list in subscription
// order and `publish` delivered in that order.
module actor_event_bus_order {
  pure val CLASSIFIERS = Set(1, 2)
  pure val SUBSCRIBERS = Set(0, 1, 2, 3)

  var members: Set[(int, int)]
  var before: Set[(int, int, int)]
  var lastAction: str

  pure def recipients(m: Set[(int, int)], c: int): Set[int] = m.filter(p => p._1 == c).map(p => p._2)

  action init = all {
    members' = Set(),
    before' = Set(),
    lastAction' = "init",
  }

  // `subscribe(s, c)`: the classifier's TreeSet keeps `s` at its place.
  action subscribe(s: int, c: int): bool = all {
    members' = members.union(Set((c, s))),
    before' = if (members.contains((c, s))) before
      else
        val held = recipients(members, c)
        before.union(held.filter(x => x < s).map(x => (c, x, s))).union(held.filter(x => x > s).map(x => (c, s, x))),
    lastAction' = "subscribe",
  }

  // `unsubscribe(s, c)`: the classifier's TreeSet drops `s`, if present.
  action unsubscribe(s: int, c: int): bool = all {
    members' = members.exclude(Set((c, s))),
    before' = before.filter(p => not(p._1 == c and (p._2 == s or p._3 == s))),
    lastAction' = "unsubscribe",
  }

  // The broken shape: a new pair goes to the end of the classifier's delivery.
  action bugSubscribe(s: int, c: int): bool = all {
    members' = members.union(Set((c, s))),
    before' = if (members.contains((c, s))) before else before.union(recipients(members, c).map(x => (c, x, s))),
    lastAction' = "bugSubscribe",
  }

  action step = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CLASSIFIERS.oneOf()
    any { subscribe(s, c), unsubscribe(s, c) }
  }

  action stepBugSubscriptionOrder = {
    nondet s = SUBSCRIBERS.oneOf()
    nondet c = CLASSIFIERS.oneOf()
    any { bugSubscribe(s, c), unsubscribe(s, c) }
  }

  // Each classifier delivers in the order of `ActorRef.compareTo`.
  val publishFollowsTheOrder = before.forall(p => p._2 < p._3)

  val invariant = publishFollowsTheOrder

  // Reachability witnesses.
  val sawSubscribe = lastAction == "subscribe"
  val sawUnsubscribe = lastAction == "unsubscribe"
  val sawTwoClassifiersInUse = CLASSIFIERS.forall(c => recipients(members, c).size() >= 2)

  // Positive scenario: subscriptions against the order are delivered in the
  // order, a second subscription adds nothing, and the two classifiers keep
  // their own sets.
  run publishIsInTheOrderTest =
    init
      .then(subscribe(3, 1))
      .then(subscribe(0, 1))
      .then(subscribe(2, 1))
      .then(subscribe(0, 1))
      .then(subscribe(1, 2))
      .expect(
        members == Set((1, 0), (1, 2), (1, 3), (2, 1))
          and before == Set((1, 0, 2), (1, 0, 3), (1, 2, 3))
          and invariant
      )
      .then(unsubscribe(2, 1))
      .then(subscribe(1, 1))
      .expect(
        members == Set((1, 0), (1, 1), (1, 3), (2, 1))
          and before == Set((1, 0, 1), (1, 0, 3), (1, 1, 3))
          and invariant
      )

  // Negative control: appending delivers in subscription order.
  run bugSubscriptionOrderBreaksTheOrderTest =
    init
      .then(bugSubscribe(3, 1))
      .then(bugSubscribe(0, 1))
      .expect(before == Set((1, 3, 0)) and not(invariant))

  // Subscribing in the order hides the broken shape.
  run bugSubscriptionOrderInOrderIsUnseenTest =
    init
      .then(bugSubscribe(0, 1))
      .then(bugSubscribe(1, 1))
      .expect(before == Set((1, 0, 1)) and invariant)
}
