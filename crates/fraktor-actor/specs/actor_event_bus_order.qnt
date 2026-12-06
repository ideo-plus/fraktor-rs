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
// Each subscriber is named by its rank under `ActorRef.compareTo`. `walks`
// maps each classifier to the order in which `publish` delivers to its
// subscribers.
//
// Broken shape before #1554: the bus kept the pairs in a list in subscription
// order and `publish` delivered in that order.
module actor_event_bus_order {
  pure val CLASSIFIERS = Set(1, 2)
  pure val SUBSCRIBERS = Set(0, 1, 2, 3)

  var walks: int -> List[int]
  var lastAction: str

  pure def holds(l: List[int], s: int): bool = l.indices().exists(i => l[i] == s)

  pure def insertInOrder(l: List[int], s: int): List[int] =
    l.select(x => x < s).append(s).concat(l.select(x => x > s))

  action init = all {
    walks' = CLASSIFIERS.mapBy(_ => []),
    lastAction' = "init",
  }

  // `subscribe(s, c)`: the classifier's TreeSet keeps `s` at its place.
  action subscribe(s: int, c: int): bool = all {
    walks' = walks.set(c, if (holds(walks.get(c), s)) walks.get(c) else insertInOrder(walks.get(c), s)),
    lastAction' = "subscribe",
  }

  // `unsubscribe(s, c)`: the classifier's TreeSet drops `s`, if present.
  action unsubscribe(s: int, c: int): bool = all {
    walks' = walks.set(c, walks.get(c).select(x => x != s)),
    lastAction' = "unsubscribe",
  }

  // The broken shape: a new pair goes to the end of the classifier's walk.
  action bugSubscribe(s: int, c: int): bool = all {
    walks' = walks.set(c, if (holds(walks.get(c), s)) walks.get(c) else walks.get(c).append(s)),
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

  pure def inOrder(l: List[int]): bool = l.indices().forall(i => l.indices().forall(j => i < j implies l[i] < l[j]))

  // Each classifier delivers in the order of `ActorRef.compareTo` and to each
  // subscriber once.
  val publishFollowsTheOrder = CLASSIFIERS.forall(c => inOrder(walks.get(c)))

  val invariant = publishFollowsTheOrder

  // Reachability witnesses.
  val sawSubscribe = lastAction == "subscribe"
  val sawUnsubscribe = lastAction == "unsubscribe"
  val sawTwoClassifiersInUse = CLASSIFIERS.forall(c => walks.get(c).length() >= 2)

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
      .expect(walks.get(1) == [0, 2, 3] and walks.get(2) == [1] and invariant)
      .then(unsubscribe(2, 1))
      .then(subscribe(1, 1))
      .expect(walks.get(1) == [0, 1, 3] and walks.get(2) == [1] and invariant)

  // Negative control: appending delivers in subscription order.
  run bugSubscriptionOrderBreaksTheOrderTest =
    init
      .then(bugSubscribe(3, 1))
      .then(bugSubscribe(0, 1))
      .expect(walks.get(1) == [3, 0] and not(invariant))

  // Subscribing in the order hides the broken shape.
  run bugSubscriptionOrderInOrderIsUnseenTest =
    init
      .then(bugSubscribe(0, 1))
      .then(bugSubscribe(1, 1))
      .expect(walks.get(1) == [0, 1] and invariant)
}
