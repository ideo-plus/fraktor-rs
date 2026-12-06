// RoutedEndpoint (crates/fraktor-actor-kernel/src/kernel/routing/routed_endpoint.rs), #1365.
//
// A routed actor reference holds its router (the routing logic and the
// routees, both of which the user may write) behind a lock that guards only
// the pointer to the current router, as Pekko's `RoutedActorCell` holds it in
// a volatile field. A message is routed on a snapshot taken under the lock:
// the routing logic selects with the lock released, so it may send the same
// router another message, which is routed on the same thread. A change of
// the routees publishes a new router, and the router it replaces, which may
// hold the last reference to a user's routee, is dropped after the lock is
// released.
//
// The routing logic always selects one recording routee (`delivered` counts
// what it received). `routees` counts the user's routees the router holds;
// clearing them runs each one's drop.
module router_select_reentry {
  pure val MaxRoutees = 2

  var routees: int
  var delivered: int
  var dropped: int
  // Whether the last user code (a selection or a routee's drop) ran while
  // its caller held the lock.
  var holdsLock: bool
  // Whether the last selection sent the router another message.
  var nestedRouted: bool

  action init = all {
    routees' = 0,
    delivered' = 0,
    dropped' = 0,
    holdsLock' = false,
    nestedRouted' = false,
  }

  // A message is routed. When `reenter`, the selection sends the same router
  // one more message, which is selected (without sending again) and
  // delivered before the outer one.
  action route(reenter: bool): bool = all {
    holdsLock' = false,
    nestedRouted' = reenter,
    delivered' = delivered + (if (reenter) 2 else 1),
    routees' = routees,
    dropped' = dropped,
  }

  // A user's routee is added; nothing of the user's is dropped.
  action addRoutee: bool = all {
    routees < MaxRoutees,
    routees' = routees + 1,
    delivered' = delivered,
    dropped' = dropped,
    holdsLock' = holdsLock,
    nestedRouted' = nestedRouted,
  }

  // The routees are cleared, as a stopping router head clears them; the
  // router replaced held the last reference to each, so each one's drop runs.
  action clearRoutees: bool = all {
    routees > 0,
    holdsLock' = false,
    dropped' = dropped + routees,
    routees' = 0,
    delivered' = delivered,
    nestedRouted' = nestedRouted,
  }

  action step = {
    nondet reenter = Set(true, false).oneOf()
    any {
      route(reenter),
      addRoutee,
      clearRoutees,
    }
  }

  // User code never runs while its caller holds the lock.
  val noUserCodeUnderTheLock = not(holdsLock)
  // Every message sent, from outside or from a selection, is delivered.
  val nestedSendIsDelivered = nestedRouted implies delivered >= 2
  val invariant = noUserCodeUnderTheLock and nestedSendIsDelivered

  run aSelectionThatSendsAgainDeliversBothTest =
    init
      .then(route(true))
      .expect(delivered == 2 and nestedRouted and not(holdsLock))

  run clearingDropsEachRouteeTest =
    init
      .then(addRoutee)
      .then(addRoutee)
      .then(route(false))
      .then(clearRoutees)
      .expect(dropped == 2 and routees == 0 and delivered == 1 and not(holdsLock))
}
