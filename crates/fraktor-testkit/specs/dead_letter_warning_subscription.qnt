// FraktorSpec's TestEventListener subscription (Pekko v2.0.0,
// TestEventListener.scala:564-580). Actions observe the system at idle.
// The driver's stop checks that the unsubscriber removes the DeadLetter channel.
module dead_letter_warning_subscription {
  type Phase = BeforeStart | Listening | Stopped
  type Subscription = {
    phase: Phase,
    directSent: int,
    routedSent: int,
    directWarnings: int,
    routedWarnings: int,
    removed: bool,
  }

  var subscription: Subscription

  action init = subscription' = {
    phase: BeforeStart, directSent: 0, routedSent: 0,
    directWarnings: 0, routedWarnings: 0, removed: false,
  }

  action start = all {
    subscription.phase == BeforeStart,
    subscription' = { ...subscription, phase: Listening },
  }

  action publishDirect = all {
    subscription.phase == Listening,
    subscription.directSent < 3,
    subscription' = { ...subscription,
      directSent: subscription.directSent + 1,
      directWarnings: subscription.directWarnings + 1,
    },
  }

  action publishRouted = all {
    subscription.phase == Listening,
    subscription.routedSent < 3,
    subscription' = { ...subscription,
      routedSent: subscription.routedSent + 1,
      routedWarnings: subscription.routedWarnings + 1,
    },
  }

  action stop = all {
    subscription.phase == Listening,
    subscription' = { ...subscription, phase: Stopped, removed: true },
  }

  action publishAfterStop = all {
    subscription.phase == Stopped,
    subscription' = subscription,
  }

  action step = any { start, publishDirect, publishRouted, stop, publishAfterStop }

  val invariant = and {
    subscription.directWarnings == subscription.directSent,
    subscription.routedWarnings == subscription.routedSent,
    subscription.removed iff subscription.phase == Stopped,
  }

  val listening = subscription.phase == Listening
  val directObserved = subscription.directWarnings > 0
  val routedObserved = subscription.routedWarnings > 0
  val removed = subscription.removed

  run directAndRoutedBeforeStopTest = init.then(start).then(publishDirect).then(publishRouted)
    .then(stop).expect(removed and subscription.directWarnings == 1 and subscription.routedWarnings == 1)

  run noWarningAfterStopTest = init.then(start).then(stop).then(publishAfterStop)
    .expect(removed and subscription.directWarnings == 0 and subscription.routedWarnings == 0)
}
