// SPDX-License-Identifier: Apache-2.0
//
// debug_subscriber_failure: what a failing subscriber of an actor's Debug
// records does to that actor and to the system (Issue #1515, Pekko v2.0.0
// actor/ActorCell.scala:747-750).
//
// Pekko's actor cell publishes its log events through `ActorCell.publish`,
// which drops what the event stream throws ("logging is not the main
// purpose, and if it fails there's nothing we can do"). A FunctionRef runs
// its function on the publishing thread (actor/ActorRef.scala:868-873), so
// a subscriber that throws reaches `publish`, which drops it: the actor
// that logged goes on, and nothing reaches the thread that drives it. The
// records are `received AutoReceiveMessage` (ActorCell.scala:589) and the
// lifecycle ones, `stopping` and `stopped` among them
// (dungeon/FaultHandling.scala:206 and :271).
//
// One actor runs on a system with autoreceive and lifecycle debug on.
// `failing` says whether a subscriber that fails on each Debug of that
// actor is subscribed. `identify` sends it an Identify and counts the
// ActorIdentity it answers in `identified`; `stop` stops it, and `running`
// is whether its termination has not been seen. `escaped` is whether a
// failure reached the caller that drives the system.
//
// Broken shape before #1515: the executor published the Debug outside the
// failure catcher, so the subscriber's failure unwound to the caller that
// drives the system and made the system fatal. The Identify that logged the
// record went unanswered, and the actor did not finish its stop.
module debug_subscriber_failure {
  var failing: bool
  var running: bool
  var escaped: bool
  var identified: int
  var lastAction: str

  action initWith(f: bool): bool = all {
    failing' = f,
    running' = true,
    escaped' = false,
    identified' = 0,
    lastAction' = "init",
  }

  action init = {
    nondet failing0 = Set(true, false).oneOf()
    initWith(failing0)
  }

  // The actor logs the Identify, a failing subscriber's failure is dropped,
  // and the actor answers.
  action identify: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = running,
    escaped' = escaped,
    identified' = identified + 1,
    lastAction' = "identify",
  }

  // The actor logs `stopping` and `stopped` and stops.
  action stop: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = false,
    escaped' = escaped,
    identified' = identified,
    lastAction' = "stop",
  }

  // Nothing happens: keeps a trace going once the actor stopped or the
  // system failed.
  action idle: bool = all {
    failing' = failing,
    running' = running,
    escaped' = escaped,
    identified' = identified,
    lastAction' = "idle",
  }

  // The broken shape: a failing subscriber's failure unwinds to the caller
  // before the actor answers.
  action bugIdentify: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = running,
    escaped' = failing,
    identified' = if (failing) identified else identified + 1,
    lastAction' = "bugIdentify",
  }

  // The broken shape: a failing subscriber's failure on `stopping` unwinds
  // to the caller before the actor stops.
  action bugStop: bool = all {
    running,
    not(escaped),
    failing' = failing,
    running' = failing,
    escaped' = failing,
    identified' = identified,
    lastAction' = "bugStop",
  }

  action step = any { identify, stop, idle }

  action stepBugUncaught = any { bugIdentify, bugStop, idle }

  // No failure of a Debug subscriber reaches the caller that drives the
  // system.
  val noEscape = not(escaped)

  val invariant = noEscape

  // Reachability witnesses.
  val sawIdentify = lastAction == "identify"
  val sawStop = lastAction == "stop"
  val sawFailingStop = failing and not(running) and not(escaped)

  // Positive scenario: with a failing subscriber, the actor answers each
  // Identify and stops, and nothing escapes.
  run failingSubscriberIsDroppedTest =
    initWith(true)
      .then(identify)
      .then(identify)
      .expect(identified == 2 and running and invariant)
      .then(stop)
      .expect(not(running) and invariant)

  // Negative control: the uncaught failure escapes on the first Identify,
  // which goes unanswered.
  run bugUncaughtIdentifyEscapesTest =
    initWith(true)
      .then(bugIdentify)
      .expect(escaped and identified == 0 and not(invariant))

  // Negative control: the uncaught failure escapes on `stopping`, and the
  // actor does not finish its stop.
  run bugUncaughtStopEscapesTest =
    initWith(true)
      .then(bugStop)
      .expect(escaped and running and not(invariant))

  // Without a failing subscriber the broken shape is not seen.
  run bugUncaughtWithoutFailureTest =
    initWith(false)
      .then(bugIdentify)
      .then(bugStop)
      .expect(identified == 1 and not(running) and invariant)
}
