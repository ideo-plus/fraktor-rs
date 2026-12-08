// SPDX-License-Identifier: Apache-2.0
// The typed timers of an actor on the actor system (#1967), from Pekko v2.0.0
// only:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala`
//   (`startTimer`, `cancel`, `cancelAll`, `interceptTimerMsg`)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala`
//   (`handleMessage` asks `interceptTimerMsg`; `postStop` calls `cancelAllTimers`)
//
// Each start of a key takes a new generation and cancels the key's previous
// reservation; a reservation that fires puts a TimerMsg of its generation in
// the mailbox; the actor hands the behavior the timer's message only while the
// key still names that generation, and drops a single timer once handed over.
// A TimerMsg a cancelled or replaced timer left in the mailbox is dropped.
//
// Scope & check size: two keys ("A", "B"), bounded by `max_steps` in
// `quint-verify/actor_timers_real_system.json`. Not modeled: the scheduler's
// clock (a fire is one step), restarts (the typed module has no
// `Behaviors.supervise` yet).
module actor_timers_real_system {
  pure val Keys = Set("A", "B")
  pure val MaxStarts = 4

  type Entry = { key: str, generation: int }

  // The active timers: key -> generation (0 = none), and whether they repeat.
  var active: str -> int
  var repeating: str -> bool
  // The live reservations of the scheduler: key -> generation (0 = none).
  var reserved: str -> int
  var nextGeneration: int
  var mailbox: List[Entry]
  var delivered: List[Entry]
  var cancelledGenerations: Set[int]
  // Set when a TimerMsg of a cancelled generation reaches the behavior.
  var staleDelivered: bool
  var alive: bool

  action init = all {
    active' = Keys.mapBy(_ => 0),
    repeating' = Keys.mapBy(_ => false),
    reserved' = Keys.mapBy(_ => 0),
    nextGeneration' = 1,
    mailbox' = [],
    delivered' = [],
    cancelledGenerations' = Set(),
    staleDelivered' = false,
    alive' = true,
  }

  pure def retire(cancelled: Set[int], generation: int): Set[int] =
    if (generation == 0) cancelled else cancelled.union(Set(generation))

  // `startSingleTimer` / `startTimerWithFixedDelay`: cancels the key's timer,
  // then reserves the new generation.
  action start(key: str, repeat: bool): bool = all {
    alive,
    nextGeneration <= MaxStarts,
    active' = active.set(key, nextGeneration),
    repeating' = repeating.set(key, repeat),
    reserved' = reserved.set(key, nextGeneration),
    nextGeneration' = nextGeneration + 1,
    cancelledGenerations' = retire(cancelledGenerations, active.get(key)),
    mailbox' = mailbox,
    delivered' = delivered,
    staleDelivered' = staleDelivered,
    alive' = alive,
  }

  // The scheduler runs the key's reservation: a TimerMsg goes to the mailbox.
  // A single reservation runs once.
  action fire(key: str): bool = all {
    reserved.get(key) != 0,
    mailbox' = mailbox.append({ key: key, generation: reserved.get(key) }),
    reserved' = if (repeating.get(key)) reserved else reserved.set(key, 0),
    active' = active,
    repeating' = repeating,
    nextGeneration' = nextGeneration,
    delivered' = delivered,
    cancelledGenerations' = cancelledGenerations,
    staleDelivered' = staleDelivered,
    alive' = alive,
  }

  // `cancel(key)`.
  action cancel(key: str): bool = all {
    alive,
    active.get(key) != 0,
    active' = active.set(key, 0),
    reserved' = reserved.set(key, 0),
    cancelledGenerations' = retire(cancelledGenerations, active.get(key)),
    repeating' = repeating,
    nextGeneration' = nextGeneration,
    mailbox' = mailbox,
    delivered' = delivered,
    staleDelivered' = staleDelivered,
    alive' = alive,
  }

  // The actor takes the next TimerMsg: `interceptTimerMsg`.
  action receive: bool = all {
    alive,
    mailbox.length() > 0,
    val entry = mailbox.head()
    val current = active.get(entry.key) == entry.generation
    all {
      mailbox' = mailbox.tail(),
      delivered' = if (current) delivered.append(entry) else delivered,
      staleDelivered' = (staleDelivered or (current and (active.get(entry.key) != entry.generation or cancelledGenerations.contains(entry.generation)))),
      active' = if (current and not(repeating.get(entry.key))) active.set(entry.key, 0) else active,
      reserved' = reserved,
      repeating' = repeating,
      nextGeneration' = nextGeneration,
      cancelledGenerations' = cancelledGenerations,
      alive' = alive,
    },
  }

  // The actor stops: `postStop` cancels every timer.
  action stop: bool = all {
    alive,
    alive' = false,
    active' = Keys.mapBy(_ => 0),
    reserved' = Keys.mapBy(_ => 0),
    cancelledGenerations' = Keys.fold(cancelledGenerations, (acc, k) => retire(acc, active.get(k))),
    repeating' = repeating,
    nextGeneration' = nextGeneration,
    mailbox' = mailbox,
    delivered' = delivered,
    staleDelivered' = staleDelivered,
  }

  // A stopped actor takes no more steps; this keeps a state after `stop`.
  action idle: bool = all {
    not(alive),
    active' = active,
    repeating' = repeating,
    reserved' = reserved,
    nextGeneration' = nextGeneration,
    mailbox' = mailbox,
    delivered' = delivered,
    cancelledGenerations' = cancelledGenerations,
    staleDelivered' = staleDelivered,
    alive' = alive,
  }

  action step = any {
    nondet key = Keys.oneOf()
    nondet repeat = Set(true, false).oneOf()
    start(key, repeat),
    nondet key = Keys.oneOf()
    fire(key),
    nondet key = Keys.oneOf()
    cancel(key),
    receive,
    stop,
    idle,
  }

  // No TimerMsg of a cancelled or replaced timer reaches the behavior.
  val noStaleDelivery: bool = not(staleDelivered)
  // A key's reservation, when live, is of the key's active generation.
  val reservationsMatchActive: bool = Keys.forall(k => reserved.get(k) == 0 or reserved.get(k) == active.get(k))
  // A stopped actor has no active timer and no live reservation.
  val stoppedHoldsNothing: bool = alive or Keys.forall(k => active.get(k) == 0 and reserved.get(k) == 0)

  val invariant: bool = all { noStaleDelivery, reservationsMatchActive, stoppedHoldsNothing }

  run singleFiresOnceTest =
    init
      .then(start("A", false))
      .then(fire("A"))
      .then(receive)
      .expect(delivered == [{ key: "A", generation: 1 }] and active.get("A") == 0 and invariant)

  run replaceDiscardsStaleTest =
    init
      .then(start("A", true))
      .then(fire("A"))
      .then(start("A", true))
      .then(receive)
      .then(fire("A"))
      .then(receive)
      .expect(delivered == [{ key: "A", generation: 2 }] and invariant)

  run cancelDiscardsEnqueuedTest =
    init
      .then(start("A", true))
      .then(fire("A"))
      .then(cancel("A"))
      .then(receive)
      .expect(delivered == [] and active.get("A") == 0 and invariant)

  run stopCancelsEveryTimerTest =
    init
      .then(start("A", true))
      .then(start("B", false))
      .then(stop)
      .expect(Keys.forall(k => reserved.get(k) == 0) and invariant)
}
