// SPDX-License-Identifier: Apache-2.0
// Execution permit acquisition for pooled tickets run on an inline execution
// context (#1630; crates/fraktor-actor-kernel-domain/src/executor/permit_acquire_decision.rs,
// crates/fraktor-actor-kernel/src/kernel/executor/gated_executor.rs,
// crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs).
//
// When system B's default dispatcher runs on an inline execution context
// (`InlineTaskExecutor`), an actor in pooled system A sending `tell` to an
// actor in B executes B's ticket on A's thread. While another dispatcher of B
// holds B's permit, A's thread holds A's waiting permit, so W1 forbids waiting
// on B's permit. Instead of refusing (panicking with `already borrowed`),
// `PermitAcquireDecision::decide` chooses `DEFER`, parking the ticket on B's
// pool until B's permit is released and the holder hands parked tickets over.
module inline_ticket_permit {
  pure val THREADS = Set(1, 2)
  pure val SYSTEMS = Set(1, 2)

  // Outcomes of `decidePermitAcquire` (1:1 with `PermitAcquireDecision`).
  pure val REUSE = 1
  pure val TAKE = 2
  pure val WAIT = 3
  pure val DEFER = 4
  pure val REFUSE = 5

  // Pure decision function translated 1:1 to Rust (`PermitAcquireDecision::decide`)
  // and Lean 4 (`PermitAcquire.Spec.decidePermitAcquire`).
  pure def decidePermitAcquire(
    sameContextHolds: bool,
    permitFree: bool,
    systemWaits: bool,
    callerCanWait: bool,
    mayDefer: bool
  ): int =
    if (sameContextHolds) REUSE
    else if (permitFree) TAKE
    else if (systemWaits)
      if (callerCanWait) WAIT
      else if (mayDefer) DEFER
      else REFUSE
    else REFUSE

  var pooled: Set[int]
  var owner: int -> int
  var waiting: int -> int
  var deferred: int -> bool
  var delivered: int
  var last: int
  var ticketRefused: bool
  var obs: str

  def holdsAWaitedPermit(t: int): bool =
    SYSTEMS.exists(s => pooled.contains(s) and owner.get(s) == t)

  action initWith(pool: Set[int]): bool = all {
    pooled' = pool,
    owner' = SYSTEMS.mapBy(_ => 0),
    waiting' = THREADS.mapBy(_ => 0),
    deferred' = SYSTEMS.mapBy(_ => false),
    delivered' = 0,
    last' = 0,
    ticketRefused' = false,
    obs' = "init",
  }

  action init = initWith(Set(1, 2))

  // Thread `t` acquires the free permit of system `s`.
  action acquire(t: int, s: int): bool = all {
    waiting.get(t) == 0,
    owner.get(s) == 0,
    owner' = owner.set(s, t),
    pooled' = pooled,
    waiting' = waiting,
    deferred' = deferred,
    delivered' = delivered,
    last' = TAKE,
    ticketRefused' = ticketRefused,
    obs' = "acquire",
  }

  // Thread `t` releases the permit of system `s` it currently holds.
  action release(t: int, s: int): bool = all {
    owner.get(s) == t,
    owner' = owner.set(s, 0),
    pooled' = pooled,
    waiting' = THREADS.mapBy(u => if (waiting.get(u) == s) 0 else waiting.get(u)),
    deferred' = deferred,
    delivered' = delivered,
    last' = 0,
    ticketRefused' = ticketRefused,
    obs' = "release",
  }

  // A pooled ticket for `s` runs inline on thread `t`.
  action ticketCallUsing(t: int, s: int, mayDefer: bool): bool = {
    val sameContextHolds = owner.get(s) == t
    val permitFree = owner.get(s) == 0
    val systemWaits = pooled.contains(s)
    val callerCanWait = not(holdsAWaitedPermit(t))
    val decision = decidePermitAcquire(sameContextHolds, permitFree, systemWaits, callerCanWait, mayDefer)
    all {
      waiting.get(t) == 0,
      pooled.contains(s),
      pooled' = pooled,
      owner' = owner,
      last' = decision,
      if (decision == REUSE) all {
        waiting' = waiting,
        deferred' = deferred,
        delivered' = delivered + 1,
        ticketRefused' = ticketRefused,
        obs' = "reuse",
      } else if (decision == TAKE) all {
        waiting' = waiting,
        deferred' = deferred,
        delivered' = delivered + 1,
        ticketRefused' = ticketRefused,
        obs' = "take",
      } else if (decision == WAIT) all {
        waiting' = waiting.set(t, s),
        deferred' = deferred,
        delivered' = delivered,
        ticketRefused' = ticketRefused,
        obs' = "wait",
      } else if (decision == DEFER) all {
        waiting' = waiting,
        deferred' = deferred.set(s, true),
        delivered' = delivered,
        ticketRefused' = ticketRefused,
        obs' = "defer",
      } else all {
        waiting' = waiting,
        deferred' = deferred,
        delivered' = delivered,
        ticketRefused' = true,
        obs' = "refuse",
      },
    }
  }

  action ticketCall(t: int, s: int): bool = ticketCallUsing(t, s, true)

  // Once `s`'s permit is free, a thread with no wait hands the deferred ticket
  // over and delivers the message.
  action drainDeferred(t: int, s: int): bool = all {
    waiting.get(t) == 0,
    owner.get(s) == 0,
    deferred.get(s),
    pooled' = pooled,
    owner' = owner,
    waiting' = waiting,
    deferred' = deferred.set(s, false),
    delivered' = delivered + 1,
    last' = TAKE,
    ticketRefused' = ticketRefused,
    obs' = "drain",
  }

  action step = {
    nondet t = THREADS.oneOf()
    nondet s = SYSTEMS.oneOf()
    any {
      acquire(t, s),
      release(t, s),
      ticketCall(t, s),
      drainDeferred(t, s),
    }
  }

  // A pooled ticket call with deferral enabled is never refused (#1630).
  val pooledTicketNeverRefused = not(ticketRefused)

  // W1: a thread waiting for a permit holds no waited permit.
  val waiterHoldsNothing = THREADS.forall(t => waiting.get(t) != 0 implies not(holdsAWaitedPermit(t)))

  // Only pooled systems can have deferred tickets.
  val deferredOnlyWhenPooled = SYSTEMS.forall(s => deferred.get(s) implies pooled.contains(s))

  val invariant = pooledTicketNeverRefused and waiterHoldsNothing and deferredOnlyWhenPooled

  // Cross-system inline tell while B's permit is held defers and delivers once B's permit is released (#1630).
  run crossSystemInlineTicketDefersAndDeliversTest =
    init
      .then(acquire(1, 1))
      .then(acquire(2, 2))
      .then(ticketCall(1, 2))
      .expect(last == DEFER and deferred.get(2) and delivered == 0 and invariant)
      .then(release(2, 2))
      .then(drainDeferred(2, 2))
      .expect(not(deferred.get(2)) and delivered == 1 and invariant)

  // Inline tell within the same system reuses the held permit.
  run sameSystemInlineTicketReusesTest =
    init
      .then(acquire(1, 2))
      .then(ticketCall(1, 2))
      .expect(last == REUSE and delivered == 1 and invariant)

  // Cross-system inline tell when target system's permit is free takes it immediately.
  run freeSystemInlineTicketTakesTest =
    init
      .then(acquire(1, 1))
      .then(ticketCall(1, 2))
      .expect(last == TAKE and delivered == 1 and invariant)

  // An external caller holding no permit waits for the busy target permit.
  run unheldCallerWaitsTest =
    init
      .then(acquire(2, 2))
      .then(ticketCall(1, 2))
      .expect(last == WAIT and waiting.get(1) == 2 and invariant)

  // Negative control: without deferral, cross-system inline tell is refused (breaks pooledTicketNeverRefused).
  run bugCrossSystemWithoutDeferRefusesTest =
    init
      .then(acquire(1, 1))
      .then(acquire(2, 2))
      .then(ticketCallUsing(1, 2, false))
      .expect(last == REFUSE and not(pooledTicketNeverRefused))
}
