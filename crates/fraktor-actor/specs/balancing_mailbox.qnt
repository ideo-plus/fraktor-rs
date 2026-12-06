// Pekko v2.0.0: dispatch/BalancingDispatcher.scala (L46-125: shared messageQueue,
// SharingMailbox.cleanUp preserving shared queue, team register/unregister) and
// actor-tests/src/test/scala/org/apache/pekko/actor/ActorMailboxSpec.scala (L440-460).
// Models multi-actor shared mailbox consumption: no double consumption, no lost
// messages, FIFO per consumer, and preserving shared queue when one actor unregisters.
module balancing_mailbox {
  type ActorId = A1 | A2 | A3
  type Action = Init | Enqueue | Consume({ who: ActorId }) | Unregister({ who: ActorId })

  pure val allActors = Set(A1, A2, A3)
  pure val CAP = 3
  pure val MAX_ID = 6

  var team: Set[ActorId]
  var queue: List[int]
  var consumed: ActorId -> List[int]
  var deadLetters: List[int]
  var nextId: int
  var lastOverflowed: bool
  var lastAction: Action

  pure def listToSet(xs: List[int]): Set[int] =
    xs.foldl(Set(), (acc, x) => acc.union(Set(x)))

  pure def hasNoDuplicates(xs: List[int]): bool =
    xs.length() == listToSet(xs).size()

  pure def isStrictlyIncreasing(xs: List[int]): bool =
    xs.indices().forall(i => i == 0 or xs[i - 1] < xs[i])

  pure def allConsumedIds(m: ActorId -> List[int]): Set[int] =
    allActors.fold(Set(), (acc, a) => acc.union(listToSet(m.get(a))))

  action init = all {
    team' = allActors,
    queue' = List(),
    consumed' = allActors.mapBy(_ => List()),
    deadLetters' = List(),
    nextId' = 1,
    lastOverflowed' = false,
    lastAction' = Init,
  }

  action enqueue = all {
    nextId <= MAX_ID,
    team' = team,
    consumed' = consumed,
    nextId' = nextId + 1,
    lastAction' = Enqueue,
    if (queue.length() < CAP) all {
      queue' = queue.append(nextId),
      deadLetters' = deadLetters,
      lastOverflowed' = false,
    } else all {
      queue' = queue,
      deadLetters' = deadLetters.append(nextId),
      lastOverflowed' = true,
    },
  }

  action consume(who: ActorId): bool = all {
    team.contains(who),
    queue.length() > 0,
    team' = team,
    queue' = queue.tail(),
    consumed' = consumed.set(who, consumed.get(who).append(queue.head())),
    deadLetters' = deadLetters,
    nextId' = nextId,
    lastOverflowed' = false,
    lastAction' = Consume({ who: who }),
  }

  // BalancingDispatcher.scala:78-104: SharingMailbox.cleanUp does NOT scrap the shared
  // messageQueue when one actor leaves the team; remaining actors continue consuming it.
  action unregister(who: ActorId): bool = all {
    team.contains(who),
    team' = team.exclude(Set(who)),
    queue' = queue,
    consumed' = consumed,
    deadLetters' = deadLetters,
    nextId' = nextId,
    lastOverflowed' = false,
    lastAction' = Unregister({ who: who }),
  }

  // Defect 1: two actors consume the same message from the shared queue.
  action consumeBugDoubleDelivery(first: ActorId, second: ActorId): bool = all {
    first != second,
    team.contains(first),
    team.contains(second),
    queue.length() > 0,
    team' = team,
    queue' = queue.tail(),
    consumed' = consumed
      .set(first, consumed.get(first).append(queue.head()))
      .set(second, consumed.get(second).append(queue.head())),
    deadLetters' = deadLetters,
    nextId' = nextId,
    lastOverflowed' = false,
    lastAction' = Consume({ who: first }),
  }

  // Defect 2: unregistering one actor scraps the shared messageQueue.
  action unregisterBugScrapsQueue(who: ActorId): bool = all {
    team.contains(who),
    queue.length() > 0,
    team' = team.exclude(Set(who)),
    queue' = List(),
    consumed' = consumed,
    deadLetters' = deadLetters,
    nextId' = nextId,
    lastOverflowed' = false,
    lastAction' = Unregister({ who: who }),
  }

  action step = any {
    enqueue,
    { nondet who = allActors.oneOf() consume(who) },
    { nondet who = allActors.oneOf() unregister(who) },
  }

  val noDoubleConsumption =
    allActors.forall(a => hasNoDuplicates(consumed.get(a)))
      and allActors.forall(a =>
        allActors.forall(b =>
          a == b or listToSet(consumed.get(a)).intersect(listToSet(consumed.get(b))) == Set()))

  val noLostMessages = {
    val qIds = listToSet(queue)
    val cIds = allConsumedIds(consumed)
    val dIds = listToSet(deadLetters)
    val produced = if (nextId <= 1) Set() else 1.to(nextId - 1)
    hasNoDuplicates(queue)
      and hasNoDuplicates(deadLetters)
      and qIds.intersect(cIds) == Set()
      and qIds.intersect(dIds) == Set()
      and cIds.intersect(dIds) == Set()
      and qIds.union(cIds).union(dIds) == produced
  }

  val queueWithinCapacity =
    queue.length() <= CAP

  val perActorFifoOrder =
    allActors.forall(a => isStrictlyIncreasing(consumed.get(a)))

  val invariant =
    noDoubleConsumption
      and noLostMessages
      and queueWithinCapacity
      and perActorFifoOrder

  // Action reachability witnesses.
  val enqueued = lastAction == Enqueue
  val consumedMsg = match lastAction { | Consume(_) => true | _ => false }
  val unregisteredActor = match lastAction { | Unregister(_) => true | _ => false }
  val overflowedToDeadLetters = lastOverflowed

  run sharedConsumptionAcrossTeamTest = init
    .then(enqueue)
    .then(enqueue)
    .then(enqueue)
    .then(consume(A1))
    .then(consume(A2))
    .then(consume(A3))
    .expect(
      consumed.get(A1) == List(1)
        and consumed.get(A2) == List(2)
        and consumed.get(A3) == List(3)
        and queue == List()
        and invariant
    )

  run unregisterPreservesSharedQueueTest = init
    .then(enqueue)
    .then(enqueue)
    .then(unregister(A1))
    .expect(unregisteredActor and queue == List(1, 2) and invariant)
    .then(consume(A2))
    .then(consume(A3))
    .expect(consumed.get(A2) == List(1) and consumed.get(A3) == List(2) and invariant)

  run boundedOverflowTest = init
    .then(enqueue)
    .then(enqueue)
    .then(enqueue)
    .then(enqueue)
    .expect(overflowedToDeadLetters and deadLetters == List(4) and invariant)

  run bugDoubleConsumeTest = init
    .then(enqueue)
    .then(consumeBugDoubleDelivery(A1, A2))
    .expect(not(noDoubleConsumption) and not(invariant))

  run bugUnregisterScrapsQueueTest = init
    .then(enqueue)
    .then(unregisterBugScrapsQueue(A1))
    .expect(not(noLostMessages) and not(invariant))
}
