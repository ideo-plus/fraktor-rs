// Pekko v2.0.0: dispatch/Mailbox.scala (ControlAwareMessageQueueSemantics L897-916,
// UnboundedControlAwareMailbox L934-951, BoundedControlAwareMailbox L957-1055) and
// actor-tests/src/test/scala/org/apache/pekko/actor/ActorMailboxSpec.scala (L292-316).
// Models ControlMessage priority dequeue, intra-kind FIFO ordering, and shared
// bounded capacity overflow to dead letters.
module control_aware_mailbox {
  type MsgKind = Control | Normal
  type DequeueResult = NoMsg | Got({ kind: MsgKind, id: int })
  type Action = Init | EnqueueControl | EnqueueNormal | Dequeue

  pure val CAP = 3
  pure val MAX_ID = 7

  var bounded: bool
  var controlQueue: List[int]
  var normalQueue: List[int]
  var nextId: int
  var dequeued: List[{ kind: MsgKind, id: int }]
  var deadLetters: List[{ kind: MsgKind, id: int }]
  var hadControlBeforeDequeue: bool
  var lastDequeued: DequeueResult
  var lastOverflowed: bool
  var lastAction: Action

  pure def listToSet(xs: List[int]): Set[int] =
    xs.foldl(Set(), (acc, x) => acc.union(Set(x)))

  pure def entryIds(xs: List[{ kind: MsgKind, id: int }]): Set[int] =
    xs.foldl(Set(), (acc, e) => acc.union(Set(e.id)))

  pure def idsOfKind(xs: List[{ kind: MsgKind, id: int }], target: MsgKind): List[int] =
    xs.foldl(List(), (acc, e) => if (e.kind == target) acc.append(e.id) else acc)

  pure def isStrictlyIncreasing(xs: List[int]): bool =
    xs.indices().forall(i => i == 0 or xs[i - 1] < xs[i])

  pure def hasNoDuplicates(xs: List[int]): bool =
    xs.length() == listToSet(xs).size()

  pure def totalQueued(cq: List[int], nq: List[int]): int =
    cq.length() + nq.length()

  action init = all {
    bounded' = true,
    controlQueue' = List(),
    normalQueue' = List(),
    nextId' = 1,
    dequeued' = List(),
    deadLetters' = List(),
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastOverflowed' = false,
    lastAction' = Init,
  }

  action initUnbounded = all {
    bounded' = false,
    controlQueue' = List(),
    normalQueue' = List(),
    nextId' = 1,
    dequeued' = List(),
    deadLetters' = List(),
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastOverflowed' = false,
    lastAction' = Init,
  }

  action enqueueControl = all {
    nextId <= MAX_ID,
    bounded' = bounded,
    nextId' = nextId + 1,
    dequeued' = dequeued,
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastAction' = EnqueueControl,
    if (not(bounded) or totalQueued(controlQueue, normalQueue) < CAP) all {
      controlQueue' = controlQueue.append(nextId),
      normalQueue' = normalQueue,
      deadLetters' = deadLetters,
      lastOverflowed' = false,
    } else all {
      controlQueue' = controlQueue,
      normalQueue' = normalQueue,
      deadLetters' = deadLetters.append({ kind: Control, id: nextId }),
      lastOverflowed' = true,
    },
  }

  action enqueueNormal = all {
    nextId <= MAX_ID,
    bounded' = bounded,
    nextId' = nextId + 1,
    dequeued' = dequeued,
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastAction' = EnqueueNormal,
    if (not(bounded) or totalQueued(controlQueue, normalQueue) < CAP) all {
      controlQueue' = controlQueue,
      normalQueue' = normalQueue.append(nextId),
      deadLetters' = deadLetters,
      lastOverflowed' = false,
    } else all {
      controlQueue' = controlQueue,
      normalQueue' = normalQueue,
      deadLetters' = deadLetters.append({ kind: Normal, id: nextId }),
      lastOverflowed' = true,
    },
  }

  action dequeue = all {
    bounded' = bounded,
    nextId' = nextId,
    deadLetters' = deadLetters,
    hadControlBeforeDequeue' = controlQueue.length() > 0,
    lastOverflowed' = false,
    lastAction' = Dequeue,
    if (controlQueue.length() > 0) all {
      controlQueue' = controlQueue.tail(),
      normalQueue' = normalQueue,
      dequeued' = dequeued.append({ kind: Control, id: controlQueue.head() }),
      lastDequeued' = Got({ kind: Control, id: controlQueue.head() }),
    } else if (normalQueue.length() > 0) all {
      controlQueue' = controlQueue,
      normalQueue' = normalQueue.tail(),
      dequeued' = dequeued.append({ kind: Normal, id: normalQueue.head() }),
      lastDequeued' = Got({ kind: Normal, id: normalQueue.head() }),
    } else all {
      controlQueue' = controlQueue,
      normalQueue' = normalQueue,
      dequeued' = dequeued,
      lastDequeued' = NoMsg,
    },
  }

  // Defect 1: pops normalQueue before controlQueue.
  action dequeueBugNormalFirst = all {
    normalQueue.length() > 0,
    bounded' = bounded,
    nextId' = nextId,
    deadLetters' = deadLetters,
    hadControlBeforeDequeue' = controlQueue.length() > 0,
    controlQueue' = controlQueue,
    normalQueue' = normalQueue.tail(),
    dequeued' = dequeued.append({ kind: Normal, id: normalQueue.head() }),
    lastDequeued' = Got({ kind: Normal, id: normalQueue.head() }),
    lastOverflowed' = false,
    lastAction' = Dequeue,
  }

  // Defect 2: ignores bounded capacity on enqueueControl.
  action enqueueControlBugExceedsCapacity = all {
    nextId <= MAX_ID,
    bounded' = bounded,
    nextId' = nextId + 1,
    controlQueue' = controlQueue.append(nextId),
    normalQueue' = normalQueue,
    dequeued' = dequeued,
    deadLetters' = deadLetters,
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastOverflowed' = false,
    lastAction' = EnqueueControl,
  }

  // Defect 3: pops controlQueue in LIFO order instead of FIFO.
  action dequeueBugControlLifo = all {
    controlQueue.length() >= 2,
    bounded' = bounded,
    nextId' = nextId,
    deadLetters' = deadLetters,
    hadControlBeforeDequeue' = true,
    controlQueue' = controlQueue.slice(0, controlQueue.length() - 1),
    normalQueue' = normalQueue,
    dequeued' = dequeued.append({ kind: Control, id: controlQueue[controlQueue.length() - 1] }),
    lastDequeued' = Got({ kind: Control, id: controlQueue[controlQueue.length() - 1] }),
    lastOverflowed' = false,
    lastAction' = Dequeue,
  }

  action step = any {
    enqueueControl,
    enqueueNormal,
    dequeue,
  }

  val sizeWithinCapacity =
    bounded implies totalQueued(controlQueue, normalQueue) <= CAP

  val controlPriorityRespected =
    (lastAction == Dequeue and hadControlBeforeDequeue) implies match lastDequeued {
      | Got(m) => m.kind == Control
      | NoMsg => false
    }

  val controlFifoPreserved =
    isStrictlyIncreasing(idsOfKind(dequeued, Control))

  val normalFifoPreserved =
    isStrictlyIncreasing(idsOfKind(dequeued, Normal))

  val noMessageLostOrDuplicated = {
    val cqIds = listToSet(controlQueue)
    val nqIds = listToSet(normalQueue)
    val dqIds = entryIds(dequeued)
    val dlIds = entryIds(deadLetters)
    val produced = if (nextId <= 1) Set() else 1.to(nextId - 1)
    hasNoDuplicates(controlQueue)
      and hasNoDuplicates(normalQueue)
      and dequeued.length() == dqIds.size()
      and deadLetters.length() == dlIds.size()
      and cqIds.intersect(nqIds) == Set()
      and cqIds.intersect(dqIds) == Set()
      and cqIds.intersect(dlIds) == Set()
      and nqIds.intersect(dqIds) == Set()
      and nqIds.intersect(dlIds) == Set()
      and dqIds.intersect(dlIds) == Set()
      and cqIds.union(nqIds).union(dqIds).union(dlIds) == produced
  }

  val invariant =
    sizeWithinCapacity
      and controlPriorityRespected
      and controlFifoPreserved
      and normalFifoPreserved
      and noMessageLostOrDuplicated

  // Action reachability witnesses.
  val enqueuedControl = lastAction == EnqueueControl
  val enqueuedNormal = lastAction == EnqueueNormal
  val dequeuedMsg = lastAction == Dequeue and lastDequeued != NoMsg
  val overflowedToDeadLetters = lastOverflowed

  run priorityAndFifoTest = init
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueControl)
    .expect(totalQueued(controlQueue, normalQueue) == 3 and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 3 }) and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Normal, id: 1 }) and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Normal, id: 2 }) and invariant)
    .then(dequeue)
    .expect(lastDequeued == NoMsg and invariant)

  run boundedOverflowToDeadLettersTest = init
    .then(enqueueNormal)
    .then(enqueueControl)
    .then(enqueueNormal)
    .then(enqueueControl)
    .expect(lastOverflowed and deadLetters.length() == 1 and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 2 }) and invariant)
    .then(enqueueControl)
    .expect(not(lastOverflowed) and invariant)

  run unboundedAcceptsPastCapTest = initUnbounded
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueControl)
    .expect(not(lastOverflowed) and totalQueued(controlQueue, normalQueue) == 4 and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 4 }) and invariant)

  run bugNormalBeforeControlTest = init
    .then(enqueueNormal)
    .then(enqueueControl)
    .then(dequeueBugNormalFirst)
    .expect(not(controlPriorityRespected) and not(invariant))

  run bugExceedsCapacityTest = init
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueControlBugExceedsCapacity)
    .expect(not(sizeWithinCapacity) and not(invariant))

  run bugControlLifoTest = init
    .then(enqueueControl)
    .then(enqueueControl)
    .then(dequeueBugControlLifo)
    .then(dequeue)
    .expect(not(controlFifoPreserved) and not(invariant))
}
