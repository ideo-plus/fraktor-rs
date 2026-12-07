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
  pure val MAX_ID = 5

  var bounded: bool
  var controlQueue: List[int]
  var normalQueue: List[int]
  var nextId: int
  // What left the queue, kept small for Apalache: how many messages were
  // dequeued, the number of the last control and normal message dequeued, and
  // whether a kind ever left out of its order.
  var dequeuedCount: int
  var lastControlOut: int
  var lastNormalOut: int
  var fifoBroken: { control: bool, normal: bool }
  // How many messages went to the dead letters.
  var deadCount: int
  var hadControlBeforeDequeue: bool
  var lastDequeued: DequeueResult
  var lastOverflowed: bool
  var lastAction: Action

  pure def totalQueued(cq: List[int], nq: List[int]): int =
    cq.length() + nq.length()

  action init = all {
    bounded' = true,
    controlQueue' = List(),
    normalQueue' = List(),
    nextId' = 1,
    dequeuedCount' = 0,
    lastControlOut' = 0,
    lastNormalOut' = 0,
    fifoBroken' = { control: false, normal: false },
    deadCount' = 0,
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
    dequeuedCount' = 0,
    lastControlOut' = 0,
    lastNormalOut' = 0,
    fifoBroken' = { control: false, normal: false },
    deadCount' = 0,
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastOverflowed' = false,
    lastAction' = Init,
  }

  // What left the queue stays as it was.
  action keepOut = all {
    dequeuedCount' = dequeuedCount,
    lastControlOut' = lastControlOut,
    lastNormalOut' = lastNormalOut,
    fifoBroken' = fifoBroken,
  }

  // One message leaves the queue: `id` of `kind`.
  action takeOut(kind: MsgKind, id: int): bool = all {
    dequeuedCount' = dequeuedCount + 1,
    lastControlOut' = if (kind == Control) id else lastControlOut,
    lastNormalOut' = if (kind == Normal) id else lastNormalOut,
    fifoBroken' = {
      control: fifoBroken.control or (kind == Control and id <= lastControlOut),
      normal: fifoBroken.normal or (kind == Normal and id <= lastNormalOut),
    },
    lastDequeued' = Got({ kind: kind, id: id }),
  }

  action enqueueControl = all {
    nextId <= MAX_ID,
    bounded' = bounded,
    nextId' = nextId + 1,
    keepOut,
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastAction' = EnqueueControl,
    if (not(bounded) or totalQueued(controlQueue, normalQueue) < CAP) all {
      controlQueue' = controlQueue.append(nextId),
      normalQueue' = normalQueue,
      deadCount' = deadCount,
      lastOverflowed' = false,
    } else all {
      controlQueue' = controlQueue,
      normalQueue' = normalQueue,
      deadCount' = deadCount + 1,
      lastOverflowed' = true,
    },
  }

  action enqueueNormal = all {
    nextId <= MAX_ID,
    bounded' = bounded,
    nextId' = nextId + 1,
    keepOut,
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastAction' = EnqueueNormal,
    if (not(bounded) or totalQueued(controlQueue, normalQueue) < CAP) all {
      controlQueue' = controlQueue,
      normalQueue' = normalQueue.append(nextId),
      deadCount' = deadCount,
      lastOverflowed' = false,
    } else all {
      controlQueue' = controlQueue,
      normalQueue' = normalQueue,
      deadCount' = deadCount + 1,
      lastOverflowed' = true,
    },
  }

  action dequeue = all {
    bounded' = bounded,
    nextId' = nextId,
    deadCount' = deadCount,
    hadControlBeforeDequeue' = controlQueue.length() > 0,
    lastOverflowed' = false,
    lastAction' = Dequeue,
    if (controlQueue.length() > 0) all {
      controlQueue' = controlQueue.tail(),
      normalQueue' = normalQueue,
      takeOut(Control, controlQueue.head()),
    } else if (normalQueue.length() > 0) all {
      controlQueue' = controlQueue,
      normalQueue' = normalQueue.tail(),
      takeOut(Normal, normalQueue.head()),
    } else all {
      controlQueue' = controlQueue,
      normalQueue' = normalQueue,
      keepOut,
      lastDequeued' = NoMsg,
    },
  }

  // Defect 1: pops normalQueue before controlQueue.
  action dequeueBugNormalFirst = all {
    normalQueue.length() > 0,
    bounded' = bounded,
    nextId' = nextId,
    deadCount' = deadCount,
    hadControlBeforeDequeue' = controlQueue.length() > 0,
    controlQueue' = controlQueue,
    normalQueue' = normalQueue.tail(),
    takeOut(Normal, normalQueue.head()),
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
    keepOut,
    deadCount' = deadCount,
    hadControlBeforeDequeue' = false,
    lastDequeued' = NoMsg,
    lastOverflowed' = false,
    lastAction' = EnqueueControl,
  }

  // Defect 4: a control message goes in with the number of the message sent
  // just before it, which the full queue refused, so that number is in two
  // places (the queue and the dead letters) and the new one in none, while
  // the counts still add up.
  action enqueueControlBugReusesRejectedId = all {
    nextId <= MAX_ID,
    deadCount > 0,
    not(bounded) or totalQueued(controlQueue, normalQueue) < CAP,
    bounded' = bounded,
    nextId' = nextId + 1,
    controlQueue' = controlQueue.append(nextId - 1),
    normalQueue' = normalQueue,
    keepOut,
    deadCount' = deadCount,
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
    deadCount' = deadCount,
    hadControlBeforeDequeue' = true,
    controlQueue' = controlQueue.slice(0, controlQueue.length() - 1),
    normalQueue' = normalQueue,
    takeOut(Control, controlQueue[controlQueue.length() - 1]),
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

  val controlFifoPreserved = not(fifoBroken.control)

  val normalFifoPreserved = not(fifoBroken.normal)

  // Every message sent is in exactly one place: a queue, dequeued, or the
  // dead letters. Each queue holds its numbers in the order they were sent
  // (so none twice) and none from the future, and the counts add up. The
  // queues are checked by index, not through sets, to keep Apalache's full
  // check within its limit.
  //
  // The counts alone let a lost message and a duplicated one cancel out, so
  // each step is checked too (`enqueuedOwnNumber`): an enqueue the queue
  // takes appends the number it was given, one it refuses goes to the dead
  // letters (the count), and a dequeue takes the head (the spec's `dequeue`).
  // Starting from empty queues, these steps put each number in exactly one
  // place. A per-number record of where each message is would say the same
  // directly, but it triples Apalache's full check (about 42 s to about
  // 104 s and more at 9 steps).
  pure def ascendingBelow(xs: List[int], bound: int): bool =
    xs.indices().forall(i => 1 <= xs[i] and xs[i] < bound and (i == 0 or xs[i - 1] < xs[i]))

  val noMessageLostOrDuplicated =
    ascendingBelow(controlQueue, nextId)
      and ascendingBelow(normalQueue, nextId)
      and controlQueue.indices().forall(i => normalQueue.indices().forall(j => controlQueue[i] != normalQueue[j]))
      and controlQueue.length() + normalQueue.length() + dequeuedCount + deadCount == nextId - 1

  val enqueuedOwnNumber =
    (lastAction == EnqueueControl and not(lastOverflowed) implies
      controlQueue.length() > 0 and controlQueue[controlQueue.length() - 1] == nextId - 1)
      and (lastAction == EnqueueNormal and not(lastOverflowed) implies
        normalQueue.length() > 0 and normalQueue[normalQueue.length() - 1] == nextId - 1)

  val invariant =
    sizeWithinCapacity
      and enqueuedOwnNumber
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

  // Two control messages around a normal one: control messages leave first,
  // in the order they came (Mailbox.scala:897-916, one FIFO per kind).
  run controlFifoTest = init
    .then(enqueueControl)
    .then(enqueueNormal)
    .then(enqueueControl)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 1 }) and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 3 }) and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Normal, id: 2 }) and invariant)

  run boundedOverflowToDeadLettersTest = init
    .then(enqueueNormal)
    .then(enqueueControl)
    .then(enqueueNormal)
    .then(enqueueControl)
    .expect(lastOverflowed and deadCount == 1 and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 2 }) and invariant)
    .then(enqueueControl)
    .expect(not(lastOverflowed) and invariant)
    .then(dequeue)
    .expect(lastDequeued == Got({ kind: Control, id: 5 }) and invariant)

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

  run bugReusesRejectedIdTest = init
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueNormal)
    .then(enqueueControl)
    .expect(lastOverflowed)
    .then(dequeue)
    .then(enqueueControlBugReusesRejectedId)
    .expect(controlQueue.length() + normalQueue.length() + dequeuedCount + deadCount == nextId - 1
      and not(enqueuedOwnNumber) and not(invariant))
}
