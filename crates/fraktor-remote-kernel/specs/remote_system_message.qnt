// SPDX-License-Identifier: Apache-2.0
module remote_system_message {
  // SystemMessageDelivery.scala:51-76,96-326,351-412 and Association.scala:584-594,709-735.
  // One sending stage and one receiving stage with two sender UIDs. The wire is a lossy,
  // unordered set of copies; copies may arrive more than once. The buffer holds two entries
  // and sequence numbers 1..3 suffice for a missing prefix, a hole, and overflow.
  type Phase = Open | Draining | Quarantined | Stopped
  type ReplyKind = Ack | Nack
  type Reply = { kind: ReplyKind, uid: int, seq: int }
  type AdmittedReply = { reply: Reply, peerAtReceipt: int }
  type Callback = NoReply | Deferred(AdmittedReply) | Applying({ admitted: AdmittedReply, retryHead: int })
  type Decision = NoDecision | AppliedReply({ before: int, highest: int, seq: int }) | Expired
  type Reception =
    | NoReception | Received({ from: int, seq: int, before: int, kind: ReplyKind, reply: int, delivered: bool })
  type Delivery = {
    peer: int, incarnation: int, phase: Phase, highest: int, acked: int, pending: Set[int], retryHead: int,
    idle: bool, ackAge: int, deadLetters: int, quarantineOnStop: bool, callback: Callback, decision: Decision,
    firstSender: int, otherSender: int, reception: Reception,
  }

  var delivery: Delivery
  var wire: Set[int]

  pure val sequenceNumbers = Set(1, 2, 3)
  pure val capacity = 2
  pure val giveUpAge = 2

  pure def fresh(peer: int): Delivery = {
    peer: peer, incarnation: peer, phase: Open, highest: 0, acked: 0, pending: Set(), retryHead: 0, idle: false,
    ackAge: 0, deadLetters: 0, quarantineOnStop: false, callback: NoReply, decision: NoDecision,
    firstSender: 0, otherSender: 0, reception: NoReception,
  }

  pure def running(d: Delivery): bool = d.phase == Open or d.phase == Draining
  pure def inCallback(d: Delivery): bool = match d.callback {
    | Applying(_) => true
    | _ => false
  }

  action init = all { delivery' = fresh(1), wire' = Set() }

  pure def clearQueues(d: Delivery): Delivery = {
    ...d, deadLetters: d.deadLetters + d.highest - d.acked, incarnation: d.peer,
    highest: 0, acked: 0, pending: Set(), retryHead: 0, ackAge: 0, decision: NoDecision,
  }

  pure def deadlineExpired(d: Delivery): bool =
    d.pending != Set() and d.ackAge == giveUpAge

  pure def endExpired(d: Delivery): Delivery = {
    ...clearQueues(d), phase: Quarantined, callback: NoReply, decision: Expired,
  }

  action offerWith(enforceCapacity: bool, retainOnSend: bool, checkDeadline: bool): bool = {
    val full = enforceCapacity and delivery.highest - delivery.acked >= capacity
    val d = if (not(full) and delivery.incarnation != delivery.peer) clearQueues(delivery) else delivery
    val seq = d.highest + 1
    val expired = not(full) and deadlineExpired(d)
    val ends = expired and checkDeadline
    val sendNow = not(d.idle) and d.retryHead == 0
    all {
      d.phase == Open and not(inCallback(d)) and (full or ends or sequenceNumbers.contains(seq)),
      delivery' = if (full) { ...d, phase: Quarantined, deadLetters: d.deadLetters + 1 }
      else if (ends) endExpired(d)
      else {
        ...d, highest: seq,
        pending: if (retainOnSend or not(sendNow)) d.pending.union(Set(seq)) else d.pending,
        retryHead: if (d.idle and d.retryHead == 0) seq else d.retryHead,
        ackAge: if (d.pending == Set()) 0 else d.ackAge,
        decision: if (expired) Expired else d.decision,
      },
      wire' = if (ends) Set() else if (sendNow and not(full)) wire.union(Set(seq)) else wire,
    }
  }

  action offer = offerWith(true, true, true)

  action loseCopy(seq: int): bool = all {
    wire.contains(seq),
    delivery' = delivery,
    wire' = wire.exclude(Set(seq)),
  }

  action receiveWith(from: int, seq: int, deduplicate: bool, useSenderKey: bool): bool = {
    val d = delivery
    val before = if (from == 1 or not(useSenderKey)) d.firstSender else d.otherSender
    val expected = before + 1
    val deliver = seq == expected or (not(deduplicate) and seq < expected)
    all {
      from != 1 or wire.contains(seq),
      delivery' = {
        ...d, firstSender: if (from == 1 and deliver) seq else d.firstSender,
        otherSender: if (from == 2 and deliver) seq else d.otherSender,
        reception: Received({
          from: from, seq: seq, before: if (from == 1) d.firstSender else d.otherSender,
          kind: if (seq > expected) Nack else Ack,
          reply: if (seq == expected) seq else before, delivered: deliver,
        }),
      },
      wire' = wire,
    }
  }

  action receive(from: int, seq: int): bool = receiveWith(from, seq, true, true)

  action deferReplyWith(reply: Reply, checkUid: bool): bool = all {
    running(delivery) and delivery.callback == NoReply,
    delivery' = if (reply.uid == delivery.peer or not(checkUid))
      { ...delivery, callback: Deferred({ reply: reply, peerAtReceipt: delivery.peer }) }
      else delivery,
    wire' = wire,
  }

  action deferReply(reply: Reply): bool = deferReplyWith(reply, true)

  action acceptReply = match delivery.reception {
    | Received(r) => all {
      r.from == 1,
      deferReply({ kind: r.kind, uid: delivery.peer, seq: r.reply }),
    }
    | NoReception => all { false, delivery' = delivery, wire' = wire }
  }

  action untrustedReply(reply: Reply): bool = all {
    reply.uid != delivery.peer or reply.seq > delivery.highest,
    deferReply(reply),
  }

  action beginReply = match delivery.callback {
    | Deferred(admitted) => all {
      delivery.phase != Stopped,
      delivery' = { ...delivery, callback: Applying({ admitted: admitted, retryHead: delivery.retryHead }) },
      wire' = wire,
    }
    | _ => all { false, delivery' = delivery, wire' = wire }
  }

  pure def prefix(acked: int, highest: int, seq: int): int =
    if (seq <= highest and seq > acked) seq else acked

  // notify checks the UID before queuing the callback. The stage applies its sequence number.
  action completeReplyWith(trustFutureSeq: bool): bool = match delivery.callback {
    | Applying(entry) => {
      val d = delivery
      val reply = entry.admitted.reply
      val acked = if (trustFutureSeq and reply.seq > d.highest) d.highest
        else prefix(d.acked, d.highest, reply.seq)
      val done = d.phase == Draining and acked == d.highest
      all {
        delivery' = {
          ...d, acked: acked, pending: d.pending.filter(seq => seq > acked),
          phase: if (done) Stopped else d.phase, retryHead: if (done) 0 else d.retryHead,
          ackAge: if (reply.kind == Ack or reply.seq <= d.highest) 0 else d.ackAge,
          callback: NoReply, decision: AppliedReply({ before: d.acked, highest: d.highest, seq: reply.seq }),
        },
        wire' = wire,
      }
    }
    | _ => all { false, delivery' = delivery, wire' = wire }
  }

  action completeReply = completeReplyWith(false)

  action resendTickWith(checkDeadline: bool): bool = {
    val d = delivery
    val expired = deadlineExpired(d)
    val ends = expired and checkDeadline
    all {
      running(d) and not(inCallback(d)) and d.pending != Set() and (d.retryHead == 0 or expired),
      delivery' = if (ends) endExpired(d) else {
        ...d, retryHead: if (d.retryHead == 0) d.acked + 1 else d.retryHead,
        decision: if (expired) Expired else d.decision,
      },
      wire' = if (ends) Set() else wire,
    }
  }

  action resendTick = resendTickWith(true)

  action resendWith(allowReentry: bool): bool = {
    val d = delivery
    val changed = d.incarnation != d.peer
    all {
      running(d) and not(d.idle) and d.retryHead != 0,
      allowReentry or not(inCallback(d)),
      delivery' = if (changed) clearQueues(d)
        else { ...d, retryHead: if (d.retryHead == d.highest) 0 else d.retryHead + 1 },
      wire' = if (changed) wire else wire.union(Set(d.retryHead)),
    }
  }

  action resend = resendWith(false)

  action reentrantResend = all {
    inCallback(delivery) and delivery.retryHead != 0,
    delivery' = delivery,
    wire' = wire,
  }

  action idleTransport = all {
    running(delivery) and not(delivery.idle),
    delivery' = { ...delivery, idle: true },
    wire' = Set(),
  }

  action resumeTransport = all {
    running(delivery) and delivery.idle,
    delivery' = { ...delivery, idle: false },
    wire' = wire,
  }

  action upstreamFinished = all {
    delivery.phase == Open and not(inCallback(delivery)),
    delivery' = if (delivery.pending == Set())
      { ...delivery, phase: Stopped, retryHead: 0, callback: NoReply }
      else { ...delivery, phase: Draining },
    wire' = wire,
  }

  action waitWithoutAck = all {
    running(delivery) and delivery.pending != Set() and delivery.ackAge < giveUpAge,
    delivery' = { ...delivery, ackAge: delivery.ackAge + 1 },
    wire' = wire,
  }

  action stopWith(clean: bool): bool = all {
    running(delivery),
    delivery' =
      if (clean) {
        ...clearQueues(delivery), phase: Stopped, quarantineOnStop: delivery.pending != Set(), callback: NoReply,
      }
      else { ...delivery, phase: Stopped },
    wire' = Set(),
  }

  action stopStage = stopWith(true)

  // Association.scala:584-606 sends a clear for quarantine or a prior incarnation.
  // SystemMessageDelivery.scala:278-283 compares it with the stage's last observed incarnation.
  action clearDelivery(incarnation: int): bool = all {
    delivery.phase != Stopped and not(inCallback(delivery)),
    delivery.phase == Quarantined or incarnation < delivery.peer,
    delivery' = if (incarnation <= delivery.incarnation) clearQueues(delivery) else delivery,
    wire' = wire,
  }

  // The stage notices the new association on send or resend. A queued callback stays on the stage.
  action newIncarnation = all {
    delivery.peer == 1,
    delivery' = {
      ...delivery, peer: 2, idle: false, quarantineOnStop: false,
      phase: if (delivery.phase == Draining) Draining else Open,
      reception: NoReception, firstSender: 0, otherSender: 0, decision: NoDecision,
    },
    wire' = Set(),
  }

  action step = {
    nondet uid = Set(1, 2).oneOf()
    nondet seq = sequenceNumbers.oneOf()
    nondet kind = Set(Ack, Nack).oneOf()
    any {
      offer, loseCopy(seq), receive(uid, seq), acceptReply,
      untrustedReply({ kind: kind, uid: uid, seq: seq }), beginReply, completeReply,
      resendTick, resend, reentrantResend, idleTransport, resumeTransport, upstreamFinished,
      waitWithoutAck, stopStage, clearDelivery(uid), newIncarnation,
    }
  }

  val retainsUnacknowledged =
    delivery.pending == sequenceNumbers.filter(n => delivery.acked < n and n <= delivery.highest)

  val withinCapacity = delivery.highest - delivery.acked <= capacity

  val receiptIsInOrder = match delivery.reception {
    | Received(r) => {
      val after = if (r.from == 1) delivery.firstSender else delivery.otherSender
      and {
        r.delivered == (r.seq == r.before + 1),
        r.kind == (if (r.seq > r.before + 1) Nack else Ack),
        r.reply == (if (r.delivered) r.seq else r.before),
        after == (if (r.delivered) r.seq else r.before),
      }
    }
    | NoReception => true
  }

  val replyReleasesOnlyPrefix = match delivery.decision {
    | AppliedReply(a) => delivery.acked == prefix(a.before, a.highest, a.seq)
    | _ => true
  }

  pure def admittedFromPeer(admitted: AdmittedReply): bool =
    admitted.reply.uid == admitted.peerAtReceipt

  val checksUidAtReceipt = match delivery.callback {
    | Deferred(admitted) => admittedFromPeer(admitted)
    | Applying(entry) => admittedFromPeer(entry.admitted)
    | NoReply => true
  }

  val retryWaitsForCallback = match delivery.callback {
    | Applying(entry) => delivery.retryHead == entry.retryHead
    | _ => true
  }

  val stoppedStageClean = delivery.phase == Stopped implies
    delivery.pending == Set() and delivery.retryHead == 0 and delivery.callback == NoReply

  val expiredEventEndsDelivery = delivery.decision == Expired implies
    delivery.phase == Quarantined and delivery.pending == Set() and delivery.retryHead == 0 and delivery.callback == NoReply

  val safetyProperties = and {
    retainsUnacknowledged, withinCapacity, receiptIsInOrder, replyReleasesOnlyPrefix,
    checksUidAtReceipt, retryWaitsForCallback, stoppedStageClean, expiredEventEndsDelivery,
  }

  // Check the clauses together in one solver query.
  val invariant = Set(safetyProperties).forall(holds => holds)

  action mutantForgetInFlightStep = any { step, offerWith(true, false, true) }
  action mutantOverflowStep = any { step, offerWith(false, true, true) }
  action mutantDuplicateStep = any { step, receiveWith(2, 1, false, true) }
  action mutantSharedSequenceStep = any { step, receiveWith(2, 1, true, false) }
  action mutantStaleReplyStep = any { step, deferReplyWith({ kind: Ack, uid: 2, seq: 1 }, false) }
  action mutantFutureReplyStep = any { step, completeReplyWith(true) }
  action mutantResendInAckStep = any { step, resendWith(true) }
  action mutantKeepOnStopStep = any { step, stopWith(false) }
  action mutantSkipOfferDeadlineStep = any { step, offerWith(true, true, false) }
  action mutantSkipRetryDeadlineStep = any { step, resendTickWith(false) }

  pure def reply(kind: ReplyKind, uid: int, seq: int): Reply = { kind: kind, uid: uid, seq: seq }

  action offerTwo = init.then(offer).then(offer)
  action applyReply = beginReply.then(completeReply)
  action pastDeadline = init.then(offer).then(waitWithoutAck).then(waitWithoutAck)

  run inFlightAndCumulativeAckTest =
    offerTwo.expect(delivery.pending == Set(1, 2) and wire == Set(1, 2))
      .then(receive(1, 1)).then(acceptReply).then(applyReply).expect(delivery.pending == Set(2))
      .then(receive(1, 2)).then(acceptReply).then(applyReply).expect(delivery.pending == Set())

  run duplicateGapAndSenderIsolationTest =
    offerTwo.then(receive(1, 2))
      .expect(delivery.reception == Received({ from: 1, seq: 2, before: 0, kind: Nack, reply: 0, delivered: false }))
      .then(receive(1, 1)).then(receive(1, 2)).then(receive(1, 1))
      .expect(delivery.reception == Received({ from: 1, seq: 1, before: 2, kind: Ack, reply: 2, delivered: false }))
      .then(receive(2, 1))
      .expect(delivery.firstSender == 2 and delivery.otherSender == 1 and receiptIsInOrder)

  run nackLeavesSuffixForRetryTest =
    offerTwo.then(receive(1, 1)).then(loseCopy(2))
      .then(upstreamFinished).then(resendTick).then(resend).then(resend)
      .then(receive(1, 2)).then(acceptReply).then(applyReply)
      .expect(delivery.phase == Stopped and stoppedStageClean)
      .then(offerTwo).then(loseCopy(1)).then(receive(1, 2)).then(acceptReply).then(applyReply)
      .expect(delivery.pending == Set(1, 2) and delivery.retryHead == 0)
      .then(loseCopy(2)).then(resendTick).expect(delivery.retryHead == 1)
      .then(resend).expect(delivery.retryHead == 2 and wire == Set(1))
      .then(resend).expect(delivery.retryHead == 0 and wire == Set(1, 2))

  run staleAndFutureRepliesCannotReleaseTest =
    init.then(offer).then(newIncarnation).then(offer)
      .then(untrustedReply(reply(Ack, 1, 1)))
      .expect(delivery.callback == NoReply and delivery.pending == Set(1))
      .then(untrustedReply(reply(Nack, 2, 3))).then(applyReply).expect(delivery.pending == Set(1))
      .then(untrustedReply(reply(Ack, 2, 3))).then(applyReply).expect(delivery.pending == Set(1))
      .then(receive(1, 1)).then(acceptReply).then(applyReply).expect(delivery.pending == Set())

  run admittedReplySurvivesIncarnationTest =
    init.then(offer).then(receive(1, 1)).then(acceptReply).then(newIncarnation)
      .expect(delivery.peer == 2 and delivery.incarnation == 1 and delivery.pending == Set(1))
      .then(offer)
      .expect(delivery.incarnation == 2 and delivery.pending == Set(1) and delivery.deadLetters == 1)
      .then(applyReply).expect(delivery.pending == Set() and delivery.acked == 1)

  run retryWaitsDuringAckCallbackTest =
    offerTwo.then(resendTick).then(receive(1, 1)).then(acceptReply).then(beginReply)
      .then(reentrantResend).expect(delivery.retryHead == 1)
      .then(completeReply).expect(delivery.pending == Set(2))
      .then(resend).then(resend).then(receive(1, 1)).expect(delivery.firstSender == 1 and receiptIsInOrder)

  run overflowQuarantinesAndClearsTest =
    offerTwo.then(offer)
      .expect(delivery.phase == Quarantined and delivery.pending == Set(1, 2) and delivery.deadLetters == 1)
      .then(clearDelivery(2)).expect(delivery.pending == Set(1, 2))
      .then(clearDelivery(1)).expect(delivery.pending == Set() and delivery.deadLetters == 3)
      .then(clearDelivery(1)).expect(delivery.deadLetters == 3)
      .then(offerTwo).then(newIncarnation).then(offer)
      .expect(delivery.phase == Quarantined and delivery.incarnation == 1 and delivery.peer == 2)
      .then(clearDelivery(2)).expect(delivery.pending == Set(1, 2) and delivery.incarnation == 1)
      .then(clearDelivery(1)).expect(delivery.pending == Set() and delivery.incarnation == 2)
      .then(init).then(newIncarnation).then(offer).then(clearDelivery(1))
      .expect(delivery.pending == Set() and delivery.incarnation == 2)

  run abruptStopAndGiveUpTest =
    offerTwo.then(resendTick).then(receive(1, 1)).then(acceptReply).then(stopStage)
      .expect(stoppedStageClean and delivery.phase == Stopped and delivery.deadLetters == 2 and delivery.quarantineOnStop)
      .then(pastDeadline).then(offer)
      .expect(expiredEventEndsDelivery and delivery.decision == Expired and delivery.deadLetters == 1)
      .then(init).then(offer).then(resendTick).then(waitWithoutAck).then(waitWithoutAck).then(resendTick)
      .expect(expiredEventEndsDelivery and delivery.decision == Expired and delivery.deadLetters == 1)
      .then(offerTwo).then(waitWithoutAck).then(receive(1, 1)).then(acceptReply).then(applyReply)
      .expect(delivery.ackAge == 0 and delivery.pending == Set(2))
      .then(waitWithoutAck).then(resendTick).expect(delivery.phase == Open and delivery.retryHead == 2)

  run idleOnlyStopsTransportTest =
    offerTwo.then(idleTransport).expect(wire == Set() and delivery.pending == Set(1, 2))
      .then(resumeTransport).then(resendTick).then(resend).then(resend)
      .then(receive(1, 1)).then(receive(1, 2)).then(acceptReply).then(applyReply)
      .expect(delivery.pending == Set() and delivery.phase == Open)
      .then(init).then(offer).then(idleTransport).then(offer)
      .expect(delivery.retryHead == 2 and delivery.pending == Set(1, 2))
      .then(resumeTransport).then(resend).expect(wire == Set(2))
      .then(receive(1, 2)).then(acceptReply).then(applyReply).expect(delivery.pending == Set(1, 2))
      .then(resendTick).then(resend).expect(wire == Set(1, 2) and delivery.retryHead == 2)

  run bugForgetSentBeforeAckTest = init.then(offerWith(true, false, true)).expect(not(retainsUnacknowledged))

  run bugOverflowWithoutQuarantineTest = offerTwo.then(offerWith(false, true, true)).expect(not(withinCapacity))

  run bugDeliverDuplicateTest =
    init.then(receive(2, 1)).then(receiveWith(2, 1, false, true)).expect(not(receiptIsInOrder))

  run bugShareSequenceAcrossSendersTest =
    init.then(offer).then(receive(1, 1)).then(receiveWith(2, 1, true, false)).expect(not(receiptIsInOrder))

  run bugAcceptOldUidReplyTest =
    init.then(offer).then(deferReplyWith(reply(Ack, 2, 1), false)).expect(not(checksUidAtReceipt))

  run bugAcceptFutureReplyTest =
    init.then(offer).then(untrustedReply(reply(Ack, 1, 2))).then(beginReply)
      .then(completeReplyWith(true)).expect(not(replyReleasesOnlyPrefix))

  run bugRetryInsideAckCallbackTest =
    offerTwo.then(resendTick).then(receive(1, 1)).then(acceptReply).then(beginReply)
      .then(resendWith(true)).expect(not(retryWaitsForCallback))

  run bugKeepUnexecutedOnStopTest = offerTwo.then(stopWith(false)).expect(not(stoppedStageClean))

  run bugOfferAfterDeadlineTest =
    pastDeadline.then(offerWith(true, true, false)).expect(not(expiredEventEndsDelivery))

  run bugRetryAfterDeadlineTest = pastDeadline.then(resendTickWith(false)).expect(not(expiredEventEndsDelivery))
}
