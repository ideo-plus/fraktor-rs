// SPDX-License-Identifier: Apache-2.0
module remote_quarantine {
  // ArteryTransport.scala:108-229,961-991, Association.scala:289-341,399-411,549-678,1210-1263,
  // and InboundQuarantineCheck.scala:43-83. One address, two UIDs, and three inbound lanes.
  // A stop tick is the stop-quarantined-after-idle callback. Two unused ticks stand for the
  // registry's remove-quarantined-association-after deadline; the timers have separate effects.
  type Lane = Control | Ordinary | Large
  type Kind = Payload | Heartbeat | Quarantined
  type Packet = { uid: int, lane: Lane, kind: Kind, propagateHarmless: bool }
  type Frame = NoFrame | PendingFrame(Packet)
  type Notice = NoNotice | PendingNotice(int) | PublishingNotice({ uid: int, harmless: bool })
  type Streams = Active | Idle | Removed
  type Outcome =
    | NoOutcome | OrdinarySent(int) | ProbeSent | ControlSent | SendDropped
    | Checked({ packet: Packet, delivered: bool, replied: bool })
  type Association = {
    uid: int, incarnation: int, known: Set[int], quarantined: Set[int], harmless: Set[int],
    retained: Set[int], streams: Streams, stopArmed: bool, unusedTicks: int,
    frame: Frame, notice: Notice, outcome: Outcome,
  }

  var association: Association

  pure val removeAfter = 2
  pure val fresh: Association = {
    uid: 0, incarnation: 1, known: Set(), quarantined: Set(), harmless: Set(),
    retained: Set(), streams: Active, stopArmed: false, unusedTicks: 0,
    frame: NoFrame, notice: NoNotice, outcome: NoOutcome,
  }

  pure def gated(a: Association): bool = a.quarantined.contains(a.uid)

  action init = association' = fresh

  // Completing another handshake changes the current UID, while preserving every UID marker.
  action handshakeWith(uid: int, keepMarkers: bool): bool = {
    val a = association
    val changed = a.uid != 0 and a.uid != uid
    all {
      a.streams != Removed,
      association' = {
        ...a, uid: uid, incarnation: if (changed) a.incarnation + 1 else a.incarnation,
        known: a.known.union(Set(uid)), unusedTicks: 0,
        stopArmed: a.stopArmed and not(changed),
        quarantined: if (keepMarkers) a.quarantined else Set(),
        harmless: if (keepMarkers) a.harmless else Set(),
        outcome: NoOutcome,
      },
    }
  }

  action handshake(uid: int): bool = handshakeWith(uid, true)

  action requestQuarantineWith(uid: int, harmless: bool, closeBeforeNotice: bool): bool = {
    val a = association
    val mark = a.streams != Removed and uid != 0 and uid == a.uid and not(gated(a))
    all {
      a.notice == NoNotice,
      association' = if (mark) {
        ...a, retained: a.retained.union(Set(uid)), notice: PendingNotice(uid),
        stopArmed: true, unusedTicks: 0, outcome: NoOutcome,
        quarantined: if (closeBeforeNotice) a.quarantined.union(Set(uid)) else a.quarantined,
        harmless: if (harmless and closeBeforeNotice) a.harmless.union(Set(uid)) else a.harmless,
      } else a,
    }
  }

  action requestQuarantine(uid: int, harmless: bool): bool = requestQuarantineWith(uid, harmless, true)

  action beginNotice = match association.notice {
    | PendingNotice(uid) => association' = {
      ...association, notice: PublishingNotice({ uid: uid, harmless: association.harmless.contains(uid) }),
    }
    | _ => all { false, association' = association }
  }

  pure def sendOrdinary(a: Association, bypassGate: bool): Association =
    if (a.streams != Removed and a.uid != 0 and (bypassGate or not(gated(a))))
      { ...a, streams: Active, outcome: OrdinarySent(a.uid) }
    else { ...a, outcome: SendDropped }

  action offerOrdinary = association' = sendOrdinary(association, false)

  action reentrantOffer(bypassGate: bool): bool = match association.notice {
    | PublishingNotice(_) => association' = sendOrdinary(association, bypassGate)
    | _ => all { false, association' = association }
  }

  action reentrantSend = reentrantOffer(false)

  action finishNotice = match association.notice {
    | PublishingNotice(_) => association' = { ...association, notice: NoNotice }
    | _ => all { false, association' = association }
  }

  action sendProbe = {
    val a = association
    association' = if (a.streams == Removed) { ...a, outcome: SendDropped }
      else { ...a, streams: Active, stopArmed: gated(a), outcome: ProbeSent }
  }

  action sendControl = {
    val a = association
    association' = if (a.streams == Removed) { ...a, outcome: SendDropped }
      else { ...a, streams: Active, stopArmed: gated(a), outcome: ControlSent }
  }

  action deferInbound(packet: Packet): bool = all {
    association.frame == NoFrame,
    association' = { ...association, frame: PendingFrame(packet) },
  }

  pure def canReply(a: Association, packet: Packet): bool =
    packet.kind == Payload and (packet.propagateHarmless or not(a.harmless.contains(packet.uid)))

  // The frame can be waiting when quarantine commits. Check its UID at delivery time.
  action checkInboundWith(ignoreMarker: bool, ignoreReplyRules: bool): bool = match association.frame {
    | PendingFrame(packet) => {
      val a = association
      val marked = a.quarantined.contains(packet.uid)
      association' = {
        ...a, frame: NoFrame, outcome: Checked({
          packet: packet,
          delivered: a.known.contains(packet.uid) and (ignoreMarker or not(marked)),
          replied: marked and (ignoreReplyRules or canReply(a, packet)),
        }),
      }
    }
    | NoFrame => all { false, association' = association }
  }

  action checkInbound = checkInboundWith(false, false)

  action tickUnused = all {
    association.streams != Removed and association.unusedTicks < removeAfter,
    association' = { ...association, unusedTicks: association.unusedTicks + 1 },
  }

  action stopWith(keepMarkers: bool): bool = {
    val a = association
    all {
      a.streams == Active and a.stopArmed and gated(a),
      association' = {
        ...a, streams: Idle, stopArmed: false, outcome: NoOutcome,
        quarantined: if (keepMarkers) a.quarantined else Set(),
        harmless: if (keepMarkers) a.harmless else Set(),
      },
    }
  }

  action stopIdleLanes = stopWith(true)

  action removeWith(waitForExpiry: bool): bool = {
    val a = association
    all {
      a.streams != Removed and (gated(a) or a.uid == 0),
      not(waitForExpiry) or a.unusedTicks == removeAfter,
      association' = {
        ...fresh, streams: Removed, unusedTicks: a.unusedTicks, frame: a.frame,
      },
    }
  }

  action removeUnused = removeWith(true)

  action recreate = all {
    association.streams == Removed,
    association' = { ...fresh, frame: association.frame },
  }

  action step = {
    nondet uid = Set(1, 2).oneOf()
    nondet lane = Set(Control, Ordinary, Large).oneOf()
    nondet kind = Set(Payload, Heartbeat, Quarantined).oneOf()
    nondet setting = Bool.oneOf()
    any {
      handshake(uid), requestQuarantine(uid, setting), beginNotice, offerOrdinary, reentrantSend,
      finishNotice, sendProbe, sendControl, deferInbound({ uid: uid, lane: lane, kind: kind, propagateHarmless: setting }),
      checkInbound, tickUnused, stopIdleLanes, removeUnused, recreate,
    }
  }

  // Retention is an obligation set by quarantine and discharged only by registry removal.
  val markerLifetime =
    association.quarantined == association.retained and association.harmless.subseteq(association.quarantined)

  val markerInstalledBeforeNotice = match association.notice {
    | PendingNotice(uid) => association.quarantined.contains(uid)
    | PublishingNotice(event) => association.quarantined.contains(event.uid) and
        event.harmless == association.harmless.contains(event.uid)
    | NoNotice => true
  }

  val ordinarySendRespectsGate = match association.outcome {
    | OrdinarySent(uid) => association.streams != Removed and not(association.quarantined.contains(uid))
    | _ => true
  }

  val deliveryRespectsOrigin = match association.outcome {
    | Checked(result) => result.delivered ==
        (association.known.contains(result.packet.uid) and not(association.quarantined.contains(result.packet.uid)))
    | _ => true
  }

  val replyRespectsKind = match association.outcome {
    | Checked(result) => result.replied ==
        (association.quarantined.contains(result.packet.uid) and canReply(association, result.packet))
    | _ => true
  }

  val removalRequiresExpiry =
    association.streams == Removed implies
      association.unusedTicks >= removeAfter and association.known == Set() and not(association.stopArmed)

  val removedInstanceCannotSend =
    association.streams == Removed implies
      Set(NoOutcome, SendDropped).contains(association.outcome) or
        match association.outcome {
          | Checked(result) => not(result.delivered or result.replied)
          | _ => false
        }

  val invariant = and {
    markerLifetime, markerInstalledBeforeNotice, ordinarySendRespectsGate, deliveryRespectsOrigin,
    replyRespectsKind, removalRequiresExpiry, removedInstanceCannotSend,
  }

  action mutantEarlyNoticeStep = any { step, requestQuarantineWith(1, false, false) }
  action mutantBypassInboundStep = any { step, checkInboundWith(true, false) }
  action mutantReentrantSendStep = any { step, reentrantOffer(true) }
  action mutantForgetOnStopStep = any { step, stopWith(false) }
  action mutantForgetOnHandshakeStep = any { step, handshakeWith(2, false) }
  action mutantEchoQuarantineStep = any { step, checkInboundWith(false, true) }
  action mutantEarlyRemoveStep = any { step, removeWith(false) }

  pure def packet(uid: int, lane: Lane, kind: Kind, propagate: bool): Packet =
    { uid: uid, lane: lane, kind: kind, propagateHarmless: propagate }

  pure def checked(input: Packet, delivered: bool, replied: bool): Outcome =
    Checked({ packet: input, delivered: delivered, replied: replied })

  action quarantineFirst = init.then(handshake(1)).then(requestQuarantine(1, false))
  action publishFirst = quarantineFirst.then(beginNotice).then(finishNotice)

  run onlyMatchingKnownUidTest =
    init.then(requestQuarantine(1, false)).expect(association.notice == NoNotice)
      .then(handshake(1)).then(requestQuarantine(2, true)).expect(association.quarantined == Set())
      .then(requestQuarantine(1, false)).then(beginNotice)
      .expect(association.notice == PublishingNotice({ uid: 1, harmless: false }) and gated(association))
      .then(finishNotice).then(requestQuarantine(1, true))
      .expect(association.notice == NoNotice and association.harmless == Set())

  run probeCannotReleaseSameUidTest =
    publishFirst.then(stopIdleLanes).then(sendProbe).expect(association.outcome == ProbeSent)
      .then(sendControl).expect(association.outcome == ControlSent)
      .then(handshake(1)).then(offerOrdinary)
      .expect(association.incarnation == 1 and gated(association) and association.outcome == SendDropped)

  run newUidReleasesGateButKeepsOldMarkerTest =
    publishFirst.then(handshake(2)).then(offerOrdinary)
      .expect(association.incarnation == 2 and not(association.stopArmed) and association.outcome == OrdinarySent(2))
      .then(deferInbound(packet(1, Control, Payload, false))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Control, Payload, false), false, true))
      .then(deferInbound(packet(1, Ordinary, Payload, false))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Ordinary, Payload, false), false, true))
      .then(deferInbound(packet(1, Large, Payload, false))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Large, Payload, false), false, true))
      .then(deferInbound(packet(2, Large, Payload, false))).then(checkInbound)
      .expect(association.outcome == checked(packet(2, Large, Payload, false), true, false))

  run inFlightAndReentrantSendAreGatedTest =
    init.then(handshake(1)).then(deferInbound(packet(1, Ordinary, Payload, false)))
      .then(requestQuarantine(1, false)).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Ordinary, Payload, false), false, true))
      .then(beginNotice).then(reentrantSend).expect(association.outcome == SendDropped)
      .then(finishNotice)

  run idleStopPreservesMarkerUntilRemovalTest =
    publishFirst.then(stopIdleLanes)
      .expect(association.streams == Idle and gated(association) and not(association.stopArmed))
      .then(tickUnused).then(tickUnused).then(removeUnused)
      .expect(association.known == Set() and association.streams == Removed)
      .then(sendProbe).expect(association.outcome == SendDropped)
      .then(sendControl).expect(association.outcome == SendDropped)
      .then(offerOrdinary).expect(association.outcome == SendDropped)
      .then(recreate).then(handshake(2)).then(offerOrdinary).expect(association.outcome == OrdinarySent(2))

  run harmlessAndControlReplyRulesTest =
    init.then(handshake(1)).then(requestQuarantine(1, true)).then(beginNotice)
      .expect(association.notice == PublishingNotice({ uid: 1, harmless: true }))
      .then(finishNotice)
      .then(deferInbound(packet(1, Ordinary, Payload, false))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Ordinary, Payload, false), false, false))
      .then(deferInbound(packet(1, Ordinary, Payload, true))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Ordinary, Payload, true), false, true))
      .then(deferInbound(packet(1, Control, Heartbeat, true))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Control, Heartbeat, true), false, false))
      .then(deferInbound(packet(1, Control, Quarantined, true))).then(checkInbound)
      .expect(association.outcome == checked(packet(1, Control, Quarantined, true), false, false))

  run bugPublishBeforeInstallingMarkerTest =
    init.then(handshake(1)).then(requestQuarantineWith(1, false, false)).expect(not(markerInstalledBeforeNotice))

  run bugForwardParkedFrameAfterQuarantineTest =
    init.then(handshake(1)).then(deferInbound(packet(1, Large, Payload, false)))
      .then(requestQuarantine(1, false)).then(checkInboundWith(true, false)).expect(not(deliveryRespectsOrigin))

  run bugReentrantSendBypassesGateTest =
    quarantineFirst.then(beginNotice).then(reentrantOffer(true)).expect(not(ordinarySendRespectsGate))

  run bugIdleStopErasesMarkerTest = publishFirst.then(stopWith(false)).expect(not(markerLifetime))

  run bugHandshakeErasesOldMarkerTest = publishFirst.then(handshakeWith(2, false)).expect(not(markerLifetime))

  run bugReplyToQuarantineNoticeTest =
    publishFirst.then(deferInbound(packet(1, Control, Quarantined, false)))
      .then(checkInboundWith(false, true)).expect(not(replyRespectsKind))

  run bugRemoveBeforeUnusedDeadlineTest = publishFirst.then(removeWith(false)).expect(not(removalRequiresExpiry))
}
