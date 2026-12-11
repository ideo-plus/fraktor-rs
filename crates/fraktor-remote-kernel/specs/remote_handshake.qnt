// SPDX-License-Identifier: Apache-2.0
module remote_handshake {
  // Handshake.scala:81-219,242-335 and Association.scala:289-328.
  // One association and one outbound lane. The peer and timer supply events.
  // Known retired UIDs are inputs from the quarantine boundary in the port plan §4.2.
  type Phase = Start | Waiting | Completed | TimedOut | Stopped
  type Peer = { address: str, uid: int }
  type Request = { from: Peer, to: str }
  type Handshake = RequestFrom(Request) | ResponseFrom(Peer)
  type Deferred = NoCompletion | Completing(Handshake)
  type Output = NothingSent | RequestSent(Request) | UserSent
  type Incoming = NoIncoming | Dropped | Delivered(int)
  type Association = {
    phase: Phase, peerUid: int, retired: Set[int],
    timeoutArmed: bool, retryArmed: bool, demand: bool, offer: bool,
    pending: bool, injectionDue: bool, idleLongEnough: bool,
    requests: int, users: int, output: Output,
    deferred: Deferred, inCallback: bool, requestsAtCallback: int,
    replies: int, reply: Peer, incoming: Incoming,
    idleAtCallback: bool, peerAtCallback: int, respondedSinceIdle: bool,
  }

  var association: Association

  pure val local = { address: "local", uid: 11 }
  pure val remote = { address: "remote", uid: 21 }
  pure val replacement = { address: remote.address, uid: 22 }
  pure val request = { from: local, to: remote.address }
  pure val inboundRequest = { from: remote, to: local.address }
  pure val noPeer = { address: "", uid: 0 }

  pure def fresh(uid: int, retired: Set[int]): Association = {
    phase: Start, peerUid: uid, retired: retired, timeoutArmed: true, retryArmed: false,
    demand: false, offer: false, pending: false, injectionDue: false, idleLongEnough: false,
    requests: 0, users: 0, output: NothingSent, deferred: NoCompletion, inCallback: false,
    requestsAtCallback: 0, replies: 0, reply: noPeer, incoming: NoIncoming,
    idleAtCallback: false, peerAtCallback: 0, respondedSinceIdle: false,
  }

  pure def running(a: Association): bool = a.phase != TimedOut and a.phase != Stopped
  pure def available(a: Association): bool = running(a) and not(a.inCallback)

  pure def completeLane(a: Association, cancelDeadline: bool): Association = {
    ...a, phase: Completed, retryArmed: false, timeoutArmed: a.timeoutArmed and not(cancelDeadline),
  }

  pure def sendRequest(a: Association): Association = {
    ...a, demand: false, requests: a.requests + 1, output: RequestSent(request),
    injectionDue: false, idleLongEnough: false,
  }

  action init = association' = fresh(0, Set())
  action initKnown = association' = fresh(remote.uid, Set())

  action firstPullWith(alwaysSend: bool): bool = {
    val a = association
    val known = a.peerUid != 0
    val pulled = if (known) completeLane(a, true) else { ...a, phase: Waiting, retryArmed: true }
    all {
      available(a) and a.phase == Start,
      association' = if (alwaysSend or not(known)) sendRequest(pulled) else pulled,
    }
  }

  action firstPull = firstPullWith(true)

  action nextPull = all {
    available(association) and association.phase != Start and not(association.demand),
    association' = { ...association, demand: true },
  }

  action retryTick = all {
    available(association) and association.retryArmed and association.demand,
    association' = sendRequest(association),
  }

  action offerUser = all {
    available(association) and not(association.offer),
    association' = { ...association, offer: true },
  }

  action sendUserWith(waitForCompletion: bool): bool = {
    val a = association
    all {
      available(a) and a.demand and (a.pending or a.offer),
      a.phase == Completed or not(waitForCompletion),
      association' =
        if (a.pending)
          { ...a, pending: false, demand: false, users: a.users + 1, output: UserSent }
        else if (a.injectionDue) { ...sendRequest(a), pending: true, offer: false }
        else { ...a, offer: false, demand: false, users: a.users + 1, output: UserSent },
    }
  }

  action sendUser = sendUserWith(true)

  action injectTick = all {
    available(association) and association.phase == Completed and not(association.injectionDue),
    association' = { ...association, injectionDue: true },
  }

  action idleElapsed = all {
    available(association) and not(association.idleLongEnough),
    association' = { ...association, idleLongEnough: true, respondedSinceIdle: false },
  }

  action livenessTick = {
    val a = association
    all {
      available(a) and a.phase == Completed and a.demand and a.idleLongEnough and not(a.pending),
      // Handshake.scala:176-178: only the HandshakeRsp marks the association as used again.
      association' = { ...a, demand: false, requests: a.requests + 1, output: RequestSent(request) },
    }
  }

  pure def fromPeer(message: Handshake): Peer =
    match message {
      | RequestFrom(req) => req.from
      | ResponseFrom(peer) => peer
    }

  pure def targetsLocal(message: Handshake): bool =
    match message {
      | RequestFrom(req) => req.to == local.address
      | ResponseFrom(_) => true
    }

  pure def isRequest(message: Handshake): bool =
    match message {
      | RequestFrom(_) => true
      | ResponseFrom(_) => false
    }

  action receiveTouching(
    message: Handshake, controlLane: bool, checkDestination: bool, touchResponse: bool
  ): bool = {
    val a = association
    val from = fromPeer(message)
    // Handshake.scala:255-263 touches on receipt of a control-stream response, before any UID check.
    val responded = not(isRequest(message)) and controlLane and from.address == remote.address
    val received = {
      ...a, idleLongEnough: a.idleLongEnough and not(responded and touchResponse),
      respondedSinceIdle: a.respondedSinceIdle or responded,
    }
    all {
      available(a) and a.deferred == NoCompletion,
      association' =
        if ((isRequest(message) or controlLane) and (not(checkDestination) or targetsLocal(message)) and
            from.address == remote.address and from.uid != local.uid)
          { ...received, deferred: Completing(message) }
        else received,
    }
  }

  action receiveWith(message: Handshake, controlLane: bool, checkDestination: bool): bool =
    receiveTouching(message, controlLane, checkDestination, true)

  action receiveHandshake(message: Handshake, controlLane: bool): bool = receiveWith(message, controlLane, true)

  // Association.scala:295-309 and ArteryTransport.scala:203-209: newIncarnation renews the
  // timestamp only when a different UID replaces one, quarantined ones included (`newQuarantined`
  // keeps uniqueRemoteAddress).
  pure def replacesPeer(previous: int, uid: int, retired: Set[int]): bool =
    uid != previous and (previous != 0 or retired != Set())

  pure def publishCompletion(
    a: Association, message: Handshake, rejectRetired: bool, cancelDeadline: bool, renewAlways: bool
  ): Association = {
    val peer = fromPeer(message)
    val callback = {
      ...a, deferred: NoCompletion, inCallback: true, requestsAtCallback: a.requests,
      idleAtCallback: a.idleLongEnough, peerAtCallback: a.peerUid,
    }
    if (rejectRetired and a.retired.contains(peer.uid)) callback
    else {
      val registered = {
        ...callback, peerUid: peer.uid,
        idleLongEnough: a.idleLongEnough and not(renewAlways or replacesPeer(a.peerUid, peer.uid, a.retired)),
        replies: if (isRequest(message)) a.replies + 1 else a.replies,
        reply: if (isRequest(message)) local else a.reply,
      }
      // Handshake.scala:146-157 registers the lane listener on the first pull.
      if (a.phase == Waiting) completeLane(registered, cancelDeadline) else registered
    }
  }

  action completeRenewing(rejectRetired: bool, cancelDeadline: bool, renewAlways: bool): bool = {
    val a = association
    all {
      available(a) and a.deferred != NoCompletion,
      association' = match a.deferred {
        | Completing(message) => publishCompletion(a, message, rejectRetired, cancelDeadline, renewAlways)
        | NoCompletion => a
      },
    }
  }

  action completeWith(rejectRetired: bool, cancelDeadline: bool): bool =
    completeRenewing(rejectRetired, cancelDeadline, false)

  action completeHandshake = completeWith(true, true)

  action reenterWith(deferPull: bool): bool = all {
    association.inCallback,
    association' = if (deferPull) association else sendRequest(association),
  }

  action reentrantPull = reenterWith(true)

  action finishCallback = all {
    association.inCallback,
    association' = { ...association, inCallback: false },
  }

  action receiveUser(uid: int): bool = all {
    available(association) and association.deferred == NoCompletion,
    association' = { ...association, incoming:
      if (uid == association.peerUid and not(association.retired.contains(uid))) Delivered(uid) else Dropped },
  }

  pure def shutDown(a: Association, phase: Phase): Association = {
    ...a, phase: phase, timeoutArmed: false, retryArmed: false,
    demand: false, offer: false, pending: false, deferred: NoCompletion, inCallback: false,
  }

  action timeoutWith(cleanup: bool): bool = all {
    available(association) and association.timeoutArmed,
    association' = if (cleanup) shutDown(association, TimedOut) else { ...association, phase: TimedOut },
  }

  action timeout = timeoutWith(true)

  action cancelLane = all {
    running(association),
    association' = shutDown(association, Stopped),
  }

  action restartLane = all {
    not(running(association)),
    association' = fresh(association.peerUid, association.retired),
  }

  action retirePeer = all {
    available(association) and association.peerUid != 0,
    association' = fresh(0, association.retired.union(Set(association.peerUid))),
  }

  action step = {
    nondet message = Set(
      RequestFrom(inboundRequest), RequestFrom({ ...inboundRequest, to: "wrong" }),
      RequestFrom({ from: local, to: local.address }),
      ResponseFrom(remote), ResponseFrom(replacement), ResponseFrom({ ...remote, address: "other" })
    ).oneOf()
    nondet controlLane = Bool.oneOf()
    nondet uid = Set(remote.uid, replacement.uid, 99).oneOf()
    any {
      firstPull, nextPull, retryTick, offerUser, sendUser, injectTick, idleElapsed, livenessTick,
      receiveHandshake(message, controlLane), completeHandshake, finishCallback, reentrantPull,
      receiveUser(uid), timeout, cancelLane, restartLane, retirePeer,
    }
  }

  val beginsWithRequest =
    Set(Waiting, Completed).contains(association.phase) implies association.requests >= 1

  val userAfterCompletion =
    association.users > 0 implies association.peerUid != 0 and association.requests > 0

  val canonicalDestination =
    match association.deferred {
      | Completing(message) => targetsLocal(message) and fromPeer(message).address == remote.address
      | NoCompletion => true
    }

  val retiredUidNotCompleted =
    not(association.retired.contains(association.peerUid)) and
      match association.incoming {
        | Delivered(uid) => not(association.retired.contains(uid))
        | _ => true
      }

  val terminalLaneClean =
    not(running(association)) implies
      not(association.timeoutArmed or association.retryArmed or association.pending or association.offer) and
        association.deferred == NoCompletion and not(association.inCallback)

  val timersMatchLanePhase =
    association.timeoutArmed == Set(Start, Waiting).contains(association.phase) and
      association.retryArmed == (association.phase == Waiting)

  val callbackDoesNotSend =
    association.inCallback implies association.requests == association.requestsAtCallback

  val renewsOnlyOnReplacement =
    association.inCallback implies association.idleLongEnough == (
      association.idleAtCallback and
        not(replacesPeer(association.peerAtCallback, association.peerUid, association.retired))
    )

  val responseRenews = association.respondedSinceIdle implies not(association.idleLongEnough)

  val invariant = and {
    beginsWithRequest, userAfterCompletion, canonicalDestination,
    retiredUidNotCompleted, terminalLaneClean, callbackDoesNotSend, timersMatchLanePhase,
    renewsOnlyOnReplacement, responseRenews,
  }

  action mutantFirstPullStep = any { step, firstPullWith(false) }
  action mutantEarlyMessageStep = any { step, sendUserWith(false) }
  action mutantDestinationStep = any {
    step, receiveWith(RequestFrom({ ...inboundRequest, to: "wrong" }), true, false),
  }
  action mutantStaleResponseStep = any { step, completeWith(false, true) }
  action mutantTimeoutStep = any { step, timeoutWith(false) }
  action mutantCallbackStep = any { step, reenterWith(false) }
  action mutantCompletedDeadlineStep = any { step, completeWith(true, false) }
  action mutantRenewEveryRegistrationStep = any { step, completeRenewing(true, true, true) }
  action mutantSkipResponseTouchStep = any { step, receiveTouching(ResponseFrom(remote), true, true, false) }

  run firstPullSendsRequestTest =
    init.then(firstPull).expect(association.output == RequestSent(request) and association.retryArmed)
      .then(initKnown).then(firstPull).expect(and {
        association.phase == Completed, association.output == RequestSent(request),
        not(association.timeoutArmed or association.retryArmed),
      })

  run waitAndRetryTest =
    init.then(firstPull).then(offerUser).then(nextPull)
      .then(retryTick).expect(association.requests == 2 and association.users == 0)
      .then(receiveHandshake(ResponseFrom(remote), true))
      .expect(association.phase == Waiting and association.offer and association.peerUid == 0)
      .then(completeHandshake).expect(association.phase == Completed and timersMatchLanePhase)
      .then(reentrantPull).then(finishCallback)
      .then(nextPull).then(sendUser)
      .expect(association.output == UserSent and association.users == 1 and not(association.retryArmed))

  run requestCompletesAndRespondsTest =
    init.then(receiveUser(99)).expect(association.incoming == Dropped)
      .then(receiveHandshake(RequestFrom({ ...inboundRequest, to: "wrong" }), true))
      .expect(association.deferred == NoCompletion and association.replies == 0)
      .then(receiveHandshake(RequestFrom({ from: local, to: local.address }), true))
      .expect(association.deferred == NoCompletion)
      .then(receiveHandshake(RequestFrom(inboundRequest), false)).then(completeHandshake)
      .expect(association.reply == local and association.replies == 1 and association.peerUid == remote.uid)
      .then(finishCallback).then(receiveUser(remote.uid)).expect(association.incoming == Delivered(remote.uid))

  run lateResponseCannotRestoreOldUidTest =
    initKnown.then(retirePeer).then(firstPull)
      .then(receiveHandshake(ResponseFrom(replacement), true)).then(completeHandshake).then(finishCallback)
      .then(idleElapsed).then(receiveHandshake(ResponseFrom(remote), true))
      .expect(not(association.idleLongEnough) and association.peerUid == replacement.uid)
      .then(completeHandshake).then(finishCallback)
      .expect(association.peerUid == replacement.uid)
      .then(receiveUser(remote.uid)).expect(association.incoming == Dropped)

  run requestTimestampsTest =
    init.then(idleElapsed)
      .then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake)
      .expect(association.idleLongEnough and association.peerUid == remote.uid)
      .then(finishCallback)
      .then(receiveHandshake(RequestFrom(inboundRequest), true)).then(completeHandshake)
      .expect(association.idleLongEnough and association.replies == 2)
      .then(finishCallback)
      .then(receiveHandshake(RequestFrom({ ...inboundRequest, from: replacement }), true))
      .expect(association.idleLongEnough and association.peerUid == remote.uid)
      .then(completeHandshake)
      .expect(not(association.idleLongEnough) and association.peerUid == replacement.uid)
      .then(finishCallback)

  run requestAfterQuarantineRenewsTest =
    initKnown.then(retirePeer).then(idleElapsed)
      .then(receiveHandshake(RequestFrom({ ...inboundRequest, from: replacement }), true))
      .expect(association.idleLongEnough and association.peerUid == 0)
      .then(completeHandshake)
      .expect(not(association.idleLongEnough) and association.peerUid == replacement.uid)
      .then(finishCallback)

  run responseFromLocalUidTouchesTest =
    init.then(firstPull).then(idleElapsed)
      .then(receiveHandshake(ResponseFrom({ ...remote, uid: local.uid }), true))
      .expect(not(association.idleLongEnough) and association.deferred == NoCompletion)

  run timeoutAndCancellationTest =
    init.then(firstPull).then(offerUser).then(receiveHandshake(ResponseFrom(remote), true))
      .then(timeout).expect(association.phase == TimedOut and terminalLaneClean)
      .then(restartLane).then(firstPull).expect(association.requests == 1 and association.users == 0)
      .then(initKnown).then(firstPull).then(injectTick).then(nextPull).then(offerUser).then(sendUser)
      .expect(association.pending).then(cancelLane).expect(association.phase == Stopped and terminalLaneClean)

  action peerKnownBeforePull =
    init.then(receiveHandshake(RequestFrom(inboundRequest), false)).then(completeHandshake).then(finishCallback)

  run deadlineBeforeFirstPullTest =
    peerKnownBeforePull.expect(association.phase == Start and association.peerUid == remote.uid and association.timeoutArmed)
      .then(timeout).expect(association.phase == TimedOut and terminalLaneClean)
      .then(peerKnownBeforePull).then(firstPull).expect(and {
        association.phase == Completed, association.output == RequestSent(request),
        not(association.timeoutArmed or association.retryArmed),
      })

  run injectThenDrainPendingTest =
    initKnown.then(firstPull).then(injectTick).then(offerUser).then(nextPull).then(sendUser)
      .expect(association.output == RequestSent(request) and association.pending and association.users == 0)
      .then(nextPull).then(sendUser)
      .expect(association.output == UserSent and association.users == 1 and not(association.pending))

  run idleLivenessProbeTest =
    initKnown.then(firstPull).then(idleElapsed).then(nextPull).then(livenessTick)
      .expect(association.output == RequestSent(request) and association.requests == 2 and association.users == 0)

  run bugSkipFirstRequestForKnownPeerTest =
    initKnown.then(firstPullWith(false)).expect(not(beginsWithRequest))

  run bugSendUserBeforeResponseTest =
    init.then(firstPull).then(nextPull).then(offerUser).then(sendUserWith(false)).expect(not(userAfterCompletion))

  run bugAcceptWrongDestinationTest =
    init.then(receiveWith(RequestFrom({ ...inboundRequest, to: "wrong" }), true, false))
      .expect(not(canonicalDestination))

  run bugRestoreRetiredUidTest =
    initKnown.then(retirePeer).then(receiveHandshake(ResponseFrom(remote), true))
      .then(completeWith(false, true)).expect(not(retiredUidNotCompleted))

  run bugKeepDeferredAtTimeoutTest =
    init.then(firstPull).then(receiveHandshake(ResponseFrom(remote), true))
      .then(timeoutWith(false)).expect(not(terminalLaneClean))

  run bugSendRequestFromCompletionCallbackTest =
    init.then(firstPull).then(receiveHandshake(ResponseFrom(remote), true)).then(completeHandshake)
      .then(reenterWith(false)).expect(not(callbackDoesNotSend))

  run bugKeepDeadlineAfterLaneCompletesTest =
    init.then(firstPull).then(receiveHandshake(ResponseFrom(remote), true)).then(completeWith(true, false))
      .expect(association.phase == Completed and not(timersMatchLanePhase))
      .then(finishCallback).then(timeout).expect(association.phase == TimedOut)

  run bugRenewEveryRegistrationTest =
    init.then(idleElapsed).then(receiveHandshake(RequestFrom(inboundRequest), true))
      .then(completeRenewing(true, true, true)).expect(not(renewsOnlyOnReplacement))

  run bugSkipResponseTouchTest =
    init.then(firstPull).then(idleElapsed).then(receiveTouching(ResponseFrom(remote), true, true, false))
      .expect(not(responseRenews))
}
