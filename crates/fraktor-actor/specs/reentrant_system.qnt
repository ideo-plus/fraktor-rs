// SPDX-License-Identifier: Apache-2.0
// One active caller A, one top-level name, two potential creators. A helper
// may dispatch the new child while A is inside receive. Never dispatch A twice.
module reentrant_system {
  type State = { owners: Set[int], installed: bool, created: bool, stopPending: bool,
                 closed: bool, busy: bool, inChild: bool, queued: int, received: int,
                 sent: int, dead: int, terminated: bool }
  var s: State
  action init = s' = {owners: Set(), installed: false, created: false, stopPending: false,
    closed: false, busy: false, inChild: false, queued: 0, received: 0, sent: 0, dead: 0, terminated: false}

  action enter = all { not(s.busy), s' = s.with("busy", true) }
  action leave = all { s.busy, s' = s.with("busy", false) }
  action reserve(id: int): bool = all { s.owners == Set(), not(s.terminated),
    s' = s.with("owners", s.owners.union(Set(id))) }
  action install = all { s.owners != Set(), not(s.installed), s' = s.with("installed", true) }
  action create = all { s.installed, not(s.created), s' = s.with("created", true) }
  action tell = all { s.owners != Set(), s.sent < 3,
    s' = if (s.closed) s.with("sent", s.sent+1).with("dead", s.dead+1)
         else s.with("sent", s.sent+1).with("queued", s.queued+1) }
  action stop = all { s.owners != Set(), not(s.closed), s' = s.with("stopPending", true) }
  action beginDelivery = all { s.created, not(s.closed), not(s.stopPending), not(s.inChild), s.queued > 0,
    s' = s.with("inChild", true).with("queued", s.queued-1).with("received", s.received+1) }
  action endDelivery = all { s.inChild, s' = s.with("inChild", false) }
  action close = all { s.created, s.stopPending, not(s.inChild),
    s' = s.with("closed", true).with("stopPending", false).with("queued", 0).with("dead", s.dead+s.queued) }
  action shutdown = all { not(s.terminated), s' = s.with("terminated", true)
    .with("stopPending", s.owners != Set() and not(s.closed)) }
  action step = any {enter, leave, reserve(1), reserve(2), install, create, tell, stop,
    beginDelivery, endDelivery, close, shutdown}
  val invariant = and { s.owners.size() <= 1, s.received == 0 or s.created,
    not(s.inChild and s.closed), s.sent == s.queued+s.received+s.dead,
    not(s.closed) or (s.queued == 0 and s.created) }

  run nestedDeliveryTest = init.then(enter).then(reserve(1)).then(tell).then(install).then(create)
    .then(beginDelivery).expect(s.busy and s.inChild).then(endDelivery).then(leave)
  run shutdownDuringAdmissionTest = init.then(reserve(2)).then(tell).then(shutdown).then(install)
    .then(create).then(close).then(tell).expect(s.closed and s.dead == 2 and invariant)
}
