// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One association with its outbound control lane (`Handshake.scala:81-335`,
//! `Association.scala:289-328`).

use fraktor_actor_kernel::kernel::actor::address::Address;
use fraktor_remote_kernel_domain::handshake::{HandshakeAcceptance, HandshakeKind, HandshakePhase};
use fraktor_remote_port::{RemoteClockPort, RemoteTimerPort, TimerKey};

use super::{AssociationState, HandshakeMessage, HandshakeOutlet, HandshakeSettings, OutboundItem};
use crate::kernel::control::{HandshakeReq, HandshakeRsp, UniqueAddress};

/// The sans-IO association between the local system and one remote address.
///
/// It runs the `OutboundHandshake` stage of the outbound lane and the `InboundHandshake`
/// admission of the association. A completed inbound handshake is published to the lane later,
/// as the `uniqueRemoteAddress` listener runs through an async callback; while that callback
/// runs, the lane does not push.
pub struct ArteryAssociation<M, O, T, C> {
  local: UniqueAddress,
  remote: Address,
  settings: HandshakeSettings,
  state: AssociationState,
  phase: HandshakePhase,
  demand: bool,
  offered: Option<M>,
  pending: Option<M>,
  injection_due: bool,
  deferred: Option<HandshakeMessage>,
  in_callback: bool,
  outlet: O,
  timers: T,
  clock: C,
}

impl<M, O, T, C> ArteryAssociation<M, O, T, C>
where
  O: HandshakeOutlet<M>,
  T: RemoteTimerPort,
  C: RemoteClockPort,
{
  /// Starts the lane of an association with `state` (`preStart`): the handshake deadline and the
  /// liveness probe are armed.
  #[must_use]
  pub fn new(
    local: UniqueAddress,
    remote: Address,
    settings: HandshakeSettings,
    state: AssociationState,
    outlet: O,
    timers: T,
    clock: C,
  ) -> Self {
    let mut association = Self {
      local,
      remote,
      settings,
      state,
      phase: HandshakePhase::Start,
      demand: false,
      offered: None,
      pending: None,
      injection_due: false,
      deferred: None,
      in_callback: false,
      outlet,
      timers,
      clock,
    };
    association.start_lane();
    association
  }

  /// Downstream pulls. The first pull always sends a `HandshakeReq`: a known peer completes the
  /// lane at once, an unknown one makes it wait and retry. A pull during the completion callback
  /// is deferred.
  pub fn pull(&mut self) {
    if self.in_callback || !self.phase.is_running() {
      return;
    }
    match self.phase.on_first_pull(self.state.peer_uid().is_some()) {
      | Some(next) => {
        self.phase = next;
        if next == HandshakePhase::Completed {
          self.cancel_handshake_timers();
        } else {
          self.timers.schedule_with_fixed_delay(TimerKey::HandshakeRetry, self.settings.retry_interval);
        }
        self.push_handshake_req();
      },
      | None => self.demand = true,
    }
  }

  /// Upstream offers a user message; it is handed back while another one waits.
  ///
  /// # Errors
  ///
  /// The message itself when the lane already holds an offered message.
  pub fn offer(&mut self, message: M) -> Result<(), M> {
    if self.offered.is_some() || !self.phase.is_running() {
      return Err(message);
    }
    self.offered = Some(message);
    Ok(())
  }

  /// Pushes the next user message downstream once the handshake completed (`onPush`, `onPull`).
  /// When the inject tick fired, a `HandshakeReq` goes first and the message waits.
  pub fn push_next(&mut self) {
    if self.in_callback || !self.demand || !self.phase.passes_user_messages() {
      return;
    }
    if let Some(message) = self.pending.take() {
      self.push_user(message);
    } else if let Some(message) = self.offered.take() {
      if self.injection_due {
        self.push_handshake_req();
        self.pending = Some(message);
      } else {
        self.push_user(message);
      }
    }
  }

  /// A timer of the lane fired.
  pub fn on_timer(&mut self, key: TimerKey) {
    if self.in_callback || !self.phase.is_running() {
      return;
    }
    match key {
      | TimerKey::HandshakeRetry => {
        if self.phase.retry_armed() && self.demand {
          self.push_handshake_req();
        }
      },
      | TimerKey::InjectHandshake => {
        if self.phase.passes_user_messages() {
          self.injection_due = true;
        }
      },
      | TimerKey::LivenessProbe => self.probe_liveness(),
      | TimerKey::HandshakeTimeout => {
        if let Some(next) = self.phase.on_deadline() {
          self.shut_down(next);
        }
      },
      | TimerKey::AdvertisementResend => {},
    }
  }

  /// An inbound stream received a handshake message (`InboundHandshake.onPush`). An admitted one
  /// completes the association later, in [`Self::complete_handshake`]; returns whether it was
  /// admitted. A control-stream response from the peer's address records use before any UID check.
  pub fn receive_handshake(&mut self, message: HandshakeMessage, control_stream: bool) -> bool {
    if self.in_callback || self.deferred.is_some() || !self.phase.is_running() {
      return false;
    }
    let (kind, from, targets_local) = match &message {
      | HandshakeMessage::Request(request) => {
        (HandshakeKind::Request, request.from(), request.to() == self.local.address())
      },
      | HandshakeMessage::Response(response) => (HandshakeKind::Response, response.from(), true),
    };
    let from_peer = from.address() == &self.remote;
    if HandshakeAcceptance::records_use(kind, control_stream, from_peer) {
      self.state.touch(self.clock.now_nanos());
    }
    let admitted =
      HandshakeAcceptance::completes(kind, control_stream, targets_local, from_peer, from.uid(), self.local.uid());
    if admitted {
      self.deferred = Some(message);
    }
    admitted
  }

  /// Completes the admitted handshake (`completeHandshake`) and enters the lane's
  /// `uniqueRemoteAddress` callback. A retired UID is not registered; a request is answered with
  /// a `HandshakeRsp`. Replacing an existing UID records use for the new incarnation.
  pub fn complete_handshake(&mut self) {
    let Some(message) = self.deferred.take() else {
      return;
    };
    self.in_callback = true;
    let (from, request) = match &message {
      | HandshakeMessage::Request(request) => (request.from(), true),
      | HandshakeMessage::Response(response) => (response.from(), false),
    };
    let renews = self.state.is_replaced_by(from.uid());
    if !self.state.register(from.uid()) {
      return;
    }
    if renews {
      self.state.touch(self.clock.now_nanos());
    }
    if request {
      self.outlet.reply(HandshakeRsp::new(self.local.clone()));
    }
    let next = self.phase.on_peer_known();
    if next != self.phase {
      self.phase = next;
      self.cancel_handshake_timers();
    }
  }

  /// The lane's callback returned.
  pub const fn finish_callback(&mut self) {
    self.in_callback = false;
  }

  /// Whether a user message from `origin_uid` is delivered (`isKnownOrigin`); others are dropped.
  #[must_use]
  pub fn admit_user(&self, origin_uid: u64) -> bool {
    self.state.is_known_origin(origin_uid)
  }

  /// Cancels the lane (`postStop`): timers, waiting messages, and the deferred completion go.
  pub fn cancel(&mut self) {
    if let Some(next) = self.phase.on_stop() {
      self.shut_down(next);
    }
  }

  /// Restarts a lane that timed out or stopped; the association keeps its peer and retired UIDs.
  pub fn restart_lane(&mut self) {
    if !self.phase.is_running() {
      self.reset_lane();
    }
  }

  /// Quarantines the peer: its UID is retired and a new lane must handshake with the next
  /// incarnation.
  pub fn quarantine_peer(&mut self) {
    if self.in_callback || !self.phase.is_running() || self.state.peer_uid().is_none() {
      return;
    }
    self.state.retire_peer();
    self.shut_down(HandshakePhase::Stopped);
    self.reset_lane();
  }

  /// The lane's phase.
  #[must_use]
  pub const fn phase(&self) -> HandshakePhase {
    self.phase
  }

  /// The association's peer.
  #[must_use]
  pub const fn state(&self) -> &AssociationState {
    &self.state
  }

  /// Whether downstream pulled and nothing was pushed since.
  #[must_use]
  pub const fn has_demand(&self) -> bool {
    self.demand
  }

  /// Whether upstream offered a message the lane has not taken.
  #[must_use]
  pub const fn has_offer(&self) -> bool {
    self.offered.is_some()
  }

  /// Whether a user message waits behind an injected `HandshakeReq`.
  #[must_use]
  pub const fn has_pending(&self) -> bool {
    self.pending.is_some()
  }

  /// Whether the next user message is preceded by a `HandshakeReq`.
  #[must_use]
  pub const fn injection_due(&self) -> bool {
    self.injection_due
  }

  /// The admitted handshake that waits for completion.
  #[must_use]
  pub const fn deferred(&self) -> Option<&HandshakeMessage> {
    self.deferred.as_ref()
  }

  /// Whether the lane's completion callback runs.
  #[must_use]
  pub const fn in_callback(&self) -> bool {
    self.in_callback
  }

  /// Whether the association has been idle for at least the liveness probe interval.
  #[must_use]
  pub fn idle_long_enough(&self) -> bool {
    let idle = self.clock.now_nanos().saturating_sub(self.state.last_used_nanos());
    u128::from(idle) >= self.settings.liveness_probe_interval.as_nanos()
  }

  /// The outlet.
  #[must_use]
  pub const fn outlet(&self) -> &O {
    &self.outlet
  }

  /// The timer port.
  #[must_use]
  pub const fn timers(&self) -> &T {
    &self.timers
  }

  /// The clock.
  #[must_use]
  pub const fn clock(&self) -> &C {
    &self.clock
  }

  fn start_lane(&mut self) {
    self.state.touch(self.clock.now_nanos());
    self.timers.schedule_once(TimerKey::HandshakeTimeout, self.settings.timeout);
    self.timers.schedule_with_fixed_delay(TimerKey::LivenessProbe, self.settings.liveness_probe_interval);
  }

  fn reset_lane(&mut self) {
    self.phase = HandshakePhase::Start;
    self.demand = false;
    self.offered = None;
    self.pending = None;
    self.injection_due = false;
    self.deferred = None;
    self.in_callback = false;
    self.start_lane();
  }

  fn shut_down(&mut self, phase: HandshakePhase) {
    self.phase = phase;
    self.demand = false;
    self.offered = None;
    self.pending = None;
    self.deferred = None;
    self.in_callback = false;
    self.cancel_handshake_timers();
    self.timers.cancel(TimerKey::InjectHandshake);
    self.timers.cancel(TimerKey::LivenessProbe);
  }

  fn cancel_handshake_timers(&mut self) {
    self.timers.cancel(TimerKey::HandshakeRetry);
    self.timers.cancel(TimerKey::HandshakeTimeout);
  }

  fn push_handshake_req(&mut self) {
    self.demand = false;
    self.injection_due = false;
    self.timers.schedule_once(TimerKey::InjectHandshake, self.settings.inject_interval);
    self.state.touch(self.clock.now_nanos());
    self.outlet.push(OutboundItem::HandshakeReq(HandshakeReq::new(self.local.clone(), self.remote.clone())));
  }

  fn push_user(&mut self, message: M) {
    self.demand = false;
    self.outlet.push(OutboundItem::User(message));
  }

  fn probe_liveness(&mut self) {
    // Only the reply marks the association as used (`Handshake.scala:176-178`), so an idle peer
    // that does not answer still reaches `quarantine-idle-outbound-after`.
    if self.phase.passes_user_messages() && self.demand && self.pending.is_none() && self.idle_long_enough() {
      self.demand = false;
      self.outlet.push(OutboundItem::HandshakeReq(HandshakeReq::new(self.local.clone(), self.remote.clone())));
    }
  }
}
