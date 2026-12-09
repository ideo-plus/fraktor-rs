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

//! Connection between an upstream outlet and downstream inlet (`GraphInterpreter.Connection`).

use alloc::boxed::Box;
use core::any::Any;

use fraktor_stream_kernel_domain::port::PortState;

use crate::kernel::error::StreamError;

/// Owns the [`PortState`], in-flight element slot, and error/cancel causes for one edge.
pub struct Connection {
  port_state: PortState,
  slot: Option<Box<dyn Any + Send>>,
  delivered_slot: Option<Box<dyn Any + Send>>,
  failure: Option<StreamError>,
  cancel_cause: Option<StreamError>,
  queued: bool,
  in_owner: Option<(usize, usize)>,
  out_owner: Option<(usize, usize)>,
}

impl Connection {
  /// Creates an open connection between `out_owner` `(stage_id, out_idx)` and `in_owner`
  /// `(stage_id, in_idx)`.
  #[must_use]
  pub fn new(out_owner: Option<(usize, usize)>, in_owner: Option<(usize, usize)>) -> Self {
    Self {
      port_state: PortState::new(),
      slot: None,
      delivered_slot: None,
      failure: None,
      cancel_cause: None,
      queued: false,
      in_owner,
      out_owner,
    }
  }

  /// Returns the current [`PortState`].
  #[must_use]
  pub const fn port_state(&self) -> PortState {
    self.port_state
  }

  /// Replaces the current [`PortState`].
  pub fn set_port_state(&mut self, state: PortState) {
    self.port_state = state;
  }

  /// Returns whether this connection is currently in the interpreter event queue.
  #[must_use]
  pub const fn is_queued(&self) -> bool {
    self.queued
  }

  /// Updates the queued flag.
  pub fn set_queued(&mut self, queued: bool) {
    self.queued = queued;
  }

  /// Stores a pushed element in the pending slot until `deliver_push` makes it grabbable.
  pub fn set_slot(&mut self, elem: Option<Box<dyn Any + Send>>) {
    self.slot = elem;
  }

  /// Moves the pending pushed element into the delivered slot for downstream `grab`.
  pub fn deliver_slot(&mut self) {
    self.delivered_slot = self.slot.take();
  }

  /// Takes the delivered element from the connection slot (only after `deliver_push`).
  pub fn take_delivered_slot(&mut self) -> Option<Box<dyn Any + Send>> {
    self.delivered_slot.take()
  }

  /// Clears any pending or ungrabbed element from the connection.
  pub fn clear_slot(&mut self) {
    self.slot = None;
    self.delivered_slot = None;
  }

  /// Stores the upstream failure cause.
  pub fn set_failure(&mut self, error: Option<StreamError>) {
    self.failure = error;
  }

  /// Takes the upstream failure cause.
  pub fn take_failure(&mut self) -> Option<StreamError> {
    self.failure.take()
  }

  /// Stores the downstream cancel cause.
  pub fn set_cancel_cause(&mut self, cause: Option<StreamError>) {
    self.cancel_cause = cause;
  }

  /// Takes the downstream cancel cause.
  pub fn take_cancel_cause(&mut self) -> Option<StreamError> {
    self.cancel_cause.take()
  }

  /// Returns the downstream owner `(stage_id, inlet_index)`.
  #[must_use]
  pub const fn in_owner(&self) -> Option<(usize, usize)> {
    self.in_owner
  }

  /// Returns the upstream owner `(stage_id, outlet_index)`.
  #[must_use]
  pub const fn out_owner(&self) -> Option<(usize, usize)> {
    self.out_owner
  }
}
