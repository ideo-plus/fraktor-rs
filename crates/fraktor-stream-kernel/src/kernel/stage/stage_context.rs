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

//! Execution context lent to stage handlers during `GraphInterpreter` event processing.

use alloc::{boxed::Box, collections::VecDeque};
use core::any::Any;

use fraktor_stream_kernel_domain::{lifecycle::ShutdownCounter, port::PortProtocolError};

use crate::kernel::{
  error::StreamError,
  interpreter::Connection,
  shape::{InletId, OutletId},
};

/// Context lent to [`InHandler`](super::InHandler) and [`OutHandler`](super::OutHandler) calls.
pub struct StageContext<'a> {
  connections: &'a mut [Connection],
  event_queue: &'a mut VecDeque<usize>,
  in_connections: &'a [usize],
  out_connections: &'a [usize],
  shutdown: &'a mut ShutdownCounter,
  pending_finalizations: &'a mut usize,
}

impl<'a> StageContext<'a> {
  /// Creates a stage context borrowing interpreter internals for one stage invocation.
  pub(crate) fn new(
    connections: &'a mut [Connection],
    event_queue: &'a mut VecDeque<usize>,
    in_connections: &'a [usize],
    out_connections: &'a [usize],
    shutdown: &'a mut ShutdownCounter,
    pending_finalizations: &'a mut usize,
  ) -> Self {
    Self { connections, event_queue, in_connections, out_connections, shutdown, pending_finalizations }
  }

  /// Requests an element on `inlet` (`GraphStage.scala:735-752`).
  pub fn pull(&mut self, inlet: InletId) -> Result<(), PortProtocolError> {
    let conn_id = self.in_connections[inlet.index()];
    let transition = self.connections[conn_id].port_state().pull_in()?;
    self.connections[conn_id].set_port_state(transition.state);
    if transition.enqueue {
      self.enqueue_connection(conn_id);
    }
    Ok(())
  }

  /// Pushes `element` on `outlet` (`GraphStage.scala:872-893`).
  pub fn push<T: Send + 'static>(&mut self, outlet: OutletId, element: T) -> Result<(), PortProtocolError> {
    let conn_id = self.out_connections[outlet.index()];
    let transition = self.connections[conn_id].port_state().push_out()?;
    self.connections[conn_id].set_port_state(transition.state);
    if transition.enqueue {
      self.connections[conn_id].set_slot(Some(Box::new(element)));
      self.enqueue_connection(conn_id);
    }
    Ok(())
  }

  /// Grabs the pushed element from `inlet` (`GraphStage.scala:799`).
  pub fn grab<T: Send + 'static>(&mut self, inlet: InletId) -> Result<T, StreamError> {
    let conn_id = self.in_connections[inlet.index()];
    let boxed =
      self.connections[conn_id].take_slot().ok_or_else(|| StreamError::from_message("cannot grab empty port"))?;
    boxed
      .downcast::<T>()
      .map(|value| *value)
      .map_err(|_| StreamError::from_message("stream element type mismatch on grab"))
  }

  /// Completes `outlet` (`GraphInterpreter.scala:884-897`).
  pub fn complete(&mut self, outlet: OutletId) {
    let conn_id = self.out_connections[outlet.index()];
    let transition = self.connections[conn_id].port_state().complete_out();
    self.connections[conn_id].set_port_state(transition.state);
    if transition.enqueue {
      self.enqueue_connection(conn_id);
    }
    if transition.closed_port {
      self.record_closed_port();
    }
  }

  /// Fails `outlet` with `error` (`GraphInterpreter.scala:900-917`).
  pub fn fail(&mut self, outlet: OutletId, error: StreamError) {
    let conn_id = self.out_connections[outlet.index()];
    let transition = self.connections[conn_id].port_state().fail_out();
    self.connections[conn_id].set_port_state(transition.state);
    if transition.state.in_failed {
      self.connections[conn_id].set_failure(Some(error));
    }
    if transition.enqueue {
      self.enqueue_connection(conn_id);
    }
    if transition.closed_port {
      self.record_closed_port();
    }
  }

  /// Cancels `inlet` with optional `cause` (`GraphInterpreter.scala:920-935`).
  pub fn cancel(&mut self, inlet: InletId, cause: Option<StreamError>) {
    let conn_id = self.in_connections[inlet.index()];
    let transition = self.connections[conn_id].port_state().cancel_in();
    self.connections[conn_id].set_port_state(transition.state);
    if !transition.state.out_closed {
      self.connections[conn_id].set_cancel_cause(cause);
    }
    self.connections[conn_id].clear_slot();
    if transition.enqueue {
      self.enqueue_connection(conn_id);
    }
    if transition.closed_port {
      self.record_closed_port();
    }
  }

  /// Sets `keepGoing` for the current stage (`GraphStage.scala:904-905`).
  pub fn set_keep_going(&mut self, enabled: bool) {
    let (next, trigger) = self.shutdown.set_keep_going(enabled);
    *self.shutdown = next;
    if trigger {
      *self.pending_finalizations += 1;
    }
  }

  /// Cancels all inlets, completes all outlets, and clears `keepGoing`
  /// (`GraphStage.scala:925-926`).
  pub fn complete_stage(&mut self) {
    for index in 0..self.in_connections.len() {
      self.cancel(InletId::new(index), None);
    }
    for index in 0..self.out_connections.len() {
      self.complete(OutletId::new(index));
    }
    self.set_keep_going(false);
  }

  /// Cancels all inlets, fails all open outlets, and clears `keepGoing` (`GraphStage.scala:957`).
  pub fn fail_stage(&mut self, error: StreamError) {
    for index in 0..self.in_connections.len() {
      self.cancel(InletId::new(index), Some(error.clone()));
    }
    for index in 0..self.out_connections.len() {
      self.fail(OutletId::new(index), error.clone());
    }
    self.set_keep_going(false);
  }

  /// Grabs the type-erased element from `inlet`.
  pub fn grab_any(&mut self, inlet: InletId) -> Option<Box<dyn Any + Send>> {
    let conn_id = self.in_connections[inlet.index()];
    self.connections[conn_id].take_slot()
  }

  fn enqueue_connection(&mut self, conn_id: usize) {
    if !self.connections[conn_id].is_queued() {
      self.connections[conn_id].set_queued(true);
      self.event_queue.push_back(conn_id);
    }
  }

  fn record_closed_port(&mut self) {
    let (next, trigger) = self.shutdown.complete_connection();
    *self.shutdown = next;
    if trigger {
      *self.pending_finalizations += 1;
    }
  }
}
