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

use fraktor_stream_kernel_domain::{
  interpreter::ChaseBudget,
  lifecycle::{CancelCauseKind, CancellationStrategyKind, EmittingLifecycleState, ShutdownCounter, StageOutcome},
  port::{PortPhase, PortProtocolError},
};

use super::stage_logic::{EmitIter, StagePartsMut};
use crate::kernel::{
  error::StreamError,
  interpreter::Connection,
  shape::{InletId, OutletId},
};

/// Context lent to [`InHandler`](super::InHandler) and [`OutHandler`](super::OutHandler) calls.
use core::iter;
pub struct StageContext<'a> {
  connections: &'a mut [Connection],
  event_queue: &'a mut VecDeque<usize>,
  chase_budget: &'a mut ChaseBudget,
  chased_push: &'a mut Option<usize>,
  chased_pull: &'a mut Option<usize>,
  in_connections: &'a [usize],
  out_connections: &'a [usize],
  shutdown: &'a mut ShutdownCounter,
  emitting: &'a mut [EmittingLifecycleState],
  emit_heads: &'a mut [Option<Box<dyn Any + Send>>],
  emit_iters: &'a mut [VecDeque<EmitIter>],
  pending_finalizations: &'a mut usize,
}

impl<'a> StageContext<'a> {
  /// Creates a stage context borrowing interpreter internals for one stage invocation.
  pub(crate) fn new(
    connections: &'a mut [Connection],
    event_queue: &'a mut VecDeque<usize>,
    chase_budget: &'a mut ChaseBudget,
    chased_push: &'a mut Option<usize>,
    chased_pull: &'a mut Option<usize>,
    parts: StagePartsMut<'a>,
    pending_finalizations: &'a mut usize,
  ) -> Self {
    let (in_connections, out_connections, shutdown, emitting, emit_heads, emit_iters) = parts;
    Self {
      connections,
      event_queue,
      chase_budget,
      chased_push,
      chased_pull,
      in_connections,
      out_connections,
      shutdown,
      emitting,
      emit_heads,
      emit_iters,
      pending_finalizations,
    }
  }

  /// Requests an element on `inlet` (`GraphStage.scala:735-752`, `GraphInterpreter.scala:877-882`).
  pub fn pull(&mut self, inlet: InletId) -> Result<(), PortProtocolError> {
    let conn_id = self.in_connections[inlet.index()];
    let transition = self.connections[conn_id].port_state().pull_in()?;
    self.connections[conn_id].clear_delivered_slot();
    self.connections[conn_id].set_port_state(transition.state);
    if transition.enqueue {
      if self.chased_pull.is_none() {
        if let Some(next_budget) = self.chase_budget.try_consume() {
          *self.chase_budget = next_budget;
          *self.chased_pull = Some(conn_id);
          self.connections[conn_id].set_chased_pull(true);
          return Ok(());
        }
      }
      self.enqueue_connection(conn_id);
    }
    Ok(())
  }

  /// Pushes `element` on `outlet` (`GraphStage.scala:872-893`, `GraphInterpreter.scala:870-875`).
  pub fn push<T: Send + 'static>(&mut self, outlet: OutletId, element: T) -> Result<(), PortProtocolError> {
    self.push_any(outlet, Box::new(element))
  }

  /// Pushes a type-erased element on `outlet`.
  pub fn push_any(&mut self, outlet: OutletId, element: Box<dyn Any + Send>) -> Result<(), PortProtocolError> {
    let conn_id = self.out_connections[outlet.index()];
    let transition = self.connections[conn_id].port_state().push_out()?;
    self.connections[conn_id].set_port_state(transition.state);
    if transition.enqueue {
      self.connections[conn_id].set_slot(Some(element));
      if self.chased_push.is_none() {
        if let Some(next_budget) = self.chase_budget.try_consume() {
          *self.chase_budget = next_budget;
          *self.chased_push = Some(conn_id);
          self.connections[conn_id].set_chased_push(true);
          return Ok(());
        }
      }
      self.enqueue_connection(conn_id);
    }
    Ok(())
  }

  /// Emits `element` on `outlet`, suspending in the FIFO emit queue if `outlet` is not yet
  /// available (`GraphStage.scala:1241-1255`).
  pub fn emit<T: Send + 'static>(&mut self, outlet: OutletId, element: T) -> Result<(), PortProtocolError> {
    let idx = outlet.index();
    if self.is_available_out(outlet) && self.emit_heads[idx].is_none() {
      return self.push(outlet, element);
    }
    if !self.is_closed_out(outlet) {
      let boxed: Box<dyn Any + Send> = Box::new(element);
      if self.emit_heads[idx].is_none() {
        self.emit_heads[idx] = Some(boxed);
      } else {
        self.emit_iters[idx].push_back(Box::new(iter::once(boxed)));
      }
      if let Some(next) = self.emitting[idx].start_emitting() {
        self.emitting[idx] = next;
      }
    }
    Ok(())
  }

  /// Emits multiple elements on `outlet`, consuming the iterator lazily on demand in FIFO order
  /// with any interleaved `emit` calls (`GraphStage.scala:1147-1232`).
  pub fn emit_multiple<T, I>(&mut self, outlet: OutletId, elements: I) -> Result<(), PortProtocolError>
  where
    T: Send + 'static,
    I: IntoIterator<Item = T>,
    I::IntoIter: Send + 'static,
  {
    let mut iter = elements.into_iter();
    if let Some(first) = iter.next() {
      self.emit(outlet, first)?;
      if !self.is_closed_out(outlet) {
        if let Some(second) = iter.next() {
          let idx = outlet.index();
          let second_box: Box<dyn Any + Send> = Box::new(second);
          let rest = iter.map(|e| Box::new(e) as Box<dyn Any + Send>);
          if self.emit_heads[idx].is_none() {
            self.emit_heads[idx] = Some(second_box);
            self.emit_iters[idx].push_back(Box::new(rest));
          } else {
            self.emit_iters[idx].push_back(Box::new(iter::once(second_box).chain(rest)));
          }
          if let Some(next) = self.emitting[idx].start_emitting() {
            self.emitting[idx] = next;
          }
        }
      }
    }
    Ok(())
  }

  pub(crate) fn flush_one_pending_emit(&mut self, outlet: OutletId) -> Result<(), StreamError> {
    let idx = outlet.index();
    let Some(elem) = self.emit_heads[idx].take() else {
      return Ok(());
    };
    self.push_any(outlet, elem).map_err(|_| StreamError::from_message("emit push protocol error"))?;
    while let Some(front_iter) = self.emit_iters[idx].front_mut() {
      if let Some(next_elem) = front_iter.next() {
        self.emit_heads[idx] = Some(next_elem);
        break;
      }
      self.emit_iters[idx].pop_front();
    }
    if self.emit_heads[idx].is_none() {
      let next = self.emitting[idx].on_flush_emit();
      let closed = next.out_closed;
      self.emitting[idx] = next;
      if closed {
        self.complete_now(outlet);
      }
    }
    Ok(())
  }

  /// Aborts any pending suspended emissions on `outlet` (`GraphStage.scala:1266-1270`).
  pub fn abort_emitting(&mut self, outlet: OutletId) {
    let idx = outlet.index();
    self.emit_heads[idx] = None;
    self.emit_iters[idx].clear();
    self.emitting[idx].pending_emit = false;
    self.emitting[idx].deferred_complete = false;
  }

  /// Grabs the delivered element from `inlet` (`GraphStage.scala:799`).
  pub fn grab<T: Send + 'static>(&mut self, inlet: InletId) -> Result<T, StreamError> {
    let boxed = self.grab_any(inlet).ok_or_else(|| StreamError::from_message("cannot grab empty port"))?;
    boxed
      .downcast::<T>()
      .map(|value| *value)
      .map_err(|_| StreamError::from_message("stream element type mismatch on grab"))
  }

  /// Completes `outlet`, deferring as `EmittingCompletion` if `emit` is pending
  /// (`GraphStage.scala:910-914`, `GraphInterpreter.scala:884-897`).
  pub fn complete(&mut self, outlet: OutletId) {
    let idx = outlet.index();
    if self.emitting[idx].pending_emit {
      self.emitting[idx] = self.emitting[idx].on_complete_stage();
      return;
    }
    self.complete_now(outlet);
  }

  pub(crate) fn complete_now(&mut self, outlet: OutletId) {
    let idx = outlet.index();
    self.emitting[idx] = self.emitting[idx].on_complete_stage();
    let conn_id = self.out_connections[idx];
    let chase_state = self.connections[conn_id].port_chase_state();
    let tr = chase_state.complete_out_with_chase();
    if *self.chased_push == Some(conn_id) {
      *self.chased_push = None;
    }
    let mut enqueue = tr.enqueue;
    self.connections[conn_id].set_port_chase_state(tr.state);
    if *self.chased_pull == Some(conn_id) {
      *self.chased_pull = None;
      self.connections[conn_id].set_chased_pull(false);
      enqueue = true;
    }
    if enqueue {
      self.enqueue_connection(conn_id);
    }
    if tr.closed_port {
      self.record_closed_port();
    }
  }

  /// Fails `outlet` with `error`, aborting pending emits and chasing
  /// (`GraphInterpreter.scala:900-917`).
  pub fn fail(&mut self, outlet: OutletId, error: StreamError) {
    let idx = outlet.index();
    self.emit_heads[idx] = None;
    self.emit_iters[idx].clear();
    self.emitting[idx] = self.emitting[idx].on_fail_stage();
    let conn_id = self.out_connections[idx];
    let chase_state = self.connections[conn_id].port_chase_state();
    let tr = chase_state.fail_out_with_chase();
    if *self.chased_push == Some(conn_id) {
      *self.chased_push = None;
    }
    let mut enqueue = tr.enqueue;
    self.connections[conn_id].set_port_chase_state(tr.state);
    if *self.chased_pull == Some(conn_id) {
      *self.chased_pull = None;
      self.connections[conn_id].set_chased_pull(false);
      enqueue = true;
    }
    if tr.closed_port && tr.state.port.in_failed {
      self.connections[conn_id].set_failure(Some(error));
    }
    if enqueue {
      self.enqueue_connection(conn_id);
    }
    if tr.closed_port {
      self.record_closed_port();
    }
  }

  /// Cancels `inlet` with optional `cause`, aborting `chasedPull`
  /// (`GraphInterpreter.scala:920-935`).
  pub fn cancel(&mut self, inlet: InletId, cause: Option<StreamError>) {
    let conn_id = self.in_connections[inlet.index()];
    let chase_state = self.connections[conn_id].port_chase_state();
    let tr = chase_state.cancel_in_with_chase();
    if *self.chased_pull == Some(conn_id) {
      *self.chased_pull = None;
    }
    self.connections[conn_id].set_port_chase_state(tr.state);
    if !tr.state.port.out_closed {
      self.connections[conn_id].set_cancel_cause(cause);
    }
    self.connections[conn_id].clear_slot();
    if tr.enqueue {
      self.enqueue_connection(conn_id);
    }
    if tr.closed_port {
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

  /// Cancels all inlets, completes all outlets (respecting pending `Emitting`), and clears
  /// `keepGoing` (`GraphStage.scala:925-926,963-979`).
  pub fn complete_stage(&mut self) {
    for index in 0..self.in_connections.len() {
      self.cancel(InletId::new(index), None);
    }
    for index in 0..self.out_connections.len() {
      self.complete(OutletId::new(index));
    }
    self.set_keep_going(false);
  }

  /// Cancels all inlets, fails all open outlets, aborts pending emits, and clears `keepGoing`
  /// (`GraphStage.scala:957-979`).
  pub fn fail_stage(&mut self, error: StreamError) {
    for index in 0..self.in_connections.len() {
      self.cancel(InletId::new(index), Some(error.clone()));
    }
    for index in 0..self.out_connections.len() {
      self.fail(OutletId::new(index), error.clone());
    }
    self.set_keep_going(false);
  }

  /// Resolves `strategy` against `cause_kind` and executes `complete_stage` or `fail_stage`
  /// (`GraphStage.scala:932-951`).
  pub fn cancel_stage(
    &mut self,
    strategy: CancellationStrategyKind,
    cause_kind: CancelCauseKind,
    cause: Option<StreamError>,
  ) {
    match strategy.resolve(cause_kind) {
      | StageOutcome::Complete => self.complete_stage(),
      | StageOutcome::Fail => {
        let error = cause.unwrap_or_else(|| StreamError::from_message("stage cancelled with failure"));
        self.fail_stage(error);
      },
    }
  }

  /// Returns `true` when `outlet` is ready to be pushed (`GraphStage.scala:1005`).
  #[must_use]
  pub fn is_available_out(&self, outlet: OutletId) -> bool {
    let ps = self.connections[self.out_connections[outlet.index()]].port_state();
    ps.phase == PortPhase::OutReady && !ps.out_closed
  }

  /// Returns `true` when `outlet` is closed (`GraphStage.scala:1010`).
  #[must_use]
  pub fn is_closed_out(&self, outlet: OutletId) -> bool {
    self.connections[self.out_connections[outlet.index()]].port_state().out_closed
  }

  /// Returns `true` when `inlet` has a delivered element ready to `grab` (`GraphStage.scala:813`).
  #[must_use]
  pub fn is_available_in(&self, inlet: InletId) -> bool {
    let conn = &self.connections[self.in_connections[inlet.index()]];
    conn.port_state().phase == PortPhase::InReady && conn.has_available_element()
  }

  /// Returns `true` when `inlet` has been pulled and not yet received an element.
  #[must_use]
  pub fn has_been_pulled(&self, inlet: InletId) -> bool {
    let ps = self.connections[self.in_connections[inlet.index()]].port_state();
    !ps.in_closed && ps.phase != PortPhase::InReady
  }

  /// Returns `true` when `inlet` is closed.
  #[must_use]
  pub fn is_closed_in(&self, inlet: InletId) -> bool {
    self.connections[self.in_connections[inlet.index()]].port_state().in_closed
  }

  /// Grabs the type-erased delivered element from `inlet`.
  pub fn grab_any(&mut self, inlet: InletId) -> Option<Box<dyn Any + Send>> {
    let conn_id = self.in_connections[inlet.index()];
    self.connections[conn_id].take_delivered_slot()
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
