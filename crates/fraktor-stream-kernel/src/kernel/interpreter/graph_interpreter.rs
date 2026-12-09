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

//! Single-island `GraphInterpreter` driving `StageLogic` and `Connection`
//! (`GraphInterpreter.scala`).

use alloc::{collections::VecDeque, vec::Vec};

use fraktor_actor_port::execution_host;
use fraktor_stream_kernel_domain::port::{PortEvent, PortState};

use super::Connection;
use crate::kernel::{
  error::StreamError,
  stage::{StageContext, StageLogic},
};

/// Single-threaded graph interpreter for one fused stream island.
pub struct GraphInterpreter {
  stages: Vec<StageLogic>,
  connections: Vec<Connection>,
  event_queue: VecDeque<usize>,
  pending_finalizations: usize,
  initialized: bool,
}

impl GraphInterpreter {
  /// Creates a new interpreter owning `stages` and `connections`.
  #[must_use]
  pub fn new(stages: Vec<StageLogic>, connections: Vec<Connection>) -> Self {
    Self { stages, connections, event_queue: VecDeque::new(), pending_finalizations: 0, initialized: false }
  }

  /// Runs `preStart` once on every stage (`GraphInterpreter.scala`).
  pub fn init(&mut self) {
    if self.initialized {
      return;
    }
    self.initialized = true;
    for stage_id in 0..self.stages.len() {
      self.stages[stage_id].mark_started();
      if let Some(hook) = self.stages[stage_id].take_pre_start() {
        let outcome = self.run_stage_action(stage_id, |cx| hook(cx));
        if let Err(error) = outcome {
          self.fail_stage(stage_id, error);
        }
      }
      self.after_stage_has_run(stage_id);
    }
  }

  /// Processes up to `event_limit` queued connection events and returns the number processed.
  ///
  /// Does not dispatch any events before [`Self::init`] has completed (`EARS-SSL-005`).
  pub fn execute(&mut self, event_limit: usize) -> usize {
    if !self.initialized {
      return 0;
    }
    let mut processed = 0;
    while processed < event_limit {
      let Some(conn_id) = self.event_queue.pop_front() else {
        break;
      };
      self.connections[conn_id].set_queued(false);
      self.process_event(conn_id);
      processed += 1;
    }
    processed
  }

  /// Returns `true` when every stage has finalized (`GraphInterpreter.scala:349`).
  #[must_use]
  pub fn is_completed(&self) -> bool {
    self.stages.iter().all(StageLogic::is_finalized)
  }

  /// Returns a read-only reference to stage `stage_id`.
  #[must_use]
  pub fn stage(&self, stage_id: usize) -> &StageLogic {
    &self.stages[stage_id]
  }

  /// Returns a read-only reference to connection `conn_id`.
  #[must_use]
  pub fn connection(&self, conn_id: usize) -> &Connection {
    &self.connections[conn_id]
  }

  /// Returns the current [`PortState`] of connection `conn_id`.
  #[must_use]
  pub fn port_state(&self, conn_id: usize) -> PortState {
    self.connections[conn_id].port_state()
  }

  /// Runs an external operation inside `StageContext` for `stage_id` (e.g. boundary demand or MBT
  /// step).
  ///
  /// Returns `None` without running `action` if `stage_id` is already finalized
  /// (`stage_lifecycle.qnt`).
  pub fn with_stage_context<R>(
    &mut self,
    stage_id: usize,
    action: impl FnOnce(&mut StageContext<'_>) -> R,
  ) -> Option<R> {
    if self.stages[stage_id].is_finalized() {
      return None;
    }
    let (in_conns, out_conns, shutdown) = self.stages[stage_id].split_parts_mut();
    let mut cx = StageContext::new(
      &mut self.connections,
      &mut self.event_queue,
      in_conns,
      out_conns,
      shutdown,
      &mut self.pending_finalizations,
    );
    let result = action(&mut cx);
    self.after_stage_has_run(stage_id);
    Some(result)
  }

  fn process_event(&mut self, conn_id: usize) {
    match self.connections[conn_id].port_state().decode_event() {
      | PortEvent::Push | PortEvent::PushThenClose => self.deliver_push(conn_id),
      | PortEvent::Pull => self.deliver_pull(conn_id),
      | PortEvent::Cancel => self.deliver_cancel(conn_id),
      | PortEvent::Complete => self.deliver_complete(conn_id),
      | PortEvent::Fail => self.deliver_fail(conn_id),
      | PortEvent::NoEvent => {},
    }
  }

  fn deliver_push(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_push() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    self.connections[conn_id].deliver_slot();
    if transition.enqueue && !self.connections[conn_id].is_queued() {
      self.connections[conn_id].set_queued(true);
      self.event_queue.push_back(conn_id);
    }
    if let Some((stage_id, in_idx)) = self.connections[conn_id].in_owner() {
      if self.stages[stage_id].is_finalized() {
        return;
      }
      if let Some(mut handler) = self.stages[stage_id].take_in_handler(in_idx) {
        let outcome = self.run_stage_action(stage_id, |cx| handler.on_push(cx));
        self.stages[stage_id].restore_in_handler(in_idx, handler);
        if let Err(error) = outcome {
          self.fail_stage(stage_id, error);
        }
        self.after_stage_has_run(stage_id);
      }
    }
  }

  fn deliver_pull(&mut self, conn_id: usize) {
    let Some(next) = self.connections[conn_id].port_state().deliver_pull() else {
      return;
    };
    self.connections[conn_id].set_port_state(next);
    if let Some((stage_id, out_idx)) = self.connections[conn_id].out_owner() {
      if self.stages[stage_id].is_finalized() {
        return;
      }
      if let Some(mut handler) = self.stages[stage_id].take_out_handler(out_idx) {
        let outcome = self.run_stage_action(stage_id, |cx| handler.on_pull(cx));
        self.stages[stage_id].restore_out_handler(out_idx, handler);
        if let Err(error) = outcome {
          self.fail_stage(stage_id, error);
        }
        self.after_stage_has_run(stage_id);
      }
    }
  }

  fn deliver_cancel(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_cancel() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    let cause = self.connections[conn_id].take_cancel_cause();
    if let Some((stage_id, out_idx)) = self.connections[conn_id].out_owner() {
      if transition.closed_port {
        self.record_stage_closed_port(stage_id);
      }
      if self.stages[stage_id].is_finalized() {
        return;
      }
      if let Some(mut handler) = self.stages[stage_id].take_out_handler(out_idx) {
        let outcome = self.run_stage_action(stage_id, |cx| handler.on_downstream_finish(cx, cause));
        self.stages[stage_id].restore_out_handler(out_idx, handler);
        if let Err(error) = outcome {
          self.fail_stage(stage_id, error);
        }
      }
      self.after_stage_has_run(stage_id);
    }
  }

  fn deliver_complete(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_complete_or_fail() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    if let Some((stage_id, in_idx)) = self.connections[conn_id].in_owner() {
      if transition.closed_port {
        self.record_stage_closed_port(stage_id);
      }
      if self.stages[stage_id].is_finalized() {
        return;
      }
      if let Some(mut handler) = self.stages[stage_id].take_in_handler(in_idx) {
        let outcome = self.run_stage_action(stage_id, |cx| handler.on_upstream_finish(cx));
        self.stages[stage_id].restore_in_handler(in_idx, handler);
        if let Err(error) = outcome {
          self.fail_stage(stage_id, error);
        }
      }
      self.after_stage_has_run(stage_id);
    }
  }

  fn deliver_fail(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_complete_or_fail() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    let error =
      self.connections[conn_id].take_failure().unwrap_or_else(|| StreamError::from_message("upstream failed"));
    if let Some((stage_id, in_idx)) = self.connections[conn_id].in_owner() {
      if transition.closed_port {
        self.record_stage_closed_port(stage_id);
      }
      if self.stages[stage_id].is_finalized() {
        return;
      }
      if let Some(mut handler) = self.stages[stage_id].take_in_handler(in_idx) {
        let outcome = self.run_stage_action(stage_id, |cx| handler.on_upstream_failure(cx, error));
        self.stages[stage_id].restore_in_handler(in_idx, handler);
        if let Err(err) = outcome {
          self.fail_stage(stage_id, err);
        }
      }
      self.after_stage_has_run(stage_id);
    }
  }

  fn run_stage_action(
    &mut self,
    stage_id: usize,
    action: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError>,
  ) -> Result<(), StreamError> {
    let (in_conns, out_conns, shutdown) = self.stages[stage_id].split_parts_mut();
    let mut cx = StageContext::new(
      &mut self.connections,
      &mut self.event_queue,
      in_conns,
      out_conns,
      shutdown,
      &mut self.pending_finalizations,
    );
    let mut action = Some(action);
    let mut outcome = Ok(());
    let caught = execution_host().catch(&mut || {
      if let Some(f) = action.take() {
        outcome = f(&mut cx);
      }
    });
    match caught {
      | Ok(()) => outcome,
      | Err(payload) => Err(StreamError::from_panic_payload(payload)),
    }
  }

  fn fail_stage(&mut self, stage_id: usize, error: StreamError) {
    let (in_conns, out_conns, shutdown) = self.stages[stage_id].split_parts_mut();
    let mut cx = StageContext::new(
      &mut self.connections,
      &mut self.event_queue,
      in_conns,
      out_conns,
      shutdown,
      &mut self.pending_finalizations,
    );
    cx.fail_stage(error);
  }

  fn record_stage_closed_port(&mut self, stage_id: usize) {
    let (next, trigger) = self.stages[stage_id].shutdown_counter().complete_connection();
    *self.stages[stage_id].shutdown_mut() = next;
    if trigger {
      self.pending_finalizations += 1;
    }
  }

  fn after_stage_has_run(&mut self, stage_id: usize) {
    if self.stages[stage_id].is_started()
      && !self.stages[stage_id].is_finalized()
      && self.stages[stage_id].shutdown_counter().is_completed()
    {
      if self.pending_finalizations > 0 {
        self.pending_finalizations -= 1;
      }
      self.stages[stage_id].finalize();
    }
    while self.pending_finalizations > 0 {
      self.pending_finalizations = 0;
      for idx in 0..self.stages.len() {
        if self.stages[idx].is_started()
          && !self.stages[idx].is_finalized()
          && self.stages[idx].shutdown_counter().is_completed()
        {
          self.stages[idx].finalize();
        }
      }
    }
  }
}
