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

//! Type-erased stage logic owned by `GraphInterpreter` (`GraphStageLogic`).

use alloc::{boxed::Box, collections::VecDeque, string::String, vec::Vec};
use core::any::Any;

use fraktor_actor_port::execution_host;
use fraktor_stream_kernel_domain::lifecycle::{EmittingLifecycleState, ShutdownCounter};

use super::{InHandler, OutHandler, StageContext};
use crate::kernel::{error::StreamError, supervision::SupervisionDecider};

type PreStartHook = Box<dyn FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send>;
type PostStopHook = Box<dyn FnOnce() -> Result<(), StreamError> + Send>;
pub(crate) type EmitIter = Box<dyn Iterator<Item = Box<dyn Any + Send>> + Send>;
pub(crate) type StagePartsMut<'a> = (
  &'a [usize],
  &'a [usize],
  &'a mut ShutdownCounter,
  &'a mut [EmittingLifecycleState],
  &'a mut [VecDeque<Box<dyn Any + Send>>],
  &'a mut [VecDeque<EmitIter>],
);

/// Holds handlers, connection indices, deferred emit queues, and lifecycle state for one stage.
pub struct StageLogic {
  label: String,
  in_connections: Vec<usize>,
  out_connections: Vec<usize>,
  in_handlers: Vec<Option<Box<dyn InHandler>>>,
  out_handlers: Vec<Option<Box<dyn OutHandler>>>,
  emitting: Vec<EmittingLifecycleState>,
  emit_queues: Vec<VecDeque<Box<dyn Any + Send>>>,
  emit_iters: Vec<VecDeque<EmitIter>>,
  shutdown: ShutdownCounter,
  supervision_decider: SupervisionDecider,
  started: bool,
  finalized: bool,
  pre_start_count: usize,
  post_stop_count: usize,
  post_stop_error_seen: bool,
  on_pre_start: Option<PreStartHook>,
  on_post_stop: Option<PostStopHook>,
}

impl StageLogic {
  /// Creates a stage logic with `in_connections` and `out_connections`.
  #[must_use]
  pub fn new(in_connections: Vec<usize>, out_connections: Vec<usize>) -> Self {
    let total_ports = (in_connections.len() + out_connections.len()) as u32;
    let in_handlers = (0..in_connections.len()).map(|_| None).collect();
    let out_handlers = (0..out_connections.len()).map(|_| None).collect();
    let emitting = (0..out_connections.len()).map(|_| EmittingLifecycleState::new()).collect();
    let emit_queues = (0..out_connections.len()).map(|_| VecDeque::new()).collect();
    let emit_iters = (0..out_connections.len()).map(|_| VecDeque::new()).collect();
    Self {
      label: String::from("stage"),
      in_connections,
      out_connections,
      in_handlers,
      out_handlers,
      emitting,
      emit_queues,
      emit_iters,
      shutdown: ShutdownCounter::new(total_ports),
      supervision_decider: SupervisionDecider::stopping(),
      started: false,
      finalized: false,
      pre_start_count: 0,
      post_stop_count: 0,
      post_stop_error_seen: false,
      on_pre_start: None,
      on_post_stop: None,
    }
  }

  /// Sets a diagnostic label for snapshots (`GraphInterpreter.scala:948`).
  pub fn set_label(&mut self, label: impl Into<String>) {
    self.label = label.into();
  }

  /// Returns the diagnostic label of this stage.
  #[must_use]
  pub fn label(&self) -> &str {
    &self.label
  }

  /// Sets the [`SupervisionDecider`] for this stage.
  pub fn set_supervision_decider(&mut self, decider: SupervisionDecider) {
    self.supervision_decider = decider;
  }

  /// Returns the stage's [`SupervisionDecider`].
  #[must_use]
  pub fn supervision_decider(&self) -> &SupervisionDecider {
    &self.supervision_decider
  }

  /// Installs an [`InHandler`] on inlet `index`.
  pub fn set_in_handler(&mut self, index: usize, handler: Box<dyn InHandler>) {
    self.in_handlers[index] = Some(handler);
  }

  /// Installs an [`OutHandler`] on outlet `index`.
  pub fn set_out_handler(&mut self, index: usize, handler: Box<dyn OutHandler>) {
    self.out_handlers[index] = Some(handler);
  }

  /// Returns whether inlet `index` currently has an installed handler.
  #[must_use]
  pub fn has_in_handler(&self, index: usize) -> bool {
    self.in_handlers.get(index).is_some_and(Option::is_some)
  }

  /// Returns whether outlet `index` currently has an installed handler.
  #[must_use]
  pub fn has_out_handler(&self, index: usize) -> bool {
    self.out_handlers.get(index).is_some_and(Option::is_some)
  }

  /// Registers a `preStart` hook executed once when the interpreter initializes.
  pub fn set_pre_start(
    &mut self,
    hook: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send + 'static,
  ) {
    self.on_pre_start = Some(Box::new(hook));
  }

  /// Registers an infallible `postStop` hook executed once when the stage finalizes.
  pub fn set_post_stop(&mut self, hook: impl FnOnce() + Send + 'static) {
    self.on_post_stop = Some(Box::new(move || {
      hook();
      Ok(())
    }));
  }

  /// Registers a fallible `postStop` hook (`GraphInterpreter.scala:860-868`).
  pub fn set_post_stop_fallible(&mut self, hook: impl FnOnce() -> Result<(), StreamError> + Send + 'static) {
    self.on_post_stop = Some(Box::new(hook));
  }

  /// Returns whether `preStart` has run.
  #[must_use]
  pub const fn is_started(&self) -> bool {
    self.started
  }

  /// Returns whether `postStop` has run and the stage is finalized.
  #[must_use]
  pub const fn is_finalized(&self) -> bool {
    self.finalized
  }

  /// Returns the number of times `preStart` ran (0 or 1).
  #[must_use]
  pub const fn pre_start_count(&self) -> usize {
    self.pre_start_count
  }

  /// Returns the number of times `postStop` ran (0 or 1).
  #[must_use]
  pub const fn post_stop_count(&self) -> usize {
    self.post_stop_count
  }

  /// Returns whether a `postStop` error or panic was caught and isolated.
  #[must_use]
  pub const fn post_stop_error_seen(&self) -> bool {
    self.post_stop_error_seen
  }

  /// Returns the current [`ShutdownCounter`].
  #[must_use]
  pub const fn shutdown_counter(&self) -> ShutdownCounter {
    self.shutdown
  }

  /// Returns the [`EmittingLifecycleState`] for outlet `index`.
  #[must_use]
  pub fn emitting_state(&self, index: usize) -> EmittingLifecycleState {
    self.emitting[index]
  }

  pub(crate) fn in_connections(&self) -> &[usize] {
    &self.in_connections
  }

  pub(crate) fn out_connections(&self) -> &[usize] {
    &self.out_connections
  }

  pub(crate) fn split_parts_mut(&mut self) -> StagePartsMut<'_> {
    (
      &self.in_connections,
      &self.out_connections,
      &mut self.shutdown,
      &mut self.emitting,
      &mut self.emit_queues,
      &mut self.emit_iters,
    )
  }

  pub(crate) fn shutdown_mut(&mut self) -> &mut ShutdownCounter {
    &mut self.shutdown
  }

  pub(crate) fn pop_pending_emit(&mut self, out_idx: usize) -> Option<(Box<dyn Any + Send>, bool)> {
    let elem = self.emit_queues[out_idx].pop_front()?;
    if self.emit_queues[out_idx].is_empty() {
      while let Some(front_iter) = self.emit_iters[out_idx].front_mut() {
        if let Some(next_elem) = front_iter.next() {
          self.emit_queues[out_idx].push_back(next_elem);
          break;
        }
        self.emit_iters[out_idx].pop_front();
      }
    }
    let now_empty = self.emit_queues[out_idx].is_empty();
    let should_complete = if now_empty {
      let next = self.emitting[out_idx].on_flush_emit();
      let closed = next.out_closed;
      self.emitting[out_idx] = next;
      closed
    } else {
      false
    };
    Some((elem, should_complete))
  }

  pub(crate) fn take_in_handler(&mut self, index: usize) -> Option<Box<dyn InHandler>> {
    self.in_handlers[index].take()
  }

  pub(crate) fn restore_in_handler(&mut self, index: usize, handler: Box<dyn InHandler>) {
    if self.in_handlers[index].is_none() {
      self.in_handlers[index] = Some(handler);
    }
  }

  pub(crate) fn take_out_handler(&mut self, index: usize) -> Option<Box<dyn OutHandler>> {
    self.out_handlers[index].take()
  }

  pub(crate) fn restore_out_handler(&mut self, index: usize, handler: Box<dyn OutHandler>) {
    if self.out_handlers[index].is_none() {
      self.out_handlers[index] = Some(handler);
    }
  }

  pub(crate) fn take_pre_start(&mut self) -> Option<PreStartHook> {
    self.on_pre_start.take()
  }

  pub(crate) fn mark_started(&mut self) {
    self.started = true;
    self.pre_start_count += 1;
  }

  pub(crate) fn finalize(&mut self) {
    if self.started && !self.finalized && self.shutdown.is_completed() {
      self.run_post_stop_and_release();
    }
  }

  pub(crate) fn force_finalize(&mut self) {
    if self.started && !self.finalized {
      self.run_post_stop_and_release();
    } else if !self.started {
      self.release_resources();
    }
  }

  fn run_post_stop_and_release(&mut self) {
    self.finalized = true;
    self.post_stop_count += 1;
    if let Some(hook) = self.on_post_stop.take() {
      let mut hook = Some(hook);
      let mut outcome = Ok(());
      let caught = execution_host().catch(&mut || {
        if let Some(f) = hook.take() {
          outcome = f();
        }
      });
      if caught.is_err() || outcome.is_err() {
        self.post_stop_error_seen = true;
      }
    }
    self.release_resources();
  }

  fn release_resources(&mut self) {
    self.on_pre_start = None;
    self.on_post_stop = None;
    self.supervision_decider = SupervisionDecider::stopping();
    for slot in &mut self.in_handlers {
      *slot = None;
    }
    for slot in &mut self.out_handlers {
      *slot = None;
    }
    for queue in &mut self.emit_queues {
      queue.clear();
    }
    for iters in &mut self.emit_iters {
      iters.clear();
    }
  }
}
