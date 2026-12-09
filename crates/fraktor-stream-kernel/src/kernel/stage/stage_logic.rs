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

use alloc::{boxed::Box, vec::Vec};

use fraktor_actor_port::execution_host;
use fraktor_stream_kernel_domain::lifecycle::ShutdownCounter;

use super::{InHandler, OutHandler, StageContext};
use crate::kernel::error::StreamError;

type PreStartHook = Box<dyn FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send>;
type PostStopHook = Box<dyn FnOnce() + Send>;

/// Holds handlers, connection indices, and lifecycle state for one stage in an island.
pub struct StageLogic {
  in_connections: Vec<usize>,
  out_connections: Vec<usize>,
  in_handlers: Vec<Option<Box<dyn InHandler>>>,
  out_handlers: Vec<Option<Box<dyn OutHandler>>>,
  shutdown: ShutdownCounter,
  started: bool,
  finalized: bool,
  pre_start_count: usize,
  post_stop_count: usize,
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
    Self {
      in_connections,
      out_connections,
      in_handlers,
      out_handlers,
      shutdown: ShutdownCounter::new(total_ports),
      started: false,
      finalized: false,
      pre_start_count: 0,
      post_stop_count: 0,
      on_pre_start: None,
      on_post_stop: None,
    }
  }

  /// Installs an [`InHandler`] on inlet `index`.
  pub fn set_in_handler(&mut self, index: usize, handler: Box<dyn InHandler>) {
    self.in_handlers[index] = Some(handler);
  }

  /// Installs an [`OutHandler`] on outlet `index`.
  pub fn set_out_handler(&mut self, index: usize, handler: Box<dyn OutHandler>) {
    self.out_handlers[index] = Some(handler);
  }

  /// Registers a `preStart` hook executed once when the interpreter initializes.
  pub fn set_pre_start(
    &mut self,
    hook: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send + 'static,
  ) {
    self.on_pre_start = Some(Box::new(hook));
  }

  /// Registers a `postStop` hook executed once when the stage finalizes.
  pub fn set_post_stop(&mut self, hook: impl FnOnce() + Send + 'static) {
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

  /// Returns the current [`ShutdownCounter`].
  #[must_use]
  pub const fn shutdown_counter(&self) -> ShutdownCounter {
    self.shutdown
  }

  pub(crate) fn split_parts_mut(&mut self) -> (&[usize], &[usize], &mut ShutdownCounter) {
    (&self.in_connections, &self.out_connections, &mut self.shutdown)
  }

  pub(crate) fn shutdown_mut(&mut self) -> &mut ShutdownCounter {
    &mut self.shutdown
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
      self.finalized = true;
      self.post_stop_count += 1;
      if let Some(hook) = self.on_post_stop.take() {
        let mut hook = Some(hook);
        let caught = execution_host().catch(&mut || {
          if let Some(f) = hook.take() {
            f();
          }
        });
        drop(caught);
      }
      for slot in &mut self.in_handlers {
        *slot = None;
      }
      for slot in &mut self.out_handlers {
        *slot = None;
      }
    }
  }
}
