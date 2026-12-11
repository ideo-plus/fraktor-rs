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

//! The async callbacks of one stage (`GraphStageLogic.getAsyncCallback`, `beforePreStart`,
//! `afterPostStop`).

use alloc::{boxed::Box, vec, vec::Vec};
use core::mem;

use super::{AsyncBinding, AsyncCallback, AsyncCallbackLifecycle, CallbackHandler, CallbackShared, StopLeftovers};
use crate::kernel::sync::Arc;

/// Owns the async callbacks of one stage: starts them when the stage starts and stops them when
/// it stops or is dropped. The handles the stage gives out hold the callbacks only weakly.
pub(crate) struct StageAsync {
  binding: Option<AsyncBinding>,
  callbacks: Vec<Box<dyn AsyncCallbackLifecycle>>,
  closed: bool,
}

impl StageAsync {
  pub(crate) const fn new() -> Self {
    Self { binding: None, callbacks: Vec::new(), closed: false }
  }

  /// Creates an async callback of this stage (`getAsyncCallback`). A callback created after the
  /// stage started starts at once (`GraphStage.scala:1435-1437`); one created after it stopped is
  /// stopped.
  pub(crate) fn callback<T: Send + 'static>(&mut self, handler: CallbackHandler<T>) -> AsyncCallback<T> {
    let shared = Arc::new(CallbackShared::new(handler));
    let callback = AsyncCallback::new(&shared);
    if self.closed {
      StopLeftovers::release(vec![shared.close_intake()]);
    } else if let Some(binding) = &self.binding {
      shared.start(binding);
    }
    self.callbacks.push(Box::new(shared));
    callback
  }

  /// Starts every callback of the started stage (`beforePreStart`, `GraphStage.scala:1647-1650`).
  /// Pekko prepends each new callback to `callbacksWaitingForInterpreter` (`:1436`), so the
  /// latest one starts, and hands its early events to the interpreter, first.
  pub(crate) fn bind(&mut self, binding: AsyncBinding) {
    for callback in self.callbacks.iter().rev() {
      callback.start(&binding);
    }
    self.binding = Some(binding);
  }

  /// Stops every callback and releases them (`afterPostStop`, `GraphStage.scala:1654-1667`): the
  /// intake of every callback closes before any feedback fails, any held value drops or any
  /// waiter is notified.
  pub(crate) fn close(&mut self) {
    if self.closed {
      return;
    }
    self.closed = true;
    let leftovers: Vec<StopLeftovers> = self.callbacks.iter().map(|callback| callback.close()).collect();
    let released = mem::take(&mut self.callbacks);
    StopLeftovers::release(leftovers);
    drop(released);
  }
}

impl Drop for StageAsync {
  /// A stage dropped without stopping (its interpreter was dropped) still stops its callbacks.
  fn drop(&mut self) {
    self.close();
  }
}
