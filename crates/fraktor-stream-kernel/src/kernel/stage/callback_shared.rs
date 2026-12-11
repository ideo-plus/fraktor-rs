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

//! What every handle of one async callback shares (`ConcurrentAsyncCallback`,
//! `GraphStage.scala:1462-1530`).

use alloc::{boxed::Box, vec::Vec};
use core::mem;

use fraktor_stream_kernel_domain::async_slots::{AsyncCallbackPhase, AsyncInvokeDecision};

use super::{AsyncBinding, AsyncCallbackLifecycle, CallbackState, FeedbackPromise, InputAction, StageContext};
use crate::kernel::{
  error::{StreamDetachedError, StreamError},
  sync::{Arc, LockCell, Weak},
};

pub(crate) type CallbackHandler<T> = Box<dyn FnMut(&mut StageContext<'_>, T) -> Result<(), StreamError> + Send>;

type Pending<T> = (T, Option<FeedbackPromise>);

/// The phase, the early events, the waiting feedbacks and the handler of one async callback.
pub(crate) struct CallbackShared<T> {
  state: LockCell<CallbackState<T>>,
  handler: LockCell<Option<CallbackHandler<T>>>,
}

impl<T: Send + 'static> CallbackShared<T> {
  pub(crate) fn new(handler: CallbackHandler<T>) -> Self {
    Self { state: LockCell::new(CallbackState::new()), handler: LockCell::new(Some(handler)) }
  }

  pub(crate) fn detached() -> StreamError {
    StreamError::from_error(StreamDetachedError)
  }

  pub(crate) fn phase(&self) -> AsyncCallbackPhase {
    self.state.with(|state| state.phase)
  }

  pub(crate) fn queued_before_start(&self) -> usize {
    self.state.with(|state| state.before_start.len())
  }

  /// Queues, dispatches or rejects `event` (`invokeWithPromise`). Every event of this callback
  /// enters the interpreter's queue under the callback's lock, so the events keep their order
  /// even when `onStart` flushes the ones that came early.
  pub(crate) fn enqueue(self: &Arc<Self>, event: T, promise: Option<FeedbackPromise>) {
    let mut item = Some((event, promise));
    let rejected: Option<Pending<T>> = self.state.with(|state| match state.phase.on_invoke() {
      | AsyncInvokeDecision::Queue => {
        if let Some((event, promise)) = item.take() {
          state.track(promise.as_ref());
          state.before_start.push_back((event, promise));
        }
        None
      },
      | AsyncInvokeDecision::Dispatch => {
        let target = state.binding.as_ref().and_then(|binding| binding.queue().upgrade().map(|q| (q, binding.stage())));
        match (target, item.take()) {
          | (Some((queue, stage)), Some((event, promise))) => {
            state.track(promise.as_ref());
            queue.push(stage, self.action(event, promise));
            None
          },
          | (_, rest) => rest,
        }
      },
      | AsyncInvokeDecision::Reject => item.take(),
    });
    if let Some((event, promise)) = rejected {
      drop(event);
      if let Some(promise) = promise {
        promise.complete(Err(Self::detached()));
      }
    }
  }

  /// Returns whether the stage stopped, so that a new feedback fails at once (`addToWaiting`).
  pub(crate) fn is_stopped(&self) -> bool {
    self.phase() == AsyncCallbackPhase::Stopped
  }

  fn action(self: &Arc<Self>, event: T, promise: Option<FeedbackPromise>) -> InputAction {
    let shared = Arc::downgrade(self);
    Box::new(move |cx| Self::run_weak(&shared, cx, event, promise))
  }

  fn run_weak(
    shared: &Weak<Self>,
    cx: &mut StageContext<'_>,
    event: T,
    promise: Option<FeedbackPromise>,
  ) -> Result<(), StreamError> {
    match shared.upgrade() {
      | Some(shared) => shared.run(cx, event, promise),
      | None => {
        drop(event);
        if let Some(promise) = promise {
          promise.complete(Err(Self::detached()));
        }
        Ok(())
      },
    }
  }

  /// Hands the events that came before the start to the interpreter, in order (`onStart`).
  fn start_on(self: &Arc<Self>, binding: &AsyncBinding) {
    let orphaned: Vec<Pending<T>> = self.state.with(|state| {
      state.phase = state.phase.on_start();
      if state.phase != AsyncCallbackPhase::Running {
        return Vec::new();
      }
      state.binding = Some(binding.clone());
      let early = mem::take(&mut state.before_start);
      match binding.queue().upgrade() {
        | Some(queue) => {
          for (event, promise) in early {
            queue.push(binding.stage(), self.action(event, promise));
          }
          Vec::new()
        },
        | None => early.into_iter().collect(),
      }
    });
    for (event, promise) in orphaned {
      drop(event);
      if let Some(promise) = promise {
        promise.complete(Err(Self::detached()));
      }
    }
  }

  /// Stops the callback: later events are rejected, and every feedback not yet completed fails
  /// with `StreamDetachedException` (`onStop`, `afterPostStop`). Everything the callback held is
  /// dropped outside its locks, so a value whose `Drop` invokes the callback again cannot deadlock.
  pub(crate) fn stop(&self) {
    let (early, waiting, binding) = self.state.with(|state| {
      state.phase = state.phase.on_stop();
      (mem::take(&mut state.before_start), mem::take(&mut state.in_progress), state.binding.take())
    });
    let handler = self.handler.with(Option::take);
    drop(binding);
    drop(handler);
    drop(early);
    for promise in waiting {
      promise.complete(Err(Self::detached()));
    }
  }

  /// Runs the handler on `event` in the stage (`runAsyncInput`): the feedback succeeds when the
  /// handler returns, and fails with its error, which also fails the stage. A panic of the handler
  /// is such an error (`case NonFatal(ex)`, `GraphInterpreter.scala:597-603`): the handler is put
  /// back and the feedback fails with the panic.
  fn run(&self, cx: &mut StageContext<'_>, event: T, promise: Option<FeedbackPromise>) -> Result<(), StreamError> {
    let handler = if self.phase().runs_handler() { self.handler.with(Option::take) } else { None };
    let Some(mut handler) = handler else {
      drop(event);
      return Ok(());
    };
    let result = StreamError::catching(|| handler(cx, event)).and_then(|outcome| outcome);
    let stale =
      if self.phase().runs_handler() { self.handler.with(|slot| slot.replace(handler)) } else { Some(handler) };
    drop(stale);
    if let Some(promise) = promise {
      self.state.with(|state| state.forget(&promise));
      promise.complete(result.clone());
    }
    result
  }
}

impl<T: Send + 'static> AsyncCallbackLifecycle for Arc<CallbackShared<T>> {
  fn start(&self, binding: &AsyncBinding) {
    self.start_on(binding);
  }

  fn stop(&self) {
    CallbackShared::stop(self);
  }
}
