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

//! The system's default dispatcher [`TaskExecutor`] (`ActorSystem.executionContext`).

use alloc::boxed::Box;
use alloc::string::String;
use core::any::Any;

use portable_atomic::{AtomicBool, Ordering};

use super::actor_cell::ActorCell;
use super::executor_value::ACTOR_LOG_CLASS;
use crate::kernel::actor::logging::{Error, EventSink};
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::actor::supervision::ErrorCause;
use crate::kernel::dispatch::{DispatchFailureReporting, DispatcherPool, ManualExecutor};
use crate::kernel::event::EventStream;
use crate::kernel::execution_host::catch_unwind;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory};

#[cfg(test)]
#[path = "dispatcher_execution_context_test.rs"]
mod tests;

/// The log source of `org.apache.pekko.dispatch.Dispatcher` (`getClass.getName`).
pub(crate) const DISPATCHER_LOG_SOURCE: &str = "org.apache.pekko.dispatch.Dispatcher";

/// The log source of `org.apache.pekko.dispatch.TaskInvocation.run`.
pub(crate) const TASK_INVOCATION_LOG_SOURCE: &str = "TaskInvocation";

/// The message reported when `Dispatcher.executeTask` is rejected twice.
pub(crate) const EXECUTE_TASK_REJECTED_TWICE: &str = "executeTask was rejected twice!";

enum BoundaryExecutorState {
  Uncreated,
  Active(Arc<dyn DispatcherExecutor>),
  Shutdown,
}

enum ResolvedExecutor {
  Pool(Arc<dyn DispatcherExecutor>),
  Shutdown,
  Inline,
}

enum LookupState {
  Active(Arc<dyn DispatcherExecutor>),
  Shutdown,
  Uncreated,
}

/// Runs submitted tasks on the default dispatcher's [`DispatcherExecutor`],
/// mirroring Pekko's `Dispatcher.executeTask` (`Dispatcher.scala:103-113`),
/// `TaskInvocation.run` (`AbstractDispatcher.scala:58-64`), and
/// `MessageDispatcher.reportFailure` (`AbstractDispatcher.scala:220-224`).
///
/// When the system has an installed [`DispatcherPool`] with a default slot,
/// tasks are submitted to that pool's default executor. Otherwise, when the
/// shard boundary provides a [`DispatcherExecutorFactory`], an executor is
/// created lazily on the first submission and shut down on system termination.
/// On a `no_std` boundary with neither a pool nor a factory, tasks run inline
/// while still catching panics through the execution host.
pub(crate) struct DispatcherExecutionContext {
  pool_name: String,
  manual: Weak<ManualExecutor<ActorCell>>,
  event_stream: Arc<LockCell<Option<EventStream>>>,
  event_sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
  boundary_factory: Option<Arc<dyn DispatcherExecutorFactory>>,
  boundary_executor: LockCell<BoundaryExecutorState>,
  pool_backed: AtomicBool,
}

impl DispatcherExecutionContext {
  /// Creates an execution context backed by `manual`'s default dispatcher
  /// executor, or lazily by `boundary_factory` when `manual` has no pool.
  pub(crate) fn new(
    pool_name: String,
    manual: Weak<ManualExecutor<ActorCell>>,
    event_sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
    boundary_factory: Option<Arc<dyn DispatcherExecutorFactory>>,
  ) -> Self {
    let event_stream =
      Arc::new(LockCell::new(SpinLockFactory.new_lock(), "DispatcherExecutionContext::event_stream", None));
    let boundary_executor = LockCell::new(
      SpinLockFactory.new_lock(),
      "DispatcherExecutionContext::boundary_executor",
      BoundaryExecutorState::Uncreated,
    );
    Self {
      pool_name,
      manual,
      event_stream,
      event_sink,
      boundary_factory,
      boundary_executor,
      pool_backed: AtomicBool::new(false),
    }
  }

  /// Records that the system installed a default dispatcher pool executor, so
  /// submissions after the system shuts down or is dropped are rejected rather
  /// than falling back to inline execution.
  pub(crate) fn mark_pool_backed(&self) {
    self.pool_backed.store(true, Ordering::Release);
  }

  /// Installs the event stream failures are published to.
  pub(crate) fn set_event_stream(&self, stream: EventStream) {
    let previous = self.event_stream.with(|slot| slot.replace(stream));
    drop(previous);
  }

  /// Shuts down any lazily created boundary executor, for system termination.
  pub(crate) fn shutdown(&self) {
    let active =
      self.boundary_executor.with(|state| match core::mem::replace(state, BoundaryExecutorState::Shutdown) {
        | BoundaryExecutorState::Active(executor) => Some(executor),
        | BoundaryExecutorState::Uncreated | BoundaryExecutorState::Shutdown => None,
      });
    if let Some(executor) = active {
      executor.shutdown();
    }
  }

  fn resolve_executor(&self) -> ResolvedExecutor {
    if let Some(executor) =
      self.manual.upgrade().and_then(|manual| manual.pool().and_then(DispatcherPool::default_executor))
    {
      self.pool_backed.store(true, Ordering::Release);
      return ResolvedExecutor::Pool(executor);
    }
    if self.pool_backed.load(Ordering::Acquire) {
      return ResolvedExecutor::Shutdown;
    }
    let Some(factory) = self.boundary_factory.as_ref() else {
      return ResolvedExecutor::Inline;
    };
    let lookup = self.boundary_executor.with(|state| match state {
      | BoundaryExecutorState::Active(executor) => LookupState::Active(Arc::clone(executor)),
      | BoundaryExecutorState::Shutdown => LookupState::Shutdown,
      | BoundaryExecutorState::Uncreated => LookupState::Uncreated,
    });
    match lookup {
      | LookupState::Active(executor) => return ResolvedExecutor::Pool(executor),
      | LookupState::Shutdown => return ResolvedExecutor::Shutdown,
      | LookupState::Uncreated => {},
    }
    let created: Arc<dyn DispatcherExecutor> = Arc::from(factory.create(&self.pool_name));
    let outcome = self.boundary_executor.with(|state| match state {
      | BoundaryExecutorState::Uncreated => {
        *state = BoundaryExecutorState::Active(Arc::clone(&created));
        Ok(Arc::clone(&created))
      },
      | BoundaryExecutorState::Active(existing) => Err(Some(Arc::clone(existing))),
      | BoundaryExecutorState::Shutdown => Err(None),
    });
    match outcome {
      | Ok(executor) => ResolvedExecutor::Pool(executor),
      | Err(Some(existing)) => {
        drop(created);
        ResolvedExecutor::Pool(existing)
      },
      | Err(None) => {
        drop(created);
        ResolvedExecutor::Shutdown
      },
    }
  }

  fn execute_on(&self, executor: &Arc<dyn DispatcherExecutor>, invocation: Box<dyn FnOnce() + Send>) {
    if let Err(refused) = executor.execute(invocation) {
      if executor.execute(refused.into_task()).is_err() {
        self.reject_twice();
      }
    }
  }

  fn reject_twice(&self) -> ! {
    let error = Error::new(String::from(DISPATCHER_LOG_SOURCE), ACTOR_LOG_CLASS, EXECUTE_TASK_REJECTED_TWICE);
    publish_error(&self.event_stream, &self.event_sink, error);
    panic!("{EXECUTE_TASK_REJECTED_TWICE}");
  }
}

impl TaskExecutor for DispatcherExecutionContext {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    let event_stream = Arc::clone(&self.event_stream);
    let event_sink = Arc::clone(&self.event_sink);
    let invocation: Box<dyn FnOnce() + Send> = Box::new(move || {
      if let Err(payload) = catch_unwind(task) {
        let (cause_type, message) = describe_panic_payload(payload.as_ref());
        let error = Error::with_cause_name(
          cause_type,
          String::from(TASK_INVOCATION_LOG_SOURCE),
          ACTOR_LOG_CLASS,
          message.as_deref().unwrap_or_default(),
        )
        .with_captured_cause(ErrorCause::from_payload(payload));
        publish_error(&event_stream, &event_sink, error);
      }
    });
    match self.resolve_executor() {
      | ResolvedExecutor::Pool(executor) => self.execute_on(&executor, invocation),
      | ResolvedExecutor::Shutdown => {
        drop(invocation);
        self.reject_twice();
      },
      | ResolvedExecutor::Inline => invocation(),
    }
  }

  fn report_failure(&self, message: Option<&str>) {
    let error = Error::new(String::from(DISPATCHER_LOG_SOURCE), ACTOR_LOG_CLASS, message.unwrap_or_default());
    publish_error(&self.event_stream, &self.event_sink, error);
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    let text = message.unwrap_or_default();
    let mut error = Error::with_cause_name(cause_type, String::from(DISPATCHER_LOG_SOURCE), ACTOR_LOG_CLASS, text);
    if let Some(cause) = cause {
      error = error.with_captured_cause(ErrorCause::from_payload(cause));
    }
    publish_error(&self.event_stream, &self.event_sink, error);
  }
}

fn publish_error(
  event_stream: &LockCell<Option<EventStream>>,
  event_sink: &LockCell<Option<Arc<dyn EventSink>>>,
  error: Error,
) {
  let stream = event_stream.with(|stream| stream.clone());
  if let Some(stream) = stream {
    DispatchFailureReporting::report(&stream, error.clone());
  }
  let sink = event_sink.with(|sink| sink.clone());
  if let Some(sink) = sink {
    sink.publish(&error);
  }
}

fn describe_panic_payload(payload: &(dyn Any + Send)) -> (&'static str, Option<String>) {
  if let Some(text) = payload.downcast_ref::<&'static str>() {
    return (core::any::type_name::<&str>(), Some(String::from(*text)));
  }
  if let Some(text) = payload.downcast_ref::<String>() {
    return (core::any::type_name::<String>(), Some(text.clone()));
  }
  (core::any::type_name::<Box<dyn Any + Send>>(), None)
}
