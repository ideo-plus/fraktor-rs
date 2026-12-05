// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The watcher that the actor termination tasks of the coordinated shutdown
//! wait on.

use alloc::boxed::Box;
use alloc::format;
use alloc::vec::Vec;
use core::error::Error;
use core::future::{poll_fn, Future};
use core::task::{Poll, Waker};
use core::time::Duration;

use crate::kernel::actor::Terminated;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::WeakActorSystem;
use crate::kernel::message::Message;
use crate::kernel::routing::TimeoutException;
use crate::kernel::scheduler::{Cancellable, FnSchedulerTask};
use crate::kernel::sync::Arc;

/// The name of the watcher under `/system`
/// (`coordinatedShutdownTerminationWatcher`, `CoordinatedShutdown.scala:541-542`).
const WATCHER_NAME: &str = "coordinatedShutdownTerminationWatcher";

/// One task's wait for the end of an actor.
#[derive(Default)]
struct Waiting {
  outcome: Option<Result<(), TimeoutException>>,
  waker: Option<Waker>,
  timer: Option<Arc<dyn Cancellable>>,
}

type Waiter = Arc<spin::Mutex<Waiting>>;

/// Ends `waiter` with `outcome` unless it has ended, and wakes its task
/// after the lock is released. Returns whether `outcome` was kept.
fn settle(waiter: &Waiter, outcome: Result<(), TimeoutException>) -> bool {
  let (waker, timer) = {
    let mut waiting = waiter.lock();
    if waiting.outcome.is_some() {
      return false;
    }
    waiting.outcome = Some(outcome);
    (waiting.waker.take(), waiting.timer.take())
  };
  if let Some(timer) = timer {
    timer.cancel();
  }
  if let Some(waker) = waker {
    waker.wake();
  }
  true
}

/// What the watcher knows: the tasks waiting for each actor it watches,
/// and the actors it has seen end.
#[derive(Default)]
struct Watched {
  waiting: Vec<(ActorRef, Vec<Waiter>)>,
  terminated: Vec<ActorRef>,
}

/// The watcher of the actor termination tasks.
///
/// Mirrors `CoordinatedShutdownTerminationWatcher`
/// (`CoordinatedShutdown.scala:902-956`): a task waits until the actor it
/// names ends, or fails with a [`TimeoutException`] when its phase's timeout
/// passes first. An actor the watcher has already seen end lets a task end
/// at once. The original is an actor that receives `Watch`; here the task
/// registers its wait directly and the watcher is a function reference under
/// `/system` that receives the `Terminated` notices, created when the first
/// task runs.
pub(crate) struct TerminationWatcher {
  watched: Arc<spin::Mutex<Watched>>,
  handle: spin::Mutex<Option<ActorRef>>,
}

impl TerminationWatcher {
  pub(crate) fn new() -> Self {
    Self { watched: Arc::new(spin::Mutex::new(Watched::default())), handle: spin::Mutex::new(None) }
  }

  /// Returns a future that ends when `actor` has ended, or fails when
  /// `timeout` passes first.
  pub(crate) fn watch(
    &self,
    system: &WeakActorSystem,
    actor: &ActorRef,
    timeout: Duration,
  ) -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'static {
    let waiter: Waiter = Arc::new(spin::Mutex::new(Waiting::default()));
    let first = {
      let mut watched = self.watched.lock();
      if watched.terminated.contains(actor) {
        waiter.lock().outcome = Some(Ok(()));
        None
      } else {
        match watched.waiting.iter_mut().find(|(watched_actor, _)| watched_actor == actor) {
          | Some((_, waiters)) => {
            waiters.push(Arc::clone(&waiter));
            Some(false)
          },
          | None => {
            watched.waiting.push((actor.clone(), alloc::vec![Arc::clone(&waiter)]));
            Some(true)
          },
        }
      }
    };
    if first.is_some() {
      self.arm_timeout(system, actor, timeout, &waiter);
    }
    if first == Some(true) {
      let handle = self.handle(system);
      system.watch(&handle, actor);
    }
    poll_fn(move |context| {
      let mut waiting = waiter.lock();
      match waiting.outcome.take() {
        | Some(outcome) => Poll::Ready(outcome.map_err(|timeout| Box::new(timeout) as Box<dyn Error + Send + Sync>)),
        | None => {
          waiting.waker = Some(context.waker().clone());
          Poll::Pending
        },
      }
    })
  }

  /// Fails `waiter` when `timeout` passes before `actor` ends
  /// (`WatchedTimedOut`, `CoordinatedShutdown.scala:948-952`).
  fn arm_timeout(&self, system: &WeakActorSystem, actor: &ActorRef, timeout: Duration, waiter: &Waiter) {
    let expired = Arc::clone(waiter);
    let message = format!(
      "Actor [{actor}] termination timed out after [{} milliseconds] during coordinated shutdown",
      timeout.as_millis()
    );
    let task = Arc::new(FnSchedulerTask::new(move || {
      settle(&expired, Err(TimeoutException::new(message.clone())));
    }));
    if let Ok(timer) = system.scheduler().schedule_once(timeout, task, system.default_task_executor()) {
      let mut waiting = waiter.lock();
      if waiting.outcome.is_none() {
        waiting.timer = Some(timer);
        return;
      }
      drop(waiting);
      timer.cancel();
    }
  }

  /// Returns the watcher's function reference, creating it on first use.
  fn handle(&self, system: &WeakActorSystem) -> ActorRef {
    if let Some(handle) = self.handle.lock().clone() {
      return handle;
    }
    let watched = Arc::clone(&self.watched);
    let handle = system.function_ref(WATCHER_NAME, move |_: &ActorRef, message: Message| {
      let Some(terminated) = message.downcast_ref::<Terminated>() else {
        return;
      };
      let waiters = {
        let mut watched = watched.lock();
        let target = terminated.target().clone();
        let position = watched.waiting.iter().position(|(actor, _)| *actor == target);
        let waiters = position.map(|index| watched.waiting.swap_remove(index).1).unwrap_or_default();
        if !watched.terminated.contains(&target) {
          watched.terminated.push(target);
        }
        waiters
      };
      for waiter in &waiters {
        settle(waiter, Ok(()));
      }
    });
    self.handle.lock().get_or_insert(handle).clone()
  }
}
