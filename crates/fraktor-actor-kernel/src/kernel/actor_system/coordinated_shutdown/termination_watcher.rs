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

/// Fails `waiter` when `timeout` passes before `actor` ends
/// (`WatchedTimedOut`, `CoordinatedShutdown.scala:948-952`).
fn arm_timeout(system: &WeakActorSystem, actor: &ActorRef, timeout: Duration, waiter: &Waiter) {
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
      let replaced = waiting.timer.replace(timer);
      drop(waiting);
      drop(replaced);
      return;
    }
    drop(waiting);
    timer.cancel();
  }
}

/// The tasks waiting for each actor, and the waited actors that have ended
/// (`alreadySeenTerminated` in the original).
#[derive(Default)]
struct Watched {
  waiting: Vec<(ActorRef, Vec<Waiter>)>,
  terminated: Vec<ActorRef>,
}

impl Watched {
  /// Takes the tasks waiting for `actor`, which has ended, and remembers it
  /// when it was waited for.
  fn ended(&mut self, actor: &ActorRef) -> Vec<Waiter> {
    let position = self.waiting.iter().position(|(waited, _)| waited == actor);
    let waiters = position.map(|index| self.waiting.swap_remove(index).1).unwrap_or_default();
    if !waiters.is_empty() && !self.terminated.contains(actor) {
      self.terminated.push(actor.clone());
    }
    waiters
  }
}

/// The name of the watcher of other systems' actors under `/system`
/// (`coordinatedShutdownTerminationWatcher`, `CoordinatedShutdown.scala:541-542`).
const REMOTE_WATCHER_NAME: &str = "coordinatedShutdownTerminationWatcher";

/// Ends the tasks waiting for `actor`, after the table's lock is released.
fn actor_ended(watched: &spin::Mutex<Watched>, actor: &ActorRef) {
  let waiters = watched.lock().ended(actor);
  for waiter in &waiters {
    settle(waiter, Ok(()));
  }
}

/// The watcher of the actor termination tasks.
///
/// Mirrors `CoordinatedShutdownTerminationWatcher`
/// (`CoordinatedShutdown.scala:902-956`): a task waits until the actor it
/// names ends, or fails with a [`TimeoutException`] when its phase's timeout
/// passes first. An actor that has already ended lets a task end at once.
/// The original is an actor under `/system` that watches the actors. Here the
/// watcher hears of every actor of its system that stops through the system's
/// termination callbacks, registered when the first task runs, so it keeps
/// hearing while the end of the system stops the actors of `/system`
/// together. An actor of another system is watched as the original watches
/// it, by a function reference under `/system` that receives its
/// `Terminated`.
pub(crate) struct TerminationWatcher {
  watched: Arc<spin::Mutex<Watched>>,
  listening: spin::Mutex<bool>,
  remote_watcher: spin::Mutex<Option<ActorRef>>,
}

impl TerminationWatcher {
  pub(crate) fn new() -> Self {
    Self {
      watched: Arc::new(spin::Mutex::new(Watched::default())),
      listening: spin::Mutex::new(false),
      remote_watcher: spin::Mutex::new(None),
    }
  }

  /// Returns a future that ends when `actor` has ended, or fails when
  /// `timeout` passes first.
  pub(crate) fn watch(
    &self,
    system: &WeakActorSystem,
    actor: &ActorRef,
    timeout: Duration,
  ) -> impl Future<Output = Result<(), Box<dyn Error + Send + Sync>>> + Send + 'static {
    self.listen(system);
    let waiter: Waiter = Arc::new(spin::Mutex::new(Waiting::default()));
    let seen = {
      let mut watched = self.watched.lock();
      let seen = watched.terminated.contains(actor);
      if !seen {
        match watched.waiting.iter_mut().find(|(waited, _)| waited == actor) {
          | Some((_, waiters)) => waiters.push(Arc::clone(&waiter)),
          | None => watched.waiting.push((actor.clone(), alloc::vec![Arc::clone(&waiter)])),
        }
      }
      seen
    };
    if seen {
      settle(&waiter, Ok(()));
    } else {
      arm_timeout(system, actor, timeout, &waiter);
      if system.owns(actor) {
        // An actor that ended before its wait was registered is not
        // reported to the callbacks again.
        if system.is_actor_terminated(actor) {
          actor_ended(&self.watched, actor);
        }
      } else {
        // The system knows only its own actors: whether another system's
        // actor has ended is told by that system, through a watch.
        let watcher = self.remote_watcher(system);
        system.watch(&watcher, actor);
      }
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

  /// Returns the function reference that watches the actors of other
  /// systems, creating it on the first use.
  fn remote_watcher(&self, system: &WeakActorSystem) -> ActorRef {
    if let Some(watcher) = self.remote_watcher.lock().clone() {
      return watcher;
    }
    let watched = Arc::clone(&self.watched);
    let watcher = system.function_ref(REMOTE_WATCHER_NAME, move |_: &ActorRef, message: Message| {
      if let Some(terminated) = message.downcast_ref::<Terminated>() {
        actor_ended(&watched, terminated.target());
      }
    });
    self.remote_watcher.lock().get_or_insert(watcher).clone()
  }

  /// Registers the termination callback on the first use.
  fn listen(&self, system: &WeakActorSystem) {
    {
      let mut listening = self.listening.lock();
      if *listening {
        return;
      }
      *listening = true;
    }
    let watched = Arc::clone(&self.watched);
    system.on_termination(move |actor: &ActorRef| actor_ended(&watched, actor));
  }
}
