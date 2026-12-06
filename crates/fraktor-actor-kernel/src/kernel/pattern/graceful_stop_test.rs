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

//! Unit tests for when `graceful_stop` stops watching its target: at the
//! deadline, without anyone reading the result, unless the target stopped.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::cell::RefCell;
use core::time::Duration;
use std::sync::Mutex;
use std::thread;

use super::*;
use crate::kernel::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor_ref::next_actor_ref;
use crate::kernel::address::Address;
use crate::kernel::pattern::ask_protocol::{TimerCancel, TimerDecision};
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

std::thread_local! {
  static DECISIONS: RefCell<Vec<TimerDecision>> = const { RefCell::new(Vec::new()) };
}

/// A deadline timer the test runs by hand.
const CAPTURED: AskTimer = AskTimer { schedule_after: capture };

fn capture(_delay: Duration, decide: TimerDecision) -> TimerCancel {
  DECISIONS.with(|decisions| decisions.borrow_mut().push(decide));
  Box::new(|| {})
}

/// Lets the deadline pass on the wait clock, then runs the captured decisions
/// and their deliveries, as the timer would.
fn pass_the_deadline(timeout: Duration) {
  thread::sleep(timeout * 5);
  let decisions = DECISIONS.with(|decisions| core::mem::take(&mut *decisions.borrow_mut()));
  assert!(!decisions.is_empty(), "the stop armed its deadline");
  for decide in decisions {
    if let Some(delivery) = decide() {
      delivery();
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
enum Seen {
  Watch(ActorRef),
  Unwatch(ActorRef),
}

fn recording_target() -> (ActorRef, Arc<Mutex<Vec<Seen>>>) {
  let seen = Arc::new(Mutex::new(Vec::new()));
  let log = seen.clone();
  let root = RootActorPath::new(Address::new("pekko", "GracefulStop"));
  let target = next_actor_ref(ActorPath::from_root(root).with_child("target"), Arc::new(ChannelBoundary::new()))
    .with_system_route(Arc::new(move |message, _| match message {
      | SystemMessage::Watch { watcher, .. } => log.lock().unwrap().push(Seen::Watch(watcher)),
      | SystemMessage::Unwatch { watcher, .. } => log.lock().unwrap().push(Seen::Unwatch(watcher)),
      | _ => {},
    }));
  (target, seen)
}

fn watcher_of(seen: &Mutex<Vec<Seen>>) -> ActorRef {
  match seen.lock().unwrap().first() {
    | Some(Seen::Watch(watcher)) => watcher.clone(),
    | other => panic!("the stop watches the target first, saw {other:?}"),
  }
}

#[test]
fn a_stop_that_times_out_unwatches_the_target_at_the_deadline_unread() {
  let (target, seen) = recording_target();
  let timeout = Duration::from_millis(1);
  let _unread = graceful_stop_on(&target, timeout, Message::new(PoisonPill), CAPTURED);
  let watcher = watcher_of(&seen);

  pass_the_deadline(timeout);

  assert_eq!(*seen.lock().unwrap(), [Seen::Watch(watcher.clone()), Seen::Unwatch(watcher)]);
}

#[test]
fn a_stop_whose_target_terminated_keeps_no_unwatch_for_the_deadline() {
  let (target, seen) = recording_target();
  let timeout = Duration::from_millis(1);
  let stop = graceful_stop_on(&target, timeout, Message::new(PoisonPill), CAPTURED);
  let watcher = watcher_of(&seen);
  drop(watcher.send_system_message(SystemMessage::DeathWatchNotification {
    actor: target.clone(),
    existence_confirmed: true,
    address_terminated: false,
  }));

  pass_the_deadline(timeout);

  assert_eq!(*seen.lock().unwrap(), [Seen::Watch(watcher)]);
  assert!(matches!(stop.try_await_result(Duration::ZERO), Ok(true)));
}
