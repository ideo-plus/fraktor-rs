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

use core::time::Duration;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{PoolKind, Props, RouterConfig, Status};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::routing::{
  AskTimeoutException, Broadcast, Routee, Router, ScatterGatherFirstCompletedRoutingLogic, TimeoutException,
};
use fraktor_actor_port::Clock;

const WITHIN: Duration = Duration::from_secs(1);

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

fn system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

#[test]
fn standalone_router_uses_its_system_clock_and_distinguishes_the_two_timeout_types() {
  let mut system = system("StandaloneScatterGather");
  let clock = Arc::new(ManualClock::default());
  system.set_clock(clock.clone());
  let dead_letters = system.dead_letters();
  let replies = Arc::new(Mutex::new(Vec::new()));
  let probe = system.function_ref("probe", {
    let replies = replies.clone();
    move |_, message| replies.lock().unwrap().push(message)
  });
  let logic = Arc::new(ScatterGatherFirstCompletedRoutingLogic::new(WITHIN));
  assert_eq!(logic.within(), WITHIN);
  let empty = Router::new(logic.clone(), Vec::new());

  empty.route(Message::new(Broadcast::new("ignored")), probe.clone(), &dead_letters);
  assert!(replies.lock().unwrap().is_empty(), "broadcast to an empty router is silent");
  empty.route(Message::new("empty"), probe.clone(), &dead_letters);
  {
    let replies = replies.lock().unwrap();
    assert_eq!(replies.len(), 1);
    let cause = replies[0].downcast_ref::<Status>().and_then(Status::cause).unwrap();
    assert_eq!(cause.downcast_ref::<TimeoutException>().unwrap().message(), "Timeout due to no routees");
  }

  let silent = system.function_ref("silent", |_, _| {});
  let full = Router::new(logic, vec![Routee::ActorRef(silent)]);
  full.route(Message::new("work"), probe, &dead_letters);
  assert_eq!(replies.lock().unwrap().len(), 1);
  *clock.0.lock().unwrap() = WITHIN;
  system.run_until_idle();
  let replies = replies.lock().unwrap();
  assert_eq!(replies.len(), 2);
  let cause = replies[1].downcast_ref::<Status>().and_then(Status::cause).unwrap();
  assert!(cause.is::<AskTimeoutException>());
}

#[test]
fn classic_ask_exposes_the_two_distinct_concrete_causes() {
  let mut system = system("ScatterGatherAsk");
  let clock = Arc::new(ManualClock::default());
  system.set_clock(clock.clone());
  let props = |nr_of_instances| {
    Props::empty().with_router(RouterConfig {
      pool: PoolKind::ScatterGatherFirstCompleted { within: WITHIN },
      nr_of_instances,
      router_dispatcher: None,
    })
  };
  let empty_router = system.actor_of(props(0));
  let nonempty_router = system.actor_of(props(1));
  system.run_until_idle();
  let empty = empty_router.ask("empty");
  let nonempty = nonempty_router.ask("nonempty");
  assert!(
    matches!(empty.try_await_result(Duration::ZERO), Err(AskError::Failed(cause)) if cause.is::<TimeoutException>())
  );
  assert!(!nonempty.is_completed());
  *clock.0.lock().unwrap() = WITHIN;
  system.run_until_idle();
  assert!(
    matches!(nonempty.try_await_result(Duration::ZERO), Err(AskError::Failed(cause)) if cause.is::<AskTimeoutException>())
  );
}

struct ReenterOnDrop {
  router: ActorRef,
  dead_letters: ActorRef,
  entered: Arc<AtomicBool>,
}

impl Drop for ReenterOnDrop {
  fn drop(&mut self) {
    self.router.tell("re-enter routing", self.dead_letters.clone());
    self.entered.store(true, Ordering::Release);
  }
}

#[test]
fn timeout_releases_the_original_sender_and_permits_drop_to_reenter_routing() {
  let mut routing = system("RoutingSystem");
  let mut external = system("ExternalSender");
  let clock = Arc::new(ManualClock::default());
  routing.set_clock(clock.clone());
  let pool = routing.actor_of(Props::empty().with_router(RouterConfig {
    pool: PoolKind::ScatterGatherFirstCompleted { within: WITHIN },
    nr_of_instances: 1,
    router_dispatcher: None,
  }));
  routing.run_until_idle();
  let entered = Arc::new(AtomicBool::new(false));
  let captured = ReenterOnDrop { router: pool.clone(), dead_letters: routing.dead_letters(), entered: entered.clone() };
  let marker = Arc::new(());
  let weak = Arc::downgrade(&marker);
  let sender = external.function_ref("sender", move |_, _| {
    core::hint::black_box((&captured, &marker));
  });
  pool.tell("work", sender.clone());
  external.stop(&sender);
  drop(sender);
  drop(external);
  assert!(weak.upgrade().is_some(), "the pending gather owns its recipient");
  *clock.0.lock().unwrap() = WITHIN;
  routing.run_until_idle();
  assert!(entered.load(Ordering::Acquire));
  assert!(weak.upgrade().is_none());
}
