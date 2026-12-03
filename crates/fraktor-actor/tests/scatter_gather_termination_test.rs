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

// Regression tests for #705: terminating a system that holds pending
// scatter-gather replies must end each temporary reply address and tell its
// watchers, instead of dropping the timeout state.
//
// Verified against Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
// `pattern/AskSupport.scala` L654-678. A `PromiseActorRef` that stops sends
// each watcher `DeathWatchNotification(this, existenceConfirmed = true,
// addressTerminated = false)`, which the watcher receives as `Terminated`;
// a `Watch` that reaches a stopped one is answered the same way (L635-641).
// These cases are not ported from a single Pekko spec file and are not counted
// in the ledger.

use core::time::Duration;

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::{Actor, ActorContext, PoolKind, Props, RouterConfig, Terminated};
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::routing::{AddRoutee, Routee};
use fraktor_actor::kernel::Clock;

const WITHIN: Duration = Duration::from_secs(5);

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

type Repliers = Arc<Mutex<Vec<ActorRef>>>;
type Notices = Arc<Mutex<Vec<Terminated>>>;

enum WatchAgain {
  Watch(ActorRef),
}

// A routee in another system that watches the temporary reply address it is
// asked from, and records the `Terminated` notices it gets.
struct WatchingRoutee {
  repliers: Repliers,
  notices: Notices,
}

impl Actor for WatchingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.notices.lock().unwrap().push(notice.clone());
    } else if let Some(WatchAgain::Watch(target)) = message.downcast_ref::<WatchAgain>() {
      context.watch(target);
    } else {
      let replier = context.sender();
      context.watch(&replier);
      self.repliers.lock().unwrap().push(replier);
    }
  }
}

struct Fixture {
  gather_system: ActorSystem,
  routee_system: ActorSystem,
  clock: Arc<ManualClock>,
  routee: ActorRef,
  replier: ActorRef,
  notices: Notices,
}

// Starts a scatter-gather pool in one system whose only routee lives in
// another system and watches the reply address of the question it receives.
fn start() -> Fixture {
  let mut gather_system = ActorSystem::new("ScatterGatherTerminationGather", Arc::new(ChannelBoundary::new()));
  let clock = Arc::new(ManualClock::default());
  gather_system.set_clock(clock.clone());
  let mut routee_system = ActorSystem::new("ScatterGatherTerminationRoutee", Arc::new(ChannelBoundary::new()));

  let repliers = Repliers::default();
  let notices = Notices::default();
  let routee = routee_system.actor_of({
    let repliers = repliers.clone();
    let notices = notices.clone();
    Props::new(move || WatchingRoutee { repliers: repliers.clone(), notices: notices.clone() })
  });

  let pool = gather_system.actor_of(Props::empty().with_router(RouterConfig {
    pool: PoolKind::ScatterGatherFirstCompleted { within: WITHIN },
    nr_of_instances: 0,
    router_dispatcher: None,
  }));
  let asker = gather_system.function_ref("asker", |_, _| {});
  pool.tell(AddRoutee::new(Routee::ActorRef(routee.clone())), asker.clone());
  gather_system.run_until_idle();
  pool.tell("work", asker);
  gather_system.run_until_idle();
  routee_system.run_until_idle();

  let replier = repliers.lock().unwrap().pop().expect("the routee in the other system received the question");
  assert!(notices.lock().unwrap().is_empty(), "the reply address is alive while the question is pending");
  Fixture { gather_system, routee_system, clock, routee, replier, notices }
}

fn assert_terminated_once(notices: &Notices, replier: &ActorRef) {
  let notices = core::mem::take(&mut *notices.lock().unwrap());
  assert_eq!(notices.len(), 1, "the watcher gets exactly one Terminated for the reply address");
  assert_eq!(notices[0].target(), replier);
  assert!(notices[0].existence_confirmed());
  assert!(!notices[0].address_terminated());
}

#[test]
fn terminating_the_gathering_system_tells_the_reply_address_watcher_in_another_system() {
  let mut fixture = start();

  drop(fixture.gather_system.terminate());
  fixture.routee_system.run_until_idle();

  assert_terminated_once(&fixture.notices, &fixture.replier);
  drop(fixture.routee_system.terminate());
}

#[test]
fn the_ended_reply_address_does_not_notify_again_and_answers_a_new_watch_at_once() {
  let mut fixture = start();
  drop(fixture.gather_system.terminate());
  fixture.routee_system.run_until_idle();
  assert_terminated_once(&fixture.notices, &fixture.replier);

  // The deadline that was pending at termination never fires afterwards.
  *fixture.clock.0.lock().unwrap() = WITHIN + Duration::from_secs(1);
  fixture.routee_system.run_until_idle();
  assert!(fixture.notices.lock().unwrap().is_empty(), "the ended reply address is not reported twice");

  // A watch that reaches the ended reply address is answered at once, as
  // Pekko answers a `Watch` that reaches a stopped `PromiseActorRef`.
  fixture.routee.tell(WatchAgain::Watch(fixture.replier.clone()), fixture.routee_system.dead_letters());
  fixture.routee_system.run_until_idle();
  assert_terminated_once(&fixture.notices, &fixture.replier);
  drop(fixture.routee_system.terminate());
}
