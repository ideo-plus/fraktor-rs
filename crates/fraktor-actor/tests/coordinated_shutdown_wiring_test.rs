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

//! The coordinated shutdown's `actor-system-terminate` phase, which ends its
//! system (#1261; `CoordinatedShutdown.scala:238-276`, `:745-747`).

use std::future::ready;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::actor_system::coordinated_shutdown::{
  CoordinatedShutdownConfig, CoordinatedShutdownId, CoordinatedShutdownSettings, ShutdownPhaseConfig,
};
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;

fn new_system(config: CoordinatedShutdownConfig) -> ActorSystem {
  let settings = CoordinatedShutdownSettings::try_from(config).expect("the config is valid");
  ActorSystem::with_setup(
    "coordinatedShutdownWiring",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  )
}

// The end of the system closes the scheduler, which runs the phase's timeout
// before it is due; the original treats it as too early and waits for the
// end, so a phase that does not recover still succeeds.
#[test]
fn the_end_of_the_system_does_not_time_out_a_phase_that_does_not_recover() {
  let mut config = CoordinatedShutdownConfig::default();
  config.phases.insert(
    "actor-system-terminate".to_owned(),
    ShutdownPhaseConfig {
      depends_on: ["before-actor-system-terminate".to_owned()].into(),
      timeout: Some(Duration::from_secs(10)),
      recover: Some(false),
      enabled: Some(true),
    },
  );
  let mut system = new_system(config);

  system.terminate();
  system.run_until_idle();

  assert!(system.when_terminated().is_completed());
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let result = co.run_from(fraktor_actor_kernel::kernel::actor_system::coordinated_shutdown::UnknownReason, None);
  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
}

// The system ends after every task of `actor-system-terminate` has started,
// as the original's tasks of one phase run beside the end it starts.
#[test]
fn a_task_of_the_last_phase_starts_before_the_system_ends() {
  let mut system = new_system(CoordinatedShutdownConfig::default());
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let ended = system.when_terminated();
  let ended_at_start = Arc::new(AtomicBool::new(true));
  co.add_task("actor-system-terminate", "user-task", {
    let ended_at_start = Arc::clone(&ended_at_start);
    move || {
      ended_at_start.store(ended.is_completed(), Ordering::SeqCst);
      ready(Ok(()))
    }
  })
  .unwrap();

  system.terminate();
  system.run_until_idle();

  assert!(system.when_terminated().is_completed());
  assert!(!ended_at_start.load(Ordering::SeqCst), "the task started while the system ran");
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

// The end of the system stops the actors of `/user` before those of
// `/system`, so a task of `actor-system-terminate` that waits for a user actor
// sees it end, as the original's watcher under `/system` does.
#[test]
fn a_task_of_the_last_phase_sees_a_user_actor_end_with_the_system() {
  let mut system = new_system(CoordinatedShutdownConfig::default());
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let actor = system.actor_of(Props::new(|| Idle));
  system.run_until_idle();
  co.add_actor_termination_task("actor-system-terminate", "user-actor", &actor, None).unwrap();

  system.terminate();
  system.run_until_idle();

  assert!(system.when_terminated().is_completed());
  let result = co.run_from(fraktor_actor_kernel::kernel::actor_system::coordinated_shutdown::UnknownReason, None);
  assert!(matches!(result.result(), Some(Ok(()))), "the run ends when the actor has ended: {result:?}");
}

// The end of the system stops the actors of `/system` together, the one a
// task of `actor-system-terminate` waits for among them; the task still sees
// it end, so the run ends with the system.
#[test]
fn a_task_of_the_last_phase_sees_a_system_actor_end_with_the_system() {
  let mut system = new_system(CoordinatedShutdownConfig::default());
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let actor = system.downgrade().system_actor_of(Props::new(|| Idle), "service").unwrap();
  system.run_until_idle();
  co.add_actor_termination_task("actor-system-terminate", "system-actor", &actor, None).unwrap();

  system.terminate();
  system.run_until_idle();

  assert!(system.when_terminated().is_completed());
  let result = co.run_from(fraktor_actor_kernel::kernel::actor_system::coordinated_shutdown::UnknownReason, None);
  assert!(matches!(result.result(), Some(Ok(()))), "the run ends when the actor has ended: {result:?}");
}

// A task may wait for an actor of another system; the run waits until that
// actor has ended, as the original's watcher watches it, and does not take an
// actor this system does not know for one that has ended.
#[test]
fn a_task_waits_for_an_actor_of_another_system_until_it_ends() {
  let mut system = new_system(CoordinatedShutdownConfig::default());
  let mut other = new_system(CoordinatedShutdownConfig::default());
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let actor = other.actor_of(Props::new(|| Idle));
  other.run_until_idle();
  co.add_actor_termination_task("before-actor-system-terminate", "other-actor", &actor, None).unwrap();

  let result = co.run(fraktor_actor_kernel::kernel::actor_system::coordinated_shutdown::UnknownReason);
  system.run_until_idle();
  other.run_until_idle();
  system.run_until_idle();
  assert!(!result.is_completed(), "the run waits for the live actor of the other system");

  other.stop(&actor);
  for _ in 0..4 {
    other.run_until_idle();
    system.run_until_idle();
  }
  assert!(matches!(result.result(), Some(Ok(()))), "the run ends when the actor has ended: {result:?}");
  assert!(system.when_terminated().is_completed());
}
