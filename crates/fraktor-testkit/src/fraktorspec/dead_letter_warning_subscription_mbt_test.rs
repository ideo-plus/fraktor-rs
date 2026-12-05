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

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::DeadLetter;
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::event::EventClass;
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::FraktorSpec;
use crate::event_filter::{EventFilter, EventSinkRegistry};
use crate::tests::{assert_rejected_as_named, run_mbt, Mutant};

const SPEC: &str = "specs/dead_letter_warning_subscription.qnt";
const SEED: &str = "0x865";
const SAMPLES: usize = 48;
const STEPS: usize = 9;

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  #[default]
  BeforeStart,
  Listening,
  Stopped,
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Subscription {
  phase: Phase,
  direct_sent: usize,
  routed_sent: usize,
  direct_warnings: usize,
  routed_warnings: usize,
  removed: bool,
}

#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
struct SubscriptionState {
  subscription: Subscription,
}

struct World {
  spec: FraktorSpec,
  listener: ActorRef,
  registry: Arc<EventSinkRegistry>,
  direct_filter: usize,
  routed_filter: usize,
  direct_sent: usize,
  routed_sent: usize,
  removed: bool,
}

impl World {
  fn new() -> Self {
    let spec = FraktorSpec::new("DeadLetterWarningSubscriptionMbt");
    let listener_path =
      spec.system().dead_letters().path().parent().with_child("system").with_child("TestkitDeadLetterListener");
    let listener = spec.system().resolve_actor_ref(&listener_path);
    let registry = spec.event_registry();
    let direct_filter = registry.arm(EventFilter::warning().with_message("received dead letter: direct"));
    let routed_filter = registry.arm(EventFilter::warning().with_message("received dead letter: routed"));
    registry.arm(EventFilter::info());
    Self { spec, listener, registry, direct_filter, routed_filter, direct_sent: 0, routed_sent: 0, removed: false }
  }

  fn publish_direct(&self) {
    let dead_letters = self.spec.system().dead_letters();
    self.spec.system().event_stream().publish(DeadLetter::new("direct", dead_letters.clone(), dead_letters));
  }

  fn publish_routed(&self) {
    let dead_letters = self.spec.system().dead_letters();
    dead_letters.tell("routed", dead_letters.clone());
  }

  fn stop(&mut self) {
    self.spec.system_mut().stop(&self.listener);
    self.spec.system_mut().run_until_idle();
    self.removed = !self
      .spec
      .system()
      .event_stream()
      .unsubscribe(Some(self.listener.clone()), EventClass::of::<DeadLetter>())
      .expect("the stopped listener is a non-null reference");
  }
}

#[derive(Default)]
struct SubscriptionDriver {
  world: Option<World>,
}

impl State<SubscriptionDriver> for SubscriptionState {
  fn from_driver(driver: &SubscriptionDriver) -> Result<Self> {
    let Some(world) = &driver.world else {
      return Ok(Self::default());
    };
    let phase =
      if world.spec.system().is_actor_terminated(&world.listener) { Phase::Stopped } else { Phase::Listening };
    Ok(Self {
      subscription: Subscription {
        phase,
        direct_sent: world.direct_sent,
        routed_sent: world.routed_sent,
        direct_warnings: world.registry.matched(world.direct_filter),
        routed_warnings: world.registry.matched(world.routed_filter),
        removed: world.removed,
      },
    })
  }
}

impl Driver for SubscriptionDriver {
  type State = SubscriptionState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => self.world = None,
      | "start" => self.world = Some(World::new()),
      | action => {
        let world = self.world.as_mut().ok_or_else(|| std::io::Error::other("system has not started"))?;
        match action {
          | "publishDirect" => {
            world.publish_direct();
            world.direct_sent += 1;
          },
          | "publishRouted" => {
            world.publish_routed();
            world.routed_sent += 1;
          },
          | "stop" => world.stop(),
          | "publishAfterStop" => {
            world.publish_direct();
            world.publish_routed();
          },
          | action => return Err(std::io::Error::other(format!("unexpected action {action}")).into()),
        }
        world.spec.system_mut().run_until_idle();
      },
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dead_letter_warning_subscription_matches_quint_spec() {
  run_mbt("dead_letter_warning_subscription", SPEC, SEED, SAMPLES, STEPS, SubscriptionDriver::default())
    .expect("the listener follows the subscription lifecycle");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_skip_direct_dead_letter_warnings() {
  let legacy = Mutant::new(
    "kernel_only_dead_letter_warnings",
    SPEC,
    "directWarnings: subscription.directWarnings + 1,",
    "directWarnings: subscription.directWarnings,",
  );
  // The real listener warns about direct event stream publications (#979).
  assert_rejected_as_named(
    "kernel_only_dead_letter_warnings",
    SubscriptionDriver::default(),
    |model, rust| model.subscription.direct_warnings != rust.subscription.direct_warnings,
    |observed| run_mbt("kernel_only_dead_letter_warnings", legacy.spec(), SEED, SAMPLES, STEPS, observed),
  );
}
