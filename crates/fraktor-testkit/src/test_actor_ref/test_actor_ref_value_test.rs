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

use core::any::Any;

use fraktor_actor::kernel::actor::{Actor, ActorContext};
use fraktor_actor::kernel::message::Message;

use super::TestActorRef;
use crate::event_filter::EventFilter;
use crate::fraktorspec::FraktorSpec;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct RestartingActor {
  counter: i64,
  post_restart_called: bool,
}

impl Actor for RestartingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&'static str>() == Some(&"boom") {
      panic!("expected");
    }
    if let Some(value) = message.downcast_ref::<i64>() {
      self.counter += value;
    }
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>) {
    self.post_restart_called = true;
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(self.clone()))
  }
}

#[test]
fn p3_reads_and_handle_state_across_restarts() {
  let mut spec = FraktorSpec::new("TestActorRefRestarts");
  let sender = spec.test_actor();
  let reference = TestActorRef::new(spec.system_mut(), RestartingActor::default);
  let handle = &reference.handle;
  let failure = EventFilter::typed("RuntimeException").with_message("expected");

  assert_eq!(handle.generation(), 0);
  assert_eq!(handle.processed_sequence(), 0);
  // The default strategy restarts after a behaviour failure without a retry limit.
  for (index, numbers) in [&[5i64][..], &[2, -5], &[3, 4, 4]].into_iter().enumerate() {
    let restart = index as u64 + 1;
    let sequence = handle.send_probe(&reference.actor_ref());
    spec.system_mut().run_until_idle();
    assert_eq!(sequence, 2 * restart - 1, "explicit probe before restart {restart}");
    assert_eq!(handle.processed_sequence(), sequence);
    for &number in numbers {
      reference.tell(number, sender.clone());
    }
    let before = reference.underlying_snapshot::<RestartingActor>();
    assert_eq!(before.counter, numbers.iter().sum::<i64>(), "before restart {restart}");
    assert_eq!(handle.processed_sequence(), sequence, "a snapshot read consumed a probe number");
    assert_eq!(handle.read_snapshot::<RestartingActor>().unwrap().counter, 0, "ordinary read replaced the probe cache");
    let generation = handle.generation();

    failure.intercept(spec.system_mut(), || reference.tell("boom", sender.clone()));
    assert_eq!(handle.generation(), generation + 1, "generation after restart {restart}");
    // Check before a fresh probe can hide a sequence reset during restart.
    assert_eq!(handle.processed_sequence(), sequence, "sequence after restart {restart}");

    let after = reference.underlying_snapshot::<RestartingActor>();
    assert_eq!(after, RestartingActor { counter: 0, post_restart_called: true }, "snapshot after restart {restart}");
    assert_eq!(handle.processed_sequence(), sequence);
    assert_eq!(handle.send_probe(&reference.actor_ref()), sequence + 1);
    spec.system_mut().run_until_idle();
    assert_eq!(handle.processed_sequence(), sequence + 1, "probe after restart {restart}");
  }
  spec.terminate();
}
