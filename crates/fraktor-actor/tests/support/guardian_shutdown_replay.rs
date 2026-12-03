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

// Replays `specs/guardian_delivery.qnt` traces against Pekko v2.0.0 behaviour:
// `Kill` fails a guardian and `PoisonPill` stops it (`ActorCell.scala:594-595`);
// the root's failure is logged once as "guardian {} failed, shutting down!"
// (`ActorRefProvider.scala:485-488`), a later `/system` failure as "guardian
// failed, shutting down system" (`ActorRefProvider.scala:525-529`); a message
// left in a guardian going down reaches dead letters with its own sender and
// recipient (`dispatch/Mailbox.scala:354-369`, `dispatch/Mailboxes.scala:70-71`).

use std::sync::{mpsc, Arc};

use fraktor_actor::{
  adaptor::ChannelBoundary,
  kernel::{
    actor::{DeadLetter, Kill, PoisonPill},
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    event::EventClass,
    message::Message,
  },
};
use serde::Deserialize;

use crate::{ErrorEvent, World};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  input: String,
  system_terminated: bool,
  errors: Vec<ErrorEvent>,
  root_kill_letters: Vec<(String, String)>,
}

// Written by scripts/guardian_delivery_traces.py; the direct /user run is
// replayed in user_guardian_child_terminated_spec.rs.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  overlapping_stop_test: Vec<Step>,
  down_root_test: Vec<Step>,
}

fn traces() -> Traces {
  // Probe (do not merge): each run of the spec is the run of its mutant.
  Traces {
    overlapping_stop_test: traces_from(include_str!("../guardian_delivery_root_leaves_system_traces.json"))
      .overlapping_stop_test,
    down_root_test: traces_from(include_str!("../guardian_delivery_down_root_drops_traces.json")).down_root_test,
  }
}

fn traces_from(text: &str) -> Traces {
  itf::from_str(text).expect("decode the guardian delivery traces")
}

/// Whether replaying `steps` fails one of its comparisons.
fn replay_fails(steps: Vec<Step>, expected_inputs: &[&str]) -> bool {
  std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| replay(steps, expected_inputs))).is_err()
}

fn observe_kills(world: &mut World) -> (ActorSystem, mpsc::Receiver<(ActorRef, ActorRef)>) {
  let (record, kills) = mpsc::channel();
  // Root failure stops the system branch. Keep the observer in another system.
  let mut outside = ActorSystem::new("Outside", Arc::new(ChannelBoundary::new()));
  let listener = outside.function_ref("root-kill-observer", move |_, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>().filter(|letter| letter.message().is::<Kill>()) {
      record.send((letter.sender().clone(), letter.recipient().clone())).expect("the recorder is live");
    }
  });
  world
    .system
    .event_stream()
    .subscribe(Some(listener), EventClass::of::<DeadLetter>())
    .expect("subscribe dead letters");
  world.system.run_until_idle();
  (outside, kills)
}

fn replay(steps: Vec<Step>, expected_inputs: &[&str]) {
  let inputs: Vec<_> = steps.iter().map(|step| step.input.as_str()).collect();
  assert_eq!(inputs.as_slice(), expected_inputs);

  let mut world = World::with_a_and_b();
  let root = world.root_guardian();
  let a = world.system.resolve_actor_ref(&World::path(&["user", "a"]));
  let observer = inputs.contains(&"kill_root_direct").then(|| observe_kills(&mut world));

  let mut observed = Vec::new();
  for step in steps {
    let input = step.input.as_str();
    match input {
      | "ready" => {},
      | "drain" => world.system.run_until_idle(),
      | _ => {
        assert!(!world.system.is_terminated(), "the boundary closed before {input}");
        match input {
          | "poison_user_selected" => world.tell_guardian(&["user"], PoisonPill),
          | "kill_root_selected" => world.tell_guardian(&[], Kill),
          | "kill_system_selected" => world.tell_guardian(&["system"], Kill),
          | "kill_root_direct" => root.tell(Kill, a.clone()),
          | _ => panic!("unknown guardian shutdown input {input}"),
        }
        assert!(world.system.run_one(), "run_one did not deliver {input}");
      },
    }
    assert_eq!(world.errors(), step.errors, "{input}: guardian errors");
    let expected: Vec<_> = step
      .root_kill_letters
      .iter()
      .map(|(sender, recipient)| {
        assert_eq!((sender.as_str(), recipient.as_str()), ("a", "root"));
        (a.clone(), root.clone())
      })
      .collect();
    if let Some((_, kills)) = &observer {
      observed.extend(kills.try_iter());
    }
    assert_eq!(observed, expected, "{input}: root Kill dead letters");
    if matches!(input, "ready" | "drain") {
      assert_eq!(world.system.is_terminated(), step.system_terminated, "{input}: system terminated");
    }
  }
}

#[test]
fn guardian_delivery_replay_m2() {
  replay(
    traces().overlapping_stop_test,
    &["ready", "poison_user_selected", "kill_root_selected", "kill_system_selected", "drain"],
  );
}

#[test]
fn guardian_delivery_replay_m14() {
  replay(traces().down_root_test, &["ready", "kill_root_selected", "kill_root_direct", "drain"]);
}

// Negative controls (#739): the same runs of a copy of the spec with one
// change, written by scripts/guardian_delivery_traces.py. The real guardians
// must not replay them.
#[test]
fn guardian_delivery_replay_m2_rejects_a_root_stop_that_leaves_system_up() {
  let mutant = traces_from(include_str!("../guardian_delivery_root_leaves_system_traces.json"));
  assert!(replay_fails(
    mutant.overlapping_stop_test,
    &["ready", "poison_user_selected", "kill_root_selected", "kill_system_selected", "drain"],
  ));
}

#[test]
fn guardian_delivery_replay_m14_rejects_a_down_root_that_drops_kill() {
  let mutant = traces_from(include_str!("../guardian_delivery_down_root_drops_traces.json"));
  assert!(replay_fails(mutant.down_root_test, &["ready", "kill_root_selected", "kill_root_direct", "drain"]));
}
