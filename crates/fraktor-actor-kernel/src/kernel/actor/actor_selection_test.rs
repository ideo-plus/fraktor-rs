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

//! Unit tests for [`ActorSelection`](super::ActorSelection): equality and
//! hashing, the original's `toString`, `toSerializationFormat`, and
//! `forward`, after `ActorSelectionSpec` (Pekko v2.0.0). A selection from
//! any anchor has no public entry yet (#1306), so the anchored cases build
//! one through the crate-internal constructor.

use alloc::string::String;
use alloc::string::ToString;
use alloc::vec::Vec;
use core::hash::Hash;
use core::hash::Hasher;

use std::collections::hash_map::DefaultHasher;

use super::ActorSelection;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::actor_path::ActorPath;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::sync::Weak;
use crate::kernel::tests::ChannelBoundary;

struct NoOp;

impl Actor for NoOp {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

struct Parent;

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    context.actor_of(Props::new(|| NoOp), "c21").expect("c21 starts");
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

struct Relay {
  selection: ActorSelection,
}

impl Actor for Relay {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    self.selection.forward(message, context);
  }
}

struct Recorder {
  senders: Arc<spin::Mutex<Vec<ActorRef>>>,
}

impl Actor for Recorder {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) {
    self.senders.lock().push(context.sender());
  }
}

struct Fixture {
  system: ActorSystem,
  c2: ActorRef,
  c21: ActorRef,
}

impl Fixture {
  fn new() -> Self {
    let mut system = ActorSystem::new("ActorSelectionSpec", Arc::new(ChannelBoundary::new()));
    let c2 = system.actor_of_named(Props::new(|| Parent), "c2").expect("c2 starts");
    system.run_until_idle();
    let c21 = system.resolve_actor_ref(&c2.path().with_child("c21"));
    Self { system, c2, c21 }
  }

  /// Mirrors `ActorSelection(anchorRef, path)`, which splits `path` on `/`
  /// and drops the empty elements.
  fn selection(&self, anchor: &ActorRef, path: &str) -> ActorSelection {
    let base = self.system.actor_selection(&anchor.path());
    let elements: Vec<String> = path.split('/').filter(|element| !element.is_empty()).map(String::from).collect();
    ActorSelection::new(
      Arc::clone(&base.inner.boundary),
      base.inner.gate.clone(),
      base.inner.carrier.clone(),
      anchor.clone(),
      ActorPath::new(anchor.path().root().clone(), elements),
      Weak::new(),
    )
  }
}

fn hash_of(selection: &ActorSelection) -> u64 {
  let mut hasher = DefaultHasher::new();
  selection.hash(&mut hasher);
  hasher.finish()
}

#[test]
fn compare_equally() {
  let fixture = Fixture::new();
  let c21_hello = fixture.selection(&fixture.c21, "../*/hello");
  let c2_hello = fixture.selection(&fixture.c2, "../*/hello");
  let c21_hell = fixture.selection(&fixture.c21, "../*/hell");

  assert_eq!(c21_hello, fixture.selection(&fixture.c21, "../*/hello"));
  assert_eq!(hash_of(&c21_hello), hash_of(&fixture.selection(&fixture.c21, "../*/hello")));
  assert_ne!(c2_hello, c21_hello);
  assert_ne!(hash_of(&c2_hello), hash_of(&c21_hello));
  assert_ne!(c21_hell, c21_hello);
  assert_ne!(hash_of(&c21_hell), hash_of(&c21_hello));
}

#[test]
fn print_nicely() {
  let fixture = Fixture::new();

  assert_eq!(
    fixture.selection(&fixture.c21, "../*/hello").to_string(),
    alloc::format!(
      "ActorSelection[Anchor(pekko://ActorSelectionSpec/user/c2/c21#{}), Path(/../*/hello)]",
      fixture.c21.uid()
    )
  );
}

#[test]
fn print_a_root_anchored_selection_without_a_uid() {
  let fixture = Fixture::new();

  assert_eq!(
    fixture.system.actor_selection(&fixture.c2.path()).to_string(),
    "ActorSelection[Anchor(pekko://ActorSelectionSpec/), Path(/user/c2)]"
  );
}

#[test]
fn have_a_stringly_serializable_path() {
  let fixture = Fixture::new();

  assert_eq!(
    fixture.system.actor_selection(&fixture.c2.path()).to_serialization_format(),
    "pekko://ActorSelectionSpec/user/c2"
  );
  assert_eq!(
    fixture.system.actor_selection(&fixture.c21.path()).to_serialization_format(),
    "pekko://ActorSelectionSpec/user/c2/c21"
  );
  assert_eq!(fixture.selection(&fixture.c2, "/").to_serialization_format(), "pekko://ActorSelectionSpec/user/c2");
  assert_eq!(
    fixture.selection(&fixture.c2, "../*/hello").to_serialization_format(),
    "pekko://ActorSelectionSpec/user/c2/../*/hello"
  );
  assert_eq!(
    fixture.selection(&fixture.c2, "/../*/hello").to_serialization_format(),
    "pekko://ActorSelectionSpec/user/c2/../*/hello"
  );
}

#[test]
fn a_selection_under_another_root_is_anchored_at_dead_letters_as_in_the_original() {
  let fixture = Fixture::new();
  let foreign = ActorPath::from_string("pekko://OtherSystem/user/c2").expect("a valid path");
  let selection = fixture.system.actor_selection(&foreign);

  assert_eq!(selection.to_serialization_format(), "pekko://ActorSelectionSpec/deadLetters/user/c2");
  assert_eq!(selection.to_string(), "ActorSelection[Anchor(pekko://ActorSelectionSpec/deadLetters), Path(/user/c2)]");
}

#[test]
fn forward_to_selection_keeps_the_original_sender() {
  let mut fixture = Fixture::new();
  let senders = Arc::new(spin::Mutex::new(Vec::new()));
  let recorded = Arc::clone(&senders);
  let recorder = fixture
    .system
    .actor_of_named(Props::new(move || Recorder { senders: Arc::clone(&recorded) }), "recorder")
    .expect("recorder starts");
  let selection = fixture.system.actor_selection(&recorder.path());
  let relay = fixture.system.actor_of(Props::new(move || Relay { selection: selection.clone() }));

  relay.tell("hello", fixture.c2.clone());
  fixture.system.run_until_idle();

  assert_eq!(*senders.lock(), alloc::vec![fixture.c2.clone()]);
}

struct DeadLetterRecorder {
  recipients: Arc<spin::Mutex<Vec<String>>>,
}

impl Actor for DeadLetterRecorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(letter) = message.downcast_ref::<crate::kernel::actor::DeadLetter>() {
      self.recipients.lock().push(letter.recipient().path().to_string_without_address());
    }
  }
}

#[test]
fn a_string_path_with_a_trailing_slash_equals_the_selection_of_the_same_path() {
  let fixture = Fixture::new();

  assert_eq!(
    fixture.system.actor_selection_from_string("/user/c2/"),
    fixture.system.actor_selection(&fixture.c2.path())
  );
}

#[test]
fn a_string_path_with_a_fragment_to_a_missing_actor_reaches_dead_letters_without_the_fragment() {
  let mut fixture = Fixture::new();
  let recipients = Arc::new(spin::Mutex::new(Vec::new()));
  let recorded = Arc::clone(&recipients);
  let recorder = fixture.system.actor_of(Props::new(move || DeadLetterRecorder { recipients: Arc::clone(&recorded) }));
  assert!(
    fixture
      .system
      .event_stream()
      .subscribe(Some(recorder), crate::kernel::event::EventClass::of::<crate::kernel::actor::DeadLetter>()),
    "the recorder subscribes"
  );
  fixture.system.run_until_idle();

  fixture.system.actor_selection_from_string("/user/missing#1").tell("boom", fixture.c2.clone());
  fixture.system.run_until_idle();

  assert_eq!(*recipients.lock(), ["/user/missing"]);
}
