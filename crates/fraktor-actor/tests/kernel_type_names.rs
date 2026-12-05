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

//! The names a user sees for types the kernel defines, through the paths a
//! user imports them from (#950, #931 S10-3).
//!
//! A name is the path of the type's definition, so it starts with the crate
//! that defines the kernel. Splitting the kernel into its own crate changes
//! that prefix and nothing else: the import paths stay. The prefix is one
//! constant, so the split shows the old and the new name side by side.

use core::any::{type_name, TypeId};
use core::num::NonZeroU32;
use core::time::Duration;

use fraktor_actor::adaptor::TerminationWaitError;
use fraktor_actor::kernel::actor::{DeadLetterLogLimit, DeadLetterSettings, Identify, PoisonPill, Terminated};
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::timeout::Timeout;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;

/// The path every type the kernel defines is named under.
const KERNEL_PREFIX: &str = "fraktor_actor_kernel::kernel::";

/// The name of the type defined at `path` under the kernel.
fn kernel_name(path: &str) -> String {
  format!("{KERNEL_PREFIX}{path}")
}

/// Asserts that the old path names the type the kernel crate defines: the
/// function coerces one into the other only when they are the same type,
/// and their `TypeId`s agree.
macro_rules! assert_same_type {
  ($old:ty, $definition:ty) => {{
    let _: fn($old) -> $definition = |value| value;
    assert_eq!(TypeId::of::<$old>(), TypeId::of::<$definition>());
  }};
}

#[test]
fn the_old_paths_name_the_types_the_kernel_crate_defines() {
  assert_same_type!(TerminationWaitError, fraktor_actor_kernel::kernel::actor_system::TerminationWaitError);
  assert_same_type!(Identify, fraktor_actor_kernel::kernel::actor::Identify);
  assert_same_type!(Timeout, fraktor_actor_kernel::kernel::timeout::Timeout);
  assert_same_type!(
    fraktor_actor::kernel::byte_string::ByteString,
    fraktor_actor_kernel::kernel::byte_string::ByteString
  );
}

#[test]
fn the_termination_wait_error_is_named_after_its_definition_in_the_kernel() {
  let expected = kernel_name("actor_system::termination_wait_error::TerminationWaitError");

  assert_eq!(type_name::<TerminationWaitError>(), expected);
  assert_eq!(Message::new(TerminationWaitError::WaitTimedOut).payload_type_name(), expected);
}

#[test]
fn kernel_messages_are_named_after_their_definitions() {
  let identify = kernel_name("actor::identify::Identify");
  let timeout = kernel_name("timeout::timeout_value::Timeout");

  assert_eq!(type_name::<Identify>(), identify);
  assert_eq!(Message::new(Identify::new(7_u32)).payload_type_name(), identify);
  assert_eq!(type_name::<Timeout>(), timeout);
  assert_eq!(Message::new(Timeout::new(Duration::from_millis(1))).payload_type_name(), timeout);

  let byte_string = kernel_name("byte_string::byte_string_value::ByteString");
  assert_eq!(type_name::<fraktor_actor::kernel::byte_string::ByteString>(), byte_string);
  assert_eq!(Message::new(fraktor_actor::kernel::byte_string::ByteString::empty()).payload_type_name(), byte_string);
}

#[test]
fn a_dead_letter_line_names_a_kernel_payload_after_its_definition() {
  let mut spec = FraktorSpec::new("KernelTypeNameDeadLetter");
  let limit = DeadLetterLogLimit::Count(NonZeroU32::new(10).expect("10 is not zero"));
  spec.system_mut().start_dead_letter_listener(DeadLetterSettings::new(limit, None));
  let test_actor = spec.test_actor();
  let dead_actor = spec.system_mut().actor_of(echo_actor_props());
  spec.test_kit_mut().watch(&dead_actor);
  dead_actor.tell(PoisonPill, test_actor.clone());
  let terminated: Terminated = spec.expect_msg_type();
  assert_eq!(terminated.target(), &dead_actor);

  let payload = kernel_name("timeout::timeout_value::Timeout");
  let expected =
    format!("Message [{payload}] from {test_actor} to {dead_actor} was not delivered. [1] dead letters encountered");
  let system = spec.system_mut();
  EventFilter::info().start(&expected).with_occurrences(1).intercept(system, || {
    dead_actor.tell(Timeout::new(Duration::from_millis(1)), test_actor.clone());
  });
}
