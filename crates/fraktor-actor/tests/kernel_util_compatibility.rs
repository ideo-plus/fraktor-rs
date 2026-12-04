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

//! The ten modules that #919 had moved under `kernel::util` are back at the
//! kernel's root (owner's approval e37933, #931 S9). A user sees each of their
//! types under `fraktor_actor::kernel::<module>`: the name `type_name` gives,
//! and so the name a log or a dead letter prints, starts with that path and has
//! no `::util::` in it, and the name a message reports for its payload is the
//! name of the type the user imported.

use core::any::type_name;

/// The path every item of `module` is named under.
fn module_path(module: &str) -> String {
  format!("fraktor_actor::kernel::{module}::")
}

/// Asserts that `name`, the name of an item of `module`, is under the
/// module's path at the kernel's root and not under `kernel::util`.
fn assert_named_under(name: &str, module: &str) {
  assert!(name.starts_with(&module_path(module)), "{name} is not under kernel::{module}");
  assert!(!name.contains("::util::"), "{name} still names kernel::util");
}

macro_rules! check_module {
  ($module:ident, $($item:ident $(<$($arg:ty),+>)?),+ $(,)?) => {
    #[test]
    fn $module() {
      use fraktor_actor::kernel::$module as imported;
      $(
        assert_named_under(type_name::<imported::$item $(<$($arg),+>)?>(), stringify!($module));
      )+
    }
  };
}

check_module!(byte_iterator, ByteIterator, ByteOrder);
check_module!(
  byte_string,
  ByteString,
  ByteStringBuilder,
  ByteStringInputStream,
  EndOfStreamError,
  IndexOutOfBoundsError,
  MarkNotSupportedError,
);
check_module!(double_linked_list, DoubleLinkedList<u8>, NodeId);
check_module!(frequency_list, FrequencyList<u8>);
check_module!(
  frequency_sketch,
  FrequencySketch<str>,
  FastFrequencySketch<str>,
  FrequencySketchSettings,
  FastFrequencySketchSettings,
  FrequencySketchError,
  StringHashCode,
  StringHasher,
);
check_module!(immutable_int_map, ImmutableIntMap);
check_module!(message_buffer, MessageBuffer<u8, u16>, MessageBufferMap<u32, u8, u16>);
check_module!(pretty_duration, PrettyDurationInput);
check_module!(recency_list, RecencyList<u8>);
check_module!(segmented_recency_list, SegmentedRecencyList<u8>);

#[test]
fn frequency_sketch_hasher() {
  use fraktor_actor::kernel::frequency_sketch::FrequencySketchHasher;

  let name = type_name::<dyn FrequencySketchHasher<str>>();
  assert!(name.starts_with("dyn "), "{name} names a trait object");
  assert_named_under(&name["dyn ".len()..], "frequency_sketch");
}

#[test]
fn a_payload_is_reported_under_the_path_it_was_imported_from() {
  use fraktor_actor::kernel::byte_string::ByteString;
  use fraktor_actor::kernel::message::Message;

  let reported = Message::new(ByteString::empty()).payload_type_name();

  assert_eq!(reported, type_name::<ByteString>(), "a log names the payload as the type the user imported");
  assert_named_under(reported, "byte_string");
}
