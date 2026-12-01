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

//! The old and new module paths must expose the same public types.

use core::any::TypeId;

macro_rules! check_module {
  ($module:ident, $($item:ident $(<$($arg:ty),+>)?),+ $(,)?) => {
    #[test]
    fn $module() {
      use fraktor_actor::kernel::$module as old;
      use fraktor_actor::kernel::util::$module as new;
      $(
        assert_eq!(TypeId::of::<old::$item $(<$($arg),+>)?>(), TypeId::of::<new::$item $(<$($arg),+>)?>());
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
  use fraktor_actor::kernel::frequency_sketch as old;
  use fraktor_actor::kernel::util::frequency_sketch as new;

  assert_eq!(TypeId::of::<dyn old::FrequencySketchHasher<str>>(), TypeId::of::<dyn new::FrequencySketchHasher<str>>());
}
