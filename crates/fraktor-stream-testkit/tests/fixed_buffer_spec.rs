// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../impl/FixedBufferSpec.scala` (#1888).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::buffer::{BufferFactory, FixedSizeBuffer, StreamBuffer};

#[test]
fn fixed_size_buffer_fifo_drop_head_drop_tail_and_clear() {
  for size in [1usize, 3, 4, 7, 8] {
    let mut buf = FixedSizeBuffer::<usize>::new(size).unwrap();
    assert!(buf.is_empty());
    assert!(!buf.is_full());
    assert_eq!(buf.used(), 0);
    assert_eq!(buf.capacity(), size);

    for i in 0..size {
      buf.enqueue(i).unwrap();
    }
    assert!(buf.is_full());
    assert!(buf.enqueue(999).is_err());
    assert_eq!(buf.peek(), Some(&0));

    buf.drop_tail();
    assert_eq!(buf.used(), size - 1);
    if size > 1 {
      buf.drop_head();
      assert_eq!(buf.used(), size - 2);
      assert_eq!(buf.peek(), Some(&1));
    }
    buf.clear();
    assert!(buf.is_empty());
  }
}

#[test]
fn modulo_fixed_size_buffer_handles_int_max_wrap_around_rebase() {
  let mut buf = FixedSizeBuffer::<u64>::new(5).unwrap();
  assert!(buf.is_modulo_fixed());
  let shift_multiple = (i32::MAX as u64) - ((i32::MAX as u64) % 5);
  buf.advance_indices_for_wrap_test(shift_multiple);
  buf.enqueue(100).unwrap();
  buf.enqueue(200).unwrap();
  buf.enqueue(300).unwrap();
  assert_eq!(buf.dequeue(), Some(100));
  assert_eq!(buf.dequeue(), Some(200));
  assert_eq!(buf.dequeue(), Some(300));
  assert!(buf.read_idx() < i32::MAX as u64);
}

#[test]
fn buffer_factory_selects_fixed_or_bounded_and_rejects_zero() {
  assert!(BufferFactory::create::<u32>(0, 128).is_err());
  assert!(BufferFactory::create::<u32>(16, 128).unwrap().is_power_of_two_fixed());
  assert!(BufferFactory::create::<u32>(15, 128).unwrap().is_modulo_fixed());
  assert!(BufferFactory::create::<u32>(256, 128).unwrap().is_bounded());
  assert!(BufferFactory::create::<u32>(256, 1_000_000_000).unwrap().is_power_of_two_fixed());
}
