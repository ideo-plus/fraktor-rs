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

//! One field of a Protobuf message.

use super::{ProtoKey, Varint, WireType};

/// A field read from a Protobuf message: its key and where its value lies.
///
/// A varint value is kept in `value`; a length-delimited value occupies
/// `bytes[value_start..value_end]`. `next` is the start of the following field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtoField {
  /// The field key.
  pub key: ProtoKey,
  /// The varint value, or the length of a length-delimited value.
  pub value: u64,
  /// The first byte of a length-delimited or fixed-width value.
  pub value_start: usize,
  /// The index just past the value.
  pub value_end: usize,
}

impl ProtoField {
  /// Reads the field starting at `start`; `None` when the key or the value is malformed or
  /// runs past the end of `bytes`.
  #[must_use]
  pub fn read(bytes: &[u8], start: usize) -> Option<Self> {
    match Varint::decode(bytes, start) {
      | Some(key_read) => match ProtoKey::decode(key_read.value) {
        | Some(key) => Self::value(bytes, key, key_read.next),
        | None => None,
      },
      | None => None,
    }
  }

  fn value(bytes: &[u8], key: ProtoKey, after_key: usize) -> Option<Self> {
    match key.wire_type() {
      | WireType::Varint => match Varint::decode(bytes, after_key) {
        | Some(value) => Some(Self { key, value: value.value, value_start: after_key, value_end: value.next }),
        | None => None,
      },
      | WireType::LengthDelimited => match Varint::decode(bytes, after_key) {
        | Some(length) => Self::delimited(bytes, key, length.value, length.next),
        | None => None,
      },
      | WireType::Fixed64 => Self::fixed(bytes, key, after_key, 8),
      | WireType::Fixed32 => Self::fixed(bytes, key, after_key, 4),
    }
  }

  fn delimited(bytes: &[u8], key: ProtoKey, length: u64, start: usize) -> Option<Self> {
    if length > (bytes.len() - start) as u64 {
      return None;
    }
    let end = start + length as usize;
    Some(Self { key, value: length, value_start: start, value_end: end })
  }

  fn fixed(bytes: &[u8], key: ProtoKey, start: usize, width: usize) -> Option<Self> {
    if bytes.len() - start < width {
      return None;
    }
    Some(Self { key, value: width as u64, value_start: start, value_end: start + width })
  }
}
