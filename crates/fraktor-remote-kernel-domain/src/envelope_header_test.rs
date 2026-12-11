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

use super::{
  ControlManifest, EnvelopeHeaderError, FixedHeader, HeaderTag, KeySet, LeWord, ProtoField, ProtoKey, Varint, WireType,
};

fn example() -> FixedHeader {
  FixedHeader {
    version: 0,
    flags: 0,
    actor_ref_table_version: 127,
    manifest_table_version: 255,
    origin_uid: 578_437_695_752_307_201,
    serializer: 258,
    sender_tag: HeaderTag::compressed(7),
    recipient_tag: 28,
    manifest_tag: 33,
  }
}

#[test]
fn fixed_header_layout_matches_the_wire() {
  // Pekko v2.0.0 EnvelopeBufferPool.scala:45-46,102-114,427-435,449-465 defines these offsets.
  let encoded = example().encode();
  assert_eq!(encoded, [0, 0, 127, 255, 1, 2, 3, 4, 5, 6, 7, 8, 2, 1, 0, 0, 7, 0, 0, 255, 28, 0, 0, 0, 33, 0, 0, 0]);
  assert_eq!(FixedHeader::decode(&encoded), Ok(example()));
}

#[test]
fn short_or_newer_headers_are_rejected() {
  let encoded = example().encode();
  assert_eq!(FixedHeader::decode(&encoded[..27]), Err(EnvelopeHeaderError::TooShort));
  let newer = FixedHeader { version: 1, ..example() }.encode();
  assert_eq!(FixedHeader::decode(&newer), Err(EnvelopeHeaderError::UnsupportedVersion));
  let negative = FixedHeader { version: 200, ..example() };
  assert_eq!(FixedHeader::decode(&negative.encode()), Ok(negative));
}

#[test]
fn tags_and_words() {
  assert!(HeaderTag::is_compressed(HeaderTag::compressed(65_535)));
  assert_eq!(HeaderTag::compressed_index(HeaderTag::compressed(8)), 8);
  assert!(!HeaderTag::is_compressed(28));
  for value in [0, 1, 0x1234_5678, u32::MAX] {
    assert_eq!(LeWord::decode(LeWord::encode(value)), value);
    assert_eq!(LeWord::encode(value), value.to_le_bytes());
  }
  assert!(FixedHeader { flags: 1, ..example() }.has_metadata());
}

#[test]
fn varints_round_trip_and_reject_malformed_input() {
  let mut out = [0_u8; 10];
  for value in [0_u64, 1, 127, 128, 300, u32::MAX as u64, u64::MAX] {
    let width = Varint::encode(value, &mut out);
    assert_eq!(Varint::decode(&out[..width], 0).map(|read| (read.value, read.next)), Some((value, width)));
  }
  assert_eq!(Varint::decode(&[0x80], 0), None);
  assert_eq!(Varint::decode(&[0xff; 10], 0), None);
  assert_eq!(Varint::decode(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02], 0), None);
}

#[test]
fn fields_and_required_keys() {
  let message = [10, 3, b'a', b'b', b'c', 16, 150, 1];
  let address = ProtoField::read(&message, 0).expect("address field");
  assert_eq!((address.key.field(), address.value_start, address.value_end), (1, 2, 5));
  let uid = ProtoField::read(&message, address.value_end).expect("uid field");
  assert_eq!((uid.key.wire_type(), uid.value, uid.value_end), (WireType::Varint, 150, 8));
  assert_eq!(ProtoField::read(&[10, 5, 1], 0), None);
  assert_eq!(ProtoField::read(&[0, 0], 0), None);
  let keys = KeySet::EMPTY.with(address.key).with(uid.key);
  assert!(keys.contains_all(KeySet::UNIQUE_ADDRESS));
  assert!(!KeySet::EMPTY.with(address.key).contains_all(KeySet::UNIQUE_ADDRESS));
  assert_eq!(ProtoKey::new(1, WireType::LengthDelimited).map(ProtoKey::raw), Some(10));
  for byte in *b"defghi" {
    assert_eq!(ControlManifest::from_byte(byte).map(ControlManifest::to_byte), Some(byte));
  }
  assert!(ControlManifest::HandshakeReq.has_destination());
}
