// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Properties of the built-in primitive serializers of
// actor/src/main/scala/org/apache/pekko/serialization/PrimitiveSerializers.scala
// beyond the values that PrimitivesSerializationSpec names. Each property is
// a function that returns the inputs it rejects, and a deliberately broken
// serializer shows that the function rejects the defect it looks for.

use std::{any::type_name, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  bytes::{byte_iterator::ByteOrder, byte_string::ByteString, ByteBuffer},
  message::Message,
  serialization::{
    ByteBufferSerializer, DeserializeContext, NullSerializer, SerializableType, Serialization, SerializationError,
    SerializationErrorKind, SerializationExtension, SerializationSettings, SerializationSetup, Serializer,
    SerializerDetails, SerializerId,
  },
};

const BROKEN_LONG: SerializerId = SerializerId::new(9001);
const BROKEN_BOOLEAN: SerializerId = SerializerId::new(9002);
const BROKEN_INT: SerializerId = SerializerId::new(9003);
const TWO_PART_BYTES: [u8; 5] = [1, 2, 3, 4, 5];

// A mutant of LongSerializer whose byte-array form is big-endian.
struct BigEndianLong;

// A mutant of BooleanSerializer that reads every non-zero flag byte as true.
struct LenientBoolean;

// A mutant of IntSerializer whose byte-array form is big-endian.
struct BigEndianInt;

impl Serializer for BigEndianLong {
  fn identifier(&self) -> SerializerId {
    BROKEN_LONG
  }

  fn class_name(&self) -> &str {
    "example.BigEndianLong"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(message.downcast_ref::<i64>().unwrap().to_be_bytes().to_vec())
  }

  fn from_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(i64::from_be_bytes(*bytes.first_chunk::<8>().unwrap())))
  }

  fn as_byte_buffer(&self) -> Option<&dyn ByteBufferSerializer> {
    Some(self)
  }
}

impl ByteBufferSerializer for BigEndianLong {
  fn to_binary_into(&self, message: &Message, buffer: &mut ByteBuffer) -> Result<(), SerializationError> {
    buffer.put_i64(*message.downcast_ref::<i64>().unwrap()).map_err(SerializationError::from)
  }

  fn from_binary_buffer(
    &self,
    buffer: &mut ByteBuffer,
    _manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(buffer.get_i64()?))
  }
}

impl Serializer for BigEndianInt {
  fn identifier(&self) -> SerializerId {
    BROKEN_INT
  }

  fn class_name(&self) -> &str {
    "example.BigEndianInt"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(message.downcast_ref::<i32>().unwrap().to_be_bytes().to_vec())
  }

  fn from_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(i32::from_be_bytes(*bytes.first_chunk::<4>().unwrap())))
  }

  fn as_byte_buffer(&self) -> Option<&dyn ByteBufferSerializer> {
    Some(self)
  }
}

impl ByteBufferSerializer for BigEndianInt {
  fn to_binary_into(&self, message: &Message, buffer: &mut ByteBuffer) -> Result<(), SerializationError> {
    buffer.put_i32(*message.downcast_ref::<i32>().unwrap()).map_err(SerializationError::from)
  }

  fn from_binary_buffer(
    &self,
    buffer: &mut ByteBuffer,
    _manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(buffer.get_i32()?))
  }
}

impl Serializer for LenientBoolean {
  fn identifier(&self) -> SerializerId {
    BROKEN_BOOLEAN
  }

  fn class_name(&self) -> &str {
    "example.LenientBoolean"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(vec![u8::from(*message.downcast_ref::<bool>().unwrap())])
  }

  fn from_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(bytes[0] != 0))
  }

  fn as_byte_buffer(&self) -> Option<&dyn ByteBufferSerializer> {
    Some(self)
  }
}

impl ByteBufferSerializer for LenientBoolean {
  fn to_binary_into(&self, message: &Message, buffer: &mut ByteBuffer) -> Result<(), SerializationError> {
    buffer.put_u8(u8::from(*message.downcast_ref::<bool>().unwrap())).map_err(SerializationError::from)
  }

  fn from_binary_buffer(
    &self,
    buffer: &mut ByteBuffer,
    _manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(buffer.get_u8()? != 0))
  }
}

fn reference_system(name: &str) -> ActorSystem {
  system_with(name, ActorSystemSetup::empty())
}

fn system_with(name: &str, setup: ActorSystemSetup) -> ActorSystem {
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn mutant_system() -> ActorSystem {
  let setup = SerializationSetup::new(|_| {
    vec![
      SerializerDetails::new("broken-long", Arc::new(BigEndianLong), Vec::new()),
      SerializerDetails::new("broken-boolean", Arc::new(LenientBoolean), Vec::new()),
      SerializerDetails::new("broken-int", Arc::new(BigEndianInt), Vec::new()),
    ]
  });
  system_with("PrimitiveMutants", ActorSystemSetup::empty().with_setup(setup))
}

fn extension(system: &ActorSystem) -> Arc<Serialization> {
  system.extension(&SerializationExtension).expect("the library extension is loaded at startup")
}

// A fixed-seed linear congruential sequence that starts with the edge values.
fn samples() -> Vec<i64> {
  let mut state = 0x5EED_u64;
  let random = (0..512).map(|_| {
    state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
    i64::from_ne_bytes(state.to_ne_bytes())
  });
  [0, 1, -1, 0x0102_0304_0506_0708, i64::MIN, i64::MIN + 1, i64::MAX, i64::MAX - 1].into_iter().chain(random).collect()
}

fn read(serialization: &Serialization, id: SerializerId, bytes: &[u8]) -> Result<Message, SerializationError> {
  serialization.deserialize(bytes, id, "")
}

fn read_buffer(serialization: &Serialization, id: SerializerId, order: ByteOrder, bytes: &[u8]) -> Message {
  let mut buffer = ByteBuffer::allocate(bytes.len()).with_order(order);
  buffer.put_slice(bytes).unwrap();
  buffer.flip();
  serialization.deserialize_buffer(&mut buffer, id, "").unwrap()
}

fn write_buffer(serializer: &dyn Serializer, order: ByteOrder, message: &Message) -> Vec<u8> {
  let mut buffer = ByteBuffer::allocate(16).with_order(order);
  serializer.as_byte_buffer().unwrap().to_binary_into(message, &mut buffer).unwrap();
  buffer.flip();
  buffer.take_remaining().to_vec()
}

// The values whose array form is not Pekko's little-endian `Long` encoding, or
// whose array or buffer form, in either byte order, does not read back.
fn long_wire_violations(serialization: &Serialization, id: SerializerId) -> Vec<i64> {
  let serializer = serialization.serializer_by_identity(id).unwrap();
  samples()
    .into_iter()
    .filter(|&value| {
      let message = Message::new(value);
      let array = serializer.to_binary(&message).unwrap();
      let big = write_buffer(serializer.as_ref(), ByteOrder::BigEndian, &message);
      let little = write_buffer(serializer.as_ref(), ByteOrder::LittleEndian, &message);
      array != value.to_le_bytes()
        || big != value.to_be_bytes()
        || little != array
        || read(serialization, id, &array).unwrap().downcast_ref::<i64>() != Some(&value)
        || read_buffer(serialization, id, ByteOrder::BigEndian, &big).downcast_ref::<i64>() != Some(&value)
    })
    .collect()
}

// The edge values of `Int` followed by the low 32 bits of the `Long` samples.
fn int_samples() -> Vec<i32> {
  let low_bits =
    samples().into_iter().map(|value| i32::from_le_bytes(*value.to_le_bytes().first_chunk::<4>().unwrap()));
  [i32::MIN, i32::MIN + 1, i32::MAX, i32::MAX - 1].into_iter().chain(low_bits).collect()
}

// The `Int` counterpart of `long_wire_violations`.
fn int_wire_violations(serialization: &Serialization, id: SerializerId) -> Vec<i32> {
  let serializer = serialization.serializer_by_identity(id).unwrap();
  int_samples()
    .into_iter()
    .filter(|&value| {
      let message = Message::new(value);
      let array = serializer.to_binary(&message).unwrap();
      let big = write_buffer(serializer.as_ref(), ByteOrder::BigEndian, &message);
      array != value.to_le_bytes()
        || big != value.to_be_bytes()
        || write_buffer(serializer.as_ref(), ByteOrder::LittleEndian, &message) != array
        || read(serialization, id, &array).unwrap().downcast_ref::<i32>() != Some(&value)
        || read_buffer(serialization, id, ByteOrder::BigEndian, &big).downcast_ref::<i32>() != Some(&value)
    })
    .collect()
}

// The flag bytes that a reader does not handle as Pekko's BooleanSerializer
// does: 1 and 0 read as true and false, and any other byte fails with the
// byte printed as a signed JVM byte.
fn flag_byte_violations(serialization: &Serialization, id: SerializerId) -> Vec<u8> {
  (0..=u8::MAX)
    .filter(|&byte| {
      let expected = match byte {
        | 0 => Ok(false),
        | 1 => Ok(true),
        | other => Err(format!("Non boolean flag byte: {}", i8::from_ne_bytes([other]))),
      };
      let decoded = read(serialization, id, &[byte])
        .map(|message| *message.downcast_ref::<bool>().unwrap())
        .map_err(|error| error.message().to_owned());
      let mut buffer = ByteBuffer::allocate(1);
      buffer.put_u8(byte).unwrap();
      buffer.flip();
      let from_buffer = serialization
        .deserialize_buffer(&mut buffer, id, "")
        .map(|message| *message.downcast_ref::<bool>().unwrap())
        .map_err(|error| error.message().to_owned());
      decoded != expected || from_buffer != expected
    })
    .collect()
}

#[test]
fn reference_bindings_use_the_primitive_ids_and_names() {
  let serialization = extension(&reference_system("PrimitiveBindings"));
  let rows = [
    ("java.lang.String", 20, "StringSerializer"),
    ("org.apache.pekko.util.ByteString$ByteString1C", 21, "ByteStringSerializer"),
    ("org.apache.pekko.util.ByteString$ByteString1", 21, "ByteStringSerializer"),
    ("org.apache.pekko.util.ByteString$ByteString2", 21, "ByteStringSerializer"),
    ("org.apache.pekko.util.ByteString$ByteStrings", 21, "ByteStringSerializer"),
    ("java.lang.Long", 18, "LongSerializer"),
    ("scala.Long", 18, "LongSerializer"),
    ("java.lang.Integer", 19, "IntSerializer"),
    ("scala.Int", 19, "IntSerializer"),
    ("java.lang.Boolean", 35, "BooleanSerializer"),
    ("scala.Boolean", 35, "BooleanSerializer"),
  ];
  for (class, id, name) in rows {
    let ty = serialization.types().by_name(class).unwrap();
    let serializer = serialization.serializer_for(ty).unwrap();
    assert_eq!(serializer.identifier(), SerializerId::new(id), "{class}");
    assert_eq!(serializer.class_name(), format!("org.apache.pekko.serialization.{name}"), "{class}");
    assert!(!serializer.include_manifest(), "{class}");
    assert!(Arc::ptr_eq(&serializer, &serialization.serializer_by_identity(SerializerId::new(id)).unwrap()));
    assert!(serialization.bindings().iter().any(|(bound, _)| bound.name() == class), "{class}");
  }
}

#[test]
fn long_and_int_arrays_are_little_endian_and_buffers_follow_their_order() {
  let serialization = extension(&reference_system("PrimitiveWireFormat"));
  assert_eq!(long_wire_violations(&serialization, SerializerId::PRIMITIVE_LONG), Vec::<i64>::new());
  assert_eq!(int_wire_violations(&serialization, SerializerId::PRIMITIVE_INT), Vec::<i32>::new());

  // Negative control: a big-endian array form is rejected for every value
  // whose bytes are not the same in both orders, the edge values included.
  let mutants = extension(&mutant_system());
  let rejected = long_wire_violations(&mutants, BROKEN_LONG);
  for value in [1, 0x0102_0304_0506_0708, i64::MIN, i64::MIN + 1, i64::MAX, i64::MAX - 1] {
    assert!(rejected.contains(&value), "long {value}");
  }
  assert!(!rejected.contains(&0) && !rejected.contains(&-1));
  let rejected = int_wire_violations(&mutants, BROKEN_INT);
  for value in [1, 0x0506_0708, i32::MIN, i32::MIN + 1, i32::MAX, i32::MAX - 1] {
    assert!(rejected.contains(&value), "int {value}");
  }
  assert!(!rejected.contains(&0) && !rejected.contains(&-1));
}

#[test]
fn every_flag_byte_other_than_zero_and_one_is_rejected() {
  let serialization = extension(&reference_system("PrimitiveFlagBytes"));
  assert_eq!(flag_byte_violations(&serialization, SerializerId::PRIMITIVE_BOOLEAN), Vec::<u8>::new());

  // Negative control: a reader that takes any non-zero byte as true is rejected
  // for every byte from 2 to 255.
  let mutants = extension(&mutant_system());
  assert_eq!(flag_byte_violations(&mutants, BROKEN_BOOLEAN), (2..=u8::MAX).collect::<Vec<_>>());
}

#[test]
fn short_arrays_fail_and_trailing_bytes_are_ignored() {
  let serialization = extension(&reference_system("PrimitiveArrayLengths"));
  for (id, width) in
    [(SerializerId::PRIMITIVE_LONG, 8), (SerializerId::PRIMITIVE_INT, 4), (SerializerId::PRIMITIVE_BOOLEAN, 1)]
  {
    for length in 0..width {
      let error = read(&serialization, id, &vec![1_u8; length]).unwrap_err();
      assert_eq!(error.kind(), SerializationErrorKind::BufferUnderflow);
      assert_eq!(error.message(), format!("Index {} out of bounds for length {length}", width - 1));
    }
  }
  let mut bytes = 0x0102_0304_0506_0708_i64.to_le_bytes().to_vec();
  bytes.extend([0xff; 8]);
  let long = read(&serialization, SerializerId::PRIMITIVE_LONG, &bytes).unwrap();
  assert_eq!(long.downcast_ref::<i64>(), Some(&0x0102_0304_0506_0708));
  let int = read(&serialization, SerializerId::PRIMITIVE_INT, &bytes).unwrap();
  assert_eq!(int.downcast_ref::<i32>(), Some(&0x0506_0708));
  let flag = read(&serialization, SerializerId::PRIMITIVE_BOOLEAN, &[1, 0xff]).unwrap();
  assert_eq!(flag.downcast_ref::<bool>(), Some(&true));
}

// How a caller tells the failures of a write apart, by the kind alone.
fn failure_branch(error: &SerializationError) -> &'static str {
  match error.kind() {
    | SerializationErrorKind::ClassCast => "cast",
    | SerializationErrorKind::IllegalArgument => "argument",
    | SerializationErrorKind::BufferOverflow => "overflow",
    | _ => "other",
  }
}

// Pekko casts the payload of the Long, Int, String and ByteString serializers
// (`PrimitiveSerializers.scala:35`, `:76`, `:122`, `:140`), which throws
// `ClassCastException`, and rejects a non-boolean in BooleanSerializer with
// `IllegalArgumentException` (`:183`, `:200`).
#[test]
fn payloads_of_another_type_are_rejected_before_writing() {
  let serialization = extension(&reference_system("PrimitivePayloadTypes"));
  let expected = [(18, "cast"), (19, "cast"), (20, "cast"), (21, "cast"), (35, "argument"), (4, "argument")];
  for (id, branch) in expected {
    let serializer = serialization.serializer_by_identity(SerializerId::new(id)).unwrap();
    let error = serializer.to_binary(&Message::new(7_u16)).unwrap_err();
    assert_eq!(failure_branch(&error), branch, "{}", serializer.class_name());
    let mut buffer = ByteBuffer::allocate(16);
    let error = serializer.as_byte_buffer().unwrap().to_binary_into(&Message::new(7_u16), &mut buffer).unwrap_err();
    assert_eq!(failure_branch(&error), branch, "{}", serializer.class_name());
    assert_eq!(buffer.position(), 0, "{}", serializer.class_name());
  }
  let mut full = ByteBuffer::allocate(0);
  let long = serialization.serializer_by_identity(SerializerId::PRIMITIVE_LONG).unwrap();
  let overflow = long.as_byte_buffer().unwrap().to_binary_into(&Message::new(1_i64), &mut full).unwrap_err();
  assert_eq!(failure_branch(&overflow), "overflow");
  let cast = long.to_binary(&Message::new(String::from("1"))).unwrap_err();
  assert_eq!(cast.message(), format!("class [{}] cannot be cast to class [java.lang.Long]", type_name::<String>()));
}

#[test]
fn a_byte_string_fills_a_small_buffer_before_overflowing() {
  let serialization = extension(&reference_system("PrimitiveBufferOverflow"));
  let serializer = serialization.serializer_by_identity(SerializerId::PRIMITIVE_BYTESTRING).unwrap();
  let two_part = Message::new(ByteString::from_array(&[1, 2], 0, 2).concat(&ByteString::from_array(&[3, 4, 5], 0, 3)));
  for capacity in 0..=TWO_PART_BYTES.len() {
    let mut buffer = ByteBuffer::allocate(capacity);
    match serializer.as_byte_buffer().unwrap().to_binary_into(&two_part, &mut buffer) {
      | Ok(()) => assert_eq!(capacity, TWO_PART_BYTES.len()),
      | Err(error) => {
        assert!(capacity < TWO_PART_BYTES.len());
        assert_eq!(error.kind(), SerializationErrorKind::BufferOverflow, "capacity {capacity}");
      },
    }
    assert_eq!(buffer.position(), capacity);
    buffer.flip();
    assert_eq!(buffer.take_remaining(), &TWO_PART_BYTES[..capacity]);
  }
  // The other primitive writers transfer nothing when the value does not fit.
  for (id, message) in [(20, Message::new(String::from("hello"))), (18, Message::new(1_i64)), (19, Message::new(1_i32))]
  {
    let serializer = serialization.serializer_by_identity(SerializerId::new(id)).unwrap();
    let mut buffer = ByteBuffer::allocate(3);
    let error = serializer.as_byte_buffer().unwrap().to_binary_into(&message, &mut buffer).unwrap_err();
    assert_eq!(error.kind(), SerializationErrorKind::BufferOverflow);
    assert_eq!(buffer.position(), 0);
  }
}

// Inputs and the strings that Java's `new String(bytes, UTF_8)` gives for them,
// observed with JDK 26 (`String.decodeUTF8_UTF16`), which Pekko's
// StringSerializer calls (`PrimitiveSerializers.scala:119`, `:125`).
const JAVA_UTF8: [(&str, &str); 24] = [
  ("ff61e282", "\u{FFFD}a\u{FFFD}"),
  ("eda080", "\u{FFFD}"),
  ("eda080e282ac", "\u{FFFD}\u{20AC}"),
  ("e08080", "\u{FFFD}\u{FFFD}\u{FFFD}"),
  ("e0a080", "\u{800}"),
  ("c0af", "\u{FFFD}\u{FFFD}"),
  ("c280", "\u{80}"),
  ("c2", "\u{FFFD}"),
  ("c241", "\u{FFFD}A"),
  ("e282", "\u{FFFD}"),
  ("e241", "\u{FFFD}A"),
  ("e0", "\u{FFFD}"),
  ("f0", "\u{FFFD}"),
  ("f09080", "\u{FFFD}"),
  ("f0908041", "\u{FFFD}A"),
  ("f08080", "\u{FFFD}\u{FFFD}\u{FFFD}"),
  ("f4908080", "\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}"),
  ("f5808080", "\u{FFFD}\u{FFFD}\u{FFFD}\u{FFFD}"),
  ("f8", "\u{FFFD}"),
  ("80", "\u{FFFD}"),
  ("f0b0b041", "\u{FFFD}A"),
  ("edbfbf", "\u{FFFD}"),
  ("efbfbf", "\u{FFFF}"),
  ("f09f9880", "\u{1F600}"),
];

fn hex(text: &str) -> Vec<u8> {
  (0..text.len()).step_by(2).map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap()).collect()
}

// The inputs whose decoding by the string serializer, from bytes or from a
// buffer, differs from Java's.
fn java_utf8_violations(serialization: &Serialization) -> Vec<&'static str> {
  JAVA_UTF8
    .into_iter()
    .filter(|(input, expected)| {
      let bytes = hex(input);
      let text = read(serialization, SerializerId::PRIMITIVE_STRING, &bytes).unwrap();
      let from_buffer = read_buffer(serialization, SerializerId::PRIMITIVE_STRING, ByteOrder::LittleEndian, &bytes);
      text.downcast_ref::<String>().map(String::as_str) != Some(*expected)
        || from_buffer.downcast_ref::<String>().map(String::as_str) != Some(*expected)
    })
    .map(|(input, _)| input)
    .collect()
}

#[test]
fn malformed_utf8_reads_with_the_replacements_of_java() {
  let serialization = extension(&reference_system("PrimitiveUtf8"));
  assert_eq!(java_utf8_violations(&serialization), Vec::<&str>::new());

  // Negative control: Rust's own replacement rules differ from Java's for an
  // encoded surrogate, so the table rejects a reader that uses them.
  let lossy = JAVA_UTF8
    .into_iter()
    .filter(|(input, expected)| String::from_utf8_lossy(&hex(input)) != *expected)
    .map(|(input, _)| input)
    .collect::<Vec<_>>();
  assert!(lossy.contains(&"eda080") && lossy.contains(&"edbfbf"), "{lossy:?}");

  // Valid UTF-8 reads back unchanged.
  let mut state = 0x5EED_u32;
  for _ in 0..256 {
    let text = (0..16)
      .filter_map(|_| {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        char::from_u32(state % 0x11_0000)
      })
      .collect::<String>();
    let restored = read(&serialization, SerializerId::PRIMITIVE_STRING, text.as_bytes()).unwrap();
    assert_eq!(restored.downcast_ref::<String>(), Some(&text));
  }
}

// Scala's `Long.unbox` and `Int.unbox` read the null value as zero
// (`PrimitiveSerializers.scala:35`, `:41`, `:76`, `:81`). The String and
// ByteString serializers dereference it (`:122`, `:140-145`, `:149-151`) and
// BooleanSerializer rejects it as `Non boolean flag: null` (`:183`, `:200`).
#[test]
fn the_null_value_follows_the_unboxing_of_the_original() {
  let serialization = extension(&reference_system("PrimitiveNull"));
  let null = NullSerializer::null_message();
  for (id, zero) in [(18, vec![0_u8; 8]), (19, vec![0_u8; 4])] {
    let serializer = serialization.serializer_by_identity(SerializerId::new(id)).unwrap();
    assert_eq!(serializer.to_binary(&null).unwrap(), zero, "{}", serializer.class_name());
    let mut buffer = ByteBuffer::allocate(16);
    serializer.as_byte_buffer().unwrap().to_binary_into(&null, &mut buffer).unwrap();
    assert_eq!(buffer.position(), zero.len());
  }
  for (id, kind) in [
    (20, SerializationErrorKind::NullPointer),
    (21, SerializationErrorKind::NullPointer),
    (35, SerializationErrorKind::IllegalArgument),
  ] {
    let serializer = serialization.serializer_by_identity(SerializerId::new(id)).unwrap();
    let error = serializer.to_binary(&null).unwrap_err();
    assert_eq!(error.kind(), kind, "{}", serializer.class_name());
    let mut buffer = ByteBuffer::allocate(16);
    let error = serializer.as_byte_buffer().unwrap().to_binary_into(&null, &mut buffer).unwrap_err();
    assert_eq!(error.kind(), kind, "{}", serializer.class_name());
    assert_eq!(buffer.position(), 0);
  }
  let boolean = serialization.serializer_by_identity(SerializerId::PRIMITIVE_BOOLEAN).unwrap();
  assert_eq!(boolean.to_binary(&null).unwrap_err().message(), "Non boolean flag: null");
}

#[test]
fn a_primitive_binding_set_to_none_leaves_the_type_unbound() {
  let settings =
    SerializationSettings::default().with_binding("java.lang.Long", "none").with_binding("scala.Long", "none");
  let serialization = extension(&system_with("PrimitiveNone", ActorSystemSetup::empty().with_setup(settings)));
  let error = serialization.find_serializer_for(&Message::new(5_i64)).err().expect("no binding for i64");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
  assert!(serialization.serializer_by_identity(SerializerId::PRIMITIVE_LONG).is_some());
  assert!(serialization.find_serializer_for(&Message::new(5_i32)).is_ok());
}

// Design 2.3 of #1759 names `ByteString` by its abstract class as well as by
// its four representations. A binding of the abstract name reaches every
// representation, and the bindings of the representations come first, as
// Pekko orders a subclass before its superclass (`Serialization.scala:510-523`).
#[test]
fn the_abstract_byte_string_name_binds_every_representation() {
  const ABSTRACT: &str = "org.apache.pekko.util.ByteString";
  let message = Message::new(ByteString::from_string("hello"));
  let defaults = extension(&reference_system("AbstractByteStringName"));
  let abstract_type = defaults.types().by_name(ABSTRACT).expect("the abstract name is registered");
  let concrete = defaults.types().by_name("org.apache.pekko.util.ByteString$ByteString1C").unwrap();
  assert!(Arc::ptr_eq(&defaults.serializer_for(abstract_type).unwrap(), &defaults.serializer_for(concrete).unwrap()));

  let both = SerializationSettings::default().with_binding(ABSTRACT, "primitive-string");
  let both = extension(&system_with("AbstractAndConcrete", ActorSystemSetup::empty().with_setup(both)));
  assert_eq!(both.find_serializer_for(&message).unwrap().identifier(), SerializerId::PRIMITIVE_BYTESTRING);

  let mut only_abstract = SerializationSettings::default().with_binding(ABSTRACT, "primitive-string");
  for representation in ["ByteString1C", "ByteString1", "ByteString2", "ByteStrings"] {
    only_abstract = only_abstract.with_binding(&format!("{ABSTRACT}${representation}"), "none");
  }
  let only_abstract = extension(&system_with("AbstractOnly", ActorSystemSetup::empty().with_setup(only_abstract)));
  assert_eq!(only_abstract.find_serializer_for(&message).unwrap().identifier(), SerializerId::PRIMITIVE_STRING);
}
