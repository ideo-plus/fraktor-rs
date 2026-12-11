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

//! The minimal Artery connection of stage 1B (#2404): two systems complete their handshake over
//! control-stream bytes only, through `OutboundConnection` and `InboundConnection`, and then
//! exchange a user message.

use std::{
  cell::{Cell, RefCell},
  mem::take,
  rc::Rc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::address::Address;
use fraktor_remote_kernel::kernel::{
  connection::{ConnectionError, InboundConnection, OutboundConnection},
  control::{ControlCodec, ControlPayload, HandshakeReq, HandshakeRsp, ProtoWriter, UniqueAddress},
  envelope::{EnvelopeError, EnvelopeHeader, HeaderRef},
  framing::FramingError,
  handshake::{
    ArteryAssociation, AssociationState, HandshakeMessage, HandshakeOutlet, HandshakeSettings, OutboundItem,
  },
};
use fraktor_remote_kernel_domain::{
  envelope_header::{ControlManifest, EnvelopeHeaderError, FixedHeader},
  framing::{FrameLengthError, FrameLimits, StreamId, TcpMagic},
  handshake::HandshakePhase,
};
use fraktor_remote_port::{RemoteClockPort, RemoteSerializerPort, RemoteTimerPort, RemoteTransportPort, TimerKey};

/// The bytes one system wrote to its outbound connection.
#[derive(Clone, Default)]
struct Socket {
  bytes: Rc<RefCell<Vec<u8>>>,
  closed: Rc<Cell<bool>>,
}

impl Socket {
  fn drain(&self) -> Vec<u8> {
    take(&mut *self.bytes.borrow_mut())
  }
}

impl RemoteTransportPort for Socket {
  fn write(&mut self, bytes: &[u8]) {
    self.bytes.borrow_mut().extend_from_slice(bytes);
  }

  fn close(&mut self) {
    self.closed.set(true);
  }
}

/// Strings with serializer `99` and the supplied manifest.
struct Strings<'a>(&'a str);

impl RemoteSerializerPort<String> for Strings<'_> {
  fn identifier(&self, _message: &String) -> u32 {
    99
  }

  fn manifest<'a>(&'a self, _message: &'a String) -> &'a str {
    self.0
  }

  fn serialize(&self, message: &String, write: &mut dyn FnMut(&[u8])) {
    write(message.as_bytes());
  }

  fn deserialize(&self, serializer: u32, manifest: &str, bytes: &[u8]) -> Option<String> {
    (serializer == 99 && manifest == self.0).then(|| String::from_utf8(bytes.to_vec()).ok()).flatten()
  }
}

struct NoTimers;

impl RemoteTimerPort for NoTimers {
  fn schedule_once(&mut self, _key: TimerKey, _delay: Duration) {}

  fn schedule_with_fixed_delay(&mut self, _key: TimerKey, _interval: Duration) {}

  fn cancel(&mut self, _key: TimerKey) {}
}

struct Epoch;

impl RemoteClockPort for Epoch {
  fn now_nanos(&self) -> u64 {
    0
  }
}

type Outbound = OutboundConnection<String, Socket, Strings<'static>>;

/// One system: its association with the peer, its outbound socket, and its inbound connection.
struct System {
  association: ArteryAssociation<String, Outbound, NoTimers, Epoch>,
  socket: Socket,
  inbound: InboundConnection,
  delivered: Vec<String>,
  dropped: Vec<EnvelopeError>,
}

impl System {
  fn new(local: UniqueAddress, remote: Address) -> Self {
    let socket = Socket::default();
    let outbound = Outbound::new(socket.clone(), Strings("s"), TcpMagic::DEFAULT, StreamId::Control, local.uid());
    let association = ArteryAssociation::new(
      local,
      remote,
      HandshakeSettings::DEFAULT,
      AssociationState::new(),
      outbound,
      NoTimers,
      Epoch,
    );
    let inbound = InboundConnection::new(&[TcpMagic::DEFAULT, TcpMagic::LEGACY], FrameLimits::DEFAULT);
    Self { association, socket, inbound, delivered: Vec::new(), dropped: Vec::new() }
  }

  fn receive(&mut self, bytes: &[u8]) {
    let (delivered, dropped) = (&mut self.delivered, &mut self.dropped);
    self
      .inbound
      .receive(
        bytes,
        &mut self.association,
        |envelope| {
          let header = envelope.header();
          let HeaderRef::Literal(manifest) = &header.manifest else {
            panic!("a literal string manifest is required");
          };
          delivered.push(Strings("s").deserialize(header.serializer, manifest, envelope.payload()).expect("a string"));
        },
        |error| dropped.push(error),
      )
      .expect("well-formed framing");
  }
}

fn protobuf(encode: impl FnOnce(&mut ProtoWriter)) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  encode(&mut writer);
  writer.finish()
}

#[test]
fn protobuf_merges_split_handshake_messages_in_wire_order() {
  let address_begin = protobuf(|writer| {
    writer.bytes::<1>(b"pekko");
    writer.bytes::<2>(b"old");
  });
  let address_end = protobuf(|writer| {
    writer.bytes::<2>(b"a");
    writer.bytes::<3>(b"h");
    writer.varint::<4>(1001);
  });
  let from_begin = protobuf(|writer| {
    writer.bytes::<1>(&address_begin);
    writer.varint::<2>(99);
  });
  let from_end = protobuf(|writer| {
    writer.bytes::<1>(&address_end);
    writer.varint::<2>(1);
  });
  let from = UniqueAddress::new(Address::with_host_port("pekko", "a", "h", 1001), 1);
  let to = Address::with_host_port("pekko", "b", "i", 1002);
  let request = HandshakeReq::new(from.clone(), to.clone());
  let split_request = protobuf(|writer| {
    writer.bytes::<1>(&from_begin);
    writer.bytes::<2>(&UniqueAddress::encode_address(&to).expect("complete destination"));
    writer.bytes::<1>(&from_end);
  });
  let unsplit_request = request.encode().expect("complete request");
  ControlPayload::check(ControlManifest::HandshakeReq, &split_request).expect("required fields span both occurrences");
  assert_eq!(HandshakeReq::decode(&unsplit_request), Ok(request));
  assert_eq!(HandshakeReq::decode(&split_request), HandshakeReq::decode(&unsplit_request));

  let split_response = protobuf(|writer| {
    writer.bytes::<1>(&from_begin);
    writer.bytes::<1>(&from_end);
  });
  let response = HandshakeRsp::new(from);
  let unsplit_response = response.encode().expect("complete response");
  ControlPayload::check(ControlManifest::HandshakeRsp, &split_response).expect("required fields span both occurrences");
  assert_eq!(HandshakeRsp::decode(&unsplit_response), Ok(response));
  assert_eq!(HandshakeRsp::decode(&split_response), HandshakeRsp::decode(&unsplit_response));
}

#[test]
fn two_systems_complete_the_handshake_over_bytes() {
  let address_a = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let address_b = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let mut a = System::new(address_a.clone(), address_b.address().clone());
  let mut b = System::new(address_b.clone(), address_a.address().clone());

  a.association.pull();
  assert_eq!(a.association.phase(), HandshakePhase::Waiting);
  b.receive(&a.socket.drain());
  assert_eq!(b.association.state().peer_uid(), Some(address_a.uid()));

  a.receive(&b.socket.drain());
  assert_eq!(a.association.phase(), HandshakePhase::Completed);
  assert_eq!(a.association.state().peer_uid(), Some(address_b.uid()));

  for (index, message) in ["hello", "", "こんにちは"].into_iter().enumerate() {
    a.association.offer(message.to_owned()).expect("the lane takes the offer");
    a.association.pull();
    a.association.push_next();
    b.receive(&a.socket.drain());
    assert_eq!(b.delivered.len(), index + 1);
    assert_eq!(b.delivered[index], message);
  }
}

#[test]
fn messages_from_an_unknown_system_are_dropped() {
  let address_a = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let address_b = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let mut b = System::new(address_b, address_a.address().clone());
  let mut bytes = TcpMagic::DEFAULT.connection_header(StreamId::Control).to_vec();
  bytes.extend(ControlCodec::frame(99, "s", address_a.uid(), b"msg17").expect("a frame"));
  b.receive(&bytes);
  assert!(b.delivered.is_empty(), "no handshake completed with the sender");
}

#[test]
fn dispatches_the_complete_frame_before_rejecting_the_next_length() {
  let a = UniqueAddress::new(Address::with_host_port("pekko", "a", "h", 1), 1);
  let b = UniqueAddress::new(Address::with_host_port("pekko", "b", "i", 2), 2);
  let request = HandshakeMessage::Request(HandshakeReq::new(a.clone(), b.address().clone()));
  let frame = ControlCodec::encode(&request, a.uid()).expect("encodable handshake request");
  let invalid_length = (FrameLimits::DEFAULT.limit_for(StreamId::Control) + 1).to_le_bytes();

  // Pekko v2.0.0 ByteStringParser.scala:66-80 emits a frame before parsing the next one.
  for split in [true, false] {
    let mut system = System::new(b.clone(), a.address().clone());
    let mut bytes = TcpMagic::DEFAULT.connection_header(StreamId::Control).to_vec();
    bytes.extend_from_slice(&frame);
    if split {
      system.receive(&bytes);
      bytes.clear();
    }
    bytes.extend_from_slice(&invalid_length);
    let received = system.inbound.receive(
      &bytes,
      &mut system.association,
      |_| panic!("handshake is not a user message"),
      |error| panic!("the envelope decodes: {error:?}"),
    );
    assert_eq!(received, Err(ConnectionError::Framing(FramingError::FrameLength(FrameLengthError::TooLarge))));
    assert_eq!(system.association.state().peer_uid(), Some(a.uid()), "split={split}");
  }
}

fn literal_frame(length: usize) -> Vec<u8> {
  ControlCodec::frame(99, &"s".repeat(length), 1, b"msg").expect("a literal up to 65535 bytes is written")
}

#[test]
fn literal_lengths_are_read_as_signed_shorts() {
  // Pekko v2.0.0 EnvelopeBufferPool.scala:528-536 reads with getShort, 547-558 writes up to 65535.
  let readable = literal_frame(32_767);
  let (header, _) = EnvelopeHeader::decode(&readable[4..]).expect("32767 is the longest readable literal");
  assert_eq!(header.manifest, HeaderRef::Literal("s".repeat(32_767)));
  let negative = literal_frame(32_768);
  assert_eq!(negative[4 + 28 + 4..4 + 28 + 6], [0x00, 0x80], "two empty literals, then the length");
  assert_eq!(EnvelopeHeader::decode(&negative[4..]), Err(EnvelopeError::InvalidLiteral));
}

#[test]
fn an_undecodable_envelope_is_dropped_and_the_next_frame_is_read() {
  // Pekko v2.0.0 Codecs.scala:420-425,560-564 drops the envelope that parseHeader rejects and pulls
  // the next one; only TcpFraming.scala:98,116,123-126 fails the connection.
  let a = UniqueAddress::new(Address::with_host_port("pekko", "sysA", "hostA", 1001), 1);
  let b = UniqueAddress::new(Address::with_host_port("pekko", "sysB", "hostB", 1002), 2);
  let user = |text: &str| ControlCodec::frame(99, "s", a.uid(), text.as_bytes()).expect("a frame");
  let mut future_version = user("future");
  future_version[4] = FixedHeader::HIGHEST_VERSION + 1;
  let negative_literal = literal_frame(32_768);
  // Codecs.scala:671-711: the Deserializer drops a control message it cannot restore.
  let not_utf8 = protobuf(|writer| {
    writer.bytes::<1>(b"\xff");
    writer.bytes::<2>(b"sysA");
    writer.bytes::<3>(b"hostA");
    writer.varint::<4>(1001);
  });
  let request = protobuf(|writer| {
    writer.bytes::<1>(&protobuf(|from| {
      from.bytes::<1>(&not_utf8);
      from.varint::<2>(a.uid());
    }));
    writer.bytes::<2>(&UniqueAddress::encode_address(b.address()).expect("a complete address"));
  });
  let unrestorable = ControlCodec::frame(17, "d", a.uid(), &request).expect("a frame");
  for (broken, error) in [
    (future_version, EnvelopeError::Header(EnvelopeHeaderError::UnsupportedVersion)),
    (negative_literal, EnvelopeError::InvalidLiteral),
    (unrestorable, EnvelopeError::InvalidControlPayload),
  ] {
    for split in [false, true] {
      let mut sender = System::new(a.clone(), b.address().clone());
      let mut receiver = System::new(b.clone(), a.address().clone());
      sender.association.pull();
      receiver.receive(&sender.socket.drain());
      let frames = [user("one"), broken.clone(), user("two")];
      if split {
        frames.iter().for_each(|frame| receiver.receive(frame));
      } else {
        receiver.receive(&frames.concat());
      }
      assert_eq!(receiver.delivered, ["one", "two"], "split={split}");
      assert_eq!(receiver.dropped, [error], "split={split}");
    }
  }
}

#[test]
fn control_messages_match_pekko_wire() {
  let a = UniqueAddress::new(Address::with_host_port("pekko", "a", "h", 1), 1);
  let b = UniqueAddress::new(Address::with_host_port("pekko", "b", "i", 2), 2);
  // Pekko v2.0.0 ArteryControlFormats.proto:28-36,78-91 defines the field keys and types.
  // ArteryMessageSerializer.scala:37-38,299-321 selects the manifest and message.
  let request =
    b"\x0a\x13\x0a\x0f\x0a\x05pekko\x12\x01a\x1a\x01h\x20\x01\x10\x01\x12\x0f\x0a\x05pekko\x12\x01b\x1a\x01i\x20\x02";
  let response = b"\x0a\x13\x0a\x0f\x0a\x05pekko\x12\x01b\x1a\x01i\x20\x02\x10\x02";
  for (message, manifest, expected, origin) in [
    (HandshakeMessage::Request(HandshakeReq::new(a, b.address().clone())), "d", request.as_slice(), 1),
    (HandshakeMessage::Response(HandshakeRsp::new(b)), "e", response.as_slice(), 2),
  ] {
    let encoded = ControlCodec::encode(&message, origin).expect("encodable handshake message");
    let envelope = &encoded[4..];
    assert_eq!(encoded[..4], (envelope.len() as u32).to_le_bytes());
    let (header, offset) = EnvelopeHeader::decode(envelope).expect("control header");
    assert_eq!(header.origin_uid, origin);
    assert_eq!(header.serializer, 17);
    assert_eq!(header.manifest, HeaderRef::Literal(manifest.to_owned()));
    assert_eq!(&envelope[offset..], expected);
  }
}

#[test]
fn control_messages_require_remote_endpoints() {
  let known = UniqueAddress::new(Address::with_host_port("pekko", "a", "h", 1), 1);
  let local = Address::new("pekko", "b");
  let missing_port = Address::with_optional_host_port("pekko", "b", Some("i"), None);
  let missing_host = Address::with_optional_host_port("pekko", "b", None, Some(2));

  // Pekko v2.0.0 ArteryMessageSerializer.scala:326-336 requires both host and port.
  for message in [
    HandshakeMessage::Request(HandshakeReq::new(UniqueAddress::new(local, 2), known.address().clone())),
    HandshakeMessage::Request(HandshakeReq::new(known.clone(), missing_port)),
    HandshakeMessage::Response(HandshakeRsp::new(UniqueAddress::new(missing_host, 2))),
  ] {
    assert_eq!(ControlCodec::encode(&message, 1), Err(EnvelopeError::InvalidControlPayload));
  }
}

#[test]
fn outbound_closes_on_an_unencodable_manifest() {
  let long_manifest = "a".repeat(usize::from(u16::MAX) + 1);
  for manifest in ["é", long_manifest.as_str()] {
    let socket = Socket::default();
    let mut connection =
      OutboundConnection::new(socket.clone(), Strings(manifest), TcpMagic::DEFAULT, StreamId::Ordinary, 1);
    connection.push(OutboundItem::User("hello".to_owned()));
    assert!(socket.closed.get());
    assert!(connection.is_closed());
    assert!(socket.drain().is_empty());
  }
}
