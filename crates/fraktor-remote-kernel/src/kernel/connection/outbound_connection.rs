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

//! The outbound side of one Artery TCP connection (`ArteryTcpTransport.scala:184-192`).

use core::marker::PhantomData;

use alloc::{string::String, vec::Vec};

use fraktor_remote_kernel_domain::framing::{StreamId, TcpMagic};
use fraktor_remote_port::{RemoteSerializerPort, RemoteTransportPort};

use crate::kernel::{
  control::{ControlCodec, HandshakeRsp},
  handshake::{HandshakeMessage, HandshakeOutlet, OutboundItem},
};

/// Writes what an association pushes to one stream's connection: the connection header first,
/// then one framed envelope per handshake message or user message. A message that cannot be
/// encoded fails the stream, as a failed stage tears down its connection.
pub struct OutboundConnection<M, T, S> {
  transport: T,
  serializer: S,
  magic: TcpMagic,
  stream: StreamId,
  origin_uid: u64,
  opened: bool,
  closed: bool,
  messages: PhantomData<fn(M)>,
}

impl<M, T, S> OutboundConnection<M, T, S>
where
  T: RemoteTransportPort,
  S: RemoteSerializerPort<M>,
{
  /// A connection of `stream` that opens with `magic` and stamps envelopes with `origin_uid`.
  #[must_use]
  pub const fn new(transport: T, serializer: S, magic: TcpMagic, stream: StreamId, origin_uid: u64) -> Self {
    Self { transport, serializer, magic, stream, origin_uid, opened: false, closed: false, messages: PhantomData }
  }

  /// The transport.
  #[must_use]
  pub const fn transport(&self) -> &T {
    &self.transport
  }

  /// Whether a message could not be encoded and the connection was closed.
  #[must_use]
  pub const fn is_closed(&self) -> bool {
    self.closed
  }

  fn send(&mut self, frame: Option<Vec<u8>>) {
    if self.closed {
      return;
    }
    let Some(frame) = frame else {
      self.closed = true;
      self.transport.close();
      return;
    };
    if !self.opened {
      self.opened = true;
      self.transport.write(&self.magic.connection_header(self.stream));
    }
    self.transport.write(&frame);
  }

  fn user_frame(&self, message: &M) -> Option<Vec<u8>> {
    let mut payload = Vec::new();
    self.serializer.serialize(message, &mut |bytes| payload.extend_from_slice(bytes));
    let manifest = String::from(self.serializer.manifest(message));
    ControlCodec::frame(self.serializer.identifier(message), &manifest, self.origin_uid, &payload).ok()
  }
}

impl<M, T, S> HandshakeOutlet<M> for OutboundConnection<M, T, S>
where
  T: RemoteTransportPort,
  S: RemoteSerializerPort<M>,
{
  fn push(&mut self, item: OutboundItem<M>) {
    let frame = match item {
      | OutboundItem::HandshakeReq(request) => {
        ControlCodec::encode(&HandshakeMessage::Request(request), self.origin_uid).ok()
      },
      | OutboundItem::User(message) => self.user_frame(&message),
    };
    self.send(frame);
  }

  fn reply(&mut self, response: HandshakeRsp) {
    let frame = ControlCodec::encode(&HandshakeMessage::Response(response), self.origin_uid).ok();
    self.send(frame);
  }
}
