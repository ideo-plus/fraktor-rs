// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The serialization of a null value.

use alloc::vec::Vec;

use crate::kernel::message::Message;

use super::{DeserializeContext, SerializableType, SerializationError, Serializer, SerializerId};

/// The serializer for the unit payload representing Pekko's null value.
pub struct NullSerializer;

impl Serializer for NullSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::NULL
  }

  fn class_name(&self) -> &str {
    "org.apache.pekko.serialization.NullSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Vec::new())
  }

  fn from_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(()))
  }
}
