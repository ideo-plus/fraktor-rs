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

//! The typed inputs to serialization configuration.

use alloc::{string::String, vec, vec::Vec};

use crate::kernel::actor::setup::Setup;

use super::ByteArraySerializer;

/// Maps serializer aliases to factories and message type names to aliases.
#[derive(Clone, Debug)]
pub struct SerializationSettings {
  pub(super) serializers: Vec<(String, String)>,
  pub(super) bindings: Vec<(String, String)>,
}

impl SerializationSettings {
  /// Sets the factory name for a serializer alias.
  pub fn with_serializer(mut self, alias: &str, factory_name: &str) -> Self {
    Self::set(&mut self.serializers, alias, factory_name);
    self
  }

  /// Sets the serializer alias for a type name. The alias `"none"` removes the binding.
  pub fn with_binding(mut self, type_name: &str, alias: &str) -> Self {
    Self::set(&mut self.bindings, type_name, alias);
    self
  }

  fn set(entries: &mut Vec<(String, String)>, key: &str, value: &str) {
    if let Some((_, existing)) = entries.iter_mut().find(|(name, _)| name == key) {
      *existing = String::from(value);
    } else {
      entries.push((String::from(key), String::from(value)));
    }
  }
}

impl Default for SerializationSettings {
  fn default() -> Self {
    Self {
      serializers: vec![(String::from("bytes"), String::from(ByteArraySerializer::NAME))],
      bindings: vec![(String::from("[B"), String::from("bytes"))],
    }
  }
}

impl Setup for SerializationSettings {}
