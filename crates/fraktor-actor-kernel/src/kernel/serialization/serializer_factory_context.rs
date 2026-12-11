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

//! The actor system and type registry available during construction.

use crate::kernel::actor::actor_system::ActorSystem;

use super::SerializableTypes;

/// The resources a factory can use while constructing a serializer.
pub struct SerializerFactoryContext<'a> {
  pub(super) system: &'a mut ActorSystem,
  pub(super) types: &'a mut SerializableTypes,
}

impl SerializerFactoryContext<'_> {
  /// Borrows the starting actor system.
  pub fn system(&mut self) -> &mut ActorSystem {
    self.system
  }

  /// Borrows the type registry so a factory can declare its message types.
  pub fn types(&mut self) -> &mut SerializableTypes {
    self.types
  }
}
