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

//! The entries of an actor system that register and look up extensions.

use core::any::{Any, TypeId};

use crate::kernel::actor_system::actor_system_value::ActorSystem;
use crate::kernel::extension::{ExtensionEntry, ExtensionError, ExtensionId};
use crate::kernel::sync::Arc;

impl ActorSystem {
  /// Creates the extension of `id` in this system, or returns the instance
  /// an earlier registration created.
  ///
  /// Mirrors `ExtensionId.apply` and `ActorSystem.registerExtension`: the
  /// first request for an id type creates the extension, and every later
  /// request returns that same instance. A creation failure is kept and
  /// returned to later requests instead of being retried, as Pekko keeps
  /// the `Throwable` a creation raised. A request that arrives while the
  /// extension is being created — including one the creation itself makes
  /// for its own id — fails with an in-progress error. If a creation
  /// panics, the panic propagates and the id stays marked as being
  /// created, so later requests return the in-progress error rather than
  /// the panic's content; Pekko rethrows the kept exception there.
  pub fn register_extension<E: ExtensionId>(&mut self, id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    let key = TypeId::of::<E>();
    match self.extensions.get(&key) {
      | Some(ExtensionEntry::Created(erased)) => return Ok(Self::downcast_extension::<E>(erased)),
      | Some(ExtensionEntry::Failed(error)) => return Err(error.clone()),
      | Some(ExtensionEntry::Creating) => return Err(ExtensionError::in_progress()),
      | None => {},
    }
    self.extensions.insert(key, ExtensionEntry::Creating);
    // A panic in create_extension propagates with the `Creating` marker
    // left in place, as documented: the kernel has no way to catch it.
    match id.create_extension(self) {
      | Ok(extension) => {
        let erased: Arc<dyn Any + Send + Sync> = Arc::new(extension);
        self.extensions.insert(key, ExtensionEntry::Created(erased.clone()));
        Ok(Self::downcast_extension::<E>(&erased))
      },
      | Err(error) => {
        self.extensions.insert(key, ExtensionEntry::Failed(error.clone()));
        Err(error)
      },
    }
  }

  /// Returns the extension of `id` when it has been created in this
  /// system, without creating it.
  ///
  /// Mirrors `ActorSystem.extension`, which only looks up: an id that was
  /// never registered fails, a creation that failed returns its kept
  /// failure, and a creation still in progress returns an in-progress
  /// error.
  pub fn extension<E: ExtensionId>(&self, _id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    match self.extensions.get(&TypeId::of::<E>()) {
      | Some(ExtensionEntry::Created(erased)) => Ok(Self::downcast_extension::<E>(erased)),
      | Some(ExtensionEntry::Failed(error)) => Err(error.clone()),
      | Some(ExtensionEntry::Creating) => Err(ExtensionError::in_progress()),
      | None => Err(ExtensionError::not_registered()),
    }
  }

  /// Returns whether the extension of `id` has been created successfully
  /// in this system.
  ///
  /// Mirrors `ActorSystem.hasExtension` within the promise of its
  /// documentation: an id whose creation failed answers `false` here,
  /// where Pekko's `hasExtension` rethrows the kept failure. Use
  /// [`extension`](Self::extension) to see the failure itself.
  pub fn has_extension<E: ExtensionId>(&self, _id: &E) -> bool {
    matches!(self.extensions.get(&TypeId::of::<E>()), Some(ExtensionEntry::Created(_)))
  }

  /// Narrows a stored extension back to the type its id created. The
  /// registry only ever stores the value `create_extension` returned for
  /// the id type it is keyed under, so the narrowing cannot fail.
  fn downcast_extension<E: ExtensionId>(erased: &Arc<dyn Any + Send + Sync>) -> Arc<E::Ext> {
    erased.clone().downcast::<E::Ext>().expect("the registry stores the type the id created")
  }
}
