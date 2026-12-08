// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The extensions of an actor system: creating them when the system starts,
//! registering them on request, and looking them up.

use core::any::{Any, TypeId};

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::extension::{
  ExtensionEntry, ExtensionError, ExtensionId, ExtensionStartup, LibraryExtension,
};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::Arc;

impl ActorSystem {
  /// Creates a running actor system as [`new`](Self::new) does, and then
  /// creates the extensions `startup` lists, the library column first.
  ///
  /// Mirrors a Pekko system whose configuration lists extensions in
  /// `pekko.extensions` and `pekko.library-extensions`. The extensions
  /// libraries registered with
  /// [`library_extension!`](crate::library_extension) come before both
  /// columns, as the `reference.conf` entries of the libraries are part
  /// of `pekko.library-extensions`.
  ///
  /// # Errors
  ///
  /// A failure to create any of the extensions, or to read the link-time
  /// registrations, fails the system's creation: the half-started system
  /// is terminated and the failure is returned.
  pub fn with_extensions(
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    startup: ExtensionStartup,
  ) -> Result<Self, ExtensionError> {
    let mut system = Self::start(name, boundary, ActorSystemSetup::empty(), None);
    let created = LibraryExtension::load_all_into(&mut system).and_then(|()| startup.run(&mut system));
    if let Err(error) = created {
      system.terminate();
      return Err(error);
    }
    Ok(system)
  }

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
