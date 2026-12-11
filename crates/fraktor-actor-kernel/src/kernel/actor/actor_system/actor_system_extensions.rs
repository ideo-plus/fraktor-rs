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

use alloc::{
  boxed::Box,
  collections::{btree_map::Entry, BTreeMap},
};
use core::{
  any::{Any, TypeId},
  mem,
};

use fraktor_actor_port::sync::LockFactory;
use spin::Once;

use crate::kernel::actor::actor_system::coordinated_shutdown::{CoordinatedShutdown, CoordinatedShutdownId};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::extension::{
  ExtensionEntry, ExtensionError, ExtensionId, ExtensionStartup, LibraryExtension,
};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};

struct ActorSystemExtensions {
  entries: LockCell<BTreeMap<TypeId, ExtensionEntry>>,
  adapter: AdapterSlot,
}

type AdapterSlot = Once<Box<dyn Any + Send + Sync>>;

// The library_extension! macro links register_extension even in a binary
// that creates no actor system. The concrete lock and its execution host
// enter through the registry constructed by a running system.
pub(super) trait ExtensionRegistry: Send + Sync {
  fn get(&self, key: TypeId) -> Option<ExtensionEntry>;
  fn access(&self, key: TypeId) -> Option<ExtensionEntry>;
  fn reserve(&self, key: TypeId, pending: &ExtensionEntry) -> Option<ExtensionEntry>;
  fn publish(&self, key: TypeId, entry: &ExtensionEntry) -> ExtensionEntry;
  fn adapter(&self) -> &AdapterSlot;
}

pub(super) enum ExtensionAccess {
  Owner(Arc<dyn ExtensionRegistry>),
  Adapter { extensions: Weak<dyn ExtensionRegistry>, instance: Box<dyn Any + Send + Sync> },
}

impl ExtensionAccess {
  pub(super) fn owned() -> Self {
    let registry: Box<dyn ExtensionRegistry> = Box::new(ActorSystemExtensions {
      entries: LockCell::new(SpinLockFactory.new_lock(), "ActorSystem::extensions", BTreeMap::new()),
      adapter: Once::new(),
    });
    Self::Owner(Arc::from(registry))
  }

  fn registry(&self) -> Option<Arc<dyn ExtensionRegistry>> {
    match self {
      | Self::Owner(extensions) => Some(Arc::clone(extensions)),
      | Self::Adapter { extensions, .. } => extensions.upgrade(),
    }
  }
}

impl ExtensionRegistry for ActorSystemExtensions {
  fn get(&self, key: TypeId) -> Option<ExtensionEntry> {
    self.entries.with(|entries| entries.get(&key).cloned())
  }

  fn access(&self, key: TypeId) -> Option<ExtensionEntry> {
    self.entries.with(|entries| entries.get_mut(&key).map(ExtensionEntry::accessed))
  }

  fn reserve(&self, key: TypeId, pending: &ExtensionEntry) -> Option<ExtensionEntry> {
    self.entries.with(|entries| match entries.entry(key) {
      | Entry::Occupied(mut entry) => Some(entry.get_mut().accessed()),
      | Entry::Vacant(slot) => {
        slot.insert(pending.clone());
        None
      },
    })
  }

  fn publish(&self, key: TypeId, entry: &ExtensionEntry) -> ExtensionEntry {
    let (stored, displaced) = self.entries.with(|entries| {
      let slot = entries.entry(key).or_insert(ExtensionEntry::Creating(None));
      let displaced = matches!(slot, ExtensionEntry::Creating(_)).then(|| mem::replace(slot, entry.clone()));
      (slot.clone(), displaced)
    });
    drop(displaced);
    stored
  }

  fn adapter(&self) -> &AdapterSlot {
    &self.adapter
  }
}

impl dyn ExtensionRegistry {
  fn lookup<E: ExtensionId>(&self) -> Result<Arc<E::Ext>, ExtensionError> {
    self.access(TypeId::of::<E>()).map_or_else(|| Err(ExtensionError::not_registered()), Self::result::<E>)
  }

  fn record<E: ExtensionId>(&self, result: Result<E::Ext, ExtensionError>) -> Result<Arc<E::Ext>, ExtensionError> {
    let entry = match result {
      | Ok(extension) => ExtensionEntry::Created(Arc::from(Box::new(extension) as Box<dyn Any + Send + Sync>)),
      | Err(error) => ExtensionEntry::Failed(error),
    };
    Self::result::<E>(self.publish(TypeId::of::<E>(), &entry))
  }

  fn result<E: ExtensionId>(entry: ExtensionEntry) -> Result<Arc<E::Ext>, ExtensionError> {
    match entry {
      | ExtensionEntry::Created(extension) => {
        Ok(extension.downcast::<E::Ext>().expect("the registry stores the type the id created"))
      },
      | ExtensionEntry::Failed(error) => Err(error),
      | ExtensionEntry::Creating(_) => Err(ExtensionError::in_progress()),
    }
  }
}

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
  /// for its own id — fails with an in-progress error unless the id supplies
  /// a re-entry failure to keep. If a creation panics, the panic propagates
  /// and the id stays marked as being created until a later request observes it.
  pub fn register_extension<E: ExtensionId>(&mut self, id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    let extensions = self.extensions.registry().ok_or_else(ExtensionError::not_registered)?;
    let pending = ExtensionEntry::Creating(id.fail_on_creation_access());
    if let Some(entry) = extensions.reserve(TypeId::of::<E>(), &pending) {
      return <dyn ExtensionRegistry>::result::<E>(entry);
    }
    // A panic in create_extension propagates with the `Creating` marker
    // left in place, as documented: the kernel has no way to catch it.
    extensions.record::<E>(id.create_extension(self))
  }

  /// Returns the extension of `id` when it has been created in this
  /// system, without creating it.
  ///
  /// Mirrors `ActorSystem.extension`, which only looks up: an id that was
  /// never registered fails, a creation that failed returns its kept
  /// failure, and a creation still in progress returns its re-entry or
  /// in-progress error.
  pub fn extension<E: ExtensionId>(&self, _id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    self.extensions.registry().ok_or_else(ExtensionError::not_registered)?.lookup::<E>()
  }

  pub(crate) fn extension_creation_failure<E: ExtensionId>(&self, _id: &E) -> Option<ExtensionError> {
    match self.extensions.registry()?.get(TypeId::of::<E>())? {
      | ExtensionEntry::Failed(error) => Some(error),
      | _ => None,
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
    self
      .extensions
      .registry()
      .is_some_and(|extensions| matches!(extensions.get(TypeId::of::<E>()), Some(ExtensionEntry::Created(_))))
  }

  pub(super) fn coordinated_shutdown(&self) -> Option<Arc<CoordinatedShutdown>> {
    let extensions = self.extensions.registry()?;
    // Each candidate initializes only its own tasks. Publishing a ready
    // coordinator lets terminate race with registration without bypassing
    // coordinated shutdown or waiting for another caller.
    extensions
      .lookup::<CoordinatedShutdownId>()
      .or_else(|_| extensions.record::<CoordinatedShutdownId>(Ok(CoordinatedShutdownId::create(self))))
      .ok()
  }

  /// Gets or installs the typed adapter for this system.
  ///
  /// Concurrent callers wait for one initializer and get its adapter.
  /// The typed crate supplies `create` to assemble the adapter from existing
  /// handles. It must only wrap those handles: driving the executor may run
  /// callbacks that re-enter this conversion while initialization is pending.
  ///
  /// # Panics
  ///
  /// Panics if the caller uses a different adapter type for the same system.
  #[doc(hidden)]
  pub fn cached_adapter<A: Any + Send + Sync>(&self, create: impl FnOnce(Self) -> A) -> Arc<A> {
    let extensions = match &self.extensions {
      | ExtensionAccess::Owner(extensions) => extensions,
      | ExtensionAccess::Adapter { instance, .. } => {
        return instance
          .downcast_ref::<Weak<A>>()
          .expect("the system already has an adapter of another type")
          .upgrade()
          .expect("the adapter is alive while its system is borrowed");
      },
    };
    let stored = extensions.adapter().call_once(|| {
      let adapter = Arc::new_cyclic(|this| {
        let access =
          ExtensionAccess::Adapter { extensions: Arc::downgrade(extensions), instance: Box::new(this.clone()) };
        create(self.adapter_view(access))
      });
      Box::new(adapter)
    });
    stored.downcast_ref::<Arc<A>>().expect("the system already has an adapter of another type").clone()
  }
}
