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

//! Delivers each system's event stream to its test filter registry.

use std::mem;
use std::sync::{Arc, Mutex, Weak};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};
use fraktor_actor_kernel::kernel::actor::logging::LogEvent;
use fraktor_actor_kernel::kernel::actor::{DeadLetter, UnhandledMessage};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use super::EventSinkRegistry;

/// Ensures the system has one listener even when several intercepts share it.
pub(crate) fn install_listener(system: &mut ActorSystem, registry: &Arc<EventSinkRegistry>) {
  if system.is_terminated() {
    return;
  }
  let listener = system.register_extension(&EventFilterListenerId).expect("install the event filter listener");
  let mut target = listener.registry.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  let replaced = mem::replace(&mut *target, Arc::downgrade(registry));
  drop(target);
  drop(replaced);
}

struct EventFilterListenerId;

struct EventFilterListener {
  registry: Arc<Mutex<Weak<EventSinkRegistry>>>,
}

impl Extension for EventFilterListener {}

impl ExtensionId for EventFilterListenerId {
  type Ext = EventFilterListener;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<Self::Ext, ExtensionError> {
    let registry = Arc::new(Mutex::new(Weak::<EventSinkRegistry>::new()));
    let target = Arc::downgrade(&registry);
    let local_dead_letters = system.dead_letters();
    let system_uid = system.uid();
    let listener = system.function_ref("TestkitDeadLetterListener", move |_: Option<&ActorRef>, message: Message| {
      let Some(target) = target.upgrade() else { return };
      let registry = target.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).upgrade();
      if let Some(registry) = registry {
        registry.receive_event(system_uid, &message, &local_dead_letters);
      }
    });
    let stream = system.event_stream();
    stream.subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>());
    stream.subscribe(Some(listener.clone()), EventClass::of::<UnhandledMessage>());
    stream.subscribe(Some(listener), EventClass::of::<dyn LogEvent>());
    Ok(EventFilterListener { registry })
  }
}
