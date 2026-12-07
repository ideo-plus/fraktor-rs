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

//! Direct-routing endpoint attached to a routed actor reference.

use alloc::vec::Vec;

use portable_atomic::AtomicBool;

use crate::kernel::actor::ActorSelectionMessage;
use crate::kernel::actor::Identify;
use crate::kernel::actor::Kill;
use crate::kernel::actor::PoisonPill;
use crate::kernel::actor::Terminated;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::dispatch::Mailbox;
use crate::kernel::executor::ActorCell;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::routing::AddRoutee;
use crate::kernel::routing::AdjustPoolSize;
use crate::kernel::routing::GetRoutees;
use crate::kernel::routing::RemoveRoutee;
use crate::kernel::routing::Routee;
use crate::kernel::routing::Router;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "routed_endpoint_test.rs"]
mod tests;

/// Endpoint of a routed actor handle that bypasses the head mailbox for normal
/// messages while still forwarding management messages to the router head.
///
/// Mirrors `org.apache.pekko.routing.RoutedActorCell.sendMessage`. The
/// original swaps an immutable `Router` in a volatile field; the port
/// swaps an `Arc` of one under a lock held only for the swap, so the
/// routing logic and routees, which the user may write, are neither run
/// nor dropped while it is held.
pub(crate) struct RoutedEndpoint {
  head_mailbox: Arc<Mailbox<ActorCell>>,
  buffer_until_idle: AtomicBool,
  router: LockCell<Arc<Router>>,
  dead_letters: ActorRef,
}

impl RoutedEndpoint {
  /// Returns whether routing delivers a message to the head
  /// (`RouterConfig.isManagementMessage` in Pekko).
  pub(crate) fn is_management_message(message: &Message) -> bool {
    message.is::<PoisonPill>()
      || message.is::<Kill>()
      || message.is::<Identify>()
      || message.is::<Terminated>()
      || message.is::<ActorSelectionMessage>()
      || message.is::<GetRoutees>()
      || message.is::<AddRoutee>()
      || message.is::<RemoveRoutee>()
      || message.is::<AdjustPoolSize>()
  }

  /// Creates a new `RoutedEndpoint` backed by `head_mailbox`, `router`, and
  /// `dead_letters`.
  pub(crate) fn new(head_mailbox: Arc<Mailbox<ActorCell>>, router: Router, dead_letters: ActorRef) -> Self {
    let buffer_until_idle = AtomicBool::new(!head_mailbox.is_started());
    let router = LockCell::new(SpinLockFactory.new_lock(), "RoutedEndpoint::router", Arc::new(router));
    Self { head_mailbox, buffer_until_idle, router, dead_letters }
  }

  /// Returns the mailbox of the router head actor.
  pub(crate) const fn head_mailbox(&self) -> &Arc<Mailbox<ActorCell>> {
    &self.head_mailbox
  }

  /// Returns a snapshot of the router's current routees.
  pub(crate) fn routees(&self) -> Vec<Routee> {
    self.current().routees().to_vec()
  }

  /// Replaces the router's routees with `routees`.
  pub(crate) fn set_routees(&self, routees: Vec<Routee>) {
    let replaced = self.router.with(|router| {
      let updated = router.with_routees(routees);
      core::mem::replace(router, Arc::new(updated))
    });
    drop(replaced);
  }

  /// Appends `routee` to the router without deduplication.
  pub(crate) fn add_routee(&self, routee: Routee) {
    let replaced = self.router.with(|router| {
      let updated = router.add_routee(routee);
      core::mem::replace(router, Arc::new(updated))
    });
    drop(replaced);
  }

  /// Appends all `routees` to the router without deduplication.
  pub(crate) fn add_routees(&self, routees: Vec<Routee>) {
    let replaced = self.router.with(|router| {
      let mut combined = router.routees().to_vec();
      combined.extend(routees);
      let updated = router.with_routees(combined);
      core::mem::replace(router, Arc::new(updated))
    });
    drop(replaced);
  }

  /// Removes all entries equal to `routee` from the router and returns whether
  /// no routees remain.
  pub(crate) fn remove_routee(&self, routee: &Routee) -> bool {
    let (replaced, empty) = self.router.with(|router| {
      let updated = router.remove_routee(routee);
      let empty = updated.routees().is_empty();
      (core::mem::replace(router, Arc::new(updated)), empty)
    });
    drop(replaced);
    empty
  }

  /// Returns the router as it is now.
  fn current(&self) -> Arc<Router> {
    self.router.with(|router| Arc::clone(router))
  }

  /// Routes directly from now on when the head holds nothing it buffered
  /// before it was pointed.
  pub(crate) fn open_routing_if_empty(&self) {
    self.head_mailbox.open_routing_if_empty(&self.buffer_until_idle);
  }

  /// Queues traffic at the head while the router starts or after it stops.
  /// A running router sends management messages to the head and routes normal
  /// messages directly after releasing the router lock.
  pub(crate) fn send_message(&self, recipient: &ActorRef, message: Message, sender: ActorRef) {
    let envelope = Envelope::without_recipient(message, sender);
    let result = if Self::is_management_message(envelope.message()) {
      Mailbox::send(&self.head_mailbox, envelope).map(|()| None)
    } else {
      Mailbox::send_for_routing(&self.head_mailbox, &self.buffer_until_idle, envelope)
    };
    match result {
      | Ok(Some(envelope)) => {
        let (message, sender) = envelope.into_message();
        self.route_message(message, sender);
      },
      | Ok(None) => {},
      | Err(refused) => self.head_mailbox.route_refused(refused.with_recipient(recipient.clone())),
    }
  }

  /// Routes a normal message, including one buffered before the head started.
  pub(crate) fn route_message(&self, message: Message, sender: ActorRef) {
    let (target, unwrapped, forward_empty_to_dead_letters) = self.current().select_delivery(message);
    Router::deliver(target, unwrapped, sender, &self.dead_letters, forward_empty_to_dead_letters);
  }
}
