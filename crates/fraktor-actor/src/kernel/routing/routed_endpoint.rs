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

use spin::Mutex;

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
use crate::kernel::sync::Arc;

/// Returns whether `message` must be delivered to the router head mailbox
/// instead of being routed to routees.
///
/// Mirrors Pekko v2.0.0 `RouterConfig.isManagementMessage`: only
/// `AutoReceivedMessage` (`PoisonPill`, `Kill`, `Identify`, `Terminated`,
/// `AddressTerminated`, `ActorSelectionMessage`) and router management messages
/// (`GetRoutees`, `AddRoutee`, `RemoveRoutee`, `AdjustPoolSize`) are delivered
/// to the head. `ReceiveTimeout` and `NotInfluenceReceiveTimeout` are not
/// `AutoReceivedMessage` and therefore route to routees.
fn is_management_message(message: &Message) -> bool {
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

/// Endpoint of a routed actor handle that bypasses the head mailbox for normal
/// messages while still forwarding management messages to the router head.
///
/// Mirrors `org.apache.pekko.routing.RoutedActorCell.sendMessage`.
pub(crate) struct RoutedEndpoint {
  head_mailbox: Arc<Mailbox<ActorCell>>,
  router: Mutex<Router>,
  dead_letters: ActorRef,
}

impl RoutedEndpoint {
  /// Creates a new `RoutedEndpoint` backed by `head_mailbox`, `router`, and
  /// `dead_letters`.
  pub(crate) fn new(head_mailbox: Arc<Mailbox<ActorCell>>, router: Router, dead_letters: ActorRef) -> Self {
    Self { head_mailbox, router: Mutex::new(router), dead_letters }
  }

  /// Returns the mailbox of the router head actor.
  pub(crate) fn head_mailbox(&self) -> &Arc<Mailbox<ActorCell>> {
    &self.head_mailbox
  }

  /// Returns a snapshot of the router's current routees.
  pub(crate) fn routees(&self) -> Vec<Routee> {
    let guard = self.router.lock();
    guard.routees().to_vec()
  }

  /// Replaces the router's routees with `routees`.
  pub(crate) fn set_routees(&self, routees: Vec<Routee>) {
    let mut guard = self.router.lock();
    *guard = guard.with_routees(routees);
  }

  /// Appends `routee` to the router without deduplication.
  pub(crate) fn add_routee(&self, routee: Routee) {
    let mut guard = self.router.lock();
    *guard = guard.add_routee(routee);
  }

  /// Appends all `routees` to the router without deduplication.
  pub(crate) fn add_routees(&self, routees: Vec<Routee>) {
    let mut guard = self.router.lock();
    let mut combined = guard.routees().to_vec();
    combined.extend(routees);
    *guard = guard.with_routees(combined);
  }

  /// Removes all entries equal to `routee` from the router and returns whether
  /// no routees remain.
  pub(crate) fn remove_routee(&self, routee: &Routee) -> bool {
    let mut guard = self.router.lock();
    let updated = guard.remove_routee(routee);
    let empty = updated.routees().is_empty();
    *guard = updated;
    empty
  }

  /// Removes all entries matching any element of `to_remove` from the router.
  pub(crate) fn remove_routees(&self, to_remove: &[Routee]) {
    let mut guard = self.router.lock();
    let mut remaining = guard.routees().to_vec();
    remaining.retain(|candidate| !to_remove.iter().any(|target| target == candidate));
    *guard = guard.with_routees(remaining);
  }

  /// Routes `message` from `sender`, forwarding management messages (and all
  /// traffic after the head mailbox has closed) to `head_mailbox`, and routing
  /// normal messages directly after releasing the router lock.
  pub(crate) fn send_message(&self, recipient: &ActorRef, message: Message, sender: ActorRef) {
    if self.head_mailbox.is_closed() || is_management_message(&message) {
      if let Err(refused) = Mailbox::send(&self.head_mailbox, Envelope::without_recipient(message, sender)) {
        self.head_mailbox.route_refused(refused.with_recipient(recipient.clone()));
      }
      return;
    }
    let (target, unwrapped, forward_empty_to_dead_letters) = {
      let guard = self.router.lock();
      guard.select_delivery(message)
    };
    if target == Routee::NoRoutee && forward_empty_to_dead_letters {
      self.dead_letters.send_message(unwrapped, sender);
    } else {
      target.send(unwrapped, sender);
    }
  }
}
