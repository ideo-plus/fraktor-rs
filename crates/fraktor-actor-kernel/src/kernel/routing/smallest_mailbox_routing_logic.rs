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

//! Routing logic that prefers the non-suspended routee with the fewest queued
//! messages.

use crate::kernel::message::Message;
use crate::kernel::routing::{RandomRoutingLogic, Routee, RoutingLogic};

#[cfg(test)]
#[path = "smallest_mailbox_routing_logic_test.rs"]
mod tests;

const FALLBACK_SEED: u64 = 0x9E37_79B9_7F4A_7C15;

/// Routing logic that selects the non-suspended routee with the smallest
/// mailbox using a worst-case two-pass scan.
///
/// Mirrors `org.apache.pekko.routing.SmallestMailboxRoutingLogic`. Pass 1
/// looks for an idle routee with an empty mailbox (score `0`, returned
/// immediately) without counting queue depth. Pass 2 inspects exact queue
/// counts for non-empty mailboxes. If the winning candidate is already
/// terminated, a random routee is chosen from the full slice instead.
#[derive(Debug)]
pub struct SmallestMailboxRoutingLogic {
  fallback: RandomRoutingLogic,
}

impl SmallestMailboxRoutingLogic {
  /// Creates a new `SmallestMailboxRoutingLogic`.
  #[must_use]
  pub const fn new() -> Self {
    Self { fallback: RandomRoutingLogic::with_seed(FALLBACK_SEED) }
  }

  fn select_next(&self, message: &Message, targets: &[Routee]) -> Routee {
    if targets.is_empty() {
      return Routee::NoRoutee;
    }

    let mut proposed_target = Routee::NoRoutee;
    let mut current_score = i64::MAX;

    for deep in [false, true] {
      for target in targets {
        let new_score = score_routee(target, deep);
        if new_score == 0 {
          return target.clone();
        }
        if new_score >= 0 && new_score < current_score {
          proposed_target = target.clone();
          current_score = new_score;
        }
      }
    }

    if is_terminated(&proposed_target) {
      self.fallback.select(message, targets)
    } else {
      proposed_target
    }
  }
}

impl Default for SmallestMailboxRoutingLogic {
  fn default() -> Self {
    Self::new()
  }
}

impl RoutingLogic for SmallestMailboxRoutingLogic {
  fn select(&self, message: &Message, routees: &[Routee]) -> Routee {
    if routees.is_empty() {
      Routee::NoRoutee
    } else {
      self.select_next(message, routees)
    }
  }
}

fn score_routee(target: &Routee, deep: bool) -> i64 {
  if is_suspended(target) {
    i64::MAX - 1
  } else {
    let processing = i64::from(is_processing_message(target));
    let queued = if !has_messages(target) {
      0
    } else {
      let count = if deep { number_of_messages(target) } else { 0 };
      if count > 0 {
        count
      } else {
        i64::MAX - 3
      }
    };
    processing.saturating_add(queued)
  }
}

fn is_terminated(routee: &Routee) -> bool {
  match routee {
    | Routee::ActorRef(actor_ref) => actor_ref.mailbox_is_closed(),
    | Routee::ActorSelection(_) | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => false,
  }
}

fn is_suspended(routee: &Routee) -> bool {
  match routee {
    | Routee::ActorRef(actor_ref) => actor_ref.is_mailbox_suspended() || actor_ref.mailbox_is_closed(),
    | Routee::ActorSelection(_) | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => false,
  }
}

fn is_processing_message(routee: &Routee) -> bool {
  match routee {
    | Routee::ActorRef(actor_ref) => actor_ref.is_processing_message(),
    | Routee::ActorSelection(_) | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => false,
  }
}

fn has_messages(routee: &Routee) -> bool {
  match routee {
    | Routee::ActorRef(actor_ref) => actor_ref.has_mailbox_messages(),
    | Routee::ActorSelection(_) | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => false,
  }
}

fn number_of_messages(routee: &Routee) -> i64 {
  match routee {
    | Routee::ActorRef(actor_ref) => i64::try_from(actor_ref.mailbox_message_count()).unwrap_or(i64::MAX - 3),
    | Routee::ActorSelection(_) | Routee::Several(_) | Routee::Custom(_) | Routee::NoRoutee => 0,
  }
}
