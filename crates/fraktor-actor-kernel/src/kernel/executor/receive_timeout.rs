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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Receive-timeout indexing, scheduling, cancellation, and firing for
//! [`SharedTables`].

use alloc::{collections::BTreeMap, string::String, vec::Vec};
use core::time::Duration;

use super::actor_cell::ActorCell;
use super::executor_value::{ActorKey, ExecutorState, SharedTables, ILLEGAL_ARGUMENT_CAUSE};
use crate::kernel::{
  actor::check_max_delay,
  actor::scheduler::wheel_deadline_rounded,
  actor::{Identify, NotInfluenceReceiveTimeoutTimerMsg, ReceiveTimeout, ReceiveTimeoutSetting, ReceiveTimeoutState},
  message::Message,
  sync::Arc,
};

/// Ordered index of scheduled receive timeouts by `(deadline, seq)`.
use core::any::TypeId;
pub(super) type ReceiveTimeoutIndex = BTreeMap<(Duration, u64), (ActorKey, u32)>;

/// The reverse of [`ReceiveTimeoutIndex`]: the row an actor stands in.
pub(super) type ReceiveTimeoutIndexed = BTreeMap<ActorKey, (Duration, u64)>;

impl ExecutorState {
  pub(super) fn sync_receive_timeout_index(&mut self, key: ActorKey) {
    if let Some((old_deadline, old_seq)) = self.receive_timeout_indexed.remove(&key) {
      self.receive_timeout_index.remove(&(old_deadline, old_seq));
    }
    if let Some(state) = self.receive_timeouts.get(&key) {
      if let Some((deadline, _)) = state.scheduled() {
        self.timer_seq += 1;
        let seq = self.timer_seq;
        self.receive_timeout_index.insert((deadline, seq), (key, state.version()));
        self.receive_timeout_indexed.insert(key, (deadline, seq));
      }
    }
  }

  pub(super) fn rebase_receive_timeouts(&mut self, previous_now: Duration, installed_now: Duration) {
    let keys: Vec<ActorKey> = self.receive_timeout_indexed.keys().copied().collect();
    for key in keys {
      let moved = match self.receive_timeouts.get_mut(&key) {
        | Some(state) => match state.scheduled() {
          | Some((deadline, _)) => {
            let remaining = deadline.saturating_sub(previous_now);
            match installed_now.checked_add(remaining) {
              | Some(new_deadline) => state.move_deadline(new_deadline),
              | None => state.cancel_task(),
            }
            true
          },
          | None => false,
        },
        | None => false,
      };
      if moved {
        self.sync_receive_timeout_index(key);
      }
    }
  }
}

impl SharedTables {
  /// Panics when a finite receive timeout cannot be timed.
  pub(crate) fn require_receive_timeout_clock(&self) {
    assert!(self.now_opt().is_some(), "a finite receive timeout needs a monotonic clock, but this system has none");
  }

  /// Registers a payload type whose messages do not influence the receive
  /// timeout, as `register_dead_letter_suppression` does for its table.
  pub(crate) fn register_not_influence_receive_timeout(&self, id: TypeId) {
    self.not_influence_receive_timeout.with(|table| table.insert(id));
  }

  /// Returns whether `message` does not influence the receive timeout.
  pub(crate) fn is_not_influence_receive_timeout(&self, message: &Message) -> bool {
    message.is::<Identify>()
      || message.is::<NotInfluenceReceiveTimeoutTimerMsg>()
      || self.not_influence_receive_timeout.with(|table| table.contains(&message.payload_type_id()))
  }

  /// Returns a shared predicate checking whether a user message does not
  /// influence the receive timeout.
  pub(crate) fn not_influence_check(&self) -> Arc<dyn Fn(&Message) -> bool + Send + Sync> {
    let registry = Arc::clone(&self.not_influence_receive_timeout);
    Arc::new(move |message: &Message| {
      message.is::<Identify>()
        || message.is::<NotInfluenceReceiveTimeoutTimerMsg>()
        || registry.with(|table| table.contains(&message.payload_type_id()))
    })
  }

  /// Records the receive timeout `key`'s actor set last.
  pub(crate) fn set_receive_timeout(&self, key: ActorKey, timeout: ReceiveTimeoutSetting) {
    self.inner.with(|s| {
      match s.receive_timeouts.get_mut(&key) {
        | Some(state) => state.set_receive_timeout(timeout),
        | None => {
          s.receive_timeouts.insert(key, ReceiveTimeoutState::new(timeout));
        },
      }
      s.sync_receive_timeout_index(key);
    });
  }

  /// Returns the receive timeout `key`'s actor set last, or
  /// [`ReceiveTimeoutSetting::Undefined`] when it never set one.
  pub(crate) fn receive_timeout_setting(&self, key: ActorKey) -> ReceiveTimeoutSetting {
    self.inner.with(|s| s.receive_timeouts.get(&key).map_or(ReceiveTimeoutSetting::Undefined, |state| state.setting()))
  }

  /// Runs `cancelReceiveTimeoutIfNeeded` for the handling of one message
  /// of `key`'s actor and returns the version from before the handling.
  pub(super) fn receive_timeout_before(&self, key: ActorKey, influences: bool) -> u32 {
    self.inner.with(|s| {
      let version = match s.receive_timeouts.get_mut(&key) {
        | Some(state) => {
          if influences {
            state.cancel_task();
          }
          state.version()
        },
        | None => 0,
      };
      s.sync_receive_timeout_index(key);
      version
    })
  }

  /// Runs `checkReceiveTimeoutIfNeeded` after one handling of `key`'s actor.
  pub(super) fn receive_timeout_after(&self, key: ActorKey, influences: bool, before: u32) -> Result<(), String> {
    let (present, changed) = self.inner.with(|s| {
      let changed = s.receive_timeouts.get(&key).map_or(0, |state| state.version()) != before;
      (s.receive_timeouts.contains_key(&key), changed)
    });
    if present || changed {
      self.check_receive_timeout(key, influences || changed)
    } else {
      Ok(())
    }
  }

  /// Runs `checkReceiveTimeout` for `key`'s actor.
  pub(super) fn check_receive_timeout(&self, key: ActorKey, reschedule: bool) -> Result<(), String> {
    let (zero_timeout, finite) = self.inner.with(|s| {
      let setting = s.receive_timeouts.get(&key).map(|state| state.setting());
      (
        matches!(setting, Some(ReceiveTimeoutSetting::Finite(timeout)) if timeout == Duration::ZERO),
        matches!(setting, Some(ReceiveTimeoutSetting::Finite(_))),
      )
    });
    if zero_timeout {
      let send_target = self.inner.with(|s| {
        let send_now = match s.receive_timeouts.get_mut(&key) {
          | Some(state) => state.check_zero_timeout(reschedule),
          | None => false,
        };
        s.sync_receive_timeout_index(key);
        if send_now {
          s.actors.get(&key).map(|entry| entry.self_ref.clone())
        } else {
          None
        }
      });
      if let Some(target) = send_target {
        let sender = self.dead_letters();
        target.send_message(Message::new(ReceiveTimeout::new(Duration::ZERO)), sender);
      }
      return Ok(());
    }
    let now = if finite {
      match self.now_opt() {
        | Some(now) => now,
        | None => return Ok(()),
      }
    } else {
      Duration::ZERO
    };
    self.inner.with(|s| {
      let mut rejection = None;
      let mut scheduled_timeout = None;
      let tick_duration = s.scheduler_tick_duration;
      if let Some(state) = s.receive_timeouts.get_mut(&key) {
        if state.needs_schedule(reschedule) {
          state.clear_scheduled();
          let timeout = match state.setting() {
            | ReceiveTimeoutSetting::Finite(timeout) => timeout,
            | _ => Duration::ZERO,
          };
          if let Err(message) = check_max_delay(tick_duration, timeout) {
            rejection = Some(message);
          } else {
            scheduled_timeout = Some(timeout);
          }
        }
      }
      if let Some(message) = rejection {
        s.sync_receive_timeout_index(key);
        return Err(message);
      }
      let deadline = scheduled_timeout.and_then(|timeout| {
        let origin = self.scheduler.wheel_origin_nanos(now);
        wheel_deadline_rounded(origin, now, timeout, tick_duration)
      });
      if let Some(state) = s.receive_timeouts.get_mut(&key) {
        state.check(reschedule, deadline);
      }
      s.sync_receive_timeout_index(key);
      Ok(())
    })
  }

  /// Reports a receive timeout the scheduler rejected after `cell` handled
  /// a message.
  pub(super) fn report_receive_timeout_rejection(&self, cell: &ActorCell, message: String) {
    let has_catcher = self.inner.with(|s| s.catcher.is_some());
    if has_catcher {
      self.publish_child_failure(&cell.self_ref(), ILLEGAL_ARGUMENT_CAUSE, Some(&message), None);
    } else {
      panic!("{message}");
    }
  }

  /// Drops the receive timeout state of `key`'s actor.
  pub(super) fn clear_receive_timeout(&self, key: ActorKey) {
    self.inner.with(|s| {
      s.receive_timeouts.remove(&key);
      s.sync_receive_timeout_index(key);
    });
  }

  /// Fires the earliest receive timeout when its deadline has come by `now`.
  pub(super) fn fire_one_receive_timeout(&self, now: Duration) -> bool {
    let outcome = self.inner.with(|s| {
      let (&(deadline, seq), &(key, version)) = s.receive_timeout_index.iter().next()?;
      if deadline > now {
        return None;
      }
      s.receive_timeout_index.remove(&(deadline, seq));
      s.receive_timeout_indexed.remove(&key);
      let fired = match s.receive_timeouts.get_mut(&key) {
        | Some(state) => match state.scheduled() {
          | Some((scheduled_deadline, timeout)) if scheduled_deadline == deadline && state.version() == version => {
            state.mark_fired();
            Some(timeout)
          },
          | _ => None,
        },
        | None => None,
      };
      let send = fired.and_then(|timeout| s.actors.get(&key).map(|entry| (entry.self_ref.clone(), timeout)));
      Some(send)
    });
    let Some(send) = outcome else {
      return false;
    };
    if let Some((target, timeout)) = send {
      let sender = self.dead_letters();
      target.send_message(Message::new(ReceiveTimeout::new(timeout)), sender);
    }
    true
  }
}
