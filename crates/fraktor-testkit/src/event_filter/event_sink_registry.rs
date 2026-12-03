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

//! The sink that a spec attaches to its system, and the filters a test arms.

#[cfg(test)]
#[path = "event_sink_registry_test.rs"]
mod tests;

use std::string::String;
use std::string::ToString;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::vec::Vec;

use fraktor_actor::kernel::actor::test_support::DeadLetterKind;
use fraktor_actor::kernel::actor::DeadLetter;
use fraktor_actor::kernel::actor::Logging::EventSink;
use fraktor_actor::kernel::actor::Logging::LogEvent;
use fraktor_actor::kernel::actor::Logging::Warning;

use crate::event_filter::CauseHierarchy;
use crate::event_filter::EventFilter;

/// The log class of the warnings the registry raises for dead letters.
///
/// The original names the recipient's class (`rcp.getClass`). No filter
/// reads the class, and the kernel's own events from an actor carry this
/// one.
const DEAD_LETTER_LOG_CLASS: i32 = 3;

/// Publishes events to the armed filters that a spec has registered.
///
/// Mirrors the part of `org.apache.pekko.testkit.TestEventListener` that mutes
/// the events an intercept registered: Pekko prepends each filter (`::=`) and
/// short-circuits on the first matching filter (`exists`), so the most
/// recently armed matching filter consumes the event and counts it once.
///
/// It also mirrors the listener's `DeadLetter` case
/// (`TestEventListener.scala:570-580`): the system hands the registry each
/// dead letter it publishes, with the kind the kernel has classified it
/// as, and the registry raises the warning the listener raises for it.
///
/// A spec hands an `Arc` of this to its system; a test arms filters on it for
/// the duration of `intercept` or `filter_events` and reads the counts
/// afterwards.
pub struct EventSinkRegistry {
  state: Mutex<RegistryState>,
}

/// Synchronised registry state holding armed filters, cause hierarchy, and id
/// allocation under a single lock to avoid lock-ordering hazards.
struct RegistryState {
  armed: Vec<ArmedFilter>,
  hierarchy: CauseHierarchy,
  next_id: usize,
}

/// One filter that an `intercept` armed, with the events it matched.
struct ArmedFilter {
  id: usize,
  filter: EventFilter,
  matched: usize,
}

impl EventSinkRegistry {
  /// Creates an empty registry preloaded with the built-in exception
  /// hierarchy.
  pub fn new() -> Self {
    Self {
      state: Mutex::new(RegistryState { armed: Vec::new(), hierarchy: CauseHierarchy::with_builtin(), next_id: 0 }),
    }
  }

  /// Declares that exception type `child` is a subtype of `parent` for cause
  /// matching on this registry.
  pub fn declare_cause_subclass(&self, child: impl Into<String>, parent: impl Into<String>) {
    self.lock().hierarchy.declare_subclass(child, parent);
  }

  /// Arms `filter` and returns its id.
  ///
  /// The id is drawn from a counter that only grows, so arming and
  /// disarming other filters never shifts the id of one that is still
  /// armed, as a position in the list would. The caller keeps the id,
  /// runs the test body, and reads the count with
  /// [`EventSinkRegistry::matched`].
  pub fn arm(&self, filter: EventFilter) -> usize {
    let mut state = self.lock();
    let id = state.next_id;
    state.next_id += 1;
    state.armed.push(ArmedFilter { id, filter, matched: 0 });
    id
  }

  /// Removes the filter armed with `id`.
  pub fn disarm(&self, id: usize) {
    self.lock().armed.retain(|armed| armed.id != id);
  }

  /// Returns how many events the filter armed with `id` has matched.
  pub fn matched(&self, id: usize) -> usize {
    self.lock().armed.iter().find(|armed| armed.id == id).map(|armed| armed.matched).unwrap_or(0)
  }

  /// Returns how many events each filter armed with `ids` has matched.
  ///
  /// Every count is read under one lock, so a publish cannot land
  /// between two reads and hand back counts that never stood at the
  /// same time.
  pub(crate) fn matched_all(&self, ids: &[usize]) -> Vec<usize> {
    let state = self.lock();
    ids
      .iter()
      .map(|id| state.armed.iter().find(|entry| entry.id == *id).map(|entry| entry.matched).unwrap_or(0))
      .collect()
  }

  fn unfiltered_dead_letter_warning(&self, dead_letter: &DeadLetter, kind: DeadLetterKind) -> Option<Warning> {
    let source = dead_letter.recipient().path().to_string();
    let text = dead_letter.message().display_text();
    let mut state = self.lock();
    if state.filter(&Warning::new(source.clone(), DEAD_LETTER_LOG_CLASS, &text)) {
      return None;
    }
    let prefix = match kind {
      | DeadLetterKind::SystemMessage => String::from("received dead system message"),
      | DeadLetterKind::WithoutSender => String::from("received dead letter"),
      | DeadLetterKind::WithSender => format!("received dead letter from {}", dead_letter.sender()),
    };
    let warning = Warning::new(source, DEAD_LETTER_LOG_CLASS, &format!("{prefix}: {text}"));
    (!state.filter(&warning)).then_some(warning)
  }

  fn lock(&self) -> MutexGuard<'_, RegistryState> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}

impl RegistryState {
  /// Counts `event` against the most recently armed filter that matches
  /// it, and returns whether one did.
  ///
  /// Mirrors `TestEventListener.filter`, which asks the filters in the
  /// order `addFilter` prepended them and stops at the first match.
  fn filter(&mut self, event: &dyn LogEvent) -> bool {
    let RegistryState { armed, hierarchy, .. } = self;
    for entry in armed.iter_mut().rev() {
      if entry.filter.apply_with_hierarchy(event, hierarchy) {
        entry.matched += 1;
        return true;
      }
    }
    false
  }
}

impl EventSink for EventSinkRegistry {
  fn publish(&self, event: &dyn LogEvent) {
    self.lock().filter(event);
  }

  /// Raises the warning Pekko's `TestEventListener` raises for a dead
  /// letter, and counts it against the armed filters.
  ///
  /// As the original does, the registry first offers a warning whose text
  /// is the message itself; only when no filter matches it does it offer
  /// the warning that names the dead letter by its `kind`, which the
  /// kernel has classified: `received dead system message: <msg>` for a
  /// system message, `received dead letter: <msg>` when the sender is a
  /// dead letters handle, and `received dead letter from <sender>: <msg>`
  /// otherwise. `<msg>` is the message's
  /// [`display_text`](fraktor_actor::kernel::message::Message::display_text),
  /// the port's `toString`, so a string is written without quotes. The
  /// original prints a warning that no filter matched; the registry,
  /// which prints no event, drops it.
  ///
  /// Differences from the original (`docs/pekko-differences.md`): the
  /// kernel's sender test also holds for the dead letters handle of
  /// another system, where the original compares with its own system's
  /// `deadLetters`. A system message is written as the kernel's type
  /// name, because the port's system messages have no text of their own.
  fn publish_dead_letter(&self, dead_letter: &DeadLetter, kind: DeadLetterKind) {
    drop(self.unfiltered_dead_letter_warning(dead_letter, kind));
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn core::any::Any + Send + Sync> {
    self
  }
}

impl Default for EventSinkRegistry {
  fn default() -> Self {
    Self::new()
  }
}
