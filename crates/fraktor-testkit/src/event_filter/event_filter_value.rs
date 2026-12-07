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

//! The predicate that decides whether a log event is expected.

use core::any::{type_name, Any, TypeId};
use core::fmt;
use std::string::String;
use std::string::ToString;

use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent, LogLevel};
use regex_lite::Regex;

use crate::event_filter::CauseHierarchy;

/// How a filter's text narrows the events it matches.
///
/// Mirrors the one text a Pekko `EventFilter` carries: a `message` is
/// compared whole, a `start` as a prefix, and a `pattern` is a regular
/// expression searched for anywhere in the message.
#[derive(Clone, Debug)]
enum EventFilterText {
  /// No text restriction.
  Any,
  /// The whole text must equal this.
  Exact(String),
  /// The text must start with this.
  Start(String),
  /// The text must contain a match of this.
  Pattern(Regex),
}

/// The concrete type of the cause value an error filter expects, with its
/// name for the filter's `Debug` output.
#[derive(Clone, Copy)]
struct CauseType {
  id: TypeId,
  name: &'static str,
}

impl fmt::Debug for CauseType {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.name)
  }
}

/// Decides whether a log event is one that a test expects.
///
/// Mirrors `org.apache.pekko.testkit.EventFilter`. Pekko builds a filter from
/// the kind of the event, an optional source, an optional text, and the
/// number of occurrences the test expects, and its `intercept` mutes the
/// matching events while the test body runs. The port keeps those parts:
/// the level, for an error the cause (by its name, or by the concrete
/// type of its value), the source compared whole, one
/// text restriction, and the expected count, which defaults to
/// `usize::MAX` and so is not checked; [`with_occurrences`](Self::with_occurrences)
/// narrows it to an exact count.
#[derive(Clone, Debug)]
pub struct EventFilter {
  level: LogLevel,
  cause_name: Option<String>,
  cause_type: Option<CauseType>,
  source: Option<String>,
  text: EventFilterText,
  occurrences: usize,
}

impl EventFilter {
  /// Creates the filter for error events, whatever cause they carry.
  ///
  /// Mirrors `EventFilter.error()`, which builds an `ErrorFilter` for
  /// `Logging.Error.NoCause`'s class.
  #[must_use]
  pub fn error() -> Self {
    Self {
      level: LogLevel::Error,
      cause_name: Some(Error::NO_CAUSE_NAME.to_string()),
      cause_type: None,
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Creates the filter for warning events.
  ///
  /// Mirrors `EventFilter.warning()`.
  #[must_use]
  pub fn warning() -> Self {
    Self {
      level: LogLevel::Warning,
      cause_name: None,
      cause_type: None,
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Creates the filter for info events.
  ///
  /// Mirrors `EventFilter.info()`.
  #[must_use]
  pub fn info() -> Self {
    Self {
      level: LogLevel::Info,
      cause_name: None,
      cause_type: None,
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Creates the filter for debug events.
  ///
  /// Mirrors `EventFilter.debug()`.
  #[must_use]
  pub fn debug() -> Self {
    Self {
      level: LogLevel::Debug,
      cause_name: None,
      cause_type: None,
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Creates the error filter narrowed to the cause whose class name is
  /// `cause_name`.
  ///
  /// Mirrors `EventFilter[A]()`, which takes the runtime class of the cause
  /// type. The port takes the name that the cause reports.
  #[must_use]
  pub fn typed(cause_name: &str) -> Self {
    Self {
      level: LogLevel::Error,
      cause_name: Some(cause_name.to_string()),
      cause_type: None,
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Creates the error filter narrowed to the events whose cause value has
  /// the concrete type `T`.
  ///
  /// Mirrors `EventFilter[A]()`, which compares the runtime class of the
  /// cause (`ClassTag.runtimeClass`) rather than its name. An actor of the
  /// port fails with `panic_any(value)`, and the event keeps that value, so
  /// the filter reads its type even when the catcher cannot name it.
  /// Rust values have no subclasses, so only the exact type `T` matches;
  /// the names of Pekko's exception hierarchy go through
  /// [`typed`](Self::typed).
  #[must_use]
  pub fn of<T: Any>() -> Self {
    Self {
      level: LogLevel::Error,
      cause_name: None,
      cause_type: Some(CauseType { id: TypeId::of::<T>(), name: type_name::<T>() }),
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Returns how many matching events this filter expects.
  ///
  /// `usize::MAX` means the count is not checked, which is the default;
  /// [`with_occurrences`](Self::with_occurrences) narrows it to an exact count.
  pub fn occurrences(&self) -> usize {
    self.occurrences
  }

  /// Fails when `matched` differs from this filter's expected count.
  ///
  /// A count of `usize::MAX` stands for Pekko's `Int.MaxValue`, which
  /// leaves the number of matching events unasserted; any other count
  /// must equal `matched` exactly.
  pub(crate) fn assert_matched(&self, matched: usize) {
    if self.occurrences != usize::MAX {
      assert_eq!(
        matched, self.occurrences,
        "expected {} event(s) matching {self:?} but found {matched}",
        self.occurrences
      );
    }
  }
}

impl EventFilter {
  /// Returns whether `event` is the kind of event this filter expects,
  /// matching error causes against the built-in JVM/Pekko exception
  /// hierarchy.
  ///
  /// Mirrors `EventFilter.apply` with its `matches`. Delegates to
  /// [`apply_with_hierarchy`](Self::apply_with_hierarchy) using the
  /// static built-in [`CauseHierarchy`].
  pub fn apply(&self, event: &dyn LogEvent) -> bool {
    self.apply_with_hierarchy(event, CauseHierarchy::builtin())
  }

  /// Returns whether `event` is the kind of event this filter expects,
  /// matching error causes against `hierarchy`.
  ///
  /// Mirrors `EventFilter.apply` with `ErrorFilter.matches`. The level
  /// must agree; a named source must equal the event's source whole; an
  /// error's cause satisfies the filter when the filter names
  /// `Error.NoCause` (which matches any cause) or when `hierarchy`
  /// reports the event's cause (treating `None` as `Error.NoCause`) as
  /// an instance of the filter's cause type. The text is compared
  /// against the event's message and, for an error, also against its
  /// cause's message, as Pekko's `ErrorFilter` matches either.
  pub fn apply_with_hierarchy(&self, event: &dyn LogEvent, hierarchy: &CauseHierarchy) -> bool {
    if event.level() != self.level {
      return false;
    }
    if let Some(source) = &self.source {
      if event.log_source() != source.as_str() {
        return false;
      }
    }
    if self.level == LogLevel::Error {
      if let Some(cause_name) = &self.cause_name {
        if cause_name != Error::NO_CAUSE_NAME {
          let actual = event.cause_name().unwrap_or(Error::NO_CAUSE_NAME);
          if !hierarchy.is_instance(actual, cause_name.as_str()) {
            return false;
          }
        }
      }
      if let Some(cause_type) = &self.cause_type {
        if event.cause_type_id() != Some(cause_type.id) {
          return false;
        }
      }
    }
    match &self.text {
      | EventFilterText::Any => true,
      | EventFilterText::Exact(expected) => {
        event.message() == expected.as_str()
          || (self.level == LogLevel::Error && event.cause_message() == Some(expected.as_str()))
      },
      | EventFilterText::Start(prefix) => {
        event.message().starts_with(prefix.as_str())
          || (self.level == LogLevel::Error
            && event.cause_message().is_some_and(|cause| cause.starts_with(prefix.as_str())))
      },
      | EventFilterText::Pattern(pattern) => {
        pattern.is_match(event.message())
          || (self.level == LogLevel::Error && event.cause_message().is_some_and(|cause| pattern.is_match(cause)))
      },
    }
  }
}

impl EventFilter {
  /// Returns this filter narrowed to the events whose message is exactly
  /// `message`.
  ///
  /// Mirrors `EventFilter.withMessage(message)`, which a test uses to mute only
  /// the expected failure. Pekko compares the message as a string, and so does
  /// the port, at every level. A filter that names only the beginning
  /// of a line uses [`start`](Self::start) instead, as the design of
  /// the FSM timing port records for its existing warning call sites.
  pub fn with_message(mut self, message: &str) -> Self {
    self.text = EventFilterText::Exact(message.to_string());
    self
  }

  /// Returns this filter narrowed to the events whose message starts with
  /// `prefix`.
  ///
  /// Mirrors the `start` argument of Pekko's event filters: the expected
  /// text of a log line is long, and the ported tests name its
  /// beginning, which carries the type, the parties, and the count.
  pub fn start(mut self, prefix: &str) -> Self {
    self.text = EventFilterText::Start(prefix.to_string());
    self
  }

  /// Returns this filter narrowed to the events whose source is
  /// `source`.
  ///
  /// Mirrors the `source` argument of Pekko's event filters, which
  /// `doMatch` compares with the event's source as a whole string.
  pub fn with_source(mut self, source: &str) -> Self {
    self.source = Some(source.to_string());
    self
  }

  /// Returns this filter narrowed to the events whose message contains a
  /// match of the regular expression `pattern`.
  ///
  /// Mirrors the `pattern` argument of Pekko's event filters, which
  /// builds a `Regex` and accepts a message when `findFirstIn` finds a
  /// match anywhere in it. For an error the cause's message is searched
  /// as well, as Pekko's `ErrorFilter` matches either.
  ///
  /// # Panics
  ///
  /// Panics when `pattern` is not a valid regular expression, as Pekko's
  /// `new Regex(pattern)` throws.
  pub fn pattern(mut self, pattern: &str) -> Self {
    let regex = Regex::new(pattern).unwrap_or_else(|error| panic!("invalid event filter pattern {pattern:?}: {error}"));
    self.text = EventFilterText::Pattern(regex);
    self
  }

  /// Returns this filter expecting `occurrences` matching events.
  ///
  /// Mirrors the `occurrences` argument of Pekko's event filters. The
  /// port's default is `usize::MAX`, which makes `intercept` check no
  /// count; passing a finite value here makes `intercept` require that
  /// exact number.
  pub fn with_occurrences(mut self, occurrences: usize) -> Self {
    self.occurrences = occurrences;
    self
  }
}
