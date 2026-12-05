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

//! The guard that serializes the logging setup of an event stream.

#[cfg(test)]
#[path = "reentrant_guard_test.rs"]
mod tests;

/// The value of `usize::MAX`, which names no execution context
/// (`ExecutionHost::context_id`).
const NO_CONTEXT: usize = usize::MAX;

/// A lock that the context holding it can take again.
///
/// Mirrors the `ReentrantLock` named `guard` in `LoggingBus`
/// (`Logging.scala`): the context that holds the guard enters again and
/// leaves once per entry, and every other context waits until the holder
/// has left as often as it entered. A context is named by the caller, from
/// the execution host or the boundary (`ExecutionHost::context_id`).
///
/// The guard protects no value of its own. The values it serializes stay
/// behind their own short locks, so an entry from further in on the
/// holder's call stack never reaches a value an outer entry is changing.
pub(crate) struct ReentrantGuard {
  state: spin::Mutex<Holding>,
}

/// Who holds the guard, and how many times it entered.
struct Holding {
  /// The holding context; `NO_CONTEXT` while a caller that names no
  /// context holds it.
  owner: Option<usize>,
  depth: usize,
}

/// One entry into a [`ReentrantGuard`]; dropping it leaves the guard once.
pub(crate) struct Entered<'a> {
  guard: &'a ReentrantGuard,
}

impl ReentrantGuard {
  pub(crate) const fn new() -> Self {
    Self { state: spin::Mutex::new(Holding { owner: None, depth: 0 }) }
  }

  /// Enters the guard for `context`, waiting while another context holds it.
  ///
  /// # Panics
  ///
  /// Panics when the guard is held and `context` is `None`: a caller that
  /// names no context cannot tell an entry from its own call stack, which
  /// must pass, from one of another context, which must wait, and waiting
  /// on its own call stack would never end.
  pub(crate) fn enter(&self, context: Option<usize>) -> Entered<'_> {
    loop {
      if let Some(entered) = self.try_enter(context) {
        return entered;
      }
      core::hint::spin_loop();
    }
  }

  /// Enters the guard for `context` when it is free or `context` holds it,
  /// and answers `None` when another context holds it.
  ///
  /// # Panics
  ///
  /// Panics when the guard is held and `context` is `None`, as
  /// [`Self::enter`] does.
  pub(crate) fn try_enter(&self, context: Option<usize>) -> Option<Entered<'_>> {
    let context = context.filter(|context| *context != NO_CONTEXT);
    let mut holding = self.state.lock();
    match (holding.owner, context) {
      | (None, _) => {
        holding.owner = Some(context.unwrap_or(NO_CONTEXT));
        holding.depth = 1;
      },
      | (Some(_), None) => {
        drop(holding);
        panic!(
          "the logging guard of the event stream is already held, and the caller names no execution context: \
           re-entrant or concurrent use cannot be told apart"
        );
      },
      | (Some(owner), Some(context)) if owner == context => holding.depth += 1,
      | (Some(_), Some(_)) => return None,
    }
    Some(Entered { guard: self })
  }
}

impl Drop for Entered<'_> {
  fn drop(&mut self) {
    let mut holding = self.guard.state.lock();
    holding.depth -= 1;
    if holding.depth == 0 {
      holding.owner = None;
    }
  }
}
