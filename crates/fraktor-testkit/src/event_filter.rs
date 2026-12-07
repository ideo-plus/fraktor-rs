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

//! The predicate that a test uses to mute an expected log event.

mod cause_hierarchy;
mod event_filter_value;
mod event_sink_registry;

pub use cause_hierarchy::CauseHierarchy;
pub use event_filter_value::EventFilter;
pub use event_sink_registry::EventSinkRegistry;

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor_system::ActorSystem;

impl EventFilter {
  /// Runs `body` while muting the events this filter matches, and
  /// leaves the number of matched events unasserted.
  ///
  /// Mirrors `EventFilter.intercept` called for its side of muting
  /// alone: the port cannot keep `intercept`'s own name for a second
  /// meaning, so it carries the `any` suffix of `expectMsgType`'s
  /// sibling `expectMsgAnyOf`. The matched events are discarded, as
  /// `intercept` discards them after counting.
  ///
  /// # Panics
  ///
  /// Panics when the system has no event sink.
  #[cfg_attr(
    not(test),
    expect(
      clippy::expect_used,
      reason = "型を鍵にした登録の値は、その型で入れた値だけなので取り出しと downcast は失敗しない"
    )
  )]
  pub fn intercept_any<R>(&self, system: &mut ActorSystem, body: impl FnOnce() -> R) -> R {
    let registry = registry_of(system).expect("the actor system has no event sink to intercept");
    let index = registry.arm(self.clone());
    let outcome = body();
    system.run_until_idle();
    registry.disarm(index);
    outcome
  }

  /// Runs `body` while muting the events this filter matches, then checks that
  /// the number of them that was published is the filter's occurrences.
  ///
  /// Mirrors `EventFilter.intercept`, which installs the filter on the event
  /// stream, runs the body, and fails when the number of matching events differs
  /// from the expected count. The expected count is the filter's
  /// `occurrences`, which defaults to `usize::MAX` and so checks no count;
  /// [`with_occurrences`](Self::with_occurrences) narrows it to an exact
  /// number. The port arms the filter on the registry the system was
  /// created with, drives the system to completion, reads the count,
  /// and disarms the filter.
  ///
  /// # Panics
  ///
  /// Panics when the system has no event sink, or when the number of matching
  /// events after the body differs from a finite filter's occurrences.
  #[cfg_attr(
    not(test),
    expect(
      clippy::expect_used,
      reason = "型を鍵にした登録の値は、その型で入れた値だけなので取り出しと downcast は失敗しない"
    )
  )]
  pub fn intercept<R>(&self, system: &mut ActorSystem, body: impl FnOnce() -> R) -> R {
    let registry = registry_of(system).expect("the actor system has no event sink to intercept");
    let index = registry.arm(self.clone());
    let outcome = body();
    system.run_until_idle();
    let matched = registry.matched(index);
    registry.disarm(index);
    self.assert_matched(matched);
    outcome
  }
}

/// Returns the registry the system publishes to, if any.
fn registry_of(system: &ActorSystem) -> Option<Arc<EventSinkRegistry>> {
  let sink = system.event_sink()?;
  sink.into_any().downcast::<EventSinkRegistry>().ok()
}
