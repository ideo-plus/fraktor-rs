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

//! Pure policy for default-dispatcher registration, kind lookup, bootstrap
//! override, and actor placement when `default-dispatcher` is `Pinned`
//! (`Dispatchers.scala:270`, #1566).

use super::{ActorExecutorPlacement, DispatcherKindTag};

#[cfg(test)]
#[path = "default_dispatcher_policy_test.rs"]
mod tests;

/// Pure decision rules for default-dispatcher `Pinned` support.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct DefaultDispatcherPolicy;

impl DefaultDispatcherPolicy {
  /// Returns the resulting [`DispatcherKindTag`] after registering an executor
  /// (`pinned = true` for `with_pinned`, `pinned = false` for `with_executor`).
  ///
  /// Matches Pekko's `Dispatchers.configuratorFrom` (`Dispatchers.scala:270`),
  /// which selects `PinnedDispatcherConfigurator` regardless of whether `id`
  /// is `default-dispatcher`.
  #[must_use]
  pub const fn kind_after_registration(
    is_default_id: bool,
    existing: Option<DispatcherKindTag>,
    pinned: bool,
  ) -> DispatcherKindTag {
    if pinned {
      return DispatcherKindTag::Pinned;
    }
    match existing {
      | Some(DispatcherKindTag::Pinned) | None => {
        if is_default_id {
          DispatcherKindTag::Default
        } else {
          DispatcherKindTag::ForkJoin
        }
      },
      | Some(other) => other,
    }
  }

  /// Resolves the [`DispatcherKindTag`] reported by `Dispatchers::kind_of`.
  ///
  /// An explicit configuration (including `Pinned` on `default-dispatcher`)
  /// takes precedence over the implicit `Default` fallback for `default_id`.
  #[must_use]
  pub const fn resolve_kind(
    is_default_id: bool,
    is_builtin_non_default: bool,
    configured: Option<DispatcherKindTag>,
  ) -> Option<DispatcherKindTag> {
    match configured {
      | Some(kind) => Some(kind),
      | None => {
        if is_default_id {
          Some(DispatcherKindTag::Default)
        } else if is_builtin_non_default {
          Some(DispatcherKindTag::ForkJoin)
        } else {
          None
        }
      },
    }
  }

  /// Returns whether `BootstrapSetup::default_execution_context` may replace
  /// the resolved default dispatcher's executor.
  ///
  /// A pinned default dispatcher never takes the bootstrap execution context
  /// because `PinnedDispatcher` uses dedicated single-thread executors rather
  /// than `default-executor`.
  #[must_use]
  pub const fn allows_bootstrap_override(
    is_default_id: bool,
    has_shared_executor: bool,
    has_pinned_executor: bool,
  ) -> bool {
    if has_pinned_executor {
      false
    } else if is_default_id {
      true
    } else {
      !has_shared_executor
    }
  }

  /// Selects how an actor (including internal actors such as the dead letter
  /// listener) is placed on an executor for a resolved dispatcher.
  #[must_use]
  pub const fn actor_placement(has_shared_executor: bool, has_pinned_executor: bool) -> ActorExecutorPlacement {
    if has_shared_executor {
      ActorExecutorPlacement::SharedPoolSlot
    } else if has_pinned_executor {
      ActorExecutorPlacement::DedicatedPinnedExecutor
    } else {
      ActorExecutorPlacement::Manual
    }
  }
}
