// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The cause a logging test kit asks of an event.

use std::any::TypeId;

use fraktor_testkit::event_filter::CauseHierarchy;

use crate::logging_test_kit::LoggingEvent;

/// The cause a [`LoggingTestKit`](super::LoggingTestKit) asks of an event.
///
/// Mirrors the `cause: Option[Class[? <: Throwable]]` of `LoggingTestKitImpl`,
/// which `isInstance` compares with the event's `Throwable`. Rust values have
/// no subclasses, so a type matches only itself. The exceptions the kernel
/// raises in Pekko's place are known by name, and a name matches its
/// subclasses through the exception hierarchy of the classic test kit's
/// `EventFilter` (#382).
/// The exception the kernel raises around the failure of an actor's creation
/// or restart, as Pekko wraps it in `ActorInitializationException` and its
/// subclasses `PreRestartException` and `PostRestartException`.
///
/// Such an event keeps the wrapped failure as its cause value, but its cause
/// is the wrapper: `isInstance` of the wrapped failure's class does not
/// accept it in Pekko, so a type filter does not accept it either.
const WRAPPING_CAUSE: &str = "ActorInitializationException";

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CauseFilter {
  /// The cause value has this concrete type.
  Type {
    /// The type the cause must have.
    id: TypeId,
    /// The name of the type, for the failure text.
    name: &'static str,
  },
  /// The cause is named this way, or is a subclass of the class so named.
  Named(String),
}

impl CauseFilter {
  /// Returns whether `event` has a cause that this filter accepts.
  ///
  /// A named filter compares the cause's name and, for a cause whose type is
  /// in `typed_causes`, that type's name: the kernel names a cause value by
  /// its `Debug` text, which is not the name its type has in `hierarchy`.
  pub(crate) fn accepts(
    &self,
    event: &LoggingEvent,
    hierarchy: &CauseHierarchy,
    typed_causes: &[(TypeId, &'static str)],
  ) -> bool {
    match self {
      | Self::Type { id, .. } => {
        event.cause_type_id() == Some(*id)
          && !event.cause_name().is_some_and(|actual| hierarchy.is_instance(actual, WRAPPING_CAUSE))
      },
      | Self::Named(name) => {
        let type_name = event
          .cause_type_id()
          .and_then(|id| typed_causes.iter().find(|(typed, _)| *typed == id).map(|(_, type_name)| *type_name));
        event.cause_name().is_some_and(|actual| hierarchy.is_instance(actual, name))
          || type_name.is_some_and(|actual| hierarchy.is_instance(actual, name))
      },
    }
  }
}
