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

//! The runs of `specs/terminated_system_operations.qnt` the real system does
//! not follow yet. Each waits for its open bug, and the fix removes the
//! ignore in the same pull request.

use alloc::vec::Vec;

use super::terminated_system_operations_mbt_test::replay;

/// #2017: a tell to a terminated system, and the tell an ask to its recipient
/// makes, publish a DeadLetter on its event stream, as Pekko's dead letter
/// mailbox does after the system terminated.
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/2017"]
fn tells_to_a_terminated_system_publish_a_dead_letter() {
  let failures: Vec<_> = replay(&[
    "tellStoppedAfterTerminationPublishesTest",
    "tellDeadLettersAfterTerminationPublishesTest",
    "tellSelectionAfterTerminationPublishesTest",
    "askRefAfterTerminationFailsAtOnceTest",
  ]);
  assert!(failures.is_empty(), "the real system does not follow these runs:\n{}", failures.join("\n"));
}

/// #1799: resolveOne on a terminated system fails as its scheduler has shut
/// down, not as an actor that was not found.
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1799"]
fn resolve_one_on_a_terminated_system_is_refused() {
  let failures: Vec<_> = replay(&["resolveOneAfterTerminationIsRefusedTest"]);
  assert!(failures.is_empty(), "the real system does not follow these runs:\n{}", failures.join("\n"));
}
