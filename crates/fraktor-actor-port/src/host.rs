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

//! The port for what the process the kernel runs in can do: catch and raise
//! a panic, name the execution context of the caller, and give a blocking
//! wait a clock and a signal to sleep on.
//!
//! These belong to the process, not to one actor system, so the kernel does
//! not take them from a boundary. The final binary links exactly one host,
//! and the kernel reaches it through [`execution_host`] (#931, design §2.8).

use alloc::boxed::Box;
use core::any::Any;
use core::time::Duration;

use crate::WakeSignal;

#[cfg(test)]
#[path = "host_test.rs"]
mod tests;

/// The value a panic carries.
pub type PanicPayload = Box<dyn Any + Send>;

/// What the process can do for the kernel: catch and raise a panic, name the
/// execution context of the caller, and give a blocking wait a clock and a
/// signal to sleep on.
///
/// A host on the standard library catches with `catch_unwind`, raises with
/// `resume_unwind`, names each thread, reads `Instant`, and sleeps on a
/// condition variable. A host without one catches nothing, raises a panic of
/// its own, and names no context; the kernel then reads the context from the
/// boundary (`ShardBoundary::reentry_context_id`). It has no clock and no
/// signal either, so the kernel cannot measure a blocking wait's limit on it.
pub trait ExecutionHost: Send + Sync {
  /// Runs `body` once, and returns the payload when it unwinds.
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload>;

  /// Raises `payload` as a panic.
  fn resume(&self, payload: PanicPayload) -> !;

  /// Names the execution context of the caller, under the contract of
  /// `ShardBoundary::reentry_context_id`: two contexts that can be live at
  /// once never get the same value, a context keeps its value while it can
  /// hold a permit, and `usize::MAX` names no context. `None` when the host
  /// cannot tell contexts apart.
  fn context_id(&self) -> Option<usize>;

  /// Reads a clock that runs in real time, never stops, and never goes back.
  /// The kernel measures a blocking wait's limit with it, and nothing else:
  /// a clock that a test advances by hand, or one a boundary reads, cannot
  /// end such a wait. `None` when the host has no such clock.
  fn wait_time(&self) -> Option<Duration> {
    None
  }

  /// Makes a signal for one blocking wait to sleep on, which the wait's own
  /// wake raises. `None` when the host cannot block a caller.
  ///
  /// It is a `Box`, not an `Arc`, so that the port builds on targets without
  /// atomic pointers; the wait shares it as it needs.
  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    None
  }
}

extern "Rust" {
  // The name carries the version of this crate, so that a binary that mixes
  // two versions of the port fails to link instead of calling a host of the
  // other version. `the_link_name_carries_the_crate_version` keeps the two in
  // step.
  #[link_name = "__fraktor_actor_port_execution_host_v0_0_0"]
  fn linked_execution_host() -> &'static dyn ExecutionHost;

  // The marker of the invocation of `define_execution_host!` that defined the
  // host. Only `deadline_timer` reads it, to tell a timer of another
  // invocation apart; the host symbol keeps its signature (#931 S10, A2,
  // option b).
  #[link_name = "__fraktor_actor_port_execution_host_provider_v0_0_0"]
  fn linked_execution_host_provider() -> &'static u8;
}

/// Returns the host the final binary links.
///
/// Exactly one crate of the binary defines it, through
/// [`define_execution_host!`](crate::define_execution_host). With none, or
/// with two, the binary does not link.
#[inline]
#[must_use]
pub fn execution_host() -> &'static dyn ExecutionHost {
  // SAFETY: the symbol is defined only by `define_execution_host!`, which
  // gives it this signature under the same name.
  unsafe { linked_execution_host() }
}

/// Returns the marker of the invocation of `define_execution_host!` whose
/// host symbol the provider symbol came with.
#[inline]
pub(crate) fn execution_host_provider() -> &'static u8 {
  // SAFETY: the symbol is defined only by `define_execution_host!`, which
  // gives it this signature under the same name.
  unsafe { linked_execution_host_provider() }
}

/// Defines the host the final binary links. Not part of the API: the crate
/// that assembles the actor system invokes it once, for its configuration.
///
/// `define_execution_host!(Host)` defines the host alone.
/// `define_execution_host!(Host, deadlines)` also defines the deadline timer
/// (`DeadlineTimer`) from the same value, which must implement both traits.
/// Each invocation defines one marker, a static of its own, and both forms
/// give it to every symbol they define, so `deadline_timer` can tell when the
/// binary linked the host of one invocation and the timer of another.
#[doc(hidden)]
#[macro_export]
macro_rules! define_execution_host {
  (@provider $host:expr, { $($deadline:item)* }) => {
    const _: () = {
      static PROVIDER: u8 = 0;

      #[export_name = "__fraktor_actor_port_execution_host_v0_0_0"]
      fn linked_execution_host() -> &'static dyn $crate::ExecutionHost {
        &$host
      }

      #[export_name = "__fraktor_actor_port_execution_host_provider_v0_0_0"]
      fn linked_execution_host_provider() -> &'static u8 {
        &PROVIDER
      }

      $($deadline)*
    };
  };
  ($host:expr, deadlines) => {
    $crate::define_execution_host!(@provider $host, {
      #[export_name = "__fraktor_actor_port_deadline_timer_v0_0_0"]
      fn linked_deadline_timer() -> (&'static u8, &'static dyn $crate::DeadlineTimer) {
        (&PROVIDER, &$host)
      }
    });
  };
  ($host:expr) => {
    $crate::define_execution_host!(@provider $host, {});
  };
}
