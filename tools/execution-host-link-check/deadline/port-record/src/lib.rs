// SPDX-License-Identifier: Apache-2.0

//! The execution host and the deadline timer of A2's option (c): one
//! registration record. `define_execution_host!(Host)` defines the symbol
//! `__fraktor_actor_port_execution_host_v0_2_0`, the host alone.
//! `define_execution_host!(Host, deadlines)` defines it too, and
//! `__fraktor_actor_port_execution_host_with_deadlines_v0_2_0`, whose value
//! holds the host and its timer together.
//!
//! With the feature `deadlines` (the kernel's blocking API), the port reads
//! both the host and the timer from the record with deadlines, and never the
//! symbol of the host alone. A binary then cannot take its host from one
//! provider and its timer from another, and one without a host with
//! deadlines fails to link naming the record's symbol, whether or not it asks.
//! No marker is needed. The traits are the same as the real port's.

#![no_std]

extern crate alloc;

use alloc::boxed::Box;
use core::any::Any;
use core::time::Duration;

/// The value a panic carries.
pub type PanicPayload = Box<dyn Any + Send>;

/// What the process can do for the kernel.
pub trait ExecutionHost: Send + Sync {
  /// Runs `body` once, and returns the payload when it unwinds.
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload>;

  /// Raises `payload` as a panic.
  fn resume(&self, payload: PanicPayload) -> !;

  /// Names the execution context of the caller.
  fn context_id(&self) -> Option<usize>;
}

/// A delivery a decision hands back, or what stops a decision.
pub type DeadlineJob = Box<dyn FnOnce() + Send>;

/// What a deadline timer runs at the deadline.
pub type DeadlineDecision = Box<dyn FnOnce() -> Option<DeadlineJob> + Send>;

/// A timer that runs a decision at a deadline in real time, and runs what the
/// decision hands back elsewhere.
pub trait DeadlineTimer: Send + Sync {
  /// Runs `decide` once, `delay` from now, and returns what stops it.
  fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob;
}

extern "Rust" {
  #[cfg(not(feature = "deadlines"))]
  #[link_name = "__fraktor_actor_port_execution_host_v0_2_0"]
  fn linked_execution_host() -> &'static dyn ExecutionHost;

  #[cfg(feature = "deadlines")]
  #[link_name = "__fraktor_actor_port_execution_host_with_deadlines_v0_2_0"]
  fn linked_execution_host_with_deadlines() -> (&'static dyn ExecutionHost, &'static dyn DeadlineTimer);
}

/// Returns the host the final binary links.
#[cfg(not(feature = "deadlines"))]
#[inline]
#[must_use]
pub fn execution_host() -> &'static dyn ExecutionHost {
  // SAFETY: only `define_execution_host!` defines the symbol, with this
  // signature.
  unsafe { linked_execution_host() }
}

/// Returns the host the final binary links, from the record that also holds
/// its deadline timer.
#[cfg(feature = "deadlines")]
#[inline]
#[must_use]
pub fn execution_host() -> &'static dyn ExecutionHost {
  // SAFETY: only `define_execution_host!(Host, deadlines)` defines the
  // symbol, with this signature.
  unsafe { linked_execution_host_with_deadlines() }.0
}

/// Returns the deadline timer of the host the final binary links, from the
/// same record.
#[cfg(feature = "deadlines")]
#[inline]
#[must_use]
pub fn deadline_timer() -> &'static dyn DeadlineTimer {
  // SAFETY: only `define_execution_host!(Host, deadlines)` defines the
  // symbol, with this signature.
  unsafe { linked_execution_host_with_deadlines() }.1
}

/// Defines the host, and with `deadlines` the record of the host and its
/// timer, the final binary links, under this version's names.
#[doc(hidden)]
#[macro_export]
macro_rules! define_execution_host {
  ($host:expr, deadlines) => {
    $crate::define_execution_host!($host);

    const _: () = {
      #[export_name = "__fraktor_actor_port_execution_host_with_deadlines_v0_2_0"]
      fn linked_execution_host_with_deadlines(
      ) -> (&'static dyn $crate::ExecutionHost, &'static dyn $crate::DeadlineTimer) {
        (&$host, &$host)
      }
    };
  };
  ($host:expr) => {
    const _: () = {
      #[export_name = "__fraktor_actor_port_execution_host_v0_2_0"]
      fn linked_execution_host() -> &'static dyn $crate::ExecutionHost {
        &$host
      }
    };
  };
}
