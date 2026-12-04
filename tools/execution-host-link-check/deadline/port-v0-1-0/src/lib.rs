// SPDX-License-Identifier: Apache-2.0

//! The execution host and the deadline timer of A2's option (a): each symbol
//! returns the marker of the invocation of `define_execution_host!` that
//! defined it, paired with the trait object, and the names carry this
//! version, 0.1.0. The traits are the same as the real port's
//! (`crates/fraktor-actor-port/src/host.rs`, `deadline.rs`).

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
  #[link_name = "__fraktor_actor_port_execution_host_v0_1_0"]
  fn linked_execution_host() -> (&'static u8, &'static dyn ExecutionHost);

  #[link_name = "__fraktor_actor_port_deadline_timer_v0_1_0"]
  fn linked_deadline_timer() -> (&'static u8, &'static dyn DeadlineTimer);
}

/// Returns the host the final binary links.
#[inline]
#[must_use]
pub fn execution_host() -> &'static dyn ExecutionHost {
  // SAFETY: only `define_execution_host!` defines the symbol, with this
  // signature.
  unsafe { linked_execution_host() }.1
}

/// Returns the deadline timer the final binary links.
///
/// # Panics
///
/// Panics when the timer and the host come from two invocations of
/// `define_execution_host!`.
#[inline]
#[must_use]
pub fn deadline_timer() -> &'static dyn DeadlineTimer {
  // SAFETY: only `define_execution_host!` defines the symbols, with these
  // signatures.
  let (host_provider, _) = unsafe { linked_execution_host() };
  let (provider, timer) = unsafe { linked_deadline_timer() };
  assert!(
    core::ptr::eq(provider, host_provider),
    "the execution host and the deadline timer come from different invocations of `define_execution_host!`: more \
     than one crate of the binary defines the execution host"
  );
  timer
}

/// Defines the host, and with `deadlines` the deadline timer, the final
/// binary links, under this version's names.
#[doc(hidden)]
#[macro_export]
macro_rules! define_execution_host {
  (@provider $host:expr, { $($deadline:item)* }) => {
    const _: () = {
      static PROVIDER: u8 = 0;

      #[export_name = "__fraktor_actor_port_execution_host_v0_1_0"]
      fn linked_execution_host() -> (&'static u8, &'static dyn $crate::ExecutionHost) {
        (&PROVIDER, &$host)
      }

      $($deadline)*
    };
  };
  ($host:expr, deadlines) => {
    $crate::define_execution_host!(@provider $host, {
      #[export_name = "__fraktor_actor_port_deadline_timer_v0_1_0"]
      fn linked_deadline_timer() -> (&'static u8, &'static dyn $crate::DeadlineTimer) {
        (&PROVIDER, &$host)
      }
    });
  };
  ($host:expr) => {
    $crate::define_execution_host!(@provider $host, {});
  };
}
