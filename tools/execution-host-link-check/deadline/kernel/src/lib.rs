// SPDX-License-Identifier: Apache-2.0

//! The kernel of the deadline link controls. It knows the port and nothing
//! else. It reaches the host through `execution_host`, and with the feature
//! `blocking-api` it keeps the deadline of an ask on `deadline_timer`.
//!
//! The shape follows the real kernel (`kernel/pattern/ask_protocol.rs`): the
//! public ask is generic, and the code that refers to the deadline symbol is
//! a private function that is not, in the same module as the code that
//! refers to the host. The compiler builds it into this crate whether or not
//! a binary calls the ask, which is what control (iii) measures. The object
//! layout is this fixture's, not the real kernel's.

#![no_std]

extern crate alloc;

#[cfg(feature = "blocking-api")]
use alloc::boxed::Box;
#[cfg(feature = "blocking-api")]
use core::time::Duration;

#[cfg(not(feature = "variant-a"))]
use fraktor_actor_port as port;
#[cfg(feature = "variant-a")]
use port_v0_1_0 as port;

/// The execution context the host names for the caller.
#[must_use]
pub fn execution_context() -> Option<usize> {
  port::execution_host().context_id()
}

/// Runs `on_deadline` once, `delay` from now in real time, outside the
/// timer's context, and returns what stops it, as the deadline of an ask
/// notifies the watchers of its reply handle.
#[cfg(feature = "blocking-api")]
pub fn ask_with_deadline<F>(delay: Duration, on_deadline: F) -> Box<dyn FnOnce() + Send>
where
  F: FnOnce() + Send + 'static, {
  schedule_watch_timeout(delay, Box::new(on_deadline))
}

#[cfg(feature = "blocking-api")]
fn schedule_watch_timeout(delay: Duration, on_deadline: Box<dyn FnOnce() + Send>) -> Box<dyn FnOnce() + Send> {
  port::deadline_timer().schedule_after(delay, Box::new(move || Some(on_deadline)))
}
