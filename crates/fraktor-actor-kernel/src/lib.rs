//! The kernel of the actor system: the part that runs without the standard
//! library and reaches its environment through the ports of
//! `fraktor-actor-port` alone (#931 S10-3, #950).
//!
//! The root holds the `kernel` module (design D5), so a type's path is
//! `fraktor_actor_kernel::kernel::<module>::<type>`; the bundle `fraktor-actor`
//! keeps `fraktor_actor::kernel::...` by re-exporting the module. The kernel
//! defines no execution host: the final binary links exactly one, which the
//! bundle defines (design §2.8).

#![no_std]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;
// The kernel's unit tests run on a host with std (#967, design §9.1).
#[cfg(test)]
extern crate std;

pub mod kernel;
