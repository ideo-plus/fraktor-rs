// SPDX-License-Identifier: Apache-2.0

//! Re-exports the bundle's paths, as a library built on fraktor-actor
//! would, so that a user of this crate reaches the bundle only through it.

#![cfg_attr(not(feature = "std"), no_std)]

#[cfg(feature = "std")]
pub use fraktor_actor::adaptor;
pub use fraktor_actor::kernel;
