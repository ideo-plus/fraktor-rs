// SPDX-License-Identifier: Apache-2.0

//! Lock levels and the order between them.

/// A level a lock sits at. Each lock of a [`KeyedCell`](crate::KeyedCell)
/// names one, and a key names the level of the lock taken last.
pub trait Level {}

/// `Self` may be taken while a lock at level `A` is held.
///
/// [`lock_order!`](crate::lock_order) implements it along a declared chain,
/// and for every later level of the chain, so the order is transitive. No
/// level is after itself, which is what makes taking the same lock twice, or
/// two locks of one level, fail to compile.
pub trait LockAfter<A: Level>: Level {}

/// The level of a key that holds no lock: every level is after it.
pub enum Unlocked {}

impl Level for Unlocked {}

/// Declares levels and their order, first to last.
///
/// `lock_order!(Driver, Task, Switch)` declares three levels and lets a
/// `Task` lock be taken under a `Driver` lock and a `Switch` lock under
/// either, never the other way.
#[macro_export]
macro_rules! lock_order {
  ($($level:ident),+ $(,)?) => {
    $(
      pub enum $level {}
      impl $crate::Level for $level {}
      impl $crate::LockAfter<$crate::Unlocked> for $level {}
    )+
    $crate::lock_order!(@after $($level),+);
  };
  (@after $first:ident $(, $rest:ident)*) => {
    $( impl $crate::LockAfter<$first> for $rest {} )*
    $crate::lock_order!(@after $($rest),*);
  };
  (@after) => {};
}
