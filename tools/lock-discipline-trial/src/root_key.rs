// SPDX-License-Identifier: Apache-2.0

//! The key at the top of an execution context.

use portable_atomic::{AtomicUsize, Ordering};

use crate::{
  context::{host_context, NO_CONTEXT},
  key::Key,
  unlocked::Unlocked,
};

/// How many contexts can hold a root key at once in this prototype; a
/// further claim waits.
const ROOT_SLOTS: usize = 64;

/// The contexts that hold a root key now, one per slot.
static ROOTS: [AtomicUsize; ROOT_SLOTS] = [const { AtomicUsize::new(NO_CONTEXT) }; ROOT_SLOTS];

/// Frees the slot of a root key when its section returns or unwinds.
struct RootSlot(Option<&'static AtomicUsize>);

impl Drop for RootSlot {
  fn drop(&mut self) {
    if let Some(slot) = self.0 {
      slot.store(NO_CONTEXT, Ordering::Release);
    }
  }
}

/// Runs `f` with a key that holds no lock, the start of every chain of
/// [`KeyedCell::with`](crate::KeyedCell::with).
///
/// A context that already holds a root key further out on its call stack
/// may hold keyed locks, so a second root there would hand out a key the
/// types cannot see through. It panics instead. This is where a callback
/// with a fixed signature, such as `Waker::wake` (#1229), lands: it gets no
/// key, and when it runs on a context that holds one it cannot claim another.
///
/// A host that names no context cannot be checked, and every claim succeeds.
/// When all the slots are taken, the claim waits for one to be freed.
pub fn with_root_key<R>(f: impl FnOnce(&mut Key<Unlocked>) -> R) -> R {
  let _slot = claim(host_context());
  f(&mut Key::new())
}

fn claim(context: Option<usize>) -> RootSlot {
  let Some(context) = context else {
    return RootSlot(None);
  };
  // Only this context writes its own name, and it is busy here, so the scan
  // and the reservation below cannot race with another claim of the same
  // name.
  if ROOTS.iter().any(|slot| slot.load(Ordering::Acquire) == context) {
    panic!("execution context {context} claimed a root lock key while it already holds one");
  }
  loop {
    for slot in &ROOTS {
      if slot.compare_exchange(NO_CONTEXT, context, Ordering::AcqRel, Ordering::Acquire).is_ok() {
        return RootSlot(Some(slot));
      }
    }
    core::hint::spin_loop();
  }
}
