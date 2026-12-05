// SPDX-License-Identifier: Apache-2.0

//! Tests of the kernel's spin lock through the port's `RawLock`.

use std::panic;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;
use std::thread;

use fraktor_actor_port::sync::{LockFactory, RawLock};

use super::SpinLockFactory;
use crate::kernel::sync::Arc;

#[test]
fn try_lock_runs_the_section_once_on_a_free_lock() {
  let lock = SpinLockFactory.new_lock();
  let runs = AtomicU32::new(0);

  let taken = lock.try_lock(&mut || {
    runs.fetch_add(1, Ordering::SeqCst);
  });

  assert!(taken);
  assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[test]
fn try_lock_from_inside_a_section_of_the_same_lock_fails_without_running() {
  let lock = SpinLockFactory.new_lock();
  let mut inner_taken = None;
  let inner_runs = AtomicU32::new(0);

  lock.lock(&mut || {
    inner_taken = Some(lock.try_lock(&mut || {
      inner_runs.fetch_add(1, Ordering::SeqCst);
    }));
  });

  assert_eq!(inner_taken, Some(false));
  assert_eq!(inner_runs.load(Ordering::SeqCst), 0);
}

#[test]
fn try_lock_fails_while_another_thread_holds_the_lock() {
  let lock: Arc<dyn RawLock> = Arc::from(SpinLockFactory.new_lock());
  let (held_tx, held_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  let holder = {
    let lock = Arc::clone(&lock);
    thread::spawn(move || {
      lock.lock(&mut || {
        held_tx.send(()).expect("the test waits");
        release_rx.recv().expect("the test releases");
      });
    })
  };
  held_rx.recv().expect("the holder takes the lock");
  let runs = AtomicU32::new(0);

  let taken = lock.try_lock(&mut || {
    runs.fetch_add(1, Ordering::SeqCst);
  });
  release_tx.send(()).expect("the holder waits");
  holder.join().expect("the holder");

  assert!(!taken);
  assert_eq!(runs.load(Ordering::SeqCst), 0);
  assert!(lock.try_lock(&mut || {}), "the lock is free once the holder's section ends");
}

#[test]
fn try_lock_succeeds_after_a_section_unwinds() {
  let lock = SpinLockFactory.new_lock();

  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| lock.lock(&mut || panic!("inside the section"))));
  let tried_unwound =
    panic::catch_unwind(panic::AssertUnwindSafe(|| lock.try_lock(&mut || panic!("inside the tried section"))));

  assert!(unwound.is_err());
  assert!(tried_unwound.is_err());
  assert!(lock.try_lock(&mut || {}));
}
