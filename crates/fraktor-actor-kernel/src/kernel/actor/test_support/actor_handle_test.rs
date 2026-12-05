// SPDX-License-Identifier: Apache-2.0

//! The snapshot's own `Clone` may read the same handle and returns
//! (#1285). Pekko's `TestActorRef.underlyingActor` reads the actor's
//! field without a lock, so the value's code may read it again.

use alloc::boxed::Box;
use core::time::Duration;
use std::sync::mpsc;
use std::thread;

use super::ActorHandle;
use crate::kernel::actor::ReceiveTimeoutSetting;
use crate::kernel::sync::Arc;

/// A snapshot whose `Clone` reads the handle it sits in, once.
struct Reading {
  value: u32,
  handle: Arc<spin::Mutex<Option<ActorHandle>>>,
  seen: Arc<spin::Mutex<Option<u64>>>,
}

impl Clone for Reading {
  fn clone(&self) -> Self {
    let handle = self.handle.lock().take();
    if let Some(handle) = handle {
      *self.seen.lock() = Some(handle.processed_sequence());
    }
    Self { value: self.value, handle: Arc::clone(&self.handle), seen: Arc::clone(&self.seen) }
  }
}

#[test]
fn read_snapshot_returns_when_the_snapshot_clone_reads_the_handle() {
  let handle = ActorHandle::new();
  let seen = Arc::new(spin::Mutex::new(None));
  let reading = Reading { value: 73, handle: Arc::new(spin::Mutex::new(None)), seen: Arc::clone(&seen) };
  let armed = Arc::clone(&reading.handle);
  handle.note_probe(4, Some(Box::new(reading)), ReceiveTimeoutSetting::Undefined);
  *armed.lock() = Some(handle.clone());

  let (tx, rx) = mpsc::channel();
  let reader = handle.clone();
  thread::spawn(move || {
    let _sent = tx.send(reader.read_snapshot::<Reading>().map(|snapshot| snapshot.value));
  });
  let read = rx.recv_timeout(Duration::from_secs(5)).expect("the handle did not return while the snapshot read it");

  assert_eq!(read, Some(73));
  assert_eq!(*seen.lock(), Some(4));
}
