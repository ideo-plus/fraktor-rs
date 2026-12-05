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

//! User code the handle calls (the state's and the data's `Clone` and
//! `PartialEq`, and the machine's data cloner) may read the same handle
//! and returns (#1285). Pekko's `TestFSMRef.stateName` and `stateData`
//! read the actor's fields without a lock, so the state's own code may
//! read them again.

use alloc::boxed::Box;
use alloc::vec;
use core::any::Any;
use core::fmt;
use core::time::Duration;
use std::sync::mpsc;
use std::thread;

use super::FsmDataCloner;
use super::FsmHandle;
use crate::kernel::sync::Arc;

mod fsm_handle_mbt_test;

const RETURN_TIMEOUT: Duration = Duration::from_secs(5);

type Hook = Arc<spin::Mutex<Option<Box<dyn FnOnce() + Send>>>>;

/// A state or data value whose `Clone` and `PartialEq` run a hook once,
/// as user code that reads the handle does. Copies share the hook.
struct Reading {
  value: u8,
  hook: Hook,
}

impl Reading {
  fn new(value: u8) -> Self {
    Self { value, hook: Arc::new(spin::Mutex::new(None)) }
  }

  fn arm(&self, hook: impl FnOnce() + Send + 'static) {
    *self.hook.lock() = Some(Box::new(hook));
  }

  fn run_hook(&self) {
    let hook = self.hook.lock().take();
    if let Some(hook) = hook {
      hook();
    }
  }
}

impl Clone for Reading {
  fn clone(&self) -> Self {
    self.run_hook();
    Self { value: self.value, hook: Arc::clone(&self.hook) }
  }
}

impl PartialEq for Reading {
  fn eq(&self, other: &Self) -> bool {
    self.run_hook();
    other.run_hook();
    self.value == other.value
  }
}

impl fmt::Debug for Reading {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Reading({})", self.value)
  }
}

type Handle = FsmHandle<Reading, Reading>;

fn cloner() -> FsmDataCloner<Reading> {
  Arc::new(|data: &Reading| {
    let copy: Box<dyn Any + Send + Sync> = Box::new(data.clone());
    Arc::from(copy)
  })
}

/// Runs `call` on a thread of its own and returns its result, failing
/// the test when it spins on the handle's lock instead of returning.
fn returns<T: Send + 'static>(call: impl FnOnce() -> T + Send + 'static) -> T {
  let (tx, rx) = mpsc::channel();
  thread::spawn(move || {
    let _sent = tx.send(call());
  });
  rx.recv_timeout(RETURN_TIMEOUT).expect("the handle did not return while user code read it")
}

/// A slot the hook writes what it read into.
fn slot<T: Send + 'static>() -> Arc<spin::Mutex<Option<T>>> {
  Arc::new(spin::Mutex::new(None))
}

fn installed(state: u8, data: u8) -> (Handle, Reading, Reading) {
  let handle = Handle::new();
  let state = Reading::new(state);
  let data = Reading::new(data);
  handle.install(Some((&state, &data)), cloner());
  (handle, state, data)
}

#[test]
fn state_name_returns_when_the_state_clone_reads_the_handle() {
  let (handle, state, _data) = installed(1, 10);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  state.arm(move || *written.lock() = Some(reader.state_data().map(|data| data.value)));

  let name = returns(move || handle.state_name().map(|state| state.value));

  assert_eq!(name, Some(1));
  assert_eq!(*seen.lock(), Some(Some(10)));
}

#[test]
fn state_data_returns_when_the_data_clone_reads_the_handle() {
  let (handle, _state, data) = installed(1, 10);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  data.arm(move || *written.lock() = Some(reader.state_name().map(|state| state.value)));

  let read = returns(move || handle.state_data().map(|data| data.value));

  assert_eq!(read, Some(10));
  assert_eq!(*seen.lock(), Some(Some(1)));
}

#[test]
fn write_snapshot_runs_the_cloner_before_publishing() {
  let (handle, _state, _data) = installed(1, 10);
  let next_state = Reading::new(2);
  let next_data = Reading::new(20);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  next_data.arm(move || *written.lock() = Some(reader.state_name().map(|state| state.value)));

  let writer = handle.clone();
  returns(move || writer.write_snapshot(&next_state, &next_data));

  assert_eq!(*seen.lock(), Some(Some(1)), "the cloner reads the snapshot written before it");
  assert_eq!(handle.state_data().map(|data| data.value), Some(20));
  assert_eq!(handle.state_name().map(|state| state.value), Some(2));
}

#[test]
fn install_runs_the_cloner_before_publishing() {
  let (handle, _state, _data) = installed(1, 10);
  let next_state = Reading::new(3);
  let next_data = Reading::new(30);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  next_state.arm(move || *written.lock() = Some(reader.state_data().map(|data| data.value)));

  let writer = handle.clone();
  returns(move || writer.install(Some((&next_state, &next_data)), cloner()));

  assert_eq!(*seen.lock(), Some(Some(10)), "the state's clone reads the snapshot installed before it");
  assert_eq!(handle.state_name().map(|state| state.value), Some(3));
}

#[test]
fn has_state_function_returns_when_the_state_eq_reads_the_handle() {
  let (handle, _state, _data) = installed(1, 10);
  handle.set_state_names(vec![Reading::new(1), Reading::new(2)]);
  let asked = Reading::new(2);
  let seen = slot();
  let (reader, written) = (handle.clone(), seen.clone());
  asked.arm(move || *written.lock() = Some(reader.state_name().map(|state| state.value)));

  let found = returns(move || handle.has_state_function(&asked));

  assert!(found);
  assert_eq!(*seen.lock(), Some(Some(1)));
}
