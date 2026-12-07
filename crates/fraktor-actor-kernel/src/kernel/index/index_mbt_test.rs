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

//! Model-based tests that replay `specs/index_reentry.qnt` traces against
//! [`Index`](super::super::Index) via `quint-connect` (#1283).
//!
//! A worker thread makes the outer writes. Its comparator is the model's user
//! code: once armed, the first call reports whether the worker holds the
//! index's lock, then runs the nested reads and writes the driver sends,
//! until the driver lets it return. Every key holds at most the value `1`, so
//! the comparator runs once per attempt of a write whose key is present.

use alloc::{collections::BTreeSet, format};
use core::{
  cmp::Ordering,
  sync::atomic::{AtomicBool, Ordering as AtomicOrdering},
};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};

use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::Index;
use crate::kernel::{
  sync::{Arc, Weak},
  tests::{assert_rejects_mutants, pick_enum, pick_value, run_mbt, TraceMutant},
};

const SPEC: &str = "../../crates/fraktor-actor/specs/index_reentry.qnt";
const VALUE: u8 = 1;
const ACK_TIMEOUT: core::time::Duration = core::time::Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  Idle,
  InUserCode,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum OpKind {
  Put,
  Remove,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IndexState {
  present: BTreeSet<u8>,
  phase: Phase,
  holds_lock: bool,
  last_result: bool,
  last_nested: bool,
  last_read: bool,
}

/// What the driver tells the worker: an outer write, or, while the worker is
/// in its comparator, a nested call or the return from the comparator.
enum Cmd {
  Outer(OpKind, u8),
  Read(u8),
  Write(OpKind, u8),
  Return { arm_again: bool },
}

enum Ack {
  InUserCode { holds_lock: bool },
  Finished(bool),
  Read(bool),
  Nested(bool),
}

type Probed = Index<u8, u8>;

/// The worker's side of the comparator.
struct UserCode {
  armed: AtomicBool,
  index: spin::Once<Weak<Probed>>,
  cmd_rx: spin::Mutex<Receiver<Cmd>>,
  ack_tx: spin::Mutex<Sender<Ack>>,
}

impl UserCode {
  fn ack(&self, ack: Ack) {
    let _ = self.ack_tx.lock().send(ack);
  }

  fn recv(&self) -> Option<Cmd> {
    self.cmd_rx.lock().recv().ok()
  }

  /// Runs the nested calls the driver sends, when armed; disarmed, the
  /// comparator only compares.
  fn run(&self) {
    if !self.armed.swap(false, AtomicOrdering::SeqCst) {
      return;
    }
    let Some(index) = self.index.get().and_then(Weak::upgrade) else {
      return;
    };
    // The probe's own guard is dropped before the ack, so the driver never
    // sees it as the caller's lock.
    let holds_lock = index.table.try_with(|_| ()).is_none();
    self.ack(Ack::InUserCode { holds_lock });
    while let Some(cmd) = self.recv() {
      match cmd {
        | Cmd::Read(key) => self.ack(Ack::Read(!index.value_iterator(&key).is_empty())),
        | Cmd::Write(OpKind::Put, key) => self.ack(Ack::Nested(index.put(key, VALUE))),
        | Cmd::Write(OpKind::Remove, key) => self.ack(Ack::Nested(index.remove(&key, &VALUE))),
        | Cmd::Return { arm_again } => {
          self.armed.store(arm_again, AtomicOrdering::SeqCst);
          return;
        },
        | Cmd::Outer(..) => panic!("an outer write was sent while the worker is in user code"),
      }
    }
  }
}

struct IndexDriver {
  index: Arc<Probed>,
  user_code: Arc<UserCode>,
  cmd_tx: Option<Sender<Cmd>>,
  ack_rx: Option<Receiver<Ack>>,
  worker: Option<std::thread::JoinHandle<()>>,
  timed_out: bool,
  phase: Phase,
  holds_lock: bool,
  last_result: bool,
  last_nested: bool,
  last_read: bool,
}

impl IndexDriver {
  fn start() -> Self {
    let (cmd_tx, cmd_rx) = channel::<Cmd>();
    let (ack_tx, ack_rx) = channel::<Ack>();
    let user_code = Arc::new(UserCode {
      armed: AtomicBool::new(false),
      index: spin::Once::new(),
      cmd_rx: spin::Mutex::new(cmd_rx),
      ack_tx: spin::Mutex::new(ack_tx),
    });
    let in_comparator = Arc::clone(&user_code);
    let index = Arc::new(Index::new(2, move |a: &u8, b: &u8| -> Ordering {
      in_comparator.run();
      a.cmp(b)
    }));
    user_code.index.call_once(|| Arc::downgrade(&index));
    let in_worker = Arc::clone(&user_code);
    let worker_index = Arc::clone(&index);
    let worker = std::thread::spawn(move || {
      while let Some(cmd) = in_worker.recv() {
        let answer = match cmd {
          | Cmd::Outer(OpKind::Put, key) => worker_index.put(key, VALUE),
          | Cmd::Outer(OpKind::Remove, key) => worker_index.remove(&key, &VALUE),
          | Cmd::Read(_) | Cmd::Write(..) | Cmd::Return { .. } => {
            panic!("a nested call was sent while the worker is not in user code")
          },
        };
        in_worker.ack(Ack::Finished(answer));
      }
    });
    Self {
      index,
      user_code,
      cmd_tx: Some(cmd_tx),
      ack_rx: Some(ack_rx),
      worker: Some(worker),
      timed_out: false,
      phase: Phase::Idle,
      holds_lock: false,
      last_result: false,
      last_nested: false,
      last_read: false,
    }
  }

  fn exchange(&mut self, cmd: Cmd, name: &str) -> Result<Ack> {
    let sent = self.cmd_tx.as_ref().map(|tx| tx.send(cmd).is_ok()).unwrap_or(false);
    if !sent {
      return Err(std::io::Error::other(format!("the index worker is gone before `{name}`")).into());
    }
    let ack_rx = self.ack_rx.as_ref().ok_or_else(|| std::io::Error::other("no ack channel"))?;
    match ack_rx.recv_timeout(ACK_TIMEOUT) {
      | Ok(ack) => Ok(ack),
      | Err(RecvTimeoutError::Timeout) => {
        self.timed_out = true;
        Err(std::io::Error::other(format!("the index did not answer `{name}` within {ACK_TIMEOUT:?}")).into())
      },
      | Err(RecvTimeoutError::Disconnected) => {
        Err(std::io::Error::other(format!("the index worker ended while answering `{name}`")).into())
      },
    }
  }

  /// Records how an outer write went on: into its user code, or finished.
  fn outer(&mut self, ack: &Ack, name: &str) -> Result {
    match ack {
      | Ack::InUserCode { holds_lock } => {
        self.phase = Phase::InUserCode;
        self.holds_lock = *holds_lock;
      },
      | Ack::Finished(answer) => {
        self.user_code.armed.store(false, AtomicOrdering::SeqCst);
        self.phase = Phase::Idle;
        self.last_result = *answer;
      },
      | Ack::Read(_) | Ack::Nested(_) => {
        return Err(std::io::Error::other(format!("`{name}` was answered as a nested call")).into());
      },
    }
    Ok(())
  }

  fn nested(&mut self, cmd: Cmd, name: &str) -> Result<bool> {
    match self.exchange(cmd, name)? {
      | Ack::Read(answer) | Ack::Nested(answer) => Ok(answer),
      | Ack::InUserCode { .. } | Ack::Finished(_) => {
        Err(std::io::Error::other(format!("`{name}` was answered as an outer write")).into())
      },
    }
  }

  fn stop(&mut self) {
    // Closing the command channel ends the worker's loops.
    self.cmd_tx.take();
    if let Some(worker) = self.worker.take() {
      if !self.timed_out {
        let _ = worker.join();
      }
    }
  }
}

impl Default for IndexDriver {
  fn default() -> Self {
    Self::start()
  }
}

impl Drop for IndexDriver {
  fn drop(&mut self) {
    self.stop();
  }
}

impl State<IndexDriver> for IndexState {
  fn from_driver(driver: &IndexDriver) -> Result<Self> {
    // The worker is parked between steps; with the fix it never holds the
    // lock then. Reading through `try_lock` keeps a held lock from hanging
    // the replay.
    let Some(table) = driver.index.table.try_with(|current| Arc::clone(current)) else {
      return Err(std::io::Error::other("the index's lock is held between steps").into());
    };
    Ok(Self {
      present: table.keys().map(|key| **key).collect(),
      phase: driver.phase,
      holds_lock: driver.holds_lock,
      last_result: driver.last_result,
      last_nested: driver.last_nested,
      last_read: driver.last_read,
    })
  }
}

impl Driver for IndexDriver {
  type State = IndexState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => {
        self.stop();
        *self = Self::start();
        Ok(())
      },
      | "begin" => {
        let kind: OpKind = pick_enum(step, "kind")?;
        let key: u8 = pick_value(step, "key")?;
        self.user_code.armed.store(true, AtomicOrdering::SeqCst);
        let ack = self.exchange(Cmd::Outer(kind, key), "begin")?;
        self.outer(&ack, "begin")
      },
      | "nestedRead" => {
        let key: u8 = pick_value(step, "key")?;
        self.last_read = self.nested(Cmd::Read(key), "nestedRead")?;
        Ok(())
      },
      | "nestedPut" => {
        let key: u8 = pick_value(step, "key")?;
        self.last_nested = self.nested(Cmd::Write(OpKind::Put, key), "nestedPut")?;
        Ok(())
      },
      | "nestedRemove" => {
        let key: u8 = pick_value(step, "key")?;
        self.last_nested = self.nested(Cmd::Write(OpKind::Remove, key), "nestedRemove")?;
        Ok(())
      },
      // The model says the snapshot is still current (or the put changes
      // nothing): the write must end without calling user code again.
      | "finish" => {
        let ack = self.exchange(Cmd::Return { arm_again: false }, "finish")?;
        if matches!(ack, Ack::InUserCode { .. }) {
          return Err(std::io::Error::other("`finish` called the comparator again").into());
        }
        self.outer(&ack, "finish")
      },
      // The model says another write was published: the write must take a new
      // snapshot, and call user code again when its key is still present.
      | "retry" => {
        let ack = self.exchange(Cmd::Return { arm_again: true }, "retry")?;
        self.outer(&ack, "retry")
      },
      | other => Err(std::io::Error::other(format!("unexpected index action `{other}`")).into()),
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn index_mbt() {
  run_mbt("index_mbt", SPEC, None, "0x1283", 50, 25, IndexDriver::default());
}

type Mutant = TraceMutant<'static, IndexState>;

// Negative controls: each mutant states a broken index, and the real index
// rejects its traces at the first state that differs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn index_mbt_rejects_each_mutant() {
  assert_rejects_mutants(
    "index_mbt",
    SPEC,
    None,
    ("0x1283", 50, 25),
    &[
      // The index before #1283: the comparator runs under the lock.
      Mutant {
        name: "user-code-under-the-lock",
        from: "seenPresent' = present,\n    holdsLock' = false,",
        to: "seenPresent' = present,\n    holdsLock' = true,",
        differs: |model, rust| model.holds_lock != rust.holds_lock,
      },
      // A write publishes its stale snapshot over a nested write.
      Mutant {
        name: "publish-over-a-newer-table",
        from: "opKind == Put or seen == version,",
        to: "opKind == Put or true,",
        differs: |model, rust| model.present != rust.present || model.last_result != rust.last_result,
      },
    ],
    IndexDriver::default,
  );
}
