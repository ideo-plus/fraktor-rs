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

//! Model-based tests that replay `specs/switch.qnt` traces against
//! [`Switch`](super::super::Switch) and
//! [`LockedSwitch`](super::super::super::locked_switch::LockedSwitch) via
//! `quint-connect`.
//!
//! Because the driver uses a single worker thread to hold the lock across
//! `acquire`..`release`, this test verifies the single-thread lock/flip/revert
//! contract (`on`, `hasOwner`, `acting`, `actingFrom`, `onAtLock`), not
//! multi-thread S5 contention.

use alloc::format;
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::Switch;
use crate::kernel::{
  sync::Arc,
  tests::{assert_rejects_mutants, pick_bool, run_mbt, TraceMutant},
};

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct SwitchState {
  on: bool,
  #[serde(rename = "hasOwner")]
  has_owner: bool,
  acting: bool,
  #[serde(rename = "actingFrom")]
  acting_from: bool,
  #[serde(rename = "onAtLock")]
  on_at_lock: bool,
}

enum Cmd {
  Acquire,
  FlipAndAct,
  FinishAction(core::result::Result<(), ()>),
  Release,
}

enum Ack {
  Acquired { on_at_lock: bool },
  Acting { acting_from: bool },
  Finished { changed: core::result::Result<bool, ()> },
  Released,
}

const ACK_TIMEOUT: core::time::Duration = core::time::Duration::from_secs(5);

struct WorkerHandle {
  cmd_tx: Option<std::sync::mpsc::Sender<Cmd>>,
  ack_rx: std::sync::mpsc::Receiver<Ack>,
  join: Option<std::thread::JoinHandle<()>>,
  timed_out: bool,
}

impl WorkerHandle {
  fn spawn(switch: Arc<Switch>) -> Self {
    let (cmd_tx, cmd_rx) = std::sync::mpsc::channel::<Cmd>();
    let (ack_tx, ack_rx) = std::sync::mpsc::channel::<Ack>();
    let join = std::thread::spawn(move || {
      while let Ok(cmd) = cmd_rx.recv() {
        match cmd {
          | Cmd::Acquire => {
            switch.locked(|held| {
              let _ = ack_tx.send(Ack::Acquired { on_at_lock: held.is_on() });
              while let Ok(inner) = cmd_rx.recv() {
                match inner {
                  | Cmd::FlipAndAct => {
                    let from = held.is_on();
                    let action = || {
                      let _ = ack_tx.send(Ack::Acting { acting_from: from });
                      match cmd_rx.recv() {
                        | Ok(Cmd::FinishAction(outcome)) => outcome,
                        | _ => Err(()),
                      }
                    };
                    let changed = if from { held.switch_off_with(action) } else { held.switch_on_with(action) };
                    let _ = ack_tx.send(Ack::Finished { changed });
                  },
                  | Cmd::Release => break,
                  | Cmd::Acquire | Cmd::FinishAction(_) => {
                    panic!("unexpected command while holding switch lock");
                  },
                }
              }
            });
            let _ = ack_tx.send(Ack::Released);
          },
          | Cmd::FlipAndAct | Cmd::FinishAction(_) | Cmd::Release => {
            panic!("unexpected command while unlocked");
          },
        }
      }
    });
    Self { cmd_tx: Some(cmd_tx), ack_rx, join: Some(join), timed_out: false }
  }

  fn send(&self, cmd: Cmd) -> Result {
    self
      .cmd_tx
      .as_ref()
      .ok_or_else(|| std::io::Error::other("switch worker channel closed"))?
      .send(cmd)
      .map_err(std::io::Error::other)?;
    Ok(())
  }

  fn recv_ack(&mut self, cmd_name: &str) -> Result<Ack> {
    match self.ack_rx.recv_timeout(ACK_TIMEOUT) {
      | Ok(ack) => Ok(ack),
      | Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
        self.timed_out = true;
        Err(std::io::Error::other(format!("switch worker timed out waiting for ack of `{cmd_name}`")).into())
      },
      | Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
        Err(std::io::Error::other(format!("switch worker disconnected while waiting for ack of `{cmd_name}`")).into())
      },
    }
  }

  fn stop(&mut self) {
    // Dropping the sender closes the channel so every nested recv() returns Err and exits.
    self.cmd_tx.take();
    if let Some(handle) = self.join.take() {
      if !self.timed_out {
        let _ = handle.join();
      }
    }
  }
}

impl Drop for WorkerHandle {
  fn drop(&mut self) {
    self.stop();
  }
}

struct SwitchDriver {
  switch: Arc<Switch>,
  worker: Option<WorkerHandle>,
  acting: bool,
  acting_from: bool,
  on_at_lock: bool,
}

impl Default for SwitchDriver {
  fn default() -> Self {
    Self { switch: Arc::new(Switch::new(false)), worker: None, acting: false, acting_from: false, on_at_lock: false }
  }
}

impl SwitchDriver {
  fn worker_mut(&mut self) -> &mut WorkerHandle {
    self.worker.as_mut().expect("switch worker initialized by init")
  }
}

impl State<SwitchDriver> for SwitchState {
  fn from_driver(driver: &SwitchDriver) -> Result<Self> {
    let has_owner = driver.switch.lock.try_lock().is_none();
    Ok(Self {
      on: driver.switch.is_on(),
      has_owner,
      acting: driver.acting,
      acting_from: driver.acting_from,
      on_at_lock: driver.on_at_lock,
    })
  }
}

impl Driver for SwitchDriver {
  type State = SwitchState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => {
        let start_on = pick_bool(step, "startOn")?;
        self.worker = None;
        let switch = Arc::new(Switch::new(start_on));
        let worker = WorkerHandle::spawn(Arc::clone(&switch));
        self.switch = switch;
        self.worker = Some(worker);
        self.acting = false;
        self.acting_from = start_on;
        self.on_at_lock = start_on;
        Ok(())
      },
      | "acquire" => {
        self.worker_mut().send(Cmd::Acquire)?;
        match self.worker_mut().recv_ack("acquire")? {
          | Ack::Acquired { on_at_lock } => {
            self.on_at_lock = on_at_lock;
            Ok(())
          },
          | _ => Err(std::io::Error::other("expected Ack::Acquired").into()),
        }
      },
      | "flipAndAct" => {
        self.worker_mut().send(Cmd::FlipAndAct)?;
        match self.worker_mut().recv_ack("flipAndAct")? {
          | Ack::Acting { acting_from } => {
            self.acting = true;
            self.acting_from = acting_from;
            Ok(())
          },
          | _ => Err(std::io::Error::other("expected Ack::Acting").into()),
        }
      },
      | "actionSucceeds" => {
        self.worker_mut().send(Cmd::FinishAction(Ok(())))?;
        match self.worker_mut().recv_ack("actionSucceeds")? {
          | Ack::Finished { changed: Ok(true) } => {
            self.acting = false;
            Ok(())
          },
          | _ => Err(std::io::Error::other("expected Ack::Finished(Ok(true))").into()),
        }
      },
      | "actionFails" => {
        self.worker_mut().send(Cmd::FinishAction(Err(())))?;
        match self.worker_mut().recv_ack("actionFails")? {
          | Ack::Finished { changed: Err(()) } => {
            self.acting = false;
            Ok(())
          },
          | _ => Err(std::io::Error::other("expected Ack::Finished(Err(()))").into()),
        }
      },
      | "release" => {
        self.worker_mut().send(Cmd::Release)?;
        match self.worker_mut().recv_ack("release")? {
          | Ack::Released => Ok(()),
          | _ => Err(std::io::Error::other("expected Ack::Released").into()),
        }
      },
      | other => Err(std::io::Error::other(format!("unexpected switch action `{other}`")).into()),
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_mbt() {
  run_mbt("switch_mbt", "../../crates/fraktor-actor/specs/switch.qnt", None, "0x2a03", 50, 25, SwitchDriver::default());
}

type Mutant = TraceMutant<'static, SwitchState>;

// Negative controls (#739): each mutant breaks one rule of the model, and
// the real switch rejects its traces at the first state that differs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn switch_mbt_rejects_each_mutant() {
  assert_rejects_mutants(
    "switch_mbt",
    "../../crates/fraktor-actor/specs/switch.qnt",
    None,
    ("0x2a03", 50, 25),
    &[
      // A failing action leaves the switch flipped.
      Mutant {
        name: "failure-keeps-the-flip",
        from: "acting' = false,\n    on' = actingFrom,",
        to: "acting' = false,\n    on' = on,",
        differs: |model, rust| model.on != rust.on,
      },
      // The holder of the lock reads the opposite of the state.
      Mutant {
        name: "lock-reads-the-opposite",
        from: "onAtLock' = on,",
        to: "onAtLock' = not(on),",
        differs: |model, rust| model.on_at_lock != rust.on_at_lock,
      },
    ],
    SwitchDriver::default,
  );
}
