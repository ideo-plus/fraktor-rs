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

//! Model-based tests that replay `specs/fsm_handle_reentry.qnt` traces
//! against [`FsmHandle`](super::super::FsmHandle) via `quint-connect`
//! (#1285).
//!
//! Every state and data value the driver hands the handle shares one hook,
//! which the driver arms before each call. The first `Clone` or `PartialEq`
//! the call runs is the model's user code: it reports whether the handle's
//! lock is held and, when it is free, reads the handle's state name and data.

use alloc::{boxed::Box, format, vec};
use core::any::Any;

use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::{FsmDataCloner, FsmHandle};
use crate::kernel::{
  sync::Arc,
  tests::{assert_rejects_mutants, pick_value, run_mbt, TraceMutant},
};

const SPEC: &str = "../../crates/fraktor-actor/specs/fsm_handle_reentry.qnt";

/// What the user code read, recorded when the hook runs.
#[derive(Clone, Copy, Default)]
struct Nested {
  holds_lock: bool,
  name: i64,
  data: i64,
}

type Handle = FsmHandle<Value, Value>;

/// The hook every value shares: armed with the handle, it reads the handle
/// once on the first `Clone` or `PartialEq` and records what it read.
#[derive(Default)]
struct Hook {
  armed: spin::Mutex<Option<Handle>>,
  nested: spin::Mutex<Option<Nested>>,
}

impl Hook {
  fn run(&self) {
    let handle = self.armed.lock().take();
    let Some(handle) = handle else {
      return;
    };
    let holds_lock = handle.shared.try_lock().is_none();
    let nested = if holds_lock {
      Nested { holds_lock, ..Nested::default() }
    } else {
      Nested {
        holds_lock,
        name: handle.state_name().map_or(0, |state| state.value),
        data: handle.state_data().map_or(0, |data| data.value),
      }
    };
    *self.nested.lock() = Some(nested);
  }
}

struct Value {
  value: i64,
  hook: Arc<Hook>,
}

impl Clone for Value {
  fn clone(&self) -> Self {
    self.hook.run();
    Self { value: self.value, hook: Arc::clone(&self.hook) }
  }
}

impl PartialEq for Value {
  fn eq(&self, other: &Self) -> bool {
    self.hook.run();
    self.value == other.value
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HandleState {
  snap_name: i64,
  snap_data: i64,
  holds_lock: bool,
  nested_name: i64,
  nested_data: i64,
  last_name: i64,
  last_data: i64,
  last_found: bool,
}

struct HandleDriver {
  handle: Handle,
  hook: Arc<Hook>,
  nested: Nested,
  last_name: i64,
  last_data: i64,
  last_found: bool,
}

impl Default for HandleDriver {
  fn default() -> Self {
    Self {
      handle: Handle::new(),
      hook: Arc::new(Hook::default()),
      nested: Nested::default(),
      last_name: 0,
      last_data: 0,
      last_found: false,
    }
  }
}

fn cloner() -> FsmDataCloner<Value> {
  Arc::new(|data: &Value| {
    let copy: Box<dyn Any + Send + Sync> = Box::new(data.clone());
    Arc::from(copy)
  })
}

impl HandleDriver {
  fn value(&self, value: i64) -> Value {
    Value { value, hook: Arc::clone(&self.hook) }
  }

  /// Runs `call` with the hook armed and records what its user code read.
  fn with_user_code<T>(&mut self, name: &str, call: impl FnOnce(&Self) -> T) -> Result<T> {
    *self.hook.nested.lock() = None;
    *self.hook.armed.lock() = Some(self.handle.clone());
    let answer = call(self);
    self.hook.armed.lock().take();
    let nested = self.hook.nested.lock().take();
    self.nested = nested.ok_or_else(|| std::io::Error::other(format!("`{name}` ran no user code")))?;
    Ok(answer)
  }
}

impl State<HandleDriver> for HandleState {
  fn from_driver(driver: &HandleDriver) -> Result<Self> {
    let Some(shared) = driver.handle.shared.try_lock() else {
      return Err(std::io::Error::other("the handle's lock is held between steps").into());
    };
    let (snap_name, snap_data) = match &shared.snapshot {
      | Some((state, data)) => (state.value, data.downcast_ref::<Value>().map_or(-1, |data| data.value)),
      | None => (0, 0),
    };
    Ok(Self {
      snap_name,
      snap_data,
      holds_lock: driver.nested.holds_lock,
      nested_name: driver.nested.name,
      nested_data: driver.nested.data,
      last_name: driver.last_name,
      last_data: driver.last_data,
      last_found: driver.last_found,
    })
  }
}

impl Driver for HandleDriver {
  type State = HandleState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => {
        *self = Self::default();
        Ok(())
      },
      | "install" => {
        let (state, data) = (self.value(pick_value(step, "s")?), self.value(pick_value(step, "d")?));
        self.with_user_code("install", |driver| driver.handle.install(Some((&state, &data)), cloner()))?;
        self.handle.set_state_names(vec![self.value(1)]);
        Ok(())
      },
      | "write" => {
        let (state, data) = (self.value(pick_value(step, "s")?), self.value(pick_value(step, "d")?));
        self.with_user_code("write", |driver| driver.handle.write_snapshot(&state, &data))
      },
      | "readName" => {
        self.last_name = self.with_user_code("readName", |driver| driver.handle.state_name())?.map_or(0, |s| s.value);
        Ok(())
      },
      | "readData" => {
        self.last_data = self.with_user_code("readData", |driver| driver.handle.state_data())?.map_or(0, |d| d.value);
        Ok(())
      },
      | "hasState" => {
        let asked = self.value(pick_value(step, "s")?);
        self.last_found = self.with_user_code("hasState", |driver| driver.handle.has_state_function(&asked))?;
        Ok(())
      },
      | other => Err(std::io::Error::other(format!("unexpected handle action `{other}`")).into()),
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_handle_mbt() {
  run_mbt("fsm_handle_mbt", SPEC, None, "0x1285", 50, 12, HandleDriver::default());
}

type Mutant = TraceMutant<'static, HandleState>;

// Negative controls: each mutant states a broken handle, and the real handle
// rejects its traces at the first state that differs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn fsm_handle_mbt_rejects_each_mutant() {
  assert_rejects_mutants(
    "fsm_handle_mbt",
    SPEC,
    None,
    ("0x1285", 50, 12),
    &[
      // The handle before #1285: the user code runs under the lock, and a
      // read of the same handle from it never returns.
      Mutant {
        name: "user-code-under-the-lock",
        from: "    holdsLock' = false,\n    nestedName' = name,",
        to: "    holdsLock' = true,\n    nestedName' = name,",
        differs: |model, rust| model.holds_lock != rust.holds_lock,
      },
      // A write publishes before its user code runs, so the user code reads
      // the values being written.
      Mutant {
        name: "publish-before-user-code",
        from: "    installed,\n    userCodeReads(snapName, snapData),\n    installed' = installed,",
        to: "    installed,\n    userCodeReads(s, d),\n    installed' = installed,",
        differs: |model, rust| (model.nested_name, model.nested_data) != (rust.nested_name, rust.nested_data),
      },
    ],
    HandleDriver::default,
  );
}
