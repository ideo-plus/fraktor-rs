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

//! Model-based tests that replay `docs/design/specs/frequency_sketch_test.qnt`
//! (`main = "narrow"` and `main = "wide"`) traces against
//! [`CounterMatrix`](super::super::counter_matrix::CounterMatrix) via `quint-connect`.

use alloc::collections::BTreeMap;

use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::super::{
  counter_bits::CounterBits, counter_matrix::CounterMatrix, reset_size::ResetSize, sketch_depth::SketchDepth,
  sketch_width::SketchWidth,
};
use crate::kernel::tests::{pick_i64, pick_value, run_mbt};

const VALUES: [i64; 4] = [0, 1, 2, 3];

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct NarrowState {
  #[serde(rename = "narrow::frequency_sketch::counters")]
  counters: Vec<Vec<i64>>,
  #[serde(rename = "narrow::frequency_sketch::rowSizes")]
  row_sizes: Vec<i64>,
  #[serde(rename = "narrow::frequency_sketch::updatedSize")]
  updated_size: i64,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct WideState {
  #[serde(rename = "wide::frequency_sketch::counters")]
  counters: Vec<Vec<i64>>,
  #[serde(rename = "wide::frequency_sketch::rowSizes")]
  row_sizes: Vec<i64>,
  #[serde(rename = "wide::frequency_sketch::updatedSize")]
  updated_size: i64,
}

#[derive(Clone, Copy)]
struct MatrixShape {
  depth: i32,
  width: i32,
  counter_bits: i32,
  reset_size: i32,
  cells: usize,
}

impl MatrixShape {
  const NARROW: Self = Self { depth: 2, width: 4, counter_bits: 2, reset_size: 10, cells: 32 };
  const WIDE: Self = Self { depth: 3, width: 32, counter_bits: 8, reset_size: 12, cells: 32 };

  fn build_matrix(self) -> CounterMatrix {
    CounterMatrix::new(
      SketchDepth::parse(self.depth).expect("valid depth"),
      SketchWidth::of(self.width, 1).expect("valid width"),
      CounterBits::parse(self.counter_bits).expect("valid counter bits"),
      ResetSize::of(self.reset_size, 1.0),
    )
  }
}

struct CounterMatrixCore {
  shape: MatrixShape,
  matrix: CounterMatrix,
  place: BTreeMap<(i64, i64), i64>,
}

impl CounterMatrixCore {
  fn new(shape: MatrixShape) -> Self {
    Self { shape, matrix: shape.build_matrix(), place: BTreeMap::new() }
  }

  fn apply_step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => {
        let place: BTreeMap<(i64, i64), i64> = pick_value(step, "p")?;
        self.matrix = self.shape.build_matrix();
        self.place = place;
        self.assert_frequency_invariant();
        Ok(())
      },
      | "step" => {
        let v = pick_i64(step, "v")?;
        let mut updated = false;
        for r in 0..self.matrix.depth() {
          let pos = *self
            .place
            .get(&(v, r as i64))
            .ok_or_else(|| std::io::Error::other(format!("missing placement for ({v}, {r})")))?;
          if self.matrix.increment(r, pos as i32) {
            updated = true;
          }
        }
        if updated {
          self.matrix.record_update();
        }
        self.assert_frequency_invariant();
        Ok(())
      },
      | other => Err(std::io::Error::other(format!("unexpected frequency_sketch action `{other}`")).into()),
    }
  }

  fn snapshot(&self) -> (Vec<Vec<i64>>, Vec<i64>, i64) {
    let mut counters = Vec::with_capacity(self.matrix.depth());
    let mut row_sizes = Vec::with_capacity(self.matrix.depth());
    for r in 0..self.matrix.depth() {
      let mut row = Vec::with_capacity(self.shape.cells);
      let mut sum = 0_i64;
      for pos in 0..self.shape.cells {
        let c = i64::from(self.matrix.counter(r, pos as i32));
        sum += c;
        row.push(c);
      }
      counters.push(row);
      row_sizes.push(sum);
    }
    (counters, row_sizes, i64::from(self.matrix.size()))
  }

  fn assert_frequency_invariant(&self) {
    if self.matrix.depth() == 0 {
      return;
    }
    for v in VALUES {
      let mut min_counter = i32::MAX;
      let mut seen = Vec::with_capacity(self.matrix.depth());
      for r in 0..self.matrix.depth() {
        let pos = self.place[&(v, r as i64)] as i32;
        let c = self.matrix.counter(r, pos);
        min_counter = min_counter.min(c);
        seen.push(c);
      }
      assert!(seen.iter().all(|&c| min_counter <= c), "frequency({v}) must not exceed any row counter");
      assert!(seen.contains(&min_counter), "frequency({v}) must equal at least one row counter");
    }
  }
}

struct NarrowDriver(CounterMatrixCore);

impl Default for NarrowDriver {
  fn default() -> Self {
    Self(CounterMatrixCore::new(MatrixShape::NARROW))
  }
}

impl State<NarrowDriver> for NarrowState {
  fn from_driver(driver: &NarrowDriver) -> Result<Self> {
    let (counters, row_sizes, updated_size) = driver.0.snapshot();
    Ok(Self { counters, row_sizes, updated_size })
  }
}

impl Driver for NarrowDriver {
  type State = NarrowState;

  fn step(&mut self, step: &Step) -> Result {
    self.0.apply_step(step)
  }
}

struct WideDriver(CounterMatrixCore);

impl Default for WideDriver {
  fn default() -> Self {
    Self(CounterMatrixCore::new(MatrixShape::WIDE))
  }
}

impl State<WideDriver> for WideState {
  fn from_driver(driver: &WideDriver) -> Result<Self> {
    let (counters, row_sizes, updated_size) = driver.0.snapshot();
    Ok(Self { counters, row_sizes, updated_size })
  }
}

impl Driver for WideDriver {
  type State = WideState;

  fn step(&mut self, step: &Step) -> Result {
    self.0.apply_step(step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn frequency_sketch_narrow_mbt() {
  run_mbt(
    "frequency_sketch_narrow_mbt",
    "../../docs/design/specs/frequency_sketch_test.qnt",
    Some("narrow"),
    "0x2a01",
    40,
    25,
    NarrowDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn frequency_sketch_wide_mbt() {
  run_mbt(
    "frequency_sketch_wide_mbt",
    "../../docs/design/specs/frequency_sketch_test.qnt",
    Some("wide"),
    "0x2a02",
    40,
    25,
    WideDriver::default(),
  );
}
