// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Replays the runs of crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt
// on a real StashBuffer (#1312). A `lend(i)` step reads the message at
// position `i` with `exists` and replays the next steps inside that read, up
// to the `giveBack` that ends it. The fixtures come from
// scripts/quint_fixtures/stash_buffer_lending.py.

use std::{
  any::Any,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Mutex},
};

use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  stash::StashBuffer,
};
use fraktor_testkit_typed::behavior_test_kit::StubbedActorContext;
use serde::Deserialize;

const CAPACITY: usize = 3;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Observed {
  entries: Vec<u32>,
  loans: Vec<u32>,
  delivered: Vec<u32>,
  failures: u32,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  buffer: Observed,
}

struct Replay {
  buffer: StashBuffer<u32>,
  context: StubbedActorContext<u32>,
  delivered: Arc<Mutex<Vec<u32>>>,
  next_id: u32,
  failures: u32,
  loans: Vec<u32>,
}

impl Replay {
  fn new() -> Self {
    Self {
      buffer: StashBuffer::new(CAPACITY),
      context: StubbedActorContext::new("StashBufferLendingMbt"),
      delivered: Arc::new(Mutex::new(Vec::new())),
      next_id: 0,
      failures: 0,
      loans: Vec::new(),
    }
  }

  fn recording(&self) -> Behavior<u32> {
    let delivered = self.delivered.clone();
    Behaviors::receive(move |_: &mut dyn ActorContext<u32>, id: u32| {
      delivered.lock().expect("delivered").push(id);
      Behaviors::same()
    })
  }

  // What the buffer shows. While a read holds a message, the buffer cannot
  // be walked, so only its size is compared then.
  fn observe(&self, model: &Observed) -> Observed {
    let entries = if self.loans.is_empty() {
      let mut entries = Vec::new();
      self.buffer.for_each(|id| entries.push(*id));
      entries
    } else if self.buffer.size() == model.entries.len() {
      model.entries.clone()
    } else {
      vec![0; self.buffer.size()]
    };
    Observed {
      entries,
      loans: self.loans.clone(),
      delivered: self.delivered.lock().expect("delivered").clone(),
      failures: self.failures,
    }
  }

  fn check(&self, row: &Row) -> Result<(), Box<Diverged>> {
    let buffer = self.observe(&row.state);
    if buffer == row.state {
      Ok(())
    } else {
      Err(Box::new(Diverged { step: row.action.clone(), model: row.state.clone(), buffer }))
    }
  }

  // Counts a refusal of a lent message, and lets any other panic through.
  fn refused(&mut self, failure: Box<dyn Any + Send>, position: usize) {
    let expected = format!("StashBuffer: the message at position {position} is lent out");
    match failure.downcast_ref::<String>() {
      | Some(reason) if reason.starts_with(&expected) => self.failures += 1,
      | _ => panic::resume_unwind(failure),
    }
  }

  // Replays rows from `next` until the run ends or a `giveBack` ends the
  // read this call runs in; returns the index after the last row it took.
  fn replay(&mut self, rows: &[Row], mut next: usize) -> Result<usize, Box<Diverged>> {
    while let Some(row) = rows.get(next) {
      next += 1;
      match row.action.as_str() {
        | "init" => {},
        | "stash" => {
          self.next_id += 1;
          self.buffer.stash(self.next_id);
        },
        | "clear" => self.buffer.clear(),
        | "takeHead" => {
          let behavior = self.recording();
          let buffer = self.buffer.clone();
          let context = &mut self.context;
          if let Err(failure) = panic::catch_unwind(AssertUnwindSafe(|| buffer.unstash(context, behavior, 1, |id| id)))
          {
            self.refused(failure, 0);
          }
        },
        | "giveBack" => return Ok(next),
        | lend if lend.starts_with("lend(") => {
          let position: usize = lend["lend(".len()..lend.len() - 1].parse().expect("a position");
          next = self.lend(rows, row, next, position)?;
          continue;
        },
        | other => panic!("unmapped Quint action {other}"),
      }
      self.check(row)?;
    }
    Ok(next)
  }

  // Reads the message at `position` and replays the following rows inside
  // the read. It checks the `lend` row itself: inside the read when it
  // succeeds, and the `giveBack` that ends it once the read returns.
  fn lend(&mut self, rows: &[Row], row: &Row, next: usize, position: usize) -> Result<usize, Box<Diverged>> {
    let buffer = self.buffer.clone();
    let mut seen = 0;
    let mut inside: Option<Result<usize, Box<Diverged>>> = None;
    let read = panic::catch_unwind(AssertUnwindSafe(|| {
      buffer.exists(|id| {
        if seen < position {
          seen += 1;
          return false;
        }
        self.loans.push(*id);
        inside = Some(self.check(row).and_then(|()| self.replay(rows, next)));
        self.loans.pop();
        true
      })
    }));
    if let Err(failure) = read {
      // The read walks from the head, so it fails at the first message
      // that is lent out before this step.
      let before = &rows[next - 2].state;
      let at = before.entries.iter().position(|id| before.loans.contains(id)).unwrap_or(position);
      self.refused(failure, at);
      self.check(row)?;
      return Ok(next);
    }
    let after = inside.expect("the read reaches its message")?;
    self.check(&rows[after - 1])?;
    Ok(after)
  }
}

fn runs(json: &str) -> Vec<(String, Vec<Row>)> {
  let runs: serde_json::Map<String, serde_json::Value> = serde_json::from_str(json).expect("the Quint fixture decodes");
  runs
    .into_iter()
    .map(|(run, rows)| (run, serde_json::from_value(rows).expect("each row carries the observed fields")))
    .collect()
}

fn replay(rows: &[Row]) -> Result<(), Box<Diverged>> {
  let mut replay = Replay::new();
  let end = replay.replay(rows, 0)?;
  assert_eq!(end, rows.len(), "every row is replayed");
  Ok(())
}

#[test]
fn stash_buffer_lending_replays_the_selected_runs() {
  let runs = runs(include_str!("stash_buffer_lending_traces.json"));
  assert_eq!(runs.len(), 5, "every run of the fixture is replayed");
  for (run, rows) in runs {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

// Replays the only run of a broken model's fixture, which must part from the
// real buffer at `step`, and hands both sides of that step to `parted`.
fn rejects(json: &str, run: &str, step: &str, parted: impl Fn(&Observed, &Observed) -> bool) {
  let runs = runs(json);
  assert_eq!(runs.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(), [run], "the broken run is replayed");
  for (run, rows) in runs {
    match replay(&rows).map_err(|diverged| *diverged) {
      | Err(Diverged { step: at, model, buffer }) if at == step && parted(&model, &buffer) => {},
      | Ok(()) => panic!("{run}: the buffer follows the broken model"),
      | Err(diverged) => panic!("{run}: the replay must part at {step}: {diverged:?}"),
    }
  }
}

// The broken buffer removes a lent head before it refuses to take it, so the
// message is lost. The real buffer keeps it.
#[test]
fn stash_buffer_lending_rejects_a_take_that_removes_the_lent_head() {
  rejects(
    include_str!("stash_buffer_lending_takes_the_lent_head_traces.json"),
    "takeLentHeadTest",
    "takeHead",
    |model, buffer| model.entries == [2] && buffer.entries.len() == 2 && buffer.failures == 1,
  );
}

// The broken buffer does not mark a read message lent, so the same message
// is read twice at once. The real buffer refuses the second read.
#[test]
fn stash_buffer_lending_rejects_a_read_that_does_not_mark_the_message() {
  rejects(
    include_str!("stash_buffer_lending_reads_without_marking_traces.json"),
    "lendAgainTest",
    "lend(0)",
    |model, buffer| model.loans == [1, 1] && model.failures == 0 && buffer.loans == [1] && buffer.failures == 1,
  );
}

// The broken buffer delivers a lent head while its read still holds it. The
// real buffer refuses to take it and delivers nothing.
#[test]
fn stash_buffer_lending_rejects_a_take_that_delivers_the_lent_head() {
  rejects(
    include_str!("stash_buffer_lending_delivers_the_lent_head_traces.json"),
    "takeLentHeadTest",
    "takeHead",
    |model, buffer| model.delivered == [1] && buffer.delivered.is_empty() && buffer.failures == 1,
  );
}
