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

//! Model-based tests that replay `specs/function_ref.qnt` traces against
//! [`FunctionRef`](crate::kernel::actor::FunctionRef) and
//! [`Executor`](super::super::Executor) via `quint-connect`.
//!
//! The stepped stop of a parent (#637) is one call to the implementation:
//! its references end inside that call, and a termination callback is the
//! only place where something else can happen between two of them. So the
//! driver keeps the steps the model takes between `beginStopStep` and
//! `finishStop` as a script, runs the real stop at `finishStop` with
//! termination callbacks that play the script back, and compares the
//! states only once the stop has ended.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::ToString,
  vec::Vec,
};
use core::panic::AssertUnwindSafe;
use core::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use super::{death_watch_executor, Actor, ActorContext, ActorRef, EventStreamBus, Executor, Message, Props};
use crate::kernel::tests::UnwindCatcher;
use crate::kernel::{
  actor::{DeadLetter, FunctionRef, Terminated},
  event::EventClass,
  executor::GatedExecutor,
  sync::{Arc, Weak},
  tests::{
    assert_all_rejected, assert_rejects_mutants, pick_i64, pick_value, rejected_as_named, run_mbt, run_mbt_with_step,
    TraceMutant,
  },
};

const PROBE_ID: i64 = 999;

struct Payload;

/// The value a termination callback panics with when the model's
/// `callbackFails` asks it to.
struct CallbackFailure;

/// What the termination callbacks do while the real stop of a parent runs.
struct StopScript {
  /// The references a callback stops right after the given reference ends.
  after: Vec<(ActorRef, Vec<(ActorRef, FunctionRef)>)>,
  /// The handle whose end makes a callback panic.
  fail_at: Option<ActorRef>,
}

impl StopScript {
  fn take_after(&mut self, stopped: &ActorRef) -> Vec<(ActorRef, FunctionRef)> {
    let index = self.after.iter().position(|(ended, _)| ended == stopped);
    index.map(|index| self.after.remove(index).1).unwrap_or_default()
  }

  fn take_failure(&mut self, stopped: &ActorRef) -> bool {
    if self.fail_at.as_ref() == Some(stopped) {
      self.fail_at = None;
      return true;
    }
    false
  }
}

/// The model's stepped stop of a parent, from `beginStopStep` to
/// `finishStop`.
struct SteppedStop {
  actor: i64,
  /// The parent's references the stop has not reached yet, in registration
  /// order (the model's `pending`).
  pending: Vec<i64>,
  /// The references the stop itself ended so far, in order.
  ended: Vec<i64>,
  /// The references a callback stops before any of the parent's ended.
  before: Vec<i64>,
  /// The references a callback stops right after the given one ended.
  after: Vec<(i64, Vec<i64>)>,
  /// Every reference a callback stopped during this stop.
  removed: BTreeSet<i64>,
  fails: bool,
}

#[derive(Debug, Default, PartialEq, Eq)]
struct PairMultiset(BTreeMap<(i64, i64), usize>);

impl PairMultiset {
  fn record(&mut self, pair: (i64, i64)) {
    *self.0.entry(pair).or_insert(0) += 1;
  }
}

impl<'de> Deserialize<'de> for PairMultiset {
  fn deserialize<D>(deserializer: D) -> core::result::Result<Self, D::Error>
  where
    D: Deserializer<'de>,
  {
    let items = Vec::<(i64, i64)>::deserialize(deserializer)?;
    let mut map = BTreeMap::new();
    for pair in items {
      *map.entry(pair).or_insert(0) += 1;
    }
    Ok(Self(map))
  }
}

struct SpawnChild {
  slot: Arc<spin::Mutex<Option<ActorRef>>>,
}

struct ParentActor;

impl Actor for ParentActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(cmd) = message.downcast_ref::<SpawnChild>() {
      let child = context.actor_of(Props::new(|| ParentActor), "super").expect("spawn child actor 2");
      *cmd.slot.lock() = Some(child);
    }
  }
}

struct ProbeActor {
  ref_ids: Arc<spin::Mutex<Vec<(ActorRef, i64)>>>,
  terminated: Arc<spin::Mutex<PairMultiset>>,
}

fn lookup_ref_id(ref_ids: &[(ActorRef, i64)], target: &ActorRef) -> i64 {
  ref_ids
    .iter()
    .find_map(|(actor, id)| (actor == target).then_some(*id))
    .expect("watched target must be a tracked FunctionRef")
}

impl Actor for ProbeActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(term) = message.downcast_ref::<Terminated>() {
      let target_id = lookup_ref_id(&self.ref_ids.lock(), term.target());
      self.terminated.lock().record((PROBE_ID, target_id));
    }
  }
}

#[derive(Debug, Default, PartialEq, Eq)]
struct NonSelfPairSet(BTreeSet<(i64, i64)>);

impl<'de> Deserialize<'de> for NonSelfPairSet {
  fn deserialize<D>(deserializer: D) -> core::result::Result<Self, D::Error>
  where
    D: Deserializer<'de>,
  {
    let items = BTreeSet::<(i64, i64)>::deserialize(deserializer)?;
    Ok(Self(items.into_iter().filter(|(w, r)| w != r).collect()))
  }
}

#[derive(Debug, Deserialize)]
struct FunctionRefState {
  registered: BTreeSet<i64>,
  #[serde(rename = "aliveActors")]
  alive_actors: BTreeSet<i64>,
  #[serde(rename = "deliveryWatchers")]
  delivery_watchers: NonSelfPairSet,
  watching: BTreeSet<(i64, i64)>,
  #[serde(rename = "terminatedList")]
  terminated_list: PairMultiset,
  #[serde(rename = "nextRef")]
  next_ref: i64,
  forwarded: i64,
  #[serde(rename = "deadMessages")]
  dead_messages: i64,
  pending: Vec<i64>,
  stopper: i64,
  failed: bool,
  escaped: bool,
}

/// Compares only the progress of a stepped stop while it runs: the
/// implementation's stop is one call, so its references, notices, and the
/// parent itself are compared once the model's `finishStop` has run it.
impl PartialEq for FunctionRefState {
  fn eq(&self, other: &Self) -> bool {
    let progress = self.pending == other.pending
      && self.stopper == other.stopper
      && self.failed == other.failed
      && self.escaped == other.escaped;
    if !progress || self.stopper != -1 {
      return progress;
    }
    self.registered == other.registered
      && self.alive_actors == other.alive_actors
      && self.delivery_watchers == other.delivery_watchers
      && self.watching == other.watching
      && self.terminated_list == other.terminated_list
      && self.next_ref == other.next_ref
      && self.forwarded == other.forwarded
      && self.dead_messages == other.dead_messages
  }
}

struct FunctionRefDriver {
  gate: Arc<GatedExecutor>,
  _dead_letter_bus: EventStreamBus,
  actor1: ActorRef,
  actor2: ActorRef,
  probe: ActorRef,
  frefs: Vec<(i64, FunctionRef)>,
  delivery_watchers: BTreeSet<(i64, i64)>,
  ref_ids: Arc<spin::Mutex<Vec<(ActorRef, i64)>>>,
  terminated: Arc<spin::Mutex<PairMultiset>>,
  spec_cascade_adjust_add: PairMultiset,
  spec_cascade_adjust_sub: PairMultiset,
  forwarded: Arc<AtomicI64>,
  dead_messages: Arc<AtomicI64>,
  immediate_ended_watch_hits: Arc<AtomicUsize>,
  stop: Option<SteppedStop>,
  script: Arc<spin::Mutex<Option<StopScript>>>,
  failed: bool,
  escaped: bool,
  caught_failure: bool,
}

impl FunctionRefDriver {
  fn reset(&mut self) {
    let executor = death_watch_executor();
    // The model is the contract of a system with a catcher: a termination
    // callback that fails does not cut the stop short (#637).
    executor.set_failure_catcher(Arc::new(UnwindCatcher));
    let dead_letter_bus = EventStreamBus::new();
    executor.set_dead_letter_bus(dead_letter_bus.downgrade());

    let dead_messages = Arc::new(AtomicI64::new(0));
    let dead_counter = Arc::clone(&dead_messages);
    let collector = executor.function_ref("mbtFunctionRefDeadLetters", move |_: &ActorRef, message: Message| {
      if message.is::<Payload>() || message.downcast_ref::<DeadLetter>().is_some_and(|dl| dl.message().is::<Payload>())
      {
        dead_counter.fetch_add(1, Ordering::SeqCst);
      }
    });
    dead_letter_bus.subscribe(Some(collector), EventClass::of::<DeadLetter>()).expect("subscribe dead letters");

    let ref_ids = Arc::new(spin::Mutex::new(Vec::new()));
    let terminated = Arc::new(spin::Mutex::new(PairMultiset::default()));
    let forwarded = Arc::new(AtomicI64::new(0));

    let actor1 = executor.try_spawn_user(Props::new(|| ParentActor), Some("sup-super")).expect("spawn actor 1");
    let child_slot = Arc::new(spin::Mutex::new(None));
    let sender = executor.dead_letters();
    actor1.send_message(Message::new(SpawnChild { slot: Arc::clone(&child_slot) }), sender);
    executor.run_until_idle();
    let actor2 = child_slot.lock().clone().expect("actor 1 spawned child actor 2");

    let probe = executor
      .try_spawn_user(
        Props::new({
          let ref_ids = Arc::clone(&ref_ids);
          let terminated = Arc::clone(&terminated);
          move || ProbeActor { ref_ids: Arc::clone(&ref_ids), terminated: Arc::clone(&terminated) }
        }),
        Some("probe"),
      )
      .expect("spawn probe actor");
    executor.run_until_idle();

    let gate = Arc::new(GatedExecutor::new(executor));
    let script = Arc::new(spin::Mutex::new(None));
    install_stop_script(&gate, &script);

    self.gate = gate;
    self.script = script;
    self.stop = None;
    self.failed = false;
    self.escaped = false;
    self.caught_failure = false;
    self._dead_letter_bus = dead_letter_bus;
    self.actor1 = actor1;
    self.actor2 = actor2;
    self.probe = probe;
    self.frefs.clear();
    self.delivery_watchers.clear();
    self.ref_ids = ref_ids;
    self.terminated = terminated;
    self.spec_cascade_adjust_add = PairMultiset::default();
    self.spec_cascade_adjust_sub = PairMultiset::default();
    self.forwarded = forwarded;
    self.dead_messages = dead_messages;
  }

  fn executor(&self) -> &Executor {
    self.gate.executor()
  }

  fn actor_ref(&self, id: i64) -> Result<&ActorRef> {
    match id {
      | 1 => Ok(&self.actor1),
      | 2 => Ok(&self.actor2),
      | other => Err(std::io::Error::other(format!("unexpected actor id `{other}`")).into()),
    }
  }
  fn is_registered(&self, target: &ActorRef) -> bool {
    self.executor().inner.with(|s| s.function_refs.contains(target))
  }

  fn remove_ref_now(&mut self, r: usize) -> Result {
    let (parent_id, fref) = self.frefs[r].clone();
    let parent_ref = self.actor_ref(parent_id)?.clone();
    self.executor().remove_function_ref(&parent_ref, &fref);
    self.executor().run_until_idle();
    let r_id = r as i64;
    self.delivery_watchers.retain(|&(w, t)| w != r_id && t != r_id);
    Ok(())
  }

  fn stepped_stop(&mut self) -> Result<&mut SteppedStop> {
    self.stop.as_mut().ok_or_else(|| std::io::Error::other("a stepped-stop action outside a stepped stop").into())
  }

  /// Runs the real stop of the parent with the script the model built, and
  /// keeps the callback's failure if it reaches this caller.
  fn finish_stop(&mut self) -> Result {
    let stop = self.stop.take().ok_or_else(|| std::io::Error::other("finishStop outside a stepped stop"))?;
    for &r in &stop.before {
      self.remove_ref_now(r as usize)?;
    }
    let mut after = Vec::with_capacity(stop.after.len());
    for (ended, stopped) in &stop.after {
      let mut targets = Vec::with_capacity(stopped.len());
      for &r in stopped {
        let (parent_id, fref) = self.frefs[r as usize].clone();
        targets.push((self.actor_ref(parent_id)?.clone(), fref));
      }
      after.push((self.frefs[*ended as usize].1.as_actor_ref(), targets));
    }
    let target = self.actor_ref(stop.actor)?.clone();
    let fail_at = match stop.ended.first() {
      | Some(&first) => self.frefs[first as usize].1.as_actor_ref(),
      | None => target.clone(),
    };
    *self.script.lock() = Some(StopScript { after, fail_at: stop.fails.then_some(fail_at) });
    let gate = Arc::clone(&self.gate);
    let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
      Executor::lend(&gate, |executor| {
        executor.stop(&target);
        executor.run_until_idle();
      });
    }));
    *self.script.lock() = None;
    if let Err(payload) = outcome {
      if !payload.is::<CallbackFailure>() {
        std::panic::resume_unwind(payload);
      }
      self.caught_failure = true;
    }
    self.executor().run_until_idle();
    let live: BTreeSet<i64> = self
      .frefs
      .iter()
      .enumerate()
      .filter(|(_, (_, fref))| self.is_registered(&fref.as_actor_ref()))
      .map(|(i, _)| i as i64)
      .collect();
    self.delivery_watchers.retain(|(w, t)| live.contains(w) && live.contains(t));
    Ok(())
  }
}

/// Registers the termination callbacks that play a [`StopScript`] back:
/// the first stops the scripted references once the given one has ended,
/// and the second panics on the scripted end. Outside a stepped stop the
/// script is empty and both do nothing.
fn install_stop_script(gate: &Arc<GatedExecutor>, script: &Arc<spin::Mutex<Option<StopScript>>>) {
  let weak_gate: Weak<GatedExecutor> = Arc::downgrade(gate);
  let stops = Arc::clone(script);
  gate.executor().on_termination(move |stopped: &ActorRef| {
    let targets = stops.lock().as_mut().map(|script| script.take_after(stopped)).unwrap_or_default();
    if targets.is_empty() {
      return;
    }
    let Some(gate) = weak_gate.upgrade() else {
      return;
    };
    Executor::lend(&gate, |executor| {
      for (parent, reference) in &targets {
        executor.remove_function_ref(parent, reference);
      }
    });
  });
  let failures = Arc::clone(script);
  gate.executor().on_termination(move |stopped: &ActorRef| {
    let fails = failures.lock().as_mut().is_some_and(|script| script.take_failure(stopped));
    if fails {
      std::panic::panic_any(CallbackFailure);
    }
  });
}

impl Default for FunctionRefDriver {
  fn default() -> Self {
    let executor = death_watch_executor();
    let dead_letter_bus = EventStreamBus::new();
    let placeholder = executor.try_spawn_user(Props::new(|| super::Guardian), None).expect("placeholder");
    let mut driver = Self {
      gate: Arc::new(GatedExecutor::new(executor)),
      _dead_letter_bus: dead_letter_bus,
      actor1: placeholder.clone(),
      actor2: placeholder.clone(),
      probe: placeholder,
      frefs: Vec::new(),
      delivery_watchers: BTreeSet::new(),
      ref_ids: Arc::new(spin::Mutex::new(Vec::new())),
      terminated: Arc::new(spin::Mutex::new(PairMultiset::default())),
      spec_cascade_adjust_add: PairMultiset::default(),
      spec_cascade_adjust_sub: PairMultiset::default(),
      forwarded: Arc::new(AtomicI64::new(0)),
      dead_messages: Arc::new(AtomicI64::new(0)),
      immediate_ended_watch_hits: Arc::new(AtomicUsize::new(0)),
      stop: None,
      script: Arc::new(spin::Mutex::new(None)),
      failed: false,
      escaped: false,
      caught_failure: false,
    };
    driver.reset();
    driver
  }
}

impl State<FunctionRefDriver> for FunctionRefState {
  fn from_driver(driver: &FunctionRefDriver) -> Result<Self> {
    let mut registered = BTreeSet::new();
    for (idx, (_, fref)) in driver.frefs.iter().enumerate() {
      if driver.is_registered(&fref.as_actor_ref()) {
        registered.insert(idx as i64);
      }
    }

    let mut alive_actors = BTreeSet::new();
    if driver.executor().is_live(&driver.actor1) {
      alive_actors.insert(1);
    }
    if driver.executor().is_live(&driver.actor2) {
      alive_actors.insert(2);
    }

    let mut delivery_watchers = BTreeSet::new();
    for (r_idx, (_, r_ref)) in driver.frefs.iter().enumerate() {
      let target = r_ref.as_actor_ref();
      if driver.executor().is_watching(&driver.probe, &target) {
        delivery_watchers.insert((PROBE_ID, r_idx as i64));
      }
      for (w_idx, (_, w_ref)) in driver.frefs.iter().enumerate() {
        if w_idx != r_idx && driver.executor().is_watching(&w_ref.as_actor_ref(), &target) {
          delivery_watchers.insert((w_idx as i64, r_idx as i64));
        }
      }
    }

    let mut watching = BTreeSet::new();
    for (w_idx, (_, w_ref)) in driver.frefs.iter().enumerate() {
      for (r_idx, (_, r_ref)) in driver.frefs.iter().enumerate() {
        if driver.executor().function_ref_is_watching(w_ref, &r_ref.as_actor_ref()) {
          watching.insert((w_idx as i64, r_idx as i64));
        }
      }
    }

    let mut terminated_map = driver.terminated.lock().0.clone();
    // Reconcile only the documented spec-vs-implementation cascade ordering gap in
    // `function_ref.qnt::noticesForSeq` (registration id `x < r` vs Pekko's child-before-parent
    // termination order during `stopActor(1)` while child `actor 2` is alive).
    for (pair, count) in &driver.spec_cascade_adjust_sub.0 {
      let entry = terminated_map.get_mut(pair).expect("child-before-parent cascade must have delivered (w, r)");
      assert!(*entry >= *count, "child-before-parent cascade delivery count underflow for {pair:?}");
      *entry -= *count;
      if *entry == 0 {
        terminated_map.remove(pair);
      }
    }
    for (pair, count) in &driver.spec_cascade_adjust_add.0 {
      *terminated_map.entry(*pair).or_insert(0) += *count;
    }
    let terminated_list = PairMultiset(terminated_map);

    Ok(Self {
      registered,
      alive_actors,
      delivery_watchers: NonSelfPairSet(delivery_watchers),
      watching,
      terminated_list,
      next_ref: driver.frefs.len() as i64,
      forwarded: driver.forwarded.load(Ordering::SeqCst),
      dead_messages: driver.dead_messages.load(Ordering::SeqCst),
      pending: driver.stop.as_ref().map(|stop| stop.pending.clone()).unwrap_or_default(),
      stopper: driver.stop.as_ref().map_or(-1, |stop| stop.actor),
      failed: driver.failed,
      escaped: driver.escaped,
    })
  }
}

impl Driver for FunctionRefDriver {
  type State = FunctionRefState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      // A trace generated with a step that leaves `init` out may name its
      // initial state after that step.
      | "init" | "stoppingStep" => {
        self.reset();
      },
      | "addRefStep" => {
        let parent_id = pick_i64(step, "parent")?;
        let parent_ref = self.actor_ref(parent_id)?.clone();
        let new_id = self.frefs.len() as i64;
        let ref_ids = Arc::clone(&self.ref_ids);
        let terminated = Arc::clone(&self.terminated);
        let forwarded = Arc::clone(&self.forwarded);
        let fref = self.executor().add_function_ref(&parent_ref, move |sender: &ActorRef, message: Message| {
          if let Some(term) = message.downcast_ref::<Terminated>() {
            assert_eq!(sender, term.target(), "Terminated sender must be the ended FunctionRef itself");
            let target_id = lookup_ref_id(&ref_ids.lock(), term.target());
            terminated.lock().record((new_id, target_id));
          } else if message.is::<Payload>() {
            forwarded.fetch_add(1, Ordering::SeqCst);
          }
        });
        self.ref_ids.lock().push((fref.as_actor_ref(), new_id));
        self.frefs.push((parent_id, fref));
      },
      | "removeRefStep" => {
        let r = pick_i64(step, "r")?;
        match self.stop.as_mut() {
          | Some(stop) => {
            stop.removed.insert(r);
            match stop.ended.last().copied() {
              | Some(ended) => match stop.after.iter().position(|(after, _)| *after == ended) {
                | Some(index) => stop.after[index].1.push(r),
                | None => stop.after.push((ended, alloc::vec![r])),
              },
              | None => stop.before.push(r),
            }
          },
          | None => self.remove_ref_now(r as usize)?,
        }
      },
      | "beginStopStep" => {
        let a = pick_i64(step, "a")?;
        let pending: Vec<i64> = self
          .frefs
          .iter()
          .enumerate()
          .filter(|(_, (parent, fref))| *parent == a && self.is_registered(&fref.as_actor_ref()))
          .map(|(i, _)| i as i64)
          .collect();
        self.failed = self.failed && !self.escaped;
        self.escaped = false;
        self.stop = Some(SteppedStop {
          actor: a,
          pending,
          ended: Vec::new(),
          before: Vec::new(),
          after: Vec::new(),
          removed: BTreeSet::new(),
          fails: false,
        });
      },
      | "stopNextRef" => {
        let stop = self.stepped_stop()?;
        let head = stop.pending.remove(0);
        if !stop.removed.contains(&head) {
          stop.ended.push(head);
        }
      },
      | "callbackFails" => {
        self.stepped_stop()?.fails = true;
        self.failed = true;
      },
      | "finishStop" => self.finish_stop()?,
      | "escape" => {
        self.escaped = core::mem::take(&mut self.caught_failure);
      },
      | "stopActorStep" => {
        let a = pick_i64(step, "a")?;
        let both_alive = a == 1 && self.executor().is_live(&self.actor1) && self.executor().is_live(&self.actor2);
        let live_refs: BTreeSet<i64> = self
          .frefs
          .iter()
          .enumerate()
          .filter(|(_, (_, fref))| self.is_registered(&fref.as_actor_ref()))
          .map(|(i, _)| i as i64)
          .collect();
        let cross_pairs: Vec<(i64, i64, i64, i64)> = if both_alive {
          let mut pairs = BTreeSet::new();
          for &w in &live_refs {
            for &r in &live_refs {
              if w == r {
                continue;
              }
              let watched = self.delivery_watchers.contains(&(w, r))
                || self
                  .executor()
                  .function_ref_is_watching(&self.frefs[w as usize].1, &self.frefs[r as usize].1.as_actor_ref());
              if watched {
                let pw = self.frefs[w as usize].0;
                let pr = self.frefs[r as usize].0;
                if pw != pr {
                  pairs.insert((w, r, pw, pr));
                }
              }
            }
          }
          pairs.into_iter().collect()
        } else {
          Vec::new()
        };
        let before_counts: Vec<((i64, i64), usize)> = cross_pairs
          .iter()
          .map(|&(w, r, _, _)| ((w, r), self.terminated.lock().0.get(&(w, r)).copied().unwrap_or(0)))
          .collect();
        let target = self.actor_ref(a)?.clone();
        self.executor().stop(&target);
        self.executor().run_until_idle();
        for (&(w, r, pw, pr), &(_, before)) in cross_pairs.iter().zip(before_counts.iter()) {
          let after = self.terminated.lock().0.get(&(w, r)).copied().unwrap_or(0);
          if pw == 1 && pr == 2 {
            // Child actor 2 stops before parent actor 1: parent's ref `w` must observe child's ref `r`.
            assert_eq!(after, before + 1, "parent ref {w} must receive Terminated for child ref {r}");
            if w < r {
              self.spec_cascade_adjust_sub.record((w, r));
            }
          } else if pw == 2 && pr == 1 {
            // Child actor 2 stops before parent actor 1: child's ref `w` already ended before parent's ref `r`.
            assert_eq!(after, before, "child ref {w} must not receive Terminated for parent ref {r}");
            if w > r {
              self.spec_cascade_adjust_add.record((w, r));
            }
          }
        }
        let stopped_refs: BTreeSet<i64> =
          live_refs.into_iter().filter(|&id| !self.is_registered(&self.frefs[id as usize].1.as_actor_ref())).collect();
        self.delivery_watchers.retain(|&(w, t)| !stopped_refs.contains(&w) && !stopped_refs.contains(&t));
      },
      | "watchByActorStep" => {
        let r = pick_i64(step, "r")? as usize;
        let target = self.frefs[r].1.as_actor_ref();
        self.executor().watch(&self.probe, &target);
        self.executor().run_until_idle();
      },
      | "watchByRefStep" => {
        let w = pick_i64(step, "w")? as usize;
        let r = pick_i64(step, "r")? as usize;
        let watcher = self.frefs[w].1.clone();
        let target = self.frefs[r].1.as_actor_ref();
        let was_ended = !self.is_registered(&target);
        let pair = (w as i64, r as i64);
        let before = self.terminated.lock().0.get(&pair).copied().unwrap_or(0);
        self.executor().function_ref_watch(&watcher, &target);
        if was_ended {
          let after_immediate = self.terminated.lock().0.get(&pair).copied().unwrap_or(0);
          assert_eq!(
            after_immediate,
            before + 1,
            "function_ref_watch on an ended ref must deliver Terminated immediately before run_until_idle"
          );
          self.immediate_ended_watch_hits.fetch_add(1, Ordering::SeqCst);
        }
        self.executor().run_until_idle();
      },
      | "watchByRefDeliveryStep" => {
        let w = pick_i64(step, "w")? as usize;
        let r = pick_i64(step, "r")? as usize;
        let watcher = self.frefs[w].1.as_actor_ref();
        let target = self.frefs[r].1.as_actor_ref();
        self.executor().watch(&watcher, &target);
        self.executor().run_until_idle();
        self.delivery_watchers.insert((w as i64, r as i64));
      },
      | "unwatchByRefStep" => {
        let (w, r): (i64, i64) = pick_value(step, "p")?;
        let watcher = self.frefs[w as usize].1.clone();
        let target = self.frefs[r as usize].1.as_actor_ref();
        self.executor().function_ref_unwatch(&watcher, &target);
        self.executor().run_until_idle();
      },
      | "sendToStep" => {
        let r = pick_i64(step, "r")? as usize;
        let no_sender = self.executor().dead_letters();
        self.frefs[r].1.tell(Payload, no_sender);
        self.executor().run_until_idle();
      },
      | other => {
        return Err(std::io::Error::other(format!("unexpected function_ref action `{other}`")).into());
      },
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_mbt() {
  let driver = FunctionRefDriver::default();
  let immediate_hits = Arc::clone(&driver.immediate_ended_watch_hits);
  run_mbt("function_ref_mbt", "specs/function_ref.qnt", None, "0x2a05", 120, 30, driver);
  if std::env::var("QUINT_SEED").is_err() {
    assert!(
      immediate_hits.load(Ordering::SeqCst) > 0,
      "watchByRefStep must exercise immediate Terminated notice on an already-ended ref"
    );
  }
}

// #637: replays `stoppingStep`, which keeps to references, watches, and the
// stepped stop of a parent, so that a termination callback stopping a
// sibling the stop has not reached yet, and a callback that fails, both come
// up in the traces.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_stepped_stop_mbt() {
  run_mbt_with_step(
    "function_ref_stepped_stop_mbt",
    "specs/function_ref.qnt",
    "stoppingStep",
    "0x637",
    200,
    30,
    FunctionRefDriver::default(),
  );
}

type Mutant = TraceMutant<'static, FunctionRefState>;

/// Whether the equality of the two states compared every field: while a
/// stepped stop runs it compares only the stop's progress.
fn settled(model: &FunctionRefState, rust: &FunctionRefState) -> bool {
  (&model.pending, model.stopper, model.failed, model.escaped)
    == (&rust.pending, rust.stopper, rust.failed, rust.escaped)
    && model.stopper == -1
}

// Negative controls (#739): each mutant puts one of the defects the spec
// names in place of the action it breaks, and the real function references
// reject its traces. The defects of the stepped stop take `stoppingStep`;
// they are in `function_ref_stepped_stop_rejects_each_mutant`.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_rejects_each_mutant() {
  assert_rejects_mutants(
    "function_ref_mbt",
    "specs/function_ref.qnt",
    None,
    ("0x2a05", 120, 30),
    &[
      // Stopping an actor leaves its references registered.
      Mutant {
        name: "orphan-refs",
        from: "action stopActor(a: int): bool = all {",
        to: "action stopActor(a: int): bool = stopActorBugOrphan(a)\n  action stopActorFixed(a: int): bool = all {",
        differs: |model, rust| settled(model, rust) && model.registered != rust.registered,
      },
      // A message to an ended reference still runs its handler.
      Mutant {
        name: "runs-ended",
        from: "action sendTo(r: int): bool = all {",
        to: "action sendTo(r: int): bool = sendToBugRunsEnded(r)\n  action sendToFixed(r: int): bool = all {",
        differs: |model, rust| settled(model, rust) && model.forwarded != rust.forwarded,
      },
      // Removing a reference notifies its watchers twice.
      Mutant {
        name: "double-notify",
        from: "action removeRef(r: int): bool = all {",
        to:
          "action removeRef(r: int): bool = removeRefBugDoubleNotify(r)\n  action removeRefFixed(r: int): bool = all {",
        differs: |model, rust| settled(model, rust) && model.terminated_list != rust.terminated_list,
      },
      // Removing a reference also drops the watches it holds.
      Mutant {
        name: "auto-unwatch",
        from: "action removeRef(r: int): bool = all {",
        to:
          "action removeRef(r: int): bool = removeRefBugAutoUnwatch(r)\n  action removeRefFixed(r: int): bool = all {",
        differs: |model, rust| settled(model, rust) && model.watching != rust.watching,
      },
    ],
    FunctionRefDriver::default,
  );
}

// Negative controls of the stepped stop (#637, #819): each mutant replays
// `stoppingStep` with the seed and bounds of `function_ref_stepped_stop_mbt`,
// and the real function references reject its traces.
// `stopNextRefBugNoClaim` is not among them: the replay runs the real stop
// from the model's script at `finishStop`, and ending a reference that has
// already ended changes nothing the replay compares.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn function_ref_stepped_stop_rejects_each_mutant() {
  let source = std::fs::read_to_string("specs/function_ref.qnt").expect("read the spec");
  let mutants: [Mutant; 2] = [
    // A stop that begins after a failure has left still keeps it (#819).
    Mutant {
      name: "keeps-the-escaped-failure",
      from: "failed' = (failed and not(escaped)),",
      to: "failed' = failed,",
      differs: |model, rust| model.failed != rust.failed,
    },
    // The failure leaves while the stop still runs (#637).
    Mutant {
      name: "escapes-before-the-stop-ends",
      from: "action escape: bool = all {",
      to: "action escape: bool = escapeBugBeforeTheStopEnds\n  action escapeFixed: bool = all {",
      differs: |model, rust| model.escaped != rust.escaped,
    },
  ];
  assert_all_rejected(mutants.into_iter().map(|Mutant { name, from, to, differs }| {
    assert_eq!(source.matches(from).count(), 1, "the {name} mutation names one place in the spec");
    let dir = std::env::temp_dir().join(format!("fraktor-function-ref-stepped-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("create the mutant directory");
    let mutant = dir.join("function_ref.qnt");
    std::fs::write(&mutant, source.replacen(from, to, 1)).expect("write the mutant");
    let config = Config {
      test_name: format!("function_ref_stepped_stop_mbt {name}"),
      gen_config: RunConfig {
        spec: mutant.to_str().expect("a UTF-8 temporary path").to_string(),
        main: None,
        init: None,
        step: Some("stoppingStep".to_string()),
        max_samples: Some(200),
        max_steps: Some(30),
        seed: "0x637".to_string(),
      },
    };
    let verdict =
      rejected_as_named(name, FunctionRefDriver::default(), None, differs, |observed| run_test(observed, config));
    let _ = std::fs::remove_dir_all(&dir);
    verdict
  }));
}
