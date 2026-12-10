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

//! MBT replay of `crates/fraktor-actor-typed/specs/actor_timers_real_system.qnt`
//! (#1967) against the typed timers of an actor on the actor system.
//!
//! The system's clock is the test's: a `fire` step moves it past the delay
//! and the scheduler's wheel sends the due `TimerMsg`. A `fire` the model
//! takes before a command is made by putting the command in the mailbox
//! first, so the `TimerMsg` the moved clock sends lands behind the command
//! and still carries the generation the command replaces, as Pekko's
//! `replace timer` case has the actor busy while the timer fires.

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef,
  actor::setup::ActorSystemSetup,
  actor::{DeadLetter, SchedulerSettings},
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  timer::TimerScheduler,
};
use serde::Deserialize;

use std::mem;
const TICK: Duration = Duration::from_millis(10);
const DELAY: Duration = Duration::from_millis(200);
const KEYS: [&str; 2] = ["A", "B"];

#[derive(Clone, Default)]
struct ControlledClock(Arc<AtomicU64>);

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

#[derive(Clone)]
enum Command {
  Start { key: &'static str, repeat: bool, generation: u64 },
  Cancel(&'static str),
  Stop,
  Tick { key: &'static str, generation: u64 },
}

#[derive(Default)]
struct Observed {
  generations: BTreeMap<&'static str, u64>,
  active: BTreeMap<&'static str, u64>,
  delivered: Vec<(String, u64)>,
  alive: bool,
}

impl Observed {
  fn record_active(&mut self, timers: &TimerScheduler<Command>) {
    for key in KEYS {
      let generation = if timers.is_timer_active(key) { self.generations.get(key).copied().unwrap_or(0) } else { 0 };
      self.active.insert(key, generation);
    }
  }
}

fn timer_actor(observed: Arc<Mutex<Observed>>) -> Behavior<Command> {
  Behaviors::with_timers(move |timers: TimerScheduler<Command>| {
    let on_message = Arc::clone(&observed);
    let on_signal = Arc::clone(&observed);
    let signal_timers = timers.clone();
    Behaviors::receive_with_signal(
      move |_context: &mut dyn ActorContext<Command>, command| {
        let mut observed = on_message.lock().unwrap();
        let next = match command {
          | Command::Start { key, repeat, generation } => {
            observed.generations.insert(key, generation);
            let tick = Command::Tick { key, generation };
            if repeat {
              timers.start_timer_with_fixed_delay(key, tick, DELAY);
            } else {
              timers.start_single_timer(key, tick, DELAY);
            }
            Behaviors::same()
          },
          | Command::Cancel(key) => {
            timers.cancel(key);
            Behaviors::same()
          },
          | Command::Stop => Behaviors::stopped(),
          | Command::Tick { key, generation } => {
            observed.delivered.push((String::from(key), generation));
            Behaviors::same()
          },
        };
        observed.record_active(&timers);
        next
      },
      move |_context, signal| {
        if matches!(signal, Signal::PostStop) {
          let mut observed = on_signal.lock().unwrap();
          observed.alive = false;
          observed.record_active(&signal_timers);
        }
        Behaviors::same()
      },
    )
  })
}

/// A timer key and a generation, as the traces write them.
type KeyGeneration = (String, u64);

#[derive(Deserialize)]
struct Row {
  action: String,
  active: Vec<KeyGeneration>,
  delivered: Vec<KeyGeneration>,
  alive: bool,
}

fn runs(fixture: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(fixture).expect("decode the actor timers traces")
}

struct World {
  system: ActorSystem<()>,
  target: ActorRef<Command>,
  clock: ControlledClock,
  observed: Arc<Mutex<Observed>>,
  dead_letters: Arc<AtomicUsize>,
  pending_fire: bool,
}

impl World {
  fn new() -> Self {
    let observed = Arc::new(Mutex::new(Observed { alive: true, ..Observed::default() }));
    let child_slot: Arc<Mutex<Option<ActorRef<Command>>>> = Arc::new(Mutex::new(None));
    let child_slot_in_setup = Arc::clone(&child_slot);
    let child_observed = Arc::clone(&observed);
    let guardian: Behavior<()> = Behaviors::setup(move |ctx| {
      let child = ctx.spawn(timer_actor(Arc::clone(&child_observed)), "timer-target");
      *child_slot_in_setup.lock().unwrap() = Some(child);
      Behaviors::ignore()
    });
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32));
    let system = ActorSystem::with_setup(guardian, "ActorTimersRealSystem", Arc::new(ChannelBoundary::new()), setup);
    let clock = ControlledClock::default();
    system.classic().set_clock(Arc::new(clock.clone()));

    let dead_letters = Arc::new(AtomicUsize::new(0));
    let dl_count = Arc::clone(&dead_letters);
    let weak = system.classic().downgrade();
    let dl_sub = weak.function_ref("timer-mbt-dl-sub", move |_: Option<&ClassicActorRef>, msg: Message| {
      if msg.downcast_ref::<DeadLetter>().is_some() {
        dl_count.fetch_add(1, Ordering::SeqCst);
      }
    });
    system.classic().event_stream().subscribe(Some(dl_sub), EventClass::of::<DeadLetter>());

    system.classic().downgrade().run_until_idle();
    let target = child_slot.lock().unwrap().take().expect("guardian spawned timer-target");
    Self { system, target, clock, observed, dead_letters, pending_fire: false }
  }

  fn drain_ticks(&self) {
    while let TickOutcome::Advanced = self.system.classic().advance_scheduler_tick() {}
  }

  /// Moves the clock past the delay, a tick at a time.
  fn elapse(&self) {
    self.drain_ticks();
    let mut left = DELAY;
    while !left.is_zero() {
      self.clock.0.fetch_add(TICK.as_nanos() as u64, Ordering::SeqCst);
      left -= TICK;
      self.drain_ticks();
    }
  }

  /// Puts `command` in the mailbox, fires a timer first when the model did,
  /// and has the actor handle the command.
  fn command(&mut self, command: Command) {
    self.target.tell(command);
    if mem::take(&mut self.pending_fire) {
      self.elapse();
    }
    assert!(self.system.classic().downgrade().run_one(), "the actor handles the command");
  }

  fn apply(&mut self, action: &str, next: Option<&str>, generation: &mut u64) {
    let key = |action: &str| -> &'static str {
      if action.contains("\"A\"") {
        "A"
      } else {
        "B"
      }
    };
    if action == "init" {
      return;
    }
    if action.starts_with("start(") {
      *generation += 1;
      let repeat = action.contains("true");
      self.command(Command::Start { key: key(action), repeat, generation: *generation });
    } else if action.starts_with("fire(") {
      if next.is_some_and(|next| next != "receive") {
        self.pending_fire = true;
      } else {
        self.elapse();
      }
    } else if action.starts_with("cancel(") {
      self.command(Command::Cancel(key(action)));
    } else if action == "receive" {
      assert!(self.system.classic().downgrade().run_one(), "`receive` hands a TimerMsg to the actor");
    } else if action == "stop" {
      self.command(Command::Stop);
      self.system.classic().downgrade().run_until_idle();
      // Advance the clock while the parent system is still running: if stop
      // only cleared the timer list without cancelling scheduler reservations,
      // the reservation would fire and land in dead letters.
      let before = self.dead_letters.load(Ordering::SeqCst);
      self.elapse();
      self.system.classic().downgrade().run_until_idle();
      assert_eq!(
        self.dead_letters.load(Ordering::SeqCst),
        before,
        "stopping a child must cancel its scheduler reservations, not leave live ticks firing"
      );
    } else {
      panic!("unexpected action in trace: {action}");
    }
  }

  fn observe(&self) -> (Vec<KeyGeneration>, Vec<KeyGeneration>, bool) {
    let observed = self.observed.lock().unwrap();
    let active = KEYS.iter().map(|key| (String::from(*key), observed.active.get(key).copied().unwrap_or(0))).collect();
    (active, observed.delivered.clone(), observed.alive)
  }
}

/// Replays `rows` and returns the first action whose state differs.
fn replay(rows: &[Row]) -> Result<(), String> {
  let mut world = World::new();
  let mut generation = 0;
  for (index, row) in rows.iter().enumerate() {
    let next = rows.get(index + 1).map(|row| row.action.as_str());
    world.apply(&row.action, next, &mut generation);
    let (active, delivered, alive) = world.observe();
    if active != row.active || delivered != row.delivered || alive != row.alive {
      return Err(row.action.clone());
    }
  }
  Ok(())
}

#[test]
fn actor_timers_real_system_replays_the_runs() {
  for (run, rows) in runs(include_str!("actor_timers_real_system_traces.json")) {
    if let Err(action) = replay(&rows) {
      panic!("run {run} diverged at {action}");
    }
  }
}

/// Replays each run of a mutant and requires it to diverge first at the
/// action the mutant changes.
fn assert_rejected_at(fixture: &str, mutant: &str, expected: &[(&str, &str)]) {
  let runs = runs(fixture);
  let names: Vec<&str> = expected.iter().map(|(run, _)| *run).collect();
  assert_eq!(runs.keys().map(String::as_str).collect::<Vec<_>>(), names);
  for (run, action) in expected {
    assert_eq!(replay(&runs[*run]), Err(String::from(*action)), "mutant run {run} ({mutant})");
  }
}

#[test]
fn actor_timers_real_system_rejects_handing_over_a_stale_timer() {
  // The mutant hands the behavior a TimerMsg of a cancelled or replaced timer.
  assert_rejected_at(
    include_str!("actor_timers_real_system_no_generation_check_traces.json"),
    "no_generation_check",
    &[("cancelDiscardsEnqueuedTest", "receive"), ("replaceDiscardsStaleTest", "receive")],
  );
}

#[test]
fn actor_timers_real_system_rejects_keeping_timers_after_stop() {
  // The mutant stops the actor without cancelling its timers.
  assert_rejected_at(
    include_str!("actor_timers_real_system_stop_keeps_timers_traces.json"),
    "stop_keeps_timers",
    &[("stopCancelsEveryTimerTest", "stop")],
  );
}

#[test]
fn zero_delay_single_timer_is_delivered_when_scheduled_inline() {
  let delivered = Arc::new(AtomicUsize::new(0));
  let delivered_in_actor = Arc::clone(&delivered);
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32));
  let mut system = ActorSystem::with_setup(
    Behaviors::with_timers(move |timers: TimerScheduler<&'static str>| {
      timers.start_single_timer("zero", "fired", Duration::ZERO);
      let delivered_in_actor = Arc::clone(&delivered_in_actor);
      Behaviors::receive_message(move |msg: &'static str| {
        if msg == "fired" {
          delivered_in_actor.fetch_add(1, Ordering::SeqCst);
        }
        Behaviors::same()
      })
    }),
    "ActorTimersZeroDelay",
    Arc::new(ChannelBoundary::new()),
    setup,
  );
  system.classic().downgrade().run_until_idle();
  assert_eq!(delivered.load(Ordering::SeqCst), 1, "zero-delay timer must be registered before scheduling");
  let _terminated = system.terminate();
}

#[test]
fn panicking_child_setup_cancels_repeating_timer_reservation() {
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32));
  let guardian: Behavior<()> = Behaviors::setup(|ctx| {
    let _child = ctx.spawn(
      Behaviors::with_timers(|timers: TimerScheduler<&'static str>| {
        timers.start_timer_with_fixed_delay("leak", "tick", DELAY);
        panic!("setup failure after starting repeating timer");
      }),
      "failing-child",
    );
    Behaviors::ignore()
  });
  let mut system = ActorSystem::with_setup(guardian, "ActorTimersSetupPanic", Arc::new(ChannelBoundary::new()), setup);
  let clock = ControlledClock::default();
  system.classic().set_clock(Arc::new(clock.clone()));

  let dead_letters = Arc::new(AtomicUsize::new(0));
  let dl_count = Arc::clone(&dead_letters);
  let weak = system.classic().downgrade();
  let dl_sub = weak.function_ref("setup-panic-dl-sub", move |_: Option<&ClassicActorRef>, msg: Message| {
    if msg.downcast_ref::<DeadLetter>().is_some() {
      dl_count.fetch_add(1, Ordering::SeqCst);
    }
  });
  system.classic().event_stream().subscribe(Some(dl_sub), EventClass::of::<DeadLetter>());

  system.classic().downgrade().run_until_idle();
  let before = dead_letters.load(Ordering::SeqCst);
  let mut left = DELAY * 2;
  while !left.is_zero() {
    clock.0.fetch_add(TICK.as_nanos() as u64, Ordering::SeqCst);
    left -= TICK;
    while let TickOutcome::Advanced = system.classic().advance_scheduler_tick() {}
  }
  system.classic().downgrade().run_until_idle();
  assert_eq!(
    dead_letters.load(Ordering::SeqCst),
    before,
    "timer started before setup panic must be cancelled on ActorAdapterState drop"
  );
  let _terminated = system.terminate();
}
