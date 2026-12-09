// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Replays the runs of `specs/actor_timers.qnt` (#1540) from the fixture
// `actor_timers_traces.json` (written by scripts/quint_run_fixtures.py) on a
// real `ActorSystem` with a clock the test moves.
//
// The spec's actions other than `fireTimer` and `deliverNext` happen while
// the actor handles a message, before the messages already queued for it. The
// replay sends them as control messages to an actor with a control-aware
// mailbox, so they go ahead of the timer messages already in the mailbox:
// - `startSingle(k, p)`, `startRepeating(k, p)`, `cancelTimer(k)`: the actor
//   calls its `timers()` (a repeating timer has a fixed delay).
// - `triggerRestart`: the actor panics, and a further control message lets
//   the restart finish before any queued timer message is handled.
// - `deliverTimerAndFail`: the actor is told to panic on the next payload,
//   and the next message, a timer message, is handled.
// - `stopActor`: the actor stops itself.
// - `enterStashing`, `stopStashingAndUnstashAll`: the actor stashes each
//   payload until it unstashes them all.
// Pekko's `Stash` needs a deque-based mailbox, so a run that stashes uses one;
// none of its commands has to pass a queued message. A control message could
// not pass the stash a restart puts back at the front of the mailbox either,
// so in a run that restarts while it stashes the actor first stashes a marker
// it ignores, and the drive that finishes the restart hands over the marker.
// - `fireTimer(k)`: the clock moves past the delay of the timer, so it puts
//   its message into the mailbox. Only one timer is active at that point.
// - `deliverNext`: the system hands one message to the actor.
//
// After each step the test compares the payloads the actor's receive took,
// whether it is alive, its active timer keys, and what `pre_restart` and
// `post_stop` saw.
//
// The negative control replays the runs of each broken mode of the spec, the
// spec started in that mode, and of a copy whose restart drops the stash. The system must reject each at the step where the
// mode changes what the actor shows.

use core::time::Duration;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props, SchedulerSettings};
use fraktor_actor_kernel::kernel::dispatch::ControlMessage;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;
use serde::Deserialize;

const TICK: Duration = Duration::from_millis(10);
/// The delay of every timer, a multiple of the tick.
const DELAY: Duration = Duration::from_millis(200);
const KEYS: [&str; 2] = ["A", "T"];
const CONTROL_AWARE: &str = "pekko.actor.mailbox.unbounded-control-aware-queue-based";
const DEQUE: &str = "pekko.actor.mailbox.unbounded-deque-based";

#[derive(Clone, Default)]
struct ControlledClock(Arc<AtomicU64>);

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// A payload of the spec other than `PoisonPill`, which the timer sends as
/// the system's `PoisonPill`.
#[derive(Clone, Debug)]
enum Payload {
  Tick(u32),
  Scheduled,
}

impl Payload {
  fn name(&self) -> String {
    match self {
      | Self::Tick(n) => format!("Tick({n})"),
      | Self::Scheduled => String::from("Scheduled"),
    }
  }
}

/// The spec's actions that the actor takes while it handles a message.
#[derive(Clone, Debug)]
enum Command {
  StartSingle(String, Option<Payload>),
  StartRepeating(String, Payload),
  Cancel(String),
  Throw,
  FailOnNextPayload,
  Stop,
  EnterStashing,
  UnstashAll,
  /// Lets the system finish a restart before a queued timer message.
  Settle,
}

impl ControlMessage for Command {}

/// A message the actor stashes ahead of the timer messages in a run that
/// restarts while it stashes, and ignores otherwise.
#[derive(Clone, Copy, Debug)]
struct Marker;

#[derive(Debug, Default, PartialEq, Eq)]
struct Observed {
  delivered: Vec<String>,
  alive: bool,
  timers: Vec<String>,
  pre_restart: Vec<(bool, bool)>,
  post_stop: Vec<bool>,
}

struct TimerActor {
  observed: Arc<Mutex<Observed>>,
  stashing: bool,
  fail_on_payload: bool,
}

impl TimerActor {
  fn active(context: &mut ActorContext<'_>) -> Vec<String> {
    KEYS.iter().filter(|key| context.timers().is_timer_active(key)).map(|key| String::from(*key)).collect()
  }

  fn command(&mut self, context: &mut ActorContext<'_>, command: &Command) {
    match command {
      | Command::StartSingle(key, Some(payload)) => {
        context.timers().start_single_timer(key, Message::new(payload.clone()), DELAY)
      },
      | Command::StartSingle(key, None) => context.timers().start_single_timer(key, Message::new(PoisonPill), DELAY),
      | Command::StartRepeating(key, payload) => {
        context.timers().start_timer_with_fixed_delay(key, Message::new(payload.clone()), DELAY)
      },
      | Command::Cancel(key) => context.timers().cancel(key),
      | Command::Throw => panic!("the spec's triggerRestart"),
      | Command::FailOnNextPayload => self.fail_on_payload = true,
      | Command::Stop => {
        let self_ref = context.self_ref();
        context.stop(&self_ref);
      },
      | Command::EnterStashing => self.stashing = true,
      | Command::UnstashAll => {
        self.stashing = false;
        context.unstash_all();
      },
      | Command::Settle => {},
    }
  }
}

impl Actor for TimerActor {
  fn pre_start(
    &mut self,
    context: &mut ActorContext<'_>,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    self.observed.lock().unwrap().timers = Self::active(context);
    Ok(())
  }

  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    if let Some(command) = message.downcast_ref::<Command>() {
      self.command(context, command);
    } else if message.is::<Marker>() {
      if self.stashing {
        context.stash();
      }
    } else if let Some(payload) = message.downcast_ref::<Payload>() {
      assert!(!self.fail_on_payload, "the spec's deliverTimerAndFail");
      if self.stashing {
        context.stash();
      } else {
        self.observed.lock().unwrap().delivered.push(payload.name());
      }
    }
    self.observed.lock().unwrap().timers = Self::active(context);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &fraktor_actor_kernel::kernel::actor::supervision::FailureCause,
    message: Option<&Message>,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    let active = !Self::active(context).is_empty();
    // The failing message must reach `pre_restart` as the payload the timer
    // carried (or the command that threw); a timer message the actor did not
    // unwrap is of a type the test does not know, and a missing one is wrong too.
    let unwrapped = message.is_some_and(|message| {
      message.is::<Payload>() || matches!(message.downcast_ref::<Command>(), Some(Command::Throw))
    });
    self.observed.lock().unwrap().pre_restart.push((active, unwrapped));
    Ok(())
  }

  fn post_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    self.observed.lock().unwrap().timers = Self::active(context);
    Ok(())
  }

  fn post_stop_with_context(
    &mut self,
    context: &mut ActorContext<'_>,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    let timers = Self::active(context);
    let mut observed = self.observed.lock().unwrap();
    observed.post_stop.push(!timers.is_empty());
    observed.timers = timers;
    observed.alive = false;
    Ok(())
  }
}

#[derive(Deserialize)]
struct State {
  delivered: Vec<String>,
  alive: bool,
  timers: Vec<String>,
  #[serde(rename = "preRestart")]
  pre_restart: Vec<(bool, bool)>,
  #[serde(rename = "postStop")]
  post_stop: Vec<bool>,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  w: State,
}

/// The runs of a fixture; a mutant keeps only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  single_timer_fires_once_and_stops_test: Option<Vec<Row>>,
  repeating_timer_fires_multiple_times_test: Option<Vec<Row>>,
  replace_timer_discards_enqueued_old_gen_test: Option<Vec<Row>>,
  cancel_timer_discards_enqueued_timer_test: Option<Vec<Row>>,
  restart_cancels_active_timers_test: Option<Vec<Row>>,
  restart_discards_old_incarnation_same_key_same_gen_alt1_test: Option<Vec<Row>>,
  restart_discards_old_incarnation_after_bump_alt2_test: Option<Vec<Row>>,
  stop_cancels_active_timers_test: Option<Vec<Row>>,
  auto_received_poison_pill_stops_actor_test: Option<Vec<Row>>,
  supervision_passes_unwrapped_timer_msg_to_pre_restart_test: Option<Vec<Row>>,
  stash_unstashes_unwrapped_timer_message_test: Option<Vec<Row>>,
  restart_unstashes_stashed_timer_message_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the actor timers traces");
  [
    ("singleTimerFiresOnceAndStopsTest", runs.single_timer_fires_once_and_stops_test),
    ("repeatingTimerFiresMultipleTimesTest", runs.repeating_timer_fires_multiple_times_test),
    ("replaceTimerDiscardsEnqueuedOldGenTest", runs.replace_timer_discards_enqueued_old_gen_test),
    ("cancelTimerDiscardsEnqueuedTimerTest", runs.cancel_timer_discards_enqueued_timer_test),
    ("restartCancelsActiveTimersTest", runs.restart_cancels_active_timers_test),
    (
      "restartDiscardsOldIncarnationSameKeySameGenAlt1Test",
      runs.restart_discards_old_incarnation_same_key_same_gen_alt1_test,
    ),
    ("restartDiscardsOldIncarnationAfterBumpAlt2Test", runs.restart_discards_old_incarnation_after_bump_alt2_test),
    ("stopCancelsActiveTimersTest", runs.stop_cancels_active_timers_test),
    ("autoReceivedPoisonPillStopsActorTest", runs.auto_received_poison_pill_stops_actor_test),
    (
      "supervisionPassesUnwrappedTimerMsgToPreRestartTest",
      runs.supervision_passes_unwrapped_timer_msg_to_pre_restart_test,
    ),
    ("stashUnstashesUnwrappedTimerMessageTest", runs.stash_unstashes_unwrapped_timer_message_test),
    ("restartUnstashesStashedTimerMessageTest", runs.restart_unstashes_stashed_timer_message_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

/// The name of an action and its arguments, without quotes.
fn parse(action: &str) -> (&str, Vec<&str>) {
  match action.split_once('(') {
    | Some((name, rest)) => {
      let inner = rest.strip_suffix(')').unwrap_or_else(|| panic!("`{action}` is not closed"));
      (name, inner.split(", ").map(|argument| argument.trim_matches('"')).collect())
    },
    | None => (action, Vec::new()),
  }
}

/// `Tick(n)` or `Scheduled`; `None` stands for `PoisonPill`.
fn payload(argument: &str) -> Option<Payload> {
  match argument {
    | "Scheduled" => Some(Payload::Scheduled),
    | "PoisonPill" => None,
    | tick => {
      let n = tick.strip_prefix("Tick(").and_then(|rest| rest.strip_suffix(')'));
      Some(Payload::Tick(n.and_then(|n| n.parse().ok()).unwrap_or_else(|| panic!("unknown payload `{tick}`"))))
    },
  }
}

struct World {
  system: ActorSystem,
  clock: ControlledClock,
  actor: ActorRef,
  observed: Arc<Mutex<Observed>>,
  /// Whether the mailbox is the deque-based one of a run that stashes.
  deque: bool,
  /// Whether the run restarts while the actor stashes.
  marker: bool,
}

impl World {
  fn new(mailbox: &str, marker: bool) -> Self {
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32))
      .with_setup(
        fraktor_actor_kernel::kernel::actor::LoggingSettings::defaults()
          .with_stdout_log_level(fraktor_actor_kernel::kernel::actor::logging::LogLevel::Off),
      )
      .with_setup(
        fraktor_actor_kernel::kernel::actor::logging::LoggersSetup::defaults()
          .with_loggers(vec![fraktor_actor_kernel::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
      );
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "ActorTimers",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    let clock = ControlledClock::default();
    system.set_clock(Arc::new(clock.clone()));
    system.register_control_message::<Command>();
    let observed = Arc::new(Mutex::new(Observed { alive: true, ..Observed::default() }));
    let shared = Arc::clone(&observed);
    let props =
      Props::new(move || TimerActor { observed: Arc::clone(&shared), stashing: false, fail_on_payload: false })
        .with_mailbox(mailbox);
    let actor = system.actor_of(props);
    system.run_until_idle();
    Self { system, clock, actor, observed, deque: mailbox == DEQUE, marker }
  }

  /// Sends a command and has the actor handle it.
  fn command(&mut self, command: Command) {
    self.actor.tell(command, self.system.dead_letters());
    assert!(self.system.run_one(), "the actor handles the command");
  }

  fn drain_ticks(&self) {
    while let TickOutcome::Advanced = self.system.advance_scheduler_tick() {}
  }

  /// Moves the clock past the delay, a tick at a time, after the wheel has
  /// taken the timers started at the current time.
  fn elapse(&self) {
    self.drain_ticks();
    let mut left = DELAY;
    while !left.is_zero() {
      self.clock.0.fetch_add(TICK.as_nanos() as u64, Ordering::SeqCst);
      left -= TICK;
      self.drain_ticks();
    }
  }

  fn apply(&mut self, action: &str) {
    let (name, arguments) = parse(action);
    match name {
      | "init" => {},
      | "startSingle" => self.command(Command::StartSingle(arguments[0].into(), payload(arguments[1]))),
      | "startRepeating" => {
        let repeated = payload(arguments[1]).unwrap_or_else(|| panic!("`{action}` repeats a PoisonPill"));
        self.command(Command::StartRepeating(arguments[0].into(), repeated));
      },
      | "cancelTimer" => self.command(Command::Cancel(arguments[0].into())),
      | "fireTimer" => {
        assert_eq!(self.observed.lock().unwrap().timers, vec![arguments[0]], "`{action}` fires the only timer");
        self.elapse();
      },
      | "deliverNext" => assert!(self.system.run_one(), "`{action}` hands a message to the actor"),
      | "deliverTimerAndFail" => {
        self.command(Command::FailOnNextPayload);
        assert!(self.system.run_one(), "`{action}` hands the timer message to the actor");
        self.command(Command::Settle);
      },
      | "triggerRestart" => {
        self.command(Command::Throw);
        if self.deque {
          // A control message cannot pass the stash the restart puts back to
          // the front of the mailbox; the drive that finishes the restart
          // hands over the marker stashed ahead of the timer messages.
          self.system.run_one();
        } else {
          self.command(Command::Settle);
        }
      },
      | "stopActor" => {
        self.command(Command::Stop);
        self.system.run_until_idle();
      },
      | "enterStashing" => {
        self.command(Command::EnterStashing);
        if self.marker {
          self.actor.tell(Marker, self.system.dead_letters());
          assert!(self.system.run_one(), "the actor stashes the marker");
        }
      },
      | "stopStashingAndUnstashAll" => self.command(Command::UnstashAll),
      | other => panic!("unexpected step `{other}`"),
    }
  }

  fn observe(&self) -> Observed {
    let observed = self.observed.lock().unwrap();
    Observed {
      delivered: observed.delivered.clone(),
      alive: observed.alive,
      timers: observed.timers.clone(),
      pre_restart: observed.pre_restart.clone(),
      post_stop: observed.post_stop.clone(),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// The first step at which the system differs from the run, with the action,
/// what the run expects, and what the system shows.
type Departure = Box<(usize, String, Observed, Observed)>;

fn replay(rows: Vec<Row>) -> Result<(), Departure> {
  let stashes = rows.iter().any(|row| row.action == "enterStashing");
  let restarts = rows.iter().any(|row| row.action == "triggerRestart");
  let mut world = World::new(if stashes { DEQUE } else { CONTROL_AWARE }, stashes && restarts);
  for (index, row) in rows.into_iter().enumerate() {
    world.apply(&row.action);
    let observed = world.observe();
    let expected = Observed {
      delivered: row.w.delivered,
      alive: row.w.alive,
      timers: row.w.timers,
      pre_restart: row.w.pre_restart,
      post_stop: row.w.post_stop,
    };
    if observed != expected {
      return Err(Box::new((index, row.action, expected, observed)));
    }
  }
  Ok(())
}

#[test]
fn actor_timers_replays_the_runs() {
  let runs = runs(include_str!("actor_timers_traces.json"));
  assert_eq!(runs.len(), 12, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(rows) {
      panic!("{run}: {departure:?}");
    }
  }
}

#[test]
fn actor_timers_rejects_each_mutant() {
  // Each broken mode with the step at which it departs from the system.
  for (mutant, json, step) in [
    ("BugIgnoreOwner", include_str!("actor_timers_BugIgnoreOwner_traces.json"), "deliverNext"),
    ("BugIgnoreGen", include_str!("actor_timers_BugIgnoreGen_traces.json"), "deliverNext"),
    ("BugKeepSingleActive", include_str!("actor_timers_BugKeepSingleActive_traces.json"), "deliverNext"),
    ("BugSkipCancelOnRestart", include_str!("actor_timers_BugSkipCancelOnRestart_traces.json"), "triggerRestart"),
    ("BugSkipCancelOnStop", include_str!("actor_timers_BugSkipCancelOnStop_traces.json"), "stopActor"),
    ("BugPassWrappedOnFail", include_str!("actor_timers_BugPassWrappedOnFail_traces.json"), "deliverTimerAndFail"),
    ("BugStashWrappedTimer", include_str!("actor_timers_BugStashWrappedTimer_traces.json"), "deliverNext"),
    // The system hands the stashed message to the new incarnation, which the
    // copy that drops the stash on a restart never delivers.
    ("RestartDropsStash", include_str!("actor_timers_RestartDropsStash_traces.json"), "stopActor"),
  ] {
    let runs = runs(json);
    assert!(!runs.is_empty(), "{mutant}: the fixture holds runs of the mutant");
    for (run, rows) in runs {
      match replay(rows) {
        | Err(departure) if departure.1 == step => {},
        | Err(departure) => panic!("{mutant} {run}: departs elsewhere: {departure:?}"),
        | Ok(()) => panic!("{mutant} {run}: the system follows the mutant"),
      }
    }
  }
}
