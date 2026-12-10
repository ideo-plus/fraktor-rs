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

//! Ported from Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala`
//! (#1967): the typed timers on the actor system.
//!
//! Nine of the thirteen cases are here. The four that restart the actor
//! (`discard timers from old incarnation after restart, alt 1` and `alt 2`,
//! `discard TimerMsg on restart`, `discard TimerMsg when exception from
//! withTimers block`) need `Behaviors.supervise`, which the typed module lacks
//! yet. Pekko's timers without a key use the message as the key; the port
//! names a key of the same message.

use std::{collections::BTreeSet, thread, time::Duration};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  timer::TimerScheduler,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, FishingOutcome, TestKitSettings,
};

const INTERVAL: Duration = Duration::from_millis(100);
const INTERVAL_SLACK: Duration = Duration::from_millis(40);
const SCHEDULER_TICK: Duration = Duration::from_millis(10);
const MIN_TICK_OBSERVATION_WINDOW: Duration = Duration::from_millis(100);

fn probe_timeout(settings: TestKitSettings, base: Duration, min_dilated: Duration) -> Duration {
  base.max(min_dilated.div_f64(settings.time_factor()))
}

#[derive(Clone)]
enum Command {
  Tick(u32),
  SlowThenBump(Duration),
  End,
  Throw,
  Cancel,
}

#[derive(Clone, Debug, PartialEq)]
enum Event {
  Tock(u32),
  GotPostStop(bool),
  Cancelled,
}

fn target(
  monitor: ActorRef<Event>,
  timer: TimerScheduler<Command>,
  bump_count: u32,
  interval: Duration,
) -> Behavior<Command> {
  let on_signal_monitor = monitor.clone();
  let on_signal_timer = timer.clone();
  Behaviors::receive_with_signal(
    move |_context: &mut dyn ActorContext<Command>, command| match command {
      | Command::Tick(n) => {
        monitor.tell(Event::Tock(n));
        Behaviors::same()
      },
      | Command::SlowThenBump(slow) => {
        thread::sleep(slow);
        bump(&monitor, &timer, bump_count, interval)
      },
      | Command::End => Behaviors::stopped(),
      | Command::Cancel => {
        timer.cancel("T");
        monitor.tell(Event::Cancelled);
        Behaviors::same()
      },
      | Command::Throw => panic!("simulated exc"),
    },
    move |_context, signal| {
      if matches!(signal, Signal::PostStop) {
        on_signal_monitor.tell(Event::GotPostStop(on_signal_timer.is_timer_active("T")));
      }
      Behaviors::same()
    },
  )
}

fn bump(
  monitor: &ActorRef<Event>,
  timer: &TimerScheduler<Command>,
  bump_count: u32,
  interval: Duration,
) -> Behavior<Command> {
  let next_count = bump_count + 1;
  timer.start_timer_with_fixed_delay("T", Command::Tick(next_count), interval);
  target(monitor.clone(), timer.clone(), next_count, interval)
}

// "A timer" must "schedule non-repeated ticks" (TimerSpec.scala:98-111).
#[test]
fn a_timer_must_schedule_non_repeated_ticks() {
  let kit = ActorTestKit::new("TimerSpecNonRepeated");
  let settings = kit.test_kit_settings();
  let single_delay = settings.dilated(Duration::from_millis(10));
  let interval = settings.dilated(INTERVAL);
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_single_timer("Tick(1)", Command::Tick(1), single_delay);
    target(monitor.clone(), timer, 1, interval)
  }));

  probe.expect_message(Event::Tock(1));
  probe.expect_no_message_within(settings.dilated(Duration::from_millis(50)));

  actor.tell(Command::End);
  probe.expect_message(Event::GotPostStop(false));
}

// "A timer" must "schedule repeated ticks" (TimerSpec.scala:113-129).
#[test]
fn a_timer_must_schedule_repeated_ticks() {
  let kit = ActorTestKit::new("TimerSpecRepeated");
  let settings = kit.test_kit_settings();
  let interval = settings.dilated(INTERVAL);
  let within_max =
    probe_timeout(settings, INTERVAL * 5, (interval.max(SCHEDULER_TICK) * 5).max(MIN_TICK_OBSERVATION_WINDOW));
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_timer_with_fixed_delay("T", Command::Tick(1), interval);
    target(monitor.clone(), timer, 1, interval)
  }));

  probe.within(Duration::ZERO, within_max, || {
    probe.expect_message(Event::Tock(1));
    probe.expect_message(Event::Tock(1));
    probe.expect_message(Event::Tock(1));
  });

  actor.tell(Command::End);
  probe.expect_message(Event::GotPostStop(false));
}

// "A timer" must "replace timer" (TimerSpec.scala:131-149).
#[test]
fn a_timer_must_replace_timer() {
  let kit = ActorTestKit::new("TimerSpecReplace");
  let settings = kit.test_kit_settings();
  let interval = settings.dilated(INTERVAL);
  let wait = interval.max(SCHEDULER_TICK) + settings.dilated(INTERVAL_SLACK).max(SCHEDULER_TICK);
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_timer_with_fixed_delay("T", Command::Tick(1), interval);
    target(monitor.clone(), timer, 1, interval)
  }));

  probe.expect_message(Event::Tock(1));
  // The next Tock(1) falls due while the actor is slow, but is discarded
  // because of the new timer. Pekko holds the actor on a latch the test
  // releases; the probe here runs the system on the test's thread, so the
  // actor is slow for a fixed time instead.
  actor.tell(Command::SlowThenBump(wait));
  probe.expect_no_message_within(wait);
  probe.expect_message(Event::Tock(2));

  actor.tell(Command::End);
  probe.expect_message(Event::GotPostStop(false));
}

// "A timer" must "cancel timer" (TimerSpec.scala:151-172).
#[test]
fn a_timer_must_cancel_timer() {
  let kit = ActorTestKit::new("TimerSpecCancel");
  let settings = kit.test_kit_settings();
  let interval = settings.dilated(INTERVAL);
  let wait = interval.max(SCHEDULER_TICK) + settings.dilated(INTERVAL_SLACK).max(SCHEDULER_TICK);
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_timer_with_fixed_delay("T", Command::Tick(1), interval);
    target(monitor.clone(), timer, 1, interval)
  }));

  probe.expect_message(Event::Tock(1));
  actor.tell(Command::Cancel);
  probe.fish_for_message(Duration::from_secs(3), "the cancellation", |event| match event {
    // We don't know that we will see exactly one tock,
    | Event::Tock(_) => FishingOutcome::Continue,
    // but we know that after we saw Cancelled we won't see any more.
    | Event::Cancelled => FishingOutcome::Complete,
    | other => FishingOutcome::Fail(format!("unexpected message: {other:?}")),
  });
  probe.expect_no_message_within(wait);

  actor.tell(Command::End);
  probe.expect_message(Event::GotPostStop(false));
}

// "A timer" must "cancel timers when stopped from exception" (TimerSpec.scala:232-243).
#[test]
fn a_timer_must_cancel_timers_when_stopped_from_exception() {
  let kit = ActorTestKit::new("TimerSpecStoppedFromException");
  let interval = kit.test_kit_settings().dilated(INTERVAL);
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_timer_with_fixed_delay("T", Command::Tick(1), interval);
    target(monitor.clone(), timer, 1, interval)
  }));

  LoggingTestKit::error("simulated exc").expect(kit.system(), || {
    actor.tell(Command::Throw);
    probe.expect_message(Event::GotPostStop(false));
  });
}

// "A timer" must "cancel timers when stopped voluntarily" (TimerSpec.scala:245-254).
#[test]
fn a_timer_must_cancel_timers_when_stopped_voluntarily() {
  let kit = ActorTestKit::new("TimerSpecStoppedVoluntarily");
  let interval = kit.test_kit_settings().dilated(INTERVAL);
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_timer_with_fixed_delay("T", Command::Tick(1), interval);
    target(monitor.clone(), timer, 1, interval)
  }));

  actor.tell(Command::End);
  probe.expect_message(Event::GotPostStop(false));
}

// "A timer" must "allow for nested timers" (TimerSpec.scala:256-281).
#[test]
fn a_timer_must_allow_for_nested_timers() {
  let kit = ActorTestKit::new("TimerSpecNested");
  let settings = kit.test_kit_settings();
  let delay = settings.dilated(Duration::from_millis(50));
  let fish_max = probe_timeout(
    settings,
    Duration::from_millis(500),
    (delay.max(SCHEDULER_TICK) * 10).max(MIN_TICK_OBSERVATION_WINDOW),
  );
  let probe = kit.create_test_probe::<String>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |outer_timer: TimerScheduler<String>| {
    outer_timer.start_timer_with_fixed_delay("outer-message", String::from("outer-message"), delay);
    let monitor = monitor.clone();
    Behaviors::with_timers(move |inner_timer: TimerScheduler<String>| {
      inner_timer.start_timer_with_fixed_delay("inner-message", String::from("inner-message"), delay);
      let monitor = monitor.clone();
      Behaviors::receive_message(move |message: String| {
        if message == "stop" {
          Behaviors::stopped()
        } else {
          monitor.tell(message);
          Behaviors::same()
        }
      })
    })
  }));

  let mut seen = BTreeSet::new();
  probe.fish_for_message(fish_max, "both timers", |message| {
    seen.insert(message.clone());
    if seen.len() == 2 {
      FishingOutcome::Complete
    } else {
      FishingOutcome::Continue
    }
  });

  actor.tell(String::from("stop"));
}

fn new_behavior(probe: ActorRef<String>, n: u32, delay: Duration) -> Behavior<String> {
  Behaviors::with_timers(move |timers: TimerScheduler<String>| {
    timers.start_timer_with_fixed_delay(format!("message{n}"), format!("message{n}"), delay);
    let probe = probe.clone();
    Behaviors::receive_message(move |message: String| {
      if message == "stop" {
        Behaviors::stopped()
      } else {
        probe.tell(message);
        new_behavior(probe.clone(), n + 1, delay)
      }
    })
  })
}

// "A timer" must "keep timers when behavior changes" (TimerSpec.scala:283-306).
#[test]
fn a_timer_must_keep_timers_when_behavior_changes() {
  let kit = ActorTestKit::new("TimerSpecBehaviorChanges");
  let settings = kit.test_kit_settings();
  let delay = settings.dilated(Duration::from_millis(50));
  let fish_max = probe_timeout(
    settings,
    Duration::from_millis(500),
    (delay.max(SCHEDULER_TICK) * 10).max(MIN_TICK_OBSERVATION_WINDOW),
  );
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(new_behavior(probe.actor_ref().clone(), 1, delay));

  let mut saw_message2 = false;
  let mut saw_message1_after_change = false;
  probe.fish_for_message(fish_max, "old timer after behavior change", |message| {
    if message == "message2" {
      saw_message2 = true;
    } else if saw_message2 && message == "message1" {
      saw_message1_after_change = true;
    }
    if saw_message1_after_change {
      FishingOutcome::Complete
    } else {
      FishingOutcome::Continue
    }
  });

  actor.tell(String::from("stop"));
}

// "A timer" must "not leak timers when PostStop is used" (TimerSpec.scala:308-325).
// Pekko's `Behaviors.stopped(postStop)` runs the callback on `PostStop`; the
// port's behavior that returns `stopped` is sent `PostStop` there. Pekko waits
// for the callback's log line; the typed context of the actor system logs
// nothing yet (#2037), so the callback tells the probe instead.
#[test]
fn a_timer_must_not_leak_timers_when_post_stop_is_used() {
  let kit = ActorTestKit::new("TimerSpecNoLeak");
  let settings = kit.test_kit_settings();
  let tick_delay = settings.dilated(Duration::from_millis(50));
  let dead_letter_probe = kit.create_dead_letter_probe();
  let probe = kit.create_test_probe::<String>();
  let stopping = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timers: TimerScheduler<String>| {
    let stopping = stopping.clone();
    Behaviors::setup(move |_context: &mut dyn ActorContext<String>| {
      let stopping = stopping.clone();
      timers.start_timer_with_fixed_delay("test", String::from("test"), tick_delay);
      Behaviors::receive_with_signal(
        |_context, _message: String| Behaviors::stopped(),
        move |_context, signal| {
          if matches!(signal, Signal::PostStop) {
            stopping.tell(String::from("stopping"));
          }
          Behaviors::same()
        },
      )
    })
  }));
  actor.tell(String::from("stop"));
  probe.expect_message(String::from("stopping"));
  probe.expect_terminated(&actor);
  dead_letter_probe.expect_no_message_within(settings.dilated(Duration::from_millis(200)));
}
