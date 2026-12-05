// SPDX-License-Identifier: Apache-2.0

use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{Actor, ActorContext, DeadLetter, Props},
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  event::EventClass,
  message::Message,
  scheduler::Cancellable,
};
use fraktor_actor_port::Clock;
use serde::Deserialize;

const PERIOD: Duration = Duration::from_millis(100);

#[derive(Default)]
struct PeriodClock(AtomicU64);

impl Clock for PeriodClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::Relaxed) * 100)
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
struct Deliveries {
  live: usize,
  dead: usize,
}

struct Scheduled;

struct ObserveDeliveries(Arc<Mutex<Deliveries>>);

impl Actor for ObserveDeliveries {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message.is::<Scheduled>() {
      self.0.lock().unwrap().live += 1;
    } else if message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.message().is::<Scheduled>()) {
      self.0.lock().unwrap().dead += 1;
    }
  }
}

#[derive(Deserialize)]
struct Snapshot {
  rate:       bool,
  deliveries: Deliveries,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  s:      Snapshot,
}

struct World {
  system:     ActorSystem,
  receiver:   ActorRef,
  clock:      Arc<PeriodClock>,
  deliveries: Arc<Mutex<Deliveries>>,
  handle:     Option<Arc<dyn Cancellable>>,
  rate:       bool,
}

impl World {
  fn new(rate: bool) -> Self {
    let mut system = ActorSystem::new("RepeatingMessage", Arc::new(ChannelBoundary::new()));
    let clock = Arc::new(PeriodClock::default());
    system.set_clock(Arc::clone(&clock) as Arc<dyn Clock>);
    let deliveries = Arc::new(Mutex::new(Deliveries::default()));
    let observed = Arc::clone(&deliveries);
    let props = Props::new(move || ObserveDeliveries(Arc::clone(&observed)));
    let receiver = system.actor_of(props.clone());
    let dead_letter_listener = system.actor_of(props);
    system.event_stream().subscribe(Some(dead_letter_listener), EventClass::of::<DeadLetter>()).unwrap();
    system.run_until_idle();
    Self { system, receiver, clock, deliveries, handle: None, rate }
  }

  fn schedule(&self) -> Arc<dyn Cancellable> {
    let scheduler = self.system.scheduler();
    let receiver = self.receiver.clone();
    let message = Message::new(Scheduled);
    let sender = self.system.dead_letters();
    let executor = self.system.default_task_executor();
    if self.rate {
      scheduler.schedule_at_fixed_rate_message(PERIOD, PERIOD, receiver, message, sender, executor)
    } else {
      scheduler.schedule_with_fixed_delay_message(PERIOD, PERIOD, receiver, message, sender, executor)
    }
    .expect("a repeating reservation")
  }

  fn apply(&mut self, action: &str) -> Deliveries {
    match action {
      | "schedule" => self.handle = Some(self.schedule()),
      | "dropHandle" => drop(self.handle.take().expect("the caller holds the handle")),
      | "cancel" => assert!(self.handle.as_ref().expect("the caller holds the handle").cancel()),
      | "terminate" => self.system.stop(&self.receiver),
      | "advancePeriod" => {
        self.clock.0.fetch_add(1, Ordering::Relaxed);
      },
      | _ => panic!("unknown action {action}"),
    }
    self.system.run_until_idle();
    if action == "terminate" {
      assert!(self.system.is_actor_terminated(&self.receiver));
    }
    *self.deliveries.lock().unwrap()
  }
}

#[derive(Debug, Eq, PartialEq)]
struct Mismatch<'a> {
  index:    usize,
  action:   &'a str,
  expected: Deliveries,
  observed: Deliveries,
}

fn replay(steps: &[Step]) -> Result<(), Mismatch<'_>> {
  let mut world = World::new(steps[0].s.rate);
  for (index, step) in steps.iter().enumerate().skip(1) {
    let observed = world.apply(&step.action);
    let expected = step.s.deliveries;
    if observed != expected {
      return Err(Mismatch { index, action: &step.action, expected, observed });
    }
  }
  Ok(())
}

#[test]
fn repeating_message_scheduler_matches_quint() {
  let runs: std::collections::BTreeMap<String, Vec<Step>> =
    itf::from_str(include_str!("repeating_message_scheduler_traces.json")).unwrap();
  for (name, steps) in runs {
    assert_eq!(replay(&steps), Ok(()), "{name}");
  }
}

#[test]
fn repeating_message_scheduler_rejects_a_second_dead_letter() {
  let runs: std::collections::BTreeMap<String, Vec<Step>> =
    itf::from_str(include_str!("repeating_message_scheduler_requires_retained_handle_traces.json")).unwrap();
  for (name, steps) in runs {
    assert_eq!(
      replay(&steps),
      Err(Mismatch {
        index:    7,
        action:   "advancePeriod",
        expected: Deliveries { live: 2, dead: 2 },
        observed: Deliveries { live: 2, dead: 1 },
      }),
      "{name}",
    );
  }
}
