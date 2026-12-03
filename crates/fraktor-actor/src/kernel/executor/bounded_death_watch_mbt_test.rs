use std::sync::Mutex;

use serde::Deserialize;

use super::{
  death_watch_delivery_order::{queue_watch_for_direct_receive, ObservedBoundary, RecordsMessages},
  ActorRef, ActorSystem, DispatchSettings, Executor, Mailbox, Message, Props, RunOutcome, Terminated, UnwindCatcher,
};
use crate::kernel::{
  actor::{dispatch_settings::MailboxDefinition, SuppressedDeadLetter},
  event::EventClass,
  sync::Arc,
};
use portable_atomic::{AtomicUsize, Ordering};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Checkpoint {
  input: String,
  queued_notices: usize,
  refused: usize,
  received: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Traces {
  retains_old_value_test: Vec<Checkpoint>,
  unwatch_clears_old_value_test: Vec<Checkpoint>,
  calling_thread_delivers_test: Vec<Checkpoint>,
}

struct Replay {
  system: ActorSystem,
  boundary: Arc<ObservedBoundary>,
  watcher: ActorRef,
  watchee: ActorRef,
  received: Arc<Mutex<Vec<&'static str>>>,
  refused: Arc<AtomicUsize>,
}

impl Replay {
  fn new() -> Self {
    let boundary = Arc::new(ObservedBoundary::new());
    let mut system = ActorSystem::with_failure_catcher("BoundedDeathWatch", boundary.clone(), Arc::new(UnwindCatcher));
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher("bounded-one", MailboxDefinition::bounded(1, 0));
    Executor::lend(system.executor_for_test(), |executor| executor.set_dispatch_settings(settings));

    let received = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&received);
    let watcher = system.actor_of(Props::new(move || RecordsMessages(Arc::clone(&log))).with_dispatcher("bounded-one"));
    let watchee = system.actor_of(Props::empty());
    let refused = Arc::new(AtomicUsize::new(0));
    let refused_log = Arc::clone(&refused);
    let dead_letters = system.dead_letters();
    let target = watchee.clone();
    let listener = system.function_ref("refused-notices", move |_: &ActorRef, message: Message| {
      if message.downcast_ref::<SuppressedDeadLetter>().is_some_and(|letter| {
        letter.recipient() == &dead_letters
          && letter.message().downcast_ref::<Terminated>().is_some_and(|notice| notice.target() == &target)
      }) {
        refused_log.fetch_add(1, Ordering::Relaxed);
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>()).unwrap();
    system.run_until_idle();

    Self { system, boundary, watcher, watchee, received, refused }
  }

  fn advance(&self, executor: &Executor, input: &str) {
    let mailbox = executor.mailbox_of(&self.watcher).unwrap();
    match input {
      | "ready" => {},
      | "watch_old" => executor.watch_with(&self.watcher, &self.watchee, Message::new("old")),
      | "refuse" => {
        assert!(mailbox.suspend());
        executor.stop(&self.watchee);
        self.watcher.tell("filler", self.watcher.clone());
      },
      | "drain_filler" | "consume_notice" => {
        assert!(mailbox.resume());
        Mailbox::schedule(&mailbox);
      },
      | "unwatch" => executor.unwatch(&self.watcher, &self.watchee),
      | "queue_notice" => {
        assert!(mailbox.suspend());
        executor.watch_with(&self.watcher, &self.watchee, Message::new("new"));
      },
      | "calling_thread" => return self.receive_directly(executor),
      | other => panic!("unknown bounded DeathWatch input {other}"),
    }
    executor.run_until_idle();
  }

  fn receive_directly(&self, executor: &Executor) {
    queue_watch_for_direct_receive(executor, &self.watcher, &self.watchee, Message::new("new"));
    let system = self.system.downgrade();
    self.boundary.reenter_on_next_schedule(system.clone());
    let outcome = system.receive_directly(&self.watcher, Message::new("direct"), self.system.dead_letters());
    assert!(matches!(outcome, RunOutcome::Completed));
  }

  fn check(&self, trace: &str, step: &Checkpoint) {
    Executor::lend(self.system.executor_for_test(), |executor| {
      self.advance(executor, &step.input);
      let input = &step.input;
      assert_eq!(self.refused.load(Ordering::Relaxed), step.refused, "{trace} {input}: refused notices");
      assert_eq!(
        executor.queued_notices.load(Ordering::Relaxed),
        step.queued_notices,
        "{trace} {input}: queued notices"
      );
      let expected: Vec<_> = step.received.iter().map(String::as_str).collect();
      assert_eq!(*self.received.lock().unwrap(), expected, "{trace} {input}: received messages");
    });
  }
}

#[test]
#[ignore = "model replay runs in the quint CI job"]
fn replays_admission_after_bounded_death_watch_refusal() {
  let traces: Traces = itf::from_str(include_str!("../../../tests/bounded_death_watch_traces.json"))
    .expect("decode the bounded DeathWatch traces");
  for (name, steps) in [
    ("retainsOldValueTest", traces.retains_old_value_test),
    ("unwatchClearsOldValueTest", traces.unwatch_clears_old_value_test),
    ("callingThreadDeliversTest", traces.calling_thread_delivers_test),
  ] {
    assert!(steps.len() > 1);
    let replay = Replay::new();
    for step in steps {
      replay.check(name, &step);
    }
  }
}
