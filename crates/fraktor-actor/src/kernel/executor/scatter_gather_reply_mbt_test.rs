//! Replays Quint traces through a scatter-gather pool and its temporary reply address.

use core::time::Duration;
use std::io;
use std::sync::{Arc, Mutex, Weak};

use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;

use crate::adaptor::ChannelBoundary;
use crate::kernel::actor::{Actor, ActorContext, PoolKind, Props, RouterConfig, Status, Terminated};
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::executor::SharedTables;
use crate::kernel::message::Message;
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::tests::pick_i64;
use crate::kernel::Clock;

struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

enum WatchCommand {
  Watch(ActorRef),
  Unwatch(ActorRef),
}

struct Routee {
  asked: Arc<Mutex<Option<(ActorRef, ActorRef)>>>,
  notices: Arc<Mutex<Vec<Terminated>>>,
}

impl Actor for Routee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.notices.lock().unwrap().push(notice.clone());
    } else if let Some(command) = message.downcast_ref::<WatchCommand>() {
      match command {
        | WatchCommand::Watch(target) => context.watch(target),
        | WatchCommand::Unwatch(target) => context.unwatch(target),
      };
    } else {
      *self.asked.lock().unwrap() = Some((context.self_ref(), context.sender()));
    }
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Replied,
  TimedOut,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ReplyState {
  now: u64,
  deadline: u64,
  timer_key: u64,
  outcome: Outcome,
  replies: usize,
  watching: bool,
  notices: usize,
}

struct Fixture {
  system: ActorSystem,
  shared: Arc<SharedTables>,
  clock: Arc<ManualClock>,
  routee: ActorRef,
  replier: ActorRef,
  initial_key: u64,
  replies: Arc<Mutex<Vec<Message>>>,
  notices: Arc<Mutex<Vec<Terminated>>>,
}

impl Fixture {
  fn start() -> Result<Self> {
    let mut system = ActorSystem::new("ScatterGatherMBT", Arc::new(ChannelBoundary::new()));
    let clock = Arc::new(ManualClock(Mutex::new(Duration::from_secs(10))));
    system.set_clock(clock.clone());
    let dead_letters = system.dead_letters();
    let shared = dead_letters
      .dead_letters_owner()
      .and_then(Weak::upgrade)
      .ok_or_else(|| io::Error::other("scatter-gather system is missing"))?;

    let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
    let sender = system.function_ref("replies", {
      let replies = replies.clone();
      move |_, message| replies.lock().unwrap().push(message)
    });
    let asked: Arc<Mutex<Option<(ActorRef, ActorRef)>>> = Arc::default();
    let notices = Arc::new(Mutex::new(Vec::new()));
    let props = {
      let asked = asked.clone();
      let notices = notices.clone();
      Props::new(move || Routee { asked: asked.clone(), notices: notices.clone() })
    };
    let pool = system.actor_of(props.with_router(RouterConfig {
      pool: PoolKind::ScatterGatherFirstCompleted { within: Duration::from_secs(5) },
      nr_of_instances: 1,
      router_dispatcher: None,
    }));
    pool.tell("question", sender);
    system.run_until_idle();
    let (routee, replier) = asked.lock().unwrap().take().ok_or_else(|| io::Error::other("routee was not asked"))?;
    let (_, initial_key) = timer(&shared)?.ok_or_else(|| io::Error::other("gather timer was not armed"))?;
    Ok(Self { system, shared, clock, routee, replier, initial_key, replies, notices })
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Advance" => {
        *self.clock.0.lock().unwrap() = Duration::from_secs(pick_i64(step, "reading")?.try_into()?);
      },
      | "ReplaceClock" => {
        let reading = Duration::from_secs(pick_i64(step, "reading")?.try_into()?);
        self.clock = Arc::new(ManualClock(Mutex::new(reading)));
        self.system.set_clock(self.clock.clone());
      },
      | "Reply" => self.replier.tell("reply", self.routee.clone()),
      | "Watch" => self.routee.tell(WatchCommand::Watch(self.replier.clone()), self.system.dead_letters()),
      | "Unwatch" => self.routee.tell(WatchCommand::Unwatch(self.replier.clone()), self.system.dead_letters()),
      | other => return Err(io::Error::other(format!("unexpected scatter-gather action {other}")).into()),
    }
    self.system.run_until_idle();
    Ok(())
  }
}

fn timer(shared: &SharedTables) -> Result<Option<(Duration, u64)>> {
  let (count, entry) = shared
    .inner
    .with(|state| (state.scatter_gather_timeouts.len(), state.scatter_gather_timeouts.keys().next().copied()));
  if count > 1 {
    return Err(io::Error::other(format!("one ask has {count} pending timers")).into());
  }
  Ok(entry)
}

#[derive(Default)]
struct ReplyDriver(Option<Fixture>);

impl ReplyDriver {
  fn fixture(&self) -> Result<&Fixture> {
    self.0.as_ref().ok_or_else(|| io::Error::other("trace has not started").into())
  }
}

impl Driver for ReplyDriver {
  type State = ReplyState;

  fn config() -> Config {
    Config { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    if step.action_taken == "Start" {
      self.0 = Some(Fixture::start()?);
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| io::Error::other("trace has not started"))?.step(step)
  }
}

impl State<ReplyDriver> for ReplyState {
  fn from_driver(driver: &ReplyDriver) -> Result<Self> {
    let fixture = driver.fixture()?;
    let (deadline, timer_key) = match timer(&fixture.shared)? {
      | Some((deadline, key)) if key == fixture.initial_key => (deadline.as_secs(), 1),
      | Some((_, key)) => {
        return Err(io::Error::other(format!("cancel key changed from {} to {key}", fixture.initial_key)).into());
      },
      | None => (0, 0),
    };
    let replies = fixture.replies.lock().unwrap();
    let outcome = match replies.as_slice() {
      | [] => Outcome::Pending,
      | [message] if message.downcast_ref::<&str>() == Some(&"reply") => Outcome::Replied,
      | [message]
        if message
          .downcast_ref::<Status>()
          .and_then(Status::cause)
          .is_some_and(|cause| cause.is::<AskTimeoutException>()) =>
      {
        Outcome::TimedOut
      },
      | _ => return Err(io::Error::other(format!("unexpected gather results: {replies:?}")).into()),
    };
    let notices = fixture.notices.lock().unwrap();
    for notice in notices.iter() {
      if notice.target() != &fixture.replier || !notice.existence_confirmed() || notice.address_terminated() {
        return Err(io::Error::other(format!("unexpected DeathWatch notification: {notice:?}")).into());
      }
    }
    Ok(Self {
      now: fixture.shared.now_opt().ok_or_else(|| io::Error::other("clock is missing"))?.as_secs(),
      deadline,
      timer_key,
      outcome,
      replies: replies.len(),
      watching: fixture.shared.is_watching(&fixture.routee, &fixture.replier),
      notices: notices.len(),
    })
  }
}

fn replay(test: &str) {
  let config = TestRunner {
    test_name: test.to_string(),
    gen_config: TestConfig {
      spec: "specs/scatter_gather_reply.qnt".to_string(),
      main: None,
      test: test.to_string(),
      max_samples: Some(1),
      seed: "0x269671".to_string(),
    },
  };
  if let Err(error) = run_test(ReplyDriver::default(), config) {
    panic!("{test}: {error:#}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn clock_rebase_mbt() {
  replay("clockExpiresTest");
  replay("clockCancelsTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reply_death_watch_mbt() {
  replay("watchReplyTest");
  replay("watchTimeoutTest");
  replay("unwatchBeforeTimeoutTest");
  replay("unwatchBeforeReplyTest");
}
