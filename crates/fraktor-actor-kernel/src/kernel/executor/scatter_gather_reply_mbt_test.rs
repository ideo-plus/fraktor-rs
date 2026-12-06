//! Replays Quint traces through scatter-gather routers and temporary reply addresses.

use alloc::{format, string::ToString, vec, vec::Vec};
use core::time::Duration;

use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::{
  Actor, ActorContext, ActorKilledException, IllegalStateException, PoolKind, Props, RouterConfig, Status, Terminated,
};
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::executor::{ScatterGatherTimeoutKey, SharedTables};
use crate::kernel::message::Message;
use crate::kernel::routing::{
  AddRoutee, AskTimeoutException, Routee, Router, ScatterGatherFirstCompletedRoutingLogic, TimeoutException,
};
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::{assert_rejects_run_mutants, pick_i64, RunMutant};
use fraktor_actor_port::Clock;

struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock()
  }
}

enum ReplyCommand {
  Watch(ActorRef),
  Unwatch(ActorRef),
  Stop(ActorRef),
}

struct ReplyAt {
  clock: Arc<ManualClock>,
  now: Duration,
}

struct ProbeRoutee {
  asked: Arc<Mutex<Option<(ActorRef, ActorRef)>>>,
  notices: Arc<Mutex<Vec<Terminated>>>,
}

impl Actor for ProbeRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(reply) = message.downcast_ref::<ReplyAt>() {
      *reply.clock.0.lock() = reply.now;
      context.sender().tell("reply", context.self_ref());
    } else if let Some(notice) = message.downcast_ref::<Terminated>() {
      self.notices.lock().push(notice.clone());
    } else if let Some(command) = message.downcast_ref::<ReplyCommand>() {
      match command {
        | ReplyCommand::Watch(target) => drop(context.watch(target)),
        | ReplyCommand::Unwatch(target) => drop(context.unwatch(target)),
        | ReplyCommand::Stop(target) => context.stop(target),
      }
    } else {
      *self.asked.lock() = Some((context.self_ref(), context.sender()));
    }
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Replied,
  TimedOut,
  NoRoutees,
  Closed,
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
  system_terminated: bool,
}

enum InitialRoutees {
  Pool,
  Several,
  NoRoutee,
  /// A pool whose only routee and the asker live in another system, so the
  /// routee watches the reply address and the asker hears the ask across the
  /// gathering system's termination. The deadline rides on the routee's
  /// system, whose clock the trace moves (#705, #1452).
  Remote,
}

struct Fixture {
  system: ActorSystem,
  /// The tables of the system that keeps the ask's deadline: the routee's.
  shared: Arc<SharedTables>,
  routee_system: Option<ActorSystem>,
  clock: Arc<ManualClock>,
  ask: Option<(ActorRef, ActorRef)>,
  initial_key: Option<ScatterGatherTimeoutKey>,
  replies: Arc<Mutex<Vec<Message>>>,
  notices: Arc<Mutex<Vec<Terminated>>>,
}

fn shared_of(system: &ActorSystem) -> Result<Arc<SharedTables>> {
  system
    .dead_letters()
    .dead_letters_owner()
    .and_then(Weak::upgrade)
    .ok_or_else(|| IllegalStateException::new("scatter-gather system is missing".into()).into())
}

impl Fixture {
  fn start(initial_routees: InitialRoutees) -> Result<Self> {
    let mut system = ActorSystem::new("ScatterGatherMBT", Arc::new(ChannelBoundary::new()));
    let clock = Arc::new(ManualClock(Mutex::new(Duration::from_secs(10))));
    let dead_letters = system.dead_letters();
    let mut routee_system = matches!(initial_routees, InitialRoutees::Remote)
      .then(|| ActorSystem::new("ScatterGatherMBTRoutee", Arc::new(ChannelBoundary::new())));
    match routee_system.as_mut() {
      | Some(other) => other.set_clock(clock.clone()),
      | None => system.set_clock(clock.clone()),
    }
    let shared = shared_of(routee_system.as_ref().unwrap_or(&system))?;
    let replies: Arc<Mutex<Vec<Message>>> = Arc::default();
    let record_reply = {
      let replies = replies.clone();
      move |_: &ActorRef, message: Message| replies.lock().push(message)
    };
    // With a routee in another system, the asker is placed there too, so it
    // outlives the gathering system and can hear its termination.
    let sender = match routee_system.as_mut() {
      | Some(other) => other.function_ref("replies", record_reply),
      | None => system.function_ref("replies", record_reply),
    };
    let asked: Arc<Mutex<Option<(ActorRef, ActorRef)>>> = Arc::default();
    let notices = Arc::new(Mutex::new(Vec::new()));
    let props = {
      let asked = asked.clone();
      let notices = notices.clone();
      Props::new(move || ProbeRoutee { asked: asked.clone(), notices: notices.clone() })
    };
    let within = Duration::from_secs(5);
    match initial_routees {
      | InitialRoutees::Remote => {
        let other =
          routee_system.as_mut().ok_or_else(|| IllegalStateException::new("routee system is missing".into()))?;
        let routee = other.actor_of(props);
        let pool = system.actor_of(Props::empty().with_router(RouterConfig {
          pool: PoolKind::ScatterGatherFirstCompleted { within },
          nr_of_instances: 0,
          router_dispatcher: None,
        }));
        pool.tell(AddRoutee::new(Routee::ActorRef(routee)), sender.clone());
        system.run_until_idle();
        pool.tell("question", sender);
      },
      | InitialRoutees::Pool => {
        let pool = system.actor_of(props.with_router(RouterConfig {
          pool: PoolKind::ScatterGatherFirstCompleted { within },
          nr_of_instances: 1,
          router_dispatcher: None,
        }));
        pool.tell("question", sender);
      },
      | InitialRoutees::Several | InitialRoutees::NoRoutee => {
        let routee = if matches!(initial_routees, InitialRoutees::Several) {
          Routee::Several(vec![Routee::ActorRef(system.actor_of(props))])
        } else {
          Routee::NoRoutee
        };
        let router = Router::new(Arc::new(ScatterGatherFirstCompletedRoutingLogic::new(within)), vec![routee]);
        router.route(Message::new("question"), sender, &dead_letters);
      },
    }
    system.run_until_idle();
    if let Some(other) = routee_system.as_mut() {
      other.run_until_idle();
    }
    let ask = asked.lock().take();
    let initial_key = timer(&shared)?.map(|(_, key)| key);
    let asks_a_routee = matches!(initial_routees, InitialRoutees::Pool | InitialRoutees::Remote);
    if asks_a_routee && (ask.is_none() || initial_key.is_none()) {
      return Err(IllegalStateException::new("gather did not start a routee ask and timer".into()).into());
    }
    Ok(Self { system, shared, routee_system, clock, ask, initial_key, replies, notices })
  }

  fn ask(&self) -> Result<&(ActorRef, ActorRef)> {
    self.ask.as_ref().ok_or_else(|| IllegalStateException::new("no routee was asked".into()).into())
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Advance" => {
        *self.clock.0.lock() = Duration::from_secs(pick_i64(step, "reading")?.try_into()?);
      },
      | "ReplaceClock" => {
        let reading = Duration::from_secs(pick_i64(step, "reading")?.try_into()?);
        self.clock = Arc::new(ManualClock(Mutex::new(reading)));
        match self.routee_system.as_mut() {
          | Some(other) => other.set_clock(self.clock.clone()),
          | None => self.system.set_clock(self.clock.clone()),
        }
      },
      | "Reply" => {
        let (routee, replier) = self.ask()?;
        replier.tell("reply", routee.clone());
      },
      | "ReplyAt" => {
        let now = Duration::from_secs(pick_i64(step, "reading")?.try_into()?);
        let (routee, replier) = self.ask()?;
        routee.tell(ReplyAt { clock: self.clock.clone(), now }, replier.clone());
      },
      | action @ ("Watch" | "Unwatch" | "StopFromContext") => {
        let (routee, replier) = self.ask()?;
        let command = match action {
          | "Watch" => ReplyCommand::Watch(replier.clone()),
          | "Unwatch" => ReplyCommand::Unwatch(replier.clone()),
          | _ => ReplyCommand::Stop(replier.clone()),
        };
        // The routee may outlive the gathering system, so its own system
        // supplies the sender once the gathering one has terminated.
        let sender = match self.routee_system.as_ref() {
          | Some(other) => other.dead_letters(),
          | None => self.system.dead_letters(),
        };
        routee.tell(command, sender);
      },
      | "Terminate" => {
        drop(self.system.terminate());
      },
      | "StopFromSystem" => {
        let replier = self.ask()?.1.clone();
        self.system.stop(&replier);
      },
      | other => return Err(IllegalStateException::new(format!("unexpected scatter-gather action {other}")).into()),
    }
    if !self.system.is_terminated() {
      self.system.run_until_idle();
    }
    if let Some(other) = self.routee_system.as_mut() {
      other.run_until_idle();
    }
    Ok(())
  }
}

fn timer(shared: &SharedTables) -> Result<Option<(Duration, ScatterGatherTimeoutKey)>> {
  let (count, entry) = shared
    .inner
    .with(|state| (state.scatter_gather_timeouts.len(), state.scatter_gather_timeouts.keys().next().copied()));
  if count > 1 {
    return Err(IllegalStateException::new(format!("one ask has {count} pending timers")).into());
  }
  Ok(entry)
}

#[derive(Default)]
struct ReplyDriver(Option<Fixture>);

impl ReplyDriver {
  fn fixture(&self) -> Result<&Fixture> {
    self.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()).into())
  }
}

impl Driver for ReplyDriver {
  type State = ReplyState;

  fn config() -> Config {
    Config { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    let routees = match step.action_taken.as_str() {
      | "Start" => InitialRoutees::Pool,
      | "StartSeveral" => InitialRoutees::Several,
      | "StartNoRoutee" => InitialRoutees::NoRoutee,
      | "StartRemoteRoutee" => InitialRoutees::Remote,
      | _ => {
        return self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?.step(step)
      },
    };
    self.0 = Some(Fixture::start(routees)?);
    Ok(())
  }
}

impl State<ReplyDriver> for ReplyState {
  fn from_driver(driver: &ReplyDriver) -> Result<Self> {
    let fixture = driver.fixture()?;
    let (deadline, timer_key) = match timer(&fixture.shared)? {
      | Some((deadline, key)) if Some(key) == fixture.initial_key => (deadline.as_secs(), 1),
      | Some((_, key)) => {
        return Err(
          IllegalStateException::new(format!("cancel key changed from {:?} to {key:?}", fixture.initial_key)).into(),
        );
      },
      | None => (0, 0),
    };
    let replies = fixture.replies.lock();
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
      | [message]
        if message.downcast_ref::<Status>().and_then(Status::cause).is_some_and(|cause| {
          cause.downcast_ref::<TimeoutException>().is_some_and(|cause| cause.message() == "Timeout due to no routees")
        }) =>
      {
        Outcome::NoRoutees
      },
      | [message]
        if message.downcast_ref::<Status>().and_then(Status::cause).is_some_and(|cause| {
          cause.downcast_ref::<ActorKilledException>().is_some_and(|cause| cause.message() == "Stopped")
        }) =>
      {
        Outcome::Closed
      },
      | _ => return Err(IllegalStateException::new(format!("unexpected gather results: {replies:?}")).into()),
    };
    let notices = fixture.notices.lock();
    for notice in notices.iter() {
      if fixture.ask.as_ref().is_none_or(|(_, replier)| notice.target() != replier)
        || !notice.existence_confirmed()
        || notice.address_terminated()
      {
        return Err(IllegalStateException::new(format!("unexpected DeathWatch notification: {notice:?}")).into());
      }
    }
    Ok(Self {
      now: fixture.shared.now_opt().ok_or_else(|| IllegalStateException::new("clock is missing".into()))?.as_secs(),
      deadline,
      timer_key,
      outcome,
      replies: replies.len(),
      watching: fixture.ask.as_ref().is_some_and(|(routee, replier)| fixture.shared.is_watching(routee, replier)),
      notices: notices.len(),
      system_terminated: fixture.system.is_terminated(),
    })
  }
}

const SPEC: &str = "../../crates/fraktor-actor/specs/scatter_gather_reply.qnt";

type Mutant = RunMutant<'static, ReplyState>;

fn replay(test: &str) {
  if let Err(error) = replay_from(SPEC, test) {
    panic!("{test}: {error:#}");
  }
}

fn replay_from(spec: &str, test: &str) -> Result {
  let config = TestRunner {
    test_name: test.to_string(),
    gen_config: TestConfig {
      spec: spec.to_string(),
      main: None,
      test: test.to_string(),
      max_samples: Some(1),
      seed: "0x269671".to_string(),
    },
  };
  run_test(ReplyDriver::default(), config)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn clock_rebase_mbt() {
  replay("clockExpiresTest");
  replay("clockCancelsTest");
  replay("replyAtDeadlineTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn no_routee_mbt() {
  replay("onlyNoRouteeTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn several_routees_mbt() {
  replay("onlySeveralRouteesTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reply_death_watch_mbt() {
  replay("watchReplyTest");
  replay("watchTimeoutTest");
  replay("unwatchBeforeTimeoutTest");
  replay("unwatchBeforeReplyTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn terminating_the_gathering_system_leaves_the_deadline_mbt() {
  replay("terminateLeavesDeadlineTest");
  replay("terminateThenReplyTest");
  replay("terminateAfterReplyTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stopping_the_reply_address_fails_the_ask_mbt() {
  replay("stopFromSystemTest");
  replay("stopFromContextTest");
  replay("stopReplyWithoutWatcherTest");
  replay("stopReplyAfterTimeoutTest");
}

// Negative controls (#739): each mutant breaks one rule of the model, and the
// real reply address rejects the run it changes, at the first state that
// differs and on what the rule decides (#969). The mutant's runs keep their
// steps without their expectations.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scatter_gather_reply_rejects_each_mutant() {
  assert_rejects_run_mutants(
    SPEC,
    "0x269671",
    &[
      // Watching an address that has ended gives no notice.
      Mutant {
        name: "watch-after-end-silent",
        from: "else { ...s, notices: s.notices + 1 }",
        to: "else s",
        run: "watchReplyTest",
        at: "Watch",
        differs: |model, rust| model.notices != rust.notices,
      },
      // A stop leaves a pending ask as it is.
      Mutant {
        name: "stop-keeps-pending",
        from: "if (r.outcome == Pending) complete(r, Closed) else r",
        to: "r",
        run: "stopFromSystemTest",
        at: "StopFromSystem",
        differs: |model, rust| model.outcome != rust.outcome,
      },
      // A stop ends the address without failing the ask (#772).
      Mutant {
        name: "stop-skips-asker-failure",
        from: "if (r.outcome == Pending) complete(r, Closed) else r",
        to: "if (r.outcome == Pending) { ...complete(r, Closed), replies: r.replies } else r",
        run: "stopFromContextTest",
        at: "StopFromContext",
        differs: |model, rust| model.replies != rust.replies,
      },
      // #705, the address before #1452: terminating the gathering system
      // ends the reply address that a routee in another system keeps.
      Mutant {
        name: "terminate-closes-address",
        from: "transition({ ...s, systemTerminated: true }, Terminate)",
        to: "transition({ ...stop(s), systemTerminated: true }, Terminate)",
        run: "terminateLeavesDeadlineTest",
        at: "Terminate",
        differs: |model, rust| model.outcome != rust.outcome,
      },
      // A new clock keeps the old deadline.
      Mutant {
        name: "rebase-keeps-deadline",
        from: "val deadline = if (s.outcome == Pending) reading + (s.deadline - s.now) else 0",
        to: "val deadline = s.deadline",
        run: "clockExpiresTest",
        at: "ReplaceClock",
        differs: |model, rust| model.deadline != rust.deadline,
      },
      // Unwatch keeps the watch.
      Mutant {
        name: "unwatch-keeps-watching",
        from: "transition({ ...s, watching: false }, Unwatch)",
        to: "transition(s, Unwatch)",
        run: "unwatchBeforeReplyTest",
        at: "Unwatch",
        differs: |model, rust| model.watching != rust.watching,
      },
    ],
    ReplyDriver::default,
  );
}
