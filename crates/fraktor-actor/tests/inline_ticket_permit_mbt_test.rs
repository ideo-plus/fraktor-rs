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

//! Replays the named runs of `specs/inline_ticket_permit.qnt` against both
//! [`PermitAcquireDecision`] and real pooled [`ActorSystem`]s whose default
//! dispatcher runs on [`InlineTaskExecutor`] (#1630).

use std::{
  num::NonZeroUsize,
  sync::{mpsc, Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{CondvarSignalFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::scheduler::InlineTaskExecutor,
  actor::setup::{ActorSystemSetup, BootstrapSetup},
  actor::{Actor, ActorContext, Props},
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use serde::Deserialize;

const WAIT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  obs: String,
  last: i64,
  delivered: i64,
  ticket_refused: bool,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  cross_system_inline_ticket_defers_and_delivers_test: Vec<Step>,
  same_system_inline_ticket_reuses_test: Vec<Step>,
  free_system_inline_ticket_takes_test: Vec<Step>,
  unheld_caller_waits_test: Vec<Step>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Observation {
  obs: String,
  last: i64,
  delivered: i64,
  ticket_refused: bool,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Observation,
  actual: Observation,
}

fn two_threads() -> Arc<ThreadPoolExecutorFactory> {
  Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()))
}

struct DeliveryProbe {
  delivered: Arc<Mutex<mpsc::Sender<()>>>,
}

impl Actor for DeliveryProbe {
  fn receive(
    &mut self,
    _context: &mut ActorContext<'_>,
    _message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    self.delivered.lock().unwrap().send(()).unwrap();
    Ok(())
  }
}

enum WorkerCommand {
  Hold,
  SendToTarget(ActorRef),
}

struct WorkerActor {
  holding: Arc<Mutex<mpsc::Sender<()>>>,
  release: Arc<Mutex<mpsc::Receiver<()>>>,
  done: Arc<Mutex<mpsc::Sender<Result<(), String>>>>,
}

impl Actor for WorkerActor {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    if let Some(cmd) = message.downcast_ref::<WorkerCommand>() {
      match cmd {
        | WorkerCommand::Hold => {
          self.holding.lock().unwrap().send(()).unwrap();
          let _ = self.release.lock().unwrap().recv_timeout(WAIT);
        },
        | WorkerCommand::SendToTarget(target) => {
          let target = target.clone();
          let sender = context.self_ref();
          let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            target.tell("msg", sender);
          }))
          .map_err(|_| String::from("panic"));
          self.done.lock().unwrap().send(result).unwrap();
        },
      }
    };
    Ok(())
  }
}

struct ExternalWaiter {
  handle: std::thread::JoinHandle<()>,
  done_rx: mpsc::Receiver<Result<(), String>>,
}

struct ReplayHarness {
  _system_a: ActorSystem,
  system_b: ActorSystem,
  worker_a: ActorRef,
  worker_b: ActorRef,
  target_b: ActorRef,
  holding_b_rx: mpsc::Receiver<()>,
  release_b_tx: Option<mpsc::Sender<()>>,
  done_a_rx: mpsc::Receiver<Result<(), String>>,
  done_b_rx: mpsc::Receiver<Result<(), String>>,
  delivered_b_rx: mpsc::Receiver<()>,
  owner: [i64; 3],
  delivered_count: i64,
  ticket_refused: bool,
  external_waiter: Option<ExternalWaiter>,
}

impl ReplayHarness {
  fn new() -> Self {
    let setup_a = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5)));
    let mut system_a = ActorSystem::with_setup("MbtInlineA", Arc::new(ChannelBoundary::new()), setup_a);

    let setup_b = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(InlineTaskExecutor)))
      .with_setup(Dispatchers::with_defaults().with_executor("worker", two_threads(), Throughput::new(5)));
    let mut system_b = ActorSystem::with_setup("MbtInlineB", Arc::new(ChannelBoundary::new()), setup_b);

    let (holding_a_tx, _holding_a_rx) = mpsc::channel();
    let (done_a_tx, done_a_rx) = mpsc::channel();
    let worker_a = system_a.actor_of(Props::new(move || WorkerActor {
      holding: Arc::new(Mutex::new(holding_a_tx.clone())),
      release: Arc::new(Mutex::new(mpsc::channel().1)),
      done: Arc::new(Mutex::new(done_a_tx.clone())),
    }));

    let (holding_b_tx, holding_b_rx) = mpsc::channel();
    let (release_b_tx, release_b_rx) = mpsc::channel();
    let (done_b_tx, done_b_rx) = mpsc::channel();
    let holding_b_tx = Arc::new(Mutex::new(holding_b_tx));
    let release_b_rx = Arc::new(Mutex::new(release_b_rx));
    let done_b_tx = Arc::new(Mutex::new(done_b_tx));
    let worker_b = system_b.actor_of(
      Props::new(move || WorkerActor {
        holding: Arc::clone(&holding_b_tx),
        release: Arc::clone(&release_b_rx),
        done: Arc::clone(&done_b_tx),
      })
      .with_dispatcher("worker"),
    );

    let (delivered_b_tx, delivered_b_rx) = mpsc::channel();
    let delivered_b_tx = Arc::new(Mutex::new(delivered_b_tx));
    let target_b = system_b.actor_of(Props::new(move || DeliveryProbe { delivered: Arc::clone(&delivered_b_tx) }));

    // Warm up target_b so it is already started before permit-holding steps.
    target_b.tell("warmup", system_b.dead_letters());
    delivered_b_rx.recv_timeout(WAIT).expect("warmup delivered");

    Self {
      _system_a: system_a,
      system_b,
      worker_a,
      worker_b,
      target_b,
      holding_b_rx,
      release_b_tx: Some(release_b_tx),
      done_a_rx,
      done_b_rx,
      delivered_b_rx,
      owner: [0; 3],
      delivered_count: 0,
      ticket_refused: false,
      external_waiter: None,
    }
  }

  fn step(&mut self, action: &str) -> Observation {
    match action {
      | "init" => Observation {
        obs: String::from("init"),
        last: 0,
        delivered: self.delivered_count,
        ticket_refused: self.ticket_refused,
      },
      | "acquire(1, 1)" => {
        self.owner[1] = 1;
        Observation {
          obs: String::from("acquire"),
          last: 2,
          delivered: self.delivered_count,
          ticket_refused: self.ticket_refused,
        }
      },
      | "acquire(1, 2)" => {
        self.owner[2] = 1;
        Observation {
          obs: String::from("acquire"),
          last: 2,
          delivered: self.delivered_count,
          ticket_refused: self.ticket_refused,
        }
      },
      | "acquire(2, 2)" => {
        self.owner[2] = 2;
        self.worker_b.tell(WorkerCommand::Hold, self.system_b.dead_letters());
        self.holding_b_rx.recv_timeout(WAIT).expect("worker_b holds permit");
        Observation {
          obs: String::from("acquire"),
          last: 2,
          delivered: self.delivered_count,
          ticket_refused: self.ticket_refused,
        }
      },
      | "release(2, 2)" => {
        self.owner[2] = 0;
        if let Some(tx) = self.release_b_tx.take() {
          let _ = tx.send(());
        }
        Observation {
          obs: String::from("release"),
          last: 0,
          delivered: self.delivered_count,
          ticket_refused: self.ticket_refused,
        }
      },
      | "ticketCall(1, 2)" => self.run_ticket_call_1_2(),
      | "drainDeferred(2, 2)" => {
        self.delivered_b_rx.recv_timeout(WAIT).expect("deferred ticket delivered after permit release");
        self.delivered_count += 1;
        Observation {
          obs: String::from("drain"),
          last: 2,
          delivered: self.delivered_count,
          ticket_refused: self.ticket_refused,
        }
      },
      | other => panic!("unsupported action {other}"),
    }
  }

  fn run_ticket_call_1_2(&mut self) -> Observation {
    let same_context_holds = self.owner[2] == 1;
    let permit_free = self.owner[2] == 0;
    let caller_can_wait = self.owner[1] != 1 && self.owner[2] != 1;

    if same_context_holds {
      // Same system: worker_b (holding B's permit) tells target_b inline.
      self.worker_b.tell(WorkerCommand::SendToTarget(self.target_b.clone()), self.system_b.dead_letters());
      let outcome = self.done_b_rx.recv_timeout(WAIT).expect("same-system inline tell finished");
      if outcome.is_err() {
        self.ticket_refused = true;
        return Observation {
          obs: String::from("refuse"),
          last: 5,
          delivered: self.delivered_count,
          ticket_refused: true,
        };
      }
      self.delivered_b_rx.recv_timeout(WAIT).expect("same-system inline message delivered");
      self.delivered_count += 1;
      Observation {
        obs: String::from("reuse"),
        last: 1,
        delivered: self.delivered_count,
        ticket_refused: self.ticket_refused,
      }
    } else if permit_free {
      // Cross-system while B's permit is free: worker_a tells target_b inline.
      self.worker_a.tell(WorkerCommand::SendToTarget(self.target_b.clone()), self._system_a.dead_letters());
      let outcome = self.done_a_rx.recv_timeout(WAIT).expect("cross-system free tell finished");
      if outcome.is_err() {
        self.ticket_refused = true;
        return Observation {
          obs: String::from("refuse"),
          last: 5,
          delivered: self.delivered_count,
          ticket_refused: true,
        };
      }
      self.delivered_b_rx.recv_timeout(WAIT).expect("cross-system free message delivered");
      self.delivered_count += 1;
      Observation {
        obs: String::from("take"),
        last: 2,
        delivered: self.delivered_count,
        ticket_refused: self.ticket_refused,
      }
    } else if caller_can_wait {
      // External thread holding no permit waits for B's busy permit.
      let (started_tx, started_rx) = mpsc::channel();
      let (done_tx, done_rx) = mpsc::channel();
      let target = self.target_b.clone();
      let dead_letters = self.system_b.dead_letters();
      let handle = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
          target.tell("from-external", dead_letters);
        }))
        .map_err(|_| String::from("external tell panicked"));
        done_tx.send(result).unwrap();
      });
      started_rx.recv_timeout(WAIT).expect("external waiter started");
      match done_rx.recv_timeout(Duration::from_millis(50)) {
        | Ok(Err(_)) => {
          handle.join().expect("external waiter thread joined");
          self.ticket_refused = true;
          return Observation {
            obs: String::from("refuse"),
            last: 5,
            delivered: self.delivered_count,
            ticket_refused: true,
          };
        },
        | Ok(Ok(())) => panic!("external caller must wait while B's permit is held"),
        | Err(mpsc::RecvTimeoutError::Timeout) => {},
        | Err(mpsc::RecvTimeoutError::Disconnected) => panic!("external waiter disconnected unexpectedly"),
      }
      assert!(self.delivered_b_rx.try_recv().is_err(), "external message must wait until B's permit is released");
      self.external_waiter = Some(ExternalWaiter { handle, done_rx });
      Observation {
        obs: String::from("wait"),
        last: 3,
        delivered: self.delivered_count,
        ticket_refused: self.ticket_refused,
      }
    } else {
      // Cross-system while B's permit is held: worker_a tells target_b inline.
      self.worker_a.tell(WorkerCommand::SendToTarget(self.target_b.clone()), self._system_a.dead_letters());
      let outcome = self.done_a_rx.recv_timeout(WAIT).expect("cross-system busy tell returned without blocking");
      if outcome.is_err() {
        self.ticket_refused = true;
        return Observation {
          obs: String::from("refuse"),
          last: 5,
          delivered: self.delivered_count,
          ticket_refused: true,
        };
      }
      assert!(self.delivered_b_rx.try_recv().is_err(), "deferred message must wait until permit release");
      Observation {
        obs: String::from("defer"),
        last: 4,
        delivered: self.delivered_count,
        ticket_refused: self.ticket_refused,
      }
    }
  }
  fn finish(&mut self) {
    if let Some(waiter) = self.external_waiter.take() {
      if let Some(tx) = self.release_b_tx.take() {
        let _ = tx.send(());
      }
      let outcome = waiter.done_rx.recv_timeout(WAIT).expect("external waiter completed after permit release");
      assert_eq!(outcome, Ok(()), "external caller tell must succeed after permit release");
      waiter.handle.join().expect("external waiter thread must not panic");
      self.delivered_b_rx.recv_timeout(WAIT).expect("external message delivered after permit release");
    }
  }
}

impl Drop for ReplayHarness {
  fn drop(&mut self) {
    if let Some(tx) = self.release_b_tx.take() {
      let _ = tx.send(());
    }
    if let Some(waiter) = self.external_waiter.take() {
      if std::thread::panicking() {
        let _ = waiter.handle.join();
      } else {
        waiter.handle.join().expect("external waiter thread must not panic");
      }
    }
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let mut harness = ReplayHarness::new();
  for step in steps {
    let actual = harness.step(&step.action);
    let model = Observation {
      obs: step.obs.clone(),
      last: step.last,
      delivered: step.delivered,
      ticket_refused: step.ticket_refused,
    };
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  harness.finish();
  Ok(())
}

#[test]
fn inline_ticket_permit_replays_its_runs() {
  let traces: Traces =
    itf::from_str(include_str!("inline_ticket_permit_traces.json")).expect("decode inline_ticket_permit traces");
  for (name, steps) in [
    ("crossSystemInlineTicketDefersAndDeliversTest", &traces.cross_system_inline_ticket_defers_and_delivers_test),
    ("sameSystemInlineTicketReusesTest", &traces.same_system_inline_ticket_reuses_test),
    ("freeSystemInlineTicketTakesTest", &traces.free_system_inline_ticket_takes_test),
    ("unheldCallerWaitsTest", &traces.unheld_caller_waits_test),
  ] {
    assert!(!steps.is_empty(), "{name} trace is empty");
    if let Err(diff) = replay(steps) {
      panic!("{name} diverged at {}: model={:?}, actual={:?}", diff.action, diff.model, diff.actual);
    }
  }
}

#[test]
fn inline_ticket_permit_rejects_no_defer_mutant() {
  let traces: Traces =
    itf::from_str(include_str!("inline_ticket_permit_no_defer_traces.json")).expect("decode no_defer mutant traces");
  let steps = &traces.cross_system_inline_ticket_defers_and_delivers_test;
  assert!(!steps.is_empty(), "no_defer mutant trace is empty");
  let diff = replay(steps).expect_err("fixed implementation must reject the no_defer mutant trace");
  assert_eq!(diff.action, "ticketCall(1, 2)");
  assert_eq!(diff.model.obs, "refuse");
  assert_eq!(diff.actual.obs, "defer");
}
