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

//! Replays the named runs of `specs/pool_routee_supervision.qnt` on a round
//! robin pool whose parent restarts every failure that reaches it.

use core::time::Duration;
use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::supervision::{Directive, FailureCause, RestartLimit, RestartWindow, SupervisorStrategy},
  actor::{Actor, ActorContext, PoolKind, Props, RouterConfig, Terminated},
  message::Message,
  routing::{AdjustPoolSize, GetRoutees, Routee, Routees},
};
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Pool {
  routees: usize,
  escalated: usize,
  restarted: usize,
  router_stopped: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  pool: Pool,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  pool_escalates_test: Vec<Step>,
  custom_restart_test: Vec<Step>,
  custom_stop_removes_and_stops_router_test: Vec<Step>,
  restart_in_pool_test: Vec<Step>,
  grown_restarts_alone_test: Vec<Step>,
  custom_restart_escalates_test: Vec<Step>,
  custom_stop_keeps_routee_test: Vec<Step>,
  custom_stop_keeps_router_alive_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Pool,
  actual: Pool,
}

struct Supervisor {
  strategy: SupervisorStrategy,
  router: Option<ActorRef>,
  router_stopped: Arc<AtomicBool>,
}

impl Actor for Supervisor {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    if let Some(props) = message.downcast_ref::<Props>() {
      let router = context.actor_of(props.clone(), "router").expect("the router starts");
      context.watch(&router);
      self.router = Some(router.clone());
      context.tell(&context.sender(), router);
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if self.router.as_ref() == Some(terminated.target()) {
        self.router_stopped.store(true, Ordering::SeqCst);
      }
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

struct Routed {
  restarted: Arc<AtomicUsize>,
}

impl Actor for Routed {
  fn receive(
    &mut self,
    _context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    if let Some(&text) = message.downcast_ref::<&'static str>() {
      panic!("{text}");
    };
    Ok(())
  }

  fn post_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    self.restarted.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn ask(system: &mut ActorSystem, target: &ActorRef, message: impl core::any::Any + Send + Sync) -> Message {
  let reply = target.ask(message);
  system.run_until_idle();
  reply.try_await_result(Duration::from_secs(1)).expect("the actor answers")
}

fn routees(system: &mut ActorSystem, router: &ActorRef) -> Vec<ActorRef> {
  let reply = ask(system, router, GetRoutees);
  let routees = reply.downcast_ref::<Routees>().expect("the reply is Routees").routees();
  routees
    .iter()
    .map(|routee| match routee {
      | Routee::ActorRef(actor_ref) => actor_ref.clone(),
      | other => panic!("a pool routes to its children: {other:?}"),
    })
    .collect()
}

fn pool_strategy_for(init_action: &str) -> Option<SupervisorStrategy> {
  match init_action {
    | "initCustomRestart" | "initCustomRestartEscalates" => Some(
      SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
        .with_decider(|_, _| Directive::Restart),
    ),
    | "initCustomStop" | "initCustomStopKeepsRoutee" | "initCustomStopKeepsRouterAlive" => Some(
      SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
        .with_decider(|_, _| Directive::Stop),
    ),
    | _ => None,
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let mut system = ActorSystem::new("PoolRouteeSupervision", Arc::new(ChannelBoundary::new()));
  let escalated = Arc::new(AtomicUsize::new(0));
  let restarted = Arc::new(AtomicUsize::new(0));
  let router_stopped = Arc::new(AtomicBool::new(false));
  let restarter = SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
    .with_decider({
      let escalated = Arc::clone(&escalated);
      move |_, _| {
        escalated.fetch_add(1, Ordering::SeqCst);
        Directive::Restart
      }
    });
  let supervisor = system.actor_of(Props::new({
    let router_stopped = Arc::clone(&router_stopped);
    move || Supervisor { strategy: restarter.clone(), router: None, router_stopped: Arc::clone(&router_stopped) }
  }));
  system.run_until_idle();
  let mut router_config = RouterConfig::new(PoolKind::RoundRobin, 3);
  if let Some(strategy) = steps.first().and_then(|step| pool_strategy_for(&step.action)) {
    router_config = router_config.with_supervisor_strategy(strategy);
  }
  let routee_props = Props::new({
    let restarted = Arc::clone(&restarted);
    move || Routed { restarted: Arc::clone(&restarted) }
  })
  .with_router(router_config);
  let reply = ask(&mut system, &supervisor, routee_props);
  let router = reply.downcast_ref::<ActorRef>().expect("the supervisor answers with the router").clone();

  for step in steps {
    match step.action.as_str() {
      | "init"
      | "initDefaultEscalate"
      | "initCustomRestart"
      | "initCustomStop"
      | "initRestartInPool"
      | "initGrownRestartsAlone"
      | "initCustomRestartEscalates"
      | "initCustomStopKeepsRoutee"
      | "initCustomStopKeepsRouterAlive"
      | "idle" => {},
      | "grow" => router.tell(AdjustPoolSize::new(1), router.clone()),
      | "failFirst" => routees(&mut system, &router)[0].tell("die", router.clone()),
      | "failLast" => routees(&mut system, &router).last().expect("the pool has routees").tell("die", router.clone()),
      | action => panic!("unrecognized pool action {action}"),
    }
    system.run_until_idle();
    let stopped = router_stopped.load(Ordering::SeqCst);
    let actual = Pool {
      routees: if stopped { 0 } else { routees(&mut system, &router).len() },
      escalated: escalated.load(Ordering::SeqCst),
      restarted: restarted.swap(0, Ordering::SeqCst),
      router_stopped: stopped,
    };
    let model = Pool {
      routees: step.pool.routees,
      escalated: step.pool.escalated,
      restarted: step.pool.restarted,
      router_stopped: step.pool.router_stopped,
    };
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  Ok(())
}

#[test]
fn pool_routee_failures_escalate_to_the_router_parent() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_traces.json")).unwrap();
  assert!(!traces.pool_escalates_test.is_empty());
  replay(&traces.pool_escalates_test).unwrap();
}

#[test]
fn pool_custom_restart_restarts_failed_routee_alone() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_traces.json")).unwrap();
  assert!(!traces.custom_restart_test.is_empty());
  replay(&traces.custom_restart_test).unwrap();
}

#[test]
fn pool_custom_stop_removes_routees_and_stops_router_when_empty() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_traces.json")).unwrap();
  assert!(!traces.custom_stop_removes_and_stops_router_test.is_empty());
  replay(&traces.custom_stop_removes_and_stops_router_test).unwrap();
}

#[test]
fn pool_routee_supervision_rejects_a_routee_restarted_in_the_pool() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_restart_in_pool_traces.json")).unwrap();
  let difference = replay(&traces.restart_in_pool_test).unwrap_err();
  assert_eq!(difference.action, "failFirst");
  assert_eq!((difference.model.escalated, difference.model.restarted), (0, 1));
  assert_eq!((difference.actual.escalated, difference.actual.restarted), (1, 3));
}

#[test]
fn pool_routee_supervision_rejects_a_grown_routee_restarted_alone() {
  let traces: Traces = itf::from_str(include_str!("pool_routee_supervision_grown_restarts_alone_traces.json")).unwrap();
  let difference = replay(&traces.grown_restarts_alone_test).unwrap_err();
  assert_eq!(difference.action, "failLast");
  assert_eq!((difference.model.escalated, difference.model.restarted), (1, 1));
  assert_eq!((difference.actual.escalated, difference.actual.restarted), (2, 4));
}

#[test]
fn pool_routee_supervision_rejects_custom_restart_that_escalates() {
  let traces: Traces =
    itf::from_str(include_str!("pool_routee_supervision_custom_restart_escalates_traces.json")).unwrap();
  let difference = replay(&traces.custom_restart_escalates_test).unwrap_err();
  assert_eq!(difference.action, "failFirst");
  assert_eq!((difference.model.escalated, difference.model.restarted), (1, 3));
  assert_eq!((difference.actual.escalated, difference.actual.restarted), (0, 1));
}

#[test]
fn pool_routee_supervision_rejects_custom_stop_that_keeps_routee() {
  let traces: Traces =
    itf::from_str(include_str!("pool_routee_supervision_custom_stop_keeps_routee_traces.json")).unwrap();
  let difference = replay(&traces.custom_stop_keeps_routee_test).unwrap_err();
  assert_eq!(difference.action, "failFirst");
  assert_eq!(difference.model.routees, 3);
  assert_eq!(difference.actual.routees, 2);
}

#[test]
fn pool_routee_supervision_rejects_custom_stop_that_keeps_router_alive() {
  let traces: Traces =
    itf::from_str(include_str!("pool_routee_supervision_custom_stop_keeps_router_alive_traces.json")).unwrap();
  let difference = replay(&traces.custom_stop_keeps_router_alive_test).unwrap_err();
  assert_eq!(difference.action, "failLast");
  assert_eq!((difference.model.routees, difference.model.router_stopped), (0, false));
  assert_eq!((difference.actual.routees, difference.actual.router_stopped), (0, true));
}
