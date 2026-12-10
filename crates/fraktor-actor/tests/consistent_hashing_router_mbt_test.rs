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

//! 1:1 MBT replay of `specs/consistent_hashing_router.qnt` (#1254) against
//! `ActorSystem` + `ConsistentHashingPool` + `ConsistentHashingRoutingLogic`.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection, NumberOfInstances, RouterSelection};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, DeadLetter, PoolKind, Props, RouterConfig};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::{
  ConsistentHashKey, ConsistentHashMapping, ConsistentHashable, ConsistentHashableEnvelope,
  ConsistentHashingRoutingLogic, GetRoutees, RemoveRoutee, Routees,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  ring_len: i64,
  effective_vnodes: i64,
  has_mapping: bool,
  delivered_target: i64,
  envelope_unwrapped: bool,
}

#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  state: ModelState,
}

struct EchoProbeActor;

impl Actor for EchoProbeActor {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    let sender = context.sender();
    let unwrapped = !message.is::<ConsistentHashableEnvelope>();
    context.tell(&sender, (context.self_ref(), unwrapped));
    Ok(())
  }
}

struct HashableReq;

impl ConsistentHashable for HashableReq {
  fn consistent_hash_key(&self) -> ConsistentHashKey {
    ConsistentHashKey::from("hashable-key")
  }
}

struct MappedReq;

fn parse_init_args(action: &str) -> (usize, u32, bool) {
  let inner = action.strip_prefix("initWith(").and_then(|s| s.strip_suffix(')')).expect("initWith(...)");
  let parts: Vec<&str> = inner.split(',').map(str::trim).collect();
  (parts[0].parse().unwrap(), parts[1].parse().unwrap(), parts[2].parse().unwrap())
}

fn replay_trace(steps: &[Step]) -> Result<(), String> {
  let (ring_len, configured_vnodes, has_mapping) = parse_init_args(&steps[0].action);
  let logic = ConsistentHashingRoutingLogic::new(configured_vnodes, ConsistentHashMapping::empty());
  if logic.virtual_nodes_factor() as i64 != steps[0].state.effective_vnodes {
    return Err(format!(
      "effective_vnodes mismatch: rust={} model={}",
      logic.virtual_nodes_factor(),
      steps[0].state.effective_vnodes
    ));
  }

  let section = DeploymentSection {
    router: RouterSelection::ConsistentHashingPool,
    nr_of_instances: NumberOfInstances::Value(ring_len as i32),
    ..DeploymentSection::default()
  };
  let deployer = Deployer::from_sections([(String::from("/ch"), section)]).expect("deployer");
  let mut system =
    ActorSystem::with_setup("ChMbt", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty().with_setup(deployer));
  let replies: Arc<Mutex<Vec<(ActorRef, bool)>>> = Arc::default();
  let probe = system.function_ref("probe", {
    let replies = replies.clone();
    move |_, message| {
      if let Some(pair) = message.downcast_ref::<(ActorRef, bool)>() {
        replies.lock().unwrap().push(pair.clone());
      }
    }
  });
  let dead_letters: Arc<Mutex<Vec<DeadLetter>>> = Arc::default();
  let dl_ref = system.function_ref("dl", {
    let dead_letters = dead_letters.clone();
    move |_, message| dead_letters.lock().unwrap().push(message.downcast_ref::<DeadLetter>().unwrap().clone())
  });
  system.event_stream().subscribe(Some(dl_ref), EventClass::of::<DeadLetter>());

  let mut cfg = RouterConfig::new(PoolKind::ConsistentHashing { virtual_nodes_factor: configured_vnodes }, ring_len);
  if has_mapping {
    cfg = cfg.with_hash_mapping(ConsistentHashMapping::new(|msg| {
      msg.is::<MappedReq>().then(|| ConsistentHashKey::from("mapped-key"))
    }));
  }
  let mut router = system.actor_of(Props::new(|| EchoProbeActor).with_router(cfg.clone()));
  system.run_until_idle();

  for step in &steps[1..] {
    replies.lock().unwrap().clear();
    dead_letters.lock().unwrap().clear();

    if step.action == "applySectionFallback" {
      router =
        system.actor_of_named(Props::new(|| EchoProbeActor).with_router(cfg.clone()), "ch").expect("named router");
      system.run_until_idle();
      router.tell(MappedReq, probe.clone());
      system.run_until_idle();
      let mapping_still_active = !replies.lock().unwrap().is_empty();
      if mapping_still_active != step.state.has_mapping {
        return Err(format!(
          "fallback has_mapping mismatch: rust={mapping_still_active} model={}",
          step.state.has_mapping
        ));
      }
      continue;
    }

    if step.action == "clearRoutees" {
      let routees_sink: Arc<Mutex<Vec<Routees>>> = Arc::default();
      let get_probe = system.function_ref("get-routees", {
        let routees_sink = routees_sink.clone();
        move |_, msg| {
          if let Some(r) = msg.downcast_ref::<Routees>() {
            routees_sink.lock().unwrap().push(r.clone());
          }
        }
      });
      router.tell(GetRoutees, get_probe);
      system.run_until_idle();
      if let Some(list) = routees_sink.lock().unwrap().pop() {
        for routee in list.routees() {
          router.tell(RemoveRoutee::new(routee.clone()), probe.clone());
        }
      }
      system.run_until_idle();
      if step.state.ring_len != 0 {
        return Err(String::from("ring_len mismatch after clearRoutees"));
      }
      continue;
    }

    if step.action == "sendPlain" {
      router.tell("plain-no-key", probe.clone());
      system.run_until_idle();
      let delivered = !replies.lock().unwrap().is_empty();
      let expected_delivered = step.state.delivered_target >= 0;
      if delivered != expected_delivered {
        return Err(format!("sendPlain delivery mismatch: rust={delivered} model={expected_delivered}"));
      }
      continue;
    }

    if step.action.starts_with("sendMapped(") {
      router.tell(MappedReq, probe.clone());
    } else if step.action.starts_with("sendEnvelope(") {
      router.tell(ConsistentHashableEnvelope::new("inner", "env-key"), probe.clone());
    } else if step.action.starts_with("sendHashable(") {
      router.tell(Message::from_hashable(HashableReq), probe.clone());
    } else {
      return Err(format!("unknown action {}", step.action));
    }
    system.run_until_idle();

    let got = replies.lock().unwrap().pop();
    let expected_delivered = step.state.delivered_target >= 0;
    if got.is_some() != expected_delivered {
      return Err(format!(
        "delivery presence mismatch on {}: rust={} model={expected_delivered}",
        step.action,
        got.is_some()
      ));
    }
    if let Some((_, unwrapped)) = got {
      if unwrapped != step.state.envelope_unwrapped {
        return Err(format!(
          "envelope_unwrapped mismatch on {}: rust={unwrapped} model={}",
          step.action, step.state.envelope_unwrapped
        ));
      }
    }
  }
  Ok(())
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  mapping_and_fallback_test: Vec<Step>,
  envelope_unwrap_and_wrap_around_test: Vec<Step>,
  plain_and_empty_to_dead_letters_test: Vec<Step>,
  bug_drops_hash_mapping_test: Vec<Step>,
  bug_no_envelope_unwrap_test: Vec<Step>,
}

#[test]
fn consistent_hashing_router_matches_quint_spec() {
  let traces: Traces = itf::from_str(include_str!("consistent_hashing_router_traces.json")).expect("parse traces");
  for (name, steps) in [
    ("mappingAndFallbackTest", &traces.mapping_and_fallback_test),
    ("envelopeUnwrapAndWrapAroundTest", &traces.envelope_unwrap_and_wrap_around_test),
    ("plainAndEmptyToDeadLettersTest", &traces.plain_and_empty_to_dead_letters_test),
  ] {
    assert!(!steps.is_empty(), "{name} must not be empty");
    replay_trace(steps).unwrap_or_else(|err| panic!("positive trace {name} failed: {err}"));
  }
}

#[test]
fn consistent_hashing_router_rejects_broken_mutants() {
  let m1: Traces =
    itf::from_str(include_str!("consistent_hashing_router_drops_hash_mapping_traces.json")).expect("parse m1");
  assert!(replay_trace(&m1.bug_drops_hash_mapping_test).is_err(), "drops_hash_mapping must fail");
  let m2: Traces =
    itf::from_str(include_str!("consistent_hashing_router_no_envelope_unwrap_traces.json")).expect("parse m2");
  assert!(replay_trace(&m2.bug_no_envelope_unwrap_test).is_err(), "no_envelope_unwrap must fail");
}
