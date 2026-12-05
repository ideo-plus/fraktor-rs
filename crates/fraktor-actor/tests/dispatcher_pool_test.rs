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

//! A system whose dispatchers run their mailboxes on pools of threads (#256,
//! stage 5a of #234).

use std::num::NonZeroUsize;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{CondvarSignalFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::setup::ActorSystemSetup;

const WAIT: Duration = Duration::from_secs(10);

/// Reports the name of the thread each message runs on, as the original's
/// `ThreadNameEcho` (`DispatchersSpec.scala`) answers it.
struct ThreadNameEcho {
  names: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for ThreadNameEcho {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {
    let name = std::thread::current().name().unwrap_or("").to_string();
    self.names.lock().unwrap().send(name).unwrap();
  }
}

fn thread_name_echo(names: &mpsc::Sender<String>) -> Props {
  let names = Arc::new(Mutex::new(names.clone()));
  Props::new(move || ThreadNameEcho { names: Arc::clone(&names) })
}

fn pooled_system(name: &str, dispatchers: Dispatchers) -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn two_threads() -> Arc<ThreadPoolExecutorFactory> {
  Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()))
}

#[test]
fn a_message_runs_on_a_thread_of_the_default_dispatcher() {
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5));
  let mut system = pooled_system("PoolDefault", dispatchers);
  let (names, named) = mpsc::channel();
  let echo = system.actor_of(thread_name_echo(&names));
  echo.tell("what's the name?", system.dead_letters());
  let name = named.recv_timeout(WAIT).expect("the actor ran on the pool");
  assert!(name.starts_with("PoolDefault-pekko.actor.default-dispatcher-"), "ran on {name:?}");
}

#[test]
fn a_message_runs_on_a_thread_of_the_dispatcher_the_actor_names() {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5))
    .with_executor("myapp.thread-pool-dispatcher", two_threads(), Throughput::new(5));
  let mut system = pooled_system("PoolNamed", dispatchers);
  let (names, named) = mpsc::channel();
  let echo = system.actor_of(thread_name_echo(&names).with_dispatcher("myapp.thread-pool-dispatcher"));
  echo.tell("what's the name?", system.dead_letters());
  let name = named.recv_timeout(WAIT).expect("the actor ran on the pool");
  assert!(name.starts_with("PoolNamed-myapp.thread-pool-dispatcher-"), "ran on {name:?}");
}
