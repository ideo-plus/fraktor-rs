// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex, OnceLock, TryLockError};
use std::thread::{spawn, JoinHandle};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};
use fraktor_testkit::test_kit_extension::TestKitSettings;
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Entry {
  #[default]
  Empty,
  Creating,
  Ready(usize),
  Failed(usize),
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Reply {
  #[default]
  #[serde(rename = "NoReply")]
  None,
  Instance(usize),
  InitError(usize),
  Unregistered,
  Present,
  Absent,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Request {
  #[default]
  None,
  Register,
  Lookup,
  Has,
}

impl Request {
  fn call(self, system: &mut ActorSystem, id: &Factory) -> Access {
    match self {
      | Self::Register => Access::Lookup(system.register_extension(id)),
      | Self::Lookup => Access::Lookup(system.extension(id)),
      | Self::Has if system.has_extension(id) => Access::Present,
      // Pekko's hasExtension throws the cached failure. Rust splits this
      // observation across the Boolean membership test and fallible lookup.
      | Self::Has => match system.extension(id) {
        | Err(error) if error.cause_name() == "ExtensionNotRegistered" => Access::Absent,
        | Err(error) => Access::Lookup(Err(error)),
        | Ok(_) => panic!("has_extension hid an installed instance"),
      },
      | Self::None => panic!("missing extension request"),
    }
  }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
pub(crate) struct Registry {
  pub(crate) entry: Entry,
  pub(crate) factories: usize,
  pub(crate) owner: Reply,
  pub(crate) queued: Request,
  pub(crate) contender: Reply,
  pub(crate) observed: Reply,
}

#[derive(Debug)]
struct Instance(usize);

impl Extension for Instance {}

struct FactoryGate {
  entered: Sender<()>,
  complete: Receiver<bool>,
  timeout: Duration,
}

struct Factory {
  calls: AtomicUsize,
  gate: Mutex<Option<FactoryGate>>,
  succeeds: OnceLock<bool>,
}

impl ExtensionId for Factory {
  type Ext = Instance;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<Instance, ExtensionError> {
    let attempt = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
    let gate = self.gate.lock().expect("factory gate").take();
    let succeeds = self.succeeds.get_or_init(|| {
      let gate = gate.expect("first creation has a gate");
      gate.entered.send(()).expect("factory entered");
      gate.complete.recv_timeout(gate.timeout).expect("factory completion")
    });
    if *succeeds {
      Ok(Instance(attempt))
    } else {
      Err(ExtensionError::new("FactoryFailed", attempt.to_string()))
    }
  }
}

enum Access {
  Lookup(Result<Arc<Instance>, ExtensionError>),
  Present,
  Absent,
}

struct Caller {
  reply: Receiver<Access>,
  thread: JoinHandle<()>,
}

impl Caller {
  fn spawn(call: impl FnOnce() -> Access + Send + 'static) -> Self {
    let (send, reply) = channel();
    let thread = spawn(move || send.send(call()).expect("send extension reply"));
    Self { reply, thread }
  }

  fn finish(self, timeout: Duration) -> Access {
    let access = self.reply.recv_timeout(timeout).expect("receive extension reply");
    self.thread.join().expect("extension caller exited");
    access
  }

  fn assert_pending(&self) {
    assert!(matches!(self.reply.try_recv(), Err(TryRecvError::Empty)), "caller completed while factory was blocked");
  }
}

pub(crate) struct LiveReplay {
  system: Arc<Mutex<ActorSystem>>,
  factory: Arc<Factory>,
  entered: Receiver<()>,
  complete: Sender<bool>,
  timeout: Duration,
  owner: Option<Caller>,
  pending: Option<(Request, Caller)>,
  first: Option<Arc<Instance>>,
  registry: Registry,
}

impl LiveReplay {
  pub(crate) fn new() -> Self {
    let system = ActorSystem::new("extension-mbt", Arc::new(ChannelBoundary::new()));
    let timeout = TestKitSettings::from_system(&system).dilated(Duration::from_secs(3));
    let (notify, entered) = channel();
    let (complete, release) = channel();
    let gate = FactoryGate { entered: notify, complete: release, timeout };
    let factory = Factory { calls: AtomicUsize::new(0), gate: Mutex::new(Some(gate)), succeeds: OnceLock::new() };
    Self {
      system: Arc::new(Mutex::new(system)),
      factory: Arc::new(factory),
      entered,
      complete,
      timeout,
      owner: None,
      pending: None,
      first: None,
      registry: Registry::default(),
    }
  }

  pub(crate) fn begin(&mut self) {
    assert!(self.owner.is_none(), "factory already started");
    let (system, factory) = (self.system.clone(), self.factory.clone());
    self.owner =
      Some(Caller::spawn(move || Request::Register.call(&mut system.lock().expect("extension system"), &factory)));
    self.entered.recv_timeout(self.timeout).expect("successful entry to extension factory");
    self.registry.observed = Reply::None;
  }

  pub(crate) fn queue(&mut self, request: Request) {
    assert!(self.pending.is_none(), "contender already queued");
    let (system, factory) = (self.system.clone(), self.factory.clone());
    let (send, attempted) = channel();
    let caller = Caller::spawn(move || {
      // The public register API needs &mut. The two caller threads contend
      // for the test's ownership lock while the first factory is running.
      assert!(matches!(system.try_lock(), Err(TryLockError::WouldBlock)), "owner should hold system access");
      send.send(()).expect("contender attempted access");
      request.call(&mut system.lock().expect("extension system"), &factory)
    });
    attempted.recv_timeout(self.timeout).expect("contender reached the system");
    self.pending = Some((request, caller));
  }

  pub(crate) fn complete(&mut self, succeeds: bool) {
    let owner = self.owner.take().expect("initializing caller");
    self.complete.send(succeeds).expect("release the initializing caller");
    self.registry.owner = self.reply(owner.finish(self.timeout));
  }

  pub(crate) fn resolve(&mut self) {
    let (_, caller) = self.pending.take().expect("queued contender");
    self.registry.contender = self.reply(caller.finish(self.timeout));
  }

  pub(crate) fn call(&mut self, request: Request) {
    assert!(self.owner.is_none() && self.pending.is_none(), "finish outstanding calls before a direct call");
    let access = request.call(&mut self.system.lock().expect("extension system"), &self.factory);
    self.registry.observed = self.reply(access);
  }

  pub(crate) fn observe(&mut self) -> Registry {
    self.registry.entry = if let Some(owner) = &self.owner {
      owner.assert_pending();
      if let Some((_, contender)) = &self.pending {
        contender.assert_pending();
      }
      Entry::Creating
    } else {
      self.read_entry()
    };
    self.registry.factories = self.factory.calls.load(Ordering::SeqCst);
    self.registry.queued = self.pending.as_ref().map_or(Request::None, |(request, _)| *request);
    self.registry.clone()
  }

  fn read_entry(&mut self) -> Entry {
    let (result, present) = {
      let system = self.system.lock().expect("extension system");
      (system.extension(&*self.factory), system.has_extension(&*self.factory))
    };
    let entry = match self.reply(Access::Lookup(result)) {
      | Reply::Instance(token) => Entry::Ready(token),
      | Reply::InitError(token) => Entry::Failed(token),
      | Reply::Unregistered => Entry::Empty,
      | other => panic!("unexpected lookup reply {other:?}"),
    };
    assert_eq!(present, matches!(entry, Entry::Ready(_)), "membership after completion");
    entry
  }

  fn reply(&mut self, access: Access) -> Reply {
    match access {
      | Access::Lookup(Ok(instance)) => {
        let first = self.first.get_or_insert_with(|| instance.clone());
        assert!(Arc::ptr_eq(first, &instance), "extension identity changed");
        Reply::Instance(instance.0)
      },
      | Access::Lookup(Err(error)) => match error.cause_name() {
        | "FactoryFailed" => Reply::InitError(error.message().parse().expect("factory attempt number")),
        | "ExtensionNotRegistered" => Reply::Unregistered,
        | cause => panic!("unexpected extension error {cause}: {error}"),
      },
      | Access::Present => Reply::Present,
      | Access::Absent => Reply::Absent,
    }
  }
}
