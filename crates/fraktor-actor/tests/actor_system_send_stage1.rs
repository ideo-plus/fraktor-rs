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

use fraktor_actor::kernel::actor_ref::ActorRef;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::{Actor, ActorContext, ActorCreationError, Props, Terminated};
use fraktor_actor::kernel::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor::kernel::event::EventStream;
use fraktor_actor::kernel::message::Message;

fn assert_send<T: Send>() {}
fn assert_sync<T: Sync>() {}
fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn actor_system_handles_are_send_and_sync() {
  assert_send::<ActorContext<'static>>();
  assert_send_sync::<ActorSystem>();
  assert_send_sync::<WeakActorSystem>();
  assert_send_sync::<EventStream>();
  // Kept from the design's prototype: these already passed before the stage.
  assert_send::<fraktor_actor::kernel::actor_ref::ActorRef>();
  assert_sync::<fraktor_actor::kernel::actor_ref::ActorRef>();
  assert_send_sync::<Props>();
}

struct Action<F>(F);

impl<F: Fn(&mut ActorContext<'_>) + Send + Sync + 'static> Actor for Action<F> {
  fn receive(&mut self, context: &mut ActorContext<'_>, _: Message) {
    (self.0)(context);
  }
}

fn action(f: impl Fn(&mut ActorContext<'_>) + Send + Sync + Clone + 'static) -> Props {
  Props::new(move || Action(f.clone()))
}

fn check_nested_run(ready: bool) {
  let mut system = ActorSystem::without_failure_catcher("Nested", Arc::new(ChannelBoundary::new()));
  let log = Arc::new(Mutex::new(Vec::new()));
  let inner_log = log.clone();
  let target = system.actor_of(action(move |_| inner_log.lock().unwrap().push("inner")));
  let weak = system.downgrade();
  let outer_log = log.clone();
  let outer = system.actor_of(action(move |ctx| {
    if ready {
      target.tell("go", ctx.self_ref());
    }
    assert_eq!(weak.run_one(), ready);
    outer_log.lock().unwrap().push("returned");
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  let expected: &[&str] = if ready { &["inner", "returned"] } else { &["returned"] };
  assert_eq!(*log.lock().unwrap(), expected);
}

#[test]
fn nested_run_on_empty_queue_returns_false() {
  check_nested_run(false);
}

#[test]
fn nested_run_delivers_one_ready_message_before_returning() {
  check_nested_run(true);
}

/// Drive the outer receive via a weak handle. The test thread retains the
/// strong system and controls when the outer receive can return.
fn during_receive<T>(system: &mut ActorSystem, work: impl FnOnce(&mut ActorSystem) -> T) -> T {
  let (entered, active) = std::sync::mpsc::channel();
  let (release, wait) = std::sync::mpsc::channel();
  let wait = Arc::new(Mutex::new(wait));
  let actor = system.actor_of(action(move |_| {
    entered.send(()).unwrap();
    let _ = wait.lock().unwrap().recv();
  }));
  system.run_until_idle();
  actor.tell("go", system.dead_letters());
  let weak = system.downgrade();
  std::thread::scope(|scope| {
    let run = scope.spawn(move || weak.run_one());
    // Dropping the sender releases the worker even if work unwinds.
    let release = release;
    active.recv().unwrap();
    let result = work(system);
    release.send(()).unwrap();
    assert!(run.join().unwrap());
    result
  })
}

#[test]
fn shutdown_closes_admission_before_the_running_actor_returns() {
  let mut system = ActorSystem::without_failure_catcher("ShutdownRace", Arc::new(ChannelBoundary::new()));
  let root = system.resolve_actor_ref(&system.dead_letters().path().parent());
  let notices = Arc::new(Mutex::new(Vec::new()));
  let log = notices.clone();
  let mut outside = ActorSystem::new("Outside", Arc::new(ChannelBoundary::new()));
  let watcher = outside.function_ref("watcher", move |_: &ActorRef, message: Message| {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      log.lock().unwrap().push(notice.target().clone());
    }
  });
  system.watch(&watcher, &root);
  let callbacks = Arc::new(Mutex::new(0));
  let called = callbacks.clone();
  let endpoint = system.function_ref("external", move |_: &ActorRef, _: Message| *called.lock().unwrap() += 1);
  let sender = system.dead_letters();
  during_receive(&mut system, |system| {
    system.terminate();
    endpoint.tell("after drain entry", sender);
    assert_eq!(*callbacks.lock().unwrap(), 0);
    assert!(!system.is_terminated());
    assert!(system.try_actor_of(action(|_| {}), None).is_err());
  });
  system.run_until_idle();
  assert!(system.is_terminated());
  system.terminate();
  assert_eq!(*notices.lock().unwrap(), [root]);
}

#[test]
fn named_admission_during_receive_preserves_fifo_and_the_replacement_owner() {
  struct Record(Arc<Mutex<Vec<u8>>>);
  impl Actor for Record {
    fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) {
      self.0.lock().unwrap().push(*message.downcast_ref::<u8>().unwrap());
    }
  }

  let mut system = ActorSystem::without_failure_catcher("NamedAdmission", Arc::new(ChannelBoundary::new()));
  let sender = system.dead_letters();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let log = seen.clone();
  let props = Props::new(move || Record(log.clone()));
  let old = during_receive(&mut system, |system| {
    assert!(matches!(
      system.actor_of_named(props.clone().with_dispatcher("unknown"), "worker"),
      Err(ActorCreationError::Configuration(_))
    ));
    let actor = system.actor_of_named(props.clone(), "worker").unwrap();
    assert!(matches!(system.actor_of_named(props.clone(), "worker"), Err(ActorCreationError::InvalidName(_))));
    actor.tell(41u8, sender.clone());
    actor.tell(23u8, sender.clone());
    actor
  });
  system.run_until_idle();
  assert_eq!(*seen.lock().unwrap(), [41, 23]);
  system.stop(&old);
  system.run_until_idle();
  let new = system.actor_of_named(props, "worker").unwrap();
  assert_ne!(old, new);
  let notices = Arc::new(Mutex::new(Vec::new()));
  let log = notices.clone();
  let watcher = system.function_ref("late", move |_: &ActorRef, message: Message| {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      log.lock().unwrap().push(notice.target().clone());
    }
  });
  system.watch(&watcher, &old);
  system.stop(&old);
  system.run_until_idle();
  assert_eq!(*notices.lock().unwrap(), [old]);
  assert_eq!(system.resolve_actor_ref(&new.path()), new);
  new.tell(17u8, sender);
  system.run_until_idle();
  assert_eq!(*seen.lock().unwrap(), [41, 23, 17]);
}

#[test]
fn fatal_receive_reclaims_a_child_admitted_before_install() {
  use fraktor_actor::kernel::actor::{DeadLetter, Terminated};
  use fraktor_actor::kernel::event::EventClass;
  use fraktor_actor::kernel::supervision::SupervisorStrategy;
  use std::sync::atomic::{AtomicUsize, Ordering};

  struct Payload(Arc<AtomicUsize>);
  impl Drop for Payload {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  let mut system = ActorSystem::without_failure_catcher("FatalAdmission", Arc::new(ChannelBoundary::new()));
  let mut outside = ActorSystem::new("Observer", Arc::new(ChannelBoundary::new()));
  let dead = Arc::new(Mutex::new(Vec::new()));
  let notices = Arc::new(Mutex::new(Vec::new()));
  let seen = dead.clone();
  let notified = notices.clone();
  let observer = outside.function_ref("observer", move |_: &ActorRef, msg: Message| {
    if let Some(letter) = msg.downcast_ref::<DeadLetter>() {
      if letter.message().is::<Payload>() {
        seen.lock().unwrap().push((letter.sender().clone(), letter.recipient().clone()));
      }
    }
    if let Some(notice) = msg.downcast_ref::<Terminated>() {
      notified.lock().unwrap().push(notice.target().clone());
    }
  });
  system.event_stream().subscribe(Some(observer.clone()), EventClass::of::<DeadLetter>()).unwrap();
  let child = Arc::new(Mutex::new(None));
  let saved = child.clone();
  let drops = Arc::new(AtomicUsize::new(0));
  let count = drops.clone();
  let starts = Arc::new(AtomicUsize::new(0));
  let created = starts.clone();
  let weak = system.downgrade();
  let parent = system.actor_of(action(move |ctx| {
    let created = created.clone();
    let props = Props::new(move || {
      created.fetch_add(1, Ordering::SeqCst);
      Action(|_: &mut ActorContext<'_>| {})
    });
    let child = weak.try_spawn_child(&ctx.self_ref(), props, None, SupervisorStrategy::default_strategy()).unwrap();
    child.tell(Payload(count.clone()), child.clone());
    *saved.lock().unwrap() = Some(child.clone());
    weak.watch(&observer, &child);
    panic!("fatal after admission");
  }));
  system.run_until_idle();
  parent.tell("go", system.dead_letters());
  let weak = system.downgrade();
  let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| weak.run_one())).unwrap_err();
  let cause = panic.downcast_ref::<&str>().copied().or_else(|| panic.downcast_ref::<String>().map(String::as_str));
  assert_eq!(cause, Some("fatal after admission"));
  system.terminate();
  system.terminate();
  let child = child.lock().unwrap().clone().unwrap();
  assert!(system.is_terminated());
  assert!(child.is_mailbox_closed());
  assert_eq!(starts.load(Ordering::SeqCst), 0);
  assert_eq!(*notices.lock().unwrap(), [child.clone()]);
  assert_eq!(*dead.lock().unwrap(), [(child.clone(), child)]);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn concurrent_reservations_create_one_child_and_an_early_stop_notifies_once() {
  use fraktor_actor::kernel::supervision::SupervisorStrategy;
  use std::sync::Barrier;

  let mut system = ActorSystem::without_failure_catcher("ConcurrentNames", Arc::new(ChannelBoundary::new()));
  let guardian = system.resolve_actor_ref(&system.dead_letters().path().parent().with_child("user"));
  let notices = Arc::new(Mutex::new(Vec::new()));
  let received = notices.clone();
  let watcher = system.function_ref("watcher", move |_: &ActorRef, msg: Message| {
    if let Some(notice) = msg.downcast_ref::<Terminated>() {
      received.lock().unwrap().push(notice.target().clone());
    }
  });
  let child = during_receive(&mut system, |system| {
    let weak = system.downgrade();
    let start = Barrier::new(2);
    let (first, second) = std::thread::scope(|scope| {
      let other = scope.spawn(|| {
        start.wait();
        weak.try_spawn_child(&guardian, action(|_| {}), Some("shared"), SupervisorStrategy::default_strategy())
      });
      start.wait();
      let first = system.actor_of_named(action(|_| {}), "shared");
      (first, other.join().unwrap())
    });
    let child = match (first, second) {
      | (Ok(child), Err(ActorCreationError::InvalidName(_))) | (Err(ActorCreationError::InvalidName(_)), Ok(child)) => {
        child
      },
      | results => panic!("expected exactly one owner, got {results:?}"),
    };
    system.watch(&watcher, &child);
    system.stop(&child);
    child
  });
  system.run_until_idle();
  assert!(child.is_mailbox_closed());
  assert_eq!(*notices.lock().unwrap(), [child]);
}

#[test]
fn pre_start_can_reserve_a_named_child() {
  struct Parent(Arc<Mutex<Vec<&'static str>>>);
  impl Actor for Parent {
    fn pre_start(&mut self, ctx: &mut ActorContext<'_>) {
      self.0.lock().unwrap().push("enter");
      let log = self.0.clone();
      let props = Props::new(move || {
        log.lock().unwrap().push("create");
        Action(|_: &mut ActorContext<'_>| {})
      });
      ctx
        .system()
        .try_spawn_child(
          &ctx.self_ref(),
          props,
          Some("kid"),
          fraktor_actor::kernel::supervision::SupervisorStrategy::default_strategy(),
        )
        .unwrap();
      self.0.lock().unwrap().push("return");
    }

    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}
  }
  let mut system = ActorSystem::without_failure_catcher("Hook", Arc::new(ChannelBoundary::new()));
  let log = Arc::new(Mutex::new(Vec::new()));
  let recorded = log.clone();
  system.actor_of(Props::new(move || Parent(recorded.clone())));
  system.run_until_idle();
  let entries = log.lock().unwrap();
  assert_eq!(entries.first(), Some(&"enter"));
  assert_eq!(entries.len(), 3);
  assert!(entries.contains(&"create") && entries.contains(&"return"));
}

#[test]
fn again_runs_behind_the_other_ready_mailbox() {
  let mut system = ActorSystem::new("Again", Arc::new(ChannelBoundary::new()));
  let log = Arc::new(Mutex::new(Vec::new()));
  let actor = |system: &mut ActorSystem, id: u8| {
    let log = log.clone();
    system.actor_of(action(move |_| log.lock().unwrap().push(id)))
  };
  let first = actor(&mut system, 1);
  let second = actor(&mut system, 2);
  system.run_until_idle();
  for target in [&first, &first, &second] {
    target.tell("go", system.dead_letters());
  }
  for _ in 0..3 {
    assert!(system.run_one());
  }
  assert_eq!(*log.lock().unwrap(), [1, 2, 1]);
}

#[test]
fn drain_processes_the_event_stream_registration_from_post_stop() {
  use fraktor_actor::kernel::event::EventClass;

  struct SubscribeOnStop(EventStream, Arc<Mutex<bool>>);
  impl Actor for SubscribeOnStop {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}

    fn post_stop_with_context(&mut self, ctx: &mut ActorContext<'_>) {
      *self.1.lock().unwrap() = self.0.subscribe(Some(ctx.self_ref()), EventClass::of::<u32>()).unwrap();
    }
  }
  let mut system = ActorSystem::new("DrainSubscription", Arc::new(ChannelBoundary::new()));
  let stream = system.event_stream();
  let bus = stream.clone();
  let registered = Arc::new(Mutex::new(false));
  let changed = registered.clone();
  let target = system.actor_of(Props::new(move || SubscribeOnStop(bus.clone(), changed.clone())));
  system.run_until_idle();
  system.terminate();
  assert!(system.is_terminated());
  assert!(*registered.lock().unwrap());
  assert!(!stream.unsubscribe(Some(target), EventClass::of::<u32>()).unwrap());
}

#[test]
fn fatal_watch_callback_can_read_the_closed_target_and_tell_a_closed_peer() {
  let mut system = ActorSystem::without_failure_catcher("FatalWatch", Arc::new(ChannelBoundary::new()));
  let mut outside = ActorSystem::new("Observer", Arc::new(ChannelBoundary::new()));
  let peer_calls = Arc::new(Mutex::new(0));
  let calls = peer_calls.clone();
  let peer = system.function_ref("peer", move |_: &ActorRef, _: Message| *calls.lock().unwrap() += 1);
  let target = system.actor_of(action(|_| panic!("actor fatal")));
  let victim = target.clone();
  let closed = Arc::new(Mutex::new(Vec::new()));
  let seen = closed.clone();
  let weak = system.downgrade();
  let watcher = outside.function_ref("watcher", move |_: &ActorRef, message: Message| {
    let notice = message.downcast_ref::<Terminated>().unwrap();
    assert_eq!(notice.target(), &victim);
    peer.tell("after close", victim.clone());
    seen.lock().unwrap().push(weak.is_actor_terminated(&victim));
  });
  system.watch(&watcher, &target);
  system.run_until_idle();
  target.tell("go", system.dead_letters());
  let cause = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| system.run_one())).unwrap_err();
  assert_eq!(cause.downcast_ref::<&str>(), Some(&"actor fatal"));
  system.terminate();
  assert!(system.is_terminated());
  assert_eq!(*closed.lock().unwrap(), [true]);
  assert_eq!(*peer_calls.lock().unwrap(), 0);
}

fn check_last_external_tell(drop_system_first: bool) {
  use std::{
    sync::{
      atomic::{AtomicUsize, Ordering},
      mpsc::channel,
    },
    time::Duration,
  };

  struct Payload(Arc<AtomicUsize>);
  impl Drop for Payload {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  let mut system = ActorSystem::without_failure_catcher("LastSender", Arc::new(ChannelBoundary::new()));
  let (entered, active) = channel();
  let (release, wait) = channel();
  let wait = Mutex::new(wait);
  let endpoint = system.function_ref("held", move |_: &ActorRef, _: Message| {
    entered.send(()).unwrap();
    wait.lock().unwrap().recv_timeout(Duration::from_secs(5)).unwrap();
  });
  let fail = system.actor_of(action(|_| panic!("fatal before payload")));
  let pending = system.actor_of(action(|_| panic!("queued payload was delivered")));
  system.run_until_idle();
  let sender = system.dead_letters();
  let dropped = Arc::new(AtomicUsize::new(0));
  std::thread::scope(|scope| {
    let run = scope.spawn(|| endpoint.tell("hold", sender.clone()));
    active.recv_timeout(Duration::from_secs(5)).unwrap();
    fail.tell("go", sender.clone());
    pending.tell(Payload(dropped.clone()), sender.clone());
    let cause = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| system.run_one())).unwrap_err();
    assert_eq!(cause.downcast_ref::<&str>(), Some(&"fatal before payload"));
    system.terminate();
    let mut owner = Some(system);
    if drop_system_first {
      drop(owner.take());
    }
    let before = dropped.load(Ordering::SeqCst);
    release.send(()).unwrap();
    run.join().unwrap();
    let after = dropped.load(Ordering::SeqCst);
    drop(owner);
    assert_eq!((before, after, dropped.load(Ordering::SeqCst)), (0, 1, 1));
  });
}

#[test]
fn final_system_drop_precedes_the_external_tell_return() {
  check_last_external_tell(true);
}

#[test]
fn external_tell_return_precedes_the_final_system_drop() {
  check_last_external_tell(false);
}
