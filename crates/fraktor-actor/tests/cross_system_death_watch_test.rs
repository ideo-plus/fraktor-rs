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

//! Cross-system DeathWatch and EventStream unsubscriber regression tests (refs #449).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, LogEvent};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, FunctionRef, PoisonPill, Props, Terminated};
use fraktor_actor_kernel::kernel::event::{EventClass, EventStream};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

const WAIT_TIMEOUT: Duration = Duration::from_millis(500);
const NO_MSG_WINDOW: Duration = Duration::from_millis(100);

#[derive(Clone, Debug, PartialEq, Eq)]
struct EventA(&'static str);

#[derive(Clone, Debug, PartialEq, Eq)]
struct EventB(&'static str);

#[derive(Clone, Debug, PartialEq, Eq)]
struct CustomDead(&'static str);

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObservedTerminated {
  target: ActorRef,
  existence_confirmed: bool,
  address_terminated: bool,
}

struct Passive;

impl Actor for Passive {
  fn receive(
    &mut self,
    _: &mut ActorContext<'_>,
    _: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    Ok(())
  }
}

struct WatcherActor {
  probe: ActorRef,
}

enum WatchCmd {
  Watch(ActorRef),
  WatchWith(ActorRef, CustomDead),
  Unwatch(ActorRef),
}

impl Actor for WatcherActor {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    if let Some(cmd) = message.downcast_ref::<WatchCmd>() {
      match cmd {
        | WatchCmd::Watch(target) => {
          context.watch(target);
        },
        | WatchCmd::WatchWith(target, custom) => {
          context.watch_with(target, custom.clone());
        },
        | WatchCmd::Unwatch(target) => {
          context.unwatch(target);
        },
      }
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.probe.tell(
        ObservedTerminated {
          target: terminated.target().clone(),
          existence_confirmed: terminated.existence_confirmed(),
          address_terminated: terminated.address_terminated(),
        },
        context.self_ref(),
      );
      return Ok(());
    }
    if let Some(custom) = message.downcast_ref::<CustomDead>() {
      self.probe.tell(custom.clone(), context.self_ref());
    };
    Ok(())
  }
}

fn fish_for_debug(probe: &mut TestProbe, expected: &str) {
  probe.fish_for_message(WAIT_TIMEOUT, |message| {
    message.downcast_ref::<Debug>().is_some_and(|debug| debug.message().contains(expected))
  });
}

#[test]
fn another_system_can_register_a_watch_on_behalf_of_a_mailbox_actor() {
  let mut owner = ActorSystem::new("WatcherOwner", Arc::new(ChannelBoundary::new()));
  let mut other = ActorSystem::new("WatchTarget", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut owner);
  let probe_ref = probe.ref_handle();
  let watcher = owner.actor_of(Props::new(move || WatcherActor { probe: probe_ref.clone() }));
  let target = other.actor_of(Props::new(|| Passive));

  other.watch(&watcher, &target);
  owner.run_until_idle();
  other.run_until_idle();
  other.stop(&target);
  other.run_until_idle();
  owner.run_until_idle();

  let notice =
    probe.fish_for_specific_message(WAIT_TIMEOUT, |message| message.downcast_ref::<ObservedTerminated>().cloned());
  assert_eq!(notice, ObservedTerminated { target, existence_confirmed: true, address_terminated: false });
}

// R1: EventStreamSpec.scala:349-378 (two systems, already-terminated actor from SysB).
#[test]
fn r1_event_stream_unsubscribes_already_terminated_actor_from_other_system() {
  let mut sys_a = FraktorSpec::new("CrossSysR1A");
  let mut sys_b = FraktorSpec::new("CrossSysR1B");

  let stream = EventStream::new(sys_a.system().downgrade(), true);
  stream.start_unsubscriber();
  let mut probe = TestProbe::new(sys_b.system_mut());

  let terminated = sys_b.system_mut().actor_of(Props::new(|| Passive));
  let mut watch_probe = TestProbe::new(sys_b.system_mut());
  watch_probe.watch(&terminated);
  terminated.tell(PoisonPill, sys_b.system().dead_letters());
  let notice = watch_probe.expect_msg_terminated_within(WAIT_TIMEOUT);
  assert_eq!(notice.target(), &terminated);

  assert!(stream.subscribe(Some(probe.ref_handle()), EventClass::any()));
  assert!(stream.subscribe(Some(terminated.clone()), EventClass::of::<EventA>()));
  sys_a.system_mut().run_until_idle();
  fish_for_debug(&mut probe, &format!("unsubscribing {} from all channels", terminated.path()));

  assert!(
    stream.subscribe(Some(terminated.clone()), EventClass::of::<EventA>()),
    "terminated cross-system actor must have been unsubscribed so resubscribe returns true"
  );
  sys_a.system_mut().run_until_idle();
  fish_for_debug(&mut probe, &format!("unsubscribing {} from all channels", terminated.path()));

  sys_a.terminate();
  sys_b.terminate();
}

#[test]
fn r2a_event_stream_unsubscribes_cross_system_actor_on_individual_stop() {
  let mut sys_a = ActorSystem::new("CrossSysR2A", Arc::new(ChannelBoundary::new()));
  let mut sys_b = ActorSystem::new("CrossSysR2B", Arc::new(ChannelBoundary::new()));

  let stream = sys_a.event_stream();
  let received = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let sink = Arc::clone(&received);
  struct Collector(Arc<Mutex<Vec<&'static str>>>);
  impl Actor for Collector {
    fn receive(
      &mut self,
      _: &mut ActorContext<'_>,
      message: Message,
    ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      if let Some(ev) = message.downcast_ref::<EventA>() {
        self.0.lock().unwrap().push(ev.0);
      };
      Ok(())
    }
  }
  let subscriber_b = sys_b.actor_of(Props::new(move || Collector(Arc::clone(&sink))));

  assert!(stream.subscribe(Some(subscriber_b.clone()), EventClass::of::<EventA>()));
  sys_a.run_until_idle();
  sys_b.run_until_idle();

  stream.publish(EventA("before-stop"));
  sys_b.run_until_idle();
  assert_eq!(*received.lock().unwrap(), vec!["before-stop"]);

  sys_b.stop(&subscriber_b);
  sys_b.run_until_idle();
  assert!(sys_b.is_actor_terminated(&subscriber_b));
  sys_a.run_until_idle();
  assert!(
    stream.subscribe(Some(subscriber_b), EventClass::of::<EventA>()),
    "stopped cross-system actor must have been unsubscribed"
  );

  sys_a.terminate_and_run();
  sys_b.terminate_and_run();
}

#[test]
fn r2b_event_stream_unsubscribes_cross_system_probe_on_system_termination() {
  let mut sys_a = ActorSystem::new("CrossSysR2Publisher", Arc::new(ChannelBoundary::new()));
  let mut sys_b = ActorSystem::new("CrossSysR2Subscriber", Arc::new(ChannelBoundary::new()));
  let stream = sys_a.event_stream();
  let mut probe_b = TestProbe::new(&mut sys_b);
  let probe_b_ref = probe_b.ref_handle();

  assert!(stream.subscribe(Some(probe_b_ref.clone()), EventClass::of::<EventA>()));
  sys_a.run_until_idle();
  sys_b.run_until_idle();

  stream.publish(EventA("before-terminate"));
  sys_b.run_until_idle();
  assert_eq!(probe_b.expect_msg_type::<EventA>(), EventA("before-terminate"));

  sys_b.terminate_and_run();
  assert!(sys_b.is_terminated());
  sys_a.run_until_idle();
  assert!(
    stream.subscribe(Some(probe_b_ref), EventClass::of::<EventA>()),
    "terminated cross-system TestProbe must have been unsubscribed"
  );

  sys_a.terminate_and_run();
}

// R3: EventStreamSpec.scala:397-452 (two systems, debug watching/unwatching for cross-system TestProbe).
#[test]
fn r3_event_stream_debug_watching_and_unwatching_for_cross_system_probe() {
  let mut sys_a = FraktorSpec::new("CrossSysR3A");
  let mut sys_b = FraktorSpec::new("CrossSysR3B");

  let stream = EventStream::new(sys_a.system().downgrade(), true);
  stream.start_unsubscriber();
  let mut a1 = TestProbe::new(sys_b.system_mut());
  let a2 = TestProbe::new(sys_b.system_mut());
  let a2_ref = a2.ref_handle();

  assert!(stream.subscribe(Some(a1.ref_handle()), EventClass::of::<Debug>()));
  assert!(stream.subscribe(Some(a2_ref.clone()), EventClass::of::<EventA>()));
  assert!(stream.subscribe(Some(a2_ref.clone()), EventClass::of::<EventB>()));
  sys_a.system_mut().run_until_idle();
  fish_for_debug(&mut a1, &format!("watching {}", a2_ref.path()));
  fish_for_debug(&mut a1, &format!("watching {}", a2_ref.path()));

  assert!(stream.unsubscribe(Some(a2_ref.clone()), EventClass::of::<EventA>()));
  sys_a.system_mut().run_until_idle();
  fish_for_debug(&mut a1, &format!("unsubscribing {} from channel", a2_ref.path()));
  a1.expect_no_message(NO_MSG_WINDOW);

  assert!(stream.unsubscribe(Some(a2_ref.clone()), EventClass::of::<EventB>()));
  sys_a.system_mut().run_until_idle();
  fish_for_debug(&mut a1, &format!("unwatching {}, since has no subscriptions", a2_ref.path()));

  sys_a.terminate();
  sys_b.terminate();
}

// R4: EventStream auto-unsubscribes an ask temporary reply ref once the ask completes.
#[test]
fn r4_event_stream_auto_unsubscribes_ask_replier_after_reply() {
  let mut sys = ActorSystem::new("CrossSysR4", Arc::new(ChannelBoundary::new()));
  let stream = sys.event_stream();
  let stream_for_actor = stream.clone();
  let captured_sender: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
  let captured_for_actor = Arc::clone(&captured_sender);

  struct SubscribeSenderActor {
    stream: EventStream,
    captured: Arc<Mutex<Option<ActorRef>>>,
  }
  impl Actor for SubscribeSenderActor {
    fn receive(
      &mut self,
      context: &mut ActorContext<'_>,
      message: Message,
    ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      if message.downcast_ref::<&'static str>() == Some(&"ping") {
        let sender = context.sender();
        *self.captured.lock().unwrap() = Some(sender.clone());
        assert!(self.stream.subscribe(Some(sender.clone()), EventClass::of::<EventA>()));
        sender.tell("pong", context.self_ref());
      };
      Ok(())
    }
  }

  let actor = sys.actor_of(Props::new(move || SubscribeSenderActor {
    stream: stream_for_actor.clone(),
    captured: Arc::clone(&captured_for_actor),
  }));

  let future = actor.ask("ping");
  sys.run_until_idle();
  let reply = future.await_result(WAIT_TIMEOUT);
  assert_eq!(reply.downcast_ref::<&'static str>(), Some(&"pong"));
  sys.run_until_idle();

  let replier = captured_sender.lock().unwrap().clone().expect("sender captured");
  assert!(
    stream.subscribe(Some(replier), EventClass::of::<EventA>()),
    "completed ask temporary replier must have been unsubscribed from EventStream"
  );

  sys.terminate_and_run();
}

// R5: General cross-system DeathWatch between normal actors (watch, watch_with, unwatch, bidirectional).
#[test]
fn r5_cross_system_normal_actors_watch_watch_with_and_unwatch() {
  let mut sys_a = ActorSystem::new("CrossSysR5A", Arc::new(ChannelBoundary::new()));
  let mut sys_b = ActorSystem::new("CrossSysR5B", Arc::new(ChannelBoundary::new()));

  let mut probe_a = TestProbe::new(&mut sys_a);
  let mut probe_b = TestProbe::new(&mut sys_b);
  let probe_a_ref = probe_a.ref_handle();
  let probe_b_ref = probe_b.ref_handle();

  let watcher_a = sys_a.actor_of(Props::new(move || WatcherActor { probe: probe_a_ref.clone() }));
  let watcher_b = sys_b.actor_of(Props::new(move || WatcherActor { probe: probe_b_ref.clone() }));
  let target_b1 = sys_b.actor_of(Props::new(|| Passive));
  let target_b2 = sys_b.actor_of(Props::new(|| Passive));
  let target_b3 = sys_b.actor_of(Props::new(|| Passive));

  let dl_a = sys_a.dead_letters();
  let dl_b = sys_b.dead_letters();

  // Watch target_b1, watch_with target_b2, watch+unwatch target_b3, and reverse watch watcher_a.
  watcher_a.tell(WatchCmd::Watch(target_b1.clone()), dl_a.clone());
  watcher_a.tell(WatchCmd::WatchWith(target_b2.clone(), CustomDead("b2-gone")), dl_a.clone());
  watcher_a.tell(WatchCmd::Watch(target_b3.clone()), dl_a.clone());
  watcher_b.tell(WatchCmd::Watch(watcher_a.clone()), dl_b);

  sys_a.run_until_idle();
  sys_b.run_until_idle();
  sys_a.run_until_idle();

  // Live targets must NOT have produced premature Terminated notices.
  probe_a.expect_no_message(NO_MSG_WINDOW);
  probe_b.expect_no_message(NO_MSG_WINDOW);

  // Unwatch target_b3 before stopping it.
  watcher_a.tell(WatchCmd::Unwatch(target_b3.clone()), dl_a);
  sys_a.run_until_idle();
  sys_b.run_until_idle();

  sys_b.stop(&target_b3);
  sys_b.run_until_idle();
  sys_a.run_until_idle();
  probe_a.expect_no_message(NO_MSG_WINDOW);

  // Stop target_b1 -> watcher_a gets Terminated(target_b1, true, false).
  sys_b.stop(&target_b1);
  sys_b.run_until_idle();
  sys_a.run_until_idle();
  let observed = probe_a.expect_msg_type::<ObservedTerminated>();
  assert_eq!(observed, ObservedTerminated { target: target_b1, existence_confirmed: true, address_terminated: false });

  // Stop target_b2 -> watcher_a gets CustomDead("b2-gone").
  sys_b.stop(&target_b2);
  sys_b.run_until_idle();
  sys_a.run_until_idle();
  let custom = probe_a.expect_msg_type::<CustomDead>();
  assert_eq!(custom, CustomDead("b2-gone"));

  // Reverse direction: stop watcher_a in SysA -> watcher_b in SysB gets Terminated(watcher_a, true, false).
  sys_a.stop(&watcher_a);
  sys_a.run_until_idle();
  sys_b.run_until_idle();
  let rev = probe_b.expect_msg_type::<ObservedTerminated>();
  assert_eq!(rev, ObservedTerminated { target: watcher_a, existence_confirmed: true, address_terminated: false });

  sys_a.terminate_and_run();
  sys_b.terminate_and_run();
}

// R6: Watching a stopped actor whose owning ActorSystem has already been terminated and dropped.
#[test]
fn r6_cross_system_watch_after_remote_system_terminated_and_dropped() {
  let mut sys_a = ActorSystem::new("CrossSysR6A", Arc::new(ChannelBoundary::new()));
  let dropped_target = {
    let mut sys_b = ActorSystem::new("CrossSysR6B", Arc::new(ChannelBoundary::new()));
    let target = sys_b.actor_of(Props::new(|| Passive));
    sys_b.terminate_and_run();
    target
  };

  let mut probe_a = TestProbe::new(&mut sys_a);
  let probe_a_ref = probe_a.ref_handle();
  let watcher_a = sys_a.actor_of(Props::new(move || WatcherActor { probe: probe_a_ref.clone() }));
  watcher_a.tell(WatchCmd::Watch(dropped_target.clone()), sys_a.dead_letters());
  sys_a.run_until_idle();

  let observed = probe_a.expect_msg_type::<ObservedTerminated>();
  assert_eq!(
    observed,
    ObservedTerminated { target: dropped_target, existence_confirmed: false, address_terminated: false }
  );

  sys_a.terminate_and_run();
}

// R7: Cross-system DeathWatch with FunctionRef (both directions) and /user guardian.
#[test]
fn r7_cross_system_watch_function_ref_and_guardian() {
  let mut sys_a = ActorSystem::new("CrossSysR7A", Arc::new(ChannelBoundary::new()));
  let mut sys_b = ActorSystem::new("CrossSysR7B", Arc::new(ChannelBoundary::new()));

  let mut probe_a = TestProbe::new(&mut sys_a);
  let probe_a_ref = probe_a.ref_handle();
  let watcher_a = sys_a.actor_of(Props::new(move || WatcherActor { probe: probe_a_ref.clone() }));

  // Create a child FunctionRef in SysB and expose its ActorRef.
  let fref_b_slot: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
  let fref_b_out = Arc::clone(&fref_b_slot);
  struct HostFunctionRef {
    out: Arc<Mutex<Option<ActorRef>>>,
    held: Option<FunctionRef>,
  }
  impl Actor for HostFunctionRef {
    fn pre_start(
      &mut self,
      context: &mut ActorContext<'_>,
    ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      let fref = context.add_function_ref(|_: Option<&ActorRef>, _: Message| {});
      *self.out.lock().unwrap() = Some(fref.as_actor_ref());
      self.held = Some(fref);
      Ok(())
    }
    fn receive(
      &mut self,
      context: &mut ActorContext<'_>,
      message: Message,
    ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      if message.downcast_ref::<&'static str>() == Some(&"remove") {
        if let Some(fref) = self.held.take() {
          context.remove_function_ref(&fref);
        }
      };
      Ok(())
    }
  }
  let host_b = sys_b.actor_of(Props::new(move || HostFunctionRef { out: Arc::clone(&fref_b_out), held: None }));
  sys_b.run_until_idle();
  let fref_b = fref_b_slot.lock().unwrap().clone().expect("fref created");

  let root_b = sys_b.dead_letters().path().parent();
  let user_guardian_b = sys_b.resolve_actor_ref(&root_b.with_child("user"));

  // (a) SysA actor watches SysB's FunctionRef and /user guardian.
  let dl_a = sys_a.dead_letters();
  watcher_a.tell(WatchCmd::Watch(fref_b.clone()), dl_a.clone());
  watcher_a.tell(WatchCmd::Watch(user_guardian_b.clone()), dl_a.clone());
  sys_a.run_until_idle();
  sys_b.run_until_idle();
  probe_a.expect_no_message(NO_MSG_WINDOW);

  // Remove fref_b -> watcher_a gets Terminated(fref_b, true, false).
  host_b.tell("remove", sys_b.dead_letters());
  sys_b.run_until_idle();
  sys_a.run_until_idle();
  let obs_fref = probe_a.expect_msg_type::<ObservedTerminated>();
  assert_eq!(obs_fref, ObservedTerminated { target: fref_b, existence_confirmed: true, address_terminated: false });

  // (b) SysA's FunctionRef watches SysB's actor via context.function_ref_watch.
  let target_b = sys_b.actor_of(Props::new(|| Passive));
  let fref_a_seen = Arc::new(Mutex::new(Vec::<ObservedTerminated>::new()));
  let fref_a_sink = Arc::clone(&fref_a_seen);
  let fref_a_slot = Arc::new(Mutex::new(None));
  let fref_a_out = Arc::clone(&fref_a_slot);
  let target_b_for_a = target_b.clone();
  struct FunctionWatcherHost {
    target: ActorRef,
    sink: Arc<Mutex<Vec<ObservedTerminated>>>,
    out: Arc<Mutex<Option<FunctionRef>>>,
  }
  impl Actor for FunctionWatcherHost {
    fn pre_start(
      &mut self,
      context: &mut ActorContext<'_>,
    ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      let sink = Arc::clone(&self.sink);
      let fref = context.add_function_ref(move |_: Option<&ActorRef>, message: Message| {
        if let Some(term) = message.downcast_ref::<Terminated>() {
          sink.lock().unwrap().push(ObservedTerminated {
            target: term.target().clone(),
            existence_confirmed: term.existence_confirmed(),
            address_terminated: term.address_terminated(),
          });
        }
      });
      context.function_ref_watch(&fref, &self.target);
      *self.out.lock().unwrap() = Some(fref);
      Ok(())
    }
    fn receive(
      &mut self,
      _: &mut ActorContext<'_>,
      _: Message,
    ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      Ok(())
    }
  }
  let _host_a = sys_a.actor_of(Props::new(move || FunctionWatcherHost {
    target: target_b_for_a.clone(),
    sink: Arc::clone(&fref_a_sink),
    out: Arc::clone(&fref_a_out),
  }));
  sys_a.run_until_idle();
  sys_b.run_until_idle();
  assert!(fref_a_seen.lock().unwrap().is_empty(), "live cross-system target must not trigger premature Terminated");

  sys_b.stop(&target_b);
  sys_b.run_until_idle();
  sys_a.run_until_idle();
  assert_eq!(
    *fref_a_seen.lock().unwrap(),
    vec![ObservedTerminated { target: target_b, existence_confirmed: true, address_terminated: false }]
  );

  let fref_a = fref_a_slot.lock().unwrap().take().expect("watching function ref");
  let dual_target_b = sys_b.actor_of(Props::new(|| Passive));
  fref_a_seen.lock().unwrap().clear();
  sys_a.watch(&fref_a.as_actor_ref(), &dual_target_b);
  sys_a.function_ref_watch(&fref_a, &dual_target_b);
  sys_b.run_until_idle();
  sys_b.stop(&dual_target_b);
  sys_b.run_until_idle();
  sys_a.run_until_idle();
  assert_eq!(
    *fref_a_seen.lock().unwrap(),
    vec![ObservedTerminated { target: dual_target_b, existence_confirmed: true, address_terminated: false }],
    "the two watch APIs deliver a single cross-system notice"
  );

  let mut notices = Vec::new();
  let mut expected = Vec::new();
  fref_a_seen.lock().unwrap().clear();
  for remove_ordinary in [true, false] {
    let target = sys_b.actor_of(Props::new(|| Passive));
    sys_a.watch(&fref_a.as_actor_ref(), &target);
    sys_a.function_ref_watch(&fref_a, &target);
    sys_b.run_until_idle();
    if remove_ordinary {
      sys_a.downgrade().unwatch(&fref_a.as_actor_ref(), &target);
    } else {
      sys_a.function_ref_unwatch(&fref_a, &target);
    }
    sys_b.run_until_idle();
    sys_b.stop(&target);
    sys_b.run_until_idle();
    sys_a.run_until_idle();
    notices.push(std::mem::take(&mut *fref_a_seen.lock().unwrap()));
    expected.push(vec![ObservedTerminated { target, existence_confirmed: true, address_terminated: false }]);
  }
  assert_eq!(notices, expected, "removing either registration leaves the other watch active");

  // Normal Drop terminates SysB and enqueues the guardian notice for SysA.
  drop(sys_b);
  sys_a.run_until_idle();
  let obs_guardian = probe_a.expect_msg_type::<ObservedTerminated>();
  assert_eq!(
    obs_guardian,
    ObservedTerminated { target: user_guardian_b, existence_confirmed: true, address_terminated: false }
  );

  sys_a.terminate_and_run();
}

// R8: Direct DeathWatch on ask temporary reply ref (before reply, after reply, and on timeout).
#[test]
fn r8_watch_ask_temporary_replier_on_reply_after_reply_and_on_timeout() {
  let mut sys_a = ActorSystem::new("CrossSysR8A", Arc::new(ChannelBoundary::new()));
  let mut sys_b = ActorSystem::new("CrossSysR8B", Arc::new(ChannelBoundary::new()));

  let mut probe_a = TestProbe::new(&mut sys_a);
  let probe_a_ref = probe_a.ref_handle();
  let watcher_a = sys_a.actor_of(Props::new(move || WatcherActor { probe: probe_a_ref.clone() }));

  let captured: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));

  struct CaptureAskActor {
    captured: Arc<Mutex<Option<ActorRef>>>,
  }
  impl Actor for CaptureAskActor {
    fn receive(
      &mut self,
      context: &mut ActorContext<'_>,
      message: Message,
    ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
      if message.downcast_ref::<&'static str>() == Some(&"hold") {
        *self.captured.lock().unwrap() = Some(context.sender());
      } else if message.downcast_ref::<&'static str>() == Some(&"reply") {
        if let Some(replier) = self.captured.lock().unwrap().take() {
          replier.tell("done", context.self_ref());
        }
      };
      Ok(())
    }
  }

  let cap_a = Arc::clone(&captured);
  let responder_b = sys_b.actor_of(Props::new(move || CaptureAskActor { captured: Arc::clone(&cap_a) }));

  // (a) Watch ask replier before reply -> reply completes -> Terminated(replier, true, false).
  let fut1 = responder_b.ask("hold");
  sys_b.run_until_idle();
  let replier1 = captured.lock().unwrap().clone().expect("replier1 captured");

  watcher_a.tell(WatchCmd::Watch(replier1.clone()), sys_a.dead_letters());
  sys_a.run_until_idle();
  probe_a.expect_no_message(NO_MSG_WINDOW);

  responder_b.tell("reply", sys_b.dead_letters());
  sys_b.run_until_idle();
  assert_eq!(fut1.await_result(WAIT_TIMEOUT).downcast_ref::<&'static str>(), Some(&"done"));
  sys_a.run_until_idle();
  let obs1 = probe_a.expect_msg_type::<ObservedTerminated>();
  assert_eq!(
    obs1,
    ObservedTerminated { target: replier1.clone(), existence_confirmed: true, address_terminated: false }
  );

  // (b) Watch already-completed ask replier -> immediate Terminated(replier1, true, false).
  watcher_a.tell(WatchCmd::Watch(replier1.clone()), sys_a.dead_letters());
  sys_a.run_until_idle();
  let obs2 = probe_a.expect_msg_type::<ObservedTerminated>();
  assert_eq!(obs2, ObservedTerminated { target: replier1, existence_confirmed: true, address_terminated: false });

  // (c) The timeout notifies the watcher before any caller observes the future.
  let fut3 = responder_b.ask_with_timeout("hold", Timeout::new(Duration::from_millis(100)));
  sys_b.run_until_idle();
  let replier3 = captured.lock().unwrap().take().expect("replier3 captured");

  watcher_a.tell(WatchCmd::Watch(replier3.clone()), sys_a.dead_letters());
  sys_a.run_until_idle();
  let obs3 =
    probe_a.fish_for_specific_message(WAIT_TIMEOUT, |message| message.downcast_ref::<ObservedTerminated>().cloned());
  assert_eq!(obs3, ObservedTerminated { target: replier3, existence_confirmed: true, address_terminated: false });
  assert!(fut3.is_completed(), "the notice follows the ask deadline");

  sys_a.terminate_and_run();
  sys_b.terminate_and_run();
}
