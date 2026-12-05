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
// Copyright (C) 2019-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::{format, string::String, vec::Vec};
use std::process::Command;
use std::sync::{mpsc, Barrier};

use super::EventStream;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

mod event_stream_init_mbt_test;
mod event_stream_subscriptions_mbt_test;
mod event_stream_unsubscriber_mbt_test;

fn installed_unsubscriber(stream: &EventStream) -> ActorRef {
  stream.setup.lock().unsubscriber.clone().expect("the stream has an unsubscriber")
}

#[test]
fn unsubscriber_names_start_at_one_and_are_shared_across_systems() {
  const CHILD_ENV: &str = "FRAKTOR_TEST_UNSUBSCRIBER_NAMES_CHILD";
  if std::env::var_os(CHILD_ENV).is_none() {
    // Only this test can allocate unsubscriber names in the fresh process.
    let (_, module) = module_path!().split_once("::").expect("the test module has a crate prefix");
    let test_name = format!("{module}::unsubscriber_names_start_at_one_and_are_shared_across_systems");
    let output = Command::new(std::env::current_exe().expect("the test executable is available"))
      .args(["--exact", &test_name, "--format", "pretty"])
      .env(CHILD_ENV, "1")
      .output()
      .expect("the isolated test process starts");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
      output.status.success() && stdout.contains(&format!("test {test_name} ... ok")),
      "isolated test exited with {}\n{stdout}\n{stderr}",
      output.status
    );
    return;
  }

  let system_a = ActorSystem::new("UnsubscriberNamesA", Arc::new(ChannelBoundary::new()));
  let default_a = system_a.event_stream();
  let first = installed_unsubscriber(&default_a);
  default_a.start_unsubscriber();
  assert_eq!(installed_unsubscriber(&default_a), first, "restarting keeps the installed unsubscriber");

  let additional_a = EventStream::new(system_a.downgrade(), false);
  additional_a.start_unsubscriber();
  let second = installed_unsubscriber(&additional_a);

  let system_b = ActorSystem::new("UnsubscriberNamesB", Arc::new(ChannelBoundary::new()));
  let third = installed_unsubscriber(&system_b.event_stream());
  let paths = [first, second, third].map(|actor| actor.path().to_string_without_address());
  assert_eq!(
    paths,
    ["/system/eventStreamUnsubscriber-1", "/system/eventStreamUnsubscriber-2", "/system/eventStreamUnsubscriber-3"]
  );
}

#[test]
fn concurrent_init_unsubscriber_succeeds_for_exactly_one_caller() {
  const THREADS: usize = 8;
  const ROUNDS: usize = 256;

  let mut system = ActorSystem::new("ConcurrentInitInCrate", Arc::new(ChannelBoundary::new()));
  let weak = system.downgrade();
  let candidates: Vec<ActorRef> = (0..THREADS)
    .map(|index| system.function_ref(&format!("unsubscriber-{index}"), |_: &ActorRef, _: Message| {}))
    .collect();

  for round in 0..ROUNDS {
    let stream = EventStream::new(weak.clone(), false);
    let barrier = Barrier::new(THREADS);
    let outcomes: Vec<bool> = std::thread::scope(|scope| {
      let handles: Vec<_> = candidates
        .iter()
        .map(|candidate| {
          let stream = stream.clone();
          let candidate = candidate.clone();
          let barrier = &barrier;
          scope.spawn(move || {
            barrier.wait();
            stream.init_unsubscriber(candidate)
          })
        })
        .collect();
      handles.into_iter().map(|handle| handle.join().expect("caller thread panicked")).collect()
    });

    let winners: Vec<usize> = outcomes.iter().enumerate().filter_map(|(index, &won)| won.then_some(index)).collect();
    let losers = outcomes.iter().filter(|&&won| !won).count();
    let installed = installed_unsubscriber(&stream);
    assert_eq!(
      (winners.len(), losers),
      (1, THREADS - 1),
      "round {round}: expected exactly 1 winner and {} losers, got winners={winners:?} installed={}",
      THREADS - 1,
      installed.path(),
    );
    assert_eq!(
      installed, candidates[winners[0]],
      "round {round}: stored unsubscriber must match the sole winning caller",
    );
  }
}
