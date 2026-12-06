// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/javadsl/StashBufferTest.java

use fraktor_actor_typed::{behavior::Behaviors, stash::StashBuffer};
use fraktor_testkit_typed::behavior_test_kit::StubbedActorContext;

fn context() -> StubbedActorContext<String> {
  StubbedActorContext::new("StashBufferTest")
}

// "testProcessElementsInTheRightOrder" (lines 36-52)
#[test]
fn test_process_elements_in_the_right_order() {
  let mut context = context();
  let buffer = StashBuffer::<String>::new(10);
  buffer.stash("m1".to_owned());
  buffer.stash("m2".to_owned());
  buffer.stash("m3".to_owned());

  let mut sb1 = String::new();
  buffer.for_each(|message| sb1.push_str(message));
  assert_eq!(sb1, "m1m2m3");

  buffer.unstash(&mut context, Behaviors::ignore(), 1, |message| message);
  let mut sb2 = String::new();
  buffer.for_each(|message| sb2.push_str(message));
  assert_eq!(sb2, "m2m3");
}

// "testAnyMatchAndContains" (lines 54-65)
#[test]
fn test_any_match_and_contains() {
  let buffer = StashBuffer::<String>::new(10);
  buffer.stash("m1".to_owned());
  buffer.stash("m2".to_owned());

  assert!(buffer.exists(|message| message.starts_with('m')));
  assert!(buffer.exists(|message| message.ends_with('2')));

  assert!(buffer.contains(&"m1".to_owned()));
  assert!(buffer.contains(&"m2".to_owned()));
}
