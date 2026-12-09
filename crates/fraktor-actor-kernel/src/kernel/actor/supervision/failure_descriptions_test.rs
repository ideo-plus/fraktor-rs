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

extern crate std;

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::fmt;
use std::sync::Mutex;

use super::FailureDescriptions;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::{Error, LogEvent};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{ChannelBoundary, UnwindCatcher};

#[derive(Debug)]
struct Boom(&'static str);

impl fmt::Display for Boom {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

#[derive(Debug)]
struct Unlisted;

/// Panics with the payload its factory builds on every message.
struct Thrower(fn() -> Box<dyn Any + Send>);

impl Actor for Thrower {
  fn receive(
    &mut self,
    _context: &mut ActorContext<'_>,
    _message: Message,
  ) -> core::result::Result<(), crate::kernel::actor::supervision::ActorError> {
    std::panic::resume_unwind((self.0)());
  }
}

/// The failure `Error` an actor that throws `payload` publishes, as
/// `(message, cause_name, is Boom)`.
type Published = (String, Option<String>, bool);

fn published_failures(system: &mut ActorSystem, payload: fn() -> Box<dyn Any + Send>) -> Vec<Published> {
  let errors = Arc::new(Mutex::new(Vec::new()));
  let observed = Arc::clone(&errors);
  let listener = system.function_ref("errors", move |_: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      observed.lock().unwrap().push((
        String::from(error.message()),
        error.cause_name().map(String::from),
        error.is_cause::<Boom>(),
      ));
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  let thrower = system.actor_of(Props::new(move || Thrower(payload)));
  system.run_until_idle();
  thrower.tell("fail", thrower.clone());
  system.run_until_idle();
  let recorded = errors.lock().unwrap().clone();
  system.terminate();
  recorded
}

fn listing_boom() -> ActorSystemSetup {
  ActorSystemSetup::empty().with_setup(FailureDescriptions::empty().with::<Boom>())
}

#[test]
fn a_listed_payload_gives_the_failure_its_text_and_type_name() {
  let mut system = ActorSystem::with_setup("listed", Arc::new(ChannelBoundary::new()), listing_boom());
  let errors = published_failures(&mut system, || Box::new(Boom("boom")));
  assert_eq!(
    errors,
    [(String::from("boom"), Some(String::from(core::any::type_name::<Boom>())), true)],
    "a listed payload is described through Display and still answers its own type"
  );
}

#[test]
fn a_replacing_catcher_describes_a_listed_payload_too() {
  let mut system = ActorSystem::with_setup_and_failure_catcher(
    "listed-replaced",
    Arc::new(ChannelBoundary::new()),
    listing_boom(),
    Arc::new(UnwindCatcher),
  );
  let errors = published_failures(&mut system, || Box::new(Boom("boom")));
  assert_eq!(errors, [(String::from("boom"), Some(String::from(core::any::type_name::<Boom>())), true)]);
}

#[test]
fn a_boxed_error_is_described_without_a_listing() {
  let mut system = ActorSystem::new("boxed-error", Arc::new(ChannelBoundary::new()));
  let errors = published_failures(&mut system, || {
    let error: Box<dyn core::error::Error + Send + Sync> = Box::from("boxed boom");
    Box::new(error)
  });
  assert_eq!(
    errors,
    [(
      String::from("boxed boom"),
      Some(String::from(core::any::type_name::<Box<dyn core::error::Error + Send + Sync>>())),
      false
    )]
  );
}

#[derive(Debug)]
struct UndisplayableError;

impl fmt::Display for UndisplayableError {
  fn fmt(&self, _formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    panic!("the description itself fails")
  }
}

impl core::error::Error for UndisplayableError {}

#[test]
fn a_description_that_panics_leaves_the_failure_undescribed() {
  let mut system = ActorSystem::new("undisplayable", Arc::new(ChannelBoundary::new()));
  let errors = published_failures(&mut system, || {
    let error: Box<dyn core::error::Error + Send + Sync> = Box::new(UndisplayableError);
    Box::new(error)
  });
  assert_eq!(
    errors,
    [(String::new(), Some(String::from(core::any::type_name::<Box<dyn Any + Send>>())), false)],
    "the failure still reaches supervision and is logged as it was before the description"
  );
}

#[test]
fn string_payloads_are_described_as_before() {
  let mut system = ActorSystem::with_setup("strings", Arc::new(ChannelBoundary::new()), listing_boom());
  let text = published_failures(&mut system, || Box::new("plain"));
  assert_eq!(text, [(String::from("plain"), Some(String::from(core::any::type_name::<&str>())), false)]);
  let mut system = ActorSystem::with_setup("owned-strings", Arc::new(ChannelBoundary::new()), listing_boom());
  let owned = published_failures(&mut system, || Box::new(String::from("owned")));
  assert_eq!(owned, [(String::from("owned"), Some(String::from(core::any::type_name::<String>())), false)]);
}

#[test]
fn an_unlisted_payload_keeps_no_text_and_the_erased_name() {
  let mut system = ActorSystem::with_setup("unlisted", Arc::new(ChannelBoundary::new()), listing_boom());
  let errors = published_failures(&mut system, || Box::new(Unlisted));
  assert_eq!(errors, [(String::new(), Some(String::from(core::any::type_name::<Box<dyn Any + Send>>())), false)]);
}

#[test]
fn the_settings_name_the_listed_types() {
  let descriptions = FailureDescriptions::empty().with::<Boom>();
  assert_eq!(std::format!("{descriptions:?}"), std::format!("[{:?}]", core::any::type_name::<Boom>()));
}
