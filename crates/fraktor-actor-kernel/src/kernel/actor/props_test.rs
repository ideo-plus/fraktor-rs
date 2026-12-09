// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for [`Props`](super::Props).

use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::message::Message;

/// A behaviour that only has to exist, so a recipe can create it.
struct NoOp;

impl Actor for NoOp {
  fn receive(
    &mut self,
    _context: &mut ActorContext<'_>,
    _message: Message,
  ) -> core::result::Result<(), crate::kernel::actor::supervision::ActorError> {
    Ok(())
  }
}

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn a_recipe_is_send_and_sync_so_it_can_travel_as_a_message() {
  assert_send_sync::<Props>();
}

#[test]
fn a_recipe_can_be_carried_inside_a_message() {
  let props = Props::new(|| NoOp);

  let message = Message::new(props);

  assert!(message.is::<Props>());
}

#[test]
fn a_recipe_records_the_dispatcher_name_it_is_given() {
  let props = Props::new(|| NoOp).with_dispatcher("pinned-dispatcher");

  assert_eq!(props.dispatcher(), Some("pinned-dispatcher"));
}

#[test]
fn a_recipe_has_no_dispatcher_name_until_one_is_set() {
  let props = Props::new(|| NoOp);

  assert_eq!(props.dispatcher(), None);
}

#[test]
fn an_empty_recipe_records_no_dispatcher_name() {
  let props = Props::empty();

  assert_eq!(props.dispatcher(), None);
}

#[test]
fn an_empty_recipe_can_be_cloned_like_any_other() {
  let props = Props::empty();
  let clone = props.clone();

  assert_eq!(clone.dispatcher(), None);
}

#[test]
fn a_context_recipe_is_send_sync_cloneable_and_chainable() {
  let props = Props::with_context(|_context| NoOp).with_dispatcher("pinned-dispatcher");
  let clone = props.clone();

  assert_eq!(clone.dispatcher(), Some("pinned-dispatcher"));
  let message = Message::new(props);
  assert!(message.is::<Props>());
}
