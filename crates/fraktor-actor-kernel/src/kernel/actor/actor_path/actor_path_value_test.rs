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

//! Unit tests for the shared, parent-linked form of
//! [`ActorPath`](super::ActorPath): it renders, compares and hashes as the
//! list of its element names does, however the path was built.

use alloc::{format, string::String, vec, vec::Vec};
use core::cmp::Ordering;
use std::hash::{BuildHasher, RandomState};

use super::ActorPath;
use crate::kernel::actor::{actor_path::RootActorPath, address::Address};

fn root() -> ActorPath {
  ActorPath::from_root(RootActorPath::new(Address::new("pekko", "mysys")))
}

fn built(names: &[&str]) -> ActorPath {
  names.iter().fold(root(), |path, name| path.with_child(name))
}

#[test]
fn a_built_path_equals_the_parsed_one_and_hashes_the_same() {
  let state = RandomState::new();
  let built = built(&["user", "a", "b"]);
  let parsed = ActorPath::from_string("pekko://mysys/user/a/b").expect("a valid path");
  let listed = ActorPath::new(
    RootActorPath::new(Address::new("pekko", "mysys")),
    vec![String::from("user"), String::from("a"), String::from("b")],
  );
  assert_eq!(built, parsed);
  assert_eq!(built, listed);
  assert_eq!(state.hash_one(&built), state.hash_one(&parsed));
  assert_eq!(state.hash_one(&built), state.hash_one(&listed));
}

#[test]
fn paths_that_differ_in_one_name_or_in_depth_or_root_are_not_equal() {
  assert_ne!(built(&["user", "a"]), built(&["user", "b"]));
  assert_ne!(built(&["user", "a"]), built(&["system", "a"]));
  assert_ne!(built(&["user"]), built(&["user", "a"]));
  let other_root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "other"))).with_child("user");
  assert_ne!(built(&["user"]), other_root);
}

#[test]
fn a_path_renders_its_names_from_the_root() {
  let path = built(&["user", "a", "b"]);
  assert_eq!(format!("{path}"), "pekko://mysys/user/a/b");
  assert_eq!(path.to_string_without_address(), "/user/a/b");
  assert_eq!(path.elements(), vec!["user", "a", "b"]);
  assert_eq!(path.name(), "b");
  assert_eq!(
    format!("{path:?}"),
    format!("ActorPath {{ root: {:?}, elements: [\"user\", \"a\", \"b\"] }}", path.root())
  );
}

#[test]
fn the_parent_of_a_child_is_the_path_it_was_built_from() {
  let parent = built(&["user", "a"]);
  let child = parent.with_child("b");
  assert_eq!(child.parent(), parent);
  assert_eq!(child.parent().parent(), built(&["user"]));
  assert_eq!(child.root(), parent.root());
  let (above, name) = child.parent_and_name().expect("a child has a parent");
  assert_eq!((above, name), (&parent, "b"));
}

#[test]
fn the_root_is_its_own_parent_and_has_one_empty_element() {
  let root = root();
  assert!(root.is_root());
  assert!(root.parent_and_name().is_none());
  assert_eq!(root.parent(), root);
  assert_eq!(root.elements(), vec![String::new()]);
  assert_eq!(root.name(), "/");
  assert_eq!(format!("{root}"), "pekko://mysys/");
  assert_eq!(root.to_string_without_address(), "/");
  assert_eq!(format!("{root:?}"), format!("ActorPath {{ root: {:?}, elements: [] }}", root.root()));
}

#[test]
fn paths_order_from_the_last_name_as_before() {
  let names: Vec<ActorPath> = ["b", "a", "c"].iter().map(|name| built(&["user", name])).collect();
  let mut sorted = names.clone();
  sorted.sort_by(ActorPath::compare_to);
  let rendered: Vec<String> = sorted.iter().map(ActorPath::to_string_without_address).collect();
  assert_eq!(rendered, ["/user/a", "/user/b", "/user/c"]);
  assert_eq!(built(&["a"]).compare_to(&built(&["user", "a"])), Ordering::Greater);
}
