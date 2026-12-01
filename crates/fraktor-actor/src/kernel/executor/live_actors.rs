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

//! The actor tree of a system, keyed by path and parent path, for
//! thread-safe child lookups and sender-thread selection resolution.

use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::string::ToString;
use alloc::vec::Vec;

use crate::kernel::actor_path::ActorPath;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::sync::LockCell;
use crate::kernel::sync::LockFactory;

/// Distinguishes a cell-backed child from a function reference child in the
/// shared actor tree.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChildKind {
  Cell,
  FunctionRef,
}

struct TreeChild {
  name: String,
  actor: ActorRef,
  kind: ChildKind,
}

#[derive(Default)]
struct ActorTreeState {
  by_path: BTreeMap<String, ActorRef>,
  children: BTreeMap<String, Vec<TreeChild>>,
}

/// The live actors and parent-to-child hierarchy of one system.
///
/// Mirrors the read side of Pekko's `ChildrenContainer` together with path
/// lookup for `ActorSelection`: cell children and function references are
/// tracked under their parent path so `children()`, `child(name)`, and
/// `get_single_child(name)` can be served from a single thread-safe table
/// without borrowing the executor.
pub(crate) struct ActorTree {
  state: LockCell<ActorTreeState>,
}

impl ActorTree {
  pub(crate) fn new(locks: &dyn LockFactory) -> Self {
    Self { state: LockCell::new(locks.new_lock(), ActorTreeState::default()) }
  }

  /// Records a guardian handle in exact path lookup and, when `parent_path`
  /// and `name` are given, as a child entry under its parent so selection
  /// traversal can descend from the root guardian.
  pub(crate) fn insert_guardian(&self, parent_path: Option<&ActorPath>, name: Option<String>, guardian: ActorRef) {
    let full_key = guardian.path().to_string();
    let parent_entry = parent_path.zip(name).map(|(path, label)| (path.to_string(), label));
    let replaced = self.state.with(|state| {
      let replaced = state.by_path.insert(full_key, guardian.clone());
      if let Some((parent_key, label)) = parent_entry {
        state.children.entry(parent_key).or_default().push(TreeChild {
          name: label,
          actor: guardian,
          kind: ChildKind::Cell,
        });
      }
      replaced
    });
    drop(replaced);
  }

  /// Records a cell-backed child under its path and under `parent_path`.
  pub(crate) fn insert_cell(&self, parent_path: &ActorPath, name: String, actor: ActorRef) {
    let full_key = actor.path().to_string();
    let parent_key = parent_path.to_string();
    let replaced = self.state.with(|state| {
      let replaced = state.by_path.insert(full_key, actor.clone());
      state.children.entry(parent_key).or_default().push(TreeChild { name, actor, kind: ChildKind::Cell });
      replaced
    });
    drop(replaced);
  }

  /// Atomically reserves `name` among cell-backed children of `parent_path`
  /// and inserts `actor` into both path lookup and the parent's child list.
  ///
  /// Returns `Err(actor)` without modifying the tree if a cell child with
  /// `name` already exists under `parent_path`.
  pub(crate) fn try_insert_cell(&self, parent_path: &ActorPath, name: String, actor: ActorRef) -> Result<(), ActorRef> {
    let full_key = actor.path().to_string();
    let parent_key = parent_path.to_string();
    let outcome = self.state.with(|state| {
      let list = state.children.entry(parent_key).or_default();
      if list.iter().any(|entry| entry.kind == ChildKind::Cell && entry.name == name) {
        return Err(actor);
      }
      let replaced = state.by_path.insert(full_key, actor.clone());
      list.push(TreeChild { name, actor, kind: ChildKind::Cell });
      Ok(replaced)
    });
    match outcome {
      | Ok(replaced) => {
        drop(replaced);
        Ok(())
      },
      | Err(actor) => Err(actor),
    }
  }

  /// Removes `actor` from exact path lookup when its mailbox closes, keeping
  /// its child name reserved until the parent handles its termination.
  pub(crate) fn remove_from_lookup(&self, actor: &ActorRef) {
    let key = actor.path().to_string();
    let removed = self.state.with(|state| match state.by_path.get(&key) {
      | Some(recorded) if recorded == actor => state.by_path.remove(&key),
      | _ => None,
    });
    drop(removed);
  }

  /// Removes a cell-backed child from both exact path lookup and its parent's
  /// child list.
  pub(crate) fn remove_cell(&self, parent_path: &ActorPath, actor: &ActorRef) {
    let full_key = actor.path().to_string();
    let parent_key = parent_path.to_string();
    let removed = self.state.with(|state| {
      let removed_path = match state.by_path.get(&full_key) {
        | Some(recorded) if recorded == actor => state.by_path.remove(&full_key),
        | _ => None,
      };
      let mut removed_child = None;
      if let Some(list) = state.children.get_mut(&parent_key) {
        if let Some(pos) = list.iter().position(|entry| entry.kind == ChildKind::Cell && &entry.actor == actor) {
          removed_child = Some(list.remove(pos));
        }
        if list.is_empty() {
          state.children.remove(&parent_key);
        }
      }
      (removed_path, removed_child)
    });
    drop(removed);
  }

  /// Records a function reference under `parent_path`.
  pub(crate) fn insert_function_ref(&self, parent_path: &ActorPath, name: String, actor: ActorRef) {
    let parent_key = parent_path.to_string();
    self.state.with(|state| {
      state.children.entry(parent_key).or_default().push(TreeChild { name, actor, kind: ChildKind::FunctionRef });
    });
  }

  /// Removes a function reference from `parent_path`.
  pub(crate) fn remove_function_ref(&self, parent_path: &ActorPath, actor: &ActorRef) {
    let parent_key = parent_path.to_string();
    let removed = self.state.with(|state| {
      let mut removed_child = None;
      if let Some(list) = state.children.get_mut(&parent_key) {
        if let Some(pos) = list.iter().position(|entry| entry.kind == ChildKind::FunctionRef && &entry.actor == actor) {
          removed_child = Some(list.remove(pos));
        }
        if list.is_empty() {
          state.children.remove(&parent_key);
        }
      }
      removed_child
    });
    drop(removed);
  }

  /// Returns the parent of `actor` in this tree, checking exact path lookup
  /// first and falling back to the grandparent's child table (for terminating
  /// cells or function reference parents).
  pub(crate) fn parent_of(&self, actor: &ActorRef) -> Option<ActorRef> {
    let parent_path = actor.path().parent();
    let parent_key = parent_path.to_string();
    let grandparent_key = parent_path.parent().to_string();
    let parent_name = parent_path.name();
    self.state.with(|state| {
      if let Some(parent) = state.by_path.get(&parent_key) {
        return Some(parent.clone());
      }
      state
        .children
        .get(&grandparent_key)
        .and_then(|list| {
          list
            .iter()
            .find(|entry| entry.kind == ChildKind::Cell && entry.name == parent_name)
            .or_else(|| list.iter().find(|entry| entry.kind == ChildKind::FunctionRef && entry.name == parent_name))
        })
        .map(|entry| entry.actor.clone())
    })
  }

  /// Returns the cell child of `parent_path` named `name`, if any.
  pub(crate) fn child_of(&self, parent_path: &ActorPath, name: &str) -> Option<ActorRef> {
    let parent_key = parent_path.to_string();
    self.state.with(|state| {
      state
        .children
        .get(&parent_key)
        .and_then(|list| list.iter().find(|entry| entry.kind == ChildKind::Cell && entry.name == name))
        .map(|entry| entry.actor.clone())
    })
  }

  /// Returns the child of `parent_path` named `name`, matching a cell child
  /// first and falling back to a function reference (Pekko's `getSingleChild`).
  pub(crate) fn get_single_child(&self, parent_path: &ActorPath, name: &str) -> Option<ActorRef> {
    let parent_key = parent_path.to_string();
    self.state.with(|state| {
      state
        .children
        .get(&parent_key)
        .and_then(|list| {
          list
            .iter()
            .find(|entry| entry.kind == ChildKind::Cell && entry.name == name)
            .or_else(|| list.iter().find(|entry| entry.kind == ChildKind::FunctionRef && entry.name == name))
        })
        .map(|entry| entry.actor.clone())
    })
  }

  /// Returns a snapshot of every cell child under `parent_path`, excluding
  /// function references.
  pub(crate) fn children_of(&self, parent_path: &ActorPath) -> Vec<ActorRef> {
    let parent_key = parent_path.to_string();
    self.state.with(|state| {
      state
        .children
        .get(&parent_key)
        .map(|list| {
          list.iter().filter(|entry| entry.kind == ChildKind::Cell).map(|entry| entry.actor.clone()).collect()
        })
        .unwrap_or_default()
    })
  }

  /// Returns whether `parent_path` currently holds a cell child named `name`.
  pub(crate) fn has_child_name(&self, parent_path: &ActorPath, name: &str) -> bool {
    let parent_key = parent_path.to_string();
    self.state.with(|state| {
      state
        .children
        .get(&parent_key)
        .is_some_and(|list| list.iter().any(|entry| entry.kind == ChildKind::Cell && entry.name == name))
    })
  }

  /// Forgets every actor and child record, for a system that terminates.
  pub(crate) fn clear(&self) {
    let cleared = self.state.with(core::mem::take);
    drop(cleared);
  }
}
