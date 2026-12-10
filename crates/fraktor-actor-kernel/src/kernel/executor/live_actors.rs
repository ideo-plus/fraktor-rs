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
use alloc::collections::BTreeSet;
use alloc::string::String;
use alloc::string::ToString;
use alloc::vec::Vec;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_ref::ParentCell;
use crate::kernel::actor::actor_ref::SingleChild;
use crate::kernel::actor::actor_ref::UidSelector;
use crate::kernel::actor::actor_ref::WeakActorRef;
use crate::kernel::sync::LockCell;
use fraktor_actor_port::sync::LockFactory;

#[cfg(test)]
#[path = "live_actors_test.rs"]
mod tests;

/// The smallest size of the `/temp` table at which a registration sweeps it.
use core::mem;
#[cfg(feature = "blocking-api")]
const TEMP_SWEEP_MIN: usize = 64;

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

/// Where the children of one kind under one parent are, by name and by the
/// key of their handle. Each index holds the numbers of the entries, so the
/// first entry in the order of insertion is the smallest number.
#[derive(Default)]
struct KindIndex {
  by_name: BTreeMap<String, BTreeSet<u64>>,
  by_actor: BTreeMap<(u64, u32), BTreeSet<u64>>,
}

impl KindIndex {
  fn insert(&mut self, number: u64, child: &TreeChild) {
    self.by_name.entry(child.name.clone()).or_default().insert(number);
    self.by_actor.entry(child.actor.key()).or_default().insert(number);
  }

  fn remove(&mut self, number: u64, child: &TreeChild) {
    if let Some(numbers) = self.by_name.get_mut(child.name.as_str()) {
      numbers.remove(&number);
      if numbers.is_empty() {
        self.by_name.remove(child.name.as_str());
      }
    }
    let key = child.actor.key();
    if let Some(numbers) = self.by_actor.get_mut(&key) {
      numbers.remove(&number);
      if numbers.is_empty() {
        self.by_actor.remove(&key);
      }
    }
  }

  fn first_named(&self, name: &str) -> Option<u64> {
    self.by_name.get(name).and_then(|numbers| numbers.first().copied())
  }

  fn first_of(&self, actor: &ActorRef) -> Option<u64> {
    self.by_actor.get(&actor.key()).and_then(|numbers| numbers.first().copied())
  }

  fn is_empty(&self) -> bool {
    self.by_actor.is_empty()
  }
}

/// The children under one parent path.
///
/// Pekko's `ChildrenContainer` finds and removes a child in a `TreeMap` by
/// name (`dungeon/ChildrenContainer.scala:120-125`). The tree numbers each
/// entry at insertion, so that the first of the entries sharing a name is the
/// oldest, and finds an entry through the indexes of its kind, so adding,
/// finding and removing one child does not walk its siblings. `children_of`
/// reports the cell children by name, as the `TreeMap` does.
#[derive(Default)]
struct ChildList {
  next: u64,
  entries: BTreeMap<u64, TreeChild>,
  cells: KindIndex,
  functions: KindIndex,
}

impl ChildList {
  fn kind_index_mut(&mut self, kind: ChildKind) -> &mut KindIndex {
    match kind {
      | ChildKind::Cell => &mut self.cells,
      | ChildKind::FunctionRef => &mut self.functions,
    }
  }

  fn kind_index(&self, kind: ChildKind) -> &KindIndex {
    match kind {
      | ChildKind::Cell => &self.cells,
      | ChildKind::FunctionRef => &self.functions,
    }
  }

  /// Adds `child` after every entry already in the list.
  fn push(&mut self, child: TreeChild) {
    let number = self.next;
    self.next += 1;
    self.kind_index_mut(child.kind).insert(number, &child);
    self.entries.insert(number, child);
  }

  /// Returns the first entry of `kind` named `name`.
  fn first_named(&self, kind: ChildKind, name: &str) -> Option<&TreeChild> {
    self.kind_index(kind).first_named(name).and_then(|number| self.entries.get(&number))
  }

  /// Returns whether an entry of `kind` is named `name`.
  fn has_named(&self, kind: ChildKind, name: &str) -> bool {
    self.kind_index(kind).first_named(name).is_some()
  }

  /// Takes out the first entry of `kind` whose handle is `actor`.
  fn remove(&mut self, kind: ChildKind, actor: &ActorRef) -> Option<TreeChild> {
    let number = self.kind_index(kind).first_of(actor)?;
    let child = self.entries.remove(&number)?;
    self.kind_index_mut(kind).remove(number, &child);
    Some(child)
  }

  /// Returns the cell children by name, as Pekko's `TreeMap` keyed by name
  /// walks them (`dungeon/ChildrenContainer.scala:120, 134-138`); entries
  /// that share a name keep the order they were inserted in.
  fn cells(&self) -> impl Iterator<Item = &TreeChild> {
    self.cells.by_name.values().flatten().filter_map(|number| self.entries.get(number))
  }

  /// Returns whether `actor` is an entry of the list.
  fn contains(&self, actor: &ActorRef) -> bool {
    self.cells.first_of(actor).is_some() || self.functions.first_of(actor).is_some()
  }

  /// Returns whether a cell child is in the list.
  fn has_cells(&self) -> bool {
    !self.cells.is_empty()
  }

  fn is_empty(&self) -> bool {
    self.entries.is_empty()
  }
}

#[derive(Default)]
struct ActorTreeState {
  by_path: BTreeMap<String, ActorRef>,
  children: BTreeMap<String, ChildList>,
  /// The temporary actors under `/temp`, by name, as the children of
  /// Pekko's `VirtualPathContainer` (`ActorRef.scala:735-805`). Held weakly:
  /// a reply address that no handle reaches any more can take no reply.
  temp_children: BTreeMap<String, WeakActorRef>,
  /// The size of `temp_children` at which a registration sweeps it next.
  #[cfg(feature = "blocking-api")]
  temp_sweep_at: usize,
}

impl ActorTreeState {
  /// Returns whether `actor` is the incarnation recorded at its path, either
  /// in exact path lookup or, once its mailbox closed while it terminates, in
  /// its parent's child list.
  fn is_current(&self, actor: &ActorRef) -> bool {
    let path = actor.path();
    if self.by_path.get(&path.to_string()).is_some_and(|recorded| recorded == actor) {
      return true;
    }
    self.children.get(&path.parent().to_string()).is_some_and(|list| list.contains(actor))
  }

  /// Takes out the temporary actors that no handle reaches any more, once
  /// the table has grown to twice its size after the last sweep, so that a
  /// registration costs amortized constant time.
  #[cfg(feature = "blocking-api")]
  fn release_gone_temp_actors(&mut self) -> Vec<WeakActorRef> {
    if self.temp_children.len() < self.temp_sweep_at {
      return Vec::new();
    }
    let gone: Vec<String> =
      self.temp_children.iter().filter(|(_, weak)| weak.is_gone()).map(|(name, _)| name.clone()).collect();
    let released = gone.iter().filter_map(|name| self.temp_children.remove(name)).collect();
    self.temp_sweep_at = (self.temp_children.len() * 2).max(TEMP_SWEEP_MIN);
    released
  }

  /// Takes out the first entry of `kind` whose handle is `actor` under
  /// `parent_key`, and forgets the parent once it has no entry left.
  fn remove_child(&mut self, parent_key: &str, kind: ChildKind, actor: &ActorRef) -> Option<TreeChild> {
    let list = self.children.get_mut(parent_key)?;
    let removed = list.remove(kind, actor);
    if list.is_empty() {
      self.children.remove(parent_key);
    }
    removed
  }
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
    Self { state: LockCell::new(locks.new_lock(), "ActorTree::state", ActorTreeState::default()) }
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
      if list.has_named(ChildKind::Cell, &name) {
        return Err(actor);
      }
      list.push(TreeChild { name, actor: actor.clone(), kind: ChildKind::Cell });
      Ok(state.by_path.insert(full_key, actor))
    });
    match outcome {
      | Ok(replaced) => {
        drop(replaced);
        Ok(())
      },
      | Err(actor) => Err(actor),
    }
  }

  /// Registers `actor` as the temporary actor `name` under `/temp`, and
  /// forgets the ones that no handle reaches any more.
  ///
  /// Mirrors `LocalActorRefProvider.registerTempActor`
  /// (`ActorRefProvider.scala:610-613`). [`TempActorRegistration`] is the
  /// only caller.
  ///
  /// [`TempActorRegistration`]: crate::kernel::executor::TempActorRegistration
  #[cfg(feature = "blocking-api")]
  pub(crate) fn register_temp_actor(&self, name: String, actor: WeakActorRef) {
    let released = self.state.with(|state| {
      let mut released = state.release_gone_temp_actors();
      released.extend(state.temp_children.insert(name, actor));
      released
    });
    drop(released);
  }

  /// Forgets the temporary actor `name` under `/temp` while it is `actor`.
  ///
  /// Mirrors `LocalActorRefProvider.unregisterTempActor`
  /// (`ActorRefProvider.scala:615-618`).
  #[cfg(feature = "blocking-api")]
  pub(crate) fn unregister_temp_actor(&self, name: &str, actor: &WeakActorRef) {
    let removed = self.state.with(|state| match state.temp_children.get(name) {
      | Some(registered) if registered.same_actor(actor) => state.temp_children.remove(name),
      | _ => None,
    });
    drop(removed);
  }

  /// Returns the temporary actor `name` under `/temp`, if it is registered
  /// and some handle still reaches it.
  ///
  /// Mirrors `VirtualPathContainer.getChild(name)` (`ActorRef.scala:805`):
  /// the name is matched as it is, without splitting a `#uid` off.
  pub(crate) fn temp_actor(&self, name: &str) -> Option<ActorRef> {
    let weak = self.state.with(|state| state.temp_children.get(name).cloned())?;
    weak.upgrade()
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
      let removed_child = state.remove_child(&parent_key, ChildKind::Cell, actor);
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
    let removed = self.state.with(|state| state.remove_child(&parent_key, ChildKind::FunctionRef, actor));
    drop(removed);
  }

  /// Returns the parent of `actor` in this tree, checking exact path lookup
  /// first and falling back to the grandparent's child table (for terminating
  /// cells or function reference parents).
  ///
  /// Mirrors `InternalActorRef.getParent`, which a stopped actor still
  /// answers with the parent that created it (`ActorRef.scala:387`): the
  /// handle found at the parent's path is the parent only when it is the
  /// one `actor` records as its creator, so a stopped `actor` whose parent
  /// was replaced has none here. A handle that records no creator, as the
  /// guardians and dead letters, has the one at the parent's path while it
  /// is the incarnation the tree records.
  pub(crate) fn parent_of(&self, actor: &ActorRef) -> Option<ActorRef> {
    let parent_path = actor.path().parent();
    let parent_key = parent_path.to_string();
    let grandparent_key = parent_path.parent().to_string();
    let parent_name = parent_path.name();
    self.state.with(|state| {
      let parent = match state.by_path.get(&parent_key) {
        | Some(parent) => Some(parent.clone()),
        | None => state
          .children
          .get(&grandparent_key)
          .and_then(|list| single_child(list, parent_name))
          .map(|entry| entry.actor.clone()),
      };
      parent.filter(|parent| match actor.parent_key() {
        | Some(creator) => parent.key() == creator,
        | None => state.is_current(actor),
      })
    })
  }

  /// Returns the cell child of `parent_path` named `name`, if any.
  pub(crate) fn child_of(&self, parent_path: &ActorPath, name: &str) -> Option<ActorRef> {
    let parent_key = parent_path.to_string();
    self.state.with(|state| {
      state
        .children
        .get(&parent_key)
        .and_then(|list| list.first_named(ChildKind::Cell, name))
        .map(|entry| entry.actor.clone())
    })
  }

  /// Returns the child of `parent` named `name` that `requested` admits,
  /// matching a cell child first and falling back to a function reference.
  ///
  /// Mirrors `Children.getSingleChild` on the cell of `parent`
  /// (`dungeon/Children.scala:230-243`): an undefined uid admits any
  /// incarnation, and a `parent` that is no longer the incarnation the tree
  /// records at its path has no children, as a terminated cell has none.
  /// [`SingleChild::pick_from`] makes the decision.
  pub(crate) fn get_single_child(&self, parent: &ActorRef, name: &str, requested: UidSelector) -> Option<ActorRef> {
    self.state.with(|state| {
      let parent_cell = ParentCell::from_current(state.is_current(parent));
      let list = state.children.get(&parent.path().to_string());
      let cell = list.and_then(|list| list.first_named(ChildKind::Cell, name));
      let function_ref = list.and_then(|list| list.first_named(ChildKind::FunctionRef, name));
      let picked = SingleChild::pick_from(
        parent_cell,
        cell.map(|entry| entry.actor.actor_uid()),
        function_ref.map(|entry| entry.actor.actor_uid()),
        requested,
      );
      match picked {
        | SingleChild::Cell => cell,
        | SingleChild::FunctionRef => function_ref,
        | SingleChild::Nobody => None,
      }
      .map(|entry| entry.actor.clone())
    })
  }

  /// Returns a snapshot of every cell child of `parent`, by name, or nothing
  /// when `parent` is no longer the incarnation the tree records at its path.
  pub(crate) fn current_children_of(&self, parent: &ActorRef) -> Vec<ActorRef> {
    self.state.with(|state| {
      if !ParentCell::from_current(state.is_current(parent)).sees_children() {
        return Vec::new();
      }
      state
        .children
        .get(&parent.path().to_string())
        .map(|list| list.cells().map(|entry| entry.actor.clone()).collect())
        .unwrap_or_default()
    })
  }

  /// Returns a snapshot of every cell child under `parent_path`, by name,
  /// excluding function references.
  pub(crate) fn children_of(&self, parent_path: &ActorPath) -> Vec<ActorRef> {
    let parent_key = parent_path.to_string();
    self.state.with(|state| {
      state
        .children
        .get(&parent_key)
        .map(|list| list.cells().map(|entry| entry.actor.clone()).collect())
        .unwrap_or_default()
    })
  }

  /// Returns whether `parent_path` holds a cell child, without taking a
  /// snapshot of them.
  pub(crate) fn has_cell_children(&self, parent_path: &ActorPath) -> bool {
    let parent_key = parent_path.to_string();
    self.state.with(|state| state.children.get(&parent_key).is_some_and(ChildList::has_cells))
  }

  /// Returns whether `parent_path` currently holds a cell child named `name`.
  pub(crate) fn has_child_name(&self, parent_path: &ActorPath, name: &str) -> bool {
    let parent_key = parent_path.to_string();
    self.state.with(|state| state.children.get(&parent_key).is_some_and(|list| list.has_named(ChildKind::Cell, name)))
  }

  /// Forgets every actor and child record, for a system that terminates.
  pub(crate) fn clear(&self) {
    let cleared = self.state.with(mem::take);
    drop(cleared);
  }
}

/// Returns the child of `list` named `name`: the first cell child, or else
/// the first function reference.
fn single_child<'a>(list: &'a ChildList, name: &str) -> Option<&'a TreeChild> {
  list.first_named(ChildKind::Cell, name).or_else(|| list.first_named(ChildKind::FunctionRef, name))
}
