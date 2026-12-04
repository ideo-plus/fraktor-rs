// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::boxed::Box;
use std::{cell::Cell, rc::Rc};

mod channel_boundary;
#[allow(dead_code)] // The native controls additionally call the wrapping assertion.
mod checks;
mod condvar_signal;
mod critical;
mod mbt_support_test;
mod sender_thread_trampoline;
mod std_execution_host;
mod std_lock_factory;
mod unwind_catcher;

pub(crate) use channel_boundary::ChannelBoundary;
use condvar_signal::CondvarSignal;
pub(crate) use mbt_support_test::{
  assert_all_rejected, assert_rejects_mutants, assert_rejects_run_mutants, pick_bool, pick_enum, pick_i64, pick_value,
  rejected_as_named, replay_mbt, run_mbt, run_mbt_with_step, ModelEntry, RunMutant, TraceMutant,
};
pub(crate) use sender_thread_trampoline::SenderThreadTrampoline;
pub(crate) use std_lock_factory::StdLockFactory;
pub(crate) use unwind_catcher::UnwindCatcher;

use self::critical::{assert_critical_section, Use};
use super::id_allocator::{tests::with_read_probe, IdAllocator};

#[test]
fn actor_ids_use_the_checked_allocator() {
  assert_critical_section(Use::ActorId, IdAllocator::new, IdAllocator::next, IdAllocator::current_value);
}

#[test]
fn spawn_names_use_the_checked_allocator() {
  assert_critical_section(Use::SpawnName, IdAllocator::new, IdAllocator::next, IdAllocator::current_value);
}

#[test]
fn list_ids_use_the_checked_allocator_with_the_existing_panic_text() {
  assert_critical_section(Use::ListId, IdAllocator::new, IdAllocator::next_list, IdAllocator::current_value);
}

#[test]
fn read_probe_observes_the_selected_counter_only() {
  let selected = IdAllocator::new(10);
  let other = IdAllocator::new(20);
  let observed = Rc::new(Cell::new(None));
  let read = Rc::clone(&observed);
  let value = with_read_probe(&selected, Box::new(move |old| read.set(Some(old))), || {
    assert_eq!(other.next(), 20);
    assert_eq!(selected.current_value(), 10);
    assert_eq!(observed.get(), None);
    selected.next()
  });
  assert_eq!(value, 10);
  assert_eq!(observed.get(), Some(10));
  assert_eq!(selected.current_value(), 11);
}
