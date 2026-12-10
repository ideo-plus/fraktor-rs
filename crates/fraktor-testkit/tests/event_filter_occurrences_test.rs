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

use std::panic::catch_unwind;
use std::panic::AssertUnwindSafe;

use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;

use std::slice;
struct SpecHarness {
  spec: FraktorSpec,
}

impl SpecHarness {
  fn new(name: &str) -> Self {
    Self { spec: FraktorSpec::new(name) }
  }
}

impl Drop for SpecHarness {
  fn drop(&mut self) {
    self.spec.terminate();
  }
}

fn run_event_filter_intercept(system_name: &str, filter: &EventFilter, warning_count: usize) {
  let mut harness = SpecHarness::new(system_name);
  let empty = harness.spec.system_mut().actor_of(Props::empty());
  let sender = harness.spec.system().dead_letters();

  filter.intercept(harness.spec.system_mut(), || {
    for index in 0..warning_count {
      empty.tell(index, sender.clone());
    }
  });
}

fn run_spec_intercept(system_name: &str, filter: &EventFilter, warning_count: usize) {
  let mut harness = SpecHarness::new(system_name);
  let empty = harness.spec.system_mut().actor_of(Props::empty());
  let sender = harness.spec.system().dead_letters();

  harness.spec.intercept(filter, |_| {
    for index in 0..warning_count {
      empty.tell(index, sender.clone());
    }
  });
}

fn run_spec_filter_events(system_name: &str, filters: &[EventFilter], warning_count: usize) {
  let mut harness = SpecHarness::new(system_name);
  let empty = harness.spec.system_mut().actor_of(Props::empty());
  let sender = harness.spec.system().dead_letters();

  harness.spec.filter_events(filters, |_| {
    for index in 0..warning_count {
      empty.tell(index, sender.clone());
    }
  });
}

fn assert_all_three_paths_pass(prefix: &str, filter: &EventFilter, warning_count: usize) {
  run_event_filter_intercept(&format!("{prefix}EventFilterIntercept"), filter, warning_count);
  run_spec_intercept(&format!("{prefix}SpecIntercept"), filter, warning_count);
  run_spec_filter_events(&format!("{prefix}SpecFilterEvents"), slice::from_ref(filter), warning_count);
}

fn assert_all_three_paths_panic(prefix: &str, filter: &EventFilter, warning_count: usize) {
  let event_filter_result = catch_unwind(AssertUnwindSafe(|| {
    run_event_filter_intercept(&format!("{prefix}EventFilterIntercept"), filter, warning_count);
  }));
  assert!(
    event_filter_result.is_err(),
    "EventFilter::intercept should panic for {filter:?} with {warning_count} warning(s)"
  );

  let spec_intercept_result = catch_unwind(AssertUnwindSafe(|| {
    run_spec_intercept(&format!("{prefix}SpecIntercept"), filter, warning_count);
  }));
  assert!(
    spec_intercept_result.is_err(),
    "FraktorSpec::intercept should panic for {filter:?} with {warning_count} warning(s)"
  );

  let filter_events_result = catch_unwind(AssertUnwindSafe(|| {
    run_spec_filter_events(&format!("{prefix}SpecFilterEvents"), slice::from_ref(filter), warning_count);
  }));
  assert!(
    filter_events_result.is_err(),
    "FraktorSpec::filter_events should panic for {filter:?} with {warning_count} warning(s)"
  );
}

#[test]
fn default_occurrences_is_usize_max_for_all_constructors() {
  assert_eq!(EventFilter::error().occurrences(), usize::MAX);
  assert_eq!(EventFilter::warning().occurrences(), usize::MAX);
  assert_eq!(EventFilter::info().occurrences(), usize::MAX);
  assert_eq!(EventFilter::typed(core::any::type_name::<&str>()).occurrences(), usize::MAX);
}

#[test]
fn default_intercept_passes_with_zero_matches() {
  let filter = EventFilter::warning();
  assert_all_three_paths_pass("DefaultZero", &filter, 0);
}

#[test]
fn default_intercept_passes_with_multiple_matches() {
  let filter = EventFilter::warning();
  assert_all_three_paths_pass("DefaultMultiple", &filter, 2);
}

#[test]
fn explicit_usize_max_passes_with_zero_and_multiple_matches() {
  let filter = EventFilter::warning().with_occurrences(usize::MAX);
  assert_all_three_paths_pass("ExplicitMaxZero", &filter, 0);
  assert_all_three_paths_pass("ExplicitMaxMultiple", &filter, 2);
}

#[test]
fn explicit_occurrences_one_requires_exact_match() {
  let filter = EventFilter::warning().with_occurrences(1);
  assert_all_three_paths_pass("ExplicitOneMatch", &filter, 1);
  assert_all_three_paths_panic("ExplicitOneZero", &filter, 0);
  assert_all_three_paths_panic("ExplicitOneTwo", &filter, 2);
}

#[test]
fn explicit_occurrences_zero_requires_zero_matches() {
  let filter = EventFilter::warning().with_occurrences(0);
  assert_all_three_paths_pass("ExplicitZeroMatch", &filter, 0);
  assert_all_three_paths_panic("ExplicitZeroOne", &filter, 1);
}

#[test]
fn filter_events_mixes_default_unchecked_and_explicit_count() {
  let filters = [EventFilter::error(), EventFilter::warning().with_occurrences(2)];

  run_spec_filter_events("MixedPassTwoWarnings", &filters, 2);

  let one_warning_result = catch_unwind(AssertUnwindSafe(|| {
    run_spec_filter_events("MixedFailOneWarning", &filters, 1);
  }));
  assert!(
    one_warning_result.is_err(),
    "FraktorSpec::filter_events should panic when explicit occurrences(2) receives 1 warning"
  );

  let three_warnings_result = catch_unwind(AssertUnwindSafe(|| {
    run_spec_filter_events("MixedFailThreeWarnings", &filters, 3);
  }));
  assert!(
    three_warnings_result.is_err(),
    "FraktorSpec::filter_events should panic when explicit occurrences(2) receives 3 warnings"
  );
}
