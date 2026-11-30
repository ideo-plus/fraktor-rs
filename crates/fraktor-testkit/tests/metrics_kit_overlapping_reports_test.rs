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

// Rust regression tests for overlapping MetricsKit reports (#531).

use std::{
  any::Any,
  io::{self, Write},
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{mpsc, Arc},
  thread,
  time::{Duration, Instant},
};

use fraktor_testkit::metrics_kit::{AveragingGauge, MetricKey, MetricsError, MetricsKit, MetricsKitSettings};

const DEADLINE: Duration = Duration::from_secs(10);

enum FlushResult {
  Success,
  Failure,
  Panic,
}

struct Flush {
  text: String,
  release: mpsc::Sender<FlushResult>,
}

impl Flush {
  fn finish(self, result: FlushResult) {
    self.release.send(result).expect("release the writer");
  }
}

struct Writer {
  bytes: Vec<u8>,
  flushing: mpsc::Sender<Flush>,
}

impl Write for Writer {
  fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
    self.bytes.extend_from_slice(bytes);
    Ok(bytes.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    let (release, result) = mpsc::channel();
    let text = String::from_utf8(std::mem::take(&mut self.bytes)).expect("UTF-8 output");
    self.flushing.send(Flush { text, release }).expect("observe the writer");
    match result.recv_timeout(DEADLINE).expect("test releases the writer") {
      | FlushResult::Success => Ok(()),
      | FlushResult::Failure => Err(io::Error::new(io::ErrorKind::BrokenPipe, "injected flush failure")),
      | FlushResult::Panic => panic!("injected writer panic"),
    }
  }
}

struct Reports {
  kit: Arc<MetricsKit>,
  flushing: mpsc::Receiver<Flush>,
}

impl Reports {
  fn new() -> Self {
    let (sender, flushing) = mpsc::channel();
    let writer = Writer { bytes: Vec::new(), flushing: sender };
    let kit = Arc::new(MetricsKit::with_output(MetricsKitSettings::default(), Box::new(writer)));
    Self { kit, flushing }
  }

  fn average(&self, name: &str) -> AveragingGauge {
    self.kit.average_gauge(&MetricKey::from_string(name)).expect("average gauge")
  }

  fn start(&self) -> mpsc::Receiver<thread::Result<()>> {
    let kit = Arc::clone(&self.kit);
    let (done, result) = mpsc::channel();
    thread::spawn(move || {
      let result = catch_unwind(AssertUnwindSafe(|| kit.report_and_clear_metrics()));
      let _ = done.send(result);
    });
    result
  }

  fn next_flush(&self) -> Flush {
    self.flushing.recv_timeout(DEADLINE).expect("writer reached flush")
  }

  fn wait_until_taken(&self, key: &str) {
    let started = Instant::now();
    while self.kit.registered_metrics().contains_key(key) {
      assert!(started.elapsed() < DEADLINE, "waiting for the second report to take {key}");
      thread::yield_now();
    }
  }
}

fn finished(report: mpsc::Receiver<thread::Result<()>>) {
  report.recv_timeout(DEADLINE).expect("report returned").expect("report did not panic");
}

fn panic_text(error: &(dyn Any + Send)) -> &str {
  error.downcast_ref::<String>().map(String::as_str).or_else(|| error.downcast_ref::<&str>().copied()).unwrap_or("")
}

fn average_in(text: &str, name: &str) -> Option<f64> {
  text
    .lines()
    .map(str::trim)
    .zip(text.lines().map(str::trim).skip(1))
    .filter(|(key, _)| *key == name)
    .find_map(|(_, value)| value.strip_prefix("avg = "))
    .map(|value| value.parse().expect("reported average"))
}

#[test]
fn earlier_success_invalidates_waiting_report_lookup_but_keeps_its_snapshot() {
  let reports = Reports::new();
  let first = reports.average("first");
  first.add(11);
  let first_done = reports.start();
  let first_flush = reports.next_flush();

  let second = reports.average("second");
  second.add(11);
  reports.average("second-only").add(44);
  let second_done = reports.start();
  reports.wait_until_taken("second");
  let first_again = reports.average("first");
  let second_again = reports.average("second");
  first_again.add(33);
  second_again.add(33);
  let visible_while_waiting = reports.kit.registered_metrics();
  let while_waiting = (first.value(), first_again.value(), second.value(), second_again.value());
  reports.average("current-only").add(55);

  assert_eq!(average_in(&first_flush.text, "first"), Some(11.0));
  first_flush.finish(FlushResult::Success);
  let second_flush = reports.next_flush();
  finished(first_done);
  assert!(reports.kit.registered_metrics().is_empty());
  let replacement = reports.average("second");
  assert!(replacement.value().is_nan(), "the successful clear invalidates the second report's lookup");
  replacement.add(77);
  let reported_second = average_in(&second_flush.text, "second");
  assert_eq!(average_in(&second_flush.text, "second-only"), Some(44.0));
  assert_eq!(average_in(&second_flush.text, "first"), None);
  assert_eq!(average_in(&second_flush.text, "current-only"), None);
  second_flush.finish(FlushResult::Failure);
  finished(second_done);
  let registered = reports.kit.registered_metrics();
  assert_eq!(registered.keys().map(String::as_str).collect::<Vec<_>>(), ["second", "second-only"]);
  assert_eq!(reports.average("second").value(), 77.0);
  assert_eq!(reports.average("second-only").value(), 44.0);

  assert_eq!(while_waiting, (22.0, 22.0, 22.0, 22.0), "both reports publish while waiting for output");
  assert!(visible_while_waiting.is_empty(), "lookup adds no metric to the current registry");
  assert_eq!(reported_second, Some(22.0), "the second report reads its retained gauge before write");
  assert_eq!(second.value(), 22.0, "the replacement uses independent state");
}

#[test]
fn earlier_failure_leaves_the_later_reports_lookup_available() {
  let reports = Reports::new();
  reports.average("first").add(11);
  let first_done = reports.start();
  let first_flush = reports.next_flush();

  let second = reports.average("second");
  second.add(11);
  let second_done = reports.start();
  reports.wait_until_taken("second");
  first_flush.finish(FlushResult::Failure);
  let second_flush = reports.next_flush();
  finished(first_done);

  assert_eq!(reports.average("first").value(), 11.0);
  let second_again = reports.average("second");
  second_again.add(33);
  let during = (second.value(), second_again.value());
  assert_eq!(average_in(&second_flush.text, "first"), None);
  assert_eq!(average_in(&second_flush.text, "second"), Some(11.0));
  second_flush.finish(FlushResult::Failure);
  finished(second_done);
  let restored = reports.average("second").value();

  assert_eq!(during, (22.0, 22.0), "earlier failure leaves the second report's lookup available");
  assert_eq!(restored, 22.0);
}

#[test]
fn explicit_clear_invalidates_overlapping_lookups_but_both_failures_can_restore() {
  let reports = Reports::new();
  let first = reports.average("first");
  first.add(11);
  reports.average("first-only").add(22);
  let first_done = reports.start();
  let first_flush = reports.next_flush();

  let second = reports.average("second");
  second.add(44);
  reports.average("second-only").add(55);
  let second_done = reports.start();
  reports.wait_until_taken("second");
  reports.average("current-only").add(99);
  reports.kit.clear_metrics();
  assert!(reports.kit.registered_metrics().is_empty());
  let new_first = reports.average("first");
  let new_second = reports.average("second");
  assert!(new_first.value().is_nan() && new_second.value().is_nan());
  new_first.add(33);
  new_second.add(66);

  first_flush.finish(FlushResult::Failure);
  let second_flush = reports.next_flush();
  finished(first_done);
  assert_eq!(average_in(&second_flush.text, "second"), Some(44.0));
  assert_eq!(average_in(&second_flush.text, "first"), None);
  second_flush.finish(FlushResult::Failure);
  finished(second_done);

  assert_eq!((first.value(), second.value()), (11.0, 44.0));
  assert_eq!(reports.average("first").value(), 33.0);
  assert_eq!(reports.average("first-only").value(), 22.0);
  assert_eq!(reports.average("second").value(), 66.0);
  assert_eq!(reports.average("second-only").value(), 55.0);
}

#[test]
fn a_newer_different_kind_does_not_expose_an_older_average_gauge() {
  let reports = Reports::new();
  let base = MetricKey::from_string("same");
  let key = base.child("hdr-histogram");
  let original = reports.kit.average_gauge(&key).expect("original gauge");
  original.add(11);
  let first_done = reports.start();
  let first_flush = reports.next_flush();

  let histogram = reports.kit.hdr_histogram(&base, 100, 2, "ms").expect("register a different metric kind");
  histogram.update(42).expect("record a histogram value");
  assert!(matches!(reports.kit.average_gauge(&key), Err(MetricsError::KindConflict { .. })));
  let second_done = reports.start();
  reports.wait_until_taken(key.as_str());

  let replacement = reports.kit.average_gauge(&key).expect("replacement gauge");
  assert!(replacement.value().is_nan(), "the newer histogram blocks lookup of the older average");
  replacement.add(33);
  first_flush.finish(FlushResult::Failure);
  let second_flush = reports.next_flush();
  finished(first_done);
  assert!(second_flush.text.lines().any(|line| line.trim() == key.as_str()));
  assert_eq!(average_in(&second_flush.text, key.as_str()), None);
  second_flush.finish(FlushResult::Failure);
  finished(second_done);

  assert_eq!(original.value(), 11.0);
  assert_eq!(reports.kit.average_gauge(&key).expect("restored gauge").value(), 33.0);
}

#[test]
fn a_structured_key_and_its_flattened_spelling_stay_independent_during_a_failed_report() {
  let reports = Reports::new();
  let structured_key = MetricKey::from_string("a").child("b");
  let flattened_key = MetricKey::from_string("a.b");
  assert_eq!((structured_key.as_str(), flattened_key.as_str()), ("a.b", "a-b"));
  let gauge = |key| reports.kit.average_gauge(key).expect("average gauge");

  let structured = gauge(&structured_key);
  let flattened = gauge(&flattened_key);
  structured.add(11);
  flattened.add(33);
  assert_eq!((structured.value(), flattened.value()), (11.0, 33.0), "the keys are independent outside a report");
  reports.kit.clear_metrics();

  let structured = gauge(&structured_key);
  structured.add(11);
  let done = reports.start();
  let flush = reports.next_flush();
  let structured_again = gauge(&structured_key);
  structured_again.add(33);
  let flattened = gauge(&flattened_key);
  flattened.add(55);
  let during = (structured.value(), structured_again.value(), flattened.value());

  assert_eq!(average_in(&flush.text, structured_key.as_str()), Some(11.0));
  assert_eq!(average_in(&flush.text, flattened_key.as_str()), None);
  flush.finish(FlushResult::Failure);
  finished(done);

  let keys: Vec<_> = reports.kit.registered_metrics().into_keys().collect();
  assert_eq!(
    (during, keys),
    ((22.0, 22.0, 55.0), vec!["a-b".to_owned(), "a.b".to_owned()]),
    "the exact lookup shares its gauge, and the distinct key registers and survives restoration"
  );
  assert_eq!((gauge(&structured_key).value(), gauge(&flattened_key).value()), (22.0, 55.0));
}

#[test]
fn a_later_report_with_a_distinct_key_does_not_hide_an_earlier_exact_match() {
  let reports = Reports::new();
  let structured_key = MetricKey::from_string("a").child("b");
  let flattened_key = MetricKey::from_string("a.b");
  let gauge = |key| reports.kit.average_gauge(key).expect("average gauge");
  let earlier = gauge(&flattened_key);
  earlier.add(11);
  let first_done = reports.start();
  let first_flush = reports.next_flush();

  let later = gauge(&structured_key);
  later.add(55);
  let second_done = reports.start();
  reports.wait_until_taken(structured_key.as_str());
  let earlier_again = gauge(&flattened_key);
  earlier_again.add(33);
  let during = (earlier.value(), earlier_again.value(), later.value());
  let registered_while_waiting = reports.kit.registered_metrics();

  assert_eq!(average_in(&first_flush.text, flattened_key.as_str()), Some(11.0));
  assert_eq!(average_in(&first_flush.text, structured_key.as_str()), None);
  first_flush.finish(FlushResult::Failure);
  let second_flush = reports.next_flush();
  finished(first_done);
  let second_value = average_in(&second_flush.text, structured_key.as_str());
  assert_eq!(average_in(&second_flush.text, flattened_key.as_str()), None);
  second_flush.finish(FlushResult::Failure);
  finished(second_done);

  assert_eq!(during, (22.0, 22.0, 55.0), "the later key does not shadow the earlier exact match");
  assert!(registered_while_waiting.is_empty(), "lookup adds no current registration");
  assert_eq!(second_value, Some(55.0));
  assert_eq!((gauge(&flattened_key).value(), gauge(&structured_key).value()), (22.0, 55.0));
}

#[test]
fn writer_unwind_and_waiting_report_poison_drop_their_lookups() {
  let reports = Reports::new();
  let first = reports.average("first");
  first.add(11);
  let first_done = reports.start();
  let first_flush = reports.next_flush();

  let waiting = reports.average("waiting");
  waiting.add(22);
  let waiting_done = reports.start();
  reports.wait_until_taken("waiting");

  first_flush.finish(FlushResult::Panic);
  let writer_panic = first_done.recv_timeout(DEADLINE).expect("writer unwind").expect_err("writer panicked");
  assert_eq!(panic_text(&*writer_panic), "injected writer panic");
  let poison = waiting_done.recv_timeout(DEADLINE).expect("waiting report unwind").expect_err("output is poisoned");
  assert!(panic_text(&*poison).contains("PoisonError"), "{}", panic_text(&*poison));
  assert!(reports.kit.registered_metrics().is_empty());
  assert!(reports.average("first").value().is_nan());
  assert!(reports.average("waiting").value().is_nan());
  assert_eq!((first.value(), waiting.value()), (11.0, 22.0));
}
