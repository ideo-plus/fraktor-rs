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

//! The registry of metrics and its reporters.

use core::time::Duration;
use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::io;
use std::io::Write;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

use crate::metrics_kit::{
  console_reporter::{ReportErrorSource, ReportFailure},
  AveragingGauge, ConsoleReporter, FileDescriptorMetricSet, HdrHistogram, Metric, MetricKey, MetricsError,
  MetricsKitSettings, MetricsReporterKind,
};

#[cfg(test)]
#[path = "metrics_kit_value_test.rs"]
mod tests;

/// Where the scheduled report thread is in its life.
enum ReporterThreadState {
  /// The thread is running; the handle is taken out only to join it.
  Running(Option<JoinHandle<()>>),
  /// One caller is joining the thread; other callers wait for `Finished`.
  Joining,
  /// There is no thread, or the thread has been joined.
  Finished,
}

/// The snapshot of a report-and-clear, published for lookups while the
/// report is in flight.
struct ReportCandidate {
  snapshot: Arc<BTreeMap<String, Metric>>,
}

/// The registration state: the current metrics and the in-flight report
/// snapshots that [`MetricsKit::average_gauge`] may use.
struct RegistryState {
  metrics: BTreeMap<String, Metric>,
  candidates: Vec<ReportCandidate>,
}

/// The state a [`MetricsKit`] and its scheduled report thread share.
struct MetricsKitShared {
  registry: Mutex<RegistryState>,
  output: Mutex<Box<dyn Write + Send>>,
  console_reporter: Option<ConsoleReporter>,
  scheduled_report_interval: Duration,
  stop_requested: Mutex<bool>,
  stop_condvar: Condvar,
  reporter_thread: Mutex<ReporterThreadState>,
  reporter_thread_changed: Condvar,
}

impl MetricsKitShared {
  /// Prints the registered metrics once, if a reporter is running.
  /// Without a reporter, printing nothing counts as success.
  fn report_once(&self) -> Result<(), ReportFailure> {
    let snapshot = self.registry.lock().expect("registry lock").metrics.clone();
    self.report_snapshot(&snapshot)
  }

  /// Prints `snapshot` once, if a reporter is running. Without a
  /// reporter, printing nothing counts as success.
  fn report_snapshot(&self, snapshot: &BTreeMap<String, Metric>) -> Result<(), ReportFailure> {
    let Some(reporter) = &self.console_reporter else {
      return Ok(());
    };
    let mut output = self.output.lock().expect("output lock");
    reporter.report_classified(snapshot, &mut *output)
  }

  /// Takes the registered metrics out of the registry and publishes the
  /// snapshot for [`MetricsKit::average_gauge`] until the report ends.
  /// Metrics registered after the take stay registered.
  fn take_metrics_for_report(&self) -> Arc<BTreeMap<String, Metric>> {
    let mut state = self.registry.lock().expect("registry lock");
    let snapshot = Arc::new(std::mem::take(&mut state.metrics));
    state.candidates.push(ReportCandidate { snapshot: Arc::clone(&snapshot) });
    snapshot
  }

  /// Puts back metrics taken out for a failed report, except keys that
  /// were registered again in the meantime, and removes only that
  /// report's candidate.
  fn fail_report(&self, snapshot: &Arc<BTreeMap<String, Metric>>) {
    let mut state = self.registry.lock().expect("registry lock");
    for (key, metric) in snapshot.iter() {
      state.metrics.entry(key.clone()).or_insert_with(|| metric.clone());
    }
    Self::remove_candidate(&mut state, snapshot);
  }

  /// Removes every current metric and every candidate published so far.
  fn clear_metrics(&self) {
    let mut state = self.registry.lock().expect("registry lock");
    state.metrics.clear();
    state.candidates.clear();
  }

  /// Removes `snapshot` from the published candidates.
  fn discard_candidate(&self, snapshot: &Arc<BTreeMap<String, Metric>>) {
    let mut state = self.registry.lock().expect("registry lock");
    Self::remove_candidate(&mut state, snapshot);
  }

  /// Removes `snapshot` from `state` without touching the current metrics.
  fn remove_candidate(state: &mut RegistryState, snapshot: &Arc<BTreeMap<String, Metric>>) {
    state.candidates.retain(|candidate| !Arc::ptr_eq(&candidate.snapshot, snapshot));
  }

  /// Stops the scheduled report thread, if any. Every caller waits until
  /// the thread has ended; calls after that do nothing. A started
  /// reporter prints one final report before its thread ends. A report
  /// the thread had already started when the stop was requested can
  /// still finish before this returns, so the boundary of the guarantee
  /// is this method returning, not the stop being requested.
  fn stop_reporter_thread(&self) {
    {
      let mut stop_requested = self.stop_requested.lock().expect("stop lock");
      *stop_requested = true;
    }
    self.stop_condvar.notify_all();
    let mut state = self.reporter_thread.lock().expect("reporter thread lock");
    // syn-check: allow(tests-location) -- Observe the waiter's return before it drops the state lock.
    #[cfg(test)]
    let _join_wait = tests::observe_join_wait(&state);
    loop {
      match &mut *state {
        | ReporterThreadState::Finished => return,
        | ReporterThreadState::Joining => {
          state = self.reporter_thread_changed.wait(state).expect("reporter thread condvar");
        },
        | ReporterThreadState::Running(handle) => {
          let handle = handle.take().expect("a running reporter thread has its handle");
          *state = ReporterThreadState::Joining;
          drop(state);
          // syn-check: allow(tests-location) -- Observe join ownership before blocking on the handle.
          #[cfg(test)]
          tests::observe_shutdown(tests::ShutdownEvent::StartedJoin);
          drop(handle.join());
          let mut state = self.reporter_thread.lock().expect("reporter thread lock");
          *state = ReporterThreadState::Finished;
          self.reporter_thread_changed.notify_all();
          return;
        },
      }
    }
  }
}

/// Removes a report's lookup candidate when the report unwinds before
/// its outcome is known, such as when the writer panics or the output
/// lock is poisoned.
struct ReportLookup<'a> {
  shared: &'a MetricsKitShared,
  snapshot: Arc<BTreeMap<String, Metric>>,
  finished: bool,
}

impl ReportLookup<'_> {
  /// Finishes the report successfully: clears the current metrics and
  /// every candidate published so far.
  fn succeeded(mut self) {
    self.shared.clear_metrics();
    self.finished = true;
  }

  /// Finishes the report after a failure: restores its metrics except
  /// keys registered again, and removes only its own candidate.
  fn failed(mut self) {
    self.shared.fail_report(&self.snapshot);
    self.finished = true;
  }
}

impl Drop for ReportLookup<'_> {
  fn drop(&mut self) {
    if !self.finished {
      self.shared.discard_candidate(&self.snapshot);
    }
  }
}

/// The kind name of a registered metric, for conflict errors.
fn kind_name(metric: &Metric) -> &'static str {
  match metric {
    | Metric::AveragingGauge(_) => "AveragingGauge",
    | Metric::HdrHistogram(_) => "HdrHistogram",
    | Metric::KnownOpsInTimespanTimer(_) => "KnownOpsInTimespanTimer",
    | Metric::FileDescriptorGauge(_) => "FileDescriptorGauge",
  }
}

/// The error of asking `key` for another kind than the registered one.
fn kind_conflict(key: &MetricKey, existing: &Metric, candidate: &Metric, requested: &'static str) -> MetricsError {
  debug_assert_eq!(kind_name(candidate), requested);
  MetricsError::KindConflict { key: key.as_str().to_owned(), existing: kind_name(existing), requested }
}

/// Stops its timer when dropped, on a normal return and on a panic alike.
struct StopOnDrop<'a> {
  timer: &'a crate::metrics_kit::KnownOpsInTimespanTimer,
}

impl Drop for StopOnDrop<'_> {
  fn drop(&mut self) {
    self.timer.stop();
  }
}

/// Registers metrics under keys and reports them.
///
/// The output lock contract has two parts.
///
/// The first part: a thread that holds the writer's lock must release
/// it before calling [`MetricsKit::shutdown_metrics`], dropping the
/// kit, [`MetricsKit::report_metrics`] or
/// [`MetricsKit::report_and_clear_metrics`]. The writer's lock is the
/// `StdoutLock` of the standard output for [`MetricsKit::new`], and for
/// [`MetricsKit::with_output`] it is the lock the given writer takes
/// inside its `write` or its `flush`, such as the lock of a shared
/// buffer; a report takes that lock on each `write` and on the `flush`
/// at the end of the report, and some writers take a lock only in
/// `flush`. Holding the writer's lock across one of those calls can
/// deadlock, depending on where the reporter thread is and on the kind
/// of the writer's lock. Stopping or dropping deadlocks when the
/// reporter thread is in the middle of a report, holding the output
/// lock or about to take it, and waiting for the writer's lock, because
/// stopping waits for the reporter thread to end. Reporting deadlocks
/// when the reporter thread holds the output lock while it waits for
/// the writer's lock, because the caller then takes the two locks in
/// the opposite order. When the writer's lock is not reentrant,
/// reporting always deadlocks, because the calling thread waits for
/// itself. Another thread holding the writer's lock only delays a
/// report or a stop, and only for as long as that thread can release
/// the lock without waiting for the stop or the report to complete; if
/// that thread waits for the thread that is stopping or reporting, the
/// waits form a cycle outside this kit, which this kit cannot prevent
/// and the caller must avoid.
///
/// The second part: a writer must not call back into the same kit from
/// inside its `write` or `flush`. A writer is called during a report,
/// while the report holds the output lock, so calling
/// [`MetricsKit::shutdown_metrics`], dropping the kit,
/// [`MetricsKit::report_metrics`] or
/// [`MetricsKit::report_and_clear_metrics`] from inside `write` or
/// `flush` can deadlock; registering a metric on the same kit from
/// inside `write` or `flush` is fine.
///
/// Mirrors `org.apache.pekko.testkit.metrics.MetricsKit` and `MetricsKitOps`.
pub struct MetricsKit {
  shared: Arc<MetricsKitShared>,
}

impl MetricsKit {
  /// Creates a kit that reports to the standard output.
  pub fn new(settings: MetricsKitSettings) -> Self {
    Self::with_output(settings, Box::new(std::io::stdout()))
  }

  /// Creates a kit that reports to `output`. The lock `output` takes
  /// inside its `write` or its `flush` is the writer's lock of the
  /// output lock contract on [`MetricsKit`], and `output` must not
  /// call the kit's `shutdown_metrics`, drop, `report_metrics` or
  /// `report_and_clear_metrics` methods from inside `write` or
  /// `flush`; registering a metric on the kit from there is fine.
  pub fn with_output(settings: MetricsKitSettings, output: Box<dyn Write + Send>) -> Self {
    let has_console = settings.reporters.iter().any(|kind| matches!(kind, MetricsReporterKind::Console));
    let shared = Arc::new(MetricsKitShared {
      registry: Mutex::new(RegistryState { metrics: BTreeMap::new(), candidates: Vec::new() }),
      output: Mutex::new(output),
      console_reporter: has_console.then(|| ConsoleReporter::new(settings.console.verbose)),
      scheduled_report_interval: settings.console.scheduled_report_interval,
      stop_requested: Mutex::new(false),
      stop_condvar: Condvar::new(),
      reporter_thread: Mutex::new(ReporterThreadState::Finished),
      reporter_thread_changed: Condvar::new(),
    });
    if shared.console_reporter.is_some() && shared.scheduled_report_interval > Duration::ZERO {
      let thread_shared = Arc::clone(&shared);
      let handle = std::thread::spawn(move || loop {
        let stop_requested = thread_shared.stop_requested.lock().expect("stop lock");
        let (stop_requested, _) = thread_shared
          .stop_condvar
          .wait_timeout_while(stop_requested, thread_shared.scheduled_report_interval, |stop| !*stop)
          .expect("stop condvar");
        if *stop_requested {
          drop(stop_requested);
          drop(thread_shared.report_once());
          break;
        }
        drop(stop_requested);
        thread_shared.report_once().ok();
      });
      *shared.reporter_thread.lock().expect("reporter thread lock") = ReporterThreadState::Running(Some(handle));
    }
    Self { shared }
  }

  /// Returns a snapshot of the registered metrics.
  ///
  /// Mirrors `registeredMetrics`.
  pub fn registered_metrics(&self) -> BTreeMap<String, Metric> {
    self.shared.registry.lock().expect("registry lock").metrics.clone()
  }

  /// Returns the averaging gauge under `key`, registering it if absent.
  ///
  /// A current registration with an exactly equal key takes precedence:
  /// a gauge is shared, while another kind returns
  /// [`MetricsError::KindConflict`].
  ///
  /// Without a current registration, the candidates published by
  /// [`MetricsKit::report_and_clear_metrics`] are read newest first. The
  /// first candidate with an exactly equal key string is used: a gauge is
  /// shared without being added back to the current registry, while
  /// another kind ends the search and a new gauge is registered. With no
  /// exact match, a new gauge is registered as well.
  ///
  /// A successful report-and-clear or an explicit
  /// [`MetricsKit::clear_metrics`] invalidates every candidate published
  /// up to that point. For example, after an earlier report succeeds, a
  /// later report's candidate is no longer used for lookups even while
  /// that later report is still writing its output.
  ///
  /// # Errors
  ///
  /// Returns [`MetricsError::KindConflict`] when `key` holds another kind.
  pub fn average_gauge(&self, key: &MetricKey) -> Result<AveragingGauge, MetricsError> {
    let mut state = self.shared.registry.lock().expect("registry lock");
    match state.metrics.get(key.as_str()) {
      | Some(Metric::AveragingGauge(gauge)) => Ok(gauge.clone()),
      | Some(existing) => {
        let candidate = Metric::AveragingGauge(AveragingGauge::new());
        Err(kind_conflict(key, existing, &candidate, "AveragingGauge"))
      },
      | None => {
        for candidate in state.candidates.iter().rev() {
          // Only the same key string counts. A differently spelled key
          // that flattens to the same string when rebuilt with
          // `MetricKey::from_string` is a distinct gauge.
          match candidate.snapshot.get(key.as_str()) {
            | Some(Metric::AveragingGauge(gauge)) => return Ok(gauge.clone()),
            | Some(_) => break,
            | None => {},
          }
        }
        let gauge = AveragingGauge::new();
        state.metrics.insert(key.as_str().to_owned(), Metric::AveragingGauge(gauge.clone()));
        Ok(gauge)
      },
    }
  }

  /// Runs `run` with a timer of `ops` operations under `key`, stopping the
  /// timer when `run` returns or panics.
  ///
  /// # Errors
  ///
  /// Returns [`MetricsError::KindConflict`] when `key` holds another kind.
  pub fn timed_with_known_ops<T>(&self, key: &MetricKey, ops: i64, run: impl FnOnce() -> T) -> Result<T, MetricsError> {
    let timer = {
      let mut state = self.shared.registry.lock().expect("registry lock");
      match state.metrics.get(key.as_str()) {
        | Some(Metric::KnownOpsInTimespanTimer(timer)) => timer.clone(),
        | Some(existing) => {
          let candidate = Metric::KnownOpsInTimespanTimer(crate::metrics_kit::KnownOpsInTimespanTimer::new(ops));
          return Err(kind_conflict(key, existing, &candidate, "KnownOpsInTimespanTimer"));
        },
        | None => {
          let timer = crate::metrics_kit::KnownOpsInTimespanTimer::new(ops);
          state.metrics.insert(key.as_str().to_owned(), Metric::KnownOpsInTimespanTimer(timer.clone()));
          timer
        },
      }
    };
    let stop_on_drop = StopOnDrop { timer: &timer };
    let value = run();
    drop(stop_on_drop);
    Ok(value)
  }

  /// Returns the histogram under `key / "hdr-histogram"`, registering it if
  /// absent.
  ///
  /// # Errors
  ///
  /// Returns [`MetricsError`] when the key holds another kind, or when a new
  /// histogram cannot be built from the arguments.
  pub fn hdr_histogram(
    &self,
    key: &MetricKey,
    highest_trackable_value: i64,
    number_of_significant_value_digits: u8,
    unit: &str,
  ) -> Result<HdrHistogram, MetricsError> {
    let derived_key = key.child("hdr-histogram");
    let mut state = self.shared.registry.lock().expect("registry lock");
    match state.metrics.get(derived_key.as_str()) {
      | Some(Metric::HdrHistogram(histogram)) => Ok(histogram.clone()),
      | Some(existing) => {
        let candidate =
          Metric::HdrHistogram(HdrHistogram::new(highest_trackable_value, number_of_significant_value_digits, unit)?);
        Err(kind_conflict(&derived_key, existing, &candidate, "HdrHistogram"))
      },
      | None => {
        let histogram = HdrHistogram::new(highest_trackable_value, number_of_significant_value_digits, unit)?;
        state.metrics.insert(derived_key.as_str().to_owned(), Metric::HdrHistogram(histogram.clone()));
        Ok(histogram)
      },
    }
  }

  /// Registers the three file descriptor gauges under
  /// `key / "file-descriptors"`, one at a time, in the order
  /// `open` → `max` → `ratio`.
  ///
  /// The gauges are registered as each one is reached, with no check of
  /// all three keys first. When a derived key is registered already, the
  /// gauges registered before it stay in the registry, and the call
  /// returns [`MetricsError::InvalidArgument`] with the original's message
  /// `"A metric named <key> already exists"`.
  ///
  /// # Errors
  ///
  /// Returns [`MetricsError`] when one of the keys is registered already.
  pub fn measure_file_descriptors(&self, key: &MetricKey) -> Result<(), MetricsError> {
    let prefix = key.child("file-descriptors");
    let gauges = FileDescriptorMetricSet::new().gauges();
    let mut state = self.shared.registry.lock().expect("registry lock");
    for (name, gauge) in gauges {
      let derived_key = prefix.child(name).as_str().to_owned();
      match state.metrics.entry(derived_key) {
        | Entry::Occupied(entry) => {
          return Err(MetricsError::InvalidArgument {
            reason: format!("A metric named {} already exists", entry.key()),
          });
        },
        | Entry::Vacant(entry) => {
          entry.insert(Metric::FileDescriptorGauge(gauge));
        },
      }
    }
    Ok(())
  }

  /// Prints every metric with every reporter. Every metric stays
  /// registered.
  ///
  /// A thread that holds the writer's lock must release it before
  /// calling this method; see the output lock contract on [`MetricsKit`].
  ///
  /// Mirrors `reportMetrics`.
  ///
  /// # Errors
  ///
  /// Returns the original error of a file descriptor gauge that could
  /// not be read. A failed write or flush, or another formatting
  /// failure, is not reported to the caller, as in the original.
  pub fn report_metrics(&self) -> io::Result<()> {
    match self.shared.report_once() {
      | Ok(()) => Ok(()),
      | Err(failure) if failure.source == ReportErrorSource::Gauge => Err(failure.error),
      | Err(_) => Ok(()),
    }
  }

  /// Prints every metric, then removes every registered metric, including
  /// metrics registered while the report was printed. A failed write or
  /// flush still clears the registry, as in the original. When a file
  /// descriptor gauge reading or timer duration formatting fails, the
  /// taken metrics are restored unless replaced in the meantime, so a
  /// later report can print them again.
  ///
  /// A thread that holds the writer's lock must release it before
  /// calling this method; see the output lock contract on [`MetricsKit`].
  ///
  /// Mirrors `reportAndClearMetrics`.
  pub fn report_and_clear_metrics(&self) {
    let snapshot = self.shared.take_metrics_for_report();
    let lookup = ReportLookup { shared: self.shared.as_ref(), snapshot: Arc::clone(&snapshot), finished: false };
    match self.shared.report_snapshot(&snapshot) {
      | Err(failure) if failure.has_metric_failure => lookup.failed(),
      | Ok(()) | Err(_) => lookup.succeeded(),
    }
  }

  /// Removes every metric.
  ///
  /// Mirrors `clearMetrics()`.
  pub fn clear_metrics(&self) {
    self.shared.clear_metrics();
  }

  /// Stops the scheduled reports and waits until the reporter thread has
  /// ended, also when another caller is already stopping it. Calls after
  /// the thread has ended do nothing. A started reporter prints one final
  /// report on the first stop.
  ///
  /// A thread that holds the writer's lock must release it before
  /// calling this method; see the output lock contract on [`MetricsKit`].
  ///
  /// Mirrors `shutdownMetrics`.
  pub fn shutdown_metrics(&self) {
    self.shared.stop_reporter_thread();
  }
}

impl Drop for MetricsKit {
  fn drop(&mut self) {
    self.shared.stop_reporter_thread();
  }
}
