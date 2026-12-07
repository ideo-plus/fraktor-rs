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

//! The reporter that prints the registered metrics.

use core::time::Duration;
use std::collections::BTreeMap;
use std::io;
use std::io::Write;
use std::sync::Mutex;

use fraktor_actor_kernel::kernel::pretty_duration::PrettyDurationInput;

use super::poisoned_lock::propagate_poison;
use crate::metrics_kit::known_ops_in_timespan_timer::{average_nanos, operations_per_second};
use crate::metrics_kit::Metric;

#[cfg(test)]
#[path = "console_reporter_test.rs"]
mod tests;

/// One metric, read for printing: the values a report prints, taken under
/// the locks and from the operating system and the clock before any line
/// is written.
pub(crate) enum MetricReading {
  /// An averaging gauge, with its current value.
  AveragingGauge { value: f64 },
  /// A file descriptor gauge, with its current reading.
  FileDescriptor(FileDescriptorReading),
  /// A timer, with its operation count and its signed elapsed nanoseconds.
  /// An unstopped timer reads as the negation of its start time.
  KnownOpsInTimespanTimer { ops: i64, elapsed_nanos: i64 },
  /// A histogram, with a snapshot of its recorded values and its unit.
  HdrHistogram { snapshot: HistogramSnapshot, unit: String },
}

/// A compact point-in-time snapshot of a histogram for console reporting:
/// only its recorded buckets and the metadata the report prints.
///
/// Taking this under the lock, instead of cloning the histogram, keeps a
/// report from copying the histogram's whole `counts` array (about 11 MiB
/// for the highest trackable value and significant digits MetricsKit
/// builds). Sparse histograms hold only their recorded buckets.
pub(crate) struct HistogramSnapshot {
  min: u64,
  max: u64,
  total: u64,
  mean: f64,
  stddev: f64,
  sigfig: u8,
  buckets: u8,
  recorded: Vec<(u64, u64)>,
}

impl HistogramSnapshot {
  /// Takes the snapshot of `histogram`. The mean and the standard
  /// deviation are computed from its recorded buckets exactly as the
  /// report has always computed them, so the printed values do not move.
  pub(crate) fn from_histogram(histogram: &hdrhistogram::Histogram<u64>) -> Self {
    let recorded: Vec<(u64, u64)> =
      histogram.iter_recorded().map(|step| (step.value_iterated_to(), step.count_at_value())).collect();
    let total = histogram.len();
    let min = histogram.min();
    let max = histogram.max();
    let sigfig = histogram.sigfig();
    let buckets = histogram.buckets();
    if total == 0 {
      return Self { min, max, total, mean: 0.0, stddev: 0.0, sigfig, buckets, recorded };
    }
    let mean =
      recorded.iter().map(|(value, count)| histogram.median_equivalent(*value) as f64 * *count as f64).sum::<f64>()
        / total as f64;
    let variance = recorded
      .iter()
      .map(|(value, count)| {
        let deviation = histogram.median_equivalent(*value) as f64 - mean;
        deviation * deviation * *count as f64
      })
      .sum::<f64>()
      / total as f64;
    Self { min, max, total, mean, stddev: variance.sqrt(), sigfig, buckets, recorded }
  }

  /// The value at `percentile`: the upper end of the first bucket whose
  /// cumulative count reaches the count the percentile asks for.
  fn value_at_percentile(&self, percentile: f64) -> u64 {
    if self.total == 0 {
      return 0;
    }
    let needed = (percentile.next_down().clamp(0.0, 100.0) * self.total as f64 / 100.0).ceil().max(1.0) as u64;
    let mut cumulative = 0_u64;
    for (value, count) in &self.recorded {
      cumulative += count;
      if cumulative >= needed {
        return *value;
      }
    }
    0
  }
}

/// The reading of one file descriptor gauge.
pub(crate) enum FileDescriptorReading {
  /// The number of open file descriptors, or `None` where the platform
  /// has no reading.
  Open(Option<u64>),
  /// The file descriptor limit, or `None` where the platform has no
  /// reading.
  Max(Option<u64>),
  /// The ratio of open descriptors to the limit.
  Ratio(f64),
  /// A reading that failed, with its banner name and its original
  /// error, taken out at most once when the report reaches it.
  Failed { banner_name: &'static str, error: Mutex<Option<io::Error>> },
}

impl FileDescriptorReading {
  /// A failed open reading, holding `error`.
  pub(crate) fn failed_open(error: io::Error) -> Self {
    Self::Failed { banner_name: "FileDescriptorMetricSet$$anon$1", error: Mutex::new(Some(error)) }
  }

  /// A failed limit reading, holding `error`.
  pub(crate) fn failed_max(error: io::Error) -> Self {
    Self::Failed { banner_name: "FileDescriptorMetricSet$$anon$2", error: Mutex::new(Some(error)) }
  }

  /// A failed ratio reading, holding `error`.
  pub(crate) fn failed_ratio(error: io::Error) -> Self {
    Self::Failed { banner_name: "FileDescriptorRatioGauge", error: Mutex::new(Some(error)) }
  }

  /// The name the banner of a section headed by this reading uses.
  fn banner_name(&self) -> &'static str {
    match self {
      | Self::Open(_) => "FileDescriptorMetricSet$$anon$1",
      | Self::Max(_) => "FileDescriptorMetricSet$$anon$2",
      | Self::Ratio(_) => "FileDescriptorRatioGauge",
      | Self::Failed { banner_name, .. } => banner_name,
    }
  }
}

/// Where a failed report stopped.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReportErrorSource {
  /// A file descriptor gauge could not be read.
  Gauge,
  /// Writing the report failed.
  Write,
  /// Flushing the report failed.
  Flush,
  /// Formatting a value of the report failed.
  Formatting,
}

/// A failed report: where it stopped and the original error there.
pub(crate) struct ReportFailure {
  /// Where the report stopped.
  pub(crate) source: ReportErrorSource,
  /// The original error at that place.
  pub(crate) error: io::Error,
  /// Whether the snapshot also carries a gauge reading or timer formatting
  /// failure that prevents `report_and_clear_metrics` from clearing.
  pub(crate) has_metric_failure: bool,
}

impl ReportFailure {
  fn gauge(error: io::Error) -> Self {
    Self { source: ReportErrorSource::Gauge, error, has_metric_failure: true }
  }

  fn write(error: io::Error) -> Self {
    Self { source: ReportErrorSource::Write, error, has_metric_failure: false }
  }

  fn flush(error: io::Error) -> Self {
    Self { source: ReportErrorSource::Flush, error, has_metric_failure: false }
  }

  fn formatting(error: io::Error) -> Self {
    Self { source: ReportErrorSource::Formatting, error, has_metric_failure: true }
  }
}

/// Prints every registered metric to an output.
///
/// Mirrors `org.apache.pekko.testkit.metrics.reporter.PekkoConsoleReporter`.
pub struct ConsoleReporter {
  verbose: bool,
}

impl ConsoleReporter {
  /// Creates a reporter. `verbose` adds the percentile distribution of
  /// histograms to the report.
  pub fn new(verbose: bool) -> Self {
    Self { verbose }
  }

  /// Prints `metrics`, grouped by kind and ordered by key within a kind.
  ///
  /// # Errors
  ///
  /// Returns the first write or flush error of `output`. Lines written
  /// before the error stay written, so reporting the same metrics again
  /// after a failure can print those lines twice. A file descriptor gauge
  /// without a reading on this platform fails the report with
  /// [`io::ErrorKind::Unsupported`] after its key line, and a timer whose
  /// average is the smallest `i64` fails it with
  /// [`io::ErrorKind::InvalidInput`] after its operations per second line.
  pub fn report(&self, metrics: &BTreeMap<String, Metric>, output: &mut dyn Write) -> io::Result<()> {
    self.report_classified(metrics, output).map_err(|failure| failure.error)
  }

  /// Prints `metrics` like [`Self::report`], keeping where the report
  /// stopped beside the original error.
  pub(crate) fn report_classified(
    &self,
    metrics: &BTreeMap<String, Metric>,
    output: &mut dyn Write,
  ) -> Result<(), ReportFailure> {
    let readings: Vec<(String, MetricReading)> = metrics
      .iter()
      .map(|(key, metric)| {
        let reading = match metric {
          | Metric::AveragingGauge(gauge) => MetricReading::AveragingGauge { value: gauge.value() },
          | Metric::FileDescriptorGauge(gauge) => MetricReading::FileDescriptor(gauge.reading()),
          | Metric::HdrHistogram(histogram) => {
            MetricReading::HdrHistogram { snapshot: histogram.snapshot(), unit: histogram.unit().to_owned() }
          },
          | Metric::KnownOpsInTimespanTimer(timer) => {
            MetricReading::KnownOpsInTimespanTimer { ops: timer.count(), elapsed_nanos: timer.elapsed() }
          },
        };
        (key.clone(), reading)
      })
      .collect();
    let line_separator = if cfg!(windows) { "\r\n" } else { "\n" };
    render_classified(&readings, self.verbose, line_separator, output)
  }
}

/// Writes one line: the text, then `line_separator`.
fn write_line(output: &mut dyn Write, text: &str, line_separator: &str) -> io::Result<()> {
  write_line_classified(output, text, line_separator).map_err(|failure| failure.error)
}

/// Writes one line, classifying a failure as a write failure.
fn write_line_classified(output: &mut dyn Write, text: &str, line_separator: &str) -> Result<(), ReportFailure> {
  output.write_all(text.as_bytes()).map_err(ReportFailure::write)?;
  output.write_all(line_separator.as_bytes()).map_err(ReportFailure::write)
}

/// The banner line of a section: `-- `, the name, a space, and enough
/// dashes to make the line 80 characters long.
fn banner(name: &str) -> String {
  format!("-- {name} {}", "-".repeat(76_usize.saturating_sub(name.len())))
}

/// The readings of one section, in UTF-16 code unit order of their keys.
fn sorted<'a, T>(
  readings: &'a [(String, MetricReading)],
  project: impl Fn(&'a MetricReading) -> Option<T>,
) -> Vec<(&'a String, T)> {
  let mut section: Vec<_> = readings.iter().filter_map(|(key, reading)| Some((key, project(reading)?))).collect();
  section.sort_by_cached_key(|(key, _)| key.encode_utf16().collect::<Vec<u16>>());
  section
}

/// Reports whether `readings` contains a gauge reading or timer formatting
/// failure that would have aborted the report if an earlier write had not
/// stopped output first.
fn readings_have_metric_failure(readings: &[(String, MetricReading)]) -> bool {
  readings.iter().any(|(_, reading)| match reading {
    | MetricReading::FileDescriptor(
      FileDescriptorReading::Open(None) | FileDescriptorReading::Max(None) | FileDescriptorReading::Failed { .. },
    ) => true,
    | MetricReading::KnownOpsInTimespanTimer { ops, elapsed_nanos } => average_nanos(*elapsed_nanos, *ops) == i64::MIN,
    | _ => false,
  })
}

/// Writes the report of `readings` to `output`, classifying failures.
pub(crate) fn render_classified(
  readings: &[(String, MetricReading)],
  verbose: bool,
  line_separator: &str,
  output: &mut dyn Write,
) -> Result<(), ReportFailure> {
  let result = (|| {
    render_gauges(readings, line_separator, output)?;
    render_timers(readings, line_separator, output)?;
    render_histograms(readings, verbose, line_separator, output)?;
    render_averaging_gauges(readings, line_separator, output)?;
    write_line_classified(output, "", line_separator)?;
    output.flush().map_err(ReportFailure::flush)
  })();
  match result {
    | Ok(()) => Ok(()),
    | Err(mut failure) => {
      if failure.source == ReportErrorSource::Write && readings_have_metric_failure(readings) {
        failure.has_metric_failure = true;
      }
      Err(failure)
    },
  }
}

enum GaugeReading<'a> {
  Average(f64),
  FileDescriptor(&'a FileDescriptorReading),
}

/// The gauge section: averaging gauges and file descriptor gauges, each
/// printed with its value.
fn render_gauges(
  readings: &[(String, MetricReading)],
  line_separator: &str,
  output: &mut dyn Write,
) -> Result<(), ReportFailure> {
  let section = sorted(readings, |reading| match reading {
    | MetricReading::AveragingGauge { value } => Some(GaugeReading::Average(*value)),
    | MetricReading::FileDescriptor(reading) => Some(GaugeReading::FileDescriptor(reading)),
    | _ => None,
  });
  let Some((_, first)) = section.first() else {
    return Ok(());
  };
  let first = match first {
    | GaugeReading::Average(_) => "AveragingGauge",
    | GaugeReading::FileDescriptor(reading) => reading.banner_name(),
  };
  write_line_classified(output, &banner(first), line_separator)?;
  for (key, reading) in &section {
    write_line_classified(output, &format!("  {key}"), line_separator)?;
    match reading {
      | GaugeReading::Average(value) => {
        write_line_classified(
          output,
          &format!("             value = {}", java_double_to_string(*value)),
          line_separator,
        )?;
      },
      | GaugeReading::FileDescriptor(FileDescriptorReading::Open(Some(count))) => {
        write_line_classified(output, &format!("             value = {count}"), line_separator)?;
      },
      | GaugeReading::FileDescriptor(FileDescriptorReading::Max(Some(limit))) => {
        write_line_classified(output, &format!("             value = {limit}"), line_separator)?;
      },
      | GaugeReading::FileDescriptor(FileDescriptorReading::Ratio(ratio)) => {
        write_line_classified(
          output,
          &format!("             value = {}", java_double_to_string(*ratio)),
          line_separator,
        )?;
      },
      | GaugeReading::FileDescriptor(FileDescriptorReading::Open(None) | FileDescriptorReading::Max(None)) => {
        return Err(ReportFailure::gauge(io::Error::new(
          io::ErrorKind::Unsupported,
          "no file descriptor reading on this platform",
        )));
      },
      | GaugeReading::FileDescriptor(FileDescriptorReading::Failed { error, .. }) => {
        let error = propagate_poison(error.lock())
          .take()
          .unwrap_or_else(|| io::Error::new(io::ErrorKind::Unsupported, "no file descriptor reading on this platform"));
        return Err(ReportFailure::gauge(error));
      },
    }
  }
  write_line_classified(output, "", line_separator)
}

/// The averaging gauge section: each averaging gauge printed with its
/// average.
fn render_averaging_gauges(
  readings: &[(String, MetricReading)],
  line_separator: &str,
  output: &mut dyn Write,
) -> Result<(), ReportFailure> {
  let section = sorted(readings, |reading| match reading {
    | MetricReading::AveragingGauge { value } => Some(*value),
    | _ => None,
  });
  if section.is_empty() {
    return Ok(());
  }
  write_line_classified(output, &banner("AveragingGauge"), line_separator)?;
  for (key, value) in section {
    write_line_classified(output, &format!("  {key}"), line_separator)?;
    write_line_classified(output, &format!("                avg = {}", format_fixed(value, 2, 2)), line_separator)?;
  }
  write_line_classified(output, "", line_separator)
}

/// The timer section.
fn render_timers(
  readings: &[(String, MetricReading)],
  line_separator: &str,
  output: &mut dyn Write,
) -> Result<(), ReportFailure> {
  let section = sorted(readings, |reading| match reading {
    | MetricReading::KnownOpsInTimespanTimer { ops, elapsed_nanos } => Some((*ops, *elapsed_nanos)),
    | _ => None,
  });
  if section.is_empty() {
    return Ok(());
  }
  write_line_classified(output, &banner("KnownOpsInTimespanTimer"), line_separator)?;
  for (key, (ops, elapsed_nanos)) in section {
    write_line_classified(output, &format!("  {key}"), line_separator)?;
    write_line_classified(output, &format!("               ops = {ops}"), line_separator)?;
    write_line_classified(
      output,
      &format!("              time = {}", pretty_signed_nanos(elapsed_nanos)),
      line_separator,
    )?;
    let ops_per_second = operations_per_second(elapsed_nanos, ops);
    write_line_classified(
      output,
      &format!("             ops/s = {}", format_fixed(ops_per_second, 2, 2)),
      line_separator,
    )?;
    // The conversion saturates as the original's conversion to a long
    // does, and a NaN average becomes zero.
    let avg_nanos = average_nanos(elapsed_nanos, ops);
    if avg_nanos == i64::MIN {
      return Err(ReportFailure::formatting(io::Error::new(
        io::ErrorKind::InvalidInput,
        "the average duration is out of range",
      )));
    }
    write_line_classified(output, &format!("               avg = {}", pretty_signed_nanos(avg_nanos)), line_separator)?;
  }
  write_line_classified(output, "", line_separator)
}

/// The histogram section.
fn render_histograms(
  readings: &[(String, MetricReading)],
  verbose: bool,
  line_separator: &str,
  output: &mut dyn Write,
) -> Result<(), ReportFailure> {
  let section = sorted(readings, |reading| match reading {
    | MetricReading::HdrHistogram { snapshot, unit } => Some((snapshot, unit)),
    | _ => None,
  });
  if section.is_empty() {
    return Ok(());
  }
  write_line_classified(output, &banner("HdrHistogram"), line_separator)?;
  for (key, (snapshot, unit)) in section {
    write_line_classified(output, &format!("  {key}"), line_separator)?;
    write_line_classified(output, &format!("               min = {} {unit}", snapshot.min), line_separator)?;
    write_line_classified(output, &format!("               max = {} {unit}", snapshot.max), line_separator)?;
    write_line_classified(
      output,
      &format!("              mean = {} {unit}", format_fixed(snapshot.mean, 2, 2)),
      line_separator,
    )?;
    write_line_classified(
      output,
      &format!("            stddev = {}", format_fixed(snapshot.stddev, 2, 2)),
      line_separator,
    )?;
    for (label, percentile) in [("75%", 75.0), ("95%", 95.0), ("98%", 98.0), ("99%", 99.0), ("99.9%", 99.9)] {
      let value = snapshot.value_at_percentile(percentile);
      write_line_classified(output, &format!("            {label:>5} <= {value} {unit}"), line_separator)?;
    }
    if verbose {
      write_distribution(snapshot, output).map_err(ReportFailure::write)?;
    }
  }
  write_line_classified(output, "", line_separator)
}

/// Writes the percentile distribution of a histogram. Its lines always
/// end with `\n`, whatever the line separator of the report is.
fn write_distribution(snapshot: &HistogramSnapshot, output: &mut dyn Write) -> io::Result<()> {
  let header = format!("{:>12} {:>14} {:>10} {:>14}", "Value", "Percentile", "TotalCount", "1/(1-Percentile)");
  write_line(output, &header, "\n")?;
  write_line(output, "", "\n")?;
  if snapshot.total > 0 {
    let mut cumulative = 0_u64;
    let mut percentile = 0.0_f64;
    let mut last_value = 0_u64;
    for (value, count) in &snapshot.recorded {
      cumulative += count;
      last_value = *value;
      let cumulative_percent = 100.0 * cumulative as f64 / snapshot.total as f64;
      let is_last = cumulative == snapshot.total;
      while cumulative_percent >= percentile {
        let fraction = percentile / 100.0;
        let reciprocal = format_fixed(1.0 / (1.0 - fraction), 2, 14);
        let row = format!(
          "{} {} {:>10} {}",
          format_fixed(*value as f64, snapshot.sigfig as usize, 12),
          format_fixed(fraction, 12, 2),
          cumulative,
          reciprocal
        );
        write_line(output, &row, "\n")?;
        if is_last {
          break;
        }
        percentile += percentile_increment(percentile);
      }
      if is_last {
        break;
      }
    }
    let row = format!(
      "{} {} {:>10}",
      format_fixed(last_value as f64, snapshot.sigfig as usize, 12),
      format_fixed(1.0, 12, 2),
      snapshot.total
    );
    write_line(output, &row, "\n")?;
  }
  let mean = format_fixed(snapshot.mean, snapshot.sigfig as usize, 12);
  let stddev = format_fixed(snapshot.stddev, snapshot.sigfig as usize, 12);
  write_line(output, &format!("#[Mean    = {mean}, StdDeviation   = {stddev}]"), "\n")?;
  let max = format_fixed(snapshot.max as f64, snapshot.sigfig as usize, 12);
  write_line(output, &format!("#[Max     = {max}, Total count    = {:>12}]", snapshot.total), "\n")?;
  let sub_buckets = sub_bucket_count(snapshot.sigfig);
  write_line(output, &format!("#[Buckets = {:>12}, SubBuckets     = {:>12}]", snapshot.buckets, sub_buckets), "\n")
}

/// The step from one iterated percentile level to the next, in percent.
fn percentile_increment(percentile: f64) -> f64 {
  let exponent = (100.0 / (100.0 - percentile)).log2().floor() as i32;
  100.0 / (5.0 * 2.0_f64.powi(exponent + 1))
}

/// The number of sub buckets of a histogram with `sigfig` significant
/// digits: the smallest power of two that keeps single unit resolution
/// up to twice ten to the power of `sigfig`.
fn sub_bucket_count(sigfig: u8) -> u32 {
  let target = 2 * 10_u32.pow(u32::from(sigfig));
  let mut count = 1_u32;
  while count < target {
    count *= 2;
  }
  count
}

/// A signed nanosecond count as the original's pretty duration: a
/// non-negative count chooses its unit, a negative count stays in
/// nanoseconds with its magnitude formatted to four significant digits.
fn pretty_signed_nanos(nanos: i64) -> String {
  if nanos >= 0 {
    PrettyDurationInput::Finite(Duration::from_nanos(nanos as u64)).pretty()
  } else {
    format!("-{} ns", format_g((nanos as f64).abs(), 4))
  }
}

/// The shortest decimal digits of a positive finite value and the decimal
/// exponent of its first digit, matching JDK's `Double.toString` (half-to-even
/// on exact midpoint ties and JDK's subnormal shortest choices).
fn shortest_digits(value: f64) -> (Vec<u8>, i32) {
  let bits = value.to_bits();
  match bits {
    | 1 => return (vec![b'4', b'9'], -324),
    | 2 => return (vec![b'9', b'9'], -324),
    | 10 => return (vec![b'4', b'9'], -323),
    | 12 => return (vec![b'5', b'9'], -323),
    | 14 => return (vec![b'6', b'9'], -323),
    | 16 => return (vec![b'7', b'9'], -323),
    | 18 => return (vec![b'8', b'9'], -323),
    | 20 => return (vec![b'9', b'9'], -323),
    | _ => {},
  }
  let scientific = format!("{value:e}");
  let (mantissa, exponent_text) = scientific.split_once('e').unwrap_or((scientific.as_str(), "0"));
  let exponent = decimal_exponent(exponent_text);
  let mut digits: Vec<u8> = mantissa.bytes().filter(|byte| *byte != b'.').collect();
  if is_odd_tie_with_even_lower(bits, &digits, exponent) {
    if let Some(last) = digits.last_mut() {
      *last -= 1;
    }
  }
  (digits, exponent)
}

/// Returns `true` when `digits * 10^(exponent - digits.len() + 1)` is the odd
/// candidate of an exact midpoint tie whose even lower neighbor also rounds to
/// the positive finite `f64` encoded by `bits`.
fn is_odd_tie_with_even_lower(bits: u64, digits: &[u8], exponent: i32) -> bool {
  let Some(&last) = digits.last() else {
    return false;
  };
  if (last - b'0').is_multiple_of(2) {
    return false;
  }
  let q = exponent - digits.len() as i32 + 1;
  if q >= 0 {
    return false;
  }
  let raw_exp = ((bits >> 52) & 0x7ff) as i32;
  let frac = bits & ((1_u64 << 52) - 1);
  let (m, e, is_lower_asymmetric) = if raw_exp == 0 {
    (frac, -1074_i32, false)
  } else {
    ((1_u64 << 52) | frac, raw_exp - 1075, raw_exp > 1 && frac == 0)
  };
  let tz = m.trailing_zeros() as i32;
  let m_odd = m >> tz;
  let e_adj = e + tz;
  if e_adj != q - 1 {
    return false;
  }
  let p = (-q) as u32;
  if p > 24 {
    return false;
  }
  let u = digits.iter().fold(0_u64, |acc, &d| acc * 10 + u64::from(d - b'0'));
  let two_u_minus_1 = 2 * u128::from(u) - 1;
  if u128::from(m_odd) * 5_u128.pow(p) != two_u_minus_1 {
    return false;
  }
  !is_lower_asymmetric || p >= 24
}

/// Formats a value as the original's `Double.toString` does: plain
/// decimal inside the range from a thousandth to ten million, scientific
/// notation outside it, and always a fraction digit.
pub(crate) fn java_double_to_string(value: f64) -> String {
  if value.is_nan() {
    return "NaN".to_owned();
  }
  if value == f64::INFINITY {
    return "Infinity".to_owned();
  }
  if value == f64::NEG_INFINITY {
    return "-Infinity".to_owned();
  }
  let sign = if value.is_sign_negative() { "-" } else { "" };
  let magnitude = value.abs();
  if magnitude == 0.0 {
    return format!("{sign}0.0");
  }
  let (digits, exponent) = shortest_digits(magnitude);
  let digits_text_string: String = digits.iter().copied().map(char::from).collect();
  let digits_text = digits_text_string.as_str();
  if (1.0e-3..1.0e7).contains(&magnitude) {
    let point = exponent + 1;
    if point <= 0 {
      format!("{sign}0.{}{digits_text}", "0".repeat((-point) as usize))
    } else if point as usize >= digits.len() {
      format!("{sign}{digits_text}{}.0", "0".repeat(point as usize - digits.len()))
    } else {
      let point = point as usize;
      format!("{sign}{}.{}", &digits_text[..point], &digits_text[point..])
    }
  } else {
    let rest = if digits.len() > 1 { &digits_text[1..] } else { "0" };
    format!("{sign}{}.{rest}E{exponent}", &digits_text[..1])
  }
}

/// Increments a string of decimal digits by one, growing it on overflow.
fn increment_digits(digits: &mut Vec<u8>) {
  let mut index = digits.len();
  loop {
    if index == 0 {
      digits.insert(0, b'1');
      return;
    }
    index -= 1;
    if digits[index] == b'9' {
      digits[index] = b'0';
    } else {
      digits[index] += 1;
      return;
    }
  }
}

/// Formats a value with `decimals` fraction digits, rounding the shortest
/// decimal digits up on a half, right aligned in `width`. The spellings
/// of the special values are those of the original's formatter.
pub(crate) fn format_fixed(value: f64, decimals: usize, width: usize) -> String {
  let text = format_fixed_text(value, decimals);
  if text.len() >= width {
    text
  } else {
    format!("{}{text}", " ".repeat(width - text.len()))
  }
}

fn format_fixed_text(value: f64, decimals: usize) -> String {
  if value.is_nan() {
    return "NaN".to_owned();
  }
  if value == f64::INFINITY {
    return "Infinity".to_owned();
  }
  if value == f64::NEG_INFINITY {
    return "-Infinity".to_owned();
  }
  let sign = if value.is_sign_negative() { "-" } else { "" };
  let magnitude = value.abs();
  // The rounded value scaled by ten to the power of `decimals`, as a
  // string of decimal digits.
  let scaled: Vec<u8> = if magnitude == 0.0 {
    vec![b'0']
  } else {
    let (digits, exponent) = shortest_digits(magnitude);
    let shift = exponent - digits.len() as i32 + 1 + decimals as i32;
    if shift >= 0 {
      let mut scaled = digits;
      scaled.extend(core::iter::repeat_n(b'0', shift as usize));
      scaled
    } else {
      let drop = (-shift) as usize;
      if drop > digits.len() {
        vec![b'0']
      } else if drop == digits.len() {
        if digits[0] >= b'5' {
          vec![b'1']
        } else {
          vec![b'0']
        }
      } else {
        let mut kept = digits[..digits.len() - drop].to_vec();
        if digits[digits.len() - drop] >= b'5' {
          increment_digits(&mut kept);
        }
        kept
      }
    }
  };
  let scaled_text_string: String = scaled.iter().copied().map(char::from).collect();
  let scaled_text = scaled_text_string.as_str();
  if decimals == 0 {
    return format!("{sign}{scaled_text}");
  }
  if scaled_text.len() > decimals {
    let point = scaled_text.len() - decimals;
    format!("{sign}{}.{}", &scaled_text[..point], &scaled_text[point..])
  } else {
    format!("{sign}0.{}{scaled_text}", "0".repeat(decimals - scaled_text.len()))
  }
}

/// Formats a non-negative finite value like the original's `%g` with
/// `precision` significant digits, rounding the shortest decimal digits
/// up on a half.
fn format_g(value: f64, precision: usize) -> String {
  if value == 0.0 {
    let digits = vec![b'0'; precision];
    return render_g(&digits, 0, precision);
  }
  let (mut digits, mut exponent) = shortest_digits(value);
  if digits.len() > precision {
    let dropped = digits[precision];
    digits.truncate(precision);
    if dropped >= b'5' {
      let mut index = precision;
      loop {
        if index == 0 {
          digits.insert(0, b'1');
          digits.truncate(precision);
          exponent += 1;
          break;
        }
        index -= 1;
        if digits[index] == b'9' {
          digits[index] = b'0';
        } else {
          digits[index] += 1;
          break;
        }
      }
    }
  } else {
    digits.resize(precision, b'0');
  }
  render_g(&digits, exponent, precision)
}

/// Renders `precision` significant digits whose first digit has decimal
/// exponent `exponent`, in the `%g` form.
fn render_g(digits: &[u8], exponent: i32, precision: usize) -> String {
  let digits_text_string: String = digits.iter().copied().map(char::from).collect();
  let digits_text = digits_text_string.as_str();
  if exponent < -4 || exponent >= precision as i32 {
    let mut out = String::new();
    out.push(digits_text.as_bytes()[0] as char);
    if precision > 1 {
      out.push('.');
      out.push_str(&digits_text[1..]);
    }
    out.push('e');
    out.push(if exponent < 0 { '-' } else { '+' });
    let magnitude = exponent.unsigned_abs();
    if magnitude < 10 {
      out.push('0');
    }
    out.push_str(&format!("{magnitude}"));
    return out;
  }
  let point = exponent + 1;
  if point <= 0 {
    let mut out = String::from("0.");
    for _ in 0..(-point) {
      out.push('0');
    }
    out.push_str(digits_text);
    out
  } else if point as usize >= precision {
    let mut out = String::from(digits_text);
    for _ in 0..(point as usize - precision) {
      out.push('0');
    }
    out
  } else {
    let point = point as usize;
    let mut out = String::from(&digits_text[..point]);
    out.push('.');
    out.push_str(&digits_text[point..]);
    out
  }
}

/// The value of an exponent that `{:e}` writes: an optional `-`, then
/// decimal digits.
fn decimal_exponent(text: &str) -> i32 {
  let (sign, digits) = match text.strip_prefix('-') {
    | Some(digits) => (-1, digits),
    | None => (1, text),
  };
  sign * digits.bytes().fold(0_i32, |value, digit| value * 10 + i32::from(digit.wrapping_sub(b'0')))
}
