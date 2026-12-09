// SPDX-License-Identifier: Apache-2.0

//! Data structures for cyclomatic and cognitive complexity reports.

use std::{path::PathBuf, time::Duration};

use crate::parse_failure::ParseFailure;

/// Whether code belongs to production sources or test/example/benchmark sources.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Scope {
  Prod,
  Test,
}

impl Scope {
  /// Stable string label used in JSON and Prometheus output.
  pub const fn as_str(self) -> &'static str {
    match self {
      | Self::Prod => "prod",
      | Self::Test => "test",
    }
  }
}

/// Complexity measurements for a single function or method.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionMetric {
  pub file: PathBuf,
  pub line: usize,
  pub function: String,
  pub crate_name: String,
  pub scope: Scope,
  pub cyclomatic: usize,
  pub cognitive: usize,
  pub lines: usize,
}

/// Line-count summary for a single source file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMetric {
  pub file: PathBuf,
  pub crate_name: String,
  pub scope: Scope,
  pub lines: usize,
}

/// Analysis result for a single source file.
#[derive(Debug, Clone)]
pub struct FileAnalysis {
  pub file_metric: FileMetric,
  pub functions: Vec<FunctionMetric>,
}

/// Distribution summary for one complexity dimension (cyclomatic or cognitive).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ComplexityStats {
  pub max: usize,
  pub p95: f64,
  pub p99: f64,
  pub mean: f64,
  pub sum: usize,
  pub over_15: usize,
  pub over_25: usize,
}

/// Aggregated metrics for one `(crate, scope)` bucket or an overall scope total.
#[derive(Debug, Clone, PartialEq)]
pub struct BucketSummary {
  pub crate_name: String,
  pub scope: Scope,
  pub function_count: usize,
  pub cyclomatic: ComplexityStats,
  pub cognitive: ComplexityStats,
  pub max_file_lines: usize,
  pub files_over_1000: usize,
  pub total_lines: usize,
}

/// Options controlling `syn-check metrics`.
#[derive(Debug, Clone)]
pub struct MetricsOptions {
  pub repo: String,
  pub top: usize,
}

impl Default for MetricsOptions {
  fn default() -> Self {
    Self { repo: "fraktor-rs".to_string(), top: 20 }
  }
}

/// Full report produced by `syn-check metrics`.
#[derive(Debug)]
pub struct MetricsReport {
  pub repo: String,
  pub files_analyzed: usize,
  pub parse_failures: Vec<ParseFailure>,
  pub summaries: Vec<BucketSummary>,
  pub prod_total: BucketSummary,
  pub test_total: BucketSummary,
  pub worst_functions: Vec<FunctionMetric>,
  pub elapsed: Duration,
}
