// SPDX-License-Identifier: Apache-2.0

//! Cyclomatic and cognitive complexity metrics built on `syn`.

mod complexity;
mod format;
mod scope;
mod summary;
mod types;

use std::{
  path::{Path, PathBuf},
  time::Instant,
};

pub use types::{
  BucketSummary, ComplexityStats, FileAnalysis, FileMetric, FunctionMetric, MetricsOptions, MetricsReport, Scope,
};

use crate::{parse_failure::ParseFailure, run_error::RunError, source_file::SourceFile, workspace::Workspace};

/// Parses and analyzes a single Rust source snippet for tests and callers.
pub fn analyze_source(path: &Path, text: &str) -> FileAnalysis {
  let source = SourceFile::from_text(path, text.to_string());
  match source.ast() {
    | Some(syntax) => complexity::analyze_file(path, text, syntax),
    | None => FileAnalysis {
      file_metric: FileMetric {
        file: path.to_path_buf(),
        crate_name: scope::crate_name_for_path(path),
        scope: scope::file_scope(path, &[]),
        lines: text.lines().count(),
      },
      functions: Vec::new(),
    },
  }
}

/// Runs complexity analysis over every `.rs` file under `roots`.
pub fn run(roots: &[PathBuf], options: &MetricsOptions) -> Result<MetricsReport, RunError> {
  let started = Instant::now();
  let discovered = Workspace::discover(roots)?;
  let mut file_metrics = Vec::with_capacity(discovered.len());
  let mut function_metrics = Vec::new();
  let mut parse_failures = Vec::new();

  for path in discovered {
    let Ok(source) = SourceFile::load(&path) else {
      parse_failures.push(ParseFailure { path, message: "the file cannot be read as UTF-8 text".to_string() });
      continue;
    };
    let Some(syntax) = source.ast() else {
      let message = source.parse_error().unwrap_or("parse failure").to_string();
      parse_failures.push(ParseFailure { path, message });
      continue;
    };
    let analysis = complexity::analyze_file(&path, source.text(), syntax);
    file_metrics.push(analysis.file_metric);
    function_metrics.extend(analysis.functions);
  }

  let (summaries, prod_total, test_total) = summary::aggregate(&file_metrics, &function_metrics);
  let worst_functions = summary::worst_functions(&function_metrics, options.top);

  Ok(MetricsReport {
    repo: options.repo.clone(),
    files_analyzed: file_metrics.len(),
    parse_failures,
    summaries,
    prod_total,
    test_total,
    worst_functions,
    elapsed: started.elapsed(),
  })
}
