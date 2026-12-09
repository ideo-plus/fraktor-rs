// SPDX-License-Identifier: Apache-2.0

//! Cyclomatic and cognitive complexity metrics built on `syn`.

mod bucket_summary;
mod complexity;
mod complexity_stats;
mod file_analysis;
mod file_metric;
mod format;
mod function_metric;
mod metrics_options;
mod metrics_report;
mod scope;
mod summary;

use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
  time::Instant,
};

pub use bucket_summary::BucketSummary;
pub use complexity_stats::ComplexityStats;
pub use file_analysis::FileAnalysis;
pub use file_metric::FileMetric;
pub use function_metric::FunctionMetric;
pub use metrics_options::MetricsOptions;
pub use metrics_report::MetricsReport;
pub use scope::Scope;

use crate::{parse_failure::ParseFailure, run_error::RunError, source_file::SourceFile, workspace::Workspace};

/// Parses and analyzes a single Rust source snippet for tests and callers.
pub fn analyze_source(path: &Path, text: &str) -> FileAnalysis {
  let source = SourceFile::from_text(path, text.to_string());
  match source.ast() {
    | Some(syntax) => complexity::analyze_file(path, path, text, syntax),
    | None => FileAnalysis {
      file_metric: FileMetric {
        file: path.to_path_buf(),
        crate_name: scope::crate_name_for_path(path),
        scope: scope::file_scope(path, &[]),
        lines: text.lines().count(),
        sloc: complexity::count_sloc(text),
      },
      functions: Vec::new(),
    },
  }
}

/// Runs complexity analysis over every `.rs` file under `roots`.
pub fn run(roots: &[PathBuf], options: &MetricsOptions) -> Result<MetricsReport, RunError> {
  let started = Instant::now();
  let discovered = discover_with_classification_paths(roots)?;
  let mut file_metrics = Vec::with_capacity(discovered.len());
  let mut function_metrics = Vec::new();
  let mut parse_failures = Vec::new();

  for (path, classify_path) in discovered {
    let Ok(source) = SourceFile::load(&path) else {
      parse_failures.push(ParseFailure { path, message: "the file cannot be read as UTF-8 text".to_string() });
      continue;
    };
    let Some(syntax) = source.ast() else {
      let message = source.parse_error().unwrap_or("parse failure").to_string();
      parse_failures.push(ParseFailure { path, message });
      continue;
    };
    let analysis = complexity::analyze_file(&path, &classify_path, source.text(), syntax);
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

fn discover_with_classification_paths(roots: &[PathBuf]) -> Result<Vec<(PathBuf, PathBuf)>, RunError> {
  let mut by_path: BTreeMap<PathBuf, PathBuf> = BTreeMap::new();
  for root in roots {
    let is_dir = fs::metadata(root).map_err(|error| RunError::Io(root.clone(), error))?.is_dir();
    let files = Workspace::discover(std::slice::from_ref(root))?;
    let root_name = root.file_name().map(PathBuf::from);
    for path in files {
      let classify_path = if is_dir {
        match (root_name.as_ref(), path.strip_prefix(root)) {
          | (Some(name), Ok(rel)) if matches!(name.to_str(), Some("crates" | "tools" | "examples" | "tests")) => {
            name.join(rel)
          },
          | (_, Ok(rel)) => rel.to_path_buf(),
          | _ => path.clone(),
        }
      } else {
        path.clone()
      };
      by_path.entry(path).or_insert(classify_path);
    }
  }
  Ok(by_path.into_iter().collect())
}
