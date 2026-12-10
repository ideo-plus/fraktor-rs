// SPDX-License-Identifier: Apache-2.0

//! Integration tests that execute every example in `fraktor-examples` and verify its stdout
//! against `examples/expected/<example>.out`.

use std::{
  collections::BTreeSet,
  env::consts::EXE_SUFFIX,
  fs,
  path::{Path, PathBuf},
  process::Command,
  thread,
};

use fraktor_examples::verify_output;

fn manifest_dir() -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn stems_with_extension(dir: &Path, extension: &str) -> BTreeSet<String> {
  let entries = fs::read_dir(dir).unwrap_or_else(|err| panic!("failed to read {}: {err}", dir.display()));
  entries
    .map(|entry| entry.unwrap_or_else(|err| panic!("failed to read entry in {}: {err}", dir.display())).path())
    .filter(|path| path.is_file() && path.extension().and_then(|ext| ext.to_str()) == Some(extension))
    .map(|path| {
      path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or_else(|| panic!("non-utf8 filename: {}", path.display()))
        .to_string()
    })
    .collect()
}

fn build_examples(workspace_root: &Path) -> PathBuf {
  let target_dir =
    Path::new(env!("CARGO_TARGET_TMPDIR")).parent().expect("Cargo puts its test scratch directory under target");
  let output = Command::new(env!("CARGO"))
    .current_dir(workspace_root)
    .args(["build", "--examples", "--quiet", "--locked", "-p", "fraktor-examples", "--profile", "test", "--target-dir"])
    .arg(target_dir)
    .output()
    .expect("failed to start Cargo to build the examples");

  assert!(
    output.status.success(),
    "building the examples exited with {}\nstderr:\n{}",
    output.status,
    String::from_utf8_lossy(&output.stderr)
  );
  target_dir.join("debug").join("examples")
}

fn run_example_binary(workspace_root: &Path, binary_dir: &Path, example: &str) -> String {
  let executable = binary_dir.join(format!("{example}{EXE_SUFFIX}"));
  let output = Command::new(&executable)
    .current_dir(workspace_root)
    .output()
    .unwrap_or_else(|err| panic!("failed to execute {}: {err}", executable.display()));

  assert!(
    output.status.success(),
    "example `{example}` exited with {}\nstderr:\n{}",
    output.status,
    String::from_utf8_lossy(&output.stderr)
  );
  String::from_utf8(output.stdout).unwrap_or_else(|err| panic!("example `{example}` emitted non-utf8 stdout: {err}"))
}

#[test]
fn examples_and_expected_files_match_one_to_one() {
  let root = manifest_dir();
  let examples = stems_with_extension(&root.join("examples"), "rs");
  let expected = stems_with_extension(&root.join("expected"), "out");

  assert!(!examples.is_empty(), "expected at least one runnable example under examples/examples/");
  assert_eq!(examples, expected, "examples/examples/*.rs and examples/expected/*.out must have identical stems");
}

#[test]
fn every_example_documents_its_run_command() {
  let examples_dir = manifest_dir().join("examples");
  for example in stems_with_extension(&examples_dir, "rs") {
    let source_path = examples_dir.join(format!("{example}.rs"));
    let source =
      fs::read_to_string(&source_path).unwrap_or_else(|err| panic!("failed to read {}: {err}", source_path.display()));
    let expected_cmd = format!("cargo run -p fraktor-examples --example {example}");
    let has_header_cmd = source
      .lines()
      .take_while(|line| {
        let trimmed = line.trim();
        trimmed.is_empty() || trimmed.starts_with("//")
      })
      .any(|line| line.starts_with("//!") && line.contains(&expected_cmd));
    assert!(has_header_cmd, "{} must document `{expected_cmd}` in its leading `//!` header", source_path.display());
  }
}

#[test]
fn every_example_matches_its_expected_stdout() {
  let root = manifest_dir();
  let examples = stems_with_extension(&root.join("examples"), "rs");
  assert!(!examples.is_empty(), "expected at least one runnable example under examples/examples/");

  let workspace_root = root.parent().expect("examples crate sits under workspace root");
  let binary_dir = &build_examples(workspace_root);
  let expected_dir = &root.join("expected");
  thread::scope(|scope| {
    for example in &examples {
      scope.spawn(move || {
        let expected_path = expected_dir.join(format!("{example}.out"));
        let expected = fs::read_to_string(&expected_path)
          .unwrap_or_else(|err| panic!("failed to read {}: {err}", expected_path.display()));
        let actual = run_example_binary(workspace_root, binary_dir, example);
        verify_output(example, &actual, &expected).unwrap_or_else(|err| panic!("{err}"));
      });
    }
  });
}

#[test]
fn broken_expected_output_fails_verification() {
  let result = verify_output("smoke_hello", "hello, fraktor\n", "hello, broken\n");
  let err = result.expect_err("corrupted expected output must fail verification");
  assert!(err.contains("hello, broken"), "error should include expected output: {err}");
  assert!(err.contains("hello, fraktor"), "error should include actual output: {err}");
}
