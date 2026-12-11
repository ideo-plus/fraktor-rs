// SPDX-License-Identifier: Apache-2.0

//! Shared helpers for runnable `fraktor-examples` binaries and output verification.

pub mod adaptor_greeter;
pub mod typed_iot_tutorial;
pub mod typed_mini_bank_account;
pub mod typed_mini_chatroom;

use std::io::{self, Write};

/// Runs an example entry point against locked standard output without using `println!`.
///
/// # Errors
///
/// Returns any I/O error raised while writing or flushing standard output.
pub fn run_example<F>(entry: F) -> io::Result<()>
where
  F: FnOnce(&mut dyn Write) -> io::Result<()>,
{
  let mut stdout = io::stdout().lock();
  entry(&mut stdout)?;
  stdout.flush()
}

/// Compares actual example stdout against its expected output file contents.
///
/// # Errors
///
/// Returns a diagnostic message containing both expected and actual output when they differ.
pub fn verify_output(example: &str, actual: &str, expected: &str) -> Result<(), String> {
  let normalized_actual = actual.replace("\r\n", "\n");
  let normalized_expected = expected.replace("\r\n", "\n");
  if normalized_actual == normalized_expected {
    return Ok(());
  }
  Err(format!(
    "example `{example}` stdout mismatch\n--- expected ---\n{normalized_expected}--- actual ---\n{normalized_actual}"
  ))
}
