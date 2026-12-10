//! Unit tests for [`IdGenerationError`](crate::id::IdGenerationError).

use alloc::string::ToString;

use crate::id::IdGenerationError;

use core::error;
#[test]
fn the_display_text_names_the_failure() {
  assert!(!IdGenerationError::EntropyUnavailable.to_string().is_empty());
}

// The error is reported to callers that box `core::error::Error`, so the
// implementation must expose the trait the port promises.
#[test]
fn the_error_implements_core_error() {
  fn as_core_error<'a>(error: &'a (dyn error::Error + 'static)) -> &'a (dyn error::Error + 'static) {
    error
  }
  let _ = as_core_error(&IdGenerationError::EntropyUnavailable);
}
