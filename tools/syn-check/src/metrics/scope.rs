// SPDX-License-Identifier: Apache-2.0

//! Path and attribute classification for crate names and `prod`/`test` scope.

use std::path::Path;

use syn::{Attribute, Meta};

use super::types::Scope;
use crate::{ast, paths};

/// Classifies a file path as `Scope::Test` or `Scope::Prod`.
///
/// Files named `tests.rs`, `*_test.rs`, `*_tests.rs`, or located under
/// `tests/`, `examples/`, or `benches/` are classified as `Scope::Test`.
pub fn file_scope(path: &Path, file_attrs: &[Attribute]) -> Scope {
  if is_test_path(path) || has_cfg_test(file_attrs) { Scope::Test } else { Scope::Prod }
}

/// Whether `path` itself belongs to test, example, or benchmark code.
pub fn is_test_path(path: &Path) -> bool {
  if paths::is_test_file_name(path) || paths::is_bench_or_example(path) {
    return true;
  }
  path.components().any(|component| component.as_os_str() == "tests")
}

/// Infers a stable crate name from `path`.
pub fn crate_name_for_path(path: &Path) -> String {
  let components: Vec<&str> = path.components().filter_map(|c| c.as_os_str().to_str()).collect();
  for window in components.windows(2) {
    if window[0] == "crates" || window[0] == "tools" {
      return window[1].to_string();
    }
  }
  if components.contains(&"examples") {
    return "examples".to_string();
  }
  if components.contains(&"scripts") {
    return "scripts".to_string();
  }
  "root".to_string()
}

/// Whether `attrs` contains a `#[cfg(test)]` (or `all(test, ...)` / `any(test, ...)`) guard.
pub fn has_cfg_test(attrs: &[Attribute]) -> bool {
  attrs.iter().any(attr_is_cfg_test)
}

/// Whether `attrs` contains a `#[test]` or `#[*::test]` attribute.
pub fn has_test_attr(attrs: &[Attribute]) -> bool {
  attrs.iter().any(|attr| attr.path().segments.last().is_some_and(|seg| seg.ident == "test"))
}

fn attr_is_cfg_test(attr: &Attribute) -> bool {
  if !attr.path().is_ident("cfg") {
    return false;
  }
  let Meta::List(list) = &attr.meta else {
    return false;
  };
  ast::meta_arguments(list).iter().any(meta_requires_test)
}

fn meta_requires_test(meta: &Meta) -> bool {
  match meta {
    | Meta::Path(path) => path.is_ident("test"),
    | Meta::List(list) if list.path.is_ident("all") || list.path.is_ident("any") => {
      ast::meta_arguments(list).iter().any(meta_requires_test)
    },
    | _ => false,
  }
}
