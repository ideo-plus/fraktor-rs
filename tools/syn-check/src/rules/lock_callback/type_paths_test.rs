use std::collections::BTreeSet;

use syn::{ItemUse, Path, parse_str};

use super::TypePaths;
use crate::rules::lock_callback::ResolveScope;

fn path(src: &str) -> Path {
  parse_str(src).expect("valid path")
}

fn item_use(src: &str) -> ItemUse {
  parse_str(src).expect("valid use")
}

fn scope(module: &[&str], shadowed: &[&str]) -> ResolveScope {
  ResolveScope {
    module:   module.iter().map(ToString::to_string).collect(),
    shadowed: shadowed.iter().map(ToString::to_string).collect(),
  }
}

#[test]
fn resolves_structs_and_aliases_across_modules_and_uses() {
  let mut paths = TypePaths::default();
  paths.add_module(&["sinks".to_string()]);
  paths.add_module(&["counts".to_string()]);
  paths.add_module(&["imported".to_string()]);
  paths.add_module(&["api".to_string()]);

  assert_eq!(paths.add_alias(&["sinks".to_string()], "Shared"), "sinks::Shared");
  assert_eq!(paths.add_alias(&["counts".to_string()], "Shared"), "counts::Shared");
  assert_eq!(paths.add_struct(&["sinks".to_string()], "Holder"), "sinks::Holder");
  assert_eq!(paths.add_struct(&["counts".to_string()], "Holder"), "counts::Holder");

  paths.add_use(&["imported".to_string()], &item_use("use super::sinks::{self, Shared as S};"));
  paths.add_use(&["api".to_string()], &item_use("pub use super::sinks::Shared;"));

  let root = scope(&[], &[]);
  let imported = scope(&["imported"], &[]);
  let sinks = scope(&["sinks"], &[]);

  assert_eq!(paths.resolve_alias(&root, &path("sinks::Shared")).as_deref(), Some("sinks::Shared"));
  assert_eq!(paths.resolve_alias(&root, &path("self::counts::Shared")).as_deref(), Some("counts::Shared"));
  assert_eq!(paths.resolve_alias(&root, &path("api::Shared")).as_deref(), Some("sinks::Shared"));
  assert_eq!(paths.resolve_alias(&imported, &path("S")).as_deref(), Some("sinks::Shared"));
  assert_eq!(paths.resolve_alias(&imported, &path("sinks::Shared")).as_deref(), Some("sinks::Shared"));
  assert_eq!(paths.resolve_struct(&imported, &path("sinks::Holder")).as_deref(), Some("sinks::Holder"));
  assert_eq!(paths.resolve_struct(&sinks, &path("Holder")).as_deref(), Some("sinks::Holder"));

  // Structs and aliases stay separate.
  assert_eq!(paths.resolve_struct(&root, &path("sinks::Shared")), None);
  assert_eq!(paths.resolve_alias(&root, &path("sinks::Holder")), None);
}

#[test]
fn leaves_external_crate_glob_shadowed_and_cyclic_paths_unresolved() {
  let mut paths = TypePaths::default();
  paths.add_module(&["a".to_string()]);
  paths.add_module(&["b".to_string()]);
  paths.add_alias(&[], "Shared");
  paths.add_use(&[], &item_use("use ::external::Shared;"));
  paths.add_use(&["a".to_string()], &item_use("use super::b::Loop;"));
  paths.add_use(&["b".to_string()], &item_use("use super::a::Loop;"));
  paths.add_use(&["b".to_string()], &item_use("use super::*;"));

  let root = scope(&[], &[]);
  let shadowed = ResolveScope { module: Vec::new(), shadowed: BTreeSet::from(["Shared".to_string()]) };

  assert_eq!(paths.resolve_alias(&root, &path("::Shared")), None);
  assert_eq!(paths.resolve_alias(&root, &path("crate::Shared")), None);
  assert_eq!(paths.resolve_alias(&shadowed, &path("Shared")), None);
  assert_eq!(paths.resolve_alias(&scope(&["a"], &[]), &path("Loop")), None);
  assert_eq!(paths.resolve_alias(&scope(&["b"], &[]), &path("Shared")), None);
}
