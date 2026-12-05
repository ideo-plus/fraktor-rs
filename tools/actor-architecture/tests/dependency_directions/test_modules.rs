// SPDX-License-Identifier: Apache-2.0

use std::{
  collections::{btree_map::Entry, BTreeMap, BTreeSet},
  fs,
};

use archunit::{CargoProject, DependencyReference, ImportKind};
use syn::{punctuated::Punctuated, spanned::Spanned, Item, Meta, Token};

use super::{actor_crate, test_source};

pub(super) struct ProductionModules<'a> {
  pub(super) files: BTreeSet<&'a str>,
  pub(super) violations: Vec<String>,
}

pub(super) fn production_modules<'a>(
  project: &'a CargoProject,
  references: &'a [DependencyReference],
) -> ProductionModules<'a> {
  let mut findings = Vec::new();
  let mut pending = Vec::new();
  for target in project.targets().iter().filter(|target| !target.is_dev_only()) {
    let file = target.source().identifier();
    if actor_crate(file).is_none() {
      continue;
    }
    if test_source(file) {
      findings.push(format!("{file}: non-test Cargo target uses a test source file"));
    } else {
      pending.push(file);
    }
  }

  let mut imports = BTreeMap::<_, BTreeSet<_>>::new();
  for reference in references.iter().filter(|reference| reference.kind() == ImportKind::Mod) {
    let source = reference.source();
    if let Some(target) = reference.internal_target() {
      let module = reference.referenced_path().rsplit("::").next().expect("module name");
      imports.entry(source).or_default().insert((reference.line(), module, target));
    }
  }

  let mut files = BTreeSet::new();
  while let Some(file) = pending.pop() {
    if !files.insert(file) {
      continue;
    }
    let Some(imports) = imports.get(file) else { continue };
    let source = fs::read_to_string(project.root().join(file)).expect("read module declarations");
    let parsed = syn::parse_file(&source).expect("parse module declarations");
    let mut declarations = ModuleDeclarations::default();
    declarations.inspect(&parsed.items, false);
    findings.extend(declarations.duplicates.iter().map(|(line, name)| {
      format!(
        "{file}:{line}: ArchUnitRust cannot inspect repeated inline module {name}; put cfg on items within one module"
      )
    }));
    for &(line, module, target) in imports {
      if target == file || declarations.test_only.get(&(line, module.to_owned())) == Some(&true) {
        continue;
      }
      if test_source(target) {
        findings.push(format!("{file}:{line}: module {target} must be gated by cfg(test)"));
      } else {
        pending.push(target);
      }
    }
  }
  ProductionModules { files, violations: findings }
}

#[derive(Default)]
struct ModuleDeclarations {
  test_only: BTreeMap<(usize, String), bool>,
  duplicates: Vec<(usize, String)>,
}

impl ModuleDeclarations {
  fn inspect(&mut self, items: &[Item], inherited_guard: bool) {
    let mut inline_modules = BTreeMap::new();
    for item in items {
      let Item::Mod(module) = item else { continue };
      let guarded = inherited_guard
        || module.attrs.iter().any(|attr| {
          attr.path().is_ident("cfg") && attr.parse_args::<Meta>().is_ok_and(|meta| outside_tests(&meta) == Some(false))
        });
      let line = module.span().start().line;
      let name = module.ident.to_string();
      self.test_only.entry((line, name.clone())).and_modify(|previous| *previous &= guarded).or_insert(guarded);
      if let Some((_, children)) = &module.content {
        match inline_modules.entry(name) {
          | Entry::Vacant(entry) => {
            entry.insert(guarded);
          },
          | Entry::Occupied(mut entry) => {
            *entry.get_mut() &= guarded;
            if !*entry.get() {
              self.duplicates.push((line, entry.key().clone()));
            }
          },
        }
        self.inspect(children, guarded);
      }
    }
  }
}

fn outside_tests(predicate: &Meta) -> Option<bool> {
  match predicate {
    | Meta::Path(path) => path.is_ident("test").then_some(false),
    | Meta::List(list) => {
      let children = list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated).ok()?;
      if list.path.is_ident("all") {
        combine_predicates(&children, false)
      } else if list.path.is_ident("any") {
        combine_predicates(&children, true)
      } else if list.path.is_ident("not") && children.len() == 1 {
        outside_tests(children.first()?).map(|value| !value)
      } else {
        None
      }
    },
    | Meta::NameValue(_) => None,
  }
}

fn combine_predicates(children: &Punctuated<Meta, Token![,]>, decisive: bool) -> Option<bool> {
  let mut known = Some(!decisive);
  for value in children.iter().map(outside_tests) {
    if value == Some(decisive) {
      return value;
    }
    if value.is_none() {
      known = None;
    }
  }
  known
}
