// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeMap, fs};

use archunit::{CargoProject, DependencyReference, ImportKind};
use syn::{punctuated::Punctuated, spanned::Spanned, Item, Meta, Token};

use super::{actor_crate, test_source};

pub(super) fn violations(project: &CargoProject, references: &[DependencyReference]) -> Vec<String> {
  let mut findings = Vec::new();
  for target in project.targets() {
    let file = target.source().identifier();
    if actor_crate(file).is_some() && test_source(file) && !target.is_dev_only() {
      findings.push(format!("{file}: non-test Cargo target uses a test source file"));
    }
  }

  let mut imports = BTreeMap::<_, Vec<_>>::new();
  for reference in references.iter().filter(|reference| reference.kind() == ImportKind::Mod) {
    let source = reference.source();
    let Some(target) = reference.internal_target() else { continue };
    if actor_crate(source).is_some() && !test_source(source) && test_source(target) {
      let module = reference.referenced_path().rsplit("::").next().expect("module name");
      imports.entry(source).or_default().push((reference.line(), module, target));
    }
  }
  for (file, imports) in imports {
    let source = fs::read_to_string(project.root().join(file)).expect("read module declarations");
    let parsed = syn::parse_file(&source).expect("parse module declarations");
    let mut guarded = BTreeMap::new();
    guarded_modules(&parsed.items, false, &mut guarded);
    for (line, module, target) in imports {
      if guarded.get(&(line, module.to_owned())) != Some(&true) {
        findings.push(format!("{file}:{line}: module {target} must be gated by cfg(test)"));
      }
    }
  }
  findings
}

fn guarded_modules(items: &[Item], inherited_guard: bool, declarations: &mut BTreeMap<(usize, String), bool>) {
  for item in items {
    let Item::Mod(module) = item else { continue };
    let guarded = inherited_guard
      || module
        .attrs
        .iter()
        .any(|attr| attr.path().is_ident("cfg") && attr.parse_args::<Meta>().is_ok_and(|meta| requires_test(&meta)));
    declarations
      .entry((module.span().start().line, module.ident.to_string()))
      .and_modify(|previous| *previous &= guarded)
      .or_insert(guarded);
    if let Some((_, children)) = &module.content {
      guarded_modules(children, guarded, declarations);
    }
  }
}

fn requires_test(predicate: &Meta) -> bool {
  match predicate {
    | Meta::Path(path) => path.is_ident("test"),
    | Meta::List(list) => {
      let Ok(children) = list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated) else {
        return false;
      };
      if list.path.is_ident("all") {
        children.iter().any(requires_test)
      } else {
        list.path.is_ident("any") && !children.is_empty() && children.iter().all(requires_test)
      }
    },
    | Meta::NameValue(_) => false,
  }
}
