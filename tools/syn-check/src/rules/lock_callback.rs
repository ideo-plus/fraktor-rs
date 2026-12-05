mod fn_context;
mod scan;
mod user_call;

use std::collections::BTreeSet;

use syn::{
  Block, Generics, ImplItemFn, ItemFn, ItemImpl, ItemTrait, ReturnType, Signature, TraitItemFn, Type,
  visit::{self, Visit},
};

use crate::{check_context::CheckContext, paths, rule::Rule, sink::Sink, source_file::SourceFile};
use fn_context::FnContext;
use scan::Scan;

/// Forbids calling code the caller does not own while a lock guard is alive:
/// a method of a generic `T` reached through a trait bound in scope (`Clone`,
/// `PartialEq`, ...), a closure or function value, and `Waker::wake`.
///
/// The locks are not re-entrant, so such code that takes the same lock again
/// never returns. The guard and its live range are found from syntax alone;
/// `notes/lock-callback.md` lists what the rule sees and what it misses.
pub(crate) struct LockCallback;

impl Rule for LockCallback {
  fn id(&self) -> &'static str {
    "lock-callback"
  }

  /// Off until the violations on main are fixed (#1266). CI runs it as a
  /// warning with `--rules lock-callback`.
  fn default_enabled(&self) -> bool {
    false
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    if paths::is_test_or_build_output(file.path()) || paths::is_bench_or_example(file.path()) {
      return;
    }
    let Some(ast) = file.ast() else {
      return;
    };
    let mut guard_fns = GuardFns::default();
    guard_fns.visit_file(ast);
    let mut items = Items { guard_fns: &guard_fns.names, outer: Vec::new(), sink };
    items.visit_file(ast);
  }
}

/// The names of the functions in the file that return a lock guard, such as
/// `fn lock(&self) -> MutexGuard<'_, State>`.
#[derive(Default)]
struct GuardFns {
  names: BTreeSet<String>,
}

impl GuardFns {
  fn add(&mut self, signature: &Signature) {
    if let ReturnType::Type(_, output) = &signature.output
      && names_lock_guard(output)
    {
      self.names.insert(signature.ident.to_string());
    }
  }
}

impl<'ast> Visit<'ast> for GuardFns {
  fn visit_signature(&mut self, signature: &'ast Signature) {
    self.add(signature);
  }
}

/// Whether `ty` names a guard of a mutex or a read-write lock anywhere in it,
/// so that `Option<MutexGuard<..>>` counts too.
fn names_lock_guard(ty: &Type) -> bool {
  struct Finder(bool);
  impl<'ast> Visit<'ast> for Finder {
    fn visit_path_segment(&mut self, segment: &'ast syn::PathSegment) {
      let name = segment.ident.to_string();
      if name.ends_with("Guard") && (name.contains("Mutex") || name.contains("RwLock")) {
        self.0 = true;
      }
      visit::visit_path_segment(self, segment);
    }
  }
  let mut finder = Finder(false);
  finder.visit_type(ty);
  finder.0
}

/// Walks the items of a file and scans every function body, with the generics
/// of the enclosing `impl` or `trait` in scope.
struct Items<'a, 's> {
  guard_fns: &'a BTreeSet<String>,
  outer: Vec<&'a Generics>,
  sink: &'s mut Sink,
}

impl<'a> Items<'a, '_> {
  fn scan(&mut self, signature: &'a Signature, body: &'a Block) {
    let mut generics = self.outer.clone();
    generics.push(&signature.generics);
    let cx = FnContext::new(&generics, signature, body, self.guard_fns);
    Scan::new(&cx, self.sink).block(body, false);
  }
}

impl<'a> Visit<'a> for Items<'a, '_> {
  fn visit_item_impl(&mut self, item: &'a ItemImpl) {
    self.outer.push(&item.generics);
    visit::visit_item_impl(self, item);
    self.outer.pop();
  }

  fn visit_item_trait(&mut self, item: &'a ItemTrait) {
    self.outer.push(&item.generics);
    visit::visit_item_trait(self, item);
    self.outer.pop();
  }

  fn visit_item_fn(&mut self, item: &'a ItemFn) {
    let outer = core::mem::take(&mut self.outer);
    self.scan(&item.sig, &item.block);
    visit::visit_item_fn(self, item);
    self.outer = outer;
  }

  fn visit_impl_item_fn(&mut self, item: &'a ImplItemFn) {
    self.scan(&item.sig, &item.block);
    let outer = core::mem::take(&mut self.outer);
    visit::visit_impl_item_fn(self, item);
    self.outer = outer;
  }

  fn visit_trait_item_fn(&mut self, item: &'a TraitItemFn) {
    if let Some(body) = &item.default {
      self.scan(&item.sig, body);
    }
    let outer = core::mem::take(&mut self.outer);
    visit::visit_trait_item_fn(self, item);
    self.outer = outer;
  }
}
