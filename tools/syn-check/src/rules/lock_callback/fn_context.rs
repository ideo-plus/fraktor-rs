use std::collections::{BTreeMap, BTreeSet};

use quote::ToTokens;
use syn::{
  Block, Expr, FnArg, GenericParam, Generics, Local, Pat, PatIdent, ReturnType, Signature, Type, TypeParamBound,
  WherePredicate,
  visit::{self, Visit},
};

/// What the scan of one function body knows besides the body: the trait
/// bounds of the generics in scope, the functions of the file that return a
/// lock guard, and the local names that hold a callable value.
pub(super) struct FnContext<'a> {
  /// Per parameter, the traits that the generics named in its declared type
  /// are bounded by, with the traits each implies (`Ord` brings `PartialOrd`,
  /// `Eq` and `PartialEq`). `message: &T` with `T: PartialEq` maps
  /// `message` to `PartialEq`.
  param_traits: BTreeMap<String, BTreeSet<String>>,
  /// The traits that the generics named in the return type are bounded by.
  return_traits: BTreeSet<String>,
  guard_fns: &'a BTreeSet<String>,
  /// Names bound by a parameter or a pattern in the body. Calling one calls a
  /// closure or a function value. A `let` that binds a closure literal is left
  /// out: that closure is written right there.
  callables: BTreeSet<String>,
  /// Parameters whose type is a closure: `impl FnMut(..)`, `&dyn Fn(..)`,
  /// `Box<dyn FnOnce(..)>` or a generic bounded by one of them.
  closure_params: BTreeSet<String>,
}

impl<'a> FnContext<'a> {
  pub(super) fn new(
    generics: &[&Generics],
    signature: &Signature,
    body: &Block,
    guard_fns: &'a BTreeSet<String>,
  ) -> Self {
    let by_param = bounds_by_param(generics);
    let mut param_traits = BTreeMap::new();
    let mut bindings = Bindings::default();
    let mut closure_params = BTreeSet::new();
    for input in &signature.inputs {
      if let FnArg::Typed(typed) = input {
        bindings.visit_pat(&typed.pat);
        if let Pat::Ident(ident) = typed.pat.as_ref() {
          let name = ident.ident.to_string();
          if is_closure_type(&typed.ty, &by_param) {
            closure_params.insert(name.clone());
          }
          param_traits.insert(name, traits_of_generics_in(&typed.ty, &by_param));
        }
      }
    }
    let return_traits = match &signature.output {
      | ReturnType::Type(_, output) => traits_of_generics_in(output, &by_param),
      | ReturnType::Default => BTreeSet::new(),
    };
    bindings.visit_block(body);
    let callables = bindings.names.difference(&bindings.closure_literals).cloned().collect();
    Self { param_traits, return_traits, guard_fns, callables, closure_params }
  }

  /// Whether `name` is a parameter whose type names a generic bounded by
  /// `trait_name`.
  pub(super) fn param_has_bound(&self, name: &str, trait_name: &str) -> bool {
    self.param_traits.get(name).is_some_and(|traits| traits.contains(trait_name))
  }

  /// Whether the return type names a generic bounded by `trait_name`.
  pub(super) fn returns_bound(&self, trait_name: &str) -> bool {
    self.return_traits.contains(trait_name)
  }

  pub(super) fn is_guard_fn(&self, name: &str) -> bool {
    self.guard_fns.contains(name)
  }

  /// Whether `name` is a local value that a call runs. A name that starts with
  /// an upper-case letter is a tuple struct or a variant, not a value.
  pub(super) fn is_callable(&self, name: &str) -> bool {
    name.starts_with(|first: char| first.is_lowercase() || first == '_') && self.callables.contains(name)
  }

  pub(super) fn is_closure_param(&self, name: &str) -> bool {
    self.closure_params.contains(name)
  }
}

/// The traits, with the ones they imply, that bound the generics named in `ty`.
fn traits_of_generics_in(ty: &Type, by_param: &BTreeMap<String, BTreeSet<String>>) -> BTreeSet<String> {
  struct Finder<'m> {
    by_param: &'m BTreeMap<String, BTreeSet<String>>,
    traits: BTreeSet<String>,
  }
  impl<'ast> Visit<'ast> for Finder<'_> {
    fn visit_type_path(&mut self, path: &'ast syn::TypePath) {
      if path.qself.is_none()
        && let Some(ident) = path.path.get_ident()
        && let Some(bounds) = self.by_param.get(&ident.to_string())
      {
        self.traits.extend(bounds.iter().flat_map(|bound| implied(bound)));
      }
      visit::visit_type_path(self, path);
    }
  }
  let mut finder = Finder { by_param, traits: BTreeSet::new() };
  finder.visit_type(ty);
  finder.traits
}

/// The last segment of every trait bound, per generic parameter, from the
/// parameter lists and the `where` clauses.
fn bounds_by_param(generics: &[&Generics]) -> BTreeMap<String, BTreeSet<String>> {
  let mut by_param: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
  for generics in generics {
    for param in &generics.params {
      if let GenericParam::Type(param) = param {
        by_param.entry(param.ident.to_string()).or_default().extend(trait_names(param.bounds.iter()));
      }
    }
    for predicate in generics.where_clause.iter().flat_map(|clause| clause.predicates.iter()) {
      if let WherePredicate::Type(predicate) = predicate {
        let name = predicate.bounded_ty.to_token_stream().to_string();
        by_param.entry(name).or_default().extend(trait_names(predicate.bounds.iter()));
      }
    }
  }
  by_param
}

fn trait_names<'b>(bounds: impl Iterator<Item = &'b TypeParamBound>) -> impl Iterator<Item = String> {
  bounds.filter_map(|bound| match bound {
    | TypeParamBound::Trait(bound) => bound.path.segments.last().map(|segment| segment.ident.to_string()),
    | _ => None,
  })
}

fn implied(bound: &str) -> Vec<String> {
  let names: &[&str] = match bound {
    | "Ord" => &["Ord", "PartialOrd", "Eq", "PartialEq"],
    | "PartialOrd" => &["PartialOrd", "PartialEq"],
    | "Eq" => &["Eq", "PartialEq"],
    | _ => return vec![bound.to_string()],
  };
  names.iter().map(|name| (*name).to_string()).collect()
}

const CLOSURE_TRAITS: [&str; 3] = ["Fn", "FnMut", "FnOnce"];

fn is_closure_type(ty: &Type, by_param: &BTreeMap<String, BTreeSet<String>>) -> bool {
  if let Type::Path(path) = ty
    && path.qself.is_none()
    && let Some(ident) = path.path.get_ident()
    && let Some(bounds) = by_param.get(&ident.to_string())
  {
    return bounds.iter().any(|bound| CLOSURE_TRAITS.contains(&bound.as_str()));
  }
  struct Finder(bool);
  impl<'ast> Visit<'ast> for Finder {
    fn visit_trait_bound(&mut self, bound: &'ast syn::TraitBound) {
      if bound.path.segments.last().is_some_and(|segment| CLOSURE_TRAITS.contains(&segment.ident.to_string().as_str()))
      {
        self.0 = true;
      }
      visit::visit_trait_bound(self, bound);
    }
  }
  let mut finder = Finder(false);
  finder.visit_type(ty);
  finder.0
}

#[derive(Default)]
struct Bindings {
  names: BTreeSet<String>,
  closure_literals: BTreeSet<String>,
}

impl<'ast> Visit<'ast> for Bindings {
  fn visit_pat_ident(&mut self, pat: &'ast PatIdent) {
    self.names.insert(pat.ident.to_string());
    visit::visit_pat_ident(self, pat);
  }

  fn visit_local(&mut self, local: &'ast Local) {
    if let Pat::Ident(ident) = &local.pat
      && local.init.as_ref().is_some_and(|init| matches!(init.expr.as_ref(), Expr::Closure(_)))
    {
      self.closure_literals.insert(ident.ident.to_string());
    }
    visit::visit_local(self, local);
  }

  fn visit_item(&mut self, _item: &'ast syn::Item) {}
}
