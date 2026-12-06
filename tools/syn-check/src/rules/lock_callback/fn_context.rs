use std::collections::{BTreeMap, BTreeSet};

use quote::ToTokens;
use syn::{
  Block, FnArg, GenericArgument, GenericParam, Generics, Pat, PatIdent, PathArguments, ReturnType, Signature, Type,
  TypeParamBound, WherePredicate,
  visit::{self, Visit},
};

use super::FileFacts;

/// What the scan of one function body knows besides the body: the trait
/// bounds of the generics in scope, what the file declares (the functions that
/// return a lock guard, the types of the struct fields), and the local names
/// that hold a callable value.
pub(super) struct FnContext<'a> {
  /// Per generic parameter in scope, its trait bounds with the traits each
  /// implies (`Ord` brings `PartialOrd`, `Eq` and `PartialEq`).
  by_param: BTreeMap<String, BTreeSet<String>>,
  /// Per parameter, the traits that bound the generics its declared type holds
  /// by value. `message: &T` with `T: PartialEq` maps `message` to
  /// `PartialEq`.
  param_traits: BTreeMap<String, BTreeSet<String>>,
  /// The traits that bound the generics the return type holds by value.
  return_traits: BTreeSet<String>,
  facts: &'a FileFacts,
  /// Names bound by a parameter or a pattern in the body. Calling one calls a
  /// closure or a function value. The scan leaves out a name whose binding in
  /// scope is a closure literal, which is written right there.
  callables: BTreeSet<String>,
  /// Parameters whose type is a closure: `impl FnMut(..)`, `&dyn Fn(..)`,
  /// `Box<dyn FnOnce(..)>` or a generic bounded by one of them.
  closure_params: BTreeSet<String>,
}

impl<'a> FnContext<'a> {
  pub(super) fn new(generics: &[&Generics], signature: &Signature, body: &Block, facts: &'a FileFacts) -> Self {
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
          param_traits.insert(name, carried_traits(&typed.ty, &by_param));
        }
      }
    }
    let return_traits = match &signature.output {
      | ReturnType::Type(_, output) => carried_traits(output, &by_param),
      | ReturnType::Default => BTreeSet::new(),
    };
    bindings.visit_block(body);
    let callables = bindings.names;
    Self { by_param, param_traits, return_traits, facts, callables, closure_params }
  }

  /// Whether `name` is a parameter whose type holds a generic bounded by
  /// `trait_name` by value.
  pub(super) fn param_has_bound(&self, name: &str, trait_name: &str) -> bool {
    self.param_traits.get(name).is_some_and(|traits| traits.contains(trait_name))
  }

  /// Whether the return type holds a generic bounded by `trait_name` by value.
  pub(super) fn returns_bound(&self, trait_name: &str) -> bool {
    self.return_traits.contains(trait_name)
  }

  /// Whether a field named `name`, declared in a struct of the file, holds a
  /// generic bounded by `trait_name` by value. `None` when the file declares
  /// no such field.
  pub(super) fn field_holds_bound(&self, name: &str, trait_name: &str) -> Option<bool> {
    let types = self.facts.fields.get(name)?;
    Some(types.iter().any(|ty| carried_traits(ty, &self.by_param).contains(trait_name)))
  }

  /// Whether a field named `name`, declared in a struct of the file, holds a
  /// trait object (`Arc<dyn EventSink>`, `Box<dyn FnOnce()>`) or a generic
  /// bounded by a closure trait. Dropping such a value runs a `Drop` the
  /// caller does not own.
  pub(super) fn field_holds_foreign(&self, name: &str) -> bool {
    self.facts.fields.get(name).is_some_and(|types| types.iter().any(|ty| holds_foreign(ty, &self.by_param)))
  }

  pub(super) fn is_guard_fn(&self, name: &str) -> bool {
    self.facts.guard_fns.contains(name)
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

/// The containers whose `clone` and comparisons run those of their elements.
/// A generic inside any other type, such as `Arc<T>` or `Behavior<T>`, is not
/// held by value: cloning the outer type need not clone the generic.
const BY_VALUE_CONTAINERS: [&str; 16] = [
  "Option",
  "Result",
  "Box",
  "Vec",
  "VecDeque",
  "LinkedList",
  "BinaryHeap",
  "BTreeMap",
  "BTreeSet",
  "HashMap",
  "HashSet",
  "Mutex",
  "RwLock",
  "RefCell",
  "Cell",
  "LockCell",
];

/// The traits, with the ones they imply, that bound the generics `ty` holds by
/// value: the generic itself, behind a reference, in a slice, array or tuple,
/// or in a [`BY_VALUE_CONTAINERS`] type.
fn carried_traits(ty: &Type, by_param: &BTreeMap<String, BTreeSet<String>>) -> BTreeSet<String> {
  match ty {
    | Type::Path(path) if path.qself.is_none() => {
      if let Some(ident) = path.path.get_ident() {
        return by_param.get(&ident.to_string()).cloned().unwrap_or_default();
      }
      let Some(last) = path.path.segments.last() else {
        return BTreeSet::new();
      };
      if !BY_VALUE_CONTAINERS.contains(&last.ident.to_string().as_str()) {
        return BTreeSet::new();
      }
      let PathArguments::AngleBracketed(arguments) = &last.arguments else {
        return BTreeSet::new();
      };
      arguments
        .args
        .iter()
        .filter_map(|argument| match argument {
          | GenericArgument::Type(inner) => Some(carried_traits(inner, by_param)),
          | _ => None,
        })
        .flatten()
        .collect()
    },
    | Type::Reference(reference) => carried_traits(&reference.elem, by_param),
    | Type::Slice(slice) => carried_traits(&slice.elem, by_param),
    | Type::Array(array) => carried_traits(&array.elem, by_param),
    | Type::Paren(paren) => carried_traits(&paren.elem, by_param),
    | Type::Group(group) => carried_traits(&group.elem, by_param),
    | Type::Tuple(tuple) => tuple.elems.iter().flat_map(|elem| carried_traits(elem, by_param)).collect(),
    | _ => BTreeSet::new(),
  }
}

/// The last segment of every trait bound, with the traits it implies, per
/// generic parameter, from the parameter lists and the `where` clauses.
fn bounds_by_param(generics: &[&Generics]) -> BTreeMap<String, BTreeSet<String>> {
  let mut by_param: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
  for generics in generics {
    for param in &generics.params {
      if let GenericParam::Type(param) = param {
        by_param
          .entry(param.ident.to_string())
          .or_default()
          .extend(trait_names(param.bounds.iter()).flat_map(|b| implied(&b)));
      }
    }
    for predicate in generics.where_clause.iter().flat_map(|clause| clause.predicates.iter()) {
      if let WherePredicate::Type(predicate) = predicate {
        let name = predicate.bounded_ty.to_token_stream().to_string();
        by_param.entry(name).or_default().extend(trait_names(predicate.bounds.iter()).flat_map(|b| implied(&b)));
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

/// Whether `ty` holds a trait object or a generic bounded by a closure trait
/// anywhere in it.
fn holds_foreign(ty: &Type, by_param: &BTreeMap<String, BTreeSet<String>>) -> bool {
  struct Finder<'b>(bool, &'b BTreeMap<String, BTreeSet<String>>);
  impl<'ast> Visit<'ast> for Finder<'_> {
    fn visit_type_trait_object(&mut self, _object: &'ast syn::TypeTraitObject) {
      self.0 = true;
    }

    fn visit_type(&mut self, ty: &'ast Type) {
      if is_closure_type(ty, self.1) {
        self.0 = true;
      }
      visit::visit_type(self, ty);
    }
  }
  let mut finder = Finder(false, by_param);
  finder.visit_type(ty);
  finder.0
}

fn is_closure_type(ty: &Type, by_param: &BTreeMap<String, BTreeSet<String>>) -> bool {
  if let Type::Reference(reference) = ty {
    return is_closure_type(&reference.elem, by_param);
  }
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
}

impl<'ast> Visit<'ast> for Bindings {
  fn visit_pat_ident(&mut self, pat: &'ast PatIdent) {
    self.names.insert(pat.ident.to_string());
    visit::visit_pat_ident(self, pat);
  }

  fn visit_item(&mut self, _item: &'ast syn::Item) {}
}
