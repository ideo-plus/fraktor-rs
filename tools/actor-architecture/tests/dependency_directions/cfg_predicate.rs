// SPDX-License-Identifier: Apache-2.0

use syn::{punctuated::Punctuated, Attribute, Meta, Token};

pub(super) fn requires_test(attrs: &[Attribute]) -> bool {
  let mut options = Vec::new();
  let mut predicates = Vec::new();
  for attr in attrs.iter().filter(|attr| attr.path().is_ident("cfg")) {
    if let Ok(predicate) = attr.parse_args::<Meta>() {
      predicates.push(Predicate::from_meta(predicate, &mut options));
    }
  }
  !Predicate::All(predicates).satisfiable(&mut vec![None; options.len()])
}

enum Predicate {
  Test,
  Option(usize),
  All(Vec<Predicate>),
  Any(Vec<Predicate>),
  Not(Box<Predicate>),
}

impl Predicate {
  fn from_meta(meta: Meta, options: &mut Vec<Meta>) -> Self {
    if let Meta::Path(path) = &meta {
      if path.is_ident("test") {
        return Self::Test;
      }
    }
    if let Meta::List(list) = &meta {
      if list.path.is_ident("all") || list.path.is_ident("any") || list.path.is_ident("not") {
        if let Ok(args) = list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated) {
          let mut predicates = args.into_iter().map(|arg| Self::from_meta(arg, options));
          if list.path.is_ident("all") {
            return Self::All(predicates.collect());
          }
          if list.path.is_ident("any") {
            return Self::Any(predicates.collect());
          }
          if let (Some(predicate), None) = (predicates.next(), predicates.next()) {
            return Self::Not(Box::new(predicate));
          }
        }
      }
    }
    let option = match options.iter().position(|existing| *existing == meta) {
      | Some(index) => index,
      | None => {
        options.push(meta);
        options.len() - 1
      },
    };
    Self::Option(option)
  }

  fn satisfiable(&self, assignments: &mut [Option<bool>]) -> bool {
    if let Some(value) = self.evaluate(assignments) {
      return value;
    }
    let next = assignments.iter().position(Option::is_none).expect("unresolved option");
    assignments[next] = Some(false);
    let mut possible = self.satisfiable(assignments);
    if !possible {
      assignments[next] = Some(true);
      possible = self.satisfiable(assignments);
    }
    assignments[next] = None;
    possible
  }

  fn evaluate(&self, assignments: &[Option<bool>]) -> Option<bool> {
    match self {
      | Self::Test => Some(false),
      | Self::Option(index) => assignments[*index],
      | Self::All(predicates) => combine(predicates, assignments, false),
      | Self::Any(predicates) => combine(predicates, assignments, true),
      | Self::Not(predicate) => predicate.evaluate(assignments).map(|value| !value),
    }
  }
}

fn combine(predicates: &[Predicate], assignments: &[Option<bool>], decisive: bool) -> Option<bool> {
  let mut known = Some(!decisive);
  for value in predicates.iter().map(|predicate| predicate.evaluate(assignments)) {
    if value == Some(decisive) {
      return value;
    }
    if value.is_none() {
      known = None;
    }
  }
  known
}
