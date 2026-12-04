use std::collections::BTreeSet;

use quote::ToTokens;
use syn::Meta;

use crate::ast;

/// The predicate of a `cfg` attribute.
///
/// Each configuration option (`test`, `unix`, `feature = "std"`, ...) is an
/// independent truth value. A predicate this does not know, such as a
/// malformed `not(a, b)`, is one opaque option.
pub(super) enum CfgPredicate {
  ConfigOption(String),
  All(Vec<CfgPredicate>),
  Any(Vec<CfgPredicate>),
  Not(Box<CfgPredicate>),
}

impl CfgPredicate {
  /// The predicate of an attribute whose body is `body`, the text between
  /// `#[` and `]`. `None` when the attribute is not a `cfg`.
  pub(super) fn of_attribute_body(body: &str) -> Option<Self> {
    Self::of_cfg(&syn::parse_str::<Meta>(body).ok()?)
  }

  /// The predicate of `cfg(..)`, or `None` when `meta` is not a `cfg`.
  pub(super) fn of_cfg(meta: &Meta) -> Option<Self> {
    match meta {
      | Meta::List(list) if list.path.is_ident("cfg") => match ast::meta_arguments(list).as_slice() {
        | [predicate] => Some(Self::of(predicate)),
        | _ => None,
      },
      | _ => None,
    }
  }

  fn of(meta: &Meta) -> Self {
    if let Meta::List(list) = meta {
      let arguments = ast::meta_arguments(list);
      if list.path.is_ident("all") {
        return Self::All(arguments.iter().map(Self::of).collect());
      }
      if list.path.is_ident("any") {
        return Self::Any(arguments.iter().map(Self::of).collect());
      }
      if list.path.is_ident("not")
        && let [negated] = arguments.as_slice()
      {
        return Self::Not(Box::new(Self::of(negated)));
      }
    }
    Self::ConfigOption(meta.to_token_stream().to_string())
  }

  /// Whether the build that runs the tests and a build that does not can
  /// disagree on this predicate, for some setting of the other options.
  ///
  /// `all(test, ..)` holds only in tests, `not(test)` only outside them, and
  /// `any(test, feature = "x")` in tests and in builds with the feature. All
  /// three put code in one build and not in the other.
  pub(super) fn depends_on_test(&self) -> bool {
    self.any_setting(|in_tests, outside_tests| in_tests != outside_tests)
  }

  /// Whether the predicate holds in no build that does not run the tests.
  /// `all(test, ..)` does; `not(test)` and `any(test, ..)` do not.
  pub(super) fn requires_test(&self) -> bool {
    !self.any_setting(|_, outside_tests| outside_tests)
  }

  /// Whether `found` is true for some setting of the options other than
  /// `test`. It gets the value of the predicate with `test` on and with it off.
  fn any_setting(&self, found: impl Fn(bool, bool) -> bool) -> bool {
    let mut others = BTreeSet::new();
    self.collect_options(&mut others);
    others.remove("test");
    let others: Vec<&str> = others.iter().map(String::as_str).collect();
    (0..1_u64 << others.len()).any(|setting| {
      let enabled =
        |option: &str| others.iter().position(|other| *other == option).is_some_and(|bit| (setting >> bit) & 1 == 1);
      found(self.holds(&|option: &str| option == "test" || enabled(option)), self.holds(&enabled))
    })
  }

  fn holds(&self, enabled: &dyn Fn(&str) -> bool) -> bool {
    match self {
      | Self::ConfigOption(option) => enabled(option),
      | Self::All(predicates) => predicates.iter().all(|predicate| predicate.holds(enabled)),
      | Self::Any(predicates) => predicates.iter().any(|predicate| predicate.holds(enabled)),
      | Self::Not(predicate) => !predicate.holds(enabled),
    }
  }

  fn collect_options(&self, options: &mut BTreeSet<String>) {
    match self {
      | Self::ConfigOption(option) => {
        options.insert(option.clone());
      },
      | Self::All(predicates) | Self::Any(predicates) => {
        predicates.iter().for_each(|predicate| predicate.collect_options(options));
      },
      | Self::Not(predicate) => predicate.collect_options(options),
    }
  }
}
