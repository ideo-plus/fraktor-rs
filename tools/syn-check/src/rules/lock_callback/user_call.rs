use syn::{BinOp, Expr, ExprBinary, ExprCall, ExprMethodCall};

use super::fn_context::FnContext;

/// The methods that clone the element type.
const CLONE_METHODS: [&str; 5] = ["clone", "cloned", "clone_from", "to_vec", "to_owned"];

/// The methods that compare with the element type, keyed by the trait whose
/// implementation they run.
const COMPARE_METHODS: [(&str, &[&str]); 3] = [
  ("PartialEq", &["eq", "ne", "contains"]),
  ("PartialOrd", &["partial_cmp", "lt", "le", "gt", "ge"]),
  ("Ord", &["cmp", "binary_search"]),
];

/// What a method call under a live guard runs, when it runs code the caller
/// does not own.
///
/// `Clone` counts when the receiver is a parameter typed with a generic
/// bounded by `Clone`, or the function returns such a generic. A comparison
/// counts when the receiver or an argument is a parameter typed with a generic
/// bounded by the trait.
pub(super) fn method(call: &ExprMethodCall, cx: &FnContext<'_>) -> Option<String> {
  let name = call.method.to_string();
  if (name == "wake" || name == "wake_by_ref") && call.args.is_empty() {
    return Some(format!("`Waker::{name}`"));
  }
  if CLONE_METHODS.contains(&name.as_str()) && (param_with(&call.receiver, "Clone", cx) || cx.returns_bound("Clone")) {
    return Some(format!("`{name}`（`Clone` の実装）"));
  }
  let (trait_name, _) = COMPARE_METHODS.iter().find(|(_, methods)| methods.contains(&name.as_str()))?;
  let operands = core::iter::once(call.receiver.as_ref()).chain(call.args.iter());
  operands
    .into_iter()
    .any(|operand| param_with(operand, trait_name, cx))
    .then(|| format!("`{name}`（`{trait_name}` の実装）"))
}

/// A call of a closure or a function value: a local name that holds one, a
/// field, or the result of another expression.
pub(super) fn call(call: &ExprCall, cx: &FnContext<'_>) -> Option<String> {
  match strip_parens(&call.func) {
    | Expr::Path(path) => {
      let ident = path.path.get_ident()?.to_string();
      cx.is_callable(&ident).then(|| format!("クロージャ `{ident}`"))
    },
    | Expr::Field(_) | Expr::MethodCall(_) | Expr::Index(_) | Expr::Call(_) => {
      Some("フィールドか式が持つクロージャ".to_string())
    },
    | _ => None,
  }
}

/// A closure parameter handed to a method, such as `iter.for_each(f)`, which
/// calls it there.
pub(super) fn closure_argument(argument: &Expr, cx: &FnContext<'_>) -> Option<String> {
  let inner = match strip_parens(argument) {
    | Expr::Reference(reference) => strip_parens(&reference.expr),
    | other => other,
  };
  let Expr::Path(path) = inner else {
    return None;
  };
  let ident = path.path.get_ident()?.to_string();
  cx.is_closure_param(&ident).then(|| format!("クロージャ `{ident}`（引数に渡した先で呼ばれる）"))
}

/// A comparison operator with an operand that is a parameter typed with a
/// generic bounded by the trait the operator runs.
pub(super) fn binary(binary: &ExprBinary, cx: &FnContext<'_>) -> Option<String> {
  let (symbol, trait_name) = match binary.op {
    | BinOp::Eq(_) => ("==", "PartialEq"),
    | BinOp::Ne(_) => ("!=", "PartialEq"),
    | BinOp::Lt(_) => ("<", "PartialOrd"),
    | BinOp::Le(_) => ("<=", "PartialOrd"),
    | BinOp::Gt(_) => (">", "PartialOrd"),
    | BinOp::Ge(_) => (">=", "PartialOrd"),
    | _ => return None,
  };
  (param_with(&binary.left, trait_name, cx) || param_with(&binary.right, trait_name, cx))
    .then(|| format!("`{symbol}`（`{trait_name}` の実装）"))
}

/// Whether `operand` is, after `&`, `*` and parentheses, a parameter typed
/// with a generic bounded by `trait_name`.
fn param_with(operand: &Expr, trait_name: &str, cx: &FnContext<'_>) -> bool {
  match strip_parens(operand) {
    | Expr::Reference(reference) => param_with(&reference.expr, trait_name, cx),
    | Expr::Unary(unary) => param_with(&unary.expr, trait_name, cx),
    | Expr::Path(path) => path.path.get_ident().is_some_and(|ident| cx.param_has_bound(&ident.to_string(), trait_name)),
    | _ => false,
  }
}

fn strip_parens(expr: &Expr) -> &Expr {
  match expr {
    | Expr::Paren(paren) => strip_parens(&paren.expr),
    | Expr::Group(group) => strip_parens(&group.expr),
    | other => other,
  }
}
