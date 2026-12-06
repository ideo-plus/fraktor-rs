use syn::{BinOp, Expr, ExprBinary, ExprCall, ExprMethodCall, Member};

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
/// A comparison counts when the receiver or an argument is a parameter whose
/// type holds a generic bounded by the trait. `Clone` is judged by
/// [`clones_bound_generic`].
pub(super) fn method(call: &ExprMethodCall, cx: &FnContext<'_>) -> Option<String> {
  let name = call.method.to_string();
  if (name == "wake" || name == "wake_by_ref") && call.args.is_empty() {
    return Some(format!("`Waker::{name}`"));
  }
  if CLONE_METHODS.contains(&name.as_str()) && clones_bound_generic(&call.receiver, cx) {
    return Some(format!("`{name}`（`Clone` の実装）"));
  }
  let (trait_name, _) = COMPARE_METHODS.iter().find(|(_, methods)| methods.contains(&name.as_str()))?;
  let operands = core::iter::once(call.receiver.as_ref()).chain(call.args.iter());
  operands
    .into_iter()
    .any(|operand| param_with(operand, trait_name, cx))
    .then(|| format!("`{name}`（`{trait_name}` の実装）"))
}

/// Whether cloning `receiver` clones a generic bounded by `Clone`.
///
/// When the receiver is reached through fields that a struct of the file
/// declares (`self.lock().messages.front()`), their declared types decide:
/// `messages: VecDeque<T>` holds `T` by value, `VecDeque<Arc<T>>` does not.
/// Otherwise the receiver must be a parameter whose type holds such a generic,
/// or the function must return one by value.
fn clones_bound_generic(receiver: &Expr, cx: &FnContext<'_>) -> bool {
  let declared: Vec<bool> =
    fields_on_the_way(receiver).iter().filter_map(|field| cx.field_holds_bound(field, "Clone")).collect();
  if !declared.is_empty() {
    return declared.contains(&true);
  }
  param_with(receiver, "Clone", cx) || cx.returns_bound("Clone")
}

/// The drop of the old value that an assignment under a live guard replaces,
/// when the place is reached through a field that holds a trait object or a
/// closure (#868: `*self.event_sink.lock() = Some(sink)`).
pub(super) fn replaced_value(left: &Expr, cx: &FnContext<'_>) -> Option<String> {
  let field = fields_on_the_way(left).into_iter().find(|field| cx.field_holds_foreign(field))?;
  Some(format!("代入で置き換えた `{field}` の古い値の `Drop`（取り出してガードの外で落とす）"))
}

/// The same drop when the place is written through a bound guard, judged by
/// the fields the guard was taken through
/// (`let mut slot = self.event_sink.lock(); *slot = Some(sink);`).
pub(super) fn replaced_through_guard(fields: &[String], cx: &FnContext<'_>) -> Option<String> {
  let field = fields.iter().find(|field| cx.field_holds_foreign(field))?;
  Some(format!("代入で置き換えた `{field}` の古い値の `Drop`（取り出してガードの外で落とす）"))
}

/// The calls, inside a `LockCell::with` section, of a closure the function
/// takes as an argument (`self.gate.with(|gate| read(&gate.cell))`), and the
/// hand-over of such a closure to a method that calls it
/// (`self.gate.with(|gate| gate.cell.as_ref().map(read))`). The section runs
/// under the lock, so the caller's code runs under it too.
///
/// A closure that is only moved into the section
/// (`with(|s| s.register(Box::new(callback)))`, #1414) is not reported: whether
/// the section drops it under the lock or hands it back depends on the
/// signature of the callee, which syntax does not show.
pub(super) fn closures_called_in_section(
  call: &ExprMethodCall,
  cx: &FnContext<'_>,
) -> Vec<(proc_macro2::Span, String)> {
  struct Finder<'f, 'c> {
    cx: &'f FnContext<'c>,
    found: Vec<(proc_macro2::Span, String)>,
  }
  impl<'ast> syn::visit::Visit<'ast> for Finder<'_, '_> {
    fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
      if let Expr::Path(path) = strip_parens(&call.func)
        && let Some(ident) = path.path.get_ident()
        && self.cx.is_closure_param(&ident.to_string())
      {
        self.found.push((
          syn::spanned::Spanned::span(path),
          format!("引数のクロージャ `{ident}`（`with` の区間の中。呼ぶのは区間の外で）"),
        ));
      }
      syn::visit::visit_expr_call(self, call);
    }

    fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
      if !super::scan::STORING_METHODS.contains(&call.method.to_string().as_str()) {
        for argument in &call.args {
          if let Some(what) = closure_argument(argument, self.cx) {
            self.found.push((syn::spanned::Spanned::span(argument), what));
          }
        }
      }
      syn::visit::visit_expr_method_call(self, call);
    }
  }
  if call.method != "with" {
    return Vec::new();
  }
  let mut finder = Finder { cx, found: Vec::new() };
  for argument in &call.args {
    if let Expr::Closure(closure) = strip_parens(argument) {
      syn::visit::Visit::visit_expr(&mut finder, &closure.body);
    }
  }
  finder.found
}

/// The names of the fields read on the way to `expr`, through method calls,
/// indexing, `?`, `&`, `*` and parentheses.
pub(super) fn fields_on_the_way(expr: &Expr) -> Vec<String> {
  let mut fields = Vec::new();
  let mut current = expr;
  loop {
    current = match current {
      | Expr::Field(field) => {
        if let Member::Named(name) = &field.member {
          fields.push(name.to_string());
        }
        &field.base
      },
      | Expr::MethodCall(call) => &call.receiver,
      | Expr::Index(index) => &index.expr,
      | Expr::Try(expr_try) => &expr_try.expr,
      | Expr::Reference(reference) => &reference.expr,
      | Expr::Unary(unary) => &unary.expr,
      | Expr::Paren(paren) => &paren.expr,
      | Expr::Group(group) => &group.expr,
      | _ => return fields,
    };
  }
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

pub(super) fn strip_parens(expr: &Expr) -> &Expr {
  match expr {
    | Expr::Paren(paren) => strip_parens(&paren.expr),
    | Expr::Group(group) => strip_parens(&group.expr),
    | other => other,
  }
}
