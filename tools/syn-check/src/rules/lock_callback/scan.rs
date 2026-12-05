use syn::{Block, Expr, ExprCall, ExprMethodCall, Local, Pat, Stmt, spanned::Spanned};

use super::{fn_context::FnContext, user_call};
use crate::{position::Position, sink::Sink};

/// The lock methods that return a guard when called without arguments:
/// `Mutex::lock`, `RwLock::read`, `RwLock::write` and their `try_` forms.
const GUARD_METHODS: [&str; 7] = ["lock", "try_lock", "read", "write", "try_read", "try_write", "upgradeable_read"];

/// The free functions that take a lock and return its guard, such as
/// `crate::kernel::sync::lock(&mutex)`.
const GUARD_FUNCTIONS: [&str; 2] = ["lock", "try_lock"];

/// The methods that keep their argument instead of calling it, so that a
/// closure handed to them does not run under the guard.
const STORING_METHODS: [&str; 7] = ["push", "push_back", "push_front", "insert", "register", "replace", "set"];

/// The calls that only unwrap the result of taking a lock, so that
/// `mutex.lock().unwrap()` still yields the guard.
const UNWRAPPERS: [&str; 4] = ["unwrap", "expect", "unwrap_or_else", "unwrap_or_default"];

/// Walks one function body and reports the calls of foreign code made while a
/// guard is alive.
///
/// A guard bound by `let` lives to the end of its block or to a `drop(guard)`
/// statement in that block. A guard that is not bound lives to the end of the
/// statement it is made in, through the body of a `match`, `if let`,
/// `while let` or `for` whose head makes it.
pub(super) struct Scan<'c, 's> {
  cx: &'c FnContext<'c>,
  sink: &'s mut Sink,
}

impl<'c, 's> Scan<'c, 's> {
  pub(super) fn new(cx: &'c FnContext<'c>, sink: &'s mut Sink) -> Self {
    Self { cx, sink }
  }

  pub(super) fn block(&mut self, block: &Block, locked: bool) {
    let mut guards: Vec<Option<String>> = Vec::new();
    for stmt in &block.stmts {
      let held = locked || !guards.is_empty();
      match stmt {
        | Stmt::Local(local) => {
          if let Some(guard) = self.local(local, held) {
            guards.push(guard);
          }
        },
        | Stmt::Expr(expr, _) => {
          if let Some(dropped) = dropped_name(expr) {
            guards.retain(|guard| guard.as_deref() != Some(dropped.as_str()));
            continue;
          }
          self.expr(expr, held);
        },
        | Stmt::Item(_) | Stmt::Macro(_) => {},
      }
    }
  }

  /// Scans a `let`. Returns the guard it binds, `Some(None)` when the pattern
  /// binds it under no single name.
  fn local(&mut self, local: &Local, held: bool) -> Option<Option<String>> {
    let init = local.init.as_ref()?;
    self.expr(&init.expr, held);
    if let Some((_, diverge)) = &init.diverge {
      self.expr(diverge, held);
    }
    if !self.yields_guard(&init.expr) {
      return None;
    }
    match &local.pat {
      | Pat::Wild(_) => None,
      | pat => Some(bound_name(pat)),
    }
  }

  /// Scans `expr` with a guard alive when `locked`. Returns whether a guard
  /// made in `expr` is still alive after it, until the end of the statement.
  fn expr(&mut self, expr: &Expr, locked: bool) -> bool {
    match expr {
      | Expr::MethodCall(call) => self.method_call(call, locked),
      | Expr::Call(call) => self.call(call, locked),
      | Expr::Binary(binary) => {
        let left = self.expr(&binary.left, locked);
        let right = self.expr(&binary.right, locked || left);
        if locked || left || right {
          self.report_with(binary.op.span(), user_call::binary(binary, self.cx));
        }
        left || right
      },
      | Expr::If(expr_if) => {
        let made = self.expr(&expr_if.cond, locked);
        self.block(&expr_if.then_branch, locked || (made && has_let(&expr_if.cond)));
        if let Some((_, else_branch)) = &expr_if.else_branch {
          self.expr(else_branch, locked);
        }
        false
      },
      | Expr::Match(expr_match) => {
        let made = self.expr(&expr_match.expr, locked);
        for arm in &expr_match.arms {
          if let Some((_, guard)) = &arm.guard {
            self.expr(guard, locked || made);
          }
          self.expr(&arm.body, locked || made);
        }
        made
      },
      | Expr::While(expr_while) => {
        let made = self.expr(&expr_while.cond, locked);
        self.block(&expr_while.body, locked || (made && has_let(&expr_while.cond)));
        false
      },
      | Expr::ForLoop(for_loop) => {
        let made = self.expr(&for_loop.expr, locked);
        self.block(&for_loop.body, locked || made);
        false
      },
      | Expr::Loop(expr_loop) => {
        self.block(&expr_loop.body, locked);
        false
      },
      | Expr::Block(expr_block) => {
        self.block(&expr_block.block, locked);
        false
      },
      | Expr::Unsafe(expr_unsafe) => {
        self.block(&expr_unsafe.block, locked);
        false
      },
      | Expr::Closure(closure) => {
        self.expr(&closure.body, locked);
        false
      },
      | Expr::Let(expr_let) => self.expr(&expr_let.expr, locked),
      | Expr::Field(field) => self.expr(&field.base, locked),
      | Expr::Paren(paren) => self.expr(&paren.expr, locked),
      | Expr::Group(group) => self.expr(&group.expr, locked),
      | Expr::Reference(reference) => self.expr(&reference.expr, locked),
      | Expr::Unary(unary) => self.expr(&unary.expr, locked),
      | Expr::Cast(cast) => self.expr(&cast.expr, locked),
      | Expr::Try(expr_try) => self.expr(&expr_try.expr, locked),
      | Expr::Await(expr_await) => self.expr(&expr_await.base, locked),
      | Expr::Return(expr_return) => expr_return.expr.as_ref().is_some_and(|inner| self.expr(inner, locked)),
      | Expr::Break(expr_break) => expr_break.expr.as_ref().is_some_and(|inner| self.expr(inner, locked)),
      | Expr::Index(index) => {
        let base = self.expr(&index.expr, locked);
        base | self.expr(&index.index, locked || base)
      },
      | Expr::Assign(assign) => {
        let right = self.expr(&assign.right, locked);
        right | self.expr(&assign.left, locked || right)
      },
      | Expr::Tuple(tuple) => self.sequence(tuple.elems.iter(), locked),
      | Expr::Array(array) => self.sequence(array.elems.iter(), locked),
      | Expr::Struct(expr_struct) => {
        let made = self.sequence(expr_struct.fields.iter().map(|field| &field.expr), locked);
        made | expr_struct.rest.as_ref().is_some_and(|rest| self.expr(rest, locked || made))
      },
      | Expr::Range(range) => self.sequence(range.start.iter().chain(range.end.iter()).map(AsRef::as_ref), locked),
      | _ => false,
    }
  }

  /// Scans operands evaluated left to right. A guard made by one is alive
  /// while the later ones run.
  fn sequence<'e>(&mut self, operands: impl Iterator<Item = &'e Expr>, locked: bool) -> bool {
    let mut made = false;
    for operand in operands {
      made |= self.expr(operand, locked || made);
    }
    made
  }

  fn method_call(&mut self, call: &ExprMethodCall, locked: bool) -> bool {
    let receiver = self.expr(&call.receiver, locked);
    let made = receiver | self.sequence(call.args.iter(), locked || receiver);
    if locked || made {
      self.report_with(call.method.span(), user_call::method(call, self.cx));
      if !STORING_METHODS.contains(&call.method.to_string().as_str()) {
        self.report_closure_arguments(call.args.iter());
      }
    }
    made || self.is_guard_method(call)
  }

  fn call(&mut self, call: &ExprCall, locked: bool) -> bool {
    let made = self.expr(&call.func, locked);
    let made = made | self.sequence(call.args.iter(), locked || made);
    if locked || made {
      self.report_with(call.func.span(), user_call::call(call, self.cx));
    }
    made || self.is_guard_call(call)
  }

  fn report_closure_arguments<'e>(&mut self, arguments: impl Iterator<Item = &'e Expr>) {
    for argument in arguments {
      self.report_with(argument.span(), user_call::closure_argument(argument, self.cx));
    }
  }

  fn report_with(&mut self, span: proc_macro2::Span, what: Option<String>) {
    if let Some(what) = what {
      self.sink.report(
        Position::from(span.start()),
        format!(
          "ロックのガードが生きている区間で {what} を呼んでいます。呼んだ先が同じロックを取ると戻らないので、ガードを落としてから呼んでください"
        ),
      );
    }
  }

  fn is_guard_method(&self, call: &ExprMethodCall) -> bool {
    let name = call.method.to_string();
    (call.args.is_empty() && GUARD_METHODS.contains(&name.as_str())) || self.cx.is_guard_fn(&name)
  }

  fn is_guard_call(&self, call: &ExprCall) -> bool {
    let Expr::Path(path) = call.func.as_ref() else {
      return false;
    };
    path.path.segments.last().is_some_and(|segment| {
      let name = segment.ident.to_string();
      GUARD_FUNCTIONS.contains(&name.as_str()) || self.cx.is_guard_fn(&name)
    })
  }

  /// Whether `expr` evaluates to a guard: a call that takes a lock, maybe
  /// followed by `?`, `.await` or an unwrapping call.
  fn yields_guard(&self, expr: &Expr) -> bool {
    match expr {
      | Expr::MethodCall(call) if UNWRAPPERS.contains(&call.method.to_string().as_str()) => {
        self.yields_guard(&call.receiver)
      },
      | Expr::MethodCall(call) => self.is_guard_method(call),
      | Expr::Call(call) => self.is_guard_call(call),
      | Expr::Try(expr_try) => self.yields_guard(&expr_try.expr),
      | Expr::Await(expr_await) => self.yields_guard(&expr_await.base),
      | Expr::Paren(paren) => self.yields_guard(&paren.expr),
      | _ => false,
    }
  }
}

/// The single name a `let` pattern binds the guard to: `guard`, `mut guard`,
/// `Some(guard)` (with `let .. else`), or `guard: MutexGuard<..>`.
fn bound_name(pat: &Pat) -> Option<String> {
  match pat {
    | Pat::Ident(ident) => Some(ident.ident.to_string()),
    | Pat::Type(typed) => bound_name(&typed.pat),
    | Pat::TupleStruct(tuple) if tuple.elems.len() == 1 => bound_name(&tuple.elems[0]),
    | _ => None,
  }
}

/// The name in a `drop(name)` statement, with or without a `mem::` path.
fn dropped_name(expr: &Expr) -> Option<String> {
  let Expr::Call(call) = expr else {
    return None;
  };
  let Expr::Path(func) = call.func.as_ref() else {
    return None;
  };
  if func.path.segments.last()?.ident != "drop" || call.args.len() != 1 {
    return None;
  }
  let Expr::Path(argument) = &call.args[0] else {
    return None;
  };
  argument.path.get_ident().map(ToString::to_string)
}

fn has_let(cond: &Expr) -> bool {
  match cond {
    | Expr::Let(_) => true,
    | Expr::Binary(binary) => has_let(&binary.left) || has_let(&binary.right),
    | Expr::Paren(paren) => has_let(&paren.expr),
    | _ => false,
  }
}
