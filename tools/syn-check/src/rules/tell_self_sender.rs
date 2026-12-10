use std::collections::HashMap;

use quote::ToTokens;
use syn::{
  Arm, Block, Expr, ExprClosure, ExprForLoop, ExprIf, ExprMethodCall, ExprWhile, ImplItemFn, ItemFn, Local, Pat,
  PatIdent, TraitItemFn,
  visit::{self, Visit},
};

use crate::{ast, check_context::CheckContext, paths, rule::Rule, sink::Sink, source_file::SourceFile};

/// Forbids a `tell` or `send_message` whose sender is the recipient itself
/// (#1845).
///
/// Pekko's `!` called outside an actor sends with `Actor.noSender`, so the
/// recipient's `sender()` is its system's dead letters. Writers reached for the
/// nearest handle instead, the recipient itself, and three bugs shipped that way
/// (#1810, #1844, #1927). The fix is `recipient.no_sender()`, or the
/// sender Pekko names when it is someone else.
///
/// The sender counts as the recipient when it is the same expression, with or
/// without `.clone()` or `&`, or a local bound earlier in the function to that
/// expression (`let sender = reply_to.clone();`). Only a place (a name or a
/// field, with or without `&` and `.clone()`) makes an alias: two locals bound
/// to two calls such as `spawn(props)` are two actors. A name bound again by a
/// pattern (`for`, a closure parameter, `match`) is no longer an alias. A recipient that is dead
/// letters (a `dead_letters` field or a `dead_letters()` call) is exempt: in
/// fraktor noSender is the system's dead letters (`ActorRef::no_sender`), so
/// dead letters sending to itself is noSender, as Pekko's
/// `provider.deadLetters ! message` (`AskSupport.scala:617,628`). Test, bench
/// and example files are out of scope: a test that sends to itself is not a
/// noSender.
pub(crate) struct TellSelfSender;

const SENDING_METHODS: [&str; 2] = ["tell", "send_message"];

impl Rule for TellSelfSender {
  fn id(&self) -> &'static str {
    "tell-self-sender"
  }

  fn check(&self, file: &SourceFile, _cx: &CheckContext<'_>, sink: &mut Sink) {
    if paths::is_test_or_build_output(file.path()) || paths::is_bench_or_example(file.path()) {
      return;
    }
    let Some(ast) = file.ast() else {
      return;
    };
    let mut visitor = Visitor { sink, scopes: vec![HashMap::new()] };
    visitor.visit_file(ast);
  }
}

struct Visitor<'a> {
  sink: &'a mut Sink,
  /// For each open block, the locals bound to another expression, by name.
  scopes: Vec<HashMap<String, String>>,
}

impl Visitor<'_> {
  fn resolve(&self, expr: &Expr) -> String {
    let rendered = render(expr);
    self.scopes.iter().rev().find_map(|scope| scope.get(&rendered).cloned()).unwrap_or(rendered)
  }

  fn check_call(&mut self, call: &ExprMethodCall) {
    if !SENDING_METHODS.contains(&call.method.to_string().as_str()) || call.args.len() != 2 {
      return;
    }
    let recipient = self.resolve(&call.receiver);
    let sender = self.resolve(&call.args[1]);
    if recipient == sender && !is_dead_letters(&recipient) {
      let recipient = display(&recipient);
      self.sink.report(
        ast::start(call),
        format!(
          "`{}` の送り手に宛先 `{recipient}` 自身を渡している。原典が noSender なら `{recipient}.no_sender()`（`ActorRef::no_sender`、crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/actor_ref_value.rs）を、原典の送り手が別にあるならその参照を渡す（#1845）",
          call.method
        ),
      );
    }
  }
}

impl Visitor<'_> {
  /// Runs `visit` in a scope of its own, so that the names a pattern binds
  /// there shadow the outer aliases only until the scope closes.
  fn scoped(&mut self, visit: impl FnOnce(&mut Self)) {
    self.scopes.push(HashMap::new());
    visit(self);
    self.scopes.pop();
  }
}

impl<'ast> Visit<'ast> for Visitor<'_> {
  fn visit_block(&mut self, block: &'ast Block) {
    self.scoped(|this| visit::visit_block(this, block));
  }

  fn visit_item_fn(&mut self, item: &'ast ItemFn) {
    self.scoped(|this| visit::visit_item_fn(this, item));
  }

  fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
    self.scoped(|this| visit::visit_impl_item_fn(this, item));
  }

  fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
    self.scoped(|this| visit::visit_trait_item_fn(this, item));
  }

  fn visit_expr_closure(&mut self, closure: &'ast ExprClosure) {
    self.scoped(|this| visit::visit_expr_closure(this, closure));
  }

  fn visit_arm(&mut self, arm: &'ast Arm) {
    self.scoped(|this| visit::visit_arm(this, arm));
  }

  fn visit_expr_for_loop(&mut self, for_loop: &'ast ExprForLoop) {
    self.visit_expr(&for_loop.expr);
    self.scoped(|this| {
      this.visit_pat(&for_loop.pat);
      this.visit_block(&for_loop.body);
    });
  }

  fn visit_expr_if(&mut self, expr_if: &'ast ExprIf) {
    // An `if let` binds its names in the condition and the then-branch only.
    self.scoped(|this| {
      this.visit_expr(&expr_if.cond);
      this.visit_block(&expr_if.then_branch);
    });
    if let Some((_, else_branch)) = &expr_if.else_branch {
      self.visit_expr(else_branch);
    }
  }

  fn visit_expr_while(&mut self, expr_while: &'ast ExprWhile) {
    self.scoped(|this| visit::visit_expr_while(this, expr_while));
  }

  fn visit_local(&mut self, local: &'ast Local) {
    // A `let` name is not in scope in its own initializer, so the initializer
    // is read, and its alias resolved, before the pattern binds anything.
    let mut alias = None;
    if let Some(init) = &local.init {
      self.visit_expr(&init.expr);
      if let Some((_, diverge)) = &init.diverge {
        self.visit_expr(diverge);
      }
      if is_alias_source(&init.expr) {
        alias = Some(self.resolve(&init.expr));
      }
    }
    self.visit_pat(&local.pat);
    if let (Pat::Ident(name), Some(bound), Some(scope)) = (&local.pat, alias, self.scopes.last_mut()) {
      scope.insert(name.ident.to_string(), bound);
    }
  }

  fn visit_pat_ident(&mut self, pat: &'ast PatIdent) {
    let name = pat.ident.to_string();
    if let Some(scope) = self.scopes.last_mut() {
      scope.insert(name.clone(), name);
    }
    visit::visit_pat_ident(self, pat);
  }

  fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
    self.check_call(call);
    visit::visit_expr_method_call(self, call);
  }
}

/// The expression as tokens, after peeling `&`, parentheses and a trailing
/// `.clone()`, so that `x`, `&x` and `x.clone()` render alike.
fn render(expr: &Expr) -> String {
  match expr {
    | Expr::Reference(reference) => render(&reference.expr),
    | Expr::Paren(paren) => render(&paren.expr),
    | Expr::MethodCall(call) if call.method == "clone" && call.args.is_empty() => render(&call.receiver),
    | _ => expr.to_token_stream().to_string(),
  }
}

/// Whether a `let` of `expr` names the same reference: a place, or the
/// system's dead letters, which stays noSender through the binding.
fn is_alias_source(expr: &Expr) -> bool {
  match expr {
    | Expr::Path(_) | Expr::Field(_) => true,
    | Expr::Reference(reference) => is_alias_source(&reference.expr),
    | Expr::Paren(paren) => is_alias_source(&paren.expr),
    | Expr::MethodCall(call) if call.method == "clone" && call.args.is_empty() => is_alias_source(&call.receiver),
    | Expr::MethodCall(call) => call.method == "dead_letters" && call.args.is_empty(),
    | _ => false,
  }
}

/// Whether the rendered expression ends in a `dead_letters` field or call.
fn is_dead_letters(rendered: &str) -> bool {
  rendered.ends_with(". dead_letters") || rendered.ends_with(". dead_letters ()") || rendered == "dead_letters"
}

/// The rendered tokens without the spaces `to_string` puts around `.` and `(`.
fn display(rendered: &str) -> String {
  rendered.replace(" . ", ".").replace(" (", "(").replace("( ", "(").replace(" )", ")")
}
