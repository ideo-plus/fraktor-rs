// SPDX-License-Identifier: Apache-2.0

//! AST-based McCabe Cyclomatic Complexity and Sonar Cognitive Complexity calculator.
//!
//! # Cyclomatic Complexity (McCabe)
//! Each function starts at `1`, and adds `+1` for each:
//! - `if` / `else if` expression
//! - `match` arm unless the pattern is a plain wildcard `_` without a guard
//! - `for`, `while`, `loop` expression
//! - `&&` and `||` binary operator
//! - `?` try operator
//!
//! # Cognitive Complexity (Sonar specification)
//! Each function starts at `0`:
//! - Structural increment (`+1 + nesting`) and `nesting + 1` for body:
//!   `if`, `for`, `while`, `loop`, `match` (once for the entire `match` expression)
//! - Hybrid / flat increment (`+1`, no nesting penalty): `else if`, `else`
//! - Nesting-only (`+0`, `nesting + 1` for body): closures and nested `fn` items
//! - Logical operator sequences: `+1` for each contiguous sequence of identical
//!   `&&` or `||` operators, and `+1` whenever the operator changes
//! - Labeled `break 'lbl` and `continue 'lbl`: `+1`
//! - Direct recursion (free call or method call matching the enclosing function name): `+1`

use std::path::Path;

use quote::ToTokens;
use syn::{
  BinOp, Block, Expr, ExprBinary, ExprIf, ImplItem, Item, ItemImpl, ItemMod, ItemTrait, Pat, TraitItem,
  visit::{self, Visit},
};

use super::{
  scope::{crate_name_for_path, file_scope, has_cfg_test, has_test_attr},
  types::{FileAnalysis, FileMetric, FunctionMetric, Scope},
};
use crate::ast;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogicalOp {
  And,
  Or,
}

/// Analyzes one parsed Rust source file and returns its file and function metrics.
pub fn analyze_file(path: &Path, text: &str, syntax: &syn::File) -> FileAnalysis {
  let crate_name = crate_name_for_path(path);
  let root_scope = file_scope(path, &syntax.attrs);
  let file_metric = FileMetric {
    file: path.to_path_buf(),
    crate_name: crate_name.clone(),
    scope: root_scope,
    lines: text.lines().count(),
  };

  let mut collector = ItemCollector { path, crate_name, functions: Vec::new() };
  collector.visit_items(&syntax.items, root_scope, None);

  FileAnalysis { file_metric, functions: collector.functions }
}

struct ItemCollector<'a> {
  path: &'a Path,
  crate_name: String,
  functions: Vec<FunctionMetric>,
}

impl<'a> ItemCollector<'a> {
  fn visit_items(&mut self, items: &[Item], scope: Scope, type_prefix: Option<&str>) {
    for item in items {
      match item {
        | Item::Fn(item_fn) => {
          let fn_scope = effective_fn_scope(scope, &item_fn.attrs);
          let name = qualify_name(type_prefix, &item_fn.sig.ident.to_string());
          self.record_fn(item_fn, &name, &item_fn.sig.ident.to_string(), fn_scope, &item_fn.block);
        },
        | Item::Mod(item_mod) => self.visit_mod(item_mod, scope),
        | Item::Impl(item_impl) => self.visit_impl(item_impl, scope),
        | Item::Trait(item_trait) => self.visit_trait(item_trait, scope),
        | _ => {},
      }
    }
  }

  fn visit_mod(&mut self, item_mod: &ItemMod, scope: Scope) {
    let mod_scope = if has_cfg_test(&item_mod.attrs) { Scope::Test } else { scope };
    if let Some((_, items)) = &item_mod.content {
      self.visit_items(items, mod_scope, None);
    }
  }

  fn visit_impl(&mut self, item_impl: &ItemImpl, scope: Scope) {
    let impl_scope = if has_cfg_test(&item_impl.attrs) { Scope::Test } else { scope };
    let prefix = impl_type_name(item_impl);
    for item in &item_impl.items {
      if let ImplItem::Fn(method) = item {
        let fn_scope = effective_fn_scope(impl_scope, &method.attrs);
        let raw_name = method.sig.ident.to_string();
        let name = qualify_name(Some(&prefix), &raw_name);
        self.record_fn(method, &name, &raw_name, fn_scope, &method.block);
      }
    }
  }

  fn visit_trait(&mut self, item_trait: &ItemTrait, scope: Scope) {
    let trait_scope = if has_cfg_test(&item_trait.attrs) { Scope::Test } else { scope };
    let prefix = item_trait.ident.to_string();
    for item in &item_trait.items {
      if let TraitItem::Fn(method) = item
        && let Some(block) = &method.default
      {
        let fn_scope = effective_fn_scope(trait_scope, &method.attrs);
        let raw_name = method.sig.ident.to_string();
        let name = qualify_name(Some(&prefix), &raw_name);
        self.record_fn(method, &name, &raw_name, fn_scope, block);
      }
    }
  }

  fn record_fn<T: ToTokens>(&mut self, node: &T, display_name: &str, ident_name: &str, scope: Scope, block: &Block) {
    let mut visitor = BodyComplexityVisitor::new(ident_name);
    visitor.visit_block(block);
    let start_line = ast::decl_start(node).line;
    let end_line = ast::end_line(node);
    let lines = end_line.saturating_sub(start_line) + 1;
    self.functions.push(FunctionMetric {
      file: self.path.to_path_buf(),
      line: start_line,
      function: display_name.to_string(),
      crate_name: self.crate_name.clone(),
      scope,
      cyclomatic: visitor.cyclomatic,
      cognitive: visitor.cognitive,
      lines,
    });
  }
}

fn effective_fn_scope(parent: Scope, attrs: &[syn::Attribute]) -> Scope {
  if parent == Scope::Test || has_cfg_test(attrs) || has_test_attr(attrs) { Scope::Test } else { Scope::Prod }
}

fn qualify_name(prefix: Option<&str>, name: &str) -> String {
  match prefix {
    | Some(p) if !p.is_empty() => format!("{p}::{name}"),
    | _ => name.to_string(),
  }
}

fn impl_type_name(item_impl: &ItemImpl) -> String {
  let raw = item_impl.self_ty.to_token_stream().to_string();
  let compact = raw.split('<').next().unwrap_or(&raw).replace(' ', "");
  compact.rsplit("::").next().unwrap_or(&compact).to_string()
}

struct BodyComplexityVisitor<'a> {
  fn_name: &'a str,
  cyclomatic: usize,
  cognitive: usize,
  nesting: usize,
}

impl<'a> BodyComplexityVisitor<'a> {
  fn new(fn_name: &'a str) -> Self {
    Self { fn_name, cyclomatic: 1, cognitive: 0, nesting: 0 }
  }

  fn visit_if(&mut self, expr_if: &ExprIf, is_else_if: bool) {
    self.cyclomatic += 1;
    if is_else_if {
      self.cognitive += 1;
    } else {
      self.cognitive += 1 + self.nesting;
    }

    self.visit_expr(&expr_if.cond);

    self.nesting += 1;
    self.visit_block(&expr_if.then_branch);
    self.nesting -= 1;

    if let Some((_, else_expr)) = &expr_if.else_branch {
      match else_expr.as_ref() {
        | Expr::If(nested_if) => self.visit_if(nested_if, true),
        | other => {
          self.cognitive += 1;
          self.nesting += 1;
          self.visit_expr(other);
          self.nesting -= 1;
        },
      }
    }
  }

  fn visit_logical_binary(&mut self, expr_bin: &ExprBinary) {
    let mut ops = Vec::new();
    let mut leaves = Vec::new();
    flatten_logical_expr(expr_bin, &mut ops, &mut leaves);

    self.cyclomatic += ops.len();
    let mut prev: Option<LogicalOp> = None;
    for op in ops {
      if prev != Some(op) {
        self.cognitive += 1;
        prev = Some(op);
      }
    }

    for leaf in leaves {
      self.visit_expr(leaf);
    }
  }
}

impl<'ast> Visit<'ast> for BodyComplexityVisitor<'_> {
  fn visit_expr(&mut self, expr: &'ast Expr) {
    match expr {
      | Expr::If(expr_if) => self.visit_if(expr_if, false),
      | Expr::ForLoop(expr_for) => {
        self.cyclomatic += 1;
        self.cognitive += 1 + self.nesting;
        self.visit_expr(&expr_for.expr);
        self.nesting += 1;
        self.visit_block(&expr_for.body);
        self.nesting -= 1;
      },
      | Expr::While(expr_while) => {
        self.cyclomatic += 1;
        self.cognitive += 1 + self.nesting;
        self.visit_expr(&expr_while.cond);
        self.nesting += 1;
        self.visit_block(&expr_while.body);
        self.nesting -= 1;
      },
      | Expr::Loop(expr_loop) => {
        self.cyclomatic += 1;
        self.cognitive += 1 + self.nesting;
        self.nesting += 1;
        self.visit_block(&expr_loop.body);
        self.nesting -= 1;
      },
      | Expr::Match(expr_match) => {
        self.cognitive += 1 + self.nesting;
        self.visit_expr(&expr_match.expr);
        self.nesting += 1;
        for arm in &expr_match.arms {
          let is_unguarded_wildcard = matches!(&arm.pat, Pat::Wild(_)) && arm.guard.is_none();
          if !is_unguarded_wildcard {
            self.cyclomatic += 1;
          }
          if let Some((_, guard)) = &arm.guard {
            self.visit_expr(guard);
          }
          self.visit_expr(&arm.body);
        }
        self.nesting -= 1;
      },
      | Expr::Closure(expr_closure) => {
        self.nesting += 1;
        self.visit_expr(&expr_closure.body);
        self.nesting -= 1;
      },
      | Expr::Binary(expr_bin) if logical_op(&expr_bin.op).is_some() => {
        self.visit_logical_binary(expr_bin);
      },
      | Expr::Try(expr_try) => {
        self.cyclomatic += 1;
        self.visit_expr(&expr_try.expr);
      },
      | Expr::Break(expr_break) => {
        if expr_break.label.is_some() {
          self.cognitive += 1;
        }
        if let Some(value) = &expr_break.expr {
          self.visit_expr(value);
        }
      },
      | Expr::Continue(expr_continue) => {
        if expr_continue.label.is_some() {
          self.cognitive += 1;
        }
      },
      | Expr::Call(expr_call) => {
        if is_direct_call(&expr_call.func, self.fn_name) {
          self.cognitive += 1;
        }
        visit::visit_expr_call(self, expr_call);
      },
      | Expr::MethodCall(expr_method) => {
        if expr_method.method == self.fn_name {
          self.cognitive += 1;
        }
        visit::visit_expr_method_call(self, expr_method);
      },
      | _ => visit::visit_expr(self, expr),
    }
  }

  fn visit_item_fn(&mut self, item_fn: &'ast syn::ItemFn) {
    self.nesting += 1;
    self.visit_block(&item_fn.block);
    self.nesting -= 1;
  }
}

fn logical_op(op: &BinOp) -> Option<LogicalOp> {
  match op {
    | BinOp::And(_) => Some(LogicalOp::And),
    | BinOp::Or(_) => Some(LogicalOp::Or),
    | _ => None,
  }
}

fn flatten_logical_expr<'ast>(expr_bin: &'ast ExprBinary, ops: &mut Vec<LogicalOp>, leaves: &mut Vec<&'ast Expr>) {
  collect_logical_side(&expr_bin.left, ops, leaves);
  if let Some(op) = logical_op(&expr_bin.op) {
    ops.push(op);
  }
  collect_logical_side(&expr_bin.right, ops, leaves);
}

fn collect_logical_side<'ast>(expr: &'ast Expr, ops: &mut Vec<LogicalOp>, leaves: &mut Vec<&'ast Expr>) {
  match expr {
    | Expr::Binary(bin) if logical_op(&bin.op).is_some() => flatten_logical_expr(bin, ops, leaves),
    | Expr::Paren(paren) => collect_logical_side(&paren.expr, ops, leaves),
    | Expr::Group(group) => collect_logical_side(&group.expr, ops, leaves),
    | other => leaves.push(other),
  }
}

fn is_direct_call(func: &Expr, fn_name: &str) -> bool {
  let Expr::Path(expr_path) = func else {
    return false;
  };
  expr_path.path.segments.last().is_some_and(|seg| seg.ident == fn_name)
}
