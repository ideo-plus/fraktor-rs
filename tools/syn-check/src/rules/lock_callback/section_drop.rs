use std::collections::{BTreeMap, BTreeSet};

use syn::{Block, Expr, ExprCall, ExprClosure, ExprIf, ExprMatch, ExprMethodCall, Member, Pat, Stmt};
use syn_check_judge::section_drop::{PathFate, discard_fate, join_fate};

use super::{
  fn_context::FnContext,
  lowering,
  user_call::{FieldUse, strip_parens},
};

const UNCONDITIONAL_STORING_METHODS: [&str; 6] = ["push", "push_back", "push_front", "insert", "replace", "set"];

const PRESERVING_METHODS: [&str; 9] =
  ["err", "ok", "into", "unwrap", "expect", "ok_or", "ok_or_else", "transpose", "flatten"];

const DISCARDING_METHODS: [&str; 6] = ["is_ok", "is_err", "is_some", "is_none", "is_empty", "len"];

const MAX_HELPER_DEPTH: usize = 4;

/// Checks every candidate parameter (and local binding carrying one) against a
/// `with` section closure, returning the names of parameters that can be
/// dropped inside the section (#1424).
pub(super) fn check_section(
  closure: &ExprClosure,
  receiver_fields: &[FieldUse],
  carried_locals: &BTreeMap<String, String>,
  already_reported: &BTreeSet<String>,
  cx: &FnContext<'_>,
) -> Vec<String> {
  let closure_params = closure_param_names(closure);
  let section_param = closure.inputs.first().and_then(single_pat_ident);
  let section_owner = receiver_fields.first().and_then(|field| cx.field_inner_struct_name(&field.name));
  let mut violations = Vec::new();
  for (param_name, param_ty) in cx.fn_params() {
    if already_reported.contains(param_name) {
      continue;
    }
    let mut tracked = BTreeSet::new();
    let shadowed = closure_params.contains(param_name);
    if !shadowed {
      tracked.insert(param_name.clone());
    }
    for (local, origin) in carried_locals {
      if origin == param_name && !closure_params.contains(local) {
        tracked.insert(local.clone());
      }
    }
    let effective_shadowed = shadowed && tracked.is_empty();
    let captured = !tracked.is_empty() && captures_by_value(&closure.body, &tracked, closure.capture.is_some());
    let paths = if captured {
      let mut eval = Evaluator {
        cx,
        section_param: section_param.as_deref(),
        section_owner: section_owner.as_deref(),
        depth: 0,
      };
      eval.eval_body(&closure.body, tracked)
    } else {
      Vec::new()
    };
    if let Some(reported) =
      lowering::section_drop_judge(param_name, param_ty, effective_shadowed, captured, paths, cx)
    {
      violations.push(reported);
    }
  }
  violations
}

/// Whether `expr` moves any name in `tracked` by value (so `let x = expr`
/// carries ownership of the parameter to `x`).
pub(super) fn expr_carries_param(expr: &Expr, origins: &BTreeMap<String, String>) -> Option<String> {
  let keys: BTreeSet<String> = origins.keys().cloned().collect();
  let moved = find_moved_name(expr, &keys)?;
  origins.get(&moved).cloned()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExprFate {
  None,
  Stored,
  Returned,
  Dropped,
}

#[derive(Clone, Copy)]
struct EvalOutcome {
  fate:     ExprFate,
  live:     bool,
  diverges: bool,
}

struct Evaluator<'c> {
  cx:            &'c FnContext<'c>,
  section_param: Option<&'c str>,
  section_owner: Option<&'c str>,
  depth:         usize,
}

impl<'c> Evaluator<'c> {
  fn eval_body(&mut self, expr: &Expr, mut tracked: BTreeSet<String>) -> Vec<PathFate> {
    let mut early = Vec::new();
    let outcome = self.eval_expr(expr, &mut tracked, true, &mut early);
    if !outcome.diverges {
      early.push(exit_fate(outcome.fate, outcome.live));
    }
    early
  }

  fn eval_block(
    &mut self,
    block: &Block,
    outer_tracked: &BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathFate>,
  ) -> EvalOutcome {
    let mut tracked = outer_tracked.clone();
    let mut cur_live = live;
    let last = block.stmts.len().saturating_sub(1);
    for (index, stmt) in block.stmts.iter().enumerate() {
      match stmt {
        | Stmt::Local(local) => {
          let Some(init) = &local.init else {
            remove_pat_names(&local.pat, &mut tracked);
            continue;
          };
          let init_out = self.eval_expr(&init.expr, &mut tracked, cur_live, early);
          if let Some((_, diverge)) = &init.diverge {
            let mut div_tracked = tracked.clone();
            self.eval_expr(diverge, &mut div_tracked, init_out.live, early);
          }
          if init_out.diverges {
            return EvalOutcome { fate: ExprFate::Stored, live: false, diverges: true };
          }
          cur_live = apply_local_binding(&local.pat, init_out, &mut tracked, early);
        },
        | Stmt::Expr(expr, None) if index == last => {
          return self.eval_expr(expr, &mut tracked, cur_live, early);
        },
        | Stmt::Expr(expr, _) => {
          let out = self.eval_expr(expr, &mut tracked, cur_live, early);
          if out.diverges {
            return EvalOutcome { fate: ExprFate::Stored, live: false, diverges: true };
          }
          cur_live = apply_discarded_stmt(out, early);
        },
        | Stmt::Item(_) | Stmt::Macro(_) => {},
      }
    }
    EvalOutcome { fate: ExprFate::None, live: cur_live, diverges: false }
  }

  fn eval_expr(
    &mut self,
    expr: &Expr,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathFate>,
  ) -> EvalOutcome {
    match expr {
      | Expr::Path(path) => {
        if let Some(ident) = path.path.get_ident()
          && tracked.contains(&ident.to_string())
        {
          return EvalOutcome { fate: ExprFate::Returned, live: false, diverges: false };
        }
        EvalOutcome { fate: ExprFate::None, live, diverges: false }
      },
      | Expr::Block(block) => self.eval_block(&block.block, tracked, live, early),
      | Expr::Unsafe(block) => self.eval_block(&block.block, tracked, live, early),
      | Expr::Return(ret) => {
        if let Some(inner) = &ret.expr {
          let out = self.eval_expr(inner, tracked, live, early);
          if !out.diverges {
            early.push(exit_fate(out.fate, out.live));
          }
        } else {
          early.push(if live { PathFate::Dropped } else { PathFate::Stored });
        }
        EvalOutcome { fate: ExprFate::Stored, live: false, diverges: true }
      },
      | Expr::If(expr_if) => self.eval_if(expr_if, tracked, live, early),
      | Expr::Match(expr_match) => self.eval_match(expr_match, tracked, live, early),
      | Expr::MethodCall(call) => self.eval_method_call(call, tracked, live, early),
      | Expr::Call(call) => self.eval_call(call, tracked, live, early),
      | Expr::Assign(assign) => self.eval_assign(assign, tracked, live, early),
      | Expr::Closure(closure) => {
        let mut inner = tracked.clone();
        for input in &closure.inputs {
          remove_pat_names(input, &mut inner);
        }
        if !inner.is_empty() && mentions_any(&closure.body, &inner) {
          EvalOutcome { fate: ExprFate::Returned, live: false, diverges: false }
        } else {
          EvalOutcome { fate: ExprFate::None, live, diverges: false }
        }
      },
      | Expr::Async(expr_async) => {
        if mentions_any_block(&expr_async.block, tracked) {
          EvalOutcome { fate: ExprFate::Returned, live: false, diverges: false }
        } else {
          EvalOutcome { fate: ExprFate::None, live, diverges: false }
        }
      },
      | Expr::Paren(paren) => self.eval_expr(&paren.expr, tracked, live, early),
      | Expr::Group(group) => self.eval_expr(&group.expr, tracked, live, early),
      | Expr::Cast(cast) => self.eval_expr(&cast.expr, tracked, live, early),
      | Expr::Try(expr_try) => self.eval_expr(&expr_try.expr, tracked, live, early),
      | Expr::Tuple(tuple) => self.eval_compound(tuple.elems.iter(), tracked, live, early),
      | Expr::Array(array) => self.eval_compound(array.elems.iter(), tracked, live, early),
      | Expr::Struct(expr_struct) => {
        let fields = expr_struct.fields.iter().map(|field| &field.expr).chain(expr_struct.rest.as_deref());
        self.eval_compound(fields, tracked, live, early)
      },
      | Expr::Reference(_) => EvalOutcome { fate: ExprFate::None, live, diverges: false },
      | Expr::Unary(unary) => self.eval_expr(&unary.expr, tracked, live, early),
      | Expr::Field(field) => self.eval_expr(&field.base, tracked, live, early),
      | Expr::Binary(binary) => {
        let left = self.eval_expr(&binary.left, tracked, live, early);
        let right = self.eval_expr(&binary.right, tracked, left.live, early);
        combine_seq_fates(left, right)
      },
      | _ => EvalOutcome { fate: ExprFate::None, live, diverges: false },
    }
  }

  fn eval_if(
    &mut self,
    expr_if: &ExprIf,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathFate>,
  ) -> EvalOutcome {
    let cond = self.eval_expr(&expr_if.cond, tracked, live, early);
    let after_cond_live = apply_discarded_stmt(cond, early);
    let mut then_tracked = tracked.clone();
    let then_out = self.eval_block(&expr_if.then_branch, &then_tracked, after_cond_live, early);
    let else_out = match &expr_if.else_branch {
      | Some((_, else_expr)) => {
        let mut else_tracked = tracked.clone();
        self.eval_expr(else_expr, &mut else_tracked, after_cond_live, early)
      },
      | None => EvalOutcome { fate: ExprFate::None, live: after_cond_live, diverges: false },
    };
    then_tracked.clear();
    combine_branches(&[then_out, else_out])
  }

  fn eval_match(
    &mut self,
    expr_match: &ExprMatch,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathFate>,
  ) -> EvalOutcome {
    let head = self.eval_expr(&expr_match.expr, tracked, live, early);
    let after_head_live = apply_discarded_stmt(head, early);
    let mut outcomes = Vec::with_capacity(expr_match.arms.len());
    for arm in &expr_match.arms {
      let mut arm_tracked = tracked.clone();
      remove_pat_names(&arm.pat, &mut arm_tracked);
      if let Some((_, guard)) = &arm.guard {
        let g = self.eval_expr(guard, &mut arm_tracked, after_head_live, early);
        apply_discarded_stmt(g, early);
      }
      outcomes.push(self.eval_expr(&arm.body, &mut arm_tracked, after_head_live, early));
    }
    combine_branches(&outcomes)
  }

  fn eval_method_call(
    &mut self,
    call: &ExprMethodCall,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathFate>,
  ) -> EvalOutcome {
    let recv = self.eval_expr(&call.receiver, tracked, live, early);
    let mut cur_live = recv.live;
    let mut arg_outcomes = Vec::with_capacity(call.args.len());
    for arg in &call.args {
      let out = self.eval_expr(arg, tracked, cur_live, early);
      cur_live = out.live;
      arg_outcomes.push(out);
    }
    let method = call.method.to_string();
    if let Some(pos) = arg_outcomes.iter().position(|out| matches!(out.fate, ExprFate::Returned | ExprFate::Dropped)) {
      if arg_outcomes[pos].fate == ExprFate::Dropped {
        return EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false };
      }
      if UNCONDITIONAL_STORING_METHODS.contains(&method.as_str()) {
        return EvalOutcome { fate: ExprFate::Stored, live: false, diverges: false };
      }
      let owner = self.receiver_owner(&call.receiver);
      if let Some(helper_fate) = self.eval_helper(&method, owner.as_deref(), call.args.len(), pos) {
        return EvalOutcome { fate: path_to_expr_fate(helper_fate), live: false, diverges: false };
      }
      return EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false };
    }
    if recv.fate == ExprFate::Returned {
      let fate = if PRESERVING_METHODS.contains(&method.as_str()) {
        ExprFate::Returned
      } else if DISCARDING_METHODS.contains(&method.as_str()) {
        path_to_expr_fate(discard_fate(PathFate::Returned))
      } else {
        ExprFate::Dropped
      };
      return EvalOutcome { fate, live: cur_live, diverges: false };
    }
    let fate = if recv.fate == ExprFate::Dropped { ExprFate::Dropped } else { recv.fate };
    EvalOutcome { fate, live: cur_live, diverges: false }
  }

  fn eval_call(
    &mut self,
    call: &ExprCall,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathFate>,
  ) -> EvalOutcome {
    let mut cur_live = live;
    let mut arg_outcomes = Vec::with_capacity(call.args.len());
    for arg in &call.args {
      let out = self.eval_expr(arg, tracked, cur_live, early);
      cur_live = out.live;
      arg_outcomes.push(out);
    }
    let Some(pos) = arg_outcomes.iter().position(|out| matches!(out.fate, ExprFate::Returned | ExprFate::Dropped))
    else {
      let stored = arg_outcomes.iter().any(|out| out.fate == ExprFate::Stored);
      return EvalOutcome { fate: if stored { ExprFate::Stored } else { ExprFate::None }, live: cur_live, diverges: false };
    };
    if arg_outcomes[pos].fate == ExprFate::Dropped {
      return EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false };
    }
    let Some(callee) = call_last_ident(call) else {
      return EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false };
    };
    if callee == "drop" {
      return EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false };
    }
    if callee == "replace" && pos == 1 {
      return EvalOutcome { fate: ExprFate::Stored, live: false, diverges: false };
    }
    if is_wrapper_callee(&callee) {
      return EvalOutcome { fate: ExprFate::Returned, live: false, diverges: false };
    }
    if let Some(helper_fate) = self.eval_helper(&callee, None, call.args.len(), pos) {
      return EvalOutcome { fate: path_to_expr_fate(helper_fate), live: false, diverges: false };
    }
    EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false }
  }

  fn eval_assign(
    &mut self,
    assign: &syn::ExprAssign,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathFate>,
  ) -> EvalOutcome {
    let right = self.eval_expr(&assign.right, tracked, live, early);
    match right.fate {
      | ExprFate::Returned => EvalOutcome { fate: ExprFate::Stored, live: false, diverges: false },
      | other => EvalOutcome { fate: other, live: right.live, diverges: right.diverges },
    }
  }

  fn eval_compound<'e>(
    &mut self,
    elems: impl Iterator<Item = &'e Expr>,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathFate>,
  ) -> EvalOutcome {
    let mut cur_live = live;
    let mut combined = ExprFate::None;
    for elem in elems {
      let out = self.eval_expr(elem, tracked, cur_live, early);
      cur_live = out.live;
      combined = merge_expr_fates(combined, out.fate);
    }
    EvalOutcome { fate: combined, live: cur_live, diverges: false }
  }

  fn receiver_owner(&self, receiver: &Expr) -> Option<String> {
    match strip_parens(receiver) {
      | Expr::Field(field) => match &field.member {
        | Member::Named(ident) => self.cx.field_inner_struct_name(&ident.to_string()),
        | Member::Unnamed(_) => None,
      },
      | Expr::Path(path) => {
        let ident = path.path.get_ident()?.to_string();
        if self.section_param == Some(ident.as_str()) {
          self.section_owner.map(ToString::to_string)
        } else {
          None
        }
      },
      | Expr::Unary(unary) => self.receiver_owner(&unary.expr),
      | Expr::Reference(reference) => self.receiver_owner(&reference.expr),
      | _ => None,
    }
  }

  fn eval_helper(&mut self, name: &str, owner: Option<&str>, arity: usize, arg_pos: usize) -> Option<PathFate> {
    if self.depth >= MAX_HELPER_DEPTH {
      return None;
    }
    let all: Vec<_> = self.cx.fn_bodies(name).iter().filter(|body| body.params.len() == arity).collect();
    if all.is_empty() {
      return None;
    }
    let narrowed: Vec<_> = match owner {
      | Some(owner) => {
        let matched: Vec<_> = all.iter().copied().filter(|body| body.owner.as_deref() == Some(owner)).collect();
        if matched.is_empty() { all } else { matched }
      },
      | None => all,
    };
    let mut combined: Option<PathFate> = None;
    self.depth += 1;
    for body in narrowed {
      let Some(param) = body.params.get(arg_pos).and_then(Option::as_ref) else {
        combined = Some(PathFate::Dropped);
        continue;
      };
      let mut tracked = BTreeSet::new();
      tracked.insert(param.clone());
      let mut early = Vec::new();
      let out = self.eval_block(&body.body, &tracked, true, &mut early);
      if !out.diverges {
        early.push(exit_fate(out.fate, out.live));
      }
      for fate in early {
        combined = Some(match combined {
          | Some(prev) => join_fate(prev, fate),
          | None => fate,
        });
      }
    }
    self.depth -= 1;
    combined
  }
}

fn exit_fate(fate: ExprFate, live: bool) -> PathFate {
  match fate {
    | ExprFate::Returned => PathFate::Returned,
    | ExprFate::Stored => PathFate::Stored,
    | ExprFate::Dropped => PathFate::Dropped,
    | ExprFate::None => {
      if live {
        PathFate::Dropped
      } else {
        PathFate::Stored
      }
    },
  }
}

fn path_to_expr_fate(fate: PathFate) -> ExprFate {
  match fate {
    | PathFate::Stored => ExprFate::Stored,
    | PathFate::Returned => ExprFate::Returned,
    | PathFate::Dropped => ExprFate::Dropped,
  }
}

fn apply_local_binding(
  pat: &Pat,
  init: EvalOutcome,
  tracked: &mut BTreeSet<String>,
  early: &mut Vec<PathFate>,
) -> bool {
  match init.fate {
    | ExprFate::Returned => {
      if let Some(name) = single_pat_ident(pat) {
        tracked.insert(name);
        true
      } else {
        early.push(discard_fate(PathFate::Returned));
        false
      }
    },
    | ExprFate::Dropped => {
      early.push(PathFate::Dropped);
      false
    },
    | ExprFate::Stored => false,
    | ExprFate::None => {
      remove_pat_names(pat, tracked);
      init.live
    },
  }
}

fn apply_discarded_stmt(out: EvalOutcome, early: &mut Vec<PathFate>) -> bool {
  match out.fate {
    | ExprFate::Dropped => {
      early.push(PathFate::Dropped);
      false
    },
    | ExprFate::Returned => {
      early.push(discard_fate(PathFate::Returned));
      false
    },
    | ExprFate::Stored => false,
    | ExprFate::None => out.live,
  }
}

fn combine_branches(outcomes: &[EvalOutcome]) -> EvalOutcome {
  let active: Vec<EvalOutcome> = outcomes.iter().copied().filter(|out| !out.diverges).collect();
  if active.is_empty() {
    return EvalOutcome { fate: ExprFate::Stored, live: false, diverges: true };
  }
  if active.len() == 1 {
    return active[0];
  }
  if active.iter().all(|out| out.live && out.fate == ExprFate::None) {
    return EvalOutcome { fate: ExprFate::None, live: true, diverges: false };
  }
  let mut joined = exit_fate(active[0].fate, active[0].live);
  for out in &active[1..] {
    joined = join_fate(joined, exit_fate(out.fate, out.live));
  }
  EvalOutcome { fate: path_to_expr_fate(joined), live: false, diverges: false }
}

fn combine_seq_fates(left: EvalOutcome, right: EvalOutcome) -> EvalOutcome {
  EvalOutcome {
    fate:     merge_expr_fates(left.fate, right.fate),
    live:     right.live,
    diverges: left.diverges || right.diverges,
  }
}

fn merge_expr_fates(a: ExprFate, b: ExprFate) -> ExprFate {
  match (a, b) {
    | (ExprFate::Dropped, _) | (_, ExprFate::Dropped) => ExprFate::Dropped,
    | (ExprFate::Returned, _) | (_, ExprFate::Returned) => ExprFate::Returned,
    | (ExprFate::Stored, _) | (_, ExprFate::Stored) => ExprFate::Stored,
    | (ExprFate::None, ExprFate::None) => ExprFate::None,
  }
}

fn call_last_ident(call: &ExprCall) -> Option<String> {
  let Expr::Path(path) = strip_parens(&call.func) else {
    return None;
  };
  path.path.segments.last().map(|seg| seg.ident.to_string())
}

fn is_wrapper_callee(name: &str) -> bool {
  matches!(name, "new" | "from" | "into") || name.starts_with(|c: char| c.is_uppercase())
}

fn closure_param_names(closure: &ExprClosure) -> BTreeSet<String> {
  let mut names = BTreeSet::new();
  for input in &closure.inputs {
    collect_pat_names(input, &mut names);
  }
  names
}

fn single_pat_ident(pat: &Pat) -> Option<String> {
  match pat {
    | Pat::Ident(ident) => Some(ident.ident.to_string()),
    | Pat::Type(typed) => single_pat_ident(&typed.pat),
    | Pat::TupleStruct(tuple) if tuple.elems.len() == 1 => single_pat_ident(&tuple.elems[0]),
    | _ => None,
  }
}

fn remove_pat_names(pat: &Pat, names: &mut BTreeSet<String>) {
  let mut bound = BTreeSet::new();
  collect_pat_names(pat, &mut bound);
  for name in bound {
    names.remove(&name);
  }
}

fn collect_pat_names(pat: &Pat, names: &mut BTreeSet<String>) {
  struct Finder<'a>(&'a mut BTreeSet<String>);
  impl<'ast> syn::visit::Visit<'ast> for Finder<'_> {
    fn visit_pat_ident(&mut self, pat: &'ast syn::PatIdent) {
      self.0.insert(pat.ident.to_string());
      syn::visit::visit_pat_ident(self, pat);
    }
  }
  let mut finder = Finder(names);
  syn::visit::Visit::visit_pat(&mut finder, pat);
}

fn captures_by_value(expr: &Expr, tracked: &BTreeSet<String>, is_move: bool) -> bool {
  find_used_name(expr, tracked, is_move).is_some()
}

fn mentions_any(expr: &Expr, tracked: &BTreeSet<String>) -> bool {
  find_used_name(expr, tracked, true).is_some()
}

fn mentions_any_block(block: &Block, tracked: &BTreeSet<String>) -> bool {
  let mut finder = ScopeFinder { tracked: tracked.clone(), include_refs: true, found: None };
  finder.walk_block(block);
  finder.found.is_some()
}

fn find_moved_name(expr: &Expr, tracked: &BTreeSet<String>) -> Option<String> {
  find_used_name(expr, tracked, false)
}

fn find_used_name(expr: &Expr, tracked: &BTreeSet<String>, include_refs: bool) -> Option<String> {
  let mut finder = ScopeFinder { tracked: tracked.clone(), include_refs, found: None };
  syn::visit::Visit::visit_expr(&mut finder, expr);
  finder.found
}

struct ScopeFinder {
  tracked:      BTreeSet<String>,
  include_refs: bool,
  found:        Option<String>,
}

impl ScopeFinder {
  fn walk_block(&mut self, block: &Block) {
    let saved = self.tracked.clone();
    for stmt in &block.stmts {
      if self.found.is_some() {
        break;
      }
      match stmt {
        | Stmt::Local(local) => {
          if let Some(init) = &local.init {
            syn::visit::Visit::visit_expr(self, &init.expr);
            if let Some((_, diverge)) = &init.diverge {
              syn::visit::Visit::visit_expr(self, diverge);
            }
          }
          remove_pat_names(&local.pat, &mut self.tracked);
        },
        | Stmt::Expr(expr, _) => syn::visit::Visit::visit_expr(self, expr),
        | Stmt::Item(_) | Stmt::Macro(_) => {},
      }
    }
    self.tracked = saved;
  }
}

impl<'ast> syn::visit::Visit<'ast> for ScopeFinder {
  fn visit_block(&mut self, block: &'ast Block) {
    self.walk_block(block);
  }

  fn visit_expr_closure(&mut self, closure: &'ast ExprClosure) {
    let saved = self.tracked.clone();
    for input in &closure.inputs {
      remove_pat_names(input, &mut self.tracked);
    }
    syn::visit::Visit::visit_expr(self, &closure.body);
    self.tracked = saved;
  }

  fn visit_arm(&mut self, arm: &'ast syn::Arm) {
    let saved = self.tracked.clone();
    remove_pat_names(&arm.pat, &mut self.tracked);
    if let Some((_, guard)) = &arm.guard {
      syn::visit::Visit::visit_expr(self, guard);
    }
    syn::visit::Visit::visit_expr(self, &arm.body);
    self.tracked = saved;
  }

  fn visit_expr_for_loop(&mut self, for_loop: &'ast syn::ExprForLoop) {
    syn::visit::Visit::visit_expr(self, &for_loop.expr);
    let saved = self.tracked.clone();
    remove_pat_names(&for_loop.pat, &mut self.tracked);
    self.walk_block(&for_loop.body);
    self.tracked = saved;
  }

  fn visit_expr_reference(&mut self, reference: &'ast syn::ExprReference) {
    if self.include_refs {
      syn::visit::visit_expr_reference(self, reference);
    }
  }

  fn visit_expr_path(&mut self, path: &'ast syn::ExprPath) {
    if self.found.is_none()
      && let Some(ident) = path.path.get_ident()
    {
      let name = ident.to_string();
      if self.tracked.contains(&name) {
        self.found = Some(name);
      }
    }
  }
}
