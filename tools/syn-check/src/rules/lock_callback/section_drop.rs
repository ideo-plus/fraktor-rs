use std::collections::{BTreeMap, BTreeSet};

use syn::{Block, Expr, ExprCall, ExprClosure, ExprIf, ExprMatch, ExprMethodCall, Member, Pat, Path, Stmt};
use syn_check_judge::section_drop::{PathFate, discard_fate, join_fate};

use super::{
  FnBody,
  fn_context::FnContext,
  lowering,
  user_call::{FieldUse, strip_parens},
};

const UNCONDITIONAL_STORING_METHODS: [&str; 6] = ["push", "push_back", "push_front", "insert", "replace", "set"];

const PRESERVING_METHODS: [&str; 7] =
  ["into", "unwrap", "expect", "ok_or", "ok_or_else", "transpose", "flatten"];

const DISCARDING_METHODS: [&str; 6] = ["is_ok", "is_err", "is_some", "is_none", "is_empty", "len"];

const MAX_HELPER_DEPTH: usize = 32;

/// Checks every candidate parameter (and local binding carrying one) against a
/// `with` section closure, returning the names of parameters that can be
/// dropped inside the section (#1424).
pub(super) fn check_section(
  closure: &ExprClosure,
  receiver_fields: &[FieldUse],
  visible_origins: &BTreeMap<String, String>,
  already_reported: &BTreeSet<String>,
  cx: &FnContext<'_>,
) -> Vec<String> {
  let closure_params = closure_param_names(closure);
  let section_param = closure.inputs.first().and_then(single_pat_ident);
  let section_owner = receiver_fields.first().and_then(|field| cx.field_inner_struct_name(field));
  let mut violations = Vec::new();
  for (param_name, param_ty) in cx.fn_params() {
    if already_reported.contains(param_name) {
      continue;
    }
    let mut tracked = BTreeSet::new();
    for (visible_name, origin) in visible_origins {
      if origin == param_name && !closure_params.contains(visible_name) {
        tracked.insert(visible_name.clone());
      }
    }
    let shadowed = tracked.is_empty();
    let captured = !shadowed && captures_by_value(&closure.body, &tracked, closure.capture.is_some());
    let paths = if captured {
      let mut eval = Evaluator {
        cx,
        module: cx.scope().module.clone(),
        section_param: section_param.as_deref(),
        section_owner: section_owner.as_deref(),
        section_locals: BTreeSet::new(),
        active_helpers: BTreeSet::new(),
        depth: 0,
      };
      eval.eval_body(&closure.body, tracked)
    } else {
      Vec::new()
    };
    if let Some(reported) = lowering::section_drop_judge(param_name, param_ty, shadowed, captured, paths, cx) {
      violations.push(reported);
    }
  }
  violations
}

/// Returns the originating parameter if `expr` transfers ownership of a
/// tracked value into its result (e.g. `Box::new(callback)`, `Some(callback)`),
/// excluding calls that invoke the closure (`callback()`).
pub(super) fn expr_carries_param(expr: &Expr, resolve: &dyn Fn(&str) -> Option<String>) -> Option<String> {
  match strip_parens(expr) {
    | Expr::Path(path) => resolve(&path.path.get_ident()?.to_string()),
    | Expr::Cast(cast) => expr_carries_param(&cast.expr, resolve),
    | Expr::Try(expr_try) => expr_carries_param(&expr_try.expr, resolve),
    | Expr::Tuple(tuple) => tuple.elems.iter().find_map(|elem| expr_carries_param(elem, resolve)),
    | Expr::Array(array) => array.elems.iter().find_map(|elem| expr_carries_param(elem, resolve)),
    | Expr::Struct(expr_struct) => expr_struct
      .fields
      .iter()
      .map(|field| &field.expr)
      .chain(expr_struct.rest.as_deref())
      .find_map(|elem| expr_carries_param(elem, resolve)),
    | Expr::Call(call) => {
      let callee = call_last_ident(call)?;
      if is_wrapper_callee(&callee) {
        call.args.iter().find_map(|arg| expr_carries_param(arg, resolve))
      } else {
        None
      }
    },
    | Expr::MethodCall(call) => {
      let method = call.method.to_string();
      if PRESERVING_METHODS.contains(&method.as_str()) || matches!(method.as_str(), "ok" | "err") {
        expr_carries_param(&call.receiver, resolve)
      } else {
        None
      }
    },
    | Expr::Block(block) => block_tail(&block.block).and_then(|tail| expr_carries_param(tail, resolve)),
    | Expr::Unsafe(block) => block_tail(&block.block).and_then(|tail| expr_carries_param(tail, resolve)),
    | _ => None,
  }
}

fn block_tail(block: &Block) -> Option<&Expr> {
  match block.stmts.last()? {
    | Stmt::Expr(expr, None) => Some(expr),
    | _ => None,
  }
}

/// Which variant of a `Result` carries the returned closure, when known.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ReturnSlot {
  Any,
  Ok,
  Err,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExprFate {
  None,
  Stored,
  Returned(ReturnSlot),
  Dropped,
}

#[derive(Clone, Copy)]
struct EvalOutcome {
  fate:     ExprFate,
  live:     bool,
  diverges: bool,
}

#[derive(Clone, Copy)]
struct HelperSummary {
  fate: PathFate,
  slot: ReturnSlot,
}

#[derive(Clone, Copy)]
struct PathExit {
  fate: PathFate,
  slot: ReturnSlot,
}

type HelperKey = (Vec<String>, Option<String>, String, usize, usize);

struct Evaluator<'c> {
  cx:             &'c FnContext<'c>,
  module:         Vec<String>,
  section_param:  Option<&'c str>,
  section_owner:  Option<&'c str>,
  section_locals: BTreeSet<String>,
  active_helpers: BTreeSet<HelperKey>,
  depth:          usize,
}

impl<'c> Evaluator<'c> {
  fn eval_body(&mut self, expr: &Expr, mut tracked: BTreeSet<String>) -> Vec<PathFate> {
    let mut early = Vec::new();
    let outcome = self.eval_expr(expr, &mut tracked, true, &mut early);
    if !outcome.diverges {
      early.push(exit_path(outcome.fate, outcome.live));
    }
    early.into_iter().map(|exit| exit.fate).collect()
  }

  fn eval_block(
    &mut self,
    block: &Block,
    outer_tracked: &BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathExit>,
  ) -> EvalOutcome {
    let mut tracked = outer_tracked.clone();
    let saved_locals = self.section_locals.clone();
    let mut cur_live = live;
    let last = block.stmts.len().saturating_sub(1);
    for (index, stmt) in block.stmts.iter().enumerate() {
      match stmt {
        | Stmt::Local(local) => {
          collect_pat_names(&local.pat, &mut self.section_locals);
          let Some(init) = &local.init else {
            remove_pat_names(&local.pat, &mut tracked);
            continue;
          };
          if is_wildcard_place_read(&local.pat, &init.expr) {
            continue;
          }
          let init_out = self.eval_expr(&init.expr, &mut tracked, cur_live, early);
          if let Some((_, diverge)) = &init.diverge {
            let mut div_tracked = tracked.clone();
            self.eval_expr(diverge, &mut div_tracked, init_out.live, early);
          }
          if init_out.diverges {
            self.section_locals = saved_locals;
            return EvalOutcome { fate: ExprFate::Stored, live: false, diverges: true };
          }
          cur_live = apply_local_binding(&local.pat, init_out, &mut tracked, early);
        },
        | Stmt::Expr(expr, None) if index == last => {
          let out = self.eval_expr(expr, &mut tracked, cur_live, early);
          self.section_locals = saved_locals;
          return out;
        },
        | Stmt::Expr(expr, _) => {
          let out = self.eval_expr(expr, &mut tracked, cur_live, early);
          if out.diverges {
            self.section_locals = saved_locals;
            return EvalOutcome { fate: ExprFate::Stored, live: false, diverges: true };
          }
          cur_live = apply_discarded_stmt(out, early);
        },
        | Stmt::Item(_) | Stmt::Macro(_) => {},
      }
    }
    self.section_locals = saved_locals;
    EvalOutcome { fate: ExprFate::None, live: cur_live, diverges: false }
  }

  fn eval_expr(
    &mut self,
    expr: &Expr,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathExit>,
  ) -> EvalOutcome {
    match expr {
      | Expr::Path(path) => {
        if let Some(ident) = path.path.get_ident()
          && tracked.contains(&ident.to_string())
        {
          return EvalOutcome { fate: ExprFate::Returned(ReturnSlot::Any), live: false, diverges: false };
        }
        EvalOutcome { fate: ExprFate::None, live, diverges: false }
      },
      | Expr::Block(block) => self.eval_block(&block.block, tracked, live, early),
      | Expr::Unsafe(block) => self.eval_block(&block.block, tracked, live, early),
      | Expr::Return(ret) => {
        if let Some(inner) = &ret.expr {
          let out = self.eval_expr(inner, tracked, live, early);
          if !out.diverges {
            early.push(exit_path(out.fate, out.live));
          }
        } else {
          early.push(PathExit { fate: if live { PathFate::Dropped } else { PathFate::Stored }, slot: ReturnSlot::Any });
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
          EvalOutcome { fate: ExprFate::Returned(ReturnSlot::Any), live: false, diverges: false }
        } else {
          EvalOutcome { fate: ExprFate::None, live, diverges: false }
        }
      },
      | Expr::Async(expr_async) => {
        if mentions_any_block(&expr_async.block, tracked) {
          EvalOutcome { fate: ExprFate::Returned(ReturnSlot::Any), live: false, diverges: false }
        } else {
          EvalOutcome { fate: ExprFate::None, live, diverges: false }
        }
      },
      | Expr::Paren(paren) => self.eval_expr(&paren.expr, tracked, live, early),
      | Expr::Group(group) => self.eval_expr(&group.expr, tracked, live, early),
      | Expr::Cast(cast) => self.eval_expr(&cast.expr, tracked, live, early),
      | Expr::Try(expr_try) => self.eval_try(expr_try, tracked, live, early),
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

  fn eval_try(
    &mut self,
    expr_try: &syn::ExprTry,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathExit>,
  ) -> EvalOutcome {
    let out = self.eval_expr(&expr_try.expr, tracked, live, early);
    if out.diverges {
      return out;
    }
    match out.fate {
      | ExprFate::None if out.live => {
        // Early `Err` return from `?` drops the still-live closure inside `with`.
        early.push(PathExit { fate: PathFate::Dropped, slot: ReturnSlot::Any });
        out
      },
      | ExprFate::Returned(ReturnSlot::Err) => {
        // On `Err`, `?` returns the closure out of `with`; on `Ok`, it was already stored.
        early.push(PathExit { fate: PathFate::Returned, slot: ReturnSlot::Err });
        EvalOutcome { fate: ExprFate::Stored, live: false, diverges: false }
      },
      | ExprFate::Returned(ReturnSlot::Ok | ReturnSlot::Any) => {
        EvalOutcome { fate: ExprFate::Returned(ReturnSlot::Any), live: false, diverges: false }
      },
      | _ => out,
    }
  }

  fn eval_if(
    &mut self,
    expr_if: &ExprIf,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathExit>,
  ) -> EvalOutcome {
    let cond = self.eval_expr(&expr_if.cond, tracked, live, early);
    let after_cond_live = apply_discarded_stmt(cond, early);
    let then_out = self.eval_block(&expr_if.then_branch, tracked, after_cond_live, early);
    let else_out = match &expr_if.else_branch {
      | Some((_, else_expr)) => {
        let mut else_tracked = tracked.clone();
        self.eval_expr(else_expr, &mut else_tracked, after_cond_live, early)
      },
      | None => EvalOutcome { fate: ExprFate::None, live: after_cond_live, diverges: false },
    };
    combine_branches(&[then_out, else_out])
  }

  fn eval_match(
    &mut self,
    expr_match: &ExprMatch,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathExit>,
  ) -> EvalOutcome {
    let head = self.eval_expr(&expr_match.expr, tracked, live, early);
    if head.diverges {
      return head;
    }
    let scrutinee_carried = matches!(head.fate, ExprFate::Returned(_));
    let mut arm_entry_live = if scrutinee_carried { false } else { apply_discarded_stmt(head, early) };
    let mut outcomes = Vec::with_capacity(expr_match.arms.len());
    for arm in &expr_match.arms {
      let mut arm_tracked = tracked.clone();
      let mut arm_live = arm_entry_live;
      remove_pat_names(&arm.pat, &mut arm_tracked);
      if scrutinee_carried {
        let mut bound = BTreeSet::new();
        collect_pat_names(&arm.pat, &mut bound);
        if !bound.is_empty() {
          arm_tracked.extend(bound);
          arm_live = true;
        } else if pat_drops_payload(&arm.pat) {
          arm_live = true;
        }
      }
      if let Some((_, guard)) = &arm.guard {
        let g = self.eval_expr(guard, &mut arm_tracked, arm_live, early);
        let after_guard = apply_discarded_stmt(g, early);
        arm_live = after_guard;
        if !scrutinee_carried {
          arm_entry_live = after_guard;
        }
      }
      outcomes.push(self.eval_expr(&arm.body, &mut arm_tracked, arm_live, early));
    }
    combine_branches(&outcomes)
  }

  fn eval_method_call(
    &mut self,
    call: &ExprMethodCall,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathExit>,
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
    if let Some(pos) = arg_outcomes.iter().position(|out| matches!(out.fate, ExprFate::Returned(_) | ExprFate::Dropped))
    {
      if arg_outcomes[pos].fate == ExprFate::Dropped {
        return EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false };
      }
      let owner = self.receiver_owner(&call.receiver);
      let is_storing = UNCONDITIONAL_STORING_METHODS.contains(&method.as_str());
      if (!is_storing || owner.is_some())
        && let Some(summary) = self.eval_method_helper(&method, owner.as_deref(), call.args.len(), pos)
      {
        return EvalOutcome { fate: summary_to_expr_fate(summary), live: false, diverges: false };
      }
      if is_storing {
        return EvalOutcome { fate: ExprFate::Stored, live: false, diverges: false };
      }
      return EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false };
    }
    if let ExprFate::Returned(slot) = recv.fate {
      let fate = apply_receiver_method(&method, slot);
      return EvalOutcome { fate, live: cur_live, diverges: false };
    }
    EvalOutcome { fate: recv.fate, live: cur_live, diverges: false }
  }

  fn eval_call(
    &mut self,
    call: &ExprCall,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathExit>,
  ) -> EvalOutcome {
    let mut cur_live = live;
    let mut arg_outcomes = Vec::with_capacity(call.args.len());
    for arg in &call.args {
      let out = self.eval_expr(arg, tracked, cur_live, early);
      cur_live = out.live;
      arg_outcomes.push(out);
    }
    let Some(pos) = arg_outcomes.iter().position(|out| matches!(out.fate, ExprFate::Returned(_) | ExprFate::Dropped))
    else {
      let stored = arg_outcomes.iter().any(|out| out.fate == ExprFate::Stored);
      return EvalOutcome {
        fate:     if stored { ExprFate::Stored } else { ExprFate::None },
        live:     cur_live,
        diverges: false,
      };
    };
    if arg_outcomes[pos].fate == ExprFate::Dropped {
      return EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false };
    }
    let Expr::Path(func_path) = strip_parens(&call.func) else {
      return EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false };
    };
    let Some(callee) = func_path.path.segments.last().map(|seg| seg.ident.to_string()) else {
      return EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false };
    };
    if callee == "drop" {
      return EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false };
    }
    if callee == "replace" && pos == 1 {
      return EvalOutcome { fate: ExprFate::Stored, live: false, diverges: false };
    }
    if callee == "Ok" {
      return EvalOutcome { fate: ExprFate::Returned(ReturnSlot::Ok), live: false, diverges: false };
    }
    if callee == "Err" {
      return EvalOutcome { fate: ExprFate::Returned(ReturnSlot::Err), live: false, diverges: false };
    }
    if is_wrapper_callee(&callee) {
      return EvalOutcome { fate: ExprFate::Returned(ReturnSlot::Any), live: false, diverges: false };
    }
    if let Some(summary) = self.eval_free_helper(&func_path.path, &callee, call.args.len(), pos) {
      return EvalOutcome { fate: summary_to_expr_fate(summary), live: false, diverges: false };
    }
    EvalOutcome { fate: ExprFate::Dropped, live: false, diverges: false }
  }

  fn eval_assign(
    &mut self,
    assign: &syn::ExprAssign,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathExit>,
  ) -> EvalOutcome {
    let right = self.eval_expr(&assign.right, tracked, live, early);
    if let Expr::Path(left_path) = strip_parens(&assign.left)
      && let Some(ident) = left_path.path.get_ident()
    {
      let name = ident.to_string();
      if self.section_locals.contains(&name) {
        return match right.fate {
          | ExprFate::Returned(_) => {
            tracked.insert(name);
            EvalOutcome { fate: ExprFate::None, live: true, diverges: false }
          },
          | other => EvalOutcome { fate: other, live: right.live, diverges: right.diverges },
        };
      }
    }
    match right.fate {
      | ExprFate::Returned(_) => EvalOutcome { fate: ExprFate::Stored, live: false, diverges: false },
      | other => EvalOutcome { fate: other, live: right.live, diverges: right.diverges },
    }
  }

  fn eval_compound<'e>(
    &mut self,
    elems: impl Iterator<Item = &'e Expr>,
    tracked: &mut BTreeSet<String>,
    live: bool,
    early: &mut Vec<PathExit>,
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
      | Expr::Field(field) => {
        let on_self = matches!(strip_parens(&field.base), Expr::Path(path) if path.path.is_ident("self"));
        match &field.member {
          | Member::Named(ident) => {
            let field_use = FieldUse { name: ident.to_string(), on_self, positional: false };
            self.cx.field_inner_struct_name(&field_use)
          },
          | Member::Unnamed(_) => None,
        }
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

  fn eval_method_helper(
    &mut self,
    name: &str,
    owner: Option<&str>,
    arity: usize,
    arg_pos: usize,
  ) -> Option<HelperSummary> {
    let candidates: Vec<&FnBody> = self
      .cx
      .fn_bodies(name)
      .iter()
      .filter(|body| body.owner.is_some() && body.params.len() == arity)
      .collect();
    let narrowed: Vec<&FnBody> = match owner {
      | Some(expected) => candidates.into_iter().filter(|body| body.owner.as_deref() == Some(expected)).collect(),
      | None => candidates,
    };
    if narrowed.is_empty() {
      return None;
    }
    self.eval_helper_bodies(name, &narrowed, arity, arg_pos)
  }

  fn eval_free_helper(&mut self, path: &Path, name: &str, arity: usize, arg_pos: usize) -> Option<HelperSummary> {
    let target_module = resolve_call_module(&self.module, path)?;
    let matched: Vec<&FnBody> = self
      .cx
      .fn_bodies(name)
      .iter()
      .filter(|body| body.owner.is_none() && body.params.len() == arity && body.module == target_module)
      .collect();
    if matched.is_empty() {
      return None;
    }
    self.eval_helper_bodies(name, &matched, arity, arg_pos)
  }

  fn eval_helper_bodies(
    &mut self,
    name: &str,
    bodies: &[&FnBody],
    arity: usize,
    arg_pos: usize,
  ) -> Option<HelperSummary> {
    if self.depth >= MAX_HELPER_DEPTH {
      return None;
    }
    let mut combined_fate: Option<PathFate> = None;
    let mut combined_slot: Option<ReturnSlot> = None;
    for body in bodies {
      let key: HelperKey = (body.module.clone(), body.owner.clone(), name.to_string(), arity, arg_pos);
      if !self.active_helpers.insert(key.clone()) {
        return None;
      }
      let summary = if body.is_async {
        HelperSummary { fate: PathFate::Returned, slot: ReturnSlot::Any }
      } else {
        self.eval_single_helper_body(body, arg_pos)
      };
      self.active_helpers.remove(&key);
      combined_fate = Some(match combined_fate {
        | Some(prev) => join_fate(prev, summary.fate),
        | None => summary.fate,
      });
      if summary.fate == PathFate::Returned {
        combined_slot = Some(match combined_slot {
          | Some(prev) if prev == summary.slot => prev,
          | Some(_) => ReturnSlot::Any,
          | None => summary.slot,
        });
      }
    }
    combined_fate.map(|fate| HelperSummary { fate, slot: combined_slot.unwrap_or(ReturnSlot::Any) })
  }

  fn eval_single_helper_body(&mut self, body: &FnBody, arg_pos: usize) -> HelperSummary {
    let Some(param) = body.params.get(arg_pos).and_then(Option::as_ref) else {
      return HelperSummary { fate: PathFate::Dropped, slot: ReturnSlot::Any };
    };
    let saved_module = core::mem::replace(&mut self.module, body.module.clone());
    let saved_locals = core::mem::take(&mut self.section_locals);
    self.depth += 1;
    let mut tracked = BTreeSet::new();
    tracked.insert(param.clone());
    let mut early = Vec::new();
    let out = self.eval_block(&body.body, &tracked, true, &mut early);
    if !out.diverges {
      early.push(exit_path(out.fate, out.live));
    }
    self.depth -= 1;
    self.section_locals = saved_locals;
    self.module = saved_module;
    let mut fate = PathFate::Stored;
    let mut slot: Option<ReturnSlot> = None;
    for exit in early {
      fate = join_fate(fate, exit.fate);
      if exit.fate == PathFate::Returned {
        slot = Some(match slot {
          | Some(prev) if prev == exit.slot => prev,
          | Some(_) => ReturnSlot::Any,
          | None => exit.slot,
        });
      }
    }
    HelperSummary { fate, slot: if fate == PathFate::Returned { slot.unwrap_or(ReturnSlot::Any) } else { ReturnSlot::Any } }
  }
}

fn resolve_call_module(current: &[String], path: &Path) -> Option<Vec<String>> {
  if path.leading_colon.is_some() {
    return None;
  }
  let segments: Vec<String> = path.segments.iter().map(|seg| seg.ident.to_string()).collect();
  if segments.is_empty() {
    return None;
  }
  let prefix = &segments[..segments.len() - 1];
  if prefix.is_empty() {
    return Some(current.to_vec());
  }
  if prefix[0] == "crate" {
    return Some(prefix[1..].to_vec());
  }
  let mut resolved = current.to_vec();
  let mut iter = prefix.iter();
  if prefix[0] == "self" {
    iter.next();
  }
  for segment in iter {
    if segment == "super" {
      resolved.pop()?;
    } else {
      resolved.push(segment.clone());
    }
  }
  Some(resolved)
}

fn apply_receiver_method(method: &str, slot: ReturnSlot) -> ExprFate {
  match method {
    | "ok" => match slot {
      | ReturnSlot::Err => path_to_expr_fate(discard_fate(PathFate::Returned)),
      | ReturnSlot::Ok | ReturnSlot::Any => ExprFate::Returned(ReturnSlot::Any),
    },
    | "err" => match slot {
      | ReturnSlot::Ok => path_to_expr_fate(discard_fate(PathFate::Returned)),
      | ReturnSlot::Err | ReturnSlot::Any => ExprFate::Returned(ReturnSlot::Any),
    },
    | _ if PRESERVING_METHODS.contains(&method) => ExprFate::Returned(ReturnSlot::Any),
    | _ if DISCARDING_METHODS.contains(&method) => path_to_expr_fate(discard_fate(PathFate::Returned)),
    | _ => ExprFate::Dropped,
  }
}

fn exit_path(fate: ExprFate, live: bool) -> PathExit {
  match fate {
    | ExprFate::Returned(slot) => PathExit { fate: PathFate::Returned, slot },
    | ExprFate::Stored => PathExit { fate: PathFate::Stored, slot: ReturnSlot::Any },
    | ExprFate::Dropped => PathExit { fate: PathFate::Dropped, slot: ReturnSlot::Any },
    | ExprFate::None => PathExit {
      fate: if live { PathFate::Dropped } else { PathFate::Stored },
      slot: ReturnSlot::Any,
    },
  }
}

fn exit_fate(fate: ExprFate, live: bool) -> PathFate {
  exit_path(fate, live).fate
}

fn path_to_expr_fate(fate: PathFate) -> ExprFate {
  match fate {
    | PathFate::Stored => ExprFate::Stored,
    | PathFate::Returned => ExprFate::Returned(ReturnSlot::Any),
    | PathFate::Dropped => ExprFate::Dropped,
  }
}

fn summary_to_expr_fate(summary: HelperSummary) -> ExprFate {
  match summary.fate {
    | PathFate::Stored => ExprFate::Stored,
    | PathFate::Returned => ExprFate::Returned(summary.slot),
    | PathFate::Dropped => ExprFate::Dropped,
  }
}

fn is_wildcard_place_read(pat: &Pat, expr: &Expr) -> bool {
  matches!(pat, Pat::Wild(_)) && matches!(strip_parens(expr), Expr::Path(path) if path.path.get_ident().is_some())
}

fn pat_drops_payload(pat: &Pat) -> bool {
  match pat {
    | Pat::Wild(_) => true,
    | Pat::TupleStruct(tuple) => tuple.elems.iter().any(pat_drops_payload),
    | Pat::Tuple(tuple) => tuple.elems.iter().any(pat_drops_payload),
    | Pat::Struct(expr_struct) => expr_struct.fields.iter().any(|field| pat_drops_payload(&field.pat)),
    | Pat::Or(pat_or) => pat_or.cases.iter().any(pat_drops_payload),
    | _ => false,
  }
}

fn apply_local_binding(
  pat: &Pat,
  init: EvalOutcome,
  tracked: &mut BTreeSet<String>,
  early: &mut Vec<PathExit>,
) -> bool {
  match init.fate {
    | ExprFate::Returned(_) => {
      if let Some(name) = single_pat_ident(pat) {
        tracked.insert(name);
        true
      } else {
        early.push(PathExit { fate: discard_fate(PathFate::Returned), slot: ReturnSlot::Any });
        false
      }
    },
    | ExprFate::Dropped => {
      early.push(PathExit { fate: PathFate::Dropped, slot: ReturnSlot::Any });
      false
    },
    | ExprFate::Stored => false,
    | ExprFate::None => {
      remove_pat_names(pat, tracked);
      init.live
    },
  }
}

fn apply_discarded_stmt(out: EvalOutcome, early: &mut Vec<PathExit>) -> bool {
  match out.fate {
    | ExprFate::Dropped => {
      early.push(PathExit { fate: PathFate::Dropped, slot: ReturnSlot::Any });
      false
    },
    | ExprFate::Returned(_) => {
      early.push(PathExit { fate: discard_fate(PathFate::Returned), slot: ReturnSlot::Any });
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
  let mut slot: Option<ReturnSlot> = None;
  for out in &active {
    joined = join_fate(joined, exit_fate(out.fate, out.live));
    if let ExprFate::Returned(s) = out.fate {
      slot = Some(match slot {
        | Some(prev) if prev == s => prev,
        | Some(_) => ReturnSlot::Any,
        | None => s,
      });
    }
  }
  let fate = match joined {
    | PathFate::Returned => ExprFate::Returned(slot.unwrap_or(ReturnSlot::Any)),
    | other => path_to_expr_fate(other),
  };
  EvalOutcome { fate, live: false, diverges: false }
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
    | (ExprFate::Returned(sa), ExprFate::Returned(sb)) => {
      ExprFate::Returned(if sa == sb { sa } else { ReturnSlot::Any })
    },
    | (ExprFate::Returned(s), _) | (_, ExprFate::Returned(s)) => ExprFate::Returned(s),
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
            if !(!self.include_refs && is_wildcard_place_read(&local.pat, &init.expr)) {
              syn::visit::Visit::visit_expr(self, &init.expr);
            }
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
