use std::collections::{BTreeMap, BTreeSet};

use syn::{
  Expr, Member, Type, TypeParamBound, UnOp,
  visit::{self, Visit},
};
use syn_check_judge::replaced_drop::{
  self, Assign, Binding, BindingKind, Context, FieldDecl, FieldRef, Generic, LOCK_CALLBACK, Name, Place, Root, Step,
  Trait, TyNode,
};

use super::{
  fn_context::FnContext,
  user_call::{FieldUse, strip_parens},
};

/// A `let` binding of the scan, as the judge reads it.
pub(super) struct ScopeBinding<'b> {
  pub(super) name: Option<&'b str>,
  pub(super) kind: BindingKind,
  pub(super) fields: &'b [FieldUse],
}

/// The field whose old value an assignment to `left` drops under a guard,
/// judged by lock-callback (a) in `syn_check_judge`. `live` is whether a guard
/// is alive or the assignment is in a `with` section.
pub(super) fn replaced_drop(
  left: &Expr,
  live: bool,
  bindings: &[ScopeBinding<'_>],
  cx: &FnContext<'_>,
) -> Option<String> {
  let mut names = Names::default();
  let self_struct = cx.self_struct().map(|name| names.id(name));
  let context = Context {
    fields: cx
      .owned_fields()
      .iter()
      .map(|field| FieldDecl {
        owner: names.id(&field.owner),
        name: names.id(&field.name),
        generics: generics(&cx.struct_generics(&field.owner), cx, &mut names),
        ty: type_nodes(&field.ty, cx, &mut names),
      })
      .collect(),
    generics: generics(cx.generics(), cx, &mut names),
    bindings: bindings
      .iter()
      .map(|binding| Binding {
        name: binding.name.map(|name| names.id(name)),
        kind: binding.kind,
        fields: binding.fields.iter().filter_map(|field| field_ref(field, self_struct, &mut names)).collect(),
      })
      .collect(),
  };
  let assign = Assign { live, place: place(left, self_struct, &mut names) };
  replaced_drop::judge(&LOCK_CALLBACK, &context, &assign).map(|field| names.name(field).to_string())
}

fn generics(by_param: &BTreeMap<String, BTreeSet<String>>, cx: &FnContext<'_>, names: &mut Names) -> Vec<Generic> {
  by_param
    .iter()
    .map(|(name, bounds)| Generic { name: names.id(name), bounds: bounds.iter().map(|bound| trait_of(bound, cx)).collect() })
    .collect()
}

/// The field a use refers to. A positional field (`.0`) is looked up only in
/// the struct that owns it, since tuples of every type share the index names.
fn field_ref(field: &FieldUse, self_struct: Option<Name>, names: &mut Names) -> Option<FieldRef> {
  let owner = if field.on_self { self_struct } else { None };
  if field.positional && owner.is_none() {
    return None;
  }
  Some(FieldRef { name: names.id(&field.name), owner })
}

#[derive(Default)]
struct Names {
  ids: BTreeMap<String, Name>,
  names: Vec<String>,
}

impl Names {
  fn id(&mut self, name: &str) -> Name {
    if let Some(id) = self.ids.get(name) {
      return *id;
    }
    let id = Name::try_from(self.names.len()).expect("fewer than 2^32 names in a file");
    self.ids.insert(name.to_string(), id);
    self.names.push(name.to_string());
    id
  }

  fn name(&self, id: Name) -> &str {
    &self.names[id as usize]
  }
}

/// The closure trait `name` is or has among its supertraits, through the
/// traits of the file (`trait Callback: Fn()`), or `Other`.
fn trait_of(name: &str, cx: &FnContext<'_>) -> Trait {
  let mut seen = BTreeSet::new();
  let mut pending = vec![name];
  while let Some(name) = pending.pop() {
    match name {
      | "Fn" => return Trait::Fn,
      | "FnMut" => return Trait::FnMut,
      | "FnOnce" => return Trait::FnOnce,
      | _ => {
        if seen.insert(name) {
          pending.extend(cx.supertraits(name).iter().map(String::as_str));
        }
      },
    }
  }
  Trait::Other
}

/// The steps of a place expression, outermost first, down to the first
/// expression that is not a field, method call, index, `?`, borrow, unary
/// operator, parenthesis or group.
fn place(expr: &Expr, self_struct: Option<Name>, names: &mut Names) -> Place {
  let mut steps = Vec::new();
  let mut current = expr;
  loop {
    current = match current {
      | Expr::Field(field) => {
        let on_self = matches!(strip_parens(&field.base), Expr::Path(path) if path.path.is_ident("self"));
        let field_use = match &field.member {
          | Member::Named(name) => FieldUse { name: name.to_string(), on_self, positional: false },
          | Member::Unnamed(index) => FieldUse { name: index.index.to_string(), on_self, positional: true },
        };
        steps.push(match field_ref(&field_use, self_struct, names) {
          | Some(field) => Step::Field(field),
          | None => Step::Unnamed,
        });
        &field.base
      },
      | Expr::MethodCall(call) => {
        steps.push(Step::MethodCall);
        &call.receiver
      },
      | Expr::Index(index) => {
        steps.push(Step::Index);
        &index.expr
      },
      | Expr::Try(expr_try) => {
        steps.push(Step::Try);
        &expr_try.expr
      },
      | Expr::Reference(reference) => {
        steps.push(Step::Reference);
        &reference.expr
      },
      | Expr::Unary(unary) => {
        steps.push(if matches!(unary.op, UnOp::Deref(_)) { Step::Deref } else { Step::OtherUnary });
        &unary.expr
      },
      | Expr::Paren(paren) => {
        steps.push(Step::Paren);
        &paren.expr
      },
      | Expr::Group(group) => {
        steps.push(Step::Group);
        &group.expr
      },
      | Expr::Path(path) => {
        let root = match path.path.get_ident() {
          | Some(ident) => Root::Ident(names.id(&ident.to_string())),
          | None => Root::Path,
        };
        return Place { steps, root };
      },
      | _ => return Place { steps, root: Root::Other },
    };
  }
}

/// The subterms of a declared type that can make it hold foreign code: every
/// trait object, every trait bound, and every path of one segment outside a
/// trait object (`F` in `Vec<F>`). A same-file alias brings the subterms of the
/// type it stands for (`SharedSink` those of `Arc<dyn EventSink>`).
fn type_nodes(ty: &Type, cx: &FnContext<'_>, names: &mut Names) -> Vec<TyNode> {
  struct Collector<'n, 'c> {
    names: &'n mut Names,
    cx: &'c FnContext<'c>,
    nodes: Vec<TyNode>,
    in_trait_object: usize,
    /// The aliases being expanded, so that a cycle stops, and the type
    /// parameters of each. Inside an alias, a name of one of its parameters
    /// is not a generic in scope: the argument in its place is visited at the
    /// use.
    expanding: Vec<(String, Vec<String>)>,
  }
  impl<'ast> Visit<'ast> for Collector<'_, '_> {
    fn visit_type(&mut self, ty: &'ast Type) {
      if let Type::Path(path) = ty
        && path.qself.is_none()
      {
        if self.in_trait_object == 0
          && let Some(ident) = path.path.get_ident()
        {
          let name = ident.to_string();
          let alias_param = self.expanding.last().is_some_and(|(_, params)| params.contains(&name));
          if !alias_param {
            let id = self.names.id(&name);
            self.nodes.push(TyNode::Ident(id));
          }
        }
        if let [segment] = path.path.segments.iter().collect::<Vec<_>>().as_slice() {
          let name = segment.ident.to_string();
          if !self.expanding.iter().any(|(expanding, _)| expanding == &name)
            && let Some(alias) = self.cx.alias(&name)
          {
            self.expanding.push((name, alias.params.clone()));
            self.visit_type(&alias.ty);
            self.expanding.pop();
          }
        }
      }
      visit::visit_type(self, ty);
    }

    fn visit_type_trait_object(&mut self, object: &'ast syn::TypeTraitObject) {
      self.nodes.push(TyNode::TraitObject);
      self.in_trait_object += 1;
      visit::visit_type_trait_object(self, object);
      self.in_trait_object -= 1;
    }

    fn visit_type_param_bound(&mut self, bound: &'ast TypeParamBound) {
      if let TypeParamBound::Trait(bound) = bound
        && let Some(segment) = bound.path.segments.last()
      {
        self.nodes.push(TyNode::Bound(trait_of(&segment.ident.to_string(), self.cx)));
      }
      visit::visit_type_param_bound(self, bound);
    }
  }
  let mut collector = Collector { names, cx, nodes: Vec::new(), in_trait_object: 0, expanding: Vec::new() };
  collector.visit_type(ty);
  collector.nodes
}
