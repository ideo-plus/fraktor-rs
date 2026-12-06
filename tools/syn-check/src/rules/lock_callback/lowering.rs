use std::collections::{BTreeMap, BTreeSet};

use syn::{
  Expr, Member, Type, TypeParamBound, UnOp,
  visit::{self, Visit},
};
use syn_check_judge::replaced_drop::{
  self, Assign, Binding, BindingKind, Context, FieldDecl, Generic, LOCK_CALLBACK, Name, Place, Root, Step, Trait,
  TyNode,
};

/// A `let` binding of the scan, as the judge reads it.
pub(super) struct ScopeBinding<'b> {
  pub(super) name: Option<&'b str>,
  pub(super) kind: BindingKind,
  pub(super) fields: &'b [String],
}

/// The field whose old value an assignment to `left` drops under a guard,
/// judged by lock-callback (a) in `syn_check_judge`. `live` is whether a guard
/// is alive or the assignment is in a `with` section.
pub(super) fn replaced_drop(
  left: &Expr,
  live: bool,
  bindings: &[ScopeBinding<'_>],
  generics: &BTreeMap<String, BTreeSet<String>>,
  fields: &BTreeMap<String, Vec<Type>>,
) -> Option<String> {
  let mut names = Names::default();
  let cx = Context {
    fields: fields
      .iter()
      .flat_map(|(name, types)| types.iter().map(move |ty| (name, ty)))
      .map(|(name, ty)| FieldDecl { name: names.id(name), ty: type_nodes(ty, &mut names) })
      .collect(),
    generics: generics
      .iter()
      .map(|(name, bounds)| Generic {
        name: names.id(name),
        bounds: bounds.iter().map(String::as_str).map(trait_of).collect(),
      })
      .collect(),
    bindings: bindings
      .iter()
      .map(|binding| Binding {
        name: binding.name.map(|name| names.id(name)),
        kind: binding.kind,
        fields: binding.fields.iter().map(|field| names.id(field)).collect(),
      })
      .collect(),
  };
  let assign = Assign { live, place: place(left, &mut names) };
  replaced_drop::judge(&LOCK_CALLBACK, &cx, &assign).map(|field| names.name(field).to_string())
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

fn trait_of(name: &str) -> Trait {
  match name {
    | "Fn" => Trait::Fn,
    | "FnMut" => Trait::FnMut,
    | "FnOnce" => Trait::FnOnce,
    | _ => Trait::Other,
  }
}

/// The steps of a place expression, outermost first, down to the first
/// expression that is not a field, method call, index, `?`, borrow, unary
/// operator, parenthesis or group.
fn place(expr: &Expr, names: &mut Names) -> Place {
  let mut steps = Vec::new();
  let mut current = expr;
  loop {
    current = match current {
      | Expr::Field(field) => {
        steps.push(match &field.member {
          | Member::Named(name) => Step::Field(names.id(&name.to_string())),
          | Member::Unnamed(_) => Step::Unnamed,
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
/// trait object (`F` in `Vec<F>`).
fn type_nodes(ty: &Type, names: &mut Names) -> Vec<TyNode> {
  struct Collector<'n> {
    names: &'n mut Names,
    nodes: Vec<TyNode>,
    in_trait_object: usize,
  }
  impl<'ast> Visit<'ast> for Collector<'_> {
    fn visit_type(&mut self, ty: &'ast Type) {
      if self.in_trait_object == 0
        && let Type::Path(path) = ty
        && path.qself.is_none()
        && let Some(ident) = path.path.get_ident()
      {
        let id = self.names.id(&ident.to_string());
        self.nodes.push(TyNode::Ident(id));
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
        self.nodes.push(TyNode::Bound(trait_of(&segment.ident.to_string())));
      }
      visit::visit_type_param_bound(self, bound);
    }
  }
  let mut collector = Collector { names, nodes: Vec::new(), in_trait_object: 0 };
  collector.visit_type(ty);
  collector.nodes
}
