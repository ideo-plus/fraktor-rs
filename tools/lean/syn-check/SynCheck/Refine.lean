import SynCheck.Model
open Aeneas Aeneas.Std Result

namespace syn_check_judge.model
open syn_check_judge replaced_drop

@[simp]
theorem deref_val {T : Type} (v : alloc.vec.Vec T) : (alloc.vec.Vec.deref v).val = v.val := by
  simp [alloc.vec.Vec.deref]

@[step]
theorem same_trait_spec (a b : Trait) : replaced_drop.same_trait a b ⦃ r => r = sameTrait a b ⦄ := by
  cases a <;> cases b <;> simp [replaced_drop.same_trait, sameTrait]

@[step]
theorem same_kind_spec (a b : BindingKind) : replaced_drop.same_kind a b ⦃ r => r = sameKind a b ⦄ := by
  cases a <;> cases b <;> simp [replaced_drop.same_kind, sameKind]

theorem any_drop_step {α} (xs : List α) (f : α → Bool) (i : Nat) (h : i < xs.length) :
    (xs.drop i).any f = (f xs[i] || (xs.drop (i + 1)).any f) := by
  rw [List.drop_eq_getElem_cons h, List.any_cons]

theorem is_closure_trait_loop_spec (rule : Rule) (t : Trait) (i : Usize) (hi : i.val ≤ 3) :
    replaced_drop.is_closure_trait_loop rule t i
      ⦃ r => r = (rule.closure_traits.val.drop i.val).any (sameTrait · t) ⦄ := by
  unfold replaced_drop.is_closure_trait_loop
  apply loop.spec_decr_nat (fun (s : Usize) => 3 - s.val)
    (fun s => s.val ≤ 3 ∧ (rule.closure_traits.val.drop s.val).any (sameTrait · t) =
      (rule.closure_traits.val.drop i.val).any (sameTrait · t))
  · rintro q ⟨hq, heq⟩
    unfold replaced_drop.is_closure_trait_loop.body
    have hlen : rule.closure_traits.val.length = 3 := by simp
    split
    · rename_i hlt
      have hql : q.val < rule.closure_traits.val.length := by scalar_tac
      rw [any_drop_step _ _ _ hql] at heq
      step*
    · rename_i hge
      have : rule.closure_traits.val.drop q.val = [] := by simp; scalar_tac
      simp_all
  · exact ⟨hi, rfl⟩

@[step]
theorem is_closure_trait_spec (rule : Rule) (t : Trait) :
    replaced_drop.is_closure_trait rule t ⦃ r => r = closure rule t ⦄ := by
  have := is_closure_trait_loop_spec rule t 0#usize (by simp)
  simpa [closure] using this

theorem is_guard_kind_loop_spec (rule : Rule) (k : BindingKind) (i : Usize) (hi : i.val ≤ 3) :
    replaced_drop.is_guard_kind_loop rule k i
      ⦃ r => r = (rule.guard_kinds.val.drop i.val).any (sameKind · k) ⦄ := by
  unfold replaced_drop.is_guard_kind_loop
  apply loop.spec_decr_nat (fun (s : Usize) => 3 - s.val)
    (fun s => s.val ≤ 3 ∧ (rule.guard_kinds.val.drop s.val).any (sameKind · k) =
      (rule.guard_kinds.val.drop i.val).any (sameKind · k))
  · rintro q ⟨hq, heq⟩
    unfold replaced_drop.is_guard_kind_loop.body
    have hlen : rule.guard_kinds.val.length = 3 := by simp
    split
    · have hql : q.val < rule.guard_kinds.val.length := by scalar_tac
      rw [any_drop_step _ _ _ hql] at heq
      step*
    · have : rule.guard_kinds.val.drop q.val = [] := by simp; scalar_tac
      simp_all
  · exact ⟨hi, rfl⟩

@[step]
theorem is_guard_kind_spec (rule : Rule) (k : BindingKind) :
    replaced_drop.is_guard_kind rule k ⦃ r => r = guardKind rule k ⦄ := by
  have := is_guard_kind_loop_spec rule k 0#usize (by simp)
  simpa [guardKind] using this

theorem bounds_have_closure_loop_spec (rule : Rule) (bs : Slice Trait) (i : Usize)
    (hi : i.val ≤ bs.length) :
    replaced_drop.bounds_have_closure_loop rule bs i
      ⦃ r => r = (bs.val.drop i.val).any (closure rule) ⦄ := by
  unfold replaced_drop.bounds_have_closure_loop
  apply loop.spec_decr_nat (fun (s : Usize) => bs.length - s.val)
    (fun s => s.val ≤ bs.length ∧ (bs.val.drop s.val).any (closure rule) =
      (bs.val.drop i.val).any (closure rule))
  · rintro q ⟨hq, heq⟩
    unfold replaced_drop.bounds_have_closure_loop.body
    dsimp only
    split
    · have hql : q.val < bs.val.length := by scalar_tac
      rw [any_drop_step _ _ _ hql] at heq
      step*
    · have : bs.val.drop q.val = [] := by simp; scalar_tac
      simp_all
  · exact ⟨hi, rfl⟩

@[step]
theorem bounds_have_closure_spec (rule : Rule) (bs : Slice Trait) :
    replaced_drop.bounds_have_closure rule bs ⦃ r => r = boundsHaveClosure rule bs.val ⦄ := by
  have := bounds_have_closure_loop_spec rule bs 0#usize (by simp)
  simpa [boundsHaveClosure] using this

theorem generic_is_closure_loop_spec (rule : Rule) (gs : Slice Generic) (n : U32) (i : Usize)
    (hi : i.val ≤ gs.length) :
    replaced_drop.generic_is_closure_loop rule gs n i
      ⦃ r => r = (gs.val.drop i.val).any
        (fun g => decide (g.«name» = n) && boundsHaveClosure rule g.bounds.val) ⦄ := by
  unfold replaced_drop.generic_is_closure_loop
  apply loop.spec_decr_nat (fun (s : Usize) => gs.length - s.val)
    (fun s => s.val ≤ gs.length ∧
      (gs.val.drop s.val).any (fun g => decide (g.«name» = n) && boundsHaveClosure rule g.bounds.val) =
      (gs.val.drop i.val).any (fun g => decide (g.«name» = n) && boundsHaveClosure rule g.bounds.val))
  · rintro q ⟨hq, heq⟩
    unfold replaced_drop.generic_is_closure_loop.body
    dsimp only
    split
    · have hql : q.val < gs.val.length := by scalar_tac
      rw [any_drop_step _ _ _ hql] at heq
      step*
      all_goals simp_all [deref_val]
      omega
    · have : gs.val.drop q.val = [] := by simp; scalar_tac
      simp_all
  · exact ⟨hi, rfl⟩

@[step]
theorem generic_is_closure_spec (rule : Rule) (gs : Slice Generic) (n : U32) :
    replaced_drop.generic_is_closure rule gs n ⦃ r => r = genericIsClosure rule gs.val n ⦄ := by
  have := generic_is_closure_loop_spec rule gs n 0#usize (by simp)
  simpa [genericIsClosure] using this

@[step]
theorem node_is_foreign_spec (rule : Rule) (cx : Context) (node : TyNode) :
    replaced_drop.node_is_foreign rule cx node ⦃ r => r = nodeIsForeign rule cx node ⦄ := by
  unfold replaced_drop.node_is_foreign
  cases node <;> simp only [nodeIsForeign] <;> step*
  simp_all [deref_val]

theorem ty_holds_foreign_loop_spec (rule : Rule) (cx : Context) (ty : Slice TyNode) (i : Usize)
    (hi : i.val ≤ ty.length) :
    replaced_drop.ty_holds_foreign_loop rule cx ty i
      ⦃ r => r = (ty.val.drop i.val).any (nodeIsForeign rule cx) ⦄ := by
  unfold replaced_drop.ty_holds_foreign_loop
  apply loop.spec_decr_nat (fun (s : Usize) => ty.length - s.val)
    (fun s => s.val ≤ ty.length ∧ (ty.val.drop s.val).any (nodeIsForeign rule cx) =
      (ty.val.drop i.val).any (nodeIsForeign rule cx))
  · rintro q ⟨hq, heq⟩
    unfold replaced_drop.ty_holds_foreign_loop.body
    dsimp only
    split
    · have hql : q.val < ty.val.length := by scalar_tac
      rw [any_drop_step _ _ _ hql] at heq
      step*
    · have : ty.val.drop q.val = [] := by simp; scalar_tac
      simp_all
  · exact ⟨hi, rfl⟩

@[step]
theorem ty_holds_foreign_spec (rule : Rule) (cx : Context) (ty : Slice TyNode) :
    replaced_drop.ty_holds_foreign rule cx ty ⦃ r => r = tyHoldsForeign rule cx ty.val ⦄ := by
  have := ty_holds_foreign_loop_spec rule cx ty 0#usize (by simp)
  simpa [tyHoldsForeign] using this

theorem field_holds_foreign_loop_spec (rule : Rule) (cx : Context) (n : U32) (i : Usize)
    (hi : i.val ≤ cx.fields.length) :
    replaced_drop.field_holds_foreign_loop rule cx n i
      ⦃ r => r = (cx.fields.val.drop i.val).any
        (fun d => decide (d.«name» = n) && tyHoldsForeign rule cx d.ty.val) ⦄ := by
  unfold replaced_drop.field_holds_foreign_loop
  apply loop.spec_decr_nat (fun (s : Usize) => cx.fields.length - s.val)
    (fun s => s.val ≤ cx.fields.length ∧
      (cx.fields.val.drop s.val).any (fun d => decide (d.«name» = n) && tyHoldsForeign rule cx d.ty.val) =
      (cx.fields.val.drop i.val).any (fun d => decide (d.«name» = n) && tyHoldsForeign rule cx d.ty.val))
  · rintro q ⟨hq, heq⟩
    unfold replaced_drop.field_holds_foreign_loop.body
    dsimp only
    split
    · have hql : q.val < cx.fields.val.length := by scalar_tac
      rw [any_drop_step _ _ _ hql] at heq
      step*
      all_goals simp_all [deref_val]
      omega
    · have : cx.fields.val.drop q.val = [] := by simp; scalar_tac
      simp_all
  · exact ⟨hi, rfl⟩

@[step]
theorem field_holds_foreign_spec (rule : Rule) (cx : Context) (n : U32) :
    replaced_drop.field_holds_foreign rule cx n ⦃ r => r = fieldHoldsForeign rule cx n ⦄ := by
  have := field_holds_foreign_loop_spec rule cx n 0#usize (by simp)
  simpa [fieldHoldsForeign] using this

theorem find_drop_step {α} (xs : List α) (f : α → Bool) (i : Nat) (h : i < xs.length) :
    (xs.drop i).find? f = if f xs[i] then some xs[i] else (xs.drop (i + 1)).find? f := by
  rw [List.drop_eq_getElem_cons h, List.find?_cons]; split <;> simp_all

theorem findSome_drop_step {α β} (xs : List α) (f : α → Option β) (i : Nat) (h : i < xs.length) :
    (xs.drop i).findSome? f = match f xs[i] with
      | some b => some b
      | none => (xs.drop (i + 1)).findSome? f := by
  rw [List.drop_eq_getElem_cons h]; rfl

theorem all_drop_step {α} (xs : List α) (f : α → Bool) (i : Nat) (h : i < xs.length) :
    (xs.drop i).all f = (f xs[i] && (xs.drop (i + 1)).all f) := by
  rw [List.drop_eq_getElem_cons h, List.all_cons]

theorem first_foreign_loop_spec (rule : Rule) (cx : Context) (fs : Slice U32) (i : Usize)
    (hi : i.val ≤ fs.length) :
    replaced_drop.first_foreign_loop rule cx fs i
      ⦃ r => r = (fs.val.drop i.val).find? (fieldHoldsForeign rule cx) ⦄ := by
  unfold replaced_drop.first_foreign_loop
  apply loop.spec_decr_nat (fun (s : Usize) => fs.length - s.val)
    (fun s => s.val ≤ fs.length ∧ (fs.val.drop s.val).find? (fieldHoldsForeign rule cx) =
      (fs.val.drop i.val).find? (fieldHoldsForeign rule cx))
  · rintro q ⟨hq, heq⟩
    unfold replaced_drop.first_foreign_loop.body
    dsimp only
    split
    · have hql : q.val < fs.val.length := by scalar_tac
      rw [find_drop_step _ _ _ hql] at heq
      step*
      all_goals simp_all
      omega
    · have : fs.val.drop q.val = [] := by simp; scalar_tac
      simp_all
  · exact ⟨hi, rfl⟩

@[step]
theorem first_foreign_spec (rule : Rule) (cx : Context) (fs : Slice U32) :
    replaced_drop.first_foreign rule cx fs ⦃ r => r = firstForeign rule cx fs.val ⦄ := by
  have := first_foreign_loop_spec rule cx fs 0#usize (by simp)
  simpa [firstForeign] using this

theorem foreign_on_the_way_loop_spec (rule : Rule) (cx : Context) (p : Place) (i : Usize)
    (hi : i.val ≤ p.steps.length) :
    replaced_drop.foreign_on_the_way_loop rule cx p i
      ⦃ r => r = (p.steps.val.drop i.val).findSome? (foreignStep rule cx) ⦄ := by
  unfold replaced_drop.foreign_on_the_way_loop
  apply loop.spec_decr_nat (fun (s : Usize) => p.steps.length - s.val)
    (fun s => s.val ≤ p.steps.length ∧ (p.steps.val.drop s.val).findSome? (foreignStep rule cx) =
      (p.steps.val.drop i.val).findSome? (foreignStep rule cx))
  · rintro q ⟨hq, heq⟩
    unfold replaced_drop.foreign_on_the_way_loop.body
    dsimp only
    split
    · have hql : q.val < p.steps.val.length := by scalar_tac
      rw [findSome_drop_step _ _ _ hql] at heq
      generalize hs : p.steps.val[q.val] = st at heq
      step*
      all_goals (have hst := s_post.trans hs; subst hst)
      all_goals simp_all [foreignStep]
      all_goals omega
    · have : p.steps.val.drop q.val = [] := by simp; scalar_tac
      simp_all
  · exact ⟨hi, rfl⟩

theorem is_bare_path_loop_spec (p : Place) (i : Usize) (hi : i.val ≤ p.steps.length) :
    replaced_drop.is_bare_path_loop p i
      ⦃ r => r = ((p.steps.val.drop i.val).all parenOrGroup && rootNotOther p.root) ⦄ := by
  unfold replaced_drop.is_bare_path_loop
  apply loop.spec_decr_nat (fun (s : Usize) => p.steps.length - s.val)
    (fun s => s.val ≤ p.steps.length ∧
      ((p.steps.val.drop s.val).all parenOrGroup && rootNotOther p.root) =
      ((p.steps.val.drop i.val).all parenOrGroup && rootNotOther p.root))
  · rintro q ⟨hq, heq⟩
    unfold replaced_drop.is_bare_path_loop.body
    dsimp only
    split
    · have hql : q.val < p.steps.val.length := by scalar_tac
      rw [all_drop_step _ _ _ hql] at heq
      generalize hs : p.steps.val[q.val] = st at heq
      step*
      all_goals (have hst := s_post.trans hs; subst hst)
      all_goals simp_all [parenOrGroup]
      all_goals omega
    · have : p.steps.val.drop q.val = [] := by simp; scalar_tac
      rw [this] at heq
      cases hr : p.root <;> simp_all [rootNotOther]
  · exact ⟨hi, rfl⟩

@[step]
theorem is_bare_path_spec (p : Place) : replaced_drop.is_bare_path p ⦃ r => r = bare p ⦄ := by
  have := is_bare_path_loop_spec p 0#usize (by simp)
  simpa [bare] using this

theorem innermost_lt (bs : List Binding) (n : U32) :
    ∀ k j, innermost bs n k = some j → j < k := by
  intro k; induction k with
  | zero => simp [innermost]
  | succ k ih =>
    intro j h; simp only [innermost] at h; split at h
    · simp_all
    · have := ih j h; omega

theorem innermost_loop_spec (bs : alloc.vec.Vec Binding) (n : U32) (i : Usize)
    (hi : i.val ≤ bs.length) :
    replaced_drop.innermost_loop bs n i ⦃ r => r.map (·.val) = innermost bs.val n i.val ⦄ := by
  unfold replaced_drop.innermost_loop
  apply loop.spec_decr_nat (fun (s : Usize) => s.val)
    (fun s => s.val ≤ bs.length ∧ innermost bs.val n s.val = innermost bs.val n i.val)
  · rintro q ⟨hq, heq⟩
    unfold replaced_drop.innermost_loop.body
    split
    · rename_i hpos
      have hq0 : 0 < q.val := by scalar_tac
      obtain ⟨k, hk⟩ : ∃ k, q.val = k + 1 := ⟨q.val - 1, by omega⟩
      rw [hk, innermost] at heq
      have hkl : k < bs.val.length := by scalar_tac
      rw [getElem!_pos bs.val k hkl] at heq
      step*
      all_goals (have hi1 : i1.val = k := by omega)
      all_goals (simp only [hi1] at b_post; subst b_post)
      all_goals simp_all
      omega
    · have : q.val = 0 := by scalar_tac
      rw [this] at heq; simp_all [innermost]
  · exact ⟨hi, rfl⟩

@[step]
theorem innermost_spec (cx : Context) (n : U32) :
    replaced_drop.innermost cx n
      ⦃ r => r.map (·.val) = innermost cx.bindings.val n cx.bindings.length ⦄ := by
  unfold replaced_drop.innermost
  have := innermost_loop_spec cx.bindings n cx.bindings.len (by simp)
  simpa using this

theorem rootBinding_lt (rule : Rule) (cx : Context) (r : Root) (b : Nat)
    (h : rootBinding rule cx r = some b) : b < cx.bindings.length := by
  unfold rootBinding at h
  split at h
  · split at h
    · rename_i j hj; split at h
      · have := innermost_lt _ _ _ _ hj; simp_all
      · simp at h
    · simp at h
  · simp at h

theorem written_binding_loop_spec (rule : Rule) (cx : Context) (p : Place) (i : Usize)
    (hi : i.val ≤ p.steps.length) :
    replaced_drop.written_binding_loop rule cx p i
      ⦃ r => r.map (·.val) =
        if (p.steps.val.drop i.val).all placeStep then rootBinding rule cx p.root else none ⦄ := by
  unfold replaced_drop.written_binding_loop
  apply loop.spec_decr_nat (fun (s : Usize) => p.steps.length - s.val)
    (fun s => s.val ≤ p.steps.length ∧
      (if (p.steps.val.drop s.val).all placeStep then rootBinding rule cx p.root else none) =
      (if (p.steps.val.drop i.val).all placeStep then rootBinding rule cx p.root else none))
  · rintro q ⟨hq, heq⟩
    unfold replaced_drop.written_binding_loop.body
    dsimp only
    split
    · have hql : q.val < p.steps.val.length := by scalar_tac
      rw [all_drop_step _ _ _ hql] at heq
      generalize hs : p.steps.val[q.val] = st at heq
      step*
      all_goals (have hst := s_post.trans hs; subst hst)
      all_goals simp_all [placeStep]
      all_goals omega
    · have : p.steps.val.drop q.val = [] := by simp; scalar_tac
      rw [this] at heq
      simp only [List.all_nil, ite_true] at heq
      rw [← heq]
      cases hr : p.root with
      | Ident n =>
        simp only [rootBinding]
        step*
        all_goals subst_vars
        all_goals simp only [Option.map_some, Option.map_none] at *
        all_goals first
          | exact innermost_lt _ _ _ _ o_post.symm
          | (rw [← o_post]
             have hb : b.val < cx.bindings.val.length := by
               have := innermost_lt _ _ _ _ o_post.symm; simpa using this
             simp only [Option.map_some, getElem!_pos cx.bindings.val b.val hb]
             simp_all)
          | rw [← o_post]
      | Path => simp [rootBinding]
      | Other => simp [rootBinding]
  · exact ⟨hi, rfl⟩

theorem writtenBinding_lt (rule : Rule) (cx : Context) (p : Place) (b : Nat)
    (h : writtenBinding rule cx p = some b) : b < cx.bindings.length := by
  unfold writtenBinding at h
  split at h
  · simp at h
  · split at h
    · exact rootBinding_lt rule cx p.root b h
    · simp at h

@[step]
theorem written_binding_spec (rule : Rule) (cx : Context) (p : Place) :
    replaced_drop.written_binding rule cx p
      ⦃ r => r.map (·.val) = writtenBinding rule cx p ⦄ := by
  unfold replaced_drop.written_binding writtenBinding
  step*
  · simp_all
  · have := written_binding_loop_spec rule cx p 0#usize (by simp)
    simp_all

@[step]
theorem foreign_through_guard_spec (rule : Rule) (cx : Context) (p : Place) :
    replaced_drop.foreign_through_guard rule cx p ⦃ r => r = foreignThroughGuard rule cx p ⦄ := by
  unfold replaced_drop.foreign_through_guard foreignThroughGuard
  step*
  all_goals subst_vars
  all_goals simp only [Option.map_some, Option.map_none] at o_post
  · rw [← o_post]
  · exact writtenBinding_lt rule cx p _ o_post.symm
  · have hb : b.val < cx.bindings.val.length := by
      have := writtenBinding_lt rule cx p _ o_post.symm; simpa using this
    simp only [← o_post, getElem!_pos cx.bindings.val b.val hb, deref_val]

@[step]
theorem foreign_on_the_way_spec (rule : Rule) (cx : Context) (p : Place) :
    replaced_drop.foreign_on_the_way rule cx p ⦃ r => r = foreignOnTheWay rule cx p.steps.val ⦄ := by
  have := foreign_on_the_way_loop_spec rule cx p 0#usize (by simp)
  simpa [foreignOnTheWay] using this

/-- The engine computes `model.judge`, for every rule. -/
theorem judge_spec (rule : Rule) (cx : Context) (a : Assign) :
    replaced_drop.judge rule cx a ⦃ r => r = judge rule cx a ⦄ := by
  unfold replaced_drop.judge judge
  step*
