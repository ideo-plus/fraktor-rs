import HeavyQueueGuard
import RestartHistory.Funs
import DispatcherResolution.Spec

/-! Proofs about `DispatcherSelection::{resolve_for_actor, resolve_for_user_guardian}` and
`DispatcherLookupVerdict::{is_builtin, resolve_inherited_ref, verify}`
(`crates/fraktor-actor-kernel-domain/src/dispatch/`, Issue #1511), against the Spec
translated from `crates/fraktor-actor/specs/dispatcher_inheritance.qnt`:

| `dispatcher_inheritance.qnt`         | theorem                                        |
|--------------------------------------|------------------------------------------------|
| `resolveForActor`                    | `resolve_for_actor_refines`                    |
| `resolveForUserGuardian`             | `resolve_for_user_guardian_refines`            |
| `resolveInherited`                   | `resolve_inherited_ref_refines`                |
| `verifyDispatcher`                   | `verify_refines`                               |
| `builtinsAlwaysConfigured`           | `builtins_always_configured`                   |
| `blockingIoThroughputIsOne`          | `blocking_io_throughput_is_one`                |
| `unexpandedSameAsParentRejected`     | `unexpanded_same_as_parent_rejected`           |
| `inheritedNeverUnexpanded`           | `inherited_from_parent_never_same_as_parent`   |
| `userGuardianNeverSameAsParent`      | `user_guardian_never_same_as_parent`           |
| `default_pinned_dispatcher.qnt`      | `kind_after_registration_refines`              |
| `kindMatchesRegistration`            | `pinned_default_resolves_to_pinned`            |
| `kindMatchesRegistration`            | `reregister_shared_default_restores_default`   |
| `pinnedDefaultActorsHaveDedicated...`| `pinned_default_places_actors_dedicated`       |
| `bootstrapPresent` (pinned guard)    | `pinned_default_never_overridden_by_bootstrap` |
| `purePolicyConsistency` (Balancing)  | `balancing_preserved_on_shared_reregistration` |
| `purePolicyConsistency` (unreg)      | `unregistered_custom_resolves_to_none`         |
| `purePolicyConsistency` (coexist)    | `coexisting_shared_and_pinned_prefers_shared`  |
-/

namespace DispatcherResolution.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain DispatcherResolution.Spec

abbrev RustRef := dispatch.dispatcher_ref.DispatcherRef
abbrev RustSel := dispatch.dispatcher_selection.DispatcherSelection
abbrev RustVerdict := dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict
abbrev RustKindTag := dispatch.dispatcher_kind_tag.DispatcherKindTag
abbrev RustPlacement := dispatch.actor_executor_placement.ActorExecutorPlacement

/-- Abstraction from Rust `DispatcherRef` to `Spec.DRef`. -/
def absRef : RustRef → DRef
  | .NotGiven => .notGiven
  | .SameAsParent => .sameAsParent
  | .Default => .defaultDisp
  | .Internal => .internalDisp
  | .BlockingIo => .blockingIo
  | .Custom => .custom

/-- Abstraction from Rust `DispatcherSelection` to `Spec.Selection`. -/
def absSel : RustSel → Selection
  | .FromDeploy => .fromDeploy
  | .FromParent => .fromParent
  | .FromProps => .fromProps
  | .UseDefault => .useDefault

/-- Abstraction from Rust `DispatcherLookupVerdict` to `Spec.Verdict`. -/
def absVerdict : RustVerdict → Verdict
  | .Configured t => .configured t.val
  | .NotConfigured => .notConfigured

/- Informal: exhaustive case split on `hasDeploy`, `deploy`, and `props` shows that
`DispatcherSelection::resolve_for_actor` is total and matches `Spec.resolveForActor`. -/
theorem resolve_for_actor_refines (hasDeploy : Bool) (deploy props : RustRef) :
    ∃ sel,
      dispatch.dispatcher_selection.DispatcherSelection.resolve_for_actor hasDeploy deploy props = ok sel ∧
      absSel sel = resolveForActor hasDeploy (absRef deploy) (absRef props) := by
  cases hasDeploy <;> cases deploy <;> cases props <;>
    simp [dispatch.dispatcher_selection.DispatcherSelection.resolve_for_actor, absSel, absRef, resolveForActor]

/- Informal: case split on `props` shows that `DispatcherSelection::resolve_for_user_guardian`
is total and matches `Spec.resolveForUserGuardian`. -/
theorem resolve_for_user_guardian_refines (props : RustRef) :
    ∃ sel,
      dispatch.dispatcher_selection.DispatcherSelection.resolve_for_user_guardian props = ok sel ∧
      absSel sel = resolveForUserGuardian (absRef props) := by
  cases props <;>
    simp [dispatch.dispatcher_selection.DispatcherSelection.resolve_for_user_guardian, absSel, absRef,
      resolveForUserGuardian]

/- Informal: exhaustive case split on `sel`, `deploy`, `props`, and `parent` shows that
`DispatcherLookupVerdict::resolve_inherited_ref` matches `Spec.resolveInherited`. -/
theorem resolve_inherited_ref_refines (sel : RustSel) (deploy props parent : RustRef) :
    ∃ out,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.resolve_inherited_ref sel deploy props parent = ok out ∧
      absRef out = resolveInherited (absSel sel) (absRef deploy) (absRef props) (absRef parent) := by
  cases sel <;> cases deploy <;> cases props <;> cases parent <;> exact ⟨_, rfl, rfl⟩

/- Informal: exhaustive case split on `d` and `isRegistered` shows that
`DispatcherLookupVerdict::verify` matches `Spec.verify` (including exact throughputs 5 and 1). -/
theorem verify_refines (d : RustRef) (isRegistered : Bool) :
    ∃ v,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify d isRegistered = ok v ∧
      absVerdict v = verify (absRef d) isRegistered := by
  cases d <;> cases isRegistered <;>
    exact ⟨_, rfl, by
      simp [absVerdict, absRef, verify,
        dispatch.dispatcher_lookup_verdict.DEFAULT_AND_INTERNAL_THROUGHPUT,
        dispatch.dispatcher_lookup_verdict.BLOCKING_IO_THROUGHPUT]⟩

/- Informal: built-in dispatchers (`Default`, `Internal`, `BlockingIo`, `NotGiven`) are
always configured even when `isRegistered = false`. -/
theorem builtins_always_configured (d : RustRef) (isRegistered : Bool)
    (h : dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.is_builtin d = ok true) :
    ∃ t, dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify d isRegistered = ok (.Configured t) := by
  cases d <;> cases isRegistered <;> simp_all [
    dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.is_builtin,
    dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify]

/- Informal: `default-blocking-io-dispatcher` always verifies as `Configured 1`. -/
theorem blocking_io_throughput_is_one (isRegistered : Bool) :
    ∃ v,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify .BlockingIo isRegistered = ok v ∧
      absVerdict v = .configured 1 := by
  cases isRegistered <;>
    exact ⟨_, rfl, by simp [absVerdict, dispatch.dispatcher_lookup_verdict.BLOCKING_IO_THROUGHPUT]⟩

/- Informal: `internal-dispatcher` and `default-dispatcher` always verify as `Configured 5`. -/
theorem internal_and_default_throughput_is_five (isRegistered : Bool) :
    (∃ v,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify .Internal isRegistered = ok v ∧
      absVerdict v = .configured 5) ∧
    (∃ v,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify .Default isRegistered = ok v ∧
      absVerdict v = .configured 5) := by
  cases isRegistered <;>
    exact ⟨⟨_, rfl, by simp [absVerdict, dispatch.dispatcher_lookup_verdict.DEFAULT_AND_INTERNAL_THROUGHPUT]⟩,
      ⟨_, rfl, by simp [absVerdict, dispatch.dispatcher_lookup_verdict.DEFAULT_AND_INTERNAL_THROUGHPUT]⟩⟩

/- Informal: an unexpanded `..` (`SameAsParent`) is always rejected as `NotConfigured`,
even if `isRegistered = true`. -/
theorem unexpanded_same_as_parent_rejected (isRegistered : Bool) :
    dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.verify .SameAsParent isRegistered = ok .NotConfigured := by
  cases isRegistered <;> rfl

/- Informal: inheriting from any parent never produces `SameAsParent`. -/
theorem inherited_from_parent_never_same_as_parent (deploy props parent : RustRef) :
    ∃ out,
      dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict.resolve_inherited_ref .FromParent deploy props parent = ok out ∧
      out ≠ .SameAsParent := by
  cases parent <;> exact ⟨_, rfl, by simp⟩

/- Informal: a user-provided guardian with `..` resolves to `UseDefault` and never `SameAsParent`. -/
theorem user_guardian_never_same_as_parent :
    dispatch.dispatcher_selection.DispatcherSelection.resolve_for_user_guardian .SameAsParent = ok .UseDefault := by
  simp [dispatch.dispatcher_selection.DispatcherSelection.resolve_for_user_guardian]

/- Informal: negative-control witnesses refute all three broken mutants. -/
theorem refutes_mutant_missing_builtins :
    verify .internalDisp false ≠ mutantMissingBuiltins .internalDisp false ∧
    verify .blockingIo false ≠ mutantMissingBuiltins .blockingIo false := by
  decide

theorem refutes_mutant_wrong_blocking_throughput :
    verify .blockingIo false ≠ mutantWrongBlockingThroughput .blockingIo false := by
  decide

theorem refutes_mutant_ignores_parent_inheritance :
    resolveForActor false .notGiven .sameAsParent ≠ mutantIgnoresParentInheritance false .notGiven .sameAsParent ∧
    resolveForActor true .sameAsParent .custom ≠ mutantIgnoresParentInheritance true .sameAsParent .custom := by
  decide

/-- Abstraction from Rust `DispatcherKindTag` to `Spec.KindTag`. -/
def absKindTag : RustKindTag → KindTag
  | .Default => .defaultKind
  | .ForkJoin => .forkJoin
  | .Pinned => .pinned
  | .Balancing => .balancing
  | .Manual => .manual
  | .CallingThread => .callingThread

/-- Abstraction from Rust `ActorExecutorPlacement` to `Spec.Placement`. -/
def absPlacement : RustPlacement → Placement
  | .SharedPoolSlot => .sharedPoolSlot
  | .DedicatedPinnedExecutor => .dedicatedPinnedExecutor
  | .Manual => .manual

/- Informal: exhaustive case split shows `DefaultDispatcherPolicy::kind_after_registration`
matches `Spec.kindAfterRegistration`. -/
theorem kind_after_registration_refines (isDefault : Bool) (existing : Option RustKindTag) (pinned : Bool) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.kind_after_registration isDefault existing pinned = ok out ∧
      absKindTag out = kindAfterRegistration isDefault (existing.map absKindTag) pinned := by
  cases isDefault <;> cases pinned <;> cases existing with
  | none => exact ⟨_, rfl, rfl⟩
  | some k => cases k <;> exact ⟨_, rfl, rfl⟩

/- Informal: exhaustive case split shows `DefaultDispatcherPolicy::resolve_kind`
matches `Spec.resolveKind`. -/
theorem resolve_kind_refines (isDefault isBuiltinNonDefault : Bool) (configured : Option RustKindTag) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_kind isDefault isBuiltinNonDefault configured = ok out ∧
      out.map absKindTag = resolveKind isDefault isBuiltinNonDefault (configured.map absKindTag) := by
  cases isDefault <;> cases isBuiltinNonDefault <;> cases configured with
  | none => exact ⟨_, rfl, rfl⟩
  | some k => cases k <;> exact ⟨_, rfl, rfl⟩

/- Informal: exhaustive case split shows `DefaultDispatcherPolicy::allows_bootstrap_override`
matches `Spec.allowsBootstrapOverride`. -/
theorem allows_bootstrap_override_refines (isDefault hasShared hasPinned : Bool) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.allows_bootstrap_override isDefault hasShared hasPinned = ok out ∧
      out = allowsBootstrapOverride isDefault hasShared hasPinned := by
  cases isDefault <;> cases hasShared <;> cases hasPinned <;>
    simp [dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.allows_bootstrap_override, allowsBootstrapOverride]

/- Informal: exhaustive case split shows `DefaultDispatcherPolicy::actor_placement`
matches `Spec.actorPlacement`. -/
theorem actor_placement_refines (hasShared hasPinned : Bool) :
    ∃ out,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.actor_placement hasShared hasPinned = ok out ∧
      absPlacement out = actorPlacement hasShared hasPinned := by
  cases hasShared <;> cases hasPinned <;> exact ⟨_, rfl, rfl⟩

/- Informal: registering `default_id` as pinned and querying `resolve_kind` always returns `some .Pinned`. -/
theorem pinned_default_resolves_to_pinned (existing : Option RustKindTag) :
    ∃ k,
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.kind_after_registration true existing true = ok k ∧
      dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_kind true false (some k) = ok (some .Pinned) := by
  cases existing with
  | none => exact ⟨.Pinned, rfl, rfl⟩
  | some tag => cases tag <;> exact ⟨.Pinned, rfl, rfl⟩

/- Informal: re-registering a pinned `default_id` as shared restores `Default` (not `ForkJoin`). -/
theorem reregister_shared_default_restores_default :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.kind_after_registration true (some .Pinned) false =
      ok .Default := by
  rfl

/- Informal: a pinned default dispatcher is never overridden by `BootstrapSetup::default_execution_context`. -/
theorem pinned_default_never_overridden_by_bootstrap (isDefault hasShared : Bool) :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.allows_bootstrap_override isDefault hasShared true =
      ok false := by
  cases isDefault <;> cases hasShared <;> rfl

/- Informal: when default is pinned (not shared), actors and internal actors are placed on dedicated pinned executors. -/
theorem pinned_default_places_actors_dedicated :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.actor_placement false true =
      ok .DedicatedPinnedExecutor := by
  rfl

/- Informal: negative-control witnesses refute the pre-#1566 mutants. -/
theorem refutes_mutant_default_kind_always_default :
    resolveKind true false (some .pinned) ≠ mutantDefaultKindAlwaysDefault true false (some .pinned) := by
  decide

theorem refutes_mutant_default_place_shared_only :
    actorPlacement false true ≠ mutantDefaultPlaceSharedOnly false true := by
  decide

/- Informal: translated from `default_pinned_dispatcher.qnt::purePolicyConsistency` /
`reregisterBalancingShared`: re-registering an existing `Balancing` dispatcher as shared preserves `Balancing`. -/
theorem balancing_preserved_on_shared_reregistration :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.kind_after_registration false (some .Balancing) false =
      ok .Balancing := by
  rfl

/- Informal: translated from `default_pinned_dispatcher.qnt::purePolicyConsistency` /
`queryUnregisteredCustom`: an unregistered custom dispatcher ID resolves to `none`. -/
theorem unregistered_custom_resolves_to_none :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.resolve_kind false false none =
      ok none := by
  rfl

/- Informal: translated from `default_pinned_dispatcher.qnt::purePolicyConsistency` /
`evaluateCoexistingPlacement`: when shared and pinned coexist, placement selects `SharedPoolSlot`. -/
theorem coexisting_shared_and_pinned_prefers_shared :
    dispatch.default_dispatcher_policy.DefaultDispatcherPolicy.actor_placement true true =
      ok .SharedPoolSlot := by
  rfl

/- Informal: negative-control witness refutes `bugBalancingOverwrittenToForkJoin`. -/
theorem refutes_mutant_balancing_overwritten_to_fork_join :
    kindAfterRegistration false (some .balancing) false ≠
      mutantBalancingOverwrittenToForkJoin false (some .balancing) false := by
  decide

end DispatcherResolution.Proofs
