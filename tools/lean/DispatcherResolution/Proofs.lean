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
-/

namespace DispatcherResolution.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain DispatcherResolution.Spec

abbrev RustRef := dispatch.dispatcher_ref.DispatcherRef
abbrev RustSel := dispatch.dispatcher_selection.DispatcherSelection
abbrev RustVerdict := dispatch.dispatcher_lookup_verdict.DispatcherLookupVerdict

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

end DispatcherResolution.Proofs
