import HeavyQueueGuard
import ExtensionRegistration.Funs
import ExtensionRegistration.Spec

/- crates/fraktor-actor/specs/extension_registry.qnt: `reenters`, used by `mayWait` and `reenter`. -/
namespace ExtensionRegistration.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustCaller := extension.extension_caller.ExtensionCaller

def absCaller : RustCaller → Spec.Caller Usize
  | .Classic => .classic
  | .Weak (some id) => .knownWeak id
  | .Weak none => .anonymousWeak

theorem reentry_refines (caller owner : RustCaller) :
    extension.extension_caller.ExtensionCaller.reenters caller owner = ok true ↔
      Spec.Reenters (absCaller caller) (absCaller owner) := by
  cases caller with
  | Classic =>
    cases owner with
    | Classic => simp [extension.extension_caller.ExtensionCaller.reenters, absCaller, Spec.Reenters]
    | Weak ownerContext =>
      cases ownerContext <;> simp [extension.extension_caller.ExtensionCaller.reenters, absCaller, Spec.Reenters]
  | Weak callerContext =>
    cases owner with
    | Classic =>
      cases callerContext <;> simp [extension.extension_caller.ExtensionCaller.reenters, absCaller, Spec.Reenters]
    | Weak ownerContext =>
      cases callerContext <;> cases ownerContext <;>
        simp [extension.extension_caller.ExtensionCaller.reenters, absCaller, Spec.Reenters, eq_comm]

end ExtensionRegistration.Proofs
