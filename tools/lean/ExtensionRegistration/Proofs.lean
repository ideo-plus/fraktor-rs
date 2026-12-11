import HeavyQueueGuard
import ExtensionRegistration.Funs
import ExtensionRegistration.Spec

/- `crates/fraktor-actor/specs/extension_registry.qnt` models re-entry in
   `queue` and `mayWait`. The abstraction keeps the API and the context ID.
   Matching the two APIs and optional IDs reduces the claim to ID equality
   or one of the constant cases. -/
namespace ExtensionRegistration.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustCaller := extension.extension_caller.ExtensionCaller

def absCaller : RustCaller → Spec.Caller Usize
  | .Classic => .classic
  | .Weak context => .weak context

theorem reentry_refines (caller owner : RustCaller) :
    extension.extension_caller.ExtensionCaller.reenters caller owner = ok true ↔
      Spec.Reenters (absCaller caller) (absCaller owner) := by
  cases caller with
  | Classic =>
    cases owner <;> simp [extension.extension_caller.ExtensionCaller.reenters, absCaller, Spec.Reenters]
  | Weak callerContext =>
    cases owner with
    | Classic =>
      cases callerContext <;> simp [extension.extension_caller.ExtensionCaller.reenters, absCaller, Spec.Reenters]
    | Weak ownerContext =>
      cases callerContext <;> cases ownerContext <;>
        simp [extension.extension_caller.ExtensionCaller.reenters, absCaller, Spec.Reenters]

end ExtensionRegistration.Proofs
