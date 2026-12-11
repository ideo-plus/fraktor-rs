import HeavyQueueGuard

namespace ExtensionRegistration.Spec

inductive Caller (Context : Type) where
  | classic
  | weak (context : Option Context)

/-- `queue` has a same-context caller only when the creator has a known ID.
    Classic access is exclusive, so a second classic access is recursive. -/
def Reenters {Context : Type} (caller owner : Caller Context) : Prop :=
  match caller, owner with
  | .classic, .classic => True
  | .weak (some caller), .weak (some owner) => caller = owner
  | _, _ => False

end ExtensionRegistration.Spec
