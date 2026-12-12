import HeavyQueueGuard

namespace ExtensionRegistration.Spec

inductive Caller (Context : Type) where
  | classic
  | knownWeak (context : Context)
  | anonymousWeak

/-- Translation of `extension_registry.qnt#reenters`, used by `mayWait` and `reenter`. -/
def Reenters {Context : Type} (caller owner : Caller Context) : Prop :=
  match caller with
  | .classic => owner = .classic
  | .knownWeak id => owner = .knownWeak id
  | .anonymousWeak => False

end ExtensionRegistration.Spec
