import HeavyQueueGuard
import TypedReceptionist.Generated

/-! Project the set updates of `local_receptionist.qnt` onto one (key, actor)
pair. At this granularity union inserts a member, exclusion removes it,
and a listing includes the actor exactly when the service set contains it. -/

namespace TypedReceptionist.Spec

open fraktor_actor_typed_domain
open receptionist.membership receptionist.receptionist_action receptionist.receptionist_transition

def register (wasSubscribed : Bool) : ReceptionistTransition :=
  ⟨⟨true, wasSubscribed⟩, true⟩

def deregister (wasRegistered wasSubscribed registeredUnderAnyKey : Bool) : ReceptionistTransition :=
  ⟨⟨wasRegistered && !registeredUnderAnyKey, wasSubscribed⟩, registeredUnderAnyKey⟩

def subscribe (wasRegistered : Bool) : ReceptionistTransition :=
  ⟨⟨wasRegistered, true⟩, false⟩

def serviceTerminated (wasRegistered wasSubscribed : Bool) : ReceptionistTransition :=
  ⟨⟨false, wasSubscribed⟩, wasRegistered⟩

def subscriberTerminated (wasRegistered : Bool) : ReceptionistTransition :=
  ⟨⟨wasRegistered, false⟩, false⟩

/-- The roles of one actor under two keys, combined. -/
def merge (a b : Membership) : Membership :=
  ⟨a.registered || b.registered, a.subscribed || b.subscribed⟩

/-- The roles an actor holds under all keys, folded from its memberships as
`Registry::roles_across_keys` folds them. -/
def rolesAcrossKeys (roles : List Membership) : Membership :=
  roles.foldl merge ⟨false, false⟩

end TypedReceptionist.Spec
