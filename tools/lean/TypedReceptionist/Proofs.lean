import HeavyQueueGuard
import TypedReceptionist.Generated
import TypedReceptionist.Spec

/-! From `crates/fraktor-actor-typed/specs/local_receptionist.qnt`, the
membership updates in `registerStep`, `deregisterStep`, `subscribeStep`,
and `deliverStep`. Project each update onto one key and actor. The watch
decisions use the roles held by that actor across all keys. -/

namespace TypedReceptionist.Proofs

open Aeneas Aeneas.Std Result
open fraktor_actor_typed_domain.receptionist

theorem register_updates_service_and_publishes (member : membership.Membership) :
    member.apply .Register = ok (Spec.register member.subscribed) := by
  cases member
  rfl

theorem deregister_preserves_subscription_and_requires_known_service
    (member : membership.Membership) (knownService : Bool) :
    member.apply (.Deregister knownService) =
      ok (Spec.deregister member.registered member.subscribed knownService) := by
  obtain ⟨registered, subscribed⟩ := member
  cases registered <;> cases knownService <;> rfl

theorem deregister_refines_registry {Key : Type} [DecidableEq Key]
    (entries : Key → membership.Membership) (key : Key) (knownService : Bool) :
    (fun lookup =>
      if lookup = key then (entries key).apply (.Deregister knownService)
      else ok ⟨entries lookup, false⟩) =
    (fun lookup =>
      ok (if lookup = key then
        Spec.deregister (entries key).registered (entries key).subscribed knownService
      else ⟨entries lookup, false⟩)) := by
  funext lookup
  by_cases selected : lookup = key
  · simpa only [if_pos selected] using
      deregister_preserves_subscription_and_requires_known_service (entries key) knownService
  · simp only [if_neg selected]

theorem subscribe_preserves_the_service_set (member : membership.Membership) :
    member.apply .Subscribe = ok (Spec.subscribe member.registered) := by
  cases member
  rfl

theorem service_termination_removes_the_service_and_publishes (member : membership.Membership) :
    member.apply .ServiceTerminated = ok (Spec.serviceTerminated member.registered member.subscribed) := by
  cases member
  rfl

theorem subscriber_termination_removes_the_subscription_silently (member : membership.Membership) :
    member.apply .SubscriberTerminated = ok (Spec.subscriberTerminated member.registered) := by
  cases member
  rfl

theorem either_role_keeps_the_entry (member : membership.Membership) :
    member.holds_a_role = ok (member.registered || member.subscribed) := by
  obtain ⟨registered, subscribed⟩ := member
  cases registered <;> cases subscribed <;> rfl

/-! The watch of each role is decided from the roles the actor holds under all
keys (`LocalReceptionist.scala:187-188,202-203,225-226`). `Registry` folds the
memberships of the keys with `merge`; the fold itself runs in Rust. -/

theorem merge_collects_roles (a b : membership.Membership) :
    a.merge b = ok (Spec.merge a b) := by
  obtain ⟨aRegistered, aSubscribed⟩ := a
  obtain ⟨bRegistered, bSubscribed⟩ := b
  cases aRegistered <;> cases aSubscribed <;> cases bRegistered <;> cases bSubscribed <;>
    simp [membership.Membership.merge, Spec.merge]

theorem fold_registered (acc : membership.Membership) (roles : List membership.Membership) :
    (roles.foldl Spec.merge acc).registered = (acc.registered || roles.any (·.registered)) := by
  induction roles generalizing acc with
  | nil => simp
  | cons head tail ih =>
    simp only [List.foldl, List.any_cons, ih, Spec.merge, Bool.or_assoc]

theorem fold_subscribed (acc : membership.Membership) (roles : List membership.Membership) :
    (roles.foldl Spec.merge acc).subscribed = (acc.subscribed || roles.any (·.subscribed)) := by
  induction roles generalizing acc with
  | nil => simp
  | cons head tail ih =>
    simp only [List.foldl, List.any_cons, ih, Spec.merge, Bool.or_assoc]

theorem roles_across_keys_hold_a_role_held_under_any_key (roles : List membership.Membership) :
    (Spec.rolesAcrossKeys roles).registered = roles.any (·.registered) ∧
      (Spec.rolesAcrossKeys roles).subscribed = roles.any (·.subscribed) := by
  constructor
  · simpa [Spec.rolesAcrossKeys] using fold_registered ⟨false, false⟩ roles
  · simpa [Spec.rolesAcrossKeys] using fold_subscribed ⟨false, false⟩ roles

theorem register_watches_an_actor_without_a_service (roles : membership.Membership) :
    roles.needs_watch .Register = ok (!roles.registered) := by
  obtain ⟨registered, subscribed⟩ := roles
  cases registered <;> rfl

theorem subscribe_watches_an_actor_without_a_subscription (roles : membership.Membership) :
    roles.needs_watch .Subscribe = ok (!roles.subscribed) := by
  obtain ⟨registered, subscribed⟩ := roles
  cases subscribed <;> rfl

theorem other_commands_add_no_watch (roles : membership.Membership) (knownService : Bool) :
    roles.needs_watch (.Deregister knownService) = ok false ∧
      roles.needs_watch .ServiceTerminated = ok false ∧
      roles.needs_watch .SubscriberTerminated = ok false := by
  exact ⟨rfl, rfl, rfl⟩

theorem the_last_service_ends_the_service_watch (roles : membership.Membership) :
    roles.ends_service_watch = ok (!roles.registered) := by
  obtain ⟨registered, subscribed⟩ := roles
  cases registered <;> rfl

end TypedReceptionist.Proofs
