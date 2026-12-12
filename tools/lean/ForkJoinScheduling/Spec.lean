import HeavyQueueGuard

/-! Translates the pure decisions in
    `crates/fraktor-actor-adaptor-std/specs/std_fork_join_executor.qnt`. -/

namespace ForkJoinScheduling.Spec

def shouldWake (workVisible : Bool) (parked searching : Nat) : Bool :=
  workVisible && decide (0 < parked) && decide (searching = 0)

def pollSharedFirst (streak budget : Nat) : Bool :=
  decide (budget ≤ streak)

/-- Choices of a local run by one worker while the same shared head
    remains eligible. Each local claim increases that worker's streak. -/
inductive LocalChoices (budget : Nat) : Nat → Nat → Prop where
  | none (streak : Nat) : LocalChoices budget streak 0
  | choose {streak count : Nat} (available : streak < budget)
      (rest : LocalChoices budget (streak + 1) count) :
      LocalChoices budget streak (count + 1)

end ForkJoinScheduling.Spec
