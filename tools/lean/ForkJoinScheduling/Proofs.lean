import HeavyQueueGuard
import ForkJoinScheduling.Generated
import ForkJoinScheduling.Spec

/-! #2548, tracked in #1707. The source is
`crates/fraktor-actor-adaptor-std/specs/std_fork_join_executor.qnt`.

* `shouldWake` and `notify` determine the notification from one snapshot.
* `afterScan` requires a fresh work observation when the last searcher leaves.
* `pollSharedFirst` and `source` put the shared FIFO first at the limit.
* `sharedHeadDoesNotStarve` counts the local choices while its head remains eligible.
-/

namespace ForkJoinScheduling.Proofs

open Aeneas Aeneas.Std Result
open fraktor_actor_adaptor_std.fork_join_executor.scheduling_policy

private theorem usize_eq_zero_iff (count : Usize) :
    count = 0#usize ↔ count.val = 0 := by
  constructor
  · intro eqZero
    subst count
    simp
  · intro eqZero
    exact UScalar.eq_of_val_eq (by simpa using eqZero)

/- The extraction tests machine integers. Their natural values are exactly
the counts that the Quint notification decision reads. -/
theorem shouldWake_refines (visible : Bool) (parked searching : Usize) :
    should_wake visible parked searching = ok (Spec.shouldWake visible parked.val searching.val) := by
  cases visible
  · simp [should_wake, Spec.shouldWake]
  · by_cases parkedZero : parked = 0#usize
    · simp [should_wake, Spec.shouldWake, parkedZero]
    · have parkedVal : 0 < parked.val :=
        Nat.pos_of_ne_zero (fun noWorkers => parkedZero ((usize_eq_zero_iff parked).mpr noWorkers))
      by_cases searchingZero : searching = 0#usize
      · simp [should_wake, Spec.shouldWake, parkedZero, parkedVal, searchingZero]
      · have searchingVal : searching.val ≠ 0 :=
          fun noSearchers => searchingZero ((usize_eq_zero_iff searching).mpr noSearchers)
        simp [should_wake, Spec.shouldWake, parkedZero, parkedVal, searchingZero, searchingVal]

theorem shouldWake_iff (visible : Bool) (parked searching : Usize) :
    should_wake visible parked searching = ok true ↔
      visible = true ∧ 0 < parked.val ∧ searching.val = 0 := by
  rw [shouldWake_refines]
  simp [Spec.shouldWake]

theorem reservation_suppresses_wake (visible : Bool) (parked : Usize) :
    should_wake visible parked 1#usize = ok false := by
  rw [shouldWake_refines]
  simp [Spec.shouldWake]

theorem lastSearcherRecheck_wakes (parked : Usize) (waiting : 0 < parked.val) :
    should_wake true parked 0#usize = ok true :=
  (shouldWake_iff true parked 0#usize).mpr ⟨rfl, waiting, by simp⟩

theorem pollSharedFirst_refines (streak budget : U8) :
    poll_shared_first streak budget = ok (Spec.pollSharedFirst streak.val budget.val) := by
  by_cases due : budget ≤ streak
  · have dueVal : budget.val ≤ streak.val := by scalar_tac
    simp [poll_shared_first, Spec.pollSharedFirst, due, dueVal]
  · have dueVal : ¬ budget.val ≤ streak.val := by scalar_tac
    simp [poll_shared_first, Spec.pollSharedFirst, due, dueVal]

theorem sharedSelectedAtLimit (streak budget : U8) (due : budget.val ≤ streak.val) :
    poll_shared_first streak budget = ok true := by
  rw [pollSharedFirst_refines]
  simp [Spec.pollSharedFirst, due]

/- While that head stays eligible, each local choice uses one place in
the current budget. Choosing the shared head starts a different interval. -/
private theorem localChoices_fit {budget streak count : Nat}
    (choices : Spec.LocalChoices budget streak count) (initial : streak ≤ budget) :
    streak + count ≤ budget := by
  induction choices with
  | none _ => simpa using initial
  | choose available _ ih =>
    have remaining := ih (Nat.succ_le_of_lt available)
    simpa [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using remaining

theorem sharedHeadBypassesBounded {budget streak count : Nat}
    (choices : Spec.LocalChoices budget streak count) (initial : streak ≤ budget) :
    count ≤ budget - streak := by
  apply Nat.le_sub_of_add_le
  simpa [Nat.add_comm] using localChoices_fit choices initial

end ForkJoinScheduling.Proofs
