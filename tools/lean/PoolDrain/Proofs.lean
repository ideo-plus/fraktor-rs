import HeavyQueueGuard
/-
Proofs about `PoolDrainDecision::decide`
(`crates/fraktor-actor-kernel-domain/src/executor/pool_drain_decision.rs`, #2242),
against the Spec translated from `crates/fraktor-actor/specs/pool_drain_idle.qnt`:

| `pool_drain_idle.qnt` | theorem |
|---|---|
| `decidePoolDrain("fixed", ...)` | `decide_refines` |
| `callerReturned implies (queueLen == 0 and inFlight == 0 and deferred == 0)` | `idle_iff_drained` |
| in-flight worker prevents idle | `wait_when_in_flight` |
| deferred completion prevents idle | `wait_when_deferred` |
| worker completion since drive forces redrive | `redrive_when_stale` |
| non-empty queue drains queued | `drain_when_not_empty` |
| Rust-level safety corollary | `rust_never_idle_while_in_flight_or_stale` |
-/
import RestartHistory.Funs
import PoolDrain.Spec

namespace PoolDrain.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustDecision := executor.pool_drain_decision.PoolDrainDecision

/-- Abstraction map from Aeneas-extracted `PoolDrainDecision` to `Spec.Action`. -/
def absDecision : RustDecision → PoolDrain.Spec.Action
  | .DrainQueued => .drainQueued
  | .WaitForWorkers => .waitForWorkers
  | .Redrive => .redrive
  | .Idle => .idle

theorem decide_refines
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Std.Usize)
    (workerCompletedSinceDrive : Bool) :
    ∃ d,
      executor.pool_drain_decision.PoolDrainDecision.decide
        queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive = ok d ∧
      absDecision d =
        PoolDrain.Spec.decidePoolDrain
          queueEmpty inFlightWorkers.val deferredCompletions.val workerCompletedSinceDrive := by
  unfold executor.pool_drain_decision.PoolDrainDecision.decide
  unfold PoolDrain.Spec.decidePoolDrain
  cases queueEmpty
  · simp [absDecision]
  · by_cases hInFlight : inFlightWorkers > 0#usize
    · have hVal : inFlightWorkers.val > 0 := by scalar_tac
      simp [hInFlight, hVal, absDecision]
    · have hVal : ¬ (inFlightWorkers.val > 0) := by scalar_tac
      by_cases hDef : deferredCompletions > 0#usize
      · have hDefVal : deferredCompletions.val > 0 := by scalar_tac
        simp [hInFlight, hVal, hDef, hDefVal, absDecision]
      · have hDefVal : ¬ (deferredCompletions.val > 0) := by scalar_tac
        cases workerCompletedSinceDrive <;>
          simp [hInFlight, hVal, hDef, hDefVal, absDecision]

theorem idle_iff_drained
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Nat)
    (workerCompletedSinceDrive : Bool) :
    PoolDrain.Spec.IdleIffDrained
      queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive
      (PoolDrain.Spec.decidePoolDrain
        queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive) := by
  unfold PoolDrain.Spec.IdleIffDrained PoolDrain.Spec.decidePoolDrain
  cases queueEmpty
  · simp
  · by_cases hIn : inFlightWorkers > 0
    · simp [hIn]; omega
    · by_cases hDef : deferredCompletions > 0
      · simp [hIn, hDef]; omega
      · cases workerCompletedSinceDrive
        · simp [hIn, hDef]; omega
        · simp [hIn, hDef]

theorem wait_when_in_flight
    (inFlightWorkers deferredCompletions : Nat) (workerCompletedSinceDrive : Bool) :
    PoolDrain.Spec.WaitWhenInFlight inFlightWorkers
      (PoolDrain.Spec.decidePoolDrain
        true inFlightWorkers deferredCompletions workerCompletedSinceDrive) := by
  intro hPos
  unfold PoolDrain.Spec.decidePoolDrain
  simp [hPos]

theorem wait_when_deferred
    (inFlightWorkers deferredCompletions : Nat) (workerCompletedSinceDrive : Bool) :
    PoolDrain.Spec.WaitWhenDeferred deferredCompletions
      (PoolDrain.Spec.decidePoolDrain
        true inFlightWorkers deferredCompletions workerCompletedSinceDrive) := by
  intro hPos
  unfold PoolDrain.Spec.decidePoolDrain
  by_cases hIn : inFlightWorkers > 0 <;> simp [hIn, hPos]

theorem redrive_when_stale (workerCompletedSinceDrive : Bool) :
    PoolDrain.Spec.RedriveWhenStale workerCompletedSinceDrive
      (PoolDrain.Spec.decidePoolDrain true 0 0 workerCompletedSinceDrive) := by
  intro hStale
  subst hStale
  rfl

theorem drain_when_not_empty
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Nat)
    (workerCompletedSinceDrive : Bool) :
    PoolDrain.Spec.DrainWhenNotEmpty queueEmpty
      (PoolDrain.Spec.decidePoolDrain
        queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive) := by
  intro hFalse
  subst hFalse
  rfl

theorem rust_never_idle_while_in_flight_or_stale
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Std.Usize)
    (workerCompletedSinceDrive : Bool)
    (h : inFlightWorkers.val > 0 ∨ deferredCompletions.val > 0 ∨ workerCompletedSinceDrive = true) :
    executor.pool_drain_decision.PoolDrainDecision.decide
      queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive ≠ ok .Idle := by
  obtain ⟨d, hd, habs⟩ :=
    decide_refines queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive
  rw [hd]
  intro hEq
  have hIdle : d = .Idle := by simpa using hEq
  subst hIdle
  have hIff := (idle_iff_drained
    queueEmpty inFlightWorkers.val deferredCompletions.val workerCompletedSinceDrive).mp
  have hDrained := hIff habs.symm
  rcases h with hIn | hDef | hStale
  · omega
  · omega
  · simp [hStale] at hDrained

end PoolDrain.Proofs
