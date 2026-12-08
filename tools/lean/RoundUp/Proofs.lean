import HeavyQueueGuard
import RoundUp.Funs

namespace RoundUp.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel

def maxNanos : Nat := (2 ^ 64 - 1) * 1000000000 + 999999999

theorem toNanos_zero (d : core.time.Duration) : d.toNanos = 0 ↔ d.secs.val = 0 ∧ d.nanos.val = 0 := by
  unfold core.time.Duration.toNanos; scalar_tac

theorem ceil_bounds (D T : Nat) (hT : 0 < T) :
    T ∣ D ⌈/⌉ T * T ∧ D ≤ D ⌈/⌉ T * T ∧ D ⌈/⌉ T * T < D + T := by
  rw [Nat.ceilDiv_eq_add_pred_div]
  have h1 := Nat.div_add_mod (D + T - 1) T
  have h2 := Nat.mod_lt (D + T - 1) hT
  rw [Nat.mul_comm] at h1
  refine ⟨Dvd.intro_left _ rfl, ?_⟩
  generalize (D + T - 1) / T * T = m at h1 ⊢
  scalar_tac

theorem round_up_spec (d t : core.time.Duration) :
    kernel.actor.scheduler.round_up.round_up d t ⦃ r =>
      ((d.toNanos = 0 ∨ t.toNanos = 0) → r = d) ∧
      (d.toNanos ≠ 0 → t.toNanos ≠ 0 →
        (d.toNanos ⌈/⌉ t.toNanos * t.toNanos ≤ maxNanos →
          r.toNanos = d.toNanos ⌈/⌉ t.toNanos * t.toNanos ∧ t.toNanos ∣ r.toNanos ∧
          d.toNanos ≤ r.toNanos ∧ r.toNanos < d.toNanos + t.toNanos) ∧
        (maxNanos < d.toNanos ⌈/⌉ t.toNanos * t.toNanos → r.toNanos = maxNanos)) ⦄ := by
  unfold kernel.actor.scheduler.round_up.round_up
  simp only [core.time.Duration.is_zero, core.time.Duration.as_nanos]
  by_cases hd : d.toNanos = 0
  · have := (toNanos_zero d).1 hd
    simp [this, hd]
  by_cases ht : t.toNanos = 0
  · have := (toNanos_zero t).1 ht
    have hd' : ¬ (d.secs.val = 0 ∧ d.nanos.val = 0) := fun h => hd ((toNanos_zero d).2 h)
    simp [this, ht, hd']
  have hd' : ¬ (d.secs.val = 0 ∧ d.nanos.val = 0) := fun h => hd ((toNanos_zero d).2 h)
  have ht' : ¬ (t.secs.val = 0 ∧ t.nanos.val = 0) := fun h => ht ((toNanos_zero t).2 h)
  simp only [hd', ht', decide_false]
  simp only [core.num.U128.div_ceil, UScalar.div_ceil, core.num.U128.saturating_mul,
    U64.Insts.CoreConvertTryFromU128TryFromIntError.try_from, core.num.tryFromUScalar,
    kernel.actor.scheduler.round_up.NANOS_PER_SEC]
  simp only [bind_ok, Bool.false_eq_true, ↓reduceIte, UScalar.ofNatCore_val_eq, ht,
    ↓reduceDIte]
  step*
  have hb := ceil_bounds d.toNanos t.toNanos (by scalar_tac)
  generalize hq : d.toNanos ⌈/⌉ t.toNanos * t.toNanos = q at secs_post i1_post hb ⊢
  have hmax : UScalar.max UScalarTy.U128 = 2 ^ 128 - 1 := by simp [U128.max_eq]
  rw [hmax] at secs_post i1_post
  have hsub : subsec_nanos.val = i1.val := by
    rw [subsec_nanos_post, UScalar.cast_val_eq]; simp only [UScalarTy.numBits]; scalar_tac
  have hsublt : subsec_nanos.val < 1000000000 := by scalar_tac
  have hu64 : UScalar.max UScalarTy.U64 = 2 ^ 64 - 1 := by simp [U64.max_eq]
  split
  · rename_i hs
    rw [hu64] at hs
    simp only [bind_ok, core.time.Duration.new, hsublt, ↓reduceDIte, WP.spec_ok]
    have hc : (UScalar.cast UScalarTy.U64 secs).val = secs.val := by
      rw [UScalar.cast_val_eq]; simp only [UScalarTy.numBits]; scalar_tac
    simp only [core.time.Duration.toNanos, hc, hsub, maxNanos]
    refine ⟨by simp; intro h1 h2; exact absurd ⟨h1, h2⟩ hd', fun _ _ => ⟨fun h => ?_, fun _ => by scalar_tac⟩⟩
    have e : secs.val * 1000000000 + i1.val = q := by scalar_tac
    rw [e]
    exact ⟨rfl, hb⟩
  · rename_i hs
    rw [hu64] at hs
    simp only [bind_ok, core.time.Duration.MAX, WP.spec_ok, core.time.Duration.toNanos,
      UScalar.ofNatCore_val_eq, maxNanos]
    refine ⟨by simp; intro h1 h2; exact absurd ⟨h1, h2⟩ hd', fun _ _ => ⟨fun h => by have := hs; have := secs_post; scalar_tac, fun _ => trivial⟩⟩

end RoundUp.Proofs
