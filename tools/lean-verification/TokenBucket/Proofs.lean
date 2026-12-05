import TokenBucket.Funs

/-! Properties of `TokenBucket::offer` in
`crates/fraktor-actor-kernel/src/kernel/token_bucket/token_bucket_value.rs`, for the invariants
of `crates/fraktor-actor/specs/token_bucket.qnt` (#1148). -/

namespace TokenBucket.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel
open kernel.token_bucket.token_bucket_value

theorem sat_add_val (x y : I64) :
    (core.num.I64.saturating_add x y).val = max I64.min (min I64.max (x.val + y.val)) := by
  simp only [core.num.I64.saturating_add, IScalar.saturating_add, IScalar.val, BitVec.toInt_ofInt,
    IScalar.min_IScalarTy_I64_eq, IScalar.max_IScalarTy_I64_eq, I64.min_eq, I64.max_eq, IScalarTy.numBits]
  rw [Int.bmod_def]
  split <;> omega

theorem offer_negative {C : Type} (inst : fraktor_actor_port.time.Clock C) (s : TokenBucket C)
    (cost : I64) (h : cost.val < 0) :
    TokenBucket.offer inst s cost =
      ok (core.result.Result.Err (kernel.token_bucket.token_bucket_error.TokenBucketError.NegativeCost cost), s) := by
  unfold TokenBucket.offer
  simp [show cost < 0#i64 by scalar_tac]

/-- The post-condition of `offer` for a state `s`. -/
def Kept {C : Type} (s : TokenBucket C) (p : core.result.Result I64
    kernel.token_bucket.token_bucket_error.TokenBucketError × TokenBucket C) : Prop :=
  0 ≤ p.2.available_tokens.val ∧ p.2.available_tokens.val ≤ p.2.capacity.val ∧
  p.2.capacity = s.capacity ∧ p.2.nanos_between_tokens = s.nanos_between_tokens ∧
  ∃ k : Int, p.2.last_update.val = Int.bmod (s.last_update.val + k * s.nanos_between_tokens.val) (2 ^ 64)

/-- The part of `offer` after the arrived tokens are counted, with `x` the new last update and
`ta` the arrived tokens. -/
theorem bmod_small (v : Int) (h1 : -2 ^ 63 ≤ v) (h2 : v < 2 ^ 63) : v.bmod (2 ^ 64) = v := by
  rw [Int.bmod_def]
  split <;> omega

theorem tail {C : Type} (s : TokenBucket C) (cost now x ta : I64)
    (ha0 : 0 ≤ s.available_tokens.val) (hac : s.available_tokens.val ≤ s.capacity.val)
    (hcost : 0 ≤ cost.val) (hta : 0 ≤ ta.val)
    (hx : ∃ k : Int, x.val = Int.bmod (s.last_update.val + k * s.nanos_between_tokens.val) (2 ^ 64)) :
    (do
      let i1 ← lift (core.num.I64.saturating_add s.available_tokens ta)
      let i2 ← lift (core.cmp.impls.OrdI64.min i1 s.capacity)
      if cost ≤ i2 then do
          let i3 ← i2 - cost
          ok (core.result.Result.Ok 0#i64, { s with available_tokens := i3, last_update := x })
        else do
          let remaining_cost ← cost - i2
          let time_since_token_arrival ← lift (core.num.I64.wrapping_sub now x)
          let i3 ← lift (core.num.I64.wrapping_mul remaining_cost s.nanos_between_tokens)
          let delay ← lift (core.num.I64.wrapping_sub i3 time_since_token_arrival)
          let i4 ← lift (core.num.I64.wrapping_add now delay)
          ok (core.result.Result.Ok delay, { s with available_tokens := 0#i64, last_update := i4 }))
      ⦃ p => Kept s p ⦄ := by
  have hsat := sat_add_val s.available_tokens ta
  have hmin := core.cmp.impls.OrdI64.min_val (core.num.I64.saturating_add s.available_tokens ta) s.capacity
  simp only [lift, bind_ok]
  generalize core.cmp.impls.OrdI64.min (core.num.I64.saturating_add s.available_tokens ta) s.capacity = i2 at hmin ⊢
  rw [hsat] at hmin
  simp only [I64.min_eq, I64.max_eq] at hmin
  have h2lo : 0 ≤ i2.val := by omega
  have h2hi : i2.val ≤ s.capacity.val := by omega
  split
  · rename_i hle
    have hle' : cost.val ≤ i2.val := hle
    step*
    exact ⟨by simp only; omega, by simp only; omega, rfl, rfl, hx⟩
  · step*
    obtain ⟨k, hk⟩ := hx
    refine ⟨by simp, by simp only; simp; omega, rfl, rfl, k + remaining_cost.val, ?_⟩
    simp only [core.num.I64.wrapping_add_val_eq, core.num.I64.wrapping_sub_val_eq,
      core.num.I64.wrapping_mul_val_eq, hk, Int.add_bmod_bmod, Int.sub_bmod_bmod,
      Int.bmod_sub_bmod]
    congr 1
    ring

/-- The delay of the part of `offer` after the arrived tokens are counted, when the time since
the last arrival `now - x` lies in `[0, period)` without wrapping and `cost * period` fits in an
`i64`: zero when the tokens cover the cost, otherwise more than `remaining - 1` periods and at
most `remaining` periods (`delayNonNegative`, `delayIsEarliest`). -/
theorem tail_delay {C : Type} (s : TokenBucket C) (cost now x ta : I64)
    (ha0 : 0 ≤ s.available_tokens.val) (hac : s.available_tokens.val ≤ s.capacity.val)
    (hcost : 0 ≤ cost.val) (hta : 0 ≤ ta.val)
    (hnx0 : x.val ≤ now.val) (hnx1 : now.val - x.val < s.nanos_between_tokens.val)
    (hfit : cost.val * s.nanos_between_tokens.val ≤ I64.max) :
    (do
      let i1 ← lift (core.num.I64.saturating_add s.available_tokens ta)
      let i2 ← lift (core.cmp.impls.OrdI64.min i1 s.capacity)
      if cost ≤ i2 then do
          let i3 ← i2 - cost
          ok (core.result.Result.Ok 0#i64, { s with available_tokens := i3, last_update := x })
        else do
          let remaining_cost ← cost - i2
          let time_since_token_arrival ← lift (core.num.I64.wrapping_sub now x)
          let i3 ← lift (core.num.I64.wrapping_mul remaining_cost s.nanos_between_tokens)
          let delay ← lift (core.num.I64.wrapping_sub i3 time_since_token_arrival)
          let i4 ← lift (core.num.I64.wrapping_add now delay)
          ok (core.result.Result.Ok delay, { s with available_tokens := 0#i64, last_update := i4 }))
      ⦃ (p : core.result.Result I64 kernel.token_bucket.token_bucket_error.TokenBucketError ×
          TokenBucket C) => ∃ delay : I64, p.1 = core.result.Result.Ok delay ∧ 0 ≤ delay.val ∧
        (delay.val = 0 ∨ ∃ r : Int, 1 ≤ r ∧ r ≤ cost.val ∧
          (r - 1) * s.nanos_between_tokens.val < delay.val ∧
          delay.val ≤ r * s.nanos_between_tokens.val) ⦄ := by
  have hsat := sat_add_val s.available_tokens ta
  have hmin := core.cmp.impls.OrdI64.min_val (core.num.I64.saturating_add s.available_tokens ta) s.capacity
  simp only [lift, bind_ok]
  generalize core.cmp.impls.OrdI64.min (core.num.I64.saturating_add s.available_tokens ta) s.capacity = i2 at hmin ⊢
  rw [hsat] at hmin
  simp only [I64.min_eq, I64.max_eq] at hmin
  have h2lo : 0 ≤ i2.val := by omega
  split
  · step*
  · rename_i hgt
    have hgt' : i2.val < cost.val := by have : ¬ cost.val ≤ i2.val := hgt; omega
    step*
    refine ⟨_, rfl, ?_⟩
    have hr1 : 1 ≤ remaining_cost.val := by omega
    have hrc : remaining_cost.val ≤ cost.val := by omega
    have hn : 0 < s.nanos_between_tokens.val := by omega
    have hmul : remaining_cost.val * s.nanos_between_tokens.val ≤ cost.val * s.nanos_between_tokens.val :=
      Int.mul_le_mul_of_nonneg_right hrc (by omega)
    have hpos : s.nanos_between_tokens.val ≤ remaining_cost.val * s.nanos_between_tokens.val := by
      have := Int.mul_le_mul_of_nonneg_right hr1 (show 0 ≤ s.nanos_between_tokens.val by omega)
      simpa using this
    have hmax := I64.max_eq
    have hsub : (remaining_cost.val - 1) * s.nanos_between_tokens.val =
        remaining_cost.val * s.nanos_between_tokens.val - s.nanos_between_tokens.val := by ring
    simp only [core.num.I64.wrapping_sub_val_eq, core.num.I64.wrapping_mul_val_eq]
    rw [bmod_small (remaining_cost.val * s.nanos_between_tokens.val) (by omega) (by omega), bmod_small (now.val - x.val) (by omega) (by omega),
      bmod_small (remaining_cost.val * s.nanos_between_tokens.val - (now.val - x.val)) (by omega) (by omega)]
    have e1 := hnx0
    have e2 := hnx1
    have e3 := hpos
    have e4 := hsub
    have e5 := hn
    exact ⟨by omega, Or.inr ⟨remaining_cost.val, hr1, hrc, by omega, by omega⟩⟩

/-- `0 ≤ available ≤ capacity` (`availableWithinCapacity`) holds after every offer, and the last
update moves by a whole number of periods, modulo `2^64` (`lastUpdateOnGrid`). This holds for
every clock reading, including readings that make the time differences wrap. -/
theorem offer_keeps_state {C : Type} (inst : fraktor_actor_port.time.Clock C) (s : TokenBucket C)
    (cost : I64) (d : core.time.Duration) (hclk : inst.monotonic s.clock = ok d)
    (hn : 0 < s.nanos_between_tokens.val) (ha0 : 0 ≤ s.available_tokens.val)
    (hac : s.available_tokens.val ≤ s.capacity.val) (hcost : 0 ≤ cost.val) :
    TokenBucket.offer inst s cost ⦃ p =>
      0 ≤ p.2.available_tokens.val ∧ p.2.available_tokens.val ≤ p.2.capacity.val ∧
      p.2.capacity = s.capacity ∧ p.2.nanos_between_tokens = s.nanos_between_tokens ∧
      (∃ k : Int, p.2.last_update.val =
        Int.bmod (s.last_update.val + k * s.nanos_between_tokens.val) (2 ^ 64)) ⦄ := by
  unfold TokenBucket.offer TokenBucket.current_time
  simp only [show ¬ cost < 0#i64 by scalar_tac, ite_false, hclk, core.time.Duration.as_nanos]
  step*
  split
  · rename_i hge
    have hge' : s.nanos_between_tokens.val ≤ time_elapsed.val := hge
    step*
    split
    · step*
      refine tail s cost _ _ 1#i64 ha0 hac hcost (by simp) ⟨1, ?_⟩
      simp [x_post, core.num.I64.wrapping_add_val_eq]
    · step as ⟨ta, hta⟩
      step as ⟨m, hm⟩
      step as ⟨x, hx⟩
      have hta0 : 0 ≤ ta.val := by rw [hta]; exact Int.tdiv_nonneg (by omega) (by omega)
      refine tail s cost _ _ ta ha0 hac hcost hta0 ⟨ta.val, ?_⟩
      simp [hx, hm, core.num.I64.wrapping_add_val_eq, core.num.I64.wrapping_mul_val_eq]
  · step*
    exact tail s cost _ _ 0#i64 ha0 hac hcost (by simp) ⟨0, by simp⟩

/-- Without wrap-around (the caller does not offer before `last_update`, the elapsed time and
`2 * period` fit in an `i64`, and `cost * period` fits in an `i64`), the returned delay is zero or
lies in `((remaining - 1) * period, remaining * period]` for some `1 ≤ remaining ≤ cost`
(`delayNonNegative`, `delayIsEarliest` of `token_bucket.qnt`). -/
theorem offer_delay {C : Type} (inst : fraktor_actor_port.time.Clock C) (s : TokenBucket C)
    (cost now : I64) (hcur : TokenBucket.current_time inst s = ok now)
    (hn : 0 < s.nanos_between_tokens.val) (ha0 : 0 ≤ s.available_tokens.val)
    (hac : s.available_tokens.val ≤ s.capacity.val) (hcost : 0 ≤ cost.val)
    (hE0 : s.last_update.val ≤ now.val) (hE1 : now.val - s.last_update.val ≤ I64.max)
    (h2n : 2 * s.nanos_between_tokens.val ≤ I64.max)
    (hfit : cost.val * s.nanos_between_tokens.val ≤ I64.max) :
    TokenBucket.offer inst s cost ⦃ p => ∃ delay : I64, p.1 = core.result.Result.Ok delay ∧
      0 ≤ delay.val ∧
      (delay.val = 0 ∨ ∃ r : Int, 1 ≤ r ∧ r ≤ cost.val ∧
        (r - 1) * s.nanos_between_tokens.val < delay.val ∧
        delay.val ≤ r * s.nanos_between_tokens.val) ⦄ := by
  have hmax := I64.max_eq
  have hlo := s.last_update.hmin
  have hhi := now.hmax
  simp only [IScalarTy.numBits] at hlo hhi
  unfold TokenBucket.offer
  simp only [show ¬ cost < 0#i64 by scalar_tac, ite_false, hcur, bind_ok]
  step as ⟨E, hE⟩
  have hEv : E.val = now.val - s.last_update.val := by
    rw [hE, core.num.I64.wrapping_sub_val_eq]; exact bmod_small _ (by omega) (by omega)
  split
  · rename_i hge
    have hge' : s.nanos_between_tokens.val ≤ E.val := hge
    step as ⟨t2, ht2⟩
    have ht2v : t2.val = 2 * s.nanos_between_tokens.val := by
      rw [ht2, core.num.I64.wrapping_mul_val_eq]
      have h2 : (2#i64 : I64).val = 2 := by decide
      rw [h2, Int.mul_comm]; exact bmod_small _ (by omega) (by omega)
    split
    · rename_i hlt
      have hlt' : E.val < t2.val := hlt
      step as ⟨x, hx⟩
      have hxv : x.val = s.last_update.val + s.nanos_between_tokens.val := by
        rw [hx, core.num.I64.wrapping_add_val_eq]; exact bmod_small _ (by omega) (by omega)
      exact tail_delay s cost now x 1#i64 ha0 hac hcost (by simp) (by omega) (by omega) hfit
    · rename_i hlt
      have hlt' : ¬ E.val < t2.val := hlt
      step as ⟨ta, hta⟩
      step as ⟨m, hm⟩
      step as ⟨x, hx⟩
      have htav : ta.val = E.val / s.nanos_between_tokens.val := by
        rw [hta, Int.tdiv_eq_ediv_of_nonneg (by omega)]
      have hq := Int.ediv_mul_add_emod E.val s.nanos_between_tokens.val
      have hr0 := Int.emod_nonneg E.val (show s.nanos_between_tokens.val ≠ 0 by omega)
      have hr1 := Int.emod_lt_of_pos E.val hn
      rw [← htav] at hq
      have hmv : m.val = ta.val * s.nanos_between_tokens.val := by
        rw [hm, core.num.I64.wrapping_mul_val_eq]; exact bmod_small _ (by omega) (by omega)
      have hxv : x.val = s.last_update.val + ta.val * s.nanos_between_tokens.val := by
        rw [hx, core.num.I64.wrapping_add_val_eq, hmv]; exact bmod_small _ (by omega) (by omega)
      have hta0 : 0 ≤ ta.val := by rw [htav]; exact Int.ediv_nonneg (by omega) (by omega)
      exact tail_delay s cost now x ta ha0 hac hcost hta0 (by omega) (by omega) hfit
  · rename_i hlt
    have hlt' : ¬ s.nanos_between_tokens.val ≤ E.val := hlt
    step*
    exact tail_delay s cost now s.last_update 0#i64 ha0 hac hcost (by simp) (by omega) (by omega) hfit

end TokenBucket.Proofs
