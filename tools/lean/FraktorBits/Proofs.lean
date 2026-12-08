import HeavyQueueGuard
import FraktorBits.Generated

/-! Properties of `Bits` in `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/bits.rs` (#1148). -/

namespace FraktorBits.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel

theorem lz_le (x : BitVec 32) : BitVec.leadingZeros x ≤ 32 := by
  unfold BitVec.leadingZeros; split <;> scalar_tac

theorem lz_val (x : I32) : (core.num.I32.leading_zeros x).val = BitVec.leadingZeros x.bv := by
  have := lz_le x.bv
  unfold core.num.I32.leading_zeros
  simp only [UScalar.val, BitVec.natCast_eq_ofNat, BitVec.toNat_ofNat, UScalarTy.numBits]
  scalar_tac

theorem exponent_spec (v : Std.I32) :
    kernel.collections.frequency_sketch.bits.Bits.power_of_two_exponent v ⦃ r =>
      r.val = 32 - (BitVec.leadingZeros (core.num.I32.wrapping_sub v 1#i32).bv : Int) ⦄ := by
  unfold kernel.collections.frequency_sketch.bits.Bits.power_of_two_exponent
  simp only [lift]
  have h := lz_le (core.num.I32.wrapping_sub v 1#i32).bv
  have hv := lz_val (core.num.I32.wrapping_sub v 1#i32)
  have hc : (UScalar.hcast IScalarTy.I32 (core.num.I32.leading_zeros (core.num.I32.wrapping_sub v 1#i32))).val
      = (BitVec.leadingZeros (core.num.I32.wrapping_sub v 1#i32).bv : Int) := by
    rw [UScalar.hcast_val_eq, hv]
    simp only [IScalarTy.numBits]
    rw [Int.bmod_def]
    split <;> scalar_tac
  step*

theorem sub_one_toNat (v : I32) (h1 : 1 ≤ v.val) :
    (core.num.I32.wrapping_sub v 1#i32).bv.toNat = (v.val - 1).toNat := by
  have hb := I32.bv_toInt_eq v
  simp only [core.num.I32.wrapping_sub_bv_eq]
  rw [← hb] at h1 ⊢
  have : (I32.bv 1#i32) = 1#32 := rfl
  rw [this]
  rw [BitVec.toInt_eq_toNat_cond] at h1 ⊢
  split at h1 <;> simp_all [BitVec.toNat_sub] <;> scalar_tac

theorem shl_one_val (s : U32) (hs : s.val % 32 ≤ 30) :
    (core.num.I32.wrapping_shl 1#i32 s).val = 2 ^ (s.val % 32) := by
  rw [← I32.bv_toInt_eq, core.num.I32.wrapping_shl_bv_eq]
  have : (I32.bv 1#i32) = 1#32 := rfl
  rw [this, BitVec.shiftLeft_eq, BitVec.toInt_shiftLeft]
  have hp : 2 ^ (s.val % 32) ≤ 2 ^ 30 := Nat.pow_le_pow_right (by decide) hs
  have h1 : (1#32).toNat = 1 := rfl
  rw [h1, Nat.one_shiftLeft, Int.bmod_def]
  push_cast
  have hp' : (2 : Int) ^ (s.val % 32) ≤ 2 ^ 30 := by exact_mod_cast hp
  have hpos : (0 : Int) < 2 ^ (s.val % 32) := by positivity
  split <;> scalar_tac

theorem shift_nat (x : BitVec 32) (hn : x.toNat < 2 ^ 30) :
    (32 - BitVec.leadingZeros x) % 32 = if x.toNat = 0 then 0 else Nat.log 2 x.toNat + 1 := by
  unfold BitVec.leadingZeros
  have hz : x = 0 ↔ x.toNat = 0 := by
    constructor
    · intro h; simp [h]
    · intro h; exact BitVec.eq_of_toNat_eq (by simp [h])
  simp only [hz]
  split
  · simp
  · have hlog : Nat.log 2 x.toNat < 30 := Nat.log_lt_of_lt_pow (by assumption) hn
    scalar_tac

theorem ceiling_spec (v : I32) (h1 : 1 ≤ v.val) (h2 : v.val ≤ 2 ^ 30) :
    kernel.collections.frequency_sketch.bits.Bits.ceiling_power_of_two v ⦃ r =>
      (∃ k : Nat, r.val = 2 ^ k) ∧ v.val ≤ r.val ∧ r.val < 2 * v.val ⦄ := by
  unfold kernel.collections.frequency_sketch.bits.Bits.ceiling_power_of_two
  simp only [lift]
  have hn := sub_one_toNat v h1
  generalize hx : core.num.I32.wrapping_sub v 1#i32 = x at hn ⊢
  have hle := lz_le x.bv
  have hv := lz_val x
  have hlt : x.bv.toNat < 2 ^ 30 := by scalar_tac
  step*
  generalize hs : core.num.U32.wrapping_sub 0#u32 (core.num.I32.leading_zeros x) = s
  have hb : (core.num.I32.leading_zeros x).bv.toNat = BitVec.leadingZeros x.bv := hv
  have hsv : s.val % 32 = (32 - BitVec.leadingZeros x.bv) % 32 := by
    rw [← hs]
    simp only [UScalar.val, core.num.U32.wrapping_sub_bv_eq, BitVec.toNat_sub, UScalarTy.numBits, hb]
    have h0 : (U32.bv 0#u32).toNat = 0 := rfl
    rw [h0]
    scalar_tac
  have hm : s.val % 32 = if x.bv.toNat = 0 then 0 else Nat.log 2 x.bv.toNat + 1 := by
    rw [← shift_nat x.bv hlt]; scalar_tac
  by_cases h0 : x.bv.toNat = 0
  · simp only [h0, ite_true] at hm
    rw [shl_one_val s (by scalar_tac), hm]
    refine ⟨⟨0, by simp⟩, ?_, ?_⟩ <;> simp <;> scalar_tac
  · simp only [h0, ite_false] at hm
    have hlog : Nat.log 2 x.bv.toNat < 30 := Nat.log_lt_of_lt_pow h0 hlt
    rw [shl_one_val s (by scalar_tac), hm]
    have hlo : 2 ^ Nat.log 2 x.bv.toNat ≤ x.bv.toNat := Nat.pow_log_le_self 2 h0
    have hhi : x.bv.toNat < 2 ^ (Nat.log 2 x.bv.toNat + 1) := Nat.lt_pow_succ_log_self (by decide) _
    have hlo' : (2 : Int) ^ Nat.log 2 x.bv.toNat ≤ (x.bv.toNat : Int) := by exact_mod_cast hlo
    have hhi' : (x.bv.toNat : Int) < 2 ^ (Nat.log 2 x.bv.toNat + 1) := by exact_mod_cast hhi
    have hsucc : (2 : Int) ^ (Nat.log 2 x.bv.toNat + 1) = 2 * 2 ^ Nat.log 2 x.bv.toNat := by ring
    refine ⟨⟨_, rfl⟩, ?_, ?_⟩ <;> scalar_tac

end FraktorBits.Proofs
