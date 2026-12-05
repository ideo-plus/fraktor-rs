module
public import Aeneas
public import RoundUp.Types
@[expose] public section
open Aeneas Aeneas.Std Result

/-! Models of the standard library items `round_up` calls, written from the Rust documentation. -/

def core.time.Duration.toNanos (d : core.time.Duration) : Nat :=
  d.secs.val * 1000000000 + d.nanos.val

def U64.Insts.CoreConvertTryFromU128TryFromIntError.try_from (x : Std.U128) :
    Result (core.result.Result Std.U64 core.num.error.TryFromIntError) :=
  core.num.tryFromUScalar .U64 x

def core.num.U128.saturating_mul (x y : Std.U128) : Result Std.U128 :=
  ok (UScalar.ofNatCore (min (UScalar.max .U128) (x.val * y.val)) (by
    have : UScalar.max .U128 < 2 ^ UScalarTy.U128.numBits := by
      simp [U128.max_eq]
    omega))

def core.time.Duration.MAX : Result core.time.Duration :=
  ok ⟨UScalar.ofNatCore (2 ^ 64 - 1) (by simp), UScalar.ofNatCore 999999999 (by simp), by simp⟩

/-- `Duration::new` carries whole seconds out of `nanos` and panics when the carry overflows. -/
def core.time.Duration.new (secs : Std.U64) (nanos : Std.U32) : Result core.time.Duration :=
  if h : nanos.val < 1000000000 then ok ⟨secs, nanos, h⟩
  else if hs : secs.val + nanos.val / 1000000000 < 2 ^ 64 then
    ok ⟨UScalar.ofNatCore (secs.val + nanos.val / 1000000000) (by simpa using hs),
        UScalar.ofNatCore (nanos.val % 1000000000) (by have := Nat.mod_lt nanos.val (show 1000000000 > 0 by decide); simp; omega),
        by simp [UScalar.ofNatCore_val_eq]; omega⟩
  else fail .panic

def core.time.Duration.is_zero (d : core.time.Duration) : Result Bool :=
  ok (d.secs.val = 0 ∧ d.nanos.val = 0)

def core.time.Duration.as_nanos (d : core.time.Duration) : Result Std.U128 :=
  ok (UScalar.ofNatCore d.toNanos (by
    have h1 := d.secs.hBounds
    have h2 := d.nanos_lt
    simp only [core.time.Duration.toNanos, UScalarTy.numBits] at *
    omega))
