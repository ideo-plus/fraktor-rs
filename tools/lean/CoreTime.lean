module
public meta import HeavyQueueGuard
public import Aeneas
@[expose] public section
open Aeneas Aeneas.Std Result

/-! A model of `core::time::Duration`, written from the Rust documentation (#1148). -/

/-- Whole seconds and the nanoseconds below one second. -/
structure core.time.Duration where
  secs : Std.U64
  nanos : Std.U32
  nanos_lt : nanos.val < 1000000000

def core.time.Duration.toNanos (d : core.time.Duration) : Nat :=
  d.secs.val * 1000000000 + d.nanos.val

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

/-- `Duration::ZERO`. -/
def core.time.Duration.ZERO : core.time.Duration :=
  ⟨0#u64, 0#u32, by simp⟩

/-- The derived `PartialEq`: both fields are equal. -/
def core.time.Duration.Insts.CoreCmpPartialEqDuration.eq (a b : core.time.Duration) : Result Bool :=
  ok (a.secs = b.secs ∧ a.nanos = b.nanos)

/-- The derived `PartialOrd`: the seconds first, then the nanoseconds. -/
def core.time.Duration.Insts.CoreCmpPartialOrdDuration.partial_cmp (a b : core.time.Duration) :
    Result (Option Ordering) :=
  ok (some (if a.secs.val < b.secs.val then .lt
    else if b.secs.val < a.secs.val then .gt
    else if a.nanos.val < b.nanos.val then .lt
    else if b.nanos.val < a.nanos.val then .gt
    else .eq))

/-- `Duration::saturating_sub`, as `checked_sub` with `ZERO` for `None`: the seconds are
subtracted first, and one second is borrowed when the nanoseconds of `b` are larger. -/
def core.time.Duration.saturating_sub (a b : core.time.Duration) : Result core.time.Duration :=
  if hs : b.secs.val ≤ a.secs.val then
    if hn : b.nanos.val ≤ a.nanos.val then
      ok ⟨UScalar.ofNatCore (a.secs.val - b.secs.val) (by scalar_tac),
          UScalar.ofNatCore (a.nanos.val - b.nanos.val) (by scalar_tac),
          by simp only [UScalar.ofNatCore_val_eq]; have := a.nanos_lt; scalar_tac⟩
    else if h1 : b.secs.val + 1 ≤ a.secs.val then
      ok ⟨UScalar.ofNatCore (a.secs.val - b.secs.val - 1) (by scalar_tac),
          UScalar.ofNatCore (a.nanos.val + 1000000000 - b.nanos.val)
            (by have := b.nanos_lt; scalar_tac),
          by simp only [UScalar.ofNatCore_val_eq]; scalar_tac⟩
    else ok core.time.Duration.ZERO
  else ok core.time.Duration.ZERO
