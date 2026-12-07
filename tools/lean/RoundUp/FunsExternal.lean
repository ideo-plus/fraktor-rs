module
public meta import HeavyQueueGuard
public import Aeneas
public import RoundUp.Types
@[expose] public section
open Aeneas Aeneas.Std Result

/-! Models of the integer items `round_up` calls, written from the Rust documentation. -/

def U64.Insts.CoreConvertTryFromU128TryFromIntError.try_from (x : Std.U128) :
    Result (core.result.Result Std.U64 core.num.error.TryFromIntError) :=
  core.num.tryFromUScalar .U64 x

def core.num.U128.saturating_mul (x y : Std.U128) : Result Std.U128 :=
  ok (UScalar.ofNatCore (min (UScalar.max .U128) (x.val * y.val)) (by
    have : UScalar.max .U128 < 2 ^ UScalarTy.U128.numBits := by
      simp [U128.max_eq]
    omega))
