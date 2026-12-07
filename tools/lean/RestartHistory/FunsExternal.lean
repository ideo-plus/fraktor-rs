module
public meta import HeavyQueueGuard
public import Aeneas
public import RestartHistory.Types
@[expose] public section
open Aeneas Aeneas.Std Result

/-! Models of the `core` items `request_permission` calls, written from the Rust documentation.
The `Duration` items are in `CoreTime.lean`, shared with `RoundUp`. -/

/-- `PartialEq for Option<T>`: two `None`s are equal, two `Some`s compare their values. -/
def core.option.Option.Insts.CoreCmpPartialEqOption.eq {T : Type _}
    (cmpPartialEqInst : core.cmp.PartialEq T T) : Option T → Option T → Result Bool
  | none, none => ok true
  | some x, some y => cmpPartialEqInst.eq x y
  | _, _ => ok false
