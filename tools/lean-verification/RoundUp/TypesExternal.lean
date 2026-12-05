module
public import Aeneas
@[expose] public section
open Aeneas Aeneas.Std Result

/-- `core::time::Duration`: whole seconds and the nanoseconds below one second. -/
structure core.time.Duration where
  secs : Std.U64
  nanos : Std.U32
  nanos_lt : nanos.val < 1000000000
