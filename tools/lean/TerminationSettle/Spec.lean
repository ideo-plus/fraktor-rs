import HeavyQueueGuard
/-
The termination settle decision translated from the Quint model
`crates/fraktor-actor/specs/parallel_executor_lifecycle.qnt` (#1224, #2179).

What is translated:

| `parallel_executor_lifecycle.qnt` | here |
|---|---|
| `SETTLE_IDLE` .. `SETTLE_ADVANCE_END` | `Action` |
| `decideTerminationSettle` | `decideTerminationSettle` |
| `noFinishWhileActive` (pure core) | `IdleWhileActiveOrCallbacks` |
| `atMostOneTerminator` (pure core) | `NoDoubleTerminator` |
| fatal priority over normal end | `FatalPriorityOverNormal` |
-/

namespace TerminationSettle.Spec

/-- The four outcomes of `decideTerminationSettle` in `parallel_executor_lifecycle.qnt`. -/
inductive Action where
  | idle
  | driveFatalShutdown
  | finishSystem
  | advanceEnd
  deriving DecidableEq, Repr

/-- `decideTerminationSettle` from `crates/fraktor-actor/specs/parallel_executor_lifecycle.qnt`. -/
def decideTerminationSettle
    (activeRuns : Nat)
    (drivingCallbacks isTerminating fatalShutdownRequested
     finishReady endRequested reserved manualEmpty : Bool) : Action :=
  if activeRuns > 0 || drivingCallbacks then .idle
  else if fatalShutdownRequested then
    if isTerminating then .idle else .driveFatalShutdown
  else if finishReady then .finishSystem
  else if isTerminating then .idle
  else if endRequested || (reserved && manualEmpty) then .advanceEnd
  else .idle

/-- Pure core of `noFinishWhileActive`: any active run or callback drain forces `idle`. -/
def IdleWhileActiveOrCallbacks (activeRuns : Nat) (drivingCallbacks : Bool) (a : Action) : Prop :=
  (activeRuns > 0 ∨ drivingCallbacks = true) → a = .idle

/-- Pure core of `atMostOneTerminator`: while terminating, neither `driveFatalShutdown` nor
`advanceEnd` is started again. -/
def NoDoubleTerminator (isTerminating : Bool) (a : Action) : Prop :=
  isTerminating = true → a ≠ .driveFatalShutdown ∧ a ≠ .advanceEnd

/-- Fatal shutdown takes priority over normal termination when settled and not already terminating. -/
def FatalPriorityOverNormal
    (activeRuns : Nat) (drivingCallbacks isTerminating fatalShutdownRequested : Bool)
    (a : Action) : Prop :=
  activeRuns = 0 → drivingCallbacks = false → isTerminating = false →
    fatalShutdownRequested = true → a = .driveFatalShutdown

end TerminationSettle.Spec
