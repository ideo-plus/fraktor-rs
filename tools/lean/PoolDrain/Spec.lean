import HeavyQueueGuard
/-
The pool drain idle decision translated from the Quint model
`crates/fraktor-actor/specs/pool_drain_idle.qnt` (#2242).

What is translated:

| `pool_drain_idle.qnt` | here |
|---|---|
| `"DrainQueued"`, `"WaitForWorkers"`, `"Redrive"`, `"Idle"` | `Action` |
| `decidePoolDrain("fixed", ...)` | `decidePoolDrain` |
| `callerReturned implies (queueLen == 0 and inFlight == 0 and deferred == 0)` | `IdleIffDrained` |
| in-flight worker prevents idle | `WaitWhenInFlight` |
| deferred completion prevents idle | `WaitWhenDeferred` |
| worker completion since drive forces redrive | `RedriveWhenStale` |
| non-empty queue drains queued | `DrainWhenNotEmpty` |
-/

namespace PoolDrain.Spec

/-- The four outcomes of `decidePoolDrain` in `pool_drain_idle.qnt`. -/
inductive Action where
  | drainQueued
  | waitForWorkers
  | redrive
  | idle
  deriving DecidableEq, Repr

/-- `decidePoolDrain("fixed", ...)` from `crates/fraktor-actor/specs/pool_drain_idle.qnt`. -/
def decidePoolDrain
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Nat)
    (workerCompletedSinceDrive : Bool) : Action :=
  if !queueEmpty then .drainQueued
  else if inFlightWorkers > 0 || deferredCompletions > 0 then .waitForWorkers
  else if workerCompletedSinceDrive then .redrive
  else .idle

/-- `decidePoolDrain` returns `.idle` if and only if the queue is empty, no worker or deferred
completion is in-flight, and no worker completed since the last drive. -/
def IdleIffDrained
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Nat)
    (workerCompletedSinceDrive : Bool) (a : Action) : Prop :=
  a = .idle ↔
    (queueEmpty = true ∧ inFlightWorkers = 0 ∧ deferredCompletions = 0 ∧
      workerCompletedSinceDrive = false)

/-- Any in-flight internal task worker prevents `.idle` when the queue is empty. -/
def WaitWhenInFlight (inFlightWorkers : Nat) (a : Action) : Prop :=
  inFlightWorkers > 0 → a = .waitForWorkers

/-- Any deferred termination completion prevents `.idle` when the queue is empty. -/
def WaitWhenDeferred (deferredCompletions : Nat) (a : Action) : Prop :=
  deferredCompletions > 0 → a = .waitForWorkers

/-- Any worker completion since the last drive forces `.redrive` when the queue is empty and
no worker is currently in-flight. -/
def RedriveWhenStale (workerCompletedSinceDrive : Bool) (a : Action) : Prop :=
  workerCompletedSinceDrive = true → a = .redrive

/-- A non-empty queue always chooses `.drainQueued`. -/
def DrainWhenNotEmpty (queueEmpty : Bool) (a : Action) : Prop :=
  queueEmpty = false → a = .drainQueued

end PoolDrain.Spec
