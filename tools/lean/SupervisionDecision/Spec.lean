import HeavyQueueGuard
/-
The pure supervision decision specifications, translated from the five Quint
models of Issue #1702 (J2):

- `crates/fraktor-actor/specs/death_pact_supervision.qnt`
- `crates/fraktor-actor/specs/escalate_supervision.qnt`
- `crates/fraktor-actor/specs/pool_routee_supervision.qnt`
- `crates/fraktor-actor/specs/failure_cause.qnt`
- `crates/fraktor-actor/specs/post_restart_supervision.qnt`

`RestartHistory::request_permission` (from `restart_permission.qnt`) is already
proved in `RestartHistory/Proofs.lean`; this module covers the remaining pure
supervision judgments (`FailureKind::default_directive`, `PolicyKind::decide`,
`SupervisionDirective::{is_local, log_action}`,
`EscalatedCauseOrigin::for_outcome`, `StrategySelection::select`,
`ResumeAction::decide`, `InlinePanicAction::decide`, and
`RestartHookPlan::{should_run_pre_restart, evaluate}`).
-/

namespace SupervisionDecision.Spec

/-- Failure kinds distinguished by `SupervisorStrategy.defaultDecider`. -/
inductive FailureKind where
  | initialization
  | killed
  | deathPact
  | messageHandling
  | postRestart
  | nonException
  deriving DecidableEq, Repr

/-- Directives returned by a supervisor strategy. -/
inductive Directive where
  | resume
  | restart
  | stop
  | escalate
  deriving DecidableEq, Repr

/-- Log event level published by `SupervisorStrategy.logFailure`. -/
inductive LogAction where
  | none
  | warning
  | error
  deriving DecidableEq, Repr

/-- Built-in policies of `SupervisorStrategy`. -/
inductive Policy where
  | restartAlways
  | stopAlways
  | oneForOne (restartInit : Bool)
  | allForOne
  deriving DecidableEq, Repr

/-- Which cause propagates upward from a supervision decision. -/
inductive CauseOrigin where
  | handledLocally
  | childOriginal
  | deciderPanic
  deriving DecidableEq, Repr

/-- Pure flags of a candidate strategy inspected by `choose_decision`. -/
structure Profile where
  isAllForOne : Bool
  hasCustomDecider : Bool
  deriving DecidableEq, Repr

/-- Which candidate strategy was selected. -/
inductive Source where
  | governing
  | spawned
  | default
  deriving DecidableEq, Repr

/-- Origin of an all-for-one scope in a decision. -/
inductive AfoScope where
  | none
  | governing
  | spawned
  deriving DecidableEq, Repr

/-- Outcome of strategy selection. -/
structure Selection where
  source : Source
  invokeDecider : Bool
  allForOne : AfoScope
  deriving DecidableEq, Repr

/-- Action of `fault_resume` (`post_restart_supervision.qnt::handleResume`). -/
inductive ResumeAct where
  | create
  | recreate
  | unsuspend
  deriving DecidableEq, Repr

/-- Action after an inline decider panics (`post_restart_supervision.qnt::decide`). -/
inductive InlinePanicAct where
  | resumeWithChildCause
  | leaveSuspended
  deriving DecidableEq, Repr

/-- Hook and fatal-flag plan of `restarted` (`post_restart_supervision.qnt`, `failure_cause.qnt`). -/
structure HookPlan where
  runPreRestart : Bool
  nextFatal : Bool
  reportPostRestartFailure : Bool
  wrapsOriginalCause : Bool
  deriving DecidableEq, Repr

/-- `SupervisorStrategy.defaultDecider` (`death_pact_supervision.qnt`, `post_restart_supervision.qnt`). -/
def defaultDirective : FailureKind → Directive
  | .messageHandling => .restart
  | .initialization | .killed | .deathPact | .postRestart => .stop
  | .nonException => .escalate

/-- Built-in policy decision (`SupervisorStrategy::decide`). -/
def policyDecide (p : Policy) (k : FailureKind) : Directive :=
  match p with
  | .restartAlways => defaultDirective k
  | .stopAlways =>
    match k with
    | .nonException => .escalate
    | _ => .stop
  | .allForOne =>
    match k with
    | .postRestart => .stop
    | .nonException => .escalate
    | _ => .restart
  | .oneForOne restartInit =>
    match k with
    | .postRestart => .stop
    | .initialization => if restartInit then .restart else .stop
    | _ => .restart

/-- `SupervisorStrategy.logFailure` (`escalate_supervision.qnt::onlyLocalDecisionsPublish`). -/
def logAction (d : Directive) (loggingEnabled : Bool) : LogAction :=
  match d with
  | .escalate => .none
  | .resume => if loggingEnabled then .warning else .none
  | .restart | .stop => if loggingEnabled then .error else .none

/-- Cause propagation (`escalate_supervision.qnt::everyCauseWasRaised`, `failure_cause.qnt::decideAtP`). -/
def escalatedCauseOrigin : Option Directive → CauseOrigin
  | none => .deciderPanic
  | some .escalate => .childOriginal
  | some .resume | some .restart | some .stop => .handledLocally

/-- Strategy selection (`Executor::choose_decision`, `pool_routee_supervision.qnt`, `post_restart_supervision.qnt`). -/
def selectStrategy
    (kind : FailureKind)
    (governing : Option Profile)
    (spawnStrategy : Option Profile)
    (escalation : Bool)
    (parentNotTop : Bool) : Selection :=
  let effectiveSpawn :=
    match kind with
    | .postRestart => none
    | _ => spawnStrategy
  let isInit :=
    match kind with
    | .initialization => true
    | _ => false
  if parentNotTop then
    match effectiveSpawn with
    | some s =>
      { source := .spawned
        invokeDecider := true
        allForOne := if s.isAllForOne then .spawned else .none }
    | none =>
      match governing with
      | some g =>
        if g.isAllForOne then
          { source := .governing, invokeDecider := true, allForOne := .governing }
        else if g.hasCustomDecider then
          { source := .governing, invokeDecider := true, allForOne := .none }
        else
          { source := .governing, invokeDecider := false, allForOne := .none }
      | none =>
        { source := .default, invokeDecider := false, allForOne := .none }
  else
    match governing with
    | some g =>
      if g.isAllForOne then
        { source := .governing, invokeDecider := true, allForOne := .governing }
      else
        match effectiveSpawn with
        | some s =>
          if s.isAllForOne then
            { source := .spawned, invokeDecider := true, allForOne := .spawned }
          else if g.hasCustomDecider then
            { source := .governing, invokeDecider := true, allForOne := .none }
          else if s.hasCustomDecider && (escalation || isInit) then
            { source := .spawned, invokeDecider := true, allForOne := .none }
          else
            { source := .spawned, invokeDecider := false, allForOne := .none }
        | none =>
          if g.hasCustomDecider then
            { source := .governing, invokeDecider := true, allForOne := .none }
          else
            { source := .governing, invokeDecider := false, allForOne := .none }
    | none =>
      match effectiveSpawn with
      | some s =>
        if s.isAllForOne then
          { source := .spawned, invokeDecider := true, allForOne := .spawned }
        else if s.hasCustomDecider && (escalation || isInit) then
          { source := .spawned, invokeDecider := true, allForOne := .none }
        else
          { source := .spawned, invokeDecider := false, allForOne := .none }
      | none =>
        { source := .default, invokeDecider := false, allForOne := .none }

/-- `handleResume` (`post_restart_supervision.qnt`). -/
def resumeAction (isCreated isFailedFatally hasCause : Bool) : ResumeAct :=
  if !isCreated then .create
  else if isFailedFatally && hasCause then .recreate
  else .unsuspend

/-- `InlinePanic` branch of `decide` (`post_restart_supervision.qnt`). -/
def inlinePanicAction (isCreated : Bool) : InlinePanicAct :=
  if isCreated then .resumeWithChildCause else .leaveSuspended

/-- `restarted` (`post_restart_supervision.qnt`, `failure_cause.qnt`). -/
def evaluateRestartHooks (isFailedFatally postRestartOk : Bool) : HookPlan :=
  { runPreRestart := !isFailedFatally
    nextFatal := isFailedFatally || !postRestartOk
    reportPostRestartFailure := !postRestartOk
    wrapsOriginalCause := !postRestartOk }

end SupervisionDecision.Spec
