import HeavyQueueGuard

/-! Specification of built-in dispatchers (`internal-dispatcher`,
`default-blocking-io-dispatcher`) and parent dispatcher inheritance (`..`),
translated from `crates/fraktor-actor/specs/dispatcher_inheritance.qnt`
and Pekko v2.0.0 (`Dispatchers.scala:65-77, 136`, `reference.conf:638-676`,
`Deployer.scala:36`, `ActorRefProvider.scala:574, 686-709`, Issue #1511). -/

namespace DispatcherResolution.Spec

/-- Classified dispatcher reference. -/
inductive DRef | notGiven | sameAsParent | defaultDisp | internalDisp | blockingIo | custom
  deriving DecidableEq, Repr

/-- Source selected for an actor's dispatcher. -/
inductive Selection | fromDeploy | fromParent | fromProps | useDefault
  deriving DecidableEq, Repr

/-- Pure verification verdict with built-in default throughput. -/
inductive Verdict
  | configured (throughput : Nat)
  | notConfigured
  deriving DecidableEq, Repr

/-- Direct translation of `ActorRefProvider.scala:692-709`. -/
def resolveForActor (hasDeploy : Bool) (deploy props : DRef) : Selection :=
  if hasDeploy then
    match deploy with
    | .notGiven => .fromProps
    | .sameAsParent => .fromParent
    | _ => .fromDeploy
  else if props == .sameAsParent then
    .fromParent
  else
    .fromProps

/-- Direct translation of `ActorRefProvider.scala:574`. -/
def resolveForUserGuardian (props : DRef) : Selection :=
  if props == .sameAsParent then .useDefault else .fromProps

/-- Direct translation of resolving the effective `DRef` from a `Selection`. -/
def resolveInherited (sel : Selection) (deploy props parent : DRef) : DRef :=
  match sel with
  | .fromDeploy => deploy
  | .fromParent =>
    match parent with
    | .notGiven | .sameAsParent => .defaultDisp
    | other => other
  | .fromProps =>
    match props with
    | .notGiven => .defaultDisp
    | other => other
  | .useDefault => .defaultDisp

/-- Direct translation of `Dispatchers.scala:65-77`, `reference.conf:638-676`. -/
def verify (d : DRef) (isRegisteredCustom : Bool) : Verdict :=
  match d with
  | .notGiven | .defaultDisp | .internalDisp => .configured 5
  | .blockingIo => .configured 1
  | .sameAsParent => .notConfigured
  | .custom => if isRegisteredCustom then .configured 5 else .notConfigured

/-- Negative-control mutant 1: rejects `internal-dispatcher` and `default-blocking-io-dispatcher`
when not explicitly registered (pre-#1511 behavior). -/
def mutantMissingBuiltins (d : DRef) (isRegisteredCustom : Bool) : Verdict :=
  match d with
  | .notGiven | .defaultDisp => .configured 5
  | .sameAsParent => .notConfigured
  | .internalDisp | .blockingIo | .custom =>
    if isRegisteredCustom then .configured 5 else .notConfigured

/-- Negative-control mutant 2: gives `default-blocking-io-dispatcher` throughput 5 instead of 1. -/
def mutantWrongBlockingThroughput (d : DRef) (isRegisteredCustom : Bool) : Verdict :=
  match d with
  | .notGiven | .defaultDisp | .internalDisp | .blockingIo => .configured 5
  | .sameAsParent => .notConfigured
  | .custom => if isRegisteredCustom then .configured 5 else .notConfigured

/-- Negative-control mutant 3: ignores `..` in `Props` when no deployment exists. -/
def mutantIgnoresParentInheritance (hasDeploy : Bool) (deploy _props : DRef) : Selection :=
  if hasDeploy then
    match deploy with
    | .notGiven => .fromProps
    | _ => .fromDeploy
  else
    .fromProps

end DispatcherResolution.Spec
