import HeavyQueueGuard
/-
Proofs about the pure supervision judgments in `crates/fraktor-actor-kernel-domain/src/supervision/`
(Issue #1702, J2), against `SupervisionDecision.Spec` translated from five Quint models:

| Quint model (`crates/fraktor-actor/specs/`) | invariant / action               | theorem(s) |
|---------------------------------------------|----------------------------------|------------|
| `death_pact_supervision.qnt`                | `invI3DefaultStopsDeathPact`     | `default_directive_refines`, `death_pact_default_stops`, `default_and_stopping_policies_stop_death_pact` |
| `escalate_supervision.qnt`                  | `onlyLocalDecisionsPublish`      | `log_action_refines`, `only_local_decisions_publish`, `resume_warns_and_restart_stop_error`, `is_local_iff_not_escalate` |
| `escalate_supervision.qnt`                  | `everyCauseWasRaised`            | `escalated_cause_origin_refines`, `escalate_preserves_child_cause` |
| `pool_routee_supervision.qnt`               | `routeeFails` / `invariant`      | `strategy_selection_refines`, `pool_routee_always_uses_governing_strategy`, `all_for_one_scope_matches_source` |
| `failure_cause.qnt`                         | `postRestartWrapsADecidedCause`  | `restart_hook_plan_refines`, `failed_post_restart_wraps_original_cause`, `escalate_preserves_child_cause` |
| `post_restart_supervision.qnt`              | `decide`, `restarted`, `handleResume`, `fatalMatchesPostRestartFailure`, `resumeNeverCarriesDeciderPanic` | `post_restart_default_stops`, `policy_decide_refines`, `all_builtin_policies_stop_post_restart`, `post_restart_ignores_spawn_strategy`, `resume_action_refines`, `resume_uncreated_retries_create`, `resume_fatal_with_cause_recreates`, `resume_causeless_or_nonfatal_only_unsuspends`, `inline_panic_action_refines`, `fatal_flag_sticky_and_skips_pre_restart` |
-/
import SupervisionDecision.Generated
import SupervisionDecision.Spec

namespace SupervisionDecision.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustFailureKind := supervision.failure_kind.FailureKind
abbrev RustDirective := supervision.supervision_directive.SupervisionDirective
abbrev RustLogAction := supervision.failure_log_action.FailureLogAction
abbrev RustPolicyKind := supervision.policy_kind.PolicyKind
abbrev RustCauseOrigin := supervision.escalated_cause_origin.EscalatedCauseOrigin
abbrev RustProfile := supervision.strategy_profile.StrategyProfile
abbrev RustSource := supervision.strategy_source.StrategySource
abbrev RustAfoScope := supervision.all_for_one_scope.AllForOneScope
abbrev RustSelection := supervision.strategy_selection.StrategySelection
abbrev RustResumeAction := supervision.resume_action.ResumeAction
abbrev RustInlinePanicAction := supervision.inline_panic_action.InlinePanicAction
abbrev RustHookPlan := supervision.restart_hook_plan.RestartHookPlan

/-! ## Abstraction maps from extracted Rust types to `SupervisionDecision.Spec` -/

def absFailureKind : RustFailureKind → Spec.FailureKind
  | .Initialization => .initialization
  | .Killed => .killed
  | .DeathPact => .deathPact
  | .MessageHandling => .messageHandling
  | .PostRestart => .postRestart
  | .NonException => .nonException

def absDirective : RustDirective → Spec.Directive
  | .Resume => .resume
  | .Restart => .restart
  | .Stop => .stop
  | .Escalate => .escalate

def absLogAction : RustLogAction → Spec.LogAction
  | .None => .none
  | .Warning => .warning
  | .Error => .error

def absPolicy : RustPolicyKind → Spec.Policy
  | .RestartAlways => .restartAlways
  | .StopAlways => .stopAlways
  | .OneForOne r => .oneForOne r
  | .AllForOne => .allForOne

def absCauseOrigin : RustCauseOrigin → Spec.CauseOrigin
  | .HandledLocally => .handledLocally
  | .ChildOriginal => .childOriginal
  | .DeciderPanic => .deciderPanic

def absProfile (p : RustProfile) : Spec.Profile :=
  { isAllForOne := p.is_all_for_one, hasCustomDecider := p.has_custom_decider }

def absSource : RustSource → Spec.Source
  | .Governing => .governing
  | .Spawned => .spawned
  | .Default => .default

def absAfoScope : RustAfoScope → Spec.AfoScope
  | .None => .none
  | .Governing => .governing
  | .Spawned => .spawned

def absSelection (s : RustSelection) : Spec.Selection :=
  { source := absSource s.source
    invokeDecider := s.invoke_decider
    allForOne := absAfoScope s.all_for_one }

def absResumeAction : RustResumeAction → Spec.ResumeAct
  | .Create => .create
  | .Recreate => .recreate
  | .Unsuspend => .unsuspend

def absInlinePanicAction : RustInlinePanicAction → Spec.InlinePanicAct
  | .ResumeWithChildCause => .resumeWithChildCause
  | .LeaveSuspended => .leaveSuspended

def absHookPlan (p : RustHookPlan) : Spec.HookPlan :=
  { runPreRestart := p.run_pre_restart
    nextFatal := p.next_fatal
    reportPostRestartFailure := p.report_post_restart_failure
    wrapsOriginalCause := p.wraps_original_cause }

/-! ## 1. Default decider and built-in policies (`death_pact_supervision.qnt`, `post_restart_supervision.qnt`) -/

/- Informal: case split on all six `FailureKind` variants; each returns `ok d`
whose abstraction equals `Spec.defaultDirective (absFailureKind k)`. -/
theorem default_directive_refines (k : RustFailureKind) :
    ∃ d, supervision.failure_kind.FailureKind.default_directive k = ok d ∧
      absDirective d = Spec.defaultDirective (absFailureKind k) := by
  cases k <;> exact ⟨_, rfl, rfl⟩

/- Informal: evaluating `default_directive` on `DeathPact` yields `ok Stop`, never `Restart`. -/
theorem death_pact_default_stops :
    supervision.failure_kind.FailureKind.default_directive .DeathPact = ok .Stop := by
  rfl

/- Informal: evaluating `default_directive` on `PostRestart` yields `ok Stop` and
on `MessageHandling` yields `ok Restart`. -/
theorem post_restart_default_stops :
    supervision.failure_kind.FailureKind.default_directive .PostRestart = ok .Stop ∧
    supervision.failure_kind.FailureKind.default_directive .Initialization = ok .Stop ∧
    supervision.failure_kind.FailureKind.default_directive .MessageHandling = ok .Restart := by
  exact ⟨rfl, rfl, rfl⟩

/- Informal: case split on `PolicyKind` (and the `restart_initialization_failures` flag)
and `FailureKind`; every branch matches `Spec.policyDecide`. -/
theorem policy_decide_refines (p : RustPolicyKind) (k : RustFailureKind) :
    ∃ d, supervision.policy_kind.PolicyKind.decide p k = ok d ∧
      absDirective d = Spec.policyDecide (absPolicy p) (absFailureKind k) := by
  cases p with
  | OneForOne r => cases r <;> cases k <;> exact ⟨_, rfl, rfl⟩
  | RestartAlways => cases k <;> exact ⟨_, rfl, rfl⟩
  | StopAlways => cases k <;> exact ⟨_, rfl, rfl⟩
  | AllForOne => cases k <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on `PolicyKind`; every built-in policy maps `PostRestart` to `ok Stop`. -/
theorem all_builtin_policies_stop_post_restart (p : RustPolicyKind) :
    supervision.policy_kind.PolicyKind.decide p .PostRestart = ok .Stop := by
  cases p with
  | OneForOne r => cases r <;> rfl
  | RestartAlways => rfl
  | StopAlways => rfl
  | AllForOne => rfl

/- Informal: both `RestartAlways` (default) and `StopAlways` map `DeathPact` to `ok Stop`. -/
theorem default_and_stopping_policies_stop_death_pact :
    supervision.policy_kind.PolicyKind.decide .RestartAlways .DeathPact = ok .Stop ∧
    supervision.policy_kind.PolicyKind.decide .StopAlways .DeathPact = ok .Stop := by
  exact ⟨rfl, rfl⟩

/-! ## 2. Escalation logging and cause propagation (`escalate_supervision.qnt`, `failure_cause.qnt`) -/

/- Informal: case split on `SupervisionDirective` and `logging_enabled`; every case
matches `Spec.logAction`. -/
theorem log_action_refines (d : RustDirective) (logging : Bool) :
    ∃ a, supervision.supervision_directive.SupervisionDirective.log_action d logging = ok a ∧
      absLogAction a = Spec.logAction (absDirective d) logging := by
  cases d <;> cases logging <;> exact ⟨_, rfl, rfl⟩

/- Informal: `Escalate` always returns `FailureLogAction.None` regardless of `logging`;
local directives publish a non-`None` event iff `logging = true`. -/
theorem only_local_decisions_publish (d : RustDirective) (logging : Bool) :
    ∃ a, supervision.supervision_directive.SupervisionDirective.log_action d logging = ok a ∧
      (a ≠ .None ↔ d ≠ .Escalate ∧ logging = true) := by
  cases d <;> cases logging <;> exact ⟨_, rfl, by simp⟩

/- Informal: when logging is enabled, `Resume` publishes `Warning`, and `Restart`/`Stop`
publish `Error`. -/
theorem resume_warns_and_restart_stop_error :
    supervision.supervision_directive.SupervisionDirective.log_action .Resume true = ok .Warning ∧
    supervision.supervision_directive.SupervisionDirective.log_action .Restart true = ok .Error ∧
    supervision.supervision_directive.SupervisionDirective.log_action .Stop true = ok .Error ∧
    supervision.supervision_directive.SupervisionDirective.log_action .Escalate true = ok .None := by
  exact ⟨rfl, rfl, rfl, rfl⟩

/- Informal: case split on `SupervisionDirective`; `is_local` returns `ok true` iff `d ≠ Escalate`. -/
theorem is_local_iff_not_escalate (d : RustDirective) :
    ∃ b, supervision.supervision_directive.SupervisionDirective.is_local d = ok b ∧
      (b = true ↔ d ≠ .Escalate) := by
  cases d <;> exact ⟨_, rfl, by simp⟩

/- Informal: case split on `Option SupervisionDirective`; `for_outcome` matches
`Spec.escalatedCauseOrigin`. -/
theorem escalated_cause_origin_refines (d : Option RustDirective) :
    ∃ o, supervision.escalated_cause_origin.EscalatedCauseOrigin.for_outcome d = ok o ∧
      absCauseOrigin o = Spec.escalatedCauseOrigin (d.map absDirective) := by
  cases d with
  | none => exact ⟨_, rfl, rfl⟩
  | some dir => cases dir <;> exact ⟨_, rfl, rfl⟩

/- Informal: `Escalate` propagates `ChildOriginal`, decider panic (`none`) propagates
`DeciderPanic`, and any local directive stays `HandledLocally`. -/
theorem escalate_preserves_child_cause (d : Option RustDirective) :
    ∃ o, supervision.escalated_cause_origin.EscalatedCauseOrigin.for_outcome d = ok o ∧
      (o = .ChildOriginal ↔ d = some .Escalate) ∧
      (o = .DeciderPanic ↔ d = none) := by
  cases d with
  | none => exact ⟨_, rfl, by simp, by simp⟩
  | some dir => cases dir <;> exact ⟨_, rfl, by simp, by simp⟩

/-! ## 3. Strategy selection (`Executor::choose_decision`, `pool_routee_supervision.qnt`, `post_restart_supervision.qnt`) -/

/- Informal: split on `parent_not_top`, `kind`, `governing`, `spawn_strategy` (and their
boolean profile fields), and `escalation`; every branch reduces by definition to
`Spec.selectStrategy`. -/
theorem strategy_selection_refines
    (kind : RustFailureKind)
    (governing spawnStrategy : Option RustProfile)
    (escalation parentNotTop : Bool) :
    ∃ s, supervision.strategy_selection.StrategySelection.select
        kind governing spawnStrategy escalation parentNotTop = ok s ∧
      absSelection s = Spec.selectStrategy
        (absFailureKind kind)
        (governing.map absProfile)
        (spawnStrategy.map absProfile)
        escalation
        parentNotTop := by
  cases parentNotTop <;> cases kind <;> cases governing with
  | none =>
    cases spawnStrategy with
    | none => simp [supervision.strategy_selection.StrategySelection.select, Spec.selectStrategy, absSelection, absFailureKind, absSource, absAfoScope]
    | some sp =>
      cases sp with
      | mk afo cust =>
        cases afo <;> cases cust <;> cases escalation <;>
          simp [supervision.strategy_selection.StrategySelection.select, Spec.selectStrategy, absSelection, absFailureKind, absProfile, absSource, absAfoScope]
  | some gov =>
    cases gov with
    | mk gafo gcust =>
      cases spawnStrategy with
      | none =>
        cases gafo <;> cases gcust <;>
          simp [supervision.strategy_selection.StrategySelection.select, Spec.selectStrategy, absSelection, absFailureKind, absProfile, absSource, absAfoScope]
      | some sp =>
        cases sp with
        | mk safo scust =>
          cases gafo <;> cases gcust <;> cases safo <;> cases scust <;> cases escalation <;>
            simp [supervision.strategy_selection.StrategySelection.select, Spec.selectStrategy, absSelection, absFailureKind, absProfile, absSource, absAfoScope]

/- Informal: for `PostRestart`, `effective_spawn` is always `none`, so `select` never
picks `StrategySource.Spawned` or `AllForOneScope.Spawned`. -/
theorem post_restart_ignores_spawn_strategy
    (governing spawnStrategy : Option RustProfile)
    (escalation parentNotTop : Bool) :
    ∃ s, supervision.strategy_selection.StrategySelection.select
        .PostRestart governing spawnStrategy escalation parentNotTop = ok s ∧
      s.source ≠ .Spawned ∧ s.all_for_one ≠ .Spawned := by
  cases parentNotTop <;> cases governing with
  | none => simp [supervision.strategy_selection.StrategySelection.select]
  | some gov =>
    cases gov with
    | mk gafo gcust =>
      cases gafo <;> cases gcust <;> simp [supervision.strategy_selection.StrategySelection.select]

/- Informal: pool routees (both initial and grown) have `spawn_strategy = none`, so
whenever the router head has a `governing` strategy, `select` always delegates to
`StrategySource.Governing` regardless of `parent_not_top` and `escalation`. -/
theorem pool_routee_always_uses_governing_strategy
    (kind : RustFailureKind)
    (gov : RustProfile)
    (escalation parentNotTop : Bool) :
    ∃ s, supervision.strategy_selection.StrategySelection.select
        kind (some gov) none escalation parentNotTop = ok s ∧
      s.source = .Governing := by
  cases gov with
  | mk gafo gcust =>
    cases parentNotTop <;> cases kind <;> cases gafo <;> cases gcust <;>
      simp [supervision.strategy_selection.StrategySelection.select]

/- Informal: whenever `select` returns an `AllForOneScope`, it matches `source`
and sets `invoke_decider = true`. Proven by proving the property on `Spec.selectStrategy`
and transporting through `strategy_selection_refines`. -/
private theorem spec_all_for_one_matches_source
    (kind : Spec.FailureKind)
    (governing spawnStrategy : Option Spec.Profile)
    (escalation parentNotTop : Bool) :
    let s := Spec.selectStrategy kind governing spawnStrategy escalation parentNotTop
    (s.allForOne = .governing → s.source = .governing ∧ s.invokeDecider = true) ∧
    (s.allForOne = .spawned → s.source = .spawned ∧ s.invokeDecider = true) := by
  cases parentNotTop <;> cases kind <;> cases governing with
  | none =>
    cases spawnStrategy with
    | none => simp [Spec.selectStrategy]
    | some sp =>
      cases sp with
      | mk safo scust => cases safo <;> cases scust <;> cases escalation <;> simp [Spec.selectStrategy]
  | some gov =>
    cases gov with
    | mk gafo gcust =>
      cases spawnStrategy with
      | none => cases gafo <;> cases gcust <;> simp [Spec.selectStrategy]
      | some sp =>
        cases sp with
        | mk safo scust =>
          cases gafo <;> cases gcust <;> cases safo <;> cases scust <;> cases escalation <;> simp [Spec.selectStrategy]

theorem all_for_one_scope_matches_source
    (kind : RustFailureKind)
    (governing spawnStrategy : Option RustProfile)
    (escalation parentNotTop : Bool) :
    ∃ s, supervision.strategy_selection.StrategySelection.select
        kind governing spawnStrategy escalation parentNotTop = ok s ∧
      (s.all_for_one = .Governing → s.source = .Governing ∧ s.invoke_decider = true) ∧
      (s.all_for_one = .Spawned → s.source = .Spawned ∧ s.invoke_decider = true) := by
  have ⟨s, hsel, habs⟩ := strategy_selection_refines kind governing spawnStrategy escalation parentNotTop
  have ⟨hgov, hsp⟩ := spec_all_for_one_matches_source
    (absFailureKind kind) (governing.map absProfile) (spawnStrategy.map absProfile) escalation parentNotTop
  refine ⟨s, hsel, ?_, ?_⟩
  · intro h
    have h1 : (absSelection s).allForOne = .governing := by simp [absSelection, absAfoScope, h]
    rw [habs] at h1
    have ⟨hsrc, hinv⟩ := hgov h1
    rw [← habs] at hsrc hinv
    cases h_src : s.source <;> simp [absSelection, absSource, h_src] at hsrc
    exact ⟨rfl, hinv⟩
  · intro h
    have h1 : (absSelection s).allForOne = .spawned := by simp [absSelection, absAfoScope, h]
    rw [habs] at h1
    have ⟨hsrc, hinv⟩ := hsp h1
    rw [← habs] at hsrc hinv
    cases h_src : s.source <;> simp [absSelection, absSource, h_src] at hsrc
    exact ⟨rfl, hinv⟩

/-! ## 4. Resume, inline panic, and restart hook judgments (`post_restart_supervision.qnt`, `failure_cause.qnt`) -/

/- Informal: case split on the three booleans; `ResumeAction.decide` matches `Spec.resumeAction`. -/
theorem resume_action_refines (isCreated isFailedFatally hasCause : Bool) :
    ∃ a, supervision.resume_action.ResumeAction.decide isCreated isFailedFatally hasCause = ok a ∧
      absResumeAction a = Spec.resumeAction isCreated isFailedFatally hasCause := by
  cases isCreated <;> cases isFailedFatally <;> cases hasCause <;> exact ⟨_, rfl, rfl⟩

/- Informal: an uncreated cell always retries creation on `Resume`. -/
theorem resume_uncreated_retries_create (isFailedFatally hasCause : Bool) :
    supervision.resume_action.ResumeAction.decide false isFailedFatally hasCause = ok .Create := by
  rfl

/- Informal: a created, fatally failed cell with a cause recreates on `Resume`. -/
theorem resume_fatal_with_cause_recreates :
    supervision.resume_action.ResumeAction.decide true true true = ok .Recreate := by
  rfl

/- Informal: a created cell that is either non-fatal or receives a causeless `Resume`
only unsuspends and never recreates. -/
theorem resume_causeless_or_nonfatal_only_unsuspends (isFailedFatally hasCause : Bool)
    (h : isFailedFatally = false ∨ hasCause = false) :
    supervision.resume_action.ResumeAction.decide true isFailedFatally hasCause = ok .Unsuspend := by
  rcases h with rfl | rfl
  · cases hasCause <;> rfl
  · cases isFailedFatally <;> rfl

/- Informal: case split on `is_created`; `InlinePanicAction.decide` resumes a created
child with its own failure cause and leaves an uncreated child suspended. -/
theorem inline_panic_action_refines (isCreated : Bool) :
    ∃ a, supervision.inline_panic_action.InlinePanicAction.decide isCreated = ok a ∧
      absInlinePanicAction a = Spec.inlinePanicAction isCreated := by
  cases isCreated <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on `is_failed_fatally` and `post_restart_ok`; `RestartHookPlan.evaluate`
matches `Spec.evaluateRestartHooks`. -/
theorem restart_hook_plan_refines (isFailedFatally postRestartOk : Bool) :
    ∃ p, supervision.restart_hook_plan.RestartHookPlan.evaluate isFailedFatally postRestartOk = ok p ∧
      absHookPlan p = Spec.evaluateRestartHooks isFailedFatally postRestartOk := by
  cases isFailedFatally <;> cases postRestartOk <;> exact ⟨_, rfl, rfl⟩

/- Informal: `fatal` is sticky (`isFailedFatally = true → next_fatal = true`),
`pre_restart` runs iff `isFailedFatally = false`. -/
theorem fatal_flag_sticky_and_skips_pre_restart (isFailedFatally postRestartOk : Bool) :
    ∃ p, supervision.restart_hook_plan.RestartHookPlan.evaluate isFailedFatally postRestartOk = ok p ∧
      (p.run_pre_restart = !isFailedFatally) ∧
      (isFailedFatally = true → p.next_fatal = true) := by
  cases isFailedFatally <;> cases postRestartOk <;> exact ⟨_, rfl, rfl, by simp⟩

/- Informal: when `post_restart` fails (`postRestartOk = false`), `next_fatal` becomes `true`,
a `PostRestart` failure is reported, and it wraps the original restart cause. -/
theorem failed_post_restart_wraps_original_cause (isFailedFatally : Bool) :
    ∃ p, supervision.restart_hook_plan.RestartHookPlan.evaluate isFailedFatally false = ok p ∧
      p.next_fatal = true ∧
      p.report_post_restart_failure = true ∧
      p.wraps_original_cause = true := by
  cases isFailedFatally <;> exact ⟨_, rfl, rfl, rfl, rfl⟩

end SupervisionDecision.Proofs
