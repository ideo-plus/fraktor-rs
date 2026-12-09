import HeavyQueueGuard
/-
Proofs about `fraktor-stream-kernel-domain` (#1884) against the Stage 1A Quint specifications:

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `pull_in_requires_open_in_ready` | `crates/fraktor-stream-kernel/specs/port_protocol.qnt` | `pullIn` precondition, `atMostOneActivePhase` |
| `push_requires_out_ready` | `crates/fraktor-stream-kernel/specs/port_protocol.qnt` | `pushOut` precondition, `noPushWithoutPull` |
| `decode_never_push_after_cancel` | `crates/fraktor-stream-kernel/specs/port_protocol.qnt` | `deliverPush` / `deliverCancel`, `noPushDeliveredAfterCancel` |
| `decode_push_before_close` | `crates/fraktor-stream-kernel/specs/port_protocol.qnt` | `deliverPush` / `deliverCompleteOrFail`, `pendingPushDeliveredBeforeClose` |
| `fail_sets_out_closed` | `crates/fraktor-stream-kernel/specs/port_protocol.qnt` | `failOut`, `failedFlagRequiresOutClosed` |
| `non_positive_request_rejected` | `crates/fraktor-stream-kernel/specs/boundary_demand.qnt` | `outRequestNonPositive`, `outputNonPositiveRequestFailsAndCancels` |
| `saturating_demand_bounds` | `crates/fraktor-stream-kernel/specs/boundary_demand.qnt` | `outRequestAny`, `outputDemandWithinBounds` |
| `consume_demand_decrements_positive` | `crates/fraktor-stream-kernel/specs/boundary_demand.qnt` | `outDeliverNext`, `outputNoDeliveryWithoutDemand` |
| `consume_demand_zero_is_none` | `crates/fraktor-stream-kernel/specs/boundary_demand.qnt` | `outDeliverNext`, `outputNoDeliveryWithoutDemand` |
| `batch_size_bounds` | `crates/fraktor-stream-kernel/specs/boundary_demand.qnt` | `BATCH_SIZE` / `inDequeueToStage`, `inputRequestedMatchesBufferBudget` |
| `on_next_preserves_budget` | `crates/fraktor-stream-kernel/specs/boundary_demand.qnt` | `inReceiveNext`, `inputBufferNeverOverruns` |
| `not_completed_while_keep_going` | `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt` | `finalizeStageAction`, `noFinalizationWhilePortsOpenOrKeepGoing` |
| `disable_keep_going_triggers_only_when_was_set` | `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt` | `disableKeepGoing`, `noFinalizationWhilePortsOpenOrKeepGoing` |
| `complete_strategy_never_fails` | `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt` | `resolveCancellationStrategy`, `cancellationStrategyMatchesPekko` |
| `fail_strategy_always_fails` | `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt` | `resolveCancellationStrategy`, `cancellationStrategyMatchesPekko` |
| `propagate_failure_distinguishes_normal_cancel` | `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt` | `resolveCancellationStrategy`, `cancellationStrategyMatchesPekko` |
| `complete_aborts_chased_push` | `crates/fraktor-stream-kernel/specs/port_protocol.qnt` | `completeOutWithChase`, `chasedTerminalAlwaysReenqueued` |
| `fail_aborts_chased_push` | `crates/fraktor-stream-kernel/specs/port_protocol.qnt` | `failOutWithChase`, `chasedTerminalAlwaysReenqueued` |
| `cancel_aborts_chased_pull` | `crates/fraktor-stream-kernel/specs/port_protocol.qnt` | `cancelInWithChase`, `chasedTerminalAlwaysReenqueued` |
| `consume_never_exceeds_limit` | `crates/fraktor-stream-kernel/specs/graph_interpreter.qnt` | `executeOneQueued`, `boundedEventExecution` |
| `chase_budget_bounded_by_both` | `crates/fraktor-stream-kernel/specs/graph_interpreter.qnt` | `executeOneQueued`, `boundedChasing` |
| `fuzzing_zero_chase_never_consumes` | `crates/fraktor-stream-kernel/specs/graph_interpreter.qnt` | `chasePushStep` / `chasePullStep`, `boundedChasing` |
| `complete_defers_while_emitting` | `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt` | `completeStageWhileEmitting`, `emittingDefersCompletion` |
| `flush_closes_when_deferred` | `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt` | `flushPendingEmit`, `emittingDefersCompletion` |
| `fail_aborts_emitting` | `crates/fraktor-stream-kernel/specs/stage_lifecycle.qnt` | `failStageWhileEmitting`, `emittingAbortedOnFail` |
| `resume_keeps_stage_open` | `crates/fraktor-stream-kernel/specs/graph_interpreter.qnt` | `superviseResume`, `supervisionDirectiveConsistent` |
| `restart_resets_and_keeps_open` | `crates/fraktor-stream-kernel/specs/graph_interpreter.qnt` | `superviseRestart`, `supervisionDirectiveConsistent` |
| `stop_fails_stage` | `crates/fraktor-stream-kernel/specs/graph_interpreter.qnt` | `superviseStop`, `supervisionDirectiveConsistent` |
-/
import StreamDomain.Types
import StreamDomain.Funs

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

abbrev PortState := port.port_state.PortState
abbrev PortPhase := port.port_phase.PortPhase
abbrev PortEvent := port.port_event.PortEvent
abbrev PortTransition := port.port_transition.PortTransition
abbrev PortProtocolError := port.port_protocol_error.PortProtocolError
abbrev BoundaryDemand := boundary.boundary_demand.BoundaryDemand
abbrev BoundaryDemandError := boundary.boundary_demand_error.BoundaryDemandError
abbrev InputBufferConfig := boundary.input_buffer_config.InputBufferConfig
abbrev InputBufferBudget := boundary.input_buffer_budget.InputBufferBudget
abbrev ShutdownCounter := lifecycle.shutdown_counter.ShutdownCounter
abbrev EmittingLifecycleState := lifecycle.emitting_lifecycle_state.EmittingLifecycleState
abbrev CancellationStrategyKind := lifecycle.cancellation_strategy_kind.CancellationStrategyKind
abbrev CancelCauseKind := lifecycle.cancel_cause_kind.CancelCauseKind
abbrev StageOutcome := lifecycle.stage_outcome.StageOutcome
abbrev PortChaseState := port.port_chase_state.PortChaseState
abbrev PortChaseTransition := port.port_chase_transition.PortChaseTransition
abbrev EventBudget := interpreter.event_budget.EventBudget
abbrev ChaseBudget := interpreter.chase_budget.ChaseBudget
abbrev SupervisionDirective := supervision.supervision_directive.SupervisionDirective
abbrev SupervisionOutcome := supervision.supervision_outcome.SupervisionOutcome

-- ============================================================================
-- 1. Port protocol (`port_protocol.qnt`)
-- ============================================================================

/- Informal: case split on `s.phase` and boolean flags; `pull_in` returns `Ok`
only when `in_closed = false` and `phase = InReady`, moving to `Pulling`. -/
theorem pull_in_requires_open_in_ready (s : PortState) (tr : PortTransition)
    (h : port.port_state.PortState.pull_in s = ok (.Ok tr)) :
    s.in_closed = false ∧ s.phase = .InReady ∧ tr.state.phase = .Pulling := by
  cases s with | mk ph ic oc inf =>
  cases ph <;> cases ic <;> cases oc <;> cases inf <;>
    simp [port.port_state.PortState.pull_in,
      core.cmp.PartialEq.ne.trait_default,
      core.cmp.PartialEq.ne.default,
      port.port_phase.PortPhase.Insts.CoreCmpPartialEqPortPhase.eq,
      port.port_phase.PortPhase.read_discriminant] at h
  all_goals (subst h; exact ⟨rfl, rfl, rfl⟩)

/- Informal: case split on all 32 combinations of `PortState`; `push_out` returns `Ok`
only when `out_closed = false` and `phase = OutReady`. -/
theorem push_requires_out_ready (s : PortState) (tr : PortTransition)
    (h : port.port_state.PortState.push_out s = ok (.Ok tr)) :
    s.phase = .OutReady ∧ s.out_closed = false := by
  cases s with | mk ph ic oc inf =>
  cases ph <;> cases ic <;> cases oc <;> cases inf <;>
    simp [port.port_state.PortState.push_out,
      core.cmp.PartialEq.ne.trait_default,
      core.cmp.PartialEq.ne.default,
      port.port_phase.PortPhase.Insts.CoreCmpPartialEqPortPhase.eq,
      port.port_phase.PortPhase.read_discriminant] at h
  all_goals exact ⟨rfl, rfl⟩

/- Informal: case split on `PortState` with `in_closed = true`; `decode_event`
returns only `Cancel` or `NoEvent`, never `Push` or `PushThenClose`. -/
theorem decode_never_push_after_cancel (s : PortState) (hic : s.in_closed = true) :
    port.port_state.PortState.decode_event s ≠ ok .Push ∧
    port.port_state.PortState.decode_event s ≠ ok .PushThenClose := by
  cases s with | mk ph ic oc inf =>
  subst hic
  cases ph <;> cases oc <;> cases inf <;>
    simp [port.port_state.PortState.decode_event,
      port.port_phase.PortPhase.Insts.CoreCmpPartialEqPortPhase.eq]

/- Informal: when `out_closed = true`, `phase = Pushing`, and `in_closed = false`,
`decode_event` evaluates directly to `PushThenClose`. -/
theorem decode_push_before_close (s : PortState)
    (hoc : s.out_closed = true) (hph : s.phase = .Pushing) (hic : s.in_closed = false) :
    port.port_state.PortState.decode_event s = ok .PushThenClose := by
  cases s with | mk ph ic oc inf =>
  subst hoc; subst hph; subst hic
  cases inf <;>
    simp [port.port_state.PortState.decode_event,
      port.port_phase.PortPhase.Insts.CoreCmpPartialEqPortPhase.eq]

/- Informal: `fail_out` always sets `out_closed = true` on all 32 states. -/
theorem fail_sets_out_closed (s : PortState) (tr : PortTransition)
    (h : port.port_state.PortState.fail_out s = ok tr) :
    tr.state.out_closed = true := by
  cases s with | mk ph ic oc inf =>
  cases ph <;> cases ic <;> cases oc <;> cases inf <;>
    simp [port.port_state.PortState.fail_out] at h
  all_goals (subst h; rfl)

-- ============================================================================
-- 2. Boundary demand and input buffer (`boundary_demand.qnt`)
-- ============================================================================

/- Informal: when `elements < 1`, `add_saturating` returns `Err NonPositiveRequest`. -/
theorem non_positive_request_rejected (d : BoundaryDemand) (elements : I64)
    (h : elements.val < 1) :
    boundary.boundary_demand.BoundaryDemand.add_saturating d elements =
      ok (.Err .NonPositiveRequest) := by
  unfold boundary.boundary_demand.BoundaryDemand.add_saturating
  have hlt : elements < 1#i64 := by scalar_tac
  simp [hlt]

/- Informal: when `0 ≤ d.remaining` and `1 ≤ elements`, `add_saturating` succeeds
without overflow and returns `Ok next` with `d.remaining ≤ next.remaining ≤ I64.max`. -/
theorem saturating_demand_bounds (d : BoundaryDemand) (elements : I64)
    (hd : 0 ≤ d.remaining.val) (he : 1 ≤ elements.val) :
    boundary.boundary_demand.BoundaryDemand.add_saturating d elements ⦃ r =>
      match r with
      | .Ok next => d.remaining.val ≤ next.remaining.val ∧ next.remaining.val ≤ I64.max
      | .Err _ => False ⦄ := by
  unfold boundary.boundary_demand.BoundaryDemand.add_saturating
  have hnotlt : ¬ (elements < 1#i64) := by scalar_tac
  have hm : (core.num.I64.MAX).val = I64.max := by
    simp [core.num.I64.MAX, I64.max_eq]; decide
  simp only [hnotlt, ↓reduceIte]
  step as ⟨ diff, hdiff ⟩
  split
  · simp only [WP.spec_ok]
    constructor <;> scalar_tac
  · step as ⟨ sum, hsum ⟩
    constructor <;> scalar_tac

/- Informal: when `d.remaining > 0`, `consume_one` returns `some next` with `next.remaining = d.remaining - 1`. -/
theorem consume_demand_decrements_positive (d : BoundaryDemand) (hd : 0 < d.remaining.val) :
    boundary.boundary_demand.BoundaryDemand.consume_one d ⦃ r =>
      match r with
      | some next => next.remaining.val = d.remaining.val - 1
      | none => False ⦄ := by
  unfold boundary.boundary_demand.BoundaryDemand.consume_one
  have hgt : d.remaining > 0#i64 := by scalar_tac
  simp only [hgt, ↓reduceIte]
  step as ⟨ dec, hdec ⟩
  scalar_tac

/- Informal: when `d.remaining ≤ 0`, `consume_one` returns `none`. -/
theorem consume_demand_zero_is_none (d : BoundaryDemand) (hd : d.remaining.val ≤ 0) :
    boundary.boundary_demand.BoundaryDemand.consume_one d = ok none := by
  unfold boundary.boundary_demand.BoundaryDemand.consume_one
  have hnotgt : ¬ (d.remaining > 0#i64) := by scalar_tac
  simp [hnotgt]

/- Informal: for any `size > 0`, `request_batch_size size` is in `[1, size]`. -/
theorem batch_size_bounds (size : U32) (hpos : 0 < size.val) :
    boundary.input_buffer_config.InputBufferConfig.request_batch_size size ⦃ b =>
      1 ≤ b.val ∧ b.val ≤ size.val ⦄ := by
  unfold boundary.input_buffer_config.InputBufferConfig.request_batch_size
  step as ⟨ half, hhalf ⟩
  split
  · simp only [WP.spec_ok]
    constructor <;> scalar_tac
  · simp only [WP.spec_ok]
    constructor <;> scalar_tac

/- Informal: `on_next` preserves `buffered + in_flight ≤ capacity` because it increments
`buffered` by 1 and decrements `in_flight` by 1. -/
theorem on_next_preserves_budget (b : InputBufferBudget)
    (hinv : b.buffered.val + b.in_flight.val ≤ b.capacity.val) :
    boundary.input_buffer_budget.InputBufferBudget.on_next b ⦃ res =>
      match res with
      | some next => next.buffered.val + next.in_flight.val ≤ next.capacity.val
      | none => True ⦄ := by
  unfold boundary.input_buffer_budget.InputBufferBudget.on_next
  split
  · simp only [WP.spec_ok]
  · split
    · simp only [WP.spec_ok]
    · split
      · simp only [WP.spec_ok]
      · step as ⟨ b1, hb1 ⟩
        step as ⟨ inf1, hinf1 ⟩
        scalar_tac

-- ============================================================================
-- 3. Stage shutdown counter and cancellation strategy (`stage_lifecycle.qnt`)
-- ============================================================================

/- Informal: when `keep_going = true`, `is_completed` is `false`. -/
theorem not_completed_while_keep_going (c : ShutdownCounter) (hkg : c.keep_going = true) :
    lifecycle.shutdown_counter.ShutdownCounter.is_completed c = ok false := by
  cases c with | mk ap kg =>
  subst hkg
  unfold lifecycle.shutdown_counter.ShutdownCounter.is_completed
  by_cases h0 : ap = 0#u32 <;> simp [h0]

/- Informal: `set_keep_going false` on a counter where `keep_going = false`
leaves the counter unchanged and does not trigger finalization (`GraphInterpreter.scala:849-856`). -/
theorem disable_keep_going_triggers_only_when_was_set (c : ShutdownCounter)
    (hkg : c.keep_going = false) :
    lifecycle.shutdown_counter.ShutdownCounter.set_keep_going c false = ok (c, false) := by
  cases c with | mk ap kg =>
  subst hkg
  rfl

/- Informal: `CompleteStage` always resolves to `Complete`. -/
theorem complete_strategy_never_fails (cause : CancelCauseKind) :
    lifecycle.cancellation_strategy_kind.CancellationStrategyKind.resolve .CompleteStage cause =
      ok .Complete := by
  rfl

/- Informal: `FailStage` always resolves to `Fail`. -/
theorem fail_strategy_always_fails (cause : CancelCauseKind) :
    lifecycle.cancellation_strategy_kind.CancellationStrategyKind.resolve .FailStage cause =
      ok .Fail := by
  rfl

/- Informal: `PropagateFailure` maps normal cancel causes to `Complete` and `Failure` to `Fail`. -/
theorem propagate_failure_distinguishes_normal_cancel :
    lifecycle.cancellation_strategy_kind.CancellationStrategyKind.resolve .PropagateFailure .NoMoreElementsNeeded = ok .Complete ∧
    lifecycle.cancellation_strategy_kind.CancellationStrategyKind.resolve .PropagateFailure .StageWasCompleted = ok .Complete ∧
    lifecycle.cancellation_strategy_kind.CancellationStrategyKind.resolve .PropagateFailure .Failure = ok .Fail := by
  exact ⟨rfl, rfl, rfl⟩

-- ============================================================================
-- 4. Stage 2 port chasing (`port_protocol.qnt`, #1886)
-- ============================================================================

/- Informal: completing an outlet while `chased_push = true` always aborts chasing
and requests ordinary queue re-enqueue (`GraphInterpreter.scala:890-892`). -/
theorem complete_aborts_chased_push (s : PortChaseState) (tr : PortChaseTransition)
    (hcp : s.chased_push = true)
    (h : port.port_chase_state.PortChaseState.complete_out_with_chase s = ok tr) :
    tr.state.chased_push = false ∧ tr.enqueue = true := by
  cases s with | mk p cp cl =>
  subst hcp
  cases p with | mk ph ic oc inf =>
  cases ph <;> cases ic <;> cases oc <;> cases inf <;>
    simp [port.port_chase_state.PortChaseState.complete_out_with_chase,
      port.port_state.PortState.complete_out] at h
  all_goals (subst h; exact ⟨rfl, rfl⟩)

/- Informal: failing an outlet while `chased_push = true` and `in_closed = false`
always aborts chasing, re-enqueues, and marks `out_closed = true` and `in_failed = true`
(`GraphInterpreter.scala:900-917`). -/
theorem fail_aborts_chased_push (s : PortChaseState) (tr : PortChaseTransition)
    (hcp : s.chased_push = true) (hic : s.port.in_closed = false) (hoc : s.port.out_closed = false)
    (h : port.port_chase_state.PortChaseState.fail_out_with_chase s = ok tr) :
    tr.state.chased_push = false ∧ tr.enqueue = true ∧
      tr.state.port.out_closed = true ∧ tr.state.port.in_failed = true := by
  cases s with | mk p cp cl =>
  cases p with | mk ph ic oc inf =>
  simp at hcp hic hoc
  subst hcp; subst hic; subst hoc
  cases ph <;> cases inf <;>
    simp [port.port_chase_state.PortChaseState.fail_out_with_chase,
      port.port_state.PortState.fail_out] at h
  all_goals (subst h; exact ⟨rfl, rfl, rfl, rfl⟩)

/- Informal: canceling an inlet while `chased_pull = true` and `out_closed = false`
always aborts chasing, re-enqueues, and marks `in_closed = true`
(`GraphInterpreter.scala:920-935`). -/
theorem cancel_aborts_chased_pull (s : PortChaseState) (tr : PortChaseTransition)
    (hcl : s.chased_pull = true) (hoc : s.port.out_closed = false)
    (h : port.port_chase_state.PortChaseState.cancel_in_with_chase s = ok tr) :
    tr.state.chased_pull = false ∧ tr.enqueue = true ∧ tr.state.port.in_closed = true := by
  cases s with | mk p cp cl =>
  cases p with | mk ph ic oc inf =>
  simp at hcl hoc
  subst hcl; subst hoc
  cases ph <;> cases ic <;> cases inf <;>
    simp [port.port_chase_state.PortChaseState.cancel_in_with_chase,
      port.port_state.PortState.cancel_in] at h
  all_goals (subst h; exact ⟨rfl, rfl, rfl⟩)

-- ============================================================================
-- 5. Stage 2 eventLimit and ChaseLimit budgets (`graph_interpreter.qnt`, #1886)
-- ============================================================================

/- Informal: `consume_one` succeeds only when `processed < limit` and preserves
`next.processed ≤ next.limit`. -/
theorem consume_never_exceeds_limit (b : EventBudget) :
    interpreter.event_budget.EventBudget.consume_one b ⦃ r =>
      match r with
      | some next => next.processed.val ≤ next.limit.val
      | none => True ⦄ := by
  unfold interpreter.event_budget.EventBudget.consume_one
  split
  · step as ⟨ inc, hinc ⟩
    scalar_tac
  · simp only [WP.spec_ok]

/- Informal: `ChaseBudget.new` initializes `remaining` to `min(chase_limit, events_remaining)`,
so `remaining ≤ chase_limit` and `remaining ≤ events_remaining`. -/
theorem chase_budget_bounded_by_both (chase_limit events_remaining : U32) :
    interpreter.chase_budget.ChaseBudget.new chase_limit events_remaining ⦃ b =>
      b.remaining.val ≤ chase_limit.val ∧ b.remaining.val ≤ events_remaining.val ⦄ := by
  unfold interpreter.chase_budget.ChaseBudget.new
  split
  · simp only [WP.spec_ok]
    constructor <;> scalar_tac
  · simp only [WP.spec_ok]
    constructor <;> scalar_tac

/- Informal: when `chase_limit = 0` (fuzzing mode), `try_consume` always returns `none`. -/
theorem fuzzing_zero_chase_never_consumes (events_remaining : U32) :
    (do
      let b ← interpreter.chase_budget.ChaseBudget.new 0#u32 events_remaining
      interpreter.chase_budget.ChaseBudget.try_consume b) = ok none := by
  unfold interpreter.chase_budget.ChaseBudget.new
  have hle : 0#u32 ≤ events_remaining := by scalar_tac
  simp [hle, interpreter.chase_budget.ChaseBudget.try_consume]

-- ============================================================================
-- 6. Stage 2 EmittingCompletion lifecycle (`stage_lifecycle.qnt`, #1886)
-- ============================================================================

/- Informal: `on_complete_stage` while `pending_emit = true` defers output closure. -/
theorem complete_defers_while_emitting (s : EmittingLifecycleState) (hpe : s.pending_emit = true) :
    lifecycle.emitting_lifecycle_state.EmittingLifecycleState.on_complete_stage s =
      ok { pending_emit := true, deferred_complete := true, out_closed := false, out_failed := s.out_failed } := by
  cases s with | mk pe dc oc of_ =>
  simp at hpe; subst hpe
  rfl

/- Informal: `on_flush_emit` when both `pending_emit = true` and `deferred_complete = true`
clears pending emission and closes the outlet. -/
theorem flush_closes_when_deferred (s : EmittingLifecycleState)
    (hpe : s.pending_emit = true) (hdc : s.deferred_complete = true) :
    lifecycle.emitting_lifecycle_state.EmittingLifecycleState.on_flush_emit s =
      ok { pending_emit := false, deferred_complete := false, out_closed := true, out_failed := s.out_failed } := by
  cases s with | mk pe dc oc of_ =>
  simp at hpe hdc; subst hpe; subst hdc
  rfl

/- Informal: `on_fail_stage` always aborts pending emission and closes the outlet as failed
when it was not yet closed. -/
theorem fail_aborts_emitting (s : EmittingLifecycleState) (hoc : s.out_closed = false) :
    lifecycle.emitting_lifecycle_state.EmittingLifecycleState.on_fail_stage s =
      ok { pending_emit := false, deferred_complete := false, out_closed := true, out_failed := true } := by
  cases s with | mk pe dc oc of_ =>
  simp at hoc; subst hoc
  rfl

-- ============================================================================
-- 7. Stage 2 supervision outcome resolution (`graph_interpreter.qnt`, #1886)
-- ============================================================================

/- Informal: `Resume` resolves to `DropAndPull`, `Restart` to `ResetAndPull`, `Stop` to `FailStage`. -/
theorem resume_keeps_stage_open :
    supervision.supervision_outcome.SupervisionOutcome.resolve .Resume = ok .DropAndPull := rfl

theorem restart_resets_and_keeps_open :
    supervision.supervision_outcome.SupervisionOutcome.resolve .Restart = ok .ResetAndPull := rfl

theorem stop_fails_stage :
    supervision.supervision_outcome.SupervisionOutcome.resolve .Stop = ok .FailStage := rfl

end StreamDomain.Proofs
