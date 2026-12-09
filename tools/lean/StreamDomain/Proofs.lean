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
abbrev CancellationStrategyKind := lifecycle.cancellation_strategy_kind.CancellationStrategyKind
abbrev CancelCauseKind := lifecycle.cancel_cause_kind.CancelCauseKind
abbrev StageOutcome := lifecycle.stage_outcome.StageOutcome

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

end StreamDomain.Proofs
