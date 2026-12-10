import HeavyQueueGuard
import TypedLogLevel.Generated

/-! Proofs of pure typed log level ordering, classic-level conversion,
stream-level enablement, `LoggingTestKit` level matching, and cause retention
in `crates/fraktor-actor-typed/src/logging/log_level.rs` (#1719).

Source of specification (Pekko v2.0.0 `LoggingTestKit.scala`,
`LoggingTestKitImpl.scala`, `Logging.scala`, and
`crates/fraktor-actor-typed/specs/actor_context_log_real_system.qnt`):
* `rank`: strictly orders `Error < Warn < Info < Debug < Trace` and is injective.
* `from_classic_code` / `to_classic_code`: lossless bijection on the 4 classic
  levels (`1..=4`); `0` (`Off`) and out-of-range codes map to `none`; `Trace`
  has no classic counterpart (`to_classic_code Trace = ok none`).
* `is_enabled_for_classic_level_code`:
  - `Off` (`0`) and invalid codes (`> 4`) disable every level.
  - `Debug` (`4`) enables every level including `Trace`.
  - `Info` (`3`) disables `Debug` and `Trace`, enabling `Error`, `Warn`, `Info`.
  - `Trace` is enabled iff `stream_level_code = 4`.
* `matches_filter`:
  - `none` matches every level.
  - `some expected` matches iff `self = expected` (in particular, `some Trace`
    matches `Trace` and rejects `Error`, `Warn`, `Info`, `Debug`).
* `keeps_cause`: `Error`, `Warn`, and `Trace` retain causes; `Info` and `Debug`
  drop them. -/

namespace TypedLogLevel.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed
open logging.log_level

/-! ### 1. `rank` ordering and injectivity -/

theorem rank_strict_order :
    ∃ rE rW rI rD rT,
      LogLevel.rank .Error = ok rE ∧
      LogLevel.rank .Warn = ok rW ∧
      LogLevel.rank .Info = ok rI ∧
      LogLevel.rank .Debug = ok rD ∧
      LogLevel.rank .Trace = ok rT ∧
      rE.val < rW.val ∧ rW.val < rI.val ∧ rI.val < rD.val ∧ rD.val < rT.val := by
  refine ⟨1#u8, 2#u8, 3#u8, 4#u8, 5#u8, rfl, rfl, rfl, rfl, rfl, ?_, ?_, ?_, ?_⟩ <;> decide

theorem rank_injective (a b : LogLevel) (r : Std.U8)
    (ha : LogLevel.rank a = ok r) (hb : LogLevel.rank b = ok r) :
    a = b := by
  cases a <;> cases b <;> simp [LogLevel.rank] at ha hb <;> subst ha <;> try rfl
  all_goals contradiction

/-! ### 2. Classic 4-level conversion (`from_classic_code` / `to_classic_code`) -/

theorem classic_code_round_trip (lvl : LogLevel) (code : Std.U8)
    (h : LogLevel.to_classic_code lvl = ok (some code)) :
    LogLevel.from_classic_code code = ok (some lvl) := by
  cases lvl <;> simp [LogLevel.to_classic_code] at h
  all_goals (subst h; rfl)

theorem from_classic_code_off_is_none :
    LogLevel.from_classic_code 0#u8 = ok none := by
  rfl

theorem trace_has_no_classic_level :
    LogLevel.to_classic_code .Trace = ok none := by
  rfl

/-! ### 3. Stream-level enablement (`is_enabled_for_classic_level_code`) -/

theorem off_disables_all_levels (lvl : LogLevel) :
    LogLevel.is_enabled_for_classic_level_code lvl 0#u8 = ok false := by
  cases lvl <;> rfl

theorem debug_stream_enables_all_levels (lvl : LogLevel) :
    LogLevel.is_enabled_for_classic_level_code lvl 4#u8 = ok true := by
  cases lvl <;> rfl

theorem info_stream_disables_debug_and_trace :
    LogLevel.is_enabled_for_classic_level_code .Debug 3#u8 = ok false ∧
    LogLevel.is_enabled_for_classic_level_code .Trace 3#u8 = ok false := by
  exact ⟨rfl, rfl⟩

theorem trace_enabled_iff_debug_stream (code : Std.U8) :
    LogLevel.is_enabled_for_classic_level_code .Trace code = ok (code == 4#u8) := by
  unfold LogLevel.is_enabled_for_classic_level_code
  by_cases h0 : code = 0#u8
  · subst h0; rfl
  · by_cases h4 : code > 4#u8
    · have hNe : (code == 4#u8) = false := by
        have hGt : 4 < code.val := h4
        simp [beq_eq_false_iff_ne]
        intro hEq
        omega
      simp [h0, h4, hNe]
    · by_cases hEq4 : code = 4#u8
      · subst hEq4; simp [h0]
      · have hLt4 : ¬ (code >= 4#u8) := by
          intro hGe
          have h1 : 4 ≤ code.val := hGe
          have h2 : ¬ (4 < code.val) := h4
          have hVal : code.val = 4 := by omega
          apply hEq4
          exact UScalar.eq_of_val_eq hVal
        have hNe : (code == 4#u8) = false := by
          simp [beq_eq_false_iff_ne, hEq4]
        simp [h0, h4, hLt4, hNe]

/-! ### 4. `LoggingTestKit` level matching (`matches_filter`) -/

theorem matches_filter_none_accepts_all (lvl : LogLevel) :
    LogLevel.matches_filter lvl none = ok true := by
  cases lvl <;> rfl

theorem matches_filter_exact (lvl expected : LogLevel) :
    LogLevel.matches_filter lvl (some expected) = ok true ↔ lvl = expected := by
  cases lvl <;> cases expected <;> simp [LogLevel.matches_filter, LogLevel.rank]

theorem trace_filter_matches_only_trace (lvl : LogLevel) :
    LogLevel.matches_filter lvl (some .Trace) = ok true ↔ lvl = .Trace := by
  cases lvl <;> simp [LogLevel.matches_filter, LogLevel.rank]

/-! ### 5. Cause retention (`keeps_cause`) -/

theorem keeps_cause_spec :
    LogLevel.keeps_cause .Error = ok true ∧
    LogLevel.keeps_cause .Warn = ok true ∧
    LogLevel.keeps_cause .Info = ok false ∧
    LogLevel.keeps_cause .Debug = ok false ∧
    LogLevel.keeps_cause .Trace = ok true := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-! ### 6. Negative-control refutations -/

theorem trace_filter_rejects_debug :
    LogLevel.matches_filter .Debug (some .Trace) ≠ ok true := by
  simp [LogLevel.matches_filter, LogLevel.rank]

theorem debug_filter_rejects_trace :
    LogLevel.matches_filter .Trace (some .Debug) ≠ ok true := by
  simp [LogLevel.matches_filter, LogLevel.rank]

end TypedLogLevel.Proofs
