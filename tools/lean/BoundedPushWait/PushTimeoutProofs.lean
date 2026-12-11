import HeavyQueueGuard
import BoundedPushWait.Funs

open Aeneas Aeneas.Std Result
open fraktor_actor_kernel_domain.dispatch.push_timeout (PushTimeout)

/-! The `fromSignedNanos` and `resolvePushTimeout` rules in
`crates/fraktor-actor/specs/bounded_push_wait.qnt`, proved for the extracted Rust methods.
The sign selects the timeout, and a positive count becomes the same number of
nanoseconds in a finite duration. A bounded-capacity ID overrides both settings.
Otherwise resolution checks the explicit setting, then the default mailbox, then
the 10-second fallback. -/

namespace BoundedPushWait

theorem negative_nanos_is_infinite (nanos : I64) (negative : nanos.val < 0) :
    PushTimeout.from_signed_nanos nanos = ok .Infinite := by
  simp [PushTimeout.from_signed_nanos, negative]

theorem zero_nanos_is_immediate :
    PushTimeout.from_signed_nanos 0#i64 = ok .Immediate := by
  rfl

theorem positive_nanos_is_finite (nanos : I64) (positive : 0 < nanos.val) :
    ∃ duration : core.time.Duration,
      PushTimeout.from_signed_nanos nanos = ok (.Finite duration) ∧
      duration.toNanos = nanos.val.natAbs := by
  unfold PushTimeout.from_signed_nanos
  simp [show ¬ nanos.val < 0 by scalar_tac, show nanos ≠ 0#i64 by scalar_tac]
  simp [core.num.I64.unsigned_abs, core.time.Duration.from_nanos,
    core.time.Duration.toNanos, Nat.div_add_mod']

theorem bounded_capacity_id_always_immediate (explicit defaultMailbox : Option PushTimeout) :
    PushTimeout.resolve explicit defaultMailbox true = ok .Immediate := by
  rfl

theorem explicit_setting_wins (timeout : PushTimeout) (defaultMailbox : Option PushTimeout) :
    PushTimeout.resolve (some timeout) defaultMailbox false = ok timeout := by
  rfl

theorem unset_falls_back_to_default :
    PushTimeout.resolve none none false = ok (.Finite ⟨10#u64, 0#u32, by decide⟩) := by
  change PushTimeout.DEFAULT = _
  simp [PushTimeout.DEFAULT, core.time.Duration.from_secs]

end BoundedPushWait
