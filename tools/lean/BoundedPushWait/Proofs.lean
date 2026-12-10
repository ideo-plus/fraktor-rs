import HeavyQueueGuard

/-! Pure push time-out configuration resolution and bounded-queue wait step
decision rules (#1512).

Source specification (Quint):
* `crates/fraktor-actor/specs/bounded_push_wait.qnt`:
  - `fromSignedNanos`
  - `resolvePushTimeout`
  - `immediateNeverBlocks`
  - `infiniteNeverTimesOut`
  - `enterWait` / `timeOut`

Rust counterparts:
* `crates/fraktor-actor-kernel/src/kernel/actor/dispatch_settings/push_timeout.rs`:
  - `PushTimeout::from_signed_nanos`
  - `PushTimeout::resolve`
* `crates/fraktor-actor-kernel/src/kernel/dispatch/push_wait_decision.rs`:
  - `PushWaitDecision::decide`

Informal argument:
* `fromSignedNanos` partitions signed nanosecond counts into negative (`infinite`),
  zero (`immediate`), and positive (`finite`).
* `resolve` prioritizes `bounded-capacity:N` (`isBoundedCapacityId = true`) as
  `immediate` over any configured explicit or default section, then `explicit`,
  then `defaultMailbox`, then the Pekko `reference.conf:694` default (`10s`).
* `decide` checks `capacity = 0` first (`giveUp`), then `hasRoom = true`
  (`retryNow`, even when `spent ≥ limit` or `immediate`, matching
  `LinkedBlockingQueue.offer`), then branches on `PushTimeout` and `hostCanWait`.
  Finite sleeps are clamped to `min (limit - spent) maxSleep`. -/

namespace BoundedPushWait

/-- Pure representation of `PushTimeout` in nanoseconds. -/
inductive PushTimeout where
  | immediate
  | finite (limitNanos : Nat)
  | infinite
  deriving DecidableEq, Repr

/-- Default `mailbox-push-timeout-time` from Pekko `reference.conf:694` (10s). -/
def defaultPushTimeout : PushTimeout :=
  .finite 10000000000

/-- Mirrors `PushTimeout::from_signed_nanos`. -/
def fromSignedNanos (nanos : Int) : PushTimeout :=
  if nanos < 0 then
    .infinite
  else if nanos = 0 then
    .immediate
  else
    .finite nanos.natAbs

/-- Mirrors `PushTimeout::resolve`. -/
def resolve (explicit defaultMailbox : Option PushTimeout) (isBoundedCapacityId : Bool) : PushTimeout :=
  if isBoundedCapacityId then
    .immediate
  else
    match explicit with
    | some t => t
    | none =>
      match defaultMailbox with
      | some t => t
      | none => defaultPushTimeout

/-- Mirrors `PushWaitDecision`. -/
inductive PushWaitDecision where
  | retryNow
  | sleep (nanos : Nat)
  | giveUp
  deriving DecidableEq, Repr

/-- Mirrors `PushWaitDecision::decide`. -/
def decide
    (capacity : Nat)
    (hasRoom : Bool)
    (timeout : PushTimeout)
    (spentNanos : Nat)
    (hostCanWait : Bool)
    (maxSleepNanos : Nat) : PushWaitDecision :=
  if capacity = 0 then
    .giveUp
  else if hasRoom then
    .retryNow
  else
    match timeout with
    | .immediate => .giveUp
    | .finite limit =>
      if spentNanos ≥ limit || !hostCanWait then
        .giveUp
      else
        .sleep (min (limit - spentNanos) maxSleepNanos)
    | .infinite =>
      if !hostCanWait then
        .giveUp
      else
        .sleep maxSleepNanos

/-- Negative nanosecond counts always interpret as `infinite` (`queue.put`). -/
theorem negative_nanos_is_infinite (n : Int) (h : n < 0) :
    fromSignedNanos n = .infinite := by
  simp [fromSignedNanos, h]

/-- Zero nanoseconds always interprets as `immediate` (`Duration.Zero`). -/
theorem zero_nanos_is_immediate :
    fromSignedNanos 0 = .immediate := by
  rfl

/-- Positive nanosecond counts interpret as `finite`. -/
theorem positive_nanos_is_finite (n : Int) (h : n > 0) :
    fromSignedNanos n = .finite n.natAbs := by
  have h1 : ¬ n < 0 := by omega
  have h2 : n ≠ 0 := by omega
  simp [fromSignedNanos, h1, h2]

/-- `bounded-capacity:N` always resolves to `immediate` regardless of section or default settings. -/
theorem bounded_capacity_id_always_immediate
    (explicit defaultMailbox : Option PushTimeout) :
    resolve explicit defaultMailbox true = .immediate := by
  rfl

/-- Without `bounded-capacity:N`, an explicit section setting wins over `default-mailbox`. -/
theorem explicit_setting_wins
    (t : PushTimeout) (defaultMailbox : Option PushTimeout) :
    resolve (some t) defaultMailbox false = t := by
  rfl

/-- Without explicit or `default-mailbox` settings, resolution falls back to 10s (`defaultPushTimeout`). -/
theorem unset_falls_back_to_default :
    resolve none none false = defaultPushTimeout := by
  rfl

/-- A queue of capacity zero always gives up without waiting. -/
theorem zero_capacity_always_gives_up
    (hasRoom : Bool) (timeout : PushTimeout) (spentNanos : Nat)
    (hostCanWait : Bool) (maxSleepNanos : Nat) :
    decide 0 hasRoom timeout spentNanos hostCanWait maxSleepNanos = .giveUp := by
  rfl

/-- When capacity > 0 and room is available, `decide` always returns `retryNow`
even if `spentNanos ≥ limit` or `timeout = immediate` (`LinkedBlockingQueue.offer`). -/
theorem room_precedes_timeout
    (capacity : Nat) (hCap : capacity ≠ 0) (timeout : PushTimeout)
    (spentNanos : Nat) (hostCanWait : Bool) (maxSleepNanos : Nat) :
    decide capacity true timeout spentNanos hostCanWait maxSleepNanos = .retryNow := by
  simp [decide, hCap]

/-- Corresponds to `immediateNeverBlocks` in `bounded_push_wait.qnt`:
an `immediate` timeout never sleeps when the queue is full. -/
theorem immediate_never_sleeps
    (capacity : Nat) (spentNanos : Nat) (hostCanWait : Bool) (maxSleepNanos : Nat) :
    decide capacity false .immediate spentNanos hostCanWait maxSleepNanos = .giveUp := by
  by_cases hCap : capacity = 0 <;> simp [decide, hCap]

/-- Corresponds to `infiniteNeverTimesOut` in `bounded_push_wait.qnt`:
when capacity > 0 and the host can wait, an `infinite` timeout never gives up
when full and sleeps for `maxSleepNanos`. -/
theorem infinite_never_gives_up_when_host_can_wait
    (capacity : Nat) (hCap : capacity ≠ 0) (spentNanos maxSleepNanos : Nat) :
    decide capacity false .infinite spentNanos true maxSleepNanos = .sleep maxSleepNanos := by
  simp [decide, hCap]

/-- On a `no_std` host without wait clock/signal (`hostCanWait = false`), a full
queue always gives up immediately for every `PushTimeout`. -/
theorem non_waiting_host_always_gives_up_when_full
    (capacity : Nat) (timeout : PushTimeout) (spentNanos maxSleepNanos : Nat) :
    decide capacity false timeout spentNanos false maxSleepNanos = .giveUp := by
  by_cases hCap : capacity = 0
  · simp [decide, hCap]
  · cases timeout <;> simp [decide, hCap]

/-- A finite timeout whose budget is exhausted (`spentNanos ≥ limit`) gives up when full. -/
theorem finite_expired_gives_up_when_full
    (capacity limit spentNanos maxSleepNanos : Nat) (hostCanWait : Bool)
    (hExpired : spentNanos ≥ limit) :
    decide capacity false (.finite limit) spentNanos hostCanWait maxSleepNanos = .giveUp := by
  by_cases hCap : capacity = 0
  · simp [decide, hCap]
  · simp [decide, hCap, hExpired]

/-- When a finite timeout has remaining budget (`spentNanos < limit`) on a waiting
host, the chosen sleep duration is bounded by both `limit - spentNanos` and `maxSleepNanos`. -/
theorem finite_sleep_clamped_by_remaining_and_cap
    (capacity limit spentNanos maxSleepNanos : Nat)
    (hCap : capacity ≠ 0) (hLeft : spentNanos < limit) :
    ∃ sleep,
      decide capacity false (.finite limit) spentNanos true maxSleepNanos = .sleep sleep ∧
      sleep ≤ limit - spentNanos ∧
      sleep ≤ maxSleepNanos := by
  have hNotGe : ¬ limit ≤ spentNanos := by omega
  refine ⟨min (limit - spentNanos) maxSleepNanos, ?_, Nat.min_le_left _ _, Nat.min_le_right _ _⟩
  simp [decide, hCap, hNotGe]

end BoundedPushWait
