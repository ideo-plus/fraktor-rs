import HeavyQueueGuard
import Aeneas
import MailboxRouting.Generated
import MailboxRouting.Spec

/-
Proofs connecting the Aeneas-extracted Rust domain model
(`crates/fraktor-actor-kernel-domain/src/mailbox/`) to the Quint specifications:

1. `crates/fraktor-actor/specs/closed_mailbox_routing.qnt`
   - Invariants: `closedWatchAnswered`, `resentStopSuppressed`
   - Transitions: `stopChild`, `watchClosed`, `stopClosed`
2. `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt`
   - Invariants: `rejectedOnSender`, `eachTellAccountedFor`
   - Transitions: `tellAccepted`, `tellOverflow`, `tellStopped`

Proof strategy:
- Bitwise status-word proofs use `BitVec` algebra (no `omega`, no `bv_decide`)
  to keep axioms strictly within `{propext, Classical.choice, Quot.sound}`.
- Routing table proofs unfold the extracted Rust `decide` functions and split on
  the enum/boolean inputs to prove exact refinement against `Spec`.
- State-machine preservation proofs establish that each of the 6 Quint
  transitions preserves the 4 Quint invariants and matches the Rust routing
  decisions.
-/

namespace MailboxRouting.Proofs

open Aeneas Aeneas.Std Result WP
open fraktor_actor_kernel_domain.mailbox.mailbox_status_word
open fraktor_actor_kernel_domain.mailbox.closed_system_message_kind
open fraktor_actor_kernel_domain.mailbox.closed_system_route
open fraktor_actor_kernel_domain.mailbox.normal_offer_route
open MailboxRouting.Spec

/-! ## Abstraction maps between extracted Rust types and `Spec` -/

def toSystemKindSpec : ClosedSystemMessageKind → SystemKindSpec
  | .Watch => .watch
  | .Unwatch => .unwatch
  | .DeathWatchNotification => .deathWatchNotification
  | .Terminate => .terminate
  | .Other => .other

def toClosedRouteSpec : ClosedSystemRoute → ClosedRouteSpec
  | .ReplyDeathWatchNotification ec at_ => .replyDwn ec at_
  | .Drop => .drop
  | .PublishTerminatedAsSuppressed => .publishTerminatedAsSuppressed
  | .PublishSuppressedDeadLetter => .publishSuppressedDeadLetter
  | .PublishDeadLetter => .publishDeadLetter

def toNormalOfferSpec : NormalOfferRoute → NormalOfferSpec
  | .Accept => .accept
  | .DeadLetterOverflow onSender => .deadLetterOverflow onSender
  | .DeadLetterClosed onSender => .deadLetterClosed onSender

def isClosedBit (w : Std.U32) : Bool :=
  (w.bv &&& 1#32) != 0#32

/-! ## Helper lemmas on `BitVec 32` for `MailboxStatusWord` -/

private theorem bv_and_one_or_one (x : BitVec 32) : ((x ||| 1#32) &&& 1#32) = 1#32 := by
  ext i hi
  simp only [BitVec.getElem_and, BitVec.getElem_or]
  cases (1#32 : BitVec 32)[i] <;> simp

private theorem bv_or_two_and_one (x : BitVec 32) : ((x ||| 2#32) &&& 1#32) = (x &&& 1#32) := by
  ext i hi
  simp only [BitVec.getElem_and, BitVec.getElem_or]
  have hdisj : ((2#32 : BitVec 32)[i] && (1#32 : BitVec 32)[i]) = false := by
    rw [← BitVec.getElem_and]
    change (0#32 : BitVec 32)[i] = false
    simp
  cases h1 : (1#32 : BitVec 32)[i] <;> cases h2 : (2#32 : BitVec 32)[i] <;> simp_all

private theorem bv_and_not_two_and_one (x : BitVec 32) : ((x &&& ~~~2#32) &&& 1#32) = (x &&& 1#32) := by
  ext i hi
  simp only [BitVec.getElem_and, BitVec.getElem_not]
  have hkeep : (!(2#32 : BitVec 32)[i] && (1#32 : BitVec 32)[i]) = (1#32 : BitVec 32)[i] := by
    rw [← BitVec.getElem_not, ← BitVec.getElem_and]
    change (1#32 : BitVec 32)[i] = (1#32 : BitVec 32)[i]
    rfl
  cases h1 : (1#32 : BitVec 32)[i] <;> cases h2 : (2#32 : BitVec 32)[i] <;> simp_all

private theorem bv_or_four_and_one (x : BitVec 32) : ((x ||| 4#32) &&& 1#32) = (x &&& 1#32) := by
  ext i hi
  simp only [BitVec.getElem_and, BitVec.getElem_or]
  have hdisj : ((4#32 : BitVec 32)[i] && (1#32 : BitVec 32)[i]) = false := by
    rw [← BitVec.getElem_and]
    change (0#32 : BitVec 32)[i] = false
    simp
  cases h1 : (1#32 : BitVec 32)[i] <;> cases h4 : (4#32 : BitVec 32)[i] <;> simp_all

private theorem bv_and_not_four_and_one (x : BitVec 32) : ((x &&& ~~~4#32) &&& 1#32) = (x &&& 1#32) := by
  ext i hi
  simp only [BitVec.getElem_and, BitVec.getElem_not]
  have hkeep : (!(4#32 : BitVec 32)[i] && (1#32 : BitVec 32)[i]) = (1#32 : BitVec 32)[i] := by
    rw [← BitVec.getElem_not, ← BitVec.getElem_and]
    change (1#32 : BitVec 32)[i] = (1#32 : BitVec 32)[i]
    rfl
  cases h1 : (1#32 : BitVec 32)[i] <;> cases h4 : (4#32 : BitVec 32)[i] <;> simp_all

private theorem bv_and_one_ne_zero_implies_and_three_ne_zero (x : BitVec 32)
    (h : (x &&& 1#32) ≠ 0#32) : (x &&& (1#32 ||| 2#32)) ≠ 0#32 := by
  intro hzero
  apply h
  ext i hi
  have hz : (x &&& (1#32 ||| 2#32))[i] = false := by
    rw [hzero]; simp
  simp only [BitVec.getElem_and, BitVec.getElem_or] at hz ⊢
  simp only [BitVec.getElem_zero]
  cases h1 : (1#32 : BitVec 32)[i]
  · simp
  · simp [h1] at hz; simp [hz]

private theorem bv_and_one_ne_zero_implies_should_not_process (x : BitVec 32)
    (h : (x &&& 1#32) ≠ 0#32) : (x &&& ~~~(2#32 ||| 4#32)) ≠ 0#32 := by
  intro hzero
  apply h
  ext i hi
  have hz : (x &&& ~~~(2#32 ||| 4#32))[i] = false := by
    rw [hzero]; simp
  have hsub : (!(2#32 ||| 4#32 : BitVec 32)[i] && (1#32 : BitVec 32)[i]) = (1#32 : BitVec 32)[i] := by
    rw [← BitVec.getElem_not, ← BitVec.getElem_and]
    change (1#32 : BitVec 32)[i] = (1#32 : BitVec 32)[i]
    rfl
  simp only [BitVec.getElem_and, BitVec.getElem_not] at hz ⊢
  simp only [BitVec.getElem_zero]
  cases h1 : (1#32 : BitVec 32)[i]
  · simp
  · simp [h1] at hsub
    simp [hsub] at hz
    simp [hz]

private theorem u32_and_eq_bv (a b : Std.U32) : U32.bv (a &&& b) = (U32.bv a &&& U32.bv b) := rfl
private theorem u32_or_eq_bv (a b : Std.U32) : U32.bv (a ||| b) = (U32.bv a ||| U32.bv b) := rfl
private theorem u32_not_eq_bv (a : Std.U32) : U32.bv (~~~a) = (~~~U32.bv a) := rfl
private theorem u32_bv_one : U32.bv 1#u32 = 1#32 := rfl
private theorem u32_bv_two : U32.bv 2#u32 = 2#32 := rfl
private theorem u32_bv_four : U32.bv 4#u32 = 4#32 := rfl

private theorem u32_eq_iff_bv_eq (a b : Std.U32) : (a = b) ↔ (a.bv = b.bv) := by
  cases a; cases b; simp [UScalar.mk.injEq]

private theorem u32_bne_zero_iff (a : Std.U32) : (a != 0#u32) = (a.bv != 0#32) := by
  cases a with
  | mk bv =>
    simp [bne, BEq.beq]

/-! ## `MailboxStatusWord` bit-transition theorems -/

/-- `MailboxStatusWord::is_closed` computes `isClosedBit`. -/
@[step]
theorem is_closed_spec (w : MailboxStatusWord) :
    MailboxStatusWord.is_closed w ⦃ b => b = isClosedBit w ⦄ := by
  unfold MailboxStatusWord.is_closed
  simp only [MailboxStatusWord.CLOSED, lift, bind_ok, WP.spec_ok, isClosedBit]
  exact u32_bne_zero_iff (w &&& 1#u32)

/-- `MailboxStatusWord::new` starts open (`isClosedBit = false`). -/
theorem new_is_open :
    MailboxStatusWord.new ⦃ w => isClosedBit w = false ⦄ := by
  unfold MailboxStatusWord.new
  simp only [WP.spec_ok, isClosedBit]
  rfl

/-- `MailboxStatusWord::become_closed` sets the closed bit and reports whether
    the mailbox transitioned from open to closed (`stopChild` status transition). -/
theorem become_closed_spec (w : MailboxStatusWord) :
    MailboxStatusWord.become_closed w ⦃ r =>
      isClosedBit r.1 = true ∧ r.2 = !(isClosedBit w) ⦄ := by
  unfold MailboxStatusWord.become_closed
  simp only [MailboxStatusWord.CLOSED, lift, bind_ok, WP.spec_ok, isClosedBit]
  constructor
  · rw [u32_or_eq_bv, u32_bv_one, bv_and_one_or_one]
    rfl
  · cases h : (w.bv &&& 1#32 == 0#32)
    · have hne : (w.bv &&& 1#32) ≠ 0#32 := by
        intro heq; rw [heq] at h; simp at h
      have hne' : (w &&& 1#u32) ≠ 0#u32 := by
        intro heq; exact hne ((u32_eq_iff_bv_eq _ _).mp heq)
      simp [hne', bne, h]
    · have heq : (w.bv &&& 1#32) = 0#32 := by
        simpa [BEq.beq] using h
      have heq' : (w &&& 1#u32) = 0#u32 :=
        (u32_eq_iff_bv_eq _ _).mpr heq
      simp [heq', bne, h]

/-- Once closed, `set_as_scheduled` never wins scheduling and keeps the closed bit set. -/
theorem closed_set_as_scheduled_never_wins (w : MailboxStatusWord)
    (hclosed : isClosedBit w = true) :
    MailboxStatusWord.set_as_scheduled w ⦃ r =>
      isClosedBit r.1 = true ∧ r.2 = false ⦄ := by
  unfold MailboxStatusWord.set_as_scheduled
  simp only [MailboxStatusWord.CLOSED, MailboxStatusWord.SCHEDULED, lift, bind_ok, WP.spec_ok,
    isClosedBit] at hclosed ⊢
  constructor
  · rw [u32_or_eq_bv, u32_bv_two, bv_or_two_and_one]
    exact hclosed
  · have hne : (w.bv &&& 1#32) ≠ 0#32 := by
      intro heq; rw [heq] at hclosed; simp at hclosed
    have hne3 : (w.bv &&& (1#32 ||| 2#32)) ≠ 0#32 :=
      bv_and_one_ne_zero_implies_and_three_ne_zero w.bv hne
    have hne' : (w &&& (1#u32 ||| 2#u32)) ≠ 0#u32 := by
      intro heq; exact hne3 ((u32_eq_iff_bv_eq _ _).mp heq)
    exact decide_eq_false hne'

/-- `set_as_idle` preserves the closed bit. -/
theorem set_as_idle_preserves_closed (w : MailboxStatusWord) :
    MailboxStatusWord.set_as_idle w ⦃ next => isClosedBit next = isClosedBit w ⦄ := by
  unfold MailboxStatusWord.set_as_idle
  simp only [MailboxStatusWord.SCHEDULED, lift, bind_ok, WP.spec_ok, isClosedBit]
  rw [u32_and_eq_bv, u32_not_eq_bv, u32_bv_two, bv_and_not_two_and_one]

/-- `raise_system_flag` preserves the closed bit. -/
theorem raise_system_flag_preserves_closed (w : MailboxStatusWord) :
    MailboxStatusWord.raise_system_flag w ⦃ next => isClosedBit next = isClosedBit w ⦄ := by
  unfold MailboxStatusWord.raise_system_flag
  simp only [MailboxStatusWord.HAS_SYSTEM_MESSAGES, lift, bind_ok, WP.spec_ok, isClosedBit]
  rw [u32_or_eq_bv, u32_bv_four, bv_or_four_and_one]

/-- `clear_system_flag` preserves the closed bit. -/
theorem clear_system_flag_preserves_closed (w : MailboxStatusWord) :
    MailboxStatusWord.clear_system_flag w ⦃ next => isClosedBit next = isClosedBit w ⦄ := by
  unfold MailboxStatusWord.clear_system_flag
  simp only [MailboxStatusWord.HAS_SYSTEM_MESSAGES, lift, bind_ok, WP.spec_ok, isClosedBit]
  rw [u32_and_eq_bv, u32_not_eq_bv, u32_bv_four, bv_and_not_four_and_one]

/-- A closed mailbox cannot be scheduled regardless of queue occupancy. -/
theorem closed_cannot_be_scheduled (w : MailboxStatusWord) (hasMsg hasSys : Bool)
    (hclosed : isClosedBit w = true) :
    MailboxStatusWord.can_be_scheduled w hasMsg hasSys ⦃ b => b = false ⦄ := by
  unfold MailboxStatusWord.can_be_scheduled
  step with is_closed_spec
  rw [b_post, hclosed]
  simp only [↓reduceIte, WP.spec_ok]

/-- A closed mailbox never processes normal messages. -/
theorem closed_should_not_process (w : MailboxStatusWord) (hclosed : isClosedBit w = true) :
    MailboxStatusWord.should_process_message w ⦃ b => b = false ⦄ := by
  unfold MailboxStatusWord.should_process_message
  simp only [MailboxStatusWord.SHOULD_NOT_PROCESS, MailboxStatusWord.SCHEDULED,
    MailboxStatusWord.HAS_SYSTEM_MESSAGES, lift, bind_ok, WP.spec_ok, isClosedBit] at hclosed ⊢
  have hne : (w.bv &&& 1#32) ≠ 0#32 := by
    intro heq; rw [heq] at hclosed; simp at hclosed
  have hne' : (w &&& ~~~(2#u32 ||| 4#u32)) ≠ 0#u32 := by
    intro heq
    exact bv_and_one_ne_zero_implies_should_not_process w.bv hne ((u32_eq_iff_bv_eq _ _).mp heq)
  exact decide_eq_false hne'

/-- `try_suspend` on a closed mailbox leaves the word unchanged and returns `false`. -/
theorem closed_try_suspend_noop (w : MailboxStatusWord) (hclosed : isClosedBit w = true) :
    MailboxStatusWord.try_suspend w ⦃ r => r = some (w, false) ⦄ := by
  unfold MailboxStatusWord.try_suspend
  step with is_closed_spec
  rw [b_post, hclosed]
  simp only [↓reduceIte, WP.spec_ok]

/-- `resume` on a closed mailbox leaves the word unchanged and returns `false`. -/
theorem closed_resume_noop (w : MailboxStatusWord) (hclosed : isClosedBit w = true) :
    MailboxStatusWord.resume w ⦃ r => r = (w, false) ⦄ := by
  unfold MailboxStatusWord.resume
  step with is_closed_spec
  rw [b_post, hclosed]
  simp only [↓reduceIte, WP.spec_ok]

/-! ## Part 1: `closed_mailbox_routing.qnt` refinement & invariant proofs -/

/-- Refinement: `ClosedSystemRoute::decide` matches `Spec.decideClosedSystem` for every input. -/
theorem closed_system_route_refines (kind : ClosedSystemMessageKind) (involvesDeadLetters : Bool) :
    ClosedSystemRoute.decide kind involvesDeadLetters ⦃ r =>
      toClosedRouteSpec r = decideClosedSystem (toSystemKindSpec kind) involvesDeadLetters ⦄ := by
  unfold ClosedSystemRoute.decide
  cases kind <;> cases involvesDeadLetters <;>
    simp [toClosedRouteSpec, decideClosedSystem, toSystemKindSpec]

/-- Transition `watchClosed` (Rust routing): a `Watch` to a closed mailbox (with neither
    watchee nor watcher being `deadLetters`) always replies immediately with
    `DeathWatchNotification(watchee, false, false)`. -/
theorem watch_closed_replies_unconfirmed :
    ClosedSystemRoute.decide .Watch false ⦃ r =>
      r = .ReplyDeathWatchNotification false false ⦄ := by
  unfold ClosedSystemRoute.decide
  simp

/-- Transition `stopClosed` (Rust routing): a resent `Terminate` to a closed mailbox is always
    routed to `PublishSuppressedDeadLetter`. -/
theorem stop_closed_publishes_suppressed (involvesDeadLetters : Bool) :
    ClosedSystemRoute.decide .Terminate involvesDeadLetters ⦃ r =>
      r = .PublishSuppressedDeadLetter ⦄ := by
  unfold ClosedSystemRoute.decide
  simp

/-- Initial state satisfies `ClosedInvariant`. -/
theorem closed_init_invariant : ClosedInvariant closedInit := by
  refine ⟨⟨rfl, ?_⟩, ?_⟩
  · exact ⟨rfl, fun _ h => nomatch h⟩
  · exact ⟨rfl, fun _ h => nomatch h⟩

/-- Transition `stopChild` preserves `ClosedInvariant` (`closedWatchAnswered` and
    `resentStopSuppressed`). -/
theorem stop_child_preserves_invariant (s : ClosedState) (h : ClosedInvariant s) :
    ClosedInvariant (stopChild s) := by
  rcases h with ⟨⟨hw, hnotices⟩, hletters⟩
  exact ⟨⟨hw, hnotices⟩, hletters⟩

/-- Transition `watchClosed` preserves `ClosedInvariant` (`closedWatchAnswered` and
    `resentStopSuppressed`). -/
theorem watch_closed_preserves_invariant (s : ClosedState) (h : ClosedInvariant s) :
    ClosedInvariant (watchClosed s) := by
  rcases h with ⟨⟨hw, ⟨hlen, hall⟩⟩, hletters⟩
  refine ⟨⟨hw, ?_⟩, hletters⟩
  refine ⟨?_, ?_⟩
  · simp [watchClosed, hlen]
  · intro x hx
    simp only [watchClosed, List.mem_append, List.mem_singleton] at hx
    rcases hx with hx | hx
    · exact hall x hx
    · exact hx

/-- Transition `stopClosed` preserves `ClosedInvariant` (`closedWatchAnswered` and
    `resentStopSuppressed`). -/
theorem stop_closed_preserves_invariant (s : ClosedState) (h : ClosedInvariant s) :
    ClosedInvariant (stopClosed s) := by
  rcases h with ⟨hwatch, ⟨hlen, hall⟩⟩
  refine ⟨hwatch, ?_⟩
  refine ⟨?_, ?_⟩
  · simp [stopClosed, hlen]
  · intro x hx
    simp only [stopClosed, List.mem_append, List.mem_singleton] at hx
    rcases hx with hx | hx
    · exact hall x hx
    · exact hx

/-! ## Part 2: `mailbox_dead_letter_routing.qnt` refinement & invariant proofs -/

/-- Refinement: `NormalOfferRoute::decide` matches `Spec.decideNormalOffer`. -/
theorem normal_offer_route_refines (w : MailboxStatusWord) (hasRoom : Bool) :
    NormalOfferRoute.decide w hasRoom ⦃ r =>
      toNormalOfferSpec r = decideNormalOffer (isClosedBit w) hasRoom ⦄ := by
  unfold NormalOfferRoute.decide
  step with is_closed_spec
  rw [b_post]
  cases isClosedBit w <;> cases hasRoom <;>
    simp [toNormalOfferSpec, decideNormalOffer]

/-- Refinement: `NormalOfferRoute::decide_bounded` matches `Spec.decideBoundedOffer`. -/
theorem normal_offer_route_bounded_refines (w : MailboxStatusWord) (queued capacity : Std.U32) :
    NormalOfferRoute.decide_bounded w queued capacity ⦃ r =>
      toNormalOfferSpec r = decideBoundedOffer (isClosedBit w) queued.val capacity.val ⦄ := by
  unfold NormalOfferRoute.decide_bounded
  step with normal_offer_route_refines
  simp only [decideBoundedOffer]
  have hlt : decide (queued < capacity) = decide (queued.val < capacity.val) := by
    simp [UScalar.lt_equiv]
  rw [r_post, hlt]

/-- Transition `tellAccepted` (Rust routing): open mailbox with `queued < capacity` accepts. -/
theorem tell_accepted_route (w : MailboxStatusWord) (queued capacity : Std.U32)
    (hopen : isClosedBit w = false) (hroom : queued.val < capacity.val) :
    NormalOfferRoute.decide_bounded w queued capacity ⦃ r => r = .Accept ⦄ := by
  unfold NormalOfferRoute.decide_bounded NormalOfferRoute.decide
  step with is_closed_spec
  rw [b_post, hopen]
  have hlt : queued < capacity := (UScalar.lt_equiv queued capacity).mpr hroom
  simp [hlt]

/-- Transition `tellOverflow` (Rust routing): open mailbox with `queued ≥ capacity` publishes
    to dead letters inline on the sender thread (`onSender = true`). -/
theorem tell_overflow_route (w : MailboxStatusWord) (queued capacity : Std.U32)
    (hopen : isClosedBit w = false) (hfull : capacity.val ≤ queued.val) :
    NormalOfferRoute.decide_bounded w queued capacity ⦃ r => r = .DeadLetterOverflow true ⦄ := by
  unfold NormalOfferRoute.decide_bounded NormalOfferRoute.decide
  step with is_closed_spec
  rw [b_post, hopen]
  have hnlt : ¬(queued < capacity) := by
    rw [UScalar.lt_equiv]
    exact Nat.not_lt_of_ge hfull
  simp [hnlt]

/-- Transition `tellStopped` (Rust routing): closed mailbox always publishes to dead letters
    inline on the sender thread (`onSender = true`), regardless of queue capacity. -/
theorem tell_stopped_route (w : MailboxStatusWord) (queued capacity : Std.U32)
    (hclosed : isClosedBit w = true) :
    NormalOfferRoute.decide_bounded w queued capacity ⦃ r => r = .DeadLetterClosed true ⦄ := by
  unfold NormalOfferRoute.decide_bounded NormalOfferRoute.decide
  step with is_closed_spec
  rw [b_post, hclosed]
  simp only [↓reduceIte, WP.spec_ok]

/-- Every rejected normal offer (overflow or closed) routes inline on the sender thread. -/
theorem rejected_offer_always_on_sender (w : MailboxStatusWord) (hasRoom : Bool) :
    NormalOfferRoute.decide w hasRoom ⦃ r =>
      match r with
      | .Accept => True
      | .DeadLetterOverflow onSender => onSender = true
      | .DeadLetterClosed onSender => onSender = true ⦄ := by
  unfold NormalOfferRoute.decide
  step with is_closed_spec
  rw [b_post]
  cases isClosedBit w <;> cases hasRoom <;> simp

/-- Initial state satisfies `DeadLetterInvariant`. -/
theorem dead_letter_init_invariant (cap : Nat) : DeadLetterInvariant (deadLetterInit cap) := by
  refine ⟨Nat.zero_le cap, fun _ => rfl, ⟨rfl, ?_⟩, rfl⟩
  intro id
  simp [accountedFor, deadLetterInit]

/-- Transition `tellAccepted` preserves `DeadLetterInvariant` (`rejectedOnSender` and
    `eachTellAccountedFor`). -/
theorem tell_accepted_preserves_invariant (s : DeadLetterState)
    (h : DeadLetterInvariant s)
    (hopen : s.stopped = false)
    (hroom : s.queued.length < s.capacity) :
    DeadLetterInvariant (tellAccepted s) := by
  rcases h with ⟨_, href, ⟨hlen, hmem⟩, hrej⟩
  refine ⟨?_, ?_, ⟨?_, ?_⟩, ?_⟩
  · simp only [tellAccepted, List.length_append, List.length_singleton]
    exact Nat.succ_le_of_lt hroom
  · intro _
    exact href hopen
  · simp only [accountedFor, tellAccepted, List.length_append, List.length_singleton]
    simp only [accountedFor, List.length_append] at hlen
    agrind
  · intro id
    simp only [accountedFor, tellAccepted, List.mem_append, List.mem_singleton]
    constructor
    · intro h'
      rcases h' with ((h1 | h2) | h3) | h4
      · have : id ∈ accountedFor s := by simp [accountedFor, h1]
        exact Nat.lt_succ_of_lt ((hmem id).mp this)
      · rw [h2]; exact Nat.lt_succ_self s.nextId
      · have : id ∈ accountedFor s := by simp [accountedFor, h3]
        exact Nat.lt_succ_of_lt ((hmem id).mp this)
      · have : id ∈ accountedFor s := by simp [accountedFor, h4]
        exact Nat.lt_succ_of_lt ((hmem id).mp this)
    · intro hlt
      rcases Nat.lt_succ_iff_lt_or_eq.mp hlt with hlt' | heq
      · have hin := (hmem id).mpr hlt'
        simp only [accountedFor, List.mem_append] at hin
        rcases hin with (h1 | h3) | h4
        · exact Or.inl (Or.inl (Or.inl h1))
        · exact Or.inl (Or.inr h3)
        · exact Or.inr h4
      · exact Or.inl (Or.inl (Or.inr heq))
  · exact hrej

/-- Transition `tellOverflow` preserves `DeadLetterInvariant` (`rejectedOnSender` and
    `eachTellAccountedFor`). -/
theorem tell_overflow_preserves_invariant (s : DeadLetterState)
    (h : DeadLetterInvariant s)
    (hopen : s.stopped = false) :
    DeadLetterInvariant (tellOverflow s) := by
  rcases h with ⟨hcap, href, ⟨hlen, hmem⟩, hrej⟩
  have hrefEmpty : s.refused = [] := href hopen
  refine ⟨hcap, fun _ => hrefEmpty, ⟨?_, ?_⟩, ?_⟩
  · simp only [accountedFor, tellOverflow, List.map_append, List.map_singleton,
      List.length_append, List.length_singleton]
    simp only [accountedFor, List.length_append] at hlen
    agrind
  · intro id
    simp only [accountedFor, tellOverflow, List.map_append, List.map_singleton,
      List.mem_append, List.mem_singleton]
    constructor
    · intro h'
      rcases h' with (h1 | h2) | (h3 | h4)
      · have : id ∈ accountedFor s := by simp [accountedFor, h1]
        exact Nat.lt_succ_of_lt ((hmem id).mp this)
      · have : id ∈ accountedFor s := by simp [accountedFor, h2]
        exact Nat.lt_succ_of_lt ((hmem id).mp this)
      · have : id ∈ accountedFor s := by simp [accountedFor, h3]
        exact Nat.lt_succ_of_lt ((hmem id).mp this)
      · rw [h4]; exact Nat.lt_succ_self s.nextId
    · intro hlt
      rcases Nat.lt_succ_iff_lt_or_eq.mp hlt with hlt' | heq
      · have hin := (hmem id).mpr hlt'
        simp only [accountedFor, List.mem_append] at hin
        rcases hin with (h1 | h2) | h3
        · exact Or.inl (Or.inl h1)
        · exact Or.inl (Or.inr h2)
        · exact Or.inr (Or.inl h3)
      · exact Or.inr (Or.inr heq)
  · simp only [RejectedOnSender, tellOverflow, publications, hrefEmpty, List.append_nil,
      List.map_append, List.map_singleton]
    simp only [RejectedOnSender, publications, hrefEmpty, List.append_nil] at hrej
    rw [hrej]

/-- Transition `tellStopped` preserves `DeadLetterInvariant` (`rejectedOnSender` and
    `eachTellAccountedFor`). -/
theorem tell_stopped_preserves_invariant (s : DeadLetterState)
    (h : DeadLetterInvariant s)
    (hstopped : s.stopped = true) :
    DeadLetterInvariant (tellStopped s) := by
  rcases h with ⟨hcap, _, ⟨hlen, hmem⟩, hrej⟩
  refine ⟨hcap, ?_, ⟨?_, ?_⟩, ?_⟩
  · intro hfalse
    simp [tellStopped, hstopped] at hfalse
  · simp only [accountedFor, tellStopped, List.map_append, List.map_singleton,
      List.length_append, List.length_singleton]
    simp only [accountedFor, List.length_append] at hlen
    agrind
  · intro id
    simp only [accountedFor, tellStopped, List.map_append, List.map_singleton,
      List.mem_append, List.mem_singleton]
    constructor
    · intro h'
      rcases h' with (h1 | h2) | (h3 | h4)
      · have : id ∈ accountedFor s := by simp [accountedFor, h1]
        exact Nat.lt_succ_of_lt ((hmem id).mp this)
      · have : id ∈ accountedFor s := by simp [accountedFor, h2]
        exact Nat.lt_succ_of_lt ((hmem id).mp this)
      · have : id ∈ accountedFor s := by simp [accountedFor, h3]
        exact Nat.lt_succ_of_lt ((hmem id).mp this)
      · rw [h4]; exact Nat.lt_succ_self s.nextId
    · intro hlt
      rcases Nat.lt_succ_iff_lt_or_eq.mp hlt with hlt' | heq
      · have hin := (hmem id).mpr hlt'
        simp only [accountedFor, List.mem_append] at hin
        rcases hin with (h1 | h2) | h3
        · exact Or.inl (Or.inl h1)
        · exact Or.inl (Or.inr h2)
        · exact Or.inr (Or.inl h3)
      · exact Or.inr (Or.inr heq)
  · simp only [RejectedOnSender, tellStopped, publications, List.map_append, List.map_singleton]
    simp only [RejectedOnSender, publications] at hrej
    rw [hrej, List.map_append, List.append_assoc]

end MailboxRouting.Proofs
