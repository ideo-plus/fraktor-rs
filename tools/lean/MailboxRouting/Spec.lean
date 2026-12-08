import HeavyQueueGuard
/-
The closed and overflow mailbox envelope routing specification, translated from:
1. `crates/fraktor-actor/specs/closed_mailbox_routing.qnt`
   - Invariants (2): `closedWatchAnswered`, `resentStopSuppressed`
   - Transitions (3): `stopChild`, `watchClosed`, `stopClosed`
2. `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt`
   - Invariants (2): `rejectedOnSender`, `eachTellAccountedFor`
   - Transitions (3): `tellAccepted`, `tellOverflow`, `tellStopped`

Both specs are checked by Quint Verify and replayed against the Rust kernel by
`crates/fraktor-actor/tests/closed_mailbox_routing_replay_test.rs` and
`crates/fraktor-actor/tests/mailbox_dead_letter_replay_test.rs`.
-/

namespace MailboxRouting.Spec

/-! ## Part 1: `closed_mailbox_routing.qnt` -/

inductive Who where
  | child
  | deadLetters
  deriving DecidableEq, Repr

structure Letter where
  kind : String
  suppressed : Bool
  sender : Who
  recipient : Who
  deriving DecidableEq, Repr

def suppressedTerminate : Letter :=
  { kind := "Terminate()", suppressed := true, sender := .child, recipient := .deadLetters }

structure ClosedState where
  watching : Bool
  watches : Nat
  resentStops : Nat
  notices : List Bool
  letters : List Letter
  stopped : Bool
  deriving DecidableEq, Repr

def closedInit : ClosedState :=
  { watching := false, watches := 0, resentStops := 0, notices := [], letters := [], stopped := false }

/-- Transition `stopChild` from `closed_mailbox_routing.qnt`. -/
def stopChild (s : ClosedState) : ClosedState :=
  { s with stopped := true }

/-- Transition `watchClosed` from `closed_mailbox_routing.qnt` (Normal mode). -/
def watchClosed (s : ClosedState) : ClosedState :=
  { s with watches := s.watches + 1, notices := s.notices ++ [false] }

/-- Transition `stopClosed` from `closed_mailbox_routing.qnt` (Normal mode). -/
def stopClosed (s : ClosedState) : ClosedState :=
  { s with resentStops := s.resentStops + 1, letters := s.letters ++ [suppressedTerminate] }

/-- Helper `each` from `closed_mailbox_routing.qnt`. -/
def each {α : Type} (items : List α) (value : α) (times : Nat) : Prop :=
  items.length = times ∧ ∀ x ∈ items, x = value

/-- Invariant `closedWatchAnswered` from `closed_mailbox_routing.qnt`. -/
def ClosedWatchAnswered (s : ClosedState) : Prop :=
  s.watching = false ∧ each s.notices false s.watches

/-- Invariant `resentStopSuppressed` from `closed_mailbox_routing.qnt`. -/
def ResentStopSuppressed (s : ClosedState) : Prop :=
  each s.letters suppressedTerminate s.resentStops

/-- Combined invariant from `closed_mailbox_routing.qnt`. -/
def ClosedInvariant (s : ClosedState) : Prop :=
  ClosedWatchAnswered s ∧ ResentStopSuppressed s

/-- Pure system-message route specification for a closed mailbox. -/
inductive ClosedRouteSpec where
  | replyDwn (existenceConfirmed : Bool) (addressTerminated : Bool)
  | drop
  | publishTerminatedAsSuppressed
  | publishSuppressedDeadLetter
  | publishDeadLetter
  deriving DecidableEq, Repr

inductive SystemKindSpec where
  | watch
  | unwatch
  | deathWatchNotification
  | terminate
  | other
  deriving DecidableEq, Repr

def decideClosedSystem (kind : SystemKindSpec) (involvesDeadLetters : Bool) : ClosedRouteSpec :=
  match kind with
  | .watch =>
    if involvesDeadLetters then .drop else .replyDwn false false
  | .unwatch => .drop
  | .deathWatchNotification => .publishTerminatedAsSuppressed
  | .terminate => .publishSuppressedDeadLetter
  | .other => .publishDeadLetter

/-! ## Part 2: `mailbox_dead_letter_routing.qnt` -/

structure Publication where
  id : Nat
  onSender : Bool
  deriving DecidableEq, Repr

def publications (ids : List Nat) (onSender : Bool) : List Publication :=
  ids.map (fun id => { id := id, onSender := onSender })

structure DeadLetterState where
  capacity : Nat
  nextId : Nat
  queued : List Nat
  overflowed : List Nat
  refused : List Nat
  handled : List Nat
  deadLetters : List Publication
  stopped : Bool
  deriving DecidableEq, Repr

def deadLetterInit (capacity : Nat) : DeadLetterState :=
  { capacity := capacity
    nextId := 0
    queued := []
    overflowed := []
    refused := []
    handled := []
    deadLetters := []
    stopped := false }

/-- Transition `tellAccepted` from `mailbox_dead_letter_routing.qnt`. -/
def tellAccepted (s : DeadLetterState) : DeadLetterState :=
  { s with nextId := s.nextId + 1, queued := s.queued ++ [s.nextId] }

/-- Transition `tellOverflow` from `mailbox_dead_letter_routing.qnt` (Normal mode). -/
def tellOverflow (s : DeadLetterState) : DeadLetterState :=
  { s with
    nextId := s.nextId + 1
    overflowed := s.overflowed ++ [s.nextId]
    deadLetters := s.deadLetters ++ [{ id := s.nextId, onSender := true }] }

/-- Transition `tellStopped` from `mailbox_dead_letter_routing.qnt` (Normal mode). -/
def tellStopped (s : DeadLetterState) : DeadLetterState :=
  { s with
    nextId := s.nextId + 1
    refused := s.refused ++ [s.nextId]
    deadLetters := s.deadLetters ++ [{ id := s.nextId, onSender := true }] }

/-- Invariant `rejectedOnSender` from `mailbox_dead_letter_routing.qnt`.
    Every rejected envelope (overflowed before stop, then refused after stop)
    is published to dead letters inline on the sender thread (`onSender = true`). -/
def RejectedOnSender (s : DeadLetterState) : Prop :=
  s.deadLetters = publications (s.overflowed ++ s.refused) true

/-- All accounted message IDs in the mailbox state. -/
def accountedFor (s : DeadLetterState) : List Nat :=
  s.queued ++ s.handled ++ s.deadLetters.map (fun p => p.id)

/-- Invariant `eachTellAccountedFor` from `mailbox_dead_letter_routing.qnt`. -/
def EachTellAccountedFor (s : DeadLetterState) : Prop :=
  (accountedFor s).length = s.nextId ∧
    ∀ id, id ∈ accountedFor s ↔ id < s.nextId

/-- Combined invariant from `mailbox_dead_letter_routing.qnt`. -/
def DeadLetterInvariant (s : DeadLetterState) : Prop :=
  s.queued.length ≤ s.capacity ∧
    (s.stopped = false → s.refused = []) ∧
    EachTellAccountedFor s ∧
    RejectedOnSender s

/-- Pure normal-message offer route specification. -/
inductive NormalOfferSpec where
  | accept
  | deadLetterOverflow (onSender : Bool)
  | deadLetterClosed (onSender : Bool)
  deriving DecidableEq, Repr

def decideNormalOffer (closed : Bool) (hasRoom : Bool) : NormalOfferSpec :=
  if closed then .deadLetterClosed true
  else if hasRoom then .accept
  else .deadLetterOverflow true

def decideBoundedOffer (closed : Bool) (queued capacity : Nat) : NormalOfferSpec :=
  decideNormalOffer closed (decide (queued < capacity))

end MailboxRouting.Spec
