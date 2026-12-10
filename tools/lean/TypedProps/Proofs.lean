import HeavyQueueGuard
import TypedProps.Model

/-! Formal proofs of `Props` chain lookup, first-wins override precedence,
`EmptyProps` termination, `filterNot` / `allOf` consistency, and correspondence
with `PropsLookup::resolve_dispatcher_code` (#1337).

Source Quint specification:
`crates/fraktor-actor-typed/specs/typed_props_spawn.qnt`
(module `typed_props_spawn`, invariant `invariant`):
* `emptyResolvesToDefault`:
  - `empty_has_no_dispatcher`, `empty_resolves_to_default`,
    `empty_has_no_mailbox`, `empty_all_dispatchers_nil`
* `firstWinsDispatcher`:
  - `prepend_dispatcher_first_wins`, `prepend_dispatcher_overrides_previous`,
    `prepend_mailbox_first_wins`
* `mailboxDoesNotShadowDispatcher`:
  - `prepend_mailbox_does_not_shadow_dispatcher`,
    `prepend_mailbox_preserves_resolved_dispatcher`,
    `prepend_dispatcher_does_not_shadow_mailbox`,
    `only_dispatchers_preserves_resolution`
* `filterNotClearsDispatchers`:
  - `without_dispatchers_removes_all_dispatchers`,
    `without_dispatchers_resolves_to_default`,
    `without_dispatchers_preserves_mailboxes`
* `allOf` & Rust `PropsLookup::resolve_dispatcher_code` correspondence:
  - `first_dispatcher_matches_head_of_all_dispatchers`,
    `resolve_dispatcher_code_agrees`
* Negative-control refutations:
  - `second_dispatcher_cannot_override_head`,
    `mailbox_head_cannot_clear_dispatcher` -/

namespace TypedProps.Proofs

/-! ### 1. `EmptyProps` termination -/

theorem empty_has_no_dispatcher :
    firstDispatcher empty = none := by
  rfl

theorem empty_resolves_to_default :
    resolveDispatcher empty = .default := by
  rfl

theorem empty_has_no_mailbox :
    firstMailbox empty = none := by
  rfl

theorem empty_all_dispatchers_nil :
    allDispatchers empty = [] := by
  rfl

/-! ### 2. First-wins precedence on prepend -/

theorem prepend_dispatcher_first_wins (d : DispatcherSelector) (chain : PropsChain) :
    firstDispatcher (withDispatcher d chain) = some d := by
  rfl

theorem prepend_dispatcher_overrides_previous (d : DispatcherSelector) (chain : PropsChain) :
    resolveDispatcher (withDispatcher d chain) = d := by
  rfl

theorem prepend_mailbox_first_wins (m : MailboxSelector) (chain : PropsChain) :
    firstMailbox (withMailbox m chain) = some m := by
  rfl

/-! ### 3. Cross-category non-interference -/

theorem prepend_mailbox_does_not_shadow_dispatcher (m : MailboxSelector) (chain : PropsChain) :
    firstDispatcher (withMailbox m chain) = firstDispatcher chain := by
  rfl

theorem prepend_mailbox_preserves_resolved_dispatcher (m : MailboxSelector) (chain : PropsChain) :
    resolveDispatcher (withMailbox m chain) = resolveDispatcher chain := by
  rfl

theorem prepend_dispatcher_does_not_shadow_mailbox (d : DispatcherSelector) (chain : PropsChain) :
    firstMailbox (withDispatcher d chain) = firstMailbox chain := by
  rfl

theorem only_dispatchers_preserves_resolution (chain : PropsChain) :
    resolveDispatcher (onlyDispatchers chain) = resolveDispatcher chain := by
  induction chain with
  | nil => rfl
  | cons head tail ih =>
    cases head with
    | dispatcher d => rfl
    | mailbox m =>
      simp only [onlyDispatchers, resolveDispatcher, firstDispatcher] at ih ⊢
      exact ih

/-! ### 4. `filterNot` and `allOf` consistency -/

theorem first_dispatcher_matches_head_of_all_dispatchers (chain : PropsChain) :
    firstDispatcher chain = (allDispatchers chain).head? := by
  induction chain with
  | nil => rfl
  | cons head tail ih =>
    cases head with
    | dispatcher d => rfl
    | mailbox m => exact ih

theorem without_dispatchers_removes_all_dispatchers (chain : PropsChain) :
    allDispatchers (withoutDispatchers chain) = [] := by
  induction chain with
  | nil => rfl
  | cons head tail ih =>
    cases head with
    | dispatcher _ => exact ih
    | mailbox _ => exact ih

theorem without_dispatchers_resolves_to_default (chain : PropsChain) :
    resolveDispatcher (withoutDispatchers chain) = .default := by
  unfold resolveDispatcher
  rw [first_dispatcher_matches_head_of_all_dispatchers]
  rw [without_dispatchers_removes_all_dispatchers]
  rfl

theorem without_dispatchers_preserves_mailboxes (chain : PropsChain) :
    allMailboxes (withoutDispatchers chain) = allMailboxes chain := by
  induction chain with
  | nil => rfl
  | cons head tail ih =>
    cases head with
    | dispatcher _ => exact ih
    | mailbox m =>
      simp only [withoutDispatchers, allMailboxes]
      exact congrArg (m :: ·) ih

/-! ### 5. Correspondence with Rust `PropsLookup::resolve_dispatcher_code` -/

theorem resolve_dispatcher_code_agrees (chain : PropsChain) :
    resolveDispatcherCode (chain.map entryDispatcherCode) =
      dispatcherKindCode (resolveDispatcher chain) := by
  induction chain with
  | nil => rfl
  | cons head tail ih =>
    cases head with
    | dispatcher d =>
      cases d <;> rfl
    | mailbox m =>
      simp only [List.map, entryDispatcherCode, resolveDispatcherCode, bne_self_eq_false,
        Bool.false_eq_true, ↓reduceIte, resolveDispatcher, firstDispatcher] at ih ⊢
      exact ih

/-! ### 6. Negative-control refutations -/

theorem second_dispatcher_cannot_override_head (d1 d2 : DispatcherSelector) (h : d1 ≠ d2)
    (tail : PropsChain) :
    resolveDispatcher (withDispatcher d1 (withDispatcher d2 tail)) ≠ d2 := by
  simp only [prepend_dispatcher_overrides_previous]
  exact h

theorem mailbox_head_cannot_clear_dispatcher (m : MailboxSelector) (path : String) :
    resolveDispatcher (withMailbox m (withDispatcher (.fromConfig path) empty)) ≠ .default := by
  simp [withMailbox, withDispatcher, resolveDispatcher, firstDispatcher]

end TypedProps.Proofs
