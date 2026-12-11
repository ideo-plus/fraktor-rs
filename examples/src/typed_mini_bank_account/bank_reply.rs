// SPDX-License-Identifier: Apache-2.0

//! Replies emitted by [`super::Bank`].

use fraktor_actor_typed::actor_ref::ActorRef;

use super::AccountCommand;

/// Replies emitted by the bank coordinator actor.
#[derive(Clone, Debug, PartialEq)]
pub enum BankReply {
  /// Confirms that an account actor was spawned.
  AccountOpened {
    /// Identifier of the opened account.
    account_id: String,
    /// Account child actor.
    account: ActorRef<AccountCommand>,
    /// Balance the account starts with.
    balance: u64,
  },
}
