// SPDX-License-Identifier: Apache-2.0

//! Bank coordinator actor that spawns one child per account.

use fraktor_actor_typed::behavior::{Behavior, Behaviors};

use super::{Account, BankCommand, BankReply};

/// Bank coordinator that spawns one [`Account`] child per opened account.
pub struct Bank;

impl Bank {
  /// Returns the bank coordinator behavior.
  #[must_use]
  pub fn behavior() -> Behavior<BankCommand> {
    Behaviors::receive(|ctx, command| match command {
      | BankCommand::OpenAccount { account_id, initial_balance, reply_to } => {
        let account = ctx.spawn(Account::behavior(account_id.clone(), initial_balance), &account_id);
        reply_to.tell(BankReply::AccountOpened { account_id, account, balance: initial_balance });
        Behaviors::same()
      },
    })
  }
}
