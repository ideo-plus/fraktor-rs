// SPDX-License-Identifier: Apache-2.0

//! `BehaviorTestKit` and `ActorTestKit` / `TestProbe` tests for the typed bank account mini-app.
//!
//! Run:
//! `cargo test -p fraktor-examples --test typed_mini_bank_account_test`

use fraktor_examples::typed_mini_bank_account::{Account, AccountCommand, AccountReply, Bank, BankCommand, BankReply};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, TestInbox},
};

#[test]
fn account_behavior_updates_balance_rejects_overdraft_and_closes() {
  let mut kit = BehaviorTestKit::new(Account::behavior(String::from("acct-test"), 100));
  let inbox = TestInbox::<AccountReply>::new();

  kit.run(AccountCommand::Deposit { amount: 50, reply_to: inbox.actor_ref().clone() });
  kit.run(AccountCommand::Withdraw { amount: 40, reply_to: inbox.actor_ref().clone() });
  kit.run(AccountCommand::Withdraw { amount: 200, reply_to: inbox.actor_ref().clone() });
  kit.run(AccountCommand::GetBalance { reply_to: inbox.actor_ref().clone() });
  assert!(kit.is_alive());

  kit.run(AccountCommand::Close { reply_to: inbox.actor_ref().clone() });
  assert!(!kit.is_alive());

  assert_eq!(
    inbox.receive_all(),
    vec![
      AccountReply::Deposited { amount: 50, balance: 150 },
      AccountReply::Withdrawn { amount: 40, balance: 110 },
      AccountReply::InsufficientFunds { requested: 200, available: 110 },
      AccountReply::Balance { balance: 110 },
      AccountReply::Closed { account_id: String::from("acct-test"), final_balance: 110 },
    ]
  );
}

#[test]
fn bank_opens_account_and_terminates_it_on_close() {
  let kit = ActorTestKit::new("BankAccountMiniAppTest");
  let bank = kit.spawn(Bank::behavior());
  let bank_probe = kit.create_test_probe::<BankReply>();
  let account_probe = kit.create_test_probe::<AccountReply>();

  bank.tell(BankCommand::OpenAccount {
    account_id: String::from("acct-002"),
    initial_balance: 75,
    reply_to: bank_probe.actor_ref().clone(),
  });

  let account = match bank_probe.receive_message() {
    | BankReply::AccountOpened { account_id, account, balance } => {
      assert_eq!(account_id, "acct-002");
      assert_eq!(balance, 75);
      account
    },
  };

  account.tell(AccountCommand::Withdraw { amount: 100, reply_to: account_probe.actor_ref().clone() });
  account_probe.expect_message(AccountReply::InsufficientFunds { requested: 100, available: 75 });

  account.tell(AccountCommand::Deposit { amount: 25, reply_to: account_probe.actor_ref().clone() });
  account_probe.expect_message(AccountReply::Deposited { amount: 25, balance: 100 });

  account.tell(AccountCommand::Close { reply_to: account_probe.actor_ref().clone() });
  account_probe.expect_message(AccountReply::Closed { account_id: String::from("acct-002"), final_balance: 100 });
  account_probe.expect_terminated(&account);
}
