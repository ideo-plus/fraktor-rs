// SPDX-License-Identifier: Apache-2.0

//! `BehaviorTestKit` and `ActorTestKit` / `TestProbe` tests for the typed bank account mini-app.
//!
//! Run:
//! `cargo test -p fraktor-examples --test typed_mini_bank_account_test`

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, TestInbox},
};

#[derive(Debug)]
enum BankCommand {
  OpenAccount { account_id: String, initial_balance: u64, reply_to: ActorRef<BankReply> },
}

#[derive(Clone, Debug, PartialEq)]
enum BankReply {
  AccountOpened { account_id: String, account: ActorRef<AccountCommand>, balance: u64 },
}

#[derive(Debug)]
enum AccountCommand {
  Deposit { amount: u64, reply_to: ActorRef<AccountReply> },
  Withdraw { amount: u64, reply_to: ActorRef<AccountReply> },
  GetBalance { reply_to: ActorRef<AccountReply> },
  Close { reply_to: ActorRef<AccountReply> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum AccountReply {
  Deposited { amount: u64, balance: u64 },
  Withdrawn { amount: u64, balance: u64 },
  InsufficientFunds { requested: u64, available: u64 },
  Balance { balance: u64 },
  Closed { account_id: String, final_balance: u64 },
}

fn bank_behavior() -> Behavior<BankCommand> {
  Behaviors::receive(|ctx, command| match command {
    | BankCommand::OpenAccount { account_id, initial_balance, reply_to } => {
      let account = ctx.spawn(open_account(account_id.clone(), initial_balance), &account_id);
      reply_to.tell(BankReply::AccountOpened { account_id, account, balance: initial_balance });
      Behaviors::same()
    },
  })
}

fn open_account(account_id: String, balance: u64) -> Behavior<AccountCommand> {
  Behaviors::receive_message(move |command| match command {
    | AccountCommand::Deposit { amount, reply_to } => {
      let next_balance = balance.saturating_add(amount);
      reply_to.tell(AccountReply::Deposited { amount, balance: next_balance });
      open_account(account_id.clone(), next_balance)
    },
    | AccountCommand::Withdraw { amount, reply_to } => {
      if let Some(next_balance) = balance.checked_sub(amount) {
        reply_to.tell(AccountReply::Withdrawn { amount, balance: next_balance });
        open_account(account_id.clone(), next_balance)
      } else {
        reply_to.tell(AccountReply::InsufficientFunds { requested: amount, available: balance });
        Behaviors::same()
      }
    },
    | AccountCommand::GetBalance { reply_to } => {
      reply_to.tell(AccountReply::Balance { balance });
      Behaviors::same()
    },
    | AccountCommand::Close { reply_to } => {
      reply_to.tell(AccountReply::Closed { account_id: account_id.clone(), final_balance: balance });
      Behaviors::stopped()
    },
  })
}

#[test]
fn account_behavior_updates_balance_rejects_overdraft_and_closes() {
  let mut kit = BehaviorTestKit::new(open_account(String::from("acct-test"), 100));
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
  let bank = kit.spawn(bank_behavior());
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
