// SPDX-License-Identifier: Apache-2.0

//! Typed in-memory bank account mini-application without persistence.
//!
//! Teaches:
//! - Spawning per-account child actors from a bank coordinator actor
//! - Modeling immutable account state updates via functional `Behavior` transitions
//! - Handling account opening, deposits, withdrawals, insufficient-funds rejection, balance inquiry, and closure
//! - Verifying stateful behaviors with `BehaviorTestKit` and `ActorTestKit` / `TestProbe`
//!
//! Origin:
//! No Pekko counterpart (fraktor extension) - no direct non-persistent actor-only counterpart exists in Pekko v2.0.0.
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_mini_bank_account`

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{logging::LogLevel, setup::ActorSystemSetup, LoggingSettings};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
};
use fraktor_examples::run_example;

/// Commands accepted by the bank coordinator actor.
#[derive(Debug)]
enum BankCommand {
  /// Opens a new in-memory account child actor with an initial balance.
  OpenAccount { account_id: String, initial_balance: u64, reply_to: ActorRef<BankReply> },
}

/// Replies emitted by the bank coordinator actor.
#[derive(Clone, Debug, PartialEq)]
enum BankReply {
  /// Confirms that an account actor was spawned.
  AccountOpened { account_id: String, account: ActorRef<AccountCommand>, balance: u64 },
}

/// Commands accepted by an individual bank account actor.
#[derive(Debug)]
enum AccountCommand {
  /// Adds `amount` to the account balance.
  Deposit { amount: u64, reply_to: ActorRef<AccountReply> },
  /// Subtracts `amount` when sufficient funds exist.
  Withdraw { amount: u64, reply_to: ActorRef<AccountReply> },
  /// Queries the current balance.
  GetBalance { reply_to: ActorRef<AccountReply> },
  /// Closes the account and stops the actor.
  Close { reply_to: ActorRef<AccountReply> },
}

/// Replies emitted by an individual bank account actor.
#[derive(Clone, Debug, PartialEq, Eq)]
enum AccountReply {
  /// Confirms a deposit and reports the updated balance.
  Deposited { amount: u64, balance: u64 },
  /// Confirms a withdrawal and reports the updated balance.
  Withdrawn { amount: u64, balance: u64 },
  /// Rejects a withdrawal when `requested` exceeds `available`.
  InsufficientFunds { requested: u64, available: u64 },
  /// Reports the current account balance.
  Balance { balance: u64 },
  /// Confirms account closure with its final balance.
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

fn record_line(log: &Arc<Mutex<Vec<String>>>, line: String) {
  if let Ok(mut lines) = log.lock() {
    lines.push(line);
  }
}

fn account_driver(account: ActorRef<AccountCommand>, log: Arc<Mutex<Vec<String>>>) -> Behavior<AccountReply> {
  Behaviors::setup(move |ctx| {
    let self_ref = ctx.self_ref();
    account.tell(AccountCommand::Deposit { amount: 50, reply_to: self_ref.clone() });
    account.tell(AccountCommand::Withdraw { amount: 40, reply_to: self_ref.clone() });
    account.tell(AccountCommand::Withdraw { amount: 200, reply_to: self_ref.clone() });
    account.tell(AccountCommand::GetBalance { reply_to: self_ref.clone() });
    account.tell(AccountCommand::Close { reply_to: self_ref });

    let log_for_handler = Arc::clone(&log);
    Behaviors::receive_message(move |reply| match reply {
      | AccountReply::Deposited { amount, balance } => {
        record_line(&log_for_handler, format!("deposited {amount} balance={balance}"));
        Behaviors::same()
      },
      | AccountReply::Withdrawn { amount, balance } => {
        record_line(&log_for_handler, format!("withdrawn {amount} balance={balance}"));
        Behaviors::same()
      },
      | AccountReply::InsufficientFunds { requested, available } => {
        record_line(&log_for_handler, format!("rejected withdraw {requested} available={available}"));
        Behaviors::same()
      },
      | AccountReply::Balance { balance } => {
        record_line(&log_for_handler, format!("balance={balance}"));
        Behaviors::same()
      },
      | AccountReply::Closed { account_id, final_balance } => {
        record_line(&log_for_handler, format!("closed {account_id} final_balance={final_balance}"));
        Behaviors::stopped()
      },
    })
  })
}

fn main_behavior(log: Arc<Mutex<Vec<String>>>) -> Behavior<BankReply> {
  Behaviors::setup(move |ctx| {
    let bank = ctx.spawn(bank_behavior(), "bank");
    bank.tell(BankCommand::OpenAccount {
      account_id: String::from("acct-001"),
      initial_balance: 100,
      reply_to: ctx.self_ref(),
    });

    let log_for_handler = Arc::clone(&log);
    Behaviors::receive_with_signal(
      move |ctx, reply| match reply {
        | BankReply::AccountOpened { account_id, account, balance } => {
          record_line(&log_for_handler, format!("opened {account_id} balance={balance}"));
          let driver = ctx.spawn(account_driver(account, Arc::clone(&log_for_handler)), "driver");
          ctx.watch(&driver);
          Behaviors::same()
        },
      },
      |_, signal| match signal {
        | Signal::Terminated(_) => Behaviors::stopped(),
        | _ => Behaviors::unhandled(),
      },
    )
  })
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let system = ActorSystem::with_setup(
    main_behavior(Arc::clone(&log)),
    "BankAccountDemo",
    Arc::new(ChannelBoundary::new()),
    setup,
  );
  system.classic().downgrade().run_until_idle();
  system
    .when_terminated()
    .await_result(Duration::from_secs(5))
    .map_err(|err| io::Error::other(format!("bank account system termination failed: {err:?}")))?;

  let lines = log.lock().map_err(|_| io::Error::other("bank account log lock poisoned"))?;
  for line in lines.iter() {
    writeln!(out, "{line}")?;
  }
  Ok(())
}

fn main() -> io::Result<()> {
  run_example(run)
}
