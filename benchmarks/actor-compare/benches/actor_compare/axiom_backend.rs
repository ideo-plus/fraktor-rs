// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use axiom::{
  message::ActorMessage,
  prelude::{ActorResult, ActorSystem, ActorSystemConfig, Context, Message, ShutdownResult, Status},
  system::SystemMsg,
};

use super::protocol::{ActorInit, Address, Backend, Work, Worker, TIMEOUT};

impl ActorMessage for Work {}

async fn receive(worker: Worker, _context: Context, message: Message) -> ActorResult<Worker> {
  if let Some(work) = message.content_as::<Work>() {
    if worker.receive(&work) {
      return Ok(Status::stop(worker));
    }
  } else {
    assert!(message.content_as::<SystemMsg>().is_some(), "unexpected Axiom message");
  }
  Ok(Status::done(worker))
}

pub(super) struct Axiom(ActorSystem);

impl Axiom {
  pub fn new() -> Self {
    let config = ActorSystemConfig::default().thread_pool_size(1);
    Self(ActorSystem::create(config))
  }
}

impl Backend for Axiom {
  fn spawn_batch(&mut self, actors: Vec<ActorInit>) -> Vec<Address> {
    actors
      .into_iter()
      .map(|init| {
        let actor = self
          .0
          .spawn()
          .channel_size(init.mailbox_capacity())
          .with(Worker::new(init), receive)
          .expect("spawn Axiom actor");
        Arc::new(move |work| actor.send_new(work).expect("Axiom rejected a message")) as Address
      })
      .collect()
  }

  fn shutdown(self: Box<Self>) {
    assert_eq!(self.0.trigger_and_await_shutdown(TIMEOUT), ShutdownResult::Ok);
  }
}
