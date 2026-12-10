// SPDX-License-Identifier: Apache-2.0

use std::{
  sync::{mpsc::channel, Arc},
  thread::{Builder, JoinHandle},
};

use actix::{Actor, ActorContext, Context, Handler, Message, System};

use super::protocol::{await_reply, ActorInit, Address, Backend, Work, Worker};

impl Message for Work {
  type Result = ();
}

impl Actor for Worker {
  type Context = Context<Self>;
}

impl Handler<Work> for Worker {
  type Result = ();

  fn handle(&mut self, work: Work, context: &mut Self::Context) {
    if self.receive(&work) {
      context.stop();
    }
  }
}

pub(super) struct Actix {
  system: System,
  thread: JoinHandle<()>,
}

impl Actix {
  pub fn new() -> Self {
    let (ready, started) = channel();
    let thread = Builder::new()
      .name("compare-actix".to_owned())
      .spawn(move || {
        let runner = System::new();
        ready.send(System::current()).expect("publish Actix system");
        runner.run().expect("run Actix system");
      })
      .expect("start Actix thread");
    Self { system: await_reply(&started, "Actix setup"), thread }
  }
}

impl Backend for Actix {
  fn spawn_batch(&mut self, actors: Vec<ActorInit>) -> Vec<Address> {
    let (reply, received) = channel();
    assert!(self.system.arbiter().spawn(async move {
      let addresses: Vec<Address> = actors
        .into_iter()
        .map(|init| {
          let mut context = Context::new();
          context.set_mailbox_capacity(usize::from(init.mailbox_capacity()));
          let actor = context.run(Worker::new(init));
          Arc::new(move |work| actor.try_send(work).expect("Actix rejected a message")) as Address
        })
        .collect();
      reply.send(addresses).ok().expect("publish Actix actors");
    }));
    await_reply(&received, "Actix spawn")
  }

  fn shutdown(self: Box<Self>) {
    self.system.stop();
    self.thread.join().expect("join Actix thread");
  }
}
