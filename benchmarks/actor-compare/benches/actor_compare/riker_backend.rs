// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use futures::executor::{block_on, ThreadPoolBuilder};
use riker::actors::{Actor, ActorRefFactory, ActorSystem, Context, Props, Sender, SystemBuilder, Tell};
use slog::{o, Discard, Logger};

use super::protocol::{ActorInit, Address, Backend, Work, Worker};

impl Actor for Worker {
  type Msg = Work;

  fn recv(&mut self, context: &Context<Work>, work: Work, _sender: Sender) {
    if self.receive(&work) {
      context.stop(context.myself());
    }
  }
}

pub(super) struct Riker {
  system:  ActorSystem,
  next_id: usize,
}

impl Riker {
  pub fn new() -> Self {
    let pool = ThreadPoolBuilder::new().pool_size(1).name_prefix("compare-riker").create().expect("create Riker pool");
    let system =
      SystemBuilder::new().exec(pool).log(Logger::root(Discard, o!())).create().expect("create Riker system");
    Self { system, next_id: 0 }
  }
}

impl Backend for Riker {
  fn spawn_batch(&mut self, actors: Vec<ActorInit>) -> Vec<Address> {
    actors
      .into_iter()
      .map(|init| {
        let name = format!("worker-{}", self.next_id);
        self.next_id += 1;
        let props = Props::new_from(move || Worker::new(init.clone()));
        let actor = self.system.actor_of_props(&name, props).expect("spawn Riker actor");
        Arc::new(move |work| actor.tell(work, None)) as Address
      })
      .collect()
  }

  fn shutdown(self: Box<Self>) {
    block_on(self.system.shutdown()).expect("shut down Riker system");
  }
}
