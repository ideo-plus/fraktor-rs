// SPDX-License-Identifier: Apache-2.0

use std::sync::{
  atomic::{AtomicUsize, Ordering::Relaxed},
  mpsc::channel,
  Arc, Mutex, Once,
};

use bastion::prelude::Bastion;

use super::protocol::{await_reply, ActorInit, Address, Backend, Work, Worker};

static START: Once = Once::new();

pub(super) struct BastionBench;

impl BastionBench {
  pub fn new() -> Self {
    START.call_once(|| {
      Bastion::init();
      Bastion::start();
    });
    Self
  }

  pub fn stop_system() {
    if START.is_completed() {
      Bastion::stop();
      Bastion::block_until_stopped();
    }
  }
}

impl Backend for BastionBench {
  fn spawn_batch(&mut self, actors: Vec<ActorInit>) -> Vec<Address> {
    let count = actors.len();
    let inits = Mutex::new(actors.into_iter());
    let remaining = Arc::new(AtomicUsize::new(count));
    let (created, addresses) = channel();
    let children = Bastion::children(|children| {
      children.with_redundancy(count).with_exec(move |context| {
        let init = inits.lock().expect("Bastion actor init").next().expect("one init per child");
        created.send((init.id, context.current().clone())).expect("publish Bastion child");
        let worker = Worker::new(init);
        let remaining = Arc::clone(&remaining);
        async move {
          loop {
            let (message, _) = context.recv().await.expect("Bastion actor disconnected").extract();
            if worker.receive(&message.downcast::<Work>().expect("Bastion work message")) {
              if remaining.fetch_sub(1, Relaxed) == 1 {
                context.parent().stop().expect("stop Bastion child group");
              }
              return Ok(());
            }
          }
        }
      })
    })
    .expect("spawn Bastion children");
    assert_eq!(children.elems().len(), count);
    let mut actors: Vec<_> = (0..count).map(|_| await_reply(&addresses, "Bastion spawn")).collect();
    actors.sort_unstable_by_key(|(id, _)| *id);
    actors
      .into_iter()
      .map(|(_, actor)| {
        Arc::new(move |work| actor.tell_anonymously(work).expect("Bastion rejected a message")) as Address
      })
      .collect()
  }
}
