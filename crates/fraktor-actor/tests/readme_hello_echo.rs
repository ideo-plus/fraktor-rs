// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The program the README's Usage section shows, kept as a test so that CI
//! compiles and runs it (#2161). The README block and this file must stay the
//! same.

use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;

struct Echo;

impl Actor for Echo {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    let sender = context.sender();
    context.tell(&sender, message);
  }
}

#[test]
fn readme_usage_echoes_its_message() {
  let mut system = ActorSystem::new("hello", Arc::new(ChannelBoundary::new()));
  attach_wait_driver(&system);

  let echo = system.actor_of_named(Props::new(|| Echo), "echo").expect("start echo");
  let reply = system.actor_selection(&echo.path()).ask("Hello, pekko!").await_result(Duration::from_secs(1));
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"Hello, pekko!"));

  system.close().expect("close the system");
}
