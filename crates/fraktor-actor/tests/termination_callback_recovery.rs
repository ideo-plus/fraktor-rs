// SPDX-License-Identifier: Apache-2.0

use std::{
  collections::VecDeque,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::kernel::{
  actor::{Actor, ActorContext, Props, Terminated},
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  executor::ShardBoundary,
  message::{Envelope, Message},
};

// Use the same boundary with both kernels. Its default failure_catcher is None.
#[derive(Default)]
struct Queue {
  envelopes: VecDeque<Envelope>,
  closed:    bool,
}

#[derive(Default)]
struct Boundary(Mutex<Queue>);

impl ShardBoundary for Boundary {
  fn post(&self, envelope: Envelope) {
    let mut queue = self.0.lock().unwrap();
    if !queue.closed {
      queue.envelopes.push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.lock().unwrap().envelopes.pop_front()
  }

  fn poll_within(&self, _: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.0.lock().unwrap().envelopes.is_empty()
  }

  fn close(&self) {
    self.0.lock().unwrap().closed = true;
  }
}

fn register_watchers(
  system: &mut ActorSystem,
  outside: &mut ActorSystem,
  target: &ActorRef,
) -> Arc<Mutex<Vec<&'static str>>> {
  let seen = Arc::new(Mutex::new(Vec::new()));
  for name in ["alice", "bob"] {
    let seen = seen.clone();
    let expected = target.clone();
    let watcher = outside.function_ref(name, move |_: &ActorRef, msg: Message| {
      assert_eq!(msg.downcast_ref::<Terminated>().unwrap().target(), &expected);
      let first = {
        let mut seen = seen.lock().unwrap();
        seen.push(name);
        seen.len() == 1
      };
      if first {
        panic!("first watcher");
      }
    });
    system.watch(&watcher, target);
  }
  seen
}

fn assert_both(seen: &Mutex<Vec<&'static str>>) {
  let mut names = seen.lock().unwrap().clone();
  names.sort_unstable();
  assert_eq!(names, ["alice", "bob"]);
}

#[test]
fn root_watchers_survive_another_watchers_unwind() {
  let mut system = ActorSystem::new("Recovery", Arc::new(Boundary::default()));
  let mut outside = ActorSystem::new("Observers", Arc::new(Boundary::default()));
  let root = system.resolve_actor_ref(&system.dead_letters().path().parent());
  let seen = register_watchers(&mut system, &mut outside, &root);
  let cause = catch_unwind(AssertUnwindSafe(|| system.terminate())).unwrap_err();
  assert_eq!(cause.downcast_ref::<&str>(), Some(&"first watcher"));
  system.terminate();
  assert!(system.is_terminated());
  assert_both(&seen);
}

#[test]
fn fatal_recovery_preserves_the_actor_panic_and_delivers_both_notices() {
  struct Fails;
  impl Actor for Fails {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {
      panic!("actor failed");
    }
  }
  let mut system = ActorSystem::new("FatalRecovery", Arc::new(Boundary::default()));
  let mut outside = ActorSystem::new("Observers", Arc::new(Boundary::default()));
  let target = system.actor_of(Props::new(|| Fails));
  let seen = register_watchers(&mut system, &mut outside, &target);
  system.run_until_idle();
  target.tell("go", system.dead_letters());
  let cause = catch_unwind(AssertUnwindSafe(|| system.run_one())).unwrap_err();
  assert_eq!(cause.downcast_ref::<&str>(), Some(&"actor failed"));

  // Without a kernel catcher a callback can unwind to the host. Its next
  // drive must pick up every remaining notice. std isolates the callbacks.
  #[cfg(not(feature = "std"))]
  {
    if let Err(cause) = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())) {
      assert_eq!(cause.downcast_ref::<&str>(), Some(&"first watcher"));
      system.run_until_idle();
    }
  }
  assert_both(&seen);
  assert!(system.is_terminated());
}
