use core::num::NonZeroUsize;
use std::sync::mpsc;
use std::time::Duration;

use fraktor_actor_port::DispatcherExecutorFactory;

use super::ThreadPoolExecutorFactory;

#[test]
fn each_executor_names_its_threads_after_the_name_it_was_made_with() {
  let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap());
  let executor = factory.create("Factory-my.dispatcher");
  let (names, named) = mpsc::channel();
  executor
    .execute(Box::new(move || names.send(std::thread::current().name().map(str::to_owned)).unwrap()))
    .unwrap_or_else(|_| panic!("a new pool takes tasks"));
  assert_eq!(named.recv_timeout(Duration::from_secs(5)).unwrap().as_deref(), Some("Factory-my.dispatcher-1"));
}
