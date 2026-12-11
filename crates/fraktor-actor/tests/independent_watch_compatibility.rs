use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
struct Passive;

impl Actor for Passive {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn assert_unknown_watch_terminates(spec: &mut FraktorSpec, target: &ActorRef) {
  let mut probe = TestProbe::with_name(spec.system_mut(), "watcher");
  probe.watch(target);
  let termination = probe.expect_msg_terminated_within(Duration::from_millis(100));
  assert_eq!(termination.target(), target);
  assert!(!termination.existence_confirmed());
  assert!(!termination.address_terminated());
}

#[test]
fn an_actor_of_another_system_is_watched_across_systems_until_it_stops() {
  let mut local = FraktorSpec::new("WatchLocal");
  let mut other = FraktorSpec::new("WatchOther");
  let target = other.system_mut().actor_of(Props::new(|| Passive));
  let mut probe = TestProbe::with_name(local.system_mut(), "watcher");
  probe.watch(&target);
  other.system_mut().run_until_idle();
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
  other.system_mut().stop(&target);
  other.system_mut().run_until_idle();
  let termination = probe.expect_msg_terminated_within(Duration::from_millis(200));
  assert_eq!(termination.target(), &target);
  assert!(termination.existence_confirmed());
  assert!(!termination.address_terminated());
}

#[test]
fn watching_an_already_stopped_function_reference_still_reports_termination() {
  let mut spec = FraktorSpec::new("WatchFunction");
  let target = spec.system_mut().function_ref("function", |_, _| {});
  spec.system_mut().stop(&target);
  assert_unknown_watch_terminates(&mut spec, &target);
}
