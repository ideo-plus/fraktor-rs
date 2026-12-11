// SPDX-License-Identifier: Apache-2.0

use syn_check::non_wall_clock_call_sites;

#[test]
fn nested_fn_inherits_enclosing_block_items() {
  let src = r#"
fn sleep(_d: Duration) {}
fn outer() {
  fn sleep(d: Duration) { std::thread::sleep(d); }
  fn run() { sleep(Duration::from_millis(10)); }
  run();
}
"#;
  assert!(non_wall_clock_call_sites(src).is_empty());
}

#[test]
fn block_use_hoists_above_earlier_call() {
  let src = r#"
fn sleep(_d: Duration) {}
fn test_hoist() {
  sleep(Duration::from_millis(10));
  use std::thread::sleep;
}
"#;
  assert!(non_wall_clock_call_sites(src).is_empty());
}

#[test]
fn macro_calling_wall_clock_wait_marks_helper_unsafe() {
  let src = r#"
fn wait(d: Duration) {
  assert!({ std::thread::sleep(d); true });
}
fn run() { wait(Duration::from_millis(10)); }
"#;
  assert!(non_wall_clock_call_sites(src).is_empty());
}

#[test]
fn qualified_self_call_does_not_resolve_to_free_fn() {
  let src = r#"
fn sleep(_d: Duration) {}
struct Real;
impl Real { fn sleep(d: Duration) { std::thread::sleep(d); } }
fn run() { <Real>::sleep(Duration::from_millis(10)); }
"#;
  assert!(non_wall_clock_call_sites(src).is_empty());
}

#[test]
fn if_let_chain_updates_env_for_rhs_condition() {
  let src = r#"
struct FakeClock;
impl FakeClock { fn recv_timeout(&self, _d: Duration) -> Result<(), ()> { Ok(()) } }
fn run(opt: Option<std::sync::mpsc::Receiver<()>>) {
  let x = FakeClock;
  if let Some(x) = opt && x.recv_timeout(Duration::from_millis(10)).is_ok() {}
}
"#;
  assert!(non_wall_clock_call_sites(src).is_empty());
}

#[test]
fn child_module_free_fn_propagates_wall_clock() {
  let real_src = r#"
mod clock {
  pub fn pause(d: Duration) { std::thread::sleep(d); }
}
fn wait(d: Duration) { clock::pause(d); }
fn run() { wait(Duration::from_millis(10)); }
"#;
  assert!(non_wall_clock_call_sites(real_src).is_empty());

  let virtual_src = r#"
mod clock {
  pub fn pause(_d: Duration) {}
}
fn wait(d: Duration) { clock::pause(d); }
fn run() { wait(Duration::from_millis(10)); }
"#;
  assert_eq!(non_wall_clock_call_sites(virtual_src).len(), 1);
}
