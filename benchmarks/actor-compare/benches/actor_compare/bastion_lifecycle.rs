// SPDX-License-Identifier: Apache-2.0

use std::{
  env::current_exe,
  io::{stdin, stdout, Read, Write},
  path::Path,
  process::{exit, Command, Stdio},
  thread::{sleep, spawn},
  time::{Duration, Instant},
};

use criterion::Bencher;

use super::{
  bastion_backend::BastionBench,
  scenarios::{spawn_lifecycle_batch, ACTORS},
};

pub(super) const BATCH_ARG: &str = "--measure-bastion-lifecycle-batch";
const CHILD_TIMEOUT: Duration = Duration::from_secs(90);

pub(super) fn benchmark(bencher: &mut Bencher<'_>) {
  let binary = current_exe().expect("locate the benchmark executable");
  bencher.iter_custom(|iterations| (0..iterations).map(|_| measure_child(&binary)).sum());
}

// Bastion's process-global supervisor retains stopped groups.
fn measure_child(binary: &Path) -> Duration {
  let mut child = Command::new(binary)
    .arg(BATCH_ARG)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .spawn()
    .expect("start Bastion lifecycle child");
  let deadline = Instant::now() + CHILD_TIMEOUT;
  while child.try_wait().expect("check Bastion lifecycle child").is_none() {
    if Instant::now() >= deadline {
      child.kill().expect("kill timed-out Bastion lifecycle child");
      child.wait().expect("reap timed-out Bastion lifecycle child");
      panic!("Bastion lifecycle child timed out after {CHILD_TIMEOUT:?}");
    }
    sleep(Duration::from_millis(5));
  }

  let output = child.wait_with_output().expect("read Bastion lifecycle result");
  assert!(output.status.success(), "Bastion lifecycle child exited with {}", output.status);
  let nanos = u64::from_le_bytes(output.stdout.try_into().expect("Bastion lifecycle duration"));
  Duration::from_nanos(nanos)
}

pub(super) fn measure_batch() {
  // The parent holds the write end until it exits or the batch finishes.
  drop(spawn(|| {
    drop(stdin().lock().read_exact(&mut [0]));
    exit(1);
  }));
  let mut backend = BastionBench::new();
  spawn_lifecycle_batch(&mut backend, 1);
  let start = Instant::now();
  spawn_lifecycle_batch(&mut backend, ACTORS);
  let elapsed = start.elapsed();
  BastionBench::stop_system();

  let nanos = u64::try_from(elapsed.as_nanos()).expect("Bastion lifecycle duration in nanoseconds");
  stdout().lock().write_all(&nanos.to_le_bytes()).expect("report Bastion lifecycle duration");
}
