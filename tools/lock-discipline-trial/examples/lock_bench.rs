// SPDX-License-Identifier: Apache-2.0

//! Measures what the #1294 detector and the #1293 keys add to a port lock.
//!
//! Run with `cargo run --release --example lock_bench`. Each case takes and
//! releases one lock and bumps a counter inside; the figure is nanoseconds
//! per acquisition, the median of the rounds with the fastest and slowest.

extern crate kernel_test_host;

use std::{
  cell::UnsafeCell,
  hint::black_box,
  sync::{Arc, Barrier, Mutex},
  time::Instant,
};

use fraktor_actor_port::sync::RawLock;
use lock_discipline_trial::{host_context, lock_order, with_root_key, KeyedCell, OwnerCheckedLock, SpinRawLock};

lock_order!(Bench);

const SINGLE_OPS: u64 = 2_000_000;
const SINGLE_ROUNDS: usize = 15;
const THREADS: usize = 4;
const SHARED_OPS: u64 = 200_000;
const SHARED_ROUNDS: usize = 9;

#[derive(Default)]
struct StdRawLock(Mutex<()>);

// SAFETY: one guard at a time, ordered by the mutex, dropped on unwind;
// poison is ignored.
unsafe impl RawLock for StdRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    section();
  }
}

/// A counter behind a port lock, as `LockCell` keeps a value.
struct Counted {
  lock: Box<dyn RawLock>,
  count: UnsafeCell<u64>,
}

// SAFETY: the count is reached only inside the lock's section.
unsafe impl Sync for Counted {}

impl Counted {
  fn new(lock: Box<dyn RawLock>) -> Self {
    Self { lock, count: UnsafeCell::new(0) }
  }

  fn bump(&self) {
    let count = self.count.get();
    // SAFETY: the lock is held while the section runs.
    self.lock.lock(&mut || unsafe { *count += 1 });
  }
}

fn spin_lock() -> Box<dyn RawLock> {
  Box::new(SpinRawLock::default())
}

fn std_lock() -> Box<dyn RawLock> {
  Box::new(StdRawLock::default())
}

fn checked(inner: Box<dyn RawLock>) -> Box<dyn RawLock> {
  Box::new(OwnerCheckedLock::new(inner, "bench"))
}

fn per_op(ops: u64, run: impl FnOnce()) -> f64 {
  let start = Instant::now();
  run();
  start.elapsed().as_nanos() as f64 / ops as f64
}

fn summary(name: &str, mut samples: Vec<f64>) -> String {
  samples.sort_by(f64::total_cmp);
  let median = samples[samples.len() / 2];
  format!("| {name} | {median:.2} | {:.2} | {:.2} |", samples[0], samples[samples.len() - 1])
}

fn single(name: &str, make: impl Fn() -> Box<dyn RawLock>) -> String {
  let samples = (0..SINGLE_ROUNDS)
    .map(|_| {
      let counted = Counted::new(make());
      per_op(SINGLE_OPS, || (0..SINGLE_OPS).for_each(|_| black_box(&counted).bump()))
    })
    .collect();
  summary(name, samples)
}

fn single_spin_mutex() -> String {
  let samples = (0..SINGLE_ROUNDS)
    .map(|_| {
      let mutex = spin::Mutex::new(0_u64);
      per_op(SINGLE_OPS, || (0..SINGLE_OPS).for_each(|_| *black_box(&mutex).lock() += 1))
    })
    .collect();
  summary("spin::Mutex direct", samples)
}

fn single_keyed() -> String {
  let samples = (0..SINGLE_ROUNDS)
    .map(|_| {
      let cell = KeyedCell::<Bench, u64>::new(spin_lock(), 0);
      with_root_key(|key| {
        per_op(SINGLE_OPS, || (0..SINGLE_OPS).for_each(|_| black_box(&cell).with(key, |n, _| *n += 1)))
      })
    })
    .collect();
  summary("KeyedCell over the spin RawLock", samples)
}

fn single_context() -> String {
  let samples = (0..SINGLE_ROUNDS)
    .map(|_| {
      per_op(SINGLE_OPS, || {
        (0..SINGLE_OPS).for_each(|_| {
          black_box(host_context());
        })
      })
    })
    .collect();
  summary("host_context() alone", samples)
}

fn shared(name: &str, make: impl Fn() -> Box<dyn RawLock>) -> String {
  let samples = (0..SHARED_ROUNDS)
    .map(|_| {
      let counted = Arc::new(Counted::new(make()));
      let barrier = Arc::new(Barrier::new(THREADS + 1));
      let workers: Vec<_> = (0..THREADS)
        .map(|_| {
          let counted = Arc::clone(&counted);
          let barrier = Arc::clone(&barrier);
          std::thread::spawn(move || {
            barrier.wait();
            (0..SHARED_OPS).for_each(|_| black_box(&*counted).bump());
          })
        })
        .collect();
      per_op(SHARED_OPS * THREADS as u64, || {
        barrier.wait();
        workers.into_iter().for_each(|worker| worker.join().expect("worker"));
      })
    })
    .collect();
  summary(name, samples)
}

fn main() {
  let mut out = String::new();
  out.push_str(&format!("single thread, {SINGLE_OPS} acquisitions x {SINGLE_ROUNDS} rounds (ns/op)\n"));
  out.push_str("| case | median | min | max |\n|---|---|---|---|\n");
  for line in [
    single_spin_mutex(),
    single("dyn RawLock (spin)", spin_lock),
    single("OwnerCheckedLock (spin)", || checked(spin_lock())),
    single("dyn RawLock (std)", std_lock),
    single("OwnerCheckedLock (std)", || checked(std_lock())),
    single_keyed(),
    single_context(),
  ] {
    out.push_str(&line);
    out.push('\n');
  }
  out.push_str(&format!("\n{THREADS} threads on one lock, {SHARED_OPS} acquisitions each x {SHARED_ROUNDS} rounds (ns/op, wall time / all ops)\n"));
  out.push_str("| case | median | min | max |\n|---|---|---|---|\n");
  for line in [
    shared("dyn RawLock (spin)", spin_lock),
    shared("OwnerCheckedLock (spin)", || checked(spin_lock())),
    shared("dyn RawLock (std)", std_lock),
    shared("OwnerCheckedLock (std)", || checked(std_lock())),
  ] {
    out.push_str(&line);
    out.push('\n');
  }
  std::io::Write::write_all(&mut std::io::stdout(), out.as_bytes()).expect("stdout");
}
