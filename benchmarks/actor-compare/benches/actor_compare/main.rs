// SPDX-License-Identifier: Apache-2.0

use std::{
  env::{args_os, var_os},
  time::Duration,
};

use criterion::{Bencher, Criterion, SamplingMode, Throughput};
use fraktor_actor_adaptor_tokio::TokioSpawner;
use tokio::runtime::{Builder, Runtime};

mod actix_backend;
mod axiom_backend;
mod bastion_backend;
mod bastion_lifecycle;
mod fraktor_backend;
mod kameo_backend;
mod protocol;
mod ractor_backend;
mod riker_backend;
mod scenarios;
mod xtra_backend;

use actix_backend::Actix;
use axiom_backend::Axiom;
use bastion_backend::BastionBench;
use bastion_lifecycle::BATCH_ARG;
use fraktor_backend::{FraktorClassic, FraktorTyped};
use kameo_backend::Kameo;
use protocol::Backend;
use ractor_backend::Ractor;
use riker_backend::Riker;
use scenarios::{mpsc_contention, ping_pong, spawn_lifecycle, tell_throughput, ACTORS, MESSAGES, ROUNDS};
use xtra_backend::Xtra;

type BackendFactory = fn(&Runtime) -> Box<dyn Backend>;
type Scenario = fn(&mut Bencher<'_>, &mut dyn Backend);

const BACKENDS: [(&str, BackendFactory); 11] = [
  ("fraktor_classic_std", |_| Box::new(FraktorClassic::new(None))),
  ("fraktor_typed_std", |_| Box::new(FraktorTyped::new(None))),
  ("fraktor_classic_tokio", |rt| Box::new(FraktorClassic::new(Some(TokioSpawner::new(rt.handle()))))),
  ("fraktor_typed_tokio", |rt| Box::new(FraktorTyped::new(Some(TokioSpawner::new(rt.handle()))))),
  ("actix", |_| Box::new(Actix::new())),
  ("ractor", |rt| Box::new(Ractor(rt.handle().clone()))),
  ("kameo", |_| Box::new(Kameo)),
  ("bastion", |_| Box::new(BastionBench::new())),
  ("riker", |_| Box::new(Riker::new())),
  ("axiom", |_| Box::new(Axiom::new())),
  ("xtra", |_| Box::new(Xtra)),
];

const SCENARIOS: [(&str, usize, Scenario); 4] = [
  ("ping_pong", ROUNDS, ping_pong),
  ("tell_throughput", MESSAGES, tell_throughput),
  ("mpsc_contention", MESSAGES, mpsc_contention),
  ("spawn_lifecycle", ACTORS, spawn_lifecycle),
];

fn main() {
  let tokio_executor = Builder::new_multi_thread()
    .worker_threads(1)
    .max_blocking_threads(1)
    .thread_name("compare-tokio")
    .enable_time()
    .build()
    .expect("create Tokio runtime");
  let _entered = tokio_executor.enter();
  if args_os().nth(1).is_some_and(|arg| arg == BATCH_ARG) {
    bastion_lifecycle::measure_batch();
    return;
  }

  let mut criterion = Criterion::default()
    .sample_size(15)
    .warm_up_time(Duration::from_millis(500))
    .measurement_time(Duration::from_secs(1))
    .configure_from_args();
  let mut backends = BACKENDS;
  if var_os("ACTOR_COMPARE_REVERSE").is_some() {
    backends.reverse();
  }
  for (name, elements, run) in SCENARIOS {
    let mut group = criterion.benchmark_group(name);
    group.sampling_mode(SamplingMode::Flat).throughput(Throughput::Elements(elements as u64));
    for (label, init) in backends {
      if name == "mpsc_contention" && label == "axiom" && !cfg!(feature = "axiom-mpsc") {
        continue;
      }
      if name == "spawn_lifecycle" && label == "bastion" {
        group.bench_function(label, bastion_lifecycle::benchmark);
        continue;
      }
      let mut backend = None;
      group.bench_function(label, |bencher| {
        run(bencher, backend.get_or_insert_with(|| init(&tokio_executor)).as_mut());
      });
      if let Some(backend) = backend {
        backend.shutdown();
      }
    }
    group.finish();
  }
  BastionBench::stop_system();
  criterion.final_summary();
}
