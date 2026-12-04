// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The contract of `Clock`.

use std::thread;
use std::time::Duration;

use fraktor_actor_adaptor_std::SystemClock;
use fraktor_actor_adaptor_tokio::TokioClock;
use fraktor_actor_port::Clock;
use tokio::runtime::{Builder, Runtime};

contract_tests! {
  [
    the_time_never_goes_back,
    the_time_moves_on_as_the_thread_sleeps,
  ],
  adaptor_std => SystemClock::new(),
  adaptor_tokio => TokioClockOnRuntime::new(),
}

/// The tokio clock with the runtime it reads. The fields drop in order, so
/// the clock is dropped before the runtime.
struct TokioClockOnRuntime {
  clock: TokioClock,
  _runtime: Runtime,
}

impl TokioClockOnRuntime {
  fn new() -> Self {
    let runtime = Builder::new_current_thread().enable_time().build().expect("the runtime builds");
    Self { clock: TokioClock::new(runtime.handle()), _runtime: runtime }
  }
}

impl Clock for TokioClockOnRuntime {
  fn monotonic(&self) -> Duration {
    self.clock.monotonic()
  }
}

fn the_time_never_goes_back<C: Clock>(new: impl Fn() -> C) {
  let clock = new();
  let mut last = clock.monotonic();

  for _ in 0..1000 {
    let now = clock.monotonic();
    assert!(now >= last, "the time went back from {last:?} to {now:?}");
    last = now;
  }
}

fn the_time_moves_on_as_the_thread_sleeps<C: Clock>(new: impl Fn() -> C) {
  const SLEEP: Duration = Duration::from_millis(20);
  let clock = new();
  let before = clock.monotonic();

  thread::sleep(SLEEP);
  assert!(clock.monotonic() - before >= SLEEP);
}
