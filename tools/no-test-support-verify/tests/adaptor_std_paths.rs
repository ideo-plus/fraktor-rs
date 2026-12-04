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

//! The old `fraktor_actor::adaptor` paths of the types that moved to
//! `fraktor-actor-adaptor-std` name the same types (#931 S6b, #946). A value
//! built through an old path is used as the new crate's type as it is.

#![cfg(feature = "std")]

use fraktor_actor::adaptor as old;

/// Passes a value of the old path's type where the new crate's type is
/// expected; it only compiles when the two are the same type.
macro_rules! same_type {
  ($($name:ident),+ $(,)?) => {
    $(
      const _: fn(old::$name) -> fraktor_actor_adaptor_std::$name = |value| value;
    )+
  };
}

same_type!(
  CondvarSignal,
  RandomIdGenerator,
  RevolverSchedulerDriver,
  SenderThreadTrampoline,
  StdLockFactory,
  SystemClock,
  SystemHostDnsConfiguration,
  UnsupportedHostDnsPlatformError,
  UnsupportedIdGeneratorPolicyError,
  UnwindCatcher,
);

#[test]
fn values_built_through_the_old_paths_are_the_new_crate_s_types() {
  let catcher: fraktor_actor_adaptor_std::UnwindCatcher = old::UnwindCatcher;
  let clock: fraktor_actor_adaptor_std::SystemClock = old::SystemClock::new();
  let signal: fraktor_actor_adaptor_std::CondvarSignal = old::CondvarSignal::new();
  let locks: fraktor_actor_adaptor_std::StdLockFactory = old::StdLockFactory;
  let trampoline: fraktor_actor_adaptor_std::SenderThreadTrampoline = old::SenderThreadTrampoline::new();
  let ids: Result<
    fraktor_actor_adaptor_std::RandomIdGenerator,
    fraktor_actor_adaptor_std::UnsupportedIdGeneratorPolicyError,
  > = old::RandomIdGenerator::new(fraktor_actor_port::IdGeneratorPolicy::SecureRandom);
  assert!(ids.is_ok());
  drop((catcher, clock, signal, locks, trampoline));
}
