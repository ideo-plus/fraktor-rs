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

//! The old `fraktor_actor::kernel` paths of the types that moved to
//! `fraktor-actor-port` name the same types at the port's new paths: at its
//! root for a group of one type, and under the group for the others (#931 S6c,
//! #1010). `TickOutcome` is only public with `test-support`; `tick_outcome.rs`
//! checks it.

use fraktor_actor::kernel as old;

/// Passes a value of the old path's type where the port's type is expected;
/// it only compiles when the two are the same type.
macro_rules! same_type {
  ($($old:ty => $new:ty),+ $(,)?) => {
    $(
      const _: fn($old) -> $new = |value| value;
    )+
  };
}

/// Asks for the port's trait of anything that has the old path's trait; it
/// only compiles when the two are the same trait.
macro_rules! same_trait {
  ($($old:path => $new:path),+ $(,)?) => {
    $(
      const _: () = {
        fn _check<T: ?Sized + $old>(value: &T) {
          fn needs<U: ?Sized + $new>(_: &U) {}
          needs(value);
        }
      };
    )+
  };
}

same_trait!(
  old::Clock => fraktor_actor_port::Clock,
  old::actor::DeadLetterTrampoline => fraktor_actor_port::DeadLetterTrampoline,
  old::dispatch::WakeSignal => fraktor_actor_port::WakeSignal,
  old::io::dns::HostDnsConfiguration => fraktor_actor_port::dns::HostDnsConfiguration,
  old::io::dns::IdGenerator => fraktor_actor_port::id::IdGenerator,
  old::supervision::FailureCatcher => fraktor_actor_port::supervision::FailureCatcher,
  old::sync::LockFactory => fraktor_actor_port::sync::LockFactory,
  old::sync::RawLock => fraktor_actor_port::sync::RawLock,
);

same_type!(
  old::actor::DeadLetterJob => fraktor_actor_port::DeadLetterJob,
  old::io::dns::IdGenerationError => fraktor_actor_port::id::IdGenerationError,
  old::io::dns::IdGeneratorPolicy => fraktor_actor_port::id::IdGeneratorPolicy,
  old::io::dns::NameserverAddressError => fraktor_actor_port::dns::NameserverAddressError,
  old::io::dns::ResolvConf => fraktor_actor_port::dns::ResolvConf,
  old::io::dns::ResolvConfParseError => fraktor_actor_port::dns::ResolvConfParseError,
  old::io::dns::ResolvConfParser => fraktor_actor_port::dns::ResolvConfParser,
  old::supervision::RunOutcome => fraktor_actor_port::supervision::RunOutcome,
);

#[test]
fn values_built_through_the_old_paths_are_the_port_s_types() {
  let policy: fraktor_actor_port::id::IdGeneratorPolicy = old::io::dns::IdGeneratorPolicy::SecureRandom;
  let conf: fraktor_actor_port::dns::ResolvConf = old::io::dns::ResolvConf::new(Vec::new(), 2);
  assert_eq!(policy, fraktor_actor_port::id::IdGeneratorPolicy::SecureRandom);
  assert_eq!(conf.ndots(), 2);
}
