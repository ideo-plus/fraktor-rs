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

//! With `test-support`, the old path of `TickOutcome` still names the type that
//! moved to `fraktor-actor-port` (#931 S6b, #942). Without the feature the old
//! path is not public; the doc test on `tick_outcome_is_private_without_test_support`
//! in `src/lib.rs` checks that.

#![cfg(feature = "with-test-support")]

use fraktor_actor::kernel::scheduler::TickOutcome as OldPath;

#[test]
fn the_old_path_names_the_type_of_the_port() {
  fn through_the_port(outcome: OldPath) -> fraktor_actor_port::scheduler::TickOutcome {
    outcome
  }
  assert_eq!(through_the_port(OldPath::Advanced), fraktor_actor_port::scheduler::TickOutcome::Advanced);
}
