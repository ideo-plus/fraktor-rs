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

//! The error of a blocking wait for the end of a system moved from the adaptor
//! to the kernel (#931 S7, #947). With `std`, its old path names the kernel's
//! type, and `ActorSystem::close` answers with it. Without `std`, neither path
//! nor `close` is offered; the doc tests in `src/lib.rs` check that.

#![cfg(feature = "std")]

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor_system::{ActorSystem, TerminationWaitError};

/// Passes a value of the old path's type where the kernel's type is expected;
/// it only compiles when the two are the same type.
const _: fn(fraktor_actor::adaptor::TerminationWaitError) -> TerminationWaitError = |value| value;

#[test]
fn a_value_built_through_the_old_path_is_the_kernel_s_error() {
  let error: TerminationWaitError = fraktor_actor::adaptor::TerminationWaitError::WaitTimedOut;

  assert_eq!(error.to_string(), "the actor system did not terminate within the wait limit");
}

#[test]
fn close_ends_the_system_and_answers_with_the_kernel_s_error_type() {
  let mut system = ActorSystem::new("TerminationWaitPaths", Arc::new(ChannelBoundary::new()));

  let closed: Result<(), fraktor_actor::adaptor::TerminationWaitError> = system.close();

  assert_eq!(closed, Ok(()));
  assert!(system.when_terminated().is_completed());
}
