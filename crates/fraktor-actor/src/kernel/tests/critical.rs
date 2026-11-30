// SPDX-License-Identifier: Apache-2.0

use super::checks;

#[derive(Clone, Copy)]
pub enum Use {
  ActorId,
  SpawnName,
  ListId,
}

// Run once for each use, binding `take` to the same checked operation and panic
// path as the corresponding production caller. `new` creates an isolated counter.
pub fn assert_critical_section<C: Sync>(
  kind: Use,
  new: impl Fn(u64) -> C,
  take: impl Fn(&C) -> u64 + Sync,
  read: impl Fn(&C) -> u64,
) {
  let at_limit = new(checks::EXHAUSTION_START);
  let message = match kind {
    | Use::ListId => Some(checks::LIST_PANIC),
    | Use::ActorId | Use::SpawnName => None,
  };
  checks::exhaustion(|| take(&at_limit), || read(&at_limit), message);

  let at_carry = new(checks::CARRY_START);
  checks::carry(|| take(&at_carry));

  let shared = new(checks::CARRY_START);
  checks::concurrent(|| take(&shared));
}
