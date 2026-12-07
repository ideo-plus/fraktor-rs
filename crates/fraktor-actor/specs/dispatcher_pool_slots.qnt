// SPDX-License-Identifier: Apache-2.0
// The slots of the executors of a system's dispatchers, as pinned actors come
// and go (#1565; crates/fraktor-actor-kernel/src/kernel/dispatch/dispatcher_pool.rs,
// `DispatcherPool::add`, `park` and `remove`).
//
// A pinned actor gets an executor of its own in a new slot when it is made
// (`add`), and the slot leaves when the actor stops (`remove`). A ticket that
// found no runnable task is kept for its slot (`park`) and handed over later.
// Before #1565 a removed slot stayed in the table, with the tickets kept for
// it: the table grew with every pinned actor ever made, and a ticket of a
// stopped actor kept counting. A slot is also never given to a second
// executor, so that a ticket made for a stopped actor never runs another
// actor's work.
//
// The model makes two pinned actors, one after the other. `nextSlot` is the slot
// the next one gets; slot 0 is the default dispatcher's and never leaves.
module dispatcher_pool_slots {
  var live1: bool
  var live2: bool
  var kept1: int
  var kept2: int
  var nextSlot: int

  action init = all {
    live1' = false, live2' = false, kept1' = 0, kept2' = 0, nextSlot' = 1,
  }

  action addPinned = all {
    nextSlot <= 2,
    live1' = (live1 or nextSlot == 1),
    live2' = (live2 or nextSlot == 2),
    nextSlot' = nextSlot + 1,
    kept1' = kept1, kept2' = kept2,
  }

  // A ticket is kept only while its slot has an executor.
  action parkFirst = all {
    kept1' = if (live1) kept1 + 1 else kept1,
    live1' = live1, live2' = live2, kept2' = kept2, nextSlot' = nextSlot,
  }

  action parkSecond = all {
    kept2' = if (live2) kept2 + 1 else kept2,
    live1' = live1, live2' = live2, kept1' = kept1, nextSlot' = nextSlot,
  }

  // The slot leaves with the tickets kept for it, in one step.
  action removeFirst = all {
    live1,
    live1' = false, kept1' = 0,
    live2' = live2, kept2' = kept2, nextSlot' = nextSlot,
  }

  action removeSecond = all {
    live2,
    live2' = false, kept2' = 0,
    live1' = live1, kept1' = kept1, nextSlot' = nextSlot,
  }

  action idle = all {
    live1' = live1, live2' = live2, kept1' = kept1, kept2' = kept2, nextSlot' = nextSlot,
  }

  action step = any { addPinned, parkFirst, parkSecond, removeFirst, removeSecond, idle }

  val invariant = all {
    not(live1) implies kept1 == 0,
    not(live2) implies kept2 == 0,
    // A slot not handed out yet holds no executor: slots are not reused.
    live1 implies nextSlot > 1,
    live2 implies nextSlot > 2,
    kept1 >= 0, kept2 >= 0,
  }

  run removedSlotsLeaveTheTableTest = init.then(addPinned).then(parkFirst).then(removeFirst).then(parkFirst)
    .then(addPinned).then(parkSecond)
    .expect(not(live1) and kept1 == 0 and live2 and kept2 == 1 and nextSlot == 3 and invariant)
}
