// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::boxed::Box;
use std::{cell::RefCell, ptr, thread_local};

use super::IdAllocator;

struct ReadProbe {
  allocator: *const IdAllocator,
  observe: Box<dyn FnOnce(u64)>,
}

thread_local! {
  static READ_PROBE: RefCell<Option<ReadProbe>> = const { RefCell::new(None) };
}

impl IdAllocator {
  pub(crate) fn current_value(&self) -> u64 {
    critical_section::with(|token| self.counter.borrow(token).get())
  }
}

pub(crate) fn with_read_probe<R>(
  allocator: &IdAllocator,
  observe: Box<dyn FnOnce(u64)>,
  take: impl FnOnce() -> R,
) -> R {
  struct ClearProbe;

  impl Drop for ClearProbe {
    fn drop(&mut self) {
      READ_PROBE.with_borrow_mut(|slot| *slot = None);
    }
  }

  READ_PROBE.with_borrow_mut(|slot| {
    assert!(slot.is_none(), "a read probe is already installed");
    *slot = Some(ReadProbe { allocator, observe });
  });
  let _clear_on_exit = ClearProbe;
  let result = take();
  READ_PROBE.with_borrow(|slot| assert!(slot.is_none(), "allocator never called the read probe"));
  result
}

pub(super) fn after_read(allocator: &IdAllocator, value: u64) {
  let probe = READ_PROBE.with_borrow_mut(|slot| {
    slot.as_ref().filter(|probe| ptr::eq(probe.allocator, allocator))?;
    slot.take()
  });
  if let Some(probe) = probe {
    (probe.observe)(value);
  }
}
