// SPDX-License-Identifier: Apache-2.0

//! Use in a separate host test executable with `critical-section/restore-state-bool`.

use std::{
  cell::{Cell, RefCell},
  panic::{catch_unwind, resume_unwind, set_hook, take_hook, AssertUnwindSafe},
  rc::Rc,
  sync::{mpsc, Mutex, MutexGuard, PoisonError},
  thread,
  time::Duration,
};

use critical_section::{Impl, RawRestoreState};

pub const START: u64 = 0xffff_ffff;

static CORE: Mutex<()> = Mutex::new(());
thread_local! {
  static MASK: RefCell<Option<MutexGuard<'static, ()>>> = const { RefCell::new(None) };
  static PENDING: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

fn masked() -> bool {
  MASK.with(|mask| mask.borrow().is_some())
}

fn pending() -> bool {
  PENDING.with(|pending| pending.borrow().is_some())
}

fn dispatch() {
  if !masked() {
    if let Some(irq) = PENDING.with(|pending| pending.borrow_mut().take()) {
      irq();
    }
  }
}

struct ModelProvider;
critical_section::set_impl!(ModelProvider);

// The outermost acquisition holds CORE until its paired release. Nested
// acquisitions retain the guard and return a token recording the prior mask.
unsafe impl Impl for ModelProvider {
  unsafe fn acquire() -> RawRestoreState {
    let was_masked = masked();
    if !was_masked {
      let guard = CORE.lock().unwrap_or_else(PoisonError::into_inner);
      MASK.with(|mask| *mask.borrow_mut() = Some(guard));
    }
    was_masked
  }

  unsafe fn release(was_masked: RawRestoreState) {
    if !was_masked {
      MASK.with(|mask| *mask.borrow_mut() = None);
      // Deliver immediately when the model becomes unmasked. An update that
      // happens after release is too late for this handler to see it.
      dispatch();
    }
  }
}

pub fn within_deadline(run: impl FnOnce() + Send + 'static) {
  let (done, result) = mpsc::sync_channel(1);
  thread::spawn(move || {
    done.send(catch_unwind(AssertUnwindSafe(run))).ok();
  });
  if let Err(panic) = result.recv_timeout(Duration::from_secs(5)).expect("thread and IRQ allocations must complete") {
    resume_unwind(panic);
  }
}

// Both closures must allocate from the same fresh production counter seeded with START.
// The read callback runs exactly between the real load and store operations.
pub fn assert_irq_order(
  outer_mask: bool,
  take_with_read_probe: impl FnOnce(Box<dyn FnOnce(u64)>) -> u64,
  irq_take: impl FnOnce() -> u64 + 'static,
) {
  let irq_value = Rc::new(Cell::new(None));
  let probe_value = Rc::clone(&irq_value);
  let irq_result = Rc::clone(&irq_value);
  let handler: Box<dyn FnOnce()> = Box::new(move || irq_result.set(Some(irq_take())));

  assert!(!masked());
  assert!(!pending());
  let take = || {
    let thread_value = take_with_read_probe(Box::new(move |old| {
      assert_eq!(old, START);
      PENDING.with(|pending| *pending.borrow_mut() = Some(handler));
      dispatch();
      assert!(masked(), "the read and pending IRQ must be inside the section");
      assert!(pending());
      assert_eq!(probe_value.get(), None);
    }));
    assert_eq!(thread_value, START);
  };

  if outer_mask {
    critical_section::with(|_| {
      take();
      assert!(masked(), "inner release must preserve the outer mask");
      assert!(pending());
      assert_eq!(irq_value.get(), None);
    });
  } else {
    take();
  }

  assert!(!masked(), "the original unmasked state must be restored");
  assert_eq!(irq_value.get(), Some(0x1_0000_0000));
  assert!(!pending());
}

// One test in the isolated model executable owns the process-wide panic hook.
// The hook observes the mask before unwinding can release a guard.
pub fn assert_panic_restores_mask(take: impl Fn() -> u64, read: impl Fn() -> u64, purpose: &str) {
  thread_local! {
    static MASK_AT_PANIC: Cell<Option<bool>> = const { Cell::new(None) };
  }

  let verify = |outer_mask| {
    let previous_hook = take_hook();
    MASK_AT_PANIC.with(|seen| seen.set(None));
    set_hook(Box::new(|_| MASK_AT_PANIC.with(|seen| seen.set(Some(masked())))));
    let panic = catch_unwind(AssertUnwindSafe(&take));
    set_hook(previous_hook);

    panic.expect_err("allocation at MAX must panic");
    let observed = MASK_AT_PANIC.with(Cell::take);
    assert_eq!(observed, Some(outer_mask), "{purpose}: mask when the panic starts");
    assert_eq!(masked(), outer_mask, "{purpose}: mask after catching the panic");
    assert_eq!(read(), u64::MAX, "{purpose}: counter after the panic");
  };

  assert!(!masked());
  verify(false);
  critical_section::with(|_| verify(true));
  assert!(!masked());
}
