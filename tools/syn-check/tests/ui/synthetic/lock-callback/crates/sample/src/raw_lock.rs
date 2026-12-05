// RawLock を実装する impl の lock の本体だけは対象外。同じ impl のほかのメソッドと、
// ほかの trait や固有の impl の lock は対象のまま。
use spin::Mutex;

pub unsafe trait RawLock {
  fn lock(&self, section: &mut dyn FnMut());
  fn lock_twice(&self, section: &mut dyn FnMut());
}

pub trait Section {
  fn lock(&self, section: &mut dyn FnMut());
}

struct SpinRawLock(Mutex<()>);

unsafe impl RawLock for SpinRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock();
    section();
  }

  fn lock_twice(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock();
    section();
    section();
  }
}

impl Section for SpinRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock();
    section();
  }
}

impl SpinRawLock {
  pub fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock();
    section();
  }
}
