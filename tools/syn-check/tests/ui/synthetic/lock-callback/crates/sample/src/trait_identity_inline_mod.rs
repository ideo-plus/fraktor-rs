pub fn with_inline_mod() {
  mod local {
    use std::sync::Mutex;

    mod defs {
      pub trait Callback: Fn() {}
    }

    use self::defs::Callback;

    pub struct Holder<T: Callback> {
      held: Mutex<Option<T>>,
    }

    impl<T: Callback> Holder<T> {
      pub fn set(&self, h: T) {
        *self.held.lock().unwrap() = Some(h);
      }
    }
  }
}
