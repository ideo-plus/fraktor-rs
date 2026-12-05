//! The envelope a typed message travels in through the kernel.

use spin::Mutex;

/// A typed message on its way through the kernel, taken out once.
///
/// The kernel carries a message as a value that is `Send + Sync` and can be
/// read only by reference, while a typed actor takes its messages by value
/// and asks only `Send` of them. The actor that receives the envelope takes
/// the message out; every other holder of the envelope, such as the dead
/// letters of an actor that has stopped, finds the message still inside.
pub(crate) struct CarriedMessage<T> {
  message: Mutex<Option<T>>,
}

impl<T> CarriedMessage<T> {
  /// Puts `message` in an envelope.
  pub(crate) const fn new(message: T) -> Self {
    Self { message: Mutex::new(Some(message)) }
  }

  /// Returns an envelope whose message has already been taken.
  ///
  /// A behavior takes its message by value, so once it has answered
  /// `unhandled` the actor no longer holds the message: the
  /// `UnhandledMessage` it publishes carries this envelope.
  pub(crate) const fn empty() -> Self {
    Self { message: Mutex::new(None) }
  }

  /// Takes the message out, leaving the envelope empty.
  pub(crate) fn take(&self) -> Option<T> {
    self.message.lock().take()
  }
}
