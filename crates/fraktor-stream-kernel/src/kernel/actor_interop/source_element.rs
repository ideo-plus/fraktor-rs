// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use core::any::Any;

/// Data the source can move into a downstream port.
pub(crate) enum SourceElement<T> {
  Typed(T),
  Erased(Box<dyn Any + Send>),
}

impl<T: Clone> SourceElement<&T> {
  pub(crate) fn into_owned(self) -> SourceElement<T> {
    match self {
      | Self::Typed(value) => SourceElement::Typed(value.clone()),
      | Self::Erased(value) => SourceElement::Erased(value),
    }
  }
}

impl<T: Any + Send> SourceElement<T> {
  pub(crate) fn into_erased(self) -> Box<dyn Any + Send> {
    match self {
      | Self::Typed(value) => Box::new(value),
      | Self::Erased(value) => value,
    }
  }
}
