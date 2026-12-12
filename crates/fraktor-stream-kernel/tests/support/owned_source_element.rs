// SPDX-License-Identifier: Apache-2.0

use fraktor_stream_kernel::kernel::{error::StreamError, shape::InletId, stage::StageContext};

pub(crate) struct OwnedSourceElement(pub(crate) i64);

impl OwnedSourceElement {
  pub(crate) fn grab(cx: &mut StageContext<'_>, inlet: InletId) -> Result<i64, StreamError> {
    let value = cx.grab_any(inlet).expect("pushed element");
    match value.downcast::<Self>() {
      | Ok(value) => Ok(value.0),
      | Err(value) => value
        .downcast::<i64>()
        .map(|value| *value)
        .map_err(|_| StreamError::from_message("unexpected actor-ref source element")),
    }
  }
}
