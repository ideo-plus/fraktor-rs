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

//! The contracts of the actor ports, run against the std and the tokio
//! adaptors (#951, design §7).

/// Runs each contract function of the enclosing module, under the same name,
/// once for each adaptor, in a module named after the adaptor. Each function
/// takes a closure that makes a fresh instance.
macro_rules! contract_tests {
  ($contracts:tt, $($adaptor:ident => $new:expr),+ $(,)?) => {
    $(contract_tests!(@adaptor $adaptor, $new, $contracts);)+
  };
  (@adaptor $adaptor:ident, $new:expr, [$($contract:ident),* $(,)?]) => {
    mod $adaptor {
      use super::*;

      $(
        #[test]
        fn $contract() {
          super::$contract(|| $new);
        }
      )*
    }
  };
}

mod clock;
mod tick_driver;
mod transport;
mod wake_signal;
