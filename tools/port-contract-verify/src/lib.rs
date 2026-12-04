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

//! The contracts of the actor ports, run against each adaptor that implements
//! them (#931 S11, #951, design §7).
//!
//! The tests are in `tests/port_contract/`: one module per port, holding a
//! function per clause of the contract, generic over the implementation, and
//! a test per adaptor for each. The crate stands outside the root workspace
//! while the tokio adaptor does; #931 S10 moves the tests to the bundle.
