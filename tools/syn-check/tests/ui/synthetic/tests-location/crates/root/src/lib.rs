//! crate の根で、試験のビルドにだけ std をつなぐ宣言は、試験の組み立てとして通る。
#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;

#[cfg(all(test, not(feature = "std")))]
extern crate std;

#[cfg(test)]
extern crate std;

// 次は違反になる。
#[cfg(not(test))]
extern crate std;

#[cfg(any(test, feature = "host"))]
extern crate std;

#[cfg(all(test, not(feature = "std")))]
extern crate std as host;

#[cfg(test)]
extern crate alloc as test_alloc;

#[cfg(test)]
#[macro_use]
extern crate std;

#[cfg(test)]
use std::vec::Vec;

#[cfg(test)]
mod host {
    extern crate std;

    pub fn run() {}
}

#[cfg(all(test, not(feature = "std")))]
fn link_std() {
    extern crate std;
}
