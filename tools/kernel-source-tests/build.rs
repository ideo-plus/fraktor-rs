//! Declares the cfg the kernel builds its blocking waits under, which stays off
//! here: the kernel's source is built without the standard library.

fn main() {
  println!("cargo::rustc-check-cfg=cfg(fraktor_blocking_api)");
}
