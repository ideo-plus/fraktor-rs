// The `links` key in Cargo.toml needs a build script. The key is what makes
// Cargo refuse two crates that would both define the execution host symbol
// (design §2.8, #999); the script itself has nothing to do.
fn main() {}
