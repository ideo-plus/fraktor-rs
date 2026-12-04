//! The re-exports through which `fraktor-actor` keeps the old paths of the
//! types that #931 stage S1 (#940) moved to `fraktor-actor-port`.
//!
//! The rule forbids re-exporting from another crate. These re-exports are the
//! one exception: each entry names one file of `fraktor-actor` and one item of
//! the port crate, and a re-export passes only when it matches an entry
//! exactly and `fraktor-actor` depends on the workspace's own port crate.

use std::{
  fs,
  path::{Path, PathBuf},
};

/// The port crate, as a path in a `use`.
const PORT_CRATE: &str = "fraktor_actor_port";
/// The port package, as its manifest names it.
const PORT_PACKAGE: &str = "fraktor-actor-port";
/// The directory of the only crate that may re-export from the port crate.
const REEXPORTING_CRATE: &str = "fraktor-actor";
/// The only form of the dependency that names the workspace's port crate.
const WORKSPACE_DEPENDENCY: &str = r#"fraktor-actor-port = { path = "../fraktor-actor-port" }"#;

/// The file under the crate directory, and the item it re-exports.
const ALLOWED: [(&str, &str); 11] = [
  ("src/kernel.rs", "Clock"),
  ("src/kernel/actor.rs", "DeadLetterJob"),
  ("src/kernel/actor.rs", "DeadLetterTrampoline"),
  ("src/kernel/dispatch.rs", "WakeSignal"),
  ("src/kernel/io/dns.rs", "IdGenerationError"),
  ("src/kernel/io/dns.rs", "IdGenerator"),
  ("src/kernel/io/dns.rs", "IdGeneratorPolicy"),
  ("src/kernel/supervision.rs", "FailureCatcher"),
  ("src/kernel/supervision.rs", "RunOutcome"),
  ("src/kernel/sync.rs", "LockFactory"),
  ("src/kernel/sync.rs", "RawLock"),
];

/// Whether `file` may re-export the one name `binding` through `segments`.
pub(super) fn is_allowed(file: &Path, segments: &[String], binding: &str) -> bool {
  let [krate, item] = segments else {
    return false;
  };
  if krate != PORT_CRATE || item != binding {
    return false;
  }
  let Some(crate_dir) = crate_dir(file) else {
    return false;
  };
  if crate_dir.file_name().and_then(|name| name.to_str()) != Some(REEXPORTING_CRATE) {
    return false;
  }
  let Ok(relative) = file.strip_prefix(&crate_dir) else {
    return false;
  };
  let relative = relative.to_string_lossy().replace('\\', "/");
  ALLOWED.iter().any(|(path, allowed)| *path == relative && allowed == item) && depends_on_workspace_port(&crate_dir)
}

/// The nearest directory above `file` that holds a `Cargo.toml`.
fn crate_dir(file: &Path) -> Option<PathBuf> {
  file.ancestors().skip(1).find(|dir| dir.join("Cargo.toml").is_file()).map(Path::to_path_buf)
}

/// Whether the manifest names the port crate once, by the path dependency on
/// its sibling directory, and that directory holds the port package.
fn depends_on_workspace_port(crate_dir: &Path) -> bool {
  let Ok(manifest) = fs::read_to_string(crate_dir.join("Cargo.toml")) else {
    return false;
  };
  let mut mentions = manifest.lines().filter(|line| line.contains(PORT_PACKAGE));
  if mentions.next().map(str::trim) != Some(WORKSPACE_DEPENDENCY) || mentions.next().is_some() {
    return false;
  }
  let Some(port_dir) = crate_dir.parent().map(|parent| parent.join(PORT_PACKAGE)) else {
    return false;
  };
  fs::read_to_string(port_dir.join("Cargo.toml"))
    .is_ok_and(|port| port.lines().any(|line| line.trim() == format!(r#"name = "{PORT_PACKAGE}""#)))
}
