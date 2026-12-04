//! The re-exports through which `fraktor-actor` keeps the old paths of the
//! types that #931 stages S1 (#940) and S4 (#943) moved to `fraktor-actor-port`.
//!
//! The rule forbids re-exporting from another crate. These re-exports are the
//! one exception. A re-export passes only when all of these hold:
//!
//! - it is an item at the top level of one of the listed files, not inside an
//!   inline module or a function body;
//! - its leaf, the file and the item name, is on the list;
//! - `fraktor-actor` names the port crate once, as an ordinary path
//!   dependency on `../fraktor-actor-port`;
//! - both crates are members of the same Cargo workspace, and the port's
//!   package is named `fraktor-actor-port`.
//!
//! The manifests are read by a small reader that fails closed: a multi-line
//! string, a dotted key, or any other form it does not recognize does not
//! pass. The `toml` crate is not used so that the checker gains no dependency.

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
/// The only value of the dependency, with the spaces removed.
const PATH_DEPENDENCY: &str = r#"{path="../fraktor-actor-port"}"#;

/// The file under the crate directory, and the item it re-exports.
const ALLOWED: [(&str, &str); 17] = [
  ("src/kernel.rs", "Clock"),
  ("src/kernel/actor.rs", "DeadLetterJob"),
  ("src/kernel/actor.rs", "DeadLetterTrampoline"),
  ("src/kernel/dispatch.rs", "WakeSignal"),
  ("src/kernel/io/dns.rs", "HostDnsConfiguration"),
  ("src/kernel/io/dns.rs", "IdGenerationError"),
  ("src/kernel/io/dns.rs", "IdGenerator"),
  ("src/kernel/io/dns.rs", "IdGeneratorPolicy"),
  ("src/kernel/io/dns.rs", "NameserverAddressError"),
  ("src/kernel/io/dns.rs", "ResolvConf"),
  ("src/kernel/io/dns.rs", "ResolvConfParseError"),
  ("src/kernel/io/dns.rs", "ResolvConfParser"),
  ("src/kernel/scheduler.rs", "TickOutcome"),
  ("src/kernel/supervision.rs", "FailureCatcher"),
  ("src/kernel/supervision.rs", "RunOutcome"),
  ("src/kernel/sync.rs", "LockFactory"),
  ("src/kernel/sync.rs", "RawLock"),
];

/// Whether `file` may re-export the one name `binding` through `segments`,
/// from a `use` at the top level of the file when `top_level` holds.
pub(super) fn is_allowed(file: &Path, top_level: bool, segments: &[String], binding: &str) -> bool {
  if !top_level {
    return false;
  }
  let [krate, item] = segments else {
    return false;
  };
  if krate != PORT_CRATE || item != binding {
    return false;
  }
  let Ok(file) = fs::canonicalize(file) else {
    return false;
  };
  let Some(crate_dir) = crate_dir(&file) else {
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

/// Whether the crate depends on the port crate of its own workspace, by the
/// one ordinary path dependency.
fn depends_on_workspace_port(crate_dir: &Path) -> bool {
  let Some(manifest) = Manifest::read(&crate_dir.join("Cargo.toml")) else {
    return false;
  };
  let mentions: Vec<&Entry> = manifest.entries.iter().filter(|entry| entry.names_port()).collect();
  let [dependency] = mentions.as_slice() else {
    return false;
  };
  if dependency.table != "dependencies" || dependency.key != PORT_PACKAGE || dependency.compact_value() != PATH_DEPENDENCY {
    return false;
  }
  let Some(port_dir) = crate_dir.parent().map(|parent| parent.join(PORT_PACKAGE)) else {
    return false;
  };
  let names_port = Manifest::read(&port_dir.join("Cargo.toml"))
    .is_some_and(|port| port.value("package", "name") == Some(format!(r#""{PORT_PACKAGE}""#)));
  names_port && same_workspace(crate_dir, &port_dir)
}

/// Whether the nearest workspace above `crate_dir` lists both directories as
/// members, by their exact paths.
fn same_workspace(crate_dir: &Path, port_dir: &Path) -> bool {
  let Some((root, manifest)) = crate_dir
    .ancestors()
    .skip(1)
    .filter_map(|dir| Manifest::read(&dir.join("Cargo.toml")).map(|manifest| (dir, manifest)))
    .find(|(_, manifest)| manifest.has_table("workspace"))
  else {
    return false;
  };
  let Some(members) = manifest.value("workspace", "members") else {
    return false;
  };
  let members = strings(&members);
  [crate_dir, port_dir].iter().all(|dir| {
    dir
      .strip_prefix(root)
      .is_ok_and(|relative| members.iter().any(|member| *member == relative.to_string_lossy().replace('\\', "/")))
  })
}

/// The quoted strings of a TOML array of plain strings.
fn strings(array: &str) -> Vec<String> {
  array.split('"').skip(1).step_by(2).map(str::to_string).collect()
}

/// The keys of a manifest with the table each belongs to.
struct Manifest {
  tables: Vec<String>,
  entries: Vec<Entry>,
}

struct Entry {
  table: String,
  key: String,
  value: String,
}

impl Manifest {
  /// Reads the tables and keys of a manifest, or `None` for any form this
  /// reader does not recognize: a multi-line string, a dotted key, a header
  /// it cannot read, or a value whose brackets do not close.
  fn read(path: &Path) -> Option<Self> {
    let text = fs::read_to_string(path).ok()?;
    let mut tables = Vec::new();
    let mut entries: Vec<Entry> = Vec::new();
    let mut table = String::new();
    let mut open: Option<(Entry, i32)> = None;
    for line in text.lines() {
      if line.contains(r#"""""#) || line.contains("'''") {
        return None;
      }
      let line = without_comment(line).trim();
      if let Some((mut entry, depth)) = open.take() {
        entry.value.push_str(line);
        let depth = depth + bracket_depth(line)?;
        if depth == 0 {
          entries.push(entry);
        } else {
          open = Some((entry, depth));
        }
        continue;
      }
      if line.is_empty() {
        continue;
      }
      if line.starts_with('[') {
        table = header(line)?;
        tables.push(table.clone());
        continue;
      }
      let (key, value) = line.split_once('=')?;
      let key = key.trim();
      let key = match key.strip_prefix('"').and_then(|rest| rest.strip_suffix('"')) {
        | Some(quoted) => quoted,
        | None if key.contains(['.', '"', '\'', ' ']) => return None,
        | None => key,
      };
      let value = value.trim();
      let entry = Entry { table: table.clone(), key: key.to_string(), value: value.to_string() };
      match bracket_depth(value)? {
        | 0 => entries.push(entry),
        | depth => open = Some((entry, depth)),
      }
    }
    if open.is_some() {
      return None;
    }
    Some(Self { tables, entries })
  }

  fn has_table(&self, name: &str) -> bool {
    self.tables.iter().any(|table| table == name)
  }

  fn value(&self, table: &str, key: &str) -> Option<String> {
    self.entries.iter().find(|entry| entry.table == table && entry.key == key).map(|entry| entry.value.clone())
  }
}

/// The name of a `[table]` or `[[array]]` header, or `None` when the line is
/// not one.
fn header(line: &str) -> Option<String> {
  let inner = line.strip_prefix("[[").and_then(|rest| rest.strip_suffix("]]"));
  let inner = inner.or_else(|| line.strip_prefix('[').and_then(|rest| rest.strip_suffix(']')))?;
  if inner.contains(['[', ']']) || inner.trim().is_empty() {
    return None;
  }
  Some(inner.trim().to_string())
}

/// How many brackets and braces `text` opens minus how many it closes,
/// outside strings, or `None` when it closes more than it opens.
fn bracket_depth(text: &str) -> Option<i32> {
  let mut depth = 0;
  let mut quote: Option<char> = None;
  let mut escaped = false;
  for character in text.chars() {
    match (quote, character) {
      | (Some('"'), '\\') if !escaped => {
        escaped = true;
        continue;
      },
      | (Some(open), close) if close == open && !escaped => quote = None,
      | (None, '"' | '\'') => quote = Some(character),
      | (None, '[' | '{') => depth += 1,
      | (None, ']' | '}') => depth -= 1,
      | _ => {},
    }
    escaped = false;
  }
  (quote.is_none()).then_some(depth)
}

impl Entry {
  /// Whether this entry declares a dependency that resolves to a package
  /// named like the port, under any key and in any dependency table.
  fn names_port(&self) -> bool {
    let in_dependencies = self.table.split('.').any(|part| part.ends_with("dependencies"));
    let table_names_port = self.table.split('.').any(|part| part.trim_matches('"') == PORT_PACKAGE);
    in_dependencies
      && (self.key == PORT_PACKAGE || table_names_port || self.compact_value().contains(&format!(r#"package="{PORT_PACKAGE}""#)))
  }

  fn compact_value(&self) -> String {
    self.value.chars().filter(|c| !c.is_whitespace()).collect()
  }
}

/// The line up to a `#` that is outside a string.
fn without_comment(line: &str) -> &str {
  let mut quote: Option<char> = None;
  let mut escaped = false;
  for (index, character) in line.char_indices() {
    match (quote, character) {
      | (Some('"'), '\\') if !escaped => {
        escaped = true;
        continue;
      },
      | (Some(open), close) if close == open && !escaped => quote = None,
      | (None, '"' | '\'') => quote = Some(character),
      | (None, '#') => return &line[..index],
      | _ => {},
    }
    escaped = false;
  }
  line
}
