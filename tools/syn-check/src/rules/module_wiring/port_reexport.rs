//! The re-exports through which `fraktor-actor` keeps the old paths of the
//! types that #931 moved: to `fraktor-actor-port` in stages S1 (#940), S4
//! (#943) and S6b (#942), to `fraktor-actor-adaptor-std` in S6b (#946), and
//! from its adaptor to its own kernel in S7 (#947).
//!
//! The rule forbids re-exporting from another crate, and through `crate`.
//! These re-exports are the one exception. A re-export from the kernel passes
//! only when it is at the top level of the listed file and its whole path is
//! the listed one. A re-export from another crate passes only when all of
//! these hold:
//!
//! - it is an item at the top level of one of the listed files, not inside an
//!   inline module or a function body;
//! - its file, the group of the source it names, and the item name are on the
//!   list, and its path is the source crate, then the group when the list
//!   gives one, then the item (S6c, #1010, put the port and the adaptor into
//!   groups; an item of a group with one type stays at the source's root);
//! - `fraktor-actor` names the source crate once, as the path dependency on
//!   its sibling directory that the list gives; the adaptor's is optional, and
//!   the `std` feature of `fraktor-actor` enables it;
//! - both crates are members of the same Cargo workspace, and the source's
//!   package has the listed name.
//!
//! The manifests are read by a small reader that fails closed: a multi-line
//! string, a dotted key, or any other form it does not recognize does not
//! pass. The `toml` crate is not used so that the checker gains no dependency.

use std::{
  fs,
  path::{Path, PathBuf},
};

/// The directory of the only crate that may re-export from another crate.
const REEXPORTING_CRATE: &str = "fraktor-actor";

/// A crate of the workspace that `fraktor-actor` may re-export from, and the
/// leaves it may re-export.
struct Source {
  /// The crate, as a path in a `use`.
  krate: &'static str,
  /// The package, as its manifest names it, and the directory it sits in next
  /// to `fraktor-actor`.
  package: &'static str,
  /// The only value of the dependency, with the spaces removed.
  dependency: &'static str,
  /// The feature of `fraktor-actor` that must enable an optional dependency,
  /// and the value it lists for it.
  enabled_by: Option<(&'static str, &'static str)>,
  /// The file under the crate directory, the group of the source crate the
  /// item comes from (empty for an item at the source's root), and the item it
  /// re-exports.
  allowed: &'static [(&'static str, &'static str, &'static str)],
}

/// The re-exports from the port: S1 (#940), S4 (#943) and S6b (#942).
const PORT: Source = Source {
  krate: "fraktor_actor_port",
  package: "fraktor-actor-port",
  dependency: r#"{path="../fraktor-actor-port"}"#,
  enabled_by: None,
  allowed: &[
    ("src/kernel.rs", "", "Clock"),
    ("src/kernel/actor.rs", "", "DeadLetterJob"),
    ("src/kernel/actor.rs", "", "DeadLetterTrampoline"),
    ("src/kernel/dispatch.rs", "", "WakeSignal"),
    ("src/kernel/io/dns.rs", "dns", "HostDnsConfiguration"),
    ("src/kernel/io/dns.rs", "id", "IdGenerationError"),
    ("src/kernel/io/dns.rs", "id", "IdGenerator"),
    ("src/kernel/io/dns.rs", "id", "IdGeneratorPolicy"),
    ("src/kernel/io/dns.rs", "dns", "NameserverAddressError"),
    ("src/kernel/io/dns.rs", "dns", "ResolvConf"),
    ("src/kernel/io/dns.rs", "dns", "ResolvConfParseError"),
    ("src/kernel/io/dns.rs", "dns", "ResolvConfParser"),
    ("src/kernel/scheduler.rs", "scheduler", "TickOutcome"),
    ("src/kernel/supervision.rs", "supervision", "FailureCatcher"),
    ("src/kernel/supervision.rs", "supervision", "RunOutcome"),
    ("src/kernel/sync.rs", "sync", "LockFactory"),
    ("src/kernel/sync.rs", "sync", "RawLock"),
  ],
};

/// The re-exports from the standard library's adaptor: S6b (#946). The
/// dependency is optional, and the `std` feature of `fraktor-actor` enables it.
const ADAPTOR_STD: Source = Source {
  krate: "fraktor_actor_adaptor_std",
  package: "fraktor-actor-adaptor-std",
  dependency: r#"{path="../fraktor-actor-adaptor-std",optional=true}"#,
  enabled_by: Some(("std", "dep:fraktor-actor-adaptor-std")),
  allowed: &[
    ("src/adaptor.rs", "", "CondvarSignal"),
    ("src/adaptor.rs", "id", "RandomIdGenerator"),
    ("src/adaptor.rs", "", "RevolverSchedulerDriver"),
    ("src/adaptor.rs", "", "SenderThreadTrampoline"),
    ("src/adaptor.rs", "", "StdLockFactory"),
    ("src/adaptor.rs", "", "SystemClock"),
    ("src/adaptor.rs", "dns", "SystemHostDnsConfiguration"),
    ("src/adaptor.rs", "dns", "UnsupportedHostDnsPlatformError"),
    ("src/adaptor.rs", "id", "UnsupportedIdGeneratorPolicyError"),
    ("src/adaptor.rs", "", "UnwindCatcher"),
  ],
};

const SOURCES: [&Source; 2] = [&PORT, &ADAPTOR_STD];

/// The re-exports of `fraktor-actor` from its own kernel: S7 (#947). The type
/// moved from the adaptor to the kernel, and the adaptor keeps its old path.
/// Each is the file and the whole path of the `use`, which must match exactly.
/// The owner approved this one in the answer `e37300` to the marshal's item
/// 1955. The adaptor module is only built with the `std` feature, so the
/// re-export is too; this checker does not read cfgs, and
/// `tools/no-test-support-verify` checks that a build without `std` does not
/// offer the path.
const KERNEL: &[(&str, &[&str])] = &[("src/adaptor.rs", &["crate", "kernel", "actor_system", "TerminationWaitError"])];

/// Whether `file` may re-export the one name `binding` through `segments`,
/// from a `use` at the top level of the file when `top_level` holds.
pub(super) fn is_allowed(file: &Path, top_level: bool, segments: &[String], binding: &str) -> bool {
  if !top_level || segments.last().map(String::as_str) != Some(binding) {
    return false;
  }
  let Some((crate_dir, relative)) = in_reexporting_crate(file) else {
    return false;
  };
  if KERNEL.iter().any(|(path, allowed)| *path == relative && segments.iter().eq(allowed.iter())) {
    return true;
  }
  let (krate, group, item) = match segments {
    | [krate, item] => (krate, "", item),
    | [krate, group, item] => (krate, group.as_str(), item),
    | _ => return false,
  };
  let Some(source) = SOURCES.iter().find(|source| source.krate == krate) else {
    return false;
  };
  source
    .allowed
    .iter()
    .any(|(path, allowed_group, allowed)| *path == relative && *allowed_group == group && allowed == item)
    && depends_on_workspace_crate(&crate_dir, source)
}

/// The directory of `fraktor-actor` and the path of `file` under it, when
/// `file` belongs to that crate.
fn in_reexporting_crate(file: &Path) -> Option<(PathBuf, String)> {
  let file = fs::canonicalize(file).ok()?;
  let crate_dir = crate_dir(&file)?;
  if crate_dir.file_name().and_then(|name| name.to_str()) != Some(REEXPORTING_CRATE) {
    return None;
  }
  let relative = file.strip_prefix(&crate_dir).ok()?.to_string_lossy().replace('\\', "/");
  Some((crate_dir, relative))
}

/// The nearest directory above `file` that holds a `Cargo.toml`.
fn crate_dir(file: &Path) -> Option<PathBuf> {
  file.ancestors().skip(1).find(|dir| dir.join("Cargo.toml").is_file()).map(Path::to_path_buf)
}

/// Whether the crate depends on the crate of `source` in its own workspace,
/// by the one path dependency, enabled by the named feature when it is
/// optional.
fn depends_on_workspace_crate(crate_dir: &Path, source: &Source) -> bool {
  let Some(manifest) = Manifest::read(&crate_dir.join("Cargo.toml")) else {
    return false;
  };
  let mentions: Vec<&Entry> = manifest.entries.iter().filter(|entry| entry.names(source.package)).collect();
  let [dependency] = mentions.as_slice() else {
    return false;
  };
  if dependency.table != "dependencies"
    || dependency.key != source.package
    || dependency.compact_value() != source.dependency
  {
    return false;
  }
  if let Some((feature, value)) = source.enabled_by {
    let enabled =
      manifest.value("features", feature).is_some_and(|list| strings(&list).iter().any(|item| item == value));
    if !enabled {
      return false;
    }
  }
  let Some(source_dir) = crate_dir.parent().map(|parent| parent.join(source.package)) else {
    return false;
  };
  let names_package = Manifest::read(&source_dir.join("Cargo.toml"))
    .is_some_and(|manifest| manifest.value("package", "name") == Some(format!(r#""{}""#, source.package)));
  names_package && same_workspace(crate_dir, &source_dir)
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
  /// Whether this entry declares a dependency that resolves to `package`,
  /// under any key and in any dependency table.
  fn names(&self, package: &str) -> bool {
    let in_dependencies = self.table.split('.').any(|part| part.ends_with("dependencies"));
    let table_names_package = self.table.split('.').any(|part| part.trim_matches('"') == package);
    in_dependencies
      && (self.key == package
        || table_names_package
        || self.compact_value().contains(&format!(r#"package="{package}""#)))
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
