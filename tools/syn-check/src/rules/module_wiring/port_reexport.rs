//! The re-exports through which the crates of #931 keep the old paths of the
//! types that moved: to `fraktor-actor-port` in stages S1 (#940), S4 (#943)
//! and S6b (#942), to `fraktor-actor-adaptor-std` in S6b (#946), from the
//! adaptor of `fraktor-actor` to its own kernel in S7 (#947), and to the
//! crate `fraktor-actor-kernel` in S10-3 (#950).
//!
//! The rule forbids re-exporting from another crate, and through `crate`.
//! These re-exports are the one exception. Each source lists the crates that
//! may re-export from it and the leaves they may re-export. A re-export
//! passes only when all of these hold:
//!
//! - it is an item at the top level of one of the listed files, not inside an
//!   inline module or a function body;
//! - the directory of its crate is one of the source's re-exporters;
//! - its file, the module path under the source, and the item name are on
//!   the list, and its path is the source, then that module path, then the
//!   item, exactly (S6c, #1010, put the port and the adaptor into groups; an
//!   item of a group with one type stays at the source's root);
//! - when the source is another crate, the re-exporting crate names it once,
//!   as the path dependency on its sibling directory that the list gives; the
//!   feature the list names has the entry the list gives; both crates are
//!   members of the same Cargo workspace; and the source's package has the
//!   listed name.
//!
//! The manifests are read by a small reader that fails closed: a multi-line
//! string, a dotted key, or any other form it does not recognize does not
//! pass. The `toml` crate is not used so that the checker gains no dependency.

use std::{
  fs,
  path::{Path, PathBuf},
};

/// A source that crates may re-export from, the crates that may, and the
/// leaves they may re-export.
struct Source {
  /// The first segment of the path in a `use`.
  krate: &'static str,
  /// The directories of the crates that may re-export from this source.
  reexporters: &'static [&'static str],
  /// How a re-exporting crate reaches the source.
  origin: Origin,
  /// The file under the re-exporting crate's directory, the module path under
  /// the source the item comes from (empty for an item at the source's root),
  /// and the item it re-exports.
  allowed: &'static [(&'static str, &'static [&'static str], &'static str)],
}

/// Where a source sits relative to the crate that re-exports from it.
enum Origin {
  /// The re-exporting crate itself, through `crate`. No manifest is read.
  SameCrate,
  /// A crate of the same workspace, in the sibling directory named after its
  /// package.
  Sibling(Dependency),
}

/// The dependency through which a re-exporting crate names a sibling crate.
struct Dependency {
  /// The package, as its manifest names it, and the directory it sits in next
  /// to the re-exporting crate.
  package: &'static str,
  /// The only value of the dependency, with the spaces removed.
  value: &'static str,
  /// A feature of the re-exporting crate and an entry its list must have.
  feature: Option<(&'static str, &'static str)>,
}

/// The re-exports from the port: S1 (#940), S4 (#943) and S6b (#942). The
/// files move to `fraktor-actor-kernel` in S10-3 (#950), and that crate
/// re-exports them from then on. `fraktor-actor` is a re-exporter only while
/// the files have not moved yet: the crates PR of S10-3 (#950) removes it.
const PORT: Source = Source {
  krate: "fraktor_actor_port",
  reexporters: &["fraktor-actor-kernel", "fraktor-actor"],
  origin: Origin::Sibling(Dependency {
    package: "fraktor-actor-port",
    value: r#"{path="../fraktor-actor-port"}"#,
    feature: None,
  }),
  allowed: &[
    ("src/kernel.rs", &[], "Clock"),
    ("src/kernel/actor.rs", &[], "DeadLetterJob"),
    ("src/kernel/actor.rs", &[], "DeadLetterTrampoline"),
    ("src/kernel/dispatch.rs", &[], "WakeSignal"),
    ("src/kernel/io/dns.rs", &["dns"], "HostDnsConfiguration"),
    ("src/kernel/io/dns.rs", &["id"], "IdGenerationError"),
    ("src/kernel/io/dns.rs", &["id"], "IdGenerator"),
    ("src/kernel/io/dns.rs", &["id"], "IdGeneratorPolicy"),
    ("src/kernel/io/dns.rs", &["dns"], "NameserverAddressError"),
    ("src/kernel/io/dns.rs", &["dns"], "ResolvConf"),
    ("src/kernel/io/dns.rs", &["dns"], "ResolvConfParseError"),
    ("src/kernel/io/dns.rs", &["dns"], "ResolvConfParser"),
    ("src/kernel/scheduler.rs", &["scheduler"], "TickOutcome"),
    ("src/kernel/supervision.rs", &["supervision"], "FailureCatcher"),
    ("src/kernel/supervision.rs", &["supervision"], "RunOutcome"),
    ("src/kernel/sync.rs", &["sync"], "LockFactory"),
    ("src/kernel/sync.rs", &["sync"], "RawLock"),
  ],
};

/// The re-exports from the standard library's adaptor: S6b (#946). The
/// dependency is optional, and the `std` feature of `fraktor-actor` enables it.
const ADAPTOR_STD: Source = Source {
  krate: "fraktor_actor_adaptor_std",
  reexporters: &["fraktor-actor"],
  origin: Origin::Sibling(Dependency {
    package: "fraktor-actor-adaptor-std",
    value: r#"{path="../fraktor-actor-adaptor-std",optional=true}"#,
    feature: Some(("std", "dep:fraktor-actor-adaptor-std")),
  }),
  allowed: &[
    ("src/adaptor.rs", &[], "CondvarSignal"),
    ("src/adaptor.rs", &["id"], "RandomIdGenerator"),
    ("src/adaptor.rs", &[], "RevolverSchedulerDriver"),
    ("src/adaptor.rs", &[], "SenderThreadTrampoline"),
    ("src/adaptor.rs", &[], "StdLockFactory"),
    ("src/adaptor.rs", &[], "SystemClock"),
    ("src/adaptor.rs", &["dns"], "SystemHostDnsConfiguration"),
    ("src/adaptor.rs", &["dns"], "UnsupportedHostDnsPlatformError"),
    ("src/adaptor.rs", &["id"], "UnsupportedIdGeneratorPolicyError"),
    ("src/adaptor.rs", &[], "UnwindCatcher"),
  ],
};

/// The re-exports of `fraktor-actor` from the kernel crate: S10-3 (#950). The
/// root `kernel` keeps the paths `fraktor_actor::kernel::...`, the root
/// `library_extension` keeps `fraktor_actor::library_extension!` (a macro the
/// kernel crate exports at its root; owner's answer `e38934` to item 2000), and
/// the adaptor
/// keeps `fraktor_actor::adaptor::...` for the types now defined in the
/// kernel crate. The owner approved them in the answers `e38154` and `e38169`
/// to the marshal's items 1985 and 2000. The adaptor module is only built with
/// the `std` feature, and that feature enables `blocking-api` of the kernel
/// crate, which defines `TerminationWaitError`.
const KERNEL_CRATE: Source = Source {
  krate: "fraktor_actor_kernel",
  reexporters: &["fraktor-actor"],
  origin: Origin::Sibling(Dependency {
    package: "fraktor-actor-kernel",
    value: r#"{path="../fraktor-actor-kernel"}"#,
    feature: Some(("std", "fraktor-actor-kernel/blocking-api")),
  }),
  allowed: &[
    ("src/lib.rs", &[], "kernel"),
    ("src/lib.rs", &[], "library_extension"),
    ("src/adaptor.rs", &["kernel", "actor_system"], "TerminationWaitError"),
    ("src/adaptor.rs", &["kernel", "pattern"], "AskFuture"),
    ("src/adaptor.rs", &["kernel", "pattern"], "AskError"),
    ("src/adaptor.rs", &["kernel", "pattern"], "StatusAskFuture"),
    ("src/adaptor.rs", &["kernel", "pattern"], "StatusAskError"),
    ("src/adaptor.rs", &["kernel", "pattern"], "StatusReply"),
    ("src/adaptor.rs", &["kernel", "pattern"], "StatusReplyAck"),
    ("src/adaptor.rs", &["kernel", "pattern"], "ErrorMessage"),
    ("src/adaptor.rs", &["kernel", "actor"], "ResolveOneFuture"),
    ("src/adaptor.rs", &["kernel", "actor"], "ActorNotFound"),
  ],
};

/// The re-export of `fraktor-actor` from its own kernel: S7 (#947). The type
/// moved from the adaptor to the kernel, and the adaptor keeps its old path.
/// The owner approved this one in the answer `e37300` to the marshal's item
/// 1955. The adaptor module is only built with the `std` feature, so the
/// re-export is too; this checker does not read cfgs, and
/// `tools/no-test-support-verify` checks that a build without `std` does not
/// offer the path. Only while the kernel is part of `fraktor-actor`: the
/// crates PR of S10-3 (#950) removes it, and `KERNEL_CRATE` takes its place.
const KERNEL: Source = Source {
  krate: "crate",
  reexporters: &["fraktor-actor"],
  origin: Origin::SameCrate,
  allowed: &[("src/adaptor.rs", &["kernel", "actor_system"], "TerminationWaitError")],
};

const SOURCES: [&Source; 4] = [&PORT, &ADAPTOR_STD, &KERNEL_CRATE, &KERNEL];

/// Whether `file` may re-export the one name `binding` through `segments`,
/// from a `use` at the top level of the file when `top_level` holds.
pub(super) fn is_allowed(file: &Path, top_level: bool, segments: &[String], binding: &str) -> bool {
  if !top_level || segments.last().map(String::as_str) != Some(binding) {
    return false;
  }
  let [krate, modules @ .., item] = segments else {
    return false;
  };
  let Some((crate_dir, relative)) = in_crate(file) else {
    return false;
  };
  let Some(name) = crate_dir.file_name().and_then(|name| name.to_str()) else {
    return false;
  };
  SOURCES
    .iter()
    .filter(|source| source.krate == krate && source.reexporters.contains(&name))
    .any(|source| source.allows(&relative, modules, item) && source.origin.is_reached_from(&crate_dir))
}

impl Source {
  /// Whether the list has `item` from the module path `modules`, in the file
  /// `relative`.
  fn allows(&self, relative: &str, modules: &[String], item: &str) -> bool {
    self.allowed.iter().any(|(path, allowed_modules, allowed)| {
      *path == relative && modules.iter().eq(allowed_modules.iter()) && *allowed == item
    })
  }
}

impl Origin {
  /// Whether the crate in `crate_dir` reaches the source the way this origin
  /// requires.
  fn is_reached_from(&self, crate_dir: &Path) -> bool {
    match self {
      | Origin::SameCrate => true,
      | Origin::Sibling(dependency) => dependency.is_declared_by(crate_dir),
    }
  }
}

impl Dependency {
  /// Whether the crate in `crate_dir` depends on this sibling crate in its
  /// own workspace, by the one path dependency, with the feature entry when
  /// one is named.
  fn is_declared_by(&self, crate_dir: &Path) -> bool {
    let Some(manifest) = Manifest::read(&crate_dir.join("Cargo.toml")) else {
      return false;
    };
    let mentions: Vec<&Entry> = manifest.entries.iter().filter(|entry| entry.names(self.package)).collect();
    let [declared] = mentions.as_slice() else {
      return false;
    };
    if declared.table != "dependencies" || declared.key != self.package || declared.compact_value() != self.value {
      return false;
    }
    if let Some((feature, value)) = self.feature {
      let listed =
        manifest.value("features", feature).is_some_and(|list| strings(&list).iter().any(|item| item == value));
      if !listed {
        return false;
      }
    }
    let Some(source_dir) = crate_dir.parent().map(|parent| parent.join(self.package)) else {
      return false;
    };
    let names_package = Manifest::read(&source_dir.join("Cargo.toml"))
      .is_some_and(|manifest| manifest.value("package", "name") == Some(format!(r#""{}""#, self.package)));
    names_package && same_workspace(crate_dir, &source_dir)
  }
}

/// The directory of the crate that `file` belongs to, and the path of `file`
/// under it.
fn in_crate(file: &Path) -> Option<(PathBuf, String)> {
  let file = fs::canonicalize(file).ok()?;
  let crate_dir = crate_dir(&file)?;
  let relative = file.strip_prefix(&crate_dir).ok()?.to_string_lossy().replace('\\', "/");
  Some((crate_dir, relative))
}

/// The nearest directory above `file` that holds a `Cargo.toml`.
fn crate_dir(file: &Path) -> Option<PathBuf> {
  file.ancestors().skip(1).find(|dir| dir.join("Cargo.toml").is_file()).map(Path::to_path_buf)
}

/// Whether the nearest workspace above `crate_dir` lists both directories as
/// members, by their exact paths.
fn same_workspace(crate_dir: &Path, source_dir: &Path) -> bool {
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
  [crate_dir, source_dir].iter().all(|dir| {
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

  /// The value with the spaces between its parts removed. Spaces inside a
  /// string stay, so a path that differs only by a space does not match.
  fn compact_value(&self) -> String {
    let mut quote: Option<char> = None;
    let mut escaped = false;
    let mut compact = String::with_capacity(self.value.len());
    for character in self.value.chars() {
      match (quote, character) {
        | (Some('"'), '\\') if !escaped => {
          escaped = true;
          compact.push(character);
          continue;
        },
        | (Some(open), close) if close == open && !escaped => quote = None,
        | (None, '"' | '\'') => quote = Some(character),
        | (None, space) if space.is_whitespace() => {
          escaped = false;
          continue;
        },
        | _ => {},
      }
      escaped = false;
      compact.push(character);
    }
    compact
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
