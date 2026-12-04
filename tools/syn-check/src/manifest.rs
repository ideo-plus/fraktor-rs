//! A small reader for `Cargo.toml`, shared by the rules.
//!
//! It fails closed: a multi-line string, a dotted key, or any other form it
//! does not recognize reads as no manifest. The `toml` crate is not used so
//! that the checker gains no dependency.

use std::{
  fs,
  path::{Path, PathBuf},
};

/// The nearest directory above `file` that holds a `Cargo.toml`.
pub(crate) fn crate_dir(file: &Path) -> Option<PathBuf> {
  file.ancestors().skip(1).find(|dir| dir.join("Cargo.toml").is_file()).map(Path::to_path_buf)
}

/// Whether `file` is the source file of a lib or bin target of its package,
/// as Cargo picks them (`Manifest::target_roots`). A file of the same name
/// anywhere else is not.
pub(crate) fn is_target_root(file: &Path) -> bool {
  let Some(dir) = crate_dir(file) else {
    return false;
  };
  let Some(manifest) = Manifest::read(&dir.join("Cargo.toml")) else {
    return false;
  };
  let Ok(file) = fs::canonicalize(file) else {
    return false;
  };
  manifest.target_roots(&dir).iter().any(|root| fs::canonicalize(root).is_ok_and(|root| root == file))
}

/// A TOML basic string without its quotes.
fn unquote(value: &str) -> String {
  value.trim().trim_matches('"').to_string()
}

/// The existing files among `paths`.
fn existing(paths: impl IntoIterator<Item = PathBuf>) -> impl Iterator<Item = PathBuf> {
  paths.into_iter().filter(|path| path.is_file())
}

/// `src/bin/<name>.rs` and `src/bin/<name>/main.rs` under `dir`.
fn discovered_bins(dir: &Path) -> Vec<PathBuf> {
  let Ok(entries) = fs::read_dir(dir.join("src/bin")) else {
    return Vec::new();
  };
  entries
    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
    .filter_map(|path| {
      if path.extension().is_some_and(|extension| extension == "rs") {
        Some(path)
      } else if path.is_dir() {
        Some(path.join("main.rs"))
      } else {
        None
      }
    })
    .filter(|path| path.is_file())
    .collect()
}

/// The keys of a manifest with the table each belongs to.
pub(crate) struct Manifest {
  tables: Vec<String>,
  pub(crate) entries: Vec<Entry>,
}

pub(crate) struct Entry {
  /// Counts the headers before this entry, so that the entries of one
  /// `[[bin]]` share it and those of the next one do not.
  section: usize,
  pub(crate) table: String,
  pub(crate) key: String,
  pub(crate) value: String,
}

impl Manifest {
  /// Reads the tables and keys of a manifest, or `None` for any form this
  /// reader does not recognize: a multi-line string, a dotted key, a header
  /// it cannot read, or a value whose brackets do not close.
  pub(crate) fn read(path: &Path) -> Option<Self> {
    let text = fs::read_to_string(path).ok()?;
    let mut tables = Vec::new();
    let mut entries: Vec<Entry> = Vec::new();
    let mut table = String::new();
    let mut section = 0;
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
        section += 1;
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
      let entry = Entry { section, table: table.clone(), key: key.to_string(), value: value.to_string() };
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

  pub(crate) fn has_table(&self, name: &str) -> bool {
    self.tables.iter().any(|table| table == name)
  }

  pub(crate) fn value(&self, table: &str, key: &str) -> Option<String> {
    self.values(table, key).next()
  }

  /// The source files Cargo builds as the lib and bin targets of the package
  /// in `dir`, by the rules of target auto-discovery
  /// (<https://doc.rust-lang.org/cargo/reference/cargo-targets.html#target-auto-discovery>).
  ///
  /// - lib: the `path` of `[lib]`; without one, `src/lib.rs` when `[lib]`
  ///   exists or `autolib` is not `false`.
  /// - bin: the `path` of each `[[bin]]`; without one, `src/bin/<name>.rs`,
  ///   `src/bin/<name>/main.rs`, or `src/main.rs` for the bin named like the
  ///   package. When `autobins` is not `false`, also `src/main.rs`,
  ///   `src/bin/*.rs`, and `src/bin/*/main.rs`.
  ///
  /// The rule of edition 2015, which turns discovery off when any target is
  /// declared, is not read: every crate of the workspace is edition 2024.
  fn target_roots(&self, dir: &Path) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    match self.value("lib", "path") {
      | Some(path) => roots.push(dir.join(unquote(&path))),
      | None if self.has_table("lib") || self.discovers("autolib") => roots.extend(existing([dir.join("src/lib.rs")])),
      | None => {},
    }
    let package = self.value("package", "name").map(|name| unquote(&name));
    for bin in self.sections("bin") {
      let value = |key: &str| bin.iter().find(|entry| entry.key == key).map(|entry| unquote(&entry.value));
      match (value("path"), value("name")) {
        | (Some(path), _) => roots.push(dir.join(path)),
        | (None, Some(name)) => {
          let mut inferred =
            vec![dir.join("src/bin").join(format!("{name}.rs")), dir.join("src/bin").join(&name).join("main.rs")];
          if package.as_deref() == Some(name.as_str()) {
            inferred.push(dir.join("src/main.rs"));
          }
          roots.extend(existing(inferred));
        },
        | (None, None) => {},
      }
    }
    if self.discovers("autobins") {
      roots.extend(existing([dir.join("src/main.rs")]));
      roots.extend(discovered_bins(dir));
    }
    roots
  }

  /// Whether `[package]` leaves the auto-discovery `key` on.
  fn discovers(&self, key: &str) -> bool {
    self.value("package", key).is_none_or(|value| value.trim() != "false")
  }

  /// The entries of each `[[table]]` (or `[table]`), one group per header.
  fn sections(&self, table: &str) -> Vec<Vec<&Entry>> {
    let mut sections: Vec<Vec<&Entry>> = Vec::new();
    for entry in self.entries.iter().filter(|entry| entry.table == table) {
      match sections.last_mut() {
        | Some(last) if last[0].section == entry.section => last.push(entry),
        | _ => sections.push(vec![entry]),
      }
    }
    sections
  }

  /// Every value of `key` in `table`, one per `[[table]]` for an array of tables.
  pub(crate) fn values<'a>(&'a self, table: &'a str, key: &'a str) -> impl Iterator<Item = String> + 'a {
    self.entries.iter().filter(move |entry| entry.table == table && entry.key == key).map(|entry| entry.value.clone())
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
