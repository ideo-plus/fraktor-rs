#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Splits the kernel of fraktor-actor into the crate fraktor-actor-kernel (#931 S10-3, #950).

Performs the mechanical steps of `docs/design/issue-950-kernel-split-plan.md`,
S10-3 items 1, 2, 3, 6, 7 and 8: moves `src/kernel.rs` and `src/kernel/**`
with `git mv`, writes the kernel crate's manifest, root and build script, turns
the cfg `fraktor_blocking_api` into the kernel's feature `blocking-api`, wires
the bundle to the new crate, and updates the workspace, the kernel source
tests, the syn-check transition, the dependency check, CI and the files that
name the kernel's paths (design §9.5). It also flips the expected type-name
prefix of the tests that pin it, from one pair of constants.

It does not move the ask family's inherent methods or types, and does not
touch the real-time deadlines (A2). Those, and the steps that wait for a
decision, are the hooks the plan lists at the end of every run.

Every step reads the tree as the steps before it left it, so `--dry-run`
prints the same plan `--apply` carries out. A step that finds its target
already in the end state does nothing; a run on a split tree changes nothing.
A step that finds neither the old nor the new state stops the run before any
write (the tree drifted from what the script was written against).

Usage:
    python3 scripts/s10_3_split_kernel.py --dry-run [--repo <root>]
    python3 scripts/s10_3_split_kernel.py --apply [--repo <root>]
"""

from __future__ import annotations

import argparse
import json
import os
import posixpath
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

BUNDLE = "crates/fraktor-actor"
KERNEL = "crates/fraktor-actor-kernel"
OLD_SOURCE = f"{BUNDLE}/src/kernel"
NEW_SOURCE = f"{KERNEL}/src/kernel"

# The prefix of the names of the types the kernel defines, before and after the
# split. The test expectations and the test map take their values from here.
OLD_TYPE_PREFIX = "fraktor_actor::kernel::"
NEW_TYPE_PREFIX = "fraktor_actor_kernel::kernel::"

BLOCKING_CFG = "fraktor_blocking_api"
BLOCKING_FEATURE = 'feature = "blocking-api"'

# The bundle's dependencies the kernel takes over and the bundle drops. `spin`
# stays in the bundle until A2 moves `adaptor/ask_reply_mbt_test.rs`, its last
# user there (hook A2-BUNDLE-SPIN).
MOVED_DEPENDENCIES = ("linkme", "portable-atomic", "portable-atomic-util")
# The kernel's dependencies in a lock file, normal and dev.
KERNEL_LOCK_DEPENDENCIES = ("critical-section", "fraktor-actor-port", "linkme", "portable-atomic", "portable-atomic-util", "spin")
KERNEL_LOCK_DEV_DEPENDENCIES = ("critical-section", "itf", "quint-connect", "serde")

# Lock files of other workspaces that resolve the bundle. The root lock also
# holds the members' dev-dependencies. `scripts/issue-263/arm-link` resolves an
# old revision of the crates, and `tools/execution-host-link-check` builds
# stand-in crates of its own; both are left alone.
ROOT_LOCK = "Cargo.lock"
TOOL_LOCKS = (
    "tools/embedded-link-check/Cargo.lock",
    "tools/no-std-reentry-verify/Cargo.lock",
    "tools/no-test-support-verify/Cargo.lock",
)

# Files that name the kernel's source path and follow it (design §9.5).
PATH_FILES = (
    ".github/workflows/ci.yml",
    "AGENTS.md",
    "mbt-replays.json",
    "docs/design/issue-206-file-origin.tsv",
    "scripts/aislop-accepted.json",
    "scripts/condition_one_coverage.py",
    "scripts/fsm_timer_scan_coverage.py",
    "scripts/issue-263/irq-model/irq_model_test.rs",
    "scripts/mbt_test_selection_test.py",
    "scripts/src-hygiene-allow-baseline.json",
    "tools/embedded-link-check/README.md",
    "tools/jdk-utf8-replacement/check_counts.py",
)
PATH_FILE_GLOBS = (f"{BUNDLE}/specs/*.qnt",)

# Where the old source path may remain after the split, and why.
RESIDUAL_PATHS = (
    "docs/",  # the design history; the live file-origin list is rewritten above
    "ledger/",  # the ledger is history
    "scripts/issue-263/native.sh",  # archives a pinned revision of the old layout
    "scripts/compare_test_runs_test.py",  # parser fixtures
    "scripts/s10_3_split_kernel.py",  # this script
    "scripts/s10_3_split_kernel_test.py",
    "tools/syn-check/tests/",  # fixtures with their own crates/fraktor-actor
)
# The live file under docs/ that must not keep the old path.
LIVE_DOCS = ("docs/design/issue-206-file-origin.tsv",)

TEST_MAP = "docs/design/issue-950-test-map.tsv"

# Steps the script leaves to a decision or to A2. Printed on every run.
HOOKS = (
    ("A2-ASK-METHODS", "A2", "Move the ask family's inherent methods on kernel types into the kernel crate: "
     "ActorRef::ask/ask_with_timeout (adaptor/ask_future.rs:119), ActorSelection::ask/ask_with_timeout "
     "(:146), ActorRef::ask_with_status (adaptor/status_ask_future.rs:30), ActorSelection::resolve_one "
     "(adaptor/resolve_one_future.rs:64), and the clock ASK_TIMER they hand the kernel (ask_future.rs:39-43)."),
    ("A2-ASK-TYPES", "A2", "Move the 9 ask types to fraktor_actor_kernel::kernel::pattern (7) and ::actor "
     "(ResolveOneFuture, ActorNotFound), re-export them from src/adaptor.rs (KERNEL_CRATE entries 3-11), and "
     "flip tests/ask_type_names.rs DEFINED_UNDER."),
    ("A2-BUNDLE-SPIN", "A2", "Drop `spin` from the bundle's [dependencies] (and its lock entries) once "
     "adaptor/ask_reply_mbt_test.rs has moved."),
    ("A2-ASK-MBT", "A2", "When adaptor/ask_reply_mbt_test.rs moves into the kernel, its `specs/ask_reply.qnt` "
     "reads take the path step_relative_paths gives the kernel's MBT tests, its tests run through "
     "kernel-source-tests, and the bundle line of the quint-connect MBT step in ci.yml goes; the test map then "
     "gains a place line for unittests src/lib.rs [fraktor_actor]::adaptor::ask_*."),
    ("LIBRARY-EXTENSION-MACRO", "decision", "`fraktor_actor::library_extension!` no longer resolves: the macro is "
     "#[macro_export] at the kernel crate's root. Callers: crates/fraktor-actor/tests/extension_spec.rs:173,176, "
     "crates/fraktor-testkit/tests/library_extension_from_another_crate_test.rs:47, "
     "tools/embedded-link-check/src/main.rs:43. A bundle re-export is outside the approved scope (KERNEL_CRATE "
     "allows only `kernel` in src/lib.rs); the script adds none."),
    ("SYN-CHECK-FIXTURES", "manual", "Removing the transition rejects the today-layout fixtures. Tests that "
     "change: the_listed_reexports_from_the_workspace_port_crate_pass, reexports_outside_the_port_list_still_fail, "
     "a_crate_named_like_the_port_but_not_the_workspace_one_fails, a_listed_leaf_inside_an_inline_module_or_a_"
     "function_body_fails, the_dependency_text_outside_a_dependency_declaration_does_not_count, "
     "a_port_crate_outside_the_workspace_fails, a_use_that_mixes_a_listed_and_an_unlisted_leaf_fails_on_the_"
     "unlisted_one_only, reexports_from_the_adaptor_outside_its_list_fail, reexports_of_the_grouped_names_fail_"
     "outside_their_listed_group, the_listed_reexport_from_the_kernel_passes, reexports_from_the_kernel_outside_"
     "the_listed_one_fail, todays_layout_passes_while_the_kernel_is_part_of_the_bundle (fixtures allowed, "
     "rejected, impostor, outside_workspace, mixed, multiline_string, nested, not_declared, registry, renamed, "
     "group_rejected, adaptor_rejected, kernel_allowed, kernel_rejected, today_allowed)."),
    ("CI-EVIDENCE", "manual", "Before and after the split, compare the tests CI ran with "
     "`scripts/compare_test_runs.py runs --map docs/design/issue-950-test-map.tsv` (a jobs=all branch run at the "
     "split's base and one at the split), and run cargo-mutants with jobs=cargo-mutants: whether cargo-mutants "
     "mutates a file that kernel-source-tests reaches through #[path] outside its own tree is not documented "
     "(docs/design/issue-950-kernel-split-plan.md, 試験と計測の前と後)."),
    ("DOCS", "manual", "tools/syn-check/notes/module-wiring.md (the transition is gone), docs/migration.md and "
     "CHANGELOG.md (the drafts in the plan, with the measured old and new names), the doc text of "
     "tests/kernel_util_compatibility.rs that says names start with fraktor_actor::kernel."),
)


class Drift(Exception):
    """The tree is in neither the old nor the new state the script knows."""


@dataclass
class Tree:
    """The repository as the steps see it: the files on disk, with the moves,
    writes and deletions of the steps so far laid over them."""

    root: Path
    moves: list[tuple[str, str]] = field(default_factory=list)
    writes: dict[str, str] = field(default_factory=dict)
    deletes: set[str] = field(default_factory=set)
    links: dict[str, str] = field(default_factory=dict)
    log: list[str] = field(default_factory=list)

    def _on_disk(self, path: str) -> str:
        for source, target in reversed(self.moves):
            if path == target or path.startswith(target + "/"):
                return source + path[len(target):]
        return path

    def _moved_away(self, path: str) -> bool:
        return any(path == source or path.startswith(source + "/") for source, _ in self.moves)

    def exists(self, path: str) -> bool:
        if path in self.deletes:
            return False
        if path in self.writes:
            return True
        if self._moved_away(path) and self._on_disk(path) == path:
            return False
        return (self.root / self._on_disk(path)).exists()

    def read(self, path: str) -> str:
        if path in self.writes:
            return self.writes[path]
        if not self.exists(path):
            raise Drift(f"{path} does not exist")
        return (self.root / self._on_disk(path)).read_text(encoding="utf-8")

    def write(self, path: str, text: str) -> None:
        if self.exists(path) and self.read(path) == text:
            return
        if self.writes.get(path) != text:
            self.log.append(f"write {path}" if not self.exists(path) else f"edit {path}")
        self.writes[path] = text

    def delete(self, path: str) -> None:
        if not self.exists(path):
            return
        self.log.append(f"git rm {path}")
        self.deletes.add(path)
        self.writes.pop(path, None)

    def link(self, path: str, target: str) -> None:
        """A relative symbolic link at `path` to `target`; a different file there is drift."""
        disk = self.root / path
        if disk.is_symlink() and os.readlink(disk) == target:
            return
        if disk.exists() or disk.is_symlink() or path in self.writes:
            raise Drift(f"{path} exists and is not the link to {target}")
        if self.links.get(path) != target:
            self.log.append(f"symlink {path} -> {target}")
        self.links[path] = target

    def move(self, source: str, target: str) -> None:
        self.log.append(f"git mv {source} {target}")
        self.moves.append((source, target))

    def files(self, directory: str, suffix: str = "") -> list[str]:
        found = set()

        def walk(disk: Path, logical: str) -> None:
            if disk.is_file():
                found.add(logical)
            elif disk.is_dir():
                for file in disk.rglob("*"):
                    if file.is_file():
                        found.add(logical + "/" + file.relative_to(disk).as_posix())

        if not (self._moved_away(directory) and self._on_disk(directory) == directory):
            walk(self.root / self._on_disk(directory), directory)
            found = {path for path in found if not (self._moved_away(path) and self._on_disk(path) == path)}
        for source, target in self.moves:
            if target.startswith(directory + "/"):
                walk(self.root / source, target)
        found |= {path for path in self.writes if path.startswith(directory + "/")}
        return sorted(path for path in found if path.endswith(suffix) and path not in self.deletes)

    def glob(self, pattern: str) -> list[str]:
        return sorted(path.relative_to(self.root).as_posix() for path in self.root.glob(pattern))

    def flush(self) -> None:
        git = ["git", "-C", str(self.root)]
        for source, target in self.moves:
            (self.root / target).parent.mkdir(parents=True, exist_ok=True)
            subprocess.run([*git, "mv", source, target], check=True)
        for path in sorted(self.deletes):
            subprocess.run([*git, "rm", "-q", path], check=True)
        for path, text in sorted(self.writes.items()):
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8")
        # A rewritten path can make a line longer than rustfmt keeps it; the
        # repository's rustfmt.toml lays it out again.
        rust = sorted(path for path in self.writes if path.startswith("crates/") and path.endswith(".rs"))
        if rust:
            subprocess.run(
                ["rustfmt", "--edition", "2021", *rust], cwd=self.root, check=True, stderr=subprocess.DEVNULL
            )
        for path, target in sorted(self.links.items()):
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            os.symlink(target, self.root / path)
        if self.writes or self.links:
            subprocess.run([*git, "add", "--", *sorted(self.writes), *sorted(self.links)], check=True)


def replace_once(tree: Tree, path: str, old: str, new: str) -> None:
    """Replaces the one `old` in `path` by `new`; nothing when `new` is already there."""
    text = tree.read(path)
    if new and new in text:
        return
    if old not in text:
        if not new:
            return
        raise Drift(f"{path}: neither the old nor the new text is there: {old[:80]!r}")
    if text.count(old) != 1:
        raise Drift(f"{path}: {old!r} is there {text.count(old)} times")
    tree.write(path, text.replace(old, new))


def write_new(tree: Tree, path: str, text: str) -> None:
    """Writes a file the split creates; a different file already there is drift."""
    if tree.exists(path) and tree.read(path) != text:
        raise Drift(f"{path} exists with other content than the split writes")
    tree.write(path, text)


# --- templates -------------------------------------------------------------

KERNEL_MANIFEST = """\
[package]
name = "fraktor-actor-kernel"
version = "0.0.0"
edition = "2021"
# Crate-level license is Apache-2.0; per-file license headers state each source file's SPDX identifier.
license = "Apache-2.0"
publish = false

[lints]
workspace = true

# The kernel's unit tests and MBT run only through tools/kernel-source-tests,
# whose dev-dependency links the test host (T1', #1021). This crate defines no
# execution host, so its own unit-test binary would not link. Its doctests stay.
[lib]
test = false

[features]
# The blocking waits (`TerminationFuture::await_result`, `ActorSystem::close`,
# `ActorSystem::attach_wait_driver`) and their error type (#730, #947). The
# bundle's `std` turns it on, so a build of the bundle without `std` does not
# offer them, as before (design §3.4).
blocking-api = []
test-support = []

# The kernel depends on the port alone among the fraktor crates, in every kind
# of dependency (design §9.4, scripts/check_crate_dependencies.py).
[dependencies]
fraktor-actor-port = { path = "../fraktor-actor-port" }
# Collects the extensions libraries register at link time (#277).
# `library_extension!` expands to the macro linkme writes for the slice and
# passes it `#![linkme_macro = ..]`, linkme's own protocol between its
# attribute and that macro (#1044 C1). The exact version keeps that protocol
# fixed; a change of the version is the control that shows it still holds.
linkme = "=0.3.38"
portable-atomic = { version = "1", default-features = false, features = ["fallback", "critical-section"] }
spin = { version = "0.9", default-features = false, features = ["spin_mutex", "once", "portable_atomic"] }

# The kernel's `Arc` (kernel/sync.rs) comes from here only on targets without
# pointer-sized atomics.
[target.'cfg(not(target_has_atomic = "ptr"))'.dependencies]
portable-atomic-util = { version = "0.2", default-features = false, features = ["alloc"] }

# The identifier counters (kernel/id_allocator.rs) update inside a critical
# section only on targets without 64-bit atomics; the final binary provides
# the section implementation.
[target.'cfg(not(target_has_atomic = "64"))'.dependencies]
critical-section = { version = "1.2", default-features = false }

[dev-dependencies]
critical-section = { version = "1.2", features = ["std"] }
itf = "0.4.0"
quint-connect = "0.1.2"
serde = { version = "1.0", features = ["derive"] }
"""

KERNEL_LIB = """\
//! The kernel of the actor system: the part that runs without the standard
//! library and reaches its environment through the ports of
//! `fraktor-actor-port` alone (#931 S10-3, #950).
//!
//! The root holds the `kernel` module (design D5), so a type's path is
//! `fraktor_actor_kernel::kernel::<module>::<type>`; the bundle `fraktor-actor`
//! keeps `fraktor_actor::kernel::...` by re-exporting the module. The kernel
//! defines no execution host: the final binary links exactly one, which the
//! bundle defines (design §2.8).

#![no_std]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;
// The kernel's unit tests run on a host with std (#967, design §9.1).
#[cfg(test)]
extern crate std;

pub mod kernel;
"""

KERNEL_BUILD = """\
// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Writes `fraktor-ext.x`, the linker script an embedded binary adds with
//! `-Tfraktor-ext.x`, and puts it on the link search path.
//!
//! The link-time registrations of `library_extension!` live in the linker
//! sections linkme names after the slice. The default `link.x` of
//! `cortex-m-rt` does not know those sections, so it leaves them in RAM
//! outside the `.data` range that start-up copies from flash. The script
//! places them in flash after `.rodata` instead.
//!
//! The section names come from the slice's name, which this script reads
//! from the source file that declares it, so the two cannot drift apart. The
//! kernel declares the slice, so its build script writes the script. The
//! final binary finds it through the search path, as it finds `link.x` of
//! `cortex-m-rt`; the embedded link check builds such a binary (#1013).

use std::env;
use std::fs;
use std::path::PathBuf;

/// The source file that declares the slice of link-time registrations.
const SLICE_SOURCE: &str = "src/kernel/extension/library_extension.rs";

/// The declaration whose name the sections take, up to the name.
const SLICE_PREFIX: &str = "pub static ";

/// The type of the slice, after the name.
const SLICE_SUFFIX: &str = ": [LibraryExtension];";

fn main() {
  println!("cargo:rerun-if-changed={SLICE_SOURCE}");
  let source = fs::read_to_string(SLICE_SOURCE).expect("the slice's source file is readable");
  let slice = source
    .lines()
    .find_map(|line| line.trim().strip_prefix(SLICE_PREFIX)?.strip_suffix(SLICE_SUFFIX))
    .expect("the source file declares the slice of link-time registrations");
  let script = format!(
    "SECTIONS\\n{{\\n  linkme_{slice} : ALIGN(4)\\n  {{\\n    __start_linkme_{slice} = .;\\n    \\
     KEEP(*(linkme_{slice}))\\n    __stop_linkme_{slice} = .;\\n  }} > FLASH\\n\\n  linkm2_{slice} :\\n  {{\\n    \\
     KEEP(*(linkm2_{slice}))\\n  }} > FLASH\\n}}\\nINSERT AFTER .rodata;\\n"
  );
  let out = PathBuf::from(env::var_os("OUT_DIR").expect("cargo sets OUT_DIR"));
  fs::write(out.join("fraktor-ext.x"), script).expect("the linker script is written");
  println!("cargo:rustc-link-search={}", out.display());
}
"""

# The file keeps the header it had: changing a file's licence header is a
# decision of the file-origin list (#206), not of this split.
BUNDLE_BUILD = KERNEL_BUILD[: KERNEL_BUILD.index("//! Writes")] + """\
//! The build script the `links` key in Cargo.toml needs. That key makes Cargo
//! refuse two crates that would both define the execution host symbol
//! (design §2.8, #999). The embedded linker script of `library_extension!` is
//! written by the build script of `fraktor-actor-kernel`, which declares the
//! slice (#950).

fn main() {
  println!("cargo:rerun-if-changed=build.rs");
}
"""

KERNEL_SOURCE_TESTS_LIB = "unittests src/lib.rs [kernel_source_tests]"
# The quint job's MBT commands, wrapped so that the job's check of the replays
# sees what they select (#922).
QUINT_MBT_RUN = 'PATH="$PWD/node_modules/.bin:$PATH" python3 scripts/mbt_test_selection.py --job quint run --step "quint-connect MBT" --'
# The replays of the kernel's tests: their test binary is kernel-source-tests's
# library, which names the kernel's tests under its module of the kernel crate.
MBT_REPLAYS = "mbt-replays.json"
KERNEL_SOURCE_TESTS_MANIFEST = "tools/kernel-source-tests/Cargo.toml"
KERNEL_SOURCE_TESTS_TARGET = "kernel_source_tests"
KERNEL_SOURCE_TESTS_STEP = "kernel unit tests with the blocking waits (#950)"
OLD_KERNEL_SOURCE_TESTS_MODULE = "bundle_source"
KERNEL_SOURCE_TESTS_MODULE = "kernel_crate"

TEST_MAP_TEXT = f"""\
# 種別\t前の名前\t後の名前
# place は 種別\t前の job\t前の step\t前の名前\t後の job\t後の step\t後の名前
# #931 S10-3（#950）：kernel のソースを crate fraktor-actor-kernel へ動かした。scripts/s10_3_split_kernel.py が書く
# kernel の単体試験と MBT は、kernel-source-tests（T1'）だけで流れる。kernel の crate は [lib] test = false
place\tcheck\tcargo test\tunittests src/lib.rs [fraktor_actor]::kernel::*\tkernel-no-std\t{KERNEL_SOURCE_TESTS_STEP}\t{KERNEL_SOURCE_TESTS_LIB}::{KERNEL_SOURCE_TESTS_MODULE}::kernel::*
place\tquint (mbt)\tquint-connect MBT\tunittests src/lib.rs [fraktor_actor]::kernel::*\tquint (mbt)\tquint-connect MBT\t{KERNEL_SOURCE_TESTS_LIB}::{KERNEL_SOURCE_TESTS_MODULE}::kernel::*
ran\t{KERNEL_SOURCE_TESTS_LIB}::{OLD_KERNEL_SOURCE_TESTS_MODULE}::kernel::*\t{KERNEL_SOURCE_TESTS_LIB}::{KERNEL_SOURCE_TESTS_MODULE}::kernel::*
ran\tdoc [fraktor_actor]::{OLD_SOURCE}*\tdoc [fraktor_actor_kernel]::{NEW_SOURCE}*
source\t{OLD_SOURCE}*\t{NEW_SOURCE}*
"""


# --- steps -----------------------------------------------------------------


def step_move_sources(tree: Tree) -> None:
    """Item 1: `git mv` src/kernel.rs and src/kernel/** into the kernel crate."""
    old = (tree.exists(f"{BUNDLE}/src/kernel.rs"), tree.exists(f"{BUNDLE}/src/kernel"))
    new = (tree.exists(f"{KERNEL}/src/kernel.rs"), tree.exists(f"{KERNEL}/src/kernel"))
    if any(old) and any(new):
        raise Drift("the kernel's source is in both crates: a half-moved tree")
    if all(new):
        return
    if not all(old):
        raise Drift("the kernel's source is in neither crate")
    tree.move(f"{BUNDLE}/src/kernel.rs", f"{KERNEL}/src/kernel.rs")
    tree.move(OLD_SOURCE, NEW_SOURCE)


def step_kernel_crate(tree: Tree) -> None:
    """Items 1-3: the kernel crate's manifest, root and build script."""
    write_new(tree, f"{KERNEL}/Cargo.toml", KERNEL_MANIFEST)
    write_new(tree, f"{KERNEL}/src/lib.rs", KERNEL_LIB)
    write_new(tree, f"{KERNEL}/build.rs", KERNEL_BUILD)


def replace_blocking_cfg(text: str) -> str:
    """`fraktor_blocking_api` inside a cfg becomes the feature `blocking-api`."""
    lines = []
    for line in text.splitlines(keepends=True):
        if "cfg" in line:
            line = re.sub(rf"\b{BLOCKING_CFG}\b", BLOCKING_FEATURE, line)
        lines.append(line)
    return "".join(lines)


def step_blocking_feature(tree: Tree) -> None:
    """Item 2: cfg `fraktor_blocking_api` becomes the kernel's feature `blocking-api`."""
    for path in tree.files(f"{KERNEL}/src", ".rs"):
        text = tree.read(path)
        new = replace_blocking_cfg(text)
        if re.search(rf"\b{BLOCKING_CFG}\b", new):
            raise Drift(f"{path} names {BLOCKING_CFG} outside a cfg")
        tree.write(path, new)


DOC_LINE = re.compile(r"^(\s*//[/!].*)$", re.MULTILINE)


def rewrite_doc_examples(text: str) -> str:
    """Doc comments name the kernel crate: its doctests cannot reach the bundle."""
    return DOC_LINE.sub(lambda match: re.sub(r"\bfraktor_actor::", "fraktor_actor_kernel::", match.group(1)), text)


def step_doc_examples(tree: Tree) -> None:
    """S10-2 item 3: the kernel's doc examples name `fraktor_actor_kernel`."""
    for path in (f"{KERNEL}/src/kernel.rs", *tree.files(NEW_SOURCE, ".rs")):
        tree.write(path, rewrite_doc_examples(tree.read(path)))


INCLUDE = re.compile(r'(include_(?:str|bytes)!\(\s*")([^"]+)(")')
PACKAGE_RELATIVE_SPEC = '"specs/'


def rewrite_includes(text: str, old_file: str, new_file: str) -> str:
    """Keeps each `include_str!`/`include_bytes!` path naming the file it named
    before the move. A path into the moved tree moves with it and stays."""
    old_dir, new_dir = posixpath.dirname(old_file), posixpath.dirname(new_file)

    def keep(match: re.Match[str]) -> str:
        literal = match.group(2)
        target = posixpath.normpath(posixpath.join(old_dir, literal))
        if target == OLD_SOURCE or target.startswith(OLD_SOURCE + "/"):
            return match.group(0)
        return match.group(1) + posixpath.relpath(target, new_dir) + match.group(3)

    return INCLUDE.sub(keep, text)


# The directory the kernel's tests run in: cargo starts a test in its package's
# directory, and the kernel's tests run only through kernel-source-tests.
KERNEL_TESTS_DIR = "tools/kernel-source-tests"
# The link inside kernel-source-tests through which its root reaches the kernel
# crate's source, relative so that it holds in every checkout.
KERNEL_SOURCE_LINK = "kernel_src"
KERNEL_SOURCE_LINK_TARGET = posixpath.relpath(f"{KERNEL}/src", f"{KERNEL_TESTS_DIR}/src")


def step_relative_paths(tree: Tree) -> None:
    """The kernel's tests read fixtures and specs that stay in the bundle's
    directory (the coordinator's decision, msg_1adcdee28cbc): compile-time
    includes keep naming the same files, and the `specs/` paths the MBT tests
    open from their working directory name the bundle's specs from
    tools/kernel-source-tests. `../../docs/...` resolves the same from both."""
    specs = posixpath.relpath(f"{BUNDLE}/specs", KERNEL_TESTS_DIR)
    for path in tree.files(NEW_SOURCE, ".rs"):
        old_path = OLD_SOURCE + path[len(NEW_SOURCE):]
        text = rewrite_includes(tree.read(path), old_path, path)
        text = text.replace(PACKAGE_RELATIVE_SPEC, f'"{specs}/')
        tree.write(path, text)


def step_kernel_test_imports(tree: Tree) -> None:
    """Tests of the blocking waits that leaned on the bundle's std prelude.
    The kernel crate is `no_std`, and its tests now build with `blocking-api`."""
    replace_once(
        tree,
        f"{NEW_SOURCE}/actor_system/termination_wait_error_test.rs",
        "use core::time::Duration;\nuse std::sync::Arc;\n",
        "use alloc::string::ToString;\nuse core::time::Duration;\nuse std::sync::Arc;\n",
    )


def step_build_scripts(tree: Tree) -> None:
    """Item 2: the bundle's build script keeps only what `links` needs."""
    path = f"{BUNDLE}/build.rs"
    if tree.read(path) != BUNDLE_BUILD:
        if "BLOCKING_API_CFG" not in tree.read(path):
            raise Drift(f"{path} is neither the old nor the new build script")
        tree.write(path, BUNDLE_BUILD)


def step_bundle_manifest(tree: Tree) -> None:
    """Items 2-3: the bundle depends on the kernel crate and turns on its features."""
    path = f"{BUNDLE}/Cargo.toml"
    replace_once(
        tree,
        path,
        "# a build script; build.rs, which writes the embedded linker script of\n# `library_extension!`, is that script.\n",
        "# a build script; build.rs is that script. The kernel's build script writes\n"
        "# the embedded linker script of `library_extension!` (#950).\n",
    )
    replace_once(
        tree,
        path,
        'std = ["dep:fraktor-actor-adaptor-std", "critical-section/std"]\ntest-support = []\n',
        'std = ["dep:fraktor-actor-adaptor-std", "fraktor-actor-kernel/blocking-api", "critical-section/std"]\n'
        'test-support = ["fraktor-actor-kernel/test-support"]\n',
    )
    replace_once(
        tree,
        path,
        'optional = true }\nfraktor-actor-port = { path = "../fraktor-actor-port" }\n',
        'optional = true }\nfraktor-actor-kernel = { path = "../fraktor-actor-kernel" }\n'
        'fraktor-actor-port = { path = "../fraktor-actor-port" }\n',
    )
    replace_once(
        tree,
        path,
        "# Collects the extensions libraries register at link time (#277).\n"
        "# `library_extension!` expands to the macro linkme writes for the slice and\n"
        "# passes it `#![linkme_macro = ..]`, linkme's own protocol between its\n"
        "# attribute and that macro (#1044 C1). The exact version keeps that protocol\n"
        "# fixed; a change of the version is the control that shows it still holds.\n"
        'linkme = "=0.3.38"\n'
        'portable-atomic = { version = "1", default-features = false, features = ["fallback", "critical-section"] }\n',
        "",
    )
    replace_once(
        tree,
        path,
        "# The kernel's `Arc` (kernel/sync.rs) comes from here only on targets without\n"
        "# pointer-sized atomics.\n"
        "[target.'cfg(not(target_has_atomic = \"ptr\"))'.dependencies]\n"
        'portable-atomic-util = { version = "0.2", default-features = false, features = ["alloc"] }\n\n',
        "",
    )
    replace_once(
        tree,
        path,
        "# The identifier counters (kernel/id_allocator.rs) update inside a critical\n"
        "# section only on targets without 64-bit atomics; the final binary provides\n"
        "# the section implementation.\n",
        "# The kernel's identifier counters update inside a critical section on\n"
        "# targets without 64-bit atomics; the final binary provides the section\n"
        "# implementation, and `std` turns on the one of the standard library.\n",
    )


def step_bundle_root(tree: Tree) -> None:
    """Item 4 (approved, e38169): the bundle re-exports the kernel module."""
    path = f"{BUNDLE}/src/lib.rs"
    replace_once(
        tree,
        path,
        "extern crate alloc;\n"
        "// The kernel's unit tests run on a host with std even when the crate is built\n"
        "// without it (#967, design §9.1). With the feature, std is already linked.\n"
        "#[cfg(all(test, not(feature = \"std\")))]\n"
        "extern crate std;\n",
        "extern crate alloc;\n",
    )
    replace_once(
        tree,
        path,
        "pub mod adaptor;\npub mod kernel;\n",
        "pub mod adaptor;\n\npub use fraktor_actor_kernel::kernel;\n",
    )


def step_bundle_adaptor(tree: Tree) -> None:
    """The approved definition of `TerminationWaitError` (e38169), and the
    bundle's own code naming the kernel by its definition path. The ask
    family's files wait for A2 (hook A2-ASK-METHODS)."""
    replace_once(
        tree,
        f"{BUNDLE}/src/adaptor.rs",
        "pub use crate::kernel::actor_system::TerminationWaitError;",
        "pub use fraktor_actor_kernel::kernel::actor_system::TerminationWaitError;",
    )
    # The kernel's `Arc` alias is crate-private; the adaptor builds only with
    # std, where it is the standard library's `Arc`, as other crates name it.
    channel = f"{BUNDLE}/src/adaptor/channel_boundary.rs"
    replace_once(tree, channel, "use crate::kernel::sync::Arc;\n", "")
    replace_once(tree, channel, "use core::time::Duration;\n", "use core::time::Duration;\nuse std::sync::Arc;\n")
    for name in ("channel_boundary.rs", "wait_driver.rs"):
        path = f"{BUNDLE}/src/adaptor/{name}"
        text = tree.read(path).replace("use crate::kernel::", "use fraktor_actor_kernel::kernel::")
        tree.write(path, sort_use_runs(text))


def use_key(line: str) -> list[tuple[int, str]]:
    """The order rustfmt gives a one-line `use`: `self`, `super` and `crate`
    first, then lower-case segments before capitalised ones."""
    path = line.strip().removeprefix("pub ").removeprefix("use ").rstrip(";")
    key = []
    for segment in path.split("::"):
        if segment in ("self", "super", "crate"):
            key.append((0, segment))
        elif segment[:1].islower() or segment[:1] == "_":
            key.append((1, segment))
        else:
            key.append((2, segment))
    return key


def sort_use_runs(text: str) -> str:
    """Sorts each run of consecutive one-line `use` items."""
    lines = text.splitlines(keepends=True)
    out: list[str] = []
    run: list[str] = []
    one_line_use = re.compile(r"^(pub )?use [^{};]*;\n?$")

    def end_run() -> None:
        out.extend(sorted(run, key=use_key))
        run.clear()

    for line in lines:
        if one_line_use.match(line):
            run.append(line)
        else:
            end_run()
            out.append(line)
    end_run()
    return "".join(out)


def step_workspace(tree: Tree) -> None:
    """The workspace member, and the test profile of #813 for the kernel's code."""
    replace_once(
        tree,
        "Cargo.toml",
        'members = ["crates/fraktor-actor", "crates/fraktor-actor-adaptor-std", "crates/fraktor-actor-port", ',
        'members = ["crates/fraktor-actor", "crates/fraktor-actor-adaptor-std", "crates/fraktor-actor-kernel", '
        '"crates/fraktor-actor-port", ',
    )
    replace_once(
        tree,
        "Cargo.toml",
        "[profile.test.package.fraktor-actor]\nopt-level = 1\n",
        "[profile.test.package.fraktor-actor]\nopt-level = 1\n\n"
        "# The kernel's code, which case 11 runs, moved to its own crate (#950).\n"
        "[profile.test.package.fraktor-actor-kernel]\nopt-level = 1\n",
    )


def edit_lock(text: str, with_dev: bool) -> str:
    """Adds the kernel crate to a lock file that resolves the bundle, and moves
    the dependencies the kernel took over out of the bundle's entry."""
    blocks = text.split("\n\n")
    names = [re.search(r'^name = "([^"]+)"', block, re.MULTILINE) for block in blocks]
    index = {match.group(1): i for i, match in enumerate(names) if match and block_is_package(blocks[i])}
    if "fraktor-actor" not in index:
        raise Drift("the lock file does not resolve fraktor-actor")
    bundle = blocks[index["fraktor-actor"]]
    bundle_deps = re.findall(r'^ "([^"]+)",$', bundle, re.MULTILINE)
    wanted = set(KERNEL_LOCK_DEPENDENCIES) | (set(KERNEL_LOCK_DEV_DEPENDENCIES) if with_dev else set())
    if "fraktor-actor-kernel" not in index:
        kernel_deps = [dep for dep in bundle_deps if dep.split(" ")[0] in wanted]
        kernel = '[[package]]\nname = "fraktor-actor-kernel"\nversion = "0.0.0"\ndependencies = [\n'
        kernel += "".join(f' "{dep}",\n' for dep in kernel_deps) + "]"
        position = next(
            (i for i, match in enumerate(names) if match and block_is_package(blocks[i]) and match.group(1) > "fraktor-actor-kernel"),
            len(blocks),
        )
        blocks.insert(position, kernel)
    new_deps = [dep for dep in bundle_deps if dep.split(" ")[0] not in MOVED_DEPENDENCIES]
    if "fraktor-actor-kernel" not in new_deps:
        new_deps.append("fraktor-actor-kernel")
    new_deps.sort()
    listed = "dependencies = [\n" + "".join(f' "{dep}",\n' for dep in new_deps) + "]"
    blocks[blocks.index(bundle)] = re.sub(r'dependencies = \[\n(?: "[^"]+",\n)*\]', lambda _: listed, bundle, count=1)
    return "\n\n".join(blocks)


def block_is_package(block: str) -> bool:
    return block.lstrip().startswith("[[package]]")


def step_lock_files(tree: Tree) -> None:
    """The lock files of the workspaces that resolve the bundle."""
    tree.write(ROOT_LOCK, edit_lock(tree.read(ROOT_LOCK), with_dev=True))
    for path in TOOL_LOCKS:
        tree.write(path, edit_lock(tree.read(path), with_dev=False))


def step_kernel_source_tests(tree: Tree) -> None:
    """Item 6, as the coordinator decided (msg_1adcdee28cbc): tools/kernel-source-tests
    keeps a small root that reaches the kernel crate's source through `#[path]`,
    so no product code names the test host."""
    path = "tools/kernel-source-tests/Cargo.toml"
    replace_once(
        tree,
        path,
        "# The kernel's source as this crate's library. The root (src/lib.rs) loads the\n"
        "# same `kernel` module tree the bundle `fraktor-actor` builds; its unit tests\n"
        "# then link the test host instead of a host the product defines.\n",
        "# The kernel's source as this crate's library. The root (src/lib.rs) loads the\n"
        "# same `kernel` module tree `fraktor-actor-kernel` builds (#950); its unit\n"
        "# tests then link the test host instead of a host the product defines.\n",
    )
    replace_once(
        tree,
        "tools/kernel-source-tests/src/lib.rs",
        "/// The directory of the bundle's source, so that `kernel.rs` and its child\n"
        "/// modules under `kernel/` resolve as they do in the bundle. A `#[path]` on\n"
        "/// the `kernel` module itself would look for the children beside `kernel.rs`.\n"
        '#[path = "../../../crates/fraktor-actor/src"]\n'
        f"mod {OLD_KERNEL_SOURCE_TESTS_MODULE} {{\n"
        "  pub mod kernel;\n"
        "}\n"
        "\n"
        f"pub use {OLD_KERNEL_SOURCE_TESTS_MODULE}::kernel;\n",
        "/// The source directory of the kernel crate `fraktor-actor-kernel`, so that\n"
        "/// `kernel.rs` and its child modules under `kernel/` resolve as they do\n"
        "/// there. A `#[path]` on the `kernel` module itself would look for the\n"
        "/// children beside `kernel.rs`. The kernel crate's own root names no test\n"
        "/// host, so this root stays (#950).\n"
        "///\n"
        f"/// `{KERNEL_SOURCE_LINK}` is a symbolic link to that directory, inside this\n"
        "/// package: cargo-mutants does not follow a `#[path]` out of the package's\n"
        "/// directory (it found no mutant that way, run 47388126866).\n"
        f'#[path = "{KERNEL_SOURCE_LINK}"]\n'
        f"mod {KERNEL_SOURCE_TESTS_MODULE} {{\n"
        "  pub mod kernel;\n"
        "}\n"
        "\n"
        f"pub use {KERNEL_SOURCE_TESTS_MODULE}::kernel;\n",
    )
    replace_once(
        tree,
        path,
        "# The kernel's own features; `std` of the bundle is not one (the kernel's\n"
        "# source does not read it). `scripts/check_kernel_source_tests_manifest.py`\n"
        "# keeps this list and the dependencies below in step with fraktor-actor.\n"
        "[features]\n"
        "default = []\n"
        "test-support = []\n",
        "# The kernel crate's features. `scripts/check_kernel_source_tests_manifest.py`\n"
        "# keeps this list and the dependencies below in step with fraktor-actor-kernel.\n"
        "[features]\n"
        "default = []\n"
        "blocking-api = []\n"
        "test-support = []\n",
    )
    tree.delete("tools/kernel-source-tests/build.rs")
    tree.link(f"{KERNEL_TESTS_DIR}/src/{KERNEL_SOURCE_LINK}", KERNEL_SOURCE_LINK_TARGET)


def step_kernel_source_tests_check(tree: Tree) -> None:
    """Item 6: the manifest check compares the copy with the kernel crate."""
    path = "scripts/check_kernel_source_tests_manifest.py"
    replace_once(
        tree,
        path,
        '"""Checks that tools/kernel-source-tests builds the kernel\'s source as the bundle does.\n'
        "\n"
        "`tools/kernel-source-tests` builds the kernel's source (crates/fraktor-actor/src/kernel)\n"
        "as a library of its own, in a workspace of its own, so its unit tests link the test\n"
        "host (#1021, #964, #931 S10). Its manifest copies the bundle's dependencies and\n"
        "features; if the two drift, the tests build the kernel with other dependencies than\n"
        "the product. This script compares the two manifests and lists every difference.\n"
        "\n"
        "Allowed differences:\n"
        "- the bundle's `std` feature and the dependency it enables (`fraktor-actor-adaptor-std`):\n"
        "  the kernel's source does not read them;\n"
        "- the bundle's dev-dependency `fraktor-testkit`, which the kernel's unit tests do not use;\n"
        "- the copy's dev-dependency `kernel-test-host`, the host its tests link.\n",
        '"""Checks that tools/kernel-source-tests builds the kernel crate as the workspace does.\n'
        "\n"
        "`tools/kernel-source-tests` builds the kernel crate's source (crates/fraktor-actor-kernel/src/kernel)\n"
        "as a library of its own, in a workspace of its own, so its unit tests link the test\n"
        "host (#1021, #964, #931 S10). Its manifest copies the kernel crate's dependencies and\n"
        "features; if the two drift, the tests build the kernel with other dependencies than\n"
        "the product. This script compares the two manifests and lists every difference.\n"
        "\n"
        "Allowed differences:\n"
        "- the copy's `default` feature, which is empty;\n"
        "- the copy's dev-dependency `kernel-test-host`, the host its tests link.\n",
    )
    replace_once(
        tree,
        path,
        'BUNDLE = Path("crates/fraktor-actor/Cargo.toml")\n'
        'COPY = Path("tools/kernel-source-tests/Cargo.toml")\n'
        "\n"
        'BUNDLE_ONLY_DEPENDENCIES = {"fraktor-actor-adaptor-std"}\n'
        'BUNDLE_ONLY_FEATURES = {"default", "std"}\n'
        'COPY_ONLY_FEATURES = {"default"}\n'
        'BUNDLE_ONLY_DEV_DEPENDENCIES = {"fraktor-testkit"}\n',
        'KERNEL = Path("crates/fraktor-actor-kernel/Cargo.toml")\n'
        'COPY = Path("tools/kernel-source-tests/Cargo.toml")\n'
        "\n"
        "KERNEL_ONLY_DEPENDENCIES: set[str] = set()\n"
        "KERNEL_ONLY_FEATURES: set[str] = set()\n"
        'COPY_ONLY_FEATURES = {"default"}\n'
        "KERNEL_ONLY_DEV_DEPENDENCIES: set[str] = set()\n",
    )
    text = tree.read(path)
    for old, new in (
        ("BUNDLE_ONLY_DEPENDENCIES", "KERNEL_ONLY_DEPENDENCIES"),
        ("BUNDLE_ONLY_FEATURES", "KERNEL_ONLY_FEATURES"),
        ("BUNDLE_ONLY_DEV_DEPENDENCIES", "KERNEL_ONLY_DEV_DEPENDENCIES"),
        ("args.repo / BUNDLE", "args.repo / KERNEL"),
        ("is in the bundle but not in the copy", "is in the kernel crate but not in the copy"),
        ("is in the copy but not in the bundle", "is in the copy but not in the kernel crate"),
        ("differs: bundle {left[name]!r}", "differs: kernel crate {left[name]!r}"),
    ):
        text = text.replace(old, new)
    tree.write(path, text)
    test = "scripts/check_kernel_source_tests_manifest_test.py"
    text = tree.read(test)
    for old, new in (
        ("check.BUNDLE", "check.KERNEL"),
        ("def test_a_dev_dependency_added_to_the_bundle_fails", "def test_a_dev_dependency_added_to_the_kernel_crate_fails"),
        ("def test_a_target_table_only_in_the_bundle_fails", "def test_a_target_table_only_in_the_kernel_crate_fails"),
        ("def test_a_target_dev_dependency_added_to_the_bundle_fails",
         "def test_a_target_dev_dependency_added_to_the_kernel_crate_fails"),
        ('for crate in ("crates/fraktor-actor-port", "crates/fraktor-actor-adaptor-std", "crates/fraktor-testkit", "tools/kernel-test-host"):',
         'for crate in ("crates/fraktor-actor-port", "tools/kernel-test-host"):'),
    ):
        text = text.replace(old, new)
    tree.write(test, text)


def step_syn_check(tree: Tree) -> None:
    """The split removes the transition: `fraktor-actor` from PORT's
    re-exporters, and the list KERNEL with the origin only it used."""
    path = "tools/syn-check/src/rules/module_wiring/port_reexport.rs"
    replace_once(
        tree,
        path,
        "/// re-exports them from then on. `fraktor-actor` is a re-exporter only while\n"
        "/// the files have not moved yet: the crates PR of S10-3 (#950) removes it.\n",
        "/// re-exports them from then on.\n",
    )
    replace_once(tree, path, 'reexporters: &["fraktor-actor-kernel", "fraktor-actor"],', 'reexporters: &["fraktor-actor-kernel"],')
    text = tree.read(path)
    kernel = re.search(r"\n/// The re-export of `fraktor-actor` from its own kernel: S7 \(#947\)\..*?\n};\n", text, re.DOTALL)
    if kernel:
        text = text[: kernel.start()] + "\n" + text[kernel.end():]
    text = text.replace(
        "const SOURCES: [&Source; 4] = [&PORT, &ADAPTOR_STD, &KERNEL_CRATE, &KERNEL];",
        "const SOURCES: [&Source; 3] = [&PORT, &ADAPTOR_STD, &KERNEL_CRATE];",
    )
    text = text.replace(
        "  /// The re-exporting crate itself, through `crate`. No manifest is read.\n  SameCrate,\n", ""
    )
    text = text.replace("      | Origin::SameCrate => true,\n", "")
    text = text.replace(
        " in S6b (#946), from the\n//! adaptor of `fraktor-actor` to its own kernel in S7 (#947), and to the\n",
        " in S6b (#946), and to the\n",
    )
    if "SameCrate" in text or "const KERNEL:" in text or "&KERNEL]" in text:
        raise Drift(f"{path}: the transition is still there after the edit")
    tree.write(path, text)


def step_crate_dependencies(tree: Tree) -> None:
    """Item 7: the kernel depends on the port alone (normal, dev, build)."""
    path = "scripts/check_crate_dependencies.py"
    replace_once(
        tree,
        path,
        "The port depends on no other fraktor crate, in the workspace or outside it. Each adaptor depends on the port\n"
        "alone among them:",
        "The port depends on no other fraktor crate, in the workspace or outside it. The kernel depends on the port\n"
        "alone among them, and knows nothing of the adaptors nor of the bundle. Each adaptor depends on the port\n"
        "alone among them:",
    )
    replace_once(
        tree,
        path,
        'ADAPTOR_STD = "fraktor-actor-adaptor-std"\n',
        'ADAPTOR_STD = "fraktor-actor-adaptor-std"\nKERNEL = "fraktor-actor-kernel"\n',
    )
    replace_once(tree, path, "    ADAPTOR_STD: {PORT},\n}", "    ADAPTOR_STD: {PORT},\n    KERNEL: {PORT},\n}")
    test = "scripts/check_crate_dependencies_test.py"
    replace_once(
        tree,
        test,
        '            adaptor,\n            package("fraktor-actor", ("fraktor-actor-port", None), ("fraktor-actor-adaptor-std", None)),\n',
        '            adaptor,\n'
        '            package("fraktor-actor-kernel", ("fraktor-actor-port", None)),\n'
        '            package(\n'
        '                "fraktor-actor",\n'
        '                ("fraktor-actor-port", None),\n'
        '                ("fraktor-actor-adaptor-std", None),\n'
        '                ("fraktor-actor-kernel", None),\n'
        '            ),\n',
    )
    replace_once(
        tree,
        test,
        '        port = package("fraktor-actor-port", ("fraktor-actor-kernel", None))\n'
        '        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))\n'
        '        self.assertEqual(violations(workspace(adaptor, port)), ["fraktor-actor-port depends on fraktor-actor-kernel (normal)"])\n',
        '        port = package("fraktor-actor-port", ("fraktor-actor-adaptor-tokio", None))\n'
        '        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))\n'
        "        self.assertEqual(\n"
        '            violations(workspace(adaptor, port)), ["fraktor-actor-port depends on fraktor-actor-adaptor-tokio (normal)"]\n'
        "        )\n",
    )
    replace_once(
        tree,
        test,
        '        self.assertEqual(violations(metadata), ["fraktor-actor-adaptor-std is not in the workspace"])\n',
        "        self.assertEqual(\n"
        "            violations(metadata),\n"
        '            ["fraktor-actor-adaptor-std is not in the workspace", "fraktor-actor-kernel is not in the workspace"],\n'
        "        )\n"
        "\n"
        "    def test_the_kernel_reaching_the_bundle_or_an_adaptor_fails_in_every_kind(self) -> None:\n"
        '        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))\n'
        '        for target in ("fraktor-actor", "fraktor-actor-adaptor-std", "fraktor-testkit"):\n'
        '            for kind in (None, "dev", "build"):\n'
        '                kernel = package("fraktor-actor-kernel", ("fraktor-actor-port", None), (target, kind))\n'
        '                metadata = workspace(adaptor)\n'
        '                metadata["packages"] = [kernel if p["name"] == "fraktor-actor-kernel" else p for p in metadata["packages"]]\n'
        "                self.assertEqual(\n"
        '                    violations(metadata), [f"fraktor-actor-kernel depends on {target} ({kind or \'normal\'})"]\n'
        "                )\n",
    )


def step_ci(tree: Tree) -> None:
    """The kernel crate's own no_std checks; the blocking waits through its feature."""
    path = ".github/workflows/ci.yml"
    replace_once(
        tree,
        path,
        "          cargo check -p fraktor-actor-port --target thumbv7em-none-eabihf\n"
        "          cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf\n",
        "          cargo check -p fraktor-actor-port --target thumbv7em-none-eabihf\n"
        "          cargo check -p fraktor-actor-kernel --target thumbv7em-none-eabihf\n"
        "          cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf\n",
    )
    replace_once(
        tree,
        path,
        "      # The kernel's blocking waits (#931 stage S7, #947) build only under the\n"
        "      # cfg fraktor_blocking_api, which the bundle's build script sets when std\n"
        "      # is on. Setting it by hand without std checks that the waits use only\n"
        "      # the execution host's port, not the standard library. It is an internal\n"
        "      # check, not a configuration users can select. The separate target\n"
        "      # directory keeps the changed RUSTFLAGS from rebuilding the one above.\n"
        "      - name: cargo check (no_std, thumbv7em, blocking waits)\n"
        "        env:\n"
        "          RUSTFLAGS: --cfg fraktor_blocking_api\n"
        "          CARGO_TARGET_DIR: target/blocking-api-check\n"
        "        run: cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf\n",
        "      # The kernel's blocking waits (#931 stage S7, #947) build only under the\n"
        "      # kernel crate's feature blocking-api, which the bundle's std turns on\n"
        "      # (#950). Turning it on without std checks that the waits use only the\n"
        "      # execution host's port, not the standard library.\n"
        "      - name: cargo check (no_std, thumbv7em, blocking waits)\n"
        "        run: cargo check -p fraktor-actor-kernel --features blocking-api --target thumbv7em-none-eabihf\n",
    )


def step_embedded_link_check(tree: Tree) -> None:
    """The embedded link check reads the slice where the kernel's build script does."""
    path = "tools/embedded-link-check/check.py"
    replace_once(
        tree,
        path,
        'SLICE_SOURCE = HERE.parents[1] / "crates" / "fraktor-actor" / "src"',
        'SLICE_SOURCE = HERE.parents[1] / "crates" / "fraktor-actor-kernel" / "src"',
    )
    replace_once(
        tree,
        path,
        '    """Drops fraktor-actor\'s build of the profile, so that its build script\n',
        '    """Drops fraktor-actor-kernel\'s build of the profile, so that its build script\n',
    )
    replace_once(
        tree,
        path,
        'command = ["cargo", "clean", "-p", "fraktor-actor", "--target", TARGET]',
        'command = ["cargo", "clean", "-p", "fraktor-actor-kernel", "--target", TARGET]',
    )


def step_paths(tree: Tree) -> None:
    """Item 8: the files that name the kernel's source path (design §9.5)."""
    for path in (*PATH_FILES, *(p for pattern in PATH_FILE_GLOBS for p in tree.glob(pattern))):
        tree.write(path, tree.read(path).replace(OLD_SOURCE, NEW_SOURCE))


def step_file_origin(tree: Tree) -> None:
    """The kernel crate's root takes the row the bundle's root has in the
    file-origin list (the coordinator's decision, msg_1adcdee28cbc)."""
    origin = "docs/design/issue-206-file-origin.tsv"
    lines = tree.read(origin).splitlines(keepends=True)
    if not any(line.startswith(f"{KERNEL}/src/lib.rs\t") for line in lines):
        at = next(i for i, line in enumerate(lines) if line.startswith(f"{BUNDLE}/src/lib.rs\t"))
        lines.insert(at + 1, lines[at].replace(f"{BUNDLE}/src/lib.rs", f"{KERNEL}/src/lib.rs", 1))
        tree.write(origin, "".join(lines))


def step_test_jobs(tree: Tree) -> None:
    """The kernel's unit tests, MBT, coverage and mutants run through
    kernel-source-tests, with the features the bundle's tests built the kernel
    with (`std` turned the blocking waits on, and the testkit test-support)."""
    path = ".github/workflows/ci.yml"
    source_tests = (
        f"--manifest-path {KERNEL_TESTS_DIR}/Cargo.toml --lib --no-default-features --features test-support,blocking-api"
    )
    replace_once(
        tree,
        path,
        "        run: cargo test -j2 --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support\n",
        "        run: cargo test -j2 --locked --manifest-path tools/kernel-source-tests/Cargo.toml --lib --no-default-features --features test-support\n"
        "      # The tests the bundle's own unit tests ran before the split (#950): with\n"
        "      # the blocking waits, which the bundle's std turns on.\n"
        f"      - name: {KERNEL_SOURCE_TESTS_STEP}\n"
        f"        run: cargo test -j2 --locked {source_tests}\n",
    )
    replace_once(
        tree,
        path,
        f"          {QUINT_MBT_RUN} cargo test -p fraktor-actor --lib _mbt_test:: -- --ignored\n",
        f"          {QUINT_MBT_RUN} cargo test -p fraktor-actor --lib _mbt_test:: -- --ignored\n"
        f"          {QUINT_MBT_RUN} cargo test --locked {source_tests} _mbt_test:: -- --ignored\n",
    )
    for features in ("--features test-support ", ""):
        replace_once(
            tree,
            path,
            f"          binary=$(cargo test --locked -p fraktor-actor --lib {features}--no-run --message-format=json \\\n"
            '            | jq -r \'select(.reason == "compiler-artifact" and .profile.test == true and .target.name == "fraktor_actor") | .executable\')\n'
            "          test -x \"$binary\"\n"
            f"          python3 scripts/{'fsm_timer_scan' if features else 'condition_one'}_coverage.py",
            f"          binary=$(cargo test --locked {source_tests} --no-run --message-format=json \\\n"
            '            | jq -r \'select(.reason == "compiler-artifact" and .profile.test == true and .target.name == "kernel_source_tests") | .executable\')\n'
            "          test -x \"$binary\"\n"
            f"          python3 scripts/{'fsm_timer_scan' if features else 'condition_one'}_coverage.py",
        )
    replace_once(
        tree,
        path,
        "            -p fraktor-actor --test-package fraktor-actor --features std \\\n"
        "            -f crates/fraktor-actor/src/kernel/frequency_sketch/counter_matrix.rs \\\n",
        f"            --dir {KERNEL_TESTS_DIR} --no-default-features --features test-support,blocking-api \\\n"
        "            -f counter_matrix.rs \\\n",
    )
    replace_once(
        tree,
        path,
        "          git diff --exit-code -- crates Cargo.lock\n",
        f"          git diff --exit-code -- crates Cargo.lock {KERNEL_TESTS_DIR}\n",
    )
    for script, old, new in (
        ("scripts/fsm_timer_scan_coverage.py", 'TEST_MODULE = "kernel::', f'TEST_MODULE = "{KERNEL_SOURCE_TESTS_MODULE}::kernel::'),
        ("scripts/condition_one_coverage.py", 'PREFIX = "kernel::', f'PREFIX = "{KERNEL_SOURCE_TESTS_MODULE}::kernel::'),
    ):
        replace_once(tree, script, old, new)


def step_type_names(tree: Tree) -> None:
    """The tests that pin the kernel's type-name prefix take the new one."""
    replace_once(
        tree,
        f"{BUNDLE}/tests/kernel_util_compatibility.rs",
        f'format!("{OLD_TYPE_PREFIX}{{module}}::")',
        f'format!("{NEW_TYPE_PREFIX}{{module}}::")',
    )
    replace_once(
        tree,
        f"{BUNDLE}/tests/kernel_type_names.rs",
        f'const KERNEL_PREFIX: &str = "{OLD_TYPE_PREFIX}";',
        f'const KERNEL_PREFIX: &str = "{NEW_TYPE_PREFIX}";',
    )


def step_mbt_replays(tree: Tree) -> None:
    """The replays of the kernel's tests name the test binary they now run in (#922)."""
    rows = json.loads(tree.read(MBT_REPLAYS))
    for entries in rows.values():
        for replay_id, row in entries.items():
            if not row["source"].startswith(NEW_SOURCE + "/") or "manifest" in row:
                continue
            if row.get("package") != "fraktor-actor" or row["target"] != "fraktor_actor" or not row["test"].startswith("kernel::"):
                raise Drift(f"{MBT_REPLAYS}: replay {replay_id} of the kernel is in neither the old nor the new form")
            entries[replay_id] = {
                ("manifest" if key == "package" else key): (
                    KERNEL_SOURCE_TESTS_MANIFEST if key == "package"
                    else KERNEL_SOURCE_TESTS_TARGET if key == "target"
                    else f"{KERNEL_SOURCE_TESTS_MODULE}::{value}" if key == "test"
                    else value
                )
                for key, value in row.items()
            }
    tree.write(MBT_REPLAYS, json.dumps(rows, indent=2, ensure_ascii=False) + "\n")


def step_test_map(tree: Tree) -> None:
    """Item 8: the map compare_test_runs.py reads the moved tests through."""
    write_new(tree, TEST_MAP, TEST_MAP_TEXT)


STEPS = (
    step_move_sources,
    step_kernel_crate,
    step_blocking_feature,
    step_doc_examples,
    step_relative_paths,
    step_kernel_test_imports,
    step_build_scripts,
    step_bundle_manifest,
    step_bundle_root,
    step_bundle_adaptor,
    step_workspace,
    step_lock_files,
    step_kernel_source_tests,
    step_kernel_source_tests_check,
    step_syn_check,
    step_crate_dependencies,
    step_ci,
    step_test_jobs,
    step_embedded_link_check,
    step_paths,
    step_file_origin,
    step_type_names,
    step_mbt_replays,
    step_test_map,
)


def residual_paths(root: Path) -> list[str]:
    """The tracked files that still name the old source path, outside the allowed places."""
    out = subprocess.run(
        ["git", "-C", str(root), "grep", "-l", "-F", OLD_SOURCE], capture_output=True, text=True, check=False
    ).stdout.split()
    return [
        path
        for path in out
        if path in LIVE_DOCS or not any(path == allowed or path.startswith(allowed) for allowed in RESIDUAL_PATHS)
    ]


def plan(root: Path) -> Tree:
    tree = Tree(root)
    for step in STEPS:
        before = len(tree.log)
        step(tree)
        # One line per file a step changed, however many edits it made there.
        touched = list(dict.fromkeys(tree.log[before:]))
        tree.log[before:] = [f"[{step.__name__}] {(step.__doc__ or '').splitlines()[0]}", *touched]
        if not touched:
            tree.log[before] += " (nothing to do)"
    return tree


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true", help="print the planned moves and edits")
    mode.add_argument("--apply", action="store_true", help="carry them out")
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args(argv)
    try:
        tree = plan(args.repo)
    except Drift as drift:
        print(f"error: {drift}", file=sys.stderr)
        return 2
    for line in tree.log:
        print(line)
    if args.apply:
        tree.flush()
        left = residual_paths(args.repo)
        for path in left:
            print(f"error: {path} still names {OLD_SOURCE}", file=sys.stderr)
        if left:
            return 1
    print("\nhooks (not done by this script):")
    for name, kind, text in HOOKS:
        print(f"- {name} [{kind}]: {text}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
