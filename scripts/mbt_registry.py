#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Read the MBT and Quint registries, one entry per file (#1341).

Each registry is a directory with one JSON file per entry, so two PRs that
add different entries add different files and never conflict:

- ``ledger/mbt-targets/<target ID>.json``: the target row.
- ``ledger/mbt-targets/retired/<target ID>.json``: the reason a target was removed.
- ``mbt-replays/<replay ID>.json``: the replay row and the ``spec`` it replays.
- ``quint-verify/<spec file stem>.json``: the Quint verify entry of that spec.

The file name is the ID, so two PRs that add the same ID still collide in git.
The single files that held every entry (``ledger/mbt-targets.json``,
``mbt-replays.json``, ``quint-verify.json``) were split into the directories
(#1417). In the working tree a single file is an error, so an entry appended to
one, or a file restored while resolving a conflict, fails the fast gates. A
commit is still read from its single files when it has no entry directories,
because the base of a PR branched before the split has only those. Each reader
returns the shape the single file had, so the tools above it do not change.

    python3 scripts/mbt_registry.py dump [--commit REF]   # registries as JSON
    python3 scripts/mbt_registry.py quint-manifest OUT    # manifest for the quint-verify action
    python3 scripts/mbt_registry.py check                 # fail on a single file or an unreadable entry

Design: docs/design/issue-1341-registry-split.md.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]
TARGETS_FILE = "ledger/mbt-targets.json"
TARGETS_DIR = "ledger/mbt-targets"
RETIRED_DIR = "ledger/mbt-targets/retired"
REPLAYS_FILE = "mbt-replays.json"
REPLAYS_DIR = "mbt-replays"
QUINT_FILE = "quint-verify.json"
QUINT_DIR = "quint-verify"
REGISTRIES = ((TARGETS_FILE, TARGETS_DIR, RETIRED_DIR), (REPLAYS_FILE, REPLAYS_DIR), (QUINT_FILE, QUINT_DIR))


@dataclass(frozen=True)
class WorkTree:
    """The registries as checked out under ``root``."""

    root: Path

    def read(self, path):
        file = self.root / path
        return file.read_text(encoding="utf-8") if file.is_file() else None

    def names(self, directory):
        folder = self.root / directory
        return sorted(p.name for p in folder.glob("*.json") if p.is_file()) if folder.is_dir() else []


@dataclass(frozen=True)
class GitTree:
    """The registries in ``commit`` of the repository at ``root``."""

    root: Path
    commit: str

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.root), *args], text=True)

    def read(self, path):
        listed = self.git("ls-tree", self.commit, "--", path).split()
        return self.git("show", f"{self.commit}:{path}") if len(listed) > 1 and listed[1] == "blob" else None

    def names(self, directory):
        return json_blob_names(self.git("ls-tree", "-z", self.commit, "--", f"{directory}/"))


def json_blob_names(listing):
    """The `*.json` blob names in the output of `git ls-tree -z <commit> -- <directory>/`."""
    rows = [line.split("\t", 1) for line in listing.split("\0") if line]
    return sorted(PurePosixPath(path).name for meta, path in rows if meta.split()[1] == "blob" and path.endswith(".json"))


def json_document(text, path):
    try:
        return json.loads(text)
    except json.JSONDecodeError as error:
        raise ValueError(f"`{path}` を JSON として読めない: {error}") from error


def entry_files(tree, directory):
    """Yield (ID, path, value) for each entry file directly under ``directory``."""
    for name in tree.names(directory):
        path = f"{directory}/{name}"
        yield name.removesuffix(".json"), path, json_document(tree.read(path), path)


def pre_split(tree, path, *directories):
    """The single file at ``path``, which only a commit made before the split may have, or None."""
    text = tree.read(path)
    if text is None:
        return None
    if isinstance(tree, WorkTree) or any(tree.names(directory) for directory in directories):
        raise ValueError(
            f"`{path}` は使わない。登録は `{directories[0]}/<ID>.json` に1件1ファイルで書く"
            "（docs/design/issue-1341-registry-split.md）"
        )
    return require_object(json_document(text, path), path)


def require_object(value, path):
    if not isinstance(value, dict):
        raise ValueError(f"`{path}` は JSON のオブジェクトでなければならない")
    return value


def exists(tree, single_file, *directories):
    return tree.read(single_file) is not None or any(tree.names(directory) for directory in directories)


def require(tree, single_file, *directories):
    if not exists(tree, single_file, *directories):
        raise ValueError(f"`{directories[0]}/` の登録が無い")


def required_key(document, key, kind, path):
    if key not in document:
        raise ValueError(f"`{path}` に `{key}` がない")
    if not isinstance(document[key], kind):
        raise ValueError(f"`{path}` の `{key}` の形が違う")
    return document[key]


def load_targets(tree):
    """The targets and retired targets, as ``{"targets": ..., "retired": ...}``."""
    document = pre_split(tree, TARGETS_FILE, TARGETS_DIR, RETIRED_DIR)
    if document is not None:
        return {"targets": dict(required_key(document, "targets", dict, TARGETS_FILE)), "retired": dict(document.get("retired", {}))}
    targets = {key: require_object(value, path) for key, path, value in entry_files(tree, TARGETS_DIR)}
    return {"targets": targets, "retired": {key: value for key, _, value in entry_files(tree, RETIRED_DIR)}}


def load_replays(tree):
    """The replays, as ``{spec: {replay ID: row}}``."""
    document = pre_split(tree, REPLAYS_FILE, REPLAYS_DIR)
    if document is not None:
        return {spec: dict(rows) for spec, rows in document.items()}
    replays = {}
    for key, path, value in entry_files(tree, REPLAYS_DIR):
        row = dict(require_object(value, path))
        spec = row.pop("spec", None)
        if not isinstance(spec, str) or not spec:
            raise ValueError(f"`{path}` に `spec` がない")
        replays.setdefault(spec, {})[key] = row
    return replays


def load_quint(tree):
    """The Quint verify manifest, as ``{"specs": [...]}``. Each spec appears once."""
    document = pre_split(tree, QUINT_FILE, QUINT_DIR)
    if document is not None:
        return {"specs": list(required_key(document, "specs", list, QUINT_FILE))}
    specs = []
    for key, path, value in entry_files(tree, QUINT_DIR):
        entry = require_object(value, path)
        spec = entry.get("spec")
        if not isinstance(spec, str) or PurePosixPath(spec).stem != key:
            raise ValueError(f"`{path}` の名前は `spec` のファイル名（拡張子なし）と同じでなければならない")
        specs.append(entry)
    return {"specs": specs}


def dump(tree):
    """All three registries in one canonical document, for comparing two layouts."""
    quint = sorted(load_quint(tree)["specs"], key=lambda entry: entry["spec"])
    return {"targets": load_targets(tree), "replays": load_replays(tree), "quint": quint}


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    commands = parser.add_subparsers(dest="command", required=True)
    dump_parser = commands.add_parser("dump")
    dump_parser.add_argument("--commit")
    manifest_parser = commands.add_parser("quint-manifest")
    manifest_parser.add_argument("output", type=Path)
    commands.add_parser("check")
    args = parser.parse_args(argv)
    try:
        if args.command == "dump":
            tree = GitTree(args.root, args.commit) if args.commit else WorkTree(args.root)
            print(json.dumps(dump(tree), ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "quint-manifest":
            tree = WorkTree(args.root)
            require(tree, QUINT_FILE, QUINT_DIR)
            manifest = load_quint(tree)
            if not manifest["specs"]:
                raise ValueError("Quint の検査の登録が1件も無い")
            write_json(args.output, manifest)
        else:
            tree = WorkTree(args.root)
            for registry in REGISTRIES:
                require(tree, *registry)
            dump(tree)
    except ValueError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
