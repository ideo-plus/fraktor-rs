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
Until the entries of the single files (``ledger/mbt-targets.json``,
``mbt-replays.json``, ``quint-verify.json``) move into the directories, the
readers merge both, and an ID found twice is an error. Each reader returns
the shape the single file had, so the tools above it do not change.

    python3 scripts/mbt_registry.py dump [--commit REF]   # merged registries as JSON
    python3 scripts/mbt_registry.py quint-manifest OUT    # manifest for the quint-verify action
    python3 scripts/mbt_registry.py split                 # move the single files into the directories

Design: docs/design/issue-1341-registry-split.md.
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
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


def legacy(tree, path, empty):
    text = tree.read(path)
    return empty if text is None else json_document(text, path)


def add_entry(merged, key, value, path, origin):
    if key in merged:
        raise ValueError(f"`{key}` が `{origin}` と `{path}` の両方にある")
    merged[key] = value


def require_object(value, path):
    if not isinstance(value, dict):
        raise ValueError(f"`{path}` は JSON のオブジェクトでなければならない")
    return value


def exists(tree, single_file, *directories):
    return tree.read(single_file) is not None or any(tree.names(directory) for directory in directories)


def require(tree, single_file, *directories):
    if not exists(tree, single_file, *directories):
        raise ValueError(f"`{single_file}` も `{directories[0]}/` の登録も無い")


def presence(tree):
    return tuple(exists(tree, *registry) for registry in REGISTRIES)


def required_key(document, key, kind, path):
    if key not in document:
        raise ValueError(f"`{path}` に `{key}` がない")
    if not isinstance(document[key], kind):
        raise ValueError(f"`{path}` の `{key}` の形が違う")
    return document[key]


def load_targets(tree):
    """The targets and retired targets, as ``{"targets": ..., "retired": ...}``."""
    document = require_object(legacy(tree, TARGETS_FILE, {"targets": {}}), TARGETS_FILE)
    targets = required_key(document, "targets", dict, TARGETS_FILE)
    merged = {"targets": dict(targets), "retired": dict(document.get("retired", {}))}
    for section, directory in (("targets", TARGETS_DIR), ("retired", RETIRED_DIR)):
        for key, path, value in entry_files(tree, directory):
            if section == "targets":
                require_object(value, path)
            add_entry(merged[section], key, value, path, TARGETS_FILE)
    return merged


def load_replays(tree):
    """The replays, as ``{spec: {replay ID: row}}``."""
    replays = {spec: dict(rows) for spec, rows in require_object(legacy(tree, REPLAYS_FILE, {}), REPLAYS_FILE).items()}
    origin = {replay: REPLAYS_FILE for rows in replays.values() for replay in rows}
    for key, path, value in entry_files(tree, REPLAYS_DIR):
        row = dict(require_object(value, path))
        spec = row.pop("spec", None)
        if not isinstance(spec, str) or not spec:
            raise ValueError(f"`{path}` に `spec` がない")
        add_entry(origin, key, path, path, origin.get(key, ""))
        replays.setdefault(spec, {})[key] = row
    return replays


def load_quint(tree):
    """The Quint verify manifest, as ``{"specs": [...]}``. Each spec appears once."""
    document = require_object(legacy(tree, QUINT_FILE, {"specs": []}), QUINT_FILE)
    specs = list(required_key(document, "specs", list, QUINT_FILE))
    origin = {entry["spec"]: QUINT_FILE for entry in specs}
    for key, path, value in entry_files(tree, QUINT_DIR):
        entry = require_object(value, path)
        spec = entry.get("spec")
        if not isinstance(spec, str) or PurePosixPath(spec).stem != key:
            raise ValueError(f"`{path}` の名前は `spec` のファイル名（拡張子なし）と同じでなければならない")
        add_entry(origin, spec, path, path, origin.get(spec, ""))
        specs.append(entry)
    return {"specs": specs}


def dump(tree):
    """All three registries in one canonical document, for comparing two layouts."""
    quint = sorted(load_quint(tree)["specs"], key=lambda entry: entry["spec"])
    return {"targets": load_targets(tree), "replays": load_replays(tree), "quint": quint}


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def planned_files(tree):
    """The entry file each entry of the single files moves to. Two entries for one file are an error."""
    planned = {}

    def plan(path, value):
        if path in planned or tree.read(path) is not None:
            raise ValueError(f"`{path}` へ移す登録が2件ある")
        planned[path] = value

    targets = require_object(legacy(tree, TARGETS_FILE, {}), TARGETS_FILE)
    for section, directory in (("targets", TARGETS_DIR), ("retired", RETIRED_DIR)):
        for key, value in targets.get(section, {}).items():
            plan(f"{directory}/{key}.json", value)
    for spec, rows in require_object(legacy(tree, REPLAYS_FILE, {}), REPLAYS_FILE).items():
        for key, row in rows.items():
            plan(f"{REPLAYS_DIR}/{key}.json", {"spec": spec, **row})
    for entry in require_object(legacy(tree, QUINT_FILE, {"specs": []}), QUINT_FILE).get("specs", []):
        plan(f"{QUINT_DIR}/{PurePosixPath(entry['spec']).stem}.json", entry)
    return planned


def split(root):
    """Move every entry of the single files into its own file and delete the single files.

    The result is built and compared in a scratch copy first, so a failed split changes nothing.
    A single file with no entries stays, so a registry that existed still exists.
    """
    before = (dump(WorkTree(root)), presence(WorkTree(root)))
    planned = planned_files(WorkTree(root))
    with tempfile.TemporaryDirectory() as scratch:
        staged = Path(scratch)
        for registry in REGISTRIES:
            if (root / registry[0]).is_file():
                (staged / registry[0]).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(root / registry[0], staged / registry[0])
            if (root / registry[1]).is_dir():
                shutil.copytree(root / registry[1], staged / registry[1])
        for path, value in planned.items():
            write_json(staged / path, value)
        moved = [registry[0] for registry in REGISTRIES if any(WorkTree(staged).names(d) for d in registry[1:])]
        for path in moved:
            (staged / path).unlink(missing_ok=True)
        if (dump(WorkTree(staged)), presence(WorkTree(staged))) != before:
            raise ValueError("分けた後の登録が分ける前と一致しない")
    for path, value in planned.items():
        write_json(root / path, value)
    for path in moved:
        (root / path).unlink(missing_ok=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    commands = parser.add_subparsers(dest="command", required=True)
    dump_parser = commands.add_parser("dump")
    dump_parser.add_argument("--commit")
    manifest_parser = commands.add_parser("quint-manifest")
    manifest_parser.add_argument("output", type=Path)
    manifest_parser.add_argument("--spec", help="keep only this spec, for one job of a per-spec matrix")
    commands.add_parser("split")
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
            if args.spec is not None:
                manifest["specs"] = [entry for entry in manifest["specs"] if entry["spec"] == args.spec]
                if not manifest["specs"]:
                    raise ValueError(f"`{args.spec}` は Quint の検査に登録されていない")
            write_json(args.output, manifest)
        else:
            split(args.root)
    except ValueError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
