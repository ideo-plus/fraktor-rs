#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Resolve the evidence cited by public API coverage profiles."""

from __future__ import annotations

import json
import re
from functools import cached_property
from fnmatch import fnmatchcase
from pathlib import Path, PurePosixPath

from check_mbt_gate import (
    ReplayEntry,
    check_layer_crate,
    check_mbt_source_quality,
    check_negative_controls,
    check_replay_files_exist,
    check_required_schema,
)
from check_mbt_gate_scan import COMMENT_OR_STRING_RE, STEP_CHECK_RE, extract_brace_body, strip_comments
from quint_lean_inventory import SORRY_RE, extract_lean_theorems, extract_qnt_symbols

AXES = ("quint", "mbt", "pbt", "lean")
REPLAY_ID = re.compile(r"[a-z0-9][a-z0-9_-]*")
RUST_FN = re.compile(
    r"^[ \t]*(?P<attrs>(?:#\[[^\n]+\]\s*)*)"
    r"(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(?P<name>\w+)\b[^{;]*\{",
    re.MULTILINE,
)
RUST_TEST = re.compile(r"#\[(?:\w+::)*test(?:\s*\(|\])")
RUST_CALL = re.compile(r"(?<![.:\w])([a-zA-Z_]\w*)\s*\(")
INCLUDE_TRACE = re.compile(r'\binclude_(?:str|bytes)!\s*\(\s*"([^"]+)"')
CONNECT_TRACE = re.compile(r'\b(?:run_mbt|replay_mbt|assert_rejects_mutants)\s*\(')
QUOTED_PATH = re.compile(r'"([^"\n]+\.qnt)"')
CASE_ITERATION = re.compile(r"\b(?:for\s+[^;{}]+\s+in\s+|while\s+)|\.(?:for_each|all)\s*\(")


def call_arguments(code: str, call: re.Pattern[str]) -> list[str]:
    """The argument text of each call that `call` matches up to its opening parenthesis."""
    arguments = []
    for match in call.finditer(code):
        depth, index, in_string = 1, match.end(), False
        while index < len(code) and depth:
            char = code[index]
            if in_string:
                if char == "\\":
                    index += 1
                elif char == '"':
                    in_string = False
            elif char == '"':
                in_string = True
            elif char in "()":
                depth += 1 if char == "(" else -1
            index += 1
        arguments.append(code[match.end():index - 1])
    return arguments


class EvidenceError(ValueError):
    """The profile refers to missing, stale, or incomplete verification evidence."""


def json_file(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise EvidenceError(f"{path}: expected a JSON object")
    return data


def rust_functions(path: Path) -> dict[str, tuple[str, str] | None]:
    """Map each function name to its attributes and body, or to None when the name is defined twice."""
    source = strip_comments(path.read_text(encoding="utf-8"))
    functions: dict[str, tuple[str, str] | None] = {}
    for match in RUST_FN.finditer(source):
        name = match["name"]
        functions[name] = None if name in functions else (match["attrs"], extract_brace_body(source, match.end()))
    return functions


def test_body(functions: dict[str, tuple[str, str] | None], name: str, path: str) -> str:
    if name in functions and functions[name] is None:
        raise EvidenceError(f"{path}: Rust function `{name}` is defined more than once")
    attrs, body = functions.get(name) or ("", "")
    if not RUST_TEST.search(attrs):
        raise EvidenceError(f"{path}: Rust test `{name}` not found")
    return body


def reached_bodies(functions: dict[str, tuple[str, str] | None], test: str) -> str:
    """Bodies of the test and the helpers it calls; a helper name defined twice is not followed."""
    stack = [test]
    seen = set()
    bodies = []
    while stack:
        name = stack.pop()
        if name in seen or functions.get(name) is None:
            continue
        seen.add(name)
        body = functions[name][1]
        bodies.append(body)
        stack.extend(RUST_CALL.findall(COMMENT_OR_STRING_RE.sub(" ", body)))
    return "\n".join(bodies)


class Evidence:
    def __init__(self, root: Path):
        self.root = root

    def file(self, relative: str, suffix: str, directories: tuple[str, ...]) -> Path:
        path = PurePosixPath(relative)
        if (
            path.as_posix() != relative or path.suffix != suffix or ".." in path.parts
            or not relative.startswith(directories)
        ):
            raise EvidenceError(f"invalid {suffix} path `{relative}`")
        file = self.root / path
        if not file.resolve().is_relative_to(self.root) or not file.is_file():
            raise EvidenceError(f"file does not exist inside the repository: `{relative}`")
        return file

    @cached_property
    def quint_specs(self) -> set[str]:
        specs = set()
        for path in sorted((self.root / "quint-verify").glob("*.json")):
            spec = json_file(path).get("spec")
            if not isinstance(spec, str):
                raise EvidenceError(f"{path}: expected a spec path")
            specs.add(spec)
        return specs

    @cached_property
    def lean_patterns(self) -> list[str]:
        targets = json_file(self.root / "tools/lean/targets.json").get("targets")
        if not isinstance(targets, list):
            raise EvidenceError("tools/lean/targets.json: expected a targets list")
        patterns = []
        for target in targets:
            paths = target.get("lean_paths") if isinstance(target, dict) else None
            if not isinstance(paths, list) or not all(isinstance(path, str) for path in paths):
                raise EvidenceError("tools/lean/targets.json: target must have a lean_paths list")
            patterns.extend(paths)
        return patterns

    def replay(self, replay_id: str) -> ReplayEntry:
        if not REPLAY_ID.fullmatch(replay_id):
            raise EvidenceError(f"expected an ID from mbt-replays/, got `{replay_id}`")
        path = f"mbt-replays/{replay_id}.json"
        return ReplayEntry(replay_id, path, json_file(self.file(path, ".json", ("mbt-replays/",))))

    def check_mbt(self, replay_id: str) -> None:
        positive = self.replay(replay_id)
        if positive.data.get("role") != "positive":
            raise EvidenceError(f"{positive.path}: an MBT reference requires role: positive")
        violations = []
        ids = positive.data.get("negative_controls")
        replays = {replay_id: positive}
        if isinstance(ids, list):
            for control in ids:
                if isinstance(control, str):
                    replays[control] = self.replay(control)
        check_negative_controls(positive, replays, violations)
        for entry in replays.values():
            check_required_schema(entry, violations)
            check_layer_crate(entry, set(), violations)
            check_replay_files_exist(entry, self.root, violations)
        check_mbt_source_quality(self.root, replays, violations)
        if violations:
            raise EvidenceError("\n".join(f"{v.path}: {v.code}: {v.detail}" for v in violations))
        for entry in replays.values():
            self.check_trace_read(entry)

    def check_trace_read(self, entry: ReplayEntry) -> None:
        data = entry.data
        source = self.file(data["source"], ".rs", ("crates/", "tools/"))
        spec = self.file(data["spec"], ".qnt", ("crates/", "tools/"))
        name = data["test"].rsplit("::", 1)[-1]
        functions = rust_functions(source)
        test_body(functions, name, data["source"])
        bodies = reached_bodies(functions, name)
        if data["mode"] == "fixture":
            loaded = {(source.parent / path).resolve() for path in INCLUDE_TRACE.findall(bodies)}
            fixtures = data.get("fixtures") or [data["fixture"]]
            for trace in fixtures:
                fixture = self.file(trace, ".json", ("crates/", "tools/")).resolve()
                if fixture not in loaded:
                    raise EvidenceError(f"{entry.path}: `{name}` does not read fixture `{trace}`")
        elif not any(
            self.names_file(source, quoted, spec)
            for arguments in call_arguments(bodies, CONNECT_TRACE)
            for quoted in QUOTED_PATH.findall(arguments)
        ):
            raise EvidenceError(f"{entry.path}: `{name}` does not read Quint trace from `{spec.relative_to(self.root)}`")

    def names_file(self, source: Path, quoted: str, target: Path) -> bool:
        """Whether `quoted`, taken from the source directory or one of its ancestors in the repository, is `target`."""
        start = source.resolve().parent
        bases = [start, *start.parents]
        return any((base / quoted).resolve() == target.resolve() for base in bases if base.is_relative_to(self.root))

    def check(self, axis: str, reference: str) -> None:
        if axis == "mbt":
            self.check_mbt(reference)
            return
        relative, sep, name = reference.partition("#")
        if not sep or not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_'.]*", name):
            raise EvidenceError("use a file path followed by # and a declaration name")
        if axis == "quint":
            path = self.file(relative, ".qnt", ("crates/", "tools/"))
            if not any(symbol == name for _, symbol in extract_qnt_symbols(path)):
                raise EvidenceError(f"Quint declaration `{name}` not found in `{relative}`")
            if relative not in self.quint_specs:
                raise EvidenceError(f"`{relative}` is missing from quint-verify/")
        elif axis == "pbt":
            path = self.file(relative, ".rs", ("crates/", "tools/"))
            functions = rust_functions(path)
            test_body(functions, name, relative)
            code = COMMENT_OR_STRING_RE.sub(" ", reached_bodies(functions, name))
            if not CASE_ITERATION.search(code) or not STEP_CHECK_RE.search(code):
                raise EvidenceError(f"`{reference}` must iterate and check property cases")
        elif axis == "lean":
            path = self.file(relative, ".lean", ("tools/lean/",))
            body = extract_lean_theorems(path).get(name)
            if body is None or SORRY_RE.search(body):
                raise EvidenceError(f"completed theorem or lemma `{name}` not found in `{relative}`")
            if not any(fnmatchcase(relative, pattern) for pattern in self.lean_patterns):
                raise EvidenceError(f"`{relative}` is missing from tools/lean/targets.json")
