# SPDX-License-Identifier: Apache-2.0
"""Check trace references and replay results reachable from registered negative controls."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from functools import cache
from pathlib import Path

from bug_pr_mbt_routes import closing_index, rust_module_items, rust_test_path, rust_tokens
from check_mbt_gate_negative_flow import Observation, Origin, ReplayValues, RustPath, is_named_replay, next_symbol
from check_mbt_gate_scan import ReplayEntry, Violation, fail

QUINT_RUNNER = ("quint_connect", "runner", "run_test")
MBT_HELPERS = {"run_mbt", "run_mbt_with_step", "replay_mbt", "assert_rejects_mutants", "assert_rejects_run_mutants"}


def use_paths(tokens: list[str]) -> Iterator[tuple[str, RustPath]]:
    """Expand grouped Rust imports into local names and paths."""
    groups: list[list[str]] = []
    leaf: list[str] = []
    for token in (*tokens, ","):
        if token == "{":
            groups.append(leaf)
            leaf = []
        elif token in {",", "}"}:
            if leaf:
                path = tuple(part for group in groups for part in group) + tuple(leaf)
                if len(path) > 2 and path[-2] == "as":
                    yield path[-1], path[:-2]
                else:
                    yield path[-1], path
            leaf = []
            if token == "}":
                groups.pop()
        elif token != ":":
            leaf.append(token)


def rust_references(tokens: list[str]) -> Iterator[tuple[RustPath, bool]]:
    """Yield paths and whether they are called or passed as callbacks."""
    index = 0
    while index < len(tokens):
        start = index
        index += 1
        if not tokens[start].removeprefix("r#").isidentifier() or (start and tokens[start - 1] in {".", ":"}):
            continue
        path = [tokens[start].removeprefix("r#")]
        while tokens[index:index + 2] == [":", ":"] and index + 2 < len(tokens):
            segment = tokens[index + 2].removeprefix("r#")
            if not segment.isidentifier():
                break
            path.append(segment)
            index += 3
        called = tokens[index:index + 1] == ["("] or tokens[index:index + 3] == [":", ":", "<"]
        callback = start > 0 and tokens[start - 1] in {"(", ","} and tokens[index:index + 1] in ([","], [")"])
        yield tuple(path), called or callback


def relative_path(scope: RustPath, path: RustPath) -> RustPath:
    while path[:1] == ("super",):
        scope, path = scope[:-1], path[1:]
    if path[:1] == ("crate",):
        return path[1:]
    if path[:1] == ("quint_connect",):
        return path
    return scope + (path[1:] if path[:1] == ("self",) else path)


def is_quint_runner(path: RustPath) -> bool:
    return path == QUINT_RUNNER or (
        bool(path)
        and path[-1] in MBT_HELPERS
        and any(module in path[:-1] for module in ("tests", "mbt_support_test"))
    )


@dataclass
class ReplaySource:
    functions: dict[RustPath, list[str]]
    constants: dict[RustPath, list[str]]
    imports: dict[RustPath, RustPath]
    globs: dict[RustPath, list[RustPath]]

    @classmethod
    def parse(cls, source: str) -> ReplaySource:
        tokens = list(rust_tokens(source))
        parsed = cls({}, {}, {}, {})
        for scope, index in rust_module_items(tokens, {"fn", "const", "static", "use"}):
            scope = tuple(part.removeprefix("r#") for part in scope)
            kind = tokens[index]
            if kind == "use":
                end = next_symbol(tokens, index + 1, {";"})
                for name, path in use_paths(tokens[index + 1:end]):
                    path = tuple(part.removeprefix("r#") for part in path)
                    if name == "*":
                        parsed.globs.setdefault(scope, []).append(relative_path(scope, path[:-1]))
                    else:
                        parsed.imports[(*scope, name.removeprefix("r#"))] = path
            elif kind == "fn":
                start = next_symbol(tokens, index + 2, {"{", ";"})
                if start < len(tokens) and tokens[start] == "{":
                    end = closing_index(tokens, start)
                    if end is not None:
                        parsed.functions.setdefault((*scope, tokens[index + 1].removeprefix("r#")), tokens[start + 1:end])
            elif tokens[index + 2:index + 3] == [":"]:
                start = next_symbol(tokens, index + 3, {"=", ";"})
                if tokens[start:start + 1] == ["="]:
                    end = next_symbol(tokens, start + 1, {";"})
                    parsed.constants[(*scope, tokens[index + 1].removeprefix("r#"))] = tokens[start + 1:end]
        return parsed

    def test_path(self, test: str) -> RustPath | None:
        registered = rust_test_path(test)
        return next((registered[start:] for start in range(len(registered)) if registered[start:] in self.functions), None)

    def lookup(self, local: RustPath, visited: set[RustPath]) -> RustPath | None:
        if not local or local in visited:
            return None
        visited.add(local)
        if local in self.functions or local in self.constants or is_quint_runner(local):
            return local
        scope, name = local[:-1], local[-1]
        for end in range(len(local), 0, -1):
            alias = local[:end]
            imported = self.imports.get(alias)
            if imported and (alias == local or alias not in visited):
                visited.add(alias)
                target = relative_path(alias[:-1], (*imported, *local[end:]))
                return self.lookup(target, visited) or target
        for module in self.globs.get(scope, ()):
            if found := self.lookup((*module, name), visited):
                return found
        return None

    def resolve(self, scope: RustPath, path: RustPath) -> RustPath:
        local = relative_path(scope, path)
        return self.lookup(local, set()) or local

    def reachable(self, test: RustPath) -> tuple[dict[RustPath, list[str]], bool]:
        """Return the test and referenced helpers/constants, plus any Quint runner call."""
        pending = [(test, self.functions[test])]
        bodies: dict[RustPath, list[str]] = {}
        calls_quint = False
        while pending:
            path, body = pending.pop()
            if path in bodies:
                continue
            bodies[path] = body
            scope = path[:-1]
            for referenced, called in rust_references(body):
                resolved = self.resolve(scope, referenced)
                target = self.constants.get(resolved)
                if target is None and called:
                    target = self.functions.get(resolved)
                if target is not None:
                    pending.append((resolved, target))
                elif called and is_quint_runner(resolved):
                    calls_quint = True
        return bodies, calls_quint


def checks_only_replay_status(source: ReplaySource, bodies: dict[RustPath, list[str]]) -> bool:
    active: set[RustPath] = set()

    @cache
    def observe(path: RustPath) -> Observation:
        def result_of(reference: RustPath) -> Origin | None:
            target = source.resolve(path[:-1], reference)
            if is_quint_runner(target) or (target and is_named_replay(target[-1])):
                return Origin.REPLAY
            if target in source.functions and target not in active:
                return observe(target).returned
            return None

        active.add(path)
        try:
            return ReplayValues(source.functions[path], result_of).scan()
        finally:
            active.remove(path)

    observations = [observe(path) for path in bodies if path in source.functions]
    return any(item.checks_status for item in observations) and not any(item.checks_error for item in observations)


def fixture_names(entry: ReplayEntry) -> set[str]:
    listed = entry.data.get("fixtures")
    paths = [entry.data.get("fixture"), *(listed if isinstance(listed, list) else [])]
    return {Path(path).name for path in paths if isinstance(path, str) and path}


def trace_guidance(entry: ReplayEntry, bodies: dict[RustPath, list[str]], calls_quint: bool) -> str:
    if entry.data.get("mode") == "quint-connect" and not calls_quint:
        runner = "::".join(QUINT_RUNNER)
        return f"call `{runner}` or a Quint replay helper"
    if entry.data.get("mode") == "fixture":
        literals = (token.split('"', 1)[1].rsplit('"', 1)[0] for body in bodies.values() for token in body if '"' in token)
        missing = fixture_names(entry) - {Path(value).name for value in literals}
        if missing:
            files = ", ".join(f"`{name}`" for name in sorted(missing))
            return f"read {files} in the test or a called helper"
    return ""


def check_negative_replay(entry: ReplayEntry, source: ReplaySource, violations: list[Violation]) -> None:
    test = entry.data.get("test")
    path = source.test_path(test) if isinstance(test, str) and test else None
    if path is None:
        return
    bodies, calls_quint = source.reachable(path)
    location = f"`{test}` in `{entry.data['source']}`"
    if guidance := trace_guidance(entry, bodies, calls_quint):
        fail(violations, "NEGATIVE_CONTROL_MISSING_TRACE", entry.path, f"{location} must {guidance}")
        return
    if checks_only_replay_status(source, bodies):
        fail(
            violations, "NEGATIVE_CONTROL_STATUS_ONLY", entry.path,
            f"{location} checks only `.is_err()` or `.is_ok()`. "
            "Compare the first diverging step or the difference returned by replay.",
        )


def check_negative_replays(root: Path, replays: dict[str, ReplayEntry], violations: list[Violation]) -> None:
    """Check the Rust functions selected by the negative replay registrations."""
    sources: dict[str, ReplaySource] = {}
    for entry in replays.values():
        source = entry.data.get("source")
        if entry.data.get("role") != "negative" or not isinstance(source, str) or not source:
            continue
        if source not in sources:
            path = root / source
            if not path.is_file():
                continue
            sources[source] = ReplaySource.parse(path.read_text(encoding="utf-8"))
        check_negative_replay(entry, sources[source], violations)
