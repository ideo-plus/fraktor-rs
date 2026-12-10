# SPDX-License-Identifier: Apache-2.0
"""Check trace references and replay results reachable from registered negative controls."""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

from bug_pr_mbt_routes import OPENERS, closing_index, rust_module_items, rust_test_path, rust_tokens
from check_mbt_gate_scan import ReplayEntry, Violation, fail

RustPath = tuple[str, ...]
QUINT_RUNNER = ("quint_connect", "runner", "run_test")
MBT_HELPERS = {"run_mbt", "run_mbt_with_step", "replay_mbt", "assert_rejects_mutants", "assert_rejects_run_mutants"}
PRESENCE_CHECK = re.compile(r"\. is_(?:err|ok|some|none) \( \)")
ERROR_ACCESS = re.compile(r"\. (?:err|expect_err|unwrap_err) \(")
BINDING = re.compile(r"\blet (?:mut )?([^\W\d]\w*) (?:: [^=;]+ )?= ([^;]+)")
ERROR_PATTERN = re.compile(r"\bErr \( ([^\W\d]\w*) \) (?=if |=)")
CALL_NAME = re.compile(r"\b([^\W\d]\w*) (?=\(|: : <)")
ASSERT_ARGUMENTS = {"assert": 1, "assert_eq": 2, "assert_ne": 2, "assert_matches": 2}


def next_symbol(tokens: list[str], start: int, symbols: set[str]) -> int:
    """Find a symbol outside nested token groups, or return the end of the tokens."""
    while start < len(tokens) and tokens[start] not in symbols:
        if tokens[start] in OPENERS:
            end = closing_index(tokens, start)
            if end is None:
                return len(tokens)
            start = end
        start += 1
    return start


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
    while path[0] == "super" and len(path) > 1:
        scope, path = scope[:-1], path[1:]
    if path[0] == "crate":
        return path[1:]
    return scope + (path[1:] if path[0] == "self" else path)


def is_quint_runner(path: RustPath) -> bool:
    return path == QUINT_RUNNER or (
        path[-1] in MBT_HELPERS and any(module in path[:-1] for module in ("tests", "mbt_support_test"))
    )


@dataclass
class ReplaySource:
    functions: dict[RustPath, list[str]]
    constants: dict[RustPath, list[str]]
    imports: dict[RustPath, RustPath]

    @classmethod
    def parse(cls, source: str) -> ReplaySource:
        tokens = list(rust_tokens(source))
        parsed = cls({}, {}, {})
        for scope, index in rust_module_items(tokens, {"fn", "const", "static", "use"}):
            scope = tuple(part.removeprefix("r#") for part in scope)
            kind = tokens[index]
            if kind == "use":
                end = next_symbol(tokens, index + 1, {";"})
                for name, path in use_paths(tokens[index + 1:end]):
                    parsed.imports[(*scope, name.removeprefix("r#"))] = tuple(part.removeprefix("r#") for part in path)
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

    def reachable(self, test: RustPath) -> tuple[list[list[str]], bool]:
        """Return the test and local helpers/constants it references, plus any Quint runner call."""
        pending = [(test, self.functions[test])]
        visited: set[RustPath] = set()
        bodies: list[list[str]] = []
        calls_quint = False
        while pending:
            path, body = pending.pop()
            if path in visited:
                continue
            visited.add(path)
            bodies.append(body)
            scope = path[:-1]
            for referenced, called in rust_references(body):
                imported = self.imports.get((*scope, referenced[0]))
                resolved = (*imported, *referenced[1:]) if imported else referenced
                local = relative_path(scope, resolved)
                target = self.constants.get(local)
                if target is None and called:
                    target = self.functions.get(local)
                if target is not None:
                    pending.append((local, target))
                elif called and is_quint_runner(resolved):
                    calls_quint = True
        return bodies, calls_quint


def rust_code(tokens: list[str]) -> str:
    return " ".join('""' if '"' in token else token for token in tokens)


def is_replay_call(name: str, local_functions: set[str]) -> bool:
    return name in local_functions or name.startswith("replay_") or name in {"replay", "catch_unwind"}


def function_before_arguments(body: list[str], opening: int) -> str:
    """Find the call name before '(' or before a Rust turbofish."""
    index = opening - 1
    if index >= 0 and body[index] == ">":
        depth = 1
        while index > 0 and depth:
            index -= 1
            depth += (body[index] == ">") - (body[index] == "<")
        if index >= 3 and body[index - 2:index] == [":", ":"]:
            index -= 3
    return body[index] if index >= 0 else ""


def checks_replay_status(body: list[str], replay_functions: set[str]) -> bool:
    """Find status checks on a replay call or a result bound to a variable."""
    bindings = dict(BINDING.findall(rust_code(body)))
    parens: list[int] = []
    call_names: dict[int, str] = {}
    for index, token in enumerate(body):
        if token == "(":
            parens.append(index)
        elif token == ")" and parens:
            opening = parens.pop()
            call_names[index] = function_before_arguments(body, opening)
        elif token == "." and body[index + 1:index + 4] in (["is_err", "(", ")"], ["is_ok", "(", ")"]):
            receiver = body[index - 1] if index else ""
            if receiver.isidentifier():
                value = bindings.get(receiver)
                if value is None or any(is_replay_call(name, replay_functions) for name in CALL_NAME.findall(value)):
                    return True
            elif is_replay_call(call_names.get(index - 1, ""), replay_functions):
                return True
    return False


def assertions(body: list[str]) -> Iterator[list[str]]:
    for index, token in enumerate(body):
        args = ASSERT_ARGUMENTS.get(token.removeprefix("debug_"))
        if args and body[index + 1:index + 2] == ["!"] and body[index + 2:index + 3] in (["("], ["{"], ["["]):
            start = index + 3
            end = next_symbol(body, start, {",", ")", "}", "]"})
            if args == 2 and body[end:end + 1] == [","]:
                end = next_symbol(body, end + 1, {",", ")", "}", "]"})
            yield body[start:end]


def checks_error_payload(body: list[str]) -> bool:
    code = rust_code(body)
    names = set(ERROR_PATTERN.findall(code))
    names.update(name for name, value in BINDING.findall(code) if ERROR_ACCESS.search(value))
    names.discard("_")
    for asserted in assertions(body):
        expression = rust_code(asserted)
        if not PRESENCE_CHECK.search(expression) and (names.intersection(asserted) or ERROR_ACCESS.search(expression)):
            return True
    return False


def fixture_names(entry: ReplayEntry) -> set[str]:
    listed = entry.data.get("fixtures")
    paths = [entry.data.get("fixture"), *(listed if isinstance(listed, list) else [])]
    return {Path(path).name for path in paths if isinstance(path, str) and path}


def trace_guidance(entry: ReplayEntry, bodies: list[list[str]], calls_quint: bool) -> str:
    if entry.data.get("mode") == "quint-connect" and not calls_quint:
        runner = "::".join(QUINT_RUNNER)
        return f"call `{runner}` or a Quint replay helper"
    if entry.data.get("mode") == "fixture":
        literals = (token.split('"', 1)[1].rsplit('"', 1)[0] for body in bodies for token in body if '"' in token)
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
    replay_functions = {path[-1] for path in source.functions}
    replay_functions.update(path[-1] for path, target in source.imports.items() if is_quint_runner(target))
    if any(checks_replay_status(body, replay_functions) for body in bodies) and not any(checks_error_payload(body) for body in bodies):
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
