# SPDX-License-Identifier: Apache-2.0
"""Track the Rust values used to judge a negative MBT replay."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from enum import Enum, auto

from bug_pr_mbt_routes import CLOSERS, OPENERS, closing_index

RustPath = tuple[str, ...]
STATUS_METHODS = {"is_err", "is_ok"}
PRESENCE_METHODS = STATUS_METHODS | {"is_some", "is_none"}
ERROR_METHODS = {"err", "expect_err", "unwrap_err"}
BORROW_METHODS = {"as_ref", "as_mut", "as_deref", "as_deref_mut", "clone"}
RESULT_METHODS = {"inspect", "inspect_err", "map", "map_err"}
ASSERT_ARGUMENTS = {"assert": 1, "assert_eq": 2, "assert_ne": 2, "assert_matches": 2}


class Origin(Enum):
    REPLAY = auto()
    ERROR = auto()


def generic_end(tokens: list[str], start: int) -> int | None:
    """Find the end of an angle-delimited Rust type list."""
    depth = 1
    cursor = start + 1
    while cursor < len(tokens):
        token = tokens[cursor]
        if token in OPENERS:
            end = closing_index(tokens, cursor)
            if end is None:
                return None
            cursor = end
        elif token == "<":
            depth += 1
        elif token == ">" and tokens[cursor - 1] != "-":
            depth -= 1
            if depth == 0:
                return cursor
        cursor += 1
    return None


def next_symbol(tokens: list[str], start: int, symbols: set[str]) -> int:
    """Find a delimiter outside groups and generic arguments."""
    while start < len(tokens) and tokens[start] not in symbols:
        token = tokens[start]
        end = closing_index(tokens, start) if token in OPENERS else None
        if token == "<":
            angle_end = generic_end(tokens, start)
            if angle_end is not None and (
                tokens[max(0, start - 2):start] == [":", ":"]
                or tokens[angle_end + 1:angle_end + 3] == [":", ":"]
            ):
                end = angle_end
        start = (end if end is not None else start) + 1
    return start


def assertion_operands(body: list[str]) -> Iterator[range]:
    for index, token in enumerate(body):
        arguments = ASSERT_ARGUMENTS.get(token.removeprefix("debug_"))
        if not arguments or index + 2 >= len(body) or body[index + 1] != "!" or body[index + 2] not in OPENERS:
            continue
        start = end = index + 3
        for _ in range(arguments):
            end = next_symbol(body, end, {",", *CLOSERS})
            if body[end:end + 1] != [","]:
                break
            end += 1
        yield range(start, end)


def call_name_index(body: list[str], opening: int) -> int:
    """Find the name before the argument list, skipping an optional turbofish."""
    before = index = opening - 1
    if index >= 0 and body[index] == ">":
        depth = 1
        while index > 0 and depth:
            index -= 1
            depth += (body[index] == ">" and body[index - 1] != "-") - (body[index] == "<")
        if index >= 3 and body[index - 2:index] == [":", ":"]:
            return index - 3
    return before


def call_path(body: list[str], index: int) -> RustPath:
    path = [body[index].removeprefix("r#")]
    while index >= 3 and body[index - 2:index] == [":", ":"] and body[index - 3].removeprefix("r#").isidentifier():
        index -= 3
        path.append(body[index].removeprefix("r#"))
    return tuple(reversed(path))


def is_named_replay(name: str) -> bool:
    return name == "replay" or name.startswith("replay_")


@dataclass(frozen=True)
class Binding:
    name: str
    value_end: int
    error_pattern: bool


def binding_name(pattern: list[str]) -> tuple[str, bool] | None:
    error_pattern = pattern[:2] == ["Err", "("] and ")" in pattern
    if error_pattern:
        pattern = pattern[2:pattern.index(")")]
    name = next((part.removeprefix("r#") for part in pattern if part not in {"mut", "ref"}), "")
    if name.isidentifier() and name != "_" and (error_pattern or "(" not in pattern):
        return name, error_pattern
    return None


def let_binding(body: list[str], start: int) -> tuple[int, Binding] | None:
    equal = next_symbol(body, start + 1, {"=", ";", "{", "}"})
    if body[equal:equal + 1] != ["="]:
        return None
    name = binding_name(body[start + 1:equal])
    if name is None:
        return None
    condition = start > 0 and body[start - 1] in {"if", "while"}
    delimiters = {"{", "}"} if condition else {";", "}"}
    if name[1] and not condition:
        delimiters.add("else")
    value_end = next_symbol(body, equal + 1, delimiters)
    bind_at = value_end
    if body[value_end:value_end + 1] == ["else"]:
        bind_at = next_symbol(body, value_end + 1, {";", "}"})
    return bind_at, Binding(name[0], value_end, name[1])


def match_arms(body: list[str], opening: int) -> Iterator[tuple[int, int, str]]:
    """Yield each simple Err binding and the span of its guard and arm."""
    current = opening + 1
    while current < len(body) and body[current] != "}":
        arrow = current
        while (arrow := next_symbol(body, arrow, {"=", "}"})) < len(body):
            if body[arrow] == "}":
                return
            if body[arrow + 1:arrow + 2] == [">"]:
                break
            arrow += 1
        if arrow == len(body):
            return
        guard = next_symbol(body, current, {"if", "="})
        end = next_symbol(body, arrow + 2, {",", "}"})
        if body[arrow + 2:arrow + 3] == ["{"]:
            close = closing_index(body, arrow + 2)
            if close is not None:
                end = close + 1
        binding = binding_name(body[current:guard])
        if binding is not None and binding[1]:
            yield guard, end, binding[0]
        current = end + (body[end:end + 1] == [","])


@dataclass(frozen=True)
class Observation:
    returned: Origin | None
    checks_status: bool
    checks_error: bool


class ReplayValues:
    """Track origins through lets, replay calls, and their error accessors."""

    def __init__(self, body: list[str], result_of: Callable[[RustPath], Origin | None]) -> None:
        self.body = body
        self.result_of = result_of
        self.origins: list[Origin | None] = [None] * len(body)
        self.payload_reads: set[int] = set()
        self.scopes: list[dict[str, Origin | None]] = [{}]
        self.groups: list[int] = []
        self.bindings: dict[int, list[Binding]] = defaultdict(list)
        self.matches: dict[int, list[tuple[int, int, str]]] = defaultdict(list)
        self.arm_scopes: list[tuple[int, str]] = []
        self.checks_status = False

    def mark(self, index: int, value: Origin | None) -> None:
        self.origins[index] = value
        if value is Origin.ERROR:
            self.payload_reads.add(index)

    def forward(self, index: int, receiver: int) -> None:
        self.payload_reads.discard(receiver)
        self.mark(index, self.origins[receiver])

    def method_result(self, index: int, name: str, receiver: int) -> None:
        value = self.origins[receiver]
        if name in PRESENCE_METHODS:
            self.payload_reads.discard(receiver)
            if name in STATUS_METHODS and value is Origin.REPLAY:
                self.checks_status = True
        elif name in BORROW_METHODS or (value is Origin.ERROR and name in {"expect", "unwrap"}):
            self.forward(index, receiver)
        elif value is Origin.REPLAY and name in RESULT_METHODS:
            self.forward(index, receiver)
        elif value is Origin.REPLAY and name in ERROR_METHODS:
            self.mark(index, Origin.ERROR)
        elif is_named_replay(name):
            self.mark(index, Origin.REPLAY)

    def finish_call(self, index: int, opening: int) -> None:
        name_index = call_name_index(self.body, opening)
        before = self.body[opening - 1] if opening else ""
        name = self.body[name_index].removeprefix("r#") if name_index >= 0 else ""
        if name.isidentifier() and name not in {"if", "in", "match", "return", "while"}:
            if name_index >= 2 and self.body[name_index - 1] == ".":
                self.method_result(index, name, name_index - 2)
            elif name == "catch_unwind":
                if Origin.REPLAY in self.origins[opening + 1:index]:
                    self.mark(index, Origin.REPLAY)
            else:
                self.mark(index, self.result_of(call_path(self.body, name_index)))
        elif before == ")":
            self.forward(index, opening - 1)
        elif before != "!" and opening + 1 < index:
            self.forward(index, index - 1)

    def assign(self, index: int) -> None:
        for binding in self.bindings.get(index, ()):
            value = self.origins[binding.value_end - 1]
            if binding.error_pattern:
                value = Origin.ERROR if value is Origin.REPLAY else None
            self.scopes[-1][binding.name] = value

    def read_name(self, index: int, token: str) -> None:
        name = token.removeprefix("r#")
        previous = self.body[index - 1] if index else ""
        if not name.isidentifier() or previous in {".", ":"}:
            return
        if any(name == bound for _, bound in self.arm_scopes):
            self.mark(index, Origin.ERROR)
            return
        for scope in reversed(self.scopes):
            if name in scope:
                self.mark(index, scope[name])
                return

    def scan(self) -> Observation:
        returns = []
        for index, token in enumerate(self.body):
            self.arm_scopes = [(end, name) for end, name in self.arm_scopes if index < end]
            self.arm_scopes.extend((end, name) for end, scrutinee, name in self.matches.get(index, ()) if self.origins[scrutinee] is Origin.REPLAY)
            if token in OPENERS:
                self.groups.append(index)
                if token == "{":
                    self.scopes.append({})
            if token == "let" and (binding := let_binding(self.body, index)):
                end, assignment = binding
                self.bindings[end].append(assignment)
            elif token == "match":
                opening = next_symbol(self.body, index + 1, {"{"})
                for start, end, name in match_arms(self.body, opening):
                    self.matches[start].append((end, opening - 1, name))
            elif token == "return" and not self.groups:
                returns.append(next_symbol(self.body, index + 1, {";", "}"}) - 1)
            elif token in CLOSERS and self.groups:
                opening = self.groups.pop()
                if token == ")":
                    self.finish_call(index, opening)
                elif token == "}":
                    self.scopes.pop()
                    if opening + 1 < index:
                        self.forward(index, index - 1)
            else:
                self.read_name(index, token)
            self.assign(index)
        returned = next((self.origins[index] for index in [len(self.body) - 1, *returns] if index >= 0 and self.origins[index] is not None), None)
        compares_error = any(not self.payload_reads.isdisjoint(operand) for operand in assertion_operands(self.body))
        return Observation(returned, self.checks_status, compares_error)
