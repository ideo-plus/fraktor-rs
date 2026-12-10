# SPDX-License-Identifier: Apache-2.0
"""Track the Rust values used to judge a negative MBT replay."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from enum import Enum, auto

from bug_pr_mbt_routes import CLOSERS, OPENERS, closing_index
from check_mbt_gate_negative_syntax import (
    ASSERT_ARGUMENTS,
    Binding,
    RustPath,
    argument_spans,
    assertion_operands,
    call_name_index,
    call_path,
    inner_return_end,
    let_binding,
    match_arms,
    next_symbol,
    reassignment,
)

STATUS_METHODS = {"is_err", "is_ok"}
PRESENCE_METHODS = STATUS_METHODS | {"is_some", "is_none"}
ERROR_METHODS = {"err", "expect_err", "unwrap_err"}
BORROW_METHODS = {"as_ref", "as_mut", "as_deref", "as_deref_mut", "clone"}
RESULT_METHODS = {"inspect", "inspect_err", "map", "map_err"}


class Origin(Enum):
    REPLAY = auto()
    ERROR = auto()


def is_named_replay(name: str) -> bool:
    return name == "replay" or name.startswith("replay_")


def checked_trace_loop(body: list[str]) -> bool:
    """Find replay code that reads each recorded action and checks its effect."""
    for index, token in enumerate(body):
        if token not in {"for", "while"}:
            continue
        opening = next_symbol(body, index + 1, {"{", ";", "}"})
        if body[opening:opening + 1] != ["{"]:
            continue
        end = closing_index(body, opening)
        if end is None:
            continue
        loop = body[opening + 1:end]
        reads_action = any(left == "." and right in {"action", "action_taken", "input"} for left, right in zip(loop, loop[1:]))
        if reads_action and not {"Err", "panic", "?", *ASSERT_ARGUMENTS}.isdisjoint(loop):
            return True
    return False


def expected_error(tokens: list[str]) -> bool:
    """Recognize an expected Err with a payload beyond a wildcard or unit."""
    opening = next_symbol(tokens, 0, {"("})
    if not opening or opening == len(tokens) or tokens[opening - 1] != "Err":
        return False
    if closing_index(tokens, opening) != len(tokens) - 1:
        return False
    payload = tokens[opening + 1:-1]
    return bool(payload) and payload not in (["_"], [".", "."], ["(", ")"])


def equality_operands(body: list[str], operand: range) -> Iterator[tuple[range, range]]:
    """Yield each top-level equality in a boolean assertion, splitting && and ||."""
    start = cursor = operand.start
    comparison = None
    while (cursor := min(next_symbol(body, cursor, {"=", "!", "&", "|"}), operand.stop)) < operand.stop:
        operation = body[cursor:cursor + 2]
        if operation in (["=", "="], ["!", "="]):
            comparison = cursor
            cursor += 2
        elif operation in (["&", "&"], ["|", "|"]):
            if comparison is not None:
                yield range(start, comparison), range(comparison + 2, cursor)
            start = cursor = cursor + 2
            comparison = None
        else:
            cursor += 1
    if comparison is not None:
        yield range(start, comparison), range(comparison + 2, operand.stop)


@dataclass(frozen=True)
class Observation:
    returned: Origin | None = None
    checks_status: bool = False
    checks_error: bool = False
    drives_replay: bool = False


class ReplayValues:
    """Track origins through lets, replay calls, and their error accessors."""

    def __init__(
        self,
        body: list[str],
        parameters: dict[str, Origin | None],
        result_of: Callable[[RustPath, tuple[Origin | None, ...]], Observation],
    ) -> None:
        self.body = body
        self.result_of = result_of
        self.origins: list[Origin | None] = [None] * len(body)
        self.payload_reads: set[int] = set()
        self.scopes: list[tuple[int, dict[str, Origin | None]]] = [(len(body), parameters)]
        self.groups: list[int] = []
        self.bindings: dict[int, list[Binding]] = defaultdict(list)
        self.matches: dict[int, list[tuple[int, int, tuple[str, ...]]]] = defaultdict(list)
        self.inner_returns: list[int] = []
        self.manual_replay = checked_trace_loop(body)
        self.replay_calls: set[int] = set()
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
            self.replay_calls.add(index)

    def finish_call(self, index: int, opening: int) -> None:
        name_index = call_name_index(self.body, opening)
        before = self.body[opening - 1] if opening else ""
        name = self.body[name_index].removeprefix("r#") if name_index >= 0 else ""
        if name.isidentifier() and name not in {"if", "in", "match", "return", "while"}:
            if name_index >= 2 and self.body[name_index - 1] == ".":
                self.method_result(index, name, name_index - 2)
            elif name == "catch_unwind":
                if not self.replay_calls.isdisjoint(range(opening + 1, index)):
                    self.mark(index, Origin.REPLAY)
                    self.replay_calls.add(index)
            elif self.manual_replay and name in {"Ok", "Err"}:
                self.mark(index, Origin.REPLAY)
            else:
                arguments = tuple(self.value(span) for span in argument_spans(self.body, opening + 1, index))
                called = self.result_of(call_path(self.body, name_index), arguments)
                self.mark(index, called.returned)
                if called.drives_replay:
                    self.replay_calls.add(index)
        elif before == ")":
            self.forward(index, opening - 1)
        elif before != "!" and opening + 1 < index:
            self.forward(index, index - 1)

    def assign(self, index: int) -> None:
        for binding in self.bindings.get(index, ()):
            value = self.origins[binding.value_end - 1] if binding.value_end is not None else None
            if binding.error_pattern:
                value = Origin.ERROR if value is Origin.REPLAY else None
            for name in binding.names:
                target = self.owner(name) if binding.reassign else self.scopes[-1][1]
                if target is not None:
                    target[name] = value

    def owner(self, name: str) -> dict[str, Origin | None] | None:
        return next((scope for _, scope in reversed(self.scopes) if name in scope), None)

    def read_name(self, index: int, token: str) -> None:
        name = token.removeprefix("r#")
        previous = self.body[index - 1] if index else ""
        if not name.isidentifier() or previous in {".", ":"}:
            return
        if (scope := self.owner(name)) is not None:
            self.mark(index, scope[name])

    def value(self, span: range) -> Origin | None:
        return self.origins[span.stop - 1] if span else None

    def compares_error(self) -> bool:
        for macro, operands in assertion_operands(self.body):
            if any(not self.payload_reads.isdisjoint(span) for span in operands):
                return True
            if macro in {"assert_eq", "assert_ne"} and len(operands) == 2:
                pairs = [(operands[0], operands[1])]
            elif macro == "assert" and operands:
                pairs = equality_operands(self.body, operands[0])
            else:
                continue
            for left, right in pairs:
                if self.value(left) is Origin.REPLAY and expected_error(self.body[right.start:right.stop]):
                    return True
                if self.value(right) is Origin.REPLAY and expected_error(self.body[left.start:left.stop]):
                    return True
        return False

    def scan(self) -> Observation:
        returns = []
        for index, token in enumerate(self.body):
            while index >= self.scopes[-1][0]:
                self.scopes.pop()
            for end, scrutinee, names in self.matches.get(index, ()):
                value = Origin.ERROR if self.origins[scrutinee] is Origin.REPLAY else None
                self.scopes.append((end, dict.fromkeys(names, value)))
            while self.inner_returns and index >= self.inner_returns[-1]:
                self.inner_returns.pop()
            if (end := inner_return_end(self.body, index)) is not None:
                self.inner_returns.append(end)
            if token in OPENERS:
                self.groups.append(index)
                if token == "{":
                    close = closing_index(self.body, index)
                    self.scopes.append((close + 1 if close is not None else len(self.body), {}))
            self.assign(index)
            binding = let_binding(self.body, index) if token == "let" else reassignment(self.body, index)
            if binding:
                end, assignment = binding
                self.bindings[end].append(assignment)
            elif token == "match":
                opening = next_symbol(self.body, index + 1, {"{"})
                for start, end, names in match_arms(self.body, opening):
                    self.matches[start].append((end, opening - 1, names))
            elif token == "return" and not self.inner_returns:
                returns.append(next_symbol(self.body, index + 1, {";", "}"}) - 1)
            elif token in CLOSERS and self.groups:
                opening = self.groups.pop()
                if token == ")":
                    self.finish_call(index, opening)
                elif token == "}":
                    if opening + 1 < index:
                        self.forward(index, index - 1)
            else:
                self.read_name(index, token)
        returned = next((self.origins[index] for index in [len(self.body) - 1, *returns] if index >= 0 and self.origins[index] is not None), None)
        return Observation(returned, self.checks_status, self.compares_error(), self.manual_replay or bool(self.replay_calls))
