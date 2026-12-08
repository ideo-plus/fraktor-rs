#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Quint (.qnt) から run・不変条件・step の action を拾う（#1826・#2096）。"""
from __future__ import annotations

import re
from dataclasses import dataclass, field


@dataclass
class QuintSymbols:
    runs: set[str] = field(default_factory=set)
    invariants: set[str] = field(default_factory=set)
    actions: set[str] = field(default_factory=set)
    definitions: set[str] = field(default_factory=set)
    missing_roots: list[str] = field(default_factory=list)


_RUN = re.compile(r"^\s*run\s+(\w+)\s*=", re.M)
_DEFINITION = re.compile(r"^\s*(?:pure\s+)?(?:val|def|action|run|temporal)\s+(\w+)", re.M)
_ACTION_DEF = re.compile(r"^\s*action\s+(\w+)", re.M)
_TOP_DECL = re.compile(r"^\s*(?:pure\s+)?(?:val|def|action|run|temporal|var|type|import|export)\b")
_COMMENT_OR_STRING = re.compile(r'"(?:\\.|[^"\\])*"|//[^\n]*|/\*.*?\*/', re.S)


def _block_after(text: str, header: re.Pattern) -> str | None:
    """`header` の直後の `{ ... }` の中身（入れ子の括弧を数える）。"""
    found = header.search(text)
    if not found:
        return None
    start = text.index("{", found.end() - 1)
    depth = 0
    for index in range(start, len(text)):
        depth += {"{": 1, "}": -1}.get(text[index], 0)
        if depth == 0:
            return text[start + 1:index]
    return None


def _strip_comments(text: str) -> str:
    """`//` と `/* */` のコメントを外し、文字列を空の文字列にする。行の数は変えない。"""
    def blank(match: re.Match) -> str:
        found = match.group(0)
        if found.startswith('"'):
            return '""'
        return "\n" * found.count("\n")
    return _COMMENT_OR_STRING.sub(blank, text)


def _split_top_level(body: str, sep: str = ",") -> list[str]:
    """括弧の深さ 0 の位置で `body` を区切る。"""
    parts, depth, start = [], 0, 0
    for index, char in enumerate(body):
        depth += {"(": 1, "[": 1, "{": 1, ")": -1, "]": -1, "}": -1}.get(char, 0)
        if char == sep and depth == 0:
            parts.append(body[start:index])
            start = index + 1
    parts.append(body[start:])
    return parts


def _split_and_chain(expr: str) -> list[str]:
    """括弧の深さ 0 の `and` キーワードで式を分ける。"""
    parts, depth, start, i = [], 0, 0, 0
    while i < len(expr):
        char = expr[i]
        depth += {"(": 1, "[": 1, "{": 1, ")": -1, "]": -1, "}": -1}.get(char, 0)
        if depth == 0 and expr[i:i + 3] == "and":
            before = expr[i - 1] if i > 0 else " "
            after = expr[i + 3] if i + 3 < len(expr) else " "
            if not (before.isalnum() or before == "_") and not (after.isalnum() or after == "_"):
                parts.append(expr[start:i])
                start = i + 3
                i += 3
                continue
        i += 1
    parts.append(expr[start:])
    return parts


def _rhs_after(text: str, header: re.Pattern) -> str | None:
    """`header` の直後から次のトップレベル宣言またはブロック終端までの式を返す。"""
    found = header.search(text)
    if not found:
        return None
    tail = text[found.end():]
    lines, depth = [], 0
    for index, line in enumerate(tail.splitlines()):
        if index > 0 and depth == 0 and (_TOP_DECL.match(line) or line.strip().startswith("}")):
            break
        lines.append(line)
        for char in line:
            depth += {"(": 1, "[": 1, "{": 1, ")": -1, "]": -1, "}": -1}.get(char, 0)
    return "\n".join(lines).strip()


def _bare_ident(term: str) -> str | None:
    """項が単独の識別子（`foo`）だけのとき、その名前を返す（インライン式は None）。"""
    stripped = term.strip()
    return stripped if re.fullmatch(r"\w+", stripped) else None


def _extract_invariants(text: str, root: str) -> tuple[set[str], bool]:
    """`val <root> = and/all { ... }` または `and` 連鎖から不変条件名を拾う。"""
    block = _block_after(text, re.compile(rf"\bval\s+{re.escape(root)}\s*=\s*(?:and|all)\s*\{{"))
    if block is not None:
        named = {name for term in _split_top_level(block) if (name := _bare_ident(term))}
        return (named if named else ({root} if block.strip() else set())), True
    rhs = _rhs_after(text, re.compile(rf"\bval\s+{re.escape(root)}\s*="))
    if rhs is None:
        return set(), False
    named = {name for term in _split_and_chain(rhs) if (name := _bare_ident(term))}
    return (named if named else ({root} if rhs else set())), True


def _extract_if_actions(expr: str, action_defs: set[str]) -> set[str]:
    """`if (...) <then> else <else>` の枝から action 名を拾う。"""
    found: set[str] = set()
    sub = _block_after(expr, re.compile(r"\bany\s*\{"))
    if sub is not None:
        found |= _extract_action_heads(sub, action_defs)
    for m in re.finditer(r"\)\s*(\w+)\s*(?:\(|else|\n|$)", expr):
        if not action_defs or m.group(1) in action_defs:
            found.add(m.group(1))
    return found


def _extract_action_heads(body: str, action_defs: set[str], filter_guards: bool = False) -> set[str]:
    """`any { ... }` や `{ nondet ...; any { ... } }` の枝から action 名を再帰的に拾う。"""
    found: set[str] = set()
    for term in _split_top_level(body):
        lines = [line.strip() for line in term.splitlines() if line.strip()]
        lines = [line for line in lines if not re.match(r"(?:nondet|val)\s", line)]
        joined = "\n".join(lines)
        if not joined:
            continue
        if re.match(r"if\s*\(", joined):
            found |= _extract_if_actions(joined, action_defs)
            continue
        if (sub := _block_after(joined, re.compile(r"\bany\s*\{"))) is not None:
            found |= _extract_action_heads(sub, action_defs, filter_guards=False)
            continue
        if (sub := _block_after(joined, re.compile(r"\ball\s*\{"))) is not None:
            found |= _extract_action_heads(sub, action_defs, filter_guards=True)
            continue
        if head := re.match(r"(\w+)", joined):
            name = head.group(1)
            if not filter_guards or not action_defs or name in action_defs:
                found.add(name)
    return found


def quint_symbols(text: str, invariant_root: str, step_action: str) -> QuintSymbols:
    """.qnt から run・`invariant_root` の不変条件・`step_action` の action を拾う。"""
    text = _strip_comments(text)
    action_defs = set(_ACTION_DEF.findall(text))
    symbols = QuintSymbols(runs=set(_RUN.findall(text)), definitions=set(_DEFINITION.findall(text)))
    invariants, inv_found = _extract_invariants(text, invariant_root)
    if inv_found:
        symbols.invariants = invariants
    else:
        symbols.missing_roots.append(f"val {invariant_root} = and {{ … }}")
    step = _block_after(text, re.compile(rf"\baction\s+{re.escape(step_action)}\s*=\s*(?:any\s*)?\{{"))
    if step is not None:
        symbols.actions = _extract_action_heads(step, action_defs)
    else:
        symbols.missing_roots.append(f"action {step_action} = any {{ … }}")
    return symbols
