#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Quint (.qnt) module, leaf-invariant, and action-role parser."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

MODULE_RE = re.compile(r"^module\s+(\w+)")
DECL_RE = re.compile(
    r"^(pure\s+)?(val|temporal|action|def|run|var|const|type|import|export|assume)\b\s*(\w+)?"
)
IDENT_RE = re.compile(r"\b[A-Za-z_]\w*\b")
CONJ_BLOCK_RE = re.compile(r"^(?:and|all)\s*\{(.*)\}\s*$", re.DOTALL)
HELPER_PREFIXES = ("keep", "unchanged")
HELPER_NAMES = frozenset({"remember", "checkedAndRemember", "transition", "setWorld", "record"})


@dataclass(frozen=True)
class QntDecl:
    kind: str
    name: str
    line: int
    body: str
    first_line: str


@dataclass(frozen=True)
class QntModule:
    name: str
    line: int
    decls: tuple[QntDecl, ...]


@dataclass(frozen=True)
class InvariantItem:
    module: str
    name: str
    line: int
    kind: str
    summary: str


@dataclass(frozen=True)
class ActionItem:
    module: str
    name: str
    line: int
    role: str
    signature: str


def strip_comments_and_strings(text: str) -> str:
    """Replace comments and string literals with spaces while preserving newlines."""
    out: list[str] = []
    i, n = 0, len(text)
    while i < n:
        ch, nxt = text[i], text[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            while i < n and text[i] != "\n":
                out.append(" ")
                i += 1
        elif ch == "/" and nxt == "*":
            out.append("  ")
            i += 2
            while i < n and not (text[i] == "*" and i + 1 < n and text[i + 1] == "/"):
                out.append("\n" if text[i] == "\n" else " ")
                i += 1
            if i < n:
                out.append("  ")
                i += 2
        elif ch == '"':
            out.append('"')
            i += 1
            while i < n and text[i] != '"':
                if text[i] == "\\" and i + 1 < n:
                    out.append("  ")
                    i += 2
                else:
                    out.append("\n" if text[i] == "\n" else " ")
                    i += 1
            if i < n:
                out.append('"')
                i += 1
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def parse_qnt_text(raw: str) -> list[QntModule]:
    """Parse module-level declarations in .qnt source text."""
    clean = strip_comments_and_strings(raw)
    modules: list[tuple[str, int, list[tuple[str, str, int, list[str], str]]]] = []
    cur_mod: tuple[str, int, list[tuple[str, str, int, list[str], str]]] | None = None
    cur_decl: tuple[str, str, int, list[str], str] | None = None
    depth, mod_indent = 0, None

    for idx, (rline, cline) in enumerate(zip(raw.splitlines(), clean.splitlines()), 1):
        stripped = cline.strip()
        indent = len(cline) - len(cline.lstrip(" "))
        if depth == 0:
            match = MODULE_RE.match(stripped)
            if match:
                cur_mod = (match.group(1), idx, [])
                modules.append(cur_mod)
                mod_indent, cur_decl = None, None
        elif depth == 1 and cur_mod is not None:
            decl_match = DECL_RE.match(stripped)
            if stripped and mod_indent is None and decl_match:
                mod_indent = indent
            if decl_match and (mod_indent is None or indent <= mod_indent):
                kind = ("pure " if decl_match.group(1) else "") + decl_match.group(2)
                cur_decl = (kind, decl_match.group(3) or "", idx, [cline], rline.strip())
                cur_mod[2].append(cur_decl)
            elif cur_decl is not None and stripped != "}":
                cur_decl[3].append(cline)
        elif depth > 1 and cur_decl is not None:
            cur_decl[3].append(cline)
        depth += cline.count("{") - cline.count("}")
        if depth == 0:
            cur_decl = None

    return [
        QntModule(
            mname,
            mline,
            tuple(QntDecl(k, n, ln, "\n".join(ls), first) for k, n, ln, ls, first in decls),
        )
        for mname, mline, decls in modules
    ]


def parse_qnt_file(path: Path) -> list[QntModule]:
    """Parse module-level declarations in a .qnt file."""
    return parse_qnt_text(path.read_text(encoding="utf-8"))


def _split_top_level_commas(text: str) -> list[str]:
    parts, buf, depth = [], [], 0
    for ch in text:
        depth += (ch in "([{") - (ch in ")]}")
        if ch == "," and depth == 0:
            part = "".join(buf).strip()
            if part:
                parts.append(part)
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def _extract_conjuncts(body: str, val_names: set[str]) -> tuple[list[str], bool]:
    eq_pos = body.find("=")
    rhs = body[eq_pos + 1 :].strip() if eq_pos >= 0 else body.strip()
    block = CONJ_BLOCK_RE.match(rhs)
    parts = (
        _split_top_level_commas(block.group(1))
        if block
        else [p.strip() for p in re.split(r"\band\b", rhs) if p.strip()]
    )
    named = [p for p in parts if p in val_names]
    return named, len(named) < len(parts)


def extract_module_invariants(
    mod: QntModule, root_name: str | None
) -> tuple[list[InvariantItem], list[InvariantItem]]:
    """Extract leaf invariants and temporal declarations from one module."""
    vals = {d.name: d for d in mod.decls if d.kind == "val" and d.name}
    temporals = [
        InvariantItem(mod.name, d.name, d.line, "temporal", d.first_line)
        for d in mod.decls
        if d.kind == "temporal" and d.name
    ]
    target = root_name if root_name in vals else ("invariant" if "invariant" in vals else None)
    if target is None:
        return [], temporals

    leaves, queue, visited = [], [target], set()
    while queue:
        cur = queue.pop(0)
        if cur in visited:
            continue
        visited.add(cur)
        decl = vals[cur]
        named, has_inline = _extract_conjuncts(decl.body, set(vals))
        if named and not has_inline:
            queue.extend(named)
        else:
            kind = "val-mixed-root" if named else "val"
            leaves.append(InvariantItem(mod.name, cur, decl.line, kind, decl.first_line))
            queue.extend(named)
    return leaves, temporals


def classify_actions(mod: QntModule) -> list[ActionItem]:
    """Classify every action declaration in a module by its structural role."""
    actions = [d for d in mod.decls if d.kind == "action" and d.name]
    step_refs = set(
        IDENT_RE.findall(
            "\n".join(d.body for d in actions if d.name == "step" or d.name.startswith("step"))
        )
    )
    items: list[ActionItem] = []
    for d in actions:
        if "bug" in d.name.lower():
            role = "bug"
        elif d.name == "step" or d.name.startswith("step") or d.name.endswith("Step"):
            role = "step"
        elif d.name == "init" or (d.name.startswith("init") and d.name not in step_refs):
            role = "init"
        elif d.name in HELPER_NAMES or d.name.startswith(HELPER_PREFIXES):
            role = "helper"
        else:
            role = "transition"
        items.append(ActionItem(mod.name, d.name, d.line, role, d.first_line))
    return items
