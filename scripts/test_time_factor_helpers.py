#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Resolve local non-wall-clock helper definitions for check_test_time_factor."""

from __future__ import annotations

import re
from collections.abc import Collection
from dataclasses import dataclass

from test_time_factor_bindings import (
    FileHelpers,
    LocalFn,
    collect_bindings,
    find_at_depth,
    find_top_level,
    resolve_expr_type,
    split_top_level,
    unwrap_type,
)

KEYWORD_RE = re.compile(r"\b(?:struct|impl|trait|mod|fn)\b")
IDENT_RE = re.compile(r"[A-Za-z_]\w*")
ALL_CALL_RE = re.compile(r"\b(?P<name>[A-Za-z_]\w*)\s*(?:::\s*<[^;(){}]*>)?\s*\(")
ELAPSED_CALL_RE = re.compile(r"\.\s*elapsed\s*\(")
USE_STMT_RE = re.compile(r"\buse\b([^;]+);")
USE_ALIAS_RE = re.compile(r"\b([A-Za-z_]\w*)\s+as\s+([A-Za-z_]\w*)\b")


@dataclass(frozen=True)
class _Scope:
    start: int
    end: int
    mod_span: tuple[int, int]
    owner: str | None = None
    in_trait: bool = False


def _parse_impl_target(header: str) -> str | None:
    cleaned = re.sub(r"\s+", " ", re.split(r"\bwhere\b", header, maxsplit=1)[0]).strip()
    if cleaned.startswith("<"):
        depth = 0
        for pos, ch in enumerate(cleaned):
            depth += (ch == "<") - (ch == ">")
            if depth == 0:
                cleaned = cleaned[pos + 1:].strip()
                break
    for_idx = find_top_level(cleaned, " for ")
    return unwrap_type(cleaned[for_idx + 5:] if for_idx >= 0 else cleaned)


class _ScopeCollector:
    def __init__(self, code: str, close: dict[int, int]) -> None:
        self.code = code
        self.close = close
        self.methods: dict[tuple[tuple[int, int], str, str], list[LocalFn]] = {}
        self.free_fns: dict[tuple[tuple[int, int], str], list[LocalFn]] = {}
        self.struct_fields: dict[tuple[tuple[int, int], str, str], str] = {}
        self.known_types: set[tuple[tuple[int, int], str]] = set()
        self.all_fns: list[LocalFn] = []
        self.mod_spans: list[tuple[int, int]] = [(0, len(code))]

    def walk(self, scope: _Scope) -> None:
        cursor = scope.start
        while cursor < scope.end:
            if self.code[cursor] in "([{":
                cursor = self.close.get(cursor, cursor) + 1
                continue
            match = KEYWORD_RE.match(self.code, cursor)
            if not match or (cursor > 0 and (self.code[cursor - 1].isalnum() or self.code[cursor - 1] == "_")):
                cursor += 1
                continue
            keyword, pos = match[0], match.end()
            if keyword == "fn":
                cursor = self._handle_fn(pos, scope)
            elif keyword == "struct":
                cursor = self._handle_struct(pos, scope)
            else:
                cursor = self._handle_container(keyword, pos, scope)

    def _handle_struct(self, pos: int, scope: _Scope) -> int:
        name_match = IDENT_RE.search(self.code, pos, scope.end)
        if not name_match:
            return pos
        self.known_types.add((scope.mod_span, name_match[0]))
        brace = find_at_depth(self.code, self.close, (name_match.end(), scope.end), "{;")
        if brace < 0 or self.code[brace] != "{" or brace not in self.close:
            return brace + 1 if brace >= 0 else scope.end
        for entry in split_top_level(self.code[brace + 1:self.close[brace]]):
            colon = find_top_level(entry, ":")
            if colon >= 0 and (field := re.search(r"([A-Za-z_]\w*)\s*$", entry[:colon].strip())):
                if field_type := unwrap_type(entry[colon + 1:]):
                    self.struct_fields[(scope.mod_span, name_match[0], field[1])] = field_type
        return self.close[brace] + 1

    def _handle_container(self, keyword: str, pos: int, scope: _Scope) -> int:
        brace = find_at_depth(self.code, self.close, (pos, scope.end), "{;")
        if brace < 0 or self.code[brace] != "{" or brace not in self.close:
            return brace + 1 if brace >= 0 else scope.end
        child_span = (brace + 1, self.close[brace])
        mod_span = child_span if keyword == "mod" else scope.mod_span
        if keyword == "mod":
            self.mod_spans.append(mod_span)
        owner = _parse_impl_target(self.code[pos:brace]) if keyword == "impl" else None
        if owner:
            self.known_types.add((mod_span, owner))
        self.walk(_Scope(child_span[0], child_span[1], mod_span, owner=owner, in_trait=(keyword == "trait")))
        return self.close[brace] + 1

    def _handle_fn(self, pos: int, scope: _Scope) -> int:
        name_match = IDENT_RE.search(self.code, pos, scope.end)
        if not name_match:
            return pos
        paren = find_at_depth(self.code, self.close, (name_match.end(), scope.end), "(;{")
        if paren < 0 or self.code[paren] != "(" or paren not in self.close:
            return paren + 1 if paren >= 0 else scope.end
        params_end = self.close[paren]
        brace = find_at_depth(self.code, self.close, (params_end + 1, scope.end), "{;")
        if brace < 0 or self.code[brace] != "{" or brace not in self.close:
            return brace + 1 if brace >= 0 else scope.end
        header = self.code[params_end + 1:brace]
        arrow = find_top_level(header, "->")
        ret_type = unwrap_type(re.split(r"\bwhere\b", header[arrow + 2:], maxsplit=1)[0], scope.owner) if arrow >= 0 else None
        fn = LocalFn(
            name_match[0], scope.owner, (paren + 1, params_end),
            (brace + 1, self.close[brace]), (scope.start, scope.end), scope.mod_span, ret_type,
        )
        self.all_fns.append(fn)
        if not scope.in_trait:
            if scope.owner:
                self.methods.setdefault((scope.mod_span, scope.owner, fn.name), []).append(fn)
            else:
                self.free_fns.setdefault((scope.mod_span, fn.name), []).append(fn)
        self.walk(_Scope(brace + 1, self.close[brace], scope.mod_span))
        return self.close[brace] + 1


def _extract_receiver(code: str, open_for_close: dict[int, int], dot_pos: int) -> str:
    pos = dot_pos - 1
    while pos >= 0 and code[pos].isspace():
        pos -= 1
    end = pos + 1
    while pos >= 0:
        if code[pos] in ")]}" and pos in open_for_close:
            pos = open_for_close[pos] - 1
        elif code[pos] == "?":
            pos -= 1
        elif code[pos].isalnum() or code[pos] == "_":
            while pos >= 0 and (code[pos].isalnum() or code[pos] == "_"):
                pos -= 1
        else:
            break
        probe = pos
        while probe >= 0 and code[probe].isspace():
            probe -= 1
        if probe >= 0 and code[probe] == ".":
            pos = probe - 1
        elif probe >= 1 and code[probe - 1:probe + 1] == "::":
            pos = probe - 2
        else:
            break
        while pos >= 0 and code[pos].isspace():
            pos -= 1
    return code[pos + 1:end].strip()


def _extract_path_prefix(code: str, colon_pos: int) -> str:
    pos = colon_pos - 2
    while pos >= 0 and code[pos].isspace():
        pos -= 1
    end = pos + 1
    while pos >= 0 and (code[pos].isalnum() or code[pos] in "_: \t\n\r"):
        if code[pos] == ":" and not ((pos > 0 and code[pos - 1] == ":") or (pos + 1 < end and code[pos + 1] == ":")):
            break
        pos -= 1
    return re.sub(r"\s+", "", code[pos + 1:end])


def _innermost_mod(mod_spans: tuple[tuple[int, int], ...], pos: int) -> tuple[int, int]:
    best = mod_spans[0]
    for span in mod_spans:
        if span[0] <= pos < span[1] and (span[1] - span[0]) < (best[1] - best[0]):
            best = span
    return best


def _collect_import_aliases(code: str, wait_names: Collection[str]) -> tuple[frozenset[str], re.Pattern[str]]:
    effective_waits = set(wait_names)
    instant_names = {"Instant"}
    for stmt in USE_STMT_RE.finditer(code):
        for orig, alias in USE_ALIAS_RE.findall(stmt[1]):
            if orig in wait_names:
                effective_waits.add(alias)
            if orig == "Instant":
                instant_names.add(alias)
    instant_re = re.compile(rf"\b(?:{'|'.join(sorted(instant_names))})\s*::\s*now\s*\(")
    return frozenset(effective_waits), instant_re


def _resolve_call_targets(
    code: str, close: dict[int, int], call: re.Match[str], fn: LocalFn | None, helpers: FileHelpers,
) -> list[LocalFn]:
    name, before = call["name"], call.start() - 1
    mod_span = fn.mod_span if fn else _innermost_mod(helpers.mod_spans, call.start())
    while before >= 0 and code[before].isspace():
        before -= 1
    if before >= 0 and code[before] == ".":
        if fn is None:
            return []
        recv = _extract_receiver(code, helpers.open_for_close, before)
        bindings, local_names = collect_bindings(code, close, fn, call.start(), helpers)
        recv_type = resolve_expr_type(recv, bindings, fn, helpers, call.start(), local_names)
        return helpers.methods.get((mod_span, recv_type, name), []) if recv_type else []
    if before >= 1 and code[before - 1:before + 1] == "::":
        segments = [seg for seg in _extract_path_prefix(code, before).split("::") if seg]
        if len(segments) == 1 or (len(segments) == 2 and segments[0] == "self"):
            owner = fn.owner if (segments[-1] == "Self" and fn) else segments[-1]
            return helpers.methods.get((mod_span, owner, name), []) if owner else []
        return []
    if fn is not None:
        _, local_names = collect_bindings(code, close, fn, call.start(), helpers)
        if name in local_names or "*" in local_names:
            return []
    return [c for c in helpers.free_fns.get((mod_span, name), ()) if c.scope[0] <= call.start() < c.scope[1]]


def _has_wait_fn_value(
    code: str, fn: LocalFn, effective_waits: frozenset[str], helpers: FileHelpers,
) -> bool:
    wait_path_re = re.compile(rf"::\s*(?P<name>{'|'.join(sorted(effective_waits))})\b(?!\s*(?:::\s*<[^;(){{}}]*>)?\s*\()")
    for match in wait_path_re.finditer(code, fn.body[0], fn.body[1]):
        if re.search(r"\buse\b[^;]*$", code[max(fn.body[0], match.start() - 80):match.start()]):
            continue
        prefix = _extract_path_prefix(code, match.start() + 1)
        segments = [seg for seg in prefix.split("::") if seg]
        if len(segments) == 1 or (len(segments) == 2 and segments[0] == "self"):
            owner = fn.owner if segments[-1] == "Self" else segments[-1]
            if owner and (fn.mod_span, owner, match["name"]) in helpers.methods:
                continue
        return True
    return False


def analyze_helpers(code: str, close: dict[int, int], wait_names: Collection[str]) -> FileHelpers | None:
    collector = _ScopeCollector(code, close)
    collector.walk(_Scope(0, len(code), (0, len(code))))
    if not (
        any(name in wait_names for _, _, name in collector.methods)
        or any(name in wait_names for _, name in collector.free_fns)
    ):
        return None
    effective_waits, instant_re = _collect_import_aliases(code, wait_names)
    open_for_close = {right: left for left, right in close.items()}
    prelim = FileHelpers(
        collector.methods, collector.free_fns, collector.struct_fields, frozenset(collector.known_types),
        frozenset(), tuple(collector.all_fns), tuple(collector.mod_spans), open_for_close,
    )
    wall_clock: set[LocalFn] = set()
    edges: dict[LocalFn, list[LocalFn]] = {}
    for fn in prelim.all_fns:
        body = code[fn.body[0]:fn.body[1]]
        if instant_re.search(body) or ELAPSED_CALL_RE.search(body) or _has_wait_fn_value(code, fn, effective_waits, prelim):
            wall_clock.add(fn)
            continue
        targets: list[LocalFn] = []
        for call in ALL_CALL_RE.finditer(code, fn.body[0], fn.body[1]):
            if re.search(r"\bfn\s+$", code[max(fn.body[0], call.start() - 16):call.start()]):
                continue
            if resolved := _resolve_call_targets(code, close, call, fn, prelim):
                targets.extend(resolved)
            elif call["name"] in effective_waits:
                wall_clock.add(fn)
                break
        edges[fn] = targets
    changed = True
    while changed:
        changed = False
        for fn, targets in edges.items():
            if fn not in wall_clock and any(target in wall_clock for target in targets):
                wall_clock.add(fn)
                changed = True
    return FileHelpers(
        collector.methods, collector.free_fns, collector.struct_fields, frozenset(collector.known_types),
        frozenset(wall_clock), tuple(collector.all_fns), tuple(collector.mod_spans), open_for_close,
    )


def is_non_wall_clock_local_call(
    code: str, close: dict[int, int], call: re.Match[str], helpers: FileHelpers | None,
) -> bool:
    if helpers is None:
        return False
    best: LocalFn | None = None
    for fn in helpers.all_fns:
        if fn.body[0] <= call.start() < fn.body[1]:
            if best is None or (fn.body[1] - fn.body[0]) < (best.body[1] - best.body[0]):
                best = fn
    targets = _resolve_call_targets(code, close, call, best, helpers)
    return bool(targets) and all(target not in helpers.wall_clock for target in targets)
