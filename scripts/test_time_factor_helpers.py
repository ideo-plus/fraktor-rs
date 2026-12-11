#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Resolve local non-wall-clock helper definitions for check_test_time_factor."""

from __future__ import annotations

import re
from collections.abc import Collection
from dataclasses import dataclass

KEYWORD_RE = re.compile(r"\b(?:struct|impl|trait|mod|fn)\b")
IDENT_RE = re.compile(r"[A-Za-z_]\w*")
ALL_CALL_RE = re.compile(r"\b(?P<name>[A-Za-z_]\w*)\s*(?:::\s*<[^;(){}]*>)?\s*\(")
INSTANT_NOW_RE = re.compile(r"\bInstant\s*::\s*now\s*\(")
ELAPSED_CALL_RE = re.compile(r"\.\s*elapsed\s*\(")
LET_RE = re.compile(r"\blet\s+(?:mut\s+)?(?P<var>[A-Za-z_]\w*)\s*(?::\s*(?P<ann>[^=;]+))?\s*=\s*")
TURBOFISH_RE = re.compile(r"::\s*<[^;(){}]*>\s*$")
REF_PREFIX_RE = re.compile(r"^(?:&\s*(?:'[A-Za-z_]\w*\s*)?(?:mut\s+)?|\*(?:const|mut)\s+)")

WRAPPER_TYPES = frozenset({"Arc", "Box", "Cell", "Mutex", "Option", "Pin", "Rc", "RefCell", "Result", "RwLock"})
PASSTHROUGH_METHODS = frozenset({
    "as_mut", "as_ref", "borrow", "borrow_mut", "clone", "deref", "deref_mut", "expect", "lock", "unwrap",
})


@dataclass(frozen=True)
class _Scope:
    start: int
    end: int
    owner: str | None = None
    in_trait: bool = False


@dataclass(frozen=True)
class LocalFn:
    name: str
    owner: str | None
    params: tuple[int, int]
    body: tuple[int, int]
    scope: tuple[int, int]
    return_type: str | None


@dataclass(frozen=True)
class FileHelpers:
    methods: dict[tuple[str, str], list[LocalFn]]
    free_fns: dict[str, list[LocalFn]]
    struct_fields: dict[tuple[str, str], str]
    known_types: frozenset[str]
    wall_clock: frozenset[LocalFn]
    all_fns: tuple[LocalFn, ...]
    open_for_close: dict[int, int]


def _split_top_level(text: str, sep: str = ",") -> list[str]:
    parts, depth, start = [], 0, 0
    for idx, ch in enumerate(text):
        if ch in "([{<":
            depth += 1
        elif ch in ")]}>" and depth > 0:
            depth -= 1
        elif ch == sep and depth == 0:
            parts.append(text[start:idx])
            start = idx + 1
    parts.append(text[start:])
    return parts


def _find_top_level(text: str, needle: str, reverse: bool = False) -> int:
    depth = 0
    indices = range(len(text) - 1, -1, -1) if reverse else range(len(text))
    openers, closers = (")]}>", "([{<") if reverse else ("([{<", ")]}>")
    for idx in indices:
        ch = text[idx]
        if ch in openers:
            depth += 1
        elif ch in closers and depth > 0:
            depth -= 1
        elif depth == 0 and text.startswith(needle, idx):
            return idx
    return -1


def _matching_open(text: str, open_ch: str, close_ch: str) -> int:
    depth = 0
    for idx in range(len(text) - 1, -1, -1):
        if text[idx] == close_ch:
            depth += 1
        elif text[idx] == open_ch:
            depth -= 1
            if depth == 0:
                return idx
    return -1


def _strip_parens(expr: str) -> str:
    expr = expr.strip()
    while expr.startswith("(") and expr.endswith(")") and _matching_open(expr, "(", ")") == 0:
        expr = expr[1:-1].strip()
    return expr


def unwrap_type(raw: str, self_type: str | None = None) -> str | None:
    text = raw.strip()
    while (updated := REF_PREFIX_RE.sub("", text).strip()) != text:
        text = updated
    if not text or text.startswith("("):
        return None
    angle = _find_top_level(text, "<")
    base = (text[:angle] if angle >= 0 else text).strip().split("::")[-1].strip()
    if base == "Self":
        return self_type
    if base in WRAPPER_TYPES and angle >= 0 and text.endswith(">"):
        for arg in _split_top_level(text[angle + 1:-1]):
            candidate = arg.strip()
            if candidate and not candidate.startswith("'"):
                return unwrap_type(candidate, self_type)
        return None
    return base if base.isidentifier() and base not in {"dyn", "impl"} else None


def _find_at_depth(code: str, close: dict[int, int], span: tuple[int, int], targets: str) -> int:
    pos, end = span
    while pos < end:
        if code[pos] in targets:
            return pos
        pos = close.get(pos, pos) + 1 if code[pos] in "([{" else pos + 1
    return -1


def _parse_impl_target(header: str) -> str | None:
    cleaned = re.sub(r"\s+", " ", re.split(r"\bwhere\b", header, maxsplit=1)[0]).strip()
    if cleaned.startswith("<"):
        depth, pos = 0, 0
        for pos, ch in enumerate(cleaned):
            depth += (ch == "<") - (ch == ">")
            if depth == 0:
                cleaned = cleaned[pos + 1:].strip()
                break
    for_idx = _find_top_level(cleaned, " for ")
    return unwrap_type(cleaned[for_idx + 5:] if for_idx >= 0 else cleaned)


class _ScopeCollector:
    def __init__(self, code: str, close: dict[int, int]) -> None:
        self.code = code
        self.close = close
        self.methods: dict[tuple[str, str], list[LocalFn]] = {}
        self.free_fns: dict[str, list[LocalFn]] = {}
        self.struct_fields: dict[tuple[str, str], str] = {}
        self.known_types: set[str] = set()
        self.all_fns: list[LocalFn] = []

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
                cursor = self._handle_struct(pos, scope.end)
            else:
                cursor = self._handle_container(keyword, pos, scope.end)

    def _handle_struct(self, pos: int, end: int) -> int:
        name_match = IDENT_RE.search(self.code, pos, end)
        if not name_match:
            return pos
        self.known_types.add(name_match[0])
        brace = _find_at_depth(self.code, self.close, (name_match.end(), end), "{;")
        if brace < 0 or self.code[brace] != "{" or brace not in self.close:
            return brace + 1 if brace >= 0 else end
        for entry in _split_top_level(self.code[brace + 1:self.close[brace]]):
            colon = _find_top_level(entry, ":")
            if colon >= 0 and (field := re.search(r"([A-Za-z_]\w*)\s*$", entry[:colon].strip())):
                if field_type := unwrap_type(entry[colon + 1:]):
                    self.struct_fields[(name_match[0], field[1])] = field_type
        return self.close[brace] + 1

    def _handle_container(self, keyword: str, pos: int, end: int) -> int:
        brace = _find_at_depth(self.code, self.close, (pos, end), "{;")
        if brace < 0 or self.code[brace] != "{" or brace not in self.close:
            return brace + 1 if brace >= 0 else end
        owner = _parse_impl_target(self.code[pos:brace]) if keyword == "impl" else None
        if owner:
            self.known_types.add(owner)
        self.walk(_Scope(brace + 1, self.close[brace], owner=owner, in_trait=(keyword == "trait")))
        return self.close[brace] + 1

    def _handle_fn(self, pos: int, scope: _Scope) -> int:
        name_match = IDENT_RE.search(self.code, pos, scope.end)
        if not name_match:
            return pos
        paren = _find_at_depth(self.code, self.close, (name_match.end(), scope.end), "(;{")
        if paren < 0 or self.code[paren] != "(" or paren not in self.close:
            return paren + 1 if paren >= 0 else scope.end
        params_end = self.close[paren]
        brace = _find_at_depth(self.code, self.close, (params_end + 1, scope.end), "{;")
        if brace < 0 or self.code[brace] != "{" or brace not in self.close:
            return brace + 1 if brace >= 0 else scope.end
        header = self.code[params_end + 1:brace]
        arrow = _find_top_level(header, "->")
        ret_type = unwrap_type(re.split(r"\bwhere\b", header[arrow + 2:], maxsplit=1)[0], scope.owner) if arrow >= 0 else None
        fn = LocalFn(name_match[0], scope.owner, (paren + 1, params_end), (brace + 1, self.close[brace]), (scope.start, scope.end), ret_type)
        self.all_fns.append(fn)
        if not scope.in_trait:
            (self.methods.setdefault((scope.owner, fn.name), []) if scope.owner else self.free_fns.setdefault(fn.name, [])).append(fn)
        self.walk(_Scope(brace + 1, self.close[brace]))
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


def _unique_return(fns: list[LocalFn]) -> str | None:
    types = {fn.return_type for fn in fns if fn.return_type}
    return next(iter(types)) if len(types) == 1 else None


def resolve_expr_type(expr: str, bindings: dict[str, str], self_type: str | None, helpers: FileHelpers) -> str | None:
    text = _strip_parens(expr).rstrip("?").strip()
    text = _strip_parens(re.sub(r"^(?:&\s*(?:mut\s+)?|\*+)", "", text).strip())
    if not text:
        return None
    if text == "self":
        return self_type
    if text.isidentifier():
        return bindings.get(text) or (text if text in helpers.known_types else None)
    if text.endswith("}"):
        brace = _matching_open(text, "{", "}")
        return unwrap_type(text[:brace], self_type) if brace > 0 else None
    if text.endswith(")"):
        return _resolve_call_expr_type(text, bindings, self_type, helpers)
    dot = _find_top_level(text, ".", reverse=True)
    if dot > 0 and (recv_type := resolve_expr_type(text[:dot], bindings, self_type, helpers)):
        return helpers.struct_fields.get((recv_type, text[dot + 1:].strip()))
    return None


def _resolve_call_expr_type(text: str, bindings: dict[str, str], self_type: str | None, helpers: FileHelpers) -> str | None:
    paren = _matching_open(text, "(", ")")
    if paren <= 0:
        return None
    prefix = TURBOFISH_RE.sub("", text[:paren].rstrip()).strip()
    dot = _find_top_level(prefix, ".", reverse=True)
    if dot > 0:
        recv_type = resolve_expr_type(prefix[:dot], bindings, self_type, helpers)
        method = prefix[dot + 1:].strip()
        if method in PASSTHROUGH_METHODS:
            return recv_type
        return _unique_return(helpers.methods[(recv_type, method)]) if recv_type and (recv_type, method) in helpers.methods else None
    if "::" in prefix:
        if prefix.endswith(("Arc::clone", "Rc::clone")):
            return resolve_expr_type(text[paren + 1:-1].strip(), bindings, self_type, helpers)
        owner_raw, func = prefix.rsplit("::", 1)
        owner = unwrap_type(owner_raw, self_type)
        return _unique_return(helpers.methods[(owner, func.strip())]) if owner and (owner, func.strip()) in helpers.methods else None
    if prefix in helpers.free_fns:
        return _unique_return(helpers.free_fns[prefix])
    return prefix if prefix in helpers.known_types else None


def _collect_bindings(code: str, close: dict[int, int], fn: LocalFn, pos: int, helpers: FileHelpers) -> dict[str, str]:
    bindings: dict[str, str] = {}
    for param in _split_top_level(code[fn.params[0]:fn.params[1]]):
        colon = _find_top_level(param, ":")
        if colon >= 0 and (name := re.search(r"([A-Za-z_]\w*)\s*$", param[:colon].strip())):
            if param_type := unwrap_type(param[colon + 1:], fn.owner):
                bindings[name[1]] = param_type
    cursor = fn.body[0]
    while cursor < pos:
        if code[cursor] == "{" and cursor in close and close[cursor] < pos:
            cursor = close[cursor] + 1
            continue
        match = LET_RE.match(code, cursor)
        if not match or (cursor > 0 and (code[cursor - 1].isalnum() or code[cursor - 1] == "_")):
            cursor += 1
            continue
        if match["ann"]:
            if ann_type := unwrap_type(match["ann"], fn.owner):
                bindings[match["var"]] = ann_type
            cursor = match.end()
            continue
        semi = _find_at_depth(code, close, (match.end(), pos), ";")
        if semi < 0:
            cursor = match.end()
            continue
        if rhs_type := resolve_expr_type(code[match.end():semi], bindings, fn.owner, helpers):
            bindings[match["var"]] = rhs_type
        cursor = semi + 1
    return bindings


def _resolve_call_targets(
    code: str, close: dict[int, int], call: re.Match[str], fn: LocalFn | None, helpers: FileHelpers,
) -> list[LocalFn]:
    name, before = call["name"], call.start() - 1
    while before >= 0 and code[before].isspace():
        before -= 1
    if before >= 0 and code[before] == ".":
        if fn is None:
            return []
        recv = _extract_receiver(code, helpers.open_for_close, before)
        recv_type = resolve_expr_type(recv, _collect_bindings(code, close, fn, call.start(), helpers), fn.owner, helpers)
        return helpers.methods.get((recv_type, name), []) if recv_type else []
    if before >= 1 and code[before - 1:before + 1] == "::":
        segments = [seg for seg in _extract_path_prefix(code, before).split("::") if seg]
        if len(segments) == 1 or (len(segments) == 2 and segments[0] in {"self", "super"}):
            owner = fn.owner if (segments[-1] == "Self" and fn) else segments[-1]
            return helpers.methods.get((owner, name), []) if owner else []
        return []
    return [c for c in helpers.free_fns.get(name, ()) if c.scope[0] <= call.start() < c.scope[1]]


def analyze_helpers(code: str, close: dict[int, int], wait_names: Collection[str]) -> FileHelpers | None:
    collector = _ScopeCollector(code, close)
    collector.walk(_Scope(0, len(code)))
    if not (any(n in wait_names for _, n in collector.methods) or any(n in wait_names for n in collector.free_fns)):
        return None
    open_for_close = {right: left for left, right in close.items()}
    prelim = FileHelpers(
        collector.methods, collector.free_fns, collector.struct_fields,
        frozenset(collector.known_types), frozenset(), tuple(collector.all_fns), open_for_close,
    )
    wall_clock: set[LocalFn] = set()
    edges: dict[LocalFn, list[LocalFn]] = {}
    for fn in prelim.all_fns:
        body = code[fn.body[0]:fn.body[1]]
        if INSTANT_NOW_RE.search(body) or ELAPSED_CALL_RE.search(body):
            wall_clock.add(fn)
            continue
        targets: list[LocalFn] = []
        for call in ALL_CALL_RE.finditer(code, fn.body[0], fn.body[1]):
            if re.search(r"\bfn\s+$", code[max(fn.body[0], call.start() - 16):call.start()]):
                continue
            if resolved := _resolve_call_targets(code, close, call, fn, prelim):
                targets.extend(resolved)
            elif call["name"] in wait_names:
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
        collector.methods, collector.free_fns, collector.struct_fields,
        frozenset(collector.known_types), frozenset(wall_clock), tuple(collector.all_fns), open_for_close,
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
