#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Binding, pattern-shadowing, and type resolution for check_test_time_factor."""

from __future__ import annotations

import re
from dataclasses import dataclass

LET_SIMPLE_RE = re.compile(r"\blet\s+(?:mut\s+)?(?P<var>[A-Za-z_]\w*)\s*(?::\s*(?P<ann>[^=;]+))?\s*=\s*")
TURBOFISH_RE = re.compile(r"::\s*<[^;(){}]*>\s*$")
REF_PREFIX_RE = re.compile(r"^(?:&\s*(?:'[A-Za-z_]\w*\s*)?(?:mut\s+)?|\*(?:const|mut)\s+)")

WRAPPER_TYPES = frozenset({"Arc", "Box", "Cell", "Mutex", "Option", "Pin", "Rc", "RefCell", "Result", "RwLock"})
PASSTHROUGH_METHODS = frozenset({
    "as_mut", "as_ref", "borrow", "borrow_mut", "clone", "deref", "deref_mut", "expect", "lock", "unwrap",
})
PATTERN_KEYWORDS = frozenset({
    "as", "crate", "else", "false", "for", "if", "in", "let", "match", "mut", "ref", "self", "super", "true", "while",
})


@dataclass(frozen=True)
class LocalFn:
    name: str
    owner: str | None
    params: tuple[int, int]
    body: tuple[int, int]
    scope: tuple[int, int]
    mod_span: tuple[int, int]
    return_type: str | None


@dataclass(frozen=True)
class FileHelpers:
    methods: dict[tuple[tuple[int, int], str, str], list[LocalFn]]
    free_fns: dict[tuple[tuple[int, int], str], list[LocalFn]]
    struct_fields: dict[tuple[tuple[int, int], str, str], str]
    known_types: frozenset[tuple[tuple[int, int], str]]
    wall_clock: frozenset[LocalFn]
    all_fns: tuple[LocalFn, ...]
    mod_spans: tuple[tuple[int, int], ...]
    open_for_close: dict[int, int]


@dataclass
class _BindCtx:
    code: str
    close: dict[int, int]
    fn: LocalFn
    pos: int
    helpers: FileHelpers
    bindings: dict[str, str]
    local_names: set[str]


def split_top_level(text: str, sep: str = ",") -> list[str]:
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


def find_top_level(text: str, needle: str, reverse: bool = False) -> int:
    depth = 0
    indices = range(len(text) - 1, -1, -1) if reverse else range(len(text))
    openers, closers = (")]}>", "([{<") if reverse else ("([{<", ")]}>")
    for idx in indices:
        if depth == 0 and text.startswith(needle, idx):
            return idx
        ch = text[idx]
        if ch in openers:
            depth += 1
        elif ch in closers and depth > 0:
            depth -= 1
    return -1


def matching_open(text: str, open_ch: str, close_ch: str) -> int:
    depth = 0
    for idx in range(len(text) - 1, -1, -1):
        if text[idx] == close_ch:
            depth += 1
        elif text[idx] == open_ch:
            depth -= 1
            if depth == 0:
                return idx
    return -1


def find_at_depth(code: str, close: dict[int, int], span: tuple[int, int], targets: str) -> int:
    pos, end = span
    while pos < end:
        if code[pos] in targets:
            return pos
        pos = close.get(pos, pos) + 1 if code[pos] in "([{" else pos + 1
    return -1


def strip_parens(expr: str) -> str:
    expr = expr.strip()
    while expr.startswith("(") and expr.endswith(")") and matching_open(expr, "(", ")") == 0:
        expr = expr[1:-1].strip()
    return expr


def unwrap_type(raw: str, self_type: str | None = None) -> str | None:
    text = raw.strip()
    while (updated := REF_PREFIX_RE.sub("", text).strip()) != text:
        text = updated
    if not text or text.startswith("("):
        return None
    angle = find_top_level(text, "<")
    head = (text[:angle] if angle >= 0 else text).strip()
    segments = [seg.strip() for seg in head.split("::") if seg.strip()]
    if not segments:
        return None
    base = segments[-1]
    if base in WRAPPER_TYPES and angle >= 0 and text.endswith(">"):
        for arg in split_top_level(text[angle + 1:-1]):
            candidate = arg.strip()
            if candidate and not candidate.startswith("'"):
                return unwrap_type(candidate, self_type)
        return None
    if len(segments) > 1 and not (len(segments) == 2 and segments[0] == "self"):
        return None
    if base == "Self":
        return self_type
    return base if base.isidentifier() and base not in {"dyn", "impl"} else None


def pattern_idents(pattern: str) -> list[str]:
    result: list[str] = []
    for match in re.finditer(r"\b([a-z_][A-Za-z0-9_]*)\b", pattern):
        ident = match[1]
        if ident == "_" or ident in PATTERN_KEYWORDS:
            continue
        after = pattern[match.end():].lstrip()
        if after.startswith("::") or after.startswith(":"):
            continue
        result.append(ident)
    return result


def _invalidate(names: list[str], ctx: _BindCtx) -> None:
    for name in names:
        ctx.local_names.add(name)
        ctx.bindings.pop(name, None)


def _unique_return(fns: list[LocalFn]) -> str | None:
    if not fns or any(fn.return_type is None for fn in fns):
        return None
    types = {fn.return_type for fn in fns}
    return next(iter(types)) if len(types) == 1 else None


def _innermost_fns(candidates: list[LocalFn], pos: int) -> list[LocalFn]:
    in_scope = [c for c in candidates if c.scope[0] <= pos < c.scope[1]]
    if not in_scope:
        return []
    min_width = min(c.scope[1] - c.scope[0] for c in in_scope)
    return [c for c in in_scope if (c.scope[1] - c.scope[0]) == min_width]


def resolve_expr_type(
    expr: str, bindings: dict[str, str], fn: LocalFn, helpers: FileHelpers,
    pos: int | None = None, local_names: set[str] | frozenset[str] = frozenset(),
) -> str | None:
    call_pos = fn.body[0] if pos is None else pos
    text = strip_parens(expr).rstrip("?").strip()
    text = strip_parens(re.sub(r"^(?:&\s*(?:mut\s+)?|\*+)", "", text).strip())
    if not text:
        return None
    if text == "self":
        return fn.owner
    if text.isidentifier():
        if text in bindings:
            return bindings[text]
        if text in local_names:
            return None
        return text if (fn.mod_span, text) in helpers.known_types else None
    if text.endswith("}"):
        brace = matching_open(text, "{", "}")
        return unwrap_type(text[:brace], fn.owner) if brace > 0 else None
    if text.endswith(")"):
        return _resolve_call_expr_type(text, bindings, fn, helpers, call_pos, local_names)
    dot = find_top_level(text, ".", reverse=True)
    if dot > 0 and (recv_type := resolve_expr_type(text[:dot], bindings, fn, helpers, call_pos, local_names)):
        return helpers.struct_fields.get((fn.mod_span, recv_type, text[dot + 1:].strip()))
    return None


def _resolve_call_expr_type(
    text: str, bindings: dict[str, str], fn: LocalFn, helpers: FileHelpers,
    call_pos: int, local_names: set[str] | frozenset[str],
) -> str | None:
    paren = matching_open(text, "(", ")")
    if paren <= 0:
        return None
    prefix = TURBOFISH_RE.sub("", text[:paren].rstrip()).strip()
    dot = find_top_level(prefix, ".", reverse=True)
    if dot > 0:
        recv_type = resolve_expr_type(prefix[:dot], bindings, fn, helpers, call_pos, local_names)
        method = prefix[dot + 1:].strip()
        key = (fn.mod_span, recv_type or "", method)
        if recv_type and key in helpers.methods:
            return _unique_return(helpers.methods[key])
        return recv_type if method in PASSTHROUGH_METHODS else None
    if "::" in prefix:
        if prefix.endswith(("Arc::clone", "Rc::clone")):
            return resolve_expr_type(text[paren + 1:-1].strip(), bindings, fn, helpers, call_pos, local_names)
        owner_raw, func = prefix.rsplit("::", 1)
        owner = unwrap_type(owner_raw, fn.owner)
        key = (fn.mod_span, owner or "", func.strip())
        return _unique_return(helpers.methods[key]) if owner and key in helpers.methods else None
    if prefix in local_names or "*" in local_names:
        return None
    if (fn.mod_span, prefix) in helpers.free_fns:
        return _unique_return(_innermost_fns(helpers.free_fns[(fn.mod_span, prefix)], call_pos))
    return prefix if (fn.mod_span, prefix) in helpers.known_types else None


def _apply_typed_params(params_text: str, ctx: _BindCtx) -> None:
    for param in split_top_level(params_text):
        colon = find_top_level(param, ":")
        if colon >= 0:
            if name := re.search(r"([A-Za-z_]\w*)\s*$", param[:colon].strip()):
                ctx.local_names.add(name[1])
                if ptype := unwrap_type(param[colon + 1:], ctx.fn.owner):
                    ctx.bindings[name[1]] = ptype
                else:
                    ctx.bindings.pop(name[1], None)
                continue
        _invalidate(pattern_idents(param), ctx)


def _match_keyword(code: str, cursor: int, word: str) -> bool:
    if not code.startswith(word, cursor):
        return False
    before = cursor > 0 and (code[cursor - 1].isalnum() or code[cursor - 1] == "_")
    after_pos = cursor + len(word)
    after = after_pos < len(code) and (code[after_pos].isalnum() or code[after_pos] == "_")
    return not before and not after


def _handle_let(ctx: _BindCtx, cursor: int) -> int:
    match = LET_SIMPLE_RE.match(ctx.code, cursor)
    if match:
        var = match["var"]
        ctx.local_names.add(var)
        if match["ann"]:
            if ann_type := unwrap_type(match["ann"], ctx.fn.owner):
                ctx.bindings[var] = ann_type
            else:
                ctx.bindings.pop(var, None)
            return match.end()
        end_pos = find_at_depth(ctx.code, ctx.close, (match.end(), ctx.pos), ";")
        if end_pos >= 0:
            if rhs_type := resolve_expr_type(
                ctx.code[match.end():end_pos], ctx.bindings, ctx.fn, ctx.helpers, cursor, ctx.local_names,
            ):
                ctx.bindings[var] = rhs_type
            else:
                ctx.bindings.pop(var, None)
            return end_pos + 1
        ctx.bindings.pop(var, None)
        return match.end()
    eq = find_at_depth(ctx.code, ctx.close, (cursor + 3, ctx.pos), "=;")
    if eq >= 0 and ctx.code[eq] == "=":
        brace = find_at_depth(ctx.code, ctx.close, (eq + 1, ctx.pos), "{;")
        if brace < 0 or ctx.code[brace] == ";" or (brace in ctx.close and ctx.close[brace] >= ctx.pos):
            _invalidate(pattern_idents(ctx.code[cursor + 3:eq]), ctx)
        return eq + 1
    return cursor + 3


def _handle_for(ctx: _BindCtx, cursor: int) -> int:
    in_match = re.search(r"\bin\b", ctx.code[cursor + 3:ctx.pos])
    if not in_match:
        return cursor + 3
    pat = ctx.code[cursor + 3:cursor + 3 + in_match.start()]
    brace = find_at_depth(ctx.code, ctx.close, (cursor + 3 + in_match.end(), ctx.pos), "{;")
    if brace >= 0 and ctx.code[brace] == "{" and brace in ctx.close and ctx.close[brace] >= ctx.pos:
        _invalidate(pattern_idents(pat), ctx)
    return cursor + 3 + in_match.end()


def _handle_closure(ctx: _BindCtx, cursor: int) -> int:
    end_bar = find_at_depth(ctx.code, ctx.close, (cursor + 1, ctx.pos), "|;{")
    if end_bar < 0 or ctx.code[end_bar] != "|":
        return cursor + 1
    after = end_bar + 1
    while after < ctx.pos and ctx.code[after].isspace():
        after += 1
    if after < ctx.pos and ctx.code[after] == "{" and after in ctx.close:
        if ctx.close[after] >= ctx.pos:
            _apply_typed_params(ctx.code[cursor + 1:end_bar], ctx)
        return end_bar + 1
    if find_at_depth(ctx.code, ctx.close, (after, ctx.pos), ";") < 0:
        _apply_typed_params(ctx.code[cursor + 1:end_bar], ctx)
    return end_bar + 1


def _find_arm_pattern_start(code: str, floor: int, cursor: int) -> int:
    depth = 0
    for idx in range(cursor - 1, floor - 1, -1):
        ch = code[idx]
        if ch == "}" and depth == 0:
            after = code[idx + 1:cursor].strip()
            if after and not re.match(r"^(?:if\b|\|)", after):
                return idx + 1
        if ch in ")]}":
            depth += 1
        elif ch in "([{":
            if depth == 0:
                return idx + 1
            depth -= 1
        elif depth == 0 and ch in ",;":
            return idx + 1
    return floor


def _handle_match_arm(ctx: _BindCtx, cursor: int) -> int:
    after = cursor + 2
    while after < ctx.pos and ctx.code[after].isspace():
        after += 1
    in_arm = False
    if after < ctx.pos and ctx.code[after] == "{" and after in ctx.close:
        in_arm = ctx.close[after] >= ctx.pos
    elif find_at_depth(ctx.code, ctx.close, (after, ctx.pos), ",;") < 0:
        in_arm = True
    if in_arm:
        pat_start = _find_arm_pattern_start(ctx.code, ctx.fn.body[0], cursor)
        pat = re.split(r"\bif\b", ctx.code[pat_start:cursor], maxsplit=1)[0]
        _invalidate(pattern_idents(pat), ctx)
    return cursor + 2


def _handle_use(ctx: _BindCtx, cursor: int) -> int:
    semi = find_at_depth(ctx.code, ctx.close, (cursor + 3, ctx.pos), ";")
    if semi < 0:
        return cursor + 3
    body = ctx.code[cursor + 3:semi]
    if "*" in body:
        ctx.local_names.add("*")
    for part in re.split(r"[,{}]", body):
        item = part.strip()
        if not item:
            continue
        if alias := re.search(r"\bas\s+([A-Za-z_]\w*)\s*$", item):
            ctx.local_names.add(alias[1])
        elif leaf := re.search(r"([A-Za-z_]\w*)\s*$", item):
            ctx.local_names.add(leaf[1])
    return semi + 1


def collect_bindings(
    code: str, close: dict[int, int], fn: LocalFn, pos: int, helpers: FileHelpers,
) -> tuple[dict[str, str], set[str]]:
    ctx = _BindCtx(code, close, fn, pos, helpers, {}, set())
    _apply_typed_params(code[fn.params[0]:fn.params[1]], ctx)
    cursor = fn.body[0]
    while cursor < pos:
        ch = code[cursor]
        if ch == "{" and cursor in close and close[cursor] < pos:
            cursor = close[cursor] + 1
            continue
        if _match_keyword(code, cursor, "let"):
            cursor = _handle_let(ctx, cursor)
        elif _match_keyword(code, cursor, "use"):
            cursor = _handle_use(ctx, cursor)
        elif _match_keyword(code, cursor, "for"):
            cursor = _handle_for(ctx, cursor)
        elif ch == "|" and (cursor == 0 or code[cursor - 1] != "|") and code[cursor:cursor + 2] not in {"||", "|="}:
            cursor = _handle_closure(ctx, cursor)
        elif code[cursor:cursor + 2] == "=>":
            cursor = _handle_match_arm(ctx, cursor)
        else:
            cursor += 1
    return ctx.bindings, ctx.local_names
