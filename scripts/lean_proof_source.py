#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Inspect a Lean proof file for theorem names and unfinished proofs."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

# Lean's isLetterLike and isSubScriptAlnum in Init/Meta/Defs.lean.
LETTER = (
    r"A-Za-z_\u0391-\u039f\u03a1-\u03a2\u03a4-\u03a9\u03b1-\u03ba\u03bc-\u03fb"
    r"\u1f00-\u1ffe\u2100-\u214f\U0001d49c-\U0001d59f\u00c0-\u00d6\u00d8-\u00f6\u00f8-\u017f"
)
CONTINUATION = LETTER + r"0-9'!?\u2080-\u2089\u2090-\u209c\u1d62-\u1d6a\u2c7c"
IDENTIFIER = rf"[{LETTER}][{CONTINUATION}]*"
QUALIFIED_IDENTIFIER = rf"{IDENTIFIER}(?:\.{IDENTIFIER})*"
QUALIFIED_IDENTIFIER_RE = re.compile(QUALIFIED_IDENTIFIER)
NAME_PART = rf"(?:{IDENTIFIER}|«[^»]*»)"
NAME = rf"{NAME_PART}(?:\.{NAME_PART})*"
NAME_PART_RE = re.compile(NAME_PART)
NAME_RE = re.compile(rf"`?{NAME}")
SECTION_TOKEN_RE = re.compile(rf"tactic\||{NAME_RE.pattern}|:=|[^\s]")
TERM_DECLARATIONS = {"abbrev", "def", "example", "instance", "lemma", "theorem"}
PARENTHESIZED_TERMS = {":", ":=", "from", "apply", "exact", "refine", "refine'"}
PRECEDENCE_RE = re.compile(r":\w+")
DECLARATION_OPTION_RE = re.compile(r"\(\s*(?:name|priority)\s*:=\s*[^)]+\)")
STRING_PREFIX_RE = re.compile(rf'"\s*({QUALIFIED_IDENTIFIER})\s*"')
SYNTAX_BINDER_RE = re.compile(rf"{NAME}:")
INTERPOLATED_STR_RE = re.compile(r"interpolatedStr(?=\()")
TOKEN_RE = re.compile(
    rf"""(?P<line>--)|(?P<block>/-)|r(?P<hashes>\#*)"|(?P<string>")
    |(?P<char>'(?:\\(?:x[0-9a-fA-F]{{2}}|.)|[^\\'\n])')
    |(?P<name>{NAME_RE.pattern})|(?P<brace>[{{}}])""",
    re.VERBOSE,
)
THEOREM_RE = re.compile(
    rf"^[ \t]*(?:@\[[^\]]*\]\s*)*(?:(?:public|private|protected|noncomputable|nonrec)\s+)*"
    rf"(?:theorem|lemma)\s+({NAME})",
    re.MULTILINE,
)
AXIOM_SIGNATURE_RE = re.compile(rf"\s+{NAME}\s*(?=[:(\[{{⦃]|\.\{{)")
INTERPOLATED_PREFIXES = {"s!", "m!", "f!", "println!", "dbg_trace", "throwError"}


@dataclass(frozen=True)
class LeanProofs:
    theorems: tuple[str, ...]
    forbidden: tuple[str, ...]


@dataclass
class _InterpolationSyntax:
    names: set[str]
    exported: set[str] | None = None


def _blank(code: list[str], start: int, end: int) -> None:
    code[start:end] = (char if char == "\n" else " " for char in code[start:end])


def _block_end(text: str, start: int) -> int:
    depth = 1
    index = start
    while index < len(text) and depth:
        if text.startswith("/-", index):
            depth += 1
            index += 2
        elif text.startswith("-/", index):
            depth -= 1
            index += 2
        else:
            index += 1
    return index


def _line_end(text: str, start: int) -> int:
    end = text.find("\n", start)
    return len(text) if end < 0 else end


def _skip_trivia(text: str, index: int) -> int:
    while index < len(text):
        if text[index].isspace():
            index += 1
        elif text.startswith("--", index):
            index = _line_end(text, index)
        elif text.startswith("/-", index):
            index = _block_end(text, index + 2)
        else:
            break
    return index


def _interpolation_prefix(text: str, index: int) -> str | None:
    if precedence := PRECEDENCE_RE.match(text, index):
        index = precedence.end()
    index = _skip_trivia(text, index)
    while option := DECLARATION_OPTION_RE.match(text, index):
        index = _skip_trivia(text, option.end())
    prefix = STRING_PREFIX_RE.match(text, index)
    if prefix is None:
        return None
    index = _skip_trivia(text, prefix.end())
    if binder := SYNTAX_BINDER_RE.match(text, index):
        index = _skip_trivia(text, binder.end())
    if text.startswith("(", index):
        index = _skip_trivia(text, index + 1)
    return prefix[1] if INTERPOLATED_STR_RE.match(text, index) else None


def _mask_string(text: str, code: list[str], start: int, syntax: _InterpolationSyntax | None) -> int:
    # Each interpolation hole contains Lean code, including nested literals.
    index = segment = start
    while index < len(text) and text[index] != '"':
        if text[index] == "\\":
            index += 2
        elif syntax is not None and text[index] == "{":
            _blank(code, segment, index)
            index = segment = _mask_code(text, code, syntax, index + 1, in_hole=True)
        else:
            index += 1
    _blank(code, segment, min(index, len(text)))
    return min(index + 1, len(text))


def _mask_code(text: str, code: list[str], syntax: _InterpolationSyntax, index: int = 0, in_hole: bool = False) -> int:
    depth = 0
    previous = None
    while token := TOKEN_RE.search(text, index):
        start, index = token.span()
        match token.lastgroup:
            case "line":
                index = _line_end(text, index)
                _blank(code, start, index)
                continue
            case "block":
                index = _block_end(text, index)
                _blank(code, start, index)
                continue
            case "hashes":
                closing = '"' + token["hashes"]
                end = text.find(closing, index)
                _blank(code, index, len(text) if end < 0 else end)
                index = len(text) if end < 0 else end + len(closing)
            case "string":
                interpolated = text[start - 1:start] == "!" or (
                    previous is not None
                    and previous[0] in syntax.names
                    and not "".join(code[previous.end():start]).strip()
                )
                index = _mask_string(text, code, index, syntax if interpolated else None)
            case "name" if token[0] in {"macro", "syntax", "elab"}:
                if prefix := _interpolation_prefix(text, index):
                    syntax.names.add(prefix)
                    if syntax.exported is not None and (previous is None or previous[0] not in {"local", "scoped"}):
                        syntax.exported.add(prefix)
            case "char":
                _blank(code, start + 1, index - 1)
            case "name" if "«" in token[0]:
                code[start:index] = token[0].replace("\n", " ")
            case "brace" if in_hole:
                if token[0] == "}" and depth == 0:
                    return index
                depth += 1 if token[0] == "{" else -1
        previous = token
    return len(text)


def _anonymous_receiver(code: str, end: int) -> bool:
    # Lean scopes section variables to parentheses. In a tactic sequence,
    # the same middle dot and ASCII period can instead be two bullets.
    tactic = False
    parens: list[bool] = []
    previous = ""
    for match in SECTION_TOKEN_RE.finditer(code, 0, end):
        token = match[0]
        if token == "(":
            parens.append(tactic)
            if previous in PARENTHESIZED_TERMS:
                tactic = False
        elif token == ")" and parens:
            tactic = parens.pop()
        elif token in {"by", "decreasing_by", "tactic|"}:
            tactic = True
        elif not parens and token in TERM_DECLARATIONS:
            tactic = False
        previous = token
    return bool(parens) and not tactic


def _field_projection(code: str, start: int) -> bool:
    # An ASCII tactic bullet can also introduce a bare keyword, as in 'by .admit'.
    if start < 2 or code[start - 1] != ".":
        return False
    left = code[start - 2]
    if left == "·":
        return _anonymous_receiver(code, start - 2)
    return left in ")]}0123456789" or code[max(0, start - 3):start] == "|>."


def _forbidden_markers(code: str) -> tuple[str, ...]:
    markers: set[str] = set()
    for token in NAME_RE.finditer(code):
        name = token[0]
        if "sorryAx" in name and any(part in {"sorryAx", "«sorryAx»"} for part in NAME_PART_RE.findall(name)):
            markers.add("sorryAx")
        elif name in {"sorry", "admit"} and not _field_projection(code, token.start()):
            markers.add(name)
        elif name == "axiom" and code[token.start() - 1:token.start()] != ".":
            if AXIOM_SIGNATURE_RE.match(code, token.end()):
                markers.add(name)
    return tuple(sorted(markers))


def _local_imports(text: str, lean_root: Path) -> list[Path]:
    paths: list[Path] = []
    index = _skip_trivia(text, 0)
    while keyword := QUALIFIED_IDENTIFIER_RE.match(text, index):
        if keyword[0] not in {"module", "prelude", "public", "meta", "import"}:
            break
        index = _skip_trivia(text, keyword.end())
        if keyword[0] != "import":
            continue
        module = QUALIFIED_IDENTIFIER_RE.match(text, index)
        if module and module[0] == "all":
            module = QUALIFIED_IDENTIFIER_RE.match(text, _skip_trivia(text, module.end()))
        if module is None:
            break
        paths.append(lean_root.joinpath(*module[0].split(".")).with_suffix(".lean"))
        index = _skip_trivia(text, module.end())
    return paths


def _imported_prefixes(path: Path, text: str, lean_root: Path) -> set[str]:
    prefixes = set(INTERPOLATED_PREFIXES)
    seen = {path.resolve()}
    pending = _local_imports(text, lean_root)
    while pending:
        imported = pending.pop().resolve()
        if imported in seen or not imported.is_relative_to(lean_root) or not imported.is_file():
            continue
        seen.add(imported)
        source = imported.read_text(encoding="utf-8")
        _mask_code(source, list(source), _InterpolationSyntax(set(prefixes), exported=prefixes))
        pending.extend(_local_imports(source, lean_root))
    return prefixes


def read_lean_proofs(path: Path, lean_root: Path) -> LeanProofs:
    text = path.read_text(encoding="utf-8")
    masked = list(text)
    syntax = _InterpolationSyntax(_imported_prefixes(path, text, lean_root.resolve()))
    _mask_code(text, masked, syntax)
    code = "".join(masked)
    return LeanProofs(tuple(dict.fromkeys(THEOREM_RE.findall(code))), _forbidden_markers(code))
