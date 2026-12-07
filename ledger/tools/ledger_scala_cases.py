#!/usr/bin/env python3
"""Scala original case parsing for the ledger checks (issue #225, #1846).

Reads the ``"heading" must { ... }`` and ``"case" in { ... }`` grammar the
ledger covers. A file this parser cannot account for in full is unreadable:
read_scala_cases returns no case set and names the first construct it could
not read, so the caller reports the file instead of comparing a partial or
empty case set (#1846: a file whose every case is ``s"..." in new Setup {``
used to pass as zero cases).
"""
import re
from pathlib import Path
from typing import NamedTuple

_SCALA_CASE = re.compile(
    r'^\s*(?:it\s+should\s+)?"([^"]*)"(?:\s+taggedAs\b[^{]*?)?\s+in\s*\{')
_SCALA_HEADING = re.compile(r'^\s*"([^"]*)"\s+must\s*\{')
_SCALA_RESIDUAL = re.compile(r"\b(?:in|must)\s*\{")
# A string literal followed by a case or heading keyword, after the strings are blanked:
# `"..." in <anything>`, and `"..." must|should|when|can {`. Any prefix (`s"`, `it should "`)
# and any body (`in new Setup {`, `in pending`) is a declaration this finds.
_SCALA_DECLARATION = re.compile(r'"\s+(?:taggedAs\b[^{]*?\s+)?(?:in\b|(?:must|should|when|can)\s*\{)')


def _strip_scala_line(line, in_block):
    out = []
    i = 0
    in_string = False
    while i < len(line):
        if in_block:
            end = line.find("*/", i)
            if end < 0:
                return "".join(out), True
            i = end + 2
            in_block = False
            continue
        ch = line[i]
        if in_string:
            out.append(ch)
            if ch == "\\" and i + 1 < len(line):
                out.append(line[i + 1])
                i += 2
                continue
            if ch == '"':
                in_string = False
            i += 1
            continue
        if ch == '"':
            in_string = True
            out.append(ch)
            i += 1
            continue
        if ch == "/" and i + 1 < len(line) and line[i + 1] == "*":
            in_block = True
            i += 2
            continue
        if ch == "/" and i + 1 < len(line) and line[i + 1] == "/":
            break
        out.append(ch)
        i += 1
    return "".join(out), in_block


def _blank_scala_strings(text):
    out = []
    in_string = False
    i = 0
    while i < len(text):
        ch = text[i]
        if in_string:
            if ch == "\\":
                i += 2
                continue
            if ch == '"':
                in_string = False
                out.append('"')
            i += 1
            continue
        if ch == '"':
            in_string = True
            out.append('"')
            i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


_TRIPLE_QUOTED = re.compile(r'"""(.*?)"""', re.DOTALL)
_AFTER_TRIPLE = re.compile(r'\s+(?:taggedAs\b|in\b|(?:must|should|when|can)\s*\{)')


def _blank_triple_quoted(text):
    """Replace each triple-quoted string by an empty one, keeping its line breaks.

    Returns (text, line) where line is the line of a triple-quoted string that a
    case or heading keyword follows (the parser does not read such a name), else None.
    """
    for match in _TRIPLE_QUOTED.finditer(text):
        if _AFTER_TRIPLE.match(text, match.end()):
            return text, text.count("\n", 0, match.start()) + 1
    return _TRIPLE_QUOTED.sub(lambda m: '""' + "\n" * m.group(1).count("\n"), text), None


class ScalaCases(NamedTuple):
    """The cases of a Scala original, or why the file cannot be read.

    cases is a set of (heading, name) when unreadable is None, else None.
    """
    cases: set | None
    unreadable: str | None


def _unreadable(reason):
    return ScalaCases(None, reason)


def read_scala_cases(path, *, require_heading=False):
    """Return the ScalaCases of a Scala original.

    heading is "<text> must" inside a `"text" must {` block and None for
    heading-less cases. The file is unreadable when any declaration uses a
    grammar this parser does not cover (triple-quoted or interpolated strings,
    a heading other than ``must``, a case body other than ``in {``, several
    declarations on one line, helpers with ``in {``, duplicate cases, ...),
    when no case is declared at all (the cases are inherited or generated), and
    with ``require_heading`` when a case lies outside a heading block.
    """
    if Path(path).suffix != ".scala":
        return _unreadable("not a Scala file")
    try:
        text = Path(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        return _unreadable(f"the file cannot be read: {error}")
    text, named_by_triple = _blank_triple_quoted(text)
    if named_by_triple is not None:
        return _unreadable(f"line {named_by_triple}: a case or heading named by a triple-quoted string")
    found = []
    depth = 0
    stack = []  # (heading, parent_depth)
    in_block = False
    for number, raw in enumerate(text.splitlines(), start=1):
        line, in_block = _strip_scala_line(raw, in_block)
        stripped = line.strip()
        blanked = _blank_scala_strings(line)
        rest = blanked.strip()
        work = stripped
        while rest.startswith("}"):
            depth -= 1
            while stack and depth <= stack[-1][1]:
                stack.pop()
            rest = rest[1:].lstrip()
            work = work[1:].lstrip() if work.startswith("}") else work
        heading_match = _SCALA_HEADING.match(work)
        case_match = _SCALA_CASE.match(work)
        matched = heading_match or case_match
        declarations = len(_SCALA_DECLARATION.findall(rest))
        if declarations > (1 if matched else 0):
            return _unreadable(f"line {number}: a declaration this parser does not read: {raw.strip()}")
        if not matched and (work.startswith('"') or re.match(r"it\s+should\s+\"", work)):
            return _unreadable(f"line {number}: a declaration this parser does not read: {raw.strip()}")
        residual = rest[matched.end():] if matched else rest
        if _SCALA_RESIDUAL.search(residual):
            return _unreadable(f"line {number}: a declaration this parser does not read: {raw.strip()}")
        if heading_match:
            if stack:
                return _unreadable(f"line {number}: a nested heading")
            stack.append((f"{heading_match.group(1)} must", depth))
        elif case_match:
            heading = stack[-1][0] if stack else None
            if heading is None and require_heading:
                return _unreadable(f"line {number}: a case outside a heading block")
            found.append((heading, case_match.group(1)))
        depth += rest.count("{") - rest.count("}")
        while stack and depth <= stack[-1][1]:
            stack.pop()
    if len(set(found)) != len(found):
        return _unreadable("a case declared twice")
    return _counted(found)


def _counted(found):
    """The cases read from a file. A file that declares none is unreadable: its cases are
    inherited (a TCK verification), generated, or it is not a Spec at all."""
    if not found:
        return _unreadable("no case is declared in the file (inherited or generated cases are not counted)")
    return ScalaCases(set(found), None)
