#!/usr/bin/env python3
"""Scala original case parsing for the ledger checks (issue #225).

Reads the ``"heading" must { ... }`` and ``"case" in { ... }`` grammar the
ledger covers. A construct this parser cannot account for sets accounted
to False so the caller rejects instead of comparing a partial case set.
"""
import re
from pathlib import Path

_SCALA_CASE = re.compile(
    r'^\s*(?:it\s+should\s+)?"([^"]*)"(?:\s+taggedAs\b[^{]*?)?\s+in\s*\{')
_SCALA_HEADING = re.compile(r'^\s*"([^"]*)"\s+must\s*\{')
_SCALA_RESIDUAL = re.compile(r"\b(?:in|must)\s*\{")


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


def parse_scala_cases(path, *, require_heading=False):
    """Return (cases, accounted) for a Scala original.

    cases is a set of (heading, name); heading is "<text> must" inside a
    `"text" must {` block and None for heading-less cases. accounted is
    False when any declaration uses a grammar this parser does not cover
    (interpolated strings, several declarations on one line, helpers with
    ``in {``, duplicate cases, ...). With ``require_heading`` a case outside
    a heading block is not accounted for either.
    """
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None, False
    found = []
    accounted = True
    depth = 0
    stack = []  # (heading, parent_depth)
    in_block = False
    for raw in lines:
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
        if not matched and (work.startswith('"') or re.match(r"it\s+should\s+\"", work)):
            accounted = False
        residual = rest[matched.end():] if matched else rest
        if _SCALA_RESIDUAL.search(residual):
            accounted = False
        if heading_match:
            if stack:
                accounted = False
            stack.append((f"{heading_match.group(1)} must", depth))
        elif case_match:
            heading = stack[-1][0] if stack else None
            if heading is None and require_heading:
                accounted = False
            found.append((heading, case_match.group(1)))
        depth += rest.count("{") - rest.count("}")
        while stack and depth <= stack[-1][1]:
            stack.pop()
    if len(set(found)) != len(found):
        accounted = False
    return set(found), accounted
