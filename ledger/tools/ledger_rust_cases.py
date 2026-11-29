#!/usr/bin/env python3
"""Rust and Scala source parsing for the ledger case checks (issue #225).

Extracts #[test] functions with their preceding comments from Rust files,
follows mod declarations from a crate entry point, attributes cases from
comment blocks, and reads the cases of a Scala original in the grammar
the ledger covers. Used by ledger_case_check; no ledger logic lives here.
"""
import re
from pathlib import Path


def _strip_rust_line(line):
    """Split a Rust line into (code without comments/strings, comment text)."""
    code = []
    comment = None
    i = 0
    in_string = False
    while i < len(line):
        ch = line[i]
        if in_string:
            if ch == "\\":
                i += 2
                continue
            if ch == '"':
                in_string = False
            i += 1
            continue
        if ch == '"':
            in_string = True
            code.append('""')
            i += 1
            continue
        if ch == "/" and i + 1 < len(line) and line[i + 1] == "/":
            comment = line[i + 2:]
            break
        code.append(ch)
        i += 1
    return "".join(code), comment


class RustTest:
    def __init__(self, name, comments):
        self.name = name
        self.comments = comments


def parse_rust_tests(path):
    """Return the #[test] functions of a Rust file, module-qualified in-file.

    Comments and string literals never count as attributes. Indented
    functions count. Each function keeps the contiguous comment block that
    directly precedes it (attributes may sit between comment and function).
    """
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None
    tests = []
    depth = 0
    mods = []  # (name, parent_depth)
    pending_comments = []
    pending_test = False
    for raw in lines:
        code, comment = _strip_rust_line(raw)
        stripped = code.strip()
        if not stripped:
            if comment is not None and not raw.strip().startswith("//!"):
                pending_comments.append(comment)
            elif comment is None:
                pending_comments = []
                pending_test = False
            continue
        # Closing braces at the start of the line leave enclosing modules.
        rest = stripped
        while rest.startswith("}"):
            depth -= 1
            while mods and depth <= mods[-1][1]:
                mods.pop()
            rest = rest[1:].lstrip()
        if rest.startswith("#["):
            inner = rest[2:].split("]", 1)[0].strip()
            if re.match(r"test\b", inner):
                pending_test = True
            continue
        mod_match = re.match(r"(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*\{", rest)
        fn_match = re.search(r"(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(\w+)\s*\(", rest)
        if fn_match and pending_test:
            qualified = "::".join([m[0] for m in mods] + [fn_match.group(1)])
            tests.append(RustTest(qualified, list(pending_comments)))
        if fn_match or mod_match:
            pending_comments = []
            pending_test = False
        elif not rest.startswith("#"):
            pending_comments = []
            pending_test = False
        if mod_match and "{" in rest:
            mods.append((mod_match.group(1), depth))
        depth += rest.count("{") - rest.count("}")
        while mods and depth <= mods[-1][1]:
            mods.pop()
    return tests


def build_module_map(crate_src):
    """Map each reachable Rust file under crate_src to its module path.

    Follows mod declarations (external, inline, and #[path = "..."] forms)
    from the crate entry points. A file reached by several distinct module
    paths maps to all of them so callers can reject the ambiguity.
    """
    crate_src = Path(crate_src)
    result = {}

    def scan(path, prefix):
        path = Path(path)
        key = str(path.resolve()) if path.exists() else str(path)
        paths = result.setdefault(key, [])
        if prefix in paths:
            return
        paths.append(prefix)
        try:
            lines = path.read_text(encoding="utf-8").splitlines()
        except (OSError, UnicodeDecodeError):
            return
        depth = 0
        inline = []
        pending_path = None
        for raw in lines:
            code, _comment = _strip_rust_line(raw)
            stripped = code.strip()
            if not stripped:
                continue
            rest = stripped
            while rest.startswith("}"):
                depth -= 1
                while inline and depth <= inline[-1][1]:
                    inline.pop()
                rest = rest[1:].lstrip()
            path_match = re.search(r'#\[\s*path\s*=\s*""\s*\]', rest)
            raw_path_match = re.search(r'#\[\s*path\s*=\s*"([^"]*)"', raw)
            if raw_path_match:
                pending_path = raw_path_match.group(1)
            mod_match = re.match(r"(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*(;|\{)", rest)
            if mod_match:
                name, terminator = mod_match.group(1), mod_match.group(2)
                if terminator == "{":
                    inline.append((name, depth))
                    depth += rest.count("{") - rest.count("}")
                    while inline and depth <= inline[-1][1]:
                        inline.pop()
                    pending_path = None
                    continue
                base_prefix = prefix + [m[0] for m in inline]
                if pending_path is not None:
                    target = (path.parent / pending_path)
                    candidates = [target]
                elif path.name in ("lib.rs", "main.rs", "mod.rs"):
                    candidates = [path.parent / f"{name}.rs", path.parent / name / "mod.rs"]
                else:
                    base = path.parent / path.stem
                    candidates = [base / f"{name}.rs", base / name / "mod.rs"]
                for candidate in candidates:
                    if candidate.is_file():
                        scan(candidate, base_prefix + [name])
                        break
                pending_path = None
                continue
            if not rest.startswith("#"):
                pending_path = None
            depth += rest.count("{") - rest.count("}")
            while inline and depth <= inline[-1][1]:
                inline.pop()

    for entry in ("lib.rs", "main.rs"):
        start = crate_src / entry
        if start.is_file():
            scan(start, [])
    return result


# Case attribution from comments

_HEADING_SECTION = re.compile(r'^---\s*"(.+)"\s*---$')
_UNDER = re.compile(r'^under\s+"(.+)"$')
_QUOTED = re.compile(r'^"([^"]+)"$')
_ONE_LINE = re.compile(r"^(.+?\s+must):\s*(.+)$")


def case_from_comments(comments):
    """Return (heading, name) attributed by a comment block, or None."""
    contents = [c.strip() for c in comments]
    heading = None
    for content in contents:
        m = _HEADING_SECTION.match(content)
        if m:
            heading = m.group(1)
    under = None
    quoted = None
    for content in contents:
        m = _UNDER.match(content)
        if m:
            under = m.group(1)
        m = _QUOTED.match(content)
        if m:
            quoted = m.group(1)
    if under is not None and quoted is not None:
        return (under, quoted)
    for content in contents:
        m = _ONE_LINE.match(content)
        if m:
            return (m.group(1).strip(), m.group(2).strip())
    if quoted is not None:
        return (heading, quoted)
    return None


def parse_case_string(case):
    """Split a ledger case string into (heading, name)."""
    if ": " in case:
        heading, name = case.split(": ", 1)
        return (heading.strip(), name.strip())
    return (None, case.strip())


# Scala original parsing

_SCALA_CASE = re.compile(
    r'^\s*(?:it\s+should\s+)?"([^"]*)"(?:\s+taggedAs\b[^{]*?)?\s+in\s*\{')
_SCALA_HEADING = re.compile(r'^\s*"([^"]*)"\s+must\s*\{')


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


def parse_scala_cases(path):
    """Return (cases, accounted) for a Scala original.

    cases is a set of (heading, name); heading is "<text> must" inside a
    `"text" must {` block and None for heading-less cases. accounted is
    False when any string-led line uses a grammar this parser does not
    cover (nested headings, other named blocks, ...), so callers fail
    instead of silently skipping the original comparison.
    """
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None, False
    cases = set()
    accounted = True
    depth = 0
    stack = []  # (heading, parent_depth)
    in_block = False
    for raw in lines:
        line, in_block = _strip_scala_line(raw, in_block)
        stripped = line.strip()
        heading_match = _SCALA_HEADING.match(line)
        case_match = _SCALA_CASE.match(line)
        if stripped.startswith('"') or re.match(r"it\s+should\s+\"", stripped):
            if not heading_match and not case_match:
                accounted = False
        blanked = _blank_scala_strings(line)
        rest = blanked.strip()
        while rest.startswith("}"):
            depth -= 1
            while stack and depth <= stack[-1][1]:
                stack.pop()
            rest = rest[1:].lstrip()
        if heading_match:
            if stack:
                accounted = False
            stack.append((f"{heading_match.group(1)} must", depth))
        elif case_match:
            heading = stack[-1][0] if stack else None
            cases.add((heading, case_match.group(1)))
        depth += blanked.count("{") - blanked.count("}")
        while stack and depth <= stack[-1][1]:
            stack.pop()
    return cases, accounted


def canonical_case(case, original_cases):
    """Resolve a (heading, name) pair against the original when possible."""
    heading, name = case
    if original_cases is None:
        return case
    if heading is not None:
        return case
    matches = {c for c in original_cases if c[1] == name}
    if len(matches) == 1:
        return next(iter(matches))
    return case

