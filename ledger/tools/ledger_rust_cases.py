#!/usr/bin/env python3
"""Rust and Scala source parsing for the ledger case checks (issue #225).

Extracts #[test] functions with their preceding comments from Rust files,
follows mod declarations from a crate entry point, attributes cases from
comment blocks, and reads the cases of a Scala original in the grammar
the ledger covers. Used by ledger_case_check; no ledger logic lives here.
"""
import re
from pathlib import Path

_HEADING_SECTION = re.compile(r'^---\s*"(.+)"\s*---$')
_UNDER = re.compile(r'^under\s+"(.+)"$')
_QUOTED = re.compile(r'^"([^"]+)"$')
_ONE_LINE = re.compile(r"^(.+?\s+must):\s*(.+)$")
_CHAR = re.compile(r"'(?:\\.|[^\\'])'")
_RAW_STRING = re.compile(r'r(#*)"')
_ATTRIBUTE = re.compile(r"#\s*\[(.*?)\]")


def _blank_rust_strings(text):
    """Replace string and char literal contents with spaces, keeping the length."""
    out = []
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == "'":
            match = _CHAR.match(text, i)
            if match:
                out.append(" " * (match.end() - i))
                i = match.end()
                continue
        if ch == "r" and i + 1 < len(text) and text[i + 1] in '#"':
            match = _RAW_STRING.match(text, i)
            if match:
                terminator = '"' + match.group(1)
                end = text.find(terminator, match.end())
                stop = len(text) if end < 0 else end + len(terminator)
                out.append(" " * (stop - i))
                i = stop
                continue
        if ch == '"':
            j = i + 1
            while j < len(text):
                if text[j] == "\\":
                    j += 2
                    continue
                if text[j] == '"':
                    j += 1
                    break
                j += 1
            out.append(" " * (j - i))
            i = j
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _strip_rust_line(line, block_depth=0):
    """Split a Rust line into (code, blanked code, comment text, block depth).

    Strings and char literals are kept in ``code`` so an attribute value can
    be read from it; ``blanked`` replaces their contents with spaces for the
    structural tests. Block comments nest and may span lines.
    """
    code = []
    i = 0
    comment = None
    while i < len(line):
        if block_depth:
            if line.startswith("/*", i):
                block_depth += 1
                i += 2
                continue
            if line.startswith("*/", i):
                block_depth -= 1
                i += 2
                continue
            i += 1
            continue
        ch = line[i]
        if line.startswith("//", i):
            comment = line[i + 2:]
            break
        if line.startswith("/*", i):
            block_depth = 1
            i += 2
            continue
        if ch == "'":
            match = _CHAR.match(line, i)
            if match:
                code.append(line[i:match.end()])
                i = match.end()
                continue
        if ch == "r" and i + 1 < len(line) and line[i + 1] in '#"':
            match = _RAW_STRING.match(line, i)
            if match:
                terminator = '"' + match.group(1)
                end = line.find(terminator, match.end())
                stop = len(line) if end < 0 else end + len(terminator)
                code.append(line[i:stop])
                i = stop
                continue
        if ch == '"':
            j = i + 1
            while j < len(line):
                if line[j] == "\\":
                    j += 2
                    continue
                if line[j] == '"':
                    j += 1
                    break
                j += 1
            code.append(line[i:j])
            i = j
            continue
        code.append(ch)
        i += 1
    code_text = "".join(code)
    return code_text, _blank_rust_strings(code_text), comment, block_depth


class RustTest:
    def __init__(self, name, comments, section_heading=None):
        self.name = name
        self.comments = comments
        self.section_heading = section_heading


def _attribute_parts(rest):
    """Strip leading attributes from blanked text; return (parts, rest)."""
    parts = []
    while rest.startswith("#"):
        match = _ATTRIBUTE.match(rest)
        if not match:
            break
        parts.append(match.group(1).strip())
        rest = rest[match.end():].lstrip()
    return parts, rest


def parse_rust_tests(path):
    """Return the #[test] functions of a Rust file, module-qualified in-file.

    Comments and string literals never count as attributes. Indented
    functions count. Each function keeps the contiguous comment block that
    directly precedes it (attributes may sit between comment and function).
    A section heading (``// --- "Heading" ---``) is remembered across blank
    lines and functions so a bare quoted comment is attributed to it.
    """
    try:
        lines = Path(path).read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None
    tests = []
    depth = 0
    mods = []  # (name, parent_depth, active)
    pending_comments = []
    pending_test = False
    pending_skip = False
    section = None
    block_depth = 0
    for raw in lines:
        _code, blanked, comment, block_depth = _strip_rust_line(raw, block_depth)
        stripped = blanked.strip()
        if not stripped:
            if comment is not None and not raw.strip().startswith("//!"):
                content = comment.strip()
                heading = _HEADING_SECTION.match(content)
                if heading:
                    section = heading.group(1)
                else:
                    pending_comments.append(comment)
            elif comment is None:
                pending_comments = []
            continue
        rest = stripped
        while rest.startswith("}"):
            depth -= 1
            while mods and depth <= mods[-1][1]:
                mods.pop()
            rest = rest[1:].lstrip()
        parts, rest = _attribute_parts(rest)
        for inner in parts:
            if re.match(r"test\b", inner):
                pending_test = True
            elif re.match(r"cfg\b", inner) and re.search(r"not\s*\(\s*test\s*\)", inner):
                pending_skip = True
        if not rest:
            continue
        mod_match = re.match(r"(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*\{", rest)
        fn_match = re.search(r"(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+(\w+)\s*\(", rest)
        active = not pending_skip and all(entry[2] for entry in mods)
        if fn_match and pending_test and active:
            qualified = "::".join([entry[0] for entry in mods] + [fn_match.group(1)])
            tests.append(RustTest(qualified, list(pending_comments), section))
        if fn_match or mod_match:
            pending_comments = []
            pending_test = False
            pending_skip = False
        elif not parts:
            pending_comments = []
            pending_test = False
            pending_skip = False
        if mod_match:
            mods.append((mod_match.group(1), depth, active and not pending_skip))
        depth += rest.count("{") - rest.count("}")
        while mods and depth <= mods[-1][1]:
            mods.pop()
    return tests


def build_module_map(crate_src):
    """Map each reachable Rust file under crate_src to its module path.

    Follows mod declarations (external, inline, and #[path = "..."] forms)
    from ``lib.rs``. A file reached by several distinct module paths maps to
    all of them so callers can reject the ambiguity. ``#[cfg(not(test))]``
    scopes are not followed, and a commented-out path attribute is ignored.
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
        inline = []  # (name, parent_depth, active)
        pending_path = None
        block_depth = 0
        for raw in lines:
            code, blanked, _comment, block_depth = _strip_rust_line(raw, block_depth)
            stripped = blanked.strip()
            if not stripped:
                continue
            rest = stripped
            while rest.startswith("}"):
                depth -= 1
                while inline and depth <= inline[-1][1]:
                    inline.pop()
                rest = rest[1:].lstrip()
            parts, rest = _attribute_parts(rest)
            path_match = re.search(r'#\s*\[\s*path\s*=\s*"([^"]*)"\s*\]', code)
            if path_match:
                pending_path = path_match.group(1)
            skip = any(re.match(r"cfg\b", inner)
                       and re.search(r"not\s*\(\s*test\s*\)", inner) for inner in parts)
            mod_match = re.match(r"(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*(;|\{)", rest)
            if mod_match:
                name, terminator = mod_match.group(1), mod_match.group(2)
                base_prefix = prefix + [entry[0] for entry in inline]
                if terminator == "{":
                    inline.append((name, depth, not skip and all(entry[2] for entry in inline)))
                    depth += rest.count("{") - rest.count("}")
                    while inline and depth <= inline[-1][1]:
                        inline.pop()
                    pending_path = None
                    continue
                reached = not skip and all(entry[2] for entry in inline)
                if pending_path is not None:
                    target = path.parent / pending_path
                    candidates = [target]
                else:
                    if path.name in ("lib.rs", "mod.rs"):
                        base = path.parent
                    else:
                        base = path.parent / path.stem
                    base = base.joinpath(*[entry[0] for entry in inline])
                    candidates = [base / f"{name}.rs", base / name / "mod.rs"]
                if reached:
                    for candidate in candidates:
                        if candidate.is_file():
                            scan(candidate, base_prefix + [name])
                            break
                pending_path = None
                continue
            if not parts:
                pending_path = None
            depth += rest.count("{") - rest.count("}")
            while inline and depth <= inline[-1][1]:
                inline.pop()

    start = crate_src / "lib.rs"
    if start.is_file():
        scan(start, [])
    return result


# Case attribution from comments


def case_from_comments(comments, *, section_heading=None, allow_bare_quoted=False):
    """Return (heading, name) attributed by a comment block, or None.

    A split form (``under "..."`` plus ``"..."``) wins over a one-line
    ``... must: ...`` note. A bare quoted line is attributed to the current
    section heading; without one it is ambiguous and returns None unless
    ``allow_bare_quoted`` is set.
    """
    contents = [c.strip() for c in comments]
    heading = None
    for content in contents:
        match = _HEADING_SECTION.match(content)
        if match:
            heading = match.group(1)
    under = None
    quoted = None
    for content in contents:
        match = _UNDER.match(content)
        if match:
            under = match.group(1)
        match = _QUOTED.match(content)
        if match:
            quoted = match.group(1)
    if under is not None and quoted is not None:
        return (under, quoted)
    for content in contents:
        match = _ONE_LINE.match(content)
        if match:
            return (match.group(1).strip(), match.group(2).strip())
    if quoted is not None:
        if heading is not None:
            return (heading, quoted)
        if section_heading is not None:
            return (section_heading, quoted)
        if allow_bare_quoted:
            return (None, quoted)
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
