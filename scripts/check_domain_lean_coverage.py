#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Require a Lean 4 proof for every domain file of fraktor-actor-kernel-domain (#2164).

Each implementation file under `crates/fraktor-actor-kernel-domain/src` must be listed by
its exact path in `rust_paths` of a target in `tools/lean/targets.json`. Globs there select
Lean CI runs but do not count as registration here. The target's
`tools/lean/<lake_target>/Proofs.lean` must exist, state at least one theorem, and contain
no `sorry`, `sorryAx`, `admit` or `axiom`. A file whose only items are `mod x;` and `use ...;` is
module wiring and is not checked. Test files (`tests.rs`, `*_test.rs`, `*_tests.rs`, `tests/`) are not checked.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOMAIN_SRC = Path("crates/fraktor-actor-kernel-domain/src")
TARGETS_JSON = Path("tools/lean/targets.json")

IDENT_CHAR_RE = re.compile(r"[A-Za-z0-9_']")
RAW_STRING_RE = re.compile(r'r(#*)"')
RUST_WIRING_ITEM_RE = re.compile(
    r"(?:pub(?:\s*\([^)]*\))?\s+)?(?:mod\s+(?:r#)?[A-Za-z_][A-Za-z0-9_]*|use\s+[^;]+|extern\s+crate\s+[^;]+)\s*;"
)
LEAN_THEOREM_RE = re.compile(
    r"^\s*(?:@\[[^\]]*\]\s*)?(?:(?:public|private|protected|noncomputable|nonrec)\s+)*(?:theorem|lemma)\s",
    re.MULTILINE,
)
LEAN_FORBIDDEN_RE = re.compile(
    r"(?<![A-Za-z0-9_.'])(sorry|admit|axiom)(?![A-Za-z0-9_'])|(?<![A-Za-z0-9_'])(sorryAx)(?![A-Za-z0-9_'])"
)


@dataclass(frozen=True)
class Target:
    name: str
    lake_target: str
    rust_paths: frozenset[str]

    @property
    def proofs_path(self) -> Path:
        return Path("tools/lean") / self.lake_target / "Proofs.lean"


def _skip_quoted(text: str, i: int) -> int:
    """Index just past the `"`-string or `'`-char literal opening at `i`, honouring backslash escapes."""
    quote = text[i]
    i += 1
    while i < len(text) and text[i] != quote:
        i += 2 if text[i] == "\\" else 1
    return i + 1


def _char_literal_end(text: str, i: int) -> int | None:
    """End of a char literal at `i` (`b'x'` included), or None for a lifetime, label or primed name."""
    start = i - 1 if text[i - 1 : i] == "b" else i
    if start > 0 and IDENT_CHAR_RE.match(text[start - 1]):
        return None
    if text.startswith("\\", i + 1):
        return _skip_quoted(text, i)
    if i + 2 < len(text) and text[i + 1] != "\n" and text[i + 2] == "'":
        return i + 3
    return None


@dataclass(frozen=True)
class Syntax:
    line: str
    block_open: str
    block_close: str
    interpolation: bool


RUST_SYNTAX = Syntax("//", "/*", "*/", interpolation=False)
LEAN_SYNTAX = Syntax("--", "/-", "-/", interpolation=True)


def _skip_block_comment(text: str, i: int, syntax: Syntax) -> int:
    depth = 0
    while i < len(text):
        if text.startswith(syntax.block_open, i):
            depth += 1
            i += len(syntax.block_open)
        elif text.startswith(syntax.block_close, i):
            depth -= 1
            i += len(syntax.block_close)
            if depth == 0:
                break
        else:
            i += 1
    return i


def _scan_interpolated(text: str, i: int, syntax: Syntax, out: list[str]) -> int:
    """Skip the string body opening at `i` but keep the code of each `{...}` hole (Lean `s!"..."`)."""
    i += 1
    while i < len(text) and text[i] != '"':
        if text[i] == "\\":
            i += 2
        elif text[i] == "{":
            out.append(" ")
            i = _scan(text, i + 1, syntax, out, in_hole=True) + 1
            out.append(" ")
        else:
            i += 1
    return i + 1


def _scan(text: str, i: int, syntax: Syntax, out: list[str], in_hole: bool) -> int:
    braces = 0
    while i < len(text):
        raw = RAW_STRING_RE.match(text, i)
        if raw and not (i > 0 and IDENT_CHAR_RE.match(text[i - 1]) and text[i - 1] not in "bc"):
            end = text.find('"' + raw.group(1), raw.end())
            i = len(text) if end < 0 else end + 1 + len(raw.group(1))
            out.append('""')
        elif text.startswith(syntax.line, i):
            end = text.find("\n", i)
            i = len(text) if end < 0 else end
        elif text.startswith(syntax.block_open, i):
            i = _skip_block_comment(text, i, syntax)
            out.append(" ")
        elif text[i] == "«" and (end := text.find("»", i + 1)) >= 0:
            out.append(" ".join(text[i : end + 1].split()))
            i = end + 1
        elif text[i] == '"':
            if syntax.interpolation and i > 0 and text[i - 1] == "!":
                i = _scan_interpolated(text, i, syntax, out)
            else:
                i = _skip_quoted(text, i)
            out.append('""')
        elif text[i] == "'" and (end := _char_literal_end(text, i)) is not None:
            i = end
            out.append('""')
        elif in_hole and text[i] == "}" and braces == 0:
            return i
        else:
            braces += {"{": 1, "}": -1}.get(text[i], 0)
            out.append(text[i])
            i += 1
    return i


def strip_comments_and_literals(text: str, syntax: Syntax) -> str:
    """Drop comments (nested blocks included) and empty every string and char literal to `""`.

    A comment marker inside a literal and a quote inside a comment are both inert, so later
    passes only see code. The code in a Lean interpolation hole stays.
    """
    out: list[str] = []
    _scan(text, 0, syntax, out, in_hole=False)
    return "".join(out)


def strip_rust_attributes(text: str) -> str:
    """Remove `#[...]` and `#![...]`; call on text whose literals are already emptied."""
    out: list[str] = []
    i = 0
    while i < len(text):
        if text[i] == "#" and re.match(r"#!?\s*\[", text[i:]):
            j = text.index("[", i)
            depth = 0
            while j < len(text):
                if text[j] == "[":
                    depth += 1
                elif text[j] == "]":
                    depth -= 1
                    if depth == 0:
                        break
                j += 1
            i = j + 1
            continue
        out.append(text[i])
        i += 1
    return "".join(out)


def is_module_wiring(text: str) -> bool:
    """True when the file holds only `mod x;`, `use ...;` and attributes; anything else is a domain file."""
    code = strip_rust_attributes(strip_comments_and_literals(text, RUST_SYNTAX))
    code = RUST_WIRING_ITEM_RE.sub(" ", code)
    return not code.strip()


def is_test_file(rel: Path) -> bool:
    return rel.name == "tests.rs" or rel.name.endswith(("_test.rs", "_tests.rs")) or "tests" in rel.parts


def domain_files(root: Path) -> list[str]:
    src = root / DOMAIN_SRC
    files: list[str] = []
    for path in sorted(src.rglob("*.rs")):
        rel = path.relative_to(root)
        if is_test_file(rel.relative_to(DOMAIN_SRC)):
            continue
        if is_module_wiring(path.read_text(encoding="utf-8")):
            continue
        files.append(rel.as_posix())
    return files


def load_targets(root: Path) -> list[Target]:
    data = json.loads((root / TARGETS_JSON).read_text(encoding="utf-8"))
    return [
        Target(t["name"], t["lake_target"], frozenset(t["rust_paths"]))
        for t in data["targets"]
    ]


def proof_errors(root: Path, rust_path: str, target: Target) -> list[str]:
    proofs = target.proofs_path.as_posix()
    where = f"{rust_path}: target {target.name!r} in {TARGETS_JSON}"
    path = root / target.proofs_path
    if not path.is_file():
        return [
            f"{where} has no Lean proof file {proofs}\n"
            f"  fix: write {proofs} with theorems about {rust_path} and import it from "
            f"tools/lean/{target.lake_target}.lean"
        ]
    code = strip_comments_and_literals(path.read_text(encoding="utf-8"), LEAN_SYNTAX)
    errors: list[str] = []
    if not LEAN_THEOREM_RE.search(code):
        errors.append(f"{where}: {proofs} states no theorem\n  fix: prove at least one theorem about {rust_path}")
    for word in sorted({m.group(1) or m.group(2) for m in LEAN_FORBIDDEN_RE.finditer(code)}):
        errors.append(
            f"{where}: {proofs} contains `{word}`\n"
            f"  fix: finish the proof; `sorry`, `sorryAx`, `admit` and `axiom` are not accepted without owner approval"
        )
    return errors


def check_all(root: Path) -> list[str]:
    try:
        targets = load_targets(root)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return [f"{TARGETS_JSON}: cannot read targets: {exc}"]
    if not (root / DOMAIN_SRC).is_dir():
        return [f"{DOMAIN_SRC}: directory not found; update DOMAIN_SRC in scripts/check_domain_lean_coverage.py"]
    errors: list[str] = []
    for rust_path in domain_files(root):
        owners = [t for t in targets if rust_path in t.rust_paths]
        if not owners:
            errors.append(
                f"{rust_path}: no target in {TARGETS_JSON} lists this domain file in rust_paths\n"
                f"  expected: \"{rust_path}\" in rust_paths of a target, with proofs in "
                f"tools/lean/<lake_target>/Proofs.lean\n"
                f"  fix: add the exact path (globs do not count) to the target that proves it, "
                f"or add a new target with its lean_lib in tools/lean/lakefile.lean"
            )
            continue
        for target in owners:
            errors.extend(proof_errors(root, rust_path, target))
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/check_domain_lean_coverage.py", allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    errors = check_all(args.root.resolve())
    for error in errors:
        print(error, file=sys.stderr)
    print(f"domain lean coverage check: {len(errors)} violations")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
