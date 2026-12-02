#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Forbids review-process wording, `let _ =`, and dead/unused `#[allow]` in crates/*/src (#279).

Rules, applied to non-test files under crates/*/src:
  review-comment          `re-review`, `design of #`, `item <N>`, `再レビュー`, or `項目<N>`.
                          Review history belongs in docs/design/ or the PR, not in code.
  let-underscore          `let _ =` or `let _: T =`. Drop with a plain statement, `.ok()`,
                          `drop(..)`, or keep a guard alive with a named binding (`let _guard =`).
  allow-dead-or-unused    Plain `#[allow(...dead_code|unused_imports...)]`. Use
                          `#[expect(..., reason = "...")]` so `cargo clippy -- -D warnings`
                          fails automatically once the item is wired.
  cfg-attr-allow-dead-or-unused
                          `#[cfg_attr(..., allow(...dead_code|unused_imports...))]`.
                          Existing occurrences are capped per file in
                          `scripts/src-hygiene-allow-baseline.json`; adding new ones fails.

Checked files: crates/*/src/**/*.rs, except test files: `tests.rs`,
`*_test.rs`, `*_tests.rs`, and any file under a `tests/` directory.

Usage:
    python3 scripts/check_src_hygiene.py [--root DIR] [--baseline FILE] [PATH ...]
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

LINE_RULES = (
    (
        "review-comment",
        re.compile(r"re-review|design of #|\bitem [0-9]+\b|再レビュー|項目\s*[0-9]+", re.IGNORECASE),
    ),
    ("let-underscore", re.compile(r"\blet\s+_\s*[=:]")),
)

ALLOW_DEAD_OR_UNUSED_RULE = "allow-dead-or-unused"
ALLOW_DEAD_OR_UNUSED_RE = re.compile(
    r"#!?\s*\[\s*allow\s*\([^)]*\b(?:dead_code|unused_imports)\b[^)]*\)\s*\]"
)

CFG_ATTR_ALLOW_RULE = "cfg-attr-allow-dead-or-unused"
CFG_ATTR_ALLOW_RE = re.compile(
    r"#!?\s*\[\s*cfg_attr\s*\([^]]*?,\s*allow\s*\([^)]*\b(?:dead_code|unused_imports)\b[^)]*\)[^]]*\)\s*\]"
)

RULE_HINTS = {
    "review-comment": "Move review/process tracking wording to docs/design/ or the PR description; keep only technical rationale in crates/*/src.",
    "let-underscore": "Replace `let _ =` with a plain statement, `.ok()`, `drop(..)`, or a named guard (`let _guard =`).",
    "allow-dead-or-unused": "Remove stale #[allow(...)] or use #[expect(dead_code, reason = \"...\")] / #[expect(unused_imports, reason = \"...\")] so `cargo clippy -- -D warnings` fails once used.",
    CFG_ATTR_ALLOW_RULE: "Do not add new #[cfg_attr(..., allow(dead_code|unused_imports))]; use #[cfg_attr(..., expect(..., reason = \"...\"))] or remove dead code. Existing counts are capped in scripts/src-hygiene-allow-baseline.json.",
}

DEFAULT_BASELINE_REL = Path("scripts/src-hygiene-allow-baseline.json")


@dataclass(frozen=True)
class Violation:
    path: str
    line: int
    rule: str
    snippet: str


def is_test_file(relative: Path) -> bool:
    """True for a test file, which the rules do not cover."""
    name = relative.name
    return name == "tests.rs" or name.endswith(("_test.rs", "_tests.rs")) or "tests" in relative.parts[:-1]


def load_cfg_attr_baseline(path: Path) -> dict[str, int]:
    """Loads per-file max allowed counts for cfg_attr(..., allow(dead_code|unused_imports))."""
    if not path.exists():
        return {}
    raw = json.loads(path.read_text(encoding="utf-8"))
    files = raw.get("files", {}) if isinstance(raw, dict) else {}
    return {str(k): int(v["max_count"] if isinstance(v, dict) else v) for k, v in files.items()}


def line_number_at(text: str, offset: int) -> int:
    """Returns the 1-based line number for byte/char `offset` in `text`."""
    return text.count("\n", 0, offset) + 1


def collapse_snippet(raw: str) -> str:
    """Collapses multi-line attribute text into a compact single-line snippet."""
    return " ".join(raw.split())


def check_source(
    display_path: str,
    text: str,
    cfg_attr_baseline: dict[str, int] | None = None,
) -> list[Violation]:
    """Returns the violations of one file's text, in line order."""
    violations: list[Violation] = []
    for number, line in enumerate(text.splitlines(), start=1):
        for rule, pattern in LINE_RULES:
            if pattern.search(line):
                violations.append(Violation(display_path, number, rule, line.strip()))

    for match in ALLOW_DEAD_OR_UNUSED_RE.finditer(text):
        violations.append(
            Violation(
                display_path,
                line_number_at(text, match.start()),
                ALLOW_DEAD_OR_UNUSED_RULE,
                collapse_snippet(match.group(0)),
            )
        )

    cfg_attr_hits = [
        (line_number_at(text, match.start()), collapse_snippet(match.group(0)))
        for match in CFG_ATTR_ALLOW_RE.finditer(text)
    ]
    allowed = (cfg_attr_baseline or {}).get(display_path, 0)
    if len(cfg_attr_hits) > allowed:
        for number, snippet in cfg_attr_hits[allowed:]:
            violations.append(
                Violation(
                    display_path,
                    number,
                    CFG_ATTR_ALLOW_RULE,
                    f"{snippet} (count {len(cfg_attr_hits)} exceeds baseline {allowed})",
                )
            )
    return sorted(violations, key=lambda item: (item.line, item.rule))


def discover_targets(root: Path, paths: list[str]) -> list[Path]:
    """The non-test .rs files under `paths` (relative to `root`), or under crates/*/src."""
    if paths:
        bases = [root / raw for raw in paths]
        missing = [str(base) for base in bases if not base.exists()]
        if missing:
            raise FileNotFoundError(", ".join(missing))
    else:
        bases = sorted((root / "crates").glob("*/src"))
    files = {file for base in bases for file in ([base] if base.is_file() else base.rglob("*.rs"))}
    return sorted(file for file in files if file.suffix == ".rs" and not is_test_file(file.relative_to(root)))


def format_violation(violation: Violation) -> str:
    hint = RULE_HINTS.get(violation.rule, "")
    suffix = f"\n  hint: {hint}" if hint else ""
    return f"{violation.path}:{violation.line}: [{violation.rule}] {violation.snippet}{suffix}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check crates/*/src for hygiene violations.")
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1], help="repository root")
    parser.add_argument("--baseline", type=Path, default=None, help="JSON baseline file for cfg_attr allow counts")
    parser.add_argument("paths", nargs="*", help="files or directories under the root to check instead of crates/*/src")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    baseline_path = args.baseline.resolve() if args.baseline is not None else (root / DEFAULT_BASELINE_REL)
    try:
        targets = discover_targets(root, args.paths)
        baseline = load_cfg_attr_baseline(baseline_path)
    except (FileNotFoundError, json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
        sys.stderr.write(f"error: {error}\n")
        return 2

    violations = [
        violation
        for target in targets
        for violation in check_source(
            target.relative_to(root).as_posix(),
            target.read_text(encoding="utf-8"),
            baseline,
        )
    ]
    for violation in violations:
        sys.stderr.write(f"{format_violation(violation)}\n")
    sys.stdout.write(f"src hygiene: checked {len(targets)} file(s), {len(violations)} violation(s)\n")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
