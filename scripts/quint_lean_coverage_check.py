#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Drift and P-regression checks for docs/design/quint-lean-coverage.md.

Verifies:
(1) Every git-tracked .qnt file and every tools/lean/ theorem is present, and
    every Quint Verify leaf invariant and domain transition is classified as
    L, P, M, or ? in a table row.
(2) L rows cite existing tools/lean/ theorem(s) with no ``sorry``; P rows cite
    existing ``crates/...`` path(s); M rows have a non-empty reason; P and ?
    rows cite an open GitHub issue URL (closed issues fail under --check-closed).
(3) Total P rows do not exceed ``P 基準値: N`` written in the doc (being below
    the baseline emits a warning so the PR remembers to lower the baseline).
"""

from __future__ import annotations

import re
from pathlib import Path

from check_ignored_tests import gh_graphql_response, issue_states

BACKTICK_RE = re.compile(r"`([^`]+)`")
LEAN_PREFIX = r"(?:@\[[^\]]*\]\s*)*(?:(?:private|protected|noncomputable|partial|unsafe|scoped|local)\s+)*"
LEAN_DECL_RE = re.compile(
    rf"^\s*{LEAN_PREFIX}(?:theorem|lemma|def|structure|inductive|end)\b"
)
LEAN_THM_RE = re.compile(rf"^\s*{LEAN_PREFIX}(?:theorem|lemma)\s+([A-Za-z_][\w'.]*)")
SORRY_RE = re.compile(r"\bsorry\b")
IDENT_ONLY_RE = re.compile(r"^[A-Za-z_][\w'.]*$")
ITEM_CELL_RE = re.compile(r"^`([A-Za-z_]\w*)`\s*\(`([^:`]+):\d+`\)")
SEC4_LEAN_REF_RE = re.compile(r"`([A-Za-z_][\w'.]*)`\s*\(`(tools/lean/[^:`]+\.lean):\d+`\)")
ISSUE_URL_RE = re.compile(r"https://github\.com/([\w.-]+/[\w.-]+)/issues/(\d+)\b")
P_BASELINE_RE = re.compile(r"P\s*基準値\s*[:：]\s*(\d+)")
EMPTY_REASONS = frozenset({"", "-", "—", "なし", "（なし）"})


def _scan_lean_string(text: str, start: int, interpolated: bool) -> tuple[str, int]:
    """Blank a Lean string literal preserving newlines; scan `{...}` via `_strip_lean_code`."""
    out = ['"']
    i, n = start + 1, len(text)
    while i < n and text[i] != '"':
        ch = text[i]
        if ch == "\\" and i + 1 < n:
            out.append(" \n" if text[i + 1] == "\n" else "  ")
            i += 2
        elif interpolated and ch == "{":
            inner, i = _strip_lean_code(text, i + 1, stop_at_brace=True)
            out.append("{" + inner)
        else:
            out.append("\n" if ch == "\n" else " ")
            i += 1
    if i < n:
        out.append('"')
        i += 1
    return "".join(out), i


def _strip_lean_code(text: str, start: int, *, stop_at_brace: bool) -> tuple[str, int]:
    """Strip Lean comments/string bodies from `start`; stop after matching `}` if `stop_at_brace`."""
    out: list[str] = []
    i, n, block_depth, brace_depth = start, len(text), 0, 1 if stop_at_brace else 0
    while i < n:
        ch, nxt = text[i], text[i + 1] if i + 1 < n else ""
        if block_depth > 0:
            if ch == "/" and nxt == "-":
                block_depth += 1
                out.append("  ")
                i += 2
            elif ch == "-" and nxt == "/":
                block_depth -= 1
                out.append("  ")
                i += 2
            else:
                out.append("\n" if ch == "\n" else " ")
                i += 1
        elif ch == "/" and nxt == "-":
            block_depth = 1
            out.append("  ")
            i += 2
        elif ch == "-" and nxt == "-":
            while i < n and text[i] != "\n":
                out.append(" ")
                i += 1
        elif ch == "'" and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == "_")):
            if nxt == "\\" and i + 3 < n and text[i + 3] == "'":
                out.append("'  '")
                i += 4
            elif i + 2 < n and nxt not in ("\n", "'") and text[i + 2] == "'":
                out.append("' '")
                i += 3
            else:
                out.append(ch)
                i += 1
        elif ch == '"':
            interp = i >= 1 and text[i - 1] == "!"
            piece, i = _scan_lean_string(text, i, interp)
            out.append(piece)
        elif stop_at_brace and ch == "{":
            brace_depth += 1
            out.append(ch)
            i += 1
        elif stop_at_brace and ch == "}":
            brace_depth -= 1
            out.append(ch)
            i += 1
            if brace_depth == 0:
                break
        else:
            out.append(ch)
            i += 1
    return "".join(out), i


def strip_lean_comments(text: str) -> str:
    """Strip Lean comments and blank string bodies while preserving newlines."""
    stripped, _ = _strip_lean_code(text, 0, stop_at_brace=False)
    return stripped


def lean_theorem_has_sorry(path: Path, theorem_name: str) -> bool:
    """Return True if the proof body of theorem_name in path contains ``sorry``."""
    cleaned = strip_lean_comments(path.read_text(encoding="utf-8"))
    inside = False
    for line in cleaned.splitlines():
        m = LEAN_THM_RE.match(line)
        if m and m.group(1) == theorem_name:
            inside = True
            if SORRY_RE.search(line):
                return True
            continue
        if inside:
            if LEAN_DECL_RE.match(line) and not line.startswith((" ", "\t")):
                break
            if SORRY_RE.search(line):
                return True
    return False


def _extract_detail_rows(text: str) -> list[tuple[int, str, str, str]]:
    """Return (lineno, item_col, cls, detail_col) for classified table rows."""
    rows: list[tuple[int, str, str, str]] = []
    for lineno, line in enumerate(text.splitlines(), 1):
        stripped = line.strip()
        if not stripped.startswith("|") or not stripped.endswith("|"):
            continue
        cols = [c.strip() for c in stripped.strip("|").split("|")]
        if len(cols) >= 4 and cols[1] in ("**L**", "**P**", "**M**", "**?**"):
            rows.append((lineno, cols[0], cols[1].strip("*"), cols[2]))
    return rows


def fetch_closed_issues(issue_refs: set[tuple[str, int]]) -> set[tuple[str, int]]:
    """Query GitHub via GraphQL (same retry/Indeterminate policy as check_ignored_tests)."""
    by_repo: dict[str, set[int]] = {}
    for repo, number in issue_refs:
        by_repo.setdefault(repo, set()).add(number)
    closed: set[tuple[str, int]] = set()
    for repo, nums in sorted(by_repo.items()):
        states = issue_states(gh_graphql_response, repo, nums)
        for num in nums:
            if states.get(num) != "OPEN":
                closed.add((repo, num))
    return closed


def _check_l_row(
    root: Path,
    lineno: int,
    item_col: str,
    detail: str,
    theorems_by_file: dict[str, set[str]],
) -> list[str]:
    errors: list[str] = []
    lean_files, thm_names = [], []
    for tok in BACKTICK_RE.findall(detail):
        base = tok.split(":", 1)[0]
        if base.startswith("tools/lean/") and base.endswith(".lean"):
            lean_files.append(base)
        elif IDENT_ONLY_RE.match(tok):
            thm_names.append(tok)
    if not lean_files:
        return [f"line {lineno} ({item_col}): L row cites no tools/lean/*.lean file"]
    if not thm_names:
        return [f"line {lineno} ({item_col}): L row cites no Lean theorem name"]
    for lf in lean_files:
        if not (root / lf).is_file():
            errors.append(f"line {lineno} ({item_col}): L row Lean file missing: {lf}")
    for thm in thm_names:
        matched = [lf for lf in lean_files if thm in theorems_by_file.get(lf, set())]
        if not matched:
            errors.append(f"line {lineno} ({item_col}): L row theorem `{thm}` not found in {lean_files}")
            continue
        for lf in matched:
            if lean_theorem_has_sorry(root / lf, thm):
                errors.append(f"line {lineno} ({item_col}): L row theorem `{thm}` in {lf} contains sorry")
    return errors


def _check_p_row(root: Path, lineno: int, item_col: str, detail: str) -> tuple[list[str], list[tuple[str, int]]]:
    errors: list[str] = []
    crate_paths = [tok.split(":", 1)[0] for tok in BACKTICK_RE.findall(detail) if tok.startswith("crates/")]
    if not crate_paths:
        errors.append(f"line {lineno} ({item_col}): P row cites no crates/... Rust path")
    for rel in crate_paths:
        if not (root / rel).exists():
            errors.append(f"line {lineno} ({item_col}): P row Rust path missing: {rel}")
    refs = [(m.group(1), int(m.group(2))) for m in ISSUE_URL_RE.finditer(detail)]
    if not refs:
        errors.append(f"line {lineno} ({item_col}): P row has no GitHub issue URL")
    return errors, refs


def _check_q_row(lineno: int, item_col: str, detail: str) -> tuple[list[str], list[tuple[str, int]]]:
    errors: list[str] = []
    if detail.strip() in EMPTY_REASONS:
        errors.append(f"line {lineno} ({item_col}): ? row has empty reason")
    refs = [(m.group(1), int(m.group(2))) for m in ISSUE_URL_RE.finditer(detail)]
    if not refs:
        errors.append(f"line {lineno} ({item_col}): ? row has no GitHub issue URL")
    return errors, refs


def _extract_sec4_lean_refs(text: str) -> set[tuple[str, str]]:
    """Return (path, theorem_name) pairs listed in section 4 of the coverage doc."""
    sec4_start = text.find("\n## 4.")
    if sec4_start < 0:
        return set()
    sec5_start = text.find("\n## 5.", sec4_start + 1)
    sec4 = text[sec4_start:] if sec5_start < 0 else text[sec4_start:sec5_start]
    return {(m.group(2), m.group(1)) for m in SEC4_LEAN_REF_RE.finditer(sec4)}


def check_coverage_doc(
    root: Path,
    inv: dict[str, object],
    doc_path: Path,
    *,
    check_closed: bool = False,
    closed_issues: set[tuple[str, int]] | None = None,
) -> tuple[list[str], list[str]]:
    """Return (errors, warnings) for coverage doc against repo artifacts."""
    text = doc_path.read_text(encoding="utf-8")
    errors: list[str] = []
    warnings: list[str] = []

    rows = _extract_detail_rows(text)
    classified: dict[tuple[str, str], str] = {}
    for _lineno, item_col, cls, _detail in rows:
        m = ITEM_CELL_RE.match(item_col)
        if m:
            classified[(m.group(2), m.group(1))] = cls

    expected_qv_items: set[tuple[str, str]] = set()
    for s in inv["specs"]:
        if s["path"] not in text:
            errors.append(f"missing .qnt path: {s['path']}")
        if s["quint_verify"]:
            for item in s["invariants"]:
                key = (s["path"], item["name"])
                expected_qv_items.add(key)
                if key not in classified:
                    errors.append(
                        f"unclassified QV invariant `{item['name']}` ({s['path']}:{item['line']})"
                    )
            for act in s["actions"]:
                if act["role"] == "transition":
                    key = (s["path"], act["name"])
                    expected_qv_items.add(key)
                    if key not in classified:
                        errors.append(
                            f"unclassified QV transition `{act['name']}` ({s['path']}:{act['line']})"
                        )
    if inv["specs"]:
        for sp, name in sorted(set(classified) - expected_qv_items):
            errors.append(f"stale classified row `{name}` ({sp})")

    sec4_refs = _extract_sec4_lean_refs(text)
    for thm in inv["lean_theorems"]:
        if (thm["path"], thm["name"]) not in sec4_refs:
            errors.append(
                f"missing Lean theorem `{thm['name']}` ({thm['path']}:{thm['line']}) in section 4"
            )

    theorems_by_file: dict[str, set[str]] = {}
    for thm in inv["lean_theorems"]:
        theorems_by_file.setdefault(thm["path"], set()).add(thm["name"])

    p_count = sum(1 for _, _, cls, _ in rows if cls == "P")
    row_issue_refs: list[tuple[int, str, str, list[tuple[str, int]]]] = []
    validators = {
        "L": lambda ln, ic, d: (_check_l_row(root, ln, ic, d, theorems_by_file), []),
        "P": lambda ln, ic, d: _check_p_row(root, ln, ic, d),
        "M": lambda ln, ic, d: (
            [f"line {ln} ({ic}): M row has empty reason"] if d.strip() in EMPTY_REASONS else [],
            [],
        ),
        "?": lambda ln, ic, d: _check_q_row(ln, ic, d),
    }
    for lineno, item_col, cls, detail in rows:
        errs, refs = validators[cls](lineno, item_col, detail)
        errors.extend(errs)
        if refs:
            row_issue_refs.append((lineno, item_col, cls, refs))

    all_refs = {ref for _, _, _, refs in row_issue_refs for ref in refs}
    closed_set = closed_issues if closed_issues is not None else (
        fetch_closed_issues(all_refs) if check_closed and all_refs else set()
    )
    for lineno, item_col, cls, refs in row_issue_refs:
        for repo, num in refs:
            if (repo, num) in closed_set:
                errors.append(
                    f"line {lineno} ({item_col}): {cls} row cites closed issue https://github.com/{repo}/issues/{num}"
                )

    baseline_match = P_BASELINE_RE.search(text)
    if baseline_match is None:
        errors.append("missing `P 基準値: <N>` in coverage doc")
    else:
        baseline = int(baseline_match.group(1))
        if p_count > baseline:
            errors.append(f"P count ({p_count}) exceeds baseline ({baseline})")
        elif p_count < baseline:
            warnings.append(
                f"P count ({p_count}) is below baseline ({baseline}); lower `P 基準値` in {doc_path}"
            )

    return errors, warnings
