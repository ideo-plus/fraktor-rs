#!/usr/bin/env python3
"""Ledger field checks for cases and approval records (issue #225).

Validates cases.excluded / cases.not_built approvals and the
rust.tests_not_counted entries, including the existence checks for the
docs/ paths and the open difference issues their reasons cite.
"""
import re
from pathlib import Path

from ledger_case_paths import _resolve_repo_path

OUTSIDE = "cases_outside_test_file"
NOT_COUNTED = "tests_not_counted"
NOT_COUNTED_KINDS = ("auxiliary", "deferred", "split")
DOCS_PATH = re.compile(r"docs/[A-Za-z0-9._/\-]+")
IDENTIFIER = "[A-Za-z0-9_]"
DIFFERENCE_COLUMNS = ("区分", "話題", "原典の行（Pekko v2.0.0）", "fraktor の今の振る舞い",
                      "issue", "戻す段・入る PR", "状態")
TEMPORARY_PREFIX = "一時的"
CLOSED_PREFIX = "closed"
ISSUE_CELL = re.compile(r"#(\d+)")


def _is_int(value):
    return type(value) is int


def _approved_names(records, kind):
    """Return (stripped names, True) for valid approved records, else (None, False)."""
    import excluded_approvals

    if records is None:
        return [], True
    if not isinstance(records, list):
        return None, False
    names = []
    for record in records:
        if not isinstance(record, dict):
            return None, False
        name = record.get("name")
        if not (isinstance(name, str) and name.strip()):
            return None, False
        names.append(name.strip())
        if kind == "excluded":
            valid = (isinstance(record.get("reason"), str) and bool(record["reason"].strip())
                     and excluded_approvals.is_approved_by_human(record))
        else:
            valid = (all(isinstance(record.get(k), str) and bool(record[k].strip())
                         for k in ("name", "reason", "alternative"))
                     and excluded_approvals.is_approved_by_human(record))
        if not valid:
            return None, False
    if len(names) != len(set(names)):
        return None, False
    return names, True


def _approved_count(records, kind):
    """Count records passing the existing approval checks, or None."""
    names, valid = _approved_names(records, kind)
    return len(names) if valid else None


def green_count_problems(cases, carried_count, prefix=""):
    """The count rules a green node must meet, without the ledger equation (#1610).

    `ledger_node_check._check_counts` adds the equation and the type checks;
    `rollup.is_done` uses these rules alone, so a goal never counts a green node
    whose counts do not add up.
    """
    errors = []
    total, ported, passing = cases.get("total"), cases.get("ported"), cases.get("passing")
    if not all(_is_int(v) for v in (total, ported, passing)):
        errors.append(prefix + "a green node needs integer cases.total, cases.ported and cases.passing")
        return errors
    if passing != ported:
        errors.append(prefix + f"a green node needs cases.passing == cases.ported ({passing} != {ported})")
    excluded_count = _approved_count(cases.get("excluded"), "excluded")
    not_built_count = _approved_count(cases.get("not_built"), "not_built")
    if excluded_count is None:
        errors.append(prefix + "cases.excluded has an unapproved or duplicate record")
        excluded_count = 0
    if not_built_count is None:
        errors.append(prefix + "cases.not_built has an unapproved or duplicate record")
        not_built_count = 0
    if total != ported + excluded_count + not_built_count:
        errors.append(prefix + f"a green node needs cases.total == ported + approved "
                               f"excluded + approved not_built ({total} != {ported} + "
                               f"{excluded_count} + {not_built_count})")
    if ported < carried_count:
        errors.append(prefix + f"cases.ported {ported} is below the carried count {carried_count}")
    return errors


def _table_cells(line):
    """Split one Markdown table row into cells, honoring escaped pipes."""
    stripped = line.strip()
    if not stripped.startswith("|"):
        return None
    inner = stripped[1:-1] if stripped.endswith("|") else stripped[1:]
    cells = []
    current = []
    index = 0
    while index < len(inner):
        char = inner[index]
        if char == "\\" and index + 1 < len(inner) and inner[index + 1] == "|":
            current.append("|")
            index += 2
            continue
        if char == "|":
            cells.append("".join(current).strip())
            current = []
            index += 1
            continue
        current.append(char)
        index += 1
    cells.append("".join(current).strip())
    return cells


def _open_difference_issues(repo_root):
    """Issue numbers of the open temporary differences in docs/pekko-differences.md.

    Only the issue column of an open temporary row counts: a closed issue
    referenced by the "戻す段・入る PR" cell of the same row is not open
    (issue #463 review).
    """
    if repo_root is None:
        return set()
    path = Path(repo_root) / "docs" / "pekko-differences.md"
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return set()
    lines = text.splitlines()
    header = None
    for index, line in enumerate(lines):
        cells = _table_cells(line)
        if cells is not None and tuple(cells) == DIFFERENCE_COLUMNS:
            header = index
            break
    issues = set()
    if header is not None:
        for line in lines[header + 2:]:
            cells = _table_cells(line)
            if cells is None:
                break
            if len(cells) != len(DIFFERENCE_COLUMNS):
                continue
            if not cells[0].startswith(TEMPORARY_PREFIX):
                continue
            if cells[6].startswith(CLOSED_PREFIX):
                continue
            match = ISSUE_CELL.fullmatch(cells[4])
            if match:
                issues.add(int(match.group(1)))
        return issues
    # A small fixture table may carry the issue and its status in one cell.
    for line in lines:
        cells = _table_cells(line)
        if not cells:
            continue
        status = cells[-1]
        if not (status.startswith("open") or re.search(r"\(\s*open\s*\)", status)):
            continue
        match = ISSUE_CELL.search(status)
        if match:
            issues.add(int(match.group(1)))
    return issues


def _docs_paths(reason, repo_root, prefix, errors):
    """Require every docs/ path named by a reason to be an existing file."""
    matches = DOCS_PATH.findall(reason)
    found = []
    docs_root = (Path(repo_root) / "docs").resolve()
    for raw in matches:
        candidate = raw.rstrip("./-")
        if candidate in ("docs", "docs/"):
            continue
        resolved = _resolve_repo_path(repo_root, candidate)
        if resolved is None or docs_root not in resolved.parents or not resolved.is_file():
            errors.append(prefix + f"references {raw}, which is not an existing file under docs/")
        else:
            found.append(candidate)
    if "docs/" in reason and not matches:
        errors.append(prefix + "references docs/ without naming an existing file")
    return found


def _mentions(name, text):
    return re.search(rf"(?<!{IDENTIFIER}){re.escape(name)}(?!{IDENTIFIER})", text) is not None


def _check_not_counted(not_counted, main_names, prefix, errors, *, repo_root=None,
                       carried=False):
    """Validate tests_not_counted entries; return the deducted names."""
    deducted = []
    seen = set()
    all_deducted = {entry.get("test") for entry in (not_counted or [])
                    if isinstance(entry, dict) and isinstance(entry.get("test"), str)}
    for index, entry in enumerate(not_counted or []):
        label = f"rust.{NOT_COUNTED}[{index}]"
        if not isinstance(entry, dict):
            errors.append(prefix + f"{label} must be a mapping")
            continue
        name, kind, reason = entry.get("test"), entry.get("kind"), entry.get("reason")
        if not (isinstance(name, str) and name.strip()):
            errors.append(prefix + f"{label}.test must be a non-empty string")
            continue
        if name in seen:
            errors.append(prefix + f"{label}.test {name} is listed twice")
        seen.add(name)
        if main_names.count(name) != 1:
            errors.append(prefix + f"{label}.test {name} does not match exactly one "
                                   "test function in the main file")
            continue
        if kind not in NOT_COUNTED_KINDS:
            errors.append(prefix + f"{label}.kind {kind!r} is not one of {NOT_COUNTED_KINDS}")
        if not (isinstance(reason, str) and reason.strip()) or reason.strip() == "数合わせ":
            errors.append(prefix + f"{label}.reason must state the decision record and "
                                   "why it applies to this function")
            continue
        paths = _docs_paths(reason, repo_root, prefix + f"{label}.reason ", errors)
        has_issue = re.search(r"#\d+", reason) is not None
        if kind == "auxiliary":
            if not (has_issue or paths):
                errors.append(prefix + f"{label}.reason must reference an issue or a "
                                       "decision record under docs/")
        elif kind == "deferred":
            open_issues = _open_difference_issues(repo_root)
            references = {int(number) for number in re.findall(r"#(\d+)", reason)}
            draft = [path for path in paths if path == "docs/decisions/ledger-schema-draft.md"]
            if not (references & open_issues) and not (carried and draft):
                errors.append(prefix + f"{label}.reason for kind deferred must reference an "
                                       "open difference issue or the ledger schema draft")
        elif kind == "split":
            representatives = [other for other in main_names
                               if other not in all_deducted
                               and (_mentions(other, reason)
                                    or _mentions(other.split("::")[-1], reason))]
            if not (has_issue or paths) or not representatives:
                errors.append(prefix + f"{label}.reason for kind split must name the original "
                                       "case and the representative function counted in the main file")
            else:
                remainder = reason
                for representative in representatives:
                    remainder = remainder.replace(representative, " ")
                remainder = DOCS_PATH.sub(" ", remainder)
                remainder = re.sub(r"#\d+", " ", remainder)
                if not re.search(r"[A-Za-z\u3040-\u30ff\u4e00-\u9fff]", remainder):
                    errors.append(prefix + f"{label}.reason for kind split must also state "
                                           "the original case")
        deducted.append(name)
    return deducted
