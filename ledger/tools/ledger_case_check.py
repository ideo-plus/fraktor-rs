#!/usr/bin/env python3
"""Static ledger checks for cases outside the main test file (issue #225).

Shared by pekko_baseline.check-ledger, verify_red, verify_green and
record_already_green. Verifies, for every node that registers a main test
file, the case accounting equation

    ported = main #[test] functions
           - rust.tests_not_counted entries
           + rust.cases_outside_test_file entries
           + cases.carried entries whose rust_test is a different file

together with the shape, existence, comment and original-source checks
for the two exception fields. Source parsing lives in ledger_rust_cases.
Only production logic lives here; callers decide how a non-empty error
list maps onto their own result shape.
"""
import re
from pathlib import Path

from ledger_rust_cases import (build_module_map, canonical_case,
                               case_from_comments, parse_case_string,
                               parse_rust_tests, parse_scala_cases)

OUTSIDE = "cases_outside_test_file"
NOT_COUNTED = "tests_not_counted"
NOT_COUNTED_KINDS = ("auxiliary", "deferred", "split")
TOP_LEVEL_KEYS = frozenset(("nodes", "retired", "version", "meta", "schema"))
DOCS_PATH = re.compile(r"docs/[A-Za-z0-9._/\-]+")
IDENTIFIER = "[A-Za-z0-9_]"


def load_ledger(path):
    """Return (nodes, error). nodes is None when the ledger cannot be read."""
    import yaml

    import excluded_approvals

    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError as error:
        return None, f"{path}: {error}"
    try:
        doc = yaml.load(text, Loader=excluded_approvals.ledger_loader()) or {}
    except (yaml.YAMLError, ValueError) as error:
        return None, f"{path}: invalid ledger YAML: {error}"
    nodes = doc.get("nodes") if isinstance(doc, dict) else None
    if not isinstance(nodes, list):
        return None, f"{path}: ledger has no nodes list"
    return nodes, None


def find_node(nodes, node_id):
    return [n for n in nodes if isinstance(n, dict) and n.get("id") == node_id]


def node_exceptions(node):
    """True when the node carries a non-empty exception field."""
    if not isinstance(node, dict):
        return False
    rust = node.get("rust") if isinstance(node.get("rust"), dict) else {}
    cases = node.get("cases") if isinstance(node.get("cases"), dict) else {}
    for value in (rust.get(OUTSIDE), rust.get(NOT_COUNTED), cases.get("carried")):
        if isinstance(value, list) and value:
            return True
    return False


def _is_int(value):
    return type(value) is int


def _resolve_repo_path(repo_root, raw_path):
    """Resolve a repository-relative path; None for absolute or escaping paths."""
    if not isinstance(raw_path, str) or not raw_path.strip():
        return None
    candidate = Path(raw_path)
    if candidate.is_absolute():
        return None
    root = Path(repo_root).resolve()
    try:
        resolved = (root / candidate).resolve()
    except (OSError, RuntimeError):
        return None
    if resolved != root and root not in resolved.parents:
        return None
    return resolved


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

def _crate_dir(repo_root, test_file):
    current = (repo_root / test_file).parent
    root = repo_root.resolve()
    while True:
        if (current / "Cargo.toml").is_file():
            return current
        if current.resolve() == root or current.parent == current:
            return None
        current = current.parent


DIFFERENCE_COLUMNS = ("区分", "話題", "原典の行（Pekko v2.0.0）", "fraktor の今の振る舞い",
                      "issue", "戻す段・入る PR", "状態")
TEMPORARY_PREFIX = "一時的"
CLOSED_PREFIX = "closed"
ISSUE_CELL = re.compile(r"#(\d+)")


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


def _original_cases(node_id, pekko_root, source_verified, prefix, errors):
    """Return the original's case set, or None when it cannot be used."""
    if not source_verified:
        errors.append(prefix + "the Pekko source is not a verified current baseline; "
                               "cases outside the main test file cannot be checked")
        return None
    original_path = Path(pekko_root) / str(node_id)
    if not original_path.is_file():
        errors.append(prefix + f"original source {node_id} is missing")
        return None
    cases, accounted = parse_scala_cases(original_path, require_heading=True)
    if cases is None or not accounted:
        errors.append(prefix + f"original source {node_id} uses a grammar that "
                               "cannot be fully accounted for")
        return None
    return cases


def _allows_bare_quoted(node):
    """A developed row must name the heading; a not-yet-recorded row may not.

    The #271 development rows keep their legacy ``// "case"`` comment while
    the counts are still null; a green or recorded row must carry an
    unambiguous heading (issue #463 A5).
    """
    cases = node.get("cases") if isinstance(node.get("cases"), dict) else {}
    return node.get("status") != "green" and not _is_int(cases.get("ported"))


def _check_outside_entry(entry, ctx, errors):
    """Validate one outside entry; return its parsed case or None."""
    prefix, label = ctx["prefix"], ctx["label"]
    if not isinstance(entry, dict):
        errors.append(prefix + f"{label} must be a mapping")
        return None
    case, file, test = entry.get("case"), entry.get("file"), entry.get("test")
    for key, value in (("case", case), ("file", file), ("test", test)):
        if not (isinstance(value, str) and value.strip()):
            errors.append(prefix + f"{label}.{key} must be a non-empty string")
    if not all(isinstance(v, str) and v.strip() for v in (case, file, test)):
        return None
    parsed_case = parse_case_string(case)
    canon = canonical_case(parsed_case, ctx["original_cases"])
    if canon in ctx["seen_cases"]:
        errors.append(prefix + f"{label} duplicates the case {case}")
    ctx["seen_cases"].add(canon)
    resolved_file = _resolve_repo_path(ctx["repo_root"], file)
    if resolved_file is None:
        errors.append(prefix + f"{label}.file {file} must be a repository-relative path")
        return None
    if (resolved_file, test) in ctx["seen_functions"]:
        errors.append(prefix + f"{label} duplicates the function {test} in {file}")
    ctx["seen_functions"].add((resolved_file, test))
    if ctx["resolved_main"] is not None and resolved_file == ctx["resolved_main"]:
        errors.append(prefix + f"{label}.file {file} is the main test file; "
                               "cases outside the main test file must live elsewhere")
        return None
    crate_src = ctx["crate_src"]
    if crate_src is None or crate_src.resolve() not in resolved_file.parents \
            or not resolved_file.name.endswith("_test.rs"):
        errors.append(prefix + f"{label}.file {file} is not a *_test.rs under the crate src")
        return None
    if not resolved_file.is_file():
        errors.append(prefix + f"{label}.file {file} does not exist")
        return None
    module_paths = ctx["module_map"].get(str(resolved_file), [])
    if len(module_paths) != 1:
        errors.append(prefix + f"{label}.file {file} is not reached by exactly one "
                               "module path from the crate entry point")
    matches = [t for t in (parse_rust_tests(resolved_file) or []) if t.name == test]
    if len(matches) != 1:
        errors.append(prefix + f"{label}.test {test} does not match exactly one "
                               f"test function in {file}")
        return None
    attributed = case_from_comments(matches[0].comments,
                                    section_heading=matches[0].section_heading,
                                    allow_bare_quoted=ctx["allow_bare_quoted"])
    if attributed != parsed_case:
        errors.append(prefix + f"{label} case {case} does not match the comment "
                               f"before {test} in {file} (found {attributed})")
    if ctx["original_cases"] is not None:
        if canon not in ctx["original_cases"]:
            errors.append(prefix + f"{label} case {case} is not a case of the original")
    return parsed_case


def _check_outside(node, outside, env):
    """Validate the outside field; return (entries, original case set)."""
    test_file, repo_root = env["test_file"], env["repo_root"]
    prefix, errors = env["prefix"], env["errors"]
    original_cases = _original_cases(node.get("id"), env["pekko_root"],
                                     env["source_verified"], prefix, errors)
    crate_dir = _crate_dir(repo_root, test_file)
    crate_src = crate_dir / "src" if crate_dir is not None else None
    ctx = {"prefix": prefix, "test_file": test_file, "repo_root": repo_root,
           "resolved_main": _resolve_repo_path(repo_root, test_file),
           "crate_src": crate_src, "original_cases": original_cases,
           "allow_bare_quoted": _allows_bare_quoted(node),
           "module_map": build_module_map(crate_src) if crate_src is not None else {},
           "seen_cases": set(), "seen_functions": set()}
    entries = []
    for index, entry in enumerate(outside):
        ctx["label"] = f"rust.{OUTSIDE}[{index}]"
        parsed = _check_outside_entry(entry, ctx, errors)
        if parsed is not None:
            entries.append(parsed)
    return entries, original_cases


def _track_carried_test(resolved, entry, seen, index, prefix, errors):
    """Reject two carried entries that resolve to the same Rust test."""
    tests = parse_rust_tests(resolved)
    if not tests:
        return
    name = entry.get("name")
    if not (isinstance(name, str) and name.strip()):
        return
    wanted = parse_case_string(name.strip())
    matches = [test for test in tests
               if case_from_comments(test.comments, section_heading=test.section_heading,
                                    allow_bare_quoted=True) == wanted]
    if len(matches) != 1:
        matches = [test for test in tests if test.name.split("::")[-1] == wanted[1]]
    if len(matches) != 1:
        return
    key = (str(resolved), matches[0].name)
    if key in seen:
        errors.append(prefix + f"cases.carried[{index}] resolves to the same Rust test "
                               f"{matches[0].name} as another carried case")
    seen.add(key)


def _check_carried(cases, test_file, repo_root, prefix, errors):
    """Return (external carried count, carried case names)."""
    carried = cases.get("carried")
    if carried is not None and not isinstance(carried, list):
        errors.append(prefix + "cases.carried must be an array")
        return 0, []
    resolved_main = (_resolve_repo_path(repo_root, test_file)
                     if isinstance(test_file, str) and test_file else None)
    external = 0
    names = []
    seen = set()
    for index, entry in enumerate(carried or []):
        if not isinstance(entry, dict):
            errors.append(prefix + f"cases.carried[{index}] must be a mapping")
            continue
        name = entry.get("name")
        if isinstance(name, str) and name.strip():
            names.append(name.strip())
        rust_test = entry.get("rust_test")
        if not (isinstance(rust_test, str) and rust_test.strip()):
            errors.append(prefix + f"cases.carried[{index}].rust_test must be a non-empty string")
            continue
        resolved = _resolve_repo_path(repo_root, rust_test)
        if resolved is None:
            errors.append(prefix + f"cases.carried[{index}].rust_test {rust_test} must be a "
                                   "repository-relative path")
            continue
        if not resolved.is_file():
            errors.append(prefix + f"cases.carried[{index}].rust_test {rust_test} "
                                   "does not name an existing file")
            continue
        if resolved_main is None or resolved != resolved_main:
            external += 1
        _track_carried_test(resolved, entry, seen, index, prefix, errors)
    return external, names


def _check_overlaps(data, prefix, errors):
    """Reject the same original case appearing in two categories."""
    cases, outside_entries = data["cases"], data["outside_entries"]
    carried_names, main_tests = data["carried_names"], data["main_tests"]
    deducted, original_cases = data["deducted"], data["original_cases"]

    def canon(raw):
        return canonical_case(parse_case_string(raw), original_cases)

    outside_canon = {canonical_case(c, original_cases) for c in outside_entries}
    for key in ("excluded", "not_built"):
        records = cases.get(key)
        if isinstance(records, list):
            for record in records:
                if isinstance(record, dict) and isinstance(record.get("name"), str):
                    if canon(record["name"].strip()) in outside_canon:
                        errors.append(prefix + f"case {record['name']} is in both "
                                               f"rust.{OUTSIDE} and cases.{key}")
    for name in carried_names:
        if canon(name) in outside_canon:
            errors.append(prefix + f"case {name} is in both rust.{OUTSIDE} and cases.carried")
    for test in main_tests:
        if test.name in deducted:
            continue
        attributed = case_from_comments(test.comments, section_heading=test.section_heading,
                                        allow_bare_quoted=True)
        if attributed is None:
            errors.append(prefix + f"the case of main test {test.name} cannot be "
                                   "determined from its preceding comment")
            continue
        resolved = canonical_case(attributed, original_cases)
        if original_cases is not None and resolved not in original_cases:
            errors.append(prefix + f"the case of main test {test.name} ({attributed[0]}: "
                                   f"{attributed[1]}) is not a case of the original")
        elif resolved in outside_canon:
            errors.append(prefix + f"case {attributed[0]}: {attributed[1]} is counted in "
                                   "the main file and in rust." + OUTSIDE)


def _check_counts(node, cases, computed, original_cases, prefix, errors,
                  carried_count=0, candidate=False, unstarted=False):
    """Check the recorded counts against the computed ported count."""
    total, ported, passing = cases.get("total"), cases.get("ported"), cases.get("passing")
    for key, value in (("total", total), ("ported", ported), ("passing", passing)):
        if value is not None and not _is_int(value):
            errors.append(prefix + f"cases.{key} must be an integer or null, got {value!r}")
    if any(_is_int(value) and value < 0 for value in (total, ported, passing)):
        errors.append(prefix + "cases counts must not be negative")
    if candidate:
        ported = passing = None
    elif ported is None:
        consistent = _is_int(total) and computed is not None and total == computed
        if not (unstarted or consistent):
            errors.append(prefix + f"cases.ported must be an integer; the ledger equation gives "
                                   f"{computed}")
    if _is_int(ported) and ported != computed:
        errors.append(prefix + f"cases.ported is {ported} but the ledger equation gives {computed}")
    if _is_int(ported) and _is_int(total) and ported > total:
        errors.append(prefix + f"cases.ported {ported} exceeds cases.total {total}")
    if _is_int(passing) and _is_int(ported) and passing > ported:
        errors.append(prefix + f"cases.passing {passing} exceeds cases.ported {ported}")
    if original_cases is not None and not candidate:
        if not _is_int(total):
            errors.append(prefix + f"cases.total must be an integer when the original has "
                                   f"{len(original_cases)} cases")
        elif total != len(original_cases):
            errors.append(prefix + f"cases.total is {total} but the original has "
                                   f"{len(original_cases)} cases")
    if node.get("status") != "green":
        return
    if not all(_is_int(v) for v in (total, ported, passing)):
        errors.append(prefix + "a green node needs integer cases.total, cases.ported and cases.passing")
        return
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


def check_node(node, repo_root, pekko_root, source_verified, completion=False):
    """Return the static violations of one ledger node (list of strings)."""
    repo_root = Path(repo_root)
    prefix = f"{node.get('id')}: "
    errors = []
    rust = node.get("rust")
    if rust is not None and not isinstance(rust, dict):
        return [prefix + "rust must be a mapping"]
    rust = rust if isinstance(rust, dict) else {}
    cases = node.get("cases")
    if cases is not None and not isinstance(cases, dict):
        return [prefix + "cases must be a mapping"]
    cases = cases if isinstance(cases, dict) else {}
    status = node.get("status")
    for key in ("excluded", "not_built"):
        value = cases.get(key)
        if value is not None and not isinstance(value, list):
            errors.append(prefix + f"cases.{key} must be an array or null, got {value!r}")
    import mixed_completion
    outside, not_counted = rust.get(OUTSIDE), rust.get(NOT_COUNTED)
    if OUTSIDE in rust and not isinstance(outside, list):
        errors.append(prefix + f"rust.{OUTSIDE} must be an array, got {outside!r}")
        outside = None
    if NOT_COUNTED in rust and not isinstance(not_counted, list):
        errors.append(prefix + f"rust.{NOT_COUNTED} must be an array, got {not_counted!r}")
        not_counted = None
    # An unfilled #271 row keeps verify_red's legacy classification of a
    # duplicated approval list; a developed row is a ledger contradiction.
    unstarted_row = (status in ("unported", "red") and cases.get("total") is None
                     and cases.get("ported") is None and cases.get("passing") is None
                     and not outside and not not_counted
                     and cases.get("carried") in (None, []))
    if not unstarted_row:
        errors.extend(mixed_completion.category_overlap_errors(cases, prefix))
    test_file = rust.get("test_file")
    candidate = completion and status != "green"
    if not isinstance(test_file, str) or not test_file:
        if outside:
            errors.append(prefix + f"rust.{OUTSIDE} is registered without a main test_file")
        if not_counted:
            errors.append(prefix + f"rust.{NOT_COUNTED} is registered without a main test_file")
        carried_external, carried_names = _check_carried(cases, None, repo_root, prefix, errors)
        unstarted = (status != "green" and not outside and not not_counted
                     and not carried_names)
        _check_counts(node, cases, carried_external, None, prefix, errors,
                      carried_count=len(carried_names), candidate=candidate,
                      unstarted=unstarted)
        return errors
    main_path = repo_root / test_file
    main_tests = parse_rust_tests(main_path) if main_path.is_file() else None
    if main_tests is None:
        errors.append(prefix + f"main test file {test_file} is missing or unreadable")
        carried_external, carried_names = _check_carried(cases, test_file, repo_root, prefix, errors)
        _check_counts(node, cases, None, None, prefix, errors,
                      carried_count=len(carried_names), candidate=candidate)
        return errors
    carried_external, carried_names = _check_carried(cases, test_file, repo_root, prefix, errors)
    deducted = _check_not_counted(not_counted, [t.name for t in main_tests], prefix, errors,
                                  repo_root=repo_root, carried=bool(carried_names))
    outside_entries, original_cases = [], None
    if outside:
        env = {"test_file": test_file, "repo_root": repo_root, "pekko_root": pekko_root,
               "source_verified": source_verified, "prefix": prefix, "errors": errors}
        outside_entries, original_cases = _check_outside(node, outside, env)
    if outside:
        data = {"cases": cases, "outside_entries": outside_entries,
                "carried_names": carried_names, "main_tests": main_tests,
                "deducted": deducted, "original_cases": original_cases}
        _check_overlaps(data, prefix, errors)
    if completion:
        if not outside:
            _total, original_cases = mixed_completion.original_case_total(
                node.get("id"), pekko_root, source_verified, prefix, errors)
        for kind in ("excluded", "not_built"):
            _names, valid = _approved_names(cases.get(kind), kind)
            if not valid:
                errors.append(prefix + f"cases.{kind} has an unapproved or duplicate record")
    computed = len(main_tests) - len(deducted) + (len(outside) if outside else 0) + carried_external
    unstarted = (status in ("unported", "red") and cases.get("total") is None
                 and cases.get("passing") is None and not outside and not not_counted
                 and not carried_names)
    _check_counts(node, cases, computed, original_cases, prefix, errors,
                  carried_count=len(carried_names),
                  candidate=candidate, unstarted=unstarted)
    return errors


def check_nodes(nodes, repo_root, pekko_root, completion_ids=None):
    """Run check_node over all nodes, verifying the original source once."""
    repo_root = Path(repo_root)
    pekko_root = Path(pekko_root)
    completion_ids = set(completion_ids or ())
    needs_source = bool(completion_ids) or any(
        isinstance(n, dict) and isinstance(n.get("rust"), dict)
        and isinstance(n["rust"].get(OUTSIDE), list) and bool(n["rust"][OUTSIDE])
        for n in nodes)
    source_verified = True
    source_error = None
    if needs_source:
        import pekko_baseline

        try:
            baseline = pekko_baseline.load()
            pekko_baseline.source_tag(baseline, pekko_root)
        except Exception as error:  # noqa: BLE001 - reported as a ledger rejection
            source_verified = False
            source_error = str(error)
    errors = []
    if needs_source and not source_verified:
        errors.append(f"pekko source verification failed: {source_error}")
    for node in nodes:
        if not isinstance(node, dict):
            errors.append(f"ledger node is not a mapping: {node!r}")
            continue
        errors.extend(check_node(node, repo_root, pekko_root, source_verified,
                                 completion=node.get("id") in completion_ids))
    return errors


def lineage_errors_for_nodes(ledger_path, nodes, target_ids):
    """Return the lineage problems of the target rows only (issue #463 A7/M1).

    ``nodes`` is the whole ledger so a predecessor's successor is resolved
    against the real rows. Problems are filtered to the target ids; the
    ledger-wide ``retired`` key is returned only when a target carries cases.
    """
    import lineage

    target_ids = set(target_ids)
    try:
        retired = lineage.load_retired(str(ledger_path))
        problems = lineage.lineage_problems(nodes, retired)
    except Exception as error:  # noqa: BLE001 - an unreadable ledger is a rejection
        return [f"the lineage of the ledger cannot be checked: {error}"]
    carried = any(
        isinstance(node, dict) and node.get("id") in target_ids
        and isinstance(node.get("cases"), dict)
        and isinstance(node["cases"].get("carried"), list) and node["cases"]["carried"]
        for node in nodes)
    keys = set(target_ids)
    if carried:
        keys.add("retired")
    errors = []
    for key in sorted(keys):
        for problem in problems.get(key, []):
            errors.append(f"{key}: {problem}")
    return errors


def _blank_yaml_scalars(line):
    """Replace the contents of quoted scalars with spaces for a token scan."""
    out = []
    quote = None
    i = 0
    while i < len(line):
        ch = line[i]
        if quote is not None:
            if quote == '"' and ch == "\\":
                out.append("  ")
                i += 2
                continue
            if ch == quote:
                quote = None
                out.append(ch)
            else:
                out.append(" ")
            i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            out.append(ch)
            i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def _target_row_text(text, node_id):
    """Split the ledger text into the blocks of the rows with this id."""
    blocks = []
    current = None
    for line in text.splitlines():
        if re.match(r"- ", line):
            if current is not None:
                blocks.append("\n".join(current))
            current = [line] if line[2:].strip() == f"id: {node_id}" else None
        elif re.match(r"[^ \t#]", line):
            if current is not None:
                blocks.append("\n".join(current))
                current = None
        elif current is not None:
            current.append(line)
    if current is not None:
        blocks.append("\n".join(current))
    return blocks


_ALIAS = re.compile(r"(?<![A-Za-z0-9_])[&*][A-Za-z0-9_]")
_MERGE = re.compile(r"<<\s*:")


def check_without_pyyaml(ledger_path, node_id):
    """Reject a ledger that cannot be re-checked without PyYAML (issue #463 B1).

    Shared by record_already_green and ledger_case_targets. Returns a
    rejection detail, or None when the target row has no exception field and
    the document has no construct this fallback cannot read: a column-0
    value continuation, an anchor/alias/merge, a broken flow or quote, tab
    indentation, a duplicate node id, or an unknown top-level key.
    """
    try:
        text = Path(ledger_path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        return f"{ledger_path}: the ledger cannot be re-checked without PyYAML: {error}"
    problems = []
    square = 0
    curly = 0
    ids = set()
    for number, line in enumerate(text.splitlines(), 1):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        leading = line[:len(line) - len(line.lstrip())]
        if "\t" in leading:
            problems.append(f"line {number}: tab indentation")
        if line[:1] not in (" ", "\t", "-", "#"):
            key = line.split(":", 1)[0].strip()
            if key not in TOP_LEVEL_KEYS:
                problems.append(f"line {number}: unsupported top-level line")
        if line.startswith("- id:"):
            value = line[len("- id:"):].strip()
            if value in ids:
                problems.append(f"line {number}: duplicate node id {value}")
            ids.add(value)
        scanned = _blank_yaml_scalars(line)
        if _MERGE.search(scanned) or _ALIAS.search(scanned):
            problems.append(f"line {number}: anchor, alias or merge")
        for ch in scanned:
            if ch == "[":
                square += 1
            elif ch == "]":
                square -= 1
            elif ch == "{":
                curly += 1
            elif ch == "}":
                curly -= 1
            if square < 0 or curly < 0:
                problems.append(f"line {number}: unbalanced flow collection")
                square = curly = 0
                break
    if square != 0 or curly != 0:
        problems.append("the document has an unclosed flow collection")
    if problems:
        return (f"{ledger_path}: the ledger cannot be re-checked without PyYAML: "
                + "; ".join(problems[:3]))
    blocks = _target_row_text(text, node_id)
    if len(blocks) != 1:
        return f"{node_id}: the ledger has {len(blocks)} rows with this id"
    if any(key in blocks[0] for key in (OUTSIDE, NOT_COUNTED, "carried")):
        return "the ledger cannot be re-checked without PyYAML"
    return None
