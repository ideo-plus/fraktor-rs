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


def _check_not_counted(not_counted, main_names, prefix, errors):
    """Validate tests_not_counted entries; return the deducted names."""
    deducted = []
    seen = set()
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
        elif not re.search(r"(#\d+|docs/|§|設計|決定)", reason):
            errors.append(prefix + f"{label}.reason must reference an issue or a decision record")
        elif kind == "split" and not ("::" in reason or any(
                other != name and other.split("::")[-1] in reason for other in main_names)):
            errors.append(prefix + f"{label}.reason for kind split must name the original "
                                   "case and the representative function counted in the main file")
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
    cases, accounted = parse_scala_cases(original_path)
    if cases is None or not accounted:
        errors.append(prefix + f"original source {node_id} uses a grammar that "
                               "cannot be fully accounted for")
        return None
    return cases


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
    if parsed_case in ctx["seen_cases"]:
        errors.append(prefix + f"{label} duplicates the case {case}")
    ctx["seen_cases"].add(parsed_case)
    if (file, test) in ctx["seen_functions"]:
        errors.append(prefix + f"{label} duplicates the function {test} in {file}")
    ctx["seen_functions"].add((file, test))
    if file == ctx["test_file"]:
        errors.append(prefix + f"{label}.file {file} is the main test file; "
                               "cases outside the main test file must live elsewhere")
        return None
    file_path = ctx["repo_root"] / file
    crate_src = ctx["crate_src"]
    if crate_src is None or not str(file_path.resolve()).startswith(
            str(crate_src.resolve()) + "/") or not file.endswith("_test.rs"):
        errors.append(prefix + f"{label}.file {file} is not a *_test.rs under the crate src")
        return None
    if not file_path.is_file():
        errors.append(prefix + f"{label}.file {file} does not exist")
        return None
    module_paths = ctx["module_map"].get(str(file_path.resolve()), [])
    if len(module_paths) != 1:
        errors.append(prefix + f"{label}.file {file} is not reached by exactly one "
                               "module path from the crate entry point")
    matches = [t for t in (parse_rust_tests(file_path) or []) if t.name == test]
    if len(matches) != 1:
        errors.append(prefix + f"{label}.test {test} does not match exactly one "
                               f"test function in {file}")
        return None
    attributed = case_from_comments(matches[0].comments)
    if attributed != parsed_case:
        errors.append(prefix + f"{label} case {case} does not match the comment "
                               f"before {test} in {file} (found {attributed})")
    if ctx["original_cases"] is not None:
        if canonical_case(parsed_case, ctx["original_cases"]) not in ctx["original_cases"]:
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
           "crate_src": crate_src, "original_cases": original_cases,
           "module_map": build_module_map(crate_src) if crate_src is not None else {},
           "seen_cases": set(), "seen_functions": set()}
    entries = []
    for index, entry in enumerate(outside):
        ctx["label"] = f"rust.{OUTSIDE}[{index}]"
        parsed = _check_outside_entry(entry, ctx, errors)
        if parsed is not None:
            entries.append(parsed)
    return entries, original_cases


def _check_carried(cases, test_file, repo_root, prefix, errors):
    """Return (external carried count, carried case names)."""
    carried = cases.get("carried")
    if carried is not None and not isinstance(carried, list):
        errors.append(prefix + "cases.carried must be an array")
        return 0, []
    external = 0
    names = []
    for index, entry in enumerate(carried or []):
        if not isinstance(entry, dict):
            continue
        name = entry.get("name")
        if isinstance(name, str) and name.strip():
            names.append(name.strip())
        rust_test = entry.get("rust_test")
        if rust_test == test_file:
            continue
        if isinstance(rust_test, str) and (repo_root / rust_test).is_file():
            external += 1
        else:
            errors.append(prefix + f"cases.carried[{index}].rust_test {rust_test} "
                                   "does not name an existing file")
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
        attributed = case_from_comments(test.comments)
        if attributed is None:
            errors.append(prefix + f"the case of main test {test.name} cannot be "
                                   "determined from its preceding comment")
        elif canonical_case(attributed, original_cases) in outside_canon:
            errors.append(prefix + f"case {attributed[0]}: {attributed[1]} is counted in "
                                   "the main file and in rust." + OUTSIDE)


def _check_counts(node, cases, computed, original_cases, prefix, errors,
                  carried_count=0, candidate=False):
    """Check the recorded counts against the computed ported count."""
    total, ported, passing = cases.get("total"), cases.get("ported"), cases.get("passing")
    for key, value in (("total", total), ("ported", ported), ("passing", passing)):
        if value is not None and not _is_int(value):
            errors.append(prefix + f"cases.{key} must be an integer or null, got {value!r}")
    if candidate:
        ported = passing = None
    if _is_int(ported) and ported != computed:
        errors.append(prefix + f"cases.ported is {ported} but the ledger equation gives {computed}")
    if _is_int(ported) and _is_int(total) and ported > total:
        errors.append(prefix + f"cases.ported {ported} exceeds cases.total {total}")
    if _is_int(passing) and _is_int(ported) and passing > ported:
        errors.append(prefix + f"cases.passing {passing} exceeds cases.ported {ported}")
    if any(_is_int(v) and v < 0 for v in (total, ported, passing)):
        errors.append(prefix + "cases counts must not be negative")
    if original_cases is not None and _is_int(total) and total != len(original_cases):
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
    outside, not_counted = rust.get(OUTSIDE), rust.get(NOT_COUNTED)
    if OUTSIDE in rust and not isinstance(outside, list):
        errors.append(prefix + f"rust.{OUTSIDE} must be an array, got {outside!r}")
        outside = None
    if NOT_COUNTED in rust and not isinstance(not_counted, list):
        errors.append(prefix + f"rust.{NOT_COUNTED} must be an array, got {not_counted!r}")
        not_counted = None
    test_file = rust.get("test_file")
    if not isinstance(test_file, str) or not test_file:
        if outside:
            errors.append(prefix + f"rust.{OUTSIDE} is registered without a main test_file")
        if not_counted:
            errors.append(prefix + f"rust.{NOT_COUNTED} is registered without a main test_file")
        return errors
    main_path = repo_root / test_file
    main_tests = parse_rust_tests(main_path) if main_path.is_file() else None
    if main_tests is None:
        # Without exception fields there is nothing file-based to verify
        # (callers with synthetic ledgers keep their legacy behaviour).
        # With exception fields the files are the evidence, so a missing
        # main file is a violation.
        carried_raw = cases.get("carried")
        if outside or not_counted or completion or (isinstance(carried_raw, list) and carried_raw):
            errors.append(prefix + f"main test file {test_file} is missing or unreadable")
        return errors
    deducted = _check_not_counted(not_counted, [t.name for t in main_tests], prefix, errors)
    outside_entries, original_cases = [], None
    if outside:
        env = {"test_file": test_file, "repo_root": repo_root, "pekko_root": pekko_root,
               "source_verified": source_verified, "prefix": prefix, "errors": errors}
        outside_entries, original_cases = _check_outside(node, outside, env)
    carried_external, carried_names = _check_carried(cases, test_file, repo_root, prefix, errors)
    if outside:
        data = {"cases": cases, "outside_entries": outside_entries,
                "carried_names": carried_names, "main_tests": main_tests,
                "deducted": deducted, "original_cases": original_cases}
        _check_overlaps(data, prefix, errors)
    if completion:
        import mixed_completion
        errors.extend(mixed_completion.category_overlap_errors(cases, prefix))
        if not outside:
            _total, original_cases = mixed_completion.original_case_total(
                node.get("id"), pekko_root, source_verified, prefix, errors)
        for kind in ("excluded", "not_built"):
            _names, valid = _approved_names(cases.get(kind), kind)
            if not valid:
                errors.append(prefix + f"cases.{kind} has an unapproved or duplicate record")
    computed = len(main_tests) - len(deducted) + (len(outside) if outside else 0) + carried_external
    _check_counts(node, cases, computed, original_cases, prefix, errors,
                  carried_count=len(carried_names),
                  candidate=completion and node.get("status") != "green")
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
