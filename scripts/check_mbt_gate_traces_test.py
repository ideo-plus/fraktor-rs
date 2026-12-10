#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail-First tests of the trace-loading and negative-control rules of scripts/check_mbt_gate.py (#2306)."""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_mbt_gate as gate  # noqa: E402
from check_mbt_gate_scan import ReplayEntry  # noqa: E402
from check_mbt_gate_test import VALID_SAMPLE_MBT_RS, build_valid_repo, write_json, write_text  # noqa: E402
from check_mbt_gate_traces import BASELINE_CEILING, BASELINE_REL, check_trace_rules  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
SAMPLE_SOURCE = "crates/fraktor-actor/tests/sample_mbt_test.rs"


def run_trace_cli(root: Path) -> tuple[int, str]:
    stderr = io.StringIO()
    with contextlib.redirect_stderr(stderr), contextlib.redirect_stdout(io.StringIO()):
        rc = gate.main(["--root", str(root), "--trace-rules"])
    return rc, stderr.getvalue()


class TraceRulesOnSyntheticRepo(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        build_valid_repo(self.root)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def assert_trace_failure(self, code: str, path: str) -> None:
        rc, err = run_trace_cli(self.root)
        self.assertEqual(rc, 1, f"expected {code} to fail the trace rules; stderr={err}")
        self.assertIn(f"[{code}] {path}", err)
        full_err = io.StringIO()
        with contextlib.redirect_stderr(full_err):
            full_rc = gate.main(["--root", str(self.root)])
        self.assertEqual(full_rc, 1, f"the full gate must also fail on {code}")
        self.assertIn(f"[{code}] {path}", full_err.getvalue())

    def test_valid_repo_passes(self) -> None:
        rc, err = run_trace_cli(self.root)
        self.assertEqual(rc, 0, err)

    def test_added_mbt_file_that_reads_no_trace_fails(self) -> None:
        write_text(
            self.root,
            "crates/fraktor-actor/tests/handwritten_mbt_test.rs",
            "use fraktor_actor::ActorSystem;\n#[test]\nfn handwritten() { for s in 0..2 { assert_eq!(s, s); } }\n",
        )
        self.assert_trace_failure("MBT_FILE_WITHOUT_TRACE", "crates/fraktor-actor/tests/handwritten_mbt_test.rs")

    def test_replay_whose_source_drops_the_fixture_load_fails(self) -> None:
        write_text(self.root, SAMPLE_SOURCE, VALID_SAMPLE_MBT_RS.replace('include_str!("sample_traces.json")', "String::new()"))
        self.assert_trace_failure("TRACE_NOT_LOADED", "mbt-replays/sample.json")
        self.assert_trace_failure("MBT_FILE_WITHOUT_TRACE", SAMPLE_SOURCE)

    def test_fixture_named_only_in_a_comment_is_not_a_load(self) -> None:
        text = VALID_SAMPLE_MBT_RS.replace(
            'include_str!("sample_traces.json")', 'include_str!("other.json") /* include_str!("sample_traces.json") */'
        )
        write_text(self.root, SAMPLE_SOURCE, text)
        self.assert_trace_failure("TRACE_NOT_LOADED", "mbt-replays/sample.json")

    def test_replay_without_source_fails(self) -> None:
        data = json.loads((self.root / "mbt-replays/sample-mutants.json").read_text(encoding="utf-8"))
        del data["source"]
        write_json(self.root, "mbt-replays/sample-mutants.json", data)
        self.assert_trace_failure("TRACE_NOT_LOADED", "mbt-replays/sample-mutants.json")

    def test_quint_connect_replay_needs_quint_connect(self) -> None:
        data = json.loads((self.root / "mbt-replays/sample-mutants.json").read_text(encoding="utf-8"))
        for key in ("fixture", "generator"):
            del data[key]
        data["mode"] = "quint-connect"
        write_json(self.root, "mbt-replays/sample-mutants.json", data)
        write_text(self.root, SAMPLE_SOURCE, VALID_SAMPLE_MBT_RS.replace('include_str!("sample_traces.json")', "String::new()"))
        self.assert_trace_failure("TRACE_NOT_LOADED", "mbt-replays/sample-mutants.json")
        write_text(self.root, SAMPLE_SOURCE, "use quint_connect::{Driver, quint_run};\n" + VALID_SAMPLE_MBT_RS)
        rc, err = run_trace_cli(self.root)
        self.assertEqual(rc, 0, err)

    def test_removing_the_negative_control_fails(self) -> None:
        (self.root / "mbt-replays/sample-mutants.json").unlink()
        data = json.loads((self.root / "mbt-replays/sample.json").read_text(encoding="utf-8"))
        del data["negative_controls"]
        write_json(self.root, "mbt-replays/sample.json", data)
        self.assert_trace_failure("SPEC_WITHOUT_NEGATIVE_CONTROL", "crates/fraktor-actor/specs/sample.qnt")

    def test_relabelling_the_negative_control_positive_fails(self) -> None:
        data = json.loads((self.root / "mbt-replays/sample-mutants.json").read_text(encoding="utf-8"))
        data["role"] = "positive"
        write_json(self.root, "mbt-replays/sample-mutants.json", data)
        sample = json.loads((self.root / "mbt-replays/sample.json").read_text(encoding="utf-8"))
        del sample["negative_controls"]
        write_json(self.root, "mbt-replays/sample.json", sample)
        self.assert_trace_failure("SPEC_WITHOUT_NEGATIVE_CONTROL", "crates/fraktor-actor/specs/sample.qnt")

    def test_a_positive_naming_itself_as_its_negative_control_fails(self) -> None:
        (self.root / "mbt-replays/sample-mutants.json").unlink()
        data = json.loads((self.root / "mbt-replays/sample.json").read_text(encoding="utf-8"))
        data["negative_controls"] = ["sample"]
        write_json(self.root, "mbt-replays/sample.json", data)
        self.assert_trace_failure("SPEC_WITHOUT_NEGATIVE_CONTROL", "crates/fraktor-actor/specs/sample.qnt")

    def test_a_positive_naming_another_positive_as_its_negative_control_fails(self) -> None:
        data = json.loads((self.root / "mbt-replays/sample-mutants.json").read_text(encoding="utf-8"))
        data["role"] = "positive"
        data["negative_controls"] = ["sample"]
        write_json(self.root, "mbt-replays/sample-mutants.json", data)
        self.assert_trace_failure("SPEC_WITHOUT_NEGATIVE_CONTROL", "crates/fraktor-actor/specs/sample.qnt")

    def test_baseline_row_with_issue_accepts_only_that_violation(self) -> None:
        (self.root / "mbt-replays/sample-mutants.json").unlink()
        data = json.loads((self.root / "mbt-replays/sample.json").read_text(encoding="utf-8"))
        del data["negative_controls"]
        write_json(self.root, "mbt-replays/sample.json", data)
        row = {"code": "SPEC_WITHOUT_NEGATIVE_CONTROL", "path": "crates/fraktor-actor/specs/sample.qnt", "issue": "#2175", "reason": "r"}
        write_text(self.root, BASELINE_REL, json.dumps([row]))
        rc, err = run_trace_cli(self.root)
        self.assertEqual(rc, 0, err)
        write_text(self.root, "crates/fraktor-actor/tests/handwritten_mbt_test.rs", "#[test]\nfn handwritten() {}\n")
        self.assert_trace_failure("MBT_FILE_WITHOUT_TRACE", "crates/fraktor-actor/tests/handwritten_mbt_test.rs")

    def test_baseline_row_without_issue_fails(self) -> None:
        row = {"code": "SPEC_WITHOUT_NEGATIVE_CONTROL", "path": "crates/fraktor-actor/specs/sample.qnt", "reason": "r"}
        write_text(self.root, BASELINE_REL, json.dumps([row]))
        self.assert_trace_failure("INVALID_TRACE_BASELINE", BASELINE_REL)

    def test_baseline_cannot_take_a_new_issue_or_grow_past_its_ceiling(self) -> None:
        row = {"code": "MBT_FILE_WITHOUT_TRACE", "path": SAMPLE_SOURCE, "issue": "#9999", "reason": "new gap"}
        write_text(self.root, BASELINE_REL, json.dumps([row]))
        self.assert_trace_failure("INVALID_TRACE_BASELINE", BASELINE_REL)
        rows = [{**row, "issue": "#2175", "path": f"x/{index}.rs"} for index in range(BASELINE_CEILING + 1)]
        write_text(self.root, BASELINE_REL, json.dumps(rows))
        self.assert_trace_failure("INVALID_TRACE_BASELINE", BASELINE_REL)

    def test_stale_baseline_row_is_reported_without_failing(self) -> None:
        row = {"code": "MBT_FILE_WITHOUT_TRACE", "path": SAMPLE_SOURCE, "issue": "#2175", "reason": "fixed since"}
        write_text(self.root, BASELINE_REL, json.dumps([row]))
        rc, err = run_trace_cli(self.root)
        self.assertEqual(rc, 0, err)
        self.assertIn(f"[STALE_TRACE_BASELINE] MBT_FILE_WITHOUT_TRACE {SAMPLE_SOURCE}", err)


class TraceRulesOnThisRepository(unittest.TestCase):
    """The real registry holds no violation outside the baseline, and real regressions are caught."""

    def setUp(self) -> None:
        self.replays = gate.load_replays(ROOT, [])

    def test_repository_has_no_violation_outside_the_baseline(self) -> None:
        violations, _ = check_trace_rules(ROOT, self.replays)
        self.assertEqual([v.format() for v in violations], [])

    def test_dropping_a_real_negative_control_is_caught(self) -> None:
        replays = dict(self.replays)
        positive = replays["actor-system-close"]
        replays["actor-system-close"] = ReplayEntry(positive.replay_id, positive.path, {**positive.data, "negative_controls": []})
        del replays["actor-system-close-mutants"]
        violations, _ = check_trace_rules(ROOT, replays)
        self.assertIn("crates/fraktor-actor/specs/actor_system_close.qnt", [v.path for v in violations])

    def test_pointing_a_real_replay_at_an_unread_fixture_is_caught(self) -> None:
        replays = dict(self.replays)
        entry = replays["actor-system-close"]
        replays["actor-system-close"] = ReplayEntry(
            entry.replay_id, entry.path, {**entry.data, "fixture": "crates/fraktor-actor/tests/never_loaded_traces.json"}
        )
        violations, _ = check_trace_rules(ROOT, replays)
        self.assertIn(("TRACE_NOT_LOADED", "mbt-replays/actor-system-close.json"), [(v.code, v.path) for v in violations])


if __name__ == "__main__":
    unittest.main()
