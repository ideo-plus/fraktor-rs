#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/check_pekko_differences.py.

Usage:
    uv run --with pyyaml python3 scripts/check_pekko_differences_test.py
"""

from __future__ import annotations

import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from check_pekko_differences import main  # noqa: E402

HEADER = "| 区分 | 話題 | 原典の行（Pekko v2.0.0） | fraktor の今の振る舞い | issue | 戻す段・入る PR | 状態 |"
SEPARATOR = "|:---|:---|:---|:---|:---|:---|:---|"


def row(category: str, issue: str, topic: str = "topic", state: str = "open") -> str:
    return f"| {category} | {topic} | | | {issue} | | {state} |"


def differences(*rows: str) -> str:
    return "\n".join(["# 差の一覧", "", HEADER, SEPARATOR, *rows, ""])


def node(node_id: str, status: str, reason: str) -> str:
    return "\n".join(
        [
            f"- id: {node_id}",
            "  name: name",
            "  kind: test",
            f"  status: {status}",
            "  triage:",
            "    kind: pending",
            f"    reason: {reason}",
        ]
    )


def run_quietly(argv: list[str]) -> tuple[int, str, str]:
    stdout, stderr = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        code = main(argv)
    return code, stdout.getvalue(), stderr.getvalue()


class CheckPekkoDifferencesTest(unittest.TestCase):
    def test_flags_ported_nodes_that_reference_temporary_issues(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences(
                    row("一時的（原典どおりに戻す）", "#311", "sender"),
                    row("環境の違い（JVM 固有。写していないのではない）", "#340", "rlimit"),
                    row("原典に定めが無い（fraktor の公開 API の選び）", "#350", "strategy"),
                ),
                encoding="utf-8",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text(
                "\n".join(
                    [
                        "nodes:",
                        node("hash-ref-node", "green", "直すのは #311"),
                        node("issues-path-node", "green", "後続は https://github.com/ideo-plus/fraktor-rs/issues/311 である"),
                        node("unported-node", "unported", "直すのは #311"),
                        node("environment-node", "green", "記録は #340"),
                        node("unrelated-node", "green", "直すのは #999"),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            code, stdout, _ = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 1)
        self.assertIn("食い違い: 2 件", stdout)
        self.assertIn("issue #311（sender）: hash-ref-node", stdout)
        self.assertIn("issue #311（sender）: issues-path-node", stdout)
        self.assertNotIn("unported-node", stdout)
        self.assertNotIn("environment-node", stdout)
        self.assertNotIn("unrelated-node", stdout)

    def test_malformed_table_exits_2(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences("| 一時的（原典どおりに戻す） | topic | | #311 | answer | open |"),
                encoding="utf-8",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, _, stderr = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 2)
        self.assertIn("欄が 7 個でない", stderr)

    def test_references_next_to_japanese_text_are_found(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences(row("一時的（原典どおりに戻す）", "#311", "sender")), encoding="utf-8"
            )
            ledger = root / "nodes.yaml"
            ledger.write_text(
                "\n".join(
                    [
                        "nodes:",
                        node("japanese-node", "green", "直すのは#311"),
                        node("restore-node", "green", "復元は#311"),
                        node("longer-number-node", "green", "直すのは#3110"),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            code, stdout, _ = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 1)
        self.assertIn("食い違い: 2 件", stdout)
        self.assertIn(": japanese-node", stdout)
        self.assertIn(": restore-node", stdout)
        self.assertNotIn("longer-number-node", stdout)

    def test_matches_quoted_and_indented_ids_and_comment_references(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences(row("一時的（原典どおりに戻す）", "#311", "sender")), encoding="utf-8"
            )
            ledger = root / "nodes.yaml"
            ledger.write_text(
                "\n".join(
                    [
                        "nodes:",
                        '  - id: "quoted-node"',
                        "    status: green",
                        '    reason: "x"',
                        "    # 復元は #311",
                        "  - id: inline-node  # 行内のコメント",
                        "    status: green",
                        '    reason: "x"',
                        "    # 直すのは #311",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            code, stdout, _ = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 1)
        self.assertIn("食い違い: 2 件", stdout)
        self.assertIn(": quoted-node", stdout)
        self.assertIn(": inline-node", stdout)

    def test_escaped_pipe_stays_in_one_cell(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences("| 一時的（原典どおりに戻す） | 話題 \\| その2 | | | #311 | | open |"),
                encoding="utf-8",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text(
                "\n".join(["nodes:", node("pipe-node", "green", "復元は issues/311")]) + "\n",
                encoding="utf-8",
            )

            code, stdout, _ = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 1)
        self.assertIn("食い違い: 1 件", stdout)
        self.assertIn(": pipe-node", stdout)

    def test_ported_node_referencing_closed_temporary_issue_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences(
                    row("一時的（原典どおりに戻す）", "#356", "timer guard", state="closed（#385）"),
                    row("一時的（原典どおりに戻す）", "#357", "terminate", state="closed"),
                ),
                encoding="utf-8",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text(
                "\n".join(
                    [
                        "nodes:",
                        node("restored-node", "green", "直すのは #356"),
                        node("restored-plain-node", "green", "直すのは #357"),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            code, stdout, _ = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 0)
        self.assertIn("食い違い: 0 件", stdout)
        self.assertNotIn("restored-node", stdout)
        self.assertNotIn("restored-plain-node", stdout)

    def test_ported_node_referencing_open_temporary_issue_still_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences(
                    row("一時的（原典どおりに戻す）", "#311", "sender", state="open"),
                ),
                encoding="utf-8",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text(
                "\n".join(
                    [
                        "nodes:",
                        node("open-node", "green", "直すのは #311"),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            code, stdout, _ = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 1)
        self.assertIn("食い違い: 1 件", stdout)
        self.assertIn("issue #311（sender）: open-node", stdout)

    def test_temporary_count_excludes_closed_rows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences(
                    row("一時的（原典どおりに戻す）", "#311", "sender", state="open"),
                    row("一時的（原典どおりに戻す）", "#333", "order", state="open"),
                    row("一時的（原典どおりに戻す）", "#356", "timer guard", state="closed（#385）"),
                    row("一時的（原典どおりに戻す）", "#357", "terminate", state="closed"),
                ),
                encoding="utf-8",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, stdout, _ = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 0)
        self.assertIn("の一時的なずれ: 2 件", stdout)

    def test_non_temporary_rows_with_dash_state_are_not_counted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences(
                    row("一時的（原典どおりに戻す）", "#311", "sender", state="open"),
                    row("環境の違い（JVM 固有。写していないのではない）", "#340", "rlimit", state="—"),
                    row("原典に定めが無い（fraktor の公開 API の選び）", "#350", "strategy", state="—"),
                ),
                encoding="utf-8",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text(
                "\n".join(
                    [
                        "nodes:",
                        node("environment-node", "green", "記録は #340"),
                        node("unspecified-node", "green", "記録は #350"),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            code, stdout, _ = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 0)
        self.assertIn("の一時的なずれ: 1 件", stdout)
        self.assertIn("食い違い: 0 件", stdout)

    def test_duplicate_open_temporary_entry_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences(
                    row("一時的（原典どおりに戻す）", "#311", "sender", state="open"),
                    row("一時的（原典どおりに戻す）", "#311", "sender", state="open"),
                ),
                encoding="utf-8",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, _, stderr = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 2)
        self.assertIn("#311", stderr)
        self.assertIn("closed（#PR）", stderr)

    def test_invalid_temporary_state_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences(row("一時的（原典どおりに戻す）", "#311", "sender", state="resolved")),
                encoding="utf-8",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes: []\n", encoding="utf-8")

            code, _, stderr = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 2)
        self.assertIn("open", stderr)
        self.assertIn("closed（#PR）", stderr)

    def test_conflict_output_includes_actionable_hint(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            table = root / "differences.md"
            table.write_text(
                differences(row("一時的（原典どおりに戻す）", "#311", "sender", state="open")),
                encoding="utf-8",
            )
            ledger = root / "nodes.yaml"
            ledger.write_text("nodes:\n" + node("conflict-node", "green", "直すのは #311") + "\n", encoding="utf-8")

            code, stdout, _ = run_quietly(["--differences", str(table), "--ledger", str(ledger)])

        self.assertEqual(code, 1)
        self.assertIn("hint:", stdout)
        self.assertIn("closed（#PR）", stdout)


if __name__ == "__main__":
    unittest.main()
