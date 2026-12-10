# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-stream-kernel/specs/concat_interleave_orelse.qnt` (#1891).

Stage 5B-1 implements `Concat` and `Interleave`. The `OrElse` runs
(`orElsePrimaryCancelsSecondaryTest`, `orElseEmptyPrimarySwitchesToSecondaryTest`,
`orElsePrimaryFailFailsStageTest`, `bugOrElseKeepsSecondaryOpenTest`,
`bugOrElseFallsBackOnErrorTest`) stay out of the fixture until stage 5B-2 (#1891).
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-stream-kernel/specs/concat_interleave_orelse.qnt",
    out="crates/fraktor-stream-kernel/tests/concat_interleave_orelse_traces.json",
    runs=(
        "concatSequentialSwitchTest",
        "concatAndInterleaveUpstreamFailTest",
        "interleaveSegmentSwitchAndFinishTest",
        "interleaveUpstreamFailTest",
    ),
    fields=(
        "activeIdx",
        "segCount",
        "in0Closed",
        "in1Closed",
        "stageState",
    ),
    mutants=(
        Mutant(
            name="bug_runs",
            edits=(),
            runs=(
                "bugConcatPullsSecondEarlyTest",
                "bugInterleaveForgetsCounterResetTest",
            ),
        ),
        Mutant(
            name="never_switch_segment",
            edits=(("    val switching = nextCount == segSize\n", "    val switching = false\n"),),
            runs=("interleaveSegmentSwitchAndFinishTest",),
        ),
    ),
    project=project,
)
