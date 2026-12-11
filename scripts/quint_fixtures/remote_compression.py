# SPDX-License-Identifier: Apache-2.0
"""Fixture for `crates/fraktor-remote-kernel/specs/remote_compression.qnt` (#2404).

`dictionaryRoundTripTest` and `bucketBoundsTest` have no actions; `compression_table_spec.rs`
and the domain tests cover them.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant, project_stream_value

FIXTURE = Fixture(
    spec="crates/fraktor-remote-kernel/specs/remote_compression.qnt",
    out="crates/fraktor-remote-kernel/tests/remote_compression_traces.json",
    runs=(
        "advertiseAndReadNewTableTest",
        "retainedTablesAndWrapTest",
        "advertisementRetryTest",
        "installSnapshotTest",
        "newPeerClearsTablesTest",
    ),
    fields=("compression",),
    mutants=(
        Mutant(
            name="keep_fourth_table",
            edits=(("confirmWith(version, retain, true)", "confirmWith(version, retain + 1, true)"),),
            runs=("retainedTablesAndWrapTest",),
        ),
        Mutant(
            name="skip_wrap",
            edits=(("confirmWith(version, retain, true)", "confirmWith(version, retain, false)"),),
            runs=("retainedTablesAndWrapTest",),
        ),
        Mutant(
            name="decode_without_promoting",
            edits=(("readWith(query, true, true, true)", "readWith(query, true, true, false)"),),
            runs=("advertiseAndReadNewTableTest",),
        ),
        Mutant(
            name="decode_old_uid",
            edits=(("readWith(query, true, true, true)", "readWith(query, false, true, true)"),),
            runs=("newPeerClearsTablesTest",),
        ),
        Mutant(
            name="mix_version_and_dictionary",
            edits=(("writeWith(symbol, true)", "writeWith(symbol, false)"),),
            runs=("installSnapshotTest",),
        ),
    ),
    project=project_stream_value,
)
