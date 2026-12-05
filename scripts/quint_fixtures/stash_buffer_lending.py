"""The fixture of crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt (#1312)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def number(value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


def project(field: str, value: object) -> object:
    if field == "entries":
        return [number(entry["id"]) for entry in value]
    if isinstance(value, list):
        return [number(item) for item in value]
    return number(value)


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt",
    out="crates/fraktor-testkit-typed/tests/typed/stash_buffer_lending_traces.json",
    runs=(
        "takeLentHeadTest",
        "lendAgainTest",
        "nestedReadsTest",
        "clearWhileLentTest",
        "takeHeadWhileLaterLentTest",
    ),
    fields=("entries", "loans", "delivered", "failures"),
    project=project,
    mutants=(
        # Taking a lent head removes it before it fails, so the message is
        # dropped when its read returns.
        Mutant(
            "takes_the_lent_head",
            (
                (
                    "    if (entries[0].lent) all {\n      entries' = entries,",
                    "    if (entries[0].lent) all {\n      entries' = entries.slice(1, entries.length()),",
                ),
            ),
            runs=("takeLentHeadTest",),
        ),
        # A read that does not mark the message lent, so the same message can
        # be read twice at once.
        Mutant(
            "reads_without_marking",
            (
                (
                    "      entries' = withLent(entries, entries[position].id, true),",
                    "      entries' = entries,",
                ),
            ),
            runs=("lendAgainTest",),
        ),
        # Taking a lent head delivers it while the read still holds it.
        Mutant(
            "delivers_the_lent_head",
            (
                (
                    "    if (entries[0].lent) all {\n      entries' = entries,\n      delivered' = delivered,\n      failures' = failures + 1,",
                    "    if (entries[0].lent) all {\n      entries' = entries.slice(1, entries.length()),\n"
                    "      delivered' = delivered.append(entries[0].id),\n      failures' = failures,",
                ),
            ),
            runs=("takeLentHeadTest",),
        ),
    ),
)
