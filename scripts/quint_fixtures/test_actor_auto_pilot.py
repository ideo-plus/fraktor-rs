"""The fixture of crates/fraktor-testkit/specs/test_actor_auto_pilot.qnt (#1548)."""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(_field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-testkit/specs/test_actor_auto_pilot.qnt",
    out="crates/fraktor-testkit/tests/test_actor_auto_pilot_traces.json",
    runs=(
        "haveAnAutoPilotTest",
        "replaceAutoPilotTest",
        "pilotRunsBeforeIgnoreFilterTest",
        "pilotSelfSendReentrancyTest",
        "stopProbeDropsActivePilotTest",
    ),
    fields=(
        "running",
        "pilotKind",
        "queued",
        "forwardedA",
        "forwardedB",
        "installedPilots",
        "droppedPilots",
    ),
    project=project,
    mutants=(
        # Negative control 1: pilot continues running after returning NoAutoPilot.
        Mutant(
            "continues_after_no_auto_pilot",
            (
                (
                    "    pilotKind' = PILOT_NONE,\n"
                    "    droppedPilots' = droppedPilots + 1,",
                    "    pilotKind' = pilotKind,\n"
                    "    droppedPilots' = droppedPilots,",
                ),
            ),
            runs=("haveAnAutoPilotTest",),
        ),
        # Negative control 2: active pilot suppresses queueing of the handled message.
        Mutant(
            "pilot_suppresses_queue",
            (
                (
                    "      queued' = if (ignored) queued else queued.append(payload),",
                    "      queued' = if (ignored or pilotKind != PILOT_NONE) queued else queued.append(payload),",
                ),
            ),
            runs=("haveAnAutoPilotTest", "pilotRunsBeforeIgnoreFilterTest"),
        ),
        # Negative control 3: replacing a pilot keeps the old pilot instead of installing the new one.
        Mutant(
            "replace_keeps_old_pilot",
            (
                (
                    "      pilotKind' = kind,",
                    "      pilotKind' = if (hadPilot) pilotKind else kind,",
                ),
            ),
            runs=("replaceAutoPilotTest",),
        ),
    ),
)
