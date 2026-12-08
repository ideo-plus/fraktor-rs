"""The fixture of crates/fraktor-actor-typed/specs/actor_context_log_real_system.qnt (#2037).

Integers as numbers, and each published entry as `[level, logger, marker, hasCause]`.
"""

from __future__ import annotations

from quint_fixtures import Fixture, Mutant


def project(field: str, value: object) -> object:
    if isinstance(value, dict) and "#bigint" in value:
        return int(value["#bigint"])
    if isinstance(value, dict) and set(value) == {"level", "logger", "marker", "hasCause"}:
        return [
            project(field, value["level"]),
            value["logger"],
            value["marker"],
            value["hasCause"],
        ]
    if isinstance(value, list):
        return [project(field, item) for item in value]
    return value


FIXTURE = Fixture(
    spec="crates/fraktor-actor-typed/specs/actor_context_log_real_system.qnt",
    out="crates/fraktor-testkit-typed/tests/typed/actor_context_log_real_system_traces.json",
    runs=(
        "defaultInfoAndFilterTest",
        "setLoggerNamePersistsAcrossMessagesAndPostStopTest",
        "traceNotPublishedTest",
    ),
    fields=("streamLevel", "hasCustomLogger", "customLogger", "published", "alive"),
    project=project,
    mutants=(
        # The #2037 bug itself: real-system context.log() is a NoopActorLogger.
        Mutant(
            "noop_logger",
            (
                (
                    "lvl >= Error and lvl <= Debug and lvl <= currentStreamLevel",
                    "false",
                ),
            ),
            runs=(
                "defaultInfoAndFilterTest",
                "setLoggerNamePersistsAcrossMessagesAndPostStopTest",
            ),
        ),
        # set_logger_name discards the name (the pre-fix empty stub).
        Mutant(
            "ignores_set_logger_name",
            (
                ("hasCustomLogger' = true,\n    customLogger' = name,", "hasCustomLogger' = hasCustomLogger,\n    customLogger' = customLogger,"),
            ),
            runs=("setLoggerNamePersistsAcrossMessagesAndPostStopTest",),
        ),
        # Logger publishes without consulting EventStream::logging_filter().
        Mutant(
            "ignores_stream_level",
            (
                (
                    "lvl >= Error and lvl <= Debug and lvl <= currentStreamLevel",
                    "lvl >= Error and lvl <= Debug",
                ),
            ),
            runs=("defaultInfoAndFilterTest",),
        ),
    ),
)
