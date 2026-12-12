#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise frontend cache invalidation through the installed CLI."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

EVIDENCE = Path(sys.argv[1]).resolve()
TOOLS = Path(__file__).resolve().parent
CACHE = Path(os.environ.get("FRAKTOR_QUINT_FRONTEND_DIR", "."))
CLI = Path(os.environ["MBT_CLI_REAL"])
VALID = "module leaf { pure val number: int = 1 }\n"
CHANGED = "module leaf { pure val number: int = 2 }\n"
INVALID = "module leaf { pure val number: int = false }\n"
BRIDGE = """module bridge {
  import leaf.* from "./leaf"
  pure val seen = number
}
"""
ENTRY = """module entry {
  import bridge.* from "./bridge"
  var value: int
  action init = value' = seen
  run probeTest = init.expect(value == 1)
}
"""


def call(name, spec, reuse=True, cache=None, match="probeTest"):
    folder = EVIDENCE / name
    folder.mkdir()
    options = os.environ.get("NODE_OPTIONS", "") + " " if reuse else ""
    env = {**os.environ, "FRAKTOR_PHASE_LOG": str(folder), "MBT_KEEP_ITF": "1",
           "NODE_OPTIONS": options + f"--require={TOOLS / 'observe.cjs'}"}
    if cache is not None:
        env["FRAKTOR_QUINT_FRONTEND_DIR"] = str(cache)
    argv = [str(CLI), "test", str(spec), "--seed", "0x19", "--match", f"^{match}$",
            "--max-samples", "1", "--out-itf", str(folder / "test_{seq}.itf.json"), "--verbosity", "0"]
    with (folder / "command.log").open("w") as stream:
        result = subprocess.run(argv, env=env, stdout=stream, stderr=subprocess.STDOUT)
    row, = [value for line in (folder / "node.jsonl").read_text().splitlines()
            if (value := json.loads(line))["event"] == "end"]
    assert not (row.get("traceError") or row.get("sourceError")), row
    assert row["exit"] == result.returncode
    outcomes[name] = row
    print(name, row["exit"], row["cache"], row["files"], flush=True)
    return row


def equal(left, right):
    for field in ("sources", "exit", "itf", "files", "states"):
        assert left[field] == right[field], (field, left, right)
    assert [(e["args"], e["code"], e["signal"]) for e in left["evaluator"]] == [
        (e["args"], e["code"], e["signal"]) for e in right["evaluator"]]


def assert_cli_rejects_bad_type(folder, reference, row, decision):
    equal(reference, row)
    assert row["cache"] == [decision] and row["exit"] == 1 and row["evaluator"] == []
    message = (EVIDENCE / folder / "command.log").read_text()
    assert "typechecking failed" in message and ("int" in message or "bool" in message), message


def anchor_snapshot(spec):
    for file in CACHE.glob("*.stage"):
        first, _, payload = file.read_bytes().partition(b"\n")
        try:
            header = json.loads(first)
        except (ValueError, UnicodeError):
            continue
        if any(item[0] == str(spec) for item in header["sources"]):
            return file, header, payload
    raise RuntimeError("No snapshot for the fixed entry")


def fixture():
    model = EVIDENCE / "fixtures" / "original"
    model.mkdir(parents=True)
    leaf = model / "leaf.qnt"
    bridge = model / "bridge.qnt"
    spec = model / "entry.qnt"
    leaf.write_text(VALID)
    bridge.write_text(BRIDGE)
    spec.write_text(ENTRY)
    return spec, bridge, leaf


def setup_failure():
    spec, _, leaf = fixture()
    assert "FRAKTOR_QUINT_FRONTEND_DIR" not in os.environ
    regular = call("01-regular", spec, False)
    fallback = call("02-setup-failed", spec)
    equal(regular, fallback)
    assert regular["exit"] == 0 and len(fallback["evaluator"]) == 1 and fallback["cache"] == []
    leaf.write_text(INVALID)
    invalid = call("03-invalid", spec)
    assert invalid["exit"] == 1 and not invalid["evaluator"] and not invalid["cache"]
    assert "typechecking failed" in (EVIDENCE / "03-invalid" / "command.log").read_text()


def check_concurrent_first_use():
    fresh = CACHE / "concurrent"
    fresh.mkdir(mode=0o700)
    source = Path.cwd() / "crates/fraktor-actor/specs/temporary_reply.qnt"
    with ThreadPoolExecutor(max_workers=4) as pool:
        jobs = [pool.submit(call, f"16-parallel-{i}", source, True, fresh, "watchReplyTest")
                for i in range(4)]
        calls = [job.result() for job in jobs]
    assert sum(row["cache"] == ["miss", "stored"] for row in calls) >= 2, calls
    assert max(row["startEpoch"] for row in calls) < min(
        row["startEpoch"] + row["wall_ns"] / 1e6 for row in calls)
    for row in calls:
        equal(calls[0], row)
        assert row["exit"] == 0 and len(row["evaluator"]) == 1 and row["files"] == 1
        assert row["cache"] in (["miss", "stored"], ["hit"])
    again = call("17-parallel-published", source, cache=fresh, match="watchReplyTest")
    equal(calls[0], again)
    assert again["cache"] == ["hit"] and len(list(fresh.glob("*.stage"))) == 1
    assert len(list(fresh.iterdir())) == 1, list(fresh.iterdir())


def main():
    spec, bridge, leaf = fixture()
    model = spec.parent
    assert os.environ.get("FRAKTOR_QUINT_FRONTEND_PRELOAD"), "No preload output reached this step"
    assert not list(CACHE.iterdir())
    regular = call("01-regular", spec, False)
    assert regular["exit"] == 0 and len(regular["evaluator"]) == regular["files"] == 1
    prime = call("02-prime", spec)
    assert prime["cache"] == ["miss", "stored"]
    equal(regular, prime)
    hit = call("03-hit", spec)
    equal(regular, hit)
    assert hit["cache"] == ["hit"]

    mutant = model.parent / "same-name"
    shutil.copytree(model, mutant)
    same_name = mutant / spec.name
    same_name.write_text(ENTRY.replace("value == 1", "value == 2"))
    control = call("04-regular-same-name", same_name, False)
    different = call("05-reuse-same-name", same_name)
    equal(control, different)
    assert different["cache"] == ["miss", "stored"] and different["exit"] == 1
    assert dict(regular["sources"])["entry/entry.qnt"] != dict(different["sources"])["entry/entry.qnt"]

    leaf.write_text(CHANGED)
    control = call("06-regular-transitive", spec, False)
    transitive = call("07-reuse-transitive", spec)
    assert transitive["cache"] == ["input-changed", "stored"] and transitive["exit"] == 1
    equal(control, transitive)
    original_sources = dict(regular["sources"])
    changed_sources = dict(transitive["sources"])
    assert original_sources.keys() == changed_sources.keys()
    assert [key for key in original_sources if original_sources[key] != changed_sources[key]] == ["entry/leaf.qnt"]
    assert transitive["itf"] != regular["itf"]
    leaf.write_text(VALID)
    restored = call("08-transitive-restored", spec)
    assert restored["cache"] == ["input-changed", "stored"]
    equal(regular, restored)

    file, header, payload = anchor_snapshot(spec)
    file.write_bytes(json.dumps(header).encode() + b"\n" + payload[:-1] + bytes([payload[-1] ^ 1]))
    leaf.write_text(INVALID)
    wrong = call("09-regular-bad-type", spec, False)
    corrupt = call("10-corrupt-bad-type", spec)
    assert_cli_rejects_bad_type("10-corrupt-bad-type", wrong, corrupt, "corrupt")

    leaf.write_text(VALID)
    repaired = call("11-rebuilt", spec)
    equal(regular, repaired)
    assert repaired["cache"] == ["corrupt", "stored"]
    file, header, payload = anchor_snapshot(spec)
    header["format"] += 1
    file.write_bytes(json.dumps(header).encode() + b"\n" + payload)
    leaf.write_text(INVALID)
    wrong_version = call("12-version-bad-type", spec)
    assert_cli_rejects_bad_type("12-version-bad-type", wrong, wrong_version, "version")
    leaf.write_text(VALID)
    rewrite = call("13-version-restored", spec)
    equal(regular, rewrite)
    assert rewrite["cache"] == ["version", "stored"]

    file, _, _ = anchor_snapshot(spec)
    file.unlink()
    file.mkdir()
    read_error = call("14-read-error-valid", spec)
    equal(regular, read_error)
    assert read_error["cache"] == ["unreadable", "store-failed"]
    leaf.write_text(INVALID)
    bad_read = call("14-read-error-invalid", spec)
    assert_cli_rejects_bad_type("14-read-error-invalid", wrong, bad_read, "unreadable")

    leaf.write_text(VALID)
    locked = CACHE / "no-writes"
    locked.mkdir(mode=0o700)
    locked.chmod(0o500)
    try:
        cannot_store = call("15-write-error-valid", spec, cache=locked)
        equal(regular, cannot_store)
        assert cannot_store["cache"] == ["miss", "store-failed"]
        assert not list(locked.iterdir())
    finally:
        locked.chmod(0o700)
    check_concurrent_first_use()
    assert spec.read_text() == ENTRY and bridge.read_text() == BRIDGE


outcomes = {}
if __name__ == "__main__":
    try:
        setup_failure() if "--setup-failure" in sys.argv[2:] else main()
    finally:
        (EVIDENCE / "outcomes.json").write_text(json.dumps(outcomes, indent=2) + "\n")
