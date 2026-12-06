#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Write the manifest of the specs a PR changes, to check them with their full budget (#1463).

The PR Quint Verify checks each spec with `max_steps` and `timeout_sec`. A spec
that deadlocks only past that depth, or that runs past `full_timeout_sec`, was
seen only by the weekly full run, after the merge (#1462, #1476). This script
picks the specs whose registration is new or differs from the base, and the
specs whose `.qnt`, or a `.qnt` they import with `from`, the PR changes. The
quint-verify action runs the manifest with `mode: full`.

It runs on a GitHub-hosted runner, so that a PR that changes no spec takes no
self-hosted runner. The GitHub output gives the number of specs and a timeout
of four minutes per spec.
"""

from __future__ import annotations

import argparse
import json
import posixpath
import re
import subprocess
import sys
from pathlib import Path, PurePosixPath

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mbt_registry  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
MINUTES_PER_SPEC = 4
IMPORT_FROM = re.compile(r'^\s*(?:import|export)\s+[^\n]*?\bfrom\s+"([^"]+)"', re.MULTILINE)
COMMENT = re.compile(r"//[^\n]*|/\*.*?\*/", re.DOTALL)


def imported(spec: str, text: str) -> set[str]:
    """The `.qnt` files that `spec` imports with `from "<path>"`, relative to the repository."""
    folder = PurePosixPath(spec).parent
    found = set()
    for target in IMPORT_FROM.findall(COMMENT.sub("", text)):
        path = posixpath.normpath(str(folder / target))
        found.add(path if path.endswith(".qnt") else path + ".qnt")
    return found


def affected(specs: list[str], changed: set[str], read) -> set[str]:
    """The specs that are changed or import, directly or not, a changed `.qnt`."""
    imports = {spec: imported(spec, read(spec) or "") for spec in specs}
    hit = {spec for spec in specs if spec in changed}
    while True:
        more = {spec for spec in specs if spec not in hit and imports[spec] & (changed | hit)}
        if not more:
            return hit
        hit |= more


def select(base: list[dict], head: list[dict], changed: set[str], read) -> list[dict]:
    previous = {entry["spec"]: entry for entry in base}
    reach = affected([entry["spec"] for entry in head], changed, read)
    return [entry for entry in head if previous.get(entry["spec"]) != entry or entry["spec"] in reach]


def changed_files(root: Path, base: str) -> set[str]:
    listed = subprocess.run(["git", "-C", str(root), "diff", "--no-renames", "--name-only", "-z", base, "HEAD"],
                            check=True, capture_output=True, text=True).stdout
    return {path for path in listed.split("\0") if path}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--base", required=True, help="commit of the base branch")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--github-output", type=Path)
    args = parser.parse_args(argv)
    base = mbt_registry.load_quint(mbt_registry.GitTree(args.root, args.base))["specs"]
    tree = mbt_registry.WorkTree(args.root)
    specs = select(base, mbt_registry.load_quint(tree)["specs"], changed_files(args.root, args.base), tree.read)
    args.output.write_text(json.dumps({"specs": specs}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    for entry in specs:
        print(f"full 枠で検査する: {entry['spec']}（{entry.get('full_max_steps', entry['max_steps'])} 段、"
              f"{entry.get('full_timeout_sec', entry.get('timeout_sec', 60))} 秒）")
    print(f"full 枠で検査する本: {len(specs)}")
    if args.github_output:
        with args.github_output.open("a", encoding="utf-8") as output:
            output.write(f"count={len(specs)}\n")
            output.write(f"minutes={max(1, len(specs)) * MINUTES_PER_SPEC + 5}\n")
            output.write(f"manifest={json.dumps({'specs': specs}, ensure_ascii=False)}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
