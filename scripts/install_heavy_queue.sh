#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Installs heavy-queue: the three modules in ~/.local/lib/heavy-queue/ and
# ~/.local/bin/heavy-queue as a link to the entry module (docs/design/heavy-queue.md).
# HEAVY_QUEUE_LIB and HEAVY_QUEUE_BIN change the two directories.
set -euo pipefail
unset CDPATH

src="$(cd "$(dirname "$0")" && pwd)"
lib="${HEAVY_QUEUE_LIB:-$HOME/.local/lib/heavy-queue}"
bin="${HEAVY_QUEUE_BIN:-$HOME/.local/bin}"
mkdir -p "$lib" "$bin"
# The link is resolved from $bin, so it must name the absolute directory.
lib="$(cd "$lib" && pwd)"
# Each file is replaced by a rename, so a run that starts meanwhile reads whole files.
for module in check_pr_queue_rules.py check_pr_queue_tickets.py check_pr_queue.py; do
  cp "$src/$module" "$lib/.$module.tmp"
  chmod 0755 "$lib/.$module.tmp"
  mv -f "$lib/.$module.tmp" "$lib/$module"
done
ln -sfn "$lib/check_pr_queue.py" "$bin/.heavy-queue.tmp"
mv -f "$bin/.heavy-queue.tmp" "$bin/heavy-queue"
echo "heavy-queue: $bin/heavy-queue -> $lib/check_pr_queue.py"
