#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# The one entry to the heavy Lean work of tools/lean (#1697).
#
#   build.sh lake <args>            lake in tools/lean, e.g. `build.sh lake build RoundUp`
#   build.sh charon <args>          .aeneas/charon (or $AENEAS_DIR/charon) in the current directory
#   build.sh aeneas <args>          .aeneas/aeneas (or $AENEAS_DIR/aeneas) in the current directory
#   build.sh run <command> <args>   any other heavy command, e.g. `build.sh run python3 syn-check/mutants.py`
#   build.sh single-file <file>     `lake env lean <file>` outside the queue (the exception below)
#   build.sh in-ticket              exits 0 inside a heavy-queue ticket or on GitHub Actions, else 1
#
# lake, charon, aeneas and run go through `heavy-queue run --` (the machine-wide queue,
# j5ik2o/heavy-queue); inside a ticket, or on GitHub Actions, they run as they are. LEAN_NUM_THREADS
# defaults to 4.
#
# single-file is the exception for checking one proof file without a build: it runs at most one
# per worktree, only while the five-minute load average is below 35 and no `heavy-queue run
# --exclusive` measurement runs, and prints the time and the peak memory. When that takes over 2 minutes or 4 GB, use `build.sh lake build` from then on.
#
# HeavyQueueGuard.lean and lakefile.lean stop Lean that does not come through here.
set -euo pipefail
unset CDPATH

lean_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
self="$lean_dir/scripts/build.sh"
max_load=35
export LEAN_NUM_THREADS="${LEAN_NUM_THREADS:-4}"

usage() {
  sed -n '3,10p' "$self" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

# heavy-queue's ticket for this process: it sets HEAVY_QUEUE_HELD and removes the ticket and
# its .started marker when the command ends.
in_ticket() {
  [ "${GITHUB_ACTIONS:-}" = true ] && return 0
  local ticket="${HEAVY_QUEUE_HELD:-}"
  [ -n "$ticket" ] && [ -f "$ticket" ] && [ -f "$ticket.started" ]
}

heavy_queue() {
  if command -v heavy-queue >/dev/null 2>&1; then
    command -v heavy-queue
  elif [ -x "$HOME/.local/bin/heavy-queue" ]; then
    echo "$HOME/.local/bin/heavy-queue"
  else
    echo "error: heavy-queue がありません。j5ik2o/heavy-queue から入れてください（#1697）" >&2
    exit 2
  fi
}

# Run "$@" inside a ticket: as it is when already inside one, else through heavy-queue.
queued() {
  if in_ticket; then
    exec "$@"
  fi
  exec "$(heavy_queue)" run -- "$@"
}

five_minute_load() {
  local loads
  # macOS: "{ 1.0 2.0 3.0 }"; Linux has no vm.loadavg and reads /proc/loadavg.
  if loads="$(sysctl -n vm.loadavg 2>/dev/null)" && [ -n "$loads" ]; then
    echo "$loads" | tr -d '{}' | awk '{print $2}'
  else
    awk '{print $2}' /proc/loadavg
  fi
}

# Hold the worktree's single-file lock (an flock, released by the kernel when the run ends, so a
# stopped run leaves nothing to reclaim) and run `build.sh _single-file-locked <file>` under it.
single_file() {
  [ $# -eq 1 ] || { echo "error: single-file はファイル1つだけを取ります（#1697）" >&2; exit 2; }
  [ -f "$1" ] || { echo "error: $1 がありません" >&2; exit 2; }
  local lock="$lean_dir/.lake/single-file.lock" status=0
  mkdir -p "$lean_dir/.lake"
  python3 - "$lock" "$self" _single-file-locked "$1" <<'PY' || status=$?
import fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT, 0o644)
try:
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    sys.exit(75)
os.ftruncate(fd, 0)
os.write(fd, str(os.getpid()).encode())
os.set_inheritable(fd, True)
os.execvp("bash", ["bash", *sys.argv[2:]])
PY
  if [ "$status" -eq 75 ]; then
    echo "error: この作業ツリーの single-file は pid $(cat "$lock") が流しています。同時に1本までです（#1697）" >&2
    exit 1
  fi
  exit "$status"
}

# The pid of a running `heavy-queue run --exclusive` (a measurement), read from the tickets that
# `heavy-queue status` lists: the same queue directory, a ticket marked exclusive and started.
running_exclusive() {
  python3 - <<'PY'
import json, os, pathlib
queue = os.environ.get("HEAVY_QUEUE_DIR") or os.environ.get("FRAKTOR_CHECK_PR_QUEUE_DIR") \
    or os.path.expanduser("~/.cache/fraktor-rs/check-pr-queue")
for ticket in sorted(pathlib.Path(queue).glob("*.ticket")):
    try:
        record = json.loads(ticket.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        continue
    if isinstance(record, dict) and record.get("exclusive") and ticket.with_name(ticket.name + ".started").exists():
        print(record.get("pid", "?"))
        break
PY
}

single_file_locked() {
  local file="$1" load status=0 exclusive
  exclusive="$(running_exclusive)"
  if [ -n "$exclusive" ]; then
    echo "error: heavy-queue の --exclusive の札（pid $exclusive、独占の計測）が実行中です。single-file は流しません。heavy-queue status で終わるのを確かめてから流し直すか、$self lake build … で並んでください（#1697）" >&2
    exit 1
  fi
  load="$(five_minute_load)"
  if awk -v l="$load" -v m="$max_load" 'BEGIN { exit !(l >= m) }'; then
    echo "error: 5分の load average が $load で、$max_load 以上です。single-file は流しません。空くのを待つか、$self lake build … で heavy-queue に並んでください（#1697）" >&2
    exit 1
  fi
  export FRAKTOR_LEAN_SINGLE_FILE="$lean_dir/.lake/single-file.lock"
  echo "single-file: 5分の load average $load（$max_load 未満）。$file を heavy-queue の外で流します" >&2
  if [ -x /usr/bin/time ] && [ "$(uname)" = Darwin ]; then
    /usr/bin/time -l lake env lean "$file" || status=$?
  elif [ -x /usr/bin/time ]; then
    /usr/bin/time -v lake env lean "$file" || status=$?
  else
    echo "single-file: /usr/bin/time が無いので、時間と最大メモリは測れません" >&2
    lake env lean "$file" || status=$?
  fi
  echo "single-file: 2分か 4GB（上の時間と最大メモリ）を超えたら、次からは $self lake build … を使ってください" >&2
  exit "$status"
}

[ $# -ge 1 ] || usage
command="$1"
shift
case "$command" in
  lake)
    cd "$lean_dir"
    queued lake "$@"
    ;;
  charon | aeneas)
    queued "${AENEAS_DIR:-$lean_dir/.aeneas}/$command" "$@"
    ;;
  run)
    [ $# -ge 1 ] || usage
    queued "$@"
    ;;
  in-ticket)
    in_ticket
    ;;
  _single-file-locked)
    cd "$lean_dir"
    single_file_locked "$1"
    ;;
  single-file)
    file="${1:-}"
    # Resolve the file before moving to tools/lean, where lake env finds the project.
    [ -n "$file" ] && [ -f "$file" ] && file="$(cd "$(dirname "$file")" && pwd -P)/$(basename "$file")"
    cd "$lean_dir"
    single_file ${file:+"$file"} "${@:2}"
    ;;
  *)
    usage
    ;;
esac
