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
# per worktree, only while the five-minute load average is below 35, and prints the time and the
# peak memory. When that takes over 2 minutes or 4 GB, use `build.sh lake build` from then on.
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

single_file() {
  [ $# -eq 1 ] || { echo "error: single-file はファイル1つだけを取ります（#1697）" >&2; exit 2; }
  local file="$1" load lock
  [ -f "$file" ] || { echo "error: $file がありません" >&2; exit 2; }
  load="$(five_minute_load)"
  if awk -v l="$load" -v m="$max_load" 'BEGIN { exit !(l >= m) }'; then
    echo "error: 5分の load average が $load で、$max_load 以上です。single-file は流しません。空くのを待つか、$self lake build … で heavy-queue に並んでください（#1697）" >&2
    exit 1
  fi
  mkdir -p "$lean_dir/.lake"
  lock="$lean_dir/.lake/single-file.lock"
  if ! mkdir "$lock" 2>/dev/null; then
    local owner
    owner="$(cat "$lock/pid" 2>/dev/null || true)"
    if [ -n "$owner" ] && kill -0 "$owner" 2>/dev/null; then
      echo "error: この作業ツリーの single-file は pid $owner が流しています。同時に1本までです（#1697）" >&2
      exit 1
    fi
    rm -rf "$lock"
    mkdir "$lock"
  fi
  echo $$ > "$lock/pid"
  # lock is local, so the trap takes its value now.
  trap "rm -rf '$lock'" EXIT
  export FRAKTOR_LEAN_SINGLE_FILE="$lock"
  echo "single-file: 5分の load average $load（$max_load 未満）。$file を heavy-queue の外で流します" >&2
  local status=0
  if [ -x /usr/bin/time ] && [ "$(uname)" = Darwin ]; then
    /usr/bin/time -l lake env lean "$file" || status=$?
  else
    lake env lean "$file" || status=$?
  fi
  echo "single-file: 2分か 4GB（上の real と maximum resident set size）を超えたら、次からは $self lake build … を使ってください" >&2
  return "$status"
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
