#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Installs apt packages on a CI runner with each apt-get call bounded and
# retried (#2011). On 2026-12-07 the apt step of id-allocator, which takes a
# median 0.27 minutes, hung until the job's 15-minute limit cancelled a merge
# group. A hung call is stopped after APT_ATTEMPT_SECONDS and tried again, up
# to APT_ATTEMPTS times, so the worst case stays inside the job's limit.
# Usage: ci_apt_install.sh PACKAGE...
# APT_GET replaces `sudo apt-get` in the tests.
set -euo pipefail
attempts=${APT_ATTEMPTS:-3}
limit=${APT_ATTEMPT_SECONDS:-120}
read -r -a apt <<< "${APT_GET:-sudo apt-get}"
options=(-o Acquire::Retries=3 -o Acquire::http::Timeout=30 -o Acquire::https::Timeout=30 -o DPkg::Lock::Timeout=60)

bounded() {
  local attempt
  for ((attempt = 1; attempt <= attempts; attempt++)); do
    if timeout --kill-after=10 "$limit" "${apt[@]}" "${options[@]}" "$@"; then
      return 0
    fi
    echo "::warning::apt-get $1 failed or ran past ${limit}s (attempt $attempt of $attempts)" >&2
  done
  echo "::error::apt-get $1 did not finish in $attempts attempts of ${limit}s" >&2
  return 1
}

bounded update
bounded install -y --no-install-recommends "$@"
