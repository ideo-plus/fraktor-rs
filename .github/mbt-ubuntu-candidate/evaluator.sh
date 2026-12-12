#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
version=$(node -p "require('@informalsystems/quint/dist/src/rust/binaryManager.js').QUINT_EVALUATOR_VERSION")
test "$version" = v0.8.0
target=x86_64-unknown-linux-gnu
executable_sha=e9ddf0b63e9275b8684fb5b3a12f1f3e960851610260853ece9ffdea6c0857c0
archive_sha=774020b648a887f511d040fd564a8223c62a996b80f8dc50ea24d8630235be51
directory="$QUINT_HOME/rust-evaluator-$version"
evaluator="$directory/quint_evaluator"
if [[ ! -x "$evaluator" ]]; then
    archive="$RUNNER_TEMP/quint_evaluator.tar.gz"
    for attempt in 1 2 3; do
        if timeout 120s gh release download "evaluator/$version" -R informalsystems/quint \
                --pattern "quint_evaluator-$target.tar.gz" --output "$archive" --clobber \
            && printf '%s  %s\n' "$archive_sha" "$archive" | sha256sum -c -; then
            break
        fi
        printf 'Quint evaluator fetch failed (attempt %s)\n' "$attempt" >&2
        if [[ "$attempt" = 3 ]]; then exit 1; fi
        sleep "$((attempt * 10))"
    done
    mkdir -p "$directory"
    tar -xzf "$archive" -C "$directory"
fi
printf '%s  %s\n' "$executable_sha" "$evaluator" | sha256sum -c -
sha256sum "$evaluator"
