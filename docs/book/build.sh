#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Builds the book into docs/book/book/ and puts the rustdoc of the crates under
# docs/book/book/api/, where the pages link to it.
#
# mdBook leaves an empty code block, without an error, when an
# {{#include file.rs:anchor}} names an anchor the file does not have. This
# script fails instead, before it builds.
#
# Usage: bash docs/book/build.sh [--check]
#   --check  only checks the includes
set -euo pipefail
unset CDPATH

book_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
repo_root="$(cd "$book_dir/../.." && pwd -P)"

missing=0
while IFS= read -r page; do
  page_dir="$(dirname "$page")"
  while IFS= read -r link; do
    target="${link%%:*}"
    anchor="${link#*:}"
    file="$page_dir/$target"
    if [ ! -f "$file" ]; then
      echo "error: $page includes $target, which does not exist" >&2
      missing=1
    elif [ "$anchor" != "$link" ] && ! grep -q "ANCHOR: $anchor\$" "$file"; then
      echo "error: $page includes anchor '$anchor', which $target does not have" >&2
      missing=1
    fi
  done < <(grep -o '^{{#include [^}]*}}' "$page" | sed 's/^{{#include //; s/}}$//')
done < <(find "$book_dir/src" -name '*.md')
if [ "$missing" -ne 0 ]; then
  exit 1
fi
if [ "${1:-}" = "--check" ]; then
  exit 0
fi

(cd "$book_dir" && mdbook build)

unset CARGO_TARGET_DIR
(cd "$repo_root" && cargo doc --no-deps -p fraktor-actor-kernel -p fraktor-actor -p fraktor-actor-typed)
rm -rf "$book_dir/book/api"
cp -R "$repo_root/target/doc" "$book_dir/book/api"
echo "book: $book_dir/book/index.html"
