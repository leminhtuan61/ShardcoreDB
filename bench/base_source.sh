#!/usr/bin/env bash
# Prepares the build context of the `shardcoredb-base` target: the workspace
# manifest and the crates of a git commit, and the Dockerfile of this checkout.
#
#   bench/base_source.sh <git ref> <directory>
#
# Writes the files to <directory>/<commit> (left as it is if it is there
# already: a commit does not change) and prints two words: the full commit
# id and that directory. Only committed files are used, so the image is the
# same whatever the working tree holds.
set -euo pipefail

[ $# -eq 2 ] || { echo "usage: $0 <git ref> <directory>" >&2; exit 2; }
ref="$1" dir="$2"
bench="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(git -C "$bench" rev-parse --show-toplevel)"

commit="$(git -C "$repo" rev-parse --verify --quiet "$ref^{commit}")" \
  || { echo "base_source.sh: '$ref' is not a commit of this repository" >&2; exit 1; }
out="$dir/$commit"
if [ ! -f "$out/.complete" ]; then
  rm -rf "$out"
  mkdir -p "$out"
  git -C "$repo" archive "$commit" Cargo.toml Cargo.lock crates | tar -x -C "$out"
  # The Dockerfile of this checkout, so that both targets are built the same way.
  cp "$bench/shardcoredb.Dockerfile" "$out/shardcoredb.Dockerfile"
  touch "$out/.complete"
fi
echo "$commit $out"
