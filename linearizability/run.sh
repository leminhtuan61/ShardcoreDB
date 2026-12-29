#!/usr/bin/env bash
# Runs the linearizability test against the server.
#
#   linearizability/run.sh [test options] [-- server options]
#
# Builds the server (release) and the test program, then runs the test; the
# options are those of the test program (see README.md, or pass -h). The exit
# status is the test's: 0 linearizable, 1 not linearizable, 2 the test itself
# failed. Needs Go; Linux only, like the server.
#
# Environment:
#   SERVER_BIN   server binary to test instead of building one
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ -z "${SERVER_BIN:-}" ]]; then
  (cd "$here/.." && cargo build --release --package shardcoredb)
  target_dir="$(cd "$here/.." && cargo metadata --format-version 1 --no-deps | sed -E 's/.*"target_directory":"([^"]+)".*/\1/')"
  SERVER_BIN="$target_dir/release/shardcoredb"
fi

mkdir -p "$here/results"
(cd "$here" && go build -o results/harness .)
exec "$here/results/harness" -bin "$SERVER_BIN" -out "$here/results" "$@"
