#!/usr/bin/env bash
# The long run: one cluster of three nodes kept alive for hours under a
# moderate load, with faults now and then, checked the whole time.
#
#   linearizability/soak.sh [LENGTH] [test options] [-- server options]
#
# LENGTH is how long the load and the faults run, as `6h` or `30m` (default
# 6h). Builds the server (release, with replication) and the test program,
# starts three nodes and runs the test program with -soak; see soak.go for
# what is done and checked, and README.md for the files it writes. The exit
# status is 0 if nothing was found, 1 if something was, 2 if the test itself
# failed. Needs Go; Linux only, like the server.
#
# Environment:
#   SERVER_BIN           server binary to test instead of building one
#   SOAK_OUT             directory for the files of the run
#                        (default results/soak-<date>-<time>)
#   SOAK_MAX_MEMORY      --max-memory of every node, in bytes (default 14 MiB,
#                        which the keys reach when their number is highest)
#   SOAK_SNAPSHOT_BYTES  --raft-snapshot-bytes of every node (default 2 MiB),
#                        small so that the logs are cut every few minutes and
#                        a node that is kept away needs a snapshot
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

length=6h
if [[ $# -gt 0 && "$1" != -* ]]; then
  length="$1"
  shift
fi

if [[ -z "${SERVER_BIN:-}" ]]; then
  (cd "$here/.." && cargo build --release --package shardcoredb --features replication)
  target_dir="$(cd "$here/.." && cargo metadata --format-version 1 --no-deps | sed -E 's/.*"target_directory":"([^"]+)".*/\1/')"
  SERVER_BIN="$target_dir/release/shardcoredb"
fi

out="${SOAK_OUT:-$here/results/soak-$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$here/results" "$out"
(cd "$here" && go build -o results/harness .)

# The options of the test program come before `--`, those of the server after.
test_args=()
server_args=()
seen=0
for arg in "$@"; do
  if [[ $seen -eq 0 && "$arg" == "--" ]]; then
    seen=1
  elif [[ $seen -eq 0 ]]; then
    test_args+=("$arg")
  else
    server_args+=("$arg")
  fi
done

exec "$here/results/harness" -soak -bin "$SERVER_BIN" -out "$out" -nodes 3 -duration "$length" \
  -recovery 30s -op-timeout 2s ${test_args[@]+"${test_args[@]}"} -- \
  --max-memory "${SOAK_MAX_MEMORY:-14680064}" --raft-snapshot-bytes "${SOAK_SNAPSHOT_BYTES:-2097152}" \
  ${server_args[@]+"${server_args[@]}"}
