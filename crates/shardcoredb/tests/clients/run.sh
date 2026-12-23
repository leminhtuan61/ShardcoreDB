#!/usr/bin/env bash
# Checks the server against real Redis clients: redis-cli and go-redis.
#
#   crates/shardcoredb/tests/clients/run.sh [path/to/shardcoredb [server options...]]
#
# Starts the given server binary (default: build and use the debug binary) on
# a free port, runs both client checks against it and stops it again. Options
# after the binary are passed to the server, e.g. `--threads 1`.
# Needs redis-cli and Go on the PATH; Linux only, like the server.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ $# -ge 1 ]]; then
  server_bin="$1"
  shift
else
  cargo build --package shardcoredb
  target_dir="$(cargo metadata --format-version 1 --no-deps | sed -E 's/.*"target_directory":"([^"]+)".*/\1/')"
  server_bin="$target_dir/debug/shardcoredb"
fi

log="$(mktemp)"
"$server_bin" --port 0 "$@" >"$log" &
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true; rm -f "$log"' EXIT

# The server's first line of output ends with "listening on <ip>:<port>".
for _ in $(seq 100); do
  [[ -s "$log" ]] && break
  kill -0 "$server_pid" 2>/dev/null || { echo "the server failed to start" >&2; exit 1; }
  sleep 0.05
done
addr="$(awk '{print $NF; exit}' "$log")"
host="${addr%:*}"
port="${addr##*:}"
echo "server: $(head -n 1 "$log")"

echo "== redis-cli =="
"$here/redis-cli.sh" "$host" "$port"

echo "== go-redis =="
(cd "$here/go-redis" && go run . -addr "$addr")

kill -0 "$server_pid" 2>/dev/null || { echo "the server died during the checks" >&2; exit 1; }
echo "all client checks passed"
