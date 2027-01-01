#!/usr/bin/env bash
# Checks the server against real Redis clients: redis-cli and go-redis.
#
#   crates/shardcoredb/tests/clients/run.sh [--replicated | --cluster] [path/to/shardcoredb [server options...]]
#
# Starts the given server binary (default: build and use the debug binary) on
# a free port, runs both client checks against it and stops it again. Options
# after the binary are passed to the server, e.g. `--threads 1`.
#
# With --replicated the server is started as a single replicated node, with
# its data in a directory that is removed afterwards; the binary has to be
# built with the feature `replication`, and the default one is.
#
# With --cluster three servers are started as the nodes of one cluster, and
# the check is another: a go-redis client writes through the node that
# leads, that node is killed, and the client has to find the node that leads
# then and all its writes there.
# Needs redis-cli and Go on the PATH; Linux only, like the server.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

replicated=0
cluster=0
features=()
if [[ "${1:-}" == --replicated ]]; then
  replicated=1
  features=(--features replication)
  shift
elif [[ "${1:-}" == --cluster ]]; then
  cluster=1
  features=(--features replication)
  shift
fi

if [[ $# -ge 1 ]]; then
  server_bin="$1"
  shift
else
  cargo build --package shardcoredb ${features[@]+"${features[@]}"}
  target_dir="$(cargo metadata --format-version 1 --no-deps | sed -E 's/.*"target_directory":"([^"]+)".*/\1/')"
  server_bin="$target_dir/debug/shardcoredb"
fi

if [[ $cluster -eq 1 ]]; then
  dir="$(mktemp -d)"
  pids=()
  trap 'kill "${pids[@]}" 2>/dev/null || true; rm -rf "$dir"' EXIT
  # Peer ports: two threads per node, a range per node, below the ports the
  # kernel gives to listeners on port 0 and to outgoing connections.
  base=$((20000 + $$ % 10000))
  peers="1=127.0.0.1:$base,2=127.0.0.1:$((base + 10)),3=127.0.0.1:$((base + 20))"
  addrs=""
  pid_list=""
  for id in 1 2 3; do
    # The first start of a new cluster, which a node has to be told.
    "$server_bin" --port 0 --threads 2 --peers "$peers" --node-id "$id" --cluster-id 1 \
      --data-dir "$dir/$id" --cluster-state new --raft-tick-ms 20 "$@" \
      >"$dir/out-$id" 2>"$dir/log-$id" &
    pids+=($!)
  done
  for id in 1 2 3; do
    for _ in $(seq 100); do
      [[ -s "$dir/out-$id" ]] && break
      kill -0 "${pids[id - 1]}" 2>/dev/null || { cat "$dir/log-$id" >&2; echo "node $id failed to start" >&2; exit 1; }
      sleep 0.05
    done
    addrs+="${addrs:+,}$id=$(awk '{print $NF; exit}' "$dir/out-$id")"
    pid_list+="${pid_list:+,}$id=${pids[id - 1]}"
  done
  echo "cluster: $addrs"
  echo "== go-redis, following the leader =="
  if ! (cd "$here/go-redis" && go run . -cluster "$addrs" -pids "$pid_list"); then
    tail -n 20 "$dir"/log-* >&2
    exit 1
  fi
  echo "the cluster check passed"
  exit 0
fi

log="$(mktemp)"
data_dir=""
node=()
if [[ $replicated -eq 1 ]]; then
  data_dir="$(mktemp -d)"
  # A node that is alone listens for others all the same.
  peer_port=$((20000 + RANDOM % 10000))
  node=(--peers "1=127.0.0.1:$peer_port" --node-id 1 --cluster-id 1 --data-dir "$data_dir"
    --cluster-state new)
fi
"$server_bin" --port 0 ${node[@]+"${node[@]}"} "$@" >"$log" &
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true; rm -rf "$log" "$data_dir"' EXIT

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
SHARDCOREDB_REPLICATED="$replicated" "$here/redis-cli.sh" "$host" "$port"

echo "== go-redis =="
(cd "$here/go-redis" && go run . -addr "$addr")

kill -0 "$server_pid" 2>/dev/null || { echo "the server died during the checks" >&2; exit 1; }
echo "all client checks passed"
