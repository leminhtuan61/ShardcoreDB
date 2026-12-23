#!/usr/bin/env bash
# Measures the cost of handing a request to another server thread: the same
# closed-loop GET workload, once with every key owned by the thread that owns
# the connection ("local") and once with every key owned by another thread
# ("remote"). See README.md in this directory.
#
#   docker/dev/run.sh docker/dev/hop-cost.sh          # in the development container
#   docker/dev/hop-cost.sh                            # on a Linux host
#
# The server pins its threads to the first THREADS cores it may use; the load
# generator is confined to CLIENT_CPUS, which must not overlap with them.
#
# Environment:
#   THREADS      server threads [default: 2]
#   CLIENT_CPUS  cores for the load generator, as a taskset list
#                [default: every core from THREADS upwards]
#   CONNECTIONS  connections, spread evenly over the server threads [default: 8]
#   PIPELINES    pipeline depths to run [default: "1 16"]
#   SPINS        values of the server's --spin-us to run [default: "0 50"]
#   SECONDS_RUN  measured seconds per run [default: 10]
#   RUNS         repetitions of every combination [default: 3]
set -euo pipefail

threads="${THREADS:-2}"
connections="${CONNECTIONS:-8}"
pipelines="${PIPELINES:-1 16}"
spins="${SPINS:-0 50}"
seconds="${SECONDS_RUN:-10}"
runs="${RUNS:-3}"
cores="$(nproc)"
client_cpus="${CLIENT_CPUS:-$threads-$((cores - 1))}"
port=7379

if ((cores <= threads)); then
  echo "need more than $threads cores: $threads for the server and at least one for the load generator" >&2
  exit 1
fi

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
cargo build --release --package shardcoredb --bin shardcoredb --example hop_cost
target_dir="$(cargo metadata --format-version 1 --no-deps | sed -E 's/.*"target_directory":"([^"]+)".*/\1/')"
server_bin="$target_dir/release/shardcoredb"
client_bin="$target_dir/release/examples/hop_cost"

server_pid=
stop_server() {
  if [[ -n "$server_pid" ]]; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
    server_pid=
  fi
}
trap stop_server EXIT

echo "kernel: $(uname -r)  cores: $cores  server threads: $threads (pinned by the server)  load generator cores: $client_cpus"
echo "connections: $connections  measured seconds per run: $seconds  runs: $runs"
echo

for spin in $spins; do
  for pipeline in $pipelines; do
    for run in $(seq "$runs"); do
      for mode in local remote; do
        # A fresh server for every run, so that none inherits the state of
        # another. --exact-queue-size: never measure with fallback queues.
        "$server_bin" --port "$port" --threads "$threads" --spin-us "$spin" --exact-queue-size >/dev/null &
        server_pid=$!
        for _ in $(seq 100); do
          (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null && break
          sleep 0.05
        done
        printf 'spin-us=%s run=%s ' "$spin" "$run"
        taskset -c "$client_cpus" "$client_bin" --addr "127.0.0.1:$port" --mode "$mode" \
          --connections "$connections" --server-threads "$threads" --pipeline "$pipeline" \
          --seconds "$seconds" --warmup 2 --server-pid "$server_pid" | tr '\n' ' '
        echo
        stop_server
      done
    done
  done
done
