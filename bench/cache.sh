#!/usr/bin/env bash
# The server as a cache: a data set larger than --max-memory, reads drawn from
# a Zipf distribution, every miss followed by a SET. Compares `noeviction` with
# a data set that fits against a policy that evicts with one that does not.
#
#   bench/cache.sh                      # inside Linux, from any directory
#   docker/dev/run.sh bench/cache.sh    # elsewhere, in the development container
#
# Server and load generator (crates/shardcoredb/examples/cache_load.rs) run on
# this machine, on cores of their own. For each case and run it prints the hit
# ratio, the throughput, the latency (p50, p99, p99.9) and what INFO says about
# memory and eviction. Every key is written once before the warm-up, so a cache
# that is too small is full from the start; evicted_keys counts from there.
#
# Environment:
#   RUNS            runs of every case, in turn [default: 3]
#   MAX_MEMORY      bytes [default: 268435456]
#   VALUE_BYTES     [default: 512]
#   FITS_KEYS       keys of the data set that fits [default: 300000]
#   MISFIT_KEYS     keys of the one that does not [default: 2000000]
#   ZIPF            exponent [default: 1.0]
#   POLICIES        policies to measure with the larger one [default: allkeys-clock]
#   TTL             time to live of the keys in seconds, 0: none; volatile-clock
#                   needs one [default: 0]
#   CONNECTIONS, PIPELINE, WARMUP, DURATION   [default: 50, 16, 30, 30]
#   SERVER_CPUS, CLIENT_CPUS, THREADS         [default: 0,1  2-5  2]
#   PORT            [default: 7399]
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

[[ "$(uname -s)" == Linux ]] || { echo "cache.sh: the server runs on Linux only; use docker/dev/run.sh bench/cache.sh" >&2; exit 1; }

runs="${RUNS:-3}" max_memory="${MAX_MEMORY:-268435456}" port="${PORT:-7399}"
server_cpus="${SERVER_CPUS:-0,1}" client_cpus="${CLIENT_CPUS:-2-5}"

cargo build --release --package shardcoredb --bin shardcoredb --example cache_load
bin="${CARGO_TARGET_DIR:-target}/release"

server=""
stop() { [[ -z "$server" ]] || { kill "$server" 2>/dev/null; wait "$server" 2>/dev/null || true; server=""; }; }
trap stop EXIT

measure() { # <policy> <keys> [options of cache_load]
  local policy="$1" keys="$2"
  shift 2
  taskset -c "$server_cpus" "$bin/shardcoredb" --port "$port" --threads "${THREADS:-2}" \
    --exact-queue-size --max-memory "$max_memory" --max-memory-policy "$policy" >/dev/null &
  server=$!
  # Listening: the load generator would fail at once otherwise.
  for _ in $(seq 100); do
    (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null && break
    sleep 0.1
  done
  echo "== $policy, $keys keys of ${VALUE_BYTES:-512} bytes, Zipf ${ZIPF:-1.0}, limit $max_memory"
  taskset -c "$client_cpus" "$bin/examples/cache_load" --addr "127.0.0.1:$port" \
    --keys "$keys" --value-bytes "${VALUE_BYTES:-512}" --zipf "${ZIPF:-1.0}" \
    --connections "${CONNECTIONS:-50}" --pipeline "${PIPELINE:-16}" \
    --ttl "${TTL:-0}" --warmup "${WARMUP:-30}" --duration "${DURATION:-30}" "$@"
  exec 3<>"/dev/tcp/127.0.0.1/$port"
  printf '*1\r\n$4\r\nINFO\r\n*1\r\n$4\r\nQUIT\r\n' >&3
  timeout 2 cat <&3 | tr -d '\r' \
    | grep -E '^(used_memory|maxmemory_policy|log_segments|evicted_keys|evicted_used_keys|log_cleaner_copied_bytes|db0):' || true
  exec 3>&-
  stop
}

for run in $(seq "$runs"); do
  echo "=== run $run of $runs"
  measure noeviction "${FITS_KEYS:-300000}" --load
  for policy in ${POLICIES:-allkeys-clock}; do
    measure "$policy" "${MISFIT_KEYS:-2000000}" --load
  done
done
