#!/usr/bin/env bash
# Core sweep: bench/run.sh once per server core count, then one table.
#
#   CORES="1 2 4 8 16" ./bench/sweep.sh
#   CORES="1 2" SERVER_CPU_LIST=0-1 CLIENT_CPUS=2-7 TESTS="get set" ./bench/sweep.sh
#
# For every count n in CORES the servers are pinned to the first n CPUs of
# SERVER_CPU_LIST and configured for n cores: ShardcoreDB and Dragonfly with n
# threads, Valkey with every io-threads value of VALKEY_IO_SWEEP, and Valkey as
# a cluster of n processes. Every count is an invocation of run.sh of its own,
# with its own preflight, env.txt and summary, in
# bench/results/<sweep-id>/cores-<n>/. At the end bench/report.py --sweep
# writes sweep.md and sweep.csv into bench/results/<sweep-id>/ and prints the
# table: per test and core count ops/s, the server's CPU use, requests per
# server-CPU-second and the client's CPU use, with every row marked in which
# the client was the limit.
#
# Every knob of run.sh applies (PROFILE, RUNS, DURATION, TESTS, SERVER_SSH, ...).
# Requires: docker (with compose v2), python3. Written for bash 3.2+.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

die() { echo "error: $*" >&2; exit 1; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

CORES="${CORES:?set CORES to the server core counts to measure, e.g. CORES=\"1 2 4 8 16\"}"
SWEEP_ID="${SWEEP_ID:-sweep-$(date +%Y%m%d-%H%M%S)}"
# The targets of the comparison, Valkey both as one process with I/O threads
# and as a cluster.
export TARGETS="${TARGETS:-shardcoredb valkey valkey-cluster dragonfly}"
# Valkey is measured with several io-threads values at every core count; the
# table shows the best one and lists them all. Set to a list to choose the
# values, or to the empty string for the single default (io-threads = cores).
export VALKEY_IO_SWEEP="${VALKEY_IO_SWEEP-auto}"
# Every invocation starts right after the one before it ended: let the load
# average settle first, for at most this many seconds.
export PREFLIGHT_WAIT="${PREFLIGHT_WAIT:-300}"

max=0
for n in $CORES; do
  case "$n" in
    ""|*[!0-9]*|0) die "CORES must be positive numbers, got '$n'" ;;
  esac
  [ "$n" -le "$max" ] || max="$n"
done

# The CPUs of a cpuset string one by one: "0-2,6" -> "0 1 2 6".
cpuset_list() {
  local out="" part lo hi c
  local IFS=','
  for part in $1; do
    lo="${part%-*}"; hi="${part#*-}"
    c="$lo"
    while [ "$c" -le "$hi" ]; do out="$out $c"; c=$((c + 1)); done
  done
  echo "${out# }"
}

# The CPUs the servers may use, in the order they are handed out: a core count
# of n takes the first n. The default is CPU 0 to the largest count minus one.
# On a host with SMT list one CPU per physical core here, so that n means n
# cores (the preflight report says how many cores a cpuset covers).
SERVER_CPU_LIST="${SERVER_CPU_LIST:-0-$((max - 1))}"
pool="$(cpuset_list "$SERVER_CPU_LIST")"
# shellcheck disable=SC2086
set -- $pool
[ "$#" -ge "$max" ] || die "SERVER_CPU_LIST=$SERVER_CPU_LIST has $# CPUs, the largest core count is $max"

# On one host the client gets the CPUs behind the largest server set, the same
# ones at every core count. In two-host mode run.sh gives it its whole host.
if [ -z "${SERVER_SSH:-}" ] && [ -z "${CLIENT_CPUS:-}" ]; then
  [ "$SERVER_CPU_LIST" = "0-$((max - 1))" ] \
    || die "set CLIENT_CPUS: with a SERVER_CPU_LIST of your own the client CPUs cannot be guessed"
  ncpu="$(docker info --format '{{.NCPU}}')"
  [ "$max" -lt "$ncpu" ] || die "$max server cores leave no CPU for the client on a host with $ncpu CPUs"
  export CLIENT_CPUS="$max-$((ncpu - 1))"
fi

# Thread counts follow the core count of each invocation, not the environment.
unset SERVER_CPUS REDIS_IO_THREADS VALKEY_IO_THREADS DRAGONFLY_THREADS SHARDCOREDB_THREADS KEVY_THREADS

for n in $CORES; do
  cpus=""
  i=0
  for c in $pool; do
    [ "$i" -lt "$n" ] || break
    cpus="$cpus${cpus:+,}$c"
    i=$((i + 1))
  done
  log "sweep $SWEEP_ID: $n server core(s), cpus $cpus"
  SERVER_CPUS="$cpus" RUN_ID="$SWEEP_ID/cores-$n" "$BENCH_DIR/run.sh"
done

python3 "$BENCH_DIR/report.py" --sweep "$BENCH_DIR/results/$SWEEP_ID"
