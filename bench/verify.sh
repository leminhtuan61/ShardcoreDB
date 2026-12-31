#!/usr/bin/env bash
# The measurements of a replicated cluster that are taken on a release
# commit, each by one command, on the commit that is checked out:
#
#   ./bench/verify.sh throughput   # three nodes, one replicated node, the plain server
#   ./bench/verify.sh failover     # the leader killed, frozen and removed
#   ./bench/verify.sh start        # the start of a node until ready:1
#   ./bench/verify.sh tables       # the tables of what has been measured, as markdown
#   ./bench/verify.sh all          # the three, then the tables
#
# Everything of one RUN_ID goes to bench/results/<RUN_ID>/ (default:
# verify-<commit>), so the three can be run one after the other, or again
# after an interruption: `throughput` skips the invocations that are there.
#
# throughput: for the data directory on a tmpfs and on the disk of the
# container (MEDIA), 1 and 2 threads per node (NODE_THREADS), pipeline 1 and
# 16 (PIPELINES): the plain server (A), one replicated node (B0) and three
# nodes (C), each REPEATS (3) times in fresh servers, the three in turn in an
# order that changes with the repeat; `get`, `set` and `mixed` of run.sh,
# --wal-sync always. One run.sh invocation per case, in
# <RUN_ID>/throughput/<medium>-<threads>t-p<pipeline>-<config>-r<repeat>.
#
#   tmpfs  the data directories are tmpfs mounts of the containers: a sync
#          costs a system call and no device time.
#   disk   the data directories are in the writable layer of the containers,
#          on the file system of the docker host: in Docker Desktop that is a
#          virtual disk of the VM, whose sync is whatever the hypervisor
#          makes of it. The plain server has no data directory; it is run in
#          both, so that every ratio is between runs of one turn.
#
# Cores (CPUS_1T, CPUS_2T): with one thread every node has a core of its own
# (0, 1, 2) and the load generator has 4-7. With two threads every node has
# two cores of its own (0-1, 2-3, 4-5) and the load generator is left with
# 6-7 on a machine of 8: cells in which it is the limit are marked in the
# tables. A and B0 run on the cores of node 1.
#
# failover: bench/failover.sh with HOW = kill, pause and remove, FAILOVER_RUNS
# (20) runs each. start: bench/node-start.sh, START_RUNS (5) starts per case,
# START_THREADS (2) threads per node.
#
# Requires what run.sh requires. Written for bash 3.2+.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WHAT="${1:-}"
COMMIT="$(git -C "$BENCH_DIR" rev-parse --short=7 HEAD 2>/dev/null || echo unknown)"
RUN_ID="${RUN_ID:-verify-$COMMIT}"
ROOT="$BENCH_DIR/results/$RUN_ID"

MEDIA="${MEDIA:-tmpfs disk}"
NODE_THREADS="${NODE_THREADS:-1 2}"
PIPELINES="${PIPELINES:-1 16}"
REPEATS="${REPEATS:-3}"
DURATION="${DURATION:-10}"
WARMUP="${WARMUP:-3}"
KEYS="${KEYS:-1000000}"
TESTS="${TESTS:-get set mixed}"
ATTEMPTS="${ATTEMPTS:-3}"
# node 1 / node 2 / node 3 / load generator
CPUS_1T="${CPUS_1T:-0 1 2 4-7}"
CPUS_2T="${CPUS_2T:-0-1 2-3 4-5 6-7}"
DISK_DIR="${DISK_DIR:-/var/lib/shardcoredb-data}"
# No run reaches it: no snapshot falls into a measurement.
SNAPSHOT_BYTES="${SNAPSHOT_BYTES:-1099511627776}"
FAILOVER_RUNS="${FAILOVER_RUNS:-20}"
FAILOVER_HOW="${FAILOVER_HOW:-kill pause remove}"
START_RUNS="${START_RUNS:-5}"
START_THREADS="${START_THREADS:-2}"

die() { echo "error: $*" >&2; exit 1; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

cpus_of() { # threads -> "node1 node2 node3 client"
  case "$1" in
    1) echo "$CPUS_1T" ;;
    2) echo "$CPUS_2T" ;;
    *) eval "echo \"\${CPUS_${1}T:-}\"" ;;
  esac
}

# One invocation of run.sh: medium, threads, pipeline, config, repeat.
invoke() {
  local medium="$1" threads="$2" pipeline="$3" config="$4" repeat="$5"
  local name="$medium-${threads}t-p$pipeline-$config-r$repeat" dir attempt cpus n1 n2 n3 client
  dir="$ROOT/throughput/$name"
  if [ -f "$dir/results.csv" ] && [ -f "$dir/done" ]; then
    log "$name: there already"
    return 0
  fi
  cpus="$(cpus_of "$threads")"
  [ -n "$cpus" ] || die "no cpusets for $threads threads: set CPUS_${threads}T='node1 node2 node3 client'"
  # shellcheck disable=SC2086  # four words
  set -- $cpus
  n1="$1" n2="$2" n3="$3" client="$4"
  attempt=1
  while [ "$attempt" -le "$ATTEMPTS" ]; do
    rm -rf "$dir"
    log "$name (attempt $attempt)"
    if (
      export TARGETS=shardcoredb RUNS=1 DURATION="$DURATION" WARMUP="$WARMUP" KEYS="$KEYS" PERF=0
      export TESTS="$TESTS" SERVER_CPUS="$n1" CLIENT_CPUS="$client" PIPELINE="$pipeline"
      export RUN_ID="$RUN_ID/throughput/$name"
      export SHARDCOREDB_WAL_SYNC=always SHARDCOREDB_RAFT_SNAPSHOT_BYTES="$SNAPSHOT_BYTES"
      [ "$medium" != disk ] || export SHARDCOREDB_DATA_DIR="$DISK_DIR"
      case "$config" in
        A) ;;
        B0) export COMPOSE_OVERRIDE=bench/docker-compose.replicated.yml ;;
        C) export COMPOSE_OVERRIDE=bench/docker-compose.cluster.yml SHARDCOREDB_NODES=3 \
             SHARDCOREDB_NODE2_CPUS="$n2" SHARDCOREDB_NODE3_CPUS="$n3" ;;
      esac
      cd "$BENCH_DIR/.." && ./bench/run.sh
    ) > "$ROOT/throughput/$name.log" 2>&1; then
      mv "$ROOT/throughput/$name.log" "$dir/invocation.log"
      echo "attempt=$attempt medium=$medium data_dir=$([ "$medium" = disk ] && echo "$DISK_DIR" || echo "/data (tmpfs)")" > "$dir/done"
      return 0
    fi
    log "$name: the invocation failed: $(tail -n 3 "$ROOT/throughput/$name.log" | tr '\n' ' ')"
    mkdir -p "$ROOT/throughput/failed"
    mv "$ROOT/throughput/$name.log" "$ROOT/throughput/failed/$name.attempt$attempt.log"
    attempt=$((attempt + 1))
  done
  die "$name failed $ATTEMPTS times; see $ROOT/throughput/failed"
}

throughput() {
  local medium threads pipeline repeat i config configs="A B0 C"
  mkdir -p "$ROOT/throughput"
  for medium in $MEDIA; do
    case "$medium" in tmpfs|disk) ;; *) die "MEDIA holds '$medium': tmpfs or disk" ;; esac
    for threads in $NODE_THREADS; do
      for pipeline in $PIPELINES; do
        repeat=1
        while [ "$repeat" -le "$REPEATS" ]; do
          # The three in turn, beginning with another one in every repeat.
          # shellcheck disable=SC2086  # three words
          set -- $configs
          i=1
          while [ "$i" -lt "$repeat" ]; do set -- "$2" "$3" "$1"; i=$((i + 1)); done
          for config in "$@"; do invoke "$medium" "$threads" "$pipeline" "$config" "$repeat"; done
          repeat=$((repeat + 1))
        done
      done
    done
  done
}

failover() {
  local how cpus
  cpus="$(cpus_of 1)"
  # shellcheck disable=SC2086  # four words
  set -- $cpus
  for how in $FAILOVER_HOW; do
    log "failover: $how, $FAILOVER_RUNS runs"
    rm -rf "$ROOT/failover-$how"
    HOW="$how" RUNS="$FAILOVER_RUNS" SERVER_CPUS="$1" SHARDCOREDB_NODE2_CPUS="$2" SHARDCOREDB_NODE3_CPUS="$3" \
      CLIENT_CPUS="$4" RUN_ID="$RUN_ID/failover-$how" "$BENCH_DIR/failover.sh" > "$ROOT/failover-$how.log" 2>&1 \
      || die "failover.sh HOW=$how failed; see $ROOT/failover-$how.log"
    mv "$ROOT/failover-$how.log" "$ROOT/failover-$how/invocation.log"
  done
}

start() {
  log "start of a node"
  rm -rf "$ROOT/start"
  RUNS="$START_RUNS" NODE_THREADS="$START_THREADS" RUN_ID="$RUN_ID/start" "$BENCH_DIR/node-start.sh" > "$ROOT/start.log" 2>&1 \
    || die "node-start.sh failed; see $ROOT/start.log"
  mv "$ROOT/start.log" "$ROOT/start/invocation.log"
}

tables() {
  python3 "$BENCH_DIR/verify_tables.py" "$ROOT" | tee "$ROOT/tables.md"
}

mkdir -p "$ROOT"
case "$WHAT" in
  throughput) throughput ;;
  failover) failover ;;
  start) start ;;
  tables) tables ;;
  all) throughput; failover; start; tables ;;
  *) die "usage: verify.sh throughput|failover|start|tables|all" ;;
esac
log "results -> $ROOT"
