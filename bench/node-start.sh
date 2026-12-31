#!/usr/bin/env bash
# How long a node of a cluster of three takes from the start of its process
# until it says ready:1 (INFO replication), in the two cases that bound it:
#
#   full log   the node was stopped with a log that is nearly full: a start
#              reads no snapshot and executes the whole log again.
#   snapshot   while the node was down the others wrote on and cut their
#              logs behind where it stood: it is sent a snapshot per shard.
#
#   ./bench/node-start.sh                 # 5 starts per case
#   RUNS=10 CACHE=warm ./bench/node-start.sh
#
# The three nodes are containers of the server image built with the cargo
# feature `replication`, with one docker volume each for the data directory:
# a node that is started again finds what it had. The volumes are on the file
# system of the docker host (in Docker Desktop a virtual disk of the VM); a
# tmpfs would not outlive the container, so there is no such variant.
#
# Steps:
#   1. Calibration: a fresh cluster is written to, BATCH writes at a time,
#      until a shard of the leader cuts its log for the first time
#      (raft_compactions). That many writes fill a log.
#   2. Full log: a fresh cluster takes FILL_PCT percent of that many writes,
#      no log is cut (checked), a node that does not lead is stopped once it
#      has everything, and started RUNS times per page cache state (CACHE:
#      `cold` drops the page cache of the docker host first, `warm` does
#      not). Nothing is written in between, so every start reads the same.
#   3. Snapshot: RUNS times, a fresh cluster is brought to the state of 2,
#      and with the node stopped the two others take SNAPSHOT_PCT percent of
#      the writes of a full log, so that every shard of the leader has cut
#      its log twice (after one cut a shard still holds, in memory, up to
#      64 MiB of the entries before its snapshot, and brings a node that is
#      no further behind up to date from them); the node is started and timed until ready:1, and until
#      it has loaded a snapshot for every shard (raft_loads_done). A start
#      that is not sent a snapshot for every shard within START_TIMEOUT
#      seconds ends the script.
#
# The time of a start is taken as in restart.sh: from the start of the
# container's first process to the reply that says ready:1, polled every
# POLL_MS, on the clock of the docker host.
#
# Writes bench/results/<run-id>/start.csv, summary.md, env.txt and per start
# the node's log and INFO. Requires: docker (with compose v2), python3.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNS="${RUNS:-5}"
CACHE="${CACHE:-cold warm}"
POLL_MS="${POLL_MS:-5}"
NODE_THREADS="${NODE_THREADS:-2}"
SNAPSHOT_BYTES="${SNAPSHOT_BYTES:-67108864}"   # the server's default
VALUE_BYTES="${VALUE_BYTES:-1024}"
KEYS="${KEYS:-1000000}"
BATCH="${BATCH:-5000}"
MAX_BATCHES="${MAX_BATCHES:-400}"
FILL_PCT="${FILL_PCT:-85}"
SNAPSHOT_PCT="${SNAPSHOT_PCT:-150}"
NODE_CPUS="${NODE_CPUS:-0-1 2-3 4-5}"
CLIENT_CPUS="${CLIENT_CPUS:-6-7}"
START_TIMEOUT="${START_TIMEOUT:-300}"
KEEP_VOLUMES="${KEEP_VOLUMES:-0}"
STRICT="${STRICT:-0}"
RUN_ID="${RUN_ID:-node-start-$(date +%Y%m%d-%H%M%S)}"
SERVER_ADDR=127.0.0.1
IMAGE=scbench-shardcoredb:local
PEERS="1=127.0.0.1:7483,2=127.0.0.1:7783,3=127.0.0.1:8083"
KEY_MIN=100000000000
KEY_MAX=$((KEY_MIN + KEYS - 1))

die() { echo "error: $*" >&2; exit 1; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

RESULTS_DIR="$BENCH_DIR/results/$RUN_ID"
mkdir -p "$RESULTS_DIR"
SERVER_CPUS="${NODE_CPUS%% *}"
export RESULTS_DIR SERVER_CPUS CLIENT_CPUS STRICT SERVER_ADDR
compose() {
  docker compose -f "$BENCH_DIR/docker-compose.yml" -f "$BENCH_DIR/docker-compose.cluster.yml" -p scbench "$@"
}

port_of() { case "$1" in 1) echo 7383 ;; 2) echo 7385 ;; 3) echo 7386 ;; esac; }
cpus_of() {
  # shellcheck disable=SC2086  # three words
  set -- $NODE_CPUS
  case "$1$2$3" in "") die "NODE_CPUS needs three cpusets" ;; esac
  eval "echo \"\${$NODE}\""
}

remove_nodes() { for n in 1 2 3; do docker rm -f "scbench-start-$n" >/dev/null 2>&1 || true; done; }
remove_volumes() { for n in 1 2 3; do docker volume rm "scbench-start-$n" >/dev/null 2>&1 || true; done; }
cleanup() {
  remove_nodes
  compose down --remove-orphans --timeout 2 >/dev/null 2>&1 || true
  [ "$KEEP_VOLUMES" = 1 ] || remove_volumes
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# Starts node $1; "$2" = new for the first start of a new cluster.
start_node() {
  local n="$1" state="${2:-}" cpus
  cpus="$(NODE="$n" cpus_of)"
  docker run -d --name "scbench-start-$n" --network host --cpuset-cpus "$cpus" \
    --ulimit nofile=65535 --ulimit memlock=-1 --security-opt seccomp=unconfined \
    -v "scbench-start-$n:/data" --entrypoint sh "$IMAGE" \
    -c "exec shardcoredb --port $(port_of "$n") --bind $SERVER_ADDR --threads $NODE_THREADS --exact-queue-size \
        --node-id $n --cluster-id 1 --peers $PEERS --data-dir /data/node ${state:+--cluster-state $state} \
        --wal-sync always --raft-snapshot-bytes $SNAPSHOT_BYTES" >/dev/null
}

fresh_cluster() {
  remove_nodes
  remove_volumes
  for n in 1 2 3; do
    docker volume create "scbench-start-$n" >/dev/null
    start_node "$n" new
  done
}

resp() {
  docker exec scbench-client bash -c '
    exec 3<>"/dev/tcp/127.0.0.1/$1" || exit 1
    printf "%s\r\nPING\r\n" "$2" >&3
    timeout 20 sed "/^+PONG/q" <&3' _ "$1" "$2" 2>/dev/null | tr -d '\r' | sed '$d'
}
info() { resp "$(port_of "$1")" "INFO replication"; }
field() { sed -n "s/^$1://p" | head -n 1; }
# The sum over the shards of one figure of the shard lines: commit, applied.
shards() { grep '^shard_' | tr ',' '\n' | sed -n "s/^$1=//p" | awk '{ s += $1 } END { print s + 0 }'; }

# The node that leads and serves every shard, with $1 other nodes connected.
wait_leader() {
  local connected="$1" n text
  for _ in $(seq 1 300); do
    for n in 1 2 3; do
      text="$(info "$n" || true)"
      if echo "$text" | grep -q '^role:master$' \
        && echo "$text" | grep -q "^shards_served:$NODE_THREADS\$" \
        && [ "$(echo "$text" | grep -c "^shard_[0-9]*:role=leader,serving=1,.*,peers_connected=$connected\(,\|\$\)")" = "$NODE_THREADS" ]; then
        echo "$n"
        return 0
      fi
    done
    sleep 0.2
  done
  return 1
}

# $2 SETs against node $1, on random keys, other ones in every connection
# and in every call: the data grows with the writes, and the shards share
# them evenly.
write() {
  local n="$1" count="$2" conns=50
  docker exec --user "$(id -u):$(id -g)" scbench-client memtier_benchmark \
    --server=127.0.0.1 --port="$(port_of "$n")" --protocol=redis --threads=2 --clients=25 --pipeline=4 \
    --data-size="$VALUE_BYTES" --key-prefix=key: --key-minimum="$KEY_MIN" --key-maximum="$KEY_MAX" \
    --command="SET __key__ __data__" --command-key-pattern=R --distinct-client-seed --randomize \
    --requests=$(((count + conns - 1) / conns)) --hide-histogram > "$RESULTS_DIR/memtier.last.log" 2>&1 \
    || die "the writes against node $n failed: $(tail -n 3 "$RESULTS_DIR/memtier.last.log")"
}

# Until node $1 has applied what node $2 has committed, in every shard.
wait_caught_up() {
  local n="$1" leader="$2" want have
  want="$(info "$leader" | shards commit)"
  for _ in $(seq 1 600); do
    have="$(info "$n" | shards applied)"
    [ "${have:-0}" -lt "$want" ] || return 0
    sleep 0.1
  done
  die "node $n does not catch up with node $leader ($have of $want)"
}

# Polls a node until its INFO replication says ready:1 (mode ready) or its
# raft_loads_done is at least $4 (mode loads); prints the uptime then. Gives
# up after $5 seconds.
POLLER='
exec 2>/dev/null
port=$1 ms=$2 mode=$3 want=$4
interval=$(awk -v m="$ms" "BEGIN { printf \"%.3f\", m / 1000 }")
end=$((SECONDS + $5))
while [ "$SECONDS" -lt "$end" ]; do
  if exec 3<>"/dev/tcp/127.0.0.1/$port"; then
    printf "INFO replication\r\nPING\r\n" >&3
    text=$(timeout 2 sed "/^+PONG/q" <&3 | tr -d "\r")
    exec 3<&- 3>&-
    if [ "$mode" = ready ]; then
      case "$text" in *"
ready:1
"*) cut -d" " -f1 /proc/uptime; exit 0 ;; esac
    else
      loads=$(printf "%s\n" "$text" | sed -n "s/^raft_loads_done://p")
      if [ "${loads:-0}" -ge "$want" ]; then cut -d" " -f1 /proc/uptime; exit 0; fi
    fi
  fi
  sleep "$interval"
done
exit 1'

drop_caches() {
  docker run --rm --privileged scbench-tools:local sh -c 'sync; echo 3 > /proc/sys/vm/drop_caches'
}

machine_state() {
  echo "  load_average=$(uptime | sed 's/.*load average[s]*: *//')"
  docker stats --no-stream --format 'container {{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' 2>/dev/null | sed 's/^/  /' || true
}

# One timed start of node $1: case, cache, run; "$5" = snapshots to wait for.
timed_start() {
  local n="$1" what="$2" cache="$3" run="$4" loads="${5:-0}" dir other port poll loads_poll ticks t0 ready loaded="" text
  port="$(port_of "$n")"
  dir="$RESULTS_DIR/$what/$cache-run$run"
  mkdir -p "$dir"
  [ "$cache" != cold ] || drop_caches
  docker exec scbench-client bash -c "$POLLER" _ "$port" "$POLL_MS" ready 0 "$START_TIMEOUT" > "$dir/ready.time" &
  poll=$!
  if [ "$loads" -gt 0 ]; then
    docker exec scbench-client bash -c "$POLLER" _ "$port" "$POLL_MS" loads "$loads" "$START_TIMEOUT" > "$dir/loaded.time" &
    loads_poll=$!
  fi
  start_node "$n"
  wait "$poll" || die "node $n did not say ready:1 within $START_TIMEOUT s"
  ready="$(cat "$dir/ready.time")"
  if [ "$loads" -gt 0 ]; then
    wait "$loads_poll" || {
      for other in 1 2 3; do
        info "$other" > "$dir/failed.info_replication.node$other" || true
        docker logs "scbench-start-$other" > "$dir/failed.node$other.log" 2>&1 || true
      done
      die "node $n loaded $(info "$n" | field raft_loads_done) of $loads snapshots within $START_TIMEOUT s; see $dir"
    }
    loaded="$(cat "$dir/loaded.time")"
  fi
  ticks="$(docker exec "scbench-start-$n" sh -c 'cut -d" " -f22 /proc/1/stat')"
  t0="$(awk -v t="$ticks" -v hz="$CLK_TCK" 'BEGIN { printf "%.2f", t / hz }')"
  text="$(info "$n")"
  echo "$text" > "$dir/info_replication.txt"
  docker logs "scbench-start-$n" > "$dir/server.log" 2>&1 || true
  echo "$what,$cache,$run,$(awk -v a="$t0" -v b="$ready" 'BEGIN { printf "%.3f", b - a }'),$([ -z "$loaded" ] || awk -v a="$t0" -v b="$loaded" 'BEGIN { printf "%.3f", b - a }'),$(echo "$text" | field raft_loads_done),$(echo "$text" | shards applied)" \
    >> "$RESULTS_DIR/start.csv"
  log "  $what, $cache, run $run: $(tail -n 1 "$RESULTS_DIR/start.csv" | cut -d, -f4) s to ready:1"
}

log "results -> $RESULTS_DIR"
cleanup
"$BENCH_DIR/preflight.sh" "$RESULTS_DIR" || die "preflight failed"
compose build shardcoredb >&2 || die "failed to build the server image"
compose up -d client >/dev/null 2>&1 || die "failed to start the client container"
CLK_TCK="$(docker exec scbench-client getconf CLK_TCK)"
STATE_AT_START="$(machine_state)"

# 1. How many writes fill a log.
log "calibration: writes until a log is cut"
fresh_cluster
leader="$(wait_leader 2)" || die "no node came to lead every shard"
batches=0
while [ "$(info "$leader" | field raft_compactions)" = 0 ]; do
  [ "$batches" -lt "$MAX_BATCHES" ] || die "no log was cut after $((batches * BATCH)) writes"
  write "$leader" "$BATCH"
  batches=$((batches + 1))
done
[ "$batches" -gt 1 ] || die "the first batch of $BATCH writes cut a log already: lower BATCH"
full=$(((batches - 1) * BATCH))
log "calibration: a log was cut within $((batches * BATCH)) writes; $full fill one without a cut"

# A fresh cluster with FILL_PCT percent of a full log, no log cut, and one
# node that does not lead stopped once it has everything: sets $node and
# $entries.
prepare() {
  local leader cuts
  fresh_cluster
  leader="$(wait_leader 2)" || die "no node came to lead every shard"
  write "$leader" "$fill"
  node=3
  [ "$leader" != 3 ] || node=2
  wait_caught_up "$node" "$leader"
  cuts="$(info "$leader" | field raft_compactions) $(info "$node" | field raft_compactions)"
  [ "$cuts" = "0 0" ] || die "a log was cut while $fill writes were taken (compactions: $cuts): lower FILL_PCT"
  entries="$(info "$node" | shards applied)"
  docker stop -t 5 "scbench-start-$node" >/dev/null
  docker rm -f "scbench-start-$node" >/dev/null
}

# 2. Full log.
fill=$((full * FILL_PCT / 100))
prepare
docker run --rm -v "scbench-start-$node:/data" --entrypoint sh "$IMAGE" -c 'du -sk /data/node/shard-*; ls -ln /data/node/shard-*' \
  > "$RESULTS_DIR/full-log.files.txt" 2>&1 || true
echo "what,cache,run,ready_s,snapshots_loaded_s,loads_done,applied" > "$RESULTS_DIR/start.csv"
log "full log: node $node holds $fill writes in $entries entries of $NODE_THREADS logs; $RUNS starts per page cache state"
run=1
while [ "$run" -le "$RUNS" ]; do
  for cache in $CACHE; do
    timed_start "$node" full-log "$cache" "$run"
    [ "$(info "$node" | field raft_loads_done)" = 0 ] || die "the node was sent a snapshot in the full log case"
    docker rm -f "scbench-start-$node" >/dev/null
  done
  run=$((run + 1))
done

# 3. Behind by a snapshot: every start from the same state, so that the
# snapshots of the runs hold as much.
behind=$((full * SNAPSHOT_PCT / 100))
log "snapshot: $behind writes while the node is down, $RUNS times, each in a fresh cluster"
run=1
while [ "$run" -le "$RUNS" ]; do
  prepare
  leader="$(wait_leader 1)" || die "the two other nodes have no leader"
  write "$leader" "$behind"
  cuts="$(info "$leader" | field raft_compactions)"
  [ "$cuts" -ge $((2 * NODE_THREADS)) ] \
    || die "the leader cut $cuts logs during $behind writes, fewer than twice its $NODE_THREADS shards: raise SNAPSHOT_PCT"
  timed_start "$node" snapshot warm "$run" "$NODE_THREADS"
  run=$((run + 1))
done

{
  echo "run_id=$RUN_ID"
  echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "docker_server=$(docker version --format '{{.Server.Version}}') docker_kernel=$(docker info --format '{{.KernelVersion}}') storage_driver=$(docker info --format '{{.Driver}}')"
  echo "node_cpus=$NODE_CPUS client_cpus=$CLIENT_CPUS threads=$NODE_THREADS runs=$RUNS cache=$CACHE poll_ms=$POLL_MS"
  echo "raft_snapshot_bytes=$SNAPSHOT_BYTES value_bytes=$VALUE_BYTES wal_sync=always data=docker volumes on the docker host"
  echo "writes_that_fill_a_log=$full (in batches of $BATCH) full_log_writes=$fill full_log_entries=$entries writes_while_down=$behind"
  echo "image: $(docker image inspect --format '{{.Id}}' "$IMAGE")"
  echo "source: $(git -C "$BENCH_DIR" rev-parse HEAD 2>/dev/null || echo unknown)$(git -C "$BENCH_DIR" diff --quiet HEAD -- ../crates ../Cargo.toml ../Cargo.lock 2>/dev/null || echo ' +local changes')"
  echo "machine state at start:"; echo "$STATE_AT_START"
  echo "machine state at end:"; machine_state
  echo "preflight:"; sed 's/^/  /' "$RESULTS_DIR/preflight.txt" 2>/dev/null || echo "  not run"
} > "$RESULTS_DIR/env.txt"

python3 "$BENCH_DIR/verify_tables.py" --start "$RESULTS_DIR" | tee "$RESULTS_DIR/summary.md"
