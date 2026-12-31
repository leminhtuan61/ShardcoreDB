#!/usr/bin/env bash
# Failover time of a ShardcoreDB cluster of three replicated nodes: how long a
# client goes without an accepted write when the leading node goes away in
# the middle of a write load.
#
#   ./bench/failover.sh                         # docker stop, 3 runs
#   HOW=kill RUNS=5 ./bench/failover.sh         # SIGKILL instead
#   HOW=pause ./bench/failover.sh               # the node hangs, its sockets stay open
#   HOW=remove ./bench/failover.sh              # MEMBER REMOVE of the leader
#
# Every run starts the three nodes of docker-compose.cluster.yml on empty data
# directories, finds the node that leads (INFO replication) and then runs, in
# the client container:
#   - a memtier SET load against the leader, as the `set` test of run.sh sends
#     it (it does not follow a leader, so it ends when the leader goes);
#   - a probe: one connection that sends one SET at a time, as fast as the
#     replies come, and writes the time of every reply to probe.log. A reply
#     other than +OK (-READONLY, -TRYAGAIN), a closed connection or no reply
#     within PROBE_TIMEOUT seconds makes it try the next node, without a
#     pause, until one accepts the write.
# LOAD_BEFORE seconds into the load the leader's container is stopped (HOW:
# stop = SIGTERM, kill = SIGKILL, pause = frozen with its connections open),
# or, with HOW=remove, the leader is sent MEMBER REMOVE of itself: it hands
# leadership to another node and says so, and the command is sent to the
# other nodes until one answers +OK, as an operator does it.
# The failover time of the run is a gap between two accepted writes of the
# probe: from the last +OK before it to the first +OK of another node after
# the leader was told to go, on the clock of the client container.
#
# Writes bench/results/<run-id>/failover.csv (one row per run), summary.md and
# env.txt, and per run the probe log, the memtier log and the logs of the
# three nodes. Same pinning and knobs as run.sh with SHARDCOREDB_NODES=3; see
# docker-compose.cluster.yml for the cpusets of nodes 2 and 3.
#
# Requires: docker (with compose v2), python3. Written for bash 3.2+.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUNS="${RUNS:-3}"
HOW="${HOW:-stop}"
LOAD_BEFORE="${LOAD_BEFORE:-5}"       # seconds of load before the leader goes
WATCH_AFTER="${WATCH_AFTER:-10}"      # seconds the probe goes on afterwards
PROBE_TIMEOUT="${PROBE_TIMEOUT:-0.25}"
KEYS="${KEYS:-1000000}"
VALUE_BYTES="${VALUE_BYTES:-32}"
TTL_SECONDS="${TTL_SECONDS:-3600}"
THREADS="${THREADS:-4}"
CLIENTS="${CLIENTS:-25}"
PIPELINE="${PIPELINE:-1}"
SERVER_CPUS="${SERVER_CPUS:-0-1}"
CLIENT_CPUS="${CLIENT_CPUS:-2-7}"
STRICT="${STRICT:-0}"
RUN_ID="${RUN_ID:-failover-$(date +%Y%m%d-%H%M%S)}"
SERVER_ADDR=127.0.0.1

die() { echo "error: $*" >&2; exit 1; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

case "$HOW" in stop|kill|pause|remove) ;; *) die "HOW must be stop, kill, pause or remove, got '$HOW'" ;; esac

cpuset_count() {
  local n=0 part lo hi
  local IFS=','
  for part in $1; do lo="${part%-*}"; hi="${part#*-}"; n=$((n + hi - lo + 1)); done
  echo "$n"
}
SHARDCOREDB_THREADS="${SHARDCOREDB_THREADS:-$(cpuset_count "$SERVER_CPUS")}"
KEY_MIN=100000000000
KEY_MAX=$((KEY_MIN + KEYS - 1))
NODES="shardcoredb shardcoredb-2 shardcoredb-3"
PORTS="7383 7385 7386"

RESULTS_DIR="$BENCH_DIR/results/$RUN_ID"
mkdir -p "$RESULTS_DIR"
export RESULTS_DIR SERVER_CPUS CLIENT_CPUS STRICT SERVER_ADDR SHARDCOREDB_THREADS
compose() {
  docker compose -f "$BENCH_DIR/docker-compose.yml" -f "$BENCH_DIR/docker-compose.cluster.yml" -p scbench "$@"
}

port_of() {
  case "$1" in
    shardcoredb) echo 7383 ;;
    shardcoredb-2) echo 7385 ;;
    shardcoredb-3) echo 7386 ;;
  esac
}

id_of() {
  case "$1" in
    shardcoredb) echo 1 ;;
    shardcoredb-2) echo 2 ;;
    shardcoredb-3) echo 3 ;;
  esac
}

# MEMBER REMOVE of the leader: to the leader, which hands leadership over,
# then to the other nodes in turn until one has removed it.
remove_leader() {
  local id="$1" port="$2" out="$3" other reply
  shift 3
  echo "$port $(resp "$port" "MEMBER REMOVE $id" | head -n 1)" > "$out/remove.replies"
  for _ in $(seq 1 60); do
    for other in "$@"; do
      reply="$(resp "$other" "MEMBER REMOVE $id" | head -n 1)"
      echo "$other $reply" >> "$out/remove.replies"
      case "$reply" in +OK*) return 0 ;; esac
    done
    sleep 0.1
  done
  return 1
}

cleanup() {
  docker unpause scbench-shardcoredb scbench-shardcoredb-2 scbench-shardcoredb-3 >/dev/null 2>&1 || true
  compose down --remove-orphans --timeout 2 >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM

resp() {
  docker exec scbench-client bash -c '
    exec 3<>"/dev/tcp/127.0.0.1/$1" || exit 1
    printf "%s\r\nPING\r\n" "$2" >&3
    timeout 5 sed "/^+PONG/q" <&3' _ "$1" "$2" 2>/dev/null | tr -d '\r' | sed '$d'
}

# The node that leads and serves every shard with both other nodes connected.
wait_leader() {
  local node info
  for _ in $(seq 1 150); do
    for node in $NODES; do
      info="$(resp "$(port_of "$node")" "INFO replication")"
      if echo "$info" | grep -q '^role:master$' \
        && echo "$info" | grep -q "^shards_served:$SHARDCOREDB_THREADS\$" \
        && [ "$(echo "$info" | grep -c '^shard_[0-9]*:role=leader,serving=1,.*,peers_connected=2\(,\|$\)')" = "$SHARDCOREDB_THREADS" ]; then
        echo "$node"
        return 0
      fi
    done
    sleep 0.2
  done
  return 1
}

# The probe. Arguments: the ports, the leader's first; the reply timeout.
# One line per reply: <time> <port> <reply>, with OK for +OK.
# shellcheck disable=SC2016  # the script is for the shell in the container
PROBE='
exec 2>/dev/null
timeout=$1; shift
n=$# i=0 seq=0 open=0
while :; do
  if [ "$open" = 0 ]; then
    eval "port=\${$((i % n + 1))}"
    if ! exec 3<>"/dev/tcp/127.0.0.1/$port"; then
      echo "$EPOCHREALTIME $port NO_CONNECTION"
      i=$((i + 1)); sleep 0.002
      continue
    fi
    open=1
  fi
  seq=$((seq + 1))
  reply=CLOSED
  if printf "SET failover:probe %s\r\n" "$seq" >&3; then
    IFS= read -r -t "$timeout" reply <&3; rc=$?
    if [ "$rc" -gt 128 ]; then reply=NO_REPLY; elif [ "$rc" -ne 0 ]; then reply=CLOSED; fi
  fi
  case "$reply" in
    +OK*) echo "$EPOCHREALTIME $port OK" ;;
    *) echo "$EPOCHREALTIME $port ${reply%%[[:cntrl:]]*}"
       exec 3<&- 3>&-
       open=0; i=$((i + 1)) ;;
  esac
done'

one_run() {
  local run="$1" out rel leader port others node t_stop
  rel="run$run"
  out="$RESULTS_DIR/$rel"
  mkdir -p "$out"
  # shellcheck disable=SC2086  # one word per node
  compose up -d $NODES >/dev/null 2>&1 || die "failed to start the nodes"
  leader="$(wait_leader)" || {
    for node in $NODES; do docker logs "scbench-$node" 2>&1 | tail -n 20 >&2; done
    die "no node came to lead every shard of the cluster"
  }
  port="$(port_of "$leader")"
  others=""
  for node in $NODES; do [ "$node" = "$leader" ] || others="$others $(port_of "$node")"; done
  log "run $run/$RUNS: the leader is $leader (port $port); load, then $HOW after ${LOAD_BEFORE}s"

  docker exec -d --user "$(id -u):$(id -g)" scbench-client bash -c '
    out="/out/$1"; shift
    memtier_benchmark "$@" > "$out/memtier.log" 2>&1' _ "$rel" \
    --server="$SERVER_ADDR" --port="$port" --protocol=redis \
    --threads="$THREADS" --clients="$CLIENTS" --pipeline="$PIPELINE" --data-size="$VALUE_BYTES" \
    --key-prefix="key:" --key-minimum="$KEY_MIN" --key-maximum="$KEY_MAX" \
    --command="SET __key__ __data__ EX $TTL_SECONDS" --command-key-pattern=R \
    --test-time=$((LOAD_BEFORE + WATCH_AFTER)) --hide-histogram
  # shellcheck disable=SC2086  # one word per port
  docker exec -d --user "$(id -u):$(id -g)" scbench-client bash -c '
    out="/out/$1"; shift
    exec bash -c "$0" _ "$@" > "$out/probe.log"' "$PROBE" "$rel" "$PROBE_TIMEOUT" "$port" $others

  sleep "$LOAD_BEFORE"
  resp "$port" "INFO replication" > "$out/info_replication.before" || true
  t_stop="$(docker exec scbench-client bash -c 'echo $EPOCHREALTIME')"
  if [ "$HOW" = remove ]; then
    # shellcheck disable=SC2086  # one word per port
    remove_leader "$(id_of "$leader")" "$port" "$out" $others || log "run $run: node $(id_of "$leader") was not removed"
  else
    docker "$HOW" "scbench-$leader" >/dev/null
  fi
  sleep "$WATCH_AFTER"
  docker exec scbench-client pkill -f 'failover:probe' >/dev/null 2>&1 || true
  docker exec scbench-client pkill memtier_benchmark >/dev/null 2>&1 || true
  [ "$HOW" != pause ] || docker unpause "scbench-$leader" >/dev/null 2>&1 || true
  for node in $NODES; do
    docker logs "scbench-$node" > "$out/server.$node.log" 2>&1 || true
    [ "$node" = "$leader" ] || resp "$(port_of "$node")" "INFO replication" > "$out/info_replication.$node.after" || true
  done
  echo "how=$HOW leader=$leader leader_port=$port stop_sent=$t_stop" > "$out/meta"
  compose rm -sfv $NODES >/dev/null 2>&1 || true
}

machine_state() {
  echo "  load_average=$(uptime | sed 's/.*load average[s]*: *//')"
  docker stats --no-stream --format 'container {{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' 2>/dev/null \
    | sed 's/^/  /' || true
}

log "results -> $RESULTS_DIR"
cleanup
"$BENCH_DIR/preflight.sh" "$RESULTS_DIR" || die "preflight failed"
compose build shardcoredb >&2 || die "failed to build the server image"
compose up -d client >/dev/null 2>&1 || die "failed to start client container"
{
  echo "run_id=$RUN_ID"
  echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "how=$HOW runs=$RUNS load_before=${LOAD_BEFORE}s watch_after=${WATCH_AFTER}s probe_timeout=${PROBE_TIMEOUT}s"
  echo "server_cpus=$SERVER_CPUS node2_cpus=${SHARDCOREDB_NODE2_CPUS:-$SERVER_CPUS} node3_cpus=${SHARDCOREDB_NODE3_CPUS:-$SERVER_CPUS} client_cpus=$CLIENT_CPUS threads=$SHARDCOREDB_THREADS"
  echo "load: keys=$KEYS value_bytes=$VALUE_BYTES conns=$((THREADS * CLIENTS)) pipeline=$PIPELINE wal_sync=${SHARDCOREDB_WAL_SYNC:-always} raft_snapshot_bytes=${SHARDCOREDB_RAFT_SNAPSHOT_BYTES:-67108864}"
  echo "source: $(git -C "$BENCH_DIR" rev-parse HEAD 2>/dev/null || echo unknown)$(git -C "$BENCH_DIR" diff --quiet HEAD -- ../crates ../Cargo.toml ../Cargo.lock 2>/dev/null || echo ' +local changes')"
  echo "machine state at start:"
  machine_state
} > "$RESULTS_DIR/env.txt"

run=1
while [ "$run" -le "$RUNS" ]; do
  one_run "$run"
  run=$((run + 1))
done
{ echo "machine state at end:"; machine_state; } >> "$RESULTS_DIR/env.txt"

python3 - "$RESULTS_DIR" "$RUNS" <<'EOF'
import csv, os, sys
from statistics import median

results, runs = sys.argv[1], int(sys.argv[2])
rows = []
for run in range(1, runs + 1):
    d = os.path.join(results, f"run{run}")
    meta = dict(f.split("=", 1) for f in open(os.path.join(d, "meta")).read().split())
    stop = float(meta["stop_sent"])
    # (time, port, reply); the failover is the gap between two accepted
    # writes that ends with the first one another node accepts after the
    # leader was told to go. (A leader that is removed hands over within
    # milliseconds: the longest gap of such a run is somewhere else.)
    probes = []
    for line in open(os.path.join(d, "probe.log"), errors="replace"):
        parts = line.split(None, 2)
        if len(parts) == 3:
            try:
                probes.append((float(parts[0]), parts[1], parts[2].strip()))
            except ValueError:
                pass
    oks = [p for p in probes if p[2] == "OK"]
    gap = None
    for before, after in zip(oks, oks[1:]):
        if after[0] > stop and after[1] != meta["leader_port"]:
            gap = (before, after)
            break
    row = {"run": run, "how": meta["how"], "leader_port": meta["leader_port"]}
    if gap is None:
        row.update(new_leader_port="", failover_ms="", stop_to_first_write_ms="", refused="", writes_before="",
                   writes_after="")
    else:
        between = [p for p in probes if gap[0][0] < p[0] < gap[1][0]]
        kinds = {}
        for p in between:
            kind = p[2].split()[0] if p[2] else "?"
            kinds[kind] = kinds.get(kind, 0) + 1
        row.update(
            new_leader_port=gap[1][1],
            failover_ms=round((gap[1][0] - gap[0][0]) * 1000, 1),
            stop_to_first_write_ms=round((gap[1][0] - stop) * 1000, 1),
            refused=" ".join(f"{k}={v}" for k, v in sorted(kinds.items())),
            writes_before=sum(1 for p in oks if p[0] <= gap[0][0]),
            writes_after=sum(1 for p in oks if p[0] >= gap[1][0]),
        )
    rows.append(row)

fields = ["run", "how", "leader_port", "new_leader_port", "failover_ms", "stop_to_first_write_ms",
          "refused", "writes_before", "writes_after"]
with open(os.path.join(results, "failover.csv"), "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=fields)
    w.writeheader()
    w.writerows(rows)
lines = [
    "| run | how | leader | new leader | failover ms | from the stop command ms | probe replies in between |",
    "|---|---|---|---|---|---|---|",
]
for r in rows:
    lines.append(f"| {r['run']} | {r['how']} | {r['leader_port']} | {r['new_leader_port'] or 'none'} | "
                 f"{r['failover_ms']} | {r['stop_to_first_write_ms']} | {r['refused']} |")
done = [r["failover_ms"] for r in rows if r["failover_ms"] != ""]
if done:
    lines.append("")
    lines.append(f"failover ms: median {median(done):.1f}, worst {max(done)}, best {min(done)} "
                 f"({len(done)} of {len(rows)} runs found a new leader)")
text = "\n".join(lines) + "\n"
open(os.path.join(results, "summary.md"), "w").write(text)
print(text)
EOF
