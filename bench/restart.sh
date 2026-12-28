#!/usr/bin/env bash
# Restart time: how long a server takes from the start of its process until it
# serves a data set it loads from a snapshot, and how large that snapshot is.
#
#   ./bench/restart.sh                                   # 10,000,000 keys, 3 runs
#   KEYS=100000 RUNS=1 ./bench/restart.sh                # a quick check
#
# For every target (shardcoredb, valkey), once: start the server with a
# snapshot directory on a docker volume of its own, load KEYS keys (16-byte
# keys, VALUE_BYTES-byte values, every key with a TTL of TTL_SECONDS, the load
# of run.sh), SAVE, record the files, stop the server.
# Then RUNS times, targets interleaved, once per page cache state in CACHE:
#   cold  = the docker host's page cache is dropped first (sync; echo 3 >
#           /proc/sys/vm/drop_caches), so the snapshot is read from disk;
#   warm  = the snapshot file is in the page cache (it was just read or written).
# a fresh server container starts on the same volume, the server as its first
# process; a poller in the client container opens a connection and sends PING
# every POLL_MS until the answer is +PONG (Valkey answers -LOADING while it
# loads). Restart time = the kernel's uptime when that +PONG came minus the
# start time of the server process (/proc/<pid>/stat, in clock ticks since
# boot): both on the docker host's clock, to 10 ms. DBSIZE must then be KEYS.
#
# Writes bench/results/<run-id>/: restart.csv (one row per run, target and
# cache state), summary.md, env.txt, and per row the server log and the RSS of
# the server once it serves. Same pinning as run.sh: the server on SERVER_CPUS,
# the client and poller on CLIENT_CPUS. Takes the containers' names from
# docker-compose.yml and a volume scbench-restart-<target>, which it removes at
# the end unless KEEP_VOLUMES=1.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGETS="${TARGETS:-shardcoredb valkey}"
RUNS="${RUNS:-3}"
KEYS="${KEYS:-10000000}"
VALUE_BYTES="${VALUE_BYTES:-32}"
# Long enough that no key expires between the load and the last restart.
TTL_SECONDS="${TTL_SECONDS:-86400}"
CACHE="${CACHE:-cold warm}"
POLL_MS="${POLL_MS:-5}"
THREADS="${THREADS:-6}"
CLIENTS="${CLIENTS:-25}"
SERVER_CPUS="${SERVER_CPUS:-0-1}"
CLIENT_CPUS="${CLIENT_CPUS:-2-7}"
KEEP_VOLUMES="${KEEP_VOLUMES:-0}"
STRICT="${STRICT:-0}"
RUN_ID="${RUN_ID:-restart-$(date +%Y%m%d-%H%M%S)}"
SERVER_ADDR=127.0.0.1

die() { echo "error: $*" >&2; exit 1; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

cpuset_count() {
  local n=0 part lo hi
  local IFS=','
  for part in $1; do lo="${part%-*}"; hi="${part#*-}"; n=$((n + hi - lo + 1)); done
  echo "$n"
}
SERVER_NCPU="$(cpuset_count "$SERVER_CPUS")"
SHARDCOREDB_THREADS="${SHARDCOREDB_THREADS:-$SERVER_NCPU}"
VALKEY_IO_THREADS="${VALKEY_IO_THREADS:-$SERVER_NCPU}"
CONNS=$((THREADS * CLIENTS))
KEY_MIN=100000000000
KEY_MAX=$((KEY_MIN + KEYS - 1))

RESULTS_DIR="$BENCH_DIR/results/$RUN_ID"
mkdir -p "$RESULTS_DIR"
export RESULTS_DIR SERVER_CPUS CLIENT_CPUS STRICT SERVER_ADDR
compose() { docker compose -f "$BENCH_DIR/docker-compose.yml" -p scbench "$@"; }

port_of() { case "$1" in shardcoredb) echo 7383 ;; valkey) echo 7380 ;; *) die "unknown target '$1'" ;; esac; }
image_of() { case "$1" in shardcoredb) echo scbench-shardcoredb:local ;; valkey) echo valkey/valkey:9.2.2 ;; esac; }

# The server's command line: the flags of docker-compose.yml, with the
# snapshot directory /data.
server_cmd() {
  case "$1" in
    shardcoredb) echo "shardcoredb --port 7383 --bind $SERVER_ADDR --threads $SHARDCOREDB_THREADS --exact-queue-size --snapshot-dir /data" ;;
    valkey) echo "valkey-server --port 7380 --bind $SERVER_ADDR --save '' --appendonly no --io-threads $VALKEY_IO_THREADS --latency-tracking no --protected-mode no --dir /data --dbfilename dump.rdb" ;;
  esac
}

cleanup() {
  for t in $TARGETS; do docker rm -f "scbench-$t" >/dev/null 2>&1 || true; done
  compose down --remove-orphans --timeout 2 >/dev/null 2>&1 || true
  if [ "$KEEP_VOLUMES" != 1 ]; then
    for t in $TARGETS; do docker volume rm "scbench-restart-$t" >/dev/null 2>&1 || true; done
  fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# Start a server container on the volume, the server as process 1.
start_server() {
  local target="$1"
  docker run -d --name "scbench-$target" --network host --cpuset-cpus "$SERVER_CPUS" \
    --ulimit nofile=65535 --ulimit memlock=-1 --security-opt seccomp=unconfined \
    -v "scbench-restart-$target:/data" --entrypoint sh "$(image_of "$target")" \
    -c "exec $(server_cmd "$target")" >/dev/null
}

resp() {
  docker exec scbench-client bash -c '
    exec 3<>"/dev/tcp/127.0.0.1/$1" || exit 1
    printf "%s\r\nPING\r\n" "$2" >&3
    timeout 600 sed "/^+PONG/q" <&3' _ "$1" "$2" 2>/dev/null | tr -d '\r' | sed '$d'
}

# Print the kernel uptime (seconds since boot) at the first +PONG on the
# port, polling every POLL_MS.
# shellcheck disable=SC2016  # the script is for the shell in the container
POLLER='
exec 2>/dev/null
port=$1 ms=$2
interval=$(awk -v m="$ms" "BEGIN { printf \"%.3f\", m / 1000 }")
while :; do
  if exec 3<>"/dev/tcp/127.0.0.1/$port" 2>/dev/null; then
    printf "PING\r\n" >&3
    r=$(timeout 2 head -c 5 <&3)
    exec 3<&- 3>&-
    if [ "$r" = "+PONG" ]; then cut -d" " -f1 /proc/uptime; exit 0; fi
  fi
  sleep "$interval"
done'

rss_mb() {
  docker exec "scbench-$1" sh -c 'for d in /proc/[0-9]*; do
      read -r c < "$d/comm" 2>/dev/null || continue
      case "$c" in shardcoredb|valkey-server) sed -n "s/^VmRSS:[[:space:]]*\([0-9]*\).*/\1/p" "$d/status" ;; esac
    done' | awk '{ s += $1 } END { printf "%.1f", s / 1024 }'
}

# Load the keys into a fresh server on an empty volume, SAVE, stop.
prepare() {
  local target="$1" port t0 t1 dbsize
  port="$(port_of "$target")"
  docker volume rm "scbench-restart-$target" >/dev/null 2>&1 || true
  docker volume create "scbench-restart-$target" >/dev/null
  start_server "$target"
  docker exec scbench-client bash -c "$POLLER" _ "$port" "$POLL_MS" >/dev/null
  mkdir -p "$RESULTS_DIR/prepare/$target"
  log "$target: load $KEYS keys"
  docker exec --user "$(id -u):$(id -g)" scbench-client memtier_benchmark \
    --server=127.0.0.1 --port="$port" --protocol=redis --threads="$THREADS" --clients="$CLIENTS" \
    --data-size="$VALUE_BYTES" --key-prefix=key: --key-minimum="$KEY_MIN" --key-maximum="$KEY_MAX" \
    --command="SET __key__ __data__ EX $TTL_SECONDS" --command-key-pattern=P \
    --requests=$(((KEYS + CONNS - 1) / CONNS)) --hide-histogram \
    > "$RESULTS_DIR/prepare/$target/memtier.log" 2>&1 || die "$target: the load failed"
  dbsize="$(resp "$port" DBSIZE | head -n 1)"
  [ "$dbsize" = ":$KEYS" ] || die "$target: expected $KEYS keys after the load, DBSIZE says '$dbsize'"
  rss_mb "$target" > "$RESULTS_DIR/prepare/$target/rss_mb_after_load"
  log "$target: SAVE"
  t0="$(python3 -c "import time; print(time.time())")"
  resp "$port" SAVE > "$RESULTS_DIR/prepare/$target/save.reply"
  t1="$(python3 -c "import time; print(time.time())")"
  grep -q '^+OK' "$RESULTS_DIR/prepare/$target/save.reply" || die "$target: SAVE failed: $(cat "$RESULTS_DIR/prepare/$target/save.reply")"
  echo "$t0 $t1" > "$RESULTS_DIR/prepare/$target/save.times"
  # shellcheck disable=SC2016  # for the shell in the container
  docker exec "scbench-$target" sh -c 'ls -ln /data; echo "TOTAL_BYTES $(du -sb /data | cut -f1)"; df -k /data' \
    > "$RESULTS_DIR/prepare/$target/files.txt"
  docker logs "scbench-$target" > "$RESULTS_DIR/prepare/$target/server.log" 2>&1 || true
  docker rm -f "scbench-$target" >/dev/null
}

drop_caches() {
  docker run --rm --privileged scbench-tools:local sh -c 'sync; echo 3 > /proc/sys/vm/drop_caches'
}

# One restart: returns a CSV row.
restart_once() {
  local run="$1" target="$2" cache="$3" port dir t0 t1 dbsize rss poll_pid ticks
  port="$(port_of "$target")"
  dir="$RESULTS_DIR/run$run/$target-$cache"
  mkdir -p "$dir"
  if [ "$cache" = cold ]; then drop_caches; fi
  docker exec scbench-client bash -c "$POLLER" _ "$port" "$POLL_MS" > "$dir/serving.time" &
  poll_pid=$!
  start_server "$target"
  wait "$poll_pid" || die "$target: the poller failed"
  t1="$(cat "$dir/serving.time")"
  # Field 22 of /proc/<pid>/stat: start time in clock ticks after boot.
  ticks="$(docker exec "scbench-$target" sh -c 'cut -d" " -f22 /proc/1/stat')"
  t0="$(awk -v t="$ticks" -v hz="$CLK_TCK" 'BEGIN { printf "%.2f", t / hz }')"
  dbsize="$(resp "$port" DBSIZE | head -n 1)"
  rss="$(rss_mb "$target")"
  resp "$port" INFO > "$dir/info.txt" || true
  docker logs "scbench-$target" > "$dir/server.log" 2>&1 || true
  docker rm -f "scbench-$target" >/dev/null
  [ "$dbsize" = ":$KEYS" ] || die "$target: expected $KEYS keys after the restart, DBSIZE says '$dbsize'"
  echo "$RUN_ID,$run,$target,$cache,$t0,$t1,$(awk -v a="$t0" -v b="$t1" 'BEGIN { printf "%.3f", b - a }'),${dbsize#:},$rss"
}

machine_state() {
  echo "  load_average=$(uptime | sed 's/.*load average[s]*: *//')"
  docker stats --no-stream --format 'container {{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' 2>/dev/null | sed 's/^/  /' || true
}

log "results -> $RESULTS_DIR"
cleanup
"$BENCH_DIR/preflight.sh" "$RESULTS_DIR" || die "preflight failed"
compose build shardcoredb >&2 || die "failed to build the shardcoredb image"
docker pull -q valkey/valkey:9.2.2 >/dev/null 2>&1 || true
RESULTS_DIR="$RESULTS_DIR" compose up -d client >/dev/null 2>&1 || die "failed to start the client container"
STATE_AT_START="$(machine_state)"

for target in $TARGETS; do prepare "$target"; done

CLK_TCK="$(docker exec scbench-client getconf CLK_TCK)"
echo "run_id,run,target,cache,start_uptime_s,serving_uptime_s,restart_s,dbsize,rss_mb" > "$RESULTS_DIR/restart.csv"
run=1
while [ "$run" -le "$RUNS" ]; do
  for target in $TARGETS; do
    for cache in $CACHE; do
      log "run $run/$RUNS  $target: restart, $cache page cache"
      row="$(restart_once "$run" "$target" "$cache")"
      echo "$row" >> "$RESULTS_DIR/restart.csv"
      log "  $(echo "$row" | cut -d, -f7) s to serve, RSS $(echo "$row" | cut -d, -f9) MB"
    done
  done
  run=$((run + 1))
done

{
  echo "run_id=$RUN_ID"
  echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "host_os=$(uname -srm)"
  echo "docker_server=$(docker version --format '{{.Server.Version}}')"
  echo "docker_kernel=$(docker info --format '{{.KernelVersion}}')"
  echo "docker_ncpu=$(docker info --format '{{.NCPU}}') docker_mem_bytes=$(docker info --format '{{.MemTotal}}')"
  echo "server_cpus=$SERVER_CPUS client_cpus=$CLIENT_CPUS shardcoredb_threads=$SHARDCOREDB_THREADS valkey_io_threads=$VALKEY_IO_THREADS"
  echo "workload: keys=$KEYS key_bytes=16 value_bytes=$VALUE_BYTES ttl_seconds=$TTL_SECONDS load_conns=$CONNS runs=$RUNS cache=$CACHE poll_ms=$POLL_MS"
  for target in $TARGETS; do
    echo "command $target: $(server_cmd "$target")"
    echo "image $target: $(docker image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{else}}{{.Id}}{{end}}' "$(image_of "$target")")"
  done
  echo "source: $(git -C "$BENCH_DIR" rev-parse HEAD 2>/dev/null || echo unknown)$(git -C "$BENCH_DIR" diff --quiet HEAD -- ../crates ../Cargo.toml ../Cargo.lock 2>/dev/null || echo ' +local changes')"
  echo "machine state at start:"; echo "$STATE_AT_START"
  echo "machine state at end:"; machine_state
  echo "preflight:"; sed 's/^/  /' "$RESULTS_DIR/preflight.txt" 2>/dev/null || echo "  not run"
} > "$RESULTS_DIR/env.txt"

python3 - "$RESULTS_DIR" <<'EOF' | tee "$RESULTS_DIR/summary.md"
import csv, re, sys
from pathlib import Path
from statistics import median
d = Path(sys.argv[1])
rows = list(csv.DictReader((d / "restart.csv").open()))
print("Restart time from process start to the first +PONG, seconds, median [min..max]:\n")
print("| server | page cache | runs | restart s | RSS MB serving | snapshot bytes | SAVE s |")
print("|---|---|---:|---:|---:|---:|---:|")
for target in dict.fromkeys(r["target"] for r in rows):
    files = (d / "prepare" / target / "files.txt").read_text()
    size = int(re.search(r"TOTAL_BYTES (\d+)", files).group(1))
    t0, t1 = map(float, (d / "prepare" / target / "save.times").read_text().split())
    for cache in dict.fromkeys(r["cache"] for r in rows):
        g = [r for r in rows if r["target"] == target and r["cache"] == cache]
        s = [float(r["restart_s"]) for r in g]
        rss = median(float(r["rss_mb"]) for r in g)
        print(f"| `{target}` | {cache} | {len(g)} | {median(s):.2f} [{min(s):.2f}..{max(s):.2f}] | {rss:,.0f} | {size:,} | {t1 - t0:.2f} |")
EOF
