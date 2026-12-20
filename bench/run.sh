#!/usr/bin/env bash
# OverkillDB benchmark harness: one command -> baseline table + raw CSV.
#
#   ./bench/run.sh                       # all targets, RUNS=2
#   TARGETS=valkey RUNS=1 DURATION=10 ./bench/run.sh
#
# For every run and every target (one server at a time):
#   start server pinned to SERVER_CPUS -> load KEYS keys (with TTL) -> warm up
#   -> run each test for DURATION seconds from a memtier client pinned to
#   CLIENT_CPUS -> stop server.
# Raw artifacts land in bench/results/<run-id>/; bench/report.py turns them into
# results.csv + summary.md and prints the table.
#
# Requires: docker (with compose v2), python3. Works unchanged on Linux and on
# Docker Desktop (where "the host" is the Linux VM). Written for bash 3.2+.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$BENCH_DIR/docker-compose.yml"

# ---- knobs (override via environment) ---------------------------------------
TARGETS="${TARGETS:-redis-1t redis valkey dragonfly}"
RUNS="${RUNS:-2}"                 # full repetitions; >=2 to report run-to-run spread
TESTS="${TESTS:-get set mixed}"   # get = 0:1, set = 1:0 (with TTL), mixed = 1:10
DURATION="${DURATION:-30}"        # seconds per measured test
WARMUP="${WARMUP:-5}"             # seconds of unrecorded mixed traffic before tests
KEYS="${KEYS:-1000000}"           # keyspace size, fully loaded before the tests
VALUE_BYTES="${VALUE_BYTES:-32}"
CLIENTS="${CLIENTS:-25}"          # connections per memtier thread
PIPELINE="${PIPELINE:-1}"
TTL_RANGE="${TTL_RANGE:-3600-7200}" # every SET carries a TTL (the workload of interest is keys with a TTL); long enough that nothing expires mid-run
RUN_ID="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"

# Keys are "key:" + 12 digits = exactly 16 bytes.
KEY_PREFIX="key:"
KEY_MIN=100000000000
KEY_MAX=$((KEY_MIN + KEYS - 1))
KEY_BYTES=16

die() { echo "error: $*" >&2; exit 1; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

command -v docker >/dev/null || die "docker not found"
command -v python3 >/dev/null || die "python3 not found"
docker info >/dev/null 2>&1 || die "docker daemon not reachable"

# Number of CPUs in a cpuset string such as "0-3,6".
cpuset_count() {
  local n=0 part lo hi
  local IFS=','
  for part in $1; do
    lo="${part%-*}"; hi="${part#*-}"
    n=$((n + hi - lo + 1))
  done
  echo "$n"
}

# ---- core split --------------------------------------------------------------
# Server gets the first quarter of the CPUs docker sees, memtier the rest.
# memtier burns more CPU per request than the servers do, so an even split
# leaves the client as the bottleneck (measured with 4+4 on 8 CPUs: 70-80%
# client CPU and every target flat-lining near the same QPS). See bench/README.md.
NCPU="$(docker info --format '{{.NCPU}}')"
[ "$NCPU" -ge 2 ] || die "need at least 2 CPUs to separate server and client"
QUARTER=$((NCPU / 4))
[ "$QUARTER" -ge 1 ] || QUARTER=1
SERVER_CPUS="${SERVER_CPUS:-0-$((QUARTER - 1))}"
CLIENT_CPUS="${CLIENT_CPUS:-$QUARTER-$((NCPU - 1))}"
SERVER_NCPU="$(cpuset_count "$SERVER_CPUS")"
CLIENT_NCPU="$(cpuset_count "$CLIENT_CPUS")"
THREADS="${THREADS:-$CLIENT_NCPU}"                 # memtier threads = client cores
CONNS=$((THREADS * CLIENTS))

# Thread count per target. Every target gets the same SERVER_NCPU cores; the
# setting that makes best use of them differs (swept, see bench/README.md):
#   dragonfly: one proactor per core.
#   valkey:    io-threads = cores (the count includes the main thread; its I/O
#              threads busy-poll, so one more than cores halves throughput).
#   redis:     io-threads = cores + 1 (with io-threads = cores it stayed at
#              ~1.1 busy cores; +1 is what actually fills them).
#   redis-1t:  stock Redis, io-threads 1, pinned to the first server core only.
SINGLE_CPU="${SERVER_CPUS%%[-,]*}"
export SERVER_CPUS CLIENT_CPUS SINGLE_CPU
export REDIS_IO_THREADS="${REDIS_IO_THREADS:-$((SERVER_NCPU + 1))}"
export VALKEY_IO_THREADS="${VALKEY_IO_THREADS:-$SERVER_NCPU}"
export DRAGONFLY_THREADS="${DRAGONFLY_THREADS:-$SERVER_NCPU}"

RESULTS_DIR="$BENCH_DIR/results/$RUN_ID"
export RESULTS_DIR
mkdir -p "$RESULTS_DIR"

compose() { docker compose -f "$COMPOSE_FILE" -p okbench "$@"; }

port_of() {
  case "$1" in
    redis) echo 7379 ;;
    valkey) echo 7380 ;;
    dragonfly) echo 7381 ;;
    redis-1t) echo 7382 ;;
    *) die "unknown target '$1' (add it to docker-compose.yml and port_of)" ;;
  esac
}

# cpuset a target's server is pinned to.
cpus_of() {
  case "$1" in
    redis-1t) echo "$SINGLE_CPU" ;;
    *) echo "$SERVER_CPUS" ;;
  esac
}

threads_of() {
  case "$1" in
    redis-1t) echo 1 ;;
    redis) echo "$REDIS_IO_THREADS" ;;
    valkey) echo "$VALKEY_IO_THREADS" ;;
    dragonfly) echo "$DRAGONFLY_THREADS" ;;
  esac
}

cleanup() {
  compose down --remove-orphans --timeout 2 >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# Send one inline RESP command from the client container, print the raw reply.
# Uses bash /dev/tcp so no target-specific CLI is needed.
resp() {
  local port="$1" cmd="$2"
  docker exec okbench-client bash -c '
    exec 3<>"/dev/tcp/127.0.0.1/$1" || exit 1
    printf "%s\r\n" "$2" >&3
    timeout 1 cat <&3 || true' _ "$port" "$cmd" 2>/dev/null | tr -d '\r'
}

wait_ready() {
  local port="$1"
  for _ in $(seq 1 100); do
    if [ "$(resp "$port" PING | head -n 1)" = "+PONG" ]; then return 0; fi
    sleep 0.2
  done
  return 1
}

# RSS + CPU ticks of the server process, read from /proc inside its container.
# Summed over every process whose comm matches, so wrappers (tini) don't matter.
server_snapshot() {
  local target="$1" out="$2"
  docker exec "okbench-$target" sh -c '
    for d in /proc/[0-9]*; do
      read -r comm < "$d/comm" 2>/dev/null || continue
      case "$comm" in
        redis-server|valkey-server|dragonfly)
          grep -E "^Vm(RSS|HWM):" "$d/status"
          echo "TICKS $(cut -d" " -f14,15 "$d/stat")"
          ;;
      esac
    done
    echo "TS $(date +%s.%N)"' > "$out"
  grep -q '^VmRSS:' "$out" || die "could not read server RSS for $target"
}

# Run memtier inside the pinned client container. Records its own user+sys CPU
# time (shell `times`) and wall time so client saturation is visible.
memtier() {
  local rel="$1"; shift
  docker exec --user "$(id -u):$(id -g)" okbench-client bash -c '
    out="/out/$1"; shift
    start=$(date +%s.%N)
    memtier_benchmark "$@" > "$out/memtier.log" 2>&1
    rc=$?
    end=$(date +%s.%N)
    { times; echo "WALL $start $end"; } > "$out/client.times"
    exit $rc' _ "$rel" "$@"
}

# One measured (or load) step: snapshot server, run memtier, snapshot again.
step() {
  local run="$1" target="$2" test="$3"; shift 3
  local rel="run$run/$target/$test" port
  port="$(port_of "$target")"
  mkdir -p "$RESULTS_DIR/$rel"
  cat > "$RESULTS_DIR/$rel/meta" <<EOF
run_id=$RUN_ID
run=$run
target=$target
image=$(docker inspect --format '{{.Config.Image}}' "okbench-$target")
test=$test
server_cpus=$(cpus_of "$target")
server_ncpu=$(cpuset_count "$(cpus_of "$target")")
server_threads=$(threads_of "$target")
client_cpus=$CLIENT_CPUS
client_ncpu=$CLIENT_NCPU
threads=$THREADS
clients=$CLIENTS
conns=$CONNS
pipeline=$PIPELINE
key_bytes=$KEY_BYTES
value_bytes=$VALUE_BYTES
keys=$KEYS
EOF
  server_snapshot "$target" "$RESULTS_DIR/$rel/server.before"
  if ! memtier "$rel" \
    --server=127.0.0.1 --port="$port" --protocol=redis \
    --threads="$THREADS" --clients="$CLIENTS" --pipeline="$PIPELINE" \
    --data-size="$VALUE_BYTES" \
    --key-prefix="$KEY_PREFIX" --key-minimum="$KEY_MIN" --key-maximum="$KEY_MAX" \
    --print-percentiles=50,99,99.9 --hide-histogram \
    --json-out-file="/out/$rel/memtier.json" \
    "$@"; then
    tail -n 20 "$RESULTS_DIR/$rel/memtier.log" >&2 || true
    die "memtier failed: $rel"
  fi
  server_snapshot "$target" "$RESULTS_DIR/$rel/server.after"
}

write_env() {
  {
    echo "run_id=$RUN_ID"
    echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "host_os=$(uname -srm)"
    echo "docker_server=$(docker version --format '{{.Server.Version}}')"
    echo "docker_os=$(docker info --format '{{.OperatingSystem}}')"
    echo "docker_kernel=$(docker info --format '{{.KernelVersion}}')"
    echo "docker_ncpu=$NCPU"
    echo "docker_mem_bytes=$(docker info --format '{{.MemTotal}}')"
    echo "host_cpu=$(sysctl -n machdep.cpu.brand_string 2>/dev/null || grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- || echo unknown)"
    echo "thp=$(docker exec okbench-client cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null || echo unknown)"
    echo "memtier=$(docker exec okbench-client memtier_benchmark --version | head -n 1)"
    echo "server_cpus=$SERVER_CPUS client_cpus=$CLIENT_CPUS single_cpu(redis-1t)=$SINGLE_CPU"
    echo "threads: redis-1t_io=1 redis_io=$REDIS_IO_THREADS valkey_io=$VALKEY_IO_THREADS dragonfly=$DRAGONFLY_THREADS memtier=$THREADS"
    echo "workload: keys=$KEYS key_bytes=$KEY_BYTES value_bytes=$VALUE_BYTES ttl_range=$TTL_RANGE conns=$CONNS pipeline=$PIPELINE duration=$DURATION warmup=$WARMUP runs=$RUNS"
    echo "images:"
    compose config --images | sort | while read -r img; do
      echo "  $img $(docker image inspect --format '{{index .RepoDigests 0}}' "$img" 2>/dev/null || echo '?')"
    done
  } > "$RESULTS_DIR/env.txt"
}

bench_target() {
  local run="$1" target="$2" port test dbsize
  port="$(port_of "$target")"
  log "run $run/$RUNS  $target: start (cpus $(cpus_of "$target"), threads $(threads_of "$target"))"
  compose up -d "$target" >/dev/null 2>&1 || die "failed to start $target"
  wait_ready "$port" || { docker logs "okbench-$target" 2>&1 | tail -n 20 >&2; die "$target not ready"; }
  mkdir -p "$RESULTS_DIR/run$run/$target"
  server_snapshot "$target" "$RESULTS_DIR/run$run/$target/server.empty"

  log "run $run/$RUNS  $target: load $KEYS keys"
  # P:P = each connection walks its own slice of the key range; allkeys = every key once.
  step "$run" "$target" load --ratio=1:0 --key-pattern=P:P --requests=allkeys --expiry-range="$TTL_RANGE"
  dbsize="$(resp "$port" DBSIZE | head -n 1)"
  [ "$dbsize" = ":$KEYS" ] || die "$target: expected $KEYS keys after load, DBSIZE says '$dbsize'"
  resp "$port" "INFO memory" > "$RESULTS_DIR/run$run/$target/info_memory.txt" || true

  if [ "$WARMUP" -gt 0 ]; then
    mkdir -p "$RESULTS_DIR/run$run/$target/warmup"
    memtier "run$run/$target/warmup" --server=127.0.0.1 --port="$port" \
      --threads="$THREADS" --clients="$CLIENTS" --pipeline="$PIPELINE" --data-size="$VALUE_BYTES" \
      --key-prefix="$KEY_PREFIX" --key-minimum="$KEY_MIN" --key-maximum="$KEY_MAX" \
      --ratio=1:10 --key-pattern=R:R --expiry-range="$TTL_RANGE" --test-time="$WARMUP" --hide-histogram \
      || die "warmup failed for $target"
  fi

  for test in $TESTS; do
    [ "$test" = none ] || log "run $run/$RUNS  $target: $test (${DURATION}s)"
    case "$test" in
      get)   step "$run" "$target" get   --ratio=0:1  --key-pattern=R:R --test-time="$DURATION" ;;
      set)   step "$run" "$target" set   --ratio=1:0  --key-pattern=R:R --test-time="$DURATION" --expiry-range="$TTL_RANGE" ;;
      mixed) step "$run" "$target" mixed --ratio=1:10 --key-pattern=R:R --test-time="$DURATION" --expiry-range="$TTL_RANGE" ;;
      none)  ;; # load only, e.g. to measure memory at a larger KEYS
      *) die "unknown test '$test'" ;;
    esac
  done

  # Full INFO at the end: raw evidence for questions the CSV cannot answer
  # (e.g. Valkey's io_threaded_* counters show whether I/O threads did any work).
  resp "$port" INFO > "$RESULTS_DIR/run$run/$target/info_end.txt" || true
  docker logs "okbench-$target" > "$RESULTS_DIR/run$run/$target/server.log" 2>&1 || true
  compose rm -sf "$target" >/dev/null 2>&1 || true
}

log "results -> $RESULTS_DIR"
log "server cpus $SERVER_CPUS ($SERVER_NCPU), client cpus $CLIENT_CPUS ($CLIENT_NCPU), $CONNS connections, pipeline $PIPELINE"
cleanup
compose up -d client >/dev/null 2>&1 || die "failed to start client container"
write_env

run=1
while [ "$run" -le "$RUNS" ]; do
  for target in $TARGETS; do
    bench_target "$run" "$target"
  done
  run=$((run + 1))
done

python3 "$BENCH_DIR/report.py" "$RESULTS_DIR"
