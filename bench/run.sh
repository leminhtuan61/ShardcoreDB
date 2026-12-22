#!/usr/bin/env bash
# OverkillDB benchmark harness: one command -> comparison table + raw CSV.
#
#   ./bench/run.sh                       # all targets, RUNS=2
#   TARGETS=valkey RUNS=1 DURATION=10 ./bench/run.sh
#
# For every run and every target (one server at a time):
#   start server pinned to SERVER_CPUS -> load KEYS keys (with TTL) -> warm up
#   -> run each test for DURATION seconds from a memtier client pinned to
#   CLIENT_CPUS -> stop server. A test whose command the server does not
#   implement is skipped for that target and listed in the summary.
# Raw artifacts land in bench/results/<run-id>/; bench/report.py turns them into
# results.csv + summary.md and prints the table.
#
# Requires: docker (with compose v2), python3. Works unchanged on Linux and on
# Docker Desktop (where "the host" is the Linux VM). Written for bash 3.2+.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$BENCH_DIR/docker-compose.yml"

# ---- knobs (override via environment) ---------------------------------------
TARGETS="${TARGETS:-overkilldb redis-1t redis valkey dragonfly kevy}"
RUNS="${RUNS:-2}"                 # full repetitions; >=2 to report run-to-run spread
# get = 0:1, set = 1:0 (with TTL), mixed = 1:10, incr = INCR on a small hot key
# set, setnx = SET NX PX on new keys in a keyspace of its own. setnx adds keys, so it is last.
# Not in the default list: overwrite = SET on the loaded keys with values whose
# size changes from one write of a key to the next. It leaves the loaded keys
# with values of other sizes, so list it after get, set and mixed.
TESTS="${TESTS:-get set mixed incr setnx}"
DURATION="${DURATION:-30}"        # seconds per measured test
WARMUP="${WARMUP:-5}"             # seconds of unrecorded mixed traffic before tests
KEYS="${KEYS:-1000000}"           # keyspace size, fully loaded before the tests
VALUE_BYTES="${VALUE_BYTES:-32}"
CLIENTS="${CLIENTS:-25}"          # connections per memtier thread
PIPELINE="${PIPELINE:-1}"
TTL_SECONDS="${TTL_SECONDS:-3600}" # every SET carries a TTL (the workload of interest is keys with a TTL); long enough that nothing expires mid-run
INCR_KEYS="${INCR_KEYS:-1000}"          # incr: number of counters, all hot
SETNX_KEYS="${SETNX_KEYS:-10000000}"    # setnx: key range written into; bounds what the test can add
SETNX_PX="${SETNX_PX:-60000}"           # setnx: TTL in ms, longer than the test
# overwrite: value sizes as a memtier --data-size-list (size:weight,...). Every
# connection walks the list in a fixed cycle of 20 values. None of the sizes is
# VALUE_BYTES, so the first write of a key changes its size as well.
OVERWRITE_SIZES="${OVERWRITE_SIZES:-20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1}"
RUN_ID="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"

# Keys are a 4-byte prefix + 12 digits = exactly 16 bytes. `incr` and `setnx`
# use their own prefix ("ctr:", "idm:") over the range starting at KEY_MIN, so
# they never touch the loaded keys.
KEY_PREFIX="key:"
KEY_MIN=100000000000
KEY_MAX=$((KEY_MIN + KEYS - 1))
KEY_BYTES=16

# Writes are sent as `SET key value EX seconds`, spelled out as a memtier
# arbitrary command. memtier's own --expiry-range sends SETEX instead, which not
# every target implements, and every target must get the same bytes.
SET_CMD="SET __key__ __data__ EX $TTL_SECONDS"
# Value size argument of memtier and what `meta` records for it; the overwrite
# test replaces both for its step.
SIZE_ARG="--data-size=$VALUE_BYTES"
VALUE_DESC="$VALUE_BYTES"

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
#   overkilldb, kevy: one shard thread per core.
SINGLE_CPU="${SERVER_CPUS%%[-,]*}"
export SERVER_CPUS CLIENT_CPUS SINGLE_CPU
export REDIS_IO_THREADS="${REDIS_IO_THREADS:-$((SERVER_NCPU + 1))}"
export VALKEY_IO_THREADS="${VALKEY_IO_THREADS:-$SERVER_NCPU}"
export DRAGONFLY_THREADS="${DRAGONFLY_THREADS:-$SERVER_NCPU}"
export OVERKILLDB_THREADS="${OVERKILLDB_THREADS:-$SERVER_NCPU}"
export KEVY_THREADS="${KEVY_THREADS:-$SERVER_NCPU}"

# overwrite: keys in the slice of one connection, and the number of values in
# one cycle of OVERWRITE_SIZES (the sum of its weights).
OVERWRITE_SLICE=$((KEYS / CONNS))
OVERWRITE_PERIOD=0
for part in $(echo "$OVERWRITE_SIZES" | tr ',' ' '); do
  OVERWRITE_PERIOD=$((OVERWRITE_PERIOD + ${part#*:}))
done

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
    overkilldb) echo 7383 ;;
    kevy) echo 7384 ;;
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
    overkilldb) echo "$OVERKILLDB_THREADS" ;;
    kevy) echo "$KEVY_THREADS" ;;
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
        redis-server|valkey-server|dragonfly|overkilldb|kevy)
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
value_bytes=$VALUE_DESC
keys=$KEYS
EOF
  # INFO memory before and after the step, outside the window the /proc
  # snapshots measure. For OverkillDB it holds the counters of the log.
  resp "$port" "INFO memory" > "$RESULTS_DIR/$rel/info_memory.before" || true
  server_snapshot "$target" "$RESULTS_DIR/$rel/server.before"
  if ! memtier "$rel" \
    --server=127.0.0.1 --port="$port" --protocol=redis \
    --threads="$THREADS" --clients="$CLIENTS" --pipeline="$PIPELINE" \
    "$SIZE_ARG" \
    --key-prefix="$KEY_PREFIX" --key-minimum="$KEY_MIN" --key-maximum="$KEY_MAX" \
    --print-percentiles=50,99,99.9 --hide-histogram \
    --json-out-file="/out/$rel/memtier.json" \
    "$@"; then
    tail -n 20 "$RESULTS_DIR/$rel/memtier.log" >&2 || true
    die "memtier failed: $rel"
  fi
  server_snapshot "$target" "$RESULTS_DIR/$rel/server.after"
  resp "$port" "INFO memory" > "$RESULTS_DIR/$rel/info_memory.after" || true
  # Key count after the step, where the server can report it.
  resp "$port" DBSIZE | head -n 1 > "$RESULTS_DIR/$rel/dbsize.after" || true
}

# Does the server implement the command a test is made of? Sends it once on a
# throwaway key; an error reply means no. Without this check memtier would
# happily report the rate at which the server returns errors.
supports() {
  local port="$1" cmd="$2" reply
  reply="$(resp "$port" "$cmd" | head -n 1)"
  resp "$port" "DEL okbench:probe" >/dev/null || true
  case "$reply" in
    -*|"") SKIP_REASON="$reply"; return 1 ;;
  esac
}

# A test built from one arbitrary command, on its own key prefix and range.
# Skipped, with the server's reply on record, if the command is not supported.
command_step() {
  local run="$1" target="$2" test="$3" prefix="$4" nkeys="$5" pattern="$6" probe="$7" cmd="$8" port
  port="$(port_of "$target")"
  if ! supports "$port" "$probe"; then
    log "run $run/$RUNS  $target: $test SKIPPED, server replied '${SKIP_REASON:-nothing}' to '$probe'"
    echo "${SKIP_REASON:-no reply}" > "$RESULTS_DIR/run$run/$target/$test.skipped"
    return 0
  fi
  KEY_PREFIX="$prefix" KEY_MAX=$((KEY_MIN + nkeys - 1)) \
    step "$run" "$target" "$test" --command="$cmd" --command-key-pattern="$pattern" --test-time="$DURATION"
}

# What else the machine was doing: host load average and the CPU use of every
# running container. Recorded at the start and the end of the invocation, since
# anything else that is busy on the docker host shows up in the numbers.
machine_state() {
  echo "  load_average=$(uptime | sed 's/.*load average[s]*: *//')"
  docker stats --no-stream --format 'container {{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' 2>/dev/null \
    | sed 's/^/  /' || true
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
    echo "threads: redis-1t_io=1 redis_io=$REDIS_IO_THREADS valkey_io=$VALKEY_IO_THREADS dragonfly=$DRAGONFLY_THREADS overkilldb=$OVERKILLDB_THREADS kevy=$KEVY_THREADS memtier=$THREADS"
    echo "workload: keys=$KEYS key_bytes=$KEY_BYTES value_bytes=$VALUE_BYTES ttl_seconds=$TTL_SECONDS conns=$CONNS pipeline=$PIPELINE duration=$DURATION warmup=$WARMUP runs=$RUNS"
    echo "tests: $TESTS (incr_keys=$INCR_KEYS setnx_keys=$SETNX_KEYS setnx_px=$SETNX_PX overwrite_sizes=$OVERWRITE_SIZES)"
    echo "targets: $TARGETS"
    echo "source: $(git -C "$BENCH_DIR" rev-parse HEAD 2>/dev/null || echo unknown)$(git -C "$BENCH_DIR" diff --quiet HEAD -- ../crates ../Cargo.toml ../Cargo.lock 2>/dev/null || echo ' +local changes')"
    echo "images:"
    # Pulled images are identified by their repo digest, locally built ones
    # (no digest) by their image id.
    compose config --images | sort | while read -r img; do
      id="$(docker image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{else}}{{.Id}}{{end}}' "$img" 2>/dev/null)" || id="not pulled"
      echo "  $img $id"
    done
    echo "machine state at start:"
    echo "$STATE_AT_START"
    if [ -n "${STATE_AT_END:-}" ]; then
      echo "machine state at end:"
      echo "$STATE_AT_END"
    fi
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
  # Pattern P: each connection walks its own slice of the key range, so
  # ceil(KEYS / connections) requests per connection write every key (a few of
  # them twice when the division is not exact). `--requests=allkeys` cannot be
  # used here: with an arbitrary command it makes every connection walk the
  # whole range.
  step "$run" "$target" load --command="$SET_CMD" --command-key-pattern=P \
    --requests=$(((KEYS + CONNS - 1) / CONNS))
  dbsize="$(resp "$port" DBSIZE | head -n 1)"
  case "$dbsize" in
    ":$KEYS") ;;
    # No DBSIZE: the load cannot be checked here. A partial load still shows,
    # as misses in the `get` test, which the summary warns about.
    -*) log "run $run/$RUNS  $target: no DBSIZE ('$dbsize'), key count after load not verified" ;;
    *) die "$target: expected $KEYS keys after load, DBSIZE says '$dbsize'" ;;
  esac
  resp "$port" "INFO memory" > "$RESULTS_DIR/run$run/$target/info_memory.txt" || true

  if [ "$WARMUP" -gt 0 ]; then
    mkdir -p "$RESULTS_DIR/run$run/$target/warmup"
    memtier "run$run/$target/warmup" --server=127.0.0.1 --port="$port" \
      --threads="$THREADS" --clients="$CLIENTS" --pipeline="$PIPELINE" --data-size="$VALUE_BYTES" \
      --key-prefix="$KEY_PREFIX" --key-minimum="$KEY_MIN" --key-maximum="$KEY_MAX" \
      --command="$SET_CMD" --command-ratio=1 --command-key-pattern=R \
      --command="GET __key__" --command-ratio=10 --command-key-pattern=R \
      --test-time="$WARMUP" --hide-histogram \
      || die "warmup failed for $target"
  fi

  for test in $TESTS; do
    [ "$test" = none ] || log "run $run/$RUNS  $target: $test (${DURATION}s)"
    case "$test" in
      get)   step "$run" "$target" get   --ratio=0:1  --key-pattern=R:R --test-time="$DURATION" ;;
      set)   step "$run" "$target" set   --command="$SET_CMD" --command-key-pattern=R --test-time="$DURATION" ;;
      mixed) step "$run" "$target" mixed --command="$SET_CMD" --command-ratio=1 --command-key-pattern=R \
               --command="GET __key__" --command-ratio=10 --command-key-pattern=R --test-time="$DURATION" ;;
      incr)  command_step "$run" "$target" incr "ctr:" "$INCR_KEYS" R \
               "INCR okbench:probe" "INCR __key__" ;;
      # Pattern P, not R: every memtier connection draws the same random key
      # sequence (with or without --randomize), so with R all connections but
      # one would find each key already set. With P each connection walks its
      # own slice of the range and every command creates a key until the slice
      # is used up.
      setnx) command_step "$run" "$target" setnx "idm:" "$SETNX_KEYS" P \
               "SET okbench:probe x NX PX 1" "SET __key__ __data__ NX PX $SETNX_PX" ;;
      # Pattern P, for another reason than in setnx: with R every connection
      # would send the same key with the same size at nearly the same time, and
      # all but the first of those writes would replace a value by one of equal
      # size. With P a connection walks its own slice of the loaded keys again
      # and again, and the size cycle shifts against the slice from one pass to
      # the next, unless the slice is a multiple of the cycle.
      overwrite)
        [ $((OVERWRITE_SLICE % OVERWRITE_PERIOD)) -ne 0 ] \
          || die "overwrite: $OVERWRITE_SLICE keys per connection is a multiple of the $OVERWRITE_PERIOD values of OVERWRITE_SIZES, so a key would get the same size on every pass; change KEYS, CLIENTS or THREADS"
        SIZE_ARG="--data-size-list=$OVERWRITE_SIZES" VALUE_DESC="$OVERWRITE_SIZES" \
          step "$run" "$target" overwrite --command="$SET_CMD" --command-key-pattern=P --test-time="$DURATION" ;;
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
# Targets with a Dockerfile (overkilldb, kevy) are built here, outside any
# measurement; for the others this does nothing.
# shellcheck disable=SC2086
compose build $TARGETS >&2 || die "failed to build target images"
compose up -d client >/dev/null 2>&1 || die "failed to start client container"
STATE_AT_START="$(machine_state)"
write_env

run=1
while [ "$run" -le "$RUNS" ]; do
  for target in $TARGETS; do
    bench_target "$run" "$target"
  done
  run=$((run + 1))
done

STATE_AT_END="$(machine_state)"
write_env   # again: images pulled during the run now have a digest to record
python3 "$BENCH_DIR/report.py" "$RESULTS_DIR"
