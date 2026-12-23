#!/usr/bin/env bash
# Memory suite: what N key-value pairs cost in each server, and how much of
# that memory comes back when keys go away.
#
#   ./bench/memory.sh                                    # whole suite, 2 repeats
#   TARGETS=valkey PARTS=static KEY_COUNTS=1000000 REPS=1 ./bench/memory.sh
#
# Three parts (PARTS):
#   static    for every target and cell: fresh server -> RSS empty -> load N keys
#             -> DBSIZE must equal N -> RSS and INFO used_memory.
#   pipeline  one cell loaded at PIPELINE and again at PIPELINE_CHECK.
#   churn     load -> delete a seeded random share of the keys -> wait for RSS to
#             settle -> load new keys of another value size; then a fresh server
#             loaded with only the surviving keys, as the reference.
# Raw files land in bench/results/<run-id>/mem/; bench/report.py turns them into
# results.csv + summary.md. See "Memory suite" in bench/README.md.
#
# Requires: docker (with compose v2), python3. Written for bash 3.2+.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$BENCH_DIR/docker-compose.yml"

# ---- knobs (override via environment) ---------------------------------------
TARGETS="${TARGETS:-shardcoredb valkey dragonfly}"
PARTS="${PARTS:-static pipeline churn}"
REPS="${REPS:-2}"                         # repeats of every cell; >=2 to report a spread
KEY_COUNTS="${KEY_COUNTS:-1000000 4000000}"
# Static cells as <value>:<ttl|nottl>; <value> is a size in bytes or "mixed".
CELLS="${CELLS:-8:ttl 32:ttl 64:ttl 128:ttl 256:ttl 1024:ttl 32:nottl mixed:ttl mixed:nottl}"
# The mixed cell, as a memtier --data-size-list (size:weight,...). memtier walks
# the list in a fixed cycle per connection, so the shares are exact.
MIXED_SIZES="${MIXED_SIZES:-20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1}"
# What the values are made of: "random" = random bytes, which no server can
# store in less than their size; "repeat" = one repeated byte, the content the
# rest of the harness uses, which a server that packs or compresses values
# stores in less.
VALUE_CONTENT="${VALUE_CONTENT:-random}"
# The target the others are compared with in the summary (relative cost).
BASELINE="${BASELINE:-${TARGETS%% *}}"
TTL_SECONDS="${TTL_SECONDS:-3600}"        # long enough that nothing expires during a cell
# Load settings, the same for every target and cell.
LOAD_THREADS="${LOAD_THREADS:-4}"
LOAD_CLIENTS="${LOAD_CLIENTS:-25}"        # connections per memtier thread
PIPELINE="${PIPELINE:-1}"
# Part "pipeline": this cell is loaded at PIPELINE and at PIPELINE_CHECK.
PIPELINE_CHECK="${PIPELINE_CHECK:-16}"
PIPELINE_CELL="${PIPELINE_CELL:-32:ttl}"
PIPELINE_KEYS="${PIPELINE_KEYS:-1000000}"
# Part "churn".
CHURN_CELLS="${CHURN_CELLS:-32:ttl mixed:ttl}"
CHURN_KEYS="${CHURN_KEYS:-1000000}"
CHURN_DELETE_PCT="${CHURN_DELETE_PCT:-90}"
CHURN_SEED="${CHURN_SEED:-1}"
CHURN_RELOAD_VALUE_BYTES="${CHURN_RELOAD_VALUE_BYTES:-100}"
RECLAIM_ROWS="${RECLAIM_ROWS:-1}"         # 1 = add a second row per target with its opt-in reclaim feature on
# RSS counts as settled once it moved by at most SETTLE_PCT percent over
# SETTLE_WINDOW seconds; the wait is given up after SETTLE_MAX seconds.
SETTLE_WINDOW="${SETTLE_WINDOW:-10}"
SETTLE_PCT="${SETTLE_PCT:-1}"
SETTLE_MAX="${SETTLE_MAX:-180}"
# A cell is skipped unless the docker host has this much memory left over after
# the cell's estimated need (see fits()).
HEADROOM_MB="${HEADROOM_MB:-1024}"
RUN_ID="${RUN_ID:-mem-$(date +%Y%m%d-%H%M%S)}"

# Keys are a 4-byte prefix + 12 digits = exactly 16 bytes.
KEY_PREFIX="key:"
KEY_MIN=100000000000
KEY_BYTES=16
CONNS=$((LOAD_THREADS * LOAD_CLIENTS))

# Inside a cell (CELL_DIR set) the message is also left in the cell's directory:
# a cell runs in a subshell, and a failure ends that cell, not the suite.
die() {
  echo "error: $*" >&2
  if [ -n "${CELL_DIR:-}" ]; then echo "$*" > "$CELL_DIR/failed"; fi
  exit 1
}
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

case "$VALUE_CONTENT" in
  random|repeat) ;;
  *) die "VALUE_CONTENT must be 'random' or 'repeat', not '$VALUE_CONTENT'" ;;
esac

[ -z "${SERVER_SSH:-}" ] || die "the memory suite runs on one docker host; unset SERVER_SSH"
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

# Same core split and thread settings as run.sh, so a server here is configured
# exactly as in the throughput tables.
NCPU="$(docker info --format '{{.NCPU}}')"
[ "$NCPU" -ge 2 ] || die "need at least 2 CPUs to separate server and client"
QUARTER=$((NCPU / 4))
[ "$QUARTER" -ge 1 ] || QUARTER=1
SERVER_CPUS="${SERVER_CPUS:-0-$((QUARTER - 1))}"
CLIENT_CPUS="${CLIENT_CPUS:-$QUARTER-$((NCPU - 1))}"
SERVER_NCPU="$(cpuset_count "$SERVER_CPUS")"
SINGLE_CPU="${SERVER_CPUS%%[-,]*}"
export SERVER_CPUS CLIENT_CPUS SINGLE_CPU
export REDIS_IO_THREADS="${REDIS_IO_THREADS:-$((SERVER_NCPU + 1))}"
export VALKEY_IO_THREADS="${VALKEY_IO_THREADS:-$SERVER_NCPU}"
export DRAGONFLY_THREADS="${DRAGONFLY_THREADS:-$SERVER_NCPU}"
export SHARDCOREDB_THREADS="${SHARDCOREDB_THREADS:-$SERVER_NCPU}"
export KEVY_THREADS="${KEVY_THREADS:-$SERVER_NCPU}"

RESULTS_DIR="$BENCH_DIR/results/$RUN_ID"
export RESULTS_DIR
mkdir -p "$RESULTS_DIR/mem"

compose() { docker compose -f "$COMPOSE_FILE" -p scbench "$@"; }

port_of() {
  case "$1" in
    redis) echo 7379 ;;
    valkey) echo 7380 ;;
    dragonfly) echo 7381 ;;
    redis-1t) echo 7382 ;;
    shardcoredb) echo 7383 ;;
    kevy) echo 7384 ;;
    *) die "unknown target '$1' (add it to docker-compose.yml and port_of)" ;;
  esac
}

threads_of() {
  case "$1" in
    redis-1t) echo 1 ;;
    redis) echo "$REDIS_IO_THREADS" ;;
    valkey) echo "$VALKEY_IO_THREADS" ;;
    dragonfly) echo "$DRAGONFLY_THREADS" ;;
    shardcoredb) echo "$SHARDCOREDB_THREADS" ;;
    kevy) echo "$KEVY_THREADS" ;;
  esac
}

# Opt-in reclaim feature of a target, as "<label>|<when>|<command>", or nothing
# if it has none. <when> is "start" (sent right after the server is up) or
# "deleted" (sent after the delete step). Every server is always measured with
# its defaults first; this adds a second row named <target>+<label>.
reclaim_of() {
  case "$1" in
    valkey) echo "activedefrag|start|CONFIG SET activedefrag yes" ;;
    dragonfly) echo "defragment|deleted|MEMORY DEFRAGMENT" ;;
  esac
}

cleanup() {
  compose down --remove-orphans --timeout 2 >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# Send one inline command from the client container and print the reply. A PING
# is sent behind it and the reply is read up to its +PONG, so a slow command is
# waited for (at most $3 seconds, default 20) instead of being cut off.
resp() {
  local port="$1" cmd="$2" wait="${3:-20}"
  docker exec scbench-client bash -c '
    exec 3<>"/dev/tcp/127.0.0.1/$1" || exit 1
    printf "%s\r\nPING\r\n" "$2" >&3
    timeout "$3" sed "/^+PONG/q" <&3' _ "$port" "$cmd" "$wait" 2>/dev/null | tr -d '\r' | sed '$d'
}

wait_ready() {
  local port="$1" reply
  for _ in $(seq 1 100); do
    reply="$(docker exec scbench-client bash -c '
        exec 3<>"/dev/tcp/127.0.0.1/$1" || exit 1
        printf "PING\r\n" >&3
        timeout 2 head -c 5 <&3' _ "$port" 2>/dev/null || true)"
    if [ "$reply" = "+PONG" ]; then return 0; fi
    sleep 0.2
  done
  return 1
}

# Send a file of commands over one connection, WINDOW commands at a time: the
# next batch goes out only after the replies to the previous one are in, so no
# backlog of requests or replies builds up in the server and shows as memory.
# Every reply must be exactly $3 bytes long (4 for DEL, 5 for a SET answered
# with +OK); the replies are saved. Paths are relative to the results directory.
#
# Without $5 the file is one inline command per line. With $5 it may hold any
# bytes, and $5 names a file with one line per batch, "<bytes> <commands>".
WINDOW=16
window_send() {
  local port="$1" stream="$2" reply_bytes="$3" replies="$4" batches="${5:-}"
  docker exec -e LC_ALL=C --user "$(id -u):$(id -g)" scbench-client bash -c '
    exec 3<>"/dev/tcp/127.0.0.1/$1" 4<"/out/$2" || exit 1
    if [ -n "$6" ]; then
      while read -r bytes count; do
        dd bs="$bytes" count=1 iflag=fullblock <&4 >&3 2>/dev/null || exit 1
        IFS= read -r -t 60 -N $((count * $3)) -u 3 chunk || exit 1
        printf "%s" "$chunk"
      done < "/out/$6" > "/out/$4"
    else
      while mapfile -n "$5" -u 4 batch && [ "${#batch[@]}" -gt 0 ]; do
        printf "%s" "${batch[@]}" >&3
        IFS= read -r -t 60 -N $((${#batch[@]} * $3)) -u 3 chunk || exit 1
        printf "%s" "$chunk"
      done > "/out/$4"
    fi' _ "$port" "$stream" "$reply_bytes" "$replies" "$WINDOW" "$batches" \
    || die "sending $stream failed"
}

# Send a file of inline commands in one go and save every reply. The sender and
# the reader run at the same time; a PING at the end marks the last reply. This
# floods the server, so it is only used where nothing is measured afterwards.
flood_send() {
  local port="$1" stream="$2" replies="$3"
  docker exec -e LC_ALL=C --user "$(id -u):$(id -g)" scbench-client bash -c '
    exec 3<>"/dev/tcp/127.0.0.1/$1" || exit 1
    { cat "/out/$2"; printf "PING\r\n"; } >&3 &
    timeout 900 sed "/^+PONG/q" <&3 > "/out/$3" || exit 1
    wait' _ "$port" "$stream" "$replies" || die "sending $stream failed"
}

# Processes that count as "the server" inside a target's container.
SERVER_COMMS='redis-server|valkey-server|dragonfly|shardcoredb|kevy'

# RSS (with its anonymous, file and shared parts) and peak RSS of the server,
# from /proc inside its container.
server_snapshot() {
  local target="$1" out="$2"
  docker exec "scbench-$target" sh -c '
    for d in /proc/[0-9]*; do
      read -r comm < "$d/comm" 2>/dev/null || continue
      case "$comm" in
        '"$SERVER_COMMS"') grep -E "^(VmRSS|VmHWM|RssAnon|RssFile|RssShmem):" "$d/status" ;;
      esac
    done
    echo "TS $(date +%s.%N)"' > "$out"
  grep -q '^VmRSS:' "$out" || die "could not read server RSS for $target"
}

rss_kb() {
  docker exec "scbench-$1" sh -c '
    for d in /proc/[0-9]*; do
      read -r comm < "$d/comm" 2>/dev/null || continue
      case "$comm" in
        '"$SERVER_COMMS"') grep "^VmRSS:" "$d/status" ;;
      esac
    done' | awk '{ s += $2 } END { print s + 0 }'
}

vm_available_mb() {
  docker exec scbench-client awk '/^MemAvailable:/ { print int($2 / 1024) }' /proc/meminfo
}

# Mean value size of a cell's value spec, in bytes (exact for the mixed list).
value_mean() {
  if [ "$1" = mixed ]; then
    echo "$MIXED_SIZES" | awk -F, '{ for (i = 1; i <= NF; i++) { split($i, a, ":"); s += a[1] * a[2]; w += a[2] } } END { printf "%.4f\n", s / w }'
  else
    echo "$1"
  fi
}

# Exact byte total of the values of `$2` keys loaded with value spec `$1`. In
# the mixed cell every connection walks the size list from its start, so the
# total is whole cycles plus the first sizes of one more.
value_total() {
  if [ "$1" = mixed ]; then
    echo "$MIXED_SIZES" | awk -F, -v per_conn=$(($2 / CONNS)) -v conns="$CONNS" '{
      for (i = 1; i <= NF; i++) { split($i, a, ":"); for (j = 0; j < a[2]; j++) size[n++] = a[1] }
      for (i = 0; i < n; i++) cycle += size[i]
      total = int(per_conn / n) * cycle
      for (i = 0; i < per_conn % n; i++) total += size[i]
      printf "%d\n", total * conns }'
  else
    echo $(($1 * $2))
  fi
}

# Is there room for a cell? The need is estimated generously, per key:
# 1.3 x (key + value) + 100 bytes. Skips rather than risks the docker host
# swapping or its OOM killer firing. Sets FIT_NOTE.
fits() {
  local keys="$1" mean="$2" avail need
  avail="$(vm_available_mb)"
  need="$(awk -v k="$keys" -v m="$mean" -v kb="$KEY_BYTES" 'BEGIN { printf "%d", k * (1.3 * (kb + m) + 100) / 1048576 }')"
  FIT_NOTE="available=${avail}MB estimated_need=${need}MB headroom=${HEADROOM_MB}MB"
  [ $((avail - need)) -ge "$HEADROOM_MB" ]
}

# What else the machine was doing: host load average and every running container.
machine_state() {
  echo "  load_average=$(uptime | sed 's/.*load average[s]*: *//')"
  echo "  docker_host_mem_available_mb=$(vm_available_mb 2>/dev/null || echo unknown)"
  docker stats --no-stream --format 'container {{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' 2>/dev/null \
    | sed 's/^/  /' || true
}

write_env() {
  {
    echo "run_id=$RUN_ID"
    echo "suite=memory"
    echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "host_os=$(uname -srm)"
    echo "docker_server=$(docker version --format '{{.Server.Version}}')"
    echo "docker_os=$(docker info --format '{{.OperatingSystem}}')"
    echo "docker_kernel=$(docker info --format '{{.KernelVersion}}')"
    echo "docker_ncpu=$NCPU"
    echo "docker_mem_bytes=$(docker info --format '{{.MemTotal}}')"
    echo "host_cpu=$(sysctl -n machdep.cpu.brand_string 2>/dev/null || grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- || echo unknown)"
    echo "thp=$(docker exec scbench-client cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null || echo unknown)"
    echo "memtier=$(docker exec scbench-client memtier_benchmark --version | head -n 1)"
    echo "server_cpus=$SERVER_CPUS client_cpus=$CLIENT_CPUS"
    echo "targets: $TARGETS"
    echo "parts: $PARTS (repeats=$REPS)"
    echo "static: key_counts=$KEY_COUNTS cells=$CELLS"
    echo "mixed value sizes (memtier --data-size-list): $MIXED_SIZES (mean $(value_mean mixed) bytes)"
    echo "value content: $VALUE_CONTENT"
    echo "baseline for relative cost: $BASELINE"
    echo "load: memtier threads=$LOAD_THREADS clients=$LOAD_CLIENTS conns=$CONNS pipeline=$PIPELINE key_bytes=$KEY_BYTES ttl_seconds=$TTL_SECONDS key pattern P, every key written once"
    echo "pipeline part: cell=$PIPELINE_CELL keys=$PIPELINE_KEYS pipelines=$PIPELINE,$PIPELINE_CHECK"
    echo "churn: cells=$CHURN_CELLS keys=$CHURN_KEYS delete_pct=$CHURN_DELETE_PCT seed=$CHURN_SEED reload_value_bytes=$CHURN_RELOAD_VALUE_BYTES reclaim_rows=$RECLAIM_ROWS"
    echo "settle: window=${SETTLE_WINDOW}s pct=$SETTLE_PCT max=${SETTLE_MAX}s"
    echo "headroom_mb=$HEADROOM_MB"
    echo "source: $(git -C "$BENCH_DIR" rev-parse HEAD 2>/dev/null || echo unknown)$(git -C "$BENCH_DIR" diff --quiet HEAD -- ../crates ../Cargo.toml ../Cargo.lock 2>/dev/null || echo ' +local changes')"
    echo "server source last changed in: $(git -C "$BENCH_DIR" log -1 --format=%H -- ../crates ../Cargo.toml ../Cargo.lock 2>/dev/null || echo unknown)"
    echo "images:"
    # Pulled images are identified by their repo digest, locally built ones
    # (no digest) by their image id.
    compose config --images | sort | while read -r img; do
      id="$(docker image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{else}}{{.Id}}{{end}}' "$img" 2>/dev/null)" || id="not pulled"
      echo "  $img $id"
    done
    echo "server command lines and settings changed at run time:"
    if [ -f "$RESULTS_DIR/mem/server-commands.txt" ]; then
      sort -u "$RESULTS_DIR/mem/server-commands.txt" | sed 's/^/  /'
    fi
    echo "machine state at start:"
    echo "$STATE_AT_START"
    if [ -n "${STATE_AT_END:-}" ]; then
      echo "machine state at end:"
      echo "$STATE_AT_END"
    fi
    echo "preflight:"
    sed 's/^/  /' "$RESULTS_DIR/preflight.txt" 2>/dev/null || echo "  not run"
    echo "memory of the docker host before each cell:"
    if [ -f "$RESULTS_DIR/mem/cells.txt" ]; then
      sed 's/^/  /' "$RESULTS_DIR/mem/cells.txt"
    fi
  } > "$RESULTS_DIR/env.txt"
}

# ---- one server, one cell ----------------------------------------------------

# Start a fresh server and record it empty. $1 = compose service, $2 = result
# directory, $3 = command to send once it is up (may be empty).
start_server() {
  local server="$1" dir="$2" start_cmd="$3" port reply
  port="$(port_of "$server")"
  compose up -d "$server" >/dev/null 2>&1 || die "failed to start $server"
  wait_ready "$port" || { docker logs "scbench-$server" 2>&1 | tail -n 20 >&2; die "$server not ready"; }
  echo "$server: $(docker inspect --format '{{.Config.Image}} {{json .Config.Cmd}}' "scbench-$server")" \
    >> "$RESULTS_DIR/mem/server-commands.txt"
  if [ -n "$start_cmd" ]; then
    reply="$(resp "$port" "$start_cmd" | head -n 1)"
    [ "$reply" = "+OK" ] || die "$server answered '$reply' to '$start_cmd'"
    echo "$server: after start: $start_cmd" >> "$RESULTS_DIR/mem/server-commands.txt"
  fi
  record_state "$server" "$dir" empty
}

stop_server() {
  local server="$1" dir="$2"
  docker logs "scbench-$server" > "$dir/server.log" 2>&1 || true
  compose rm -sf "$server" >/dev/null 2>&1 || true
}

# RSS, INFO memory and DBSIZE of the server at one point of a cell.
record_state() {
  local server="$1" dir="$2" phase="$3" port
  port="$(port_of "$server")"
  server_snapshot "$server" "$dir/rss.$phase"
  resp "$port" "INFO memory" > "$dir/info.$phase" || true
  resp "$port" DBSIZE | head -n 1 > "$dir/dbsize.$phase" || true
}

expect_dbsize() {
  local server="$1" want="$2" what="$3" got
  got="$(resp "$(port_of "$server")" DBSIZE | head -n 1)"
  [ "$got" = ":$want" ] || die "$server: expected $want keys $what, DBSIZE says '$got'"
}

# Load `nkeys` keys starting at key number `first` with memtier, each exactly
# once: pattern P gives every connection its own slice of the range.
# $1 dir (under results), $2 server, $3 first, $4 nkeys, $5 value spec,
# $6 ttl|nottl, $7 pipeline, $8 name of the step.
load_keys() {
  local rel="$1" server="$2" first="$3" nkeys="$4" value="$5" ttl="$6" pipeline="$7" step="$8"
  local port size_arg cmd content_arg=""
  port="$(port_of "$server")"
  [ $((nkeys % CONNS)) -eq 0 ] || die "$nkeys keys cannot be split evenly over $CONNS connections"
  [ $(((nkeys / CONNS) % pipeline)) -eq 0 ] || die "$((nkeys / CONNS)) requests per connection is not a multiple of pipeline $pipeline"
  if [ "$value" = mixed ]; then size_arg="--data-size-list=$MIXED_SIZES"; else size_arg="--data-size=$value"; fi
  if [ "$ttl" = ttl ]; then cmd="SET __key__ __data__ EX $TTL_SECONDS"; else cmd="SET __key__ __data__"; fi
  if [ "$VALUE_CONTENT" = random ]; then content_arg="--random-data"; fi
  mkdir -p "$RESULTS_DIR/$rel/$step"
  if ! docker exec --user "$(id -u):$(id -g)" scbench-client bash -c '
      out="/out/$1"; shift
      memtier_benchmark "$@" --json-out-file="$out/memtier.json" > "$out/memtier.log" 2>&1' _ "$rel/$step" \
      --server=127.0.0.1 --port="$port" --protocol=redis \
      --threads="$LOAD_THREADS" --clients="$LOAD_CLIENTS" --pipeline="$pipeline" \
      "$size_arg" ${content_arg:+"$content_arg"} --key-prefix="$KEY_PREFIX" \
      --key-minimum="$first" --key-maximum=$((first + nkeys - 1)) \
      --command="$cmd" --command-key-pattern=P --requests=$((nkeys / CONNS)) \
      --hide-histogram; then
    tail -n 20 "$RESULTS_DIR/$rel/$step/memtier.log" >&2 || true
    die "memtier failed: $rel/$step"
  fi
}

# Sample RSS about once a second until it has moved by at most SETTLE_PCT
# percent over SETTLE_WINDOW seconds, or SETTLE_MAX seconds have passed.
# settle_s in the result is when the quiet window began.
settle() {
  local server="$1" dir="$2" start now elapsed verdict
  start="$(date +%s)"
  : > "$dir/settle.samples"
  while :; do
    now="$(date +%s)"; elapsed=$((now - start))
    echo "$elapsed $(rss_kb "$server")" >> "$dir/settle.samples"
    verdict="$(awk -v w="$SETTLE_WINDOW" -v pct="$SETTLE_PCT" -v now="$elapsed" '
      $1 >= now - w { if (n == 0 || $2 < lo) lo = $2; if (n == 0 || $2 > hi) hi = $2; if (n == 0) first = $1; n++ }
      END { if (now >= w && first <= now - w && (hi - lo) * 100 <= pct * hi) print "quiet"; else print "moving" }
      ' "$dir/settle.samples")"
    if [ "$verdict" = quiet ]; then
      printf 'settled=yes\nsettle_s=%s\nwaited_s=%s\n' $((elapsed - SETTLE_WINDOW)) "$elapsed" > "$dir/settle.result"
      return 0
    fi
    if [ "$elapsed" -ge "$SETTLE_MAX" ]; then
      printf 'settled=no\nsettle_s=%s\nwaited_s=%s\n' "$elapsed" "$elapsed" > "$dir/settle.result"
      return 0
    fi
    sleep 1
  done
}

# Common part of every cell's meta file.
write_meta() {
  local dir="$1" part="$2" cell="$3" label="$4" server="$5" rep="$6" keys="$7" value="$8" ttl="$9" pipeline="${10}"
  cat > "$dir/meta" <<EOF
run_id=$RUN_ID
part=$part
cell=$cell
target=$label
server=$server
image=$(docker inspect --format '{{.Config.Image}}' "scbench-$server")
rep=$rep
keys=$keys
key_bytes=$KEY_BYTES
value=$value
value_mean_bytes=$(value_mean "$value")
value_bytes_total=$(value_total "$value" "$keys")
value_content=$VALUE_CONTENT
baseline=$BASELINE
ttl_seconds=$([ "$ttl" = ttl ] && echo "$TTL_SECONDS" || echo 0)
conns=$CONNS
pipeline=$pipeline
server_cpus=$SERVER_CPUS
server_threads=$(threads_of "$server")
EOF
}

note_cell() {
  echo "$(date -u +%H:%M:%SZ) $1: $2; other containers: $(docker ps --format '{{.Names}}' | grep -v '^scbench-' | tr '\n' ' ')" \
    >> "$RESULTS_DIR/mem/cells.txt"
}

# Run one cell in a subshell. If it fails, the reason is in <dir>/failed, the
# server is removed and the suite goes on with the next cell.
# $1 = result directory, $2 = compose service, rest = the cell function and its
# arguments.
run_cell() {
  local dir="$1" server="$2"; shift 2
  mkdir -p "$dir"
  rm -f "$dir/failed" "$dir/skipped"
  if ! (CELL_DIR="$dir"; "$@"); then
    [ -f "$dir/failed" ] || echo "interrupted" > "$dir/failed"
    log "FAILED: ${dir#"$RESULTS_DIR"/mem/}: $(cat "$dir/failed")"
    docker logs "scbench-$server" > "$dir/server-at-failure.log" 2>&1 || true
    compose rm -sf "$server" >/dev/null 2>&1 || true
  fi
}

# Static cell: fresh server, load, verify, record. $7 = part, $8 = pipeline.
static_cell() {
  local rep="$1" keys="$2" value="$3" ttl="$4" target="$5" cell="$6" part="$7" pipeline="$8"
  local rel="mem/$part/$cell/$target/rep$rep" dir
  dir="$RESULTS_DIR/$rel"
  if ! fits "$keys" "$(value_mean "$value")"; then
    log "rep $rep/$REPS  $part $cell $target: SKIPPED, not enough free memory ($FIT_NOTE)"
    echo "$FIT_NOTE" > "$dir/skipped"
    note_cell "$part/$cell/$target/rep$rep" "skipped, $FIT_NOTE"
    return 0
  fi
  note_cell "$part/$cell/$target/rep$rep" "$FIT_NOTE"
  log "rep $rep/$REPS  $part $cell $target: load $keys keys at pipeline $pipeline"
  start_server "$target" "$dir" ""
  write_meta "$dir" "$part" "$cell" "$target" "$target" "$rep" "$keys" "$value" "$ttl" "$pipeline"
  load_keys "$rel" "$target" "$KEY_MIN" "$keys" "$value" "$ttl" "$pipeline" load
  expect_dbsize "$target" "$keys" "after the load"
  record_state "$target" "$dir" loaded
  stop_server "$target" "$dir"
}

# Churn cell. $5 = row label (target or target+feature), $6 = compose service,
# $7/$8 = when and what to send for the reclaim feature (both empty for the
# default row).
churn_cell() {
  local rep="$1" value="$2" ttl="$3" cell="$4" label="$5" server="$6" when="$7" reclaim_cmd="$8"
  local keys="$CHURN_KEYS" rel dir port deleted survivors got start_cmd="" ex=0
  rel="mem/churn/$cell/$label/rep$rep"; dir="$RESULTS_DIR/$rel"; port="$(port_of "$server")"
  deleted=$((keys * CHURN_DELETE_PCT / 100)); survivors=$((keys - deleted))
  mkdir -p "$dir/survivors"
  rm -f "$dir/survivors/rss.loaded"
  # Peak need: the loaded keys plus the reloaded ones.
  if ! fits $((keys + deleted)) "$(value_mean "$value")"; then
    log "rep $rep/$REPS  churn $cell $label: SKIPPED, not enough free memory ($FIT_NOTE)"
    echo "$FIT_NOTE" > "$dir/skipped"
    note_cell "churn/$cell/$label/rep$rep" "skipped, $FIT_NOTE"
    return 0
  fi
  note_cell "churn/$cell/$label/rep$rep" "$FIT_NOTE"
  [ "$when" = start ] && start_cmd="$reclaim_cmd"
  [ "$ttl" = ttl ] && ex="$TTL_SECONDS"

  log "rep $rep/$REPS  churn $cell $label: load $keys keys"
  start_server "$server" "$dir" "$start_cmd"
  write_meta "$dir" churn "$cell" "$label" "$server" "$rep" "$keys" "$value" "$ttl" "$PIPELINE"
  cat >> "$dir/meta" <<EOF
delete_pct=$CHURN_DELETE_PCT
delete_seed=$CHURN_SEED
survivor_keys=$survivors
reload_keys=$deleted
reload_value_bytes=$CHURN_RELOAD_VALUE_BYTES
reclaim=$reclaim_cmd
EOF
  load_keys "$rel" "$server" "$KEY_MIN" "$keys" "$value" "$ttl" "$PIPELINE" load
  expect_dbsize "$server" "$keys" "after the load"
  record_state "$server" "$dir" loaded

  log "rep $rep/$REPS  churn $cell $label: delete $deleted keys, wait for RSS to settle"
  window_send "$port" mem/streams/del.txt 4 "$rel/del.replies"
  got="$(tr -d '\r' < "$dir/del.replies" | grep -cx ':1' || true)"
  [ "$got" = "$deleted" ] || die "$label: $got of $deleted DEL commands removed a key"
  rm -f "$dir/del.replies"
  expect_dbsize "$server" "$survivors" "after the delete"
  if [ "$when" = deleted ]; then
    resp "$port" "$reclaim_cmd" 120 > "$dir/reclaim.reply" || true
    echo "$server: after the delete step: $reclaim_cmd" >> "$RESULTS_DIR/mem/server-commands.txt"
  fi
  settle "$server" "$dir"
  record_state "$server" "$dir" deleted

  log "rep $rep/$REPS  churn $cell $label: load $deleted new keys with ${CHURN_RELOAD_VALUE_BYTES}B values"
  load_keys "$rel" "$server" $((KEY_MIN + keys)) "$deleted" "$CHURN_RELOAD_VALUE_BYTES" "$ttl" "$PIPELINE" reload
  expect_dbsize "$server" "$keys" "after the reload"
  record_state "$server" "$dir" reloaded

  # Read the survivors back, so that the reference server below gets exactly
  # the keys and values that outlived the delete, byte for byte. Done last on
  # this server, because it is sent in one go.
  flood_send "$port" mem/streams/survivors-get.txt "$rel/survivors.replies"
  python3 "$BENCH_DIR/keystream.py" sets --keys "$keys" --delete-pct "$CHURN_DELETE_PCT" --seed "$CHURN_SEED" \
    --key-min "$KEY_MIN" --prefix "$KEY_PREFIX" --ttl "$ex" --window "$WINDOW" \
    --replies "$dir/survivors.replies" --out "$dir/survivors/set.resp" \
    --batches-out "$dir/survivors/set.batches" > "$dir/survivors/payload" \
    || die "$label: could not read the surviving keys back"
  rm -f "$dir/survivors.replies"
  stop_server "$server" "$dir"

  log "rep $rep/$REPS  churn $cell $label: fresh server with the $survivors surviving keys only"
  start_server "$server" "$dir/survivors" "$start_cmd"
  window_send "$port" "$rel/survivors/set.resp" 5 "$rel/survivors/set.replies" "$rel/survivors/set.batches"
  got="$(tr -d '\r' < "$dir/survivors/set.replies" | grep -cx '+OK' || true)"
  [ "$got" = "$survivors" ] || die "$label: $got of $survivors survivor SETs were accepted"
  rm -f "$dir/survivors/set.replies" "$dir/survivors/set.resp" "$dir/survivors/set.batches"
  expect_dbsize "$server" "$survivors" "in the server with the survivors only"
  record_state "$server" "$dir/survivors" loaded
  stop_server "$server" "$dir/survivors"
}

cell_name() { echo "k$1-v$2-$3"; }   # keys, value, ttl|nottl

# ---- main --------------------------------------------------------------------

log "results -> $RESULTS_DIR"
log "server cpus $SERVER_CPUS ($SERVER_NCPU); load: $CONNS connections, pipeline $PIPELINE"
cleanup
# The state of the docker host before anything runs, as in run.sh. Findings are
# warnings unless STRICT=1.
"$BENCH_DIR/preflight.sh" "$RESULTS_DIR" || die "preflight failed"
# Targets with a Dockerfile are built here, outside any measurement.
# shellcheck disable=SC2086
compose build $TARGETS >&2 || die "failed to build target images"
compose up -d client >/dev/null 2>&1 || die "failed to start client container"
STATE_AT_START="$(machine_state)"
write_env

case " $PARTS " in *" churn "*)
  mkdir -p "$RESULTS_DIR/mem/streams"
  python3 "$BENCH_DIR/keystream.py" deletes --keys "$CHURN_KEYS" --delete-pct "$CHURN_DELETE_PCT" \
    --seed "$CHURN_SEED" --key-min "$KEY_MIN" --prefix "$KEY_PREFIX" \
    --del-out "$RESULTS_DIR/mem/streams/del.txt" --get-out "$RESULTS_DIR/mem/streams/survivors-get.txt" \
    > "$RESULTS_DIR/mem/streams/info.txt" || die "could not generate the delete stream"
  ;;
esac

rep=1
while [ "$rep" -le "$REPS" ]; do
  for part in $PARTS; do
    case "$part" in
      static)
        for keys in $KEY_COUNTS; do for spec in $CELLS; do for target in $TARGETS; do
          cell="$(cell_name "$keys" "${spec%%:*}" "${spec##*:}")"
          run_cell "$RESULTS_DIR/mem/static/$cell/$target/rep$rep" "$target" \
            static_cell "$rep" "$keys" "${spec%%:*}" "${spec##*:}" "$target" "$cell" static "$PIPELINE"
        done; done; done ;;
      pipeline)
        for depth in $PIPELINE $PIPELINE_CHECK; do for target in $TARGETS; do
          cell="$(cell_name "$PIPELINE_KEYS" "${PIPELINE_CELL%%:*}" "${PIPELINE_CELL##*:}")-p$depth"
          run_cell "$RESULTS_DIR/mem/pipeline/$cell/$target/rep$rep" "$target" \
            static_cell "$rep" "$PIPELINE_KEYS" "${PIPELINE_CELL%%:*}" "${PIPELINE_CELL##*:}" "$target" \
            "$cell" pipeline "$depth"
        done; done ;;
      churn)
        for spec in $CHURN_CELLS; do for target in $TARGETS; do
          cell="$(cell_name "$CHURN_KEYS" "${spec%%:*}" "${spec##*:}")"
          run_cell "$RESULTS_DIR/mem/churn/$cell/$target/rep$rep" "$target" \
            churn_cell "$rep" "${spec%%:*}" "${spec##*:}" "$cell" "$target" "$target" "" ""
          reclaim="$(reclaim_of "$target")"
          if [ "$RECLAIM_ROWS" = 1 ] && [ -n "$reclaim" ]; then
            run_cell "$RESULTS_DIR/mem/churn/$cell/$target+${reclaim%%|*}/rep$rep" "$target" \
              churn_cell "$rep" "${spec%%:*}" "${spec##*:}" "$cell" "$target+${reclaim%%|*}" "$target" \
              "$(echo "$reclaim" | cut -d'|' -f2)" "$(echo "$reclaim" | cut -d'|' -f3)"
          fi
        done; done ;;
      *) die "unknown part '$part'" ;;
    esac
  done
  rep=$((rep + 1))
done

rm -f "$RESULTS_DIR/mem/streams/del.txt" "$RESULTS_DIR/mem/streams/survivors-get.txt"
STATE_AT_END="$(machine_state)"
write_env   # again: images pulled during the run now have a digest to record
python3 "$BENCH_DIR/report.py" "$RESULTS_DIR"
