#!/usr/bin/env bash
# ShardcoreDB benchmark harness: one command -> comparison table + raw CSV.
#
#   ./bench/run.sh                       # all targets, RUNS=2
#   TARGETS=valkey RUNS=1 DURATION=10 ./bench/run.sh
#   PROFILE=hw SERVER_SSH=bench@server SERVER_ADDR=10.0.0.2 ./bench/run.sh
#
# For every run and every target (one server at a time):
#   start server pinned to SERVER_CPUS -> load KEYS keys (with TTL) -> warm up
#   -> run each test for DURATION seconds from a memtier client pinned to
#   CLIENT_CPUS -> stop server. A test whose command the server does not
#   implement is skipped for that target and listed in the summary.
# Raw artifacts land in bench/results/<run-id>/; bench/report.py turns them into
# results.csv + summary.md and prints the table.
#
# By default everything runs on one docker host. With SERVER_SSH set the servers
# run on a second host, reached with docker over SSH, and memtier runs on the
# host of this script (two-host mode, see "Running on real hardware" in
# bench/README.md). bench/sweep.sh runs this script once per server core count.
#
# Requires: docker (with compose v2), python3. Works unchanged on Linux and on
# Docker Desktop (where "the host" is the Linux VM). Written for bash 3.2+.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$BENCH_DIR/docker-compose.yml"

# ---- profiles ----------------------------------------------------------------
# A profile only changes defaults; every knob can still be set by hand.
#   hw   a measurement on real hardware: 5 runs of 60 s, the targets of the
#        published comparison (Valkey also as a cluster), the skewed and the
#        random-overwrite tests next to the standard ones, latency at a fixed
#        rate, and a random key sequence of its own for every connection.
PROFILE="${PROFILE:-}"
case "$PROFILE" in
  "") ;;
  hw)
    : "${TARGETS:=shardcoredb valkey valkey-cluster dragonfly}"
    : "${RUNS:=5}" "${DURATION:=60}" "${WARMUP:=10}"
    : "${TESTS:=get set mixed get-zipf mixed-zipf incr overwrite-random setnx}"
    : "${FIXED_RATE:=1}" "${DISTINCT_CLIENT_SEED:=1}"
    # Wait up to this long for the load average to settle before a run.
    : "${PREFLIGHT_WAIT:=300}"
    export PREFLIGHT_WAIT
    ;;
  *) echo "error: unknown PROFILE '$PROFILE' (known: hw)" >&2; exit 1 ;;
esac

# ---- knobs (override via environment) ---------------------------------------
TARGETS="${TARGETS:-shardcoredb redis-1t redis valkey dragonfly kevy}"
RUNS="${RUNS:-2}"                 # full repetitions; >=2 to report run-to-run spread
# get = 0:1, set = 1:0 (with TTL), mixed = 1:10, incr = INCR on a small hot key
# set, setnx = SET NX PX on new keys in a keyspace of its own. setnx adds keys, so it is last.
# Not in the default list:
#   get-zipf, set-zipf, mixed-zipf = get, set and mixed with keys drawn from a
#     Zipf distribution instead of a uniform one, on a second key set that is
#     loaded before the first of them.
#   overwrite = SET on the loaded keys, in the order they were loaded in, with
#     values whose size changes from one write of a key to the next.
#   overwrite-random = the same in random key order.
#   snapshot = the mixed load for SNAPSHOT_BEFORE + SNAPSHOT_WINDOW +
#     SNAPSHOT_AFTER seconds, with one BGSAVE SNAPSHOT_BEFORE seconds in; the
#     servers get a snapshot directory (docker-compose.snapshot.yml), and
#     memory and the state of the snapshot are sampled all along. Only for
#     shardcoredb and valkey; snapshot_report.py makes the tables.
#   get-zipf-e<X>, set-zipf-e<X>, mixed-zipf-e<X> = the *-zipf tests with
#     exponent X instead of ZIPF_EXP, so that one invocation can measure
#     several levels of skew.
#   get-hot, set-hot, mixed-hot = get, set and mixed on the HOT_KEYS keys of a
#     key set of their own (one key by default).
#   mget<N>, exists<N> = MGET / EXISTS of N random loaded keys per command.
#   mget<N>-set = MGET of N random loaded keys and SET of one, 1 : 1.
#   mget<N>-set-hot, mset<N>-hot = mget<N>-set and mset<N> on the HOT_KEYS keys
#     of the *-hot tests, so that commands of several keys meet on few keys.
#   del<N> = DEL of N keys per command, every key of a key set of DEL_KEYS keys
#     deleted exactly once; the test ends when they are all gone.
#   mset<N> = MSET of N random keys of a key set of their own, KEYS keys wide.
#   mget<N>-tag, exists<N>-tag, del<N>-tag, mset<N>-tag = the same with keys
#     that all share one hash tag ({t}: and the like as key prefix), so that a
#     server with Redis Cluster hash tags keeps them all on one shard. mget and
#     exists read a tagged copy of the key set, TAG_KEYS keys loaded before the
#     first of them.
#   get-churn = get, with every connection closed and opened again after
#     CHURN_REQUESTS requests.
#   expiry = the mixed load while EXPIRY_KEYS other keys expire at one instant;
#     timeline_report.py makes the tables.
#   longrun = LONGRUN_SECONDS of writes with two TTLs and reads, with memory
#     sampled all along; timeline_report.py makes the tables.
#   hotkey = latency at the fixed total rates of HOTKEY_RATES while a growing
#     share of the requests goes to one key (HOTKEY_SHARES), which is only read
#     or only written (HOTKEY_MODES). Sent by a client of its own
#     (crates/loadgen), not by memtier; hotkey_report.py makes the tables.
# Both overwrite tests leave the loaded keys with values of other sizes, so
# list them after get, set and mixed.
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
# overwrite, overwrite-random: value sizes as a memtier --data-size-list
# (size:weight,...). Every connection walks the list in a fixed cycle of 20
# values. None of the sizes is VALUE_BYTES, so the first write of a key changes
# its size as well.
OVERWRITE_SIZES="${OVERWRITE_SIZES:-20:4,45:4,70:3,110:3,150:2,210:2,300:1,430:1}"
ZIPF_EXP="${ZIPF_EXP:-1}"         # *-zipf: exponent of the distribution (memtier --key-zipf-exp)
# 1 = every memtier connection draws a random key sequence of its own
# (--distinct-client-seed). 0 = all connections draw the same sequence, which
# is what memtier does by default. The *-zipf and overwrite-random tests
# always use 1.
DISTINCT_CLIENT_SEED="${DISTINCT_CLIENT_SEED:-0}"
# Latency at a fixed rate: after the closed-loop measurement of a test, which
# gives its peak, the test runs again at each of RATE_FRACTIONS percent of that
# peak (memtier --rate-limiting), DURATION seconds each.
FIXED_RATE="${FIXED_RATE:-0}"
RATE_FRACTIONS="${RATE_FRACTIONS:-50 80}"
RATE_TESTS="${RATE_TESTS:-get set mixed}"   # the tests that get fixed-rate steps
# The peak the fractions are taken of, per test, in ops/s, instead of the
# closed-loop result of the same run: "get=150000 set=140000". Every target is
# then measured at the same rates, for example at shares of the peak of the
# slowest target measured before. Tests not named use the run's own peak.
RATE_PEAKS="${RATE_PEAKS:-}"
# 0 = leave out the closed-loop step of every test, so that only its
# fixed-rate steps run. Needs FIXED_RATE=1 and, for every test of TESTS, a
# place in RATE_TESTS and a peak in RATE_PEAKS.
CLOSED_LOOP="${CLOSED_LOOP:-1}"
# snapshot: seconds of load before the BGSAVE, the longest the snapshot may
# take, and seconds of load measured after it has ended. The load runs for the
# sum of the three (plus 5 s, so that the last second of the window after the
# snapshot is complete); a snapshot that is not done within the window ends
# the invocation. The first SNAPSHOT_BEFORE - 30 seconds are not used by
# snapshot_report.py, which takes 30 s on each side.
SNAPSHOT_BEFORE="${SNAPSHOT_BEFORE:-35}"
SNAPSHOT_WINDOW="${SNAPSHOT_WINDOW:-60}"
SNAPSHOT_AFTER="${SNAPSHOT_AFTER:-35}"
SNAPSHOT_SAMPLE_MS="${SNAPSHOT_SAMPLE_MS:-200}"   # memory and snapshot state, every this many ms
SNAPSHOT_LOAD="${SNAPSHOT_LOAD:-mixed}"           # the test whose load runs meanwhile: mixed, set or get
# hotkey: total requests per second (one or more; every server gets the same),
# percent of them that go to the hot key, whether that key is read or written,
# and seconds measured and not measured per step. The connections are
# THREADS x CLIENTS as in every test; the client has HOTKEY_THREADS threads.
HOTKEY_RATES="${HOTKEY_RATES:-}"
HOTKEY_SHARES="${HOTKEY_SHARES:-0 25 50 75 90}"
HOTKEY_MODES="${HOTKEY_MODES:-read write}"
HOTKEY_SECONDS="${HOTKEY_SECONDS:-15}"
HOTKEY_WARMUP="${HOTKEY_WARMUP:-2}"
HOTKEY_THREADS="${HOTKEY_THREADS:-4}"
# get-hot, set-hot, mixed-hot: the number of keys of their key set ("hot:"),
# loaded before the first of them. 1 = every request goes to one key.
HOT_KEYS="${HOT_KEYS:-1}"
# del<N>: keys loaded into a key set of their own ("del:") before each such
# test, which then deletes every one of them exactly once, N per command. The
# count is rounded down to a multiple of N x connections.
DEL_KEYS="${DEL_KEYS:-4800000}"
# mget<N>-tag, exists<N>-tag: keys of their tagged key set ("{t}:"), loaded
# before the first of them.
TAG_KEYS="${TAG_KEYS:-$KEYS}"
# get-churn: requests a connection sends before memtier closes it and opens a
# new one (memtier --reconnect-interval).
CHURN_REQUESTS="${CHURN_REQUESTS:-4}"
# expiry: EXPIRY_KEYS keys of a key set of their own ("exp:") are written with
# one common deadline (SET ... EXAT), EXPIRY_LEAD seconds after their load
# starts; the mixed load on the main key set runs from the end of that load to
# EXPIRY_AFTER seconds after the deadline, with a sampler of DBSIZE and memory
# every EXPIRY_SAMPLE_MS.
EXPIRY_KEYS="${EXPIRY_KEYS:-5000000}"
EXPIRY_LEAD="${EXPIRY_LEAD:-120}"
EXPIRY_AFTER="${EXPIRY_AFTER:-90}"
EXPIRY_SAMPLE_MS="${EXPIRY_SAMPLE_MS:-200}"
# longrun: LONGRUN_SECONDS of a closed-loop load on the main key set: SET with
# a TTL of LONGRUN_SHORT_TTL seconds, SET with TTL_SECONDS and GET, 1:1:2, keys
# at random, value sizes from OVERWRITE_SIZES. A sampler records DBSIZE and
# INFO memory every LONGRUN_SAMPLE_MS.
LONGRUN_SECONDS="${LONGRUN_SECONDS:-7200}"
LONGRUN_SHORT_TTL="${LONGRUN_SHORT_TTL:-5}"
LONGRUN_SAMPLE_MS="${LONGRUN_SAMPLE_MS:-1000}"
# Valkey io-threads sweep: a list such as "1 2 4", or "auto" for a list derived
# from the core count. The `valkey` target is then measured once per value, as
# valkey-io<N>. Empty = one `valkey` target with VALKEY_IO_THREADS.
VALKEY_IO_SWEEP="${VALKEY_IO_SWEEP:-}"
# perf stat counters of the server during every measured step: auto = when perf
# can be used on the server host and that host has hardware counters, 1 =
# required (and used with whatever events the host has), 0 = off.
PERF="${PERF:-auto}"
PERF_EVENTS="${PERF_EVENTS:-cycles,instructions,cache-misses,dTLB-load-misses,context-switches}"
# Two-host mode: SERVER_SSH is the SSH destination of the server host
# (user@host), SERVER_ADDR the address of that host which this host reaches and
# which the servers bind to. Without SERVER_SSH everything runs on one docker
# host over loopback.
SERVER_SSH="${SERVER_SSH:-}"
STRICT="${STRICT:-0}"             # 1 = a preflight warning ends the invocation
RUN_ID="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"

# Keys are a 4-byte prefix + 12 digits = exactly 16 bytes. `incr` and `setnx`
# use their own prefix ("ctr:", "idm:") over the range starting at KEY_MIN, so
# they never touch the loaded keys.
KEY_PREFIX="key:"
KEY_MIN=100000000000
KEY_MAX=$((KEY_MIN + KEYS - 1))
KEY_BYTES=16
# The *-zipf tests have a key set of their own: this prefix + a number from 1
# to KEYS, without padding. memtier's Zipf distribution is one over the key
# number itself (number n is drawn with a weight of 1 / n^exponent), so it is
# only skewed when the numbers start at 1: on the range above, which starts at
# 100000000000, every key is equally likely.
ZIPF_PREFIX="zipf:key:"
ZIPF_KEY_BYTES="$((${#ZIPF_PREFIX} + 1))-$((${#ZIPF_PREFIX} + ${#KEYS}))"
# Key sets of the hot-key, del<N> and expiry tests: other prefixes of the same
# length over the same range, so that their keys are 16 bytes long as well.
HOT_PREFIX="hot:"
DEL_PREFIX="del:"
MSET_PREFIX="mst:"
# Tagged key sets: every key has the hash tag of its set, and the prefix is
# 4 bytes long like the others.
TAG_PREFIX="{t}:"
TAG_DEL_PREFIX="{d}:"
TAG_MSET_PREFIX="{m}:"
EXP_PREFIX="exp:"

# Writes are sent as `SET key value EX seconds`, spelled out as a memtier
# arbitrary command. memtier's own --expiry-range sends SETEX instead, which not
# every target implements, and every target must get the same bytes.
SET_CMD="SET __key__ __data__ EX $TTL_SECONDS"
# Value size argument of memtier and what `meta` records for it; the overwrite
# tests replace both for their steps.
SIZE_ARG="--data-size=$VALUE_BYTES"
VALUE_DESC="$VALUE_BYTES"

die() { echo "error: $*" >&2; exit 1; }
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

if [ -n "$SERVER_SSH" ]; then
  [ -n "${SERVER_ADDR:-}" ] || die "SERVER_SSH needs SERVER_ADDR, the address of the server host that this host reaches"
  MODE=two-host
else
  SERVER_ADDR="${SERVER_ADDR:-127.0.0.1}"
  MODE=single-host
fi
export SERVER_SSH SERVER_ADDR STRICT

command -v docker >/dev/null || die "docker not found"
command -v python3 >/dev/null || die "python3 not found"
docker info >/dev/null 2>&1 || die "docker daemon not reachable"

# docker on the server host. In two-host mode that is the docker daemon of
# SERVER_SSH, which the docker client reaches over SSH; the server host needs
# docker and an SSH login, nothing else. On one host it is plain docker.
sdocker() {
  if [ -n "$SERVER_SSH" ]; then DOCKER_HOST="ssh://$SERVER_SSH" docker "$@"; else docker "$@"; fi
}
if [ -n "$SERVER_SSH" ]; then
  sdocker info >/dev/null 2>&1 \
    || die "docker on the server host is not reachable (tried: DOCKER_HOST=ssh://$SERVER_SSH docker info)"
fi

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

# ---- core split --------------------------------------------------------------
# On one host the server gets the first quarter of the CPUs docker sees, memtier
# the rest. memtier burns more CPU per request than the servers do, so an even
# split leaves the client as the bottleneck (measured with 4+4 on 8 CPUs: 70-80%
# client CPU and every target flat-lining near the same QPS). See bench/README.md.
# In two-host mode each side gets every CPU of its host unless told otherwise.
NCPU="$(docker info --format '{{.NCPU}}')"
if [ -n "$SERVER_SSH" ]; then
  SERVER_HOST_NCPU="$(sdocker info --format '{{.NCPU}}')"
  SERVER_CPUS="${SERVER_CPUS:-0-$((SERVER_HOST_NCPU - 1))}"
  CLIENT_CPUS="${CLIENT_CPUS:-0-$((NCPU - 1))}"
else
  SERVER_HOST_NCPU="$NCPU"
  [ "$NCPU" -ge 2 ] || die "need at least 2 CPUs to separate server and client"
  QUARTER=$((NCPU / 4))
  [ "$QUARTER" -ge 1 ] || QUARTER=1
  SERVER_CPUS="${SERVER_CPUS:-0-$((QUARTER - 1))}"
  CLIENT_CPUS="${CLIENT_CPUS:-$QUARTER-$((NCPU - 1))}"
fi
SERVER_NCPU="$(cpuset_count "$SERVER_CPUS")"
CLIENT_NCPU="$(cpuset_count "$CLIENT_CPUS")"
THREADS="${THREADS:-$CLIENT_NCPU}"                 # memtier threads = client cores
CONNS=$((THREADS * CLIENTS))

# Thread count per target. Every target gets the same SERVER_NCPU cores; the
# setting that makes best use of them differs (swept, see bench/README.md):
#   dragonfly: one proactor per core.
#   valkey:    io-threads = cores (the count includes the main thread; its I/O
#              threads busy-poll, so one more than cores halves throughput).
#   valkey-io<N>: the valkey target with io-threads N (see VALKEY_IO_SWEEP).
#   valkey-cluster: one single-threaded valkey-server per core.
#   redis:     io-threads = cores + 1 (with io-threads = cores it stayed at
#              ~1.1 busy cores; +1 is what actually fills them).
#   redis-1t:  stock Redis, io-threads 1, pinned to the first server core only.
#   shardcoredb, kevy: one shard thread per core.
SINGLE_CPU="${SERVER_CPUS%%[-,]*}"
export SERVER_CPUS CLIENT_CPUS SINGLE_CPU
export REDIS_IO_THREADS="${REDIS_IO_THREADS:-$((SERVER_NCPU + 1))}"
export VALKEY_IO_THREADS="${VALKEY_IO_THREADS:-$SERVER_NCPU}"
export DRAGONFLY_THREADS="${DRAGONFLY_THREADS:-$SERVER_NCPU}"
export SHARDCOREDB_THREADS="${SHARDCOREDB_THREADS:-$SERVER_NCPU}"
# shardcoredb-base: ShardcoreDB built from this commit instead of the
# checkout, for a before/after comparison in one invocation.
SHARDCOREDB_BASE_REF="${SHARDCOREDB_BASE_REF:-main}"
SHARDCOREDB_BASE_COMMIT=""
# shardcoredb-base2, shardcoredb-base3: two more builds of other commits, so
# that one invocation can interleave up to four builds of the server. They
# have no default commit.
SHARDCOREDB_BASE2_REF="${SHARDCOREDB_BASE2_REF:-}"
SHARDCOREDB_BASE3_REF="${SHARDCOREDB_BASE3_REF:-}"
SHARDCOREDB_BASE2_COMMIT=""
SHARDCOREDB_BASE3_COMMIT=""
case " $TARGETS " in
  *" shardcoredb-base2 "*)
    [ -n "$SHARDCOREDB_BASE2_REF" ] || die "the target shardcoredb-base2 needs SHARDCOREDB_BASE2_REF, the commit to build" ;;
esac
case " $TARGETS " in
  *" shardcoredb-base3 "*)
    [ -n "$SHARDCOREDB_BASE3_REF" ] || die "the target shardcoredb-base3 needs SHARDCOREDB_BASE3_REF, the commit to build" ;;
esac
# shardcoredb-features: the checkout built with these cargo features (comma
# separated), next to the default build of the `shardcoredb` target.
export SHARDCOREDB_FEATURES="${SHARDCOREDB_FEATURES:-}"
case " $TARGETS " in
  *" shardcoredb-features "*)
    [ -n "$SHARDCOREDB_FEATURES" ] || die "the target shardcoredb-features needs SHARDCOREDB_FEATURES, the cargo features to build with (e.g. replication)" ;;
esac
export KEVY_THREADS="${KEVY_THREADS:-$SERVER_NCPU}"
export VALKEY_MAXCLIENTS="${VALKEY_MAXCLIENTS:-10000}"
VALKEY_CLUSTER_CPUS="$(cpuset_list "$SERVER_CPUS")"   # one node per CPU
export VALKEY_CLUSTER_CPUS
VALKEY_CLUSTER_PORT=7400                               # first node; node i listens on this + i

# The io-threads values to try for Valkey on `$1` cores: 1 (no I/O threads),
# half and three quarters of the cores, and one below, at and above the core
# count. The value counts the main thread.
valkey_io_auto() {
  local n="$1" v out=""
  for v in 1 $(((n + 1) / 2)) $((n * 3 / 4)) $((n - 1)) "$n" $((n + 1)); do
    [ "$v" -ge 1 ] || continue
    case " $out " in *" $v "*) ;; *) out="$out $v" ;; esac
  done
  # shellcheck disable=SC2086
  printf '%s\n' $out | sort -n | tr '\n' ' ' | sed 's/ $//'
}

# With VALKEY_IO_SWEEP the `valkey` target becomes one target per value.
if [ -n "$VALKEY_IO_SWEEP" ]; then
  [ "$VALKEY_IO_SWEEP" != auto ] || VALKEY_IO_SWEEP="$(valkey_io_auto "$SERVER_NCPU")"
  expanded=""
  for target in $TARGETS; do
    if [ "$target" = valkey ]; then
      for v in $VALKEY_IO_SWEEP; do expanded="$expanded valkey-io$v"; done
    else
      expanded="$expanded $target"
    fi
  done
  TARGETS="${expanded# }"
fi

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

# The `snapshot` test runs the servers with a snapshot directory: an override
# on top of the compose file.
COMPOSE_ARGS=(-f "$COMPOSE_FILE")
case " $TESTS " in
  *" snapshot "*)
    COMPOSE_ARGS+=(-f "$BENCH_DIR/docker-compose.snapshot.yml")
    for target in $TARGETS; do
      case "$target" in
        shardcoredb|shardcoredb-base|valkey|valkey-io[0-9]*) ;;
        *) die "the snapshot test supports the targets shardcoredb, shardcoredb-base, valkey and valkey-io<N>, not '$target'" ;;
      esac
    done ;;
esac
# COMPOSE_OVERRIDE: one more compose file on top of these, for a server started
# another way than docker-compose.yml starts it (docker-compose.replicated.yml
# runs ShardcoreDB as a single replicated node). env.txt names it.
COMPOSE_OVERRIDE="${COMPOSE_OVERRIDE:-}"
if [ -n "$COMPOSE_OVERRIDE" ]; then
  [ -f "$COMPOSE_OVERRIDE" ] || die "COMPOSE_OVERRIDE: no such file '$COMPOSE_OVERRIDE'"
  COMPOSE_ARGS+=(-f "$COMPOSE_OVERRIDE")
fi

# compose on the host of this script (the client) and on the server host.
# SHARDCOREDB_NODES=3, with COMPOSE_OVERRIDE=bench/docker-compose.cluster.yml:
# the `shardcoredb` target is a cluster of three replicated nodes, one
# container each. Every step then runs against the node that leads (found with
# INFO replication), and ends the invocation if that node did not lead every
# shard from the start of the step to its end.
SHARDCOREDB_NODES="${SHARDCOREDB_NODES:-1}"
case "$SHARDCOREDB_NODES" in
  1) ;;
  3) case "$COMPOSE_OVERRIDE" in
       *docker-compose.cluster.yml) ;;
       *) die "SHARDCOREDB_NODES=3 needs COMPOSE_OVERRIDE=bench/docker-compose.cluster.yml" ;;
     esac ;;
  *) die "SHARDCOREDB_NODES must be 1 or 3, got '$SHARDCOREDB_NODES'" ;;
esac
LEADER_SERVICE=""   # the service of the leading node, once bench_target knows it

compose() { docker compose "${COMPOSE_ARGS[@]}" -p scbench "$@"; }
scompose() { sdocker compose "${COMPOSE_ARGS[@]}" -p scbench "$@"; }

# The compose service a target runs as; for a ShardcoreDB cluster, the service
# of the node that leads.
service_of() {
  case "$1" in
    valkey-io[0-9]*) echo valkey ;;
    shardcoredb) echo "${LEADER_SERVICE:-shardcoredb}" ;;
    *) echo "$1" ;;
  esac
}

is_cluster() { [ "$1" = valkey-cluster ]; }

# The port memtier connects to; for a cluster, that of its first node.
port_of() {
  case "$(service_of "$1")" in
    redis) echo 7379 ;;
    valkey) echo 7380 ;;
    dragonfly) echo 7381 ;;
    redis-1t) echo 7382 ;;
    shardcoredb|shardcoredb-base|shardcoredb-base[23]|shardcoredb-features|shardcoredb-split) echo 7383 ;;
    kevy) echo 7384 ;;
    shardcoredb-2) echo 7385 ;;   # nodes 2 and 3 of a ShardcoreDB cluster
    shardcoredb-3) echo 7386 ;;
    valkey-cluster) echo "$VALKEY_CLUSTER_PORT" ;;
    *) die "unknown target '$1' (add it to docker-compose.yml and port_of)" ;;
  esac
}

# Every port a target listens on: one, or one per node of a cluster.
ports_of() {
  local i=0 out=""
  if is_cluster "$1"; then
    while [ "$i" -lt "$SERVER_NCPU" ]; do out="$out $((VALKEY_CLUSTER_PORT + i))"; i=$((i + 1)); done
    echo "${out# }"
  else
    port_of "$1"
  fi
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
    valkey-io[0-9]*) echo "${1#valkey-io}" ;;
    valkey-cluster) echo "$SERVER_NCPU" ;;
    dragonfly) echo "$DRAGONFLY_THREADS" ;;
    shardcoredb|shardcoredb-base|shardcoredb-base[23]|shardcoredb-features|shardcoredb-split) echo "$SHARDCOREDB_THREADS" ;;
    kevy) echo "$KEVY_THREADS" ;;
  esac
}

# Connections memtier opens to a target. In cluster mode every memtier client
# holds one connection to every node.
conns_of() {
  if is_cluster "$1"; then echo $((CONNS * SERVER_NCPU)); else echo "$CONNS"; fi
}

for target in $TARGETS; do port_of "$target" >/dev/null; done

cleanup() {
  sdocker rm -f scbench-perf scbench-sampler scbench-hotkey >/dev/null 2>&1 || true
  compose down --remove-orphans --timeout 2 >/dev/null 2>&1 || true
  if [ -n "$SERVER_SSH" ]; then
    scompose down --remove-orphans --timeout 2 >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# Send one inline RESP command from the client container, print the raw reply.
# Uses bash /dev/tcp so no target-specific CLI is needed. A PING is sent behind
# the command and the reply is read up to its +PONG, so the reply is complete
# and nothing waits for a timeout to pass (at most 5 s for a server that does
# not answer).
resp() {
  local port="$1" cmd="$2"
  docker exec scbench-client bash -c '
    exec 3<>"/dev/tcp/$3/$1" || exit 1
    printf "%s\r\nPING\r\n" "$2" >&3
    timeout 5 sed "/^+PONG/q" <&3' _ "$port" "$cmd" "$SERVER_ADDR" 2>/dev/null | tr -d '\r' | sed '$d'
}

# One command sent to every port of a target. For a cluster each reply is
# preceded by a line that names the node.
resp_all() {
  local target="$1" cmd="$2" port
  for port in $(ports_of "$target"); do
    if is_cluster "$target"; then echo "# node $port"; fi
    resp "$port" "$cmd"
  done
}

# DBSIZE of a target as one reply line; for a cluster the sum over its nodes.
dbsize_of() {
  local target="$1" port reply sum=0
  for port in $(ports_of "$target"); do
    reply="$(resp "$port" DBSIZE | head -n 1)"
    case "$reply" in
      :[0-9]*) sum=$((sum + ${reply#:})) ;;
      *) echo "$reply"; return 0 ;;
    esac
  done
  echo ":$sum"
}

wait_ready() {
  local port="$1" reply
  for _ in $(seq 1 100); do
    reply="$(docker exec scbench-client bash -c '
        exec 3<>"/dev/tcp/$2/$1" || exit 1
        printf "PING\r\n" >&3
        timeout 2 head -c 5 <&3' _ "$port" "$SERVER_ADDR" 2>/dev/null || true)"
    if [ "$reply" = "+PONG" ]; then return 0; fi
    sleep 0.2
  done
  return 1
}

# A cluster is ready when every node holds the whole slot map and knows every
# other node.
wait_cluster() {
  local target="$1" port info ok
  for _ in $(seq 1 100); do
    ok=1
    for port in $(ports_of "$target"); do
      info="$(resp "$port" "CLUSTER INFO")"
      echo "$info" | grep -q '^cluster_state:ok$' || ok=0
      echo "$info" | grep -q "^cluster_known_nodes:$SERVER_NCPU\$" || ok=0
    done
    if [ "$ok" = 1 ]; then return 0; fi
    sleep 0.2
  done
  return 1
}

# The services of a target's nodes: one, or the three of a ShardcoreDB cluster.
nodes_of() {
  if [ "$1" = shardcoredb ] && [ "$SHARDCOREDB_NODES" = 3 ]; then
    echo "shardcoredb shardcoredb-2 shardcoredb-3"
  else
    service_of "$1"
  fi
}

is_replicated_cluster() { [ "$1" = shardcoredb ] && [ "$SHARDCOREDB_NODES" = 3 ]; }

# A ShardcoreDB cluster is ready when one node leads and serves every shard
# with both other nodes connected. That node becomes LEADER_SERVICE.
wait_leader() {
  local service info
  for _ in $(seq 1 150); do
    for service in $(LEADER_SERVICE="" nodes_of shardcoredb); do
      info="$(resp "$(port_of "$service")" "INFO replication")"
      if echo "$info" | grep -q '^role:master$' \
        && echo "$info" | grep -q "^shards_served:$SHARDCOREDB_THREADS\$" \
        && [ "$(echo "$info" | grep -c '^shard_[0-9]*:role=leader,serving=1,.*,peers_connected=2\(,\|$\)')" = "$SHARDCOREDB_THREADS" ]; then
        LEADER_SERVICE="$service"
        return 0
      fi
    done
    sleep 0.2
  done
  return 1
}

# What must not change while a step runs: the leading node's role and the
# term of each of its shards.
leadership() {
  resp "$(port_of "$1")" "INFO replication" \
    | sed -n -e '/^role:/p' -e 's/^\(shard_[0-9]*:role=[a-z]*\),.*,\(term=[0-9]*\),.*/\1,\2/p'
}

# The CPU time each node of a cluster has used so far (microseconds, from its
# cgroup) and the time of the reading, so that the difference over a step
# shows what the followers spent.
nodes_cpu() {
  local service
  for service in $(LEADER_SERVICE="" nodes_of shardcoredb); do
    # shellcheck disable=SC2016  # the script is for the shell in the container
    echo "NODE $service $(sdocker exec "scbench-$service" sh -c \
      'echo "$(sed -n "s/^usage_usec //p" /sys/fs/cgroup/cpu.stat) $(date +%s.%N)"' 2>/dev/null)"
  done
}

# RSS + CPU ticks of the server process, read from /proc inside its container.
# Summed over every process whose comm matches, so wrappers (tini) don't matter.
# Then one THREAD line per server thread, from /proc/<pid>/task/<tid>/: user and
# system CPU ticks, voluntary and involuntary context switches, the CPU it last
# ran on, and its name. The difference between two snapshots is what a thread
# did in between (report.py writes it to threads.csv).
server_snapshot() {
  local target="$1" out="$2"
  # shellcheck disable=SC2016  # the script is for the shell in the container
  sdocker exec "scbench-$(service_of "$target")" sh -c '
    for d in /proc/[0-9]*; do
      read -r comm < "$d/comm" 2>/dev/null || continue
      case "$comm" in
        redis-server|valkey-server|dragonfly|shardcoredb|kevy)
          grep -E "^Vm(RSS|HWM):" "$d/status"
          echo "TICKS $(cut -d" " -f14,15 "$d/stat")"
          for t in "$d"/task/[0-9]*; do
            read -r stat < "$t/stat" 2>/dev/null || continue
            read -r tcomm < "$t/comm" 2>/dev/null || continue
            # The fields after the name, which may hold spaces and brackets:
            # utime is the 12th, stime the 13th, the last CPU the 37th.
            set -- ${stat##*) }
            vol=$(sed -n "s/^voluntary_ctxt_switches:[[:space:]]*//p" "$t/status" 2>/dev/null)
            invol=$(sed -n "s/^nonvoluntary_ctxt_switches:[[:space:]]*//p" "$t/status" 2>/dev/null)
            echo "THREAD ${d#/proc/} ${t##*/} ${12} ${13} ${vol:-0} ${invol:-0} ${37} $tcomm"
          done
          ;;
      esac
    done
    echo "TS $(date +%s.%N)"' > "$out"
  grep -q '^VmRSS:' "$out" || die "could not read server RSS for $target"
}

# perf stat on the server processes for the length of one step. perf runs in
# the tools container, inside the PID namespace of the server container, and
# counts until perf_stop interrupts it; what it prints is the step's perf.txt.
PERF_ON=0
perf_start() {
  local target="$1"
  [ "$PERF_ON" = 1 ] || return 0
  sdocker rm -f scbench-perf >/dev/null 2>&1 || true
  # shellcheck disable=SC2016  # the script is for the shell in the container
  sdocker run -d --name scbench-perf --privileged \
    --pid "container:scbench-$(service_of "$target")" scbench-tools:local sh -c '
      pids=""
      for d in /proc/[0-9]*; do
        read -r comm < "$d/comm" 2>/dev/null || continue
        case "$comm" in
          redis-server|valkey-server|dragonfly|shardcoredb|kevy) pids="$pids${pids:+,}${d#/proc/}" ;;
        esac
      done
      [ -n "$pids" ] || { echo "no server process found" >&2; exit 1; }
      exec perf stat -x, -e "$1" -p "$pids"' _ "$PERF_EVENTS" >/dev/null 2>&1 \
    || log "perf: could not start for $target"
  sleep 0.3   # let perf attach before the load starts
}

perf_stop() {
  local out="$1"
  [ "$PERF_ON" = 1 ] || return 0
  sdocker kill -s INT scbench-perf >/dev/null 2>&1 || true
  sdocker wait scbench-perf >/dev/null 2>&1 || true
  sdocker logs scbench-perf > "$out" 2>&1 || true
  sdocker rm -f scbench-perf >/dev/null 2>&1 || true
}

# Run memtier inside the pinned client container. Records its own user+sys CPU
# time (shell `times`) and wall time so client saturation is visible.
memtier() {
  local rel="$1"; shift
  docker exec --user "$(id -u):$(id -g)" scbench-client bash -c '
    out="/out/$1"; shift
    start=$(date +%s.%N)
    memtier_benchmark "$@" > "$out/memtier.log" 2>&1
    rc=$?
    end=$(date +%s.%N)
    { times; echo "WALL $start $end"; } > "$out/client.times"
    exit $rc' _ "$rel" "$@"
}

# ---- the snapshot test ----------------------------------------------------------
# A sampler runs next to the server for the length of the step: in the PID
# namespace of the server container (it sees the server's processes, and the
# child a fork makes) and in the host's cgroup namespace (it reads the
# container's memory cgroup). Every SAMPLE_MS it prints one line:
#   S <unix time> procs=<n> rss_kb=<sum of VmRSS> anon_kb=<sum of RssAnon>
#     write_bytes=<sum of /proc/<pid>/io write_bytes> cg_anon=<bytes>
#     cg_file=<bytes> cg_current=<bytes> saving=<rdb_bgsave_in_progress>
#     [keys=<DBSIZE> used=<used_memory> dead=<log_dead_bytes>] pids=<pid:comm,...>
# The commands it sends to the server each time are SAMPLER_QUERY, separated
# by "|": "INFO persistence" for the snapshot test, "DBSIZE|INFO memory" for
# expiry and longrun; the fields in brackets come from the latter.
# The VmRSS sum counts a page shared by a parent and its forked child twice;
# the cgroup's anon counts it once, and also counts the copies that
# copy-on-write makes. The sampler is pinned to the client's CPUs on one host.
# shellcheck disable=SC2016  # the script is for the shell in the container
SAMPLER_SCRIPT='
port=$1 addr=$2 ms=$3 query=$4
req=""
IFS="|"; for c in $query; do req="$req$c"$'"'"'\r\n'"'"'; done; unset IFS
interval=$(awk -v m="$ms" "BEGIN { printf \"%.3f\", m / 1000 }")
cg=""
while :; do
  ts=$(date +%s.%N)
  n=0 rss=0 anon=0 wb=0 pids=""
  for d in /proc/[0-9]*; do
    read -r comm < "$d/comm" 2>/dev/null || continue
    case "$comm" in
      shardcoredb*|valkey*)
        m=$(awk "/^VmRSS:/ { r = \$2 } /^RssAnon:/ { a = \$2 } END { print r + 0, a + 0 }" "$d/status" 2>/dev/null) || continue
        rss=$((rss + ${m% *})); anon=$((anon + ${m#* }))
        w=$(awk "/^write_bytes:/ { print \$2 }" "$d/io" 2>/dev/null)
        wb=$((wb + ${w:-0}))
        n=$((n + 1)); pids="$pids${pids:+,}${d#/proc/}:$comm"
        [ -n "$cg" ] || cg="/sys/fs/cgroup$(sed -n "s/^0:://p" "$d/cgroup" 2>/dev/null)"
        ;;
    esac
  done
  cga=$(awk "\$1 == \"anon\" { print \$2 }" "$cg/memory.stat" 2>/dev/null)
  cgf=$(awk "\$1 == \"file\" { print \$2 }" "$cg/memory.stat" 2>/dev/null)
  cur=$(cat "$cg/memory.current" 2>/dev/null)
  reply=$( { exec 3<>"/dev/tcp/$addr/$port" && printf "%sPING\r\n" "$req" >&3 \
    && timeout 2 sed "/^+PONG/q" <&3; } 2>/dev/null | tr -d "\r")
  saving=$(echo "$reply" | sed -n "s/^rdb_bgsave_in_progress://p")
  extra=""
  case "$query" in
    *DBSIZE*) extra="keys=$(echo "$reply" | sed -n "s/^://p" | head -n 1) used=$(echo "$reply" | sed -n "s/^used_memory://p") dead=$(echo "$reply" | sed -n "s/^log_dead_bytes://p") " ;;
  esac
  echo "S $ts procs=$n rss_kb=$rss anon_kb=$anon write_bytes=$wb cg_anon=${cga:--} cg_file=${cgf:--} cg_current=${cur:--} saving=${saving:--} ${extra}pids=$pids"
  sleep "$interval"
done'

sampler_start() {
  local target="$1" pin=()
  if [ -z "$SERVER_SSH" ]; then pin=(--cpuset-cpus "$CLIENT_CPUS"); fi
  sdocker rm -f scbench-sampler >/dev/null 2>&1 || true
  sdocker run -d --name scbench-sampler --network host --cgroupns host --cap-add SYS_PTRACE \
    ${pin[@]+"${pin[@]}"} --pid "container:scbench-$(service_of "$target")" \
    scbench-tools:local bash -c "$SAMPLER_SCRIPT" _ "$(port_of "$target")" "$SERVER_ADDR" \
    "${SAMPLE_MS:-$SNAPSHOT_SAMPLE_MS}" "${SAMPLER_QUERY:-INFO persistence}" \
    >/dev/null || die "could not start the sampler for $target"
}

sampler_stop() {
  sdocker logs scbench-sampler > "$1" 2>&1 || true
  sdocker rm -f scbench-sampler >/dev/null 2>&1 || true
  grep -q '^S .* procs=[1-9]' "$1" || die "the sampler found no server process (see $1)"
}

# SNAPSHOT_BEFORE seconds after the load was started, send one BGSAVE. bgsave.txt
# gets the time it was sent and the time the reply came, on the clock of the
# docker host (the one the sampler and memtier use), and the reply.
snapshot_trigger() {
  local target="$1" rel="$2"
  sleep "$SNAPSHOT_BEFORE"
  # shellcheck disable=SC2016  # the script is for the shell in the container
  docker exec scbench-client bash -c '
    exec 3<>"/dev/tcp/$2/$1" || exit 1
    t0=$(date +%s.%N)
    printf "BGSAVE\r\n" >&3
    IFS= read -r reply <&3
    t1=$(date +%s.%N)
    echo "$t0 $t1 $reply" | tr -d "\r"' _ "$(port_of "$target")" "$SERVER_ADDR" \
    > "$RESULTS_DIR/$rel/bgsave.txt" || die "$target: BGSAVE could not be sent"
  log "  BGSAVE: $(cut -d' ' -f3- "$RESULTS_DIR/$rel/bgsave.txt")"
}

# After the load: the snapshot must be over and have succeeded. Records the
# server's persistence section and the files in the snapshot directory.
snapshot_finish() {
  local target="$1" rel="$2" out
  out="$RESULTS_DIR/$rel"
  resp "$(port_of "$target")" "INFO persistence" > "$out/persistence.after" || true
  grep -q '^rdb_bgsave_in_progress:0$' "$out/persistence.after" \
    || die "$target: the snapshot did not end within the load ($SNAPSHOT_WINDOW s allowed); raise SNAPSHOT_WINDOW"
  grep -q '^rdb_last_bgsave_status:ok$' "$out/persistence.after" \
    || die "$target: the snapshot failed (see $out/persistence.after)"
  # shellcheck disable=SC2016  # the script is for the shell in the container
  sdocker exec "scbench-$(service_of "$target")" sh -c \
    'ls -ln /snapshots; echo "TOTAL_BYTES $(du -sb /snapshots | cut -f1)"; df -k /snapshots; grep " / " /proc/mounts' \
    > "$out/snapshot_files.txt" 2>&1 || true
}

# One measured (or load) step: snapshot server, run memtier, snapshot again.
# `$3` names the step's directory: the test, or <test>@<percent> for a step at
# a fixed rate. STEP_META holds extra lines for the step's meta file.
MODE_ARGS=()
step() {
  local run="$1" target="$2" name="$3"; shift 3
  local rel="run$run/$target/$name" port
  port="$(port_of "$target")"
  mkdir -p "$RESULTS_DIR/$rel"
  cat > "$RESULTS_DIR/$rel/meta" <<EOF
run_id=$RUN_ID
run=$run
target=$target
image=$(sdocker inspect --format '{{.Config.Image}}' "scbench-$(service_of "$target")")
test=${name%%@*}
server_cpus=$(cpus_of "$target")
server_ncpu=$(cpuset_count "$(cpus_of "$target")")
server_threads=$(threads_of "$target")
client_cpus=$CLIENT_CPUS
client_ncpu=$CLIENT_NCPU
threads=$THREADS
clients=$CLIENTS
conns=$(conns_of "$target")
pipeline=$PIPELINE
key_bytes=${KEY_DESC:-$KEY_BYTES}
value_bytes=$VALUE_DESC
keys=$KEYS
mode=$MODE
memtier_mode=$(is_cluster "$target" && echo cluster || echo standalone)
EOF
  if [ -n "${STEP_META:-}" ]; then echo "$STEP_META" >> "$RESULTS_DIR/$rel/meta"; fi
  # INFO memory before and after the step, outside the window the /proc
  # snapshots measure. For ShardcoreDB it holds the counters of the log.
  resp_all "$target" "INFO memory" > "$RESULTS_DIR/$rel/info_memory.before" || true
  local led=""
  if is_replicated_cluster "$target"; then
    resp "$port" "INFO replication" > "$RESULTS_DIR/$rel/info_replication.before" || true
    led="$(leadership "$target")"
    nodes_cpu > "$RESULTS_DIR/$rel/nodes_cpu.before"
  fi
  perf_start "$target"
  server_snapshot "$target" "$RESULTS_DIR/$rel/server.before"
  # shellcheck disable=SC2054  # the commas are memtier's list of percentiles
  local margs=(
    --server="$SERVER_ADDR" --port="$port" --protocol=redis
    --threads="$THREADS" --clients="$CLIENTS" --pipeline="$PIPELINE"
    "$SIZE_ARG"
    --key-prefix="$KEY_PREFIX" --key-minimum="$KEY_MIN" --key-maximum="$KEY_MAX"
    --print-percentiles=50,99,99.9 --hide-histogram
    --json-out-file="/out/$rel/memtier.json"
    ${MODE_ARGS[@]+"${MODE_ARGS[@]}"}
    "$@"
  )
  local ok=1
  if [ "${STEP_SNAPSHOT:-0}" = 1 ]; then
    # The load in the background; meanwhile the sampler records memory and
    # the snapshot state, and one BGSAVE goes out SNAPSHOT_BEFORE seconds in.
    sampler_start "$target"
    memtier "$rel" "${margs[@]}" &
    local load_pid=$!
    snapshot_trigger "$target" "$rel"
    wait "$load_pid" || ok=0
    sampler_stop "$RESULTS_DIR/$rel/samples.txt"
    [ "$ok" = 0 ] || snapshot_finish "$target" "$rel"
  elif [ "${STEP_SAMPLER:-0}" = 1 ]; then
    # The load with the sampler beside it, nothing else (expiry, longrun).
    sampler_start "$target"
    memtier "$rel" "${margs[@]}" || ok=0
    sampler_stop "$RESULTS_DIR/$rel/samples.txt"
  else
    memtier "$rel" "${margs[@]}" || ok=0
  fi
  if [ "$ok" = 0 ]; then
    tail -n 20 "$RESULTS_DIR/$rel/memtier.log" >&2 || true
    die "memtier failed: $rel"
  fi
  server_snapshot "$target" "$RESULTS_DIR/$rel/server.after"
  perf_stop "$RESULTS_DIR/$rel/perf.txt"
  if is_replicated_cluster "$target"; then
    nodes_cpu > "$RESULTS_DIR/$rel/nodes_cpu.after"
    resp "$port" "INFO replication" > "$RESULTS_DIR/$rel/info_replication.after" || true
    resp "$port" "INFO persistence" > "$RESULTS_DIR/$rel/info_persistence.after" || true
    # A node that lost its shards answers -READONLY, and memtier would report
    # the rate of those answers.
    [ "$(leadership "$target")" = "$led" ] \
      || die "$rel: the leadership of the cluster changed during the step (see $RESULTS_DIR/$rel/info_replication.*)"
    # A leader that stays, but cannot reach the other nodes for a moment,
    # refuses requests with -TRYAGAIN meanwhile. memtier counts a refused
    # request like an answered one and prints a line for each.
    local refused
    refused="$(grep -c 'handle error response' "$RESULTS_DIR/$rel/memtier.log" || true)"
    echo "$refused" > "$RESULTS_DIR/$rel/error_replies"
    [ "$refused" = 0 ] || log "  WARNING $rel: $refused requests were answered with an error (see memtier.log)"
  fi
  resp_all "$target" "INFO memory" > "$RESULTS_DIR/$rel/info_memory.after" || true
  # Key count after the step, where the server can report it.
  dbsize_of "$target" > "$RESULTS_DIR/$rel/dbsize.after" || true
}

# Does the server implement the command a test is made of? Sends it once on a
# throwaway key; an error reply means no. Without this check memtier would
# happily report the rate at which the server returns errors.
supports() {
  local port="$1" cmd="$2" reply
  reply="$(resp "$port" "$cmd" | head -n 1)"
  resp "$port" "DEL scbench:probe" >/dev/null || true
  case "$reply" in
    # A cluster node that does not own the slot of the probe key answers with a
    # redirect. It does so after looking up the command, so the command exists.
    -MOVED*) ;;
    -*|"") SKIP_REASON="$reply"; return 1 ;;
  esac
}

# What a test sends. Sets, for the test `$1`:
#   T_ARGS      the memtier arguments that make the test
#   T_PREFIX    its key prefix, T_KEY_MIN the first key number, T_NKEYS the
#               size of its key range, T_KEY_BYTES the length of a key
#   T_SIZE      memtier's value size argument, T_VALUE what `meta` records for it
#   T_PROBE     a command to send once first: an error reply skips the test
#   T_DISTINCT  1 = every connection draws a random sequence of its own
test_spec() {
  T_ARGS=()
  T_PREFIX="$KEY_PREFIX"
  T_KEY_MIN="$KEY_MIN"
  T_KEY_BYTES="$KEY_BYTES"
  T_NKEYS="$KEYS"
  T_SIZE="--data-size=$VALUE_BYTES"
  T_VALUE="$VALUE_BYTES"
  T_PROBE=""
  T_ZIPF=0
  T_HOT=0
  T_TAG=0
  T_DISTINCT="$DISTINCT_CLIENT_SEED"
  case "$1" in
    get)   T_ARGS=(--ratio=0:1 --key-pattern=R:R) ;;
    set)   T_ARGS=(--command="$SET_CMD" --command-key-pattern=R) ;;
    mixed) T_ARGS=(--command="$SET_CMD" --command-ratio=1 --command-key-pattern=R
                   --command="GET __key__" --command-ratio=10 --command-key-pattern=R) ;;
    # The load of SNAPSHOT_LOAD, with one snapshot in the middle (see run_test).
    snapshot)
      case "$SNAPSHOT_LOAD" in
        mixed|set|get) test_spec "$SNAPSHOT_LOAD" ;;
        *) die "SNAPSHOT_LOAD must be mixed, set or get, got '$SNAPSHOT_LOAD'" ;;
      esac
      return 0 ;;
    # The hot key is the first of the *-hot tests; run_hotkey does the rest.
    hotkey) T_HOT=1 ;;
    # The same three with keys from a Zipf distribution, on the key set of
    # ZIPF_PREFIX: a few keys take most of the requests. Every connection
    # draws a sequence of its own; with one shared sequence all connections
    # would ask for the same key at the same moment.
    get-zipf)   zipf_spec
                T_ARGS=(--ratio=0:1 --key-pattern=Z:Z --key-zipf-exp="$ZIPF_EXP") ;;
    set-zipf)   zipf_spec
                T_ARGS=(--command="$SET_CMD" --command-key-pattern=Z --key-zipf-exp="$ZIPF_EXP") ;;
    mixed-zipf) zipf_spec
                T_ARGS=(--command="$SET_CMD" --command-ratio=1 --command-key-pattern=Z
                        --command="GET __key__" --command-ratio=10 --command-key-pattern=Z
                        --key-zipf-exp="$ZIPF_EXP") ;;
    # The zipf tests with an exponent of their own: get-zipf-e1.2 and so on.
    get-zipf-e*|set-zipf-e*|mixed-zipf-e*)
      local exp="${1##*-e}" base="${1%-e*}"
      case "$exp" in ""|*[!0-9.]*) die "$1: the exponent after -e must be a number" ;; esac
      ZIPF_EXP="$exp" test_spec "$base"
      return 0 ;;
    # One hot key (or HOT_KEYS of them) that every request goes to. With
    # mget<N>-set and mset<N>, commands of several keys meet on few keys.
    get-hot|set-hot|mixed-hot|mget[0-9]*-set-hot|mset[0-9]*-hot)
      test_spec "${1%-hot}"
      T_PREFIX="$HOT_PREFIX"; T_NKEYS="$HOT_KEYS"; T_HOT=1
      return 0 ;;
    # N random loaded keys per command. memtier puts a key of its own into
    # every __key__ of a command (checked with MONITOR).
    # The multi-key tests with keys that share one hash tag.
    mget[0-9]*-tag|exists[0-9]*-tag)
      test_spec "${1%-tag}"
      T_PREFIX="$TAG_PREFIX"; T_NKEYS="$TAG_KEYS"; T_TAG=1
      return 0 ;;
    del[0-9]*-tag)
      test_spec "${1%-tag}"
      T_PREFIX="$TAG_DEL_PREFIX"
      return 0 ;;
    mset[0-9]*-tag)
      test_spec "${1%-tag}"
      T_PREFIX="$TAG_MSET_PREFIX"
      return 0 ;;
    # N random keys per MSET, on a key set of its own that it fills as it
    # goes (MSET leaves keys without a TTL; the loaded keys keep theirs).
    mset[0-9]*)
      local n="${1#mset}" i=0 cmd="MSET"
      [ "$n" -ge 1 ] || die "$1: the number of keys must be at least 1"
      while [ "$i" -lt "$n" ]; do cmd="$cmd __key__ __data__"; i=$((i + 1)); done
      T_PREFIX="$MSET_PREFIX"; T_PROBE="MSET scbench:probe x scbench:probe2 y"
      T_ARGS=(--command="$cmd" --command-key-pattern=R) ;;
    # MGET of N random loaded keys and SET of one, in equal numbers: what a
    # single-key write pays for the keys that multi-key reads name.
    mget[0-9]*-set)
      local n="${1%-set}"
      n="${n#mget}"
      [ "$n" -ge 1 ] || die "$1: the number of keys must be at least 1"
      T_PROBE="MGET scbench:probe scbench:probe2"
      T_ARGS=(--command="MGET$(keys_placeholders "$n")" --command-ratio=1 --command-key-pattern=R
              --command="$SET_CMD" --command-ratio=1 --command-key-pattern=R) ;;
    mget[0-9]*|exists[0-9]*)
      local n="${1##*[a-z]}" cmd
      cmd="$(echo "${1%%[0-9]*}" | tr "[:lower:]" "[:upper:]")"
      [ "$n" -ge 1 ] || die "$1: the number of keys must be at least 1"
      T_PROBE="$cmd scbench:probe scbench:probe2"
      T_ARGS=(--command="$cmd$(keys_placeholders "$n")" --command-key-pattern=R) ;;
    # N keys per DEL, each key of the "del:" key set exactly once (run_test
    # loads them and sets --requests).
    del[0-9]*)
      local n="${1#del}"
      [ "$n" -ge 1 ] || die "$1: the number of keys must be at least 1"
      T_PREFIX="$DEL_PREFIX"; T_PROBE="DEL scbench:probe scbench:probe2"
      T_ARGS=(--command="DEL$(keys_placeholders "$n")" --command-key-pattern=P) ;;
    get-churn) T_ARGS=(--ratio=0:1 --key-pattern=R:R --reconnect-interval="$CHURN_REQUESTS") ;;
    # The mixed load; run_test adds the keys that expire, and the sampler.
    expiry) T_ARGS=(--command="$SET_CMD" --command-ratio=1 --command-key-pattern=R
                    --command="GET __key__" --command-ratio=10 --command-key-pattern=R) ;;
    longrun)
      T_DISTINCT=1
      T_SIZE="--data-size-list=$OVERWRITE_SIZES"; T_VALUE="$OVERWRITE_SIZES"
      T_ARGS=(--command="SET __key__ __data__ EX $LONGRUN_SHORT_TTL" --command-ratio=1 --command-key-pattern=R
              --command="$SET_CMD" --command-ratio=1 --command-key-pattern=R
              --command="GET __key__" --command-ratio=2 --command-key-pattern=R) ;;
    incr)  T_PREFIX="ctr:"; T_NKEYS="$INCR_KEYS"; T_PROBE="INCR scbench:probe"
           T_ARGS=(--command="INCR __key__" --command-key-pattern=R) ;;
    # Pattern P, not R: every memtier connection draws the same random key
    # sequence unless it is given a seed of its own, so with R all connections
    # but one would find each key already set. With P each connection walks
    # its own slice of the range and every command creates a key until the
    # slice is used up.
    setnx) T_PREFIX="idm:"; T_NKEYS="$SETNX_KEYS"; T_PROBE="SET scbench:probe x NX PX 1"
           T_ARGS=(--command="SET __key__ __data__ NX PX $SETNX_PX" --command-key-pattern=P) ;;
    # Pattern P, for another reason than in setnx: with R and one shared key
    # sequence every connection would send the same key with the same size at
    # nearly the same time, and all but the first of those writes would
    # replace a value by one of equal size. With P a connection walks its own
    # slice of the loaded keys again and again, and the size cycle shifts
    # against the slice from one pass to the next, unless the slice is a
    # multiple of the cycle.
    overwrite)
      [ $((OVERWRITE_SLICE % OVERWRITE_PERIOD)) -ne 0 ] \
        || die "overwrite: $OVERWRITE_SLICE keys per connection is a multiple of the $OVERWRITE_PERIOD values of OVERWRITE_SIZES, so a key would get the same size on every pass; change KEYS, CLIENTS or THREADS"
      T_SIZE="--data-size-list=$OVERWRITE_SIZES"; T_VALUE="$OVERWRITE_SIZES"
      T_ARGS=(--command="$SET_CMD" --command-key-pattern=P) ;;
    # The same sizes, written to the loaded keys in random order, every
    # connection with a key sequence of its own. `overwrite` rewrites the keys
    # in the order they were loaded in, so a server that stores values in
    # order of arrival sees whole stretches of old values die together. Here
    # the next key to be replaced is anywhere, and the values that die are
    # spread evenly over everything written before.
    overwrite-random)
      T_DISTINCT=1
      T_SIZE="--data-size-list=$OVERWRITE_SIZES"; T_VALUE="$OVERWRITE_SIZES"
      T_ARGS=(--command="$SET_CMD" --command-key-pattern=R) ;;
    *) die "unknown test '$1'" ;;
  esac
  if [ "$T_DISTINCT" = 1 ]; then T_ARGS+=(--distinct-client-seed); fi
}

# " __key__" n times.
keys_placeholders() {
  local i=0 out=""
  while [ "$i" -lt "$1" ]; do out="$out __key__"; i=$((i + 1)); done
  echo "$out"
}

zipf_spec() {
  T_DISTINCT=1; T_ZIPF=1
  T_PREFIX="$ZIPF_PREFIX"; T_KEY_MIN=1; T_KEY_BYTES="$ZIPF_KEY_BYTES"
}

# The key set of the *-zipf tests, loaded once per server before the first of
# them, the way the main key set is loaded. It stays in the server: RSS in the
# rows of every later test includes it.
ZIPF_LOADED=""
load_zipf_keys() {
  local run="$1" target="$2" before after
  [ "$ZIPF_LOADED" != "$run/$target" ] || return 0
  log "run $run/$RUNS  $target: load $KEYS keys for the zipf tests"
  before="$(dbsize_of "$target")"
  KEY_PREFIX="$ZIPF_PREFIX" KEY_MIN=1 KEY_MAX="$KEYS" KEY_DESC="$ZIPF_KEY_BYTES" STEP_META="" \
    step "$run" "$target" load-zipf --command="$SET_CMD" --command-key-pattern=P \
    --requests=$(((KEYS + CONNS - 1) / CONNS))
  after="$(dbsize_of "$target")"
  case "$before$after" in
    *-*) log "run $run/$RUNS  $target: no DBSIZE, key count of the zipf key set not verified" ;;
    *) [ $((${after#:} - ${before#:})) -eq "$KEYS" ] \
         || die "$target: expected $KEYS more keys after loading the zipf key set, DBSIZE went from '$before' to '$after'" ;;
  esac
  ZIPF_LOADED="$run/$target"
}

# Load `count` keys of the key set `prefix` (16-byte keys over the range from
# KEY_MIN) with the command `cmd`, as the step `name`, and check with DBSIZE
# that exactly that many keys were added. Pattern P with ceil(count /
# connections) requests per connection writes every key.
load_keyset() {
  local run="$1" target="$2" name="$3" prefix="$4" count="$5" cmd="$6" before after
  log "run $run/$RUNS  $target: $name ($count keys)"
  before="$(dbsize_of "$target")"
  KEY_PREFIX="$prefix" KEY_MAX=$((KEY_MIN + count - 1)) STEP_META="${LOAD_META:-}" \
    step "$run" "$target" "$name" --command="$cmd" --command-key-pattern=P \
    --requests=$(((count + CONNS - 1) / CONNS))
  after="$(dbsize_of "$target")"
  case "$before$after" in
    *-*) die "$target: $name needs DBSIZE to check the key count" ;;
    *) [ $((${after#:} - ${before#:})) -eq "$count" ] \
         || die "$target: expected $count more keys after $name, DBSIZE went from '$before' to '$after'" ;;
  esac
  LOADED_BEFORE="${before#:}"
}

# The key set of the *-hot tests, loaded once per server before the first of them.
# Fewer keys than connections are written one by one with SET: memtier's
# pattern P goes past the end of a range smaller than the connection count.
HOT_LOADED=""
load_hot_keys() {
  local run="$1" target="$2" i=0 value before after
  [ "$HOT_LOADED" != "$run/$target" ] || return 0
  if [ "$HOT_KEYS" -ge "$CONNS" ]; then
    load_keyset "$run" "$target" load-hot "$HOT_PREFIX" "$HOT_KEYS" "$SET_CMD"
  else
    log "run $run/$RUNS  $target: load-hot ($HOT_KEYS keys, with SET)"
    value="$(printf "%${VALUE_BYTES}s" "" | tr ' ' x)"
    before="$(dbsize_of "$target")"
    while [ "$i" -lt "$HOT_KEYS" ]; do
      resp "$(port_of "$target")" "SET $HOT_PREFIX$((KEY_MIN + i)) $value EX $TTL_SECONDS" >/dev/null
      i=$((i + 1))
    done
    after="$(dbsize_of "$target")"
    [ $((${after#:} - ${before#:})) -eq "$HOT_KEYS" ] \
      || die "$target: expected $HOT_KEYS more keys after load-hot, DBSIZE went from '$before' to '$after'"
  fi
  HOT_LOADED="$run/$target"
}

# The tagged key set of mget<N>-tag and exists<N>-tag, loaded once per server
# before the first of them.
TAG_LOADED=""
load_tag_keys() {
  local run="$1" target="$2"
  [ "$TAG_LOADED" != "$run/$target" ] || return 0
  load_keyset "$run" "$target" load-tag "$TAG_PREFIX" "$TAG_KEYS" "$SET_CMD"
  TAG_LOADED="$run/$target"
}

# del<N>: load the keys, delete each of them once with N keys per DEL, and
# check that they are all gone. A connection walks its own slice of the range,
# N keys per command, so with a range of a multiple of N x connections keys
# and range / (N x connections) requests per connection, every key is sent
# exactly once.
run_del() {
  local run="$1" target="$2" test="$3" n per total conns after
  n="${test#del}"
  n="${n%-tag}"
  conns="$(conns_of "$target")"
  per=$((DEL_KEYS / (n * conns)))
  [ "$per" -ge 1 ] || die "$test: DEL_KEYS ($DEL_KEYS) is less than $n keys for each of $conns connections"
  total=$((per * n * conns))
  load_keyset "$run" "$target" "load-$test" "$T_PREFIX" "$total" "$SET_CMD"
  log "run $run/$RUNS  $target: $test ($total keys, $n per DEL, $per DEL per connection)"
  KEY_PREFIX="$T_PREFIX" KEY_MAX=$((KEY_MIN + total - 1)) STEP_META="distinct_client_seed=0
del_keys=$total
keys_per_command=$n" \
    step "$run" "$target" "$test" "${T_ARGS[@]}" --requests="$per"
  after="$(dbsize_of "$target")"
  [ "${after#:}" -eq "$LOADED_BEFORE" ] \
    || die "$target: $test should have deleted all $total keys; DBSIZE is '$after', was $LOADED_BEFORE before the load"
}

# The time on the docker host's clock (the one the servers use for EXAT).
host_now() { docker exec scbench-client date +%s; }

# expiry: load EXPIRY_KEYS keys that all expire at one instant, EXPIRY_LEAD
# seconds after the start of their load, then the mixed load on the main key
# set until EXPIRY_AFTER seconds after that instant, with the sampler.
run_expiry() {
  local run="$1" target="$2" deadline left
  deadline=$(($(host_now) + EXPIRY_LEAD))
  LOAD_META="expiry_deadline=$deadline" \
    load_keyset "$run" "$target" load-expiry "$EXP_PREFIX" "$EXPIRY_KEYS" "SET __key__ __data__ EXAT $deadline"
  left=$((deadline - $(host_now)))
  [ "$left" -ge 35 ] || die "$target: the expiring keys took too long to load ($left s left before they expire); raise EXPIRY_LEAD"
  log "run $run/$RUNS  $target: expiry ($((left + EXPIRY_AFTER))s of mixed load, $EXPIRY_KEYS keys expire after ${left}s)"
  KEY_PREFIX="$T_PREFIX" KEY_MIN="$T_KEY_MIN" KEY_MAX=$((T_KEY_MIN + T_NKEYS - 1)) KEY_DESC="$T_KEY_BYTES" \
    SIZE_ARG="$T_SIZE" VALUE_DESC="$T_VALUE" STEP_SAMPLER=1 SAMPLE_MS="$EXPIRY_SAMPLE_MS" \
    SAMPLER_QUERY="DBSIZE|INFO memory" STEP_META="distinct_client_seed=$T_DISTINCT
expiry_deadline=$deadline
expiry_keys=$EXPIRY_KEYS
keys_before_expiring_load=$LOADED_BEFORE
sample_ms=$EXPIRY_SAMPLE_MS" \
    step "$run" "$target" expiry "${T_ARGS[@]}" --test-time=$((left + EXPIRY_AFTER))
}

# hotkey: one step per rate, share and mode, each with new connections. The
# client runs in the PID namespace of the server's container, where it reads
# the CPU time of the server's threads at both ends of what it measures.
run_hotkey() {
  local run="$1" target="$2" rate share mode rel write comm
  case "$(service_of "$target")" in valkey) comm=valkey-server ;; *) comm=shardcoredb ;; esac
  for rate in $HOTKEY_RATES; do for share in $HOTKEY_SHARES; do for mode in $HOTKEY_MODES; do
    write=""
    case "$mode" in read) ;; write) write=--write-hot ;; *) die "HOTKEY_MODES: unknown mode '$mode'" ;; esac
    # Without requests for the hot key the modes are one and the same load.
    if [ "$share" = 0 ]; then
      [ "$mode" = "${HOTKEY_MODES%% *}" ] || continue
      mode=none
    fi
    rel="run$run/$target/hotkey-$mode-$share@$rate"
    mkdir -p "$RESULTS_DIR/$rel"
    log "run $run/$RUNS  $target: hotkey, $share% to one key ($mode), $rate/s in all (${HOTKEY_SECONDS}s)"
    sdocker run --rm --name scbench-hotkey --network host --cpuset-cpus "$CLIENT_CPUS" \
      --pid "container:scbench-$(service_of "$target")" scbench-hotkey:local hotkey-load \
      --addr "$SERVER_ADDR:$(port_of "$target")" --rate "$rate" --share "$share" ${write:+"$write"} \
      --hot-key "$HOT_PREFIX$KEY_MIN" --seconds "$HOTKEY_SECONDS" --warmup "$HOTKEY_WARMUP" \
      --connections "$CONNS" --threads "$HOTKEY_THREADS" --keys "$KEYS" --key-prefix "$KEY_PREFIX" \
      --key-min "$KEY_MIN" --value-bytes "$VALUE_BYTES" --ttl "$TTL_SECONDS" --server-comm "$comm" \
      --seed "$run" > "$RESULTS_DIR/$rel/hotkey.json" 2> "$RESULTS_DIR/$rel/hotkey.log" \
      || die "the hotkey client failed: $(cat "$RESULTS_DIR/$rel/hotkey.log")"
  done; done; done
}

# The peak RATE_PEAKS gives for a test, or nothing.
rate_peak_of() {
  local entry
  for entry in $RATE_PEAKS; do
    if [ "${entry%%=*}" = "$1" ]; then echo "${entry#*=}"; return 0; fi
  done
}

# One test of a target: the closed-loop measurement, which gives the peak, and
# after it, for the tests in RATE_TESTS when FIXED_RATE=1, the same test at
# fixed fractions of that peak, or of the peak RATE_PEAKS gives for it. With
# CLOSED_LOOP=0 only the fixed-rate steps run. A test whose command the server
# does not implement is skipped, with the server's reply on record.
run_test() {
  local run="$1" target="$2" test="$3" port pct rate per_conn peak given source
  port="$(port_of "$target")"
  test_spec "$test"
  if [ -n "$T_PROBE" ] && ! supports "$port" "$T_PROBE"; then
    log "run $run/$RUNS  $target: $test SKIPPED, server replied '${SKIP_REASON:-nothing}' to '$T_PROBE'"
    echo "${SKIP_REASON:-no reply}" > "$RESULTS_DIR/run$run/$target/$test.skipped"
    return 0
  fi
  if [ "$T_ZIPF" = 1 ]; then
    load_zipf_keys "$run" "$target"
  fi
  if [ "$T_HOT" = 1 ]; then
    load_hot_keys "$run" "$target"
  fi
  if [ "$T_TAG" = 1 ]; then
    load_tag_keys "$run" "$target"
  fi
  case "$test" in
    del[0-9]*) run_del "$run" "$target" "$test"; return 0 ;;
    expiry) run_expiry "$run" "$target"; return 0 ;;
    hotkey) run_hotkey "$run" "$target"; return 0 ;;
    longrun)
      log "run $run/$RUNS  $target: longrun (${LONGRUN_SECONDS}s)"
      KEY_PREFIX="$T_PREFIX" KEY_MIN="$T_KEY_MIN" KEY_MAX=$((T_KEY_MIN + T_NKEYS - 1)) KEY_DESC="$T_KEY_BYTES" \
        SIZE_ARG="$T_SIZE" VALUE_DESC="$T_VALUE" STEP_SAMPLER=1 SAMPLE_MS="$LONGRUN_SAMPLE_MS" \
        SAMPLER_QUERY="DBSIZE|INFO memory" STEP_META="distinct_client_seed=$T_DISTINCT
longrun_short_ttl_s=$LONGRUN_SHORT_TTL
sample_ms=$LONGRUN_SAMPLE_MS" \
        step "$run" "$target" longrun "${T_ARGS[@]}" --test-time="$LONGRUN_SECONDS"
      return 0 ;;
  esac
  if [ "$test" = snapshot ]; then
    local length=$((SNAPSHOT_BEFORE + SNAPSHOT_WINDOW + SNAPSHOT_AFTER + 5))
    log "run $run/$RUNS  $target: snapshot (${length}s of $SNAPSHOT_LOAD load, BGSAVE after ${SNAPSHOT_BEFORE}s)"
    KEY_PREFIX="$T_PREFIX" KEY_MIN="$T_KEY_MIN" KEY_MAX=$((T_KEY_MIN + T_NKEYS - 1)) KEY_DESC="$T_KEY_BYTES" \
      SIZE_ARG="$T_SIZE" VALUE_DESC="$T_VALUE" STEP_SNAPSHOT=1 \
      STEP_META="distinct_client_seed=$T_DISTINCT
snapshot_load=$SNAPSHOT_LOAD
snapshot_before_s=$SNAPSHOT_BEFORE
snapshot_window_s=$SNAPSHOT_WINDOW
snapshot_after_s=$SNAPSHOT_AFTER
snapshot_sample_ms=$SNAPSHOT_SAMPLE_MS" \
      step "$run" "$target" snapshot "${T_ARGS[@]}" --test-time="$length"
    return 0
  fi
  if [ "$CLOSED_LOOP" = 1 ]; then
    log "run $run/$RUNS  $target: $test (${DURATION}s)"
    KEY_PREFIX="$T_PREFIX" KEY_MIN="$T_KEY_MIN" KEY_MAX=$((T_KEY_MIN + T_NKEYS - 1)) KEY_DESC="$T_KEY_BYTES" \
      SIZE_ARG="$T_SIZE" VALUE_DESC="$T_VALUE" \
      STEP_META="distinct_client_seed=$T_DISTINCT" \
      step "$run" "$target" "$test" "${T_ARGS[@]}" --test-time="$DURATION"
  fi

  [ "$FIXED_RATE" = 1 ] || return 0
  case " $RATE_TESTS " in *" $test "*) ;; *) return 0 ;; esac
  given="$(rate_peak_of "$test")"
  if [ -n "$given" ]; then
    source=given
  else
    source="$RESULTS_DIR/run$run/$target/$test/memtier.json"
  fi
  for pct in $RATE_FRACTIONS; do
    # memtier limits the rate of each connection, in whole requests per
    # second. report.py prints "<requests per connection> <peak ops/s>".
    rate="$(python3 "$BENCH_DIR/report.py" --rate-per-conn \
      "${given:-$source}" "$pct" "$(conns_of "$target")")"
    per_conn="${rate%% *}"; peak="${rate##* }"
    log "run $run/$RUNS  $target: $test at $pct% of $peak ops/s ($per_conn/s on each of $(conns_of "$target") connections, ${DURATION}s)"
    KEY_PREFIX="$T_PREFIX" KEY_MIN="$T_KEY_MIN" KEY_MAX=$((T_KEY_MIN + T_NKEYS - 1)) KEY_DESC="$T_KEY_BYTES" \
      SIZE_ARG="$T_SIZE" VALUE_DESC="$T_VALUE" \
      STEP_META="distinct_client_seed=$T_DISTINCT
rate_pct=$pct
rate_per_conn=$per_conn
rate_target_ops_sec=$((per_conn * $(conns_of "$target")))
peak_ops_sec=$peak
peak_source=$([ "$source" = given ] && echo given || echo run)" \
      step "$run" "$target" "$test@$pct" "${T_ARGS[@]}" --test-time="$DURATION" --rate-limiting="$per_conn"
  done
}

# What else the machine was doing: host load average and the CPU use of every
# running container. Recorded at the start and the end of the invocation, since
# anything else that is busy on the docker host shows up in the numbers.
machine_state() {
  echo "  load_average=$(uptime | sed 's/.*load average[s]*: *//')"
  docker stats --no-stream --format 'container {{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' 2>/dev/null \
    | sed 's/^/  /' || true
  if [ -n "$SERVER_SSH" ]; then
    sdocker stats --no-stream --format 'server-host container {{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' 2>/dev/null \
      | sed 's/^/  /' || true
  fi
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
    echo "mode=$MODE server_addr=$SERVER_ADDR"
    if [ -n "$SERVER_SSH" ]; then
      echo "server_host: docker_server=$(sdocker version --format '{{.Server.Version}}') docker_os=$(sdocker info --format '{{.OperatingSystem}}') docker_kernel=$(sdocker info --format '{{.KernelVersion}}') docker_ncpu=$SERVER_HOST_NCPU docker_mem_bytes=$(sdocker info --format '{{.MemTotal}}')"
    fi
    echo "thp=$(docker exec scbench-client cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null || echo unknown)"
    echo "memtier=$(docker exec scbench-client memtier_benchmark --version | head -n 1)"
    echo "server_cpus=$SERVER_CPUS client_cpus=$CLIENT_CPUS single_cpu(redis-1t)=$SINGLE_CPU"
    if [ "$SHARDCOREDB_NODES" != 1 ]; then
      echo "shardcoredb cluster: nodes=$SHARDCOREDB_NODES node1_cpus=$SERVER_CPUS node2_cpus=${SHARDCOREDB_NODE2_CPUS:-$SERVER_CPUS} node3_cpus=${SHARDCOREDB_NODE3_CPUS:-$SERVER_CPUS}"
    fi
    echo "threads: redis-1t_io=1 redis_io=$REDIS_IO_THREADS valkey_io=$VALKEY_IO_THREADS valkey_io_sweep=${VALKEY_IO_SWEEP:-off} valkey-cluster_nodes=$SERVER_NCPU dragonfly=$DRAGONFLY_THREADS shardcoredb=$SHARDCOREDB_THREADS kevy=$KEVY_THREADS memtier=$THREADS"
    echo "workload: keys=$KEYS key_bytes=$KEY_BYTES value_bytes=$VALUE_BYTES ttl_seconds=$TTL_SECONDS conns=$CONNS pipeline=$PIPELINE duration=$DURATION warmup=$WARMUP runs=$RUNS profile=${PROFILE:-none}"
    echo "tests: $TESTS (incr_keys=$INCR_KEYS setnx_keys=$SETNX_KEYS setnx_px=$SETNX_PX overwrite_sizes=$OVERWRITE_SIZES zipf_exp=$ZIPF_EXP distinct_client_seed=$DISTINCT_CLIENT_SEED hot_keys=$HOT_KEYS del_keys=$DEL_KEYS tag_keys=$TAG_KEYS churn_requests=$CHURN_REQUESTS)"
    echo "valkey_maxclients=$VALKEY_MAXCLIENTS"
    case " $TESTS " in
      *" expiry "*) echo "expiry: keys=$EXPIRY_KEYS lead=${EXPIRY_LEAD}s after=${EXPIRY_AFTER}s sample=${EXPIRY_SAMPLE_MS}ms" ;;
    esac
    case " $TESTS " in
      *" longrun "*) echo "longrun: seconds=$LONGRUN_SECONDS short_ttl=${LONGRUN_SHORT_TTL}s long_ttl=${TTL_SECONDS}s sizes=$OVERWRITE_SIZES sample=${LONGRUN_SAMPLE_MS}ms" ;;
    esac
    if [ "$FIXED_RATE" = 1 ]; then
      echo "fixed rate: $RATE_FRACTIONS percent of the peak, tests: $RATE_TESTS, peaks: ${RATE_PEAKS:-of each run}, closed loop: $([ "$CLOSED_LOOP" = 1 ] && echo on || echo off)"
    else
      echo "fixed rate: off"
    fi
    case " $TESTS " in
      *" snapshot "*) echo "snapshot: load=$SNAPSHOT_LOAD before=${SNAPSHOT_BEFORE}s window=${SNAPSHOT_WINDOW}s after=${SNAPSHOT_AFTER}s sample=${SNAPSHOT_SAMPLE_MS}ms compose_override=docker-compose.snapshot.yml dir=/snapshots (container writable layer)" ;;
    esac
    case " $TESTS " in
      *" hotkey "*) echo "hotkey: rates=$HOTKEY_RATES shares=$HOTKEY_SHARES modes=$HOTKEY_MODES seconds=$HOTKEY_SECONDS warmup=$HOTKEY_WARMUP client_threads=$HOTKEY_THREADS" ;;
    esac
    echo "perf: $PERF_NOTE"
    echo "targets: $TARGETS"
    echo "source: $(git -C "$BENCH_DIR" rev-parse HEAD 2>/dev/null || echo unknown)$(git -C "$BENCH_DIR" diff --quiet HEAD -- ../crates ../Cargo.toml ../Cargo.lock 2>/dev/null || echo ' +local changes')"
    if [ -n "$COMPOSE_OVERRIDE" ]; then
      echo "compose override: $COMPOSE_OVERRIDE"
    fi
    if [ -n "${SHARDCOREDB_BINARIES:-}" ]; then
      echo "shardcoredb binaries (sha256):$SHARDCOREDB_BINARIES"
    fi
    if [ -n "$SHARDCOREDB_BASE_COMMIT" ]; then
      echo "shardcoredb-base: ref=$SHARDCOREDB_BASE_REF commit=$SHARDCOREDB_BASE_COMMIT"
    fi
    if [ -n "$SHARDCOREDB_BASE2_COMMIT" ]; then
      echo "shardcoredb-base2: ref=$SHARDCOREDB_BASE2_REF commit=$SHARDCOREDB_BASE2_COMMIT"
    fi
    if [ -n "$SHARDCOREDB_BASE3_COMMIT" ]; then
      echo "shardcoredb-base3: ref=$SHARDCOREDB_BASE3_REF commit=$SHARDCOREDB_BASE3_COMMIT"
    fi
    case " $TARGETS " in
      *" shardcoredb-features "*) echo "shardcoredb-features: features=$SHARDCOREDB_FEATURES" ;;
    esac
    echo "images:"
    # Pulled images are identified by their repo digest, locally built ones
    # (no digest) by their image id. The client image is on this host, every
    # other image on the server host.
    compose config --images | sort | while read -r img; do
      id="$(sdocker image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{else}}{{.Id}}{{end}}' "$img" 2>/dev/null </dev/null)" \
        || id="$(docker image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{else}}{{.Id}}{{end}}' "$img" 2>/dev/null)" \
        || id="not pulled"
      echo "  $img $id"
    done
    echo "machine state at start:"
    echo "$STATE_AT_START"
    if [ -n "${STATE_AT_END:-}" ]; then
      echo "machine state at end:"
      echo "$STATE_AT_END"
    fi
    echo "preflight:"
    sed 's/^/  /' "$RESULTS_DIR/preflight.txt" 2>/dev/null || echo "  not run"
  } > "$RESULTS_DIR/env.txt"
}

# Start a target's server on the server host.
start_target() {
  case "$1" in
    valkey-io[0-9]*) VALKEY_IO_THREADS="${1#valkey-io}" scompose up -d valkey ;;
    *)
      # shellcheck disable=SC2046  # one word per node
      scompose up -d $(nodes_of "$1")
      ;;
  esac
}

bench_target() {
  local run="$1" target="$2" service port test dbsize node
  LEADER_SERVICE=""
  service="$(service_of "$target")"
  port="$(port_of "$target")"
  log "run $run/$RUNS  $target: start (cpus $(cpus_of "$target"), threads $(threads_of "$target"))"
  start_target "$target" >/dev/null 2>&1 || die "failed to start $target"
  wait_ready "$port" || { sdocker logs "scbench-$service" 2>&1 | tail -n 20 >&2; die "$target not ready"; }
  MODE_ARGS=()
  if is_cluster "$target"; then
    wait_cluster "$target" || { sdocker logs "scbench-$service" 2>&1 | tail -n 20 >&2; die "$target: the cluster did not form"; }
    MODE_ARGS=(--cluster-mode)
  fi
  if is_replicated_cluster "$target"; then
    wait_leader || {
      for node in $(nodes_of "$target"); do sdocker logs "scbench-$node" 2>&1 | tail -n 20 >&2; done
      die "$target: no node came to lead every shard of the cluster"
    }
    service="$(service_of "$target")"
    port="$(port_of "$target")"
    log "run $run/$RUNS  $target: three nodes, the leader is $service (port $port)"
  fi
  mkdir -p "$RESULTS_DIR/run$run/$target"
  server_snapshot "$target" "$RESULTS_DIR/run$run/$target/server.empty"

  log "run $run/$RUNS  $target: load $KEYS keys"
  # Pattern P: each connection walks its own slice of the key range, so
  # ceil(KEYS / connections) requests per connection write every key (a few of
  # them twice when the division is not exact). `--requests=allkeys` cannot be
  # used here: with an arbitrary command it makes every connection walk the
  # whole range.
  STEP_META="" step "$run" "$target" load --command="$SET_CMD" --command-key-pattern=P \
    --requests=$(((KEYS + CONNS - 1) / CONNS))
  dbsize="$(dbsize_of "$target")"
  case "$dbsize" in
    ":$KEYS") ;;
    # No DBSIZE: the load cannot be checked here. A partial load still shows,
    # as misses in the `get` test, which the summary warns about.
    -*) log "run $run/$RUNS  $target: no DBSIZE ('$dbsize'), key count after load not verified" ;;
    *) die "$target: expected $KEYS keys after load, DBSIZE says '$dbsize'" ;;
  esac
  resp_all "$target" "INFO memory" > "$RESULTS_DIR/run$run/$target/info_memory.txt" || true

  if [ "$WARMUP" -gt 0 ]; then
    mkdir -p "$RESULTS_DIR/run$run/$target/warmup"
    memtier "run$run/$target/warmup" --server="$SERVER_ADDR" --port="$port" \
      --threads="$THREADS" --clients="$CLIENTS" --pipeline="$PIPELINE" --data-size="$VALUE_BYTES" \
      --key-prefix="$KEY_PREFIX" --key-minimum="$KEY_MIN" --key-maximum="$KEY_MAX" \
      --command="$SET_CMD" --command-ratio=1 --command-key-pattern=R \
      --command="GET __key__" --command-ratio=10 --command-key-pattern=R \
      --test-time="$WARMUP" --hide-histogram \
      ${MODE_ARGS[@]+"${MODE_ARGS[@]}"} \
      || die "warmup failed for $target"
  fi

  for test in $TESTS; do
    # none = load only, e.g. to measure memory at a larger KEYS
    [ "$test" = none ] || run_test "$run" "$target" "$test"
  done

  # Full INFO at the end: raw evidence for questions the CSV cannot answer
  # (e.g. Valkey's io_threaded_* counters show whether I/O threads did any work).
  resp_all "$target" INFO > "$RESULTS_DIR/run$run/$target/info_end.txt" || true
  sdocker logs "scbench-$service" > "$RESULTS_DIR/run$run/$target/server.log" 2>&1 || true
  if is_replicated_cluster "$target"; then
    echo "$service" > "$RESULTS_DIR/run$run/$target/leader.txt"
    for node in $(nodes_of "$target"); do
      sdocker logs "scbench-$node" > "$RESULTS_DIR/run$run/$target/server.$node.log" 2>&1 || true
    done
    LEADER_SERVICE=""
  fi
  # -v: also the anonymous volumes of the container (the Valkey image has one).
  # shellcheck disable=SC2046  # one word per node
  scompose rm -sfv $(nodes_of "$target") >/dev/null 2>&1 || true
}

# An unknown test ends the invocation here, not in the middle of it.
for test in $TESTS; do
  [ "$test" = none ] || test_spec "$test"
done
# So does a RATE_PEAKS entry that is not "<known test>=<ops/s>".
for entry in $RATE_PEAKS; do
  case "$entry" in
    *=*) ;;
    *) die "RATE_PEAKS: '$entry' is not <test>=<ops/s>" ;;
  esac
  case "${entry#*=}" in
    ""|*[!0-9]*|0) die "RATE_PEAKS: the peak of '${entry%%=*}' must be a positive whole number of ops/s, got '${entry#*=}'" ;;
  esac
  test_spec "${entry%%=*}"
done
# ... and a test that would have nothing to run without its closed-loop step.
case "$CLOSED_LOOP" in
  1) ;;
  0)
    [ "$FIXED_RATE" = 1 ] || die "CLOSED_LOOP=0 needs FIXED_RATE=1: there would be nothing to measure"
    for test in $TESTS; do
      [ "$test" != none ] || continue
      case " $RATE_TESTS " in *" $test "*) ;; *) die "CLOSED_LOOP=0: test '$test' is not in RATE_TESTS ($RATE_TESTS)" ;; esac
      [ -n "$(rate_peak_of "$test")" ] || die "CLOSED_LOOP=0: test '$test' has no peak in RATE_PEAKS"
    done ;;
  *) die "CLOSED_LOOP must be 0 or 1, got '$CLOSED_LOOP'" ;;
esac

case " $TESTS " in
  *" hotkey "*)
    [ -n "$HOTKEY_RATES" ] || die "the test hotkey needs HOTKEY_RATES, the total requests per second"
    [ "$MODE" = single-host ] || die "the test hotkey runs on one host only"
    for target in $TARGETS; do
      case "$target" in
        shardcoredb|shardcoredb-base*|shardcoredb-split|shardcoredb-features|valkey|valkey-io[0-9]*) ;;
        *) die "the test hotkey supports ShardcoreDB and valkey, not '$target'" ;;
      esac
    done ;;
esac

log "results -> $RESULTS_DIR"
log "$MODE: server cpus $SERVER_CPUS ($SERVER_NCPU), client cpus $CLIENT_CPUS ($CLIENT_NCPU), $CONNS connections, pipeline $PIPELINE"
cleanup
# The state of the host(s) before anything of this invocation runs. preflight.sh
# also removes containers that an earlier invocation left behind and builds the
# tools image. Its findings are warnings: they are recorded and the run goes
# on, unless STRICT=1.
"$BENCH_DIR/preflight.sh" "$RESULTS_DIR" || die "preflight failed"
# Targets with a Dockerfile (shardcoredb, kevy, valkey-cluster) are built here,
# on the host they run on and outside any measurement; for the others this
# does nothing.
SERVICES=""
for target in $TARGETS; do
  case " $SERVICES " in
    *" $(service_of "$target") "*) ;;
    *) SERVICES="$SERVICES $(service_of "$target")" ;;
  esac
done
case " $SERVICES " in
  *" shardcoredb-base "*)
    base="$("$BENCH_DIR/base_source.sh" "$SHARDCOREDB_BASE_REF" "$BENCH_DIR/results/base-src")" \
      || die "cannot prepare shardcoredb-base from '$SHARDCOREDB_BASE_REF'"
    SHARDCOREDB_BASE_COMMIT="${base%% *}"
    export SHARDCOREDB_BASE_CONTEXT="${base#* }"
    log "shardcoredb-base: $SHARDCOREDB_BASE_REF = $SHARDCOREDB_BASE_COMMIT" ;;
esac
case " $SERVICES " in
  *" shardcoredb-base2 "*)
    base="$("$BENCH_DIR/base_source.sh" "$SHARDCOREDB_BASE2_REF" "$BENCH_DIR/results/base-src")" \
      || die "cannot prepare shardcoredb-base2 from '$SHARDCOREDB_BASE2_REF'"
    SHARDCOREDB_BASE2_COMMIT="${base%% *}"
    export SHARDCOREDB_BASE2_CONTEXT="${base#* }"
    log "shardcoredb-base2: $SHARDCOREDB_BASE2_REF = $SHARDCOREDB_BASE2_COMMIT" ;;
esac
case " $SERVICES " in
  *" shardcoredb-base3 "*)
    base="$("$BENCH_DIR/base_source.sh" "$SHARDCOREDB_BASE3_REF" "$BENCH_DIR/results/base-src")" \
      || die "cannot prepare shardcoredb-base3 from '$SHARDCOREDB_BASE3_REF'"
    SHARDCOREDB_BASE3_COMMIT="${base%% *}"
    export SHARDCOREDB_BASE3_CONTEXT="${base#* }"
    log "shardcoredb-base3: $SHARDCOREDB_BASE3_REF = $SHARDCOREDB_BASE3_COMMIT" ;;
esac
# shellcheck disable=SC2086
scompose build $SERVICES >&2 || die "failed to build target images"
# The binary in each ShardcoreDB image, so that env.txt says what was measured
# even if an image was taken from docker's cache.
SHARDCOREDB_BINARIES=""
for service in $SERVICES; do
  case "$service" in
    shardcoredb|shardcoredb-base|shardcoredb-base[23]|shardcoredb-features|shardcoredb-split)
      sum="$(sdocker run --rm --entrypoint sha256sum "scbench-$service:local" /usr/local/bin/shardcoredb </dev/null 2>/dev/null)" \
        || die "cannot read the server binary of $service"
      SHARDCOREDB_BINARIES="$SHARDCOREDB_BINARIES $service=${sum%% *}" ;;
  esac
done
case " $TESTS " in
  *" hotkey "*) compose build hotkey-client >&2 || die "failed to build the client of the test hotkey" ;;
esac
compose up -d client >/dev/null 2>&1 || die "failed to start client container"

# Can perf count on the server host? Tried once, with the events of the run.
# Without hardware counters (most virtual machines) perf could only count
# context switches, which /proc gives as well: PERF=auto then leaves it off.
PERF_NOTE="off (PERF=0)"
if [ "$PERF" != 0 ]; then
  if perf_probe="$(sdocker run --rm --privileged scbench-tools:local perf stat -x, -e "$PERF_EVENTS" -- true 2>&1)"; then
    unsupported="$(echo "$perf_probe" | awk -F, '$1 ~ /^<not/ { printf "%s%s", (n++ ? " " : ""), $3 }')"
    case " $unsupported " in
      *" cycles "*) hardware=0 ;;
      *) hardware=1 ;;
    esac
    if [ "$hardware" = 1 ] || [ "$PERF" = 1 ]; then
      PERF_ON=1
      PERF_NOTE="on, events $PERF_EVENTS"
      [ -z "$unsupported" ] || PERF_NOTE="$PERF_NOTE; not counted on this host: $unsupported"
    else
      PERF_NOTE="skipped, the server host has no hardware counters (not counted: $unsupported); PERF=1 runs perf with the events that are left"
    fi
  else
    PERF_NOTE="skipped, perf cannot be used on the server host: $(echo "$perf_probe" | tr '\n' ' ' | cut -c 1-200)"
    [ "$PERF" != 1 ] || die "PERF=1, but perf was $PERF_NOTE"
  fi
  log "perf: $PERF_NOTE"
fi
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
