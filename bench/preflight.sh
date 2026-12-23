#!/usr/bin/env bash
# Preflight: look at the benchmark host(s) before a run and record what is found.
#
#   SERVER_CPUS=0-1 CLIENT_CPUS=2-7 ./bench/preflight.sh <output-dir>
#
# run.sh and memory.sh call it at the start of every invocation; it can also be
# run by hand. In two-host mode (SERVER_SSH set, see bench/README.md) it looks
# at both hosts. It
#   - removes leftover containers of this harness, which are the ones with a
#     container name from bench/docker-compose.yml plus the perf container of
#     run.sh, and no others. Every other container is listed, never touched,
#     and gives a warning when it is running, whatever its name;
#   - records load average, swap, frequency governor, SMT, NUMA layout, kernel
#     and, in two-host mode, the network interface between the hosts. With
#     PREFLIGHT_WAIT=<seconds> it first waits that long, at most, for the
#     1-minute load average to come down to PREFLIGHT_MAX_LOAD;
#   - checks the cpusets: overlap of client and server on one host, SMT
#     siblings inside a set, a set that spans NUMA nodes.
# The report goes to <output-dir>/preflight.txt and to stderr. Findings are
# warnings; with STRICT=1 any warning makes the script fail.
#
# Requires: docker (with compose v2), python3. Written for bash 3.2+.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="$BENCH_DIR/docker-compose.yml"
OUT_DIR="${1:?usage: preflight.sh <output-dir>}"

SERVER_SSH="${SERVER_SSH:-}"
SERVER_ADDR="${SERVER_ADDR:-127.0.0.1}"
STRICT="${STRICT:-0}"
PREFLIGHT_CLEAN="${PREFLIGHT_CLEAN:-1}"        # 0 = list the harness's leftover containers, do not remove them
PREFLIGHT_MAX_LOAD="${PREFLIGHT_MAX_LOAD:-1}"  # 1-minute load average above this is a warning
PREFLIGHT_WAIT="${PREFLIGHT_WAIT:-0}"          # seconds to wait for the load average to get there
: "${SERVER_CPUS:?SERVER_CPUS not set}" "${CLIENT_CPUS:?CLIENT_CPUS not set}"

log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

# docker on a host: `client` is the docker host of this machine, `server` the
# one reached over SSH.
docker_on() {
  local host="$1"; shift
  if [ "$host" = server ]; then DOCKER_HOST="ssh://$SERVER_SSH" docker "$@"; else docker "$@"; fi
}

HOSTS=client
[ -z "$SERVER_SSH" ] || HOSTS="client server"
mkdir -p "$OUT_DIR/preflight"

# The exact names of the containers this harness creates. Nothing else is
# ever removed: a name that merely looks similar belongs to someone else.
HARNESS_CONTAINERS="$(python3 "$BENCH_DIR/preflight.py" --container-names "$COMPOSE_FILE" | tr '\n' ' ')"
[ -n "$HARNESS_CONTAINERS" ] || { echo "error: no container names found in $COMPOSE_FILE" >&2; exit 1; }

for host in $HOSTS; do
  # Containers on the host: leftovers of this harness go, the rest is listed.
  : > "$OUT_DIR/preflight/$host.containers"
  docker_on "$host" ps -a --format '{{.Names}} {{.Image}} {{.State}}' \
    | while read -r name image state; do
        case " $HARNESS_CONTAINERS " in
          *" $name "*)
            if [ "$PREFLIGHT_CLEAN" = 1 ]; then
              # stdin from /dev/null: over SSH docker would read the list.
              docker_on "$host" rm -f "$name" </dev/null >/dev/null 2>&1 || true
              echo "removed $name $image $state"
            else
              echo "leftover $name $image $state"
            fi ;;
          *) echo "other $name $image $state" ;;
        esac
      done > "$OUT_DIR/preflight/$host.containers"

  # The tools image is built here, on the host it runs on. Without it the
  # host cannot be inspected, which the report then says.
  rm -f "$OUT_DIR/preflight/$host.hostinfo"
  docker_on "$host" compose -f "$COMPOSE_FILE" -p scbench build tools >"$OUT_DIR/preflight/$host.build.log" 2>&1 \
    || log "preflight: the tools image could not be built on the $host host (see preflight/$host.build.log)"
done

# The state of every host. Returns 1 if a host could not be inspected.
inspect_hosts() {
  local host ok=0
  for host in $HOSTS; do
    if docker_on "$host" run --rm -i --network host scbench-tools:local sh -s -- "$SERVER_ADDR" \
         < "$BENCH_DIR/hostinfo.sh" > "$OUT_DIR/preflight/$host.hostinfo.tmp" 2>>"$OUT_DIR/preflight/$host.build.log"; then
      mv "$OUT_DIR/preflight/$host.hostinfo.tmp" "$OUT_DIR/preflight/$host.hostinfo"
    else
      rm -f "$OUT_DIR/preflight/$host.hostinfo.tmp" "$OUT_DIR/preflight/$host.hostinfo"
      ok=1
    fi
  done
  return "$ok"
}

# Is the 1-minute load average of every inspected host at or below the limit?
load_settled() {
  cat "$OUT_DIR"/preflight/*.hostinfo 2>/dev/null \
    | awk -F'[= ]' -v max="$PREFLIGHT_MAX_LOAD" '$1 == "loadavg" && $2 + 0 > max { busy = 1 } END { exit busy }'
}

# A run that has just ended leaves a load average behind that says nothing
# about the machine now, so the wait is given the chance to see it decay.
waited=0
inspect_hosts || log "preflight: a host could not be inspected (see preflight/*.build.log)"
while ! load_settled && [ "$waited" -lt "$PREFLIGHT_WAIT" ]; do
  [ "$waited" -gt 0 ] || log "preflight: load average above $PREFLIGHT_MAX_LOAD, waiting up to ${PREFLIGHT_WAIT}s for it to settle"
  sleep 15
  waited=$((waited + 15))
  inspect_hosts || break
done

status=0
python3 "$BENCH_DIR/preflight.py" --dir "$OUT_DIR/preflight" \
  --server-cpus "$SERVER_CPUS" --client-cpus "$CLIENT_CPUS" --max-load "$PREFLIGHT_MAX_LOAD" \
  ${SERVER_SSH:+--two-host} > "$OUT_DIR/preflight.txt" || status=$?
[ "$waited" -eq 0 ] || echo "waited ${waited}s for the load average before this report" >> "$OUT_DIR/preflight.txt"
sed 's/^/preflight: /' "$OUT_DIR/preflight.txt" >&2
case "$status" in
  0) ;;
  3) if [ "$STRICT" = 1 ]; then
       echo "error: preflight found warnings and STRICT=1" >&2
       exit 1
     fi ;;
  *) echo "error: preflight.py failed" >&2; exit 1 ;;
esac
