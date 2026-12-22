#!/usr/bin/env bash
# Preflight: look at the benchmark host(s) before a run and record what is found.
#
#   SERVER_CPUS=0-1 CLIENT_CPUS=2-7 ./bench/preflight.sh <output-dir>
#
# run.sh and memory.sh call it at the start of every invocation; it can also be
# run by hand. In two-host mode (SERVER_SSH set, see bench/README.md) it looks
# at both hosts. It
#   - removes leftover containers of this harness (names okbench-* and okdb-*),
#     and lists every other container without touching it;
#   - records load average, swap, frequency governor, SMT, NUMA layout, kernel
#     and, in two-host mode, the network interface between the hosts;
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
PREFLIGHT_CLEAN="${PREFLIGHT_CLEAN:-1}"        # 0 = list leftover containers, do not remove them
PREFLIGHT_MAX_LOAD="${PREFLIGHT_MAX_LOAD:-1}"  # 1-minute load average above this is a warning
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

for host in $HOSTS; do
  # Containers on the host: leftovers of this harness go, the rest is listed.
  : > "$OUT_DIR/preflight/$host.containers"
  docker_on "$host" ps -a --format '{{.Names}} {{.Image}} {{.State}}' \
    | while read -r name image state; do
        case "$name" in
          okbench-*|okdb-*)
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
  if docker_on "$host" compose -f "$COMPOSE_FILE" -p okbench build tools >"$OUT_DIR/preflight/$host.build.log" 2>&1 \
    && docker_on "$host" run --rm -i --network host okbench-tools:local sh -s -- "$SERVER_ADDR" \
         < "$BENCH_DIR/hostinfo.sh" > "$OUT_DIR/preflight/$host.hostinfo.tmp" 2>>"$OUT_DIR/preflight/$host.build.log"; then
    mv "$OUT_DIR/preflight/$host.hostinfo.tmp" "$OUT_DIR/preflight/$host.hostinfo"
  else
    rm -f "$OUT_DIR/preflight/$host.hostinfo.tmp"
    log "preflight: the tools image could not be built or run on the $host host (see preflight/$host.build.log)"
  fi
done

status=0
python3 "$BENCH_DIR/preflight.py" --dir "$OUT_DIR/preflight" \
  --server-cpus "$SERVER_CPUS" --client-cpus "$CLIENT_CPUS" --max-load "$PREFLIGHT_MAX_LOAD" \
  ${SERVER_SSH:+--two-host} > "$OUT_DIR/preflight.txt" || status=$?
sed 's/^/preflight: /' "$OUT_DIR/preflight.txt" >&2
case "$status" in
  0) ;;
  3) if [ "$STRICT" = 1 ]; then
       echo "error: preflight found warnings and STRICT=1" >&2
       exit 1
     fi ;;
  *) echo "error: preflight.py failed" >&2; exit 1 ;;
esac
