#!/usr/bin/env bash
# Differential test: runs the same random command stream on Redis and on
# ShardcoreDB and compares every reply. See README.md in this directory.
#
#   docker/dev/redis-diff.sh                               # 100000 commands, random seed
#   COMMANDS=10000000 SEED=1 docker/dev/redis-diff.sh
#   REPLICATED=1 docker/dev/redis-diff.sh                  # a single replicated node
#   MULTI_KEY=split docker/dev/redis-diff.sh               # multi-key commands split by shard
#   TRANSACTIONS=1 docker/dev/redis-diff.sh                # some commands between MULTI and EXEC
#
# Redis runs in a container of its own, from the image named below. On Linux
# the server and the test program are built and run on the host; elsewhere
# they run in the development container, which shares the network (and the
# clock) of the Redis container.
#
# Environment:
#   COMMANDS     number of commands [default: 100000]
#   SEED         seed of the command stream [default: taken from the clock;
#                the program prints the one it used]
#   THREADS      threads of the ShardcoreDB server [default: 4]
#   SERVER_ARGS  more options for the ShardcoreDB server, separated by blanks
#                (optional), e.g. "--output-buffer-limit 64"
#   REPLICATED   1: ShardcoreDB runs as a single replicated node, built with
#                the feature `replication`, with its data in a directory that
#                is removed afterwards [default: 0]
#   TRANSACTIONS 1: some of the commands are sent between MULTI and EXEC
#                [default: 0]
#   MULTI_KEY    atomic or split: the server's --multi-key, which the test
#                program is told too [default: the server's own default]
#   REDIS_IMAGE  the Redis to compare with [default: the pinned one below]
set -euo pipefail

# The Redis version ShardcoreDB is compared with. Replies are compared byte
# for byte, error messages included, so this is pinned to an exact release.
redis_image="${REDIS_IMAGE:-redis:8.12.2}"
commands="${COMMANDS:-100000}"
threads="${THREADS:-4}"

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$here/../.."

if [[ "${1:-}" != "--inner" ]]; then
  container="shardcoredb-redis-diff-$$"
  cleanup() { docker rm --force "$container" >/dev/null 2>&1 || true; }
  trap cleanup EXIT
  redis=(redis-server --save "" --appendonly no)
  export COMMANDS="$commands" THREADS="$threads" REDIS_VERSION="${redis_image##*:}"
  export SERVER_ARGS="${SERVER_ARGS:-}" REPLICATED="${REPLICATED:-0}" MULTI_KEY="${MULTI_KEY:-}"
  export TRANSACTIONS="${TRANSACTIONS:-0}"
  if [[ "$(uname -s)" == Linux ]]; then
    docker run --detach --name "$container" --publish 127.0.0.1::6379 "$redis_image" "${redis[@]}" >/dev/null
    port="$(docker port "$container" 6379/tcp | head -n 1 | sed 's/.*://')"
    REDIS_ADDR="127.0.0.1:$port" "$here/redis-diff.sh" --inner
  else
    docker run --detach --name "$container" "$redis_image" "${redis[@]}" >/dev/null
    DOCKER_ARGS="${DOCKER_ARGS:-} --network container:$container --env COMMANDS --env THREADS --env REDIS_VERSION --env SERVER_ARGS --env REPLICATED --env MULTI_KEY --env TRANSACTIONS --env SEED=${SEED:-}" \
      "$here/run.sh" docker/dev/redis-diff.sh --inner
  fi
  exit
fi

# From here on: where the server can run, with Redis reachable at REDIS_ADDR.
redis_addr="${REDIS_ADDR:-127.0.0.1:6379}"

features=()
[[ "${REPLICATED:-0}" == 1 ]] && features=(--features replication)
cargo build --release --package shardcoredb --bin shardcoredb --example redis_diff \
  ${features[@]+"${features[@]}"}
target_dir="$(cargo metadata --format-version 1 --no-deps | sed -E 's/.*"target_directory":"([^"]+)".*/\1/')"

log="$(mktemp)"
data_dir=""
read -r -a server_args <<<"${SERVER_ARGS:-}"
[[ -n "${MULTI_KEY:-}" ]] && server_args+=(--multi-key "$MULTI_KEY")
if [[ "${REPLICATED:-0}" == 1 ]]; then
  data_dir="$(mktemp -d)"
  # A node that is alone listens for others all the same.
  peer_port=$((20000 + RANDOM % 10000))
  server_args+=(--peers "1=127.0.0.1:$peer_port" --node-id 1 --cluster-id 1 --data-dir "$data_dir"
    --cluster-state new)
fi
"$target_dir/release/shardcoredb" --port 0 --threads "$threads" ${server_args[@]+"${server_args[@]}"} >"$log" &
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true; rm -rf "$log" "$data_dir"' EXIT

# The server's first line of output ends with "listening on <ip>:<port>".
for _ in $(seq 100); do
  [[ -s "$log" ]] && break
  kill -0 "$server_pid" 2>/dev/null || { echo "the server failed to start" >&2; exit 1; }
  sleep 0.05
done
shardcoredb_addr="$(awk '{print $NF; exit}' "$log")"

# Redis may still be starting.
for _ in $(seq 100); do
  (exec 3<>"/dev/tcp/${redis_addr%:*}/${redis_addr##*:}") 2>/dev/null && break
  sleep 0.1
done

args=(--redis "$redis_addr" --shardcoredb "$shardcoredb_addr" --commands "$commands")
[[ -n "${SEED:-}" ]] && args+=(--seed "$SEED")
[[ -n "${REDIS_VERSION:-}" ]] && args+=(--redis-version "$REDIS_VERSION")
[[ "${REPLICATED:-0}" == 1 ]] && args+=(--replicated-node)
[[ -n "${MULTI_KEY:-}" ]] && args+=(--multi-key "$MULTI_KEY")
[[ "${TRANSACTIONS:-0}" == 1 ]] && args+=(--transactions)
"$target_dir/release/examples/redis_diff" "${args[@]}"

kill -0 "$server_pid" 2>/dev/null || { echo "the server died during the test" >&2; exit 1; }
