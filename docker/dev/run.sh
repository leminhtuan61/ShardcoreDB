#!/usr/bin/env bash
# Runs a command inside the Linux development container, with the repository
# mounted at /work. With no arguments, opens a shell.
#
#   docker/dev/run.sh cargo test -p shardcoredb
#   PUBLISH=6379 docker/dev/run.sh cargo run -p shardcoredb -- --bind 0.0.0.0
#
# Environment:
#   PUBLISH   host port to forward to the same port in the container (optional)
#   NAME      container name (optional), e.g. to `docker exec` into it
#   DOCKER_ARGS  more arguments for `docker run`, separated by blanks
#                (optional), e.g. "--network container:other --env KEY=value"
set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
image=shardcoredb-dev

docker build --quiet --tag "$image" "$repo/docker/dev" >/dev/null

args=(
  --rm --init
  # io_uring system calls are blocked by the default seccomp profile of recent
  # Docker releases.
  --security-opt seccomp=unconfined
  --volume "$repo:/work"
  # Linux build output and download caches live in named volumes, apart from
  # the host's own target/ directory.
  --volume shardcoredb-dev-target:/target
  --volume shardcoredb-dev-cargo-registry:/usr/local/cargo/registry
  --volume shardcoredb-dev-go:/go-cache
)
[[ -t 0 && -t 1 ]] && args+=(--interactive --tty)
[[ -n "${PUBLISH:-}" ]] && args+=(--publish "127.0.0.1:${PUBLISH}:${PUBLISH}")
[[ -n "${NAME:-}" ]] && args+=(--name "$NAME")
if [[ -n "${DOCKER_ARGS:-}" ]]; then
  read -r -a extra <<<"$DOCKER_ARGS"
  args+=("${extra[@]}")
fi

if [[ $# -eq 0 ]]; then
  set -- bash
fi
exec docker run "${args[@]}" "$image" "$@"
