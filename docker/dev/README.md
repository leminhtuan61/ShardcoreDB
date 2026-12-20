# Linux development container

The server is built on io_uring, which exists only on Linux (kernel 6.0 or later is
required). On macOS, build and test it inside this container; Docker Desktop's Linux VM
provides the kernel. Check it with `docker/dev/run.sh uname -r`.

The image contains the stable Rust toolchain (with rustfmt and clippy), a nightly toolchain
with Miri, `redis-cli` and Go.

```sh
docker/dev/run.sh                              # interactive shell in /work (the repository)
docker/dev/run.sh cargo test -p overkilldb     # unit and integration tests
docker/dev/run.sh cargo +nightly miri test -p overkilldb --lib bufring
docker/dev/run.sh crates/overkilldb/tests/clients/run.sh   # redis-cli and go-redis checks
make check-linux                               # all checks of the workspace, from the host
```

To reach the server from the host, publish its port and listen on all interfaces of the
container (the port is forwarded to `127.0.0.1` on the host only):

```sh
PUBLISH=6379 docker/dev/run.sh cargo run --release -p overkilldb -- --bind 0.0.0.0
redis-cli -p 6379 ping        # on the host
```

To point another container at it, give the server's container a name and share its network
namespace:

```sh
NAME=overkilldb-dev docker/dev/run.sh cargo run --release -p overkilldb
docker run --rm --network container:overkilldb-dev redislabs/memtier_benchmark:2.6.2 \
  --server 127.0.0.1 --port 6379 --protocol redis --test-time 10
```

Notes:

- `run.sh` starts the container with `--security-opt seccomp=unconfined`. The default seccomp
  profile of recent Docker releases blocks the io_uring system calls; without the option the
  server exits with "cannot set up io_uring: Operation not permitted" and the integration
  tests report themselves as skipped.
- Build output goes to the `overkilldb-dev-target` volume (`/target` in the container), so
  Linux artifacts never mix with the host's `target/`. Remove the `overkilldb-dev-*` volumes
  to start from scratch.
- The container is for correctness work. Timings measured inside a desktop VM say little
  about the server.
