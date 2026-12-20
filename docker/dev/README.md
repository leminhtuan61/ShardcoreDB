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
docker/dev/run.sh cargo +nightly miri test -p overkilldb-spsc --lib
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

## Measuring the cost of a cross-thread hop

A request for a key owned by another thread than the one that owns the connection is handed
to that thread and its reply handed back. `hop-cost.sh` measures what that costs by running
the same workload twice: once with every request served by the connection's own thread
(`local`) and once with every request served by another thread (`remote`).

```sh
docker/dev/run.sh docker/dev/hop-cost.sh      # in the container
docker/dev/hop-cost.sh                        # on a Linux host
THREADS=4 CONNECTIONS=16 RUNS=5 docker/dev/hop-cost.sh
```

How it works:

- The server runs with `THREADS` threads (default 2), pinned to the first cores it may use,
  and with `--exact-queue-size`, so that it never runs with smaller io_uring queues than
  intended. A fresh server is started for every run.
- The load generator is [`examples/hop_cost.rs`](../../crates/overkilldb/examples/hop_cost.rs),
  confined with `taskset` to the remaining cores. It asks the server which thread each
  connection landed on (`DEBUG CORE`) and which shard candidate keys belong to
  (`DEBUG SHARD key`), reconnects until every server thread has the same number of
  connections, and then reads only keys that are local, or only keys that are remote, to
  each connection.
- Each connection is a closed loop: send `pipeline` `GET`s of 64-byte values in one write,
  wait for all replies, repeat. The script prints requests per second and the latency of
  one such round trip (mean, p50, p90, p99, p99.9, max), for pipeline depths 1 and 16.
- Every combination is also run with the server's `--spin-us 50`, which makes a thread that
  is waiting for replies from other threads poll for them for up to 50 µs before it sleeps.

Compare `local` and `remote` lines of the same pipeline depth and spin setting. In the
container the numbers show the order of magnitude at best: the load generator shares the VM
with the server, and the VM's cores are not the host's.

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
