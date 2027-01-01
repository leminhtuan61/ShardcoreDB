# Linux development container

The server is built on io_uring, which exists only on Linux (kernel 6.0 or later is
required). On macOS, build and test it inside this container; Docker Desktop's Linux VM
provides the kernel. Check it with `docker/dev/run.sh uname -r`.

The image contains the stable Rust toolchain (with rustfmt and clippy), a nightly toolchain
with Miri, `redis-cli` and Go.

```sh
docker/dev/run.sh                              # interactive shell in /work (the repository)
docker/dev/run.sh cargo test -p shardcoredb     # unit and integration tests
docker/dev/run.sh cargo +nightly miri test -p shardcoredb --lib bufring
docker/dev/run.sh cargo +nightly miri test -p shardcoredb-spsc --lib
docker/dev/run.sh crates/shardcoredb/tests/clients/run.sh   # redis-cli and go-redis checks
docker/dev/redis-diff.sh                       # compare replies with Redis (run on the host)
docker/dev/upgrade-check.py OLD NEW            # a server on the data of the one before it (in the container; see docs/testing.md)
make check-linux                               # all checks of the workspace, from the host
```

To reach the server from the host, publish its port and listen on all interfaces of the
container (the port is forwarded to `127.0.0.1` on the host only):

```sh
PUBLISH=6379 docker/dev/run.sh cargo run --release -p shardcoredb -- --bind 0.0.0.0
redis-cli -p 6379 ping        # on the host
```

To point another container at it, give the server's container a name and share its network
namespace:

```sh
NAME=shardcoredb-dev docker/dev/run.sh cargo run --release -p shardcoredb
docker run --rm --network container:shardcoredb-dev redislabs/memtier_benchmark:2.6.2 \
  --server 127.0.0.1 --port 6379 --protocol redis --test-time 10
```

## Comparing with Redis

`redis-diff.sh` runs one random command stream on Redis and on ShardcoreDB and compares
every reply: values, integers and error messages, byte for byte.

```sh
docker/dev/redis-diff.sh                             # 100000 commands, random seed
COMMANDS=10000000 SEED=1 docker/dev/redis-diff.sh    # a long run with a chosen seed
SERVER_ARGS="--output-buffer-limit 64" docker/dev/redis-diff.sh   # more server options
REPLICATED=1 docker/dev/redis-diff.sh                # ShardcoreDB as a single replicated node
MULTI_KEY=split docker/dev/redis-diff.sh             # ShardcoreDB with --multi-key split
```

It needs Docker. Redis runs in a container of its own, from the image pinned at the top of
the script (replies are compared literally, so the version matters). On Linux the server and
the test program are built and run on the host; on macOS they run in the development
container, which shares the network and the clock of the Redis container.

The test program is
[`examples/redis_diff.rs`](../../crates/shardcoredb/examples/redis_diff.rs):

- The stream follows from the seed alone, and the program prints the seed it used. It covers
  `GET`, `MGET`, `SET` with all its options, `SETEX`, `PSETEX`, `MSET`, `MSETNX` (on keys
  that share a hash tag, on one key, or on any keys, which a replicated node and a server
  with `--multi-key split` are not sent), `DEL`, `EXISTS`, `INCR`, `INCRBY`, `DECR`,
  `DECRBY`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST`,
  `DBSIZE`, `TYPE` and the commands on hashes, sets, lists and sorted sets, well-formed and malformed, on 32 keys, so
  that commands hit the same keys all the time. A quarter of the keys is mostly left to the
  commands on collections, so that these grow to hundreds of elements.
- The replies to `HGETALL`, `HKEYS`, `HVALS` and `SMEMBERS` are compared without regard to order. A
  replicated node (`REPLICATED=1`) refuses the commands on collections, so none is sent to it.
- Commands go out in pipelines of random length over several connections, one pipeline at a
  time, so both servers execute the same sequence. ShardcoreDB runs with 4 threads: most
  commands cross to another thread and multi-key commands are gathered from several.
- Time limits are either far away, long gone, or a few milliseconds long. The short ones
  run out during the test: the program waits for a key's deadline to pass before it sends
  the next command for that key, and from then on both servers must treat the key as gone.
- `TTL` and `PTTL` cannot be equal on two servers that execute a command a moment apart.
  The program knows the interval each key's deadline lies in and requires each server's
  reply to be within the bounds that interval allows.
- A reply to a command on a key that could expire while the command was under way is not
  held against either server, and the key is deleted on both afterwards. The same goes for
  `EXPIRE ... GT` and `LT` when the new deadline is within milliseconds of the old one.
  `DBSIZE` is compared only when no key can be past its deadline and still held by a
  server, which each server cleans up in its own time.
  The summary at the end says how many replies that were; a difference anywhere else stops
  the run with a report of the pipeline and both servers' replies.
- With `REPLICATED=1` ShardcoreDB is built with the feature `replication` and runs as a
  single replicated node, on a data directory that is removed afterwards. Such a node
  answers `DBSIZE` behind the writes before it in the pipeline, as Redis does, but a read
  removes no key there: a key that has run out is counted until a write names it or the
  server removes it. Its `DBSIZE` replies are compared when no key can be in that state,
  and counted with the replies above otherwise. Every other reply is compared as usual.

After the totals the summary has three parts:

- `commands by name`: how many commands of each name were sent. It follows from the seed
  and the number of commands, so two runs with the same arguments print the same table.
- `replies not held against the servers`: the replies that were not compared, by command and
  by the kind of reply each server gave (`error`, `nil`, `status`, `value`, `integer < 0`,
  `integer 0`, `integer > 0`, `array`), with how many of them differed. A row
  `SET  nil  status` means Redis answered nil where ShardcoreDB answered `+OK`: Redis saw the
  key, ShardcoreDB saw it gone. Both directions of a race should show up; a row with one
  direction only, on a long run, is worth a look.
- `batch round trip`: how long a pipeline took from the first byte sent to the last reply
  read on both servers (p50, p99, max). It shows whether a run had stalls, and is not a
  measurement of either server.

The last two depend on timing and differ from run to run.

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
- The load generator is [`examples/hop_cost.rs`](../../crates/shardcoredb/examples/hop_cost.rs),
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
- After the latency figures every line reports what the run cost: for each server thread
  and for the server as a whole, the CPU time in user and in kernel mode (in cores, that is
  CPU seconds per second) and the voluntary and involuntary context switches per second
  during the measured time, and the CPU time of the load generator. The server's cores
  divided by the requests per second is its CPU time per request; a load generator that
  uses nearly all of the cores it was given is the limit of the run, not the server. The
  load generator reads these from `/proc` when it is given `--server-pid`.
- Run by hand, the load generator also takes `--think-us`, a pause of every connection
  between two round trips, for a load below what the server can take.

Compare `local` and `remote` lines of the same pipeline depth and spin setting. In the
container the numbers show the order of magnitude at best: the load generator shares the VM
with the server, and the VM's cores are not the host's.

Notes:

- `run.sh` starts the container with `--security-opt seccomp=unconfined`. The default seccomp
  profile of recent Docker releases blocks the io_uring system calls; without the option the
  server exits with "cannot set up io_uring: Operation not permitted" and the integration
  tests report themselves as skipped.
- Build output goes to the `shardcoredb-dev-target` volume (`/target` in the container), so
  Linux artifacts never mix with the host's `target/`. Remove the `shardcoredb-dev-*` volumes
  to start from scratch.
- The container is for correctness work. Timings measured inside a desktop VM say little
  about the server.
