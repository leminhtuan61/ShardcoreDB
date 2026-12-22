# OverkillDB

![Status: early development](https://img.shields.io/badge/status-early%20development-orange.svg)
![Platform: Linux kernel 6.0+](https://img.shields.io/badge/platform-Linux%20kernel%206.0%2B-blue.svg)
![Rust stable](https://img.shields.io/badge/rust-stable-orange.svg)

An in-memory key-value store written in Rust: shared-nothing, one thread
per core, io_uring underneath. It speaks a subset of the Redis protocol
(RESP2), so `redis-cli` and existing Redis clients can talk to it.

```sh
cargo run --release -p overkilldb -- --port 6379 &
redis-cli -p 6379 SET greeting hello
redis-cli -p 6379 GET greeting
```

**Early development — not ready for production.** There is no released
version, and what it does not do is listed under
[Limitations](#limitations).

## What OverkillDB is

One server process, built around three decisions:

- **One thread per core, nothing shared.** Every thread is pinned to a
  core and has its own io_uring event loop, its own listening socket
  and exactly one shard of the keys. The data path has no locks and no
  atomics; a request for a key on another shard travels there as a
  batched message over a lock-free ring.
- **A storage engine of its own.** Each shard keeps its items in an
  append-only log, packed one after the other without size classes,
  and an incremental cleaner gives the memory of deleted and expired
  items back. Items are found through a segmented Swiss-table index
  that grows one small segment at a time — no whole-table rehash, no
  doubling of memory during growth. A key without a time limit does not
  pay for the deadline field.
- **Snapshots without `fork`.** Each thread writes its own shard to
  disk through io_uring while it keeps serving commands. The extra
  memory is a few buffers, not a copy of the data.

## Where it stands

There is no released version; interfaces, the on-disk format and the
command set can all change. What runs today is a multi-threaded server
that answers the string, expiry and counter commands listed under
[Compatibility](#compatibility): requests can be pipelined and replies
come back in request order, `MGET`, multi-key `DEL` and multi-key
`EXISTS` are split across shards and gathered into one reply, expired
keys are removed on access and by an incremental sweep on each thread,
and a client that stops reading is paused and, at a hard limit,
closed. With a snapshot
directory the data set can be saved on request (`BGSAVE`, `SAVE`) and
is loaded again at startup; without one the data lives in memory only
and is lost when the server stops. Replies, error messages and corner
cases follow Redis, and a differential test compares them reply by
reply against a pinned Redis in CI. The repository also carries a
[benchmark harness](bench/README.md) that measures Redis-compatible
servers under identical conditions. Not there yet: automatic snapshots,
a write-ahead log, a configuration file, graceful shutdown, and every
command not listed. The status of each component is in
[docs/roadmap.md](docs/roadmap.md).

## Is it a fit?

| You need | Today |
|---|---|
| A cache or scratch store for string values with time limits, on Linux | Yes: `GET`, `SET` with `NX` / `XX` and expiry options, `MGET`, `DEL`, `EXISTS`, the `EXPIRE` family |
| Idempotency keys or fixed-window rate limits | Yes: `SET ... NX PX`, and `INCR` with `PEXPIRE ... NX` ([patterns](docs/commands.md#usage-patterns)) |
| Short locks | Partly: `SET ... NX PX` and `DEL` work; releasing a lock only if the token still matches needs a compare-and-delete command, which does not exist yet |
| Hashes, lists, sets, sorted sets, streams, transactions or scripting | No: strings only |
| Data that survives a crash | No: data is durable only up to the last snapshot, and snapshots are taken only on request. Do not use OverkillDB as a system of record |
| Authentication, TLS, or a server on an untrusted network | No: neither exists. The server listens on `127.0.0.1` by default |
| To run it on macOS or a kernel older than 6.0 | Only inside the [development container](docker/dev/README.md) |

## Install

There are no packages and no pre-built binaries: OverkillDB is built
from a checkout of this repository. The server needs **Linux with
kernel 6.0 or later** and a recent stable Rust toolchain.

```sh
cargo build --release -p overkilldb
./target/release/overkilldb --port 6379
```

On macOS, or any host without a recent Linux kernel, the workspace
still builds and the portable tests run, but the binary only reports
that it needs Linux. Run the server in the development container
instead (Docker required; see [`docker/dev/`](docker/dev/README.md)):

```sh
PUBLISH=6379 docker/dev/run.sh cargo run --release -p overkilldb -- --bind 0.0.0.0
redis-cli -p 6379 ping        # from the host
```

## Quick start

### Server

```sh
cargo run --release -p overkilldb -- --port 6379
redis-cli -p 6379 set greeting hello
redis-cli -p 6379 get greeting
```

The server listens on `127.0.0.1` unless `--bind` says otherwise; there
is no authentication, so do not expose it to an untrusted network. By
default it starts one thread per available core and pins each to a
core. `--threads N` sets the number of threads, which is also the
number of shards; `--no-pin` leaves them unpinned. `SIGINT` or
`SIGTERM` stops the server.

Configuration is command-line flags only. `overkilldb --help` prints
them, and [docs/configuration.md](docs/configuration.md) explains each
one, including the output buffer limits per connection.

### Snapshots

```sh
cargo run --release -p overkilldb -- --snapshot-dir /var/lib/overkilldb
redis-cli bgsave
redis-cli info persistence
```

`BGSAVE` starts a snapshot and answers at once; `SAVE` answers when the
snapshot is complete. At startup the server loads the snapshot it finds
in the directory. There is no automatic save: run `BGSAVE` when you
want one. What a snapshot contains, the files it writes and how a
damaged one is handled are in [docs/snapshots.md](docs/snapshots.md).

### Common patterns

```text
SET idem:{request_id} {response_ref} NX PX 86400000     idempotency key

INCR rl:{user}:{window}                                 fixed-window rate limit
PEXPIRE rl:{user}:{window} 1000 NX

SET lock:{resource} {token} NX PX 250                   short lock
DEL lock:{resource}
```

Each pattern, with its replies and what it still lacks, is spelled out
in [docs/commands.md](docs/commands.md#usage-patterns).

## Performance

### Preliminary results, 2026-12-21

A preliminary run inside the Docker Desktop Linux VM on an Apple M1 Pro
laptop. **It is not a result on real Linux hardware and will be
replaced by one.**

**These numbers were measured on the previous storage engine, which
kept items in a slab allocator (build `eb651a2`). The storage engine
has since been replaced by a log-structured one, and the measurements
have not been repeated on it:** nothing below says how the current
engine performs or how much memory it uses.

Each server had 2 cores of the VM; memtier ran in
the same VM on 6 other cores and talked to the server over loopback.
The workload is 1,000,000 keys loaded first (16-byte keys, 32-byte
values, every key with a TTL), then 150 connections; every number is
the median over the runs. Versions, thread settings, the tests, tail
latency and every caveat are in
[docs/benchmarks.md](docs/benchmarks.md); the raw data is in
[`bench/baselines/2026-12-21-docker-desktop-2c/`](bench/baselines/2026-12-21-docker-desktop-2c/).

Pipeline 1, ops/s (3 runs of 30 s per test):

| | get | set | mixed | incr | setnx |
|---|---:|---:|---:|---:|---:|
| `overkilldb` | 369,099 | 363,862 | 367,959 | 361,742 | 326,105 |
| `valkey` 9.2.2 | 154,834 | 150,421 | 152,190 | 155,750 | 150,803 |
| `dragonfly` v2.2.1 | 245,441 | 232,937 | 239,085 | 247,713 | 207,053 |
| `overkilldb` / `valkey` | 2.38 | 2.42 | 2.42 | 2.32 | 2.16 |
| `overkilldb` / `dragonfly` | 1.50 | 1.56 | 1.54 | 1.46 | 1.57 |

Pipeline 16, ops/s (2 runs of 15 s per test):

| | get | set | mixed | incr | setnx |
|---|---:|---:|---:|---:|---:|
| `overkilldb` | 2,364,989 | 2,205,749 | 2,321,392 | 2,373,025 | 1,640,942 |
| `valkey` 9.2.2 | 1,795,818 | 1,470,876 | 1,693,830 | 1,777,146 | 932,201 |
| `dragonfly` v2.2.1 | 1,448,329 | 1,145,853 | 1,358,895 | 1,505,686 | 917,696 |
| `overkilldb` / `valkey` | 1.32 | 1.50 | 1.37 | 1.34 | 1.76 |
| `overkilldb` / `dragonfly` | 1.63 | 1.92 | 1.71 | 1.58 | 1.79 |

Memory, in bytes per key (RSS after loading the 1,000,000 keys minus
RSS when empty, divided by the number of keys):

| | loaded at pipeline 1 | loaded at pipeline 16 |
|---|---:|---:|
| `overkilldb` | 87 | 91–93 |
| `valkey` 9.2.2 | 124 | 125 |
| `dragonfly` v2.2.1 | 132 | 133 |

Read these numbers with their limits:

- **The `overkilldb` rows may be limited by the client.** On those rows
  memtier used 73–80% of its CPU at pipeline 1 and 55–73% at pipeline
  16, close to the 85% at which the harness warns that the client is
  the bottleneck; on the other two servers it used 20–55%. If the
  client was the limit, those rows measure memtier as much as the
  server, and the ratios are not a clean comparison of the servers.
- **It is a laptop VM.** The VM's cores are host threads that macOS
  schedules, client and server share one kernel and the loopback path,
  and other processes compete for the same cores.
- **Only 2 server cores were measured**, so nothing here says how any
  of the three scales.
- **The build measured is older than `main`** (`eb651a2`). It has the
  previous, slab-based storage engine, and predates the log-structured
  one, snapshots, `DBSIZE`, `INFO` and the output buffer limits; `main`
  has not been measured again.

The remaining caveats — the key pattern, the `setnx` mix at pipeline
16, the unexplained gap between measured and computed memory, the
run-to-run spread — are under
[How to read this](docs/benchmarks.md#how-to-read-this), and the
commands to repeat the run under
[Reproducing](docs/benchmarks.md#reproducing).

## Compatibility

The server speaks RESP2. Requests can be pipelined; replies come back
in request order. Anything not in this table is answered with an
`unknown command` error.

| Group | Commands |
|---|---|
| Strings | `GET`, `MGET`, `SET` with `NX` `XX` `EX` `PX` `EXAT` `PXAT` `KEEPTTL`, `SETEX`, `PSETEX`, `DEL`, `EXISTS` |
| Expiry | `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, each with `NX` `XX` `GT` `LT`; `TTL`, `PTTL`, `PERSIST` |
| Counters | `INCR`, `INCRBY`, `DECR`, `DECRBY` |
| Server | `PING`, `DBSIZE`, `INFO`, `BGSAVE`, `SAVE`, `LASTSAVE` |
| Handshake | `HELLO` (RESP2 only), `COMMAND` and its subcommands as stubs, `CLIENT SETINFO`, `CLIENT SETNAME` |
| Diagnostics | `DEBUG CORE`, `DEBUG SHARD key` |

The arguments of each command, the handshake stubs and the differences
from Redis are in [docs/commands.md](docs/commands.md).

Replies are checked against Redis: one seeded random command stream
runs on a pinned Redis and on OverkillDB with 4 threads, and every
reply is compared — values, integers and error messages, byte for
byte. CI runs it with a fresh seed each time. `redis-cli` and go-redis
are also run against the server as client checks. See
[docs/testing.md](docs/testing.md).

## Architecture

Every core runs one pinned thread that owns an io_uring instance, a
listener socket (`SO_REUSEPORT`), the client connections the kernel
hands it, and exactly one data shard. Threads never share data
structures; they only exchange messages through
single-producer/single-consumer (SPSC) rings, one per ordered pair of
cores.

```mermaid
flowchart LR
  C1([Client]) & C2([Client]) & C3([Client]) -->|TCP| K{{"Kernel<br/>SO_REUSEPORT<br/>load balancing"}}
  K --> T0
  K --> T1
  K --> TN
  subgraph T0["Core 0 (pinned thread)"]
    direction TB
    IO0["io_uring loop<br/>accept, recv, send"] --> P0["RESP parser<br/>zero-copy"] --> D0["Dispatcher<br/>shard = hash(key) % N"]
    D0 --> S0[("Shard 0<br/>log + segmented index")]
    D0 --> R0["Reply slots<br/>per connection"]
    S0 --> R0
    R0 --> IO0
    SW0["Expiry sweeper"] -.-> S0
    SN0["Snapshot task"] -.-> S0
  end
  subgraph T1["Core 1 (pinned thread)"]
    direction TB
    IO1["io_uring loop"] --> P1["RESP parser"] --> D1["Dispatcher"]
    D1 --> S1[("Shard 1")]
    D1 --> R1["Reply slots"]
    S1 --> R1 --> IO1
  end
  subgraph TN["Core N-1"]
    direction TB
    DN["... same structure ..."]
  end
  D0 <-->|"SPSC rings, batched"| D1
  D0 <-->|"SPSC rings"| DN
  D1 <-->|"SPSC rings"| DN
  SN0 -.->|"io_uring writes"| F[("Snapshot file<br/>per shard")]
```

- **Shared-nothing.** Each shard is touched by exactly one thread.
- **Thread-per-core.** No async runtime: one hand-written event loop
  per core over the `io-uring` crate.
- **Message passing.** Cross-shard work moves as batched messages over
  lock-free SPSC rings (N×(N−1) rings for N cores).
- **Ordered replies.** Every connection has numbered reply slots, so a
  result that comes back late from another core never overtakes an
  earlier one.

Everything in the diagram is on `main`. The request lifecycle and the
design of each component — network I/O, protocol, dispatch, reply
ordering, the storage engine, expiry, snapshots — are in
[docs/architecture.md](docs/architecture.md), together with the open
design questions.

## Crates

| Crate | Role |
|---|---|
| [`crates/overkilldb`](crates/overkilldb) | The server: io_uring event loop and command execution |
| [`crates/resp`](crates/resp/README.md) | RESP2 request parser and reply encoder, with fuzz targets |
| [`crates/storage`](crates/storage) | Per-shard storage interface and implementations |
| [`crates/spsc`](crates/spsc) | Bounded single-producer/single-consumer ring that connects each pair of server threads |

Next to the crates, [`bench/`](bench/README.md) holds the benchmark
harness and its published results, and
[`docker/dev/`](docker/dev/README.md) the Linux development container
with the differential test against Redis.

## Topic guides

| Topic | Doc |
|---|---|
| Commands, their options and usage patterns | [`docs/commands.md`](docs/commands.md) |
| Server options | [`docs/configuration.md`](docs/configuration.md) |
| Snapshots | [`docs/snapshots.md`](docs/snapshots.md) |
| Architecture and component design | [`docs/architecture.md`](docs/architecture.md) |
| Limitations, in full | [`docs/limitations.md`](docs/limitations.md) |
| Benchmark results and how to read them | [`docs/benchmarks.md`](docs/benchmarks.md) |
| Building, testing and the differential test | [`docs/testing.md`](docs/testing.md) |
| Component status and roadmap | [`docs/roadmap.md`](docs/roadmap.md) |
| Benchmark harness | [`bench/README.md`](bench/README.md) |
| Development container | [`docker/dev/README.md`](docker/dev/README.md) |
| RESP crate: testing and fuzzing | [`crates/resp/README.md`](crates/resp/README.md) |

## Limitations

OverkillDB is early, and it is better to know the edges before you hit
them. The ones that matter most:

- **Durability stops at the last snapshot.** Without `--snapshot-dir`
  nothing is written to disk. With it, writes made after the last
  snapshot are lost when the server stops: there is no automatic save,
  no append-only log and no replication.
- **Strings only, RESP2 only.** No other data types, no `MULTI` /
  `EXEC`, no Lua scripting, no RESP3, no eviction, no cluster mode.
- **Multi-key commands are not atomic across shards.** Another client
  can see some keys of a `DEL` gone and others still present, and an
  `MGET` can return values from different moments.
- **A snapshot is not one instant across shards.** Each shard is saved
  exactly as it was when its thread started the snapshot, but the
  shards do not start at one common instant.
- **No authentication and no TLS.** Keep the server on a trusted
  network.
- **Linux only**, kernel 6.0 or later, and at most 256 threads.
- **Shutdown is not graceful.** On `SIGINT` / `SIGTERM` requests in
  progress are abandoned and connections are closed.

The full list — snapshot behaviour under heavy writes, output buffer
limits, memory that is not compacted, differences from Redis — is in
[docs/limitations.md](docs/limitations.md).

## Build and test

```sh
cargo build --workspace
make check         # cargo fmt --check, cargo clippy -D warnings, cargo test
make check-linux   # the same in the development container, plus redis-cli and go-redis
```

Requires a recent stable Rust toolchain. The workspace builds
everywhere, but the server and its integration tests need Linux; on
other hosts `make check` covers only the portable parts and
`make check-linux` runs the full set in the development container.
What is tested at each layer, and how to run the differential test
against Redis, is in [docs/testing.md](docs/testing.md).

## Roadmap and stability

Nothing is stable yet: there is no released version, and interfaces,
the snapshot format and the command set can all change. Designed for the
first release but not started are, among others, automatic snapshots,
a configuration file, graceful shutdown and merging of emptied index
segments. Directions after that — a write-ahead log, replication,
cluster mode, eviction, more data types, transactions, RESP3, TLS and
ACLs, tiering — are designs, not commitments, and none of them is
started. [docs/roadmap.md](docs/roadmap.md) has the status of every
component and the design direction for each of these.
