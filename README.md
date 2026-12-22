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

Throughput, latency and memory have been measured on the current,
log-structured storage engine. All of it comes from a laptop VM, not
from real Linux hardware.

### Preliminary results, 2026-12-22

A preliminary run inside the Docker Desktop Linux VM on an Apple M1 Pro
laptop, with 2 cores of the VM per server. **It is a virtual machine on
a laptop that was in use during the run, not a result on real Linux
hardware, and it will be replaced by one.**

memtier ran in the same VM on 6 other cores and talked to the server
over loopback. The workload is 1,000,000 keys loaded first (16-byte
keys, 32-byte values, every key with a TTL), then 150 connections.
`overwrite` replaces the values by values of 20 to 430 bytes, another
size on every write of a key. Every number is the median of 3 runs.
Versions, thread settings, latency, the spread of every figure and every
caveat are in
[docs/benchmarks.md](docs/benchmarks.md#preliminary-results-2026-12-22);
the raw data is in
[`bench/baselines/2026-12-22-docker-desktop-2c/`](bench/baselines/2026-12-22-docker-desktop-2c/).

Pipeline 1, ops/s (3 runs of 30 s per test):

| | get | set | mixed | incr | setnx | overwrite |
|---|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 338,831 | 316,048 | 338,015 | 347,289 | 293,070 | 315,397 |
| `valkey` 9.2.2 | 145,709 | 140,742 | 148,148 | 151,106 | 144,074 | 141,204 |
| `dragonfly` v2.2.1 | 243,369 | 208,501 | 239,187 | 241,823 | 197,495 | 208,955 |
| `overkilldb` / `valkey` | 2.33 | 2.25 | 2.28 | 2.30 | 2.03 | 2.23 |
| `overkilldb` / `dragonfly` | 1.39 | 1.52 | 1.41 | 1.44 | 1.48 | 1.51 |

Pipeline 16, ops/s (3 runs of 15 s per test):

| | get | set | mixed | incr | setnx | overwrite |
|---|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 2,082,159 | 1,789,393 | 1,915,952 | 2,179,357 | 1,524,650 | 1,617,979 |
| `valkey` 9.2.2 | 1,719,962 | 1,423,955 | 1,711,424 | 1,772,472 | 785,798 | 1,194,318 |
| `dragonfly` v2.2.1 | 1,322,327 | 1,083,019 | 1,344,958 | 1,489,084 | 833,317 | 916,126 |
| `overkilldb` / `valkey` | 1.21 | 1.26 | 1.12 | 1.23 | 1.94 | 1.35 |
| `overkilldb` / `dragonfly` | 1.57 | 1.65 | 1.42 | 1.46 | 1.83 | 1.77 |

Read these numbers with their limits:

- **The spread between runs is large.** The host's load average was 4.6
  to 19.4 during the run, and the three runs of a cell differ by up to
  24% for `overkilldb` in `get`, `set` and `mixed` and by 47% in
  `overwrite` at pipeline 16.
- **Where the servers can be ranked.** `overkilldb` has the highest
  median in all 12 cells, and in 10 of them its slowest run is above the
  fastest run of both others. In `get` and `overwrite` at pipeline 16
  its runs overlap with those of `valkey`, and it cannot be ranked
  against `valkey` there.
- **Tail latency cannot be ranked.** The p99.9 runs of the servers
  overlap in 8 of the 12 cells, and in 3 of the 12 `overkilldb` does
  not have the lowest median p99.9.
- **The `overkilldb` rows may be limited by the client.** memtier used
  68 to 76% of its CPU on those rows at pipeline 1 and 51 to 65% at
  pipeline 16, close to the 85% at which the harness warned at the
  time (it now marks a row from 70%); on the other two servers it
  used 19 to 55%.
- **Only 2 server cores were measured**, so nothing here says how any
  of the three scales.

**Against the previous storage engine.** The last build with the
slab-based engine was measured in the same run, alternating with the
current one. In 11 of the 12 cells the runs of the two overlap, so the
difference is inside the run-to-run spread. In `incr` at pipeline 16
the current engine is 1.7% slower and the runs do not overlap. Its
median is lower in 9 of the 12 cells, by 0.2 to 9.4%, and higher in 3.
In `overwrite`, the test that makes the log cleaner work, it did
315,397 against 320,870 ops/s at pipeline 1 and 1,617,979 against
1,511,076 at pipeline 16, both inside the spread, and held 8 to 11%
more memory. The table per test is under
[Current engine against previous engine](docs/benchmarks.md#current-engine-against-previous-engine).

The remaining caveats are under
[How to read these results](docs/benchmarks.md#how-to-read-these-results),
and the commands to repeat the run under
[Reproducing this run](docs/benchmarks.md#reproducing-this-run). The
earlier run of 2026-12-21, on the previous engine and a quieter machine,
is kept under
[Previous engine](docs/benchmarks.md#previous-engine-preliminary-results-2026-12-21).

### Memory, 2026-12-21

Measured on the current, log-structured storage engine (commit
`09ef185c`; `main` has the same crates), next to Valkey 9.2.2 and
Dragonfly v2.2.1, with the [memory suite](bench/README.md#memory-suite).
**It ran in the Docker Desktop Linux VM on a laptop, not on bare-metal
Linux**, with 2 cores per server, on a host that was under desktop load
and using swap. These are memory figures: nothing about the speed of
any server follows from this run. Keys are 16 bytes, values are random
bytes, every key has a TTL, and every figure is the median of two
repeats. The full tables, the method and the limits are in
[docs/benchmarks.md](docs/benchmarks.md#memory); the raw data is in
[`bench/baselines/2026-12-21-memory-docker-desktop-2c/`](bench/baselines/2026-12-21-memory-docker-desktop-2c/).

Memory per key at 1,000,000 keys: bytes of RSS per key (RSS after the
load minus RSS when empty, divided by the number of keys), and memory
efficiency (key and value bytes / memory):

| value size | `overkilldb` B/key | `valkey` B/key | `dragonfly` B/key | `overkilldb` efficiency | `valkey` efficiency | `dragonfly` efficiency |
|---|---:|---:|---:|---:|---:|---:|
| 8 B | 62.8 | 92.1 | 99.9 | 38.2% | 26.1% | 24.0% |
| 32 B | 87.4 | 123.7 | 132.0 | 54.9% | 38.8% | 36.4% |
| 128 B | 183.2 | 252.2 | 228.5 | 78.6% | 57.1% | 63.0% |
| 1024 B | 1,082.3 | 1,376.4 | 1,125.9 | 96.1% | 75.6% | 92.4% |
| mixed, 20–430 B | 168.4 | 210.1 | 217.2 | 76.3% | 61.2% | 59.2% |

Memory after deleting a random 90% of the 1,000,000 keys and then
loading 900,000 new keys with 100-byte values, in MiB of RSS. The two
rows marked opt-in are the same server with a reclaim feature switched
on that is off by default:

| | 32 B: loaded | after delete | after reload | mixed: loaded | after delete | after reload |
|---|---:|---:|---:|---:|---:|---:|
| `overkilldb` | 83.1 | 32.3 | 143.7 | 160.4 | 44.1 | 153.4 |
| `valkey` | 118.0 | 85.8 | 256.3 | 200.3 | 174.2 | 316.7 |
| `valkey` with `activedefrag` (opt-in) | 118.1 | 85.5 | 256.2 | 200.6 | 94.8 | 252.0 |
| `dragonfly` | 125.8 | 125.9 | 208.8 | 207.1 | 207.2 | 290.0 |
| `dragonfly` with `MEMORY DEFRAGMENT` (opt-in) | 125.9 | 126.5 | 209.2 | 207.1 | 108.0 | 190.4 |

After the delete OverkillDB gave back 61.2% and 72.5% of its memory.

Read these numbers with their limits:

- **Only 1,000,000 and 4,000,000 keys were measured**, and the
  4,000,000 × 1024 B cell for no server: it does not fit the host.
  In every cell at those two key counts the other two servers used
  more memory than OverkillDB, by 4.0% to 78.2%.
- **At 100,000 keys OverkillDB used more memory than both other
  servers**: 11.6 MiB against 10.4 and 10.4 with 32-byte values, and
  19.2 against 18.7 and 18.5 with mixed sizes. Its fixed memory is
  about as large as the data at that size.
- **The values are random bytes.** With values of one repeated byte
  Dragonfly stores large values in less than their size, which changes
  the ranking for large values.
- **It is not a like-for-like product comparison.** OverkillDB
  implements strings, expiry and counters only; Valkey and Dragonfly
  are complete products with more machinery per key.
- **Valkey with `activedefrag` differed by 7% between its two repeats**
  in the mixed cell (91.6 and 98.0 MiB after the delete).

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
limits, dead bytes the log holds until its cleaner collects them,
differences from Redis — is in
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
