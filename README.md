# OverkillDB

OverkillDB is an in-memory key-value store written in Rust. It uses a shared-nothing,
thread-per-core architecture and speaks a subset of the Redis protocol (RESP), so existing
Redis clients can talk to it.

## Status

**Early development — not ready for production.** There is no released version; interfaces,
the on-disk format and the command set can all change.

What works today:

- A single-threaded server on an io_uring event loop that answers the commands listed
  [below](#supported-commands). Data lives in memory only and is lost when the server stops.
- The benchmark harness in [`bench/`](bench/README.md), which measures Redis, Valkey and
  Dragonfly under identical conditions.

Not there yet: multiple cores, the storage engine described under Design (the server
currently keeps its data in a plain hash map), persistence, and every command not listed.

## Running the server

The server needs Linux with kernel 6.0 or later.

```sh
cargo run --release -p overkilldb -- --port 6379
redis-cli -p 6379 set greeting hello
redis-cli -p 6379 get greeting
```

`overkilldb --help` lists the options. The server listens on `127.0.0.1` unless `--bind` says
otherwise; there is no authentication, so do not expose it to an untrusted network.

On macOS, or any host without a recent Linux kernel, run it in the development container
(Docker required; see [`docker/dev/`](docker/dev/README.md)):

```sh
PUBLISH=6379 docker/dev/run.sh cargo run --release -p overkilldb -- --bind 0.0.0.0
redis-cli -p 6379 ping        # from the host
```

## Design

The intended design, which the code is still growing into:

- One thread per core, each pinned and running its own io_uring event loop.
- Keys are hashed to a shard; each shard is owned by exactly one thread, with no locks on the
  data path. Requests for a key owned by another core are handed over through
  single-producer/single-consumer rings.
- Replies on a connection are always sent in request order.

The server uses io_uring and therefore runs on Linux only (kernel ≥ 6.0).

## Supported commands

The server speaks RESP2. Requests can be pipelined; replies come back in request order.

| Command | Notes |
|---|---|
| `PING [message]` | |
| `GET key` | |
| `SET key value [NX \| XX] [EX seconds \| PX milliseconds \| EXAT unix-seconds \| PXAT unix-milliseconds]` | `KEEPTTL`, `GET` and the `IFEQ` family are not supported. |
| `DEL key [key ...]` | |

Keys with a time limit expire lazily: an expired key is treated as missing and is removed
when it is next touched. The server reads its clock once per event-loop iteration, so expiry
is accurate to about a millisecond under load.

A few commands exist only so that clients can connect without errors:

| Command | Behaviour |
|---|---|
| `HELLO [2]` | Returns the server description. `HELLO 3` is refused with `NOPROTO`: RESP3 is not implemented, and clients fall back to RESP2. `AUTH` is not supported. |
| `COMMAND`, `COMMAND DOCS`, `COMMAND INFO`, `COMMAND COUNT` | Return an empty list (or `0`): no command metadata is published. |
| `CLIENT SETINFO`, `CLIENT SETNAME` | Accepted and ignored. |

Everything else is answered with an `unknown command` error.

## Out of scope

- `MULTI`/`EXEC`, Lua scripting, replication, cluster mode, eviction.
- Multi-key commands (`MGET`, multi-key `DEL`) are fanned out per shard and are **not atomic
  across shards**.

## Building and testing

Requires a recent stable Rust toolchain.

```sh
cargo build --workspace
make check         # cargo fmt --check, cargo clippy -D warnings, cargo test
```

The workspace builds everywhere, but the server and its integration tests need Linux. On
other hosts `make check` covers only the portable parts; run the full set in the development
container (see [`docker/dev/`](docker/dev/README.md)):

```sh
make check-linux   # make check, plus redis-cli and go-redis against the server, in the container
```

The crates:

| Crate | Contents |
|---|---|
| [`crates/overkilldb`](crates/overkilldb) | The server: io_uring event loop and command execution |
| [`crates/resp`](crates/resp/README.md) | RESP2 request parser and reply encoder, with fuzz targets |
| [`crates/storage`](crates/storage) | Per-shard storage interface and implementations |

## Benchmarks

[`bench/`](bench/README.md) contains a reproducible benchmark harness for Redis-compatible
servers. One command runs every target with the same payload, connection count and core
pinning, and prints a table with throughput, latency percentiles and memory:

```sh
make baseline
```

Published results, with the raw CSV behind every number, are in
[`bench/baselines/`](bench/baselines/).
