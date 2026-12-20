# OverkillDB

OverkillDB is an in-memory key-value store written in Rust. It uses a shared-nothing,
thread-per-core architecture and speaks a subset of the Redis protocol (RESP), so existing
Redis clients can talk to it.

## Status

**Early development — not usable yet.** The server is being built; there is nothing to run in
production and no released version. Interfaces, the on-disk format and the command set can
all change.

What works today is the benchmark harness in [`bench/`](bench/README.md), which measures
Redis, Valkey and Dragonfly under identical conditions.

## Design

The intended design, which the code is still growing into:

- One thread per core, each pinned and running its own io_uring event loop.
- Keys are hashed to a shard; each shard is owned by exactly one thread, with no locks on the
  data path. Requests for a key owned by another core are handed over through
  single-producer/single-consumer rings.
- Replies on a connection are always sent in request order.

The server will use io_uring and therefore run on Linux only (kernel ≥ 6.0).

## Supported commands

None yet. The first commands to land are `PING`, `GET`, `SET` and `DEL`; this section will
list each command as it is implemented.

## Out of scope

- `MULTI`/`EXEC`, Lua scripting, replication, cluster mode, eviction.
- Multi-key commands (`MGET`, multi-key `DEL`) are fanned out per shard and are **not atomic
  across shards**.

## Building and testing

Requires a recent stable Rust toolchain.

```sh
cargo build --workspace
make check   # cargo fmt --check, cargo clippy -D warnings, cargo test
```

Notes on developing the io_uring server from macOS are in
[`bench/README.md`](bench/README.md#developing-the-io_uring-server-from-macos).

## Benchmarks

[`bench/`](bench/README.md) contains a reproducible benchmark harness for Redis-compatible
servers. One command runs every target with the same payload, connection count and core
pinning, and prints a table with throughput, latency percentiles and memory:

```sh
make baseline
```

Published results, with the raw CSV behind every number, are in
[`bench/baselines/`](bench/baselines/).
