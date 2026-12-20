# OverkillDB

An in-memory key-value store: shared-nothing, thread-per-core, written in Rust, compatible
with a subset of the Redis protocol (RESP). A side project; the full 13-week plan is in
[PLAN.md](PLAN.md).

## Goal

Not to win on raw throughput. Three axes that can be measured and reproduced (details: PLAN
section 1):

| Axis | Target |
|---|---|
| Memory per key (16B key, 32B value, with TTL) | ~65–75 B/key |
| Fork-less snapshot | throughput drop < 10%, RSS growth < 5% |
| Throughput per core | within ±20% of Dragonfly; better p99.9 on `SET NX PX` |

Storyline workload: idempotency keys and rate limiting for payments.

## Status

**Week 0 — benchmark harness before code.** There is no server yet: the `overkilldb` crate is
an empty placeholder so the workspace and CI exist. The server starts in weeks 1–2.

What exists today is the harness in [`bench/`](bench/README.md): one command benchmarks Redis,
Valkey and Dragonfly with identical payload, connections and core pinning, and prints a
baseline table.

```sh
make baseline
```

### Local baseline (not a reference number)

Measured on a MacBook (Apple M1 Pro) **inside the Docker Desktop Linux VM**, client and server
on the same machine over loopback. 16B keys, 32B values, 1M keys with TTL, 150 connections, no
pipelining, 30 s per test. Mean of 4 runs (2 invocations × 2 runs); "range" is
(max − min) / mean across those runs.

`GET`:

| Target | Server cores | Threads | ops/s | ops/s range | p50 ms | p99 ms | p99.9 ms |
|---|---|---|---|---|---|---|---|
| Redis 8.12.2, single thread | 1 | io-threads 1 | 142,454 | 3.5% | 1.005 | 2.089 | 5.335 |
| Redis 8.12.2, tuned | 2 | io-threads 3 | 239,493 | 5.5% | 0.571 | 1.499 | 4.055 |
| Valkey 9.2.2 | 2 | io-threads 2 | 147,280 | 2.6% | 0.981 | 1.829 | 5.663 |
| Dragonfly v2.2.1 | 2 | 2 proactor threads | 232,748 | 10.0% | 0.601 | 1.735 | 5.395 |

Memory after loading (RSS growth divided by key count, measured at 1M, 4M, 9M and 16M keys;
see the bench README for the limits of this method): Redis 117–145 B/key, Valkey 116–124
B/key, Dragonfly 124–132 B/key, depending on the key count.

How much to trust this:

- **Throughput is repeatable only to about ±10%.** Across all 8 runs of the same
  configuration, ops/s for a single target and test varied by 3.5–19% (max − min over mean).
- **Tail latency is not repeatable locally.** p50 moved by 2–7% between runs, p99 by 8–153%
  and p99.9 by 53–263%. Local p99/p99.9 values are recorded but mean little.
- **Do not rank Redis against Dragonfly from these numbers.** Their order flipped between runs
  (`GET`: Redis ahead in 6 of 8 runs; `SET`: Dragonfly ahead in 7 of 8; mixed: 4 each).
- The VM's vCPUs are not real pinned cores (the host mixes performance and efficiency cores),
  the server gets only 2 of them, and the single-instance Redis row is not Redis Cluster. The
  numbers that count come from dedicated Linux hardware in weeks 12–13.

The full tables, the raw CSV behind every number, the tuning rationale and the open question
about Valkey are in [`bench/README.md`](bench/README.md) and
[`bench/baselines/`](bench/baselines/).

## Out of scope for v1

- `MULTI`/`EXEC`, Lua, replication, cluster, eviction.
- Multi-key `MGET` / `DEL`: fanned out per shard, **not atomic across shards**.

## Development

```sh
make check   # cargo fmt --check, cargo clippy -D warnings, cargo test
```

The server will use io_uring, so it will run on Linux only (kernel ≥ 6.0). Notes on developing
it from macOS are in [`bench/README.md`](bench/README.md#developing-the-io_uring-server-from-macos).
