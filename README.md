# ShardcoreDB

![Status: early development](https://img.shields.io/badge/status-early%20development-orange.svg)
![Platform: Linux kernel 6.0+](https://img.shields.io/badge/platform-Linux%20kernel%206.0%2B-blue.svg)
![Rust stable](https://img.shields.io/badge/rust-stable-orange.svg)

An in-memory key-value store written in Rust: shared-nothing, one thread
per core, io_uring underneath. It speaks a subset of the Redis protocol
(RESP2), so `redis-cli` and existing Redis clients can talk to it.

```sh
cargo build --release -p shardcoredb
./target/release/shardcoredb --port 6379 &
redis-cli -p 6379 SET greeting hello
redis-cli -p 6379 GET greeting
```

**Early development — not ready for production.** Version 0.1.0 is the
first release. What it does not do is listed under
[Limitations](#limitations), and what is in it in
[CHANGELOG.md](CHANGELOG.md).

## What ShardcoreDB is

One server process, built around three decisions:

- **One thread per core, nothing shared.** Every thread is pinned to a
  core and has its own io_uring event loop, its own listening socket
  and exactly one shard of the keys. No thread takes a lock to read or
  write a key; a request for a key on another shard travels there as a
  batched message over a lock-free ring. A command on keys of several
  shards, and a transaction, holds its keys by messages between the
  threads until every shard has carried it out.
- **A storage engine of its own.** Each shard keeps its items in an
  append-only log, packed one after the other without size classes,
  and an incremental cleaner gives the memory of deleted and expired
  items back. Items are found through a segmented Swiss-table index
  that grows one small segment at a time — no whole-table rehash, no
  doubling of memory during growth. A key without a time limit does not
  pay for the deadline field.
- **Snapshots without `fork`.** Each thread writes its own shard to
  disk through io_uring while it keeps serving commands. The extra
  memory is a few buffers and the old values of keys that are written
  meanwhile, up to a limit, not a copy of the data.

## What is in version 0.1.0

- **Data types**: strings, counters, hashes, lists, sets and sorted
  sets, with the commands listed under [Compatibility](#compatibility),
  and time limits on keys. Expired keys are removed on access and by an
  incremental sweep on each thread.
- **Atomic commands across shards.** `MGET`, `MSET`, `MSETNX`, `DEL` and
  `EXISTS` on keys of several shards take effect as one step for every
  other client. `--multi-key split` gives that up for less work per
  command: each shard then does its part on its own.
- **Transactions**: `MULTI`, `EXEC`, `DISCARD`, `WATCH` and `UNWATCH`, on
  keys of any shards.
- **Copies of hot keys** (`--hot-keys`, on by default): with more than one
  thread, a key that is read far more than the others, with a value of up
  to 4096 bytes, is copied to every thread, which then answers `GET` of it
  without asking the owner. Replication turns them off.
- **A memory limit** (`--max-memory`), and eviction of strings that have
  not been used lately (`--max-memory-policy`).
- **Snapshots** on request (`BGSAVE`, `SAVE`), loaded again at startup.
  Without a snapshot directory the data lives in memory only and is lost
  when the server stops.
- **[Replication](#replication)** over three nodes or more, by Raft for
  every shard, behind a cargo feature that is off by default. It is for
  strings, counters and time limits only.

Requests can be pipelined and replies come back in request order. A
client that stops reading is paused and, at a hard limit, closed.
Replies, error messages and corner cases follow Redis, and a
differential test compares them reply by reply against a pinned Redis in
CI.

**Data types other than strings, transactions, eviction and atomic
commands across shards are not available with replication**
(`--peers`). A replicated node refuses the first three, and carries out a
command on keys of several shards shard by shard.

Not there: automatic snapshots, a configuration file, graceful shutdown,
authentication, TLS, and every command not listed. Interfaces, the
on-disk format and the command set can still change between versions. The
status of each component is in [docs/roadmap.md](docs/roadmap.md).

## Is it a fit?

| You need | Today |
|---|---|
| A cache with time limits, on Linux | Yes: strings, hashes, lists, sets and sorted sets with the `EXPIRE` family, a memory limit, and eviction of strings. Hashes, lists, sets and sorted sets are never evicted |
| Idempotency keys or fixed-window rate limits | Yes: `SET ... NX PX`, and `INCR` with `PEXPIRE ... NX` ([patterns](docs/commands.md#usage-patterns)) |
| Short locks | Partly: `SET ... NX PX` and `DEL` work; releasing a lock only if the token still matches needs `WATCH`, `GET` and a `DEL` in `MULTI` / `EXEC`, since there is no compare-and-delete command and no scripting |
| Several keys changed together | Yes on one server: `MSET`, `MSETNX`, `DEL` and `MULTI` / `EXEC` with `WATCH`, on keys of any shards. No on a replicated cluster |
| Streams, pub/sub, scripting, blocking commands | No: none of them exists |
| Data that survives a crash | No: data is durable only up to the last snapshot, and snapshots are taken only on request. A [replicated cluster](#replication) of three nodes keeps every answered write through the loss of one node, but its nodes have only run together on one machine, and it was never tested against power loss. Do not use ShardcoreDB as a system of record |
| Authentication, TLS, or a server on an untrusted network | No: neither exists. The server listens on `127.0.0.1` by default |
| To run it on macOS or a kernel older than 6.0 | Only inside the [development container](docker/dev/README.md) |

## Install

There are no packages and no pre-built binaries: ShardcoreDB is built
from a checkout of this repository. The server needs **Linux with
kernel 6.0 or later** and a recent stable Rust toolchain.

```sh
cargo build --release -p shardcoredb
./target/release/shardcoredb --port 6379
```

On macOS, or any host without a recent Linux kernel, the workspace
still builds and the portable tests run, but the binary only reports
that it needs Linux. Run the server in the development container
instead (Docker required; see [`docker/dev/`](docker/dev/README.md)):

```sh
PUBLISH=6379 docker/dev/run.sh cargo run --release -p shardcoredb -- --bind 0.0.0.0
redis-cli -p 6379 ping        # from the host
```

## Quick start

### Server

```sh
cargo run --release -p shardcoredb -- --port 6379
redis-cli -p 6379 set greeting hello
redis-cli -p 6379 get greeting
```

The server listens on `127.0.0.1` unless `--bind` says otherwise; there
is no authentication, so do not expose it to an untrusted network. By
default it starts one thread per available core and pins each to a
core. `--threads N` sets the number of threads, which is also the
number of shards; `--no-pin` leaves them unpinned. `SIGINT` or
`SIGTERM` stops the server.

Configuration is command-line flags only. `shardcoredb --help` prints
them, and [docs/configuration.md](docs/configuration.md) explains each
one, including the memory limit, eviction and the output buffer limits
per connection.

### Snapshots

```sh
cargo run --release -p shardcoredb -- --snapshot-dir /var/lib/shardcoredb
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

## Replication

Started with `--peers`, a server is one node of a cluster. Every shard
has a write-ahead log of its own, which is replicated to the other nodes
by Raft, and a write is answered once a majority of the nodes has it in
the log.

- **An answered write is not lost when one of three nodes is**, and the
  commands on one key are linearizable, reads included. This holds with
  `--wal-sync always` (the default), and as long as every node comes back
  with its data directory and no disk loses what was synced to it.
- **When the leader stops, the others elect a new one.** On one laptop
  writes were accepted again 0.9 to 1.5 s after the leader had gone, with
  the default timing (2026-12-30, `main` at `e626112`,
  [docs/benchmarks.md](docs/benchmarks.md#failover)).
- **A node that was down catches up** from the logs of the others, or from
  a snapshot of each shard if the logs no longer reach back far enough.
- **Nodes are added, given a vote and removed** one at a time with the
  `MEMBER` commands, while the cluster serves.

The default build does not contain it; the cargo feature `replication`
adds it, and its build needs a C++ compiler and `make`. Three nodes on
one machine:

```sh
cargo build --release -p shardcoredb --features replication
mkdir -p data
PEERS=1=127.0.0.1:7000,2=127.0.0.1:7010,3=127.0.0.1:7020
for n in 1 2 3; do
  ./target/release/shardcoredb --port 638$n --threads 2 --node-id $n \
    --cluster-id 7 --data-dir data/n$n --peers $PEERS --cluster-state new &
done
redis-cli -p 6381 info replication   # after a few seconds: leader_node_id
```

`--cluster-state new` is for the first start of a new cluster only;
leave it out at every later one.

What it does not do:

- **Strings, counters and time limits only.** Hashes, lists, sets, sorted
  sets and `TYPE` are refused on a replicated node.
- **No transactions, no eviction, and no atomic commands across
  shards**: `MGET`, `MSET`, `DEL` and `EXISTS` are carried out shard by
  shard.
- **One node serves all clients**, reads included, so more nodes do not
  give more throughput. The others answer `-READONLY` with the id of the
  leader, not its address; ordinary client libraries do not follow that
  by themselves.
- **A write can stay without an answer**: if the leader loses the
  majority while the write is in its log, the connection is closed, and
  the write may still take effect.
- **A disk that is too slow leaves the cluster without a leader**: while a
  sync takes about as long as the election timeout (one second by
  default), no writes are taken. Answered writes are not lost
  ([measurements](docs/replication.md#the-election-timeout-and-the-disk)).
- **Clients that send large values without pause can cost the leader its
  place**: it sends no heartbeat while it cuts its log. Clients of the old
  leader get errors, and a write can wait for seconds
  ([measurements](docs/limitations.md#replication)).
- **A node that lost the log of a shard is not started**, and one whose
  committed log differs from that of its leader stops. The loss of the
  newest part of a log is not always noticed
  ([which losses are](docs/replication.md#a-data-directory-that-has-lost-a-part)).
- **No authentication and no encryption between nodes.**
- **Tested on one machine at a time**, with the nodes reaching each other
  over loopback: on x86-64 by the jobs of the pull requests that change
  the server, with short runs, and on one arm64 laptop, where the long ones ran. The longest are
  two of three hours under a light load (2.0 and 1.5 million commands),
  one of them with 77 faults: no acknowledged write was lost and memory
  levelled off.
- **Not verified**: nodes on more than one machine, real disks and power
  loss, runs of more than three hours, and hours under a high load.

How to operate a cluster, what a client has to do, the guarantees and
all limits are in [docs/replication.md](docs/replication.md). What
replication costs in throughput, as ratios on one laptop, is in
[docs/benchmarks.md](docs/benchmarks.md#replication-three-nodes-one-replicated-node-and-the-plain-server).

## Performance

<!-- Figures from bench/release.py, part `headline`: this paragraph. -->
On 2 server cores ShardcoreDB serves 2.2 to 2.3 times the `GET` and `SET`
requests of Valkey 9.2.2 (2.23 and 2.34). The conditions: 150
connections without pipelining, 32-byte values, both servers in a Linux
VM on one laptop (Apple M1 Pro), and the load generator in the same VM on
the 6 virtual CPUs the server does not have. The load generator is the
side that limits ShardcoreDB here, so its figures are lower bounds; it
does not limit Valkey. 1,000,000 keys with 32-byte values take
about 30% less memory there. Measured on 2027-01-02, on version 0.1.0
(`main` at `558477c`).

**Commands on several keys are slower in 0.1.0 than before it**, as they
are atomic across shards by default now: on 2 cores `MSET` of 16 keys
reaches 72% and `MGET` 84% of the throughput before, on 4 cores `MSET`
88%. A part of the loss of `MSET` on 2 cores is not explained
([what it costs](#what-atomic-commands-across-shards-cost-2027-01-02)).

On 1, 2 and 4 cores without pipelining the `get` and `set` ratios run
from 1.29 to 2.34, and at pipeline 16 (2026-12-30, an earlier build) from
1.09 to 2.30. The memory saving shrinks from 34% on 1 core to 23% on 4,
and in some cells ShardcoreDB is behind: see
[Where ShardcoreDB loses](#where-shardcoredb-loses).

Throughput, latency, memory, the store's own cost and the cost of a
snapshot have been measured on the current, log-structured storage
engine. All of it comes from one laptop, most of it from its Linux VM,
not from real Linux hardware.

### Local results, 2026-12-30 and 2027-01-02

ShardcoreDB against Valkey 9.2.2 on 1, 2 and 4 server cores, inside
the Docker Desktop Linux VM on an Apple M1 Pro laptop (8 vCPUs).
**These are laptop VM figures. The load generator (memtier) runs in
the same VM, on the vCPUs the server does not have, and the figures
say nothing about more than 4 cores or about real Linux hardware.**
The figures without pipelining are of version 0.1.0 (`main` at `558477c`,
2027-01-02), those at pipeline 16 of `main` at `77b89fe` (2026-12-30),
both with the default build (the `replication` feature off). **Pipeline 16
and commands on several keys have not been measured against Valkey with
0.1.0**: the data types other than strings, transactions and atomic
commands across shards came after `77b89fe`.

Valkey runs as one process with `io-threads` 1, 2 and 3 on 1, 2 and 4
cores, the values that were fastest in a screening run on 2026-12-23;
a Valkey cluster was not part of this comparison. ShardcoreDB
runs one thread per core. 1,000,000 keys are loaded first (16-byte
keys, 32-byte values, every key with a TTL), then 150 connections
send `get`, `set` or `mixed` (1:10). Every number is
the median of 3 runs of 30 s, with the servers interleaved (the
lowest and highest run of every figure are in the docs); † marks a row in which memtier used
70% or more of its vCPUs (**client-bound**: a lower bound for that
server, not a measure of it). A server is called ahead only where
every one of its runs is above every run of the other and the ratio
differs from 1 by more than the spread of the runs; everything else is
overlap.

<!-- Figures from bench/release.py, part `headline`: this table. -->
Pipeline 1, ops/s, version 0.1.0:

| cores | test | `shardcoredb` | `valkey` | `shardcoredb` / `valkey` |
|---:|---|---:|---:|---:|
| 1 | get | 197,741 | 130,564 | 1.51 |
| 1 | set | 194,147 | 123,132 | 1.58 |
| 1 | mixed | 194,482 | 136,221 | 1.43 |
| 2 | get | 344,474 † | 154,134 | 2.23 |
| 2 | set | 346,872 † | 148,402 | 2.34 |
| 2 | mixed | 346,540 † | 155,178 | 2.23 |
| 4 | get | 349,217 † | 271,737 † | 1.29 |
| 4 | set | 346,572 † | 268,424 † | 1.29 |
| 4 | mixed | 352,110 † | 271,390 † | 1.30 |

Pipeline 16, ops/s, `main` at `77b89fe`, 2026-12-30:

| cores | test | `shardcoredb` | `valkey` | `shardcoredb` / `valkey` |
|---:|---|---:|---:|---:|
| 1 | get | 1,917,317 | 1,217,570 | 1.57 |
| 1 | set | 1,757,189 | 762,400 | 2.30 |
| 2 | get | 2,560,880 | 1,654,863 | 1.55 |
| 2 | set | 2,374,153 | 1,370,437 | 1.73 |
| 4 | get | 3,044,292 † | 2,794,360 † | 1.09 |
| 4 | set | 2,746,110 † | 1,393,804 | 1.97 |

`overwrite-random` (`SET` with values of 20 to 430 bytes, another size
on every write of a key) was not measured again. Its figures are those
of 2026-12-23, on `main` at `6a1ebfd`, medians of 5 runs of 60 s at
pipeline 1:

| cores | test | `shardcoredb` | `valkey` | `shardcoredb` / `valkey` |
|---:|---|---:|---:|---:|
| 1 | overwrite-random | 150,747 | 116,710 | 1.29 |
| 2 | overwrite-random | 287,995 | 138,336 | 2.08 |
| 4 | overwrite-random | 323,940 † | 248,413 † | 1.30 |

Read these numbers with their limits:

- **1 core is the clean comparison**: both servers keep their core
  busy, memtier stays at 32% or less, and ShardcoreDB is ahead in every
  cell: 1.43 to 1.58 times at pipeline 1, 1.57 (`get`) and 2.30
  (`set`) at pipeline 16.
- **At 2 cores ShardcoreDB is ahead in every cell**:
  2.23 to 2.34 times at pipeline 1, where its three rows are
  client-bound (so the ratio may be larger), and 1.55 (`get`) and 1.73
  (`set`) at pipeline 16, where no row is.
- **At 4 cores the load generator is the limit.** With 4 vCPUs left
  for memtier every row at pipeline 1 is client-bound for both
  servers, so every 4-core figure without pipelining is a lower bound,
  and the ratios of 1.29 to 1.30 are ratios of two lower bounds. At
  pipeline 16 ShardcoreDB is ahead in `get` by 1.09, with both servers
  client-bound, and in `set` by 1.97, where only ShardcoreDB is.
- **On 4 cores without pipelining Valkey has the lower p99**: 1.06,
  1.33 and 1.08 ms against 1.72, 1.77 and 1.66 ms for ShardcoreDB in
  `get`, `set` and `mixed`, at each server's own peak. The runs of `set`
  overlap, the others do not. At 1 and 2 cores ShardcoreDB's median p99
  is the lower one in these tests.
- **Latency at the same load does not separate them** (2026-12-23, not
  measured again). At 50% and
  80% of Valkey's peak (`get`, pipeline 1, 2 and 4 cores) both servers
  held the rate and their p99 and p99.9 overlap across runs in every
  cell; ShardcoreDB used about half of Valkey's CPU at 2 cores for the
  same rate.
- **Latency with a hot key at a fixed rate does not separate them in the
  tail either** (2027-01-02, version 0.1.0). At 80% of the peak of the
  slower server the p99 and p99.9 of both overlap in every step, and
  single runs go from under 1 ms to more than 200 ms for either. At 50%,
  on 4 cores with 25% of the requests reading the hot key, Valkey's p99 for
  the other keys is lower (2.05 against 3.28 ms). Nothing follows about a
  cost or a gain of copies of hot keys
  ([all steps](docs/benchmarks.md#latency-with-a-hot-key)).
- **Memory, and how the saving depends on the number of threads**:
  after a load without pipelining ShardcoreDB used 80 to 94 MB of RSS
  and Valkey 130 to 132 MB. Per key that is about 82 bytes on 1 core, 87
  on 2 and 96 on 4, against 124 to 125 for Valkey: 34%, 30% and 23%
  less. After a load at pipeline 16 (2026-12-30) it was up to 94 bytes
  on 2 cores and 101 on 4, 24% and 19% less. ShardcoreDB's own
  accounting (`used_memory`) hardly moved then, 72.6 to 74.6 MB, so the
  growth is memory its threads hold outside the store; what it is has
  not been measured. After `overwrite-random` (2026-12-23), 193 to 213 MB
  against 218 to 287 MB.
- **It is not a like-for-like product comparison.** ShardcoreDB has
  fewer commands than Valkey, and the build of the figures at pipeline
  16 had strings, expiry and counters only.

The figures of 0.1.0 with their ranges are in
[docs/benchmarks.md](docs/benchmarks.md#version-010-2027-01-02), the raw
data in
[`bench/baselines/2027-01-02-docker-desktop-release/`](bench/baselines/2027-01-02-docker-desktop-release/).
For 2026-12-30 the latency, CPU, memory, the same tests against the build before four
performance changes, the full method and the
commands to repeat every invocation are in
[docs/benchmarks.md](docs/benchmarks.md#the-four-performance-changes-together-2026-12-30); the
raw data is in
[`bench/baselines/2026-12-30-docker-desktop-combined/`](bench/baselines/2026-12-30-docker-desktop-combined/).
The `io-threads` screening, the fixed-rate latency and
`overwrite-random` are under
[Local results, 2026-12-23](docs/benchmarks.md#local-results-2026-12-23), with the raw data in
[`bench/baselines/2026-12-23-docker-desktop-1c/`](bench/baselines/2026-12-23-docker-desktop-1c/),
[`-2c/`](bench/baselines/2026-12-23-docker-desktop-2c/) and
[`-4c/`](bench/baselines/2026-12-23-docker-desktop-4c/).

Compiled in but not enabled (a server built with the `replication`
feature and started without `--peers`), replication showed no cost on
2026-12-31: every comparison with the default build overlaps, within
about 3% at pipeline 16, on the same laptop
([docs/benchmarks.md](docs/benchmarks.md#a-plain-server-before-and-after-three-changes-2026-12-31)).

### What atomic commands across shards cost, 2027-01-02

`MSET` and `MGET` of 16 random keys, so that nearly every command has
keys on every shard, 150 connections without pipelining, commands per
second. "Before" is `main` at `e782384`, the last commit that carried them
out shard by shard; `atomic` is the default of 0.1.0. Medians of 4 runs
with the lowest and the highest:

| cores | command | before | `atomic` | `split` | `atomic` / before | `atomic` / `split` |
|---:|---|---:|---:|---:|---:|---:|
| 2 | `MSET` | 135,667 [132,118..136,038] | 97,520 [96,228..100,649] | 122,040 [120,078..123,795] | **0.72** | **0.80** |
| 2 | `MGET` | 147,796 [141,790..149,218] | 124,130 [120,964..125,556] | 152,921 [143,017..154,856] | **0.84** | **0.81** |
| 4 | `MSET` † | 179,183 [178,126..182,157] | 157,619 [154,330..158,663] | 179,891 [175,468..183,970] | **0.88** | **0.88** |
| 4 | `MGET` † | 175,228 [173,137..181,111] | 168,032 [163,268..171,436] | 195,067 [178,225..198,893] | 0.96, within the spread | **0.86** |

With `--multi-key split` `MSET` on 2 cores is still at 0.90 of the
throughput before, which is not explained; in the other three cells the
difference is within the spread of the runs. So is that of `GET`, `SET`
and a mix of them in either mode, but
most of those cells are limited by the load generator. All cells are in
[docs/benchmarks.md](docs/benchmarks.md#what-atomic-commands-across-shards-cost).

### Where ShardcoreDB loses

The p99 of `get`, `set` and `mixed` on 4 cores is from 2027-01-02
(version 0.1.0), everything else from the runs of 2026-12-30 (`main` at
`77b89fe`). Commands on several keys were not atomic across shards then. **With the default of 0.1.0 they
are slower than in those runs** ([above](#what-atomic-commands-across-shards-cost-2027-01-02)),
and the comparison of `MGET` and `MSET` with Valkey was not repeated. The
base build is `main` at `83d3e5b`, before the four performance changes
that `77b89fe` contains.

- **`MGET` of 16 keys is behind Valkey in three of six cells**: 0.93
  times Valkey's throughput on 1 core at pipeline 16, 0.79 on 2 cores
  at pipeline 16 and 0.85 on 4 cores at pipeline 1 (every server
  client-bound in the last).
- **Reads and writes of one hot key (`mixed-hot`, one `SET` to 10
  `GET`) at pipeline 16 are slower than before the four changes**:
  0.85 times the base build on 2 cores, 0.93 on 1 core and 0.94 on 4.
  `get` with Zipf 1.5 on 1 core at pipeline 16 is at 0.96. Against
  Valkey these cells are still ahead.
- **On 4 cores without pipelining the p99 of `get`, `set` and `mixed`
  is higher than Valkey's** (1.66 to 1.77 ms against 1.06 to 1.33 ms; the
  runs of `set` overlap).
- **On 4 cores the p99 of `get` on one hot key is higher than
  before**: 4.4 against 1.8 ms at pipeline 1 and 12.4 against 3.2 ms
  at pipeline 16, with Valkey at 1.1 and 1.9 ms. memtier was at 97% and
  99% of its vCPUs in these cells, so part of that tail is requests
  waiting in the load generator; how much was not separated.

The causes were not looked into. Older results in which ShardcoreDB is
behind or misses its own target are in the sections below: a lookup at
2 to 3 times its target, throughput during a snapshot, and more requests lost over a snapshot than
Valkey, a lower median p99 for Valkey in `set` and `mixed` at 50% of
its peak rate, and more memory than both other servers at 100,000
keys.

### Storage and snapshots, 2026-12-24 to 2027-01-02

On the same laptop: criterion microbenchmarks of one shard's store at
10,000,000 keys (16-byte keys, 32-byte values, each with a TTL),
inside the Docker Desktop VM and natively on macOS (2026-12-24), and
the cost of one snapshot taken under the 2-core `mixed` load at
pipeline 1 (10,000,000 keys, 150 connections, memtier in the same VM),
against Valkey 9.2.2's `BGSAVE` (it forks) as one process with
`io-threads 2` (2026-12-28, `main` at `b3ee5f0`). **These are laptop
figures, with the load generator in the same VM; they say nothing
about real hardware or more cores.** Medians of 3 runs, the snapshot
runs interleaved between the servers. The targets were set before the
measurements, and nothing was tuned to meet them: ShardcoreDB misses
two of the four. A lookup takes 2 to 3 times the 100 ns target, and **on
version 0.1.0 (2027-01-02) the throughput during a snapshot falls by
10.2% with the `mixed` and by 11.9% with the `set` load**, where under
10% was the target and 8.8% was measured on 2026-12-28. Some of these
runs were on a machine that was slower for an unknown reason; the
others lost 9.6 to 15.5%
([all runs](docs/benchmarks.md#a-snapshot-under-load)). The snapshot lasts
about 3 times as long as Valkey's, so over the whole snapshot
ShardcoreDB answered more requests fewer than Valkey on 2026-12-28.
Valkey was not measured again. Ranges,
per-second figures and the limits of the method are in
[docs/benchmarks.md](docs/benchmarks.md#storage-microbenchmarks-and-snapshot-cost-2026-12-24)
and
[docs/benchmarks.md](docs/benchmarks.md#the-cost-of-a-snapshot-under-load-after-the-fix);
the raw data is in
[`bench/baselines/2026-12-24-docker-desktop-snapshot/`](bench/baselines/2026-12-24-docker-desktop-snapshot/).

| | target | `shardcoredb`, 2026-12-24 and 2026-12-28 | `shardcoredb` 0.1.0, 2027-01-02 | `valkey` (`BGSAVE`), 2026-12-28 |
|---|---|---:|---:|---:|
| lookup of a key that is there, ns (Linux VM / macOS) | under 100 | 320 / 217, **missed** | not measured | not measured |
| memory per key, bytes (engine accounting / RSS in the VM) | at most 80 | 75.0 / 77.2, met | not measured | not measured |
| snapshot duration, s | | 27.4 | 25.9 | 8.7 |
| snapshot size, MB | | 650 | 650 | 390 |
| throughput during the snapshot, against the 30 s before | drop under 10% | −8.8% (worst second −25%) | −10.2% (worst second −30%), **missed** | −49% (worst second −61%) |
| requests lost over the whole snapshot | | 775,000, **more than Valkey** | 534,000 [388,000..1,295,000] | 675,000 |
| highest per-second p99 during the snapshot, ms | | 2.7 | 8.1 | 15 |
| memory during the snapshot, against the 30 s before | increase under 5% | +0.2%, met | +0.4%, met | +36% (copy-on-write) |

### Other workloads, 2026-12-28 to 2026-12-31

The same laptop VM, the same Valkey 9.2.2 at its best `io-threads`,
2 server cores unless stated, 150 connections, 16-byte keys; medians of
3 runs per server, interleaved. **Laptop VM figures with the load generator in
the same VM: nothing about more cores or real hardware.** The rows
dated 12-30 are from the runs of the
[local results](#local-results-2026-12-30-and-2027-01-02) of that day
(`main` at `77b89fe`), the
row dated 12-31 is one run per server on the same build, and the rows
dated 12-28 were not measured again. The Mac was
busy with other applications throughout (load average 3 to 10 on
2026-12-28, and not idle on the other two days). † marks a
client-bound figure, a lower bound for that server.

| workload | date | `shardcoredb` | `valkey` | ratio or note |
|---|---|---:|---:|---|
| `get`, one hot key, pipeline 1, ops/s | 12-30 | 399,730 † | 154,467 | 2.59 |
| `get`, Zipf 1.5, pipeline 16, ops/s | 12-30 | 3,718,223 † | 1,701,834 | 2.18 |
| `get`, uniform, pipeline 16, 4 cores, ops/s | 12-30 | 3,044,292 † | 2,794,360 † | 1.09: ShardcoreDB ahead |
| `set`, 1 KB / 4 KB values, ops/s | 12-28 | 282,088 / 199,817 | 108,154 / 100,376 | 2.61 / 1.99; 1.81 to 2.61 in every `get`, `set` and `mixed` cell |
| bytes per key at 1 KB / 3.5 KB / 4 KB values | 12-28 | 1,083 / 3,709 / 4,281 | 1,376 / 4,262 / 5,232 | |
| `MGET` of 16 keys, 2 / 4 cores, pipeline 1, commands/s; **slower since 0.1.0** ¹ | 12-30 | 145,471 / 194,451 † | 135,707 / 229,140 † | 1.07 / **0.85: ShardcoreDB loses at 4 cores**; at pipeline 16 it also **loses at 1 core (0.93) and 2 cores (0.79)** and is ahead at 4 cores (1.30) |
| `MSET` of 16 keys, pipeline 1, commands/s; **slower since 0.1.0** ¹ | 12-30 | 127,029 | 128,037 | 0.99, overlap; ahead in the other five cells of 1, 2 and 4 cores and both pipeline depths, by 1.14 to 2.59 |
| 1,002 / 5,004 / 10,002 connections, `get` | 12-28 | | | 2.23 / 2.08 to 2.26 / 1.46 to 1.50; at 10,002 ShardcoreDB's p99 and p99.9 are not lower (the runs overlap) |
| connection churn (`get`, a new connection every 4 requests), ops/s | 12-28 | 219,805 | 113,756 | 1.93 |
| 5,000,000 keys expiring at one instant: removed within, s | 12-28 | 1.94 | 3.12 | worst second −40% against −58%; p99 2.1 against 26.8 ms |
| restart from 10,000,000 keys, s | 12-28 | 5.9 | 10.0 | snapshot 650 MB against a 390 MB RDB |
| fixed-rate `set` and `mixed` at 50% and 80% of Valkey's peak, 2 and 4 cores, p99 | 12-28 | | | runs overlap in every cell except 2-core `set` at 80% (ShardcoreDB lower); **Valkey's median p99 is lower in every 50% cell** |
| two hours of overwrites and expiry, pipeline 1, ops/s (median of the run) | 12-31 | 305,388 | 143,282 | 2.13; one run per server, three hours apart, so one observation and not a ranked difference. Memory stayed flat in both servers. ShardcoreDB's throughput fell 7.2% from its first to its last 30 minutes and Valkey's rose 5.9%; the cause is not established |

¹ These builds carried out a command on several keys shard by shard. The
default of 0.1.0 is atomic across shards and reaches 0.80 (`MSET`) and
0.81 (`MGET`) of the throughput of `--multi-key split` on 2 cores, 0.88
and 0.86 on 4. The comparison with Valkey was not repeated.

`MGET` of 4 keys and `EXISTS` of 16 keys at 4 cores were last measured
on 2026-12-29, before commands across shards were atomic, with
[one operation per shard](docs/benchmarks.md#multi-key-commands-one-operation-per-shard-2026-12-28):
1.00 (overlap) and **0.90, where ShardcoreDB loses**.

The full tables, ranges, CPU per thread and the commands are in
[docs/benchmarks.md](docs/benchmarks.md#other-workloads-2026-12-28),
[docs/benchmarks.md](docs/benchmarks.md#the-four-performance-changes-together-2026-12-30)
and, for the two-hour run,
[docs/benchmarks.md](docs/benchmarks.md#a-two-hour-run-with-overwrites-and-expiry-2026-12-31);
the raw data is in `bench/baselines/2026-12-28-docker-desktop-*/`,
[`bench/baselines/2026-12-30-docker-desktop-combined/`](bench/baselines/2026-12-30-docker-desktop-combined/)
and
[`bench/baselines/2026-12-31-docker-desktop-longrun/`](bench/baselines/2026-12-31-docker-desktop-longrun/).

### Memory, 2026-12-21 to 2027-01-02

The memory per key below is that of version 0.1.0 (`main` at `558477c`),
measured on 2027-01-02, medians of three runs: the first table. The
memory after deletes was measured on 2026-12-21 (commit `09ef185c`).
Both are next to Valkey 9.2.2 and
Dragonfly v2.2.1, with the [memory suite](bench/README.md#memory-suite).
**It ran in the Docker Desktop Linux VM on a laptop, not on bare-metal
Linux**, with 2 cores per server, on a host that was under desktop load
and using swap. These are memory figures: nothing about the speed of
any server follows from this run. Keys are 16 bytes, values are random
bytes, every key has a TTL, and every figure of 2026-12-21 is the median
of two repeats. The full tables, the method and the limits are in
[docs/benchmarks.md](docs/benchmarks.md#memory); the raw data is in
[`bench/baselines/2026-12-21-memory-docker-desktop-2c/`](bench/baselines/2026-12-21-memory-docker-desktop-2c/)
and
[`bench/baselines/2027-01-02-docker-desktop-release/`](bench/baselines/2027-01-02-docker-desktop-release/).

The row marked ‡ was measured again on 2026-12-30 with the same suite,
on `main` at `77b89fe`, as the median of three repeats, and replaces that
of 2026-12-21. It is in
[docs/benchmarks.md](docs/benchmarks.md#memory-at-1000000-keys-and-after-churn)
and
[`bench/baselines/2026-12-30-docker-desktop-combined/`](bench/baselines/2026-12-30-docker-desktop-combined/).
**These figures are for 2 server cores.** In the throughput runs
ShardcoreDB's memory per key grew with the number of threads, from
about 82 bytes on 1 core to 96 to 101 on 4, while Valkey's stayed at
124 to 125: see [Local results](#local-results-2026-12-30-and-2027-01-02).

<!-- Figures from bench/release.py, part `headline`, cells `memory-run*`: this table. -->
Memory per key at 1,000,000 keys: bytes of RSS per key (RSS after the
load minus RSS when empty, divided by the number of keys), and memory
efficiency (key and value bytes / memory):

| value size | `shardcoredb` B/key | `valkey` B/key | `dragonfly` B/key | `shardcoredb` efficiency | `valkey` efficiency | `dragonfly` efficiency |
|---|---:|---:|---:|---:|---:|---:|
| 8 B | 62.5 | 92.1 | 100.0 | 38.4% | 26.1% | 24.0% |
| 32 B | 86.9 | 124.0 | 132.0 | 55.2% | 38.7% | 36.4% |
| 128 B | 182.8 | 253.0 | 228.4 | 78.8% | 56.9% | 63.0% |
| 1024 B | 1,081.0 | 1,375.9 | 1,125.9 | 96.2% | 75.6% | 92.4% |
| mixed, 20–430 B | 167.6 | 210.5 | 217.2 | 76.7% | 61.0% | 59.2% |

Memory after deleting a random 90% of the 1,000,000 keys and then
loading 900,000 new keys with 100-byte values, in MiB of RSS. The two
rows marked opt-in are the same server with a reclaim feature switched
on that is off by default:

| | 32 B: loaded | after delete | after reload | mixed: loaded | after delete | after reload |
|---|---:|---:|---:|---:|---:|---:|
| `shardcoredb` ‡ | 82.9 | 32.4 | 143.2 | 160.1 | 43.6 | 153.7 |
| `valkey` | 118.0 | 85.8 | 256.3 | 200.3 | 174.2 | 316.7 |
| `valkey` with `activedefrag` (opt-in) | 118.1 | 85.5 | 256.2 | 200.6 | 94.8 | 252.0 |
| `dragonfly` | 125.8 | 125.9 | 208.8 | 207.1 | 207.2 | 290.0 |
| `dragonfly` with `MEMORY DEFRAGMENT` (opt-in) | 125.9 | 126.5 | 209.2 | 207.1 | 108.0 | 190.4 |

After the delete ShardcoreDB gave back 60.9% and 72.8% of its memory.

Read these numbers with their limits:

- **Only 1,000,000 and 4,000,000 keys were measured**, and the
  4,000,000 × 1024 B cell for no server: it does not fit the host.
  In every cell at those two key counts the other two servers used
  more memory than ShardcoreDB, by 4.0% to 78.2%.
- **At 100,000 keys ShardcoreDB used more memory than both other
  servers**: 11.6 MiB against 10.4 and 10.4 with 32-byte values, and
  19.2 against 18.7 and 18.5 with mixed sizes. Its fixed memory is
  about as large as the data at that size.
- **The values are random bytes.** With values of one repeated byte
  Dragonfly stores large values in less than their size, which changes
  the ranking for large values.
- **It is not a like-for-like product comparison.** The build that was
  measured had strings, expiry and counters only; Valkey and Dragonfly
  are complete products with more machinery per key.
- **Valkey with `activedefrag` differed by 7% between its two repeats**
  in the mixed cell (91.6 and 98.0 MiB after the delete).

## Compatibility

The server speaks RESP2. Requests can be pipelined; replies come back
in request order. Anything not in this table is answered with an
`unknown command` error.

| Group | Commands |
|---|---|
| Strings | `GET`, `MGET`, `SET` with `NX` `XX` `EX` `PX` `EXAT` `PXAT` `KEEPTTL`, `SETEX`, `PSETEX`, `MSET`, `MSETNX`, `DEL`, `EXISTS` |
| Expiry | `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, each with `NX` `XX` `GT` `LT`; `TTL`, `PTTL`, `PERSIST` |
| Counters | `INCR`, `INCRBY`, `DECR`, `DECRBY` |
| Hashes ¹ | `HSET`, `HSETNX`, `HGET`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HSTRLEN`, `HINCRBY` |
| Lists ¹ | `LPUSH`, `RPUSH`, `LPOP` and `RPOP` with and without a count, `LRANGE`, `LLEN`, `LINDEX` |
| Sets ¹ | `SADD`, `SREM`, `SISMEMBER`, `SCARD`, `SMEMBERS` |
| Sorted sets ¹ | `ZADD` with `NX` `XX` `GT` `LT` `CH` `INCR`, `ZREM`, `ZSCORE`, `ZINCRBY`, `ZRANK` with `WITHSCORE`, `ZCARD`, `ZRANGE` by rank and `BYSCORE`, with `REV` `LIMIT` `WITHSCORES` |
| Keys ¹ | `TYPE` |
| Transactions ¹ | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| Server | `PING`, `DBSIZE`, `INFO`, `BGSAVE`, `SAVE`, `LASTSAVE` |
| Members of a replicated cluster | `MEMBER LIST`, `MEMBER ADD`, `MEMBER PROMOTE`, `MEMBER REMOVE`, on a node started with `--peers` (feature `replication`) |
| Handshake | `HELLO` (RESP2 only), `COMMAND` and its subcommands as stubs, `CLIENT SETINFO`, `CLIENT SETNAME` |
| Diagnostics | `DEBUG CORE`, `DEBUG SHARD key`, `DEBUG KEYS`, `DEBUG CONNECTIONS`, `DEBUG COPY key` |

¹ Not on a node started with `--peers`.

`MGET`, `MSET`, `MSETNX`, `DEL` and `EXISTS` are atomic on keys of any
shards, except on such a node and with `--multi-key split`.

The arguments of each command, the handshake stubs and the differences
from Redis are in [docs/commands.md](docs/commands.md).

Replies are checked against Redis: one seeded random command stream
runs on a pinned Redis and on ShardcoreDB with 4 threads, and every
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
| [`crates/shardcoredb`](crates/shardcoredb) | The server: io_uring event loop and command execution |
| [`crates/resp`](crates/resp/README.md) | RESP2 request parser and reply encoder, with fuzz targets |
| [`crates/storage`](crates/storage) | Per-shard storage interface and implementations, and the data types |
| [`crates/spsc`](crates/spsc) | Bounded single-producer/single-consumer ring that connects each pair of server threads |
| [`crates/replication`](crates/replication) | Per-shard replication: the Raft member of a shard, its log format, the policy that keeps the leaders on one node, and a deterministic simulation. Used by the server only with the feature `replication` |
| [`crates/loadgen`](crates/loadgen) | Load client of the benchmark harness for [latency with a hot key](bench/README.md#latency-with-a-hot-key). Not part of the server |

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
| Replication: running three nodes, guarantees and limits | [`docs/replication.md`](docs/replication.md) |
| Architecture and component design | [`docs/architecture.md`](docs/architecture.md) |
| Limitations, in full | [`docs/limitations.md`](docs/limitations.md) |
| Benchmark results and how to read them | [`docs/benchmarks.md`](docs/benchmarks.md) |
| Building, testing and the differential test | [`docs/testing.md`](docs/testing.md) |
| What changed between versions | [`CHANGELOG.md`](CHANGELOG.md) |
| Component status and roadmap | [`docs/roadmap.md`](docs/roadmap.md) |
| Benchmark harness | [`bench/README.md`](bench/README.md) |
| Development container | [`docker/dev/README.md`](docker/dev/README.md) |
| RESP crate: testing and fuzzing | [`crates/resp/README.md`](crates/resp/README.md) |

## Limitations

ShardcoreDB is early, and it is better to know the edges before you hit
them. The ones that matter most:

- **Durability stops at the last snapshot.** Without `--snapshot-dir`
  nothing is written to disk. With it, writes made after the last
  snapshot are lost when the server stops: there is no automatic save
  and no append-only log. Only a replicated node keeps a log.
- **With replication there is less**: strings, counters and time limits
  only, no transactions, no eviction, and commands on keys of several
  shards are not atomic ([Replication](#replication)).
- **RESP2 only, and a part of the commands.** No streams, pub/sub,
  blocking commands or Lua scripting, no `SCAN` family, no time limits on
  the fields of a hash, no cluster mode.
- **Atomic commands across shards have a price**: a third message per
  thread, so that `MSET` and `MGET` of 16 keys reach 0.80 to 0.88 of the
  throughput of `--multi-key split`
  ([measured](#what-atomic-commands-across-shards-cost-2027-01-02)), and
  commands that write the same few keys run one at a time. A
  thread that is held up also holds up writers on other threads. What a
  snapshot can see of them is in
  [docs/limitations.md](docs/limitations.md#current-limitations-of-the-code-on-main).
- **Only strings are evicted.** A shard full of hashes, lists, sets and
  sorted sets refuses writes under every policy.
- **Hashes, lists, sets and sorted sets have not been measured**, neither
  their speed nor their memory per element. By its design a sorted set
  above 64 members or 1024 bytes holds every member twice and takes about
  twice the memory of a hash with the same contents. A command on many
  fields or members, such as `HGETALL` or a long `LRANGE`, runs in one
  piece, and its thread serves nobody else meanwhile.
- **Commands on collections are a part of those of Redis**: no changes in
  the middle of a list, no ranges of a sorted set by member, no commands
  on several sets or sorted sets, and no `ZREVRANGE`, `ZRANGEBYSCORE` and
  the other older names for what `ZRANGE` does.
- **A snapshot is not one instant across shards.** Each shard is saved
  exactly as it was when its thread started the snapshot, but the
  shards do not start at one common instant.
- **No authentication and no TLS.** Keep the server on a trusted
  network.
- **Linux only**, kernel 6.0 or later, and at most 256 threads. Many
  kernels have one or both of two faults that the server has a way round,
  at the price of a delay of about 100 ms when one occurs
  ([which kernels](docs/limitations.md#current-limitations-of-the-code-on-main)).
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

Requires a recent stable Rust toolchain, and a C++ compiler and
`make` (see [Building and testing](docs/testing.md)). The workspace builds
everywhere, but the server and its integration tests need Linux; on
other hosts `make check` covers only the portable parts and
`make check-linux` runs the full set in the development container.
What is tested at each layer, and how to run the differential test
against Redis, is in [docs/testing.md](docs/testing.md).

## Roadmap and stability

Nothing is stable yet: interfaces, the snapshot format and the command
set can change with every version, and a snapshot written by one version
may not be read by another. Designed but not started are, among others,
automatic snapshots, a configuration file, graceful shutdown and merging
of emptied index segments. Other directions — cluster mode, RESP3, TLS
and ACLs, tiering — are designs, not commitments, and none of them is
started. The nodes of a replicated cluster have only run together on one
machine.
[docs/roadmap.md](docs/roadmap.md) has the status of every
component and the design direction for each of these.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <http://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or
  <http://opensource.org/licenses/MIT>)

at your option.

### Contribution

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in the work by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.
