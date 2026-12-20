# Related work — working notes

Status: notes, not prose for the paper. Last updated 2026-12-20.

Every entry says **how far it has been verified**. Levels:

| Level | Meaning |
|---|---|
| **Read (primary)** | The scribe opened the primary document on the date given and saw the statement or number there. |
| **Read (README only)** | Only a README / landing page was read. No code, no paper. |
| **Not read** | Carried over from `PLAN.md` or the coordinator's notes. Nobody on the writing side has opened the source. Do not cite until read. |
| **Self-reported** | The number comes from the system's own authors or vendor and has not been independently reproduced. Orthogonal to the levels above. |

Nothing in this file has been measured by us. No project's source code has been read.

---

## 1. Systems we compare against

### Dragonfly (C++)

- Sources: [README](https://github.com/dragonflydb/dragonfly),
  [`docs/dashtable.md`](https://github.com/dragonflydb/dragonfly/blob/main/docs/dashtable.md),
  [2024 blog post](https://www.dragonflydb.io/blog/2024-new-year-new-number).
- Verification: **Read (primary)** on 2026-12-20 — README and `docs/dashtable.md` as raw files
  from the `main` branch, and the 2024 blog post. All numbers **self-reported**.
- What the README says:
  - On c6gn.16xlarge, "a 25X increase in throughput compared to a single Redis process,
    crossing 3.8M QPS". With `--pipeline=30`: 10M QPS for SET and 15M QPS for GET.
  - The client (`memtier_benchmark`) ran on a separate c6gn.16xlarge; value size 256 B (`-d 256`).
  - On m5.large (the small-instance comparison): Redis 159K SET / 194K GET QPS versus Dragonfly
    173K / 191K — i.e. roughly equal at low core counts.
  - Snapshot memory: about 5 GB loaded with `debug populate 5000000 key 1024`, update traffic,
    then `bgsave`. Dragonfly "did not show any visible increase in memory use during the
    snapshot phase"; "at peak, Redis memory use increased to almost 3X that of Dragonfly".
- What `docs/dashtable.md` says:
  - Each segment has 56 regular buckets and 4 stash buckets, 14 slots per bucket: 840 records
    per segment. A full segment splits; only two segments are touched by a split.
  - Table overhead is stated as 6–16 bytes per item, against 16–32 bytes for the Redis
    dictionary (their analysis, dated May 2022, against Redis 6).
  - **TTL uses a second table**: "Another instance of Dashtable holds an optional expiry
    information, for keys that have TTL expiry on them."
  - Expiry is passive plus gradual background scanning; a segment is scanned for expired items
    before it is split.
  - 20M-key populate on the author's home machine: 1 GB (Dragonfly) versus 1.73 GB (Redis 6).
- What the 2024 blog post says: 6,432,982 ops/s with 64 threads on c7gn.16xlarge, taking "the
  maximum ops/sec value with a P99.9 latency of less than 10ms"; 302,603 ops/s with 1 thread;
  client on a second c7gn.16xlarge; 10 million keys preloaded.
- **Not verified by the scribe**: that the fork-less snapshot is implemented with per-bucket
  versions (coordinator's note; the passages read describe the snapshot's behaviour, not its
  mechanism).
- Relevance: the closest design to ours. `PLAN.md` describes OverkillDB as "about 70% like
  Dragonfly". The per-core figure in `PLAN.md` (~60K ops/s/core) is derived from 3.8M / 64; the
  2024 post implies about 100K ops/s/core at 64 threads (6,432,982 / 64, our arithmetic) and
  about 303K ops/s on one thread. Different hardware and payload from ours — reference points
  only, not targets.

### Redis

- Source: [Redis' reply to Dragonfly](https://redis.io/blog/redis-architecture-13-years-later/).
- Verification: **Read (primary)** on 2026-12-20. **Self-reported** (vendor reply).
- What it says: a 40-shard Redis 7.0 Cluster on the same c6gn.16xlarge reached 4.43M ops/s on
  GET at pipeline 1, against 3.8M that they reproduced for Dragonfly (Dragonfly had claimed
  4M); at pipeline 30, 22.9M against 15.9M reproduced. The cluster used 40 of 64 vCPUs; adding
  shards reduced performance and they were "still investigating".
- Relevance: the fairness lesson in `PLAN.md` section 5. A comparison against a single Redis
  process is not a comparison against Redis' multi-core configuration. Our week-0 baseline
  does not include Redis Cluster (deferred to weeks 12–13) and says so.

### Valkey

- Sources read: none. Only the image `valkey/valkey:9.2.2` was run in our harness.
- Verification: **Not read**. The harness comment says I/O threading was reworked in Valkey 8.0
  and the bench README says its I/O threads busy-poll; both are the week-0 worker's statements
  and have not been checked against Valkey documentation.
- Relevance: the baseline target with the least understood behaviour on our machine (see the
  week-0 journal entry, section 5.4).

### Garnet (Microsoft Research)

- Source: [VLDB paper](https://www.vldb.org/pvldb/vol19/p224-chandramouli.pdf).
- Verification: **Not read**. The PDF downloads, but the scribe could not extract its text and
  has not read it. `PLAN.md` quotes "throughput per node normalised to Redis: Dragonfly 10×,
  Garnet 108×" — unverified here. **Self-reported** by the paper's authors.
- Relevance: the shared-memory design point (Tsavorite) that `PLAN.md` explicitly does not
  follow. Must be read before any claim about shared-nothing versus shared-memory is written.

### kevy (Rust)

- Sources: [crate page / README on docs.rs](https://docs.rs/crate/kevy/6.0.0);
  `kevy-store` source on docs.rs (coordinator's link, not opened by the scribe).
- Verification: **Read (README only)** on 2026-12-20.
- What the README says: "A thread-per-core, shared-nothing engine"; on Linux the reactor
  prefers io_uring (kernel ≥ 5.19) and falls back to epoll; speaks RESP2; AOF + RDB snapshot
  persistence; eviction policies; transactions; five data types plus streams. It also notes
  that Docker's default seccomp profile blocks `io_uring_setup`.
- **Not verified by the scribe** (coordinator's notes from a quick search): one SPSC ring per
  core pair; a hand-written Swiss table; expiry stored next to the value; snapshot mechanism
  unknown.
- Relevance: the closest Rust project to our runtime design, and broader in features. The
  owner decided on 2026-12-20 to add it to the final benchmark (PR #2). No claim about its
  performance or storage design can be made yet.

---

## 2. Other Rust Redis-compatible servers

| Project | Source | Verification | What the source says | Notes |
|---|---|---|---|---|
| KiviDB | [repository / wiki](https://github.com/kividbio/kividb/wiki) | **Read (README only)** 2026-12-20; **self-reported** | "On 32 cores of AWS bare metal, KiviDB 1.3.0 serves 21.5 million pipelined GETs per second: 9× Redis 8.10 and 2.4× Dragonfly, ahead of Garnet, at 0.36 ms p99." Sharded in-memory design; snapshots and optional append-only file. | The coordinator's notes recorded "21M GET/s, ~2.3× Dragonfly"; the page read on 2026-12-20 says 21.5M and 2.4×. The page itself mentions measurements where KiviDB is behind (Azure VMs); not read. |
| Redistill | [dev.to post](https://dev.to/shaikhshahid/redistill-high-performance-redis-compatible-key-value-database-5ga) | **Read (blog post only)** 2026-12-20; **self-reported**, second-hand (the post is not by an identified maintainer) | 9.07M ops/s versus Dragonfly 5.43M and Redis 2.03M: pipeline 30, 256 B values, 1:1 SET:GET, 8 client threads, 160 connections, 64-core machine. | Pipelined; not comparable with non-pipelined numbers. |
| roster | [repository](https://github.com/miaxos/roster) | **Not read** | — | Coordinator's label: experimental. |
| ignix | [docs.rs](https://docs.rs/crate/ignix/latest) | **Not read** | — | Coordinator's label: experimental. |
| mkii | [repository](https://github.com/nemosupremo/mkii) | **Not read** | — | Coordinator's label: experimental. |

Take-away to keep honest: "a thread-per-core Redis-compatible server in Rust" already exists
several times over, and at least two projects publish pipelined throughput well above
Dragonfly's. Raw throughput is not an available contribution.

---

## 3. Storage and expiry

### Pelikan Segcache (NSDI '21)

- Sources: [paper PDF](https://www.pdl.cmu.edu/ftp/Storage/NSDI21_segcache.pdf),
  [project page](https://pelikan.io/2021/segcache.html).
- Verification: **Not read**. The PDF could not be downloaded on 2026-12-20 and the project
  page returned no readable text to the scribe's fetch.
- Second-hand: Dragonfly's `docs/dashtable.md` (read) cites this work and says the Twitter team
  states "their memory footprint could be reduced by as much as by 60% by employing better
  expiry methodology".
- Coordinator's notes (unverified): very low per-object metadata; TTL handled without an
  auxiliary structure; memcached protocol.
- Relevance: probably the strongest prior art for our "TTL inside the item, zero extra bytes
  per key" idea. **Must be read before the memory claim is framed as novel.**

### Memcached slab allocation, Swiss tables, Seastar

- Named in `PLAN.md` section 2 as the things the design borrows (slab size classes, the index,
  the runtime model). No source has been collected or read for any of them yet.
- To do: pick the primary reference for each (memcached documentation, the Abseil Swiss table
  design notes, the Seastar papers/docs) and record it here with a verification level.

---

## 4. Third-party benchmarks

### Aiven: Dragonfly versus Redis (Aiven for Caching)

- Source: [blog post](https://aiven.io/blog/aiven-for-dragonfly-vs-aiven-for-caching-benchmarking).
- Verification: **Read (primary)** on 2026-12-20. Vendor benchmark of two of its own managed
  products; the text read gives conclusions without raw data.
- What it says:
  - Snapshotting: "While Dragonfly boasts twice the speed for snapshotting, it faces a
    trade-off with a 30% throughput dip during the process. Conversely, Redis prioritizes
    consistency. In a multi-core plan, Redis maintains zero performance impact but with slower
    snapshot times."
  - Setup: `memtier_benchmark` with TLS, `--data-size 256`, `--ratio=1:1`, 120 s, database
    preloaded to half of available memory, plans with 8 / 16 / 32 CPUs.
  - Dragonfly: about 7× throughput and 25% less memory across their tests.
- Relevance — **this changes how the snapshot claim must be framed.** `PLAN.md` uses the 30%
  dip as the number to beat. The same source says Redis showed *zero* throughput impact during
  snapshot on a multi-core plan. So "throughput drop < 10% during snapshot" can at best be a
  claim against Dragonfly's reported dip; against Redis the comparison axis is memory during
  the snapshot (Dragonfly's README: Redis at almost 3× Dragonfly's memory at peak) and snapshot
  duration, not throughput. The workload (256 B values, TLS, 1:1) also differs from ours.

---

## 5. Reading list before any draft

1. Segcache paper — per-object metadata size and how TTL is represented.
2. Garnet paper — methodology section and what "108×" is normalised against.
3. Dragonfly snapshot documentation/source — the versioning mechanism, to state precisely how
   per-segment copy-on-write differs.
4. kevy — storage layout, expiry representation and snapshot mechanism (source, not README).
5. Valkey I/O threading documentation — to explain or correct our week-0 observation.
6. Benchmarking-methodology literature (fair comparison, coordinated omission, reporting
   variance) — nothing collected yet.
