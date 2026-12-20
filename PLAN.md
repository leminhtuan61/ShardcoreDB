# In-memory DB (RESP-compatible) — Plan

> Side project: in-memory KV, shared-nothing thread-per-core, written in Rust, compatible with a subset of the Redis protocol (RESP).
> Goal: one benchmark number worth showing off + a Substack series + GitHub stars.
> Assumption: off-hours work, ~10–12h/week, ~13 weeks to launch.

---

## 1. Positioning & axes to flex on

Do not try to win on raw throughput against Dragonfly/Garnet. Flex on 3 measurable, reproducible axes:

| Axis | Target | Compared with |
|---|---|---|
| Memory / key (16B key, 32B value, with TTL) | ~65–75B/key | Redis ~120–160B (estimate, must be re-measured) |
| Snapshot | throughput drop < 10%, RSS increase < 5% | Redis BGSAVE (fork), Dragonfly (Aiven measured a ~30% dip) |
| Throughput / core | ±20% of Dragonfly; better p99.9 on `SET NX PX` | Dragonfly ~60K ops/s/core non-pipelined (3.8M QPS / 64 cores) |

Workload story: **idempotency keys + rate limiting for payments**.

### Public reference points
- Dragonfly: ~3.8M QPS on c6gn.16xlarge (25× a single Redis process); pipeline 30 → 10M SET / 15M GET.
- Dragonfly on c7gn: 6.43M ops/s (2024 blog).
- Garnet (VLDB): throughput/node normalised to Redis — Dragonfly 10×, Garnet 108×.

---

## 2. Design (summary)

~70% like Dragonfly; borrows from Seastar (runtime), Memcached (slab), Swiss table (index). Unlike Garnet (shared-memory/Tsavorite).

```
client ──TCP──► [core i: io_uring loop]
                   │ RESP parse (zero-copy, batch)
                   │ shard = xxh3(key) % N
                   ├─ local  → execute on shard i
                   └─ remote → SPSC ring [i→j] (batched) → core j execute → ring [j→i] → reply slot
                 reply slots by seq/connection → flush in-order → batched send
```

### 2.1 I/O
- [ ] 1 pinned thread per core, 1 io_uring, 1 `SO_REUSEPORT` listener.
- [ ] Multishot accept/recv, provided buffer ring, batched send (1 submit per loop iteration).
- [ ] Kernel ≥ 6.0.

### 2.2 Dispatcher
- [ ] `shard = xxh3(key) % N`.
- [ ] One SPSC ring per core pair, transferred in batches; the destination core polls the ring interleaved with io_uring completions.
- [ ] **Reply ordering**: each connection has an array of reply slots numbered by seq; flush the contiguous completed prefix.

### 2.3 Storage (per shard)
- [ ] Directory → segment; each segment is a small Swiss table (1–4K slots); when full, split the segment (no whole-table rehash).
- [ ] Slot: 1B control (7-bit hash) + 8B offset into the slab.
- [ ] Item layout in the slab:
  ```
  flags u8 | klen u8 | vlen u16 | expire_at u32 | version u32 | key | value
  ```
  - `expire_at`: seconds, relative to the shard's epoch base.
    - ⚠️ Open issue (flagged 2026-12-20): `expire_at` in seconds conflicts with the `SET NX PX` workload, which sets TTLs in milliseconds. Not resolved here; the storage worker will propose the fix.
  - `version`: used by snapshot.
- [ ] Memcached-style slab size classes, a separate arena per shard, no locks; values > ~4KB are allocated separately.
- [ ] Estimate: 16B key + 32B value → 60B item → 64B class; slot ~10B at load 0.875 → **~74B/key**.

### 2.4 TTL
- [ ] Lazy expire on read.
- [ ] Sweeper scans segments gradually within a per-tick budget (e.g. 1 segment/ms).
- [ ] No expire dict / timing wheel → 0 extra bytes per key.
- [ ] Coarse clock updated on every tick of the loop.

### 2.5 Fork-less snapshot
- [ ] Start at epoch E, walk the segments sequentially.
- [ ] A write to a segment not yet serialised → serialise that segment first (per-segment COW).
- [ ] Write the file via io_uring; load it back at startup.
- [ ] Extra RAM only on the order of a few segments.

### 2.6 Out of scope for v1 (state clearly in the README)
- MULTI/EXEC, Lua, replication, cluster, eviction.
- Multi-key MGET/DEL: fan-out by shard, **not atomic cross-shard**.

---

## 3. Roadmap

> **Implementation first (owner decision, 2026-12-20).** Benchmarking is skipped during implementation (Weeks 1–11). Exit criteria in those weeks are about correctness; every performance exit criterion has been moved, unchanged, to the performance round on real Linux in Weeks 12–13. The one exception is a single performance checkpoint at the end of Weeks 5–7 (cost of cross-core hops). Each milestone still gets a quick smoke run (redis-cli plus ~10 s of memtier) only to confirm that it works; the numbers from a smoke run are not results. Also dropped during implementation: repeated baseline runs, the question of what counts as "stable" on the local machine, and the investigation of Valkey's local results.

### Week 0 — Bench harness before code
- [ ] Repo + CI (fmt, clippy, test).
- [ ] Docker: Redis, Valkey (io-threads enabled), Dragonfly.
- [ ] memtier script that pins server/client cores and outputs CSV: QPS, p50/p99/p99.9, RSS.
- [ ] Run the baseline on the local machine.
- **Exit:** 1 command produces the baseline table. ("Reruns give stable results" → moved to the performance round in Weeks 12–13.)

### Weeks 1–2 — Single-core server
- [ ] Event loop on the `io-uring` crate (no runtime).
- [ ] Zero-copy RESP parser + `cargo-fuzz`.
- [ ] `PING`, `GET`, `SET`, `DEL` (using `HashMap` for now).
- **Exit:** redis-cli & go-redis work; `cargo-fuzz` on the RESP parser passes. ("memtier on 1 core ≥ Redis single-thread" → moved to the performance round in Weeks 12–13.)
- 📝 Post 1: *Why build yet another DB* + baseline numbers. (Numbers come from the later Linux round, or are omitted.)

### Weeks 3–4 — Storage engine
- [ ] Slab allocator + size classes.
- [ ] Segment Swiss table + split.
- [ ] Gather `unsafe` into 1 module; Miri; proptest against a `HashMap` model.
- [ ] Bytes per key as a unit test computed from the real slab + index layout, at several key counts (not a server benchmark).
- **Exit:** Miri and proptest against the model pass; ≤ 80B/key (16B/32B) in the unit test at several key counts. (The `criterion` microbench at 10M keys, "lookup < 100ns" and the measured "≤ 80B/key at 10M keys" → moved to the performance round in Weeks 12–13.)
- 📝 Post 2: *74 bytes per key: slab + segment*. (Measured numbers come from the later Linux round, or are omitted.)

### Weeks 5–7 — Multi-core shared-nothing (the hardest phase, with 1 week of buffer)
- [ ] N pinned threads + `SO_REUSEPORT`.
- [ ] SPSC rings between cores, batching hops.
- [ ] Reply slots by seq, in-order flush.
- [ ] MGET / multi-key DEL fan-out + gather.
- [ ] Ordering test: random pipelines containing cross-shard commands, compared against a model.
- [ ] **Performance checkpoint (the only one during implementation):** at the end of this phase, measure the cost of cross-core hops over the SPSC rings, preferably on real Linux. It is the biggest design risk, and finding it late would force a rewrite.
- **Exit:** the reply-ordering tests pass; the cross-core hop checkpoint has been measured. ("Scaling ≥ 80% of linear up to N cores; ≥ 80K ops/s/core non-pipelined" → moved to the performance round in Weeks 12–13.)
- 📝 Post 3: *Keeping reply order when requests hop between cores*. (Numbers come from the later Linux round, or are omitted.)

### Weeks 8–9 — TTL + payment commands
- [ ] `SETEX`, `SET NX PX`, `EXPIRE`, `TTL`, `INCR`, `INCRBY`.
- [ ] Coarse clock, lazy expire, sweeper.
- [ ] **Differential testing**: the same random command sequence run on Redis and on this DB, comparing every reply.
- **Exit:** 0 mismatches after 10M commands; RSS drops back after a mass expire.

### Weeks 10–11 — Fork-less snapshot
- [ ] Versioned segments, per-segment COW.
- [ ] Write/read the snapshot via io_uring.
- **Exit:** snapshot write/read round-trip is correct. ("Snapshot of 10M keys: throughput drop < 10%, RSS increase < 5%" and the side-by-side measurement of Redis BGSAVE and Dragonfly → moved to the performance round in Weeks 12–13.)
- 📝 Post 4: *Fork-less snapshot*. (Numbers come from the later Linux round, or are omitted.)

### Weeks 12–13 — Benchmark & launch

**Performance round (one focused round on real Linux, before the benchmark write-up).** Everything below was moved here from earlier weeks on 2026-12-20; the targets are unchanged.
- [ ] From Week 0: reruns of the baseline give stable results.
- [ ] From Weeks 1–2: memtier on 1 core ≥ Redis single-thread.
- [ ] From Weeks 3–4: `criterion` microbench: lookup/insert ns at 10M keys; ≤ 80B/key at 10M keys (16B/32B); lookup < 100ns.
- [ ] From Weeks 5–7: scaling ≥ 80% of linear up to N cores; ≥ 80K ops/s/core non-pipelined.
- [ ] From Weeks 10–11: measure Redis BGSAVE (fork spike) and Dragonfly alongside; snapshot of 10M keys: throughput drop < 10%, RSS increase < 5%.

**Benchmark & launch.**
- [ ] AWS c7gn for a few hours, client and server on separate machines.
- [ ] Targets of the final benchmark: Redis, Valkey, Dragonfly, kevy (kevy only in the final benchmark; the Week 0 baseline is still Redis/Valkey/Dragonfly).
- [ ] Ask someone to review fairness: Redis Cluster with N shards, Valkey io-threads, Dragonfly and kevy tuned properly (kevy must be tuned as carefully as the other competitors).
- [ ] Publish the harness + raw CSV + p50/p99/p99.9, not just QPS.
- [ ] README: limitations + cases where it loses.
- [ ] Post to HN, r/rust, X, the Vietnamese dev community.
- 📝 Post 5: *Benchmark results*.

---

## 4. Stack

| Job | Choice |
|---|---|
| I/O | `io-uring` crate |
| Core pinning | `core_affinity` |
| Hash | `xxhash-rust` (xxh3) |
| Index | hand-written segment Swiss table (with `hashbrown` raw table as reference) |
| Allocator (outside the slab) | `mimalloc` |
| Test | `proptest`, Miri, `cargo-fuzz` |
| Bench | `criterion` (micro), `memtier_benchmark` (macro) |

---

## 5. Benchmark principles

- The memtier client always runs on its own cores/machine; check that client CPU is not saturated.
- Same hardware, same payload, same number of connections.
- Tune the incumbents properly (the lesson of Redis hitting back at Dragonfly with a multi-shard Redis Cluster).
- Publish p50/p99/p99.9 and RSS as well, with the commands so others can rerun them.

---

## 6. Risks

| Risk | Mitigation |
|---|---|
| Reply-ordering bugs in multi-core | 1 week of buffer; random pipeline tests against a model |
| Semantic bugs versus Redis | Differential testing |
| memtier becomes the bottleneck | Separate machines, watch client CPU |
| `unsafe` causes memory errors | Isolate in a module, Miri + fuzz |
| Scope creep (cluster, Lua) | Only after launch |

---

## 7. Sources

- Dragonfly README & benchmark: https://github.com/dragonflydb/dragonfly
- Dragonfly on c7gn (6.43M ops/s): https://www.dragonflydb.io/blog/2024-new-year-new-number
- Garnet paper (VLDB): https://www.vldb.org/pvldb/vol19/p224-chandramouli.pdf
- Aiven: Dragonfly vs Redis (snapshot dip): https://aiven.io/blog/aiven-for-dragonfly-vs-aiven-for-caching-benchmarking
- Redis' reply to Dragonfly: https://redis.io/blog/redis-architecture-13-years-later/
- kevy (only the README on docs.rs has been read; code not read, nothing measured): https://docs.rs/crate/kevy/6.0.0

---

## 8. Changes from the original

- 2026-12-20: added kevy to the competitors of the final benchmark (Weeks 12–13) and to section 7. The Week 0 baseline and the numeric targets in section 1 are unchanged.
- 2026-12-20: translated the whole plan from Vietnamese into English (owner's rule: every file in the repo is in English). Translation only: no number, target, exit criterion, scope item, ordering or checkbox state was changed.
- 2026-12-20: implementation first. Benchmarking is skipped during implementation: the performance exit criteria of Week 0 (stable reruns), Weeks 1–2, 3–4, 5–7 and 10–11 moved, unchanged, to a performance round on real Linux in Weeks 12–13; nothing was deleted. Exit criteria during implementation are correctness plus a bytes-per-key unit test; one performance checkpoint is kept at the end of Weeks 5–7 (cost of cross-core hops); each milestone keeps a smoke run whose numbers are not results. Posts 1–4 take their numbers from the later Linux round or omit them. Also flagged in section 2.3: `expire_at` in seconds conflicts with `SET NX PX`.
