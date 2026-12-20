# Paper outline (working draft)

Status: outline only. Last updated 2026-12-20, at the end of week 0 of a 13-week plan.
**No OverkillDB server exists yet and nothing about it has been measured.** Everything below
that sounds like a result is a placeholder marked `[TBD]`. The claim-by-claim status lives in
[`claims.md`](claims.md); sources and their verification level in
[`related-work.md`](related-work.md); the raw history in [`docs/journal/`](../journal/).

## 1. Positioning: three honest options

### Option A — Experience and measurement report (recommended as the working assumption)

*"What it takes to build and fairly benchmark a thread-per-core Redis-compatible store as a
13-week side project: what the design estimates predicted, what was measured, and where it
lost."*

- Contribution type: lessons, methodology, negative results, an open harness with raw data.
  No novelty claim on the architecture.
- **Basis today:** partial but real. A benchmark harness exists (PR #1). Week 0 already
  produced methodology observations (client saturation with an even core split; Redis and
  Valkey I/O-thread settings changing results by about 2×; tail latency not reproducible on a
  laptop VM) and corrected two of the plan's own assumptions. The journal records decisions,
  dead ends and process mistakes from day one. All measurements are local and preliminary.
- What it still needs: the system itself; the same measurements on real hardware; a
  design-estimate-versus-measured comparison for each of the three axes.
- Realistic venues: a technical report / arXiv plus the planned blog series; a workshop or an
  experience/industry track. Not a main-track research paper.
- Risk: if the system ends up unremarkable, the paper rests entirely on methodology — which is
  acceptable for this option and fatal for option B.

### Option B — System paper

*"A memory-dense, fork-less-snapshot key-value store: inline TTL in slab items and per-segment
copy-on-write."*

- Contribution type: a design plus an evaluation showing it wins on memory per key and on
  snapshot cost.
- **Basis today: none.** The memory figure (~74 B/key) is a back-of-envelope estimate. The
  snapshot design is, in the coordinator's own assessment, a coarser variant of Dragonfly's
  and not known to be better. The closest prior art for the memory idea (Segcache) has not
  been read. Every component already exists elsewhere.
- What would have to become true: claims A1–A4 in `claims.md` measured and holding at 10M+
  keys on real hardware; a precise, verified statement of how the storage layout differs from
  Segcache, Dragonfly and kevy; an ablation showing which design choice buys which bytes.
- Decision point: revisit after weeks 3–4 (storage engine exit) and again after weeks 10–11
  (snapshot exit). If either misses its exit criterion, drop this option.

### Option C — Benchmarking-methodology short paper

*"Pitfalls in comparing Redis-compatible servers: client saturation, I/O-thread tuning and
what a fair per-core comparison requires."*

- Contribution type: a reproducible study of how configuration choices move published
  comparisons, using Redis, Valkey, Dragonfly (and kevy) as subjects. OverkillDB is at most
  one more data point.
- **Basis today:** thin. The observations exist (claims C1–C5) but come from single 10–15 s
  runs inside a laptop VM. None is yet separable from a virtualisation artefact.
- What it still needs: the sweeps repeated on bare-metal Linux with homogeneous cores and a
  separate client machine; Redis Cluster as the multi-core Redis configuration; a review of
  the benchmarking-methodology literature (none collected yet).
- Can be folded into option A as its methodology section rather than standing alone.

### Recommendation

Write towards **A**, keep collecting the data **C** needs (it costs little extra), and treat
**B** as an upgrade that the storage and snapshot results must earn. This is the scribe's
recommendation; the owner decides.

## 2. Draft abstract (option A; every bracket is unmeasured)

> In-memory key-value stores that scale across cores with a shared-nothing, thread-per-core
> design are no longer rare: Dragonfly and several Rust projects follow this pattern. We
> report on building one more, OverkillDB, as a 13-week side project in Rust, with a goal that
> is deliberately not raw throughput: memory per key, the cost of taking a snapshot, and
> per-core efficiency under a payment-style workload of idempotency keys and rate limits
> (short values, every key with a TTL). We built the benchmark harness before the server, and
> we record what that harness taught us before any of our own code ran: `[TBD: methodology
> findings, re-measured on real hardware]`. For each of our three goals we compare the design
> estimate with the measurement: `[TBD B/key]` against an estimated ~74 B/key; a throughput
> change of `[TBD]`% and a memory change of `[TBD]`% during a snapshot of `[TBD]` keys; and
> `[TBD]` operations per second per core against `[TBD]` for Dragonfly on the same machine. We
> report the cases where OverkillDB loses, `[TBD]`, and release the harness, raw data and a
> development journal.

## 3. Contributions (candidates; none established yet)

1. An open, one-command benchmark harness for Redis-compatible servers that reports client CPU,
   run-to-run spread and tail latency next to throughput, with all raw data.
   *Status: harness exists in PR #1; raw data not yet committed.*
2. Methodology observations on tuning incumbents fairly. *Status: preliminary, local only.*
3. A design-estimate-versus-measurement account for memory per key, snapshot cost and per-core
   throughput. *Status: estimates only.*
4. A documented list of losses and limitations. *Status: to be accumulated; the journal
   already records process mistakes and wrong assumptions.*
5. (Option B only) A storage layout with TTL inside the slab item and per-segment
   copy-on-write snapshots. *Status: unbuilt; novelty unverified.*

## 4. Design section (from `PLAN.md` section 2 — planned, not built)

To be written in the past tense only for parts that exist. Planned structure:

- 4.1 I/O: one pinned thread, one io_uring instance and one `SO_REUSEPORT` listener per core.
- 4.2 Dispatch: `shard = xxh3(key) % N`; one SPSC ring per core pair, batched; per-connection
  reply slots with sequence numbers to keep reply order.
- 4.3 Storage: directory of small Swiss-table segments that split individually; slab allocator
  with size classes; 12-byte item header (`flags`, `klen`, `vlen`, `expire_at`, `version`).
- 4.4 TTL: lazy expiry on read plus a budgeted segment sweeper; no separate expiry structure.
- 4.5 Snapshot: epoch-based, per-segment copy-on-write, written through io_uring.
- 4.6 Scope limits: no `MULTI`/`EXEC`, Lua, replication, cluster or eviction; multi-key
  commands are not atomic across shards.

For each subsection the paper must state what is borrowed (Dragonfly, Seastar, memcached slabs,
Swiss tables) and what differs — and the "differs" column must be backed by a source that has
actually been read.

## 5. Evaluation methodology

Rules already adopted (`PLAN.md` section 5 and the harness):

- Load generator on its own cores or machine; client CPU reported with every number; a run is
  flagged when the client exceeds 85% CPU.
- Same hardware, payload (16 B key, 32 B value, TTL on every write) and connection count for
  every target; one server running at a time; pinned image versions and digests recorded.
- Incumbents tuned on purpose, with the reason for each flag written down and a sweep behind
  each non-default setting.
- Report p50 / p99 / p99.9 and RSS, not only QPS; report spread between runs; publish the
  commands.

Still to be decided or built:

- Final hardware (plan: AWS c7gn, client and server on separate machines) and the number of
  repetitions needed for the tail-latency claims.
- Redis Cluster with N shards as the multi-core Redis configuration.
- kevy as a fourth target in the final benchmark (owner decision, 2026-12-20).
- How memory per key is measured (RSS delta, allocator statistics, or both) and at what scale.
- Snapshot experiment: workload, how memory including child processes is sampled.
- Whether latency is compared at each system's peak or at matched throughput.
- An external fairness review (planned for weeks 12–13).

## 6. Related work

See [`related-work.md`](related-work.md). Planned grouping: multi-threaded Redis-compatible
stores (Dragonfly, Garnet, Valkey I/O threads, Redis Cluster); Rust implementations (kevy,
KiviDB and others); memory-dense cache storage and expiry (Segcache, memcached slabs);
thread-per-core runtimes (Seastar); benchmarking methodology. Several key sources have not
been read yet and are marked as such.

## 7. Threats to validity

Known now:

- **Local numbers are not evidence.** All week-0 data comes from Docker Desktop on macOS: a
  Linux VM, heterogeneous cores, client and server on one machine, loopback networking.
- **Short runs, few repetitions.** Baselines are two 30 s runs; tuning sweeps are single
  10–15 s runs.
- **Tail latency is unmeasured in any useful sense** (spread up to ±55% between runs).
- **Incumbent tuning may be wrong.** I/O-thread settings were chosen from 2-core sweeps in a
  VM; Redis runs as a single instance, not a cluster; the Valkey result is not understood.
- **Memory metric.** RSS delta at 1M keys includes allocator slack and per-thread
  preallocation and depends on where the hash table sits in its growth cycle.
- **Workload.** One key/value size, uniform random keys, no pipelining, no skew. The
  "payment" workload is a narrative, not a trace.
- **Author bias.** The authors build one of the systems being compared; the plan's mitigation
  (external review, published harness) has not happened yet.
- **Self-reported baselines.** Every external number quoted so far is self-reported by a
  vendor or project.

To be added as the system is built: semantic coverage (only a subset of commands),
durability guarantees of the snapshot, behaviour under memory pressure (no eviction).

## 8. Open questions for the owner

1. Which positioning (A, B or C) should the notes optimise for from now on?
2. Is the target a formal venue, or a technical report accompanying the blog series?
3. Which Dragonfly number is the reference for "±20% per core": a published one, or only
   same-machine measurements?
4. What counts as "stable" for the week-0 exit criterion?
5. Is the budget for real hardware fixed at "a few hours on c7gn", and does that allow enough
   repetitions for tail-latency claims?
