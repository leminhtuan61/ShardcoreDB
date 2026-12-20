# Claims ledger

Status: living table. Last updated 2026-12-20 (end of week 0, before any server code exists).

A claim may appear in the paper only when its status is **measured**, and only in the wording
the evidence supports. Sources for every number are in the journal
([`docs/journal/`](../journal/)); this file only tracks status.

Status values:

- **not measured** — no experiment has been run. The number is a goal or an estimate.
- **preliminary** — measured once on the local machine (Docker Desktop on macOS, client and
  server in one VM, noisy). Good enough to steer work, not to publish.
- **measured** — measured on the benchmark hardware with the published harness, at least the
  planned number of runs, raw data committed.

**As of this update every claim about OverkillDB is "not measured": there is no server.**

> **Note, 2026-12-20 (implementation first).** After this table was written the owner moved every
> performance exit criterion of Weeks 0–11 into one performance round on real Linux in Weeks
> 12–13 (`PLAN.md` section 8; journal entry
> [2026-12-20 — Implementation first](../journal/2026-12-20-implementation-first.md)). Wherever
> the "Experiment in the plan" column below names Weeks 1–11 for a *performance* measurement
> (A1, A2, A3, A4, A5, B1 stability, B2, B3, B4, B9), read it as that round. Correctness items
> (B5, B6) and "RSS returns after a mass expiry" (B8) stay where they are. During
> implementation, bytes per key is checked only by a unit test computed from the layout, which
> is not a measurement of A1. Consequence: no claim can move past "not measured" before
> Weeks 12–13, except what the cross-core hop checkpoint at the end of Weeks 5–7 yields.

> **Note, 2026-12-20 (Week 0 complete).** PR #1 is merged and the data is in the repo under
> `bench/baselines/`; details in the journal entry
> [2026-12-20 — Week 0 complete](../journal/2026-12-20-week0-complete.md). This updates three
> rows below, all still **preliminary** (local, noisy):
> - **A2:** the incumbents' RSS-delta bytes/key depends on the key count. Over 1M, 4M, 9M and
>   16M keys: Redis 117–145, Valkey 116–124, Dragonfly (2 threads) 124–132 B/key; one run per
>   key count above 1M. A comparison at a single key count would be misleading.
> - **B1:** the harness is merged. Stability over 8 runs: ops/s range 3.5%–18.8%, p99.9 range
>   53%–263%. The stability criterion was deferred to the Linux round, not met; no definition of
>   "stable" was adopted.
> - **B2:** the reference is now `redis-1t` at 142,454 GET ops/s and 131,203 SET ops/s on one
>   local core (mean of 4 runs, committed).

## A. Headline claims (from `PLAN.md` section 1)

| ID | Claim (as a goal) | Evidence needed | Experiment in the plan | Status |
|---|---|---|---|---|
| A1 | Memory per key of about 65–75 B for a 16 B key, 32 B value, with TTL. The design estimate is ~74 B/key (60 B item in a 64 B slab class + ~10 B slot at load factor 0.875) — **an estimate, not a measurement**. | RSS-delta and allocator-reported bytes/key at 10M keys, same workload for every target; behaviour across table fill levels (just before and just after segment splits); slab internal fragmentation for value sizes that are not 32 B. | Weeks 3–4 (exit: ≤ 80 B/key at 10M keys); final table in weeks 12–13. | **not measured** |
| A2 | That is meaningfully less memory than Redis and Dragonfly for the same data. | The incumbents' bytes/key from the same harness, same scale. | Week 0 baseline (1M keys); weeks 12–13 (final). | Incumbent side **preliminary**: RSS delta at 1M keys is 117–118 B/key for Redis, 124 for Valkey, 132 for Dragonfly with 2 threads (115 with 3). The plan's assumption of "Redis ~120–160 B" is at or above what we measured. OverkillDB side **not measured**. |
| A3 | Fork-less snapshot: throughput drops < 10% while a snapshot of 10M keys is taken. | Throughput time series before/during/after snapshot under a write-heavy load; same for Redis `BGSAVE` and Dragonfly; snapshot duration. | Weeks 10–11. | **not measured** |
| A4 | Fork-less snapshot: RSS grows < 5% during the snapshot. | Memory time series including child processes (cgroup `memory.current`, as Dragonfly's own document does) for every target. | Weeks 10–11. | **not measured** |
| A5 | Throughput per core within ±20% of Dragonfly, non-pipelined. | Same-machine, same-harness per-core numbers at several core counts, with client CPU reported. Which Dragonfly number is the reference is undecided (see open question Q4 in the week-0 journal entry). | Weeks 5–7 (exit: ≥ 80K ops/s/core); weeks 12–13 (final). | **not measured** |
| A6 | Better p99.9 than Dragonfly on `SET NX PX`. | Tail-latency distributions at matched throughput (not at each system's own peak), enough runs to bound variance. | Weeks 8–9 (commands exist); weeks 12–13 (measurement). | **not measured**. The local machine cannot support this claim at all: p99.9 varied by up to ±55% between two identical runs. |

## B. Supporting claims (from the exit criteria in `PLAN.md` section 3)

| ID | Claim (as a goal) | Evidence needed | Experiment in the plan | Status |
|---|---|---|---|---|
| B1 | One command produces the baseline table and reruns are stable. | Harness in the repo; repeated runs with stated spread; a definition of "stable". | Week 0. | Harness: exists on the `week0-bench-harness` branch (PR #1, not merged). Stability: **preliminary** — ops/s spread between two runs ±0.2% to ±7.7%, p99.9 spread up to ±55%; "stable" is not yet defined. |
| B2 | Single-core server is at least as fast as single-threaded Redis. | `redis-1t` and OverkillDB on one core, same harness. | Weeks 1–2. | Reference side **preliminary**: `redis-1t` at about 140K GET ops/s and 128K SET ops/s on one local core (uncommitted run). OverkillDB side **not measured**. |
| B3 | Index lookup under 100 ns at 10M keys. | `criterion` microbenchmark with the machine and cache configuration stated. | Weeks 3–4. | **not measured** |
| B4 | Scaling ≥ 80% of linear up to N cores; ≥ 80K ops/s per core non-pipelined. | Core-count sweep on hardware with homogeneous cores, client on a separate machine. | Weeks 5–7; weeks 12–13. | **not measured**. Cannot be measured locally (mixed fast/slow cores, 8 vCPUs shared with the client). |
| B5 | Replies stay in order when requests hop between cores. | Randomised pipeline test with cross-shard commands against a model; number of cases run. | Weeks 5–7. | **not measured** |
| B6 | Zero semantic differences from Redis over 10M random commands (supported subset). | Differential-testing log: command mix, seed, count, mismatches found and fixed along the way. | Weeks 8–9. | **not measured** |
| B7 | TTL costs zero extra bytes per key (no expiry dictionary, no timing wheel). | A1 measured with and without TTL; expired-key reclamation latency under the sweeper's budget. | Weeks 8–9. | **not measured** (design intent only). |
| B8 | RSS returns after a mass expiry. | RSS time series through load → mass expiry → steady state. | Weeks 8–9. | **not measured** |
| B9 | Extra memory during snapshot is only a few segments. | Peak extra allocation during snapshot versus segment size and write rate. | Weeks 10–11. | **not measured** |

## C. Methodology observations (candidate findings, all local and preliminary)

These are the only things for which any data exists today. Each needs to be reproduced on real
Linux hardware before it can be stated as a finding.

| ID | Observation | Evidence so far | What would confirm or refute it | Status |
|---|---|---|---|---|
| C1 | With an even core split between server and `memtier_benchmark`, the client saturates and different servers converge to the same QPS. | One short run with a 4+4 split (client CPU 73–81%, three targets within 240–270K ops/s on the mixed test) against 2+6 runs where the targets separate. | Repeat on bare-metal Linux with a client-CPU sweep; show the convergence curve. | **preliminary** |
| C2 | Redis with `io-threads` equal to the core count barely uses the extra core; `cores + 1` fills them. On 2 cores: 124,843 ops/s at 1.11 busy cores (2 threads) versus 248,064 at 1.95 (3 threads). | One 10 s run per setting. | Longer repeated sweep on real hardware, several core counts; check against Redis documentation. | **preliminary** |
| C3 | Valkey with `io-threads` > cores collapses (75,313 ops/s at 3 threads on 2 cores versus 150,543 at 2), and at `io-threads` = cores = 2 it gains only about 6% over one thread while using a second core. | One 10 s run per setting, plus three 15 s runs. | Same as C2, plus profiling. The busy-poll explanation is a hypothesis. | **preliminary**; may be a VM artefact. |
| C4 | On this class of machine, p99.9 is not reproducible between identical runs (spread up to ±55%), while throughput is reproducible to within several percent. | Three baselines of two runs each. | Same harness on bare metal; report the spread there. | **preliminary** |
| C5 | RSS-delta bytes/key for Dragonfly depends on its thread count at 1M keys (132 with 2 threads, 115 with 3). | Two configurations, one of them a single run. | Sweep thread count and key count; compare with server-reported memory. | **preliminary** |

## D. Claims we should not make

Recorded so they do not creep into drafts.

- **"Faster than Dragonfly / Redis."** Not a goal of the plan, and the week-0 data cannot even
  rank Redis against Dragonfly (their order flips between runs).
- **"A novel architecture."** Thread-per-core, shared-nothing, io_uring, SPSC rings between
  cores and segmented hash tables all exist in Dragonfly and, per its README, in kevy. See
  [`related-work.md`](related-work.md).
- **"Half the memory of Redis."** The estimate (~74 B) against the preliminary Redis
  measurement (118 B) would be about 37% less, and neither side is a final number.
- **"Snapshot with less throughput impact than Redis."** The Aiven post that `PLAN.md` cites
  for Dragonfly's 30% dip also reports zero throughput impact for Redis on multi-core plans.
  Against Redis the defensible axes are memory during snapshot and snapshot time.
- **Any scaling or tail-latency statement from local runs.**
