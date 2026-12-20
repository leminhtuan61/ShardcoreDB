# 2026-12-20 — Week 0 complete; implementation starts

Follow-up to the [Week 0 entry](2026-12-20-week0.md) and the
[implementation-first entry](2026-12-20-implementation-first.md). It records the final state of
Week 0 now that the harness and its data are in the repo, and the start of implementation.
Source labels follow the
[conventions](README.md#source-confidence-levels-shared-by-the-journal-and-docspaper).

> **Warning for every number in this entry.** Same as for Week 0: Docker Desktop on a macOS
> laptop (Apple M1 Pro), a Linux VM, client and server on one machine. Relative and noisy.
> These are the final *local* Week 0 numbers; they are **not reference numbers** and will be
> replaced by the performance round on real Linux (Weeks 12–13). There is still no measurement
> of OverkillDB: no server exists yet.

All paths below that start with `baselines/` are short for
`bench/baselines/2026-12-20-m1pro-docker-desktop/`.

## 1. Context & goals

- Week 0 exit in the plan, as amended on 2026-12-20: "1 command produces the baseline table."
  The second half of the original exit ("reruns give stable results") was moved to the
  performance round in Weeks 12–13 by the implementation-first decision.
- State before this entry: harness in PR #1 (open), numbers quoted in the Week 0 entry taken
  from local files that were not committed.

## 2. What was done

| Time (UTC+7) | What | Source |
|---|---|---|
| after 21:19 | Fourth invocation of the baseline (`baseline-d`, 2 runs, with `redis-1t`); memory-per-key runs at 4M, 9M and 16M keys. | in repo (`baselines/baseline-d/`, `baselines/experiments/mem-*/`) |
| — | Commit `a52879a`: `redis-1t` target, load-only mode, combined reports, mean-latency column replaced by `max_ms`. | in repo (PR #1) |
| — | Commit `1aa99dd`: the local baseline and the CSVs behind it published under `bench/baselines/`. | in repo (PR #1) |
| — | Commit `03f1fe4`: READMEs rewritten in English with the baseline, its noise and open questions. | in repo (PR #1) |
| 22:03:46 | PR #1 "Week 0: benchmark harness and local baseline" merged by the owner (2026-12-20T15:03:46Z, merge commit `1e380d2`). | in repo (PR #1) |
| 22:04:14 | PR #4 (implementation first) merged (2026-12-20T15:04:14Z, merge commit `79245aa`). | in repo (PR #4) |
| right after the merge | Three workers started in parallel, each in its own worktree off `main` (section 3, D17). | report (coordinator) |

Times of the three PR #1 commits were not looked up; their order is as listed.

## 3. Decisions

| # | Decision | Rejected alternative | Reason | Who / source |
|---|---|---|---|---|
| D16 | Week 0 is closed on the amended exit: one command (`make baseline`) produces the baseline table. No threshold for "stable" is adopted; the question is dropped. | Adopting the Week 0 worker's proposed thresholds (local: ops/s within ±10% of the median and p50 within ±5% over at least 4 runs; dedicated Linux: ops/s within ±3% and p99.9 within ±15% over at least 5 runs — proposed in `bench/README.md`, not adopted). | A consequence of the implementation-first decision (D14): performance, including stability of reruns, is judged in the Linux round. | Owner; report (coordinator) |
| D17 | Start implementation with three workers in parallel, each in its own worktree off `main`, with path ownership split so they do not edit the same files. None of them edits `PLAN.md` or `docs/`. | Sequential work as in the plan's week order (see D11 in the Week 0 entry). | No further reason recorded beyond D11. | Owner; report (coordinator) |
| D18 | The single-core server is developed in a Linux container on Docker Desktop. | Waiting for a real Linux machine. | io_uring works in containers on this machine (section 5.5). Performance is not judged there (D14). | report (coordinator, Week 0 worker's recommendation) |

The three work streams of D17 (report; no code for any of them is in the repo at the time of
writing — `crates/` on `main` contains only the empty `overkilldb` crate):

| Stream | Path | Scope as assigned |
|---|---|---|
| Storage engine | `crates/storage` | First a small PR for the per-shard API, then the slab allocator + segmented Swiss table; also a proposal to fix the seconds-versus-milliseconds TTL contradiction (D15). |
| Single-core server | `crates/overkilldb` | io_uring event loop; `PING`/`GET`/`SET`/`DEL` on a temporary `HashMap`. |
| RESP parser | `crates/resp` | Parser with `cargo-fuzz`. |

The implementation-first decision (D14) still applies to all three: exit criteria are
correctness; performance is measured later on real Linux.

## 4. Measurements

### 4.1 Environment and command

Unchanged from the Week 0 entry (section 4.1), now checkable in repo: every run directory under
`baselines/` has an `env.txt` (kernel `6.4.16-linuxkit`, Docker 24.0.6, 8 vCPUs, image digests,
workload parameters).

```sh
make baseline          # = ./bench/run.sh; 2 runs of 4 targets
```

| Target | Server cpuset | Thread setting |
|---|---|---|
| `redis-1t` (Redis 8.12.2, stock) | 0 | io-threads 1 |
| `redis` (Redis 8.12.2, tuned) | 0-1 | io-threads 3 |
| `valkey` (Valkey 9.2.2) | 0-1 | io-threads 2 |
| `dragonfly` (v2.2.1) | 0-1 | 2 proactor threads |
| memtier 2.6.2 | 2-7 | 6 threads × 25 = 150 connections, pipeline 1 |

Source: `baselines/baseline-c/env.txt`, `baselines/combined-c-d.md`. The command was invoked 4
times (`baseline-a` to `-d`): 8 runs per target, 4 for `redis-1t`, which exists only in `-c`
and `-d`. The Week 0 worker reports about 14 minutes per invocation (report; not checked).

### 4.2 Final local baseline — mean of 4 runs (`baseline-c` + `baseline-d`)

Source: `baselines/combined-c-d.md` (in repo). 16B key, 32B value, 1,000,000 keys with TTL,
30 s per test. "Range" = (max − min) / mean over the 4 runs.

| Test | Target | ops/s | ops/s range | p50 ms | p99 ms | p99.9 ms | p99.9 range | RSS MB | client CPU |
|---|---|---|---|---|---|---|---|---|---|
| get | redis-1t | 142,454 | 3.5% | 1.005 | 2.089 | 5.335 | 84.6% | 136 | 30% |
| get | redis | 239,493 | 5.5% | 0.571 | 1.499 | 4.055 | 39.5% | 137 | 51% |
| get | valkey | 147,280 | 2.6% | 0.981 | 1.829 | 5.663 | 48.6% | 129 | 28% |
| get | dragonfly | 232,748 | 10.0% | 0.601 | 1.735 | 5.395 | 87.5% | 140 | 53% |
| set | redis-1t | 131,203 | 7.7% | 1.067 | 2.423 | 9.647 | 125.7% | 136 | 28% |
| set | redis | 205,570 | 9.0% | 0.633 | 1.927 | 6.931 | 99.5% | 137 | 46% |
| set | valkey | 146,206 | 4.4% | 0.993 | 1.849 | 5.479 | 49.6% | 129 | 28% |
| set | dragonfly | 214,175 | 4.6% | 0.643 | 2.009 | 6.967 | 42.3% | 140 | 50% |
| mixed 1:10 | redis-1t | 140,316 | 8.9% | 1.009 | 2.243 | 6.539 | 127.5% | 136 | 29% |
| mixed 1:10 | redis | 229,740 | 5.5% | 0.583 | 1.693 | 5.759 | 49.5% | 137 | 50% |
| mixed 1:10 | valkey | 146,644 | 4.6% | 0.979 | 2.027 | 5.871 | 69.8% | 129 | 28% |
| mixed 1:10 | dragonfly | 222,093 | 14.4% | 0.621 | 2.005 | 7.095 | 120.0% | 140 | 49% |

Client CPU never exceeded 53%, below the harness' 85% warning threshold.

This table **supersedes** the preliminary tables 4.3 and 4.7 of the Week 0 entry. The
`baseline-c` numbers quoted there match the committed `baselines/baseline-c/summary.md`
(spot-checked: `redis-1t` GET 140,418 ops/s in `-c` alone, 142,454 over `-c` + `-d`).

### 4.3 Spread across all 8 runs of the same configuration

Source: `baselines/combined-a-b-c-d.md` for ops/s and p99.9; p50 and p99 ranges are the
scribe's own calculation from the four `results.csv` files and agree with `bench/README.md`.
(max − min) / mean, per target and test:

| Metric | Smallest | Largest |
|---|---|---|
| ops/s | 3.5% (`redis-1t` get, 4 runs) | 18.8% (valkey set) |
| p50 | 1.6% | 6.6% |
| p99 | 7.7% | 153.3% |
| p99.9 | 53.5% | 263.4% (valkey get) |

Redis versus Dragonfly, run by run (own calculation from the four `results.csv` files): on
`get` Redis is ahead in 6 of 8 runs; on `set` Dragonfly is ahead in 7 of 8; on `mixed` Redis
is ahead in 5 of 8. No ranking between the two can be drawn from this data.

The cause of the noise given in `bench/README.md` — vCPUs floating over 6 performance and 2
efficiency cores, client and server sharing the machine — is the worker's explanation and was
not tested by an experiment.

### 4.4 Memory per key of the incumbents

Source: `baselines/combined-c-d.md` (1M keys) and `baselines/experiments/mem-{4000000,9000000,16000000}/summary.md`.
Bytes per key = (RSS after load − RSS empty) / keys; 16B key, 32B value, TTL on every key.
**One run per key count above 1M.**

| Keys | Redis (io-threads 3) | Valkey (io-threads 2) | Dragonfly (2 threads) |
|---|---|---|---|
| 1,000,000 | 118 | 124 | 132 |
| 4,000,000 | 117 | 124 | 132 |
| 9,000,000 | 145 | 116 | 124 |
| 16,000,000 | 117 | 124 | 131 |

- The figure does not shrink with scale (same at 1M, 4M and 16M), so fixed per-thread costs
  are not what the 1M figure measures. This answers the worry raised in section 5.6 of the
  Week 0 entry.
- It does depend on the key count: at 9M keys Redis is at 145 B/key while Valkey and Dragonfly
  are lower. `bench/README.md` attributes this to tables that grow in power-of-two steps but
  says the growth policies were not inspected — an observation, not an explanation.
- Ranges over these four points: Redis 117–145, Valkey 116–124, Dragonfly 124–132 B/key.
- Limits: RSS-based, right after a sequential load, no deletes or expirations, so no
  fragmentation; Dragonfly with 2 threads only.

Consequence for the plan's memory target (the scribe's arithmetic on an **estimate**): against
~74 B/key (estimated, not measured), the measured incumbents sit between 116 and 145 B/key
depending on key count, so the size of any saving depends on where the comparison is made. A
comparison at a single key count would be easy to cherry-pick; the paper should show a sweep.

### 4.5 Tuning sweeps

Unchanged from sections 4.5 and 4.6 of the Week 0 entry; the files are now in repo under
`baselines/experiments/` (`exp-iot-1` … `-4`, `exp-vk-2c-iot2`, `exp-3c`, `exp-vk-3c-iot2`,
`exp-split-2-6`, `smoke`). Per `bench/baselines/README.md`, the older CSVs were regenerated
from their raw data with the current `report.py` so that all share one schema.

## 5. Surprises, dead ends, mistakes

### 5.1 Stability: not met in any strict sense, and no longer a gate

The Week 0 worker's own conclusion is that the baseline is not stable in any strict sense
(section 4.3). Its proposed thresholds would pass `baseline-c` + `-d` and fail `baseline-a` +
`-b` on Valkey only — a rule fitted after seeing the data, which the worker presented as a
proposal for the owner. The owner did not adopt it; the question was dropped (D16). For the
paper: Week 0 was closed with its original stability criterion **unmet and deferred**, not met.

### 5.2 Valkey about 40% below Redis on 2 cores — cause not found

What is established (in repo unless marked):

- Single-threaded, Valkey and Redis are level: Valkey 142,521 ops/s (`exp-iot-1`), Redis
  136,746 (`exp-iot-1`) and 142,454 (`redis-1t`, `combined-c-d.md`, a different test). So it is
  not the engine or the version.
- memtier is at 28% CPU in the Valkey rows, so the client is not the limit.
- With io-threads 2 Valkey reaches 143–151K ops/s using ~1.98 cores, and still 144,104 when
  given a third, idle core (`exp-vk-3c-iot2`).
- With io-threads 3 on 3 cores it reaches 225,648 ops/s (Redis 266,187 and Dragonfly 292,781
  in that run, `exp-3c`); io-threads 3 on 2 cores collapses to 75,313 (`exp-iot-3`).
- The worker reports that Valkey's I/O thread is active and handles all reads and writes
  (report; the evidence would be `baselines/experiments/exp-vk-2c-iot2/valkey-info_end.txt`,
  which the scribe has not analysed).

Why the first I/O thread adds no throughput, and whether the VM contributes, is unknown. The
gap should be treated as specific to a 2-core server in this VM. The investigation is dropped
during implementation (D14). The earlier "busy-poll" explanation remains a hypothesis.

### 5.3 Mean latency: resolved

Already recorded in the Week 0 entry (section 5.7): memtier occasionally records a sample
pinned at its histogram ceiling (603,979.775 ms). The combined summaries list the affected
runs under "warnings" (for example `redis/get`: 3 of 8 runs). Whether memtier or the VM clock
is at fault is unknown.

### 5.4 Two small mismatches between `bench/README.md` and the committed data

Found by the scribe while checking the report against the CSVs; neither changes a conclusion.

- `bench/README.md` says Redis and Dragonfly are "4 each" on `mixed`. The eight `mixed` rows in
  `baselines/baseline-{a,b,c,d}/results.csv` give Redis ahead in 5 runs and Dragonfly in 3.
- `bench/README.md` gives Dragonfly 132 B/key at 16M keys;
  `baselines/experiments/mem-16000000/summary.md` gives 131 (and the README's own last bullet
  quotes 131 from the server's accounting).

The scribe does not own `bench/` and has not changed it; this is recorded for whoever does.
Also not reproduced exactly: the "17 of 157 runs" count for the ceiling sample. Counting rows
with `max_ms` above 600,000 in every committed `results.csv` gives 19 of 166, but those rows
include load steps and the committed set may differ from what the worker counted.

### 5.5 io_uring on the development machine

- The VM kernel is `6.4.16-linuxkit`, and io_uring works inside containers here: Dragonfly's
  log shows it creating rings (Week 0 entry, section 4.1). This partly answers Q8 of the Week 0
  entry for the current Docker version.
- The worker notes that newer Docker versions block io_uring in the default seccomp profile,
  so an upgrade would need `--security-opt seccomp=unconfined`. **Not verified** by the worker
  or the scribe.

### 5.6 The plan's Week 0 checkboxes are still unticked

`PLAN.md` was off limits for the harness branch, so the Week 0 items remain `- [ ]` on `main`
although the work is merged. Not changed here either: this PR only touches `docs/`.

## 6. Open questions and unverified hypotheses

- **Dropped, not answered:** what "stable" means (Q1 of the Week 0 entry); why Valkey's first
  I/O thread adds nothing (Q2); which physical cores the VM's vCPUs map to (Q6).
- **Still open for the Linux round:** whether the ceiling latency sample is a memtier bug or a
  VM clock artifact; whether the Valkey gap exists on real hardware; whether the Valkey row can
  be published at all before that is known.
- **Not built yet** (from the Week 0 worker's list; in `bench/README.md` or report): the
  harness has never run on bare-metal Linux; Redis Cluster with N shards and client/server on
  separate machines are not implemented; there is no `SET NX PX` test and no pipelined test —
  although `SET NX PX` is the plan's headline workload.
- **Why does Redis need 145 B/key at 9M keys?** Hypothesis only (power-of-two table growth).
- **Parallel work:** three streams now develop against interfaces that do not exist yet (the
  storage API PR comes first). Whether the split holds without rework is to be seen; worth
  recording honestly either way.

## 7. Gaps in the evidence

- **Closed:** the Week 0 entry's main gap. `results.csv`, `summary.md` and `env.txt` for every
  run it quoted are now in repo under `bench/baselines/`. Per-step raw files (`memtier.json`,
  logs, `/proc` snapshots) are not committed, by design (`bench/baselines/README.md`).
- The start of the three workers, their scope and the path split are known only from the
  coordinator's message; nothing is in the repo yet.
- D16 and D18 are recorded from the coordinator's message; the owner's wording was not seen.
- Tuning sweeps and the 4M/9M/16M memory points are single short runs.
- No measurement on real Linux or real hardware; no measurement of OverkillDB.
