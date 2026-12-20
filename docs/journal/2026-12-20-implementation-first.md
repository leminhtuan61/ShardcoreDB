# 2026-12-20 — Plan change: implementation first, benchmarking later

A short entry for one decision taken on 2026-12-20, after the
[Week 0 entry](2026-12-20-week0.md) was written. It contains **no new measurements**. Source
labels follow the [conventions](README.md#source-confidence-levels-shared-by-the-journal-and-docspaper).

## 1. Context & goals

- At the end of Week 0 work, the harness existed and three local baseline runs had been made,
  all on Docker Desktop on macOS. The Week 0 entry records what those runs could and could not
  show: throughput reproducible to within several percent, p99.9 not reproducible, an
  unexplained Valkey result, and no agreed meaning of "stable" (its open questions Q1 and Q2).
- The plan at that point carried a performance exit criterion in almost every phase (Weeks
  1–2, 3–4, 5–7, 10–11), each of which would have needed benchmarking on that same local
  setup.
- There is still no server code. Nothing about OverkillDB has been measured.

## 2. What was done

| Time | What | Source |
|---|---|---|
| 2026-12-20 (evening, exact time not recorded) | The owner decided to skip benchmarking during implementation and focus on building. | report (coordinator) |
| 2026-12-20 | `PLAN.md` updated on branch `plan-implementation-first`: roadmap exit criteria, a performance round in Weeks 12–13, a note in section 2.3, a dated line in section 8. | in repo (the PR that adds this entry) |

## 3. Decisions

### D14 — Skip benchmarking during implementation (owner; report via coordinator)

**Chosen.** Weeks 1–11 are judged on correctness. All performance work happens in one focused
round on real Linux before the benchmark write-up (Weeks 12–13).

**Rejected alternative.** Keeping a performance exit criterion per phase, measured as each
phase finishes (the original plan).

**Reason.** As relayed by the coordinator: focus on building. No more detailed reasoning was
recorded. The scribe's reading, not the owner's words: the Week 0 entry shows the local setup
cannot support tail-latency or scaling statements, so per-phase performance gates measured
there would have been weak evidence anyway.

**What was dropped during implementation** (nothing deleted; targets moved unchanged to the
Weeks 12–13 round):

| From | Moved criterion or task |
|---|---|
| Week 0 | "Reruns give stable results" — together with repeated baseline runs and the question of what "stable" means locally. |
| Weeks 1–2 | memtier on 1 core ≥ Redis single-thread. |
| Weeks 3–4 | `criterion` microbench of lookup/insert at 10M keys; lookup < 100ns; ≤ 80B/key at 10M keys as a measurement. |
| Weeks 5–7 | Scaling ≥ 80% of linear up to N cores; ≥ 80K ops/s/core non-pipelined. |
| Weeks 10–11 | Snapshot of 10M keys: throughput drop < 10%, RSS increase < 5%; the side-by-side measurement of Redis BGSAVE and Dragonfly. |

Also dropped for now: the investigation of the unusually low Valkey result (Week 0 entry,
section 5.4).

**What stays as exit criteria during implementation:**

| Phase | Exit criterion kept |
|---|---|
| Weeks 1–2 | redis-cli and go-redis work; `cargo-fuzz` on the RESP parser. |
| Weeks 3–4 | Miri; proptest against a model; bytes per key ≤ 80B/key (16B/32B) as a **unit test** computed from the real slab + index layout at several key counts — not a server benchmark. |
| Weeks 5–7 | Reply-ordering tests. |
| Weeks 8–9 | Differential test against Redis with 0 mismatches after 10M commands; RSS drops back after a mass expire. |
| Weeks 10–11 | Snapshot write/read round-trip correctness. |

**One exception.** A single performance checkpoint at the end of Weeks 5–7 measures the cost
of cross-core hops over the SPSC rings, preferably on real Linux. Reason given: it is the
biggest design risk, and finding it late would force a rewrite.

**Smoke runs.** Each milestone keeps a quick smoke run (redis-cli plus about 10 s of memtier)
only to confirm that it works. **Its numbers are not results** and must not be quoted in this
journal as measurements.

**Blog posts.** Posts 1, 2 and 3 stay in the plan; any numbers in them come from the later
Linux round or are omitted.

### D15 — Flag the `expire_at` unit conflict, do not resolve it (owner/coordinator; report)

The item layout in `PLAN.md` section 2.3 stores `expire_at` in seconds, while the headline
workload uses `SET NX PX`, whose TTL is in milliseconds. The plan now carries a note about
this. No layout was chosen: the storage worker is to propose the fix. Until then, the ~74B/key
estimate rests on a header whose expiry field may change, so the estimate itself may move —
this is the scribe's inference, not a measured or decided fact.

## 4. Measurements

None. This entry records a plan change only.

## 5. Surprises, dead ends, mistakes

- **The plan's item layout contradicted its own workload** (D15). It was caught before any
  storage code was written, by review rather than by a test.
- **Most of Week 0's open measurement questions are now parked, not answered.** Q1 (what is
  "stable"), Q2 (Valkey) and Q6 (which physical cores the VM's vCPUs map to) from the Week 0
  entry will not be investigated during implementation. Q3 (the implausible `avg_ms` column)
  is a possible harness bug rather than a benchmarking question; whether it is still to be
  looked at was not stated.

## 6. Open questions and unverified hypotheses

- **Cost of deferring, as the scribe sees it (hypothesis).** With one performance round at the
  end, a miss on memory per key at scale, snapshot cost or per-core throughput would be found
  in Weeks 12–13, when there is little time left to change the design. The owner accepted this
  for everything except cross-core hop cost. Worth recording now so the paper can say
  honestly when each risk was actually examined.
- **The bytes-per-key unit test is not the memory claim.** A number computed from the layout
  does not include allocator slack, fragmentation across size classes, or segment fill levels
  after splits at 10M keys. The measured ≤ 80B/key criterion still has to be met in the Linux
  round. See the note in [`claims.md`](../paper/claims.md).
- **What does the cross-core hop checkpoint have to show?** No threshold was set for it. What
  result would count as "the design is at risk" is undecided.
- **Post 4 (fork-less snapshot)** would also normally quote numbers that now come only from
  the Linux round; the decision named Posts 1–3 only.
- **Is the "few hours on c7gn" budget enough** for a round that now carries every performance
  criterion of the project plus the final comparison?

## 7. Gaps in the evidence

- The decision and its reasons exist only in the coordinator's message; the owner's own
  wording was not seen by the scribe.
- The exact time of the decision was not recorded.
