# OverkillDB project journal

This directory records how OverkillDB is built, in chronological order, as raw material for a
future paper (outline and claims table in [`docs/paper/`](../paper/)). Entries are written in
English, like every other file in the repo.

## Index

| Entry | Phase | Summary |
|---|---|---|
| [2026-12-20 — Week 0](2026-12-20-week0.md) | Week 0 (bench harness before code) | Repo + CI set up, benchmark harness, preliminary local baseline for Redis / Valkey / Dragonfly; not a single line of server code yet. |
| [2026-12-20 — Implementation first](2026-12-20-implementation-first.md) | Plan change | Owner decision to skip benchmarking during implementation: performance exit criteria of Weeks 0–11 moved, unchanged, to one round on real Linux in Weeks 12–13; one checkpoint kept for cross-core hop cost. No new measurements. |
| [2026-12-20 — Week 0 complete](2026-12-20-week0-complete.md) | End of Week 0, start of implementation | PR #1 merged; final local baseline (4 runs) and incumbents' memory per key now in the repo; stability criterion deferred, not met; Valkey gap unexplained; three implementation workers started in parallel. |

## Rules

1. **Record only what has evidence.** Every number comes with a source: a raw file in the repo,
   a log, a commit, a PR, or a link. With no source, say "unverified" or leave it out.
2. **Do not polish numbers.** Copy the number as the source gives it, without further rounding.
   A number the scribe computed from other numbers must be marked "own calculation" with the
   arithmetic. An estimate must be marked as an estimate.
3. **Do not write targets as results.** A target in `PLAN.md` stays a target until an
   experiment has measured it; the status of each claim is tracked in
   [`docs/paper/claims.md`](../paper/claims.md).
4. **Record bad results too.** Losses, dead ends and process mistakes all belong here — they
   are the most valuable part when writing the paper.
5. **Local measurements always carry a warning.** Every number from Docker on macOS must be
   marked as noisy and relative only. Preliminary numbers are marked as preliminary and are
   replaced when the final table exists; when replacing, do not delete the old number but note
   "superseded by …".
6. **Say whose judgement it is.** Make clear what is a measurement, what is whose hypothesis
   (worker, coordinator, owner), and what the scribe inferred.
7. **No personal information in the repo**: no private/work email, tokens, or absolute paths on
   a personal machine.
8. **Language.** Entries are written in English (owner's rule from 2026-12-20, which applies to
   every document and file in the repo).

## Source confidence levels (shared by the journal and `docs/paper/`)

| Label | Meaning |
|---|---|
| **in repo** | Can be checked against a commit / file / PR / CI run of this repo. |
| **local raw** | The scribe read the raw file on the dev machine, but the file is not committed (the `bench/results/` directory is gitignored). Weaker evidence than "in repo" because outsiders cannot check it yet. |
| **report** | Exists only in a worker's report / the coordinator's notes; the scribe could not check it independently. |
| **external, read** | The scribe opened the original document and saw that number / sentence there (with the date read). |
| **external, not read** | Carried over from the plan or the notes; nobody on the writing side has opened the original document. |
| **self-reported** | A number published by that system's own authors, with no independent reproduction. Can be both "read" and "self-reported". |

## Template of an entry

File name: `YYYY-MM-DD-<milestone>.md` (date in Vietnam time, UTC+7).

1. **Context & goals** of the phase (quote the Exit criterion from `PLAN.md`).
2. **What was done**, in chronological order, with commits / PRs.
3. **Decisions**: what was chosen, the rejected alternatives, the reason, who decided.
4. **Measurements**: table of numbers + the command + the environment (machine, kernel, target
   versions, thread/core configuration) + path to the raw data + spread between runs.
5. **Surprises, dead ends, mistakes.**
6. **Open questions and unverified hypotheses.**
7. **Gaps in the evidence** (if any) — for a later entry to come back and fill.
