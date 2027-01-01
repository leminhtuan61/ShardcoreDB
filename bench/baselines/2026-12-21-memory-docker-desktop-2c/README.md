# 2026-12-21-memory-docker-desktop-2c

A full run of the [memory suite](../../README.md#memory-suite) (`bench/memory.sh`) with
random value content, on 2 server cores, on a MacBook (Apple M1 Pro) inside the Docker
Desktop Linux VM. It is the source of the memory tables in
[`docs/benchmarks.md`](../../../docs/benchmarks.md#memory) and in the
[top-level README](../../../README.md#memory-2026-12-21-and-2026-12-30), which also list what the numbers
do and do not show.

| Target | What it is |
|---|---|
| `shardcoredb` | ShardcoreDB with the log-structured storage engine: commit `09ef185c`, whose `crates/` are the ones `main` has since merge `ef1ab153` |
| `shardcoredb-slab` | ShardcoreDB with the previous, slab-based storage engine: `main` at `970aa877` |
| `valkey` | Valkey 9.2.2 |
| `dragonfly` | Dragonfly v2.2.1 |
| `valkey+activedefrag`, `dragonfly+defragment` | churn part only: the same server with an opt-in reclaim feature switched on |

| Path | What it is |
|---|---|
| `results.csv` | one row per cell, target, repeat and phase, written by `report.py` from the files under `mem/` |
| `summary.md` | the report: medians over the two repeats, relative cost against `shardcoredb` |
| `summary-vs-slab.md` | the same report with `shardcoredb-slab` as the baseline of the relative cost; the `shardcoredb` column of its relative-cost table is the log engine against the slab engine |
| `env.txt` | kernel, Docker, image digests, parameters, and the machine state of every invocation |
| `mem/<part>/<cell>/<target>/rep<N>/` | what the suite recorded for one repeat of one cell: `meta`, the `VmRSS` readings (`rss.*`), the `INFO memory` replies (`info.*`), the `DBSIZE` replies, and for the churn cells `settle.result` and `survivors/` |

## Reproducing the published numbers from these files

From the repository root, with `python3` (standard library only):

```sh
dir=bench/baselines/2026-12-21-memory-docker-desktop-2c

# Writes results.csv and summary.md again from the files under mem/.
python3 bench/report.py $dir
git diff --stat -- $dir            # no difference

# The log engine against the slab engine. This overwrites results.csv and
# summary.md with the other baseline, so save the output and restore the two.
BASELINE=overkilldb-slab python3 bench/report.py $dir > /dev/null
cp $dir/summary.md $dir/summary-vs-slab.md
python3 bench/report.py $dir > /dev/null
git diff --stat -- $dir            # no difference
```

Where each published table comes from:

| Published table | Section of `summary.md` |
|---|---|
| bytes per key and memory efficiency | "memory: static cells" (bytes per key with one decimal) and "memory: efficiency" |
| cost relative to ShardcoreDB | "memory: static cells, in percent" (memory in MB, `vs shardcoredb`) |
| pipeline depth of the load | "memory: pipeline depth of the load"; the two values per cell are the `bytes_per_key_rss` column of `results.csv` |
| churn | "memory: churn", both tables; the values per repeat are the `after_delete` rows of `results.csv` (`memory_rss_mb`, `returned_rss_pct`) |
| 100,000 keys | "memory: churn", column "survivors, fresh MB" |
| storage engine change | `summary-vs-slab.md`, "memory: cost relative to shardcoredb-slab", column `shardcoredb`; bytes per key from "memory: static cells" |

The report writes MB for 2^20 bytes; the documentation writes MiB for the same unit.

Two figures of the notes are not printed by the report and are read from the raw files:

```sh
# RSS above the engine's own accounting, whole process, before and after the delete:
# VmRSS (kB) of rss.loaded and rss.deleted against used_memory (bytes) of info.loaded and
# info.deleted.
grep -H VmRSS $dir/mem/churn/*/overkilldb/rep*/rss.loaded $dir/mem/churn/*/overkilldb/rep*/rss.deleted
grep -H '^used_memory:' $dir/mem/churn/*/overkilldb/rep*/info.loaded $dir/mem/churn/*/overkilldb/rep*/info.deleted

# Dead bytes at rest as a share of the log held (log_segments x 1 MiB):
grep -H '^log_' $dir/mem/churn/*/overkilldb/rep*/info.deleted
```

## How these files differ from what `memory.sh` writes

- **Six invocations in one directory.** The suite was invoked once per part (`pipeline`,
  `static`, `churn`) from a checkout of `970aa877` with
  `TARGETS="shardcoredb valkey dragonfly"` (run ids `rand-slab-*`), and once per part from a
  checkout of `09ef185c` with `TARGETS=shardcoredb` (run ids `rand-log-*`). The suite itself,
  `bench/` at `970aa877`, was the same in both and is the one `main` has. The `mem/` trees
  of the six invocations are put together here; the `run_id` in each `meta` and in
  `results.csv` names the invocation.
- **The slab build is renamed.** Both builds ran under the target name `shardcoredb`. So that
  one report can hold both, the slab build is called `shardcoredb-slab` here: in the
  directory name, in the `target=` line of its `meta` files and in `env.txt`. Nothing else
  in those files was changed.
- **`env.txt`** holds the lines common to all six invocations once, then for each
  invocation its date, source commit, image digests and the machine state at its start and
  end and before every cell. Lines about harness targets that are not part of this baseline
  were left out.
- **`load/memtier.json` is cut down** to the scalar totals of the load (the report reads
  `Ops/sec` from it); the latency histograms and the per-second series were dropped. The
  load rates are not throughput results: see the caveats in `docs/benchmarks.md`.
- **Not committed:** server logs, memtier logs, the settling samples and the generated
  command streams of the churn part.
- The 4,000,000 × 1024 B cell has a `skipped` file and no result for every target: the
  suite's guard found too little free memory on the docker host.
