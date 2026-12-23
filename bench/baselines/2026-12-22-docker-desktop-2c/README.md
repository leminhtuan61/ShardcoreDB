# 2026-12-22-docker-desktop-2c

Preliminary run of ShardcoreDB with the log-structured storage engine, of the last build
with the previous, slab-based engine, and of Valkey and Dragonfly, on 2 server cores, on a
MacBook (Apple M1 Pro) inside the Docker Desktop Linux VM. It was the source of the tables
under "Preliminary results, 2026-12-22" in `docs/benchmarks.md` and in the top-level README,
which also listed what the numbers do and do not show; the
[results of 2026-12-23](../../../docs/benchmarks.md#local-results-2026-12-23) replaced them,
and `git show 6a1ebfd:docs/benchmarks.md` prints that earlier text.

| Target in `results.csv` | What it is |
|---|---|
| `shardcoredb` | ShardcoreDB with the log-structured storage engine: `crates/` of `main` at `602316cc`, unchanged since merge `ef1ab153` |
| `shardcoredb-previous` | ShardcoreDB with the previous, slab-based storage engine: `main` at `970aa877`, the last commit before that merge |
| `valkey` | Valkey 9.2.2 |
| `dragonfly` | Dragonfly v2.2.1 |

| Path | What it is |
|---|---|
| `pipeline-1/` | `get`, `set`, `mixed`, `incr`, `setnx` and `overwrite` at pipeline 1: 3 runs of 30 s per test, and the load step of every run |
| `pipeline-16/` | the same at pipeline 16: 3 runs of 15 s per test |
| `<dir>/results.csv` | one row per invocation and step (the load and the test), in the format `report.py` writes |
| `<dir>/summary.md` | the harness report over those rows: median over the runs and spread |
| `<dir>/env.txt` | kernel, Docker, image digests and parameters once, then for every invocation its time, the harness commit, the load average and container CPU at its start and end, and the swap the host had in use |
| `<dir>/info-memory.txt` | `INFO memory` of the two ShardcoreDB builds before and after every step: one line per reply, the fields as the server sent them, without `used_memory_human` |
| `tables.py` | prints every published table from the files above |

## Reproducing the published numbers from these files

From the repository root, with `python3` (standard library only):

```sh
python3 bench/baselines/2026-12-22-docker-desktop-2c/tables.py
```

It prints, per pipeline depth, the ops/s table and the full table of every test, then the
current engine against the previous one (ops/s and p99.9), the order of the three servers
with the overlap of their runs, their p99.9 with the overlap, the client CPU, and the memory
of the `overwrite` test with the counters of the log. The median is over the 3 runs of a
row, the spread is (max − min) / mean of those runs, and two rows overlap when the ranges
from the lowest to the highest run have a value in common.

Three figures in the text are not printed by the script:

- The share of `setnx` commands at pipeline 16 that found their key already set:
  1 − 10,000,000 / (`ops_sec` × `duration_s`) of the `setnx` rows of
  `pipeline-16/results.csv`.
- The bytes the `overwrite` test appended to the log: `ops_sec` × `duration_s` writes of
  the `overwrite` rows, times 144.5 bytes, the mean size of an entry in that test
  (`log_live_bytes` after the test / 1,000,000 keys in `info-memory.txt`).
- The load average and the swap in use: the blocks of `env.txt`.

## How the two builds were made

Both builds come from the same Dockerfile, [`bench/shardcoredb.Dockerfile`](../../shardcoredb.Dockerfile)
(`cargo build --release --locked -p shardcoredb` in `rust:1-bookworm`), which `run.sh` builds
from the checkout it is run in:

- `shardcoredb`: `run.sh` invoked in a checkout of the harness commit `5e7025c9`, which is
  `main` at `602316cc` plus the `overwrite` test in `bench/`. Its `crates/`, `Cargo.toml` and
  `Cargo.lock` are those of `main`.
- `shardcoredb-previous`: `run.sh` invoked in a second checkout, a git worktree of `970aa877`
  whose `bench/` directory was replaced by the one of `5e7025c9`. The server is built from
  the `crates/` of `970aa877`; the harness, the Dockerfile, the compose file and the client
  are the same files as for the other three rows.

```sh
git worktree add --detach ../shardcoredb-970aa877 970aa877
rsync -a --delete --exclude results bench/ ../shardcoredb-970aa877/bench/
```

Both images are tagged `scbench-shardcoredb:local` in turn. `env.txt` lists the image id of
each build, and the `source` line of every invocation is the commit of the checkout it ran
in: `5e7025c9…` or `970aa877…`.

## How the run was made

One invocation of `run.sh` per pipeline depth, test, run and row, each with a fresh server,
its own load of 1,000,000 keys and a 5 s warm-up, in this order:

```sh
for pipeline in 1 16; do
  if [ $pipeline = 1 ]; then duration=30; else duration=15; fi
  for test in get set mixed incr setnx overwrite; do
    for run in 1 2 3; do
      for row in log slab valkey dragonfly; do
        case $row in
          log)  dir=.;                      target=shardcoredb ;;
          slab) dir=../shardcoredb-970aa877; target=shardcoredb ;;
          *)    dir=.;                      target=$row ;;
        esac
        (cd $dir && TARGETS=$target RUNS=1 TESTS=$test PIPELINE=$pipeline DURATION=$duration \
          RUN_ID=p$pipeline-$test-r$run-$row ./bench/run.sh)
      done
    done
  done
done
```

So within a test the two ShardcoreDB builds alternate (log, slab, then the other two servers,
then log again), about one minute apart, and a slow change of the machine reaches all four
rows of a test alike. The whole sequence ran under `caffeinate -s -i`, from 14:20 to 16:32
UTC, without waiting for an idle machine.

## How these files differ from what `run.sh` writes

- **144 invocations in two directories.** Each `results.csv` holds the rows of the 72
  invocations of its pipeline depth, unchanged except for the target name below; the
  `run_id` column names the invocation (`p16-set-r2-valkey` is run 2 of `set` on `valkey` at
  pipeline 16). The `run` column is 1 in every row, because every invocation had `RUNS=1`,
  and the line "72 run(s)" at the top of a `summary.md` counts invocations.
- **The previous build is renamed.** Both builds ran under the target name `shardcoredb`. So
  that one table can hold both, the rows of the invocations whose `run_id` ends in `-slab`
  have the target `shardcoredb-previous`. Nothing else was edited.
- `summary.md` was produced from those rows by `summarize()` in `report.py`. Its header
  gives the 32-byte value of the load; the `overwrite` test uses other sizes, which are in
  the `value_bytes` column. The sentence of the header about thread settings names only
  the servers of this baseline, and the environment block holds the common lines of
  `env.txt`.
- `env.txt` holds the lines common to all invocations once and the lines that differ per
  invocation. Lines about harness targets that are not part of this baseline were left out.
  The host's swap figure is not written by `run.sh`; it was read with `sysctl vm.swapusage`
  before and after each invocation.
- The per-step raw files (`memtier.json`, logs, `/proc` snapshots) are not committed.
