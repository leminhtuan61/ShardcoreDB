# 2026-12-21-docker-desktop-2c

Preliminary run of `shardcoredb` (`main` at `eb651a2`), `valkey` and `dragonfly` on 2 server
cores, on a MacBook (Apple M1 Pro) inside the Docker Desktop Linux VM. It was the
source of the tables under "Previous engine: preliminary results, 2026-12-21" in
`docs/benchmarks.md`, which also listed what the numbers do and do not show; the
[results of 2026-12-23](../../../docs/benchmarks.md#local-results-2026-12-23) replaced them,
and `git show 6a1ebfd:docs/benchmarks.md` prints that earlier text.

| Path | What it is |
|---|---|
| `pipeline-1/` | `get`, `set`, `mixed`, `incr` and the load step at pipeline 1: 3 runs of 30 s per test |
| `pipeline-1-setnx/` | `setnx` at pipeline 1, 3 runs of 30 s, each after its own load |
| `pipeline-16/` | `get`, `set`, `mixed`, `incr` and the load step at pipeline 16: 2 runs of 15 s per test |
| `pipeline-16-setnx/` | `setnx` at pipeline 16, 2 runs of 15 s, each after its own load |

How these files differ from what one invocation of `run.sh` writes:

- The harness was invoked once per run and target, so that each run could wait for an idle
  machine. Each `results.csv` here is the rows of those invocations put together, unchanged;
  the `run_id` column names the invocation (`p1c2-r2-valkey` is run 2 of `valkey`). Because of
  this the line "9 run(s)" at the top of a `summary.md` counts invocations: 3 runs of 3
  targets.
- `summary.md` was produced from those rows by `summarize()` in `report.py`. The per-step
  raw files were not kept, so it could not be regenerated from them.
- `env.txt` holds the lines common to all invocations once, then for each invocation its
  date, the harness commit (`source`) and the machine state at its start and end. Lines about
  harness targets that are not part of this baseline were left out. `source` is the commit
  of the harness checkout at the time, a working branch; the server code in it is `main` at
  `eb651a2`.
- `setnx` was recorded in separate invocations (`TESTS=setnx`) after a correction to that
  test; the `setnx` rows of the first invocations are not included.
