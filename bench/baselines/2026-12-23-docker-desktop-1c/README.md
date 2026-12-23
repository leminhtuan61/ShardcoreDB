# 2026-12-23-docker-desktop-1c

ShardcoreDB and Valkey 9.2.2 on 1 server core, measured with `bench/run.sh` inside the Docker Desktop Linux VM on a laptop (Apple M1 Pro, 8 vCPUs). memtier ran in the same VM on the other vCPUs. These are laptop VM figures: the load generator shares the machine with the server, and they say nothing about more than 4 cores. The tables and what they show are in [`docs/benchmarks.md`](../../../docs/benchmarks.md#local-results-2026-12-23); `python3 bench/baselines/2026-12-23-docker-desktop-2c/tables.py` prints every table from the files of the three directories of that day.

Every subdirectory is one invocation of `run.sh`, named by its `RUN_ID` without the suffix that the `run_id` column has (`-a1` or `-nc-a1`).

| Directory | What it is |
|---|---|
| `main-1c-p1/` | throughput at pipeline 1, 5 runs of 60 s per test, `get set mixed overwrite-random` |

Files in each:

| File | Content |
|---|---|
| `results.csv` | one row per run, target and step, as `report.py` writes it (the load step included) |
| `summary.md` | the harness's own report of the invocation |
| `env.txt` | kernel, Docker, image digests, parameters, harness commit, the machine's load and container CPU at the start and the end, and the preflight report |
| `preflight.txt`, `hostinfo.txt` | the preflight report (`STRICT=1`: no warning, or the invocation would have stopped) and the host state it was made from |
| `threads.csv` | CPU time and context switches per server thread and step |
| `info-memory.txt` | `INFO memory` of every server before and after every step: run, target, step, before/after, node (the port, for a cluster), then `used_memory`, `used_memory_rss`, `maxmemory` and, for ShardcoreDB, the `log_*` fields |

The per-step raw files (`memtier.json`, logs, `/proc` snapshots) are not committed.

## Commands

From the repository root, one invocation at a time, in the order they were run:

```sh
PROFILE=hw STRICT=1 THREADS=6 CLIENTS=25 FIXED_RATE=0 SERVER_CPUS=0-0 CLIENT_CPUS=1-7 PIPELINE=1 \
  TARGETS="shardcoredb valkey-io1" TESTS="get set mixed overwrite-random" RUN_ID=main-1c-p1 ./bench/run.sh
```

