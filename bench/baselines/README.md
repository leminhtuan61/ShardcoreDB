# Published benchmark results

Every number quoted in the READMEs traces back to a file here. Each directory holds what
`bench/run.sh` wrote for one invocation: `results.csv` (one row per run, target and test),
`summary.md` (the printed table) and `env.txt` (kernel, Docker, image digests, parameters).
The per-step raw files (`memtier.json`, logs, `/proc` snapshots) are not committed; rerun the
harness to regenerate them.

## 2026-12-20-m1pro-docker-desktop

Local baseline on a MacBook (Apple M1 Pro) inside the Docker Desktop Linux VM. Noisy by
nature; see [`../README.md`](../README.md#how-noisy-this-is).

| Path | What it is |
|---|---|
| `baseline-c/`, `baseline-d/` | the two invocations of `make baseline` behind the published table (4 targets, 2 runs each) |
| `combined-c-d.md` | both of the above as one 4-run table (`report.py baseline-c baseline-d`) |
| `baseline-a/`, `baseline-b/` | two earlier invocations with the same settings, before `redis-1t` existed |
| `combined-a-b-c-d.md` | all four invocations as one table (8 runs per target, 4 for `redis-1t`) |
| `experiments/smoke/` | 4+4 core split, 5 s tests, 200K keys: shows memtier near saturation |
| `experiments/exp-split-2-6/` | first run with the 2+6 split (Redis still at `io-threads 2`) |
| `experiments/exp-iot-1` … `-4/` | `io-threads` sweep for Redis and Valkey on 2 cores |
| `experiments/exp-vk-2c-iot2/` | Valkey `io-threads 2` on 2 cores, with its end-of-run `INFO` |
| `experiments/exp-3c/` | all three on 3 server cores (Valkey `io-threads 3`, Redis 4, Dragonfly 3), with Valkey's `INFO` |
| `experiments/exp-vk-3c-iot2/` | Valkey `io-threads 2` on 3 cores |
| `experiments/mem-4000000/`, `mem-9000000/`, `mem-16000000/` | load-only runs for memory per key, with each server's `INFO memory` |

Experiments were single runs of 5–15 s per test unless their `env.txt` says otherwise. The
files in `baseline-a/` and `baseline-b/` and in the experiments older than `redis-1t` were
regenerated from their raw data with the current `report.py`, so all CSVs share one schema.
