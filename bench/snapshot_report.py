#!/usr/bin/env python3
"""Tables of the `snapshot` test of run.sh.

    python3 bench/snapshot_report.py <results dir> [<results dir> ...]

For every run and target in the results dirs (the `snapshot` step of
`run<N>/<target>/`, or of `raw/run<N>/<target>/` in a directory under
bench/baselines/), it lines up three things on the clock of the docker host:

* memtier's per-second figures (`memtier.json`, Totals / Time-Serie): requests
  answered and the p50, p99 and p99.9 latency of each second;
* the sampler (`samples.txt`): memory of the server processes and of the
  container's cgroup, and whether a snapshot was in progress, every few hundred
  milliseconds;
* the BGSAVE (`bgsave.txt`): when it was sent.

The snapshot starts when BGSAVE is sent and ends at the first sample that finds
no snapshot in progress after that, so its duration is known to within one
sample interval. Three windows are compared:

* before: the 30 seconds of memtier before the one in which BGSAVE was sent;
* during: the seconds from that one to the one in which the snapshot ended;
* after: the 30 seconds after that.

The longest wait is memtier's highest latency of a single request: in the
window before, and during the snapshot with the second after it, in which a
wait that began during the snapshot can end. At pipeline 1 a connection always
waits for exactly one reply, so this is the longest time in which one of the
clients got nothing.

Throughput is the mean of the per-second counts of a window. Latency is the
median of the per-second p99 values before and after, and the highest
per-second p99 during. Memory is the median of the samples before and after,
and the highest sample during. Two memory figures are given: the sum of VmRSS
of the server processes (a page shared by a parent and its forked child counts
twice) and the anonymous memory of the container's cgroup (counted once, with
the copies that copy-on-write makes).

Writes `snapshot.csv` (one row per second) and `snapshot-summary.csv` (one row
per run and target) next to the first results dir it is given, unless --no-write,
and prints the tables as Markdown.
"""

import argparse
import csv
import json
import statistics
import sys
from pathlib import Path

WINDOW_S = 30
# memtier's histogram ends here: a maximum at this value is an error of
# memtier, not a wait (see report.py).
MEMTIER_CEILING_MS = 603979.775


def read_samples(path):
    out = []
    for line in path.read_text().splitlines():
        parts = line.split()
        if not parts or parts[0] != "S":
            continue
        row = {"ts": float(parts[1])}
        for field in parts[2:]:
            key, _, value = field.partition("=")
            row[key] = value
        for key in ("procs", "rss_kb", "anon_kb", "write_bytes", "cg_anon", "cg_file", "cg_current"):
            try:
                row[key] = int(row[key])
            except (KeyError, ValueError):
                row[key] = None
        row["saving"] = row.get("saving") == "1"
        out.append(row)
    return out


def snapshot_files(path):
    """Total bytes in the snapshot directory and the files in it."""
    total, files = None, []
    if not path.exists():
        return total, files
    for line in path.read_text().splitlines():
        parts = line.split()
        if parts[:1] == ["TOTAL_BYTES"]:
            total = int(parts[1])
        elif len(parts) >= 9 and parts[0].startswith("-"):
            files.append((parts[-1], int(parts[4])))
    return total, files


def server_seconds(path, field):
    if not path.exists():
        return None
    for line in path.read_text().splitlines():
        if line.startswith(field + ":"):
            return int(line.split(":", 1)[1])
    return None


def analyse(step):
    meta = dict(line.split("=", 1) for line in (step / "meta").read_text().splitlines() if "=" in line)
    # memtier.json in bench/results/, its time series alone in bench/baselines/.
    full = step / "memtier.json"
    if full.exists():
        stats = json.loads(full.read_text())["ALL STATS"]
    else:
        stats = json.loads((step / "memtier-timeseries.json").read_text())
    start = stats["Runtime"]["Start time"] / 1000.0
    series = stats["Totals"]["Time-Serie"]
    seconds = []
    for key in sorted(series, key=int):
        s = series[key]
        seconds.append({
            "sec": int(key),
            "t0": start + int(key),
            "ops": s["Count"],
            "p50_ms": s.get("p50.00"),
            "p99_ms": s.get("p99.00"),
            "p999_ms": s.get("p99.90"),
            "max_ms": s.get("Max Latency"),
        })  # fmt: skip
    bgsave = (step / "bgsave.txt").read_text().split()
    sent, replied, reply = float(bgsave[0]), float(bgsave[1]), " ".join(bgsave[2:])
    samples = read_samples(step / "samples.txt")
    # Both servers mark the snapshot as in progress before they answer BGSAVE,
    # so the first sample taken after the reply that finds none in progress
    # is the first one after the end.
    end = next((x["ts"] for x in samples if x["ts"] > replied and not x["saving"]), None)
    if end is None:
        raise SystemExit(f"{step}: no sample after BGSAVE finds the snapshot ended")
    interval = int(meta.get("snapshot_sample_ms", "200")) / 1000.0

    # Whole seconds of memtier: the one BGSAVE was sent in is the first of the
    # snapshot, the one it ended in the last.
    first = int(sent - start)
    last = int(end - start)
    before = [s for s in seconds if first - WINDOW_S <= s["sec"] < first]
    during = [s for s in seconds if first <= s["sec"] <= last]
    after = [s for s in seconds if last < s["sec"] <= last + WINDOW_S]
    complete = len(before) == WINDOW_S and len(after) == WINDOW_S

    def mem(window_start, window_end, key, pick):
        vals = [s[key] for s in samples if window_start <= s["ts"] <= window_end and s[key] is not None]
        return pick(vals) if vals else None

    def mean_ops(window):
        return statistics.mean(s["ops"] for s in window) if window else None

    def longest_wait(window):
        return max((s["max_ms"] for s in window if s["max_ms"] is not None and s["max_ms"] < MEMTIER_CEILING_MS),
                   default=None)  # fmt: skip

    def median_p99(window):
        vals = [s["p99_ms"] for s in window if s["p99_ms"] is not None]
        return statistics.median(vals) if vals else None

    row = {
        "run_id": meta.get("run_id", ""),
        "run": int(meta["run"]),
        "target": meta["target"],
        "bgsave_reply": reply,
        "snapshot_s": round(end - sent, 2),
        "snapshot_s_resolution": interval,
        "server_snapshot_s": server_seconds(step / "persistence.after", "rdb_last_bgsave_time_sec"),
        "keys_in_snapshot": server_seconds(step / "persistence.after", "snapshot_last_keys"),
        "snapshot_bytes": snapshot_files(step / "snapshot_files.txt")[0],
        "ops_before": mean_ops(before),
        "ops_during": mean_ops(during),
        "ops_during_min_second": min((s["ops"] for s in during), default=None),
        "ops_after": mean_ops(after),
        "p99_before_ms": median_p99(before),
        "p99_during_max_ms": max((s["p99_ms"] for s in during if s["p99_ms"] is not None), default=None),
        "p999_during_max_ms": max((s["p999_ms"] for s in during if s["p999_ms"] is not None), default=None),
        "p99_after_ms": median_p99(after),
        "load": meta.get("snapshot_load", "mixed"),
        "longest_wait_before_ms": longest_wait(before),
        "longest_wait_during_ms": longest_wait(during + after[:1]),
        "write_holds": server_seconds(step / "persistence.after", "snapshot_write_holds"),
        "backpressure_waits": server_seconds(step / "persistence.after", "snapshot_backpressure_waits"),
        "rss_before_kb": mem(sent - WINDOW_S, sent, "rss_kb", statistics.median),
        "rss_during_max_kb": mem(sent, end, "rss_kb", max),
        "rss_after_kb": mem(end, end + WINDOW_S, "rss_kb", statistics.median),
        "anon_before": mem(sent - WINDOW_S, sent, "cg_anon", statistics.median),
        "anon_during_max": mem(sent, end, "cg_anon", max),
        "anon_after": mem(end, end + WINDOW_S, "cg_anon", statistics.median),
        "procs_during_max": mem(sent, end, "procs", max),
        "seconds_before": len(before),
        "seconds_during": len(during),
        "seconds_after": len(after),
        "complete": complete,
    }
    for key in ("ops", "rss", "anon"):
        b = row[f"{key}_before" if key == "ops" else (f"{key}_before_kb" if key == "rss" else f"{key}_before")]
        d = row[f"{key}_during" if key == "ops" else (f"{key}_during_max_kb" if key == "rss" else f"{key}_during_max")]
        row[f"{key}_change_pct"] = round(100.0 * (d - b) / b, 2) if b and d is not None else None
    # Requests the load was short of its rate before the snapshot, summed over
    # the seconds of the snapshot.
    row["requests_lost"] = round(sum(row["ops_before"] - s["ops"] for s in during)) if row["ops_before"] else None
    ops_min = row["ops_during_min_second"]
    row["ops_min_second_change_pct"] = (
        round(100.0 * (ops_min - row["ops_before"]) / row["ops_before"], 2) if row["ops_before"] and ops_min is not None else None
    )

    per_second = []
    for s in seconds:
        window = [x for x in samples if s["t0"] <= x["ts"] < s["t0"] + 1]
        if s in before:
            phase = "before"
        elif s in during:
            phase = "during"
        elif s in after:
            phase = "after"
        else:
            phase = ""
        per_second.append({
            "run_id": row["run_id"], "run": row["run"], "target": row["target"],
            "sec": s["sec"], "t_from_bgsave_s": round(s["t0"] - sent, 2), "phase": phase,
            "ops": s["ops"], "p50_ms": s["p50_ms"], "p99_ms": s["p99_ms"], "p999_ms": s["p999_ms"],
            "max_ms": s["max_ms"],
            "rss_mb_max": round(max(x["rss_kb"] for x in window) / 1024, 1) if window else None,
            "cg_anon_mb_max": round(max(x["cg_anon"] for x in window if x["cg_anon"] is not None) / 2**20, 1)
            if window and any(x["cg_anon"] is not None for x in window) else None,
            "server_procs_max": max(x["procs"] for x in window) if window else None,
            "saving": int(any(x["saving"] for x in window)),
        })  # fmt: skip
    return row, per_second


def spread(values, fmt):
    values = [v for v in values if v is not None]
    if not values:
        return "n/a"
    med = statistics.median(values)
    if len(values) == 1:
        return fmt(med)
    return f"{fmt(med)} [{fmt(min(values))}..{fmt(max(values))}]"


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("dirs", nargs="+", type=Path)
    parser.add_argument("--no-write", action="store_true")
    parser.add_argument(
        "--skip", action="append", default=[], metavar="RUN_ID/RUN[/TARGET]",
        help="leave out run RUN of the invocation RUN_ID, of one target or of all (repeatable)",
    )  # fmt: skip
    args = parser.parse_args(argv[1:])
    rows, seconds = [], []
    for d in args.dirs:
        for step in sorted([*d.glob("run*/*/snapshot"), *d.glob("raw/run*/*/snapshot")]):
            if not (step / "bgsave.txt").exists():
                continue
            row, per_second = analyse(step)
            run = f"{row['run_id']}/{row['run']}"
            if run in args.skip or f"{run}/{row['target']}" in args.skip:
                continue
            rows.append(row)
            seconds += per_second
    if not rows:
        print("no snapshot steps found", file=sys.stderr)
        return 1
    rows.sort(key=lambda r: (r["target"], r["run_id"], r["run"]))

    if not args.no_write:
        out = args.dirs[0]
        with open(out / "snapshot-summary.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
        with open(out / "snapshot.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(seconds[0]))
            w.writeheader()
            w.writerows(seconds)

    def k(v):
        return f"{v:,.0f}"

    def pct(v):
        return f"{v:+.1f}%"

    def ms(v):
        return f"{v:.2f}"

    def mb_kb(v):
        return f"{v / 1024:,.0f}"

    def mb(v):
        return f"{v / 2**20:,.0f}"

    def s(v):
        return f"{v:.1f}"

    print("Per run:\n")
    print("| target | run | snapshot s | size MB | ops/s before | during | after | change | worst second | p99 ms before | max during | after | RSS MB before | max during | change | anon MB before | max during | change | complete |")  # noqa: E501
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for r in rows:
        size = f"{r['snapshot_bytes'] / 1e6:,.0f}" if r["snapshot_bytes"] else "n/a"
        print(
            f"| `{r['target']}` | {r['run_id']}/{r['run']} | {s(r['snapshot_s'])} | {size} | {k(r['ops_before'])} | {k(r['ops_during'])} | "
            f"{k(r['ops_after'])} | {pct(r['ops_change_pct'])} | {pct(r['ops_min_second_change_pct'])} | {ms(r['p99_before_ms'])} | "
            f"{ms(r['p99_during_max_ms'])} | {ms(r['p99_after_ms'])} | {mb_kb(r['rss_before_kb'])} | {mb_kb(r['rss_during_max_kb'])} | "
            f"{pct(r['rss_change_pct'])} | {mb(r['anon_before'])} | {mb(r['anon_during_max'])} | {pct(r['anon_change_pct'])} | "
            f"{'yes' if r['complete'] else 'NO'} |"
        )  # fmt: skip

    print("\nMedian over the runs [lowest..highest]:\n")
    print("| target | runs | snapshot s | size MB | ops/s before | ops change during | worst second | worst second ops/s | requests lost | p99 ms before | p99 max during | p99 ms after | RSS change | anon change |")  # noqa: E501
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for target in sorted({r["target"] for r in rows}):
        rs = [r for r in rows if r["target"] == target]

        def col(key, fmt):
            return spread([r[key] for r in rs], fmt)

        print(
            f"| `{target}` | {len(rs)} | {col('snapshot_s', s)} | "
            f"{spread([r['snapshot_bytes'] / 1e6 if r['snapshot_bytes'] else None for r in rs], k)} | "
            f"{col('ops_before', k)} | {col('ops_change_pct', pct)} | {col('ops_min_second_change_pct', pct)} | "
            f"{col('ops_during_min_second', k)} | {col('requests_lost', k)} | "
            f"{col('p99_before_ms', ms)} | {col('p99_during_max_ms', ms)} | {col('p99_after_ms', ms)} | "
            f"{col('rss_change_pct', pct)} | {col('anon_change_pct', pct)} |"
        )  # fmt: skip

    print("\nLongest time a client got nothing, in ms: median over the runs [lowest..highest]. `write holds` and "
          "`waits in place` are counted by ShardcoreDB (`INFO persistence`), since its start:\n")  # fmt: skip
    print("| load | target | runs | snapshot s | before the snapshot | during it | write holds | waits in place |")
    print("|---|---|---:|---:|---:|---:|---:|---:|")
    for load, target in sorted({(r["load"], r["target"]) for r in rows}):
        rs = [r for r in rows if (r["load"], r["target"]) == (load, target)]
        cells = [spread([r[key] for r in rs], fmt) for key, fmt in
                 (("snapshot_s", s), ("longest_wait_before_ms", s), ("longest_wait_during_ms", s),
                  ("write_holds", k), ("backpressure_waits", k))]  # fmt: skip
        print(f"| {load} | `{target}` | {len(rs)} | " + " | ".join(cells) + " |")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
