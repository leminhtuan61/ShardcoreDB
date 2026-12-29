#!/usr/bin/env python3
"""Tables of the `expiry` and `longrun` tests of run.sh.

    python3 bench/timeline_report.py [--no-write] [--bucket S] <results dir> [...]

Both tests run a closed-loop load with a sampler beside the server (see
"Expiry" and "Long run" in bench/README.md). For every run and target in the
results dirs (the `expiry` or `longrun` step of `run<N>/<target>/`, or of
`raw/run<N>/<target>/` in a directory under bench/baselines/), this lines up on
the clock of the docker host:

* memtier's per-second figures (`memtier.json`, Totals / Time-Serie, or
  `memtier-timeseries.json` in a baseline directory): requests answered and the
  p50, p99 and p99.9 latency of each second;
* the sampler (`samples.txt`): the RSS of the server, DBSIZE, `used_memory` and,
  for ShardcoreDB, `log_dead_bytes`, every few hundred milliseconds.

expiry: EXPIRY_KEYS keys share one deadline (`expiry_deadline` in `meta`).
Three windows are compared: the 30 seconds of memtier before the second that
holds the deadline; the seconds from that one to the one in which DBSIZE is
back at the key count it had before the expiring keys were loaded (the time
the server took to remove them; "reclaimed"); and the 30 seconds after that,
or as many as the load still had. Throughput is the mean of the per-second
counts of a window, latency the median of the per-second p99 before and after
and the highest during, memory the median sample before and the last sample
of the load.

longrun: the load is cut into buckets (default 600 s); for every bucket the
mean ops/s, the median and the highest per-second p99, the highest p99.9, and
the median RSS, DBSIZE, `used_memory` and dead bytes of the samples in it.
The first and last bucket are compared.

Writes `expiry-summary.csv`, `expiry.csv` (one row per second), `longrun.csv`
(one row per bucket) next to the first results dir, unless --no-write, and
prints the tables as Markdown.
"""

import argparse
import csv
import json
import statistics
import sys
from pathlib import Path

WINDOW_S = 30


def read_meta(path):
    return dict(line.split("=", 1) for line in path.read_text().splitlines() if "=" in line)


def read_samples(path):
    out = []
    for line in path.read_text().splitlines():
        parts = line.split()
        if not parts or parts[0] != "S":
            continue
        row = {"ts": float(parts[1])}
        for field in parts[2:]:
            key, _, value = field.partition("=")
            try:
                row[key] = int(value)
            except ValueError:
                row[key] = None
        out.append(row)
    return out


def read_seconds(step):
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
        })  # fmt: skip
    return start, seconds


def steps(dirs, name):
    for d in dirs:
        base = d / "raw" if (d / "raw").exists() else d
        for step in sorted(base.glob(f"run*/*/{name}")):
            if (step / "samples.txt").exists():
                yield d, step


def median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def mb(kb_or_bytes, unit_kb=True):
    if kb_or_bytes is None:
        return None
    return kb_or_bytes / 1024 if unit_kb else kb_or_bytes / 2**20


def analyse_expiry(step):
    meta = read_meta(step / "meta")
    start, seconds = read_seconds(step)
    samples = read_samples(step / "samples.txt")
    deadline = int(meta["expiry_deadline"])
    base_keys = int(meta["keys_before_expiring_load"])
    first = int(deadline - start)
    # The expiring keys are gone at the first sample after the deadline that
    # finds DBSIZE back at the count before they were loaded.
    gone = next((x["ts"] for x in samples if x["ts"] >= deadline and x.get("keys") is not None
                 and x["keys"] <= base_keys), None)  # fmt: skip
    last = int(gone - start) if gone is not None else seconds[-1]["sec"]
    before = [s for s in seconds if first - WINDOW_S <= s["sec"] < first]
    during = [s for s in seconds if first <= s["sec"] <= last]
    after = [s for s in seconds if last < s["sec"] <= last + WINDOW_S]
    # memtier's last second is often partial.
    if after and after[-1]["sec"] == seconds[-1]["sec"]:
        after = after[:-1]
    ops_before = statistics.mean(s["ops"] for s in before)
    ops_during = statistics.mean(s["ops"] for s in during) if during else None
    worst = min(during, key=lambda s: s["ops"]) if during else None
    pre = [x for x in samples if x["ts"] < deadline - 1]
    keys_peak = max((x["keys"] for x in pre if x.get("keys") is not None), default=None)
    row = {
        "run_id": meta["run_id"],
        "run": meta["run"],
        "target": meta["target"],
        "expiring_keys": int(meta["expiry_keys"]),
        "keys_before": keys_peak,
        "reclaim_s": round(gone - deadline, 2) if gone is not None else None,
        "reclaimed": gone is not None,
        "ops_before": round(ops_before),
        "ops_during": round(ops_during) if ops_during is not None else None,
        "ops_change_pct": round(100 * (ops_during / ops_before - 1), 1) if ops_during else None,
        "worst_second_ops": worst["ops"] if worst else None,
        "worst_second_pct": round(100 * (worst["ops"] / ops_before - 1), 1) if worst else None,
        "ops_after": round(statistics.mean(s["ops"] for s in after)) if after else None,
        "after_seconds": len(after),
        "p99_before_ms": median(s["p99_ms"] for s in before),
        "p99_during_max_ms": max((s["p99_ms"] for s in during), default=None),
        "p999_during_max_ms": max((s["p999_ms"] for s in during), default=None),
        "p99_after_ms": median(s["p99_ms"] for s in after),
        "rss_before_mb": round(mb(median(x["rss_kb"] for x in pre[-int(WINDOW_S * 5):])), 1),
        "rss_end_mb": round(mb(samples[-1]["rss_kb"]), 1),
        "used_before_mb": round(mb(median(x.get("used") for x in pre[-int(WINDOW_S * 5):]), False), 1),
        "used_end_mb": round(mb(samples[-1].get("used"), False), 1),
    }
    per_second = []
    for s in seconds:
        in_sec = [x for x in samples if s["t0"] <= x["ts"] < s["t0"] + 1]
        window = "before" if s in before else "during" if s in during else "after" if s in after else ""
        per_second.append({
            "run_id": meta["run_id"], "run": meta["run"], "target": meta["target"],
            "second": s["sec"] - first, "ops": s["ops"], "p50_ms": s["p50_ms"],
            "p99_ms": s["p99_ms"], "p999_ms": s["p999_ms"],
            "keys": in_sec[-1].get("keys") if in_sec else None,
            "rss_mb": round(mb(max(x["rss_kb"] for x in in_sec)), 1) if in_sec else None,
            "window": window,
        })  # fmt: skip
    return row, per_second


def analyse_longrun(step, bucket_s):
    meta = read_meta(step / "meta")
    start, seconds = read_seconds(step)
    samples = read_samples(step / "samples.txt")
    end = seconds[-1]["sec"]
    rows = []
    b = 0
    while b * bucket_s <= end:
        lo, hi = b * bucket_s, (b + 1) * bucket_s
        secs = [s for s in seconds if lo <= s["sec"] < hi and s["sec"] < end]
        smp = [x for x in samples if start + lo <= x["ts"] < start + hi]
        if len(secs) >= bucket_s // 2:
            rows.append({
                "run_id": meta["run_id"], "run": meta["run"], "target": meta["target"],
                "from_min": lo // 60, "to_min": hi // 60,
                "ops_sec": round(statistics.mean(s["ops"] for s in secs)),
                "p99_median_ms": median(s["p99_ms"] for s in secs),
                "p99_max_ms": max(s["p99_ms"] for s in secs),
                "p999_max_ms": max(s["p999_ms"] for s in secs),
                "rss_mb": round(mb(median(x["rss_kb"] for x in smp)), 1) if smp else None,
                "keys": median(x.get("keys") for x in smp),
                "used_mb": round(mb(median(x.get("used") for x in smp), False), 1) if smp else None,
                "dead_mb": (round(mb(median(x.get("dead") for x in smp), False), 1)
                            if smp and median(x.get("dead") for x in smp) is not None else None),
            })  # fmt: skip
        b += 1
    return rows


def fmt(v, digits=0):
    if v is None:
        return ""
    if isinstance(v, float) or digits:
        return f"{v:,.{digits}f}"
    return f"{v:,}"


def table(headers, body):
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in body]
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("dirs", nargs="+", type=Path)
    ap.add_argument("--no-write", action="store_true")
    ap.add_argument("--bucket", type=int, default=600, help="seconds per bucket of the long run")
    ap.add_argument("--skip", action="append", default=[], help="<dir name>/<run>/<target> to leave out")
    args = ap.parse_args()

    def skipped(d, step):
        return f"{d.name}/{step.parent.parent.name[3:]}/{step.parent.name}" in args.skip

    summary, seconds = [], []
    for d, step in steps(args.dirs, "expiry"):
        if skipped(d, step):
            continue
        row, per_second = analyse_expiry(step)
        summary.append(row)
        seconds += per_second
    buckets = []
    for d, step in steps(args.dirs, "longrun"):
        if skipped(d, step):
            continue
        buckets += analyse_longrun(step, args.bucket)
    if not summary and not buckets:
        sys.exit("no expiry or longrun step with samples.txt found")

    if summary:
        print("## expiry\n")
        print(table(
            ["target", "run", "expiring keys", "reclaimed in s", "ops/s before", "ops change while reclaiming",
             "worst second", "ops/s after", "p99 ms before", "highest p99 ms while reclaiming",
             "highest p99.9 ms while reclaiming", "p99 ms after", "RSS MB before", "RSS MB at end",
             "used_memory MB before", "at end"],
            [[r["target"], r["run"], fmt(r["expiring_keys"]),
              fmt(r["reclaim_s"], 2) if r["reclaimed"] else "not within the load",
              fmt(r["ops_before"]), fmt(r["ops_change_pct"], 1) + "%", fmt(r["worst_second_pct"], 1) + "%",
              fmt(r["ops_after"]) + (f" ({r['after_seconds']} s)" if r["after_seconds"] < WINDOW_S else ""),
              fmt(r["p99_before_ms"], 3), fmt(r["p99_during_max_ms"], 3), fmt(r["p999_during_max_ms"], 3),
              fmt(r["p99_after_ms"], 3), fmt(r["rss_before_mb"], 1), fmt(r["rss_end_mb"], 1),
              fmt(r["used_before_mb"], 1), fmt(r["used_end_mb"], 1)] for r in summary],
        ))  # fmt: skip
        print()
    if buckets:
        print(f"## longrun ({args.bucket} s buckets)\n")
        print(table(
            ["target", "run", "minutes", "ops/s", "p99 ms (median)", "p99 ms (highest)", "p99.9 ms (highest)",
             "RSS MB", "keys", "used_memory MB", "dead MB"],
            [[r["target"], r["run"], f"{r['from_min']}-{r['to_min']}", fmt(r["ops_sec"]),
              fmt(r["p99_median_ms"], 3), fmt(r["p99_max_ms"], 3), fmt(r["p999_max_ms"], 3),
              fmt(r["rss_mb"], 1), fmt(r["keys"]), fmt(r["used_mb"], 1), fmt(r["dead_mb"], 1)] for r in buckets],
        ))  # fmt: skip
        print()

    if not args.no_write:
        out = args.dirs[0]
        for name, rows in (("expiry-summary.csv", summary), ("expiry.csv", seconds), ("longrun.csv", buckets)):
            if rows:
                with open(out / name, "w", newline="") as f:
                    w = csv.DictWriter(f, fieldnames=list(rows[0]))
                    w.writeheader()
                    w.writerows(rows)


if __name__ == "__main__":
    main()
