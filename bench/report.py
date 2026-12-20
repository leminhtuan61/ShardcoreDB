#!/usr/bin/env python3
"""Turn the raw artifacts written by bench/run.sh into results.csv + summary.md.

Usage: report.py <results-dir>                  write results.csv + summary.md, print the table
       report.py <results-dir> <results-dir>... print one combined table across invocations

One CSV row per (run, target, test). The summary shows the median across runs
and the run-to-run spread, (max - min) / mean, so instability is visible rather
than averaged away. Standard library only.
"""

import csv
import json
import sys
from collections import defaultdict
from statistics import median
from pathlib import Path

CLK_TCK = 100  # Linux USER_HZ; /proc/<pid>/stat utime/stime are in these ticks
CLIENT_SATURATION_PCT = 85.0
TEST_ORDER = ["get", "set", "mixed", "incr", "setnx"]
# memtier clamps latency samples to its HDR histogram ceiling. A max pinned at
# this value is longer than a whole test, so it is a measurement artifact, not a
# response time. Seen in ~1 run in 10 inside the Docker Desktop VM; cause unknown.
MEMTIER_HDR_CEILING_MS = 603979.775

FIELDS = [
    "run_id", "run", "target", "image", "test",
    "ops_sec", "p50_ms", "p99_ms", "p999_ms", "max_ms", "misses_sec",
    "rss_mb", "rss_peak_mb", "rss_empty_mb",
    "server_cpu_cores", "client_cpu_cores", "client_cpu_pct",
    "duration_s", "server_cpus", "server_ncpu", "server_threads", "client_cpus",
    "threads", "clients", "conns", "pipeline", "key_bytes", "value_bytes", "keys",
]  # fmt: skip


def read_meta(path):
    return dict(line.split("=", 1) for line in path.read_text().splitlines() if "=" in line)


def read_snapshot(path):
    """Sum RSS/HWM (kB) and CPU ticks over the server's processes."""
    snap = {"rss_kb": 0, "hwm_kb": 0, "ticks": 0, "ts": 0.0}
    for line in path.read_text().splitlines():
        parts = line.split()
        if not parts:
            continue
        if parts[0] == "VmRSS:":
            snap["rss_kb"] += int(parts[1])
        elif parts[0] == "VmHWM:":
            snap["hwm_kb"] += int(parts[1])
        elif parts[0] == "TICKS":
            snap["ticks"] += int(parts[1]) + int(parts[2])
        elif parts[0] == "TS":
            snap["ts"] = float(parts[1])
    return snap


def parse_time(text):
    """'1m23.456s' (shell `times` format) -> seconds."""
    minutes, seconds = text.rstrip("s").split("m")
    return int(minutes) * 60 + float(seconds)


def read_client_times(path):
    """Return (cpu_seconds, wall_seconds) of the memtier process."""
    lines = path.read_text().splitlines()
    # `times` prints: line 1 = the shell itself, line 2 = its children (memtier).
    cpu = sum(parse_time(t) for t in lines[1].split())
    wall = lines[2].split()
    return cpu, float(wall[2]) - float(wall[1])


def collect(results_dir):
    rows = []
    for meta_path in sorted(results_dir.glob("run*/*/*/meta")):
        step = meta_path.parent
        meta = read_meta(meta_path)
        totals = json.loads((step / "memtier.json").read_text())["ALL STATS"]["Totals"]
        pct = totals["Percentile Latencies"]
        before = read_snapshot(step / "server.before")
        after = read_snapshot(step / "server.after")
        empty = read_snapshot(step.parent / "server.empty")
        client_cpu, client_wall = read_client_times(step / "client.times")
        server_wall = after["ts"] - before["ts"]
        client_cores = client_cpu / client_wall
        rows.append({
            **{k: meta[k] for k in FIELDS if k in meta},
            "ops_sec": round(totals["Ops/sec"], 1),
            "p50_ms": round(pct["p50.00"], 4),
            "p99_ms": round(pct["p99.00"], 4),
            "p999_ms": round(pct["p99.90"], 4),
            # No mean latency on purpose: memtier's "Average Latency" is wrecked by a
            # single bogus sample (see MEMTIER_HDR_CEILING_MS); percentiles are not.
            "max_ms": round(totals["Max Latency"], 3),
            "misses_sec": round(totals.get("Misses/sec", 0.0), 1),
            "rss_mb": round(after["rss_kb"] / 1024, 1),
            "rss_peak_mb": round(after["hwm_kb"] / 1024, 1),
            "rss_empty_mb": round(empty["rss_kb"] / 1024, 1),
            "server_cpu_cores": round((after["ticks"] - before["ticks"]) / CLK_TCK / server_wall, 2),
            "client_cpu_cores": round(client_cores, 2),
            "client_cpu_pct": round(100 * client_cores / int(meta["client_ncpu"]), 1),
            "duration_s": round(client_wall, 1),
        })  # fmt: skip
    return rows


def collect_skipped(results_dir):
    """Tests run.sh skipped: (target, test, server reply), once per target and test."""
    found = {}
    for path in sorted(results_dir.glob("run*/*/*.skipped")):
        found[(path.parent.name, path.name[: -len(".skipped")])] = path.read_text().strip()
    return [(target, test, reply) for (target, test), reply in found.items()]


def mean(values):
    return sum(values) / len(values)


def spread_pct(values):
    """Run-to-run spread: (max - min) / mean, in percent. None with one run."""
    if len(values) < 2 or mean(values) == 0:
        return None
    return 100 * (max(values) - min(values)) / mean(values)


def fmt_spread(values):
    spread = spread_pct(values)
    return "n/a" if spread is None else f"±{spread / 2:.1f}% ({spread:.1f}%)"


def table(headers, body):
    out = ["| " + " | ".join(headers) + " |", "|" + "|".join("---" for _ in headers) + "|"]
    out += ["| " + " | ".join(str(c) for c in line) + " |" for line in body]
    return "\n".join(out)


def summarize(rows, env_text, skipped=()):
    groups = defaultdict(list)
    for row in rows:
        groups[(row["test"], row["target"])].append(row)
    targets = list(dict.fromkeys(r["target"] for r in rows))
    seen = {r["test"] for r in rows} - {"load"}
    tests = [t for t in TEST_ORDER if t in seen] + sorted(seen - set(TEST_ORDER))
    runs = len({(r["run_id"], r["run"]) for r in rows})
    first = rows[0]

    out = [
        "# Baseline " + " + ".join(dict.fromkeys(r["run_id"] for r in rows)),
        "",
        f"{runs} run(s); key {first['key_bytes']}B, value {first['value_bytes']}B, "
        f"{int(first['keys']):,} keys with TTL; {first['conns']} connections "
        f"({first['threads']} threads x {first['clients']}), pipeline {first['pipeline']}; "
        f"client cpus {first['client_cpus']}. Each row shows the cpuset its server was "
        "pinned to and its thread setting (io-threads for Redis/Valkey, shard "
        "threads for the others).",
        "",
        "Values are the median over runs. Spread = half-range as ±%, with the full "
        "(max-min)/mean in parentheses.",
    ]
    if skipped:
        out += ["", "Not run, because the server does not implement the command:", ""]
        out += [f"- {target}/{test}: server replied `{reply}`" for target, test, reply in skipped]

    warnings = []
    for test in tests:
        body = []
        for target in targets:
            g = groups.get((test, target))
            if not g:
                continue
            ops = [r["ops_sec"] for r in g]
            p999 = [r["p999_ms"] for r in g]
            client_pct = max(r["client_cpu_pct"] for r in g)
            if client_pct >= CLIENT_SATURATION_PCT:
                warnings.append(
                    f"{target}/{test}: memtier used {client_pct:.0f}% of its cores - the "
                    "client is the bottleneck, this row understates the server."
                )
            bogus = sum(1 for r in g if r["max_ms"] >= MEMTIER_HDR_CEILING_MS)
            if bogus:
                warnings.append(
                    f"{target}/{test}: {bogus} of {len(g)} run(s) contain a latency sample "
                    "pinned at memtier's histogram ceiling (max_ms = 603979.775). "
                    "Percentiles are unaffected; any mean latency for these runs is not."
                )
            misses = max(r["misses_sec"] for r in g)
            if test == "get" and misses > 0:
                warnings.append(f"{target}/get: {misses:.0f} misses/s - keyspace not fully loaded?")
            body.append([
                target,
                g[0]["server_cpus"],
                g[0]["server_threads"],
                f"{median(ops):,.0f}",
                f"{median(ops) / int(g[0]['server_ncpu']):,.0f}",
                fmt_spread(ops),
                f"{median([r['p50_ms'] for r in g]):.3f}",
                f"{median([r['p99_ms'] for r in g]):.3f}",
                f"{median(p999):.3f}",
                fmt_spread(p999),
                f"{median([r['rss_mb'] for r in g]):.0f}",
                f"{median([r['server_cpu_cores'] for r in g]):.2f}",
                f"{median([r['client_cpu_pct'] for r in g]):.0f}%",
            ])  # fmt: skip
        out += ["", f"## {test}", "", table(
            ["target", "cpus", "threads", "ops/s", "ops/s per core", "ops/s spread", "p50 ms", "p99 ms", "p99.9 ms",
             "p99.9 spread", "RSS MB", "server CPU (cores)", "client CPU"],
            body)]  # fmt: skip

    body = []
    for target in targets:
        g = groups.get(("load", target))
        if not g:
            continue
        per_key = [(r["rss_mb"] - r["rss_empty_mb"]) * 1024 * 1024 / int(r["keys"]) for r in g]
        body.append([
            target,
            f"{median([r['rss_empty_mb'] for r in g]):.1f}",
            f"{median([r['rss_mb'] for r in g]):.1f}",
            f"{median(per_key):.0f}",
            fmt_spread(per_key),
            f"{median([r['ops_sec'] for r in g]):,.0f}",
        ])  # fmt: skip
    if body:
        out += ["", "## memory after load", "", table(
            ["target", "RSS empty MB", "RSS loaded MB", "bytes/key (RSS delta)",
             "bytes/key spread", "load ops/s"],
            body),
            "",
            "bytes/key = (RSS after load - RSS empty) / keys. It includes allocator "
            "slack and per-thread preallocation, so treat it as an upper bound.",
        ]  # fmt: skip

    if warnings:
        out += ["", "## warnings", ""] + [f"- {w}" for w in dict.fromkeys(warnings)]
    out += ["", "## environment", "", "```", env_text.rstrip(), "```", ""]
    return "\n".join(out)


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    if len(sys.argv) > 2:
        # Several invocations: print one combined summary (spread then covers
        # every run of every invocation); the per-invocation files stay as they are.
        dirs = [Path(a) for a in sys.argv[1:]]
        rows = [row for d in dirs for row in collect(d)]
        if not rows:
            sys.exit("no results found")
        env_path = dirs[0] / "env.txt"
        skipped = list(dict.fromkeys(s for d in dirs for s in collect_skipped(d)))
        print(summarize(rows, env_path.read_text() if env_path.exists() else "", skipped))
        return
    results_dir = Path(sys.argv[1])
    rows = collect(results_dir)
    if not rows:
        sys.exit(f"no results found under {results_dir}")
    with (results_dir / "results.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    env_path = results_dir / "env.txt"
    summary = summarize(
        rows, env_path.read_text() if env_path.exists() else "", collect_skipped(results_dir)
    )
    (results_dir / "summary.md").write_text(summary)
    print(summary)
    print(f"raw CSV: {results_dir / 'results.csv'}")


if __name__ == "__main__":
    main()
