#!/usr/bin/env python3
"""Print every table published from this baseline, computed from its results.csv files.

Usage: python3 bench/baselines/2026-12-22-docker-desktop-2c/tables.py

Median over the runs of a row; spread = (max - min) / mean over those runs. Two
rows "overlap" when the ranges [min, max] of their runs have a value in common.
Standard library only.
"""

import csv
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
PIPELINES = ["1", "16"]
TESTS = ["get", "set", "mixed", "incr", "setnx", "overwrite"]
CURRENT, PREVIOUS = "shardcoredb", "shardcoredb-previous"
TARGETS = [CURRENT, PREVIOUS, "valkey", "dragonfly"]
SERVERS = [CURRENT, "valkey", "dragonfly"]  # the three servers; PREVIOUS is a second build of the first
NUMERIC = ["ops_sec", "p50_ms", "p99_ms", "p999_ms", "max_ms", "rss_mb", "rss_peak_mb",
           "server_cpu_cores", "client_cpu_pct"]  # fmt: skip


def load(pipeline):
    with (HERE / f"pipeline-{pipeline}" / "results.csv").open(newline="") as f:
        rows = list(csv.DictReader(f))
    # The runs predate the project's current name: the build whose name plus "-previous"
    # is also a target is this server, under the name it had then.
    names = {r["target"] for r in rows}
    recorded = next(t for t in names if t + "-previous" in names)
    renamed = {recorded: CURRENT, recorded + "-previous": PREVIOUS}
    for row in rows:
        row["target"] = renamed.get(row["target"], row["target"])
        for field in NUMERIC:
            row[field] = float(row[field])
    return rows


def values(rows, target, test, field):
    return [r[field] for r in rows if r["target"] == target and r["test"] == test]


def spread(vals):
    return 100 * (max(vals) - min(vals)) / (sum(vals) / len(vals))


def overlap(a, b):
    return min(a) <= max(b) and min(b) <= max(a)


def table(headers, body):
    print("| " + " | ".join(headers) + " |")
    print("|" + "|".join("---" if i == 0 else "---:" for i in range(len(headers))) + "|")
    for line in body:
        print("| " + " | ".join(str(c) for c in line) + " |")
    print()


def main():
    data = {p: load(p) for p in PIPELINES}

    for p in PIPELINES:
        rows = data[p]
        runs = len(values(rows, CURRENT, "get", "ops_sec"))
        print(f"## Pipeline {p}: ops/s, median of {runs} runs\n")
        body = []
        for target in TARGETS:
            body.append([f"`{target}`"] + [f"{median(values(rows, target, t, 'ops_sec')):,.0f}" for t in TESTS])
        for other in SERVERS[1:]:
            body.append([f"`{CURRENT}` / `{other}`"] + [
                f"{median(values(rows, CURRENT, t, 'ops_sec')) / median(values(rows, other, t, 'ops_sec')):.2f}"
                for t in TESTS])  # fmt: skip
        table([""] + TESTS, body)

        for test in TESTS:
            print(f"### Pipeline {p}, {test}\n")
            body = []
            for target in TARGETS:
                ops = values(rows, target, test, "ops_sec")
                tail = values(rows, target, test, "p999_ms")
                body.append([
                    f"`{target}`",
                    f"{median(ops):,.0f}",
                    f"{spread(ops):.1f}%",
                    f"{median(values(rows, target, test, 'p50_ms')):.3f}",
                    f"{median(values(rows, target, test, 'p99_ms')):.3f}",
                    f"{median(tail):.3f}",
                    f"{spread(tail):.0f}%",
                    f"{median(values(rows, target, test, 'server_cpu_cores')):.2f}",
                    f"{median(values(rows, target, test, 'client_cpu_pct')):.0f}%",
                ])  # fmt: skip
            table(["", "ops/s", "ops/s spread", "p50 ms", "p99 ms", "p99.9 ms", "p99.9 spread",
                   "server CPU (cores)", "client CPU"], body)  # fmt: skip

    print("## Current engine against previous engine\n")
    body = []
    for p in PIPELINES:
        for test in TESTS:
            cur = values(data[p], CURRENT, test, "ops_sec")
            prev = values(data[p], PREVIOUS, test, "ops_sec")
            diff = 100 * (median(cur) / median(prev) - 1)
            body.append([
                f"{p}, {test}", f"{median(cur):,.0f}", f"{median(prev):,.0f}", f"{diff:+.1f}%",
                f"{min(cur):,.0f} to {max(cur):,.0f} ({spread(cur):.1f}%)",
                f"{min(prev):,.0f} to {max(prev):,.0f} ({spread(prev):.1f}%)",
                "yes" if overlap(cur, prev) else "**no**",
            ])  # fmt: skip
    table(["pipeline, test", "current ops/s", "previous ops/s", "difference", "current, runs (spread)",
           "previous, runs (spread)", "runs overlap"], body)  # fmt: skip

    print("## Current engine against previous engine, p99.9 ms\n")
    body = []
    for p in PIPELINES:
        for test in TESTS:
            cur = values(data[p], CURRENT, test, "p999_ms")
            prev = values(data[p], PREVIOUS, test, "p999_ms")
            body.append([
                f"{p}, {test}", f"{median(cur):.3f}", f"{median(prev):.3f}",
                f"{min(cur):.3f} to {max(cur):.3f}", f"{min(prev):.3f} to {max(prev):.3f}",
                "yes" if overlap(cur, prev) else "**no**",
            ])  # fmt: skip
    table(["pipeline, test", "current", "previous", "current, runs", "previous, runs", "runs overlap"], body)

    print("## The three servers: order by median ops/s, and whether the runs overlap\n")
    body = []
    for p in PIPELINES:
        for test in TESTS:
            runs = {t: values(data[p], t, test, "ops_sec") for t in SERVERS}
            ranked = sorted(SERVERS, key=lambda t: -median(runs[t]))
            body.append([
                f"{p}, {test}",
                " > ".join(f"`{t}`" for t in ranked),
                "yes" if overlap(runs[ranked[0]], runs[ranked[1]]) else "no",
                "yes" if overlap(runs[ranked[1]], runs[ranked[2]]) else "no",
            ])  # fmt: skip
    table(["pipeline, test", "order by median", "first and second overlap", "second and third overlap"], body)

    # Last column: a server whose highest run is below the lowest run of both others.
    print("## The three servers: p99.9 ms, runs, and whether they overlap\n")
    body = []
    for p in PIPELINES:
        for test in TESTS:
            runs = {t: values(data[p], t, test, "p999_ms") for t in SERVERS}
            ranked = sorted(SERVERS, key=lambda t: median(runs[t]))
            separated = max(runs[ranked[0]]) < min(min(runs[ranked[1]]), min(runs[ranked[2]]))
            body.append([f"{p}, {test}"] + [
                f"{median(runs[t]):.3f} ({min(runs[t]):.3f} to {max(runs[t]):.3f})" for t in SERVERS
            ] + [f"`{ranked[0]}`" if separated else "none"])  # fmt: skip
    table(["pipeline, test"] + [f"`{t}`" for t in SERVERS] + ["lowest in every run"], body)

    print("## Client CPU: lowest and highest median over the tests\n")
    body = []
    for target in TARGETS:
        line = [f"`{target}`"]
        for p in PIPELINES:
            meds = [median(values(data[p], target, t, "client_cpu_pct")) for t in TESTS]
            top = max(max(values(data[p], target, t, "client_cpu_pct")) for t in TESTS)
            line += [f"{min(meds):.0f}% to {max(meds):.0f}%", f"{top:.0f}%"]
        body.append(line)
    table(["", "pipeline 1, medians", "pipeline 1, highest run", "pipeline 16, medians",
           "pipeline 16, highest run"], body)  # fmt: skip

    print("## overwrite: memory of the two ShardcoreDB builds\n")
    body = []
    for p in PIPELINES:
        info = {}
        for line in (HERE / f"pipeline-{p}" / "info-memory.txt").read_text().splitlines():
            run_id, step, when, *fields = line.split()
            info[(run_id, step, when)] = dict(f.split(":", 1) for f in fields)
        for row in data[p]:
            if row["test"] != "overwrite" or row["target"] not in (CURRENT, PREVIOUS):
                continue
            before = info[(row["run_id"], "overwrite", "before")]
            after = info[(row["run_id"], "overwrite", "after")]
            line = [f"{p}", f"`{row['target']}`", row["run_id"], f"{row['ops_sec']:,.0f}",
                    f"{row['rss_mb']:.0f}", f"{row['rss_peak_mb']:.0f}"]  # fmt: skip
            for state in (before, after):
                if "log_segments" in state:
                    live, dead = int(state["log_live_bytes"]), int(state["log_dead_bytes"])
                    held = int(state["log_segments"]) * 1024 * 1024
                    line += [f"{live / 1e6:.1f}", f"{dead / 1e6:.1f}", state["log_segments"],
                             f"{100 * dead / held:.1f}%"]  # fmt: skip
                else:
                    line += ["", "", "", ""]
            body.append(line)
    table(["pipeline", "build", "run", "ops/s", "RSS after MB", "RSS peak MB",
           "live MB before", "dead MB before", "segments before", "dead / log before",
           "live MB after", "dead MB after", "segments after", "dead / log after"], body)  # fmt: skip
    print("live and dead are log_live_bytes and log_dead_bytes in 10^6 bytes; the log holds")
    print("log_segments x 1 MiB. RSS is in MiB.")


if __name__ == "__main__":
    main()
