#!/usr/bin/env python3
"""Tables of the repeat of two before/after measurements of a plain server,
from the files of this directory.

    python3 bench/baselines/2026-12-31-docker-desktop-plain-cost-repeat/tables.py

Reads results.csv of every invocation directory next to this file. Every
server is started without `--peers`. Two builds in every directory:

* `before`: `shardcoredb-base`, the commit the change starts from;
* `after`: `shardcoredb`, the merge commit of the change.

Directories `spare-*/`: the bound on the spare batches of a thread, with
4096-byte values, and with 32-byte values where the name has `-v32`; `-again`
is the second invocation of the same cell. Directories
`limit-*/`: the hard output limit looked at after every reply, 32-byte values.

Every figure is the median over the runs with the lowest and the highest run in
brackets. A ratio is the ratio of the medians; the bracket after it is the
lowest run of one build over the highest of the other, and the reverse. The
spread of a build is (highest run - lowest run) / median. A build is "ahead"
only when every run of it is above every run of the other AND the ratio
differs from 1 by more than the larger of the two spreads; everything else is
"overlap". A dagger marks a build whose memtier used 70% or more of its vCPUs
in at least one run: the cell is client-bound for that build.

Standard library only.
"""

import csv
from collections import defaultdict
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
BEFORE, AFTER = "shardcoredb-base", "shardcoredb"
NAMES = {BEFORE: "before", AFTER: "after"}
BOUND = 70.0
BUILDS, PAIRS = [BEFORE, AFTER], [(AFTER, BEFORE)]
SPARE = ["get", "set", "mixed", "mget16", "mset16"]
SMALL = ["get", "set", "mixed", "mget16"]
# (section, [(directory, title, tests, builds, pairs as (numerator, denominator))])
SECTIONS = [
    ("The bound on spare batches, 4096-byte values, 250,000 keys", [
        ("spare-4c-p16", "4 cores, pipeline 16, 4096-byte values", SPARE, BUILDS, PAIRS),
        ("spare-2c-p16", "2 cores, pipeline 16, 4096-byte values, first invocation", SPARE, BUILDS, PAIRS),
        ("spare-2c-p16-again", "2 cores, pipeline 16, 4096-byte values, second invocation", SPARE, BUILDS, PAIRS),
        ("spare-1c-p16", "1 core, pipeline 16, 4096-byte values", SMALL, BUILDS, PAIRS),
    ]),
    ("The bound on spare batches, 32-byte values, 1,000,000 keys", [
        ("spare-4c-p16-v32", "4 cores, pipeline 16, 32-byte values", SMALL, BUILDS, PAIRS),
        ("spare-2c-p16-v32", "2 cores, pipeline 16, 32-byte values, first invocation", SMALL, BUILDS, PAIRS),
        ("spare-2c-p16-v32-again", "2 cores, pipeline 16, 32-byte values, second invocation", SMALL, BUILDS, PAIRS),
    ]),
    ("The hard output limit after every reply, 32-byte values, 1,000,000 keys", [
        ("limit-4c-p16", "4 cores, pipeline 16, commands of 16 keys", ["mget16", "mset16"], BUILDS, PAIRS),
        ("limit-4c-p16-single", "4 cores, pipeline 16, commands of one key", ["get", "set"], BUILDS, PAIRS),
    ]),
]  # fmt: skip


def stat(values):
    values = [float(v) for v in values]
    return median(values), min(values), max(values)


def rng(s, digits=0):
    return f"{s[0]:,.{digits}f} [{s[1]:,.{digits}f}..{s[2]:,.{digits}f}]"


def spread(s):
    return (s[2] - s[1]) / s[0]


def verdict(a, b, name_a, name_b):
    """(ratio text, spread text, who is ahead or 'overlap')."""
    ratio = a[0] / b[0]
    noise = max(spread(a), spread(b))
    text = f"{ratio:.3f} [{a[1] / b[2]:.3f}..{a[2] / b[1]:.3f}]"
    sp = f"{spread(a) * 100:.1f}% / {spread(b) * 100:.1f}%"
    if a[1] > b[2] and ratio - 1 > noise:
        return text, sp, f"{name_a} ahead"
    if b[1] > a[2] and 1 - ratio > noise:
        return text, sp, f"{name_b} ahead"
    return text, sp, "overlap"


def cell(name, title, tests, builds, pairs):
    path = HERE / name / "results.csv"
    if not path.exists():
        return []
    by = defaultdict(lambda: defaultdict(list))
    with path.open(newline="") as f:
        for r in csv.DictReader(f):
            by[r["test"]][r["target"]].append(r)
    out = [f"\n### {title} ({len(by[tests[0]][AFTER])} runs per build)\n"]
    head = "| test | " + " | ".join(NAMES[b] for b in builds)
    for x, y in pairs:
        head += f" | {NAMES[x]} / {NAMES[y]} | spread {NAMES[x]} / {NAMES[y]} | "
    out.append(head + " |")
    out.append("|---|" + "---:|" * len(builds) + "---:|---:|---|" * len(pairs))
    for test in tests:
        g = by.get(test)
        if not g:
            continue
        s = {t: stat(r["ops_sec"] for r in g[t]) for t in builds}
        dagger = {t: " †" if max(float(r["client_cpu_pct"]) for r in g[t]) >= BOUND else "" for t in builds}
        row = f"| {test} | " + " | ".join(rng(s[t]) + dagger[t] for t in builds)
        for x, y in pairs:
            v = verdict(s[x], s[y], NAMES[x], NAMES[y])
            row += f" | {v[0]} | {v[1]} | {v[2]}"
        out.append(row + " |")
    out.append("")
    out.append("| test | build | p50 ms | p99 ms | p99.9 ms | RSS MB | server CPU, cores | memtier CPU, median (max) |")
    out.append("|---|---|---:|---:|---:|---:|---:|---:|")
    for test in tests:
        g = by.get(test)
        if not g:
            continue
        for t in builds:
            client = [float(r["client_cpu_pct"]) for r in g[t]]
            col = lambda c, d: rng(stat(r[c] for r in g[t]), d)  # noqa: E731
            out.append(f"| {test} | {NAMES[t]} | {col('p50_ms', 3)} | {col('p99_ms', 3)} | {col('p999_ms', 3)} "
                       f"| {col('rss_mb', 1)} | {col('server_cpu_cores', 2)} | {median(client):.0f}% ({max(client):.0f}%) |")  # fmt: skip
    return out


def main():
    out = ["# A plain server before and after two changes, measured again\n",
           "Output of `tables.py`. Throughput in commands per second."]  # fmt: skip
    for title, cells in SECTIONS:
        body = [line for c in cells for line in cell(*c)]
        if body:
            out += [f"\n## {title}", *body]
    print("\n".join(out))


if __name__ == "__main__":
    main()
