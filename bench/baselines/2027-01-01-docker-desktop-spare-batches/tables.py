#!/usr/bin/env python3
"""Tables of the builds of a plain server around the bound on spare batches.

    python3 bench/baselines/2027-01-01-docker-desktop-spare-batches/tables.py

Reads results.csv of every invocation directory next to this file, and
memory.tsv of the memory directories. Every server is started without
`--peers`. The builds (README.md has their commits and the sha256 of the
binaries); the byte figures are what a thread may keep of emptied batches:

* `old`: no bound in bytes, 64 batches of up to 1 MiB (as before #97);
* `main`: 4 MiB;
* `8 MiB`, `16 MiB`: main with only the constant raised;
* `hand-back`: 16 MiB, and surplus batches go back to their thread (the change).

Every figure is the median over the runs with the lowest and the highest run in
brackets. A ratio is the ratio of the medians; the bracket after it is the
lowest run of one build over the highest of the other, and the reverse. The
spread of a build is (highest run - lowest run) / median. A build is "ahead"
only when every run of it is above every run of the other AND the ratio
differs from 1 by more than the larger of the two spreads; everything else is
"overlap". "Rounds above" counts the rounds of the invocation in which the first
build of the pair had the higher throughput; it is not part of that verdict. A dagger marks a build whose memtier used 70% or more of its vCPUs
in at least one run: the cell is client-bound for that build.

Standard library only.
"""

import csv
from collections import defaultdict
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
OLD, MAIN, C8, C16, HB = "old", "main", "8 MiB", "16 MiB", "hand-back"
ORDER = [OLD, MAIN, C8, C16, HB]
# Pairs as (numerator, denominator), for the builds a directory has.
PAIRS = [(MAIN, OLD), (C8, OLD), (C16, OLD), (HB, OLD), (C8, MAIN), (C16, MAIN), (HB, MAIN), (HB, C8)]
BOUND = 70.0
V4096 = "4 cores, pipeline 16, 4096-byte values, 250,000 keys"
# (directory, title, the build behind each target of run.sh)
CELLS = [
    ("4c-p16-v4096-1", f"{V4096}, first",
     {"shardcoredb-base2": OLD, "shardcoredb-base": MAIN, "shardcoredb-base3": C16, "shardcoredb": HB}),
    ("4c-p16-v4096-2", f"{V4096}, second", {"shardcoredb-base": MAIN, "shardcoredb-base3": C8, "shardcoredb": C16}),
    ("4c-p16-v4096-3", f"{V4096}, third",
     {"shardcoredb-base2": OLD, "shardcoredb-base": MAIN, "shardcoredb-base3": C8, "shardcoredb": HB}),
]  # fmt: skip
# The names of the builds in memory.tsv.
MEMORY_NAMES = {"old": OLD, "main": MAIN, "const8": C8, "const16": C16, "change": HB, "hand-back": HB}
MEMORY = [("memory-1", f"{V4096}, first"), ("memory-2", f"{V4096}, second"), ("memory-3", f"{V4096}, third")]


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


def cell(name, title, names):
    path = HERE / name / "results.csv"
    if not path.exists():
        return []
    by = defaultdict(lambda: defaultdict(list))
    tests = []
    with path.open(newline="") as f:
        for r in csv.DictReader(f):
            if r["test"] in ("load", "warmup"):
                continue
            by[r["test"]][names[r["target"]]].append(r)
            if r["test"] not in tests:
                tests.append(r["test"])
    builds = [t for t in ORDER if t in by[tests[0]]]
    pairs = [(x, y) for x, y in PAIRS if x in builds and y in builds]
    out = [f"\n### {title} ({len(by[tests[0]][builds[0]])} runs per build)\n"]
    out.append("| test | " + " | ".join(builds) + " |")
    out.append("|---|" + "---:|" * len(builds))
    stats = {}
    for test in tests:
        g = by[test]
        s = {t: stat(r["ops_sec"] for r in g[t]) for t in builds}
        stats[test] = s
        dagger = {t: " †" if max(float(r["client_cpu_pct"]) for r in g[t]) >= BOUND else "" for t in builds}
        out.append(f"| {test} | " + " | ".join(rng(s[t]) + dagger[t] for t in builds) + " |")
    out.append("")
    out.append("| test | pair | ratio | spreads | rounds above | |")
    out.append("|---|---|---:|---:|---:|---|")
    for test in tests:
        for x, y in pairs:
            v = verdict(stats[test][x], stats[test][y], x, y)
            a, b = ({r["run"]: float(r["ops_sec"]) for r in by[test][t]} for t in (x, y))
            above = sum(a[run] > b[run] for run in a)
            out.append(f"| {test} | {x} / {y} | {v[0]} | {v[1]} | {above} of {len(a)} | {v[2]} |")
    out.append("")
    out.append("| test | build | p50 ms | p99 ms | p99.9 ms | RSS MB | server CPU, cores | server user, µs per command | server kernel, µs per command | memtier CPU, median (max) |")
    out.append("|---|---|" + "---:|" * 8)
    for test in tests:
        g = by[test]
        for t in builds:
            client = [float(r["client_cpu_pct"]) for r in g[t]]
            col = lambda c, d: rng(stat(r[c] for r in g[t]), d)  # noqa: E731
            per = lambda c: rng(stat(float(r[c]) / float(r["ops_sec"]) * 1e6 for r in g[t]), 2)  # noqa: E731
            out.append(f"| {test} | {t} | {col('p50_ms', 3)} | {col('p99_ms', 3)} | {col('p999_ms', 3)} "
                       f"| {col('rss_mb', 1)} | {col('server_cpu_cores', 2)} "
                       f"| {per('server_user_cores')} | {per('server_sys_cores')} | {median(client):.0f}% ({max(client):.0f}%) |")  # fmt: skip
    return out


def memory(name, title):
    path = HERE / name / "memory.tsv"
    if not path.exists():
        return []
    rows = defaultdict(lambda: defaultdict(list))
    steps, builds = [], []
    with path.open(newline="") as f:
        for r in csv.DictReader(f, delimiter="\t"):
            build = MEMORY_NAMES[r["build"]]
            rows[r["step"]][build].append(r)
            if r["step"] not in steps:
                steps.append(r["step"])
            if build not in builds:
                builds.append(build)
    order = [b for b in ORDER if b in builds]
    rounds = len(rows[steps[0]][order[0]])
    out = [f"\n### {title} ({rounds} round{'s' if rounds != 1 else ''} per build)\n"]
    out.append("Resident size of the server in MiB: the highest of the samples taken twice a second")
    out.append("during a step, and for `after-10s` the one sample 10 s after the last step ended.\n")
    out.append("| step | " + " | ".join(order) + " |")
    out.append("|---|" + "---:|" * len(order))
    for step in steps:
        cols = [rng(stat(int(r["rss_peak_kb"]) / 1024 for r in rows[step][b]), 1) for b in order]
        out.append(f"| {step} | " + " | ".join(cols) + " |")
    return out


def main():
    out = ["# A plain server and the bound on spare batches\n",
           "Output of `tables.py`. Throughput in commands per second."]  # fmt: skip
    body = [line for c in CELLS for line in cell(*c)]
    if body:
        out += ["\n## Throughput", *body]
    body = [line for c in MEMORY for line in memory(*c)]
    if body:
        out += ["\n## Memory", *body]
    print("\n".join(out))


if __name__ == "__main__":
    main()
