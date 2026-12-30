#!/usr/bin/env python3
"""Tables of the combined round, from the committed files of this directory.

    python3 bench/baselines/2026-12-30-docker-desktop-combined/tables.py

Reads results.csv of every invocation directory next to this file and prints markdown:

* throughput per cell (server cores and pipeline depth): the current `main`
  (`shardcoredb`), the build before the four changes (`shardcoredb-base`) and Valkey, with
  the two ratios;
* latency, memory and CPU of every server in every cell;
* memory after the load of 1,000,000 keys, the churn steps, and the cell after deletes.

Every figure is the median over the runs with the lowest and the highest run in brackets.
A ratio is the ratio of the medians; the bracket after it is the lowest run of one server
over the highest of the other, and the reverse. The spread of a server is (highest run -
lowest run) / median. A difference counts ("ranked") only when every run of one server is
above every run of the other AND the ratio differs from 1 by more than the larger of the
two spreads; everything else is "overlap". A dagger marks a server whose memtier used 70%
or more of its vCPUs in at least one run: the cell is client-bound for that server.

Standard library only.
"""
import csv
import re
from collections import defaultdict
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
MAIN, BASE = "shardcoredb", "shardcoredb-base"
TESTS = ["get", "set", "mixed", "mget16", "get-zipf-e1.5", "get-hot", "mixed-hot", "mset16"]
BOUND = 70.0
DAGGER = " †"


def rows_of(d):
    with (d / "results.csv").open(newline="") as f:
        return list(csv.DictReader(f))


def stat(values):
    values = [float(v) for v in values]
    return median(values), min(values), max(values)


def rng(s, digits=0):
    return f"{s[0]:,.{digits}f} [{s[1]:,.{digits}f}..{s[2]:,.{digits}f}]"


def spread(s):
    return (s[2] - s[1]) / s[0]


def bound(rows):
    return max(float(r["client_cpu_pct"]) for r in rows) >= BOUND


def verdict(a, b, name_a, name_b):
    """(ratio text, spread text, who is ahead or 'overlap')."""
    ratio = a[0] / b[0]
    noise = max(spread(a), spread(b))
    text = f"{ratio:.2f} [{a[1] / b[2]:.2f}..{a[2] / b[1]:.2f}]"
    sp = f"{spread(a) * 100:.1f}% / {spread(b) * 100:.1f}%"
    if a[1] > b[2] and ratio - 1 > noise:
        return text, sp, name_a
    if b[1] > a[2] and 1 - ratio > noise:
        return text, sp, f"**{name_b}**"
    return text, sp, "overlap"


def throughput_cells():
    out = []
    for cores in (1, 2, 4):
        for p in (1, 16):
            d = HERE / f"{cores}c-p{p}"
            if not (d / "results.csv").exists():
                continue
            by = defaultdict(lambda: defaultdict(list))
            for r in rows_of(d):
                by[r["test"]][r["target"]].append(r)
            valkey = next(t for t in by["get"] if t.startswith("valkey"))
            out.append(f"\n### {cores} core{'s' if cores > 1 else ''}, pipeline {p}\n")
            out.append(f"| test | `main` | base | `{valkey}` | `main` / base | spread `main` / base | ahead "
                       f"| `main` / Valkey | spread `main` / Valkey | ahead |")
            out.append("|---|---:|---:|---:|---:|---:|---|---:|---:|---|")
            for test in TESTS:
                g = by.get(test, {})
                if MAIN not in g:
                    continue
                a = stat(r["ops_sec"] for r in g[MAIN])
                cell = lambda t: rng(stat(r["ops_sec"] for r in g[t])) + (DAGGER if bound(g[t]) else "")
                if BASE in g:
                    vb = verdict(a, stat(r["ops_sec"] for r in g[BASE]), "`main`", "base")
                    base = cell(BASE)
                else:
                    vb, base = ("", "", "not in the base build"), "no `MSET`"
                vv = verdict(a, stat(r["ops_sec"] for r in g[valkey]), "`main`", "Valkey")
                out.append(f"| {test} | {cell(MAIN)} | {base} | {cell(valkey)} | {vb[0]} | {vb[1]} | {vb[2]} "
                           f"| {vv[0]} | {vv[1]} | {vv[2]} |")
            out.append("")
            out.append("| test | server | p50 ms | p99 ms | p99.9 ms | RSS MB | server CPU, cores | memtier CPU, median (max) |")
            out.append("|---|---|---:|---:|---:|---:|---:|---:|")
            for test in TESTS:
                g = by.get(test, {})
                for t in (MAIN, BASE, valkey):
                    if t not in g:
                        continue
                    client = [float(r["client_cpu_pct"]) for r in g[t]]
                    out.append(
                        f"| {test} | `{t}` | {rng(stat(r['p50_ms'] for r in g[t]), 3)} "
                        f"| {rng(stat(r['p99_ms'] for r in g[t]), 3)} | {rng(stat(r['p999_ms'] for r in g[t]), 3)} "
                        f"| {median(float(r['rss_mb']) for r in g[t]):,.0f} "
                        f"| {median(float(r['server_cpu_cores']) for r in g[t]):.2f} "
                        f"| {median(client):.0f}% ({max(client):.0f}%){DAGGER if max(client) >= BOUND else ''} |")
    return "\n".join(out)


def used_memory(text):
    m = re.search(r"^used_memory:(\d+)", text, re.M)
    return int(m.group(1)) if m else None


def info_blocks(d):
    """info-memory.txt: '== <run>/<target>/<step>' headers, each followed by INFO memory."""
    blocks, key = {}, None
    for line in (d / "info-memory.txt").read_text().splitlines():
        if line.startswith("== "):
            key = line[3:].strip()
            blocks[key] = ""
        elif key:
            blocks[key] += line + "\n"
    return blocks


def load_memory():
    out = ["\n### Memory after the load of 1,000,000 keys (throughput invocations)\n",
           "RSS of the server after the load step minus its RSS when empty, and `used_memory` right after the "
           "load, values of 32 bytes of one repeated byte, keys with a TTL; 3 runs per server and cell.\n",
           "| cell | server | RSS after load, MB | RSS empty, MB | bytes per key (RSS) | `used_memory`, MB |",
           "|---|---|---:|---:|---:|---:|"]
    for cores in (1, 2, 4):
        for p in (1, 16):
            d = HERE / f"{cores}c-p{p}"
            if not (d / "results.csv").exists():
                continue
            per = defaultdict(list)
            for r in rows_of(d):
                if r["test"] == "load":
                    per[r["target"]].append(r)
            info = info_blocks(d) if (d / "info-memory.txt").exists() else {}
            for t in sorted(per, key=lambda t: (t != MAIN, t)):
                g = per[t]
                bpk = stat((float(r["rss_mb"]) - float(r["rss_empty_mb"])) * 2**20 / float(r["keys"]) for r in g)
                used = [used_memory(v) for k, v in info.items() if k.split("/")[1] == t and k.endswith("/load")]
                used = [u / 2**20 for u in used if u]
                out.append(f"| {cores}c p{p} | `{t}` | {rng(stat(r['rss_mb'] for r in g), 1)} "
                           f"| {median(float(r['rss_empty_mb']) for r in g):.1f} | {rng(bpk, 1)} "
                           f"| {rng(stat(used), 1) if used else ''} |")
    return "\n".join(out)


def memory_suite():
    out = []
    d = HERE / "mem-static"
    if (d / "results.csv").exists():
        out += ["\n### Memory suite: 1,000,000 keys on a fresh store\n",
                "| cell | server | repeats | memory by RSS, MiB | bytes per key (RSS) | memory by `used_memory`, MiB "
                "| bytes per key (`used_memory`) |", "|---|---|---:|---:|---:|---:|---:|"]
        per = defaultdict(list)
        for r in rows_of(d):
            per[(r["cell"], r["target"])].append(r)
        for (cell, t), g in sorted(per.items(), key=lambda kv: (kv[0][0], kv[0][1] != MAIN)):
            out.append(f"| {cell} | `{t}` | {len(g)} | {rng(stat(r['memory_rss_mb'] for r in g), 1)} "
                       f"| {rng(stat(r['bytes_per_key_rss'] for r in g), 1)} "
                       f"| {rng(stat(r['memory_used_memory_mb'] for r in g), 1)} "
                       f"| {rng(stat(r['bytes_per_key_used_memory'] for r in g), 1)} |")
    d = HERE / "mem-churn"
    if (d / "results.csv").exists():
        out += ["\n### Memory suite: churn, `main` only\n",
                "| cell | phase | repeats | memory by RSS, MiB | returned by RSS | memory by `used_memory`, MiB "
                "| returned by `used_memory` |", "|---|---|---:|---:|---:|---:|---:|"]
        per = defaultdict(list)
        for r in rows_of(d):
            per[(r["cell"], r["phase"])].append(r)
        order = ["load", "after_delete", "after_reload", "survivors_fresh"]
        for (cell, phase), g in sorted(per.items(), key=lambda kv: (kv[0][0], order.index(kv[0][1]) if kv[0][1] in order else 9)):
            ret = lambda f: rng(stat(r[f] for r in g), 1) + "%" if all(r.get(f) for r in g) else ""
            out.append(f"| {cell} | {phase} | {len(g)} | {rng(stat(r['memory_rss_mb'] for r in g), 1)} "
                       f"| {ret('returned_rss_pct')} | {rng(stat(r['memory_used_memory_mb'] for r in g), 1)} "
                       f"| {ret('returned_used_memory_pct')} |")
    return "\n".join(out)


def after_deletes():
    sides = {"fresh": [], "afterdel": []}
    for side in sides:
        for d in sorted(HERE.glob(f"{side}-[0-9]*")):
            if (d / "results.csv").exists():
                sides[side].append(d)
    if not sides["fresh"]:
        return ""
    out = ["\n### After deletes: a fresh store against a store after `del1`, `del4` and `del16`, `main` only\n",
           "| test | fresh | after the deletes | after / fresh | spread fresh / after | ahead |",
           "|---|---:|---:|---:|---:|---|"]
    stats = {}
    for test in ("get", "mget16"):
        for side, dirs in sides.items():
            rows = [r for d in dirs for r in rows_of(d) if r["test"] == test]
            stats[(test, side)] = (stat(r["ops_sec"] for r in rows), bound(rows))
        (a, ba), (b, bb) = stats[(test, "afterdel")], stats[(test, "fresh")]
        v = verdict(a, b, "after the deletes", "fresh")
        out.append(f"| {test} | {rng(b)}{DAGGER if bb else ''} | {rng(a)}{DAGGER if ba else ''} | {v[0]} "
                   f"| {spread(b) * 100:.1f}% / {spread(a) * 100:.1f}% | {v[2]} |")
    out += ["", "| | fresh | after the deletes |", "|---|---:|---:|"]
    for label, step, field in (("`used_memory` before `get`, MB", "get.before", "used_memory"),
                               ("`index_bytes` before `get`, MB", "get.before", "index_bytes"),
                               ("`used_memory` after `mget16`, MB", "mget16.after", "used_memory")):
        cells = []
        for side, dirs in sides.items():
            vals = []
            for d in dirs:
                for k, v in info_blocks(d).items():
                    m = re.search(rf"^{field}:(\d+)", v, re.M)
                    if k.endswith("/" + step) and m:
                        vals.append(int(m.group(1)) / 1e6)
            cells.append(rng(stat(vals), 1) if vals else "")
        if any(cells):
            out.append(f"| {label} | {cells[0]} | {cells[1]} |")
    return "\n".join(out)


if __name__ == "__main__":
    print("## Throughput")
    print(throughput_cells())
    print("\n## Memory")
    print(load_memory())
    print(memory_suite())
    print(after_deletes())
