#!/usr/bin/env python3
"""Turn the raw artifacts written by bench/run.sh into results.csv + summary.md.

Usage: report.py <results-dir>                  write results.csv + summary.md, print the table
       report.py <results-dir> <results-dir>... print one combined table across invocations

One CSV row per (run, target, test). The summary shows the median across runs
and the run-to-run spread, (max - min) / mean, so instability is visible rather
than averaged away. Standard library only.

A directory written by bench/memory.sh is recognised by its mem/ subdirectory
and gets the memory tables instead: one CSV row per (cell, target, repeat,
phase), where the phases are `load` and, for the churn cells, `after_delete`,
`after_reload` and `survivors_fresh`.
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


MEM_FIELDS = [
    "run_id", "part", "cell", "target", "image", "rep", "phase",
    "keys", "dbsize", "key_bytes", "value", "ttl_seconds", "conns", "pipeline",
    "server_cpus", "server_threads", "delete_pct", "reload_value_bytes", "reclaim",
    "rss_empty_kb", "rss_kb", "used_memory_empty", "used_memory",
    "payload_per_key", "bytes_per_key_rss", "bytes_per_key_used_memory",
    "overhead_per_key", "ratio_to_payload", "load_ops_sec", "settle_s", "settled",
]  # fmt: skip
MEM_SPREAD_WARN_PCT = 1.0  # memory should repeat within about this much
MIB = 1024 * 1024


def read_used_memory(path):
    """`used_memory` from a saved INFO reply, or None if the server has none."""
    if path.exists():
        for line in path.read_text().splitlines():
            if line.startswith("used_memory:"):
                return int(line.split(":", 1)[1])
    return None


def read_dbsize(path):
    text = path.read_text().strip() if path.exists() else ""
    return int(text[1:]) if text.startswith(":") else None


def memory_row(meta, phase, keys, payload_per_key, empty_dir, state_dir, state, **extra):
    """One CSV row: the server's memory in `state`, against the same server empty."""
    rss_empty = read_snapshot(empty_dir / "rss.empty")["rss_kb"]
    rss = read_snapshot(state_dir / f"rss.{state}")["rss_kb"]
    used_empty = read_used_memory(empty_dir / "info.empty")
    used = read_used_memory(state_dir / f"info.{state}")
    per_key = (rss - rss_empty) * 1024 / keys
    row = {
        **{k: meta[k] for k in MEM_FIELDS if k in meta},
        "phase": phase,
        "keys": keys,
        "dbsize": read_dbsize(state_dir / f"dbsize.{state}"),
        "rss_empty_kb": rss_empty,
        "rss_kb": rss,
        "used_memory_empty": used_empty,
        "used_memory": used,
        "payload_per_key": round(payload_per_key, 2),
        "bytes_per_key_rss": round(per_key, 2),
        "overhead_per_key": round(per_key - payload_per_key, 2),
        "ratio_to_payload": round(per_key / payload_per_key, 3),
        **extra,
    }
    if used is not None and used_empty is not None:
        row["bytes_per_key_used_memory"] = round((used - used_empty) / keys, 2)
    return row


def collect_memory(results_dir):
    rows = []
    for meta_path in sorted(results_dir.glob("mem/*/*/*/rep*/meta")):
        d = meta_path.parent
        if not (d / "rss.loaded").exists() or (d / "failed").exists():
            continue  # the cell did not finish
        meta = read_meta(meta_path)
        keys = int(meta["keys"])
        key_bytes = int(meta["key_bytes"])
        payload = key_bytes + float(meta["value_mean_bytes"])
        totals = json.loads((d / "load" / "memtier.json").read_text())["ALL STATS"]["Totals"]
        rows.append(memory_row(meta, "load", keys, payload, d, d, "loaded",
                               load_ops_sec=round(totals["Ops/sec"], 1)))  # fmt: skip
        if meta["part"] != "churn":
            continue
        survivors = int(meta["survivor_keys"])
        reloaded = int(meta["reload_keys"])
        survivor_values = int(read_meta(d / "survivors" / "payload")["survivor_value_bytes"])
        survivor_payload = key_bytes + survivor_values / survivors
        settle = read_meta(d / "settle.result")
        rows.append(memory_row(meta, "after_delete", survivors, survivor_payload, d, d, "deleted",
                               settle_s=settle["settle_s"], settled=settle["settled"]))  # fmt: skip
        reload_payload = (
            survivors * survivor_payload + reloaded * (key_bytes + int(meta["reload_value_bytes"]))
        ) / keys
        rows.append(memory_row(meta, "after_reload", keys, reload_payload, d, d, "reloaded"))
        rows.append(memory_row(meta, "survivors_fresh", survivors, survivor_payload,
                               d / "survivors", d / "survivors", "loaded"))  # fmt: skip
    return rows


def collect_memory_skipped(results_dir):
    """Cells memory.sh skipped for lack of free memory, and cells that failed:
    (cell path, "skipped" or "failed", reason)."""
    return [
        ("/".join(p.parent.relative_to(results_dir / "mem").parts), p.name, p.read_text().strip())
        for kind in ("skipped", "failed")
        for p in sorted(results_dir.glob(f"mem/*/*/*/rep*/{kind}"))
    ]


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


def med(rows, field):
    """Median of a field over rows, ignoring rows that do not have it."""
    values = [r[field] for r in rows if r.get(field) is not None]
    return median(values) if values else None


def num(value, digits=0):
    return "n/a" if value is None else f"{value:,.{digits}f}"


def delta_mb(rows):
    """Median of RSS minus RSS empty, in MB of 2^20 bytes."""
    return median([(r["rss_kb"] - r["rss_empty_kb"]) / 1024 for r in rows])


def cell_label(row):
    return (f"{int(row['keys']):,}", row["value"], "yes" if int(row["ttl_seconds"]) else "no")


def cell_order(row):
    """Sort key: key count, then value size with the mixed cell last, then TTL first."""
    value = row["value"]
    return (
        int(row["keys"]),
        float("inf") if value == "mixed" else int(value),
        int(row["ttl_seconds"]) == 0,
        int(row["pipeline"]),
    )


def summarize_memory(rows, env_text, skipped=()):
    rows = sorted(rows, key=cell_order)  # stable: repeats keep their order
    groups = defaultdict(list)
    for row in rows:
        groups[(row["part"], row["cell"], row["target"], row["phase"])].append(row)
    targets = sorted(dict.fromkeys(r["target"] for r in rows))
    reps = max(len(g) for g in groups.values())
    first = rows[0]
    warnings = []

    def check_spread(what, values):
        spread = spread_pct(values)
        if spread is not None and spread > MEM_SPREAD_WARN_PCT:
            warnings.append(f"{what}: repeats differ by {spread:.1f}% "
                            f"({', '.join(f'{v:,.1f}' for v in values)})")  # fmt: skip

    out = [
        "# Memory " + " + ".join(dict.fromkeys(r["run_id"] for r in rows)),
        "",
        f"Up to {reps} repeat(s) per cell, each in a fresh server; keys are {first['key_bytes']}B; "
        f"loaded over {first['conns']} connections, every key written once. Values are the "
        "median over repeats; spread = half-range as ±%, with the full (max-min)/mean in "
        "parentheses.",
        "",
        "- bytes/key (RSS) = (RSS after the load - RSS of the empty server) / keys.",
        "- bytes/key (used_memory) = the same from the server's own `INFO` figure.",
        "- payload = key bytes + value bytes; overhead = bytes/key (RSS) - payload; "
        "ratio = bytes/key (RSS) / payload.",
        "- MB = 2^20 bytes.",
    ]
    if skipped:
        out += ["", "Cells without a result (skipped = the docker host did not have the memory "
                "free; failed = the cell stopped with an error):", ""]  # fmt: skip
        out += [f"- {cell}: {kind}, {reason}" for cell, kind, reason in skipped]

    static = [r for r in rows if r["part"] == "static"]
    if static:
        out += ["", "## memory: bytes per key (RSS)", ""]
        cells = list(dict.fromkeys((r["cell"],) + cell_label(r) for r in static))
        static_targets = [t for t in targets if any(r["target"] == t for r in static)]
        body = []
        for cell, keys, value, ttl in cells:
            line = [keys, value, ttl, None]
            for target in static_targets:
                g = groups.get(("static", cell, target, "load"))
                line.append(num(med(g, "bytes_per_key_rss")) if g else "-")
                if g:
                    line[3] = num(g[0]["payload_per_key"], 1)
            body.append(line)
        out += [table(["keys", "value B", "TTL", "payload B"] + static_targets, body)]

        out += ["", "## memory: static cells", ""]
        body = []
        for cell, keys, value, ttl in cells:
            for target in targets:
                g = groups.get(("static", cell, target, "load"))
                if not g:
                    continue
                per_key = [r["bytes_per_key_rss"] for r in g]
                check_spread(f"static {cell} {target}", per_key)
                body.append([
                    keys, value, ttl, target,
                    num(med(g, "rss_empty_kb") / 1024, 1),
                    num(med(g, "rss_kb") / 1024, 1),
                    num(median(per_key), 1),
                    fmt_spread(per_key),
                    num(med(g, "bytes_per_key_used_memory"), 1),
                    num(med(g, "overhead_per_key"), 1),
                    num(med(g, "ratio_to_payload"), 2),
                    num(med(g, "load_ops_sec")),
                    len(g),
                ])  # fmt: skip
        out += [table(
            ["keys", "value B", "TTL", "target", "RSS empty MB", "RSS loaded MB", "bytes/key (RSS)",
             "spread", "bytes/key (used_memory)", "overhead B/key", "ratio to payload", "load ops/s",
             "repeats"],
            body)]  # fmt: skip

    pipeline = [r for r in rows if r["part"] == "pipeline"]
    if pipeline:
        out += ["", "## memory: pipeline depth of the load", ""]
        body = []
        for cell in dict.fromkeys(r["cell"] for r in pipeline):
            for target in targets:
                g = groups.get(("pipeline", cell, target, "load"))
                if not g:
                    continue
                per_key = [r["bytes_per_key_rss"] for r in g]
                check_spread(f"pipeline {cell} {target}", per_key)
                body.append([
                    *cell_label(g[0]), target, g[0]["pipeline"],
                    num(median(per_key), 1), fmt_spread(per_key),
                    num(med(g, "bytes_per_key_used_memory"), 1),
                    num(med(g, "load_ops_sec")),
                ])  # fmt: skip
        out += [table(
            ["keys", "value B", "TTL", "target", "pipeline", "bytes/key (RSS)", "spread",
             "bytes/key (used_memory)", "load ops/s"],
            body)]  # fmt: skip

    churn = [r for r in rows if r["part"] == "churn"]
    if churn:
        meta = next(r for r in churn if r["phase"] == "load")
        out += ["", "## memory: churn", ""]
        body = []
        for cell in dict.fromkeys(r["cell"] for r in churn):
            for target in targets:
                phases = {p: groups.get(("churn", cell, target, p))
                          for p in ("load", "after_delete", "after_reload", "survivors_fresh")}  # fmt: skip
                if not all(phases.values()):
                    continue
                deleted, fresh = phases["after_delete"], phases["survivors_fresh"]
                # Per repeat: memory held after the delete over what the
                # survivors cost in a fresh server.
                multiples = [
                    (a["rss_kb"] - a["rss_empty_kb"]) / (b["rss_kb"] - b["rss_empty_kb"])
                    for a, b in zip(deleted, fresh)
                ]
                check_spread(f"churn {cell} {target} RSS after the delete (MB)",
                             [(r["rss_kb"] - r["rss_empty_kb"]) / 1024 for r in deleted])  # fmt: skip
                for r in deleted:
                    if r["settled"] != "yes":
                        warnings.append(f"churn {cell} {target}: RSS was still moving after "
                                        f"{r['settle_s']} s (repeat {r['rep']})")  # fmt: skip
                used_multiple = None
                if deleted[0].get("bytes_per_key_used_memory") is not None:
                    used_multiple = median([
                        (a["used_memory"] - a["used_memory_empty"])
                        / (b["used_memory"] - b["used_memory_empty"])
                        for a, b in zip(deleted, fresh)
                    ])  # fmt: skip
                used_deleted = med(deleted, "used_memory")
                body.append([
                    *cell_label(phases["load"][0])[1:], target,
                    num(delta_mb(phases["load"]), 1),
                    num(delta_mb(deleted), 1),
                    num(None if used_deleted is None
                        else (used_deleted - med(deleted, "used_memory_empty")) / MIB, 1),
                    num(med(deleted, "dbsize")),
                    num(median([float(r["settle_s"]) for r in deleted])),
                    num(delta_mb(fresh), 1),
                    num(median(multiples), 2),
                    fmt_spread(multiples),
                    num(used_multiple, 2),
                    num(delta_mb(phases["after_reload"]), 1),
                    len(deleted),
                ])  # fmt: skip
        out += [
            f"At {int(meta['keys']):,} keys: load, delete a random {meta['delete_pct']}% of the "
            "keys, wait for RSS to settle, then load as many new keys with "
            f"{meta['reload_value_bytes']}B values. "
            "Memory columns are RSS minus the RSS of the empty server. \"survivors, fresh\" is "
            "a fresh server loaded with only the keys that survived the delete; \"held / "
            "fresh\" is the memory held after the delete as a multiple of that. A target "
            "named `<server>+<feature>` is the same server with an opt-in reclaim feature on.",
            "",
            table(
                ["value B", "TTL", "target", "loaded MB", "after delete MB",
                 "used_memory after delete MB", "live keys", "settle s", "survivors, fresh MB",
                 "held / fresh", "spread", "held / fresh (used_memory)", "after reload MB",
                 "repeats"],
                body),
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
        mem_rows = [row for d in dirs for row in collect_memory(d)]
        if not rows and not mem_rows:
            sys.exit("no results found")
        env_path = dirs[0] / "env.txt"
        env_text = env_path.read_text() if env_path.exists() else ""
        if rows:
            skipped = list(dict.fromkeys(s for d in dirs for s in collect_skipped(d)))
            print(summarize(rows, env_text, skipped))
        if mem_rows:
            skipped = [s for d in dirs for s in collect_memory_skipped(d)]
            print(summarize_memory(mem_rows, env_text, skipped))
        return
    results_dir = Path(sys.argv[1])
    env_path = results_dir / "env.txt"
    env_text = env_path.read_text() if env_path.exists() else ""
    mem_rows = collect_memory(results_dir)
    if mem_rows:
        with (results_dir / "results.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=MEM_FIELDS)
            writer.writeheader()
            writer.writerows(mem_rows)
        summary = summarize_memory(mem_rows, env_text, collect_memory_skipped(results_dir))
        (results_dir / "summary.md").write_text(summary)
        print(summary)
        print(f"raw CSV: {results_dir / 'results.csv'}")
        return
    rows = collect(results_dir)
    if not rows:
        sys.exit(f"no results found under {results_dir}")
    with (results_dir / "results.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    summary = summarize(rows, env_text, collect_skipped(results_dir))
    (results_dir / "summary.md").write_text(summary)
    print(summary)
    print(f"raw CSV: {results_dir / 'results.csv'}")


if __name__ == "__main__":
    main()
