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
`after_reload` and `survivors_fresh`. Targets are compared with a baseline
target: the one named in the BASELINE environment variable, else the one
memory.sh recorded, else the first target of the run.
"""

import csv
import json
import os
import sys
from collections import defaultdict
from statistics import median
from pathlib import Path

CLK_TCK = 100  # Linux USER_HZ; /proc/<pid>/stat utime/stime are in these ticks
CLIENT_SATURATION_PCT = 85.0
TEST_ORDER = ["get", "set", "mixed", "incr", "setnx", "overwrite"]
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
    "keys", "dbsize", "key_bytes", "value", "value_content", "ttl_seconds", "conns", "pipeline",
    "server_cpus", "server_threads", "delete_pct", "reload_value_bytes", "reclaim",
    "rss_empty_kb", "rss_kb", "used_memory_empty", "used_memory",
    "payload_per_key", "bytes_per_key_rss", "bytes_per_key_used_memory",
    "overhead_per_key", "ratio_to_payload",
    "payload_mb", "memory_rss_mb", "memory_used_memory_mb",
    "efficiency_rss_pct", "efficiency_used_memory_pct",
    "overhead_rss_pct", "overhead_used_memory_pct",
    "baseline", "relative_cost_rss_pct",
    "payload_deleted_pct", "returned_rss_pct", "returned_used_memory_pct",
    "load_ops_sec", "settle_s", "settled",
]  # fmt: skip
MEM_SPREAD_WARN_PCT = 1.0  # memory should repeat within about this much
MIB = 1024 * 1024
# Results written before the value content could be chosen have no such field;
# their values were one repeated byte.
DEFAULT_VALUE_CONTENT = "repeat"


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


def pct(part, whole):
    """100 * part / whole, or None when there is nothing to divide by."""
    return None if part is None or not whole else round(100 * part / whole, 2)


def memory_row(meta, phase, keys, payload_bytes, empty_dir, state_dir, state, **extra):
    """One CSV row: the server's memory in `state`, against the same server empty.

    `payload_bytes` is what the client stored: key bytes plus value bytes of
    every key the server holds in this state.
    """
    rss_empty = read_snapshot(empty_dir / "rss.empty")["rss_kb"]
    rss = read_snapshot(state_dir / f"rss.{state}")["rss_kb"]
    used_empty = read_used_memory(empty_dir / "info.empty")
    used = read_used_memory(state_dir / f"info.{state}")
    memory_rss = (rss - rss_empty) * 1024
    memory_used = None if used is None or used_empty is None else used - used_empty
    payload_per_key = payload_bytes / keys
    per_key = memory_rss / keys
    row = {
        **{k: meta[k] for k in MEM_FIELDS if k in meta},
        "value_content": meta.get("value_content", DEFAULT_VALUE_CONTENT),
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
        "payload_mb": round(payload_bytes / MIB, 3),
        "memory_rss_mb": round(memory_rss / MIB, 3),
        "efficiency_rss_pct": pct(payload_bytes, memory_rss),
        "overhead_rss_pct": pct(memory_rss - payload_bytes, payload_bytes),
        **extra,
    }
    if memory_used is not None:
        row["bytes_per_key_used_memory"] = round(memory_used / keys, 2)
        row["memory_used_memory_mb"] = round(memory_used / MIB, 3)
        row["efficiency_used_memory_pct"] = pct(payload_bytes, memory_used)
        row["overhead_used_memory_pct"] = pct(memory_used - payload_bytes, payload_bytes)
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
        # The exact byte total of the loaded values. Older results have only
        # the mean; there every connection wrote whole cycles of the size
        # list, so keys x mean is the same number.
        if "value_bytes_total" in meta:
            value_bytes = int(meta["value_bytes_total"])
        else:
            value_bytes = round(keys * float(meta["value_mean_bytes"]))
        payload = keys * key_bytes + value_bytes
        totals = json.loads((d / "load" / "memtier.json").read_text())["ALL STATS"]["Totals"]
        loaded = memory_row(meta, "load", keys, payload, d, d, "loaded",
                            load_ops_sec=round(totals["Ops/sec"], 1))  # fmt: skip
        rows.append(loaded)
        if meta["part"] != "churn":
            continue
        survivors = int(meta["survivor_keys"])
        reloaded = int(meta["reload_keys"])
        survivor_values = int(read_meta(d / "survivors" / "payload")["survivor_value_bytes"])
        survivor_payload = survivors * key_bytes + survivor_values
        settle = read_meta(d / "settle.result")
        deleted = memory_row(meta, "after_delete", survivors, survivor_payload, d, d, "deleted",
                             settle_s=settle["settle_s"], settled=settle["settled"])  # fmt: skip
        # How much of the data went away, and how much of the memory came back.
        deleted["payload_deleted_pct"] = pct(payload - survivor_payload, payload)
        deleted["returned_rss_pct"] = pct(
            loaded["rss_kb"] - deleted["rss_kb"], loaded["rss_kb"] - loaded["rss_empty_kb"]
        )
        if deleted["used_memory"] is not None and loaded["used_memory"] is not None:
            deleted["returned_used_memory_pct"] = pct(
                loaded["used_memory"] - deleted["used_memory"],
                loaded["used_memory"] - loaded["used_memory_empty"],
            )
        rows.append(deleted)
        reload_payload = survivor_payload + reloaded * (key_bytes + int(meta["reload_value_bytes"]))
        rows.append(memory_row(meta, "after_reload", keys, reload_payload, d, d, "reloaded"))
        rows.append(memory_row(meta, "survivors_fresh", survivors, survivor_payload,
                               d / "survivors", d / "survivors", "loaded"))  # fmt: skip
    return rows


def resolve_baseline(rows, env_text):
    """The target the others are compared with, and where the choice came from.

    In order: the BASELINE environment variable, the baseline memory.sh
    recorded with the results, the first target of the run.
    """
    targets = list(dict.fromkeys(r["target"] for r in rows))
    if os.environ.get("BASELINE"):
        return os.environ["BASELINE"], "BASELINE"
    recorded = next((r["baseline"] for r in rows if r.get("baseline")), None)
    if recorded:
        return recorded, "recorded with the results"
    for line in env_text.splitlines():
        if line.startswith("targets:") and line.split()[1:]:
            return line.split()[1], "the first target of the run"
    return sorted(targets)[0], "the first target by name"


def add_relative_cost(rows, baseline):
    """Set `relative_cost_rss_pct` on every row: its memory by RSS against the
    median of the baseline target's in the same cell and phase, minus 1."""
    reference = defaultdict(list)
    for r in rows:
        if r["target"] == baseline:
            reference[(r["part"], r["cell"], r["value_content"], r["phase"])].append(r)
    for r in rows:
        r["baseline"] = baseline
        base = reference.get((r["part"], r["cell"], r["value_content"], r["phase"]))
        if base:
            base_mb = median([b["memory_rss_mb"] for b in base])
            if base_mb:
                r["relative_cost_rss_pct"] = round(100 * (r["memory_rss_mb"] / base_mb - 1), 2)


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


def percent(value, digits=1, signed=False):
    if value is None:
        return "n/a"
    value = round(value, digits) + 0.0  # no "-0.0"
    return f"{value:+,.{digits}f}%" if signed else f"{value:,.{digits}f}%"


def delta_mb(rows):
    """Median of RSS minus RSS empty, in MB of 2^20 bytes."""
    return median([(r["rss_kb"] - r["rss_empty_kb"]) / 1024 for r in rows])


def cell_label(row):
    return (
        f"{int(row['keys']):,}",
        row["value"],
        row["value_content"],
        "yes" if int(row["ttl_seconds"]) else "no",
    )


def cell_order(row):
    """Sort key: key count, then value size with the mixed cell last, then TTL first."""
    value = row["value"]
    return (
        int(row["keys"]),
        float("inf") if value == "mixed" else int(value),
        row["value_content"],
        int(row["ttl_seconds"]) == 0,
        int(row["pipeline"]),
    )


CELL_HEADERS = ["keys", "value B", "content", "TTL"]


def summarize_memory(rows, env_text, baseline, baseline_source, skipped=()):
    rows = sorted(rows, key=cell_order)  # stable: repeats keep their order
    groups = defaultdict(list)
    for row in rows:
        key = (row["part"], row["cell"], row["value_content"], row["target"], row["phase"])
        groups[key].append(row)
    targets = sorted(dict.fromkeys(r["target"] for r in rows))
    contents = sorted(dict.fromkeys(r["value_content"] for r in rows))
    reps = max(len(g) for g in groups.values())
    first = rows[0]
    warnings = []
    if not any(r["target"] == baseline for r in rows):
        warnings.append(f"the baseline target `{baseline}` has no results here, so there is "
                        "no relative cost")  # fmt: skip

    def check_spread(what, values):
        spread = spread_pct(values)
        if spread is not None and spread > MEM_SPREAD_WARN_PCT:
            warnings.append(f"{what}: repeats differ by {spread:.1f}% "
                            f"({', '.join(f'{v:,.1f}' for v in values)})")  # fmt: skip

    def cells_of(part_rows):
        """The (cell, content) pairs of a part, in table order, with their label."""
        return list(dict.fromkeys(
            (r["cell"], r["value_content"]) + cell_label(r) for r in part_rows if r["phase"] == "load"
        ))  # fmt: skip

    def pivot(part, part_rows, field, fmt, leave_out=None):
        """Cells as rows, targets as columns, the median of one field in each."""
        part_targets = [t for t in targets
                        if t != leave_out and any(r["target"] == t for r in part_rows)]  # fmt: skip
        body = []
        for cell, content, *label in cells_of(part_rows):
            line = list(label)
            for target in part_targets:
                g = groups.get((part, cell, content, target, "load"))
                line.append(fmt(med(g, field)) if g else "-")
            body.append(line)
        return table(CELL_HEADERS + part_targets, body)

    out = [
        "# Memory " + " + ".join(dict.fromkeys(r["run_id"] for r in rows)),
        "",
        f"Up to {reps} repeat(s) per cell, each in a fresh server; keys are {first['key_bytes']}B; "
        f"loaded over {first['conns']} connections, every key written once. Values are the "
        "median over repeats; spread = half-range as ±%, with the full (max-min)/mean in "
        "parentheses.",
        "",
        f"Value content: {', '.join(contents)} (`random` = random bytes, `repeat` = one "
        "repeated byte). Baseline for relative cost: "
        f"`{baseline}` ({baseline_source}).",
        "",
        "- payload = key bytes + value bytes of every key stored.",
        "- memory (RSS) = RSS after the load - RSS of the empty server; memory (used_memory) = "
        "the same from the server's own `INFO` figure.",
        "- bytes/key = memory / keys; overhead B/key = bytes/key (RSS) - payload per key; "
        "ratio = bytes/key (RSS) / payload per key.",
        "- efficiency = payload / memory: the share of the server's memory that is the "
        "user's data. Above 100% the server stores the values in less than their size.",
        "- overhead % = (memory - payload) / payload.",
        f"- vs `{baseline}` = memory (RSS) / memory (RSS) of `{baseline}` in the same cell - 1.",
        "- MB = 2^20 bytes.",
    ]
    if skipped:
        out += ["", "Cells without a result (skipped = the docker host did not have the memory "
                "free; failed = the cell stopped with an error):", ""]  # fmt: skip
        out += [f"- {cell}: {kind}, {reason}" for cell, kind, reason in skipped]

    static = [r for r in rows if r["part"] == "static"]
    if static:
        out += ["", "## memory: efficiency (payload / memory by RSS)", "",
                pivot("static", static, "efficiency_rss_pct", percent)]  # fmt: skip
        out += ["", f"## memory: cost relative to {baseline} (memory by RSS)", "",
                pivot("static", static, "relative_cost_rss_pct",
                      lambda v: percent(v, signed=True), leave_out=baseline)]  # fmt: skip
        out += ["", "## memory: bytes per key (RSS)", "",
                pivot("static", static, "bytes_per_key_rss", num)]  # fmt: skip

        out += ["", "## memory: static cells", ""]
        body, body_pct = [], []
        for cell, content, *label in cells_of(static):
            for target in targets:
                g = groups.get(("static", cell, content, target, "load"))
                if not g:
                    continue
                per_key = [r["bytes_per_key_rss"] for r in g]
                check_spread(f"static {cell} {content} {target}", per_key)
                body.append([
                    *label, target,
                    num(med(g, "rss_empty_kb") / 1024, 1),
                    num(med(g, "rss_kb") / 1024, 1),
                    num(median(per_key), 1),
                    fmt_spread(per_key),
                    num(med(g, "bytes_per_key_used_memory"), 1),
                    num(med(g, "payload_per_key"), 1),
                    num(med(g, "overhead_per_key"), 1),
                    num(med(g, "ratio_to_payload"), 2),
                    num(med(g, "load_ops_sec")),
                    len(g),
                ])  # fmt: skip
                body_pct.append([
                    *label, target,
                    num(med(g, "payload_mb"), 1),
                    num(med(g, "memory_rss_mb"), 1),
                    num(med(g, "memory_used_memory_mb"), 1),
                    percent(med(g, "efficiency_rss_pct")),
                    percent(med(g, "efficiency_used_memory_pct")),
                    percent(med(g, "overhead_rss_pct")),
                    percent(med(g, "overhead_used_memory_pct")),
                    percent(med(g, "relative_cost_rss_pct"), signed=True),
                ])  # fmt: skip
        out += [table(
            CELL_HEADERS + ["target", "RSS empty MB", "RSS loaded MB", "bytes/key (RSS)",
             "spread", "bytes/key (used_memory)", "payload B/key", "overhead B/key",
             "ratio to payload", "load ops/s", "repeats"],
            body)]  # fmt: skip
        out += ["", "## memory: static cells, in percent", "", table(
            CELL_HEADERS + ["target", "payload MB", "memory MB (RSS)", "memory MB (used_memory)",
             "efficiency (RSS)", "efficiency (used_memory)", "overhead (RSS)",
             "overhead (used_memory)", f"vs {baseline} (RSS)"],
            body_pct)]  # fmt: skip

    pipeline = [r for r in rows if r["part"] == "pipeline"]
    if pipeline:
        out += ["", "## memory: pipeline depth of the load", ""]
        body = []
        for cell, content, *label in cells_of(pipeline):
            for target in targets:
                g = groups.get(("pipeline", cell, content, target, "load"))
                if not g:
                    continue
                per_key = [r["bytes_per_key_rss"] for r in g]
                check_spread(f"pipeline {cell} {content} {target}", per_key)
                body.append([
                    *label, target, g[0]["pipeline"],
                    num(median(per_key), 1), fmt_spread(per_key),
                    num(med(g, "bytes_per_key_used_memory"), 1),
                    percent(med(g, "efficiency_rss_pct")),
                    num(med(g, "load_ops_sec")),
                ])  # fmt: skip
        out += [table(
            CELL_HEADERS + ["target", "pipeline", "bytes/key (RSS)", "spread",
             "bytes/key (used_memory)", "efficiency (RSS)", "load ops/s"],
            body)]  # fmt: skip

    churn = [r for r in rows if r["part"] == "churn"]
    if churn:
        meta = next(r for r in churn if r["phase"] == "load")
        out += ["", "## memory: churn", ""]
        body, body_pct = [], []
        for cell, content, *label in cells_of(churn):
            for target in targets:
                phases = {p: groups.get(("churn", cell, content, target, p))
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
                check_spread(f"churn {cell} {content} {target} RSS after the delete (MB)",
                             [(r["rss_kb"] - r["rss_empty_kb"]) / 1024 for r in deleted])  # fmt: skip
                for r in deleted:
                    if r["settled"] != "yes":
                        warnings.append(f"churn {cell} {content} {target}: RSS was still moving "
                                        f"after {r['settle_s']} s (repeat {r['rep']})")  # fmt: skip
                used_multiple = None
                if deleted[0].get("bytes_per_key_used_memory") is not None:
                    used_multiple = median([
                        (a["used_memory"] - a["used_memory_empty"])
                        / (b["used_memory"] - b["used_memory_empty"])
                        for a, b in zip(deleted, fresh)
                    ])  # fmt: skip
                body.append([
                    *label[1:], target,
                    num(delta_mb(phases["load"]), 1),
                    num(delta_mb(deleted), 1),
                    num(med(deleted, "memory_used_memory_mb"), 1),
                    num(med(deleted, "dbsize")),
                    num(median([float(r["settle_s"]) for r in deleted])),
                    num(delta_mb(fresh), 1),
                    num(median(multiples), 2),
                    fmt_spread(multiples),
                    num(used_multiple, 2),
                    num(delta_mb(phases["after_reload"]), 1),
                    len(deleted),
                ])  # fmt: skip
                body_pct.append([
                    *label[1:], target,
                    percent(med(deleted, "payload_deleted_pct")),
                    percent(med(deleted, "returned_rss_pct")),
                    percent(med(deleted, "returned_used_memory_pct")),
                    percent(med(phases["load"], "efficiency_rss_pct")),
                    percent(med(deleted, "efficiency_rss_pct")),
                    percent(med(phases["after_reload"], "efficiency_rss_pct")),
                    percent(med(deleted, "relative_cost_rss_pct"), signed=True),
                    percent(med(phases["after_reload"], "relative_cost_rss_pct"), signed=True),
                ])  # fmt: skip
        churn_headers = [h for h in CELL_HEADERS if h != "keys"] + ["target"]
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
                churn_headers + ["loaded MB", "after delete MB",
                 "used_memory after delete MB", "live keys", "settle s", "survivors, fresh MB",
                 "held / fresh", "spread", "held / fresh (used_memory)", "after reload MB",
                 "repeats"],
                body),
            "",
            "The same in percent. \"payload deleted\" is the share of the loaded payload that "
            "the delete removed; \"memory returned\" is the share of the loaded memory that "
            "was given back when RSS had settled (negative = it grew). Efficiency is payload / "
            "memory by RSS for what the server holds at that point.",
            "",
            table(
                churn_headers + ["payload deleted", "memory returned (RSS)",
                 "memory returned (used_memory)", "efficiency loaded", "efficiency after delete",
                 "efficiency after reload", f"after delete vs {baseline}",
                 f"after reload vs {baseline}"],
                body_pct),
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
            baseline, source = resolve_baseline(mem_rows, env_text)
            add_relative_cost(mem_rows, baseline)
            print(summarize_memory(mem_rows, env_text, baseline, source, skipped))
        return
    results_dir = Path(sys.argv[1])
    env_path = results_dir / "env.txt"
    env_text = env_path.read_text() if env_path.exists() else ""
    mem_rows = collect_memory(results_dir)
    if mem_rows:
        baseline, source = resolve_baseline(mem_rows, env_text)
        add_relative_cost(mem_rows, baseline)
        with (results_dir / "results.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=MEM_FIELDS)
            writer.writeheader()
            writer.writerows(mem_rows)
        skipped = collect_memory_skipped(results_dir)
        summary = summarize_memory(mem_rows, env_text, baseline, source, skipped)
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
