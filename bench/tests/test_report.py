"""Tests for bench/report.py: parsing of what run.sh writes, and the tables.

Run with: python3 -m unittest discover -s bench/tests
"""

import contextlib
import csv
import io
import json
import sys
import tempfile
import unittest
import unittest.mock
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import report  # noqa: E402


def snapshot(ts, rss_kb=1000, ticks=(0, 0), threads=()):
    """A server snapshot as run.sh writes it. threads: (pid, tid, utime, stime,
    voluntary, involuntary, last_cpu, name)."""
    lines = [f"VmHWM:\t{rss_kb} kB", f"VmRSS:\t{rss_kb} kB", f"TICKS {ticks[0]} {ticks[1]}"]
    lines += ["THREAD " + " ".join(str(x) for x in t) for t in threads]
    lines.append(f"TS {ts}")
    return "\n".join(lines) + "\n"


def write_step(root, run, target, name, ops, *, seconds=10.0, server_ticks=1000, client_cpu_s=30.0,
               client_ncpu=6, server_cpus="0-1", meta=None, threads=True, perf=None,
               p50=0.5, p99=1.5, p999=4.0):  # fmt: skip
    """One step directory with everything report.collect reads."""
    step = Path(root) / f"run{run}" / target / name
    step.mkdir(parents=True)
    lines = {
        "run_id": "t", "run": run, "target": target, "image": "img", "test": name.split("@")[0],
        "server_cpus": server_cpus, "server_ncpu": 2, "server_threads": 2,
        "client_cpus": "2-7", "client_ncpu": client_ncpu, "threads": 6, "clients": 25,
        "conns": 150, "pipeline": 1, "key_bytes": 16, "value_bytes": 32, "keys": 1000,
        **(meta or {}),
    }  # fmt: skip
    (step / "meta").write_text("".join(f"{k}={v}\n" for k, v in lines.items()))
    (step / "memtier.json").write_text(json.dumps({"ALL STATS": {"Totals": {
        "Ops/sec": ops, "Count": int(ops * seconds), "Max Latency": 9.0, "Misses/sec": 0.0,
        "Percentile Latencies": {"p50.00": p50, "p99.00": p99, "p99.90": p999},
    }}}))  # fmt: skip
    before = [(1, 1, 100, 50, 10, 1, 0, "srv"), (1, 2, 0, 0, 0, 0, 1, "srv io 1")] if threads else ()
    # Over the step: thread 1 gains 6 s user and 2 s system, thread 2 gains 1 s
    # and 1 s; a third thread appears.
    after = [(1, 1, 700, 250, 110, 21, 0, "srv"), (1, 2, 100, 100, 5010, 0, 1, "srv io 1"),
             (1, 3, 50, 0, 7, 3, 1, "bg")] if threads else ()  # fmt: skip
    (step / "server.before").write_text(snapshot(100.0, ticks=(0, 0), threads=before))
    (step / "server.after").write_text(snapshot(100.0 + seconds, ticks=(server_ticks, 0), threads=after))
    (step.parent / "server.empty").write_text(snapshot(1.0, rss_kb=100))
    minutes, rest = divmod(client_cpu_s, 60)
    (step / "client.times").write_text(
        f"0m0.001s 0m0.001s\n{int(minutes)}m{rest:.3f}s 0m0.000s\nWALL 100.0 {100.0 + seconds}\n"
    )
    if perf is not None:
        (step / "perf.txt").write_text(perf)
    return step


PERF_OUT = """\
4000000000,,cycles,10000,100.00,,
8000000000,,instructions,10000,100.00,2.00,insn per cycle
2000000,,cache-misses,10000,100.00,,
<not supported>,,dTLB-load-misses,0,100.00,,
5000,,context-switches,10000,100.00,,
"""


class SnapshotTest(unittest.TestCase):
    def test_threads_are_parsed_with_names_that_hold_spaces(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "snap"
            path.write_text(snapshot(5.5, rss_kb=2048, ticks=(30, 12), threads=[(7, 9, 3, 4, 5, 6, 2, "io thd (1)")]))
            snap = report.read_snapshot(path)
        self.assertEqual(snap["rss_kb"], 2048)
        self.assertEqual(snap["ticks"], 42)
        self.assertEqual(snap["ts"], 5.5)
        self.assertEqual(snap["threads"][(7, 9)], {
            "utime": 3, "stime": 4, "voluntary": 5, "involuntary": 6, "last_cpu": 2, "comm": "io thd (1)",
        })  # fmt: skip

    def test_snapshot_without_threads_and_with_a_broken_thread_line(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "snap"
            path.write_text("VmRSS:\t10 kB\nTICKS 1 2\nTHREAD 1 x 3 4 5 6 7 name\nTHREAD 1 2\nTS 1.0\n")
            snap = report.read_snapshot(path)
        self.assertEqual(snap["threads"], {})
        self.assertEqual(snap["ticks"], 3)

    def test_two_processes_are_summed(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "snap"
            path.write_text("VmRSS:\t10 kB\nTICKS 1 2\nVmRSS:\t30 kB\nTICKS 10 20\nTS 1.0\n")
            snap = report.read_snapshot(path)
        self.assertEqual((snap["rss_kb"], snap["ticks"]), (40, 33))

    def test_thread_deltas(self):
        def thread(utime, stime, vol, invol):
            return {"utime": utime, "stime": stime, "voluntary": vol, "involuntary": invol,
                    "last_cpu": 0, "comm": "t"}  # fmt: skip

        before = {"ts": 10.0, "threads": {(1, 1): thread(100, 100, 10, 5), (1, 4): thread(9, 9, 9, 9)}}
        after = {"ts": 20.0, "threads": {(1, 1): thread(600, 200, 1010, 25), (1, 2): thread(50, 0, 3, 1)}}
        deltas = {t["tid"]: t for t in report.thread_deltas(before, after)}
        self.assertEqual(sorted(deltas), [1, 2])  # thread 4 ended and is left out
        self.assertEqual(deltas[1]["user_s"], 5.0)
        self.assertEqual(deltas[1]["sys_s"], 1.0)
        self.assertEqual(deltas[1]["cpu_pct"], 60.0)
        self.assertEqual(deltas[1]["voluntary_cs"], 1000)
        self.assertEqual(deltas[1]["voluntary_cs_sec"], 100.0)
        self.assertEqual(deltas[1]["involuntary_cs_sec"], 2.0)
        # A thread created during the step: everything it did counts.
        self.assertEqual((deltas[2]["user_s"], deltas[2]["voluntary_cs"]), (0.5, 3))


class PerfTest(unittest.TestCase):
    def read(self, text):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "perf.txt"
            path.write_text(text)
            return report.read_perf(path)

    def test_counts_and_unsupported_events(self):
        self.assertEqual(self.read(PERF_OUT), {
            "cycles": 4000000000, "instructions": 8000000000, "cache-misses": 2000000,
            "dTLB-load-misses": None, "context-switches": 5000,
        })  # fmt: skip

    def test_two_kinds_of_cores_are_added_up(self):
        text = "100,,cpu_core/cycles/,1,100.00,,\n50,,cpu_atom/cycles/,1,100.00,,\n7,,cycles:u,1,100.00,,\n"
        self.assertEqual(self.read(text), {"cycles": 157})

    def test_noise_and_missing_file(self):
        self.assertEqual(self.read("Error: no permission\n\n# started\nx,y\n1,,unknown-event,1,1,,\n"), {})
        self.assertEqual(report.read_perf(Path("/nonexistent/perf.txt")), {})


class RatePerConnectionTest(unittest.TestCase):
    def test_rate_per_connection(self):
        self.assertEqual(report.rate_per_connection(300000, 50, 150), 1000)
        self.assertEqual(report.rate_per_connection(300000, 80, 150), 1600)
        self.assertEqual(report.rate_per_connection(100, 50, 150), 1)  # never below one request per second
        self.assertEqual(report.rate_per_connection(1000, 50, 3), 167)

    def test_command_line(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "memtier.json"
            path.write_text(json.dumps({"ALL STATS": {"Totals": {"Ops/sec": 299999.6}}}))
            out = io.StringIO()
            with contextlib.redirect_stdout(out), unittest.mock.patch.object(
                sys, "argv", ["report.py", "--rate-per-conn", str(path), "80", "150"]
            ):
                report.main()
        self.assertEqual(out.getvalue().split(), ["1600", "300000"])

    def test_command_line_with_a_given_peak(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), unittest.mock.patch.object(
            sys, "argv", ["report.py", "--rate-per-conn", "150000", "50", "300"]
        ):
            report.main()
        self.assertEqual(out.getvalue().split(), ["250", "150000"])


class CollectTest(unittest.TestCase):
    def test_closed_loop_and_fixed_rate_rows(self):
        with tempfile.TemporaryDirectory() as d:
            write_step(d, 1, "valkey", "get", 200000.0, perf=PERF_OUT)
            write_step(d, 1, "valkey", "get@50", 99000.0, meta={
                "rate_pct": 50, "rate_per_conn": 667, "rate_target_ops_sec": 100050, "peak_ops_sec": 200000,
            })  # fmt: skip
            threads = []
            rows = {(r["test"], r.get("rate_pct")): r for r in report.collect(Path(d), threads)}
        closed, rate = rows[("get", None)], rows[("get", "50")]
        self.assertFalse(report.is_rate_row(closed))
        self.assertTrue(report.is_rate_row(rate))
        self.assertEqual(closed["ops_sec"], 200000.0)
        self.assertEqual(closed["total_ops"], 2000000)
        self.assertEqual(closed["server_cpu_cores"], 1.0)  # 1000 ticks in 10 s
        self.assertEqual(closed["client_cpu_pct"], 50.0)  # 30 CPU-seconds in 10 s on 6 CPUs
        self.assertEqual(closed["server_user_cores"], 0.75)  # 6 + 1 + 0.5 s user in 10 s
        self.assertEqual(closed["server_sys_cores"], 0.3)
        self.assertEqual(closed["ctx_voluntary_sec"], 511.7)
        self.assertEqual(closed["ctx_involuntary_sec"], 2.3)
        self.assertEqual(closed["perf_cycles"], 4000000000)
        self.assertIsNone(closed["perf_dtlb_load_misses"])
        self.assertNotIn("perf_cycles", rate)
        self.assertEqual(rate["rate_target_ops_sec"], "100050")
        self.assertEqual(len(threads), 6)
        self.assertEqual({t["comm"] for t in threads}, {"srv", "srv io 1", "bg"})
        self.assertEqual({t["rate_pct"] for t in threads}, {"", "50"})

    def test_results_without_thread_data(self):
        with tempfile.TemporaryDirectory() as d:
            write_step(d, 1, "valkey", "get", 1000.0, threads=False)
            threads = []
            (row,) = report.collect(Path(d), threads)
        self.assertEqual(threads, [])
        self.assertNotIn("server_user_cores", row)
        self.assertIn("## get", report.summarize([row], "env"))
        self.assertNotIn("server threads", report.summarize([row], "env"))


class SummaryTest(unittest.TestCase):
    def summary(self, build):
        with tempfile.TemporaryDirectory() as d:
            build(d)
            return report.summarize(report.collect(Path(d)), "env")

    def test_fixed_rate_table_and_rate_not_held(self):
        def build(d):
            for run in (1, 2):
                write_step(d, run, "valkey", "get", 200000.0, perf=PERF_OUT)
                write_step(d, run, "valkey", "get@50", 100000.0, p999=2.0, meta={
                    "rate_pct": 50, "rate_per_conn": 667, "rate_target_ops_sec": 100050, "peak_ops_sec": 200000})  # fmt: skip
                write_step(d, run, "valkey", "get@80", 120000.0, meta={
                    "rate_pct": 80, "rate_per_conn": 1067, "rate_target_ops_sec": 160050, "peak_ops_sec": 200000})  # fmt: skip

        text = self.summary(build)
        self.assertIn("## latency at a fixed rate", text)
        table = text.split("## latency at a fixed rate")[1].split("##")[0]
        self.assertIn("| get | valkey | 0-1 | 50% | 200,000 | 100,050 | 100,000 | 50% | 0.500 | 1.500 | 2.000 |", table)
        self.assertIn("| 80% | 200,000 | 160,050 | 120,000 (not held) | 60% |", table)
        self.assertIn("valkey/get at 80%: 120,000 ops/s against a target of 160,050", text)
        self.assertNotIn("valkey/get at 50%", text)
        # The closed-loop table holds the closed-loop rows only.
        closed = text.split("## get")[1].split("##")[0]
        self.assertEqual(closed.count("| valkey |"), 1)
        self.assertIn("| 200,000 |", closed)
        # Diagnostics: 4e9 cycles and 8e9 instructions over 2e6 requests.
        diag = text.split("## server threads and counters")[1].split("##")[0]
        self.assertIn("| get | valkey | 0.75 | 0.30 | 512 | 2 | 2.00 | 2,000 | 4,000 | 1.00 | n/a |", diag)

    def test_given_peak_without_closed_loop_rows(self):
        # CLOSED_LOOP=0 with RATE_PEAKS: fixed-rate steps only, at the same
        # rates for every target.
        def build(d):
            for target, ops in (("a", 75000.0), ("b", 74000.0)):
                write_step(d, 1, target, "get@50", ops, meta={
                    "rate_pct": 50, "rate_per_conn": 500, "rate_target_ops_sec": 75000,
                    "peak_ops_sec": 150000, "peak_source": "given"})  # fmt: skip

        text = self.summary(build)
        self.assertNotIn("## get", text)
        table = text.split("## latency at a fixed rate")[1].split("##")[0]
        self.assertIn("| get | a | 0-1 | 50% | 150,000 | 75,000 | 75,000 | 50% |", table)
        self.assertIn("| get | b | 0-1 | 50% | 150,000 | 75,000 | 74,000 | 49% |", table)
        self.assertIn("except where it was given (RATE_PEAKS: get=150,000)", table)
        with tempfile.TemporaryDirectory() as d:
            build(d)
            self.assertEqual({r["peak_source"] for r in report.collect(Path(d))}, {"given"})

    def test_cluster_mode_has_a_wider_rate_limit(self):
        def build(d):
            for target, mode, ops in (("a", "cluster", 85000.0), ("b", "cluster", 79000.0),
                                      ("c", "standalone", 94000.0)):  # fmt: skip
                write_step(d, 1, target, "get", 200000.0, meta={"memtier_mode": mode})
                write_step(d, 1, target, "get@50", ops, meta={
                    "memtier_mode": mode, "rate_pct": 50, "rate_per_conn": 667,
                    "rate_target_ops_sec": 100000, "peak_ops_sec": 200000})  # fmt: skip

        text = self.summary(build)
        self.assertNotIn("a/get at 50%", text)  # 15% below the target, in cluster mode
        self.assertIn("b/get at 50%", text)  # 21% below
        self.assertIn("c/get at 50%", text)  # 6% below, not in cluster mode

    def test_diagnostics_without_perf_have_no_perf_columns(self):
        text = self.summary(lambda d: write_step(d, 1, "valkey", "get", 1000.0))
        diag = text.split("## server threads and counters")[1].split("##")[0]
        self.assertIn("| get | valkey | 0.75 | 0.30 | 512 | 2 |\n", diag)
        self.assertNotIn("cycles", diag)

    def test_client_warning_starts_at_70_percent(self):
        def build(d):
            write_step(d, 1, "busy", "get", 1000.0, client_cpu_s=42.0)  # 70% of 6 CPUs
            write_step(d, 1, "calm", "get", 1000.0, client_cpu_s=41.0)  # 68%

        text = self.summary(build)
        self.assertIn("busy/get: memtier used 70% of its cores", text)
        self.assertNotIn("calm/get: memtier", text)


class SweepTest(unittest.TestCase):
    def build(self, d):
        # 1 core: io-threads 1 is best. 2 cores: io2 wins get, io3 wins set.
        ops = {
            1: {"valkey-io1": {"get": 100.0, "set": 90.0}, "valkey-io2": {"get": 50.0, "set": 40.0},
                "shardcoredb": {"get": 300.0, "set": 250.0}},
            2: {"valkey-io2": {"get": 220.0, "set": 150.0}, "valkey-io3": {"get": 200.0, "set": 180.0},
                "shardcoredb": {"get": 600.0, "set": 500.0}},
        }  # fmt: skip
        for cores, targets in ops.items():
            root = Path(d) / f"cores-{cores}"
            for target, tests in targets.items():
                for test, value in tests.items():
                    # shardcoredb at 2 cores drives the client to 75% of its CPUs.
                    busy = target == "shardcoredb" and cores == 2
                    write_step(root, 1, target, test, value, server_ticks=500 * cores,
                               client_cpu_s=45.0 if busy else 12.0,
                               server_cpus="0" if cores == 1 else "0,1")  # fmt: skip
            write_step(root, 1, "shardcoredb", "get@50", 150.0 * cores, meta={
                "rate_pct": 50, "rate_per_conn": 1, "rate_target_ops_sec": 150 * cores,
                "peak_ops_sec": 300 * cores})  # fmt: skip
        (Path(d) / "cores-x").mkdir()  # not a core count: ignored

    def test_family_of(self):
        self.assertEqual(report.family_of("valkey-io12"), ("valkey", 12))
        self.assertEqual(report.family_of("valkey"), ("valkey", None))
        self.assertEqual(report.family_of("valkey-cluster"), ("valkey-cluster", None))

    def test_sweep_table(self):
        with tempfile.TemporaryDirectory() as d:
            self.build(d)
            rows = report.collect_sweep(Path(d))
            text = report.summarize_sweep(rows)
        self.assertEqual(sorted({r["cores"] for r in rows}), [1, 2])
        get = text.split("## get")[1].split("##")[0]
        # ops/s, server CPU in cores, ops per server-CPU-second, client CPU.
        self.assertIn("| 1 | valkey (io-threads 1) | 0 | 2 | 100 | n/a | 0.50 | 200 | 20% |  |", get)
        self.assertIn("| 2 | valkey (io-threads 2) | 0,1 | 2 | 220 | n/a | 1.00 | 220 | 20% |  |", get)
        self.assertIn("| 1 | shardcoredb | 0 | 2 | 300 | n/a | 0.50 | 600 | 20% |  |", get)
        self.assertIn("| 2 | shardcoredb | 0,1 | 2 | 600 | n/a | 1.00 | 600 | 75% | **client-bound** |", get)
        self.assertNotIn("io-threads 3", get)
        self.assertIn("| 2 | valkey (io-threads 3) | 0,1 | 2 | 180 |", text.split("## set")[1].split("##")[0])
        io_table = text.split("## valkey: io-threads")[1]
        self.assertIn("| cores | io-threads | get | set |", io_table)
        self.assertIn("| 1 | 1 | 100 (best) | 90 (best) |", io_table)
        self.assertIn("| 2 | 2 | 220 (best) | 150 |", io_table)
        self.assertIn("| 2 | 3 | 200 | 180 (best) |", io_table)
        self.assertNotIn("| 1 | 3 |", io_table)  # not measured at one core
        rate = text.split("## latency at a fixed rate")[1].split("##")[0]
        self.assertIn("| get | 2 | shardcoredb | 50% | 300 | 300 | 50% |", rate)

    def test_sweep_command_writes_files(self):
        with tempfile.TemporaryDirectory() as d:
            self.build(d)
            with contextlib.redirect_stdout(io.StringIO()), unittest.mock.patch.object(
                sys, "argv", ["report.py", "--sweep", d]
            ):
                report.main()
            with (Path(d) / "sweep.csv").open() as f:
                rows = list(csv.DictReader(f))
            self.assertTrue((Path(d) / "sweep.md").read_text().startswith("# Core sweep"))
        self.assertEqual({r["cores"] for r in rows}, {"1", "2"})
        self.assertEqual(len(rows), 14)


class MainTest(unittest.TestCase):
    def test_single_directory_writes_csv_summary_and_threads(self):
        with tempfile.TemporaryDirectory() as d:
            write_step(d, 1, "valkey", "load", 5000.0)
            write_step(d, 1, "valkey", "get", 1000.0, perf=PERF_OUT)
            (Path(d) / "env.txt").write_text("run_id=t\n")
            with contextlib.redirect_stdout(io.StringIO()), unittest.mock.patch.object(
                sys, "argv", ["report.py", d]
            ):
                report.main()
            with (Path(d) / "results.csv").open() as f:
                rows = list(csv.DictReader(f))
            with (Path(d) / "threads.csv").open() as f:
                threads = list(csv.DictReader(f))
            summary = (Path(d) / "summary.md").read_text()
        self.assertEqual([r["test"] for r in rows], ["get", "load"])
        self.assertEqual(rows[0]["perf_instructions"], "8000000000")
        self.assertEqual(rows[0]["rate_pct"], "")
        self.assertEqual(len(threads), 6)
        self.assertEqual(threads[0]["comm"], "srv")
        self.assertIn("## memory after load", summary)


if __name__ == "__main__":
    unittest.main()
