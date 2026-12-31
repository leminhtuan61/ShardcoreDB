"""Tests for bench/verify_tables.py: the tables of what verify.sh measures.

Run with: python3 -m unittest discover -s bench/tests
"""

import contextlib
import csv
import io
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import verify_tables  # noqa: E402

FIELDS = ["test", "ops_sec", "p50_ms", "p99_ms", "p999_ms", "server_cpu_cores", "client_cpu_pct",
          "client_cpus", "server_cpus"]  # fmt: skip


def invocation(root, name, rows, *, done=True, leader=None, nodes=None):
    """One invocation directory as verify.sh leaves it. rows: {test: (ops, p999, client %)}."""
    d = Path(root) / "throughput" / name
    target = d / "run1" / "shardcoredb"
    target.mkdir(parents=True)
    with open(d / "results.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerow(dict(zip(FIELDS, ["load", 1, 1, 1, 1, 1, 1, "6-7", "0-1"])))
        for test, (ops, p999, client) in rows.items():
            w.writerow(dict(zip(FIELDS, [test, ops, 0.5, 1.5, p999, 0.9, client, "6-7", "0-1"])))
    if done:
        (d / "done").write_text("attempt=1\n")
    if leader:
        (target / "leader.txt").write_text(leader + "\n")
        for test in rows:
            step = target / test
            step.mkdir()
            (step / "nodes_cpu.before").write_text("".join(f"CPU {n} 0 100.0\n" for n in nodes))
            (step / "nodes_cpu.after").write_text(
                "".join(f"CPU {n} {int(cores * 10e6)} 110.0\n" for n, cores in nodes.items()))


def tables(root):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        verify_tables.main([str(root)])
    return out.getvalue()


def row(text, test, config):
    return next(line for line in text.splitlines() if line.startswith(f"| {test} | {config}"))


class Throughput(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        root = self.dir.name
        for repeat, (a, b0, c) in enumerate([(1000000, 400000, 300000), (1100000, 420000, 410000),
                                             (900000, 380000, 390000)], start=1):  # fmt: skip
            invocation(root, f"disk-2t-p16-A-r{repeat}", {"set": (a, 4.0, 75.0 if repeat == 2 else 40.0)})
            invocation(root, f"disk-2t-p16-B0-r{repeat}", {"set": (b0, 9.0, 20.0)})
            invocation(root, f"disk-2t-p16-C-r{repeat}",
                       {"set": (c, verify_tables.CEILING_MS if repeat == 3 else 20.0 + repeat, 15.0)},
                       leader="shardcoredb-2",
                       nodes={"shardcoredb": 0.3, "shardcoredb-2": 1.2, "shardcoredb-3": 0.5})  # fmt: skip
        self.text = tables(root)

    def test_the_medium_is_named_as_what_it_is(self):
        self.assertIn("writable layer of the containers", self.text)
        self.assertIn("2 threads per node; pipeline 16; load generator on cores 6-7", self.text)

    def test_a_figure_comes_with_its_spread(self):
        self.assertIn("| 1000k (900k–1100k)", row(self.text, "set", "A"))
        self.assertIn("| 400k (380k–420k) |", row(self.text, "set", "B0"))

    def test_a_cell_in_which_the_load_generator_is_the_limit_is_marked(self):
        self.assertIn("**client-bound**", row(self.text, "set", "A"))
        self.assertNotIn("client-bound", row(self.text, "set", "B0"))

    def test_a_ratio_says_whether_the_repeats_overlap(self):
        self.assertIn("| 0.40 (0.35–0.47), behind |", row(self.text, "set", "B0"))
        self.assertIn("| 0.97 (0.71–1.08), overlap |", row(self.text, "set", "C"))

    def test_the_cpu_of_a_cluster_is_that_of_the_leader_and_of_the_followers(self):
        self.assertIn("| 1.20 (1.20–1.20) | 0.40 (0.30–0.50) |", row(self.text, "set", "C"))

    def test_a_percentile_at_the_ceiling_of_memtier_is_left_out(self):
        self.assertIn("| 22 (21–22) |", row(self.text, "set", "C"))

    def test_an_invocation_that_did_not_end_is_left_out(self):
        invocation(self.dir.name, "disk-2t-p16-A-r4", {"set": (5000000, 4.0, 10.0)}, done=False)
        self.assertEqual(tables(self.dir.name), self.text)

    def test_one_repeat_is_not_called_ahead_or_behind(self):
        with tempfile.TemporaryDirectory() as root:
            invocation(root, "tmpfs-1t-p1-A-r1", {"get": (100000, 1.0, 10.0)})
            invocation(root, "tmpfs-1t-p1-B0-r1", {"get": (50000, 1.0, 10.0)})
            self.assertIn("| 0.50, one run |", row(tables(root), "get", "B0"))


class FailoverAndStart(unittest.TestCase):
    def test_failover_gives_the_median_and_the_worst_run(self):
        with tempfile.TemporaryDirectory() as root:
            d = Path(root) / "failover-remove"
            d.mkdir()
            with open(d / "failover.csv", "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(["run", "how", "failover_ms", "stop_to_first_write_ms"])
                w.writerows([[1, "remove", 4.0, 80.0], [2, "remove", 9.0, 120.0], [3, "remove", 5.0, 90.0],
                             [4, "remove", "", ""]])  # fmt: skip
            text = tables(root)
            self.assertIn("| removed (`MEMBER REMOVE`) | 4 | 3 | 90 (80–120) | 120 | 5 (4–9) | 9 |", text)

    def test_the_start_of_a_node_per_case(self):
        with tempfile.TemporaryDirectory() as root:
            d = Path(root) / "start"
            d.mkdir()
            with open(d / "start.csv", "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(["what", "cache", "run", "ready_s", "snapshots_loaded_s", "loads_done", "applied"])
                w.writerows([["full-log", "cold", 1, 0.35, "", 0, 9], ["full-log", "cold", 2, 0.88, "", 0, 9],
                             ["full-log", "cold", 3, 0.17, "", 0, 9], ["snapshot", "warm", 1, 1.75, 1.76, 2, 9]])  # fmt: skip
            text = tables(root)
            self.assertIn("| full log, no snapshot | cold | 3 | 0.35 (0.17–0.88) |  | 0 |", text)
            self.assertIn("| behind by a snapshot | warm | 1 | 1.75 (1.75–1.75) | 1.76 (1.76–1.76) | 2 |", text)

    def test_nothing_measured_is_an_error(self):
        with tempfile.TemporaryDirectory() as root, self.assertRaises(SystemExit):
            tables(root)


if __name__ == "__main__":
    unittest.main()
