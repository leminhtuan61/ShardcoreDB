"""Tests for bench/preflight.py and bench/hostinfo.sh.

Run with: python3 -m unittest discover -s bench/tests
"""

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

BENCH = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BENCH))

import preflight  # noqa: E402

# A quiet 8-core host with SMT: CPU n and n+8 share a core; two NUMA nodes.
HOST = {
    "kernel": "6.8.0",
    "arch": "x86_64",
    "cpu_model": "Some CPU",
    "cpus_online": "0-15",
    "cpus_isolated": "",
    "loadavg": "0.05 0.10 0.08 1/300 1234",
    "MemTotal_kb": "65000000",
    "MemAvailable_kb": "60000000",
    "SwapTotal_kb": "8000000",
    "SwapFree_kb": "8000000",
    "swap_pages_in_sample": "0",
    "swap_sample_s": "2",
    "thp": "always [madvise] never",
    "governor": "performance:16",
    "smt_active": "1",
    "smt_control": "on",
    "numa_nodes": "2",
    "peer": "10.0.0.2",
    "nic": "eth1",
    "nic_speed_mbps": "25000",
    "nic_mtu": "9000",
    "nic_state": "up",
    "nic_driver": "mlx5_core",
}


def hostinfo(**changes):
    values = {**HOST, **changes}
    lines = [f"{k}={v}" for k, v in values.items() if v is not None]
    lines += [f"siblings.{c}={c % 8},{c % 8 + 8}" for c in range(16)]
    lines += ["numa.0=0-3,8-11", "numa.1=4-7,12-15"]
    return "\n".join(lines) + "\n"


def check(server, client, two_host=False, max_load=1.0, server_info=None, client_info=None,
          containers=""):  # fmt: skip
    """Run preflight over a directory made for the case: (text, warning count)."""
    with tempfile.TemporaryDirectory() as d:
        (Path(d) / "client.hostinfo").write_text(client_info or hostinfo())
        (Path(d) / "client.containers").write_text(containers)
        if two_host:
            (Path(d) / "server.hostinfo").write_text(server_info or hostinfo())
            (Path(d) / "server.containers").write_text("")
        return preflight.run(d, preflight.parse_cpuset(server), preflight.parse_cpuset(client),
                             two_host, max_load)  # fmt: skip


class CpusetTest(unittest.TestCase):
    def test_parse_and_format(self):
        self.assertEqual(preflight.parse_cpuset("0-3,6"), {0, 1, 2, 3, 6})
        self.assertEqual(preflight.parse_cpuset("5"), {5})
        self.assertEqual(preflight.parse_cpuset("0,1,2"), {0, 1, 2})
        self.assertEqual(preflight.parse_cpuset(""), set())
        self.assertEqual(preflight.format_cpuset({0, 1, 2, 3, 6}), "0-3,6")
        self.assertEqual(preflight.format_cpuset({7}), "7")
        self.assertEqual(preflight.format_cpuset(set()), "")

    def test_bad_cpusets_are_refused(self):
        for bad in ("a", "3-1", "0-", "1;2"):
            with self.assertRaises(ValueError, msg=bad):
                preflight.parse_cpuset(bad)


class HostinfoParseTest(unittest.TestCase):
    def test_groups_and_plain_keys(self):
        info = preflight.parse_hostinfo(hostinfo())
        self.assertEqual(info["kernel"], "6.8.0")
        self.assertEqual(info["siblings"][9], {1, 9})
        self.assertEqual(info["numa"][1], {4, 5, 6, 7, 12, 13, 14, 15})
        self.assertEqual(len(info["siblings"]), 16)

    def test_junk_is_ignored(self):
        info = preflight.parse_hostinfo("no equals sign\nsiblings.x=1\nsiblings.2=bad\nloadavg=1 2 3\n")
        self.assertEqual(info["siblings"], {})
        self.assertEqual(info["loadavg"], "1 2 3")


class SingleHostTest(unittest.TestCase):
    def test_a_quiet_host_with_separate_cores_has_no_warning(self):
        text, count = check("0-1", "2-7")
        self.assertEqual(count, 0, text)
        self.assertIn("warnings: 0", text)
        self.assertIn("server_cpus=0-1 (2 logical CPUs on 2 physical cores)", text)
        self.assertIn("numa: node0=0-3,8-11 node1=4-7,12-15", text)
        self.assertNotIn("nic=", text)  # one host: no link between client and server

    def test_overlapping_cpusets(self):
        text, count = check("0-3", "2-7")
        self.assertIn("WARNING host: server and client cpusets overlap on CPU 2-3", text)
        self.assertGreaterEqual(count, 1)

    def test_smt_siblings_inside_one_set_and_across_the_sets(self):
        text, _ = check("0,8", "2-7")
        self.assertIn("server cpuset 0,8 has 2 logical CPUs on only 1 physical cores", text)
        text, _ = check("0-1", "8-9")
        self.assertIn("server and client cpusets share physical cores through SMT siblings (CPUs 0-1,8-9)", text)

    def test_numa_span(self):
        text, _ = check("2-5", "6-7")
        self.assertIn("WARNING host: server cpuset spans NUMA nodes 0, 1", text)

    def test_load_swap_and_governor(self):
        text, count = check("0-1", "2-7", client_info=hostinfo(
            loadavg="3.20 1.00 0.50 2/300 99", swap_pages_in_sample="37", governor="performance:8 powersave:8"))  # fmt: skip
        self.assertEqual(count, 3, text)
        self.assertIn("1-minute load average is 3.20 (limit 1)", text)
        self.assertIn("the host paged 37 pages in or out of swap in 2 s", text)
        self.assertIn("governor is not `performance` on every CPU (performance:8 powersave:8)", text)
        # The limit is a knob.
        _, count = check("0-1", "2-7", max_load=4, client_info=hostinfo(loadavg="3.20 1.00 0.50 2/300 99"))
        self.assertEqual(count, 0)

    def test_swap_in_use_without_paging_is_not_a_warning(self):
        # Pages swapped out long ago (Docker Desktop's VM keeps them) do not
        # belong to a server that starts after the preflight.
        text, count = check("0-1", "2-7", client_info=hostinfo(SwapFree_kb="7000000"))
        self.assertEqual(count, 0, text)
        self.assertIn("swap_used_kb=1000000 swap_pages_in_sample=0 (2 s)", text)
        self.assertIn("1000000 kB in swap from earlier, nothing paged during the sample", text)

    def test_swap_in_use_without_a_sample_is_a_warning(self):
        # A hostinfo without the sample cannot tell old pages from paging now.
        text, count = check("0-1", "2-7", client_info=hostinfo(
            SwapFree_kb="7000000", swap_pages_in_sample=None, swap_sample_s=None))  # fmt: skip
        self.assertEqual(count, 1, text)
        self.assertIn("1000000 kB of swap in use", text)
        text, count = check("0-1", "2-7", client_info=hostinfo(swap_pages_in_sample="unknown"))
        self.assertEqual(count, 0, text)

    def test_no_cpufreq_is_reported_and_not_a_warning(self):
        text, count = check("0-1", "2-7", client_info=hostinfo(governor="unknown"))
        self.assertEqual(count, 0, text)
        self.assertIn("governor=unknown", text)
        self.assertIn("no cpufreq in sysfs", text)

    def test_offline_cpus(self):
        text, _ = check("0-1", "14-17")
        self.assertIn("client cpuset names CPUs that are not online: 16-17", text)

    def test_containers(self):
        containers = ("removed scbench-valkey valkey/valkey:9.2.2 exited\n"
                      "other db postgres:17 running\n"
                      "other old busybox exited\n")  # fmt: skip
        text, count = check("0-1", "2-7", containers=containers)
        self.assertEqual(count, 1, text)
        self.assertIn("container scbench-valkey (valkey/valkey:9.2.2, exited): leftover of this harness, removed", text)
        self.assertIn("container db (postgres:17, running): not part of this harness, not touched", text)
        self.assertIn("WARNING host: another container is running: db (postgres:17)", text)
        self.assertNotIn("another container is running: old", text)
        text, count = check("0-1", "2-7", containers="leftover scbench-redis img running\n")
        self.assertIn("leftover container scbench-redis was not removed", text)
        self.assertEqual(count, 1)

    def test_container_with_the_project_prefix_is_another_container(self):
        text, count = check("0-1", "2-7", containers="other scdb-dev shardcoredb-dev running\n")
        self.assertIn("container scdb-dev (shardcoredb-dev, running): not part of this harness, not touched", text)
        self.assertIn("WARNING host: another container is running: scdb-dev (shardcoredb-dev)", text)
        self.assertEqual(count, 1)

    def test_harness_container_names(self):
        compose = ("services:\n"
                   "  a:\n"
                   "    container_name: scbench-a\n"
                   "  b:\n"
                   '    container_name: "scbench-b"  # quoted\n'
                   "  c:\n"
                   "    image: scbench-c:local\n"
                   "    # container_name: scbench-commented\n")  # fmt: skip
        self.assertEqual(preflight.harness_container_names(compose), ["scbench-a", "scbench-b", "scbench-perf", "scbench-sampler"])

    def test_harness_container_names_of_the_compose_file(self):
        names = preflight.harness_container_names((BENCH / "docker-compose.yml").read_text())
        for name in ("scbench-shardcoredb", "scbench-valkey", "scbench-valkey-cluster", "scbench-dragonfly",
                     "scbench-client", "scbench-tools", "scbench-perf"):  # fmt: skip
            self.assertIn(name, names)
        for name in names:
            self.assertTrue(name.startswith("scbench-"), name)


# A stand-in for the docker client: lists four containers, records every call
# and fails everything else, so preflight.sh runs without a docker daemon.
FAKE_DOCKER = """#!/bin/sh
echo "$*" >> "$FAKE_DOCKER_LOG"
case "$1" in
  ps) printf '%s\\n' 'scbench-valkey valkey/valkey:9.2.2 exited' 'scbench-perf scbench-tools:local running' \\
        'scdb-dev shardcoredb-dev running' 'scbench-mine busybox running' 'db postgres:17 running' ;;
  rm) ;;
  *) exit 1 ;;
esac
"""


class PreflightScript(unittest.TestCase):
    """bench/preflight.sh removes the harness's own containers and no others."""

    def run_script(self, clean):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            (tmp / "bin").mkdir()
            fake = tmp / "bin" / "docker"
            fake.write_text(FAKE_DOCKER)
            fake.chmod(0o755)
            env = dict(os.environ, PATH=f"{tmp / 'bin'}{os.pathsep}{os.environ['PATH']}",
                       FAKE_DOCKER_LOG=str(tmp / "calls"), SERVER_CPUS="0-1", CLIENT_CPUS="2-3",
                       PREFLIGHT_CLEAN=clean, PREFLIGHT_WAIT="0", STRICT="0")  # fmt: skip
            env.pop("SERVER_SSH", None)
            done = subprocess.run(["bash", str(BENCH / "preflight.sh"), str(tmp / "out")], env=env,
                                  capture_output=True, text=True, check=False)  # fmt: skip
            self.assertEqual(done.returncode, 0, done.stderr)
            calls = (tmp / "calls").read_text().splitlines()
            listed = (tmp / "out" / "preflight" / "client.containers").read_text().splitlines()
            return [c for c in calls if c.split()[0] in ("rm", "stop", "kill")], listed

    def test_removes_only_its_own_containers(self):
        removals, listed = self.run_script("1")
        self.assertEqual(removals, ["rm -f scbench-valkey", "rm -f scbench-perf"])
        self.assertEqual(listed, ["removed scbench-valkey valkey/valkey:9.2.2 exited",
                                  "removed scbench-perf scbench-tools:local running",
                                  "other scdb-dev shardcoredb-dev running",
                                  "other scbench-mine busybox running",
                                  "other db postgres:17 running"])  # fmt: skip

    def test_clean_switch_off_removes_nothing(self):
        removals, listed = self.run_script("0")
        self.assertEqual(removals, [])
        self.assertEqual(listed[:3], ["leftover scbench-valkey valkey/valkey:9.2.2 exited",
                                      "leftover scbench-perf scbench-tools:local running",
                                      "other scdb-dev shardcoredb-dev running"])  # fmt: skip

    def test_missing_host_information_is_a_warning(self):
        with tempfile.TemporaryDirectory() as d:
            text, count = preflight.run(d, {0}, {1}, False, 1.0)
        self.assertEqual(count, 1)
        self.assertIn("host state unknown", text)


class TwoHostTest(unittest.TestCase):
    def test_quiet_pair(self):
        text, count = check("0-3", "0-7", two_host=True)
        self.assertEqual(count, 0, text)
        self.assertIn("client host:", text)
        self.assertIn("server host:", text)
        self.assertIn("nic=eth1 speed_mbps=25000 mtu=9000 state=up driver=mlx5_core peer=10.0.0.2", text)
        # The same CPU numbers on two machines are not an overlap.
        self.assertNotIn("overlap", text)

    def test_slow_unknown_and_missing_link(self):
        text, _ = check("0-3", "0-7", two_host=True, server_info=hostinfo(nic_speed_mbps="1000"))
        self.assertIn("WARNING server host: eth1 is a 1000 Mb/s link", text)
        text, _ = check("0-3", "0-7", two_host=True, client_info=hostinfo(nic_speed_mbps="-1"))
        self.assertIn("WARNING client host: link speed of eth1 is not reported", text)
        text, _ = check("0-3", "0-7", two_host=True, client_info=hostinfo(nic="unknown", nic_speed_mbps=None))
        self.assertIn("WARNING client host: the network interface towards the other host could not be", text)

    def test_different_kernels_are_noted(self):
        text, count = check("0-3", "0-7", two_host=True, server_info=hostinfo(kernel="6.11.0"))
        self.assertEqual(count, 0)
        self.assertIn("note: the hosts run different kernels (6.8.0, 6.11.0)", text)

    def test_each_set_is_checked_on_its_own_host(self):
        # 0 and 8 are siblings: a warning for the server's set on the server host only.
        text, count = check("0,8", "0-7", two_host=True)
        self.assertEqual(count, 1, text)
        self.assertIn("WARNING server host: server cpuset 0,8", text)


class CommandLineTest(unittest.TestCase):
    def run_cli(self, d, *args):
        return subprocess.run([sys.executable, str(BENCH / "preflight.py"), "--dir", d, *args],
                              capture_output=True, text=True)  # fmt: skip

    def test_exit_status(self):
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "client.hostinfo").write_text(hostinfo())
            quiet = self.run_cli(d, "--server-cpus", "0-1", "--client-cpus", "2-7")
            overlap = self.run_cli(d, "--server-cpus", "0-3", "--client-cpus", "2-7")
            bad = self.run_cli(d, "--server-cpus", "x", "--client-cpus", "2-7")
        self.assertEqual(quiet.returncode, 0, quiet.stdout + quiet.stderr)
        self.assertEqual(overlap.returncode, 3)
        self.assertIn("overlap", overlap.stdout)
        self.assertEqual(bad.returncode, 1)


@unittest.skipUnless(sys.platform.startswith("linux"), "hostinfo.sh reads /proc and /sys")
class HostinfoScriptTest(unittest.TestCase):
    def test_output_of_this_machine_is_understood(self):
        out = subprocess.run(["sh", str(BENCH / "hostinfo.sh"), "127.0.0.1"],
                             capture_output=True, text=True, check=True).stdout  # fmt: skip
        info = preflight.parse_hostinfo(out)
        for key in ("kernel", "cpu_model", "cpus_online", "loadavg", "MemTotal_kb", "SwapTotal_kb",
                    "swap_pages_in_sample", "governor", "smt_active", "numa_nodes", "nic", "peer"):  # fmt: skip
            self.assertIn(key, info, out)
        online = preflight.parse_cpuset(info["cpus_online"])
        self.assertTrue(online)
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "client.hostinfo").write_text(out)
            text, _ = preflight.run(d, {min(online)}, {max(online)}, False, 1000.0)
        self.assertIn(f"kernel={info['kernel']}", text)
        self.assertNotIn("could not be read", text)


if __name__ == "__main__":
    unittest.main()
