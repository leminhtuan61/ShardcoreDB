#!/usr/bin/env python3
"""Judge the state of the benchmark host(s) before a run.

Usage: preflight.py --dir <preflight-dir> --server-cpus SET --client-cpus SET
                    [--two-host] [--max-load N]
       preflight.py --container-names <compose-file>

The second form prints the names of the containers the harness creates, one per
line: the only containers bench/preflight.sh may remove.

Reads what bench/preflight.sh collected in <preflight-dir>:
  <host>.hostinfo    output of bench/hostinfo.sh on that host
  <host>.containers  one line per container: <kind> <name> <image> <state>
where <host> is `client` and `server`. On a single host only the `client` files
exist and describe the one docker host.

Prints the state of every host followed by the warnings, and exits with status
3 when there is at least one warning (0 when there is none). Standard library
only.
"""

import argparse
import re
import sys
from pathlib import Path

# A link slower than this can limit a run before the server does.
MIN_NIC_MBPS = 10000

# Containers the harness starts with `docker run` instead of compose: the perf
# container of run.sh and the sampler of its `snapshot` test.
EXTRA_CONTAINERS = ("scbench-perf", "scbench-sampler")


def parse_cpuset(text):
    """'0-3,6' -> {0, 1, 2, 3, 6}. Raises ValueError on anything else."""
    cpus = set()
    for part in text.strip().split(","):
        if not part:
            continue
        lo, dash, hi = part.partition("-")
        lo, hi = int(lo), int(hi if dash else lo)
        if hi < lo:
            raise ValueError(f"bad cpuset range '{part}'")
        cpus.update(range(lo, hi + 1))
    return cpus


def format_cpuset(cpus):
    """{0, 1, 2, 3, 6} -> '0-3,6'."""
    out, run = [], []
    for c in sorted(cpus):
        if run and c == run[-1] + 1:
            run.append(c)
            continue
        if run:
            out.append(run)
        run = [c]
    if run:
        out.append(run)
    return ",".join(str(r[0]) if len(r) == 1 else f"{r[0]}-{r[-1]}" for r in out)


def parse_hostinfo(text):
    """key=value lines -> dict; `siblings.N` and `numa.N` become dicts of cpu sets."""
    info = {"siblings": {}, "numa": {}}
    for line in text.splitlines():
        key, sep, value = line.partition("=")
        if not sep:
            continue
        group, dot, index = key.partition(".")
        if dot and group in ("siblings", "numa") and index.isdigit():
            try:
                info[group][int(index)] = parse_cpuset(value)
            except ValueError:
                pass
        else:
            info[key] = value.strip()
    return info


def harness_container_names(compose_text):
    """The exact names of the containers the harness creates.

    They are the `container_name` values of the compose file plus
    EXTRA_CONTAINERS. A leftover with one of these names is the harness's own
    and may be removed; any other container is somebody else's, however
    similar its name.
    """
    names = re.findall(r"^\s*container_name:\s*[\"']?([A-Za-z0-9][A-Za-z0-9_.-]*)[\"']?\s*(?:#.*)?$",
                       compose_text, re.MULTILINE)  # fmt: skip
    return sorted(set(names) | set(EXTRA_CONTAINERS))


def parse_containers(text):
    """Lines of '<kind> <name> <image> <state>' -> list of tuples."""
    return [tuple(line.split()) for line in text.splitlines() if len(line.split()) == 4]


def physical_cores(cpus, siblings):
    """The distinct cores behind a set of logical CPUs."""
    return {frozenset(siblings.get(c, {c})) for c in cpus}


def to_int(text):
    try:
        return int(text)
    except (TypeError, ValueError):
        return None


def check_host(name, info, containers, cpus, max_load, role):
    """State lines and warnings for one host. `cpus` is the set pinned on it:
    {role: set}, with the roles `server` and `client`."""
    lines, warnings = [], []

    def warn(text):
        warnings.append(f"{name}: {text}")

    lines.append(f"kernel={info.get('kernel', 'unknown')} arch={info.get('arch', 'unknown')} "
                 f"cpu={info.get('cpu_model') or 'unknown'}")  # fmt: skip
    online = info.get("cpus_online", "unknown")
    lines.append(f"cpus_online={online} isolated={info.get('cpus_isolated') or 'none'}")
    try:
        online_set = parse_cpuset(online)
    except ValueError:
        online_set = set()
    for what, wanted in cpus.items():
        missing = wanted - online_set
        if online_set and missing:
            warn(f"{what} cpuset names CPUs that are not online: {format_cpuset(missing)}")

    load = info.get("loadavg", "unknown")
    lines.append(f"loadavg={load}")
    try:
        if float(load.split()[0]) > max_load:
            warn(f"1-minute load average is {load.split()[0]} (limit {max_load:g}): "
                 "something else is running")  # fmt: skip
    except (ValueError, IndexError):
        warn("load average could not be read")

    swap_total, swap_free = to_int(info.get("SwapTotal_kb")), to_int(info.get("SwapFree_kb"))
    if swap_total is None or swap_free is None:
        lines.append("swap=unknown")
        warn("swap use could not be read")
    else:
        used = swap_total - swap_free
        paged = to_int(info.get("swap_pages_in_sample"))
        sample = info.get("swap_sample_s", "?")
        lines.append(f"swap_total_kb={swap_total} swap_used_kb={used} "
                     f"swap_pages_in_sample={info.get('swap_pages_in_sample', 'unknown')} ({sample} s)")  # fmt: skip
        if paged is None:
            # Without a sample nothing tells old swapped-out pages from paging now.
            if used > 0:
                warn(f"{used} kB of swap in use: resident memory understates, and paging adds latency")
        elif paged > 0:
            warn(f"the host paged {paged} pages in or out of swap in {sample} s: it is short of "
                 "memory, resident memory understates and paging adds latency")  # fmt: skip
        elif used > 0:
            # Pages of some earlier process that sit in swap and are not
            # touched: every server starts after this in a fresh container, so
            # none of its memory is among them. A VM that once ran short of
            # memory (Docker Desktop) keeps such pages for a long time.
            lines.append(f"  ({used} kB in swap from earlier, nothing paged during the sample: no warning)")
    lines.append(f"mem_total_kb={info.get('MemTotal_kb', 'unknown')} "
                 f"mem_available_kb={info.get('MemAvailable_kb', 'unknown')} "
                 f"thp={info.get('thp', 'unknown')}")  # fmt: skip

    governor = info.get("governor", "unknown")
    lines.append(f"governor={governor} turbo_disabled={info.get('turbo_disabled', 'unknown')} "
                 f"boost={info.get('boost', 'unknown')}")  # fmt: skip
    if governor == "unknown":
        lines.append("  (no cpufreq in sysfs: a virtual machine, or the firmware controls frequency)")
    elif any(pair.split(":")[0] != "performance" for pair in governor.split()):
        warn(f"CPU frequency governor is not `performance` on every CPU ({governor})")

    siblings = info["siblings"]
    smt = info.get("smt_active", "unknown")
    lines.append(f"smt_active={smt} smt_control={info.get('smt_control', 'unknown')}")
    for what, wanted in cpus.items():
        cores = physical_cores(wanted, siblings)
        lines.append(f"{what}_cpus={format_cpuset(wanted)} ({len(wanted)} logical CPUs on "
                     f"{len(cores)} physical cores)")  # fmt: skip
        if len(cores) < len(wanted):
            warn(f"{what} cpuset {format_cpuset(wanted)} has {len(wanted)} logical CPUs on only "
                 f"{len(cores)} physical cores (SMT siblings in one set): count cores, not CPUs")  # fmt: skip
    if "server" in cpus and "client" in cpus:
        both = cpus["server"] & cpus["client"]
        if both:
            warn(f"server and client cpusets overlap on CPU {format_cpuset(both)}")
        shared = physical_cores(cpus["server"], siblings) & physical_cores(cpus["client"], siblings)
        shared_cpus = set().union(*shared) if shared else set()
        if shared and not both:
            warn("server and client cpusets share physical cores through SMT siblings "
                 f"(CPUs {format_cpuset(shared_cpus)})")  # fmt: skip
    # A CPU the kernel does not offer to SMT at all has no sibling list here.
    if smt == "1" and not siblings:
        warn("SMT is active and the core layout could not be read")

    numa = info["numa"]
    if numa:
        lines.append("numa: " + " ".join(f"node{n}={format_cpuset(c)}" for n, c in sorted(numa.items())))
        for what, wanted in cpus.items():
            nodes = sorted(n for n, c in numa.items() if c & wanted)
            lines.append(f"{what} cpuset is on NUMA node(s) {', '.join(map(str, nodes))}")
            # A load generator spread over nodes is fine; a server whose
            # threads and memory sit on different nodes is another machine.
            if what == "server" and len(nodes) > 1:
                warn(f"server cpuset spans NUMA nodes {', '.join(map(str, nodes))}")
    else:
        lines.append("numa: no node information (a single node, or not exposed)")

    if role != "single":
        speed = to_int(info.get("nic_speed_mbps"))
        lines.append(f"nic={info.get('nic', 'unknown')} speed_mbps={info.get('nic_speed_mbps', 'unknown')} "
                     f"mtu={info.get('nic_mtu', 'unknown')} state={info.get('nic_state', 'unknown')} "
                     f"driver={info.get('nic_driver') or 'unknown'} peer={info.get('peer', 'none')}")  # fmt: skip
        if info.get("nic", "unknown") == "unknown":
            warn("the network interface towards the other host could not be determined")
        elif speed is None or speed <= 0:
            warn(f"link speed of {info['nic']} is not reported (a virtual interface?): "
                 "check that the link does not limit the run")  # fmt: skip
        elif speed < MIN_NIC_MBPS:
            warn(f"{info['nic']} is a {speed} Mb/s link: it can limit a run before the server does")

    for kind, cname, image, state in containers:
        if kind == "removed":
            lines.append(f"container {cname} ({image}, {state}): leftover of this harness, removed")
        elif kind == "leftover":
            lines.append(f"container {cname} ({image}, {state}): leftover of this harness, left in place")
            warn(f"leftover container {cname} was not removed (PREFLIGHT_CLEAN=0)")
        else:
            lines.append(f"container {cname} ({image}, {state}): not part of this harness, not touched")
            if state == "running":
                warn(f"another container is running: {cname} ({image})")
    if not containers:
        lines.append("containers: none")
    return lines, warnings


def run(directory, server_cpus, client_cpus, two_host, max_load):
    """(report text, number of warnings)."""
    directory = Path(directory)

    def load(host):
        info = parse_hostinfo((directory / f"{host}.hostinfo").read_text())
        containers_path = directory / f"{host}.containers"
        containers = parse_containers(containers_path.read_text()) if containers_path.exists() else []
        return info, containers

    out, warnings = [], []
    if two_host:
        hosts = [("client host", "client", {"client": client_cpus}, "client"),
                 ("server host", "server", {"server": server_cpus}, "server")]  # fmt: skip
    else:
        hosts = [("host", "client", {"server": server_cpus, "client": client_cpus}, "single")]
    kernels = []
    for name, files, cpus, role in hosts:
        out.append(f"{name}:")
        if not (directory / f"{files}.hostinfo").exists():
            out.append("  no host information (the tools image could not be run)")
            warnings.append(f"{name}: host state unknown, the tools image could not be run")
            continue
        info, containers = load(files)
        kernels.append(info.get("kernel"))
        lines, host_warnings = check_host(name, info, containers, cpus, max_load, role)
        out += [f"  {line}" for line in lines]
        warnings += host_warnings
    if len(set(kernels)) > 1:
        out.append(f"note: the hosts run different kernels ({', '.join(map(str, kernels))})")
    out.append(f"warnings: {len(warnings)}")
    out += [f"  WARNING {w}" for w in warnings]
    return "\n".join(out) + "\n", len(warnings)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--container-names", metavar="COMPOSE_FILE")
    parser.add_argument("--dir")
    parser.add_argument("--server-cpus")
    parser.add_argument("--client-cpus")
    parser.add_argument("--two-host", action="store_true")
    parser.add_argument("--max-load", type=float, default=1.0)
    args = parser.parse_args()
    if args.container_names:
        print("\n".join(harness_container_names(Path(args.container_names).read_text())))
        return
    if not (args.dir and args.server_cpus and args.client_cpus):
        parser.error("--dir, --server-cpus and --client-cpus are required")
    try:
        server_cpus, client_cpus = parse_cpuset(args.server_cpus), parse_cpuset(args.client_cpus)
    except ValueError as e:
        sys.exit(f"error: {e}")
    text, count = run(args.dir, server_cpus, client_cpus, args.two_host, args.max_load)
    sys.stdout.write(text)
    sys.exit(3 if count else 0)


if __name__ == "__main__":
    main()
