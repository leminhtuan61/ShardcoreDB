#!/bin/sh
# Prints the state of a benchmark host as key=value lines, for preflight.py.
#
#   hostinfo.sh [peer-address]
#
# preflight.sh runs it inside the tools container with host networking, on the
# docker host it wants to look at: /proc and /sys of a container show the CPUs,
# memory and load of the host, and with host networking its interfaces. The
# peer address is the server's address; the interface that holds it (on the
# server host) or that routes to it (on the client host) is reported as `nic`.
# Everything that cannot be read is reported as `unknown`, never left out.
peer="${1:-}"
cpu=/sys/devices/system/cpu

first_line() { head -n 1 "$1" 2>/dev/null || echo unknown; }

echo "kernel=$(uname -r)"
echo "arch=$(uname -m)"
# x86 names the CPU in /proc/cpuinfo; arm64 does not, and lscpu then gives at
# least the vendor (inside a virtual machine often nothing more).
cpu_model="$(sed -n 's/^model name[[:space:]]*:[[:space:]]*//p' /proc/cpuinfo | head -n 1)"
if [ -z "$cpu_model" ] && command -v lscpu >/dev/null 2>&1; then
  cpu_model="$(lscpu 2>/dev/null | awk -F: '
    /^(Vendor ID|Model name):/ { v = $2; gsub(/^[ \t]+|[ \t]+$/, "", v); if (v != "" && v != "-") out = out (out ? " " : "") v }
    END { print out }')"
fi
echo "cpu_model=$cpu_model"
echo "cpus_online=$(first_line "$cpu"/online)"
echo "cpus_isolated=$(first_line "$cpu"/isolated)"
echo "loadavg=$(first_line /proc/loadavg)"
awk '/^(MemTotal|MemAvailable|SwapTotal|SwapFree):/ { sub(":", "", $1); print $1 "_kb=" $2 }' /proc/meminfo
# Paging now, as opposed to pages that were swapped out at some time and are
# still there: pages swapped in and out during a short sample.
swap_sample_s=2
swapped() { awk '$1 == "pswpin" || $1 == "pswpout" { n += $2 } END { print n + 0 }' /proc/vmstat 2>/dev/null; }
if [ -r /proc/vmstat ]; then
  s1="$(swapped)"; sleep "$swap_sample_s"; s2="$(swapped)"
  echo "swap_pages_in_sample=$((s2 - s1))"
else
  echo "swap_pages_in_sample=unknown"
fi
echo "swap_sample_s=$swap_sample_s"
echo "thp=$(first_line /sys/kernel/mm/transparent_hugepage/enabled)"

# Frequency governor of every CPU, as "<governor>:<number of CPUs>" pairs.
governors="$(cat "$cpu"/cpu[0-9]*/cpufreq/scaling_governor 2>/dev/null | sort | uniq -c \
  | awk '{ printf "%s%s:%s", (NR > 1 ? " " : ""), $2, $1 }')"
echo "governor=${governors:-unknown}"
echo "turbo_disabled=$(first_line "$cpu"/intel_pstate/no_turbo)"
echo "boost=$(first_line "$cpu"/cpufreq/boost)"

echo "smt_active=$(first_line "$cpu"/smt/active)"
echo "smt_control=$(first_line "$cpu"/smt/control)"
# Hardware threads that share a core with each CPU.
for d in "$cpu"/cpu[0-9]*; do
  [ -r "$d/topology/thread_siblings_list" ] || continue
  echo "siblings.${d##*/cpu}=$(cat "$d/topology/thread_siblings_list")"
done
nodes=0
for d in /sys/devices/system/node/node[0-9]*; do
  [ -r "$d/cpulist" ] || continue
  echo "numa.${d##*/node}=$(cat "$d/cpulist")"
  nodes=$((nodes + 1))
done
echo "numa_nodes=$nodes"

# The interface between client and server.
nic=""
if [ -n "$peer" ] && command -v ip >/dev/null 2>&1; then
  # Server host: the interface that has the address.
  nic="$(ip -o -4 addr show 2>/dev/null | awk -v a="$peer" '{ split($4, x, "/"); if (x[1] == a) { print $2; exit } }')"
  # Client host: the interface the route to it leaves through.
  [ -n "$nic" ] || nic="$(ip -o route get "$peer" 2>/dev/null | sed -n 's/.* dev \([^ ]*\).*/\1/p' | head -n 1)"
fi
echo "peer=${peer:-none}"
echo "nic=${nic:-unknown}"
if [ -n "$nic" ]; then
  n="/sys/class/net/$nic"
  # Virtual interfaces report -1 or refuse to be read.
  echo "nic_speed_mbps=$(cat "$n/speed" 2>/dev/null || echo unknown)"
  echo "nic_mtu=$(first_line "$n/mtu")"
  echo "nic_state=$(first_line "$n/operstate")"
  driver="$(readlink "$n/device/driver" 2>/dev/null)"
  echo "nic_driver=${driver##*/}"
fi
