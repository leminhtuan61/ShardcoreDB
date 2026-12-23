#!/bin/sh
# Start script of the valkey-cluster target (see docker-compose.yml).
#
# Starts one valkey-server per CPU in CLUSTER_CPUS, each pinned to that CPU and
# listening on CLUSTER_BASE_PORT, +1, +2, ..., gives every node an equal share
# of the 16384 slots and introduces the nodes to each other. No replicas.
# Slots are assigned by hand because `valkey-cli --cluster create` refuses
# fewer than three nodes, and a server with one or two cores must work too.
set -eu

: "${CLUSTER_CPUS:?space-separated CPU numbers, one node per CPU}"
ADDR="${CLUSTER_ADDR:-127.0.0.1}"
BASE="${CLUSTER_BASE_PORT:-7400}"
SLOTS=16384

trap 'kill $(jobs -p) 2>/dev/null; exit 0' TERM INT

nodes=0
for cpu in $CLUSTER_CPUS; do
  port=$((BASE + nodes))
  # Same settings as the single-instance valkey target (persistence off, no
  # latency tracking), with one thread: the cores are used by the processes.
  taskset -c "$cpu" valkey-server \
    --port "$port" --bind "$ADDR" --protected-mode no \
    --cluster-enabled yes --cluster-config-file "/tmp/nodes-$port.conf" \
    --cluster-announce-ip "$ADDR" \
    --save "" --appendonly no --io-threads 1 --latency-tracking no \
    --dir /tmp &
  nodes=$((nodes + 1))
done

cli() { port="$1"; shift; valkey-cli -h "$ADDR" -p "$port" "$@"; }

i=0
while [ "$i" -lt "$nodes" ]; do
  port=$((BASE + i))
  until [ "$(cli "$port" ping 2>/dev/null)" = PONG ]; do sleep 0.1; done
  cli "$port" cluster addslotsrange $((i * SLOTS / nodes)) $(((i + 1) * SLOTS / nodes - 1)) >/dev/null
  # A config epoch of its own for every node, as `valkey-cli --cluster create`
  # sets it, so that the nodes do not have to resolve a collision.
  cli "$port" cluster set-config-epoch $((i + 1)) >/dev/null
  i=$((i + 1))
done
i=1
while [ "$i" -lt "$nodes" ]; do
  cli $((BASE + i)) cluster meet "$ADDR" "$BASE" >/dev/null
  i=$((i + 1))
done

echo "scbench: $nodes cluster node(s) on $ADDR, ports $BASE to $((BASE + nodes - 1)), cpus $CLUSTER_CPUS"
wait
