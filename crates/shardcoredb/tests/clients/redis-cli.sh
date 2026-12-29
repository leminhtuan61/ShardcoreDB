#!/usr/bin/env bash
# Runs PING, SET, GET, MGET, DEL, the counters, the commands for time limits,
# DBSIZE and INFO through redis-cli against a running server and compares the output.
#
#   redis-cli.sh <host> <port>
#
# SHARDCOREDB_REPLICATED=1 in the environment says that the server is a
# replicated node, which answers BGSAVE with another error.
set -euo pipefail

host="$1"
port="$2"
failures=0

# check <expected output> <command...>
check() {
  local expected="$1" actual
  shift
  actual="$(redis-cli -h "$host" -p "$port" "$@" 2>&1)" || true
  if [[ "$actual" == "$expected" ]]; then
    actual="${actual//$'\n'/ }"
    echo "ok   redis-cli ${*:0:120}  ->  ${actual:0:120}"
  else
    echo "FAIL redis-cli $*  ->  '$actual', expected '$expected'"
    failures=$((failures + 1))
  fi
}

check "PONG" PING
check "hello" PING hello
check "OK" SET greeting "hello world"
check "hello world" GET greeting
check "OK" SET other 42
check "2" DEL greeting other missing
check "" GET greeting
check "0" DEL greeting

# Conditions and expiry.
check "OK" SET lock owner-a NX PX 300
check "" SET lock owner-b NX PX 300
check "owner-a" GET lock
sleep 0.4
check "" GET lock
check "OK" SET lock owner-b NX EX 100
check "1" DEL lock

# Counters and time limits.
check "1" INCR counter
check "42" INCRBY counter 41
check "40" DECRBY counter 2
check "39" DECR counter
check "-1" TTL counter
check "1" EXPIRE counter 100
check "100" TTL counter
check "0" EXPIRE counter 200 NX
check "1" EXPIRE counter 200 GT
check "40" INCR counter
check "200" TTL counter
check "1" PERSIST counter
check "-1" PTTL counter
check "OK" SETEX session 100 token
check "OK" SET session token2 KEEPTTL
check "100" TTL session
check "OK" PSETEX brief 200 x
check "3" EXISTS counter session brief missing
sleep 0.3
check "2" EXISTS counter session brief missing
check "-2" TTL brief
check "ERR value is not an integer or out of range" INCR session
check "1" PEXPIRE session 0
check "1" DEL counter session

# Multi-key commands. With several server threads the keys are spread over
# shards, so these are gathered from more than one thread.
keys=()
for i in $(seq 1 32); do
  keys+=("multi:$i")
  check "OK" SET "multi:$i" "value-$i"
done
expected="$(for i in $(seq 1 32); do echo "value-$i"; done)"
check "$expected" MGET "${keys[@]}"
check $'value-7\n\nvalue-7\nvalue-30' MGET multi:7 multi:missing multi:7 multi:30
# The server as a whole: the keys of all shards are counted.
check "32" DBSIZE
# (INFO lines end with a carriage return.)
check $'# Keyspace\r\ndb0:keys=32,expires=0,avg_ttl=0\r' INFO keyspace
check "32" DEL "${keys[@]}" multi:missing multi:1
check "0" DBSIZE
check $'# Keyspace\r' INFO keyspace
if [[ "${SHARDCOREDB_REPLICATED:-0}" == 1 ]]; then
  check "ERR snapshots are not available in replicated mode yet: a server started with --peers keeps its data in the logs of its data directory" BGSAVE
else
  check "ERR snapshots are disabled: the server was started without --snapshot-dir" BGSAVE
fi
check "$(for _ in $(seq 1 32); do echo; done)" MGET "${keys[@]}"

# What redis-cli itself asks for when it starts in interactive mode.
check "" COMMAND DOCS
check "ERR unknown command 'FLUSHALL', with args beginning with: " FLUSHALL

# Several commands over one connection, read from standard input.
expected=$'OK\nv\n1\n'
actual="$(printf 'SET k v\nGET k\nDEL k\nGET k\n' | redis-cli -h "$host" -p "$port")"
if [[ "$actual"$'\n' == "$expected" ]]; then
  echo "ok   redis-cli (commands from stdin)"
else
  echo "FAIL redis-cli (commands from stdin)  ->  '$actual'"
  failures=$((failures + 1))
fi

# A binary value read from standard input and written back out unchanged.
blob="$(mktemp)"
trap 'rm -f "$blob"' EXIT
head -c 100000 /dev/urandom >"$blob"
check "OK" -x SET blob <"$blob"
if redis-cli -h "$host" -p "$port" GET blob | head -c 100000 | cmp -s - "$blob"; then
  echo "ok   redis-cli GET blob  ->  the 100000 random bytes that were stored"
else
  echo "FAIL redis-cli GET blob  ->  differs from what was stored"
  failures=$((failures + 1))
fi
check "1" DEL blob

exit "$((failures > 0))"
