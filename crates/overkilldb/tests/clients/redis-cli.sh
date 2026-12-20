#!/usr/bin/env bash
# Runs PING, SET, GET, MGET and DEL through redis-cli against a running server
# and compares the output.
#
#   redis-cli.sh <host> <port>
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
check "32" DEL "${keys[@]}" multi:missing multi:1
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
