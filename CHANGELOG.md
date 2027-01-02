# Changelog

## 0.1.0

The first release: an in-memory key-value store for Linux that speaks a
subset of the Redis protocol (RESP2). One process runs one thread per
core; each thread has its own io_uring event loop and its own shard of
the keys. It is in early development and not ready for production.

### What it can do

- Strings (`GET`, `MGET`, `SET` with its options, `SETEX`, `PSETEX`,
  `MSET`, `MSETNX`, `DEL`, `EXISTS`), counters (`INCR`, `INCRBY`,
  `DECR`, `DECRBY`) and time limits on keys (the `EXPIRE` family,
  `TTL`, `PTTL`, `PERSIST`).
- Hashes: `HSET`, `HSETNX`, `HGET`, `HMGET`, `HGETALL`, `HDEL`,
  `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HSTRLEN`, `HINCRBY`.
- Lists: `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX`.
- Sets: `SADD`, `SREM`, `SISMEMBER`, `SCARD`, `SMEMBERS`.
- Sorted sets: `ZADD` with its options, `ZREM`, `ZSCORE`, `ZINCRBY`,
  `ZRANK`, `ZCARD`, and `ZRANGE` by rank and by score.
- `TYPE`.
- `MGET`, `MSET`, `MSETNX`, `DEL` and `EXISTS` are atomic on keys of any
  shards (`--multi-key atomic`, the default), or split by shard
  (`--multi-key split`).
- Transactions on keys of any shards: `MULTI`, `EXEC`, `DISCARD`,
  `WATCH`, `UNWATCH`.
- Copies of hot keys (`--hot-keys`, on by default): a key that is read
  far more than the others is copied to every thread, which then answers
  `GET` of it itself. Off with replication.
- A memory limit (`--max-memory`), and eviction of strings that have not
  been used lately (`--max-memory-policy allkeys-clock` or
  `volatile-clock`).
- Snapshots without `fork` on request (`BGSAVE`, `SAVE`), loaded at
  startup.
- Limits for clients that do not read their replies.
- Replication with the cargo feature `replication`, which is off by
  default: a write-ahead log and a Raft group per shard, one leader node
  at a time, snapshots sent to a node that is far behind, and nodes
  added, promoted and removed with the `MEMBER` commands. An answered
  write is kept through the loss of one of three nodes.

The commands and their options are in [docs/commands.md](docs/commands.md).

### Known limits

- Without replication, writes made after the last snapshot are lost when
  the server stops. There is no automatic snapshot and no append-only
  log.
- On a replicated node (`--peers`) there are strings, counters and time
  limits only: no hashes, lists, sets or sorted sets, no transactions, no
  eviction, and commands on keys of several shards are not atomic.
- The nodes of a replicated cluster have only run together on one machine
  and reached each other over loopback: in short tests on x86-64 and
  arm64, and for up to three hours under a light load on arm64. Power
  loss, real disks, nodes on several hosts, longer runs and hours under a
  high load have not been tested.
  One node serves all clients, and a client has to find the leader
  itself.
- A replicated node that has lost the log of a shard is not started, and
  one whose committed log is not that of its leader stops. The loss of the
  newest part of a log is not always noticed
  ([which losses are](docs/replication.md#a-data-directory-that-has-lost-a-part)), and an old `node.meta` that
  is put back by hand can end the process once.
- Clients that send large values to a replicated cluster without waiting
  for the answers can cost the leader its place, because it sends no
  heartbeat while it cuts its log. What is on its way to a follower is
  limited to about 6 MiB, but a value of more than about 2 MiB can still
  overflow the connection to a slow node; what was dropped is sent again.
- Hashes, lists, sets and sorted sets are never evicted, and next to
  large ones strings are evicted before the memory limit is used in full.
  Their speed and their memory per element have not been measured. A large
  sorted set takes about twice the memory of a hash with the same
  contents.
- A snapshot is exact per shard, but the shards start it at different
  moments.
- No authentication, no TLS, no RESP3, no scripting, no pub/sub, no
  streams, no blocking commands, no cluster mode, no configuration file.
- Shutdown is not graceful: requests in progress are abandoned.
- Linux with kernel 6.0 or later, at most 256 threads.
- Most kernels have a fault by which, rarely, the wake-up for input that
  has arrived is lost; the server finds such input by itself after about
  100 ms
  ([which kernels](docs/limitations.md#current-limitations-of-the-code-on-main)).
- Some kernels close a file late that the server has closed. The server
  ends a connection before it closes the socket, so the client is told at
  once; the memory of the socket, or the space of a deleted file, can be
  given back about 100 ms later
  ([which kernels](docs/limitations.md#current-limitations-of-the-code-on-main)).
- Commands on keys of several shards are slower than with
  `--multi-key split`: `MSET` and `MGET` of 16 keys reach 0.80 to 0.88 of
  its throughput on 2 and 4 cores
  ([measured](docs/benchmarks.md#what-atomic-commands-across-shards-cost)).
- Throughput falls by 10 to 12% while a snapshot runs, measured on 2
  cores with 10,000,000 keys; the aim was less than 10%
  ([measured](docs/benchmarks.md#a-snapshot-under-load)).
- All performance figures come from one laptop (a Docker Desktop VM on an
  Apple M1 Pro) and say nothing about more than 4 cores.

The full lists are in [docs/limitations.md](docs/limitations.md) and
[docs/replication.md](docs/replication.md#limits-and-what-has-not-been-verified).
