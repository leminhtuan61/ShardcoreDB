# Commands

Every command the server answers, with its options and its differences from Redis, followed
by a few usage patterns. Anything not listed here is answered with an `unknown command`
error.

## Supported commands

The server speaks RESP2. Requests can be pipelined; replies come back in request order.

| Command | Notes |
|---|---|
| `PING [message]` | |
| `GET key` | |
| `MGET key [key ...]` | Keys on several shards are read by their owning threads and gathered into one reply. |
| `SET key value [NX \| XX] [EX seconds \| PX milliseconds \| EXAT unix-seconds \| PXAT unix-milliseconds \| KEEPTTL]` | `GET` and the `IFEQ` family are not supported and are answered with a syntax error. |
| `SETEX key seconds value`, `PSETEX key milliseconds value` | |
| `DEL key [key ...]` | Keys on several shards are deleted by their owning threads; the reply is the total. |
| `EXISTS key [key ...]` | Split per key across shards like `MGET`; a key mentioned twice is counted twice. |
| `EXPIRE key seconds`, `PEXPIRE key milliseconds`, `EXPIREAT key unix-seconds`, `PEXPIREAT key unix-milliseconds`, each with `[NX \| XX \| GT \| LT]` | |
| `TTL key`, `PTTL key` | |
| `PERSIST key` | |
| `INCR key`, `INCRBY key increment`, `DECR key`, `DECRBY key decrement` | 64-bit signed integers. The key keeps its time limit. |
| `DBSIZE` | Keys on all shards, added up. Can include expired keys that have not been removed yet. |
| `INFO [section ...]` | Sections `Server`, `Clients`, `Memory`, `Persistence`, `Stats` and `Keyspace`, added up over all shards. `Memory` has `used_memory` by the engine's own accounting and, of the item log, `log_live_bytes`, `log_dead_bytes` and `log_segments` (1 MiB each, including one kept as a spare). `log_dead_bytes` is every byte of the log that holds no live item: what deletes, overwrites and expiry left behind and the cleaner has not collected, and also the unused end of each full segment, where the next item did not fit. It is therefore not zero after a plain load, and it includes dead bytes in the segments still being filled, which the cleaner does not count towards its threshold. `redis_version` is reported for clients that choose their commands by it. |
| `BGSAVE`, `SAVE`, `LASTSAVE` | See [Snapshots](snapshots.md). They need `--snapshot-dir`; without it `BGSAVE` and `SAVE` are answered with an error. |

Replies, error messages and corner cases follow Redis; a
[differential test](testing.md#differential-test-against-redis) compares them reply by reply.

An expired key is treated as missing and is removed when it is next touched; keys that
nobody touches again are removed by a background sweep on each thread. The server reads its
clock once per event-loop iteration, so expiry is accurate to about a millisecond under load.

## Handshake commands

A few commands exist only so that clients can connect without errors:

| Command | Behaviour |
|---|---|
| `HELLO [2]` | Returns the server description. `HELLO 3` is refused with `NOPROTO`: RESP3 is not implemented, and clients fall back to RESP2. `AUTH` is not supported. |
| `COMMAND`, `COMMAND DOCS`, `COMMAND INFO`, `COMMAND COUNT` | Return an empty list (or `0`): no command metadata is published. |
| `CLIENT SETINFO`, `CLIENT SETNAME` | Accepted and ignored. |

## Diagnostics

| Command | Behaviour |
|---|---|
| `DEBUG CORE`, `DEBUG SHARD key` | The number of the thread serving the connection, and of the shard (thread) that owns `key`. |

## Usage patterns

Three common ways to use a store like this, and what each needs.

**Idempotency key** — remember that a request was already handled:

```text
SET idem:{request_id} {response_ref} NX PX 86400000
-> OK        first time: process the request
-> (nil)     duplicate: GET idem:{request_id}
```

Needs `SET NX PX` and `GET` (both Implemented).

**Fixed-window rate limit** — count events per window:

```text
INCR rl:{user}:{window}
PEXPIRE rl:{user}:{window} 1000 NX
-> count > limit: reject
```

Needs `INCR` and `PEXPIRE ... NX` (both Implemented).

**Short lock** — hold something for a bounded time:

```text
SET lock:{resource} {token} NX PX 250
... work ...
DEL lock:{resource}
```

`SET NX PX` and `DEL` are Implemented. Releasing a lock safely (delete only if the token still
matches) needs a compare-and-delete command, which is Future.

Data is durable only up to the last [snapshot](snapshots.md), and snapshots are taken only on
request. Do not use OverkillDB as a system of record.
