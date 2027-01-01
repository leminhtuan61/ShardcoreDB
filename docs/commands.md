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
| `MGET key [key ...]` | Keys on several shards are read by their owning threads and gathered into one reply, which shows one moment: no other command is seen half done ([how](architecture.md#atomic-across-shards)). With [`--multi-key split`](configuration.md#commands-on-keys-of-several-threads) the values can be of different moments. On a node started with `--peers`, see [On a replicated node](#on-a-replicated-node). |
| `MSET key value [key value ...]` | Split by shard like `MGET` and atomic: other clients see all of its pairs or none. If a shard has no memory for its pairs the reply is the `-OOM` error and no pair is stored; only with all keys on one shard can the pairs before the one that did not fit be stored. With `--multi-key split`, and on a node started with `--peers`, it is atomic within each shard only, and each shard stores the pairs it has room for. |
| `MSETNX key value [key value ...]` | Atomic on keys of several shards as well. With `--multi-key split`, and on a node started with `--peers`, all keys must be on one shard: give them one [hash tag](#hash-tags); otherwise the reply is a `CROSSSLOT` error. |
| `SET key value [NX \| XX] [EX seconds \| PX milliseconds \| EXAT unix-seconds \| PXAT unix-milliseconds \| KEEPTTL]` | `GET` and the `IFEQ` family are not supported and are answered with a syntax error. |
| `SETEX key seconds value`, `PSETEX key milliseconds value` | |
| `DEL key [key ...]` | Keys on several shards are deleted by their owning threads, for other clients all at once (one shard after another with `--multi-key split`); the reply is the total. |
| `EXISTS key [key ...]` | Split by shard like `MGET` and counted at one moment (each shard at its own with `--multi-key split`); a key mentioned twice is counted twice. |
| `EXPIRE key seconds`, `PEXPIRE key milliseconds`, `EXPIREAT key unix-seconds`, `PEXPIREAT key unix-milliseconds`, each with `[NX \| XX \| GT \| LT]` | |
| `TTL key`, `PTTL key` | |
| `PERSIST key` | |
| `INCR key`, `INCRBY key increment`, `DECR key`, `DECRBY key decrement` | 64-bit signed integers. The key keeps its time limit. |
| The commands on [hashes](#hashes), [sets](#sets), [lists](#lists) and [sorted sets](#sorted-sets), and `TYPE key` | Not on a node started with `--peers`. |
| `MULTI`, `EXEC`, `DISCARD` | The commands between `MULTI` and `EXEC` are carried out as one step, whichever shards their keys are on: other clients see all of their effects or none ([how](architecture.md#transactions), [differences from Redis](architecture.md#differences-from-redis)). At most 16,384 commands and 16 MiB. With `--multi-key split` all keys must be on one shard, otherwise the command is refused with a `CROSSSLOT` error and `EXEC` with `EXECABORT`. Not available on a node started with `--peers`. |
| `WATCH key [key ...]`, `UNWATCH` | `EXEC` carries the transaction out only if none of the watched keys has been written, has expired or was evicted since; otherwise it answers a null array ([what counts as a change](architecture.md#watch)). `EXEC`, `DISCARD` and `UNWATCH` give up all watched keys. Keys of any shards, with `--multi-key split` of one shard. Not available on a node started with `--peers`. |
| `DBSIZE` | Keys on all shards, added up; each shard counts at its own moment, after every command that has been answered. Can include expired keys that have not been removed yet. On a node started with `--peers` it is a read of every shard, answered by the node that leads; see [A cluster of nodes](configuration.md#a-cluster-of-nodes). |
| `INFO [section ...]` | Sections `Server`, `Clients`, `Memory`, `Persistence`, `Stats` and `Keyspace`, added up over all shards; see [INFO fields](#info-fields). `redis_version` is reported for clients that choose their commands by it. A node started with `--peers` has a `Replication` section as well; see [A cluster of nodes](configuration.md#a-cluster-of-nodes). |
| `BGSAVE`, `SAVE`, `LASTSAVE` | See [Snapshots](snapshots.md). They need `--snapshot-dir`; without it `BGSAVE` and `SAVE` are answered with an error. On a node started with `--peers` they ask every shard of that node for its own snapshot, and `LASTSAVE` is the oldest of the shards' last ones; see [A single replicated node](configuration.md#a-single-replicated-node). |
| `MEMBER LIST`, `MEMBER ADD id host:port`, `MEMBER PROMOTE id`, `MEMBER REMOVE id` | The members of a cluster of nodes; see [Changing the members](replication.md#changing-the-members). On a server without `--peers`, or built without the feature `replication`: `-ERR MEMBER is about the members of a cluster, and this server is not a node of one: it runs without replication`. |

Replies, error messages and corner cases follow Redis; a
[differential test](testing.md#differential-test-against-redis) compares them reply by reply.

An expired key is treated as missing and is removed when it is next touched; keys that
nobody touches again are removed by a background sweep on each thread. The server reads its
clock once per event-loop iteration, so expiry is accurate to about a millisecond under load.
On a node started with `--peers` a read removes nothing, and expired keys are removed by
the time of the shard's log; see [Expiry and time](replication.md#expiry-and-time).

## Collections

A key can hold a collection instead of a string: a hash, a set, a list or a sorted
set. `TYPE key` answers with `string`, `hash`, `set`, `list`, `zset` or `none`.

### Hashes

A map from fields to values.

| Command | Reply |
|---|---|
| `HSET key field value [field value ...]` | How many of the fields are new. All of the fields are stored or, if there is no memory for all of them, none |
| `HSETNX key field value` | `1` if the field was stored, `0` if it was there |
| `HGET key field` | The value, or nil |
| `HMGET key field [field ...]` | One value or nil for each field |
| `HGETALL key` | Fields and values in turn, in no particular order |
| `HKEYS key`, `HVALS key` | The fields, the values |
| `HDEL key field [field ...]` | How many of the fields were there. The key goes with its last field |
| `HEXISTS key field` | `1` or `0` |
| `HLEN key` | The number of fields |
| `HSTRLEN key field` | The length of the value, `0` if there is none |
| `HINCRBY key field increment` | The new value. 64-bit signed integers; a missing field counts as 0 |

### Sets

Strings without order, each at most once.

| Command | Reply |
|---|---|
| `SADD key member [member ...]` | How many of the members are new. All of them are stored or, if there is no memory for all of them, none |
| `SREM key member [member ...]` | How many of the members were there. The key goes with its last member |
| `SISMEMBER key member` | `1` or `0` |
| `SCARD key` | The number of members |
| `SMEMBERS key` | The members, in no particular order |

### Lists

Strings in an order, added and removed at the two ends. An index counts from 0 at the front, or
from -1 at the back.

| Command | Reply |
|---|---|
| `LPUSH key element [element ...]` | The length of the list afterwards. The elements are put in front one after the other, so the last one given is the first of the list. All of them are stored or, if there is no memory for all of them, none |
| `RPUSH key element [element ...]` | The same at the back |
| `LPOP key [count]` | The first element, which is removed, or nil. With a count an array of up to that many, or a nil array if there is no list. The key goes with its last element |
| `RPOP key [count]` | The same at the back; the last element comes first |
| `LRANGE key start stop` | The elements from index `start` to `stop`, both included |
| `LLEN key` | The number of elements |
| `LINDEX key index` | The element, or nil |

### Sorted sets

Strings, each at most once and with a score, a number. They are in the order of their scores, and
those with the same score in the order of their bytes. A rank counts from 0 at the lowest score;
in a range -1 is the last.

| Command | Reply |
|---|---|
| `ZADD key [NX \| XX] [GT \| LT] [CH] [INCR] score member [score member ...]` | How many of the members are new, with `CH` also those whose score has changed. All of them are stored or, if there is no memory for all of them, none. With `INCR`, for one member, what `ZINCRBY` does; nil if an option is against it |
| `ZREM key member [member ...]` | How many of the members were there. The key goes with its last member |
| `ZSCORE key member` | The score, or nil |
| `ZINCRBY key increment member` | The new score; a missing member counts as 0 |
| `ZRANK key member [WITHSCORE]` | The rank, or nil; with the option rank and score, or a nil array |
| `ZCARD key` | The number of members |
| `ZRANGE key start stop [REV] [WITHSCORES]` | The members from rank `start` to `stop`, both included. With `REV` ranks count from the highest score, and the members come in that order |
| `ZRANGE key min max BYSCORE [REV] [LIMIT offset count] [WITHSCORES]` | The members with a score from `min` to `max`, which can be `-inf` and `+inf`; `(` in front of one leaves out the score itself. With `REV` the highest comes first, and `max` is given before `min` |

A score is a 64-bit floating-point number. Whole numbers up to 2^53 are exact.

### What holds for all of them

A command on one type that meets a key of another, and `GET` or one of the `INCR` family that
meets a collection, is answered with
`WRONGTYPE Operation against a key holding the wrong kind of value`.
`SET`, `MSET`, `DEL`, `EXISTS`, the `EXPIRE` family, `TTL` and `PERSIST` work on a key of
any type, and `MGET` gives nil for a collection, as in Redis. The time limit belongs to the
key; fields, members and elements have none.

Differences from Redis:

- **An `HSET`, `SADD`, `LPUSH`, `RPUSH` or `ZADD` that runs out of memory stores nothing.** The room for the whole
  command is checked first; the reply is `-OOM the shard is out of memory`. (An `MSET` with
  all keys on one shard can store some of its pairs.) `HDEL`, `SREM`, `LPOP`, `RPOP`, `ZREM` and `DEL` work
  whether or not there is memory left.
- **A reply that could not be delivered is an error.** When the reply to `HGETALL`, `HKEYS`,
  `HVALS`, `HMGET`, `SMEMBERS`, `LRANGE`, `ZRANGE`, or `LPOP` or `RPOP` with a count, alone would be longer than `--output-buffer-hard-limit`, the
  reply is `-ERR the reply is longer than the hard limit of the output buffer, <n> bytes`, and
  the connection stays open. Redis builds the reply and then closes the connection, if it has
  such a limit for the client. An `LPOP` or `RPOP` with that answer has removed nothing. With the limit off (`0`) there is no such check.
- The order of fields and members is not that of Redis, and it changes when some are added or
  removed. Small collections list them in no promised order either; a set of integers is not
  sorted.
- **Scores.** A score cannot be written in hexadecimal (`0x10`), and `-0` is `0`. A score is
  returned with the fewest digits that are read as the same number; those of Redis can be others
  where about 17 digits are needed.
- Collections are not [evicted](configuration.md#eviction), whatever the policy.
- `HSCAN`, `HINCRBYFLOAT`, `HRANDFIELD`, `HMSET`, time limits on fields (`HEXPIRE` and
  others), `SSCAN`, `SPOP`, `SRANDMEMBER`, `SMISMEMBER`, `SMOVE`, the commands on several sets
  (`SINTER`, `SUNION`, `SDIFF` and the others), `LPUSHX`, `RPUSHX`, `LSET`, `LINSERT`, `LREM`,
  `LTRIM`, `LPOS`, `LMOVE`, `RPOPLPUSH`, `LMPOP`, the commands that wait for an element (`BLPOP`,
  `BRPOP`, `BLMOVE`, `BLMPOP`), ranges of a sorted set by member (`BYLEX`), `ZREVRANK`, `ZCOUNT`,
  `ZMSCORE`, `ZPOPMIN`, `ZPOPMAX`, `ZRANGEBYSCORE`, `ZREVRANGE` and the other older names for what
  `ZRANGE` does, `ZRANGESTORE`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZRANDMEMBER`, `ZSCAN`, the
  commands on several sorted sets, `OBJECT` and `MEMORY` are not supported.

How collections are stored, and what a field costs, is under
[Data types](architecture.md#data-types).

## Hash tags

A key that contains `{...}` with at least one byte between the braces is placed by that
part alone, as in Redis Cluster: the tag is what lies between the first `{` and the first
`}` after it. Keys with the same tag are on the same shard, so a multi-key command on them
needs no other thread and is atomic as a whole:

```
MSET {user:1000}:name ann {user:1000}:mail ann@example.com
MGET {user:1000}:name {user:1000}:mail
MSETNX {cart:7}:owner 1000 {cart:7}:created 1735380000
```

`{}x` has no tag (nothing between the braces) and `x{y` has none (no closing brace); both are
placed by the whole key. Unlike Redis Cluster there are no 16384 slots: the shard is a hash
of the tag modulo the number of threads, and `DEBUG SHARD key` reports it.

Keys with braces were placed by their whole name before hash tags existed; a snapshot taken
then still loads correctly, each key going to the shard that owns it now (see
[Snapshots](snapshots.md#files)).

## On a replicated node

On a node started with `--peers` ([Replication](replication.md)) the commands are the same
but for those on [collections](#collections) and `TYPE`, which every node refuses (`-ERR 'hset' is not
supported on a server started with --peers`), and who answers them differs. One node of the cluster, the leader node, executes commands
on keys; the others refuse them.

| Commands | On the leader node | On the other nodes |
|---|---|---|
| Every command on a key, reads included | Executed once the shard's log allows: a write when a majority of the nodes has it, a read after the writes before it | `-READONLY Node N leads the shard of the key; ...` with the id of the leader node, or `-TRYAGAIN ...` while none is known. Nothing was done |
| `MGET`, `MSET`, `DEL`, `EXISTS` with keys on several shards | Split by shard, each part through its shard's log; not atomic across shards | Refused as a whole, before any shard gets its part |
| `MULTI`, `EXEC`, `DISCARD`, `WATCH` | There are no transactions: `WATCH` is refused, `MULTI` is answered `+OK`, every command after it is refused, and `EXEC` is answered with `EXECABORT`. Nothing was done | The same |
| `DBSIZE` | A read of every shard, after the writes before it | Refused like a command on a key |
| `INFO` (sections `memory`, `persistence`, `stats`, `keyspace`), `DEBUG KEYS` | After the writes before them | Answered from what the node holds: diagnostics, not a read of the cluster |
| `INFO` (sections `server`, `clients`, `replication`), `HELLO`, `PING`, `ECHO`, `LASTSAVE`, `DEBUG CORE`, `DEBUG SHARD`, `DEBUG CONNECTIONS`, `COMMAND`, `CLIENT` | Answered at once | Answered at once |
| `BGSAVE`, `SAVE` | A snapshot of every shard of that node | The same |
| `MEMBER LIST` | The members of the cluster as the node has them | The same |
| `MEMBER ADD`, `MEMBER PROMOTE`, `MEMBER REMOVE` | Change the members, one node at a time; see [Changing the members](replication.md#changing-the-members) | `-READONLY Node N leads the cluster; nothing was done, send the command there` |

Replies a server without `--peers` never gives:

| Reply | Meaning |
|---|---|
| `-READONLY Node N leads the shard of the key; nothing was done, send the request there` | Another node leads; `N` is its node id |
| `-TRYAGAIN The shard of the key has no leader that serves it right now; nothing was done, try again` | No leader is known to this node, or the shard has more than 4096 log entries waiting to be executed |
| `-OOM the shard is out of memory` | The same text as without `--peers`, but decided before the write is logged and by an estimate; see [Memory](replication.md#memory) |
| `-ERR the request is too long to be replicated: more than 4128768 bytes` | A request has to fit into a log entry |
| No reply | The outcome of a write is not known to the node; see [Guarantees](replication.md#reads-and-writes-of-one-key) |

`INFO replication` is described under
[How a client finds the leader](replication.md#how-a-client-finds-the-leader).

## INFO fields

The fields that are ShardcoreDB's own or differ from what Redis reports under the same name.
All figures are sums over the shards.

`# Server`:

| Field | Meaning |
|---|---|
| `shards` | Number of shards, one per thread |
| `io_uring_task_run` | How the kernel runs the completion work of the threads' io_uring instances: `deferred` (`IORING_SETUP_DEFER_TASKRUN`, Linux 6.1 and later) or `cooperative` (`IORING_SETUP_COOP_TASKRUN`, the fallback on Linux 6.0). See [Network I/O](architecture.md#network-io-io_uring) |

`# Memory`:

| Field | Meaning |
|---|---|
| `used_memory` | Memory of the storage engine by its own accounting: the log segments it holds (with their dead and unused bytes), the items too large for the log, the index, what large collections keep outside the log, and the buffer of a snapshot in progress. Not process memory |
| `maxmemory` | The memory limit (`--max-memory`), `0` if there is none. It limits the log segments and the large items; see [Server options](configuration.md) |
| `maxmemory_policy` | What happens to a write that finds no room (`--max-memory-policy`): `noeviction`, `allkeys-clock` or `volatile-clock`. See [Eviction](configuration.md#eviction) |
| `log_live_bytes` | Bytes of the items in the log that are in use. Items over 4096 bytes are not in the log and not counted here |
| `log_dead_bytes` | Bytes of the log that hold no live item: the sum of the three fields that follow. Not zero after a plain load, because of the second of them |
| `log_dead_closed_bytes` | Dead items in full (closed) segments: what deletes, overwrites of another size and expiry left behind. **This is what the cleaner reclaims**; it starts when this and the next field together exceed a fifth of the log (and one segment per shard) |
| `log_dead_tail_bytes` | The unused ends of closed segments, where the next item did not fit: less than one item per segment. They go when their segment is cleaned or emptied, and are not worth cleaning for |
| `log_dead_open_bytes` | Dead items in the segments still being filled (two per shard at most). The cleaner does not touch a segment before it is full |
| `log_segments` | Segments the log holds, 1 MiB each, including one per shard kept as a spare |

`log_live_bytes + log_dead_bytes` is at most `log_segments` × 1 MiB; the rest is the part of
the open segments that has not been written yet, and the spare segments.

`# Stats`:

| Field | Meaning |
|---|---|
| `evicted_keys` | Keys evicted to make room for others since the server started, over all shards; always 0 with `noeviction`. Keys that expired are not counted. See [Eviction](configuration.md#eviction) |
| `evicted_used_keys` | Keys among them that had been used since the clock last came by, and went because a write could not wait. If this is more than a small part of `evicted_keys`, writes outrun the eviction or nearly everything is in use |
| `log_cleaner_segments` | Segments the cleaner has emptied and released since the server started. Segments that became empty by themselves (the last live item was deleted, replaced or expired) are not counted: they cost nothing |
| `log_cleaner_copied_items`, `log_cleaner_copied_bytes` | Live items the cleaner has copied out of those segments, and their bytes: what cleaning has cost. Divided by `log_cleaner_segments` it is the live part of an average cleaned segment |
| `log_cleaner_expired_keys` | Expired keys the cleaner came across and removed instead of copying |
| `client_output_buffer_limit_disconnections` | Connections closed because their pending replies exceeded `--output-buffer-hard-limit` |
| `lost_socket_wakeups` | Times a socket had input (or, for a listening socket, a connection) that the kernel had not announced, and the server found it by looking. 0 on a kernel without [the fault](limitations.md#current-limitations-of-the-code-on-main) |

`# Persistence` is described in [Snapshots](snapshots.md).

## Handshake commands

A few commands exist only so that clients can connect without errors:

| Command | Behaviour |
|---|---|
| `HELLO [2]` | Returns the server description. `HELLO 3` is refused with `NOPROTO`: RESP3 is not implemented, and clients fall back to RESP2. `AUTH` is not supported. On a node of a [cluster](configuration.md#a-cluster-of-nodes) of more than one node the `role` is `master` or `replica`, and `node_id` and `leader_node_id` are added. |
| `COMMAND`, `COMMAND DOCS`, `COMMAND INFO`, `COMMAND COUNT` | Return an empty list (or `0`): no command metadata is published. |
| `CLIENT SETINFO`, `CLIENT SETNAME` | Accepted and ignored. |

## Diagnostics

| Command | Behaviour |
|---|---|
| `DEBUG CORE`, `DEBUG SHARD key` | The number of the thread serving the connection, and of the shard (thread) that owns `key`. |
| `DEBUG KEYS` | The number of keys the shard of the thread serving the connection holds, expired keys that have not been removed yet included. Answered by every node of a cluster, from what that node holds. |
| `DEBUG CONNECTIONS` | What the thread serving the connection holds for each of its connections: a line for the thread and one for each connection, as `name=value`. `unparsed` bytes were received and not taken yet, `results_awaited` counts the results that other threads or the log still owe, and `recv_armed=0` means that the thread does not read from the connection, for the reason given by `paused`, `turn_over` or `disk_hold`. Its form can change with any version. |
| `DEBUG COPY key` | `1` if the thread serving the connection would answer a read of `key` from a [hot-key copy](configuration.md#hot-keys), `0` otherwise. |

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

Without `--peers`, data is durable only up to the last [snapshot](snapshots.md), and
snapshots are taken only on request. A [replicated cluster](replication.md) keeps every
answered write in the logs of a majority of its nodes, but is there to be tested, not
relied on. Do not use ShardcoreDB as a system of record.
