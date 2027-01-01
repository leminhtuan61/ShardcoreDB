# Status and roadmap

**Early development — not ready for production.** Version 0.1.0 is the first release
([changelog](../CHANGELOG.md)); interfaces, the on-disk format and the command set can still
change between versions.

## Status labels

| Label | Meaning |
|---|---|
| **Implemented** | In the code on `main` |
| **In progress** | Being built; not on `main` yet, or only partly |
| **Planned** | Designed; not started, and not in version 0.1.0 |
| **Future** | A direction for later; no commitment |

## Component status

| Component | Status | Where |
|---|---|---|
| RESP2 request parser, reply encoder, fuzz targets | Implemented | [`crates/resp`](../crates/resp/README.md) |
| io_uring server: `PING`, `GET`, `MGET`, `SET` with options, `DEL`, handshake commands | Implemented | [`crates/shardcoredb`](../crates/shardcoredb) |
| Multi-core: thread pinning, `SO_REUSEPORT`, cross-core rings, reply slots, `MGET` and `DEL` across shards | Implemented | [`crates/shardcoredb`](../crates/shardcoredb), [`crates/spsc`](../crates/spsc) |
| Per-shard storage interface (`ShardStore`) and the hash-map reference implementation (`HashMapStore`) | Implemented | [`crates/storage`](../crates/storage) |
| Storage engine (`Engine`): log-structured item storage with in-place updates and an incremental cleaner, segmented Swiss-table index, lazy expiry | Implemented | [`crates/storage`](../crates/storage) |
| Expiry and counter commands; incremental expiry sweep and log cleaner on the event loop; emptied log segments returned to the operating system | Implemented | [`crates/shardcoredb`](../crates/shardcoredb), [`crates/storage`](../crates/storage) |
| Differential test against Redis | Implemented | [`docker/dev/redis-diff.sh`](../docker/dev/README.md) |
| Benchmark harness for Redis-compatible servers | Implemented | [`bench/`](../bench/README.md) |
| Linux development container | Implemented | [`docker/dev/`](../docker/dev/README.md) |
| Merging emptied index segments | Planned | — |
| Snapshots without `fork` (`BGSAVE`, `SAVE`, `LASTSAVE`) and loading at startup; `DBSIZE`, `INFO` | Implemented | [`crates/shardcoredb`](../crates/shardcoredb), [`crates/storage`](../crates/storage) |
| Output buffer limits per connection: pausing clients that do not read, closing them at a hard limit | Implemented | [`crates/shardcoredb`](../crates/shardcoredb) |
| Memory limit (`--max-memory`): a full shard refuses writes with `-OOM`; writes clean the log on demand before they are refused | Implemented | [`crates/shardcoredb`](../crates/shardcoredb), [`crates/storage`](../crates/storage) |
| [Eviction](architecture.md#eviction) (`--max-memory-policy`): a full shard evicts keys that have not been used lately, among all keys or those with a time to live; not with `--peers` | Implemented | [`crates/shardcoredb`](../crates/shardcoredb), [`crates/storage`](../crates/storage) |
| Hashes: `HSET`, `HSETNX`, `HGET`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HSTRLEN`, `HINCRBY`; sets: `SADD`, `SREM`, `SISMEMBER`, `SCARD`, `SMEMBERS`; lists: `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX`; sorted sets: `ZADD`, `ZREM`, `ZSCORE`, `ZINCRBY`, `ZRANK`, `ZCARD`, `ZRANGE`; `TYPE`. Not with `--peers` | Implemented | [`crates/shardcoredb`](../crates/shardcoredb), [`crates/storage`](../crates/storage) |
| [Transactions](architecture.md#transactions): `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`, on keys of any shards; not with `--peers` | Implemented | [`crates/shardcoredb`](../crates/shardcoredb) |
| Automatic snapshots, configuration file, graceful shutdown | Planned | — |
| [Replication](replication.md), behind the cargo feature `replication` (off by default): a write-ahead log per shard, Raft per shard over three nodes, one leader node, per-shard snapshots and log cuts, snapshots sent to a node that is behind, nodes added, promoted and removed one at a time with the `MEMBER` commands | Implemented | [`crates/replication`](../crates/replication), [`crates/shardcoredb`](../crates/shardcoredb) |
| Replication: nodes on more than one machine, `--wal-sync interval` | Future | — |
| A write-ahead log without replication, cluster mode, streams, RESP3, TLS and ACLs, tiering | Future | — |

## Roadmap

Directions after version 0.1.0. These are planned designs, not commitments. Of them
only replication is started, and it took another form than the one drawn here: every shard
is replicated synchronously by Raft, with a write-ahead log of its own, behind the cargo
feature `replication` ([Replication](replication.md)). The durability and replication
entries below are the earlier design for a server without that feature.

```mermaid
flowchart TB
  REL["First release<br/>strings, collections, TTL, counters<br/>multi-core, snapshot"] --> D["Durability<br/>per-core write-ahead log via io_uring<br/>group commit, snapshot + log replay"]
  REL --> E["Memory control<br/>eviction with --peers<br/>a cleaner budget that follows the garbage"]
  D --> R["Replication<br/>snapshot streaming + log tailing<br/>asynchronous replicas, per-shard streams"]
  R --> CL["Cluster<br/>Redis Cluster slot compatibility<br/>MOVED/ASK, resharding by segment"]
  REL --> T["More types<br/>Streams"]
  T --> TX["Transactions<br/>MULTI/EXEC, single-shard first<br/>cross-shard via ordered locking"]
  REL --> P["Protocol<br/>RESP3, client tracking<br/>AUTH/ACL, TLS"]
  E --> TI["Tiering<br/>cold values on NVMe<br/>keys and metadata stay in RAM"]
```

| Capability | Design direction |
|---|---|
| Durability | Each core appends to its own log through io_uring, with a group commit per loop iteration and fsync policies (always, every second, never). Recovery is the latest snapshot plus a replay of log entries after its epoch. |
| Replication | A replica bootstraps from a streamed fork-less snapshot, then tails each shard's log. Shared-nothing makes per-shard streams natural; ordering is per shard. |
| Cluster | Map Redis Cluster's 16,384 slots onto cores and nodes (hashing by slot instead of by shard); migrate whole segments rather than single keys. |
| Eviction | Without `--peers` it is implemented ([Architecture](architecture.md#eviction)). With `--peers` the leader would have to decide what goes and put it into the log, so that every copy removes the same keys. |
| Transactions | A single-shard `MULTI`/`EXEC` executes as one message on the owning core. Across shards it is ordered like an `MSET`. [Design](architecture.md#transactions). |
| Data types | Hashes, sets, lists and sorted sets are implemented ([Data types](architecture.md#data-types)). Streams are not designed yet. |
