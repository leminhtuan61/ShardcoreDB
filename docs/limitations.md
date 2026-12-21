# Limitations

OverkillDB is in early development and is not ready for production. This page lists what it
does not do: first what is deliberately left out of the first release, then the known limits
of the code on `main`.

## Out of scope for the first release

- `MULTI`/`EXEC`, Lua scripting, replication, cluster mode, eviction.
- Atomic multi-key operations across shards: `MGET`, multi-key `DEL` and multi-key `EXISTS`
  are split per shard and are **not atomic across shards**. Another client can see some keys of a `DEL` gone and
  others still present, and an `MGET` can return values from different moments.
- Data types other than strings.
- RESP3.
- Durability beyond point-in-time snapshots (no append-only file or write-ahead log).
- Authentication and TLS.

## Current limitations of the code on `main`

- Replies on one connection are always in request order, and the commands one connection
  sends for one key take effect in the order it sent them. There is no ordering between
  shards.
- The key-to-shard hash is seeded, so a client cannot compute a key's shard with plain xxh3;
  `DEBUG SHARD key` reports it.
- Without `--snapshot-dir` nothing is written to disk. With it, writes made after the last
  snapshot are lost when the server stops: there is no automatic save, no append-only log
  and no replication.
- `SAVE` does not block other clients, unlike in Redis: it only delays its own reply until
  the snapshot is complete.
- A snapshot is not one instant across shards (see [Snapshots](snapshots.md#what-a-snapshot-contains)).
- Under heavy writes during a snapshot a thread waits for the disk once its snapshot
  buffer is full, and serves nothing from its shard or its connections while it waits.
  `INFO` counts these waits.
- `DBSIZE` can count expired keys that have not been removed yet.
- `SET ... GET` and the `IFEQ` family of `SET` options are not supported.
- A slab page is returned to the operating system only when it is completely empty; nothing
  is compacted, so a page with one live item stays allocated until items of the same size
  class fill it again.
- A single reply larger than `--output-buffer-hard-limit` (64 MiB by default) closes the
  connection; raise the limit to read values or `MGET` results of that size.
- The size of a result produced by another thread is only known when it arrives, so a
  connection that switches from small to large values within one pipeline can exceed the
  output buffer limit by the results then outstanding (at most 1024).
- There are no idle timeouts: a paused connection whose client never reads stays open,
  holding at most its pending output.
- Shutdown is not graceful: on `SIGINT`/`SIGTERM` requests in progress are abandoned and
  connections are closed.
- If the kernel cannot allocate io_uring queues of the preferred size, the server starts with
  smaller ones and prints a warning. This changes batching, so use `--exact-queue-size` for
  measurements.
- At most 256 threads.
