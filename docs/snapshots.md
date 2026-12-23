# Snapshots

Start the server with `--snapshot-dir <DIR>` to keep the data set on disk. `BGSAVE` starts a
snapshot and answers at once; `SAVE` answers when the snapshot is complete. `LASTSAVE` gives
the Unix time at which the last successful snapshot was started (the start of the server if
there has been none). At startup the server loads the snapshot it finds in the directory.
There is no automatic save: run `BGSAVE` when you want one. Only one snapshot runs at a time.

```sh
cargo run --release -p shardcoredb -- --snapshot-dir /var/lib/shardcoredb
redis-cli bgsave
redis-cli info persistence
```

A snapshot is taken without `fork`. Each thread writes its own shard through io_uring while
it keeps serving commands, and writes a part of its index out ahead of its turn only when a
command is about to change it. The extra memory is a few buffers, not a copy of the data.

## What a snapshot contains

Each shard is saved exactly as it was when its thread started
the snapshot. Shards do not start at one common instant: commands sent on the connection
that issued `BGSAVE` are in the snapshot if and only if they came before it; commands from
other connections at about the same time may or may not be, and a multi-key command from
another connection can be in for one shard and out for another. Keys that had already
expired when the snapshot started are not written.

## Files

A snapshot is one file per thread plus `snapshot.manifest`. A new snapshot
replaces the old one atomically, so a crash while saving leaves the previous snapshot in
place. Files carry checksums; the server refuses to start on a damaged or incomplete
snapshot rather than load part of it, and names the file in the error. A snapshot can be
loaded by a server with a different `--threads`. The format is ShardcoreDB's own, not RDB.

Differences from Redis and other limits are listed under [Limitations](limitations.md); the
design is under [Architecture](architecture.md#snapshot-without-fork).
