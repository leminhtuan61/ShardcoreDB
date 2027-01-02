# Snapshots

Start the server with `--snapshot-dir <DIR>` to keep the data set on disk. `BGSAVE` starts a
snapshot and answers at once; `SAVE` answers when the snapshot is complete. `LASTSAVE` gives
the Unix time at which the last successful snapshot was started (the start of the server if
there has been none). At startup the server loads the snapshot it finds in the directory.
There is no automatic save: run `BGSAVE` when you want one. Only one snapshot runs at a time.

This page is about a server without `--peers`. A node of a
[replicated cluster](replication.md#snapshots-and-catching-up) snapshots each shard on its
own, into its data directory and without a manifest, when the shard's log is full or on
`BGSAVE` and `SAVE`.

```sh
cargo run --release -p shardcoredb -- --snapshot-dir /var/lib/shardcoredb
redis-cli bgsave
redis-cli info persistence
```

A snapshot is taken without `fork`. Each thread walks its own shard and writes it through
io_uring while it keeps serving commands. When a command is about to change a key the walk
has not reached yet, the thread writes out that one key first, as it was. The extra memory is
the records waiting for the disk, not a copy of the data.

The thread does not wait for the disk, except as a last resort:

- Full buffers (1 MiB) are queued behind the write in flight, and the walk goes on when the
  disk has taken them, so it runs at the speed of the disk.
- The writeback of the file to the disk is started every 8 MiB, so that the final sync of
  the file does not do it all at once.
- A thread that is busy with clients gives the walk a fortieth of its time; an idle thread
  walks as fast as the disk allows. Under load a snapshot therefore takes longer, rather
  than taking the time from the clients, but each part of the walk (about 3,500 keys) keeps
  the next one waiting for 200 ms at most. Once no client has sent anything for 10 ms the
  thread counts as idle.
- What writes add meanwhile is one record per changed key (some 60 bytes for small keys).
- A burst of writes can copy keys faster than the disk takes them. When the waiting records
  of a thread exceed a 32nd of its store (at least 8 MiB), the server takes no further write
  from a client until the disk has caught up. Reads go on, and so do the replies to
  everything that was sent before the write; a connection whose next command is a write
  waits, and what it has sent behind that write waits with it, in order.
- The records the walk has waiting count as well, one part of the walk at a time. With large
  values one part (about 3,500 keys) can be over the limit on its own; writes then wait
  until it is written.

So this is what clients see of the disk during a snapshot:

| The disk | Reads | Writes |
|---|---|---|
| keeps up | served | served |
| is slower than the writes | served | slowed down to the speed of the disk once the waiting records are over the limit |
| takes nothing (hangs) | served | wait once the waiting records are over the limit, for as long as the disk hangs |
| fails, or is full | served | served: the snapshot ends with an error (`rdb_last_bgsave_status:err`), the one before it stays, and writes that waited go on |

There is a second bound for what this does not catch, a single command that changes
megabytes of keys or many writes that were already on their way to another thread: at twice
the limit a thread waits for the disk in place, serving nothing meanwhile
([Limitations](limitations.md)).

`INFO persistence` reports `snapshot_copied_keys`, the keys written out ahead of a change,
`snapshot_write_holds`, the times a connection was held back with a write, and
`snapshot_backpressure_waits`, the times a thread had to wait for the disk in place.

Before this design, a change wrote out the whole part of the index it fell into, and a thread
waited for the disk whenever 1 MiB was waiting. On a laptop VM at 10,000,000 keys under a load
with one write in eleven requests ([benchmarks](benchmarks.md#the-cost-of-a-snapshot-under-load))
memory rose by only 0.7%, but in the first second or two of the 2 s snapshot the server
answered 6% to 14% of its earlier rate. With the present design the snapshot takes 25 to 27 s
there and throughput falls by 10% to 12% meanwhile, on version 0.1.0, in medians of 3 runs
([benchmarks](benchmarks.md#a-snapshot-under-load)); less than 10% was the aim and is missed.

## What a snapshot contains

Each shard is saved exactly as it was when its thread started
the snapshot. Shards do not start at one common instant: commands sent on the connection
that issued `BGSAVE` are in the snapshot if and only if they came before it; commands from
other connections at about the same time may or may not be, and a multi-key command from
another connection can be in for one shard and out for another. Without `--peers`, a
multi-key write on keys of several shards whose reply was sent before the `BGSAVE` arrived
is in the snapshot whole: a shard that has accepted its part of such a command starts its
snapshot after that part has run, and a `BGSAVE` in a pipeline is handled when the
commands before it have been answered. Two things follow from that wait. Such a command of
another connection that had not been answered when the `BGSAVE` arrived can be in for one
shard and out for another. And a shard that waited can have in its part commands that
reached it during the wait, sent after the `BGSAVE`, even by the same connection. Keys that
had already expired when the snapshot started are not written.

A [hash, a set, a list or a sorted set](commands.md#collections) is saved as it was at that moment as well, however
large it is and however much of it changes while the snapshot runs. Of a large one, a change writes out
only the part it touches (about 512 bytes), not the whole. `snapshot_last_keys` counts keys;
the records waiting for the disk and `snapshot_copied_keys` count the parts of large
collections as well.

A snapshot holds, next to each large hash, set and sorted set, the random number that decides which of its
parts a field or member is in. Whoever can read the file, and can write to the server, can choose
fields of that hash that all fall into one part. The server stays correct then, but such a part
grows with them instead of being divided: reading one of these fields looks through all of them,
and changing one can copy them all, so that in the worst case a change costs as much as
writing the whole hash. It concerns only the collections in that file, until they are
deleted; each has a number of its own. Keep the files as private as the data in them.

## Files

A snapshot is one file per thread plus `snapshot.manifest`. A new snapshot
replaces the old one atomically, so a crash while saving leaves the previous snapshot in
place. Files carry checksums; the server refuses to start on a damaged or incomplete
snapshot rather than load part of it, and names the file in the error. A snapshot can be
loaded by a server with a different `--threads`. With `--max-memory` more threads mean a
smaller share of the memory for each, and a hash or set is in one share whole, so a snapshot
that loads with few threads may not fit with more. With the same `--threads` and
`--max-memory` a server always loads what it has saved
([Memory limit](configuration.md#memory-limit)). The format is ShardcoreDB's own, not RDB.

A snapshot from before there were hashes, sets, lists and sorted sets loads as it did. The other way round, a
server from a time before a type refuses to start on a snapshot that holds one
(`a record has unknown flags`), and loads one that does not. A server started with `--peers`
refuses a file that holds a hash, a set, a list or a sorted set and says so.

The manifest records how keys were assigned to shards. When the assignment differs from the
running server's (another `--threads`, or a snapshot from before [hash tags](commands.md#hash-tags)
were introduced, which moved keys with braces), every thread reads all files and keeps the
keys it owns now; this takes longer than reading its own file, once.

Differences from Redis and other limits are listed under [Limitations](limitations.md); the
design is under [Architecture](architecture.md#snapshot-without-fork).
