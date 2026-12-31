# Snapshots written by earlier versions

These files were written before the store had any type but strings. The test
`files_from_before_collections_are_read_as_they_were` in `src/snapshot.rs`
loads them, so a change to the format that would make old files unreadable
does not go unnoticed. They are never written again: a new version of the
format gets a file of its own.

- `strings-v1/` is the snapshot directory of a server of two threads, built
  from commit `7a2d634`, after a `SAVE`.
- `strings-v2.shard` is a file of version 2, of the only shard of a
  replicated server, written with `ShardHeader::encode_replicated`,
  `encode_record`, `seal_block` and `end_marker` of the same commit.

Both hold these keys:

| Key | Value | Deadline |
|---|---|---|
| `key:<i>` for `i` from 0 to 199 | `i` in decimal, `i % 40` times in a row | `4102444800000 + i` if `i % 5` is 0, else none |
| `large` | 20,000 times `x` | none |
| 300 times `k` | `long key` | none |
| the bytes 0, 13, 10, 255 | the bytes 255, 0, 13, 10 | none |

`strings-v1/` also holds the key `expired`, with a deadline that has passed.
