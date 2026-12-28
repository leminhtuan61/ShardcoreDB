//! Formats of a shard's replicated log.
//!
//! A shard whose writes are replicated keeps them in a log: every write is
//! appended to the log first, and applied to the shard once the log entry is
//! known to be kept. This crate defines what such a log consists of and how
//! it is stored. It is a pure library: no I/O, no threads and no clock.
//! Everything works on byte slices and byte vectors, so that the caller
//! decides how and when bytes reach a disk or a network.
//!
//! * [`entry`]: the payload of one log entry, a batch of write operations
//!   together with the time at which they take effect.
//! * [`wal`]: the write-ahead log of one shard, a sequence of segments, each
//!   a sequence of checksummed records (runs of log entries, the hard state
//!   of the consensus protocol, and marks of installed snapshots); and
//!   [`wal::Replay`], which reads segments back, finds out where a log that
//!   was cut short by a crash ends, and rebuilds the state the records
//!   describe.
//!
//! ```
//! use shardcoredb_replication::entry::{Entry, EntryWriter, OpKind};
//! use shardcoredb_replication::wal::{
//!     EntryRef, HardState, Identity, RecordWriter, Replay, SegmentHeader, Stop,
//! };
//!
//! // One log entry: two writes that take effect at the same time.
//! let mut payload = Vec::new();
//! let mut writer = EntryWriter::new(&mut payload, 1_700_000_000_000);
//! writer.command(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n");
//! writer.del_key(b"other");
//!
//! // A segment of the write-ahead log that holds it.
//! let identity = Identity { cluster: 7, node: 1, shard: 0, shards: 4 };
//! let header = SegmentHeader { identity, sequence: 0, first_index: 1 };
//! let mut segment = Vec::new();
//! let mut records = RecordWriter::new(header.encode(&mut segment));
//! records.hard_state(&mut segment, HardState { term: 1, vote: 1, commit: 0 });
//! records.entries(&mut segment, 1, [EntryRef { term: 1, kind: 0, data: &payload }]);
//!
//! // Reading it back.
//! let mut replay = Replay::new(identity);
//! let report = replay.segment(&segment).unwrap();
//! assert_eq!(report.stop, Stop::End);
//! let log = replay.into_state();
//! assert_eq!(log.last_index(), Some(1));
//! let entry = Entry::parse(&log.entry(1).unwrap().data).unwrap();
//! assert_eq!(entry.now_ms(), 1_700_000_000_000);
//! assert_eq!(entry.ops().next().unwrap().kind, OpKind::Command);
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod commit;
pub mod entry;
pub mod wal;
