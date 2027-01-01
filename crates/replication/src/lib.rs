//! Replication of a shard: its log, and the group of nodes that agrees on it.
//!
//! A shard whose writes are replicated keeps them in a log: every write is
//! appended to the log first, and applied to the shard once the log entry is
//! known to be kept by a majority of the nodes that hold the shard. This
//! crate defines what such a log consists of, how it is stored, and how the
//! nodes agree on it. It is a pure library: no I/O, no threads and no clock.
//! Everything works on byte slices, byte vectors and messages as values, so
//! that the caller decides how and when bytes reach a disk or a network,
//! and when time passes.
//!
//! * [`entry`]: the payload of one log entry, a batch of write operations
//!   together with the time at which they take effect.
//! * [`wal`]: the write-ahead log of one shard, a sequence of segments, each
//!   a sequence of checksummed records (runs of log entries, the hard state
//!   of the consensus protocol, marks of installed snapshots, and marks of
//!   what was synced); and [`wal::Replay`], which reads segments back,
//!   finds out where a log that was cut short by a crash ends, refuses one
//!   that is damaged where it had been synced, and rebuilds the state the
//!   records describe.
//! * [`log`]: the log as the consensus protocol reads it, held in memory
//!   and written to the write-ahead log as it changes.
//! * [`group`]: one member of the group of nodes that replicates a shard.
//!   It takes ticks, messages from the other members and writes to
//!   propose, and hands out records to write, messages to send and
//!   committed entries to apply.
//! * [`members`]: the members of a group with their roles and addresses,
//!   as a node keeps them, and how one group's members follow another's.
//! * [`node`]: what makes the groups of all shards of a node choose the
//!   same node as their leader, and what a node tells clients meanwhile.
//! * [`shard`]: all of the above for one shard, put together the way the
//!   thread that owns the shard drives it: operations, ticks, frames and
//!   disk completions in; log bytes, frames, steps for the store and
//!   refusals out.
//! * [`ticks`]: in which passes of its loop that thread gives a tick, so
//!   that a thread that was away does not take the time for silence.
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
pub mod founding;
pub mod group;
pub mod log;
pub mod members;
pub mod node;
pub mod peer;
pub mod shard;
pub mod sim;
pub mod ticks;
pub mod wal;
