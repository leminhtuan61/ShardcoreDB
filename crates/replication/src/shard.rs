//! One replicated shard on one node, as the thread that owns the shard
//! drives it.
//!
//! [`Shard`] puts the parts of a replica together: the member of the
//! shard's group ([`Group`], with its [`ShardLog`]),
//! the writer of the shard's write-ahead log, the queue of the operations
//! that wait for the log ([`CommitQueue`]) and the shard's part of the
//! node's leadership policy ([`ShardPolicy`]). Like the parts it does no
//! I/O, reads no clock and starts no thread. Its owner tells it what
//! happened and takes from it what to do:
//!
//! | What happened | Call |
//! |---|---|
//! | A client's operation arrived | [`write`](Shard::write), [`read`](Shard::read) |
//! | The tick interval has passed | [`tick`](Shard::tick) |
//! | A frame arrived from another node | [`frame`](Shard::frame), or bytes through [`Links`] |
//! | Bytes of the write-ahead log reached the file, or the disk | [`wal_written`](Shard::wal_written), [`wal_synced`](Shard::wal_synced) |
//! | A write or a sync of the write-ahead log failed | [`wal_failed`](Shard::wal_failed) |
//!
//! Once per iteration of its loop, after it has reported everything that
//! happened, the owner calls [`finish`](Shard::finish), which fills an
//! [`Output`] with what follows from all of it together:
//!
//! * the bytes to append to the write-ahead log, as one piece, and whether
//!   the file has to be synced after them: one write and at most one sync
//!   per iteration, however many operations and messages it took;
//! * the frames to send, one buffer per destination;
//! * the [steps](Do) to run against the shard's store, in this order:
//!   operations of committed entries, each with the ticket of the client
//!   that waits for its reply if there is one here, and reads that may now
//!   run;
//! * the operations that will not run here, each with what to tell its
//!   client ([`Refusal`]).
//!
//! # Operations
//!
//! A ticket is a value of the owner's choice that says where a reply goes.
//! The writes of one iteration become one log entry (more if they are
//! large; see [`ShardConfig::max_entry_bytes`]), stamped with the time
//! [`finish`](Shard::finish) is given, or with the latest time this member
//! has proposed or applied if that is later, so that time does not go back
//! along the log. The reads of one iteration share one request for a read
//! index. Writes and reads complete as if they had been executed one after
//! another in the order they were handed in; see [`crate::commit`].
//!
//! An operation is taken while this member serves the shard
//! ([`Shard::status`]) and refused otherwise. What is refused, and what is
//! given up later because leadership was lost, comes back in
//! [`Output::rejected`]:
//!
//! | [`Refusal`] | The client is told |
//! |---|---|
//! | `TryAgain` | `-TRYAGAIN`: nothing happened, the same node may serve it shortly |
//! | `ReadOnly` | `-READONLY`: nothing happened, another node leads ([`Shard::leader`]) |
//! | `TooLarge` | an error of the server's choice: the request cannot be replicated |
//! | `Unknown` | nothing: the write may or may not have happened, so the connection is closed |
//!
//! # The write-ahead log
//!
//! The shard keeps its log in one segment file, which the owner reads and
//! writes. [`Shard::open`] takes what the file holds and says what to do
//! with it first ([`Start`]): cut off what a crash left behind the last
//! whole record, or write the header of a new file, and sync. **Until the
//! owner reports that sync, the shard does nothing**: it takes no frame,
//! no tick and no operation. After a crash of the process alone the file
//! may hold records that were written and never synced, and a member that
//! acknowledged them again from memory would have promised what a power
//! loss can still take.
//!
//! **A file that is damaged where it had been synced is not opened.** A
//! member that came back with less than it had acknowledged, entries or a
//! vote, would break what the group relies on, so [`Shard::open`] cuts a
//! file only where its bytes can be the tail of a write that was never
//! reported as synced, and refuses every other file that does not read
//! ([`OpenError`]). It tells the two apart by the sync marks in the file
//! ([`crate::wal`]): the bytes of an [`Output::wal`] begin with one
//! whenever everything handed out before was reported as synced
//! ([`Shard::wal_synced`]) by the time of that [`finish`](Shard::finish).
//! So, for a file that does not read at some offset:
//!
//! * a sync mark anywhere behind that offset: the bytes there were synced.
//!   The file is refused ([`ReplayError::Damaged`], with both offsets);
//! * no sync mark behind it: the bytes are part of what was handed out
//!   since the last sync mark, and are cut off. This is the limit: damage
//!   in that last part of the file, the last sync mark included, is not
//!   told from an interrupted write even if the bytes had been synced, and
//!   the member comes back without the records from there on;
//! * a header that does not read: refused if the file holds anything
//!   behind the place of the header, because records are written only
//!   after the header was synced. A file with nothing there is begun anew:
//!   its shard never wrote, so it never acknowledged;
//! * a log that reads and ends before the entry that its own hard state
//!   says is committed: refused ([`RecoverError::CommitBeyondLog`]).
//!
//! Nothing here repairs a file that was refused. The member stays down
//! until an operator has dealt with it; a member that is rebuilt from the
//! others is not something this crate does.
//!
//! From then on [`Output::wal`] is appended at [`Output::wal_offset`], and
//! the owner reports how far the file is written and how far it is synced.
//! Offsets are those of the file. What the protocol may only say once its
//! records are safe (an acknowledgement, a vote) is held back until then
//! and leaves with the [`Output`] of the iteration in which the report
//! arrived.
//!
//! A write that fails or ends early, or a sync that fails, leaves a file
//! of which the shard no longer knows what it holds. The owner reports it
//! with [`Shard::wal_failed`], and **the shard stops for good**: it takes
//! no frame, no tick, no operation and no report about the file, so that a
//! later sync that succeeds does not vouch for bytes that are not there.
//! Nothing was acknowledged for the records that failed, because nothing
//! is before their sync is reported, and nothing will be. The next
//! [`finish`](Shard::finish) hands back the operations that waited
//! ([`Output::rejected`]) and nothing else. The owner then gives the shard
//! up and opens it again from what the file holds, where the records that
//! did not make it are cut off like any other torn tail.
//!
//! # Snapshots and compaction
//!
//! Not here yet. The log of a shard grows without bound, a member that is
//! too far behind for the entries the others still hold cannot be brought
//! up to date, and a restart applies the log from the beginning unless the
//! owner has a snapshot of its own. The places where they belong:
//!
//! * **Loading.** [`Shard::open`] takes the [`SnapshotMark`] of the
//!   snapshot the store was loaded from; entries up to it are not handed
//!   out again.
//! * **Producing.** A snapshot of the store is consistent with the log
//!   right after a [`Do::Applied`] step, at that entry's index. Nothing
//!   here asks for one.
//! * **Truncating.** Once a snapshot at an index is durable, the entries up
//!   to it can go: [`Group::compact`] drops them from memory, and the
//!   write-ahead log continues in a new segment that begins with a
//!   snapshot record ([`RecordWriter::snapshot`]). [`Shard`] writes a
//!   single segment and never calls either.
//! * **Installing.** A member that is sent a snapshot would take it as
//!   frames of the kinds [`FrameKind::SnapshotBegin`] and following, which
//!   [`Shard::frame`] refuses today, and would then call
//!   [`ShardLog::install_snapshot`](crate::log::ShardLog::install_snapshot)
//!   and [`CommitQueue::snapshot_installed`]. The protocol's own snapshot
//!   messages are refused by [`Group::step`].

use std::collections::VecDeque;
use std::ops::Range;

use raft::protocompat::PbMessage;

use crate::commit::{ClientError, CommitQueue, Step};
use crate::entry::{Entry, EntryError, EntryWriter, OpKind};
use crate::group::{Committed, Group, Message, Role};
use crate::log::{RecoverError, ShardLog};
use crate::node::{NodeConfig, NodeView, ShardPolicy, ShardStatus};
use crate::peer::{
    Event, Frame, FrameKind, Hello, Inbound, InboundError, MAX_PAYLOAD_LEN, Mismatch, encode_frame,
};
use crate::wal::{
    HeaderError, Identity, RecordWriter, Replay, ReplayError, SegmentHeader, SnapshotMark,
    holds_no_record,
};

/// The longest request [`Shard::write`] takes: a log entry with one such
/// request still fits into a frame, with room for what the protocol adds.
pub const MAX_REQUEST_LEN: usize = MAX_PAYLOAD_LEN - (64 << 10);

/// How a shard of a node is replicated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardConfig {
    /// The node, its peers and the timing of its groups.
    pub node: NodeConfig,
    /// The shard, below `node.shards`.
    pub shard: u32,
    /// The cluster the node belongs to: in the header of the shard's
    /// write-ahead log and in the handshake with other nodes.
    pub cluster: u64,
    /// See [`Hello::shard_layout`].
    pub shard_layout: u64,
    /// See [`Hello::snapshot_format`].
    pub snapshot_format: u32,
    /// See [`Hello::max_memory`].
    pub max_memory: u64,
    /// See [`GroupConfig::max_message_bytes`](crate::group::GroupConfig::max_message_bytes).
    pub max_message_bytes: u64,
    /// The writes of one iteration go into one log entry until it has this
    /// many bytes; the next write begins another entry. A single request
    /// may be longer, up to [`MAX_REQUEST_LEN`].
    pub max_entry_bytes: usize,
    /// `false`: operations are taken while [`Shard::status`] is
    /// [`ShardStatus::Serving`]. `true`: also from the moment this member
    /// leads, before it has applied an entry of its term and whether or
    /// not a majority has answered it lately. Such operations wait: the
    /// reads inside the group until the first entry of the term is
    /// committed, the writes for their entry like any other.
    pub admit_leading: bool,
}

impl ShardConfig {
    /// The settings of `shard` on a node, with cluster 0, no layout or
    /// snapshot format to compare, no memory limit, 1 MiB per message and
    /// per entry, and operations taken only while the shard is served.
    pub fn new(node: NodeConfig, shard: u32) -> Self {
        assert!(shard < node.shards, "the node has no such shard");
        Self {
            node,
            shard,
            cluster: 0,
            shard_layout: 0,
            snapshot_format: 0,
            max_memory: 0,
            max_message_bytes: 1 << 20,
            max_entry_bytes: 1 << 20,
            admit_leading: false,
        }
    }

    /// What the shard's write-ahead log segments are marked with.
    pub fn identity(&self) -> Identity {
        Identity {
            cluster: self.cluster,
            node: self.node.id,
            shard: self.shard,
            shards: self.node.shards,
        }
    }

    /// What the shard says about itself when a connection to the same
    /// shard of another node begins.
    pub fn hello(&self) -> Hello {
        Hello {
            cluster: self.cluster,
            node: self.node.id,
            thread: self.shard,
            threads: self.node.shards,
            shard_layout: self.shard_layout,
            snapshot_format: self.snapshot_format,
            max_memory: self.max_memory,
        }
    }
}

/// Why a shard cannot be opened. None of these is what a crash or a power
/// loss leaves of a file that was written as [`Start`] and [`Output`] say:
/// the file needs an operator, and the member stays down until then.
#[derive(Debug)]
pub enum OpenError {
    /// The file does not begin with the header of a segment and holds
    /// something behind the place of one: its header was synced once and
    /// is damaged, or the file is not a log, or it is of another version
    /// of the format. (A file that holds nothing behind the place of a
    /// header is not refused: it is begun anew.)
    Header(ReplayError),
    /// The file is the log of another shard, or is damaged in a part that
    /// was synced ([`ReplayError::Damaged`]).
    Replay(ReplayError),
    /// The log does not fit the snapshot the store was loaded from, or
    /// contradicts itself.
    Recover(RecoverError),
    /// The settings are not usable.
    Settings(raft::Error),
}

impl std::fmt::Display for OpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Header(error) | Self::Replay(error) => error.fmt(f),
            Self::Recover(error) => error.fmt(f),
            Self::Settings(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for OpenError {}

/// What the owner does with the shard's log file before anything else, in
/// this order: set the file's length to `len` (creating it if there is
/// none), write `write` at that offset, sync the file and its directory
/// entry, and report [`Shard::wal_synced`] with `end`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Start {
    /// The length up to which the file holds whole records: 0 for a new
    /// file.
    pub len: u64,
    /// The header of a new file; empty for a file that was read back.
    pub write: Vec<u8>,
    /// The length of the file after `write`.
    pub end: u64,
}

/// What to tell the client of an operation that will not run here.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Refusal {
    /// Nothing happened. This node may serve the operation shortly, or
    /// knows no node that would.
    TryAgain,
    /// Nothing happened, and another node leads the shard
    /// ([`Shard::leader`]).
    ReadOnly,
    /// Nothing happened: the request is longer than [`MAX_REQUEST_LEN`].
    TooLarge,
    /// The write may or may not have happened and this node cannot find
    /// out. No reply is truthful: the connection is closed.
    Unknown,
}

impl Refusal {
    /// The retryable error to answer with, or `None` if the answer is not
    /// one of the two.
    pub fn client_error(self) -> Option<ClientError> {
        match self {
            Self::TryAgain => Some(ClientError::TryAgain),
            Self::ReadOnly => Some(ClientError::ReadOnly),
            Self::TooLarge | Self::Unknown => None,
        }
    }
}

/// One thing to do to the shard's store. The steps of an [`Output`] are
/// done in their order, all of them, before the shard is told anything
/// else.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Do<T> {
    /// Execute an operation of a committed entry.
    Write {
        /// The entry: its place in [`Output::entries`].
        entry: usize,
        /// The time the operation sees, in milliseconds since the Unix
        /// epoch.
        now_ms: u64,
        /// What kind of operation it is.
        kind: OpKind,
        /// Its bytes within the entry; see [`Output::bytes`].
        bytes: Range<usize>,
        /// Where the reply goes, if the operation was handed in here and
        /// its client still waits. `None`: there is no reply to send.
        ticket: Option<T>,
    },
    /// Run a read and send its reply.
    Read(T),
    /// The entry at this place in [`Output::entries`] has been applied in
    /// full: the store now holds the effect of the log up to its index.
    Applied {
        /// The entry: its place in [`Output::entries`].
        entry: usize,
    },
}

/// What a shard has to be done for it after one iteration; see the
/// [module](self).
#[derive(Debug)]
pub struct Output<T> {
    /// Bytes to append to the write-ahead log file at `wal_offset`.
    pub wal: Vec<u8>,
    /// Where `wal` goes: the length of the file before it.
    pub wal_offset: u64,
    /// `true` if the file has to be synced once `wal` is written, and
    /// [`Shard::wal_synced`] reported. Otherwise it is enough to report
    /// [`Shard::wal_written`].
    pub sync: bool,
    /// Frames to send, by the node they are for: whole frames, one after
    /// another. [`Links::route`] turns them into `sends`.
    pub frames: Vec<(u64, Vec<u8>)>,
    /// Bytes to send, by connection; filled by [`Links::route`].
    pub sends: Vec<(u64, Vec<u8>)>,
    /// The committed entries that `steps` refer to.
    pub entries: Vec<Committed>,
    /// What to do to the store, in this order.
    pub steps: Vec<Do<T>>,
    /// Operations that will not run here.
    pub rejected: Vec<(T, Refusal)>,
}

impl<T> Default for Output<T> {
    fn default() -> Self {
        Self {
            wal: Vec::new(),
            wal_offset: 0,
            sync: false,
            frames: Vec::new(),
            sends: Vec::new(),
            entries: Vec::new(),
            steps: Vec::new(),
            rejected: Vec::new(),
        }
    }
}

impl<T> Output<T> {
    /// An output with nothing in it.
    pub fn new() -> Self {
        Self::default()
    }

    /// Empties the output and keeps its buffers.
    pub fn clear(&mut self) {
        self.wal.clear();
        self.wal_offset = 0;
        self.sync = false;
        self.frames.clear();
        self.sends.clear();
        self.entries.clear();
        self.steps.clear();
        self.rejected.clear();
    }

    /// `true` if there is nothing to do.
    pub fn is_empty(&self) -> bool {
        self.wal.is_empty()
            && !self.sync
            && self.frames.is_empty()
            && self.sends.is_empty()
            && self.steps.is_empty()
            && self.rejected.is_empty()
    }

    /// The bytes of an operation: the `bytes` of a [`Do::Write`] within
    /// its `entry`.
    pub fn bytes(&self, entry: usize, bytes: &Range<usize>) -> &[u8] {
        &self.entries[entry].data[bytes.clone()]
    }

    /// Where the write-ahead log file ends once `wal` is written: what to
    /// report with [`Shard::wal_written`] or [`Shard::wal_synced`].
    pub fn wal_end(&self) -> u64 {
        self.wal_offset + self.wal.len() as u64
    }
}

/// A committed entry that this member cannot apply. The shard must not be
/// used any further: its store would differ from those of the other
/// members.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fatal {
    /// The index of the entry.
    pub index: u64,
    /// Why its payload does not read.
    pub error: EntryError,
}

impl std::fmt::Display for Fatal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the committed log entry {} cannot be applied: {}",
            self.index, self.error
        )
    }
}

impl std::error::Error for Fatal {}

/// What a shard counts of what it did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Frames that were not a message of the protocol for this shard.
    pub frames_refused: u64,
    /// Messages the protocol refused.
    pub messages_refused: u64,
    /// Messages that were not sent because they do not fit into a frame.
    pub messages_too_long: u64,
    /// Batches of reads that were asked for before this member served.
    pub early_reads: u64,
    /// Read index requests that the group reported as lost.
    pub reads_lost: u64,
    /// Entries applied whose time is before that of the entry before
    /// them.
    pub time_went_back: u64,
    /// Operations of an entry that had to wait for a read queued before
    /// them.
    pub holds: u64,
    /// What the leadership policy did; see [`crate::node::Action`].
    pub policy_actions: u64,
}

impl Stats {
    /// Adds the counts of `other`.
    pub fn add(&mut self, other: Stats) {
        self.frames_refused += other.frames_refused;
        self.messages_refused += other.messages_refused;
        self.messages_too_long += other.messages_too_long;
        self.early_reads += other.early_reads;
        self.reads_lost += other.reads_lost;
        self.time_went_back += other.time_went_back;
        self.holds += other.holds;
        self.policy_actions += other.policy_actions;
    }
}

/// A ready whose records are on their way to the disk.
#[derive(Clone, Copy, Debug)]
struct Unpersisted {
    number: u64,
    /// Where its records end in the file.
    end: u64,
    /// `true`: the file has to be synced up to `end`. `false`: written.
    sync: bool,
}

/// A committed entry that is being applied.
#[derive(Clone, Debug)]
struct Applying {
    entry: Committed,
    now_ms: u64,
    ops: Vec<(OpKind, Range<usize>)>,
    /// The next operation to apply.
    next: usize,
}

/// One replicated shard on one node; see the [module](self).
///
/// `T` is the ticket of an operation.
pub struct Shard<T> {
    config: ShardConfig,
    group: Group,
    policy: ShardPolicy,

    wal: RecordWriter,
    /// The checksum of the header of the file: what its sync marks are
    /// seeded with.
    segment: u64,
    /// Bytes of the file that were handed out to be written, or were there
    /// at the start.
    wal_len: u64,
    written: u64,
    synced: u64,
    /// The shard does nothing until the file is synced up to here.
    start: u64,
    started: bool,
    unpersisted: VecDeque<Unpersisted>,
    /// The number of the last ready that had something for the disk or
    /// for the protocol to be told about.
    last_ready: u64,

    queue: CommitQueue<T>,
    /// The entry that the writes of this iteration go into, and how many
    /// it has; the entries before it that are full.
    entry: Vec<u8>,
    entry_ops: usize,
    full: Vec<(Vec<u8>, usize)>,
    refused: Vec<(T, Refusal)>,
    committed: VecDeque<Committed>,
    applying: Option<Applying>,
    /// The term this member leads and takes operations in.
    leading: Option<u64>,
    /// The latest time an entry was proposed or applied with.
    last_stamp: u64,
    /// The time of the entry applied last.
    applied_stamp: u64,
    failed: Option<Fatal>,
    /// The owner reported that the log file failed.
    stopped: bool,
    stats: Stats,
}

impl<T> Shard<T> {
    /// Opens the shard of `config`.
    ///
    /// `base` is where the snapshot ends that the shard's store was loaded
    /// from; the default if there was none. `segment` is what the shard's
    /// log file holds, or `None` if there is no file. `logger` gets what
    /// the protocol has to say.
    ///
    /// Returns the shard and what to do with the file before the shard
    /// does anything; see [`Start`]. A file that is damaged where it had
    /// been synced is refused; see the
    /// [module](self#the-write-ahead-log).
    pub fn open(
        config: ShardConfig,
        base: SnapshotMark,
        segment: Option<&[u8]>,
        logger: &slog::Logger,
    ) -> Result<(Self, Start), OpenError> {
        let identity = config.identity();
        // A file whose header does not read and that holds nothing else
        // was begun and never synced: whoever begins a file syncs the
        // header before anything is written behind it.
        let unbegun = |bytes: &[u8]| {
            matches!(
                SegmentHeader::decode(bytes),
                Err(HeaderError::Truncated | HeaderError::BadMagic | HeaderError::BadChecksum)
            ) && holds_no_record(bytes)
        };
        let (log, wal, seed, start) = match segment.filter(|bytes| !unbegun(bytes)) {
            Some(bytes) => {
                let mut replay = Replay::new(identity);
                let report = replay.segment(bytes).map_err(|error| match error {
                    ReplayError::Header(_) => OpenError::Header(error),
                    error => OpenError::Replay(error),
                })?;
                let log = ShardLog::recover(&config.node.voters, replay.state(), base)
                    .map_err(OpenError::Recover)?;
                // What follows the last whole record is what a crash left
                // of a write.
                let len = report.valid_len as u64;
                let start = Start {
                    len,
                    write: Vec::new(),
                    end: len,
                };
                (log, RecordWriter::new(report.chain), report.segment, start)
            }
            None => {
                let header = SegmentHeader {
                    identity,
                    sequence: 0,
                    first_index: base.index + 1,
                };
                let mut write = Vec::new();
                let seed = header.encode(&mut write);
                let log =
                    ShardLog::recover(&config.node.voters, Replay::new(identity).state(), base)
                        .map_err(OpenError::Recover)?;
                let end = write.len() as u64;
                let start = Start { len: 0, write, end };
                (log, RecordWriter::new(seed), seed, start)
            }
        };
        let mut group_config = config.node.group(config.shard);
        group_config.max_message_bytes = config.max_message_bytes;
        group_config.applied = base.index;
        let group = Group::new(&group_config, log, logger).map_err(OpenError::Settings)?;
        let shard = Self {
            policy: ShardPolicy::new(&config.node, config.shard),
            config,
            group,
            wal,
            segment: seed,
            wal_len: start.end,
            written: 0,
            synced: 0,
            start: start.end,
            started: false,
            unpersisted: VecDeque::new(),
            last_ready: 0,
            queue: CommitQueue::new(base.index),
            entry: Vec::new(),
            entry_ops: 0,
            full: Vec::new(),
            refused: Vec::new(),
            committed: VecDeque::new(),
            applying: None,
            leading: None,
            last_stamp: 0,
            applied_stamp: 0,
            failed: None,
            stopped: false,
            stats: Stats::default(),
        };
        Ok((shard, start))
    }

    /// The settings the shard was opened with.
    pub fn config(&self) -> &ShardConfig {
        &self.config
    }

    /// The shard's number.
    pub fn shard(&self) -> u32 {
        self.config.shard
    }

    /// This node's member of the shard's group.
    pub fn group(&self) -> &Group {
        &self.group
    }

    /// `false` until the sync of [`Start`] has been reported.
    pub fn started(&self) -> bool {
        self.started
    }

    /// `true` once [`wal_failed`](Self::wal_failed) was reported: the shard
    /// does nothing any more.
    pub fn stopped(&self) -> bool {
        self.stopped
    }

    /// What a client with a key of this shard is told on this node.
    pub fn status(&self) -> ShardStatus {
        if self.started && !self.stopped {
            crate::node::status(&self.group)
        } else {
            ShardStatus::NoLeader
        }
    }

    /// The node that leads the shard as far as this node knows, or 0.
    pub fn leader(&self) -> u64 {
        self.group.leader()
    }

    /// Number of operations that wait for the log.
    pub fn queued(&self) -> usize {
        self.queue.len()
    }

    /// What the shard counted.
    pub fn stats(&self) -> Stats {
        self.stats
    }

    /// Whether an operation is taken now, or what its client is told.
    fn admits(&self) -> Result<(), Refusal> {
        match self.status() {
            ShardStatus::Serving => Ok(()),
            ShardStatus::ChangingLeader
                if self.config.admit_leading && self.group.transferring().is_none() =>
            {
                Ok(())
            }
            ShardStatus::ChangingLeader | ShardStatus::NoLeader => Err(Refusal::TryAgain),
            ShardStatus::NotLeader { .. } => Err(Refusal::ReadOnly),
        }
    }

    /// Takes a write: `request` is what the client sent, and what every
    /// member executes once the entry that carries it is committed. The
    /// ticket comes back with the [`Do::Write`] of the request, or in
    /// [`Output::rejected`].
    pub fn write(&mut self, ticket: T, request: &[u8]) {
        if let Err(refusal) = self.admits() {
            self.refused.push((ticket, refusal));
            return;
        }
        if request.len() > MAX_REQUEST_LEN {
            self.refused.push((ticket, Refusal::TooLarge));
            return;
        }
        if self.entry_ops > 0 && self.entry.len() + request.len() > self.config.max_entry_bytes {
            let entry = std::mem::take(&mut self.entry);
            self.full.push((entry, self.entry_ops));
            self.entry_ops = 0;
        }
        let mut writer = if self.entry_ops == 0 {
            self.entry.clear();
            EntryWriter::new(&mut self.entry, 0)
        } else {
            EntryWriter::resume(&mut self.entry)
        };
        writer.command(request);
        self.entry_ops += 1;
        self.queue.push_write(ticket);
    }

    /// Takes a read. The ticket comes back as a [`Do::Read`] when the read
    /// may run, or in [`Output::rejected`].
    pub fn read(&mut self, ticket: T) {
        match self.admits() {
            Ok(()) => self.queue.push_read(ticket),
            Err(refusal) => self.refused.push((ticket, refusal)),
        }
    }

    /// The tick interval has passed. `view` is what the shards of the node
    /// know of each other; the shard publishes its state there and does
    /// what the leadership policy asks of it.
    pub fn tick(&mut self, view: &NodeView) {
        if !self.started || self.stopped {
            return;
        }
        self.group.tick();
        if self.policy.tick(&mut self.group, view).is_some() {
            self.stats.policy_actions += 1;
        }
    }

    /// A frame arrived from another node on a connection whose handshake
    /// was accepted. `group` is the shard the frame names.
    pub fn frame(&mut self, kind: FrameKind, group: u32, payload: &[u8]) {
        if !self.started || self.stopped {
            // A member that has not started, or has stopped, hears
            // nothing.
            return;
        }
        // The frames of a snapshot would be taken here.
        if kind != FrameKind::Message || group != self.config.shard {
            self.stats.frames_refused += 1;
            return;
        }
        let Ok(message) = Message::decode(payload) else {
            self.stats.frames_refused += 1;
            return;
        };
        if self.group.step(message).is_err() {
            self.stats.messages_refused += 1;
        }
    }

    /// The log file is written up to `offset`: what it held at the start
    /// and every [`Output::wal`] before that offset.
    pub fn wal_written(&mut self, offset: u64) {
        if self.stopped {
            return;
        }
        self.written = self.written.max(offset);
    }

    /// The log file is synced up to `offset`, and so also written.
    pub fn wal_synced(&mut self, offset: u64) {
        if self.stopped {
            return;
        }
        self.synced = self.synced.max(offset);
        self.written = self.written.max(offset);
        if self.synced >= self.start {
            self.started = true;
        }
    }

    /// A write of the log file failed or ended early, or a sync of it
    /// failed: any of what [`Start`] asked for, or of an
    /// [`Output::wal`]. The shard stops for good; see the
    /// [module](self#the-write-ahead-log). Reports about the file that
    /// come after this one, of operations that were on their way, are not
    /// taken.
    pub fn wal_failed(&mut self) {
        self.stopped = true;
    }

    /// Ends an iteration: proposes the writes and asks for the read index
    /// of the reads that were handed in, with `now_ms` as the time of the
    /// writes (milliseconds since the Unix epoch, from this node's clock),
    /// and puts everything that is to be done now into `out`, which is
    /// emptied first.
    ///
    /// An error is final; see [`Fatal`].
    pub fn finish(&mut self, now_ms: u64, out: &mut Output<T>) -> Result<(), Fatal> {
        out.clear();
        if let Some(fatal) = self.failed {
            return Err(fatal);
        }
        out.wal_offset = self.wal_len;
        if self.stopped {
            // Nothing is written, sent or applied any more. The writes of
            // this iteration were never proposed; those that were may
            // still be committed by the other members.
            self.entry.clear();
            self.entry_ops = 0;
            self.full.clear();
            self.queue.abandon();
            self.take_rejected();
            out.rejected.append(&mut self.refused);
            return Ok(());
        }
        self.propose(now_ms);
        if self.started {
            loop {
                let mut any = self.take_readies(out);
                any |= self.release_persisted(out);
                self.follow_role();
                match self.apply(out) {
                    Ok(applied) => any |= applied,
                    Err(fatal) => {
                        self.failed = Some(fatal);
                        return Err(fatal);
                    }
                }
                if !any {
                    break;
                }
            }
        }
        self.take_rejected();
        out.rejected.append(&mut self.refused);
        Ok(())
    }

    /// Hands the writes and reads of this iteration to the group.
    fn propose(&mut self, now_ms: u64) {
        if self.entry_ops > 0 {
            let entry = std::mem::take(&mut self.entry);
            self.full.push((entry, self.entry_ops));
            self.entry_ops = 0;
        }
        if !self.full.is_empty() {
            let stamp = now_ms.max(self.last_stamp);
            let term = self.group.term();
            for (mut entry, ops) in std::mem::take(&mut self.full) {
                EntryWriter::resume(&mut entry).set_now_ms(stamp);
                match self.group.propose(entry) {
                    Ok(index) => {
                        self.last_stamp = stamp;
                        self.queue.proposed(term, index, ops);
                    }
                    Err(_) => {
                        // This entry and those behind it are not in the
                        // log; their writes were never proposed.
                        self.queue.leadership_lost();
                        break;
                    }
                }
            }
        }
        if let Some(batch) = self.queue.seal_reads() {
            if !self.group.serving() {
                self.stats.early_reads += 1;
            }
            // The answer comes with a later ready, among its reads or its
            // lost reads.
            if self.group.read_index(batch).is_err() {
                self.queue.leadership_lost();
            }
        }
    }

    fn take_rejected(&mut self) {
        let leader = self.group.leader();
        let leader_known = leader != 0 && leader != self.group.id();
        while let Some((ticket, rejection)) = self.queue.pop_rejected() {
            let refusal = match rejection.client_error(leader_known) {
                Some(ClientError::TryAgain) => Refusal::TryAgain,
                Some(ClientError::ReadOnly) => Refusal::ReadOnly,
                None => Refusal::Unknown,
            };
            self.refused.push((ticket, refusal));
        }
    }

    /// Follows the protocol in and out of leadership.
    fn follow_role(&mut self) {
        let leading = (self.group.role() == Role::Leader).then(|| self.group.term());
        if leading == self.leading {
            return;
        }
        if self.leading.is_some() {
            self.queue.leadership_lost();
        }
        self.leading = leading;
    }

    fn send(&mut self, messages: Vec<Message>, out: &mut Output<T>) {
        for message in messages {
            let to = message.to;
            let payload = message.encode_to_vec();
            let at = match out.frames.iter().position(|(node, _)| *node == to) {
                Some(at) => at,
                None => {
                    out.frames.push((to, Vec::new()));
                    out.frames.len() - 1
                }
            };
            let frames = &mut out.frames[at].1;
            let kind = FrameKind::Message;
            if encode_frame(frames, kind, self.config.shard, &payload).is_err() {
                self.stats.messages_too_long += 1;
            }
        }
        out.frames.retain(|(_, frames)| !frames.is_empty());
    }

    /// Takes everything the protocol has to do. Returns `false` if there
    /// was nothing.
    fn take_readies(&mut self, out: &mut Output<T>) -> bool {
        let mut any = false;
        loop {
            let before = out.wal.len();
            // What this iteration appends begins with a sync mark if the
            // file is synced up to there: whatever does not read before the
            // mark, later, is damage and not the tail of a write. Under a
            // policy that does not sync every append, and whenever an
            // append is handed out before the sync of the one before it is
            // reported, there is none.
            let unmarked = self.wal;
            if before == 0 && self.synced >= self.wal_len {
                self.wal.sync_mark(&mut out.wal, self.segment, self.wal_len);
            }
            let marked = out.wal.len();
            let ready = self.group.ready(&mut self.wal, &mut out.wal);
            if out.wal.len() == marked {
                // Nothing to vouch for was written behind the mark.
                out.wal.truncate(before);
                self.wal = unmarked;
            }
            let Some(ready) = ready else {
                break;
            };
            any = true;
            self.wal_len += (out.wal.len() - before) as u64;
            self.send(ready.messages, out);
            self.committed.extend(ready.committed);
            for read in ready.reads {
                self.queue.read_confirmed(read.context, read.index);
            }
            if !ready.reads_lost.is_empty() {
                // The reads of those batches will not be confirmed: this
                // member stopped leading the term it asked in.
                self.stats.reads_lost += ready.reads_lost.len() as u64;
                self.queue.leadership_lost();
            }
            if ready.number <= self.last_ready {
                // Nothing but news about reads: no records, and nothing
                // to tell the protocol.
                debug_assert!(out.wal.len() == before && !ready.must_sync);
                continue;
            }
            self.last_ready = ready.number;
            out.sync |= ready.must_sync;
            self.unpersisted.push_back(Unpersisted {
                number: ready.number,
                end: self.wal_len,
                sync: ready.must_sync,
            });
        }
        any
    }

    /// Tells the protocol about the readies whose records are safe, in
    /// order. Returns `false` if there was none.
    fn release_persisted(&mut self, out: &mut Output<T>) -> bool {
        let (written, synced) = (self.written, self.synced);
        let safe = |ready: &mut Unpersisted| ready.end <= if ready.sync { synced } else { written };
        let mut last = None;
        while let Some(ready) = self.unpersisted.pop_front_if(safe) {
            last = Some(ready.number);
        }
        let Some(number) = last else {
            return false;
        };
        let messages = self.group.persisted(number);
        self.send(messages, out);
        true
    }

    /// Hands out committed entries until none is left or the queue holds
    /// the next operation back. Returns `false` if nothing was done.
    fn apply(&mut self, out: &mut Output<T>) -> Result<bool, Fatal> {
        let mut any = false;
        loop {
            // Reads that became free without an entry.
            if self.applying.is_none() {
                while let Some(ticket) = self.queue.next_read() {
                    out.steps.push(Do::Read(ticket));
                    any = true;
                }
            }
            let mut entry = match self.applying.take() {
                Some(entry) => entry,
                None => {
                    let Some(committed) = self.committed.pop_front() else {
                        return Ok(any);
                    };
                    let mut ops = Vec::new();
                    let mut now_ms = self.applied_stamp;
                    // The entry a leader begins its term with is empty.
                    if !committed.data.is_empty() {
                        let data = &committed.data;
                        let parsed = Entry::parse(data).map_err(|error| Fatal {
                            index: committed.index,
                            error,
                        })?;
                        now_ms = parsed.now_ms();
                        if now_ms < self.applied_stamp {
                            self.stats.time_went_back += 1;
                        }
                        self.applied_stamp = now_ms;
                        self.last_stamp = self.last_stamp.max(now_ms);
                        for op in parsed.ops() {
                            let at = op.bytes.as_ptr() as usize - data.as_ptr() as usize;
                            ops.push((op.kind, at..at + op.bytes.len()));
                        }
                    }
                    self.queue.begin_entry(committed.term, committed.index);
                    Applying {
                        entry: committed,
                        now_ms,
                        ops,
                        next: 0,
                    }
                }
            };
            let place = out.entries.len();
            let index = entry.entry.index;
            let mut held = false;
            while entry.next < entry.ops.len() {
                match self.queue.next_op() {
                    Step::Read(ticket) => out.steps.push(Do::Read(ticket)),
                    Step::Apply(ticket) => {
                        let (kind, bytes) = entry.ops[entry.next].clone();
                        entry.next += 1;
                        out.steps.push(Do::Write {
                            entry: place,
                            now_ms: entry.now_ms,
                            kind,
                            bytes,
                            ticket,
                        });
                    }
                    Step::Hold => {
                        self.stats.holds += 1;
                        held = true;
                        break;
                    }
                }
                any = true;
            }
            if held {
                // The rest of the entry waits for a read. The steps handed
                // out refer to the entry, so it goes out as well.
                out.entries.push(entry.entry.clone());
                self.applying = Some(entry);
                return Ok(any);
            }
            self.queue.end_entry();
            out.entries.push(entry.entry);
            out.steps.push(Do::Applied { entry: place });
            self.group.applied(index);
            any = true;
        }
    }
}

impl<T> std::fmt::Debug for Shard<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Shard")
            .field("shard", &self.config.shard)
            .field("started", &self.started)
            .field("stopped", &self.stopped)
            .field("role", &self.group.role())
            .field("term", &self.group.term())
            .field("commit", &self.group.commit_index())
            .field("applied", &self.queue.applied())
            .field("queued", &self.queue.len())
            .field("wal_len", &self.wal_len)
            .finish()
    }
}

/// Why a connection to another node has to be closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkError {
    /// What arrived is not a handshake or a frame.
    Inbound(InboundError),
    /// The other node is not one to replicate with.
    Mismatch(Mismatch),
    /// The connection is not open here.
    Closed,
}

impl std::fmt::Display for LinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Inbound(error) => error.fmt(f),
            Self::Mismatch(error) => error.fmt(f),
            Self::Closed => write!(f, "the connection is not open"),
        }
    }
}

impl std::error::Error for LinkError {}

/// One connection between this shard and the same shard of another node:
/// the handshake in both directions and the frames that arrive.
#[derive(Debug)]
pub struct Link {
    ours: Hello,
    expected: Option<u64>,
    inbound: Inbound,
    theirs: Option<Hello>,
    greeted: bool,
    failed: Option<LinkError>,
}

impl Link {
    /// A connection on which nothing was sent or received. `ours` is this
    /// shard's handshake; `expected` is the node the connection was made
    /// to, or `None` on the side that accepted it.
    pub fn new(ours: Hello, expected: Option<u64>) -> Self {
        Self {
            ours,
            expected,
            inbound: Inbound::new(),
            theirs: None,
            greeted: false,
            failed: None,
        }
    }

    /// Appends this side's handshake to `out` if it has not been sent.
    /// Everything else sent on the connection comes behind it.
    pub fn greet(&mut self, out: &mut Vec<u8>) {
        if !self.greeted {
            self.greeted = true;
            self.ours.encode(out);
        }
    }

    /// The node at the other end: the one the connection was made to, or
    /// the one that has introduced itself; `None` on an accepted
    /// connection whose handshake has not arrived.
    pub fn peer(&self) -> Option<u64> {
        self.theirs.map(|hello| hello.node).or(self.expected)
    }

    /// What the other node said about itself, once it has.
    pub fn theirs(&self) -> Option<Hello> {
        self.theirs
    }

    /// Adds bytes received on the connection, in pieces of any size.
    pub fn push(&mut self, bytes: &[u8]) {
        self.inbound.push(bytes);
    }

    /// The number of bytes received that are not part of a frame given
    /// out; see [`Inbound::buffered`].
    pub fn buffered(&self) -> usize {
        self.inbound.buffered()
    }

    /// The next frame the other node sent, or `None` if it has not arrived
    /// completely. The handshake is taken and checked on the way.
    ///
    /// An error is final: the connection must be closed.
    pub fn next_frame(&mut self) -> Result<Option<Frame<'_>>, LinkError> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        if self.theirs.is_none() {
            let theirs = match self.inbound.next_event() {
                Ok(Some(Event::Hello(theirs))) => theirs,
                Ok(Some(Event::Frame(_))) => unreachable!("a connection begins with a handshake"),
                Ok(None) => return Ok(None),
                Err(error) => return Err(self.fail(LinkError::Inbound(error))),
            };
            if let Err(mismatch) = self.ours.accept(&theirs, self.expected) {
                return Err(self.fail(LinkError::Mismatch(mismatch)));
            }
            self.theirs = Some(theirs);
        }
        match self.inbound.next_event() {
            Ok(Some(Event::Frame(frame))) => Ok(Some(frame)),
            Ok(Some(Event::Hello(_))) => unreachable!("a connection has one handshake"),
            Ok(None) => Ok(None),
            Err(error) => {
                let error = LinkError::Inbound(error);
                self.failed = Some(error);
                Err(error)
            }
        }
    }

    fn fail(&mut self, error: LinkError) -> LinkError {
        self.failed = Some(error);
        error
    }
}

/// The connections of one shard to the same shard of other nodes.
///
/// A connection has a number of the owner's choice. The owner says when
/// one is opened and closed and hands in the bytes that arrive on it;
/// [`route`](Self::route) says which bytes to send on which.
#[derive(Debug)]
pub struct Links {
    ours: Hello,
    /// In the order they were opened.
    links: Vec<(u64, Link)>,
}

impl Links {
    /// No connections, for the shard that introduces itself with `ours`.
    pub fn new(ours: Hello) -> Self {
        Self {
            ours,
            links: Vec::new(),
        }
    }

    /// Number of open connections.
    pub fn len(&self) -> usize {
        self.links.len()
    }

    /// `true` if no connection is open.
    pub fn is_empty(&self) -> bool {
        self.links.is_empty()
    }

    /// A connection was made to node `expected`, or accepted (`None`). The
    /// handshake goes out with the next [`route`](Self::route). An open
    /// connection with the same number is closed first.
    pub fn open(&mut self, connection: u64, expected: Option<u64>) {
        self.close(connection);
        self.links
            .push((connection, Link::new(self.ours, expected)));
    }

    /// A connection is gone, or is to be forgotten.
    pub fn close(&mut self, connection: u64) {
        self.links.retain(|(number, _)| *number != connection);
    }

    /// The node at the other end of a connection, once it is known.
    pub fn peer(&self, connection: u64) -> Option<u64> {
        let (_, link) = self
            .links
            .iter()
            .find(|(number, _)| *number == connection)?;
        link.peer()
    }

    /// Bytes arrived on a connection. The frames that are complete are
    /// handed to `shard`.
    ///
    /// After an error the connection is closed here, and the owner closes
    /// its end.
    pub fn received<T>(
        &mut self,
        connection: u64,
        bytes: &[u8],
        shard: &mut Shard<T>,
    ) -> Result<(), LinkError> {
        let at = self
            .links
            .iter()
            .position(|(number, _)| *number == connection)
            .ok_or(LinkError::Closed)?;
        let link = &mut self.links[at].1;
        link.push(bytes);
        loop {
            match link.next_frame() {
                Ok(Some(frame)) => shard.frame(frame.kind, frame.group, frame.payload),
                Ok(None) => return Ok(()),
                Err(error) => {
                    self.links.remove(at);
                    return Err(error);
                }
            }
        }
    }

    /// Turns the frames of `out` into bytes per connection
    /// ([`Output::sends`]): the handshake of every connection that has not
    /// sent it, and the frames for a node on the newest connection to that
    /// node. Frames for a node without a connection are dropped; the
    /// protocol sends again what matters.
    pub fn route<T>(&mut self, out: &mut Output<T>) {
        for (connection, link) in &mut self.links {
            if !link.greeted {
                let mut bytes = Vec::new();
                link.greet(&mut bytes);
                out.sends.push((*connection, bytes));
            }
        }
        for (node, frames) in out.frames.drain(..) {
            let newest = self
                .links
                .iter()
                .rev()
                .find(|(_, link)| link.peer() == Some(node));
            let Some((connection, _)) = newest else {
                continue;
            };
            match out.sends.iter_mut().find(|(to, _)| to == connection) {
                Some((_, bytes)) => bytes.extend_from_slice(&frames),
                None => out.sends.push((*connection, frames)),
            }
        }
    }
}

/// All shards of a node in one place, for an owner that drives them from
/// one thread: each [`Shard`] with its [`Links`], and the [`NodeView`]
/// through which the leadership policy brings their leaders together.
///
/// A server with a thread per shard gives each thread its `Shard` and
/// `Links` and shares the `NodeView` instead.
#[derive(Debug)]
pub struct NodeShards<T> {
    view: NodeView,
    shards: Vec<(Shard<T>, Links)>,
}

impl<T> NodeShards<T> {
    /// The shards of one node: `shards[i]` is shard `i`, and there are as
    /// many as the node has.
    pub fn new(shards: Vec<Shard<T>>) -> Self {
        for (number, shard) in shards.iter().enumerate() {
            assert_eq!(shard.shard() as usize, number, "shards in order");
            assert_eq!(shard.config().node.shards as usize, shards.len());
        }
        Self {
            view: NodeView::new(shards.len() as u32),
            shards: shards
                .into_iter()
                .map(|shard| {
                    let links = Links::new(shard.config().hello());
                    (shard, links)
                })
                .collect(),
        }
    }

    /// Number of shards.
    pub fn len(&self) -> usize {
        self.shards.len()
    }

    /// `true` if there is no shard; never, for a node.
    pub fn is_empty(&self) -> bool {
        self.shards.is_empty()
    }

    /// What the shards know of each other.
    pub fn view(&self) -> &NodeView {
        &self.view
    }

    /// A shard.
    pub fn shard(&self, shard: u32) -> &Shard<T> {
        &self.shards[shard as usize].0
    }

    /// A shard, to tell it what happened.
    pub fn shard_mut(&mut self, shard: u32) -> &mut Shard<T> {
        &mut self.shards[shard as usize].0
    }

    /// The connections of a shard.
    pub fn links_mut(&mut self, shard: u32) -> &mut Links {
        &mut self.shards[shard as usize].1
    }

    /// The tick interval has passed, for every shard.
    pub fn tick(&mut self) {
        for (shard, _) in &mut self.shards {
            shard.tick(&self.view);
        }
    }

    /// Bytes arrived on a connection of a shard; see [`Links::received`].
    pub fn received(&mut self, shard: u32, connection: u64, bytes: &[u8]) -> Result<(), LinkError> {
        let (shard, links) = &mut self.shards[shard as usize];
        links.received(connection, bytes, shard)
    }

    /// Ends an iteration of a shard ([`Shard::finish`]) and says on which
    /// connections its frames go ([`Links::route`]).
    pub fn finish(&mut self, shard: u32, now_ms: u64, out: &mut Output<T>) -> Result<(), Fatal> {
        let (shard, links) = &mut self.shards[shard as usize];
        let result = shard.finish(now_ms, out);
        links.route(out);
        result
    }
}

#[cfg(test)]
mod tests;
