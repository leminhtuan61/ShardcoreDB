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
//! | The store's time should move without a write | [`advance_time`](Shard::advance_time) |
//! | The store cannot take more for now, or can again | [`hold_apply`](Shard::hold_apply), [`release_apply`](Shard::release_apply) |
//! | The tick interval has passed | [`tick`](Shard::tick) |
//! | A frame arrived from another node | [`frame`](Shard::frame), or bytes through [`Links`] |
//! | Bytes of the write-ahead log reached the file, or the disk | [`wal_written`](Shard::wal_written), [`wal_synced`](Shard::wal_synced) |
//! | A snapshot of the store is kept, or could not be made | [`snapshot_durable`](Shard::snapshot_durable), [`snapshot_failed`](Shard::snapshot_failed) |
//! | Bytes of a snapshot were read for another node, or left for it | [`snapshot_bytes`](Shard::snapshot_bytes), [`snapshot_sent`](Shard::snapshot_sent), [`snapshot_unread`](Shard::snapshot_unread) |
//! | The store was loaded from a snapshot that arrived, or could not be | [`snapshot_loaded`](Shard::snapshot_loaded), [`snapshot_load_failed`](Shard::snapshot_load_failed) |
//! | The connection to another node ended | [`peer_lost`](Shard::peer_lost) |
//! | A write or a sync of the write-ahead log failed | [`wal_failed`](Shard::wal_failed) |
//! | The members of the cluster are to change | [`change_members`](Shard::change_members), on shard 0 |
//!
//! Once per iteration of its loop, after it has reported everything that
//! happened, the owner calls [`finish`](Shard::finish), which fills an
//! [`Output`] with what follows from all of it together:
//!
//! * the bytes to append to the write-ahead log, as one piece, and whether
//!   the file has to be synced after them ([`Output::sync`],
//!   [`Output::must_sync`]): one write and at most one sync per iteration,
//!   however many operations and messages it took;
//! * the frames to send, one buffer per destination;
//! * the [steps](Do) to run against the shard's store, in this order:
//!   operations of committed entries, each with the ticket of the client
//!   that waits for its reply if there is one here, reads that may now
//!   run, and the moment to take a snapshot;
//! * the operations that will not run here, each with what to tell its
//!   client ([`Refusal`]);
//! * what to do about snapshots: the files of the log that can go, the
//!   bytes of a snapshot to read for another node, and the steps of
//!   replacing the store by a snapshot that arrives;
//! * whether more is to be applied than this iteration handed out
//!   ([`Output::more`]): the owner then does not wait before the next;
//! * whether the members of the group changed ([`Output::members_changed`])
//!   and which connections to close for it ([`Output::closes`]).
//!
//! # Operations
//!
//! A ticket is a value of the owner's choice that says where a reply goes.
//! The writes of one iteration become one log entry (more if they are
//! large; see [`ShardConfig::max_entry_bytes`]), stamped with the time
//! [`finish`](Shard::finish) is given, or with the latest time of an entry
//! this member has proposed, applied or holds in its log if that is later.
//! A leader holds every committed entry, so time does not go back along
//! the log, whoever leads. The reads of one iteration share one request
//! for a read index. Writes and reads complete as if they had been
//! executed one after another in the order they were handed in; see
//! [`crate::commit`].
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
//! # When the majority is gone
//!
//! A leader that a majority does not answer cannot commit a write or
//! confirm a read, and a member that has stopped leading learns what became
//! of the entries it proposed only from the leader after it. Neither may
//! take as long as the cluster needs to heal, so no operation waits here
//! for more than a bounded time. The protocol makes a leader that a
//! majority has not answered step down within two election timeouts. On top
//! of that the shard counts the ticks for which operations wait while it
//! does not lead in contact with a majority
//! ([`Group::in_contact`](crate::group::Group::in_contact)); after
//! [`NodeConfig::election_ticks`] of them it gives every waiting operation
//! up:
//!
//! * a read, and a write that was not proposed, as [`Refusal::TryAgain`] or
//!   [`Refusal::ReadOnly`]: nothing happened, and nothing will. A write that
//!   was handed in since the last [`Shard::finish`] is such a write, and
//!   that `finish` does not propose it;
//! * a write that is in the log as [`Refusal::Unknown`]. It may still be
//!   committed, by this member when the majority is back or by the next
//!   leader, so it is never reported as a failure; it is then applied like
//!   an entry of another member, with no reply to send.
//!
//! A member that loses leadership to another and hears from the new leader
//! within that time answers its writes as before: with their replies if
//! their entries were committed, with `TryAgain` if their places in the log
//! went to other entries.
//!
//! # Applying
//!
//! Committed entries are handed out from the log as they are applied, a
//! bounded number per iteration: [`finish`](Shard::finish) begins at most
//! [`ShardConfig::apply_entries`] entries and none once those it has begun
//! add up to [`ShardConfig::apply_bytes`]. A member that starts with a
//! long log, or was behind, therefore applies it over many iterations,
//! between which it answers the other members and its clients, and only
//! the entries of one iteration are copied out of the log. While entries
//! are left, [`Output::more`] is set.
//!
//! The owner can hold apply ([`Shard::hold_apply`]), for instance while a
//! snapshot it is writing has more changes waiting than it wants to keep.
//! Until [`Shard::release_apply`] no operation of an entry is handed out:
//! the store does not change. Everything else goes on: the member takes
//! and acknowledges entries, votes, answers heartbeats and, as the leader,
//! commits. Reads whose read index the store has reached are still handed
//! out; a read that waits for an entry, or behind a write, waits.
//!
//! Either way the leader may come to hold many entries that it has not
//! applied, with a client waiting for each write in them. Above
//! [`ShardConfig::max_backlog`] such entries ([`Shard::backlog`]) a write
//! is refused with [`Refusal::TryAgain`], and nothing is proposed for it.
//! Reads are taken as before. An owner that would rather make its clients
//! wait than refuse them stops reading requests while the backlog is near
//! that bound.
//!
//! # Time
//!
//! The store has a time: that of the last entry applied
//! ([`Shard::applied_time`]). It is the same on every member at the same
//! place of the log, so what depends on it and changes the store (keys
//! that expire) is done at that time and not at a clock's. A read on the
//! leader may see a later time, that of [`Shard::read_time`], which never
//! goes back and which no later entry is stamped before. On a shard
//! without writes the store's time stands still;
//! [`Shard::advance_time`] proposes an entry that holds nothing but the
//! time. Such an entry has no operation to hand out and takes no place
//! among the operations that clients wait for: it is applied with a
//! [`Do::Applied`] alone.
//!
//! # Members
//!
//! The shard keeps the [member table](crate::members) of its group: who
//! the members are, in which role and at which address, as of the last
//! entry applied ([`Shard::members`]). A change of the members is an entry
//! of the log that carries the table it makes. It has no operation for the
//! store and takes no place among the operations that clients wait for: it
//! is applied with a [`Do::Applied`] alone, and the member counts
//! majorities with the new members from that step on. A snapshot stands
//! for the table as of the entry it ends at ([`SnapshotMeta::members`]),
//! so a member that is opened from a snapshot, or is sent one, has the
//! table without the entries that made it.
//!
//! **One change of the cluster is one change in every group, and the
//! group of shard 0 is where it is recorded.** The owner hands a change to
//! the member that leads shard 0 ([`Shard::change_members`]). Nothing else
//! is handed in anywhere: at every tick, the member that leads another
//! shard compares its table with the one shard 0 has applied on its own
//! node ([`NodeView::publish_members`]) and, if the two are one change
//! apart, proposes that change in its group. This needs no memory of what
//! the owner asked for. A change that was cut short, with shard 0 changed
//! and other shards not, is finished by whichever members lead those
//! shards next, on whichever node; nothing is taken back. While it lasts,
//! a node can vote in one shard and be a learner in another, which costs
//! leadership of that shard and nothing else ([`crate::node`]).
//!
//! The owner takes the next change only when every shard of the node has
//! the table of shard 0, so a group is never asked to make up more than
//! one change. Tables that are further apart are not mended here: the
//! member proposes nothing and says so ([`Shard::members_diverged`]).
//!
//! **A node that joins** is opened with no members
//! ([`NodeConfig::members`] empty). It asks for no election, takes what a
//! leader sends, and has the table from the first change it applies, or
//! from the snapshot it is sent. Its connections take any node of its
//! cluster until then.
//!
//! **A node that was removed** may never apply the entry that removed it:
//! the others stop sending to it. The connections tell it
//! ([`Links`]): each side sends its table behind the handshake and again
//! after every change ([`FrameKind::Members`]), and a table that has been
//! through more changes than this member's, does not name this node, and
//! has held an id as high as this node's, means that the node was removed.
//! From then on the member asks for no election ([`Shard::removed`]); the
//! owner decides what becomes of the node. Believing such a frame can only
//! make a member stand back, never vote or acknowledge.
//!
//! A member that applied its own removal knows it from its log, and after
//! a restart from its log or from the snapshot it is opened with: it opens
//! and stands back all the same, because the other shards of its node may
//! still need the node. It answers the others as before, which a group of
//! two needs: the node that stays counts both until it has applied the
//! removal, and may not have heard that the removal is committed. Whether
//! a node that goes on with the group has it is what
//! [`Shard::removal_confirmed`] says, from the members the others send.
//!
//! # The write-ahead log
//!
//! The shard keeps its log in segment files, numbered in the order they
//! were begun, which the owner reads and writes. [`Shard::open`] takes
//! what the files hold and says what to do first ([`Start`]): cut off what
//! a crash left behind the last whole record, or write the header of a new
//! file, and sync. **Until the owner reports that sync, the shard does
//! nothing**: it takes no frame, no tick and no operation. After a crash
//! of the process alone the file may hold records that were written and
//! never synced, and a member that acknowledged them again from memory
//! would have promised what a power loss can still take.
//!
//! **Files that are damaged where they had been synced are not opened.**
//! A member that came back with less than it had acknowledged, entries or
//! a vote, would break what the group relies on, so [`Shard::open`] cuts
//! the log only where its bytes can be the tail of a write that was never
//! reported as synced, and refuses every other log that does not read
//! ([`OpenError`]). It tells the two apart by the sync marks in the files
//! ([`crate::wal`]): the bytes of an [`Output::wal`] begin with one
//! whenever everything handed out before, in that segment and in those
//! before it, was reported as synced ([`Shard::wal_synced`]) by the time
//! of that [`finish`](Shard::finish). The first bytes of a new segment
//! have none. So, for a log that does not read at some place:
//!
//! * a sync mark anywhere behind that place, in the same file or in a
//!   later one: the bytes there were synced. The log is refused
//!   ([`OpenError::Damaged`], with both places);
//! * no sync mark behind it: the bytes are part of what was handed out
//!   since the last sync mark, and the log ends before them; the rest of
//!   that file is cut off, and the files behind it are removed
//!   ([`Start::remove`]). This is the limit: damage in that last part of
//!   the log, the last sync mark included, is not told from an interrupted
//!   write even if the bytes had been synced, and the member comes back
//!   without the records from there on;
//! * a last file, behind another, that reads as far as it goes and holds
//!   neither a hard state nor a sync mark: the write that began it lost
//!   its end. The log ends before that file, and it is removed
//!   ([`Start::remove`]). A segment begins with all that is needed to
//!   read it without the segments before it, the owner relies on that
//!   when it removes the oldest file first, and the records that would be
//!   appended to such a beginning would not have it;
//! * a first file whose header does not read: refused, unless it is the
//!   only file, holds nothing behind the place of a header, and there is
//!   no snapshot to go on from. Records are written only after the header
//!   of the first file was synced, so the shard of such a file never
//!   acknowledged anything, and the log is begun anew;
//! * a log that reads and ends before the entry that its own hard state
//!   says is committed: refused ([`RecoverError::CommitBeyondLog`]).
//!
//! Nothing here repairs a log that was refused. The member stays down
//! until an operator has dealt with it; a member that is rebuilt from the
//! others is not something this crate does.
//!
//! From then on [`Output::wal`] is appended at [`Output::wal_offset`] of
//! the segment [`Output::wal_segment`], and the owner reports how far that
//! file is written and how far it is synced. Offsets are those of the
//! file. What the protocol may only say once its records are safe (an
//! acknowledgement, a vote) is held back until then and leaves with the
//! [`Output`] of the iteration in which the report arrived.
//!
//! By default safe means synced. With [`ShardConfig::sync_entries`] off,
//! entries count as safe when they are written, so that the owner can
//! sync them later, or never: writes are then acknowledged that a power
//! loss on enough members takes back, and a member that comes back
//! without entries it had acknowledged can leave the group unable to
//! agree. What keeps the protocol from electing two leaders in a term
//! is never left to that choice: a new term or vote, like the mark of a
//! snapshot and the beginning of a segment, is acted on only after its
//! sync, and [`Output::must_sync`] tells the owner to sync now.
//!
//! A new segment begins when the log is cut short behind a snapshot (see
//! below): [`Output::wal_segment`] is then one more than before and
//! [`Output::wal_offset`] is 0. The owner creates the file, empty, and
//! **syncs the segment before it, and the directory, before it reports the
//! new one as synced**: a report for a segment says that all segments
//! before it are whole.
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
//! The shard does not look into its store. A snapshot of the store is
//! bytes that the owner writes, keeps, reads and loads; the shard says
//! when, and what the snapshot stands for ([`SnapshotMeta`]): the entry it
//! ends at, the member table of the group as of that entry, and the time
//! of the last entry applied.
//!
//! * **Loading.** [`Shard::open`] takes the [`SnapshotMeta`] of the
//!   snapshot the store was loaded from. The applied index and time begin
//!   there, and the entries behind it are handed out to be applied.
//! * **Producing.** A snapshot is wanted when the segment of the log has
//!   grown to [`ShardConfig::snapshot_bytes`], or when the protocol needs
//!   one for a member that is too far behind for the log. The owner is
//!   told with a [`Do::Snapshot`] step, right behind a [`Do::Applied`]:
//!   at that point of the steps the store holds exactly what the snapshot
//!   has to. The owner writes it in its own time and reports
//!   [`snapshot_durable`](Shard::snapshot_durable) when no crash can take
//!   it any more. One snapshot is asked for at a time. Between two
//!   iterations [`Shard::applied_mark`] says whether the store is at the
//!   end of an entry, and of which, and [`Shard::begin_snapshot`] lets the
//!   owner take the snapshot there instead.
//! * **Truncating.** Only after that report: the log goes on in a new
//!   segment, which begins with the snapshot's mark, the entries behind it
//!   and the hard state, so that it does not need the segments before it.
//!   Those are named in [`Output::remove_segments`] once the new segment
//!   is synced. In memory the entries before the snapshot are dropped as
//!   well, except the last [`ShardConfig::keep_bytes`] of them, from which
//!   a member that is a little behind is still served.
//! * **Sending.** The message with which the protocol tells a member to go
//!   on from the snapshot is held back. [`Output::reads`] asks the owner
//!   for the snapshot's bytes, one piece of at most
//!   [`ShardConfig::snapshot_chunk_bytes`] at a time, and the shard sends
//!   them as frames: [`FrameKind::SnapshotBegin`], the chunks,
//!   [`FrameKind::SnapshotEnd`], then the message. The next piece is asked
//!   for when the owner says that the one before has left
//!   ([`snapshot_sent`](Shard::snapshot_sent)), so other frames travel in
//!   between. The protocol is told how it ended, also when the bytes could
//!   not be read or the connection ended in the middle
//!   ([`peer_lost`](Shard::peer_lost)), and then sends again. A snapshot
//!   that is on its way ([`Shard::snapshots_sending`]) has to stay
//!   readable when a later one is kept.
//! * **Installing.** A member that is sent a snapshot which its log does
//!   not reach gives its store up at the first frame: [`Output::loads`]
//!   tells the owner to drop the store, takes it through the chunks in
//!   order and waits for [`snapshot_loaded`](Shard::snapshot_loaded). Only
//!   then is the held message handed to the protocol. The log gets the
//!   snapshot's mark, in a new segment, the applied index and time are set
//!   to the snapshot's, and a write that waited here for an entry the
//!   snapshot covers is given up as [`Refusal::Unknown`].
//!
//!   From the first frame until then **the shard is empty**
//!   ([`Shard::empty`]): no step for the store is handed out, no operation
//!   is taken, and the member does not ask to be elected. While a snapshot
//!   that arrived in full is being loaded, entries that the leader sends
//!   are not answered and another snapshot is not begun: the answer could
//!   only make the leader send the snapshot again. An owner that stops
//!   taking frames for a while, to load what it has of the snapshot,
//!   says so at every tick ([`Shard::snapshot_waits`]): the member then
//!   answers for the heartbeats it does not see. If the frames do
//!   not arrive in order, the connection ends, the load fails or the
//!   protocol does not go on from the snapshot after all, the owner is
//!   told to drop what it loaded ([`Load::Abort`]) and the shard stays
//!   empty; it asks the leader for another snapshot until one is in.
//!
//!   What is on disk stays usable throughout. The owner keeps the snapshot
//!   it had until the new one is whole and synced; after a crash it loads
//!   the newest whole one, and [`Shard::open`] takes it with the log as it
//!   is: with the mark, or without it, as the log of a member that had the
//!   new snapshot and not yet the mark.

use std::collections::VecDeque;
use std::ops::Range;

use raft::eraftpb::MessageType;
use raft::protocompat::PbMessage;

use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::commit::{ClientError, CommitQueue, Step};
use crate::entry::{Entry, EntryError, EntryWriter, OpKind};
use crate::founding::{Mark, Record, Says, Stage};
use crate::group::{
    Began, Behind, Committed, ConfChange, ConfError, Diverged, Group, MAX_UNDER_WAY_BYTES, Message,
    Role, StepError,
};
use crate::log::{KIND_NORMAL, Members, RecoverError, ShardLog};
use crate::members::{Follow, MemberChange, MemberError, MemberTable, Standing};
use crate::node::{ANCHOR, NodeConfig, NodeView, ShardPolicy, ShardStatus};
use crate::peer::{
    Event, FRAME_OVERHEAD, Frame, FrameKind, FrameWriter, Hello, Inbound, InboundError,
    MAX_PAYLOAD_LEN, Mismatch, encode_frame,
};
use crate::wal::{
    HeaderError, Identity, RecordWriter, Replay, ReplayError, SegmentHeader, SegmentReport,
    SnapshotMark, Stop, holds_hard_state, holds_no_record, sync_mark_in,
};

/// The longest request [`Shard::write`] takes: a log entry with one such
/// request still fits into a frame, with room for what the protocol adds.
pub const MAX_REQUEST_LEN: usize = MAX_PAYLOAD_LEN - (64 << 10);

/// The most bytes of a snapshot that travel in one frame.
pub const MAX_SNAPSHOT_CHUNK_LEN: usize = 256 << 10;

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
    /// See [`GroupConfig::max_under_way_bytes`](crate::group::GroupConfig::max_under_way_bytes).
    pub max_under_way_bytes: u64,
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
    /// A snapshot of the store is asked for when the segment of the log
    /// that was begun after the last one has this many bytes.
    pub snapshot_bytes: u64,
    /// After a snapshot, this many bytes of the entries before its end
    /// stay in memory, for members that are a little behind.
    pub keep_bytes: u64,
    /// The most bytes of a snapshot that are read and sent at a time; at
    /// most [`MAX_SNAPSHOT_CHUNK_LEN`], and not 0.
    pub snapshot_chunk_bytes: usize,
    /// The most committed entries that one [`Shard::finish`] begins to
    /// hand out; at least 1. See [the module](self#applying).
    pub apply_entries: usize,
    /// One [`Shard::finish`] begins no further committed entry once the
    /// entries it has handed out have this many bytes. The first entry is
    /// handed out whatever its size.
    pub apply_bytes: usize,
    /// Writes are refused ([`Refusal::TryAgain`]) and
    /// [`Shard::advance_time`] does nothing while the log holds more than
    /// this many entries that are not applied here
    /// ([`Shard::backlog`]).
    pub max_backlog: u64,
    /// `true`: what the protocol says on the strength of entries it has
    /// written (an acknowledgement, the leader's own count towards a
    /// commit) waits until the owner reports them synced. `false`: it
    /// waits until they are reported written, and an acknowledged write
    /// can be lost if enough members lose power; a new term or vote, a
    /// snapshot's mark and a new segment wait for their sync all the same
    /// ([`Output::must_sync`]).
    pub sync_entries: bool,
    /// `Some`: the shard started on an empty data directory, as one of
    /// the members of a new group or to join one, and has not caught up
    /// since ([`Shard::catching_up`]). The owner keeps this over restarts
    /// until [`Shard::take_caught_up`] says that it has. See
    /// [`GroupConfig::began`](crate::group::GroupConfig::began).
    pub began: Option<Began>,
    /// `false`: the cluster of the node is not founded, or the node has not
    /// been told whose member it is ([`founding`](crate::founding)). The
    /// shard opens its log and does nothing more until the owner calls
    /// [`Shard::founded`]. Until then it has no members either: those of
    /// [`NodeConfig::members`] are what the node was started with, and
    /// whether the cluster began with them is not known.
    pub founded: bool,
}

impl ShardConfig {
    /// The settings of `shard` on a node, with cluster 0, no layout or
    /// snapshot format to compare, no memory limit, 1 MiB per message and
    /// per entry, operations taken only while the shard is served, a
    /// snapshot after 1 GiB of log, 64 MiB of entries kept before it,
    /// snapshots sent 256 KiB at a time, up to 1024 entries or 1 MiB
    /// applied per iteration, writes refused above 4096 entries that are
    /// not applied, entries synced before they are acknowledged, and a
    /// cluster that is founded.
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
            max_under_way_bytes: MAX_UNDER_WAY_BYTES,
            max_entry_bytes: 1 << 20,
            admit_leading: false,
            snapshot_bytes: 1 << 30,
            keep_bytes: 64 << 20,
            snapshot_chunk_bytes: MAX_SNAPSHOT_CHUNK_LEN,
            apply_entries: 1024,
            apply_bytes: 1 << 20,
            max_backlog: 4096,
            sync_entries: true,
            began: None,
            founded: true,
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

/// What a snapshot of a shard's store stands for, apart from the store's
/// contents.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnapshotMeta {
    /// The last entry whose effect the snapshot holds.
    pub mark: SnapshotMark,
    /// The members of the shard's group as of that entry.
    pub members: MemberTable,
    /// The time of the last entry applied that carried one, in
    /// milliseconds since the Unix epoch: the store's time.
    pub now_ms: u64,
}

/// Why a shard cannot be opened. None of these is what a crash or a power
/// loss leaves of files that were written as [`Start`] and [`Output`]
/// say: the files need an operator, and the member stays down until then.
#[derive(Debug)]
pub enum OpenError {
    /// The first file does not begin with the header of a segment, and is
    /// not a file that was begun and never synced: it holds something
    /// behind the place of a header, or it is not the only file, or the
    /// store was loaded from a snapshot. Its header was synced once and is
    /// damaged, or the file is not a log, or it is of another version of
    /// the format.
    Header(ReplayError),
    /// The log is damaged in a part that was synced.
    Damaged {
        /// The file that does not read: its place among those handed in,
        /// from 0.
        file: usize,
        /// Where it does not read; 0 for its header.
        offset: u64,
        /// The file with the sync mark that was written after those bytes
        /// were synced: the same file or a later one.
        synced_file: usize,
        /// Where that sync mark starts.
        synced: u64,
    },
    /// A file is the log of another shard, or the files are not the
    /// segments of one log in order.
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
            Self::Damaged {
                file,
                offset,
                synced_file,
                synced,
            } => write!(
                f,
                "the log is damaged at offset {offset} of file {file}: what is there does not \
                 read, and it was synced before the record at offset {synced} of file \
                 {synced_file} was written (files counted from 0 as they were given)"
            ),
            Self::Recover(error) => error.fmt(f),
            Self::Settings(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for OpenError {}

/// What the owner does with the shard's log files before anything else, in
/// this order: remove the files of `remove`, set the length of the file of
/// `segment` to `len` (creating it if there is none), write `write` at
/// that offset, sync the file and its directory entry, and report
/// [`Shard::wal_synced`] with `segment` and `end`. The snapshot that was
/// handed to [`Shard::open`] is synced before that report as well, and so
/// is every file that was handed in before the one of `segment` and is not
/// in `remove`: the report says that they are synced in full, the next
/// sync mark writes that into the log, and a file that the process went
/// down over may not be.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Start {
    /// The segment the log goes on in: the last one that was handed in and
    /// is part of the log, or 0 for a new log.
    pub segment: u64,
    /// The length up to which the file holds whole records: 0 for a new
    /// file.
    pub len: u64,
    /// The header of a new file. For a file that was read back, nothing,
    /// or the mark of the snapshot the store was loaded from if the log
    /// did not lead up to it.
    pub write: Vec<u8>,
    /// The length of the file after `write`.
    pub end: u64,
    /// Segments that were handed in and are not part of the log: files
    /// that were begun and never synced, a last file whose first write
    /// lost its end, and files from before a snapshot whose removal a
    /// crash interrupted.
    pub remove: Vec<u64>,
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
/// else. An operation of kind [`OpKind::Tick`] is not a step: it does
/// nothing to the store but move its time ([`Shard::applied_time`]).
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
    /// Take a snapshot of the store as it is at this step, to stand for
    /// what is given here. It need not be written before the next step;
    /// when it is kept, report [`Shard::snapshot_durable`], and if it
    /// cannot be, [`Shard::snapshot_failed`]. An owner that cannot begin a
    /// snapshot in the middle of the steps begins it after them, where
    /// [`Shard::begin_snapshot`] says what it then stands for.
    Snapshot(SnapshotMeta),
}

/// One step of replacing the shard's store by a snapshot that another node
/// sends. The steps of an [`Output`] are done in their order, behind its
/// [`Do`] steps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Load {
    /// Drop the store, and what an earlier load has left. A snapshot of
    /// `len` bytes follows that stands for `meta`.
    Begin {
        /// What the snapshot stands for.
        meta: SnapshotMeta,
        /// The length of the snapshot.
        len: u64,
    },
    /// The next bytes of the snapshot.
    Chunk(Vec<u8>),
    /// The snapshot is complete. When it is kept and the store holds its
    /// contents, report [`Shard::snapshot_loaded`]; if that cannot be,
    /// drop what was loaded and report [`Shard::snapshot_load_failed`].
    End,
    /// The snapshot will not be used: drop what was loaded of it. The
    /// store stays empty.
    Abort,
}

/// Bytes of a snapshot that the shard wants to send: those of the snapshot
/// that ends at `index`, from `offset`, at most `len` of them. The owner
/// answers with [`Shard::snapshot_bytes`], or with
/// [`Shard::snapshot_unread`] if it does not have them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotRead {
    /// The node the bytes are for.
    pub to: u64,
    /// The index the snapshot ends at.
    pub index: u64,
    /// Where in the snapshot.
    pub offset: u64,
    /// The most bytes to read.
    pub len: usize,
}

/// What a shard has to be done for it after one iteration; see the
/// [module](self).
#[derive(Debug)]
pub struct Output<T> {
    /// Bytes to append to the write-ahead log, at `wal_offset` of the file
    /// of `wal_segment`.
    pub wal: Vec<u8>,
    /// The segment `wal` goes to. One more than in the output before: a
    /// new file; see the [module](self).
    pub wal_segment: u64,
    /// Where `wal` goes: the length of the file before it.
    pub wal_offset: u64,
    /// `true` if `wal` holds what an owner that syncs everything syncs:
    /// entries, or what `must_sync` is about. Such an owner syncs the file
    /// once `wal` is written and reports [`Shard::wal_synced`]. Otherwise
    /// it is enough to report [`Shard::wal_written`].
    pub sync: bool,
    /// `true` if `wal` holds what the shard waits for the sync of under
    /// every setting: a new term or vote, the mark of a snapshot, or the
    /// beginning of a segment. Never without `sync`. An owner that runs
    /// with [`ShardConfig::sync_entries`] off looks at this flag in the
    /// place of `sync`: it syncs the file and reports
    /// [`Shard::wal_synced`] when it is set, and otherwise reports
    /// [`Shard::wal_written`] and syncs when it chooses to.
    pub must_sync: bool,
    /// Segments whose files can be removed: the log does not need them
    /// any more.
    pub remove_segments: Vec<u64>,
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
    /// What to do about a snapshot that arrives, in this order.
    pub loads: Vec<Load>,
    /// Bytes of a snapshot to read for another node.
    pub reads: Vec<SnapshotRead>,
    /// `true` if committed entries were left for the next
    /// [`Shard::finish`] because this one had handed out as many as one
    /// may ([`ShardConfig::apply_entries`], [`ShardConfig::apply_bytes`]):
    /// the owner calls `finish` again without waiting for anything to
    /// happen. Not set while the owner holds apply
    /// ([`Shard::hold_apply`]).
    pub more: bool,
    /// `true` if the members of the group ([`Shard::members`]) are not
    /// those of the output before: a change was applied, or the store was
    /// replaced by a snapshot with other members. The owner connects to
    /// the members it has no connection to.
    pub members_changed: bool,
    /// Connections to close once their bytes of `sends` have left: the
    /// node at the other end is not one this shard talks to any more. It
    /// was sent the members, from which it learns that. Filled by
    /// [`Links::route`], which has forgotten these connections.
    pub closes: Vec<u64>,
}

impl<T> Default for Output<T> {
    fn default() -> Self {
        Self {
            wal: Vec::new(),
            wal_segment: 0,
            wal_offset: 0,
            sync: false,
            must_sync: false,
            remove_segments: Vec::new(),
            frames: Vec::new(),
            sends: Vec::new(),
            entries: Vec::new(),
            steps: Vec::new(),
            rejected: Vec::new(),
            loads: Vec::new(),
            reads: Vec::new(),
            more: false,
            members_changed: false,
            closes: Vec::new(),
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
        self.wal_segment = 0;
        self.wal_offset = 0;
        self.sync = false;
        self.must_sync = false;
        self.remove_segments.clear();
        self.frames.clear();
        self.sends.clear();
        self.entries.clear();
        self.steps.clear();
        self.rejected.clear();
        self.loads.clear();
        self.reads.clear();
        self.more = false;
        self.members_changed = false;
        self.closes.clear();
    }

    /// `true` if there is nothing to do.
    pub fn is_empty(&self) -> bool {
        self.wal.is_empty()
            && !self.sync
            && self.remove_segments.is_empty()
            && self.frames.is_empty()
            && self.sends.is_empty()
            && self.steps.is_empty()
            && self.rejected.is_empty()
            && self.loads.is_empty()
            && self.reads.is_empty()
            && !self.more
            && !self.members_changed
            && self.closes.is_empty()
    }

    /// The bytes of an operation: the `bytes` of a [`Do::Write`] within
    /// its `entry`.
    pub fn bytes(&self, entry: usize, bytes: &Range<usize>) -> &[u8] {
        &self.entries[entry].data[bytes.clone()]
    }

    /// Where the file of `wal_segment` ends once `wal` is written: what to
    /// report with [`Shard::wal_written`] or [`Shard::wal_synced`].
    pub fn wal_end(&self) -> u64 {
        self.wal_offset + self.wal.len() as u64
    }
}

/// Why the shard must not be used any further.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fatal {
    /// A committed entry that this member cannot apply: its store would
    /// differ from those of the other members.
    Entry {
        /// The index of the entry.
        index: u64,
        /// Why its payload does not read.
        error: EntryError,
    },
    /// This member has lost entries that it had acknowledged; see
    /// [`Behind`]. From the frame that showed it on, the shard has taken
    /// nothing in and hands nothing out: no vote, no acknowledgement and no
    /// record for its log, also not for what arrived earlier in the same
    /// iteration.
    Behind(Behind),
    /// This member has committed another log than the leader of its group;
    /// see [`Diverged`]. Nothing of what arrived is handed out, as for
    /// [`Fatal::Behind`].
    Diverged(Diverged),
    /// This node started on an empty data directory to join the cluster,
    /// and a member of the cluster has it as a voter of this shard's
    /// group: the node was a member before and has lost what it held.
    /// Nothing of what arrived is handed out, as for [`Fatal::Behind`].
    Emptied {
        /// The number of changes the members that said so have been
        /// through.
        epoch: u64,
    },
    /// This member leads a term, and so does another: see *One leader per
    /// term* in [`group`](crate::group). Nothing of what arrived is handed
    /// out, as for [`Fatal::Behind`].
    Rival {
        /// The other leader.
        from: u64,
        /// The term both lead in.
        term: u64,
    },
    /// A committed change of the members does not fit those this member has,
    /// and does not name them either: they are not the members of the
    /// group.
    Unfit {
        /// The index of the entry.
        index: u64,
        /// The number of changes that the members this member has have been
        /// through.
        epoch: u64,
    },
    /// A committed change of the members that took effect in the group
    /// and does not carry the table it makes. This member would not know
    /// the addresses, the epoch or the highest id that the others have.
    Members {
        /// The index of the entry.
        index: u64,
    },
    /// An entry was proposed with more writes than tickets waited for a
    /// place in the log. The shard cannot tell any more which client
    /// waits for which write of the entry, so it answers nobody: a reply
    /// could be that of another client's write.
    Unpaired {
        /// The term and the index the entry was proposed at.
        term: u64,
        /// See `term`.
        index: u64,
        /// The writes of the entry.
        ops: usize,
        /// The tickets that waited for a place.
        waiting: usize,
    },
}

/// Why [`Shard::change_members`] did not take a change. Nothing was added
/// to the log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeError {
    /// The shard is not shard 0, where a change of the cluster begins.
    NotAnchor,
    /// The shard has not started, has stopped, or does not hold the
    /// contents of its store.
    NotRunning,
    /// The change does not fit the members.
    Members(MemberError),
    /// The group did not take it: this member does not lead, or an earlier
    /// change is not applied yet.
    Group(ConfError),
}

impl std::fmt::Display for ChangeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotAnchor => write!(f, "a change of the members begins in shard 0"),
            Self::NotRunning => write!(f, "the shard is not running"),
            Self::Members(error) => error.fmt(f),
            Self::Group(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for ChangeError {}

impl std::fmt::Display for Fatal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Entry { index, error } => write!(
                f,
                "the committed log entry {index} cannot be applied: {error}"
            ),
            Self::Behind(behind) => behind.fmt(f),
            Self::Diverged(diverged) => diverged.fmt(f),
            Self::Emptied { epoch } => write!(
                f,
                "a member of the cluster has this node as a voter of the shard's group (after \
                 {epoch} changes of its members), and the node was started to join with an \
                 empty data directory: this member has lost entries that it had acknowledged"
            ),
            Self::Rival { from, term } => StepError::Rival {
                from: *from,
                term: *term,
            }
            .fmt(f),
            Self::Unfit { index, epoch } => write!(
                f,
                "the committed log entry {index} changes the members of the group, and does not \
                 fit those this node has after {epoch} changes: they are not the members of the \
                 group"
            ),
            Self::Members { index } => write!(
                f,
                "the committed log entry {index} changes the members and does not say what \
                 they are afterwards"
            ),
            Self::Unpaired {
                term,
                index,
                ops,
                waiting,
            } => write!(
                f,
                "the log entry {index} of term {term} was proposed with {ops} writes while \
                 {waiting} waited for a place in the log: the shard does not know which \
                 client waits for which of them"
            ),
        }
    }
}

impl std::error::Error for Fatal {}

/// What a shard counts of what it did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Frames that were not a message of the protocol or a part of a
    /// snapshot for this shard.
    pub frames_refused: u64,
    /// Messages the protocol refused.
    pub messages_refused: u64,
    /// Messages that were not sent because they do not fit into a frame.
    pub messages_too_long: u64,
    /// Batches of reads that were asked for before this member served.
    pub early_reads: u64,
    /// Read index requests that the group reported as lost.
    pub reads_lost: u64,
    /// Operations of an entry that had to wait for a read queued before
    /// them.
    pub holds: u64,
    /// What the leadership policy did; see [`crate::node::Action`].
    pub policy_actions: u64,
    /// Snapshots of the store that were asked for.
    pub snapshots_asked: u64,
    /// Times the log was cut short behind a snapshot.
    pub compactions: u64,
    /// Snapshots sent to another member in full.
    pub snapshots_sent: u64,
    /// Snapshots whose sending ended before the end.
    pub sends_failed: u64,
    /// Snapshots another member began to send that were of no use here.
    pub snapshots_declined: u64,
    /// Times the store was given up for a snapshot that arrived.
    pub loads_begun: u64,
    /// Times the store was replaced by a snapshot.
    pub loads_done: u64,
    /// Times a snapshot that arrived was given up.
    pub loads_failed: u64,
    /// Iterations that left committed entries for the next one
    /// ([`Output::more`]).
    pub applies_cut: u64,
    /// Entries of nothing but the time that were proposed
    /// ([`Shard::advance_time`]).
    pub time_entries: u64,
    /// Writes that were refused because too much of the log is not
    /// applied ([`ShardConfig::max_backlog`]).
    pub writes_shed: u64,
    /// Changes of the members that were applied and took effect.
    pub changes_applied: u64,
    /// Committed entries that would change the members and changed
    /// nothing, because what they ask for was there already. One that does
    /// not fit in another way is [`Fatal::Unfit`].
    pub changes_ignored: u64,
    /// Changes this member proposed in its group to follow shard 0.
    pub changes_followed: u64,
    /// Times this member, leading its group, found its members more than
    /// one change away from those of shard 0
    /// ([`Shard::members_diverged`]).
    pub members_diverged: u64,
    /// Times this member was told that its node was removed
    /// ([`Shard::removed`]).
    pub removals_told: u64,
    /// Times another node said members of this group that are not this
    /// member's and have been through as many changes: the nodes did not
    /// begin with the same members. Nothing is done about it.
    pub members_differed: u64,
    /// As a leader: answers of a member that said its log ends before
    /// what it had acknowledged, and were dropped: they were late, or the
    /// member has lost its log ([`Short`](crate::group::Short)).
    pub short_answers: u64,
    /// As a leader: snapshots that waited for the member they were for to
    /// answer a heartbeat ([`Group::snapshots_held`]).
    pub snapshots_held: u64,
}

impl Stats {
    /// Adds the counts of `other`.
    pub fn add(&mut self, other: Stats) {
        self.frames_refused += other.frames_refused;
        self.messages_refused += other.messages_refused;
        self.messages_too_long += other.messages_too_long;
        self.early_reads += other.early_reads;
        self.reads_lost += other.reads_lost;
        self.holds += other.holds;
        self.policy_actions += other.policy_actions;
        self.snapshots_asked += other.snapshots_asked;
        self.compactions += other.compactions;
        self.snapshots_sent += other.snapshots_sent;
        self.sends_failed += other.sends_failed;
        self.snapshots_declined += other.snapshots_declined;
        self.loads_begun += other.loads_begun;
        self.loads_done += other.loads_done;
        self.loads_failed += other.loads_failed;
        self.applies_cut += other.applies_cut;
        self.time_entries += other.time_entries;
        self.writes_shed += other.writes_shed;
        self.changes_applied += other.changes_applied;
        self.changes_ignored += other.changes_ignored;
        self.changes_followed += other.changes_followed;
        self.members_diverged += other.members_diverged;
        self.removals_told += other.removals_told;
        self.members_differed += other.members_differed;
        self.short_answers += other.short_answers;
        self.snapshots_held += other.snapshots_held;
    }
}

/// A place in the write-ahead log: a segment and an offset of its file.
type Place = (u64, u64);

/// A ready whose records are on their way to the disk.
#[derive(Clone, Copy, Debug)]
struct Unpersisted {
    number: u64,
    /// Where its records end.
    end: Place,
    /// `true`: the log has to be synced up to `end`. `false`: written.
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

/// How far a snapshot that is being sent has got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sending {
    /// The next bytes are to be asked for.
    Wanted,
    /// The owner was asked for them.
    Reading,
    /// Frames with them wait for the owner to say that they left.
    Leaving,
    /// As `Leaving`, for the frames that end the snapshot.
    Ending,
}

/// A snapshot on its way to another member.
#[derive(Clone, Debug)]
struct Transfer {
    to: u64,
    meta: SnapshotMeta,
    /// The message that is held back until the snapshot has left.
    message: Message,
    /// The length of the snapshot, once the owner has said.
    len: u64,
    /// Bytes handed to frames.
    sent: u64,
    stage: Sending,
}

/// How far a snapshot that arrives has got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Loading {
    /// Chunks are still to come.
    Receiving,
    /// The owner has all of it and loads.
    Stored,
    /// The store holds it.
    Loaded,
}

/// A snapshot that arrives.
#[derive(Clone, Debug)]
struct Install {
    from: u64,
    meta: SnapshotMeta,
    len: u64,
    received: u64,
    stage: Loading,
    /// The message that waits for the store to hold the snapshot.
    held: Option<Box<Message>>,
    /// Ticks without a frame of it.
    idle: usize,
}

/// A frame of a snapshot, or the message that follows them.
#[derive(Clone, Debug)]
enum Incoming {
    Begin {
        from: u64,
        meta: SnapshotMeta,
        len: u64,
    },
    Chunk {
        from: u64,
        index: u64,
        offset: u64,
        bytes: Vec<u8>,
    },
    End {
        from: u64,
        index: u64,
        len: u64,
    },
    Message(Box<Message>),
}

fn put(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn take(bytes: &mut &[u8]) -> Option<u64> {
    let (value, rest) = bytes.split_first_chunk::<8>()?;
    *bytes = rest;
    Some(u64::from_le_bytes(*value))
}

impl Incoming {
    /// The payload of a [`FrameKind::SnapshotBegin`]: the sender, the
    /// index and the term the snapshot ends at, its time, its length (each
    /// 8 bytes, little-endian) and the member table
    /// ([`MemberTable::encode`]).
    fn encode_begin(from: u64, meta: &SnapshotMeta, len: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(64 + 32 * meta.members.members().len());
        for value in [from, meta.mark.index, meta.mark.term, meta.now_ms, len] {
            put(&mut out, value);
        }
        meta.members.encode(&mut out);
        out
    }

    /// The payload of a [`FrameKind::SnapshotChunk`]: the sender, the
    /// index the snapshot ends at, the offset of the bytes, the bytes.
    fn encode_chunk(from: u64, index: u64, offset: u64, bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(24 + bytes.len());
        for value in [from, index, offset] {
            put(&mut out, value);
        }
        out.extend_from_slice(bytes);
        out
    }

    /// The payload of a [`FrameKind::SnapshotEnd`]: the sender, the index
    /// the snapshot ends at, and its length.
    fn encode_end(from: u64, index: u64, len: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(24);
        for value in [from, index, len] {
            put(&mut out, value);
        }
        out
    }

    fn decode(kind: FrameKind, mut payload: &[u8]) -> Option<Self> {
        let bytes = &mut payload;
        let from = take(bytes)?;
        let index = take(bytes)?;
        match kind {
            FrameKind::SnapshotBegin => {
                let (term, now_ms, len) = (take(bytes)?, take(bytes)?, take(bytes)?);
                let members = MemberTable::decode(bytes)?;
                let meta = SnapshotMeta {
                    mark: SnapshotMark { index, term },
                    members,
                    now_ms,
                };
                Some(Self::Begin { from, meta, len })
            }
            FrameKind::SnapshotChunk => {
                let offset = take(bytes)?;
                let bytes = bytes.to_vec();
                Some(Self::Chunk {
                    from,
                    index,
                    offset,
                    bytes,
                })
            }
            FrameKind::SnapshotEnd => {
                let len = take(bytes)?;
                bytes.is_empty().then_some(Self::End { from, index, len })
            }
            _ => None,
        }
    }
}

/// One replicated shard on one node; see the [module](self).
///
/// `T` is the ticket of an operation.
pub struct Shard<T> {
    config: ShardConfig,
    group: Group,
    policy: ShardPolicy,

    wal: RecordWriter,
    /// The segment that is written to, and the segments before it whose
    /// files are still there, oldest first.
    segment: u64,
    segments: Vec<u64>,
    /// The checksum of the header of the segment that is written to: what
    /// its sync marks are seeded with.
    seed: u64,
    /// Bytes of the segment's file that were handed out to be written, or
    /// were there at the start.
    wal_len: u64,
    written: Place,
    synced: Place,
    /// The shard does nothing until the log is synced up to here.
    start: Place,
    started: bool,
    unpersisted: VecDeque<Unpersisted>,
    /// The number of the last ready that had something for the disk or
    /// for the protocol to be told about.
    last_ready: u64,
    /// Segments that can go once the log is synced up to a place.
    removals: VecDeque<(Place, Vec<u64>)>,

    queue: CommitQueue<T>,
    /// The entry that the writes of this iteration go into, and how many
    /// it has; the entries before it that are full.
    entry: Vec<u8>,
    entry_ops: usize,
    /// The length of the last entry that was filled: what the next one is
    /// given room for at once, in place of growing as the writes come.
    entry_room: usize,
    full: Vec<(Vec<u8>, usize)>,
    refused: Vec<(T, Refusal)>,
    /// The last entry that may be applied: it is committed and in the
    /// log. The next one to apply is the one behind `applied`.
    commit_to: u64,
    applying: Option<Applying>,
    /// The owner holds apply.
    apply_held: bool,
    /// Entries that this iteration may still begin, and the bytes of
    /// those it has begun.
    apply_left: usize,
    apply_bytes: usize,
    /// The owner asked for an entry of nothing but the time.
    time_wanted: bool,
    /// The term and the index of the last such entry proposed.
    time_entry: (u64, u64),
    /// The term this member leads and takes operations in.
    leading: Option<u64>,
    /// Ticks for which operations have waited here while this member did
    /// not lead in contact with a majority.
    adrift: usize,
    /// The latest time of an entry that was proposed or applied here, or
    /// was in the log when this member began to propose in `stamp_term`.
    last_stamp: u64,
    stamp_term: u64,
    /// The latest time a read was given ([`Shard::read_time`]).
    last_read: u64,
    /// The last entry applied in full, and the time of the last one that
    /// carried a time.
    applied: SnapshotMark,
    applied_stamp: u64,

    /// The latest snapshot of the store that is kept.
    durable: Option<SnapshotMeta>,
    /// The snapshot the owner was asked to take.
    taking: Option<SnapshotMeta>,
    /// A snapshot that is kept and that the log is still to be cut short
    /// behind.
    compact: Option<SnapshotMeta>,
    /// The index at or above which the protocol wants a snapshot; 0 if it
    /// wants none.
    want: u64,
    /// The store does not hold the contents the log goes on from.
    empty: bool,
    install: Option<Install>,
    /// The snapshot whose message the protocol took and whose mark the
    /// next ready writes.
    installing: Option<SnapshotMeta>,
    inbox: Vec<Incoming>,
    loads: Vec<Load>,
    transfers: Vec<Transfer>,
    /// Frames of snapshots that leave with the next output.
    outbox: Vec<(u64, Vec<u8>)>,

    /// The members of the group as of the last entry applied, and how
    /// often they were set: what a connection compares to know whether it
    /// has sent them.
    table: MemberTable,
    table_version: u64,
    /// The members were set since the last output.
    table_changed: bool,
    /// As shard 0: the members were set since they were published to the
    /// other shards of the node.
    unpublished: bool,
    /// This node was removed from the group.
    removed: bool,
    /// The members another node said, if that is how this node found out
    /// that it was removed.
    removed_by: Option<MemberTable>,
    /// A node whose members are as late as this member's, and do not
    /// name this node, has said them: the removal is known where the
    /// group goes on.
    removal_seen: bool,
    /// As the leader: the members are more than one change away from
    /// those of shard 0.
    diverged: bool,

    /// The cluster is not founded: [`ShardConfig::founded`].
    held: bool,
    failed: Option<Fatal>,
    /// The owner reported that the log file failed.
    stopped: bool,
    stats: Stats,
}

impl<T> Shard<T> {
    /// Opens the shard of `config`.
    ///
    /// `base` is what the snapshot stands for that the shard's store was
    /// loaded from; `None` if there was none and the store is empty. That
    /// snapshot has to be kept, synced, before the sync of the returned
    /// [`Start`] is reported: the log goes on from it.
    /// `segments` is what the files of the shard's log hold, all of them,
    /// in the order of their numbers; none if there is no file. `logger`
    /// gets what the protocol has to say.
    ///
    /// Returns the shard and what to do with the files before the shard
    /// does anything; see [`Start`]. Files that are damaged where they had
    /// been synced are refused; see the
    /// [module](self#the-write-ahead-log).
    pub fn open(
        config: ShardConfig,
        base: Option<&SnapshotMeta>,
        segments: &[&[u8]],
        logger: &slog::Logger,
    ) -> Result<(Self, Start), OpenError> {
        assert!(
            (1..=MAX_SNAPSHOT_CHUNK_LEN).contains(&config.snapshot_chunk_bytes),
            "a chunk of a snapshot has 1 to {MAX_SNAPSHOT_CHUNK_LEN} bytes"
        );
        assert!(config.apply_entries > 0, "an iteration applies an entry");
        // The members as of the entry the store was loaded at: those of
        // the snapshot, or those the group began with.
        let table = match base {
            Some(base) => base.members.clone(),
            None if config.founded => config.node.members.clone(),
            None => MemberTable::default(),
        };
        // A snapshot of a group that this node was removed from: the
        // member opens and stands back, as one that applies the entry
        // from its log does. The other shards of its node may not have
        // made the removal yet and need the node until they have. A node
        // that joins and has not been added yet is not named either; its
        // id is above every id the members have held.
        let removed = table.standing(config.node.id) == Standing::Removed;
        let durable = base.filter(|base| base.mark.index > 0).cloned();
        let mark = base.map_or(SnapshotMark::default(), |base| base.mark);
        let now_ms = base.map_or(0, |base| base.now_ms);
        let identity = config.identity();

        // The first sync mark in the files from `from` on: it was written
        // when everything before it, in its file and in the files before,
        // had been reported as synced. What does not read before it is
        // damage, and not what a crash left of a write.
        let synced_from = |from: usize| {
            let files = segments.iter().enumerate().skip(from);
            files
                .filter_map(|(at, bytes)| Some((at, sync_mark_in(bytes)?)))
                .next()
        };
        let damaged = |file: usize, offset: usize, (synced_file, synced): (usize, usize)| {
            OpenError::Damaged {
                file,
                offset: offset as u64,
                synced_file,
                synced: synced as u64,
            }
        };
        // A single file whose header does not read and that holds nothing
        // else, with no snapshot to go on from, was begun and never
        // synced: the header of the first file of a log is synced before
        // anything is written behind it. The log is begun anew.
        let unbegun = |bytes: &[u8]| {
            matches!(
                SegmentHeader::decode(bytes),
                Err(HeaderError::Truncated | HeaderError::BadMagic | HeaderError::BadChecksum)
            ) && holds_no_record(bytes)
        };
        let segments: &[&[u8]] = match segments {
            [only] if mark.index == 0 && unbegun(only) => &[],
            segments => segments,
        };
        // A file that follows `previous` in the log and has lost the end
        // of its beginning to a crash: no hard state, and no sync mark,
        // which would say that the beginning had been synced.
        let cut_short = |bytes: &[u8], previous: &SegmentReport| {
            let follows = |(header, _): (SegmentHeader, u64)| {
                header.identity == identity && header.sequence == previous.header.sequence + 1
            };
            SegmentHeader::decode(bytes).is_ok_and(follows)
                && !holds_hard_state(bytes)
                && sync_mark_in(bytes).is_none()
        };

        let mut replay = Replay::new(identity);
        let mut last = None;
        let mut before = Vec::new();
        let mut remove = Vec::new();
        for (at, bytes) in segments.iter().enumerate() {
            // The last file, behind another, without the end of what a
            // segment begins with and without a sync mark: it was begun
            // behind a snapshot and never synced. What it holds of its
            // beginning the files before it hold as well, and those are
            // removed only when it is synced. The log ends before it. A
            // log that went on in it would have a segment that needs the
            // one before, and the owner removes the older one first.
            if let Some(previous) = &last
                && at + 1 == segments.len()
                && cut_short(bytes, previous)
            {
                remove.push(previous.header.sequence + 1);
                break;
            }
            let mut read = replay.segment(bytes);
            // Segments are missing before this one: it is behind a
            // snapshot, where a segment begins with all that the log
            // needs, and the files before it were being removed when
            // the member went down. Of those some are left.
            if let Err(ReplayError::Sequence { expected, found }) = read
                && found > expected
            {
                remove.append(&mut before);
                let previous: SegmentReport = last.take().expect("not the first");
                remove.push(previous.header.sequence);
                replay = Replay::new(identity);
                read = replay.segment(bytes);
            }
            let report = match read {
                Ok(report) => {
                    // An end that is not clean is the end of the log,
                    // unless a later file says that this one was synced.
                    if matches!(report.stop, Stop::Invalid(_))
                        && let Some(synced) = synced_from(at + 1)
                    {
                        return Err(damaged(at, report.valid_len, synced));
                    }
                    report
                }
                Err(ReplayError::Damaged { offset, synced }) => {
                    return Err(damaged(at, offset, (at, synced)));
                }
                Err(error @ ReplayError::Header(_)) => {
                    if let Some(synced) = synced_from(at) {
                        return Err(damaged(at, 0, synced));
                    }
                    if at == 0 {
                        return Err(OpenError::Header(error));
                    }
                    // A file behind the first that does not begin with a
                    // header, and no sync mark in it or behind it: it was
                    // begun and never synced. Nothing was done about what
                    // it holds, and the log ends before it.
                    let previous: &SegmentReport = last.as_ref().expect("not the first");
                    let next = previous.header.sequence + 1;
                    remove.extend((next..).take(segments.len() - at));
                    break;
                }
                // A file behind one that ends in what a crash left of a
                // write (no later file holds a sync mark, or the file
                // before would have been refused) was begun and never
                // synced: a file is synced before anything is said about
                // the next one. The log ends before it.
                Err(ReplayError::DamagedBefore) => {
                    let previous: &SegmentReport = last.as_ref().expect("not the first");
                    let next = previous.header.sequence + 1;
                    remove.extend((next..).take(segments.len() - at));
                    break;
                }
                Err(error) => return Err(OpenError::Replay(error)),
            };
            if let Some(previous) = last.replace(report) {
                before.push(previous.header.sequence);
            }
        }
        let state = replay.state();
        let (mut wal, seed, segment, mut start) = match last {
            Some(report) => {
                // A log without entries says where it begins only in its
                // header.
                let first = report.header.first_index;
                if state.is_empty() && state.snapshot().is_none() && first > mark.index + 1 {
                    return Err(OpenError::Recover(RecoverError::Gap {
                        expected: mark.index + 1,
                        found: first,
                    }));
                }
                // What follows the last whole record is what a crash left
                // of a write.
                let len = report.valid_len as u64;
                let segment = report.header.sequence;
                let start = Start {
                    segment,
                    len,
                    write: Vec::new(),
                    end: len,
                    remove,
                };
                (RecordWriter::new(report.chain), report.seed, segment, start)
            }
            None => {
                let header = SegmentHeader {
                    identity,
                    sequence: 0,
                    first_index: mark.index + 1,
                };
                let mut write = Vec::new();
                let seed = header.encode(&mut write);
                let end = write.len() as u64;
                let start = Start {
                    segment: 0,
                    len: 0,
                    write,
                    end,
                    remove,
                };
                (RecordWriter::new(seed), seed, 0, start)
            }
        };
        let log = ShardLog::recover_with(table.ids(), state, mark).map_err(OpenError::Recover)?;
        // A snapshot that the entries of the files do not lead up to was
        // kept when the member went down, before the log said so. The log
        // goes on behind the snapshot, and says so now.
        let next = state
            .last_index()
            .or(state.snapshot().map(|mark| mark.index))
            .map(|last| last + 1);
        if log.last_index() == mark.index && next.is_some_and(|next| next != mark.index + 1) {
            wal.snapshot(&mut start.write, mark);
            start.end = start.len + start.write.len() as u64;
        }
        let mut group_config = config.node.group(config.shard);
        group_config.max_message_bytes = config.max_message_bytes;
        group_config.max_under_way_bytes = config.max_under_way_bytes;
        group_config.applied = mark.index;
        // Entries are taken from the log as they are applied.
        group_config.committed_in_ready = false;
        group_config.began = config.began;
        let group = Group::new(&group_config, log, logger).map_err(OpenError::Settings)?;
        let held = !config.founded;
        let shard = Self {
            policy: ShardPolicy::new(&config.node, config.shard),
            config,
            group,
            wal,
            segment,
            segments: before,
            seed,
            wal_len: start.end,
            written: (0, 0),
            synced: (0, 0),
            start: (segment, start.end),
            started: false,
            unpersisted: VecDeque::new(),
            last_ready: 0,
            removals: VecDeque::new(),
            queue: CommitQueue::new(mark.index),
            entry: Vec::new(),
            entry_ops: 0,
            entry_room: 0,
            full: Vec::new(),
            refused: Vec::new(),
            commit_to: mark.index,
            applying: None,
            apply_held: false,
            apply_left: 0,
            apply_bytes: 0,
            time_wanted: false,
            time_entry: (0, 0),
            leading: None,
            adrift: 0,
            last_stamp: now_ms,
            stamp_term: 0,
            last_read: 0,
            applied: mark,
            applied_stamp: now_ms,
            durable,
            taking: None,
            compact: None,
            want: 0,
            empty: false,
            install: None,
            installing: None,
            inbox: Vec::new(),
            loads: Vec::new(),
            transfers: Vec::new(),
            outbox: Vec::new(),
            table,
            table_version: 1,
            table_changed: false,
            unpublished: true,
            removed,
            removed_by: None,
            removal_seen: false,
            diverged: false,
            held,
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

    /// The members of the shard's group as of the last entry applied:
    /// those of the snapshot the store was loaded from, and the changes
    /// applied since. Empty on a node that joins and has not been told.
    pub fn members(&self) -> &MemberTable {
        &self.table
    }

    /// A number that is another one whenever [`members`](Self::members)
    /// were set, also to what they were; never 0.
    pub fn members_version(&self) -> u64 {
        self.table_version
    }

    /// `true` once this node is known to have been removed from the
    /// shard's group: the member applied the entry that removed it, or
    /// another node's members said so (see [the module](self#members)).
    /// The member asks for no election any more. Not kept over a restart;
    /// it is found out again: from the snapshot or the log if the member
    /// had applied the removal, and else from the other nodes.
    pub fn removed(&self) -> bool {
        self.removed
    }

    /// `true` once the removal of this node is known to a node that goes
    /// on with the group: another node has said members that are as late
    /// as this member's, or later, and do not name this node. A member
    /// that was told of its removal has that from the start. One that
    /// applied the removal itself may be the only one that knows it is
    /// committed: of two voters, the one that stays cannot elect itself
    /// until it has heard so, and needs this node until then. An owner
    /// that ends a removed node waits for this.
    pub fn removal_confirmed(&self) -> bool {
        self.removed && (self.removed_by.is_some() || self.removal_seen)
    }

    /// The members of the group as another node said them, if that is
    /// how this node found out that it was removed: they are later than
    /// [`members`](Self::members), which this member cannot bring forward
    /// any more, and do not name this node.
    pub fn removed_by(&self) -> Option<&MemberTable> {
        self.removed_by.as_ref()
    }

    /// `true` while this member leads its group and finds the group's
    /// members more than one change away from those shard 0 has applied
    /// on this node. It proposes nothing then: no one change mends it.
    pub fn members_diverged(&self) -> bool {
        self.diverged
    }

    /// Proposes a change of the members of the cluster, on shard 0, whose
    /// group is where such a change begins: the other shards of every node
    /// follow once this group has applied it (see
    /// [the module](self#members)). Returns the index the entry will have
    /// if it is committed; the change has taken effect in this group when
    /// [`members`](Self::members) are one epoch on, and in the cluster
    /// when every shard has them.
    ///
    /// Only the member that leads takes a change, and only one at a time
    /// ([`Group::propose_conf`]). Whether the cluster can afford the
    /// change (a removal that leaves too few voters that answer, a
    /// promotion of a learner that is far behind) is for the owner to
    /// decide before it asks; so is not to ask while a shard of the node
    /// has not caught up with the change before.
    pub fn change_members(&mut self, change: &MemberChange) -> Result<u64, ChangeError> {
        if self.config.shard != ANCHOR {
            return Err(ChangeError::NotAnchor);
        }
        self.propose_change(change)
    }

    /// As the leader, asks the voter `to` to take the leadership of the
    /// shard's group over, as the policy does when it brings the leaders
    /// of the shards to one node. For the owner that is asked to remove
    /// the node that leads: a leader does not propose its own removal.
    /// `false`, and nothing done, if this member does not lead or `to` is
    /// not another member that votes.
    pub fn hand_over(&mut self, to: u64) -> bool {
        let running = self.started && !self.stopped && self.failed.is_none() && !self.empty;
        let leads = self.group.role() == Role::Leader;
        if !running || !leads || to == self.config.node.id || !self.table.is_voter(to) {
            return false;
        }
        self.group.transfer_leader(to);
        true
    }

    /// As the leader, asks the members of the shard's group to answer now;
    /// see [`Group::ask_members`]. For an owner that is about to decide by who is
    /// there, and wants answers that are newer than its question.
    pub fn ask_members(&mut self) {
        if self.started && !self.stopped && self.failed.is_none() && !self.empty {
            self.group.ask_members();
        }
    }

    /// Proposes `change` in the group, with the table it makes.
    fn propose_change(&mut self, change: &MemberChange) -> Result<u64, ChangeError> {
        if !self.started || self.stopped || self.failed.is_some() || self.empty {
            return Err(ChangeError::NotRunning);
        }
        let next = self.table.change(change).map_err(ChangeError::Members)?;
        let change = ConfChange {
            step: change.step(),
            id: change.id(),
            context: next.to_bytes(),
        };
        self.group.propose_conf(&change).map_err(ChangeError::Group)
    }

    /// Sets the members of the group.
    fn set_members(&mut self, table: MemberTable) {
        if table.standing(self.config.node.id) == Standing::Removed {
            self.removed = true;
        }
        self.table = table;
        self.table_version += 1;
        self.table_changed = true;
        self.unpublished = true;
    }

    /// Another node's members of this group arrived.
    fn told_members(&mut self, theirs: &MemberTable) {
        // A node that joins holds nothing and is nobody's voter. One that
        // has taken something in may have been promoted since.
        let joins = self.group.catching_up() == Some(Began::Join)
            && self.table.is_empty()
            && self.group.log().last_index() == 0;
        if joins && theirs.is_voter(self.config.node.id) {
            self.failed.get_or_insert(Fatal::Emptied {
                epoch: theirs.epoch(),
            });
            return;
        }
        let later = theirs.epoch() > self.table.epoch();
        let removed = theirs.standing(self.config.node.id) == Standing::Removed;
        if later && removed && !self.removed {
            self.removed = true;
            self.removed_by = Some(theirs.clone());
            self.stats.removals_told += 1;
        }
        // The node that says so has applied the removal, or a later
        // change of a group that this node is not in.
        if removed && theirs.epoch() >= self.table.epoch() {
            self.removal_seen = true;
        }
        // The same number of changes, and other members: the nodes were
        // not started with the same list. A node that has no members yet
        // has nothing to compare.
        let both = !theirs.is_empty() && !self.table.is_empty();
        if both && theirs.epoch() == self.table.epoch() && *theirs != self.table {
            self.stats.members_differed += 1;
        }
    }

    /// As the leader of a shard other than shard 0, proposes the change
    /// that brings the group's members to those shard 0 has applied on
    /// this node, if one change does.
    fn follow_anchor(&mut self, about_to: &mut dyn FnMut(&MemberChange)) {
        if self.config.shard == ANCHOR {
            return;
        }
        if self.group.role() != Role::Leader {
            self.diverged = false;
            return;
        }
        // A leader that has not applied what it held when it was elected,
        // or the change before, has members that are behind its own log.
        // The group would take no change from it, and what it would
        // propose could be in its log already.
        if self.group.conf_pending() {
            return;
        }
        let Some(anchor) = self.policy.anchor_members() else {
            return;
        };
        match self.table.follow(anchor) {
            Follow::Nothing => self.diverged = false,
            Follow::Change(change) => {
                self.diverged = false;
                // Not taken while the change before is not applied, or
                // before this member has applied an entry of its term:
                // the next tick asks again.
                about_to(&change);
                if self.propose_change(&change).is_ok() {
                    self.stats.changes_followed += 1;
                }
            }
            Follow::Diverged => {
                self.stats.members_diverged += u64::from(!self.diverged);
                self.diverged = true;
            }
        }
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

    /// The last entry whose effect the store holds, and the time of the
    /// last entry applied that carried one.
    pub fn applied(&self) -> (SnapshotMark, u64) {
        (self.applied, self.applied_stamp)
    }

    /// The time of the store, in milliseconds since the Unix epoch: that
    /// of the last entry handed out to be applied that carried one, or of
    /// the snapshot the store was loaded from. It is the same on every
    /// member after the same entry, and it is the time at which the owner
    /// lets keys expire and runs whatever else depends on the store's
    /// time, between the steps of two entries or after all of them.
    pub fn applied_time(&self) -> u64 {
        self.applied_stamp
    }

    /// The time a read sees that the owner runs now on this member as
    /// the leader, in milliseconds since the Unix epoch, where `now_ms` is
    /// this node's clock: not before the store's time, not before the
    /// time of an entry this member has proposed, and not before the time
    /// an earlier read was given. Entries proposed from here on carry
    /// this time or a later one, so that a write does not see a key that
    /// a read before it saw expired.
    pub fn read_time(&mut self, now_ms: u64) -> u64 {
        let time = now_ms
            .max(self.last_stamp)
            .max(self.last_read)
            .max(self.applied_stamp);
        self.last_read = time;
        time
    }

    /// Number of entries of the log that are not applied here in full,
    /// committed or not. See [`ShardConfig::max_backlog`].
    pub fn backlog(&self) -> u64 {
        self.group
            .log()
            .last_index()
            .saturating_sub(self.applied.index)
    }

    /// Holds apply: from the next [`finish`](Self::finish) on, no
    /// operation of a committed entry is handed out, also not the rest of
    /// an entry that is applied in part, until
    /// [`release_apply`](Self::release_apply). See
    /// [the module](self#applying).
    pub fn hold_apply(&mut self) {
        self.apply_held = true;
    }

    /// Ends [`hold_apply`](Self::hold_apply). What waited is handed out
    /// from the next [`finish`](Self::finish) on, which the owner calls
    /// without waiting for anything else to happen.
    pub fn release_apply(&mut self) {
        self.apply_held = false;
    }

    /// `true` while the owner holds apply.
    pub fn apply_held(&self) -> bool {
        self.apply_held
    }

    /// The entry that the store is exactly at, once the steps of the last
    /// [`Output`] are run: its effect is in the store in full, and nothing
    /// of the entry behind it. `None` while an entry is applied in part
    /// (its remaining steps come with a later iteration), while the shard
    /// is [empty](Self::empty), and before it has started.
    pub fn applied_mark(&self) -> Option<SnapshotMark> {
        let whole = self.started && !self.stopped && !self.empty && self.applying.is_none();
        whole.then_some(self.applied)
    }

    /// The owner begins a snapshot of the store between two iterations,
    /// with the steps of the last [`Output`] run: of its own accord, or
    /// because it could not take the one a [`Do::Snapshot`] asked for at
    /// that step. Returns what the snapshot stands for, which is reported
    /// with [`snapshot_durable`](Self::snapshot_durable) or
    /// [`snapshot_failed`](Self::snapshot_failed) like one that was asked
    /// for, and which takes the place of one that was asked for and not
    /// reported. `None` if the store is not at the end of an entry (see
    /// [`applied_mark`](Self::applied_mark)) or holds nothing that the
    /// latest snapshot does not: there is no snapshot to take now. `None`
    /// too while the shard is [without members](Self::without_members).
    pub fn begin_snapshot(&mut self) -> Option<SnapshotMeta> {
        let mark = self.applied_mark()?;
        if self.without_members() {
            return None;
        }
        let have = self
            .durable
            .as_ref()
            .map_or(0, |durable| durable.mark.index);
        if mark.index <= have || self.compact.is_some() {
            return None;
        }
        let meta = SnapshotMeta {
            mark,
            members: self.table.clone(),
            now_ms: self.applied_stamp,
        };
        self.taking = Some(meta.clone());
        Some(meta)
    }

    /// `true` while the shard has applied entries of its log and none that
    /// says who the members of the group are: on a node that joins, or that
    /// came back without its disk, until it gets there. A snapshot names
    /// the members as of the entry it ends at, so there is none to take:
    /// however long the log is, the shard asks for none before it has
    /// applied the entry with the members, and then at once.
    pub fn without_members(&self) -> bool {
        self.table.is_empty() && self.applied.index > 0
    }

    /// What the latest snapshot of the store that is kept stands for.
    pub fn snapshot(&self) -> Option<&SnapshotMeta> {
        self.durable.as_ref()
    }

    /// `true` while the store does not hold the contents the log goes on
    /// from: from the first frame of a snapshot that arrives until one is
    /// loaded and the protocol has taken it. See the [module](self).
    pub fn empty(&self) -> bool {
        self.empty
    }

    /// `true` while a snapshot is arriving or being loaded.
    pub fn loading(&self) -> bool {
        self.install.is_some() || self.installing.is_some()
    }

    /// Number of snapshots that are on their way to other members.
    pub fn sending(&self) -> usize {
        self.transfers.len()
    }

    /// The indexes at which the snapshots end that are on their way to
    /// other members. The owner keeps these readable, also when a later
    /// snapshot is kept; a snapshot that it cannot read any more is
    /// reported with [`snapshot_unread`](Self::snapshot_unread).
    pub fn snapshots_sending(&self) -> Vec<u64> {
        self.transfers
            .iter()
            .map(|transfer| transfer.meta.mark.index)
            .collect()
    }

    /// The segment of the log that is written to.
    pub fn segment(&self) -> u64 {
        self.segment
    }

    /// What the shard counted.
    pub fn stats(&self) -> Stats {
        let mut stats = self.stats;
        stats.snapshots_held = self.group.snapshots_held();
        stats
    }

    /// `Some` while the shard has not caught up since it started on an
    /// empty data directory ([`ShardConfig::began`]): it grants no vote
    /// and asks for none.
    pub fn catching_up(&self) -> Option<Began> {
        self.group.catching_up()
    }

    /// `true` once, when the shard has caught up and the records that
    /// show it are on the disk. The owner records, durably, that the shard
    /// need not be started with [`ShardConfig::began`] again, and then
    /// calls [`caught_up_recorded`](Self::caught_up_recorded). It need not
    /// wait for that: until then the shard goes on, and only its vote
    /// waits.
    pub fn take_caught_up(&mut self) -> bool {
        self.group.take_caught_up()
    }

    /// The owner has recorded that the shard has caught up; see
    /// [`take_caught_up`](Self::take_caught_up). The shard votes from
    /// here on.
    pub fn caught_up_recorded(&mut self) {
        self.group.recorded();
    }

    /// The cluster is founded, or the node was told whose member it is,
    /// and the disk says so: the shard begins. `began` is what
    /// [`ShardConfig::began`] would be from now on: `None` for a node that
    /// founded the cluster, which is an ordinary member. Nothing happens if
    /// the shard has begun.
    ///
    /// With `named` the cluster began with the members the shard was
    /// configured with ([`NodeConfig::members`]): they are those of the
    /// group before its first entry. Without, the node does not know who
    /// they were ([`Founding::unsure`](crate::founding::Founding::unsure)).
    /// The shard then has no members, and takes them from the first change
    /// in its log or from a snapshot, as on a node that joins; before that
    /// it has not caught up.
    pub fn founded(&mut self, began: Option<Began>, named: bool) {
        if !std::mem::take(&mut self.held) {
            return;
        }
        self.config.began = began;
        self.group.begin(began);
        if !named {
            self.config.node.members = MemberTable::default();
        } else if self.table.is_empty() && !self.config.node.members.is_empty() {
            let members = self.config.node.members.clone();
            self.group.set_first_members(&members.ids());
            self.set_members(members);
        }
    }

    /// Whether the shard waits for the founding of the cluster.
    pub fn held(&self) -> bool {
        self.held
    }

    /// A connection with `node` has introduced itself, a frame arrived
    /// on one that is not the newest with that node, or a frame for the
    /// node was dropped for want of room: what the node
    /// answered so far does not count as an answer of the node behind
    /// the connection of now; see [`Group::unheard`].
    pub fn peer_changed(&mut self, node: u64) {
        self.group.unheard(node);
    }

    /// Entries for `node` were dropped for want of room, or may have been
    /// lost with an older connection: they are not under way any more; see
    /// [`Group::unreachable`].
    pub fn entries_lost(&mut self, node: u64) {
        self.group.unreachable(node);
    }

    /// Whether an operation is taken now, or what its client is told.
    fn admits(&self) -> Result<(), Refusal> {
        if self.empty {
            return Err(Refusal::TryAgain);
        }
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
        if self.backlog() > self.config.max_backlog {
            self.stats.writes_shed += 1;
            self.refused.push((ticket, Refusal::TryAgain));
            return;
        }
        if self.entry_ops > 0 && self.entry.len() + request.len() > self.config.max_entry_bytes {
            let entry = std::mem::take(&mut self.entry);
            self.full.push((entry, self.entry_ops));
            self.entry_ops = 0;
        }
        let mut writer = if self.entry_ops == 0 {
            self.entry.clear();
            let room = self.entry_room.min(self.config.max_entry_bytes);
            self.entry.reserve(room.max(request.len() + 64));
            EntryWriter::new(&mut self.entry, 0)
        } else {
            EntryWriter::resume(&mut self.entry)
        };
        writer.command(request);
        self.entry_ops += 1;
        self.queue.push_write(ticket);
    }

    /// Asks for the store's time to move without a write: the next
    /// [`finish`](Self::finish) proposes an entry that holds nothing but
    /// its time, so that on a shard that gets no writes
    /// [`applied_time`](Self::applied_time) moves on every member and
    /// keys with a deadline expire. The owner decides when: say, while
    /// the shard has such keys and its time is a second behind the
    /// clock.
    ///
    /// Returns `false`, and nothing is proposed, if this member does not
    /// take writes now, if a write is on its way that moves the time as
    /// well (handed in in this iteration, or proposed and not applied),
    /// if the last entry asked for in this way is not applied yet, or if
    /// [`backlog`](Self::backlog) is above
    /// [`ShardConfig::max_backlog`]. A `true` is given up in favour of a
    /// write that is handed in before the iteration ends, and if the
    /// clock given to `finish` is not ahead of the time of the last entry
    /// proposed.
    pub fn advance_time(&mut self) -> bool {
        let (term, index) = self.time_entry;
        let on_its_way = term == self.group.term() && index > self.applied.index;
        let writes = self.entry_ops > 0 || !self.full.is_empty() || self.queue.undecided() > 0;
        let taken = self.admits().is_ok()
            && !on_its_way
            && !writes
            && self.backlog() <= self.config.max_backlog;
        self.time_wanted |= taken;
        taken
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
        self.tick_with(view, &mut |_| ());
    }

    /// [`tick`](Self::tick), with a word to the owner before the shard
    /// proposes a change that has its group follow shard 0: `about_to` is
    /// called with the change, at the one place where that is done. The
    /// group may still not take the change at this tick.
    pub fn tick_with(&mut self, view: &NodeView, about_to: &mut dyn FnMut(&MemberChange)) {
        if !self.started || self.held || self.stopped || self.failed.is_some() {
            return;
        }
        self.age_undecided();
        if self.config.shard == ANCHOR && std::mem::take(&mut self.unpublished) {
            view.publish_members(&self.table);
        }
        if !self.empty && !self.removed {
            self.group.tick();
            if self.policy.tick(&mut self.group, view).is_some() {
                self.stats.policy_actions += 1;
            }
            self.follow_anchor(about_to);
            return;
        }
        // A member without the contents of its shard is in no state to
        // lead, and one that was removed has no say in who does.
        self.group.tick_behind();
        self.policy.publish(&self.group, view);
        if !self.empty {
            // Removed, and it may lead still: the others have stopped
            // listening, or its own removal is not applied here yet. If
            // shard 0 has it, this member proposes it like any other
            // change.
            self.follow_anchor(about_to);
            return;
        }
        let patience = 2 * self.config.node.election_ticks;
        let overdue = match &mut self.install {
            // The owner is busy with it.
            Some(install) if install.stage == Loading::Stored => false,
            Some(install) if install.stage == Loading::Loaded && install.held.is_some() => false,
            // Frames of it are still to come.
            Some(install) => {
                install.idle += 1;
                install.idle > patience
            }
            None => {
                if self.installing.is_none() {
                    self.group.request_snapshot();
                }
                false
            }
        };
        if overdue {
            self.abort_install();
        }
    }

    /// The owner takes no frames from the other members for the time
    /// being, because more of the snapshot that arrives has come in than
    /// it has loaded. To be called at every tick for which that is so,
    /// after [`tick`](Self::tick).
    ///
    /// The frames of the snapshot are not missing then, so the tick does
    /// not count as one without a frame of it. And the member that sends
    /// the snapshot is told that this one is there, as the answer to its
    /// heartbeat would tell it: the heartbeat waits behind the bytes of
    /// the snapshot, a leader that hears nothing from a majority for an
    /// election timeout gives up its place, and the snapshot of a leader
    /// that has gone is of no use, so that the next one begins another.
    pub fn snapshot_waits(&mut self) {
        if !self.started || self.stopped || self.failed.is_some() {
            return;
        }
        let Some(install) = &mut self.install else {
            return;
        };
        install.idle = 0;
        let to = install.from;
        let message = self.group.here(to).encode_to_vec();
        let mut frames = Vec::new();
        if encode_frame(&mut frames, FrameKind::Message, self.config.shard, &message).is_ok() {
            self.outbox.push((to, frames));
        }
    }

    /// Counts the ticks for which this member has had operations waiting
    /// without leading in contact with a majority, and gives them up when
    /// that has lasted an election timeout; see
    /// [the module](self#when-the-majority-is-gone).
    fn age_undecided(&mut self) {
        let leads = self.group.role() == Role::Leader && self.group.in_contact();
        if leads || self.queue.is_empty() {
            self.adrift = 0;
            return;
        }
        self.adrift += 1;
        // Not in the middle of an entry: the queue hands its operations
        // out as the steps of that entry are run.
        if self.adrift > self.config.node.election_ticks && self.applying.is_none() {
            self.adrift = 0;
            // This is the one place outside of `finish` where writes are
            // given up, and so the one where writes that were handed in
            // since the last iteration may still wait to be proposed.
            self.give_up_unproposed();
            self.queue.give_up_undecided();
        }
    }

    /// Gives up the reads and the writes that have no place in the log:
    /// the tickets, which the queue rejects, and with them the requests of
    /// those writes, which wait in the entry that the next iteration
    /// would propose. One without the other, and that entry would hold
    /// requests of clients that were told that nothing was done.
    fn give_up_unproposed(&mut self) {
        self.entry.clear();
        self.entry_ops = 0;
        self.full.clear();
        self.queue.leadership_lost();
    }

    /// A frame arrived from another node on a connection whose handshake
    /// was accepted. `group` is the shard the frame names.
    pub fn frame(&mut self, kind: FrameKind, group: u32, payload: &[u8]) {
        if !self.started || self.stopped || self.failed.is_some() {
            // A member that has not started, or has stopped, hears
            // nothing.
            return;
        }
        if group != self.config.shard {
            self.stats.frames_refused += 1;
            return;
        }
        if kind == FrameKind::Members {
            match MemberTable::decode(payload) {
                // All that concerns a node without a cluster is that it
                // cannot be a member of this one again.
                Some(theirs)
                    if self.held && theirs.standing(self.config.node.id) != Standing::Removed => {}
                Some(theirs) => self.told_members(&theirs),
                None => self.stats.frames_refused += 1,
            }
            return;
        }
        if self.held {
            return;
        }
        if kind != FrameKind::Message {
            match Incoming::decode(kind, payload) {
                Some(incoming) => self.inbox.push(incoming),
                None => self.stats.frames_refused += 1,
            }
            return;
        }
        let Ok(message) = Message::decode(payload) else {
            self.stats.frames_refused += 1;
            return;
        };
        match message.get_msg_type() {
            // It waits for the store to hold the snapshot it names.
            // Whether it goes with what this member has committed is asked
            // now: a snapshot of less than that is not loaded.
            MessageType::MsgSnapshot => match self.group.same_log(&message) {
                Err(StepError::Diverged(diverged)) => {
                    self.failed = Some(Fatal::Diverged(diverged));
                }
                _ => self.inbox.push(Incoming::Message(Box::new(message))),
            },
            // Leadership is not handed to a member without contents.
            MessageType::MsgTimeoutNow if self.empty => self.stats.messages_refused += 1,
            // The sender of a snapshot goes on with the entries behind it
            // as soon as the snapshot has left. Until the store holds the
            // snapshot, an answer could only be that the log does not
            // reach that far, and the snapshot would be sent again.
            MessageType::MsgAppend if self.loading_whole() => {}
            _ => match self.group.step(message) {
                Ok(()) => {}
                // The end: the next `finish` says so, and hands out
                // nothing of what the protocol has taken in so far.
                Err(StepError::Behind(behind)) => self.failed = Some(Fatal::Behind(behind)),
                Err(StepError::Diverged(diverged)) => {
                    self.failed = Some(Fatal::Diverged(diverged));
                }
                Err(StepError::Rival { from, term }) => {
                    self.failed = Some(Fatal::Rival { from, term });
                }
                Err(StepError::Short(_)) => self.stats.short_answers += 1,
                Err(_) => self.stats.messages_refused += 1,
            },
        }
    }

    /// The file of `segment` is written up to `offset`: what it held at
    /// the start and every [`Output::wal`] for it before that offset.
    pub fn wal_written(&mut self, segment: u64, offset: u64) {
        if self.stopped {
            return;
        }
        self.written = self.written.max((segment, offset));
    }

    /// The file of `segment` is synced up to `offset`, and so also
    /// written, and the segments before it are synced in full.
    pub fn wal_synced(&mut self, segment: u64, offset: u64) {
        if self.stopped {
            return;
        }
        self.synced = self.synced.max((segment, offset));
        self.written = self.written.max(self.synced);
        if self.synced >= self.start {
            self.started = true;
        }
    }

    /// `true` while a snapshot that arrived in full is being loaded, or
    /// was loaded and is not yet what the log goes on from.
    fn loading_whole(&self) -> bool {
        let whole = |install: &Install| install.stage != Loading::Receiving;
        self.installing.is_some() || self.install.as_ref().is_some_and(whole)
    }

    /// The snapshot that a [`Do::Snapshot`] asked for and that ends at
    /// `index` is kept: no crash takes it any more. The log is cut short
    /// behind it with the next [`finish`](Self::finish).
    pub fn snapshot_durable(&mut self, index: u64) {
        if self
            .taking
            .as_ref()
            .is_some_and(|meta| meta.mark.index == index)
        {
            self.compact = self.taking.take();
        }
    }

    /// The snapshot that a [`Do::Snapshot`] asked for and that ends at
    /// `index` was not made. Another is asked for when one is wanted.
    pub fn snapshot_failed(&mut self, index: u64) {
        if self
            .taking
            .as_ref()
            .is_some_and(|meta| meta.mark.index == index)
        {
            self.taking = None;
        }
    }

    /// The answer to a [`SnapshotRead`]: `bytes` are those of the snapshot
    /// that ends at `index` from `offset`, as many as were asked for or
    /// all up to its end, and the snapshot has `len` bytes.
    pub fn snapshot_bytes(&mut self, to: u64, index: u64, offset: u64, len: u64, bytes: &[u8]) {
        let from = self.config.node.id;
        let chunk = self.config.snapshot_chunk_bytes;
        let shard = self.config.shard;
        let asked = |transfer: &&mut Transfer| {
            transfer.to == to
                && transfer.meta.mark.index == index
                && transfer.stage == Sending::Reading
                && transfer.sent == offset
        };
        let Some(transfer) = self.transfers.iter_mut().find(asked) else {
            return;
        };
        let end = offset + bytes.len() as u64;
        let short = bytes.len() < chunk && end < len;
        if bytes.len() > chunk || end > len || short || (offset > 0 && len != transfer.len) {
            self.fail_transfer(to);
            return;
        }
        let mut frames = Vec::new();
        let mut fits = true;
        if offset == 0 {
            transfer.len = len;
            let begin = Incoming::encode_begin(from, &transfer.meta, len);
            fits &= encode_frame(&mut frames, FrameKind::SnapshotBegin, shard, &begin).is_ok();
        }
        if !bytes.is_empty() {
            let chunk = Incoming::encode_chunk(from, index, offset, bytes);
            fits &= encode_frame(&mut frames, FrameKind::SnapshotChunk, shard, &chunk).is_ok();
        }
        if !fits {
            self.fail_transfer(to);
            return;
        }
        transfer.sent = end;
        transfer.stage = Sending::Leaving;
        self.outbox.push((to, frames));
    }

    /// The frames of a snapshot for `to` that the last output held have
    /// left: they are on the connection, or wherever nothing more can be
    /// done for them.
    pub fn snapshot_sent(&mut self, to: u64) {
        let from = self.config.node.id;
        let shard = self.config.shard;
        let Some(transfer) = self.transfers.iter_mut().find(|transfer| transfer.to == to) else {
            return;
        };
        match transfer.stage {
            Sending::Wanted | Sending::Reading => {}
            Sending::Leaving if transfer.sent < transfer.len => transfer.stage = Sending::Wanted,
            Sending::Leaving => {
                let mut frames = Vec::new();
                let index = transfer.meta.mark.index;
                let end = Incoming::encode_end(from, index, transfer.len);
                let message = transfer.message.encode_to_vec();
                let fits = encode_frame(&mut frames, FrameKind::SnapshotEnd, shard, &end).is_ok()
                    && encode_frame(&mut frames, FrameKind::Message, shard, &message).is_ok();
                if !fits {
                    self.fail_transfer(to);
                    return;
                }
                transfer.stage = Sending::Ending;
                self.outbox.push((to, frames));
            }
            Sending::Ending => {
                self.transfers.retain(|transfer| transfer.to != to);
                self.group.report_snapshot(to, true);
                self.stats.snapshots_sent += 1;
            }
        }
    }

    /// The bytes that a [`SnapshotRead`] for `to` asked for cannot be
    /// read: the snapshot is gone, or the disk fails.
    pub fn snapshot_unread(&mut self, to: u64) {
        self.fail_transfer(to);
    }

    /// The connection to `node` has ended. A snapshot that was on its way
    /// to that node or from it is given up; frames of it may be lost.
    pub fn peer_lost(&mut self, node: u64) {
        self.group.unheard(node);
        self.group.unreachable(node);
        self.fail_transfer(node);
        self.outbox.retain(|(to, _)| *to != node);
        // What the owner holds in full does not depend on the connection,
        // unless the message that goes with it is still to come.
        let waits =
            |install: &Install| install.stage == Loading::Receiving || install.held.is_none();
        if self
            .install
            .as_ref()
            .is_some_and(|install| install.from == node && waits(install))
        {
            self.abort_install();
        }
    }

    /// The store holds the contents of the snapshot that ends at `index`
    /// and that [`Output::loads`] took the owner through, and the snapshot
    /// is kept.
    pub fn snapshot_loaded(&mut self, index: u64) {
        if let Some(install) = &mut self.install
            && install.meta.mark.index == index
            && install.stage == Loading::Stored
        {
            install.stage = Loading::Loaded;
        }
    }

    /// The snapshot that ends at `index` could not be kept or loaded. The
    /// owner has dropped what it had of it.
    pub fn snapshot_load_failed(&mut self, index: u64) {
        if self
            .install
            .as_ref()
            .is_some_and(|install| install.meta.mark.index == index)
        {
            self.install = None;
            self.stats.loads_failed += 1;
        }
    }

    fn fail_transfer(&mut self, to: u64) {
        let before = self.transfers.len();
        self.transfers.retain(|transfer| transfer.to != to);
        if self.transfers.len() < before {
            self.group.unheard(to);
            self.group.report_snapshot(to, false);
            self.stats.sends_failed += 1;
        }
    }

    fn abort_install(&mut self) {
        if self.install.take().is_some() {
            self.loads.push(Load::Abort);
            self.stats.loads_failed += 1;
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
        out.wal_segment = self.segment;
        out.wal_offset = self.wal_len;
        self.apply_left = self.config.apply_entries;
        self.apply_bytes = 0;
        if self.stopped {
            // Nothing is written, sent or applied any more. The writes of
            // this iteration were never proposed; those that were may
            // still be committed by the other members.
            self.entry.clear();
            self.entry_ops = 0;
            self.full.clear();
            self.time_wanted = false;
            self.queue.abandon();
            self.take_rejected();
            out.rejected.append(&mut self.refused);
            return Ok(());
        }
        if self.started {
            // Both begin a segment, which the records of this iteration
            // then go to.
            self.cut_log(out);
            self.step_loaded(out);
        }
        if let Err(fatal) = self.propose(now_ms) {
            self.failed = Some(fatal);
            return Err(fatal);
        }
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
            self.take_snapshot_frames();
            self.want_snapshot(out);
            while let Some((_, segments)) = self.removals.pop_front_if(|(at, _)| *at <= self.synced)
            {
                out.remove_segments.extend(segments);
            }
            self.move_transfers(out);
            // Whatever else keeps an entry back is waited for: a read
            // index, the owner, a snapshot.
            let waits = self.apply_held || self.empty || self.applying.is_some();
            out.more = !waits && self.commit_to > self.applied.index;
            self.stats.applies_cut += u64::from(out.more);
        }
        out.loads.append(&mut self.loads);
        out.members_changed = std::mem::take(&mut self.table_changed);
        self.take_rejected();
        out.rejected.append(&mut self.refused);
        Ok(())
    }

    /// Begins the next segment of the log in `out`, which has no bytes
    /// yet.
    fn begin_segment(&mut self, first_index: u64, out: &mut Output<T>) {
        debug_assert!(out.wal.is_empty(), "a segment begins an iteration");
        self.segments.push(self.segment);
        self.segment += 1;
        let header = SegmentHeader {
            identity: self.config.identity(),
            sequence: self.segment,
            first_index,
        };
        self.seed = header.encode(&mut out.wal);
        self.wal = RecordWriter::new(self.seed);
        out.wal_segment = self.segment;
        out.wal_offset = 0;
    }

    /// Cuts the log short behind a snapshot that was reported as kept.
    fn cut_log(&mut self, out: &mut Output<T>) {
        let Some(meta) = self.compact.take() else {
            return;
        };
        let mark = meta.mark;
        let have = self
            .durable
            .as_ref()
            .map_or(0, |durable| durable.mark.index);
        if mark.index <= have || mark.index < self.group.log().base().index {
            return;
        }
        self.begin_segment(mark.index + 1, out);
        self.group.snapshot_made(&mut self.wal, &mut out.wal, mark);
        let keep = self
            .group
            .log()
            .keep_before(mark.index, self.config.keep_bytes);
        self.group.compact(keep);
        self.wal_len = out.wal.len() as u64;
        out.sync = true;
        out.must_sync = true;
        let before = std::mem::take(&mut self.segments);
        self.removals
            .push_back(((self.segment, self.wal_len), before));
        self.durable = Some(meta);
        self.stats.compactions += 1;
    }

    /// Hands the message of a snapshot to the protocol once the store
    /// holds the snapshot.
    fn step_loaded(&mut self, out: &mut Output<T>) {
        let loaded = |install: &Install| install.stage == Loading::Loaded && install.held.is_some();
        if !self.install.as_ref().is_some_and(loaded) {
            return;
        }
        let Some(Install {
            meta,
            held: Some(message),
            ..
        }) = self.install.take()
        else {
            return;
        };
        if !self.group.step_snapshot(*message).unwrap_or(false) {
            // The store holds what the protocol does not go on from.
            self.loads.push(Load::Abort);
            self.stats.loads_failed += 1;
            return;
        }
        self.begin_segment(meta.mark.index + 1, out);
        let hard_state = self.group.log().hard_state();
        self.wal.hard_state(&mut out.wal, hard_state);
        self.wal_len = out.wal.len() as u64;
        self.installing = Some(meta);
    }

    /// The protocol goes on from the snapshot whose message it was handed,
    /// and its mark is among the records of this iteration.
    fn installed(&mut self, mark: SnapshotMark) {
        let meta = self.installing.take().expect("a snapshot that was loaded");
        assert_eq!(meta.mark, mark, "the snapshot that was loaded");
        // A member that leads is not sent a snapshot, and nothing was
        // applied since the store was given up.
        self.applying = None;
        // The protocol hands out no committed entry together with a
        // snapshot, and only entries behind it from here on.
        self.commit_to = mark.index;
        self.queue.snapshot_installed(mark.term, mark.index);
        self.group.applied(mark.index);
        self.applied = mark;
        self.applied_stamp = meta.now_ms;
        self.last_stamp = self.last_stamp.max(meta.now_ms);
        self.empty = false;
        self.taking = None;
        self.compact = None;
        let before = std::mem::take(&mut self.segments);
        self.removals
            .push_back(((self.segment, self.wal_len), before));
        self.set_members(meta.members.clone());
        self.durable = Some(meta);
        self.stats.loads_done += 1;
    }

    /// Takes the frames of snapshots that arrived, in their order.
    fn take_snapshot_frames(&mut self) {
        for incoming in std::mem::take(&mut self.inbox) {
            match incoming {
                Incoming::Begin { from, meta, len } => self.begin_install(from, meta, len),
                Incoming::Chunk {
                    from,
                    index,
                    offset,
                    bytes,
                } => {
                    let Some(install) = &mut self.install else {
                        continue;
                    };
                    if install.from != from || install.meta.mark.index != index {
                        continue;
                    }
                    if install.stage != Loading::Receiving {
                        // All of it is here; this is of one sent again.
                        continue;
                    }
                    let end = offset + bytes.len() as u64;
                    let next = offset == install.received && end <= install.len;
                    if next {
                        install.received = end;
                        install.idle = 0;
                        self.loads.push(Load::Chunk(bytes));
                    } else {
                        // One is missing, or came twice.
                        self.abort_install();
                    }
                }
                Incoming::End { from, index, len } => {
                    let Some(install) = &mut self.install else {
                        continue;
                    };
                    if install.from != from || install.meta.mark.index != index {
                        continue;
                    }
                    if install.stage != Loading::Receiving {
                        continue;
                    }
                    let whole = install.received == len && install.len == len;
                    if whole {
                        install.stage = Loading::Stored;
                        install.idle = 0;
                        self.loads.push(Load::End);
                    } else {
                        self.abort_install();
                    }
                }
                Incoming::Message(message) => {
                    let metadata = message.get_snapshot().get_metadata();
                    let mark = SnapshotMark {
                        index: metadata.index,
                        term: metadata.term,
                    };
                    // The members the protocol will count with are those
                    // the snapshot was announced with.
                    let members = Members::from_conf_state(metadata.get_conf_state());
                    match &mut self.install {
                        Some(install)
                            if install.from == message.from
                                && install.meta.mark == mark
                                && install.meta.members.ids() == members
                                && install.stage != Loading::Receiving =>
                        {
                            install.idle = 0;
                            install.held = Some(message);
                        }
                        // The snapshot it names is not here. The protocol
                        // must not go on from it.
                        _ => self.stats.snapshots_declined += 1,
                    }
                }
            }
        }
    }

    /// The first frame of a snapshot: gives the store up for it if the
    /// protocol will go on from it.
    fn begin_install(&mut self, from: u64, meta: SnapshotMeta, len: u64) {
        let mark = meta.mark;
        let commit = self.group.commit_index();
        // The protocol does not go back, and it keeps a log that holds
        // the entry the snapshot ends at. A member without contents has
        // asked for a snapshot whatever its log holds.
        let useful = if self.empty {
            mark.index >= commit
        } else {
            mark.index > commit && self.group.log().term(mark.index) != Some(mark.term)
        };
        // A snapshot that is being loaded is not given up for another,
        // and the protocol goes on only from one that names this member.
        let fits = self.group.role() == Role::Follower
            && self.applying.is_none()
            && !self.loading_whole()
            && mark.index > 0
            && meta.members.contains(self.config.node.id);
        if !(useful && fits) {
            self.stats.snapshots_declined += 1;
            return;
        }
        self.abort_install();
        self.empty = true;
        self.taking = None;
        self.compact = None;
        self.loads.push(Load::Begin {
            meta: meta.clone(),
            len,
        });
        self.install = Some(Install {
            from,
            meta,
            len,
            received: 0,
            stage: Loading::Receiving,
            held: None,
            idle: 0,
        });
        self.stats.loads_begun += 1;
    }

    /// Asks the owner for a snapshot of the store if one is wanted, the
    /// store is at the end of an entry and the shard has members. Every
    /// iteration asks, so a log that grew long before the shard had members
    /// is cut short once it has them, whether or not anything is written.
    fn want_snapshot(&mut self, out: &mut Output<T>) {
        if let Some(index) = self.group.snapshot_wanted() {
            self.want = self.want.max(index);
        }
        let have = self
            .durable
            .as_ref()
            .map_or(0, |durable| durable.mark.index);
        if self.want <= have {
            self.want = 0;
        }
        let busy = self.taking.is_some() || self.compact.is_some();
        if self.empty || busy || self.applying.is_some() || self.applied.index <= have {
            return;
        }
        if self.without_members() {
            return;
        }
        let long = self.wal_len >= self.config.snapshot_bytes;
        let asked = self.want > 0 && self.applied.index >= self.want;
        if !(long || asked) {
            return;
        }
        let meta = SnapshotMeta {
            mark: self.applied,
            members: self.table.clone(),
            now_ms: self.applied_stamp,
        };
        self.taking = Some(meta.clone());
        out.steps.push(Do::Snapshot(meta));
        self.stats.snapshots_asked += 1;
    }

    /// Asks for the next bytes of the snapshots that are being sent, and
    /// hands out the frames that are ready.
    fn move_transfers(&mut self, out: &mut Output<T>) {
        for transfer in &mut self.transfers {
            if transfer.stage == Sending::Wanted {
                transfer.stage = Sending::Reading;
                out.reads.push(SnapshotRead {
                    to: transfer.to,
                    index: transfer.meta.mark.index,
                    offset: transfer.sent,
                    len: self.config.snapshot_chunk_bytes,
                });
            }
        }
        for (to, bytes) in self.outbox.drain(..) {
            match out.frames.iter_mut().find(|(node, _)| *node == to) {
                Some((_, frames)) => frames.extend_from_slice(&bytes),
                None => out.frames.push((to, bytes)),
            }
        }
    }

    /// The time of the last entry of the log that carries one.
    fn last_time_in_log(&self) -> u64 {
        let log = self.group.log();
        (log.first_index()..=log.last_index())
            .rev()
            .filter_map(|index| log.entry(index))
            .filter(|entry| !entry.data.is_empty() && entry.kind == KIND_NORMAL)
            .find_map(|entry| Entry::parse(&entry.data).ok())
            .map_or(0, |entry| entry.now_ms())
    }

    /// Hands the writes and reads of this iteration to the group.
    ///
    /// An error if an entry went into the log with writes that the queue
    /// does not hold: the shard must not go on.
    fn propose(&mut self, now_ms: u64) -> Result<(), Fatal> {
        if self.entry_ops > 0 {
            let entry = std::mem::take(&mut self.entry);
            self.entry_room = entry.len();
            self.full.push((entry, self.entry_ops));
            self.entry_ops = 0;
        }
        let time_only = std::mem::take(&mut self.time_wanted) && self.full.is_empty();
        if time_only || !self.full.is_empty() {
            let term = self.group.term();
            if term != self.stamp_term {
                // The first entry of a term: the log may hold entries of
                // other leaders that are not applied here yet, and they
                // come before it.
                self.stamp_term = term;
                self.last_stamp = self.last_stamp.max(self.last_time_in_log());
            }
            let stamp = now_ms.max(self.last_stamp).max(self.last_read);
            if time_only && now_ms > self.last_stamp {
                // No operation of a client is in it, so the queue is not
                // told: no place in it is for this entry.
                let mut entry = Vec::new();
                EntryWriter::new(&mut entry, stamp).tick();
                if let Ok(index) = self.group.propose(entry) {
                    self.last_stamp = stamp;
                    self.time_entry = (term, index);
                    self.stats.time_entries += 1;
                }
            }
            for (mut entry, ops) in std::mem::take(&mut self.full) {
                EntryWriter::resume(&mut entry).set_now_ms(stamp);
                match self.group.propose(entry) {
                    Ok(index) => {
                        self.last_stamp = stamp;
                        self.queue.proposed(term, index, ops).map_err(|unpaired| {
                            Fatal::Unpaired {
                                term,
                                index,
                                ops: unpaired.ops,
                                waiting: unpaired.waiting,
                            }
                        })?;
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
        Ok(())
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
            if message.get_msg_type() == MessageType::MsgSnapshot {
                self.hold_snapshot(message);
                continue;
            }
            let to = message.to;
            let at = match out.frames.iter().position(|(node, _)| *node == to) {
                Some(at) => at,
                None => {
                    out.frames.push((to, Vec::new()));
                    out.frames.len() - 1
                }
            };
            // Encoded where it is sent from: a message with entries is as
            // long as they are, and need not exist anywhere else first.
            let frames = &mut out.frames[at].1;
            frames.reserve(FRAME_OVERHEAD + message.encoded_len());
            let frame = FrameWriter::begin(frames, FrameKind::Message, self.config.shard);
            message
                .encode(frames)
                .expect("a vector grows to what is encoded into it");
            if frame.finish(frames).is_err() {
                self.stats.messages_too_long += 1;
            }
        }
        out.frames.retain(|(_, frames)| !frames.is_empty());
    }

    /// Holds the message that tells a member to go on from a snapshot
    /// back, and begins to send that snapshot.
    fn hold_snapshot(&mut self, message: Message) {
        let to = message.to;
        let metadata = message.get_snapshot().get_metadata();
        let mark = SnapshotMark {
            index: metadata.index,
            term: metadata.term,
        };
        // One at a time for a member; the protocol names a snapshot again
        // only after it was told how the one before ended.
        self.transfers.retain(|transfer| transfer.to != to);
        self.outbox.retain(|(node, _)| *node != to);
        match &self.durable {
            Some(meta) if meta.mark == mark => self.transfers.push(Transfer {
                to,
                meta: meta.clone(),
                message,
                len: 0,
                sent: 0,
                stage: Sending::Wanted,
            }),
            _ => {
                self.group.report_snapshot(to, false);
                self.stats.sends_failed += 1;
            }
        }
    }

    /// Takes everything the protocol has to do. Returns `false` if there
    /// was nothing.
    fn take_readies(&mut self, out: &mut Output<T>) -> bool {
        let mut any = false;
        loop {
            let before = out.wal.len();
            // What this iteration appends begins with a sync mark if the
            // log is synced up to there: whatever does not read before the
            // mark, later, is damage and not the tail of a write. Under a
            // policy that does not sync every append, and whenever an
            // append is handed out before the sync of the one before it is
            // reported, there is none; neither is there in front of the
            // first bytes of a segment.
            let unmarked = self.wal;
            if before == 0 && self.synced >= (self.segment, self.wal_len) {
                self.wal.sync_mark(&mut out.wal, self.seed, self.wal_len);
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
            if let Some(mark) = ready.snapshot {
                self.installed(mark);
            }
            self.send(ready.messages, out);
            if let Some(index) = ready.committed_to {
                self.commit_to = self.commit_to.max(index);
            }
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
            out.must_sync |= ready.sync_state;
            // Entries wait for their sync unless the owner has chosen
            // otherwise; a term, a vote and a snapshot always do.
            let sync = ready.sync_state || (ready.must_sync && self.config.sync_entries);
            self.unpersisted.push_back(Unpersisted {
                number: ready.number,
                end: (self.segment, self.wal_len),
                sync,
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

    /// Applies the committed entry `index`, a change of the members: the
    /// group counts with the new members, and the shard has their table.
    fn apply_change(&mut self, index: u64) -> Result<(), Fatal> {
        match self.group.apply_conf_change(index) {
            Ok(applied) => {
                // The table the entry carries, which names the members
                // the group has made of the step.
                let table = MemberTable::decode(&applied.change.context)
                    .filter(|table| table.ids() == applied.members)
                    .ok_or(Fatal::Members { index })?;
                self.set_members(table);
                self.stats.changes_applied += 1;
            }
            // The entry changed nothing. That is right only if it asks for
            // what is there already, as the same change does that is in the
            // log twice: every member finds the second one done. A leader
            // of this code proposes no such change, since it waits until
            // what its log held when it was elected is applied; the
            // protocol would take one that did not wait. (A start does not
            // apply an entry twice: it goes on behind the snapshot the
            // store was loaded from, with the members as of there.)
            //
            // In any other case the members this node goes by are not those
            // of the group: with the next changes it would count majorities
            // that are none.
            Err(_) => {
                let entry = self.group.log().entry(index);
                let names = entry.and_then(|entry| ConfChange::decode(&entry.data));
                let same = names.is_some_and(|(change, _)| {
                    MemberTable::decode(&change.context).is_some_and(|table| table == self.table)
                });
                if !same {
                    return Err(Fatal::Unfit {
                        index,
                        epoch: self.table.epoch(),
                    });
                }
                self.stats.changes_ignored += 1;
            }
        }
        Ok(())
    }

    /// Hands out committed entries until none is left, the queue holds
    /// the next operation back, the owner holds apply, or this iteration
    /// has handed out as many as one may. Returns `false` if nothing was
    /// done.
    fn apply(&mut self, out: &mut Output<T>) -> Result<bool, Fatal> {
        if self.empty {
            // There is no store to apply to. What is committed meanwhile
            // is in the snapshot that ends this.
            return Ok(false);
        }
        let mut any = false;
        loop {
            // Reads that became free without an entry.
            if self.applying.is_none() {
                while let Some(ticket) = self.queue.next_read() {
                    out.steps.push(Do::Read(ticket));
                    any = true;
                }
            }
            if self.apply_held {
                return Ok(any);
            }
            let mut entry = match self.applying.take() {
                Some(entry) => entry,
                None => {
                    let index = self.applied.index + 1;
                    // The first entry of an iteration goes whatever its size.
                    let begun = self.apply_left < self.config.apply_entries;
                    let full = begun && self.apply_bytes >= self.config.apply_bytes;
                    let spent = self.apply_left == 0 || full;
                    if index > self.commit_to || spent {
                        return Ok(any);
                    }
                    let stored = self.group.log().entry(index);
                    let stored = stored.expect("an entry that is not applied is in the log");
                    let committed = Committed {
                        index,
                        term: stored.term,
                        data: stored.data.clone(),
                    };
                    self.apply_left -= 1;
                    self.apply_bytes += committed.data.len();
                    let mut ops = Vec::new();
                    let mut now_ms = self.applied_stamp;
                    if self.group.log().is_conf(index) {
                        // Nothing for the store, and no time: the entry
                        // changes who the members are, from here on.
                        self.apply_change(index)?;
                    } else if !committed.data.is_empty() {
                        // The entry a leader begins its term with is empty.
                        let data = &committed.data;
                        let parsed = Entry::parse(data).map_err(|error| Fatal::Entry {
                            index: committed.index,
                            error,
                        })?;
                        now_ms = parsed.now_ms();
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
            let mark = SnapshotMark {
                index: entry.entry.index,
                term: entry.entry.term,
            };
            let mut held = false;
            while entry.next < entry.ops.len() {
                if entry.ops[entry.next].0 == OpKind::Tick {
                    // Nothing to do to the store, and nothing a client
                    // waits for: the queue has no place for it.
                    entry.next += 1;
                    any = true;
                    continue;
                }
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
            self.group.applied(mark.index);
            self.applied = mark;
            self.want_snapshot(out);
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
            .field("segment", &self.segment)
            .field("wal_len", &self.wal_len)
            .field(
                "snapshot",
                &self.durable.as_ref().map(|meta| meta.mark.index),
            )
            .field("empty", &self.empty)
            .field("members", &format_args!("{}", self.table))
            .field("removed", &self.removed)
            .field("commit_to", &self.commit_to)
            .field("apply_held", &self.apply_held)
            .field(
                "loading",
                &self.install.as_ref().map(|install| install.stage),
            )
            .field("sending", &self.transfers.len())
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
    /// What the other node said of the founding of its cluster does not
    /// read, or the connection has gone over to another process.
    Founding,
    /// The other node is of another cluster that was given the same id.
    Stranger {
        /// The mark of this node's cluster.
        ours: Mark,
        /// The mark of the other node's cluster.
        theirs: Mark,
    },
}

impl std::fmt::Display for LinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Inbound(error) => error.fmt(f),
            Self::Mismatch(error) => error.fmt(f),
            Self::Closed => write!(f, "the connection is not open"),
            Self::Founding => write!(
                f,
                "what the peer says of the founding of its cluster does not read"
            ),
            Self::Stranger { ours, theirs } => write!(
                f,
                "the peer belongs to another cluster with the same id: it was founded with the \
                 mark {theirs}, that of this server with the mark {ours}"
            ),
        }
    }
}

impl std::error::Error for LinkError {}

/// One connection between this shard and the same shard of another node:
/// the handshake in both directions and the frames that arrive.
///
/// Whether the node at the other end is one to talk to follows from the
/// members of the shard's group ([`Standing`]): a member is, and so is a
/// node with an id above every id the members have held, which another
/// group or a later change may have added. A node that was removed is
/// not: what it sends is dropped ([`Link::refused`]), and the owner of
/// the connection sends it the members and closes ([`Links::route`]).
/// With no members, on a node that joins, every node of the cluster is
/// taken.
///
/// # Marks
///
/// Behind the handshake each side says how far it is with the founding of
/// its cluster, and the mark of the cluster once it has one
/// ([`FrameKind::Founding`], [`founding`](crate::founding)). Each side
/// sends a number of its own with it that no other connection had, and
/// repeats the number of the other. What a node says counts for the
/// founding only with the right number in it: it was then said after this
/// connection was made, by a process that lived then.
///
/// Every other frame is given to the shard only when both nodes have the
/// same mark. Two exceptions let a node find its place that has no mark:
/// the members that a node with a mark sends say whether this node is one
/// of them ([`LinkNews::CountedBy`]), and whether it was removed. Nodes
/// with different marks are of different clusters and take nothing from
/// each other ([`LinkError::Stranger`], [`LinkNews::Displaced`]).
#[derive(Clone, Debug)]
pub struct Link {
    ours: Hello,
    expected: Option<u64>,
    inbound: Inbound,
    theirs: Option<Hello>,
    greeted: bool,
    failed: Option<LinkError>,
    /// The version of the shard's members that was sent last
    /// ([`Shard::members_version`]); 0 if none was.
    told: u64,
    refused: bool,
    /// The place of its question among all that were asked, from 1: when
    /// it was opened, or last asked again ([`Links::ask`]).
    order: u64,
    /// The number of the question, which an answer repeats.
    nonce: u64,
    /// The other side has answered it.
    answered: bool,
    /// The place of the question that the last answer was handed on with
    /// ([`LinkNews::Says`]); 0 before the first one.
    heard: u64,
    /// The number the other side has given it; 0 until it has.
    their_nonce: u64,
    /// The mark the other node has said, once it has said anything of the
    /// founding: `Some(None)` if it has none.
    their_mark: Option<Option<Mark>>,
    /// What the other node said last that it has on its disk.
    their_stage: Option<Stage>,
    /// What this side said last of the founding: the version of it, and
    /// the other side's number in it.
    said: Option<(u64, u64)>,
    /// Its place among the connections of the [`Links`] whose handshake
    /// was accepted, from 1; 0 before that.
    accepted: u64,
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
            told: 0,
            refused: false,
            order: 0,
            nonce: 0,
            answered: false,
            heard: 0,
            their_nonce: 0,
            their_mark: None,
            their_stage: None,
            said: None,
            accepted: 0,
        }
    }

    /// Appends what this node says of the founding of its cluster to
    /// `out`, if this connection has not sent it as it is now; `version`
    /// tells. To be called behind [`greet`](Self::greet).
    fn say(&mut self, out: &mut Vec<u8>, group: u32, version: u64, says: &Says) {
        let now = Some((version, self.their_nonce));
        if self.said == now {
            return;
        }
        self.said = now;
        let frame = FrameWriter::begin(out, FrameKind::Founding, group);
        out.extend_from_slice(&self.nonce.to_le_bytes());
        out.extend_from_slice(&self.their_nonce.to_le_bytes());
        says.encode(out);
        frame.finish(out).expect("shorter than a frame");
    }

    /// Takes what the other node says of the founding of its cluster, and
    /// returns it if it was said on this connection by a process that
    /// this side has asked.
    fn hear(&mut self, payload: &[u8]) -> Result<Option<Says>, LinkError> {
        let read = || {
            let (nonce, rest) = payload.split_first_chunk::<8>()?;
            let (echo, rest) = rest.split_first_chunk::<8>()?;
            let says = Says::decode(rest)?;
            Some((u64::from_le_bytes(*nonce), u64::from_le_bytes(*echo), says))
        };
        let Some((nonce, echo, says)) = read() else {
            return Err(self.fail(LinkError::Founding));
        };
        if nonce == 0 {
            return Err(self.fail(LinkError::Founding));
        }
        // Another one than before asks again ([`Links::ask`]): what this
        // side says is said once more, with the new number.
        self.their_nonce = nonce;
        self.their_stage = Some(says.record.stage.clone());
        let mark = Some(says.record.mark());
        if self.their_mark != mark {
            // It has dropped the members it was told before.
            self.their_mark = mark;
            self.told = 0;
        }
        self.answered |= echo == self.nonce;
        Ok((echo == self.nonce).then_some(says))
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

    /// `true` once the node at the other end has turned out to be one
    /// that was removed from the group. Its frames are not given out.
    pub fn refused(&self) -> bool {
        self.refused
    }

    /// Appends the members of the shard's group to `out` as a frame
    /// ([`FrameKind::Members`]), if they are not the ones this connection
    /// sent last; `version` tells ([`Shard::members_version`]). To be
    /// called behind [`greet`](Self::greet).
    pub fn tell(&mut self, out: &mut Vec<u8>, group: u32, version: u64, members: &MemberTable) {
        if self.told == version {
            return;
        }
        self.told = version;
        let frame = FrameWriter::begin(out, FrameKind::Members, group);
        members.encode(out);
        frame
            .finish(out)
            .expect("a member table is shorter than a frame");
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
    /// completely. The handshake is taken and checked on the way, and the
    /// node that sent it is looked up in `members`, those of the shard's
    /// group as they are now: from a node that was removed, no frame is
    /// given out, now or later.
    ///
    /// An error is final: the connection must be closed.
    pub fn next_frame(&mut self, members: &MemberTable) -> Result<Option<Frame<'_>>, LinkError> {
        if self.refused {
            return Ok(None);
        }
        if !self.meet()? {
            return Ok(None);
        }
        if self
            .theirs
            .is_some_and(|theirs| members.standing(theirs.node) == Standing::Removed)
        {
            // What it sent stays where it is: nothing is read from the
            // connection again.
            self.refused = true;
            return Ok(None);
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

    /// Takes and checks the other node's handshake if it has arrived and
    /// was not taken yet. `true` once the node has introduced itself.
    fn meet(&mut self) -> Result<bool, LinkError> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        if self.theirs.is_none() && !self.refused {
            let theirs = match self.inbound.next_event() {
                Ok(Some(Event::Hello(theirs))) => theirs,
                Ok(Some(Event::Frame(_))) => unreachable!("a connection begins with a handshake"),
                Ok(None) => return Ok(false),
                Err(error) => return Err(self.fail(LinkError::Inbound(error))),
            };
            if let Err(mismatch) = self.ours.accept(&theirs, self.expected) {
                return Err(self.fail(LinkError::Mismatch(mismatch)));
            }
            self.theirs = Some(theirs);
        }
        Ok(self.theirs.is_some())
    }

    fn fail(&mut self, error: LinkError) -> LinkError {
        self.failed = Some(error);
        error
    }
}

/// What a connection has shown about the clusters the two nodes are of,
/// for the owner of the shard; see [`Links::take_news`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinkNews {
    /// A node said this of the founding of its cluster
    /// ([`Founding::hear`](crate::founding::Founding::hear)).
    Says {
        /// The node.
        from: u64,
        /// The place of the question it answers among those that were asked.
        order: u64,
        /// What it said.
        says: Says,
    },
    /// The connection to a node with the question of this order is gone
    /// ([`Founding::lost`](crate::founding::Founding::lost)).
    Lost {
        /// The node.
        from: u64,
        /// The place of the question.
        order: u64,
    },
    /// This node has no mark, and a node that has written this down counts
    /// it as a member
    /// ([`Founding::counted_by`](crate::founding::Founding::counted_by)).
    CountedBy(Stage),
    /// A node of another cluster counts this node as a member of that one,
    /// and is none of this node's own. This node has been a member there
    /// before it lost its disk, and must stop: the cluster it is of now
    /// was founded by mistake.
    Displaced {
        /// The node that says so.
        from: u64,
        /// The mark of its cluster.
        theirs: Mark,
        /// The mark of this node's cluster.
        ours: Mark,
    },
}

/// The connections of one shard to the same shard of other nodes.
///
/// A connection has a number of the owner's choice. The owner says when
/// one is opened and closed and hands in the bytes that arrive on it;
/// [`route`](Self::route) says which bytes to send on which.
#[derive(Clone, Debug)]
pub struct Links {
    ours: Hello,
    /// In the order they were opened.
    links: Vec<(u64, Link)>,
    /// Handshakes accepted so far.
    accepted: u64,
    /// Questions asked so far, one at least for every connection.
    asked: u64,
    /// What the numbers of the connections are made from.
    seed: u64,
    /// What this node says of the founding of its cluster, and how often
    /// that was set.
    says: Says,
    says_version: u64,
    news: Vec<LinkNews>,
}

impl Links {
    /// No connections, for the shard that introduces itself with `ours`.
    /// `seed` must be random, or at least another one at every start of
    /// every node: the number that tells a connection from all others is
    /// made from it. The node is one of a cluster without a mark until
    /// [`say`](Self::say) says something else.
    pub fn new(ours: Hello, seed: u64) -> Self {
        Self {
            ours,
            links: Vec::new(),
            accepted: 0,
            asked: 0,
            seed,
            says: Says::of(Record::unmarked()),
            says_version: 1,
            news: Vec::new(),
        }
    }

    /// Sets what this node says of the founding of its cluster
    /// ([`Founding::says`](crate::founding::Founding::says)), which leaves
    /// on every connection with the next [`route`](Self::route). It is
    /// what the node has on its disk, and no frame but those of the
    /// founding is given to the shard while it has no mark.
    pub fn say(&mut self, says: Says) {
        if says != self.says {
            self.says = says;
            self.says_version += 1;
        }
    }

    /// Bytes of the last [`route`](Self::route) for a connection were
    /// dropped for want of room, and the connection goes on. What a node
    /// says once on a connection, of the founding and of the members, is
    /// said again with the next one.
    pub fn unsent(&mut self, connection: u64) {
        let of = |(number, _): &&mut (u64, Link)| *number == connection;
        if let Some((_, link)) = self.links.iter_mut().find(of) {
            link.said = None;
            link.told = 0;
        }
    }

    /// What the connections have shown since the last call about the
    /// clusters of the nodes, in the order it happened.
    pub fn take_news(&mut self) -> Vec<LinkNews> {
        std::mem::take(&mut self.news)
    }

    /// Asks the nodes `missing` anew what they say of the founding: those
    /// it waits for ([`Founding::waits_for`](crate::founding::Founding::waits_for)).
    /// To be called whenever the [news](Self::take_news) have been taken.
    ///
    /// What a node says counts only if it answers the newest question that
    /// any of its connections has an answer to. So an answer may not count,
    /// or not any more: of two connections with a node one is closed, which
    /// may be the newer one, before or after anything arrives on the other.
    /// A node that has answered on a connection and is waited for all the
    /// same is asked there again, with a new number, which makes that the
    /// newest question. Whatever the order in which two connections are
    /// opened, used and closed, every one that stays has a question that is
    /// not answered yet, or the node was heard.
    ///
    /// Asking too often does no harm. The process at the other end was there
    /// before the question, so an answer to a later one is never from a
    /// process that had ended before.
    ///
    /// With `again` a question that has no answer yet is asked again too.
    /// Nothing is known that loses one on a connection that stays; the owner
    /// does so after a long time without an answer.
    pub fn ask(&mut self, missing: &[u64], again: bool) {
        for at in 0..self.links.len() {
            let link = &self.links[at].1;
            let waited = link.peer().is_some_and(|node| missing.contains(&node));
            if waited && (again || link.answered) {
                let (order, nonce) = self.place();
                let link = &mut self.links[at].1;
                (link.order, link.nonce) = (order, nonce);
                (link.answered, link.said) = (false, None);
            }
        }
    }

    /// Forgets the connection at a place of the list.
    fn forget(&mut self, at: usize) {
        let (_, link) = self.links.remove(at);
        if let Some(theirs) = link.theirs {
            // What was heard on it goes with it, also if it was asked
            // again since.
            self.news.push(LinkNews::Lost {
                from: theirs.node,
                order: if link.heard == 0 {
                    link.order
                } else {
                    link.heard
                },
            });
        }
    }

    /// The place of a question among those that were asked, the first of
    /// every connection when it is opened, and the number that tells it from
    /// all others.
    fn place(&mut self) -> (u64, u64) {
        self.asked += 1;
        let drawn = xxh3_64_with_seed(&self.asked.to_le_bytes(), self.seed);
        (self.asked, drawn.max(1))
    }

    /// A frame of a node that has not the mark of this one, or that says
    /// what it has. `true` if it is for the shard all the same.
    fn sort_frame(
        ours: &Says,
        link: &mut Link,
        frame: (FrameKind, &[u8]),
        members: &MemberTable,
        news: &mut Vec<LinkNews>,
    ) -> Result<bool, LinkError> {
        let (kind, payload) = frame;
        let from = link.theirs.map_or(0, |theirs| theirs.node);
        if kind == FrameKind::Founding {
            if let Some(says) = link.hear(payload)? {
                let order = link.order;
                link.heard = order;
                news.push(LinkNews::Says { from, order, says });
            }
            return Ok(false);
        }
        let Some(theirs) = link.their_mark.flatten() else {
            return Ok(false);
        };
        let ours = ours.record.mark();
        // The members are what is left that says something, and they
        // follow what the node said of the founding.
        if kind != FrameKind::Members {
            return Ok(false);
        }
        let node = link.ours.node;
        let counted = MemberTable::decode(payload).is_some_and(|table| table.get(node).is_some());
        let Some(ours) = ours else {
            if counted && let Some(stage) = &link.their_stage {
                news.push(LinkNews::CountedBy(stage.clone()));
            }
            return Ok(true);
        };
        if counted && members.get(from).is_none() {
            news.push(LinkNews::Displaced { from, theirs, ours });
        }
        Err(link.fail(LinkError::Stranger { ours, theirs }))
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
        let mut link = Link::new(self.ours, expected);
        (link.order, link.nonce) = self.place();
        self.links.push((connection, link));
    }

    /// A connection is gone, or is to be forgotten.
    pub fn close(&mut self, connection: u64) {
        let number = |(number, _): &(u64, Link)| *number == connection;
        if let Some(at) = self.links.iter().position(number) {
            self.forget(at);
        }
    }

    /// The node at the other end of a connection, once it is known.
    pub fn peer(&self, connection: u64) -> Option<u64> {
        let (_, link) = self
            .links
            .iter()
            .find(|(number, _)| *number == connection)?;
        link.peer()
    }

    /// What the node at the other end of a connection said about itself,
    /// once its handshake has arrived and was accepted.
    pub fn hello(&self, connection: u64) -> Option<Hello> {
        let (_, link) = self
            .links
            .iter()
            .find(|(number, _)| *number == connection)?;
        link.theirs()
    }

    /// Bytes arrived on a connection. The frames that are complete are
    /// handed to `shard`, unless the node that sent them was removed from
    /// the shard's group; see [`Link`].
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
        if link.refused() {
            // Nothing more is kept of what such a node sends.
            return Ok(());
        }
        link.push(bytes);
        let node = match link.meet() {
            Ok(true) => link.theirs.map(|theirs| theirs.node),
            Ok(false) => return Ok(()),
            Err(error) => {
                self.forget(at);
                return Err(error);
            }
        };
        let Some(node) = node else {
            return Ok(());
        };
        if link.accepted == 0 {
            // Another connection with the node than the one before, and
            // perhaps another start of the node behind it.
            self.accepted += 1;
            link.accepted = self.accepted;
            shard.peer_changed(node);
            shard.entries_lost(node);
        }
        // The node may have been started again since it made an older
        // connection, and what is still on its way there is not what the
        // node of now says.
        let place = link.accepted;
        let from = |link: &Link| link.theirs.is_some_and(|theirs| theirs.node == node);
        let newer = |(_, link): &(u64, Link)| from(link) && link.accepted > place;
        let older = self.links.iter().any(newer);
        let link = &mut self.links[at].1;
        loop {
            let mark = self.says.record.mark();
            let same = mark.is_some() && link.their_mark.flatten() == mark;
            match link.next_frame(&shard.table) {
                Ok(Some(frame)) if same && frame.kind != FrameKind::Founding => {
                    shard.frame(frame.kind, frame.group, frame.payload);
                    if older {
                        shard.peer_changed(node);
                    }
                }
                Ok(Some(frame)) => {
                    let (kind, group) = (frame.kind, frame.group);
                    let payload = frame.payload.to_vec();
                    let frame = (kind, &payload[..]);
                    let sorted =
                        Self::sort_frame(&self.says, link, frame, &shard.table, &mut self.news);
                    match sorted {
                        // Only the members reach the shard this way.
                        Ok(true) => shard.frame(kind, group, &payload),
                        Ok(false) => {}
                        Err(error) => {
                            self.forget(at);
                            return Err(error);
                        }
                    }
                }
                Ok(None) => return Ok(()),
                Err(error) => {
                    self.forget(at);
                    return Err(error);
                }
            }
        }
    }

    /// Turns the frames of `out`, an output of `shard`, into bytes per
    /// connection ([`Output::sends`]):
    ///
    /// * the handshake of every connection that has not sent it;
    /// * what the node says of the founding of its cluster
    ///   ([`FrameKind::Founding`]), behind the handshake and again when it
    ///   changes;
    /// * the members of the shard's group ([`FrameKind::Members`]) on
    ///   every connection that has not sent them as they are now: behind
    ///   the handshake, and again after every change;
    /// * the frames for a node on the newest connection to that node.
    ///   Frames for a node without a connection are dropped; the protocol
    ///   sends again what matters.
    ///
    /// A connection to a node that was removed from the group is named in
    /// [`Output::closes`] and forgotten here, with the members as the last
    /// thing sent on it.
    pub fn route<T>(&mut self, out: &mut Output<T>, shard: &Shard<T>) {
        let (group, version, members) = (shard.shard(), shard.table_version, &shard.table);
        self.links.retain_mut(|(connection, link)| {
            let mut bytes = Vec::new();
            link.greet(&mut bytes);
            link.say(&mut bytes, group, self.says_version, &self.says);
            link.tell(&mut bytes, group, version, members);
            if !bytes.is_empty() {
                out.sends.push((*connection, bytes));
            }
            let removed = |node: u64| members.standing(node) == Standing::Removed;
            let close = link.peer().is_some_and(removed);
            if close {
                out.closes.push(*connection);
                if let Some(theirs) = link.theirs {
                    self.news.push(LinkNews::Lost {
                        from: theirs.node,
                        order: link.order,
                    });
                }
            }
            !close
        });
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
    /// many as the node has. `seed` is that of [`Links::new`].
    pub fn new(shards: Vec<Shard<T>>, seed: u64) -> Self {
        for (number, shard) in shards.iter().enumerate() {
            assert_eq!(shard.shard() as usize, number, "shards in order");
            assert_eq!(shard.config().node.shards as usize, shards.len());
        }
        Self {
            view: NodeView::new(shards.len() as u32),
            shards: shards
                .into_iter()
                .map(|shard| {
                    let seed = seed.wrapping_add(shard.shard().into());
                    let links = Links::new(shard.config().hello(), seed);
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

    /// The tick interval has passed, for one shard.
    pub fn tick_shard(&mut self, shard: u32) {
        self.shards[shard as usize].0.tick(&self.view);
    }

    /// [`tick`](Self::tick) with what [`Shard::tick_with`] says, and the
    /// shard that says it.
    pub fn tick_with(&mut self, about_to: &mut dyn FnMut(u32, &MemberChange)) {
        for (shard, _) in &mut self.shards {
            let number = shard.shard();
            shard.tick_with(&self.view, &mut |change| about_to(number, change));
        }
    }

    /// Says on which connections the frames of an output of a shard go;
    /// see [`Links::route`].
    pub fn route(&mut self, shard: u32, out: &mut Output<T>) {
        let (shard, links) = &mut self.shards[shard as usize];
        links.route(out, shard);
    }

    /// Bytes arrived on a connection of a shard; see [`Links::received`].
    pub fn received(&mut self, shard: u32, connection: u64, bytes: &[u8]) -> Result<(), LinkError> {
        let (shard, links) = &mut self.shards[shard as usize];
        links.received(connection, bytes, shard)
    }

    /// The connection of a shard to `node` has ended; see
    /// [`Shard::peer_lost`]. The owner still closes it with
    /// [`Links::close`].
    pub fn peer_lost(&mut self, shard: u32, node: u64) {
        self.shards[shard as usize].0.peer_lost(node);
    }

    /// Ends an iteration of a shard ([`Shard::finish`]) and says on which
    /// connections its frames go ([`Links::route`]).
    pub fn finish(&mut self, shard: u32, now_ms: u64, out: &mut Output<T>) -> Result<(), Fatal> {
        let (shard, links) = &mut self.shards[shard as usize];
        let result = shard.finish(now_ms, out);
        links.route(out, shard);
        result
    }
}

#[cfg(test)]
mod tests;
