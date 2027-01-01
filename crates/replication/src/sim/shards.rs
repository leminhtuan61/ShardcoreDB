//! The shards of a node, as the server will drive them, as a node of the
//! simulation.
//!
//! [`ShardNode`] is the owner that [`crate::shard`] expects, with the
//! simulation in the place of the kernel. Everything a replica decides is
//! decided by the [`Shard`]s it holds; this module only carries bytes and
//! events between them and the simulated world:
//!
//! * **Time.** The node's tick, drawn from its monotonic clock, is the
//!   tick of every shard. The election timeouts follow from the seed the
//!   node is started with. The time of an entry is the node's wall clock.
//! * **The disk.** A shard's log is a file per segment. At the start the
//!   node hands what the files hold to [`Shard::open`] and does what the
//!   [`Start`] says; later it writes
//!   [`Output::wal`](crate::shard::Output::wal) where the shard says,
//!   syncs when asked, and reports each completion. A failed write or
//!   sync, or a write that ended early, is reported to the shard, which
//!   stops ([`Shard::wal_failed`]); the node goes on for the rest of its
//!   tick, with whatever its disk still completes, and then ends and
//!   starts over from the disk. A node that cannot read a file when it
//!   starts ends at once, and so does a node with a log that a shard will
//!   not open ([`OpenError`]): one that is damaged where it had been
//!   synced. Such a node ends again every time it is started ([`refusal`]
//!   says why); nothing in the simulation repairs its files.
//! * **Snapshots.** A snapshot of a shard is its [`KvStore`] as bytes
//!   behind what the snapshot stands for, with a checksum at the end, in a
//!   file of its own that is written in one piece and synced. It counts
//!   from the moment the sync is done; a file that a crash cut short does
//!   not read back and is passed over at the start, where the store is
//!   loaded from the newest one that does. A snapshot that another node
//!   sends is collected in memory, written and synced the same way, and
//!   then loaded, which takes as long as another sync.
//! * **The directory.** The node syncs the directory when it starts, and
//!   before it creates a file, of a segment or of a snapshot, under a name
//!   that it has removed since. A file of that name may be one that did
//!   not read back at the start, or a snapshot that was given up, and a
//!   power loss that undoes the removal puts the old file back under the
//!   name, in the place of the new one, however well the new one was
//!   synced.
//! * **The network**, in one of two ways ([`Transport`]). Either every
//!   packet is a connection of its own, with the handshake in front of its
//!   frames, so that the protocol sees every loss, duplicate and
//!   reordering of the simulated network; or packets carry the bytes of
//!   lasting connections ([`Links`](crate::shard::Links)), numbered so
//!   that a packet that is missing or out of order is noticed and ends the
//!   connection, as a transport would, and a new one begins with a new
//!   handshake.
//! * **Applying.** The node applies as many entries per iteration as the
//!   shard hands out ([`ShardNodeConfig::apply_entries`],
//!   [`ShardNodeConfig::apply_bytes`]) and goes on at once while more are
//!   waiting. At a tick after which it has applied operations it may hold
//!   apply for a few ticks ([`ShardNodeConfig::hold_permille`]), as an
//!   owner does whose store cannot take more for a while.
//! * **The store's time.** A node whose shard has had no write for a
//!   while asks for an entry of nothing but the time
//!   ([`ShardNodeConfig::time_entries`]), a few times after the last
//!   operation it applied, so that a group without clients comes to rest.
//! * **Syncing less.** With [`ShardNodeConfig::lazy_sync`] the node syncs
//!   the log at once only where the shard says that it must
//!   ([`Output::must_sync`](crate::shard::Output::must_sync)) and
//!   otherwise at some of its ticks. What it acknowledged in between is
//!   lost with the power, and only then; a vote is not.
//! * **Members.** A node writes down how it was first started, with the
//!   members the group began with or to join a group ([`Boot::join`]), in
//!   a file of its own, and goes by that file at every later start; the
//!   members of today are in its snapshots and its logs. An operator
//!   changes them with [`ShardNode::change_members`], which is the part of
//!   the owner in it: it takes a change on the node that leads shard 0,
//!   one at a time, and says when every shard of the node has made it. A
//!   node that every one of its shards finds removed ends
//!   ([`ShardNodeConfig::leave_ticks`]); until then the groups that have
//!   not made the removal count it, and it stays for as long as that
//!   takes, as a server does. A shard of it may never learn of the
//!   removal, because the others have stopped talking to the node; it is
//!   then the operator who stops it, once every member that stays has
//!   the removal ([`Operator::retire`](super::members::Operator::retire)).
//!   With a connection per packet nobody
//!   is told the members behind a handshake, so a node that drops the
//!   packet of a removed node answers with its members. A member that
//!   asks for no votes and hears nothing calls the others now and then
//!   ([`KNOCK_TICKS`]), which gets it that answer, or the members behind
//!   the handshake of a lasting connection.
//! * **The founding.** With [`ShardNodeConfig::founding`] the nodes found
//!   their cluster before its first election, as servers do
//!   ([`crate::founding`]): a node keeps what it has of the founding in a
//!   file ([`FOUNDING_FILE`]), which it replaces as a whole, its shards
//!   wait until the file says that the cluster is founded, and a node that
//!   joins waits until it was told whose member it is. That takes lasting
//!   connections: a packet that is a connection of its own cannot answer
//!   anything. Without, a node that starts for the first time is a member
//!   from the first moment, and one whose disk was emptied is told that
//!   it came back.
//! * **Threads.** A server gives each shard a thread of its own, which
//!   takes what has arrived, hands it to the shard and ends the pass with
//!   one [`Shard::finish`]. Two things follow from that, and the node does
//!   both when its settings say so:
//!   * requests can be handed in after the pass has ended
//!     ([`ShardNodeConfig::late_permille`]), as a server does for a
//!     connection that was paused and has room again. They wait in the
//!     shard, with whatever happens to it meanwhile, until the next
//!     `finish`;
//!   * a thread can be kept from running
//!     ([`ShardNodeConfig::stall_permille`]), for less than a tick or for
//!     several election timeouts, while the threads of the other shards
//!     go on. What arrives for its shard meanwhile waits. When it runs
//!     again it takes all of it in one pass, with one `finish` at the
//!     end, and gives the ticks that were due in one of the two ways a
//!     server has done it ([`Ticks`]).
//!
//!   The simulation stalls whole nodes as well; the node counts its ticks
//!   by the same rule then.
//! * **Clients.** A request is an append to a key or a read of a key
//!   ([`Request`]), and several may arrive together, as a pipeline does.
//!   Each goes to the shard of its key ([`shard_of`]) as a write or a
//!   read, with a ticket that says which request it is. The steps a shard
//!   hands out are run against a [`KvStore`] per shard and answered. The
//!   reply to an append holds the element that the store appended for
//!   it, so that a reply that is another request's shows.
//!
//! The checks of a [`World`](super::World) look at one log per node. A
//! node with several shards shows them the log of one shard
//! ([`ShardNodeConfig::checked_shard`]); the logs of all shards are
//! checked by [`ShardCheckers`](super::every_shard::ShardCheckers), and
//! what the shards do is seen by the clients, whose history covers all
//! keys.
//!
//! [`Fault`] makes the node break one of the rules an owner has to keep,
//! to see whether the checks notice.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use xxhash_rust::xxh3::xxh3_64;

use raft::eraftpb::MessageType;
use raft::protocompat::PbMessage;

use crate::commit::ClientError;
use crate::entry::{Entry, OpKind};
use crate::founding::{Founding, Mark, Record};
use crate::group::{Began, Committed, ConfChange, Group, Message, Role, silent};
use crate::log::ENTRY_OVERHEAD;
use crate::members::{Follow, Member, MemberChange, MemberRole, MemberTable, Standing};
use crate::node::{NodeConfig, NodeReport};
use crate::peer::{Frame, FrameKind};
use crate::shard::{
    ChangeError, Do, Fatal, Link, LinkNews, Load, NodeShards, OpenError, Refusal, Shard,
    ShardConfig, SnapshotMeta, Start, Stats,
};
use crate::ticks::{Due, Ticker};
use crate::wal::SnapshotMark;

use super::history::{Action, History, Outcome};
use super::store::Op;
use super::world::ClientEvent;
use super::{Boot, Disk, EntryId, Input, KvStore, Node, NodeId, Now, Output, Replica, Rng, View};

/// What the completion of a disk operation means. The token of an
/// operation is the place of its meaning in the node's table; 0 for an
/// operation whose completion says nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Done {
    /// The file of a segment of a shard's log is written up to an offset.
    Written { shard: u32, segment: u64, end: u64 },
    /// The file is synced up to an offset.
    Synced { shard: u32, segment: u64, end: u64 },
    /// The same for the first file of a log that the disk does not say was
    /// made.
    Made { shard: u32, segment: u64, end: u64 },
    /// The snapshot that a shard asked for is on the disk.
    Kept { shard: u32, index: u64 },
    /// The snapshot that another node sent is on the disk; `serial` says
    /// which of the snapshots that arrived it is.
    Stored { shard: u32, serial: u64 },
    /// The store holds the snapshot that another node sent.
    Loaded { shard: u32, serial: u64 },
    /// The file that says that a shard has caught up is on the disk.
    Recorded { shard: u32 },
    /// The file of the founding is replaced.
    Founding,
}

/// The token of an operation whose completion says nothing.
const NOTHING: u64 = 0;

/// The file a node keeps a segment of the log of a shard in.
pub fn segment_file(shard: u32, segment: u64) -> String {
    format!("wal-{shard}-{segment:08}")
}

/// The file a node keeps the snapshot of a shard in that ends at `index`.
pub fn snapshot_file(shard: u32, index: u64) -> String {
    format!("snap-{shard}-{index:016}")
}

/// The file a node keeps the members in that it was first started with.
pub const MEMBERS_FILE: &str = "members";

/// The file with which a node that joined, or came back empty, says that a
/// shard has caught up: the shard is started as one that has not
/// ([`ShardConfig::began`]) while the file is not there, or not whole.
pub fn caught_up_file(shard: u32) -> String {
    format!("caught-up-{shard}")
}

/// The file with which a node says that the log of a shard was made: it is
/// synced before the shard is told that its log is, and so before the shard
/// votes or answers anybody. A node that has it and finds no log of the
/// shard has lost it, and does not start.
pub fn opened_file(shard: u32) -> String {
    format!("opened-{shard}")
}

/// What [`opened_file`] holds.
const OPENED: &[u8] = b"opened";

/// Whether the disk says that the log of `shard` was made.
fn log_made(disk: &Disk, shard: u32) -> bool {
    disk.read(&opened_file(shard)) == Some(OPENED)
}

/// Whether `file` is one of those that a server keeps in the directory of
/// `shard`: its log and its snapshots.
pub fn in_directory_of(shard: u32, file: &str) -> bool {
    numbered(file, "wal", shard).is_some() || numbered(file, "snap", shard).is_some()
}

/// What [`caught_up_file`] holds.
const CAUGHT_UP: &[u8] = b"caught up";

/// Whether the disk says that `shard` has caught up.
pub fn caught_up(disk: &Disk, shard: u32) -> bool {
    disk.read(&caught_up_file(shard)) == Some(CAUGHT_UP)
}

/// The file a node keeps the founding of its cluster in, and the one it
/// writes before it gives it that name.
pub const FOUNDING_FILE: &str = "founding";
const FOUNDING_NEXT: &str = "founding.next";

/// What the disk of a node holds of the founding of its cluster; `None` if
/// the node never started.
pub fn founding_record(disk: &Disk) -> Option<Record> {
    Some(founding_file(disk)?.0)
}

/// The same, and whether the node does not know who the founders are
/// ([`Founding::unsure`]): what it was started with then counts for nothing.
fn founding_file(disk: &Disk) -> Option<(Record, bool)> {
    let (body, checksum) = disk.read(FOUNDING_FILE)?.split_last_chunk::<8>()?;
    if xxh3_64(body) != u64::from_le_bytes(*checksum) {
        return None;
    }
    let (record, rest) = Record::decode(body)?;
    Some((record, rest == [1]))
}

/// Starts replacing the file of the founding.
fn write_founding(record: &Record, unsure: bool, token: u64, out: &mut Output<Packet>) {
    let mut bytes = Vec::new();
    record.encode(&mut bytes);
    bytes.push(u8::from(unsure));
    let checksum = xxh3_64(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    out.truncate(NOTHING, FOUNDING_NEXT, 0);
    out.write(NOTHING, FOUNDING_NEXT, 0, bytes);
    out.sync(NOTHING, FOUNDING_NEXT);
    out.rename(NOTHING, FOUNDING_NEXT, FOUNDING_FILE);
    out.sync_dir(token);
}

/// How the shards of a node start whose disk holds `record`, as far as
/// they have not caught up since: `None` for a founder, which has nothing
/// to catch up with.
fn began(
    id: NodeId,
    members: &MemberTable,
    record: &Record,
    unsure: bool,
    emptied: bool,
) -> Option<Began> {
    match members.is_empty() {
        true if !unsure => Some(Began::Join),
        false if record.founder_of(id as u64 + 1) => None,
        // One of the first nodes of a cluster without a mark.
        false if record.mark() == Some(Mark::NONE) && !emptied => None,
        _ => Some(Began::Back),
    }
}

/// The address of a node, as far as a simulation has addresses: a name
/// for the machine it runs on.
pub fn address(node: NodeId) -> String {
    format!("machine-{node}")
}

/// The members a group of `founders` nodes begins with: every one of them
/// votes.
pub fn founding(founders: usize) -> MemberTable {
    let member = |node: NodeId| Member {
        id: node as u64 + 1,
        role: MemberRole::Voter,
        address: address(node),
    };
    MemberTable::new(0, 0, (0..founders).map(member).collect()).expect("distinct ids")
}

/// The members a node is first started with, as the bytes of its file: the
/// table and a checksum of it.
fn encode_first(members: &MemberTable) -> Vec<u8> {
    let mut out = members.to_bytes();
    let checksum = xxh3_64(&out);
    out.extend_from_slice(&checksum.to_le_bytes());
    out
}

/// The members the node of this disk was first started with; `None` if
/// the disk does not say: the node never started, or went down before
/// the file was whole.
pub fn first_members(disk: &Disk) -> Option<MemberTable> {
    let (body, checksum) = disk.read(MEMBERS_FILE)?.split_last_chunk::<8>()?;
    (xxh3_64(body) == u64::from_le_bytes(*checksum)).then(|| MemberTable::decode(body))?
}

/// The members a node goes by when its disk does not say how it was
/// first started: none for a node that joins, and otherwise those the
/// group began with, and the node itself if it is not one of them; or
/// `peers`, if it is told that.
fn first_start(id: NodeId, founders: usize, join: bool, peers: Option<&[u64]>) -> MemberTable {
    if join {
        return MemberTable::default();
    }
    if let Some(peers) = peers {
        let member = |id: &u64| Member {
            id: *id,
            role: MemberRole::Voter,
            address: address(*id as NodeId - 1),
        };
        return MemberTable::new(0, 0, peers.iter().map(member).collect()).expect("distinct ids");
    }
    let mut members = founding(founders).members().to_vec();
    if id >= founders {
        members.push(Member {
            id: id as u64 + 1,
            role: MemberRole::Voter,
            address: address(id),
        });
    }
    MemberTable::new(0, 0, members).expect("distinct ids")
}

/// A checksum of a store and of the members of its group, once an entry
/// has made them: those a group begins with are in no entry, and a node
/// that joins has none before the first change it applies.
fn digest_of(store: &KvStore, members: &MemberTable) -> u64 {
    let mut bytes = store.digest().to_le_bytes().to_vec();
    if members.epoch() > 0 {
        members.encode(&mut bytes);
    }
    xxh3_64(&bytes)
}

/// The settings of a shard of node `id`, which was first started with
/// `members`.
fn settings(
    id: NodeId,
    members: &MemberTable,
    seed: u64,
    config: &ShardNodeConfig,
    shard: u32,
) -> ShardConfig {
    let mut node = NodeConfig::with_members(id as u64 + 1, members.clone(), config.shards);
    node.election_ticks = config.election_ticks;
    node.shard_election_ticks = config.shard_election_ticks;
    node.heartbeat_ticks = config.heartbeat_ticks;
    node.election_seed = Some(seed);
    ShardConfig {
        cluster: 1,
        shard_layout: 0x5eed,
        snapshot_format: 1,
        max_message_bytes: config.max_message_bytes,
        max_under_way_bytes: config.max_under_way_bytes,
        admit_leading: config.admit_early,
        snapshot_bytes: config.snapshot_bytes,
        keep_bytes: config.keep_bytes,
        snapshot_chunk_bytes: config.snapshot_chunk_bytes,
        apply_entries: config.apply_entries,
        apply_bytes: config.apply_bytes,
        max_backlog: config.max_backlog,
        sync_entries: !config.lazy_sync,
        ..ShardConfig::new(node, shard)
    }
}

/// The segment files of the log of `shard` on a disk, by their numbers,
/// with what they hold.
fn segments_of(disk: &Disk, shard: u32) -> Vec<(u64, &[u8])> {
    let mut segments: Vec<(u64, &[u8])> = disk
        .files()
        .filter_map(|name| Some((numbered(name, "wal", shard)?, disk.read(name)?)))
        .collect();
    segments.sort_unstable_by_key(|(segment, _)| *segment);
    segments
}

/// The shard and the segment that a file of a log is of.
fn segment_of(file: &str) -> Option<(u32, u64)> {
    let (shard, segment) = file.strip_prefix("wal-")?.split_once('-')?;
    Some((shard.parse().ok()?, segment.parse().ok()?))
}

/// A shard's refusal to open its log, with the node and the file that
/// does not read in front.
fn refused(id: NodeId, shard: u32, segments: &[(u64, &[u8])], error: &OpenError) -> String {
    let at = match error {
        OpenError::Settings(error) => panic!("node {id}, shard {shard}: {error}"),
        OpenError::Damaged { file, .. } => *file,
        _ => 0,
    };
    match segments.get(at) {
        Some((segment, _)) => {
            let file = segment_file(shard, *segment);
            format!("node {id}, file {file}: {error}")
        }
        None => format!("node {id}, shard {shard}: {error}"),
    }
}

/// Why node `id` of a group of `nodes` nodes does not start from what
/// `disk` holds: the refusal of the first shard that will not open its
/// log, which names the node, the file and where the file does not read.
/// `None` if every shard opens its log.
pub fn refusal(id: NodeId, nodes: usize, config: &ShardNodeConfig, disk: &Disk) -> Option<String> {
    let members = first_members(disk).unwrap_or_else(|| first_start(id, nodes, false, None));
    (0..config.shards).find_map(|shard| {
        let settings = settings(id, &members, 0, config, shard);
        // The snapshot the node would load its store from.
        let base = disk
            .files()
            .filter_map(|name| Some((numbered(name, "snap", shard)?, disk.read(name)?)))
            .filter_map(|(index, bytes)| Some((index, decode_snapshot(bytes)?.0)))
            .filter(|(index, meta)| meta.mark.index == *index)
            .max_by_key(|(index, _)| *index)
            .map(|(_, meta)| meta);
        let segments = segments_of(disk, shard);
        let held: Vec<&[u8]> = segments.iter().map(|(_, bytes)| *bytes).collect();
        let opened: Result<(Shard<()>, Start), _> =
            Shard::open(settings, base.as_ref(), &held, &silent());
        opened
            .err()
            .map(|error| refused(id, shard, &segments, &error))
    })
}

/// The number at the end of the name of a file of `shard` that begins
/// with `kind`.
fn numbered(name: &str, kind: &str, shard: u32) -> Option<u64> {
    let rest = name.strip_prefix(kind)?.strip_prefix('-')?;
    let (of, number) = rest.split_once('-')?;
    (of.parse() == Ok(shard)).then(|| number.parse().ok())?
}

/// A snapshot as the bytes of its file: the index and the term it ends
/// at, its time and the length of the member table (8 bytes each,
/// little-endian), the member table, the store, and a checksum of all of
/// that.
pub fn encode_snapshot(meta: &SnapshotMeta, store: &KvStore) -> Vec<u8> {
    let mut out = Vec::new();
    let members = meta.members.to_bytes();
    let length = members.len() as u64;
    for value in [meta.mark.index, meta.mark.term, meta.now_ms, length] {
        out.extend_from_slice(&value.to_le_bytes());
    }
    out.extend_from_slice(&members);
    out.extend_from_slice(&store.to_bytes());
    let checksum = xxh3_64(&out);
    out.extend_from_slice(&checksum.to_le_bytes());
    out
}

/// Reads the bytes of a snapshot file back; `None` if they are not a
/// whole snapshot.
pub fn decode_snapshot(bytes: &[u8]) -> Option<(SnapshotMeta, KvStore)> {
    let (body, checksum) = bytes.split_last_chunk::<8>()?;
    if xxh3_64(body) != u64::from_le_bytes(*checksum) {
        return None;
    }
    let mut rest = body;
    let mut number = || {
        let (value, after) = rest.split_first_chunk::<8>()?;
        rest = after;
        Some(u64::from_le_bytes(*value))
    };
    let (index, term, now_ms, length) = (number()?, number()?, number()?, number()?);
    let (members, rest) = rest.split_at_checked(usize::try_from(length).ok()?)?;
    let members = MemberTable::decode(members)?;
    let store = KvStore::from_bytes(rest)?;
    let meta = SnapshotMeta {
        mark: SnapshotMark { index, term },
        members,
        now_ms,
    };
    (store.applied() == index).then_some((meta, store))
}

/// The shard a key belongs to on a node with `shards` shards.
pub fn shard_of(key: &[u8], shards: u32) -> u32 {
    (xxh3_64(key) % u64::from(shards)) as u32
}

/// How long a node waits for a packet that is missing from a lasting
/// connection before it gives the connection up, in ticks.
pub const GAP_TICKS: u64 = 3;

/// For how many ticks a node waits for the first packet on a lasting
/// connection that it has sent on, before it gives the connection up as
/// one that was never made.
pub const CONNECT_TICKS: u64 = 10;

/// How far behind a node with [`Fault::ReadBeforeApplied`] applies, in
/// milliseconds of its clock: longer than an election takes.
pub const LATE_MS: u64 = 3_000;

/// After how many ticks without a packet for a shard a member that does
/// not vote calls the other nodes.
pub const KNOCK_TICKS: u64 = 10;

/// Most ticks made up for at once after a stall.
const MAX_TICKS: u64 = 100;

/// The longest a thread is kept from running, in election timeouts of
/// the first shard.
pub const MAX_STALL_ELECTIONS: u64 = 4;

/// The longest a node holds apply, in ticks.
pub const MAX_HOLD_TICKS: u64 = 8;

/// The longest a node keeps back the frames of a shard for which a
/// snapshot arrives, in ticks: longer than the shortest election timeout
/// of the default settings.
pub const MAX_WAIT_TICKS: u64 = 15;

/// How many entries of nothing but the time a node asks for after the
/// last operation it applied.
const TIME_ENTRIES: u32 = 3;

/// How far the store's time is behind the node's clock when the node
/// asks for such an entry, in milliseconds.
const TIME_BEHIND_MS: u64 = 250;

/// A rule that a node leaves out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// None: the node as it should be.
    None,
    /// The node reports the bytes of the log as synced when it has only
    /// handed them to the disk, so that votes and acknowledgements leave
    /// before the sync.
    SendBeforePersist,
    /// A node that starts acts on the log it read back without syncing it
    /// first.
    SkipStartSync,
    /// A node that starts leaves what a crash left behind the last valid
    /// record of its log where it is, and goes on writing behind it.
    KeepTornTail,
    /// A write is acknowledged when it is proposed, not when it is
    /// applied.
    AckBeforeCommit,
    /// A member that believes it leads answers a read from its store at
    /// once, without a read index and without waiting for the writes
    /// before it.
    LocalRead,
    /// A snapshot is reported as kept when its file is written and not
    /// synced, so that the log is cut short behind a snapshot that a power
    /// loss can still take.
    CutBeforeDurable,
    /// A snapshot that another node sent is reported as loaded when its
    /// last bytes have arrived, before the store holds it.
    StepBeforeLoaded,
    /// A write whose outcome is unknown, because a snapshot covers the
    /// entry it was proposed in, is answered as done.
    AckCoveredWrite,
    /// A member whose store is being replaced by a snapshot answers a read
    /// from what the store holds at that moment.
    ReadWhileLoading,
    /// The node applies entries [`LATE_MS`] after the shard hands them
    /// out, and answers reads at once: before its store has come as far as
    /// their read index.
    ReadBeforeApplied,
    /// A write or a sync that failed, or a write that ended early, is
    /// reported to the shard as done, and the node goes on.
    TrustFailedDisk,
    /// A node that syncs its log only now and then
    /// ([`ShardNodeConfig::lazy_sync`]) does the same with a new term or
    /// vote: it reports them as synced when they are written.
    VoteBeforeSync,
    /// The node hands a change of the members to shard 0 while another of
    /// its shards has not made the change before.
    ChangeBeforeFollowed,
    /// The node ends when shard 0 finds that it was removed, while another
    /// of its shards has not made the removal.
    LeaveBeforeFollowed,
    /// A node does not look at how it was started: its shards vote and
    /// ask to be elected from the first moment, also on a disk that held
    /// nothing, where the node may have had a log before.
    ForgetEmptyStart,
    /// A node that finds no log of a shard opens the shard as one that
    /// never ran, also if its disk says that the log was made.
    ForgetOpened,
    /// A node does not start if a snapshot of one of its shards says that
    /// the node was removed from the group, although another of its
    /// shards has not made the removal.
    RefuseRemovedSnapshot,
    /// A write that was answered with the request to try again, because
    /// it was not proposed, is handed to the shard once more when the
    /// node next leads, and the client hears nothing of it.
    ProposeRefused,
    /// A write is answered with the reply to the write that the shard
    /// executed before it.
    ReplyOfTheLast,
}

/// How a thread that was kept from running gives the ticks that were due
/// meanwhile.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ticks {
    /// All of them at once, before it takes what has arrived: what a
    /// server did earlier, and what another owner of a shard may do.
    MadeUp,
    /// One, after it has taken what has arrived; the others are dropped.
    /// The rule of a server ([`Ticker`]).
    OneLate,
}

/// How the frames of a shard travel between two nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transport {
    /// Every packet is a connection of its own: the handshake, then the
    /// frames. The receiver reads it as it would read a connection, in
    /// two pieces. What the simulated network loses, repeats or delivers
    /// late reaches the protocol as it is.
    Datagram,
    /// Packets carry the bytes of a lasting connection per shard and pair
    /// of nodes, each with the number of the connection and its place in
    /// it. The receiver puts them back in order and drops duplicates. A
    /// packet that stays missing for [`GAP_TICKS`] ticks ends the
    /// connection for the node that waits, which begins the next one; the
    /// other node follows. The protocol sees no duplicate and nothing out
    /// of order, and loses whatever was on its way when a connection
    /// ended.
    Stream,
}

/// The settings of the nodes of a simulation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardNodeConfig {
    /// The tick interval the simulation runs with, in milliseconds.
    pub tick_ms: u64,
    /// Number of shards of a node, each replicated by a group of its own.
    pub shards: u32,
    /// The shard whose log the node shows to the checks of the simulation.
    pub checked_shard: u32,
    /// See [`NodeConfig::election_ticks`].
    pub election_ticks: usize,
    /// See [`NodeConfig::shard_election_ticks`].
    pub shard_election_ticks: usize,
    /// See [`NodeConfig::heartbeat_ticks`].
    pub heartbeat_ticks: usize,
    /// See [`ShardConfig::max_message_bytes`]. Small, so that catching a
    /// follower up takes several messages.
    pub max_message_bytes: u64,
    /// See [`ShardConfig::max_under_way_bytes`]. Small, so that a follower
    /// that is behind gets to it.
    pub max_under_way_bytes: u64,
    /// See [`ShardConfig::admit_leading`].
    pub admit_early: bool,
    /// How frames travel.
    pub transport: Transport,
    /// See [`ShardConfig::snapshot_bytes`].
    pub snapshot_bytes: u64,
    /// See [`ShardConfig::keep_bytes`].
    pub keep_bytes: u64,
    /// See [`ShardConfig::snapshot_chunk_bytes`]. Small, so that a
    /// snapshot takes several frames.
    pub snapshot_chunk_bytes: usize,
    /// See [`ShardConfig::apply_entries`].
    pub apply_entries: usize,
    /// See [`ShardConfig::apply_bytes`].
    pub apply_bytes: usize,
    /// See [`ShardConfig::max_backlog`].
    pub max_backlog: u64,
    /// The chance in a thousand that a node begins to hold apply at a
    /// tick after which it has applied an operation, for 1 to
    /// [`MAX_HOLD_TICKS`] ticks.
    pub hold_permille: u32,
    /// The chance in a thousand that a node, at a tick before which
    /// bytes of a snapshot arrived for a shard, begins to keep back the
    /// frames of that shard for 1 to [`MAX_WAIT_TICKS`] ticks, as an
    /// owner does that loads what it has of the snapshot before it takes
    /// more. It
    /// says so at every such tick ([`Shard::snapshot_waits`]) and takes
    /// what arrived meanwhile when the ticks have passed.
    pub wait_permille: u32,
    /// The node asks for entries of nothing but the time while a shard
    /// has no writes.
    pub time_entries: bool,
    /// The node syncs its log at once only where it must, and otherwise
    /// at every other tick or so ([`ShardConfig::sync_entries`] is off).
    pub lazy_sync: bool,
    /// For how many ticks a node goes on after its shards have found that
    /// the node was removed from the cluster, before it ends.
    pub leave_ticks: u64,
    /// The chance in a thousand that the requests of one arrival are
    /// handed to their shard after its pass has ended: no
    /// [`Shard::finish`] follows, and they wait for the next one.
    pub late_permille: u32,
    /// The chance in a thousand that the thread of a shard is kept from
    /// running once it has been handed the requests of an arrival, for 1
    /// ms to [`MAX_STALL_ELECTIONS`] election timeouts.
    pub stall_permille: u32,
    /// How the ticks are given that were due while a thread, or the
    /// node, was kept from running.
    pub ticks: Ticks,
    /// The nodes found their cluster before its first election; needs
    /// [`Transport::Stream`].
    pub founding: bool,
    /// The cluster was begun before there were marks: its first nodes find
    /// that it is founded, and with whom, and no mark
    /// ([`Record::unmarked`]).
    pub unmarked: bool,
    /// The rule to break.
    pub fault: Fault,
}

impl Default for ShardNodeConfig {
    /// One shard, ticks of 100 ms, an election after 10 to 19 of them (25
    /// to 49 for shards other than the first), a heartbeat every tick, 512
    /// bytes of entries per message, requests taken when the shard is
    /// served, a connection per packet, no snapshot before the log has
    /// 1 GiB (never, in a simulation), snapshots sent 256 bytes at a time,
    /// the bounds of [`ShardConfig::new`] on what is applied and on what
    /// waits to be, apply never held, no entries for the time alone,
    /// everything synced, a removed node that ends at its next tick,
    /// requests that are followed by the end of the pass, threads that
    /// always run, one tick per timer as a server gives them, no founding,
    /// and no fault.
    fn default() -> Self {
        Self {
            tick_ms: 100,
            shards: 1,
            checked_shard: 0,
            election_ticks: 10,
            shard_election_ticks: 25,
            heartbeat_ticks: 1,
            max_message_bytes: 512,
            max_under_way_bytes: 1024,
            admit_early: false,
            transport: Transport::Datagram,
            snapshot_bytes: 1 << 30,
            keep_bytes: 0,
            snapshot_chunk_bytes: 256,
            apply_entries: 1024,
            apply_bytes: 1 << 20,
            max_backlog: 4096,
            hold_permille: 0,
            wait_permille: 0,
            time_entries: false,
            lazy_sync: false,
            leave_ticks: 0,
            late_permille: 0,
            stall_permille: 0,
            ticks: Ticks::OneLate,
            founding: false,
            unmarked: false,
            fault: Fault::None,
        }
    }
}

/// What a packet is, apart from its bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacketKind {
    /// Bytes of a connection.
    Data,
    /// The answer to a packet of a connection that the sender of this one
    /// has left behind: `connection` is the one it is in now.
    Behind,
}

/// What travels between two nodes: bytes of a connection of one shard.
#[derive(Clone, PartialEq, Eq)]
pub struct Packet {
    /// The shard.
    pub shard: u32,
    /// With [`Transport::Stream`], the number of the connection between
    /// the two nodes for this shard; 0 otherwise.
    pub connection: u64,
    /// With [`Transport::Stream`], how many packets the sender sent on
    /// the connection before this one; 0 otherwise.
    pub sequence: u64,
    /// With [`Transport::Stream`], which start of the sender this is, in
    /// ascending order; 0 otherwise. A connection ends with the process.
    pub life: u64,
    /// What the packet is.
    pub kind: PacketKind,
    /// The bytes: a handshake, frames, or both.
    pub bytes: Vec<u8>,
}

impl std::fmt::Debug for Packet {
    /// The length and a checksum of the bytes: enough to tell two packets
    /// apart in a trace.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "shard {} connection {} packet {} {:?} {} bytes {:016x}",
            self.shard,
            self.connection,
            self.sequence,
            self.kind,
            self.bytes.len(),
            xxh3_64(&self.bytes)
        )
    }
}

/// What a client asks of a node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    /// A number that no other request of the run has.
    pub id: u64,
    /// What is asked.
    pub action: Action,
}

impl Request {
    /// Appends the request to `out`: the id (8 bytes, little-endian), a
    /// kind byte, the length of the key (4), the key, the length of the
    /// element (4), the element.
    pub fn encode(&self, out: &mut Vec<u8>) {
        let (kind, key, element): (u8, &[u8], &[u8]) = match &self.action {
            Action::Append { key, element } => (1, key, element),
            Action::Read { key } => (2, key, &[]),
        };
        out.extend_from_slice(&self.id.to_le_bytes());
        out.push(kind);
        for part in [key, element] {
            out.extend_from_slice(&(part.len() as u32).to_le_bytes());
            out.extend_from_slice(part);
        }
    }

    /// Reads the requests that were encoded one after the other into
    /// `bytes`; `None` if that is not what `bytes` holds.
    pub fn decode_all(mut bytes: &[u8]) -> Option<Vec<Self>> {
        let mut requests = Vec::new();
        while !bytes.is_empty() {
            let (id, rest) = bytes.split_first_chunk::<8>()?;
            let (&kind, rest) = rest.split_first()?;
            let (key, rest) = take_part(rest)?;
            let (element, rest) = take_part(rest)?;
            let action = match kind {
                1 => Action::Append { key, element },
                2 if element.is_empty() => Action::Read { key },
                _ => return None,
            };
            requests.push(Self {
                id: u64::from_le_bytes(*id),
                action,
            });
            bytes = rest;
        }
        Some(requests)
    }
}

fn take_part(bytes: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    let (len, rest) = bytes.split_first_chunk::<4>()?;
    let len = u32::from_le_bytes(*len) as usize;
    (rest.len() >= len).then(|| (rest[..len].to_vec(), &rest[len..]))
}

/// What a node answers a client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply {
    /// The id of the request.
    pub id: u64,
    /// `Ok` with the value read (nothing for an append), or the error that
    /// says the request did not take effect and may be made again.
    pub result: Result<Vec<u8>, ClientError>,
}

impl Reply {
    /// The reply as bytes: the id (8 bytes, little-endian), a status byte
    /// (0 done, 1 try again, 2 read-only), the value.
    pub fn encode(&self) -> Vec<u8> {
        let (status, value): (u8, &[u8]) = match &self.result {
            Ok(value) => (0, value),
            Err(ClientError::TryAgain) => (1, &[]),
            Err(ClientError::ReadOnly) => (2, &[]),
        };
        let mut out = Vec::with_capacity(9 + value.len());
        out.extend_from_slice(&self.id.to_le_bytes());
        out.push(status);
        out.extend_from_slice(value);
        out
    }

    /// Reads a reply back.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let (id, rest) = bytes.split_first_chunk::<8>()?;
        let (&status, value) = rest.split_first()?;
        let result = match status {
            0 => Ok(value.to_vec()),
            1 if value.is_empty() => Err(ClientError::TryAgain),
            2 if value.is_empty() => Err(ClientError::ReadOnly),
            _ => return None,
        };
        Some(Self {
            id: u64::from_le_bytes(*id),
            result,
        })
    }
}

/// What a client sends at once: one to four requests on a few keys,
/// about a third of them reads. For [`Workload::payload`]; the ids follow
/// from `number`.
///
/// [`Workload::payload`]: super::Workload::payload
pub fn pipeline(rng: &mut Rng, number: u64) -> Vec<u8> {
    let mut out = Vec::new();
    for part in 0..rng.between(1, 4) {
        let id = number * 4 + part;
        let key = format!("key{}", rng.below(3)).into_bytes();
        let action = if rng.chance(350) {
            Action::Read { key }
        } else {
            let element = format!("{id};").into_bytes();
            Action::Append { key, element }
        };
        Request { id, action }.encode(&mut out);
    }
    out
}

/// One read of each of the keys [`pipeline`] uses, with ids from `first`
/// on: what a test ends a run with, so that every acknowledged append is
/// looked for.
pub fn final_reads(first: u64) -> Vec<u8> {
    let mut out = Vec::new();
    for key in 0..3 {
        let action = Action::Read {
            key: format!("key{key}").into_bytes(),
        };
        let id = first + key;
        Request { id, action }.encode(&mut out);
    }
    out
}

/// The history of the requests and replies of a run, from
/// [`World::client_log`](super::World::client_log).
///
/// # Panics
///
/// If the log holds something that is not a request or a reply of this
/// module.
pub fn history(log: &[ClientEvent]) -> History {
    let mut history = History::new();
    for event in log {
        if event.reply {
            let reply = Reply::decode(&event.payload).expect("a reply");
            let outcome = match reply.result {
                Ok(value) => Outcome::Done(value),
                Err(_) => Outcome::Refused,
            };
            history.complete(reply.id, event.time, outcome);
        } else {
            for request in Request::decode_all(&event.payload).expect("requests") {
                history.invoke(request.id, event.time, request.action);
            }
        }
    }
    history
}

/// Where the reply to a request goes.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Ticket {
    id: u64,
    /// The key to read; empty for a write.
    key: Vec<u8>,
}

/// What a node counts of what it did, over all shards.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Packets whose bytes were not a handshake to accept followed by
    /// frames.
    pub packets_refused: u64,
    /// Connections that were given up for a missing or late packet, or for
    /// what arrived on them.
    pub reconnects: u64,
    /// Snapshot files that did not read back at a start: what a crash left
    /// of a snapshot that was being written.
    pub snapshots_cut: u64,
    /// Starts at which a store was loaded from a snapshot.
    pub starts_from_snapshot: u64,
    /// Times a node began to hold apply.
    pub holds_begun: u64,
    /// Times a node began to keep back the frames of a shard for which a
    /// snapshot arrived.
    pub waits_begun: u64,
    /// Packets that a node kept back and took later.
    pub packets_kept: u64,
    /// Syncs of a log that was written some time before.
    pub late_syncs: u64,
    /// Packets of a removed node that were answered with the members.
    pub removed_answered: u64,
    /// Times a member that does not vote sent its members to the others.
    pub knocks: u64,
    /// Arrivals whose requests were handed to a shard after its pass.
    pub late_feeds: u64,
    /// Times the thread of a shard was kept from running.
    pub stalls: u64,
    /// Times what a shard counted as under way to another member was
    /// compared with what it had sent, and was not nothing,
    pub compared: u64,
    /// and times it was at the limit.
    pub full: u64,
    /// Of those, the times the shard held requests all the while that
    /// were handed in late and had not seen a [`Shard::finish`].
    pub stalls_over_late: u64,
    /// Ticks that were given at once behind the first when a thread, or
    /// the node, ran again.
    pub ticks_made_up: u64,
    /// Ticks that were dropped then.
    pub ticks_dropped: u64,
    /// What the shards counted.
    pub shards: Stats,
}

#[cfg(test)]
impl Counters {
    fn add(&mut self, other: Counters) {
        self.packets_refused += other.packets_refused;
        self.reconnects += other.reconnects;
        self.snapshots_cut += other.snapshots_cut;
        self.starts_from_snapshot += other.starts_from_snapshot;
        self.holds_begun += other.holds_begun;
        self.waits_begun += other.waits_begun;
        self.packets_kept += other.packets_kept;
        self.late_syncs += other.late_syncs;
        self.removed_answered += other.removed_answered;
        self.knocks += other.knocks;
        self.late_feeds += other.late_feeds;
        self.stalls += other.stalls;
        self.compared += other.compared;
        self.full += other.full;
        self.stalls_over_late += other.stalls_over_late;
        self.ticks_made_up += other.ticks_made_up;
        self.ticks_dropped += other.ticks_dropped;
        self.shards.add(other.shards);
    }
}

/// One end of the lasting connection of a shard to another node.
#[derive(Clone, Debug, Default)]
struct Peer {
    connection: u64,
    sent: u64,
    received: u64,
    /// Packets that arrived before one that is still missing, by their
    /// place, and for how many ticks the first of them has waited.
    early: BTreeMap<u64, Vec<u8>>,
    waited: u64,
    /// For how many ticks nothing has arrived since the first packet was
    /// sent, while none has arrived at all.
    silent: u64,
    /// The start of the other node that was heard of last.
    life: u64,
}

/// A snapshot that another node sends.
#[derive(Debug)]
struct Arriving {
    /// Which of the snapshots that arrived for the shard this is.
    serial: u64,
    meta: SnapshotMeta,
    bytes: Vec<u8>,
    /// What the bytes hold, once all have arrived and they read.
    store: Option<KvStore>,
}

/// What the node keeps for a shard next to the [`Shard`] itself.
/// Removes a file of a shard; `removed` are the names of its files that
/// were removed since the directory was last synced.
fn remove_file(removed: &mut BTreeSet<String>, out: &mut Output<Packet>, name: String) {
    out.remove(NOTHING, &name);
    removed.insert(name);
}

/// Before a file of this name is created: a file of the same name that
/// was removed must be gone for good first. A power loss that undoes the
/// removal would put the old file back under the name, in the place of
/// the new one.
fn before_creating(removed: &mut BTreeSet<String>, out: &mut Output<Packet>, name: &str) {
    if removed.contains(name) {
        out.sync_dir(NOTHING);
        removed.clear();
    }
}

/// A thread that is kept from running.
#[derive(Debug)]
struct Away {
    /// When it runs again, on the node's monotonic clock.
    until_ms: u64,
    /// Ticks of the node that it has missed.
    missed: u64,
    /// What arrived for its shard meanwhile, in order.
    inputs: Vec<Input<Packet>>,
}

/// The entries a leader has sent to one member in a term.
#[derive(Debug, Default)]
struct Sent {
    term: u64,
    /// How much each counts for, by its index, behind the last one that was
    /// acknowledged.
    sizes: BTreeMap<u64, u64>,
    /// The first and the last entry of the last message.
    last: (u64, u64),
}

#[derive(Debug)]
struct Local {
    /// The segment of the log that is written to.
    segment: u64,
    /// The entries this member has sent to each other one.
    under_way: BTreeMap<u64, Sent>,
    /// With [`Fault::KeepTornTail`]: how far behind the shard's offsets
    /// the node writes.
    shift: u64,
    /// The names of the files that were removed since the directory was
    /// last synced.
    removed: BTreeSet<String>,
    store: KvStore,
    /// The members of the group as of the last entry the store holds.
    table: MemberTable,
    /// With [`Transport::Datagram`]: for how many ticks no packet for the
    /// shard was taken.
    quiet: u64,
    /// The latest snapshot that is kept, as the bytes of its file.
    snapshot: Option<(u64, Vec<u8>)>,
    /// Earlier snapshots that are still being sent to other members:
    /// their files stay until they have left.
    leaving: BTreeMap<u64, Vec<u8>>,
    /// The snapshot that is being written.
    writing: Option<(u64, Vec<u8>)>,
    /// The indexes of the snapshots that have a file, whole or not.
    files: BTreeSet<u64>,
    /// The shard asked for a snapshot that is not begun yet.
    snapshot_due: bool,
    arriving: Option<Arriving>,
    /// Number of snapshots that began to arrive.
    arrivals: u64,
    /// The time of the entry that is being applied, if it carries one.
    entry_time: Option<u64>,
    /// With [`Fault::ReadBeforeApplied`]: steps that are run later, with
    /// the entries they refer to and the time they are due.
    late: VecDeque<(u64, Vec<Committed>, Vec<Do<Ticket>>)>,
    /// Ticks for which apply is still held.
    held: u64,
    /// Ticks for which the frames of the shard are still kept back, and
    /// the packets that arrived meanwhile, with the nodes they came from.
    waiting: u64,
    kept: Vec<(NodeId, Packet)>,
    /// Bytes of a snapshot arrived since the last tick.
    arrived: bool,
    /// An operation was applied since the last tick.
    busy: bool,
    /// Entries of nothing but the time that the node may still ask for.
    time_left: u32,
    /// With [`ShardNodeConfig::lazy_sync`]: how far the file of the
    /// segment is handed to the disk, and whether that is further than
    /// the last sync that was started.
    end: u64,
    unsynced: bool,
    /// By node; the entry of this node is not used.
    peers: Vec<Peer>,
    /// The thread of the shard is kept from running.
    away: Option<Away>,
    /// Requests were handed in after the last pass and have not seen a
    /// [`Shard::finish`].
    fed_late: bool,
    /// With [`Fault::ProposeRefused`]: the writes that were handed in, by
    /// the request of their client; those that were refused and wait to
    /// be handed in once more; and the requests whose client is told
    /// nothing more.
    handed: BTreeMap<u64, Vec<u8>>,
    again: Vec<(u64, Vec<u8>)>,
    unheard: BTreeSet<u64>,
    /// With [`Fault::ReplyOfTheLast`]: what the last write appended.
    told: Vec<u8>,
}

/// The shards of a node as a node of the simulation; see the
/// [module](self).
#[derive(Debug)]
pub struct ShardNode {
    id: NodeId,
    /// Which start of the node this is.
    life: u64,
    config: ShardNodeConfig,
    shards: NodeShards<Ticket>,
    local: Vec<Local>,
    tokens: Tokens,
    last_tick_ms: u64,
    /// With [`Ticks::OneLate`]: which of the node's timers are ticks, by
    /// the rule of a server.
    ticker: Ticker<Duration>,
    /// A thread takes what arrived while it was away: the pass ends with
    /// one [`Shard::finish`], and none is run before.
    passing: bool,
    /// A disk operation failed: the node ends with its next tick.
    disk_failed: bool,
    counters: Counters,
    rng: Rng,
    /// What this node said about its votes since it started: the shard,
    /// the term, and the member it voted for.
    votes: Vec<(u32, u64, u64)>,
    /// The disk was emptied after the node had run.
    emptied: bool,
    /// The members the node was first started with.
    first: MemberTable,
    /// With [`ShardNodeConfig::founding`]: the node's part in it, and
    /// whether the disk holds what it goes by. The node says nothing to
    /// anybody before.
    founding: Option<(Founding, bool)>,
    /// Ticks the node still goes on once it knows that it was removed.
    leave_left: u64,
}

/// What became of a change of the members that an operator asked a node
/// for ([`ShardNode::change_members`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Asked {
    /// The members are what the change makes them, in every shard of the
    /// node: nothing is left to do.
    Done,
    /// Shard 0 of the node has the change, in its log or applied, and
    /// other shards of the node have not made it yet. Asking again says
    /// when they have.
    Begun,
    /// The node does not lead shard 0: the change is for the node that
    /// does.
    NotLeader,
    /// A shard of the node has not made the change before this one, or
    /// the group of shard 0 is not ready to take one. Nothing happened.
    Busy,
    /// There is a learner already, which is to be promoted or removed
    /// first. Nothing happened.
    Learner(u64),
    /// The change does not fit the members. Nothing happened.
    Refused(ChangeError),
}

/// The tokens of the disk operations on their way, with what their
/// completions mean.
#[derive(Debug, Default)]
struct Tokens {
    pending: BTreeMap<u64, Done>,
    last: u64,
}

impl Tokens {
    fn token(&mut self, done: Done) -> u64 {
        self.last += 1;
        self.pending.insert(self.last, done);
        self.last
    }
}

/// The number [`Links`](crate::shard::Links) knows a connection by.
fn link(peer: NodeId, connection: u64) -> u64 {
    (peer as u64) << 32 | connection
}

impl ShardNode {
    fn checked(&self) -> &Shard<Ticket> {
        self.shards.shard(self.config.checked_shard)
    }

    /// The protocol's side of the shard that the checks look at.
    pub fn group(&self) -> &Group {
        self.checked().group()
    }

    /// The protocol's side of a shard.
    pub fn group_of(&self, shard: u32) -> &Group {
        self.shards.shard(shard).group()
    }

    /// The store of the shard that the checks look at.
    pub fn store(&self) -> &KvStore {
        self.store_of(self.config.checked_shard)
    }

    /// The number of shards of the node.
    pub fn shards(&self) -> u32 {
        self.config.shards
    }

    /// The index of the last entry whose effect the store of a shard
    /// holds, as the shard counts it.
    pub fn applied_of(&self, shard: u32) -> u64 {
        self.shards.shard(shard).applied().0.index
    }

    /// The store of a shard.
    pub fn store_of(&self, shard: u32) -> &KvStore {
        &self.local[shard as usize].store
    }

    /// A checksum of the store of a shard and of the members of its group
    /// as of the last entry the store holds.
    pub fn digest_of(&self, shard: u32) -> u64 {
        let local = &self.local[shard as usize];
        digest_of(&local.store, &local.table)
    }

    /// Number of requests that wait in the node's shards.
    pub fn queued(&self) -> usize {
        (0..self.config.shards)
            .map(|shard| self.shards.shard(shard).queued())
            .sum()
    }

    /// What the node is as a whole, as its shards last published it.
    pub fn report(&self) -> NodeReport {
        self.shards.view().report()
    }

    /// Number of shards whose group this node leads right now.
    pub fn shards_led(&self) -> u32 {
        (0..self.config.shards)
            .filter(|&shard| self.group_of(shard).role() == Role::Leader)
            .count() as u32
    }

    /// What the node counted, over all shards.
    pub fn counters(&self) -> Counters {
        let mut sum = self.counters;
        for shard in 0..self.config.shards {
            sum.shards.add(self.shards.shard(shard).stats());
        }
        sum
    }

    /// Whether every shard of the node votes as far as the node's start is
    /// concerned: its cluster is founded, and if the node was not one of
    /// the founders, or has lost its disk since, the shard has caught up
    /// and the disk says so.
    pub fn caught_up(&self) -> bool {
        (0..self.config.shards).all(|shard| self.caught_up_in(shard))
    }

    /// The same of one shard; see [`caught_up`](Self::caught_up).
    pub fn caught_up_in(&self, shard: u32) -> bool {
        let shard = self.shards.shard(shard);
        !shard.held() && shard.catching_up().is_none()
    }

    /// The node's part in the founding of its cluster, if the nodes found
    /// it ([`ShardNodeConfig::founding`]).
    pub fn founding(&self) -> Option<&Founding> {
        self.founding.as_ref().map(|(founding, _)| founding)
    }

    /// The id of the node in its groups.
    pub fn member_id(&self) -> u64 {
        self.id as u64 + 1
    }

    /// The members of the group of a shard as this node has applied them.
    pub fn members_of(&self, shard: u32) -> &MemberTable {
        self.shards.shard(shard).members()
    }

    /// Whether a shard of this node holds enough of the log for a snapshot
    /// and has not applied the entry that says who the members are.
    pub fn long_without_members(&self) -> bool {
        (0..self.config.shards).any(|shard| {
            let driver = self.shards.shard(shard);
            let log = driver.group().log();
            let applied = log.first_index()..=driver.applied().0.index;
            let bytes: usize = applied
                .filter_map(|index| log.entry(index))
                .map(|entry| entry.data.len())
                .sum();
            driver.without_members() && bytes as u64 >= self.config.snapshot_bytes
        })
    }

    /// Whether this node's member of a shard knows that the node was
    /// removed from the group.
    pub fn removed_of(&self, shard: u32) -> bool {
        self.shards.shard(shard).removed()
    }

    /// The members in the snapshot of a shard that this node would be
    /// started from, if it has one.
    pub fn snapshot_members_of(&self, shard: u32) -> Option<&MemberTable> {
        let kept = self.shards.shard(shard).snapshot()?;
        Some(&kept.members)
    }

    /// An operator asks for a change of the members of the cluster, or
    /// asks again what became of one. This is the part of the owner of
    /// the shards in a change:
    ///
    /// * only the node that leads shard 0 takes one;
    /// * a change that the members of shard 0 already show is not made
    ///   again; it is done when every shard of the node shows it;
    /// * a new change is handed to shard 0 only when every shard of the
    ///   node has the members of shard 0, so that no group is ever asked
    ///   to make up more than one change;
    /// * there is one learner at a time;
    /// * a learner is promoted only by a node that leads every shard and
    ///   counts entries of the learner's log in every one of them, as a
    ///   server asks before it promotes: a voter then holds something in
    ///   every shard, and a node that joins, holds nothing and is told
    ///   that it votes has lost what it held.
    ///
    /// Asking again is safe at any time and on any node.
    pub fn change_members(
        &mut self,
        now: Now,
        change: &MemberChange,
        out: &mut Output<Packet>,
    ) -> Asked {
        let anchor = self.shards.shard(0);
        if !anchor.started() || anchor.group().role() != Role::Leader {
            return Asked::NotLeader;
        }
        let members = anchor.members().clone();
        let followed = (1..self.config.shards).all(|shard| *self.members_of(shard) == members);
        let made = match change {
            MemberChange::Add { id, address } => members
                .get(*id)
                .is_some_and(|member| member.address == *address),
            MemberChange::Promote { id } => members.is_voter(*id),
            MemberChange::Remove { id } => members.standing(*id) == Standing::Removed,
        };
        // With the fault the node does not look at its other shards: a
        // change is done when shard 0 shows it, and the next may begin.
        let followed = followed || self.config.fault == Fault::ChangeBeforeFollowed;
        if made {
            return if followed { Asked::Done } else { Asked::Begun };
        }
        if !followed {
            return Asked::Busy;
        }
        if let (MemberChange::Add { .. }, Some(learner)) = (change, members.learners().first()) {
            return Asked::Learner(*learner);
        }
        if let MemberChange::Promote { id } = change {
            let holds = |shard| {
                let group = self.group_of(shard);
                group.role() == Role::Leader && group.matched(*id).is_some_and(|at| at > 0)
            };
            // With the fault the node does not look at its other shards.
            let looks = self.config.fault != Fault::ChangeBeforeFollowed;
            if looks && members.is_learner(*id) && !(0..self.config.shards).all(holds) {
                return Asked::Busy;
            }
        }
        let asked = match self.shards.shard_mut(0).change_members(change) {
            Ok(_) => Asked::Begun,
            Err(ChangeError::Group(_) | ChangeError::NotRunning) => Asked::Busy,
            Err(error) => Asked::Refused(error),
        };
        self.finish(0, now, &[], out);
        asked
    }

    /// The votes this node has cast since it started, as far as it has
    /// said so to another node: the shard, the term, and the member it
    /// voted for. A member that asks for votes has voted for itself.
    pub fn votes(&self) -> &[(u32, u64, u64)] {
        &self.votes
    }

    /// Notes the entries among the frames that leave, and compares what the
    /// shard counts as under way to every other member with them: the
    /// entries that were really sent behind the last one acknowledged, up
    /// to the last one sent. The last message may take the count past the
    /// limit, and no other.
    fn check_under_way(&mut self, shard: u32, frames: &[(u64, Vec<u8>)]) {
        let group = self.shards.shard(shard).group();
        let term = group.term();
        let under_way = &mut self.local[shard as usize].under_way;
        for (to, frames) in frames {
            let mut rest = &frames[..];
            while let Ok(Some((frame, len))) = Frame::decode(rest) {
                rest = &rest[len..];
                let message = (frame.kind == FrameKind::Message)
                    .then(|| Message::decode(frame.payload).ok())
                    .flatten()
                    .filter(|message| !message.entries.is_empty());
                let Some(message) = message else {
                    continue;
                };
                let sent = under_way.entry(*to).or_default();
                if sent.term != message.term {
                    *sent = Sent {
                        term: message.term,
                        ..Sent::default()
                    };
                }
                sent.last = (
                    message.index + 1,
                    message.index + message.entries.len() as u64,
                );
                for entry in &message.entries {
                    let size = entry.data.len() as u64 + ENTRY_OVERHEAD;
                    sent.sizes.insert(entry.index, size);
                }
            }
        }
        if group.role() != Role::Leader {
            return;
        }
        for (to, sent) in under_way.iter_mut().filter(|(_, sent)| sent.term == term) {
            let Some(matched) = group.matched(*to) else {
                continue;
            };
            sent.sizes = sent.sizes.split_off(&(matched + 1));
            let counted = group.under_way(*to);
            if counted == 0 {
                continue;
            }
            // What was dropped from the log counts for nothing.
            let from = matched.max(group.log().base().index) + 1;
            let size = |range: std::ops::RangeInclusive<u64>| {
                let sizes = sent.sizes.iter();
                let within = sizes.filter(|(index, _)| range.contains(index));
                within.map(|(_, size)| size).sum::<u64>()
            };
            let (first, last) = sent.last;
            assert_eq!(
                counted,
                size(from..=last),
                "node {}, shard {shard}: what is under way to member {to}, which acknowledged \
                 {matched} and was sent {last}",
                self.id
            );
            let before = counted - size(first.max(from)..=last);
            assert!(
                before < self.config.max_under_way_bytes,
                "node {}, shard {shard}: member {to} was sent entries with {before} bytes under way",
                self.id
            );
            self.counters.compared += 1;
            self.counters.full += u64::from(counted >= self.config.max_under_way_bytes);
        }
    }

    /// Notes the votes among the frames that leave.
    fn note_votes(&mut self, shard: u32, frames: &[(u64, Vec<u8>)]) {
        for (_, frames) in frames {
            let mut rest = &frames[..];
            while let Ok(Some((frame, len))) = Frame::decode(rest) {
                rest = &rest[len..];
                if frame.kind != FrameKind::Message {
                    continue;
                }
                let Ok(message) = Message::decode(frame.payload) else {
                    continue;
                };
                let voted_for = match message.get_msg_type() {
                    MessageType::MsgRequestVote => message.from,
                    MessageType::MsgRequestVoteResponse if !message.reject => message.to,
                    _ => continue,
                };
                self.votes.push((shard, message.term, voted_for));
            }
        }
    }

    /// What the node is doing about snapshots right now, over all shards:
    /// writing one of its own, sending one, receiving one, and storing and
    /// loading one that has arrived.
    pub fn snapshot_work(&self) -> [bool; 4] {
        let mut work = [false; 4];
        for (shard, local) in self.local.iter().enumerate() {
            work[0] |= local.writing.is_some();
            work[1] |= self.shards.shard(shard as u32).sending() > 0;
            let stored = |arriving: &Arriving| arriving.store.is_some();
            work[2] |= local
                .arriving
                .as_ref()
                .is_some_and(|arriving| !stored(arriving));
            work[3] |= local.arriving.as_ref().is_some_and(stored);
        }
        work
    }

    /// Opens a shard from what its files hold and does what its [`Start`]
    /// says. With `files` unset the shard is opened as if it had none. An
    /// error is the shard's refusal to open its log, with the node and the
    /// file in front.
    ///
    /// # Panics
    ///
    /// If the settings are not usable.
    fn open(
        shard: u32,
        files: bool,
        boot: &Boot<'_, ShardNodeConfig>,
        members: &MemberTable,
        tokens: &mut Tokens,
        counters: &mut Counters,
        out: &mut Output<Packet>,
    ) -> Result<(Shard<Ticket>, Local), String> {
        let config = *boot.config;
        let mut settings = settings(boot.id, members, boot.seed, &config, shard);
        // A node that joins, or whose disk was emptied, has not caught up
        // in a shard until the disk says so.
        let (record, unsure) = founding_file(boot.disk).unzip();
        settings.founded = !config.founding
            || config.fault == Fault::ForgetEmptyStart
            || record
                .as_ref()
                .is_some_and(|record| record.mark().is_some());
        let began = match &record {
            Some(record) => began(boot.id, members, record, unsure == Some(true), boot.emptied),
            None if members.is_empty() => Some(Began::Join),
            None => boot.emptied.then_some(Began::Back),
        };
        if files && !caught_up(boot.disk, shard) && config.fault != Fault::ForgetEmptyStart {
            settings.began = began;
        }

        // The newest snapshot that reads back is the one the store is
        // loaded from. The others go: a file that does not read is what a
        // crash left of a write, and an older one was about to be removed.
        let mut snapshots: Vec<u64> = boot
            .disk
            .files()
            .filter(|_| files)
            .filter_map(|name| numbered(name, "snap", shard))
            .collect();
        snapshots.sort_unstable();
        let mut loaded = None;
        for &index in snapshots.iter().rev() {
            let name = snapshot_file(shard, index);
            let bytes = boot.disk.read(&name).unwrap_or_default();
            match decode_snapshot(bytes) {
                Some((meta, store)) if loaded.is_none() && meta.mark.index == index => {
                    loaded = Some((meta, store, bytes.to_vec()));
                }
                whole => {
                    counters.snapshots_cut += u64::from(whole.is_none());
                    out.remove(NOTHING, &name);
                }
            }
        }
        let base = loaded.as_ref().map(|(meta, ..)| meta);
        if let Some(base) = base {
            // The file reads, and may still be one that a power loss
            // takes: the process went down before its sync was done. The
            // shard goes on from it, so it is synced before the log is.
            out.sync(NOTHING, &snapshot_file(shard, base.mark.index));
        }

        let mut segments = segments_of(boot.disk, shard);
        if !files {
            segments.clear();
        }
        let held: Vec<&[u8]> = segments.iter().map(|(_, bytes)| *bytes).collect();
        let gone =
            |base: &SnapshotMeta| base.members.standing(settings.node.id) == Standing::Removed;
        if config.fault == Fault::RefuseRemovedSnapshot && base.is_some_and(gone) {
            return Err(format!(
                "node {}, shard {shard}: the snapshot is of a group that this node was \
                 removed from",
                boot.id
            ));
        }
        let (mut opened, start): (Shard<Ticket>, Start) =
            match Shard::open(settings, base, &held, &silent()) {
                Ok(opened) => opened,
                Err(error) => return Err(refused(boot.id, shard, &segments, &error)),
            };
        // A single file that was begun and never synced is not part of
        // the log that the shard begins anew.
        let fresh = held.len() == 1 && start.len == 0 && !start.write.is_empty();

        for segment in &start.remove {
            out.remove(NOTHING, &segment_file(shard, *segment));
        }
        let mut len = None;
        for (segment, bytes) in &segments {
            if *segment == start.segment {
                len = Some(bytes.len() as u64);
            } else if fresh {
                out.remove(NOTHING, &segment_file(shard, *segment));
            }
        }
        let file = segment_file(shard, start.segment);
        let mut shift = 0;
        if config.fault == Fault::KeepTornTail && len.is_some() && start.write.is_empty() {
            shift = len.unwrap_or(0) - start.len;
        } else if len != Some(start.len) {
            out.truncate(NOTHING, &file, start.len);
        }
        if !start.write.is_empty() {
            out.write(NOTHING, &file, start.len, start.write);
        }
        if config.fault == Fault::SkipStartSync {
            opened.wal_synced(start.segment, start.end);
        } else {
            // The files before it are part of the log as well, and the
            // report says that they are synced: a file that the process
            // went down over may be one that a power loss still takes.
            for (segment, _) in &segments {
                if *segment < start.segment && !start.remove.contains(segment) {
                    out.sync(NOTHING, &segment_file(shard, *segment));
                }
            }
            let (segment, end) = (start.segment, start.end);
            let done = match log_made(boot.disk, shard) {
                true => Done::Synced {
                    shard,
                    segment,
                    end,
                },
                false => Done::Made {
                    shard,
                    segment,
                    end,
                },
            };
            out.sync(tokens.token(done), &file);
        }

        let mut local = Local {
            segment: start.segment,
            under_way: BTreeMap::new(),
            shift,
            removed: BTreeSet::new(),
            store: KvStore::new(),
            // None yet in a shard that waits for the founding.
            table: opened.members().clone(),
            quiet: 0,
            snapshot: None,
            writing: None,
            files: BTreeSet::new(),
            snapshot_due: false,
            arriving: None,
            arrivals: 0,
            leaving: BTreeMap::new(),
            entry_time: None,
            late: VecDeque::new(),
            held: 0,
            waiting: 0,
            kept: Vec::new(),
            arrived: false,
            busy: false,
            time_left: TIME_ENTRIES,
            end: start.end,
            unsynced: false,
            peers: vec![Peer::default(); boot.nodes],
            away: None,
            fed_late: false,
            handed: BTreeMap::new(),
            again: Vec::new(),
            unheard: BTreeSet::new(),
            told: Vec::new(),
        };
        if let Some((meta, store, bytes)) = loaded {
            let index = meta.mark.index;
            counters.starts_from_snapshot += 1;
            if shard == config.checked_shard {
                out.restored(index, digest_of(&store, &meta.members));
            }
            local.store = store;
            local.table = meta.members;
            local.files.insert(index);
            local.snapshot = Some((index, bytes));
        }
        Ok((opened, local))
    }

    /// `false` while the disk does not hold what the node would say of the
    /// founding of its cluster: it opens no connection before.
    fn speaks(&self) -> bool {
        self.founding.as_ref().is_none_or(|(_, stored)| *stored)
    }

    /// Opens the first connections to the other nodes.
    fn open_links(&mut self) {
        if self.config.transport != Transport::Stream {
            return;
        }
        for shard in 0..self.config.shards {
            for peer in (0..self.local[0].peers.len()).filter(|&peer| peer != self.id) {
                let expected = self.expected(peer);
                let links = self.shards.links_mut(shard);
                links.open(link(peer, 0), expected);
            }
        }
    }

    /// Has the connections and the shards go by what the disk now holds of
    /// the founding.
    fn take_founding(&mut self, now: Now, out: &mut Output<Packet>) {
        let Some((founding, stored)) = &mut self.founding else {
            return;
        };
        founding.recorded();
        let first = !std::mem::replace(stored, true);
        let (says, founded) = (founding.says(), founding.mark().is_some());
        let unsure = founding.unsure();
        let began = began(
            self.id,
            &self.first,
            founding.record(),
            unsure,
            self.emptied,
        );
        if first {
            self.open_links();
        }
        for shard in 0..self.config.shards {
            self.shards.links_mut(shard).say(says.clone());
            if founded {
                let driver = self.shards.shard_mut(shard);
                driver.founded(began, !unsure);
                let local = &mut self.local[shard as usize];
                if !unsure && local.table.is_empty() && driver.group().log().last_index() == 0 {
                    local.table = self.first.clone();
                }
            }
            if self.local[shard as usize].away.is_none() {
                self.finish(shard, now, &[], out);
            }
        }
    }

    /// Takes what the connections have shown about the clusters of the
    /// nodes, and the next step of the founding, if there is one.
    fn follow_founding(&mut self, out: &mut Output<Packet>) {
        for shard in 0..self.config.shards {
            for news in self.shards.links_mut(shard).take_news() {
                if let LinkNews::Displaced { from, theirs, ours } = news {
                    out.exit_because(format!(
                        "node {} was founded into the cluster {ours}, and node {} counts it as \
                         a member of the cluster {theirs}",
                        self.id,
                        from - 1
                    ));
                    return;
                }
                // Shard 0 speaks for the node.
                let Some((founding, _)) = self.founding.as_mut().filter(|_| shard == 0) else {
                    continue;
                };
                match news {
                    LinkNews::Says { from, order, says } => {
                        if let Err(error) = founding.hear(from, order, says) {
                            out.exit_because(format!("node {}: {error}", self.id));
                            return;
                        }
                    }
                    LinkNews::Lost { from, order } => founding.lost(from, order),
                    LinkNews::CountedBy(stage) => founding.counted_by(stage),
                    LinkNews::Displaced { .. } => {}
                }
            }
        }
        if let Some((founding, true)) = &mut self.founding
            && let Some(record) = founding.to_record()
        {
            let token = self.tokens.token(Done::Founding);
            write_founding(&record, founding.unsure_next(), token, out);
        }
        if let Some((founding, _)) = &self.founding {
            self.shards.links_mut(0).ask(&founding.waits_for(), false);
        }
    }

    /// The side that makes the connection to `peer` names the node it
    /// expects; the other side learns it from the handshake.
    fn expected(&self, peer: NodeId) -> Option<u64> {
        (self.id < peer).then_some(peer as u64 + 1)
    }

    /// Gives up the connection of a shard to `peer` and begins the one
    /// with this number.
    fn reconnect(&mut self, shard: u32, peer: NodeId, connection: u64) {
        let expected = self.expected(peer);
        let state = &mut self.local[shard as usize].peers[peer];
        // A snapshot that was on its way over the connection is given up.
        self.shards.peer_lost(shard, peer as u64 + 1);
        let links = self.shards.links_mut(shard);
        links.close(link(peer, state.connection));
        *state = Peer {
            connection,
            life: state.life,
            ..Peer::default()
        };
        links.open(link(peer, connection), expected);
        self.counters.reconnects += 1;
    }

    /// A packet of a lasting connection.
    fn receive_stream(&mut self, from: NodeId, packet: Packet, out: &mut Output<Packet>) {
        let shard = packet.shard;
        let state = &mut self.local[shard as usize].peers[from];
        if packet.life < state.life {
            // On its way since before the other node was started again.
            return;
        }
        if packet.life > state.life {
            // What was heard on this connection was said by a process that
            // is gone, and the connection with it.
            state.life = packet.life;
            if state.received > 0 || !state.early.is_empty() {
                let next = state.connection + 1;
                self.reconnect(shard, from, next);
            }
        }
        let current = self.local[shard as usize].peers[from].connection;
        if packet.kind == PacketKind::Behind {
            // The other node is further on. Its connection has lost what
            // it began with, so the next one it is.
            if packet.connection > current {
                self.reconnect(shard, from, packet.connection + 1);
            }
            return;
        }
        if packet.connection < current {
            let behind = Packet {
                shard,
                connection: current,
                sequence: 0,
                life: self.life,
                kind: PacketKind::Behind,
                bytes: Vec::new(),
            };
            out.send(from, behind);
            return;
        }
        if packet.connection > current {
            self.reconnect(shard, from, packet.connection);
        }
        let state = &mut self.local[shard as usize].peers[from];
        if packet.sequence < state.received {
            // A duplicate.
            return;
        }
        state.early.insert(packet.sequence, packet.bytes);
        // What is there in order.
        let connection = state.connection;
        loop {
            let state = &mut self.local[shard as usize].peers[from];
            let Some(bytes) = state.early.remove(&state.received) else {
                break;
            };
            state.received += 1;
            state.waited = 0;
            let number = link(from, connection);
            if self.shards.received(shard, number, &bytes).is_err() {
                self.counters.packets_refused += 1;
                self.reconnect(shard, from, connection + 1);
                break;
            }
            self.local[shard as usize].quiet = 0;
        }
    }

    /// Takes a packet of a shard that the node has, and does what follows
    /// from it.
    fn receive(&mut self, from: NodeId, message: Packet, now: Now, out: &mut Output<Packet>) {
        let shard = message.shard;
        if !self.speaks() {
            return;
        }
        match self.config.transport {
            Transport::Datagram => self.receive_datagram(from, &message, out),
            Transport::Stream => self.receive_stream(from, message, out),
        }
        self.finish(shard, now, &[], out);
    }

    /// Gives up the connections on which a packet has been missing for
    /// too long, and those on which nothing ever arrived: the other node
    /// may not know of them, and a member that waits for a snapshot sends
    /// nothing of its own accord that would tell it.
    fn age_connections(&mut self, ticks: u64) {
        if !self.speaks() {
            return;
        }
        for shard in 0..self.config.shards {
            // A node that keeps back what arrives does not read it, and
            // cannot tell that nothing came.
            let local = &self.local[shard as usize];
            if local.waiting > 0 || local.away.is_some() {
                continue;
            }
            for peer in 0..self.local[shard as usize].peers.len() {
                let state = &mut self.local[shard as usize].peers[peer];
                if state.sent > 0 && state.received == 0 {
                    state.silent += ticks;
                }
                if !state.early.is_empty() {
                    state.waited += ticks;
                }
                let gap = state.waited >= GAP_TICKS;
                if gap || state.silent >= CONNECT_TICKS {
                    let next = state.connection + 1;
                    // A node that was removed and does not answer is not
                    // called again: its connection is made when it calls.
                    // One whose packets arrive with a gap is: what it
                    // sends behind the gap is never read otherwise, and
                    // it is not told that it was removed.
                    let members = self.shards.shard(shard).members();
                    if !gap && members.standing(peer as u64 + 1) == Standing::Removed {
                        state.silent = 0;
                        continue;
                    }
                    self.reconnect(shard, peer, next);
                }
            }
        }
    }

    /// A packet that is a connection of its own. It is taken as a whole
    /// or not at all: a handshake that is accepted, then one or more whole
    /// frames, and nothing behind them.
    ///
    /// The packet of a node that was removed from the group is not taken.
    /// A connection would tell such a node the members and end; here the
    /// node is sent a packet with the members.
    fn receive_datagram(&mut self, from: NodeId, packet: &Packet, out: &mut Output<Packet>) {
        let shard = self.shards.shard_mut(packet.shard);
        let hello = shard.config().hello();
        let members = shard.members().clone();
        let version = shard.members_version();
        let bytes = &packet.bytes;
        let mut whole = Link::new(hello, None);
        whole.push(bytes);
        let mut frames = 0;
        let read = loop {
            match whole.next_frame(&members) {
                Ok(Some(_)) => frames += 1,
                Ok(None) => break Ok(()),
                Err(error) => break Err(error),
            }
        };
        if read.is_ok() && whole.refused() && shard.started() {
            let mut bytes = Vec::new();
            let mut answer = Link::new(hello, Some(from as u64 + 1));
            answer.greet(&mut bytes);
            answer.tell(&mut bytes, packet.shard, version, &members);
            let told = Packet {
                shard: packet.shard,
                connection: 0,
                sequence: 0,
                life: 0,
                kind: PacketKind::Data,
                bytes,
            };
            out.send(from, told);
            self.counters.removed_answered += 1;
            return;
        }
        if read.is_err() || frames == 0 || whole.buffered() > 0 {
            self.counters.packets_refused += 1;
            return;
        }
        self.local[packet.shard as usize].quiet = 0;
        // Read again as a connection is read: in pieces, here two, cut
        // somewhere that follows from the bytes.
        let cut = (xxh3_64(bytes) % (bytes.len() as u64 + 1)) as usize;
        let mut link = Link::new(hello, None);
        for piece in [&bytes[..cut], &bytes[cut..]] {
            link.push(piece);
            while let Some(frame) = link
                .next_frame(&members)
                .expect("the bytes were read before")
            {
                shard.frame(frame.kind, frame.group, frame.payload);
                frames -= 1;
            }
        }
        assert_eq!(frames, 0, "the pieces hold what the whole holds");
    }

    /// The snapshot of a shard that ends at `index` is the latest one that
    /// is kept. Removes the files of the earlier ones, except those that
    /// are being sent (`sending`).
    fn keep_snapshot(
        local: &mut Local,
        shard: u32,
        (index, bytes): (u64, Vec<u8>),
        sending: &[u64],
        out: &mut Output<Packet>,
    ) {
        if let Some((before, bytes)) = local.snapshot.replace((index, bytes))
            && before != index
        {
            local.leaving.insert(before, bytes);
        }
        local.leaving.retain(|index, _| sending.contains(index));
        let newer = local.files.split_off(&index);
        for old in std::mem::replace(&mut local.files, newer) {
            if local.leaving.contains_key(&old) {
                local.files.insert(old);
            } else {
                remove_file(&mut local.removed, out, snapshot_file(shard, old));
            }
        }
    }

    /// Ends an iteration of a shard and does what it asks for. `submitted`
    /// are the writes that were handed to the shard in this iteration.
    fn finish(&mut self, shard: u32, now: Now, submitted: &[u64], out: &mut Output<Packet>) {
        if self.passing {
            // The pass of a thread that was away ends with one.
            return;
        }
        self.local[shard as usize].fed_late = false;
        let fault = self.config.fault;
        let checked = shard == self.config.checked_shard;
        let mut todo = crate::shard::Output::new();
        let mut first = true;
        loop {
            let was_empty = self.shards.shard(shard).empty();
            let driver = self.shards.shard(shard);
            let holding = driver.apply_held();
            // An entry that was applied in part goes on, next to those
            // that this iteration begins.
            let whole = driver.applied_mark().is_some() || driver.empty() || !driver.started();
            let result = self.shards.shard_mut(shard).finish(now.wall_ms, &mut todo);
            match result {
                Ok(()) => {}
                // A node that came back on an emptied disk under the id it
                // had, and is told that it has lost what it acknowledged,
                // ends, as a server does. Any other node that is told so
                // has lost what its disk was to keep.
                Err(fatal @ (Fatal::Behind(_) | Fatal::Emptied { .. })) if self.emptied => {
                    out.exit_because(format!("node {}, shard {shard}: {fatal}", self.id));
                    return;
                }
                Err(fatal) => panic!("node {}, shard {shard}: {fatal}", self.id),
            }
            if self.shards.shard_mut(shard).take_caught_up() {
                // The shard goes on meanwhile; it votes when the file is
                // on the disk.
                let file = caught_up_file(shard);
                out.truncate(NOTHING, &file, 0);
                out.write(NOTHING, &file, 0, CAUGHT_UP.to_vec());
                out.sync(self.tokens.token(Done::Recorded { shard }), &file);
            }
            self.note_votes(shard, &todo.frames);
            self.check_under_way(shard, &todo.frames);
            if self.config.transport == Transport::Stream {
                self.shards.route(shard, &mut todo);
                // The connections to nodes that were removed are gone;
                // one is made again when such a node calls.
                for number in todo.closes.drain(..) {
                    self.shards.peer_lost(shard, (number >> 32) + 1);
                }
            }
            // What the shard promises about how much it hands out.
            let applies = |step: &Do<Ticket>| !matches!(step, Do::Read(_) | Do::Snapshot(_));
            assert!(
                !(holding && todo.steps.iter().any(applies)),
                "node {}, shard {shard}: applied while apply is held",
                self.id
            );
            let mut begun: Vec<u64> = todo.entries.iter().map(|entry| entry.index).collect();
            begun.dedup();
            assert!(
                begun.len() <= self.config.apply_entries + usize::from(!whole),
                "node {}, shard {shard}: {} entries at once",
                self.id,
                begun.len()
            );
            let lazy = self.config.lazy_sync;
            let local = &mut self.local[shard as usize];
            // Whether the shard was told something that it has not acted
            // on yet, or has more to apply than it handed out.
            let mut again = todo.more;

            // The log.
            if todo.wal_segment != local.segment {
                // A new file. The one before it is whole before anything
                // is said about this one.
                out.sync(NOTHING, &segment_file(shard, local.segment));
                local.segment = todo.wal_segment;
                local.shift = 0;
                let name = segment_file(shard, local.segment);
                before_creating(&mut local.removed, out, &name);
                out.truncate(NOTHING, &name, 0);
            }
            let (segment, end) = (local.segment, todo.wal_end());
            let file = segment_file(shard, segment);
            let mut early = false;
            // A node that syncs now and then syncs at once what the shard
            // waits for under every setting.
            let unsafe_vote = lazy && fault == Fault::VoteBeforeSync;
            let sync = if lazy { todo.must_sync } else { todo.sync } && !unsafe_vote;
            if !todo.wal.is_empty() {
                let at = todo.wal_offset + local.shift;
                let wal = std::mem::take(&mut todo.wal);
                let done = if unsafe_vote && todo.must_sync {
                    Done::Synced {
                        shard,
                        segment,
                        end,
                    }
                } else {
                    Done::Written {
                        shard,
                        segment,
                        end,
                    }
                };
                out.write(self.tokens.token(done), &file, at, wal);
                local.unsynced = true;
            }
            local.end = end;
            if sync {
                let done = Done::Synced {
                    shard,
                    segment,
                    end,
                };
                out.sync(self.tokens.token(done), &file);
                local.unsynced = false;
                early = fault == Fault::SendBeforePersist;
            }
            for segment in todo.remove_segments.drain(..) {
                remove_file(&mut local.removed, out, segment_file(shard, segment));
            }

            // The network.
            let hello = self.shards.shard(shard).config().hello();
            for (node, frames) in todo.frames.drain(..) {
                let to = (node - 1) as NodeId;
                let mut bytes = Vec::new();
                Link::new(hello, Some(node)).greet(&mut bytes);
                bytes.extend_from_slice(&frames);
                let packet = Packet {
                    shard,
                    connection: 0,
                    sequence: 0,
                    life: 0,
                    kind: PacketKind::Data,
                    bytes,
                };
                out.send(to, packet);
            }
            for (number, bytes) in todo.sends.drain(..) {
                let to = (number >> 32) as NodeId;
                let state = &mut local.peers[to];
                if number != link(to, state.connection) {
                    continue;
                }
                let packet = Packet {
                    shard,
                    connection: state.connection,
                    sequence: state.sent,
                    life: self.life,
                    kind: PacketKind::Data,
                    bytes,
                };
                state.sent += 1;
                out.send(to, packet);
            }

            // The store that a snapshot has just replaced is the one the
            // steps below go on from.
            let driver = self.shards.shard_mut(shard);
            if checked && was_empty && !driver.empty() {
                let state = digest_of(&local.store, &local.table);
                out.restored(driver.applied().0.index, state);
            }

            // The store and the clients.
            let mut steps = std::mem::take(&mut todo.steps);
            let mut entries = std::mem::take(&mut todo.entries);
            if fault == Fault::ReadBeforeApplied {
                let (reads, rest): (Vec<_>, Vec<_>) = steps
                    .into_iter()
                    .partition(|step| matches!(step, Do::Read(_)));
                local
                    .late
                    .push_back((now.monotonic_ms + LATE_MS, entries, rest));
                (entries, steps) = (Vec::new(), reads);
                while let Some((due, ..)) = local.late.front()
                    && *due <= now.monotonic_ms
                {
                    let (_, mut due_entries, due_steps) = local.late.pop_front().expect("one");
                    // The places of the steps in the entries, moved.
                    let moved = entries.len();
                    entries.append(&mut due_entries);
                    steps.extend(due_steps.into_iter().map(|step| match step {
                        Do::Write {
                            entry,
                            now_ms,
                            kind,
                            bytes,
                            ticket,
                        } => Do::Write {
                            entry: entry + moved,
                            now_ms,
                            kind,
                            bytes,
                            ticket,
                        },
                        Do::Applied { entry } => Do::Applied {
                            entry: entry + moved,
                        },
                        read => read,
                    }));
                }
            }
            for step in steps {
                match step {
                    Do::Write {
                        entry,
                        kind,
                        bytes,
                        ticket,
                        now_ms,
                    } => {
                        assert_eq!(kind, OpKind::Command);
                        let op = Op::decode(&entries[entry].data[bytes]).expect("an operation");
                        // What the reply is made of: the request that was
                        // executed, whoever the ticket belongs to.
                        let appended = match &op {
                            Op::Append { value, .. } => value.clone(),
                            _ => Vec::new(),
                        };
                        local.store.execute(op);
                        local.entry_time = Some(now_ms);
                        local.busy = true;
                        local.time_left = TIME_ENTRIES;
                        let appended = if fault == Fault::ReplyOfTheLast {
                            let last = std::mem::replace(&mut local.told, appended.clone());
                            if last.is_empty() { appended } else { last }
                        } else {
                            appended
                        };
                        if let Some(Ticket { id, .. }) = ticket
                            && fault != Fault::AckBeforeCommit
                            && !local.unheard.contains(&id)
                        {
                            let result = Ok(appended);
                            out.reply(Reply { id, result }.encode());
                        }
                    }
                    Do::Read(Ticket { id, key }) => {
                        let value = local.store.get(&key).unwrap_or_default().to_vec();
                        let result = Ok(value);
                        out.reply(Reply { id, result }.encode());
                    }
                    Do::Applied { entry } => {
                        let entry = &entries[entry];
                        let counted = local.store.finish(entry.index);
                        // A store that was not loaded when the shard was
                        // told so is anywhere.
                        assert!(
                            counted.is_ok() || fault == Fault::StepBeforeLoaded,
                            "entries are applied in order"
                        );
                        // An entry without an operation for the store still
                        // carries a time, unless it is the one a leader
                        // began with.
                        let carried = || Some(Entry::parse(&entry.data).ok()?.now_ms());
                        let mut time = local.entry_time.take().or_else(carried);
                        // A change of the members: the entry carries the
                        // members it makes, and no time.
                        if driver.group().log().is_conf(entry.index) {
                            time = None;
                            let made = ConfChange::decode(&entry.data)
                                .and_then(|(change, _)| MemberTable::decode(&change.context))
                                .filter(|made| {
                                    local.table.is_empty()
                                        || matches!(local.table.follow(made), Follow::Change(_))
                                });
                            if let Some(made) = made {
                                local.table = made;
                            }
                        }
                        if checked {
                            out.applied(entry.index, EntryId::of(entry.term, &entry.data));
                            let state = digest_of(&local.store, &local.table);
                            out.applied_state(entry.index, state, time);
                        }
                    }
                    // The snapshot is taken behind the steps, where the
                    // shard is asked what the store then holds.
                    Do::Snapshot(_) => local.snapshot_due = true,
                }
            }
            // What the node took from the entries is what the shard has,
            // unless the store runs behind the shard or was dropped.
            let behind = fault == Fault::ReadBeforeApplied || fault == Fault::StepBeforeLoaded;
            if !behind && !driver.empty() && local.arriving.is_none() {
                assert_eq!(
                    &local.table,
                    driver.members(),
                    "node {}, shard {shard}: the members the entries make",
                    self.id
                );
            }
            if std::mem::take(&mut local.snapshot_due) {
                match driver.begin_snapshot() {
                    // With [`Fault::ReadBeforeApplied`] the store is not
                    // where the shard has it.
                    Some(meta) if meta.mark.index != local.store.applied() => {
                        driver.snapshot_failed(meta.mark.index);
                    }
                    Some(meta) => {
                        // A server refuses to write such a file.
                        assert!(
                            !meta.members.voters().is_empty(),
                            "node {}, shard {shard}: a snapshot at entry {} without members",
                            self.id,
                            meta.mark.index
                        );
                        let index = meta.mark.index;
                        let bytes = encode_snapshot(&meta, &local.store);
                        let name = snapshot_file(shard, index);
                        local.files.insert(index);
                        before_creating(&mut local.removed, out, &name);
                        out.truncate(NOTHING, &name, 0);
                        out.write(NOTHING, &name, 0, bytes.clone());
                        if fault == Fault::CutBeforeDurable {
                            // Written, and not on the disk.
                            let sending = driver.snapshots_sending();
                            Self::keep_snapshot(local, shard, (index, bytes), &sending, out);
                            driver.snapshot_durable(index);
                            again = true;
                        } else {
                            local.writing = Some((index, bytes));
                            let done = Done::Kept { shard, index };
                            out.sync(self.tokens.token(done), &name);
                        }
                    }
                    // An entry is applied in part: after the steps that
                    // end it. Or there is nothing to take any more.
                    None => local.snapshot_due = driver.applied_mark().is_none(),
                }
            }
            let mut refused = Vec::new();
            for (Ticket { id, key }, refusal) in todo.rejected.drain(..) {
                refused.push(id);
                // A write that was acknowledged too early has had its
                // reply.
                let acknowledged = fault == Fault::AckBeforeCommit
                    && key.is_empty()
                    && !(first && submitted.contains(&id));
                // Without an error that would be true, the client hears
                // nothing: its connection would be closed.
                let result = match refusal {
                    Refusal::TryAgain => Some(Err(ClientError::TryAgain)),
                    Refusal::ReadOnly => Some(Err(ClientError::ReadOnly)),
                    Refusal::Unknown if fault == Fault::AckCoveredWrite && key.is_empty() => {
                        Some(Ok(Vec::new()))
                    }
                    Refusal::TooLarge | Refusal::Unknown => None,
                };
                if local.unheard.contains(&id) {
                    continue;
                }
                if refusal == Refusal::TryAgain
                    && let Some(request) = local.handed.remove(&id)
                {
                    local.again.push((id, request));
                }
                if let Some(result) = result
                    && !acknowledged
                {
                    out.reply(Reply { id, result }.encode());
                }
            }
            if first && fault == Fault::AckBeforeCommit {
                for &id in submitted.iter().filter(|id| !refused.contains(id)) {
                    let result = Ok(Vec::new());
                    out.reply(Reply { id, result }.encode());
                }
            }
            first = false;

            // A snapshot that arrives.
            for load in todo.loads.drain(..) {
                match load {
                    Load::Begin { meta, len } => {
                        local.store = KvStore::new();
                        // What was being written is of the store that is
                        // gone; the shard does not wait for it any more.
                        local.writing = None;
                        local.arrivals += 1;
                        local.arriving = Some(Arriving {
                            serial: local.arrivals,
                            meta,
                            bytes: Vec::with_capacity(len as usize),
                            store: None,
                        });
                    }
                    Load::Chunk(bytes) => {
                        local.arrived = true;
                        let arriving = local.arriving.as_mut().expect("a snapshot was begun");
                        arriving.bytes.extend_from_slice(&bytes);
                    }
                    Load::End => {
                        let arriving = local.arriving.as_mut().expect("a snapshot was begun");
                        let index = arriving.meta.mark.index;
                        match decode_snapshot(&arriving.bytes) {
                            Some((meta, store)) if meta == arriving.meta => {
                                arriving.store = Some(store);
                                let name = snapshot_file(shard, index);
                                // A file that holds the snapshot of this
                                // index and is kept stays as it is: written
                                // again, it would for a moment be a file
                                // that a power loss can take.
                                let kept = local.snapshot.as_ref().map(|(index, _)| *index);
                                if kept != Some(index) && !local.leaving.contains_key(&index) {
                                    local.files.insert(index);
                                    before_creating(&mut local.removed, out, &name);
                                    out.truncate(NOTHING, &name, 0);
                                    out.write(NOTHING, &name, 0, arriving.bytes.clone());
                                }
                                let serial = arriving.serial;
                                let done = Done::Stored { shard, serial };
                                out.sync(self.tokens.token(done), &name);
                                if fault == Fault::StepBeforeLoaded {
                                    driver.snapshot_loaded(index);
                                    again = true;
                                }
                            }
                            _ => {
                                local.arriving = None;
                                driver.snapshot_load_failed(index);
                                again = true;
                            }
                        }
                    }
                    Load::Abort => {
                        local.store = KvStore::new();
                        if let Some(arriving) = local.arriving.take() {
                            let index = arriving.meta.mark.index;
                            let kept = local.snapshot.as_ref().map(|(index, _)| *index);
                            let leaving = local.leaving.contains_key(&index);
                            if arriving.store.is_some() && kept != Some(index) && !leaving {
                                local.files.remove(&index);
                                remove_file(&mut local.removed, out, snapshot_file(shard, index));
                            }
                        }
                    }
                }
            }

            // A snapshot that leaves.
            for read in todo.reads.drain(..) {
                let latest = local
                    .snapshot
                    .as_ref()
                    .filter(|(index, _)| *index == read.index);
                let found = latest
                    .map(|(_, bytes)| bytes)
                    .or_else(|| local.leaving.get(&read.index));
                match found {
                    Some(bytes) => {
                        let from = (read.offset as usize).min(bytes.len());
                        let to = (from + read.len).min(bytes.len());
                        let len = bytes.len() as u64;
                        let part = &bytes[from..to];
                        driver.snapshot_bytes(read.to, read.index, read.offset, len, part);
                    }
                    _ => driver.snapshot_unread(read.to),
                }
                again = true;
            }

            if early {
                // Before the disk has said so.
                driver.wal_synced(segment, end);
            } else if !again {
                break;
            }
        }
    }

    /// A member that does not ask for votes (it joins, is a learner, or
    /// waits for a snapshot) and has taken nothing for a shard for
    /// [`KNOCK_TICKS`] ticks calls every node that it does not know to be
    /// removed: it would send nothing by itself, and a node that has
    /// removed it sends it nothing either. With a connection per packet
    /// it sends its members and asks for nothing; a node that has removed
    /// it answers with its own
    /// ([`receive_datagram`](Self::receive_datagram)). With lasting
    /// connections it begins the next connection, whose handshake such a
    /// node answers with its members before it closes.
    fn knock(&mut self, ticks: u64, out: &mut Output<Packet>) {
        if !self.speaks() {
            return;
        }
        for shard in 0..self.config.shards {
            let driver = self.shards.shard(shard);
            let local = &mut self.local[shard as usize];
            // A member that votes asks for votes when it hears nothing,
            // unless it waits for a snapshot: it has dropped its store,
            // and its group stands still until the snapshot is whole.
            // So is one whose cluster is not founded: what the others said
            // may be lost, and nothing else would follow it.
            let asks = driver.group().votes() && !driver.empty() && !driver.held();
            // One that keeps back what arrives does not know that nothing
            // has come.
            let reads = local.waiting == 0 && local.away.is_none();
            if !driver.started() || asks || driver.removed() || !reads {
                local.quiet = 0;
                continue;
            }
            local.quiet += ticks;
            if local.quiet < KNOCK_TICKS {
                continue;
            }
            local.quiet = 0;
            self.counters.knocks += 1;
            let (hello, members) = (driver.config().hello(), driver.members());
            let known = |peer: &NodeId| members.standing(*peer as u64 + 1) != Standing::Removed;
            let peers = (0..local.peers.len()).filter(|&peer| peer != self.id);
            if self.config.transport == Transport::Stream {
                // A lasting connection that the other end has closed says
                // nothing here: the next one is begun, and its handshake
                // gets the answer.
                let peers: Vec<NodeId> = peers.filter(known).collect();
                for peer in peers {
                    let next = self.local[shard as usize].peers[peer].connection + 1;
                    self.reconnect(shard, peer, next);
                }
                continue;
            }
            for peer in peers.filter(known) {
                let node = peer as u64 + 1;
                let mut bytes = Vec::new();
                let mut link = Link::new(hello, Some(node));
                link.greet(&mut bytes);
                link.tell(&mut bytes, shard, driver.members_version(), members);
                let packet = Packet {
                    shard,
                    connection: 0,
                    sequence: 0,
                    life: 0,
                    kind: PacketKind::Data,
                    bytes,
                };
                out.send(peer, packet);
            }
        }
    }

    /// Hands the requests of one arrival to the shards of their keys.
    fn requests(&mut self, now: Now, payload: &[u8], out: &mut Output<Packet>) {
        let requests = Request::decode_all(payload).expect("what a client sends are requests");
        // Each shard gets its part, in the order of the whole.
        let mut parts: Vec<Vec<Request>> = vec![Vec::new(); self.config.shards as usize];
        for request in requests {
            let key = match &request.action {
                Action::Append { key, .. } | Action::Read { key } => key,
            };
            parts[shard_of(key, self.config.shards) as usize].push(request);
        }
        for (number, part) in parts.into_iter().enumerate() {
            if part.is_empty() {
                continue;
            }
            let number = number as u32;
            if let Some(away) = &mut self.local[number as usize].away {
                // The thread does not read what its clients send.
                let mut payload = Vec::new();
                for request in &part {
                    request.encode(&mut payload);
                }
                away.inputs.push(Input::Propose(payload));
                continue;
            }
            let shard = self.shards.shard_mut(number);
            let leads = shard.started() && shard.group().role() == Role::Leader;
            let mut submitted = Vec::new();
            let again = self.config.fault == Fault::ProposeRefused;
            if again && leads {
                let local = &mut self.local[number as usize];
                for (id, request) in local.again.drain(..) {
                    local.unheard.insert(id);
                    let key = Vec::new();
                    shard.write(Ticket { id, key }, &request);
                }
            }
            for Request { id, action } in part {
                match action {
                    Action::Append { key, element } => {
                        let value = element;
                        let request = Op::Append { key, value }.encode();
                        let key = Vec::new();
                        if again {
                            let handed = &mut self.local[number as usize].handed;
                            handed.insert(id, request.clone());
                        }
                        shard.write(Ticket { id, key }, &request);
                        submitted.push(id);
                    }
                    Action::Read { key } if self.config.fault == Fault::LocalRead && leads => {
                        let store = &self.local[number as usize].store;
                        let result = Ok(store.get(&key).unwrap_or_default().to_vec());
                        out.reply(Reply { id, result }.encode());
                    }
                    Action::Read { key }
                        if self.config.fault == Fault::ReadWhileLoading && shard.empty() =>
                    {
                        let store = &self.local[number as usize].store;
                        let result = Ok(store.get(&key).unwrap_or_default().to_vec());
                        out.reply(Reply { id, result }.encode());
                    }
                    Action::Read { key } => shard.read(Ticket { id, key }),
                }
            }
            if self.passing {
                continue;
            }
            if self.rng.chance(self.config.late_permille) {
                self.local[number as usize].fed_late = true;
                self.counters.late_feeds += 1;
            } else {
                self.finish(number, now, &submitted, out);
            }
            if self.rng.chance(self.config.stall_permille) {
                let longest =
                    MAX_STALL_ELECTIONS * self.config.election_ticks as u64 * self.config.tick_ms;
                self.local[number as usize].away = Some(Away {
                    until_ms: now.monotonic_ms + self.rng.between(1, longest),
                    missed: 0,
                    inputs: Vec::new(),
                });
                self.counters.stalls += 1;
            }
        }
    }

    /// The shard whose thread is kept from running and which `input` is
    /// for, if there is one: the input waits until the thread runs again.
    fn kept_from(&self, input: &Input<Packet>) -> Option<u32> {
        let shard = match input {
            Input::Receive { message, .. } => message.shard,
            Input::Storage { token, .. } => match self.tokens.pending.get(token)? {
                Done::Written { shard, .. }
                | Done::Synced { shard, .. }
                | Done::Kept { shard, .. }
                | Done::Stored { shard, .. }
                | Done::Loaded { shard, .. }
                | Done::Recorded { shard }
                | Done::Made { shard, .. } => *shard,
                // It is the node's.
                Done::Founding => return None,
            },
            // Requests are divided among the shards first, and a tick is
            // the node's.
            Input::Propose(_) | Input::Tick => return None,
        };
        let away = |local: &Local| local.away.is_some();
        self.local
            .get(shard as usize)
            .is_some_and(away)
            .then_some(shard)
    }

    /// The thread of `shard` runs again: it takes what arrived while it
    /// was away, in one pass. The [`Shard::finish`] that ends the pass is
    /// the caller's.
    fn take_missed(&mut self, shard: u32, now: Now, out: &mut Output<Packet>) {
        let Some(away) = self.local[shard as usize].away.take() else {
            return;
        };
        self.passing = true;
        for input in away.inputs {
            self.take(now, input, out);
        }
        self.passing = false;
    }
}

impl Replica for ShardNode {
    fn view(&self) -> View {
        let group = self.group();
        let log = group.log();
        View {
            term: group.term(),
            leader: group.role() == Role::Leader,
            first_index: log.first_index(),
            last_index: log.last_index(),
            commit: group.commit_index(),
        }
    }

    fn entry(&self, index: u64) -> Option<EntryId> {
        let entry = self.group().log().entry(index)?;
        Some(EntryId::of(entry.term, &entry.data))
    }

    fn state_digest(&self) -> u64 {
        self.digest_of(self.config.checked_shard)
    }
}

impl Node for ShardNode {
    type Message = Packet;
    type Config = ShardNodeConfig;

    /// A node with a log that its shard will not open (one that is damaged
    /// where it had been synced, or whose records contradict each other)
    /// does nothing to any file and ends. Neither a crash nor a power loss
    /// of the simulated disk leaves such a log; a flipped bit does.
    fn start(boot: Boot<'_, ShardNodeConfig>, out: &mut Output<Packet>) -> Self {
        let config = *boot.config;
        assert!(config.checked_shard < config.shards, "no such shard");
        let mut tokens = Tokens::default();
        let mut counters = Counters::default();
        let unread = boot.disk.files().any(|name| boot.disk.load(name).is_err());
        // What a server keeps in node.meta is in files of their own here.
        // One that reads may still be one that a power loss takes, like a
        // snapshot, so it is synced before the node goes by what it says.
        let of_shards =
            (0..config.shards).flat_map(|shard| [caught_up_file(shard), opened_file(shard)]);
        let of_node = [MEMBERS_FILE, FOUNDING_FILE].map(str::to_owned);
        for file in of_node.into_iter().chain(of_shards) {
            if boot.disk.read(&file).is_some() {
                out.sync(NOTHING, &file);
            }
        }
        // How the node was first started: as its disk says, and on a disk
        // that does not say, as it is started now, which is written down
        // before anything else.
        let members = first_members(boot.disk).unwrap_or_else(|| {
            let members = first_start(boot.id, boot.founders, boot.join, boot.peers);
            out.truncate(NOTHING, MEMBERS_FILE, 0);
            out.write(NOTHING, MEMBERS_FILE, 0, encode_first(&members));
            out.sync(NOTHING, MEMBERS_FILE);
            members
        });
        let mut drawn = Rng::new(boot.seed ^ 0x666f_756e_6469_6e67);
        let founding = config.founding.then(|| {
            assert!(config.transport == Transport::Stream, "needs connections");
            let id = boot.id as u64 + 1;
            let mut founders = members.voters();
            let stored = founding_file(boot.disk);
            if stored.as_ref().is_some_and(|(_, unsure)| *unsure) {
                founders.clear();
            }
            let on_disk = stored.is_some();
            let record = stored.map(|(record, _)| record).unwrap_or_else(|| {
                let record = match founders.is_empty() {
                    true => Record::joining(),
                    false if config.unmarked && !boot.emptied => Record::unmarked(),
                    false => Record::founder(id, &founders, drawn.next_u64()),
                };
                write_founding(&record, false, tokens.token(Done::Founding), out);
                record
            });
            (Founding::new(id, &founders, record), on_disk)
        });
        // The members the groups began with, as far as the node knows.
        let named = match founding_file(boot.disk) {
            Some((_, true)) => MemberTable::default(),
            _ => members.clone(),
        };
        // Every shard is looked at before one is opened.
        let gone =
            |shard: &u32| log_made(boot.disk, *shard) && segments_of(boot.disk, *shard).is_empty();
        let gone: Vec<u32> = (0..config.shards).filter(gone).collect();
        let mut refused = (!gone.is_empty() && config.fault != Fault::ForgetOpened)
            .then(|| format!("node {}: the logs of the shards {gone:?} are gone", boot.id));
        let (shards, local): (Vec<_>, Vec<_>) = (0..config.shards)
            .map(|shard| {
                let opened =
                    Self::open(shard, true, &boot, &named, &mut tokens, &mut counters, out);
                opened.unwrap_or_else(|error| {
                    refused.get_or_insert(error);
                    // In the place of the shard that is not there, one
                    // that never starts: the node ends before it could.
                    // It is given no members, which every node can be
                    // opened with.
                    let none = MemberTable::default();
                    Self::open(shard, false, &boot, &none, &mut tokens, &mut counters, out)
                        .expect("a shard without files")
                })
            })
            .unzip();
        if let Some(reason) = refused {
            *out = Output::new();
            out.exit_because(reason);
        } else if unread {
            // What a file holds is not known: nothing is done to any of
            // them, and the node ends.
            *out = Output::new();
            out.exit();
        } else {
            // The files that were removed, now or before the process went
            // down the last time, are gone for good before a file is
            // created that may have the name of one of them.
            out.sync_dir(NOTHING);
        }
        let mut node = Self {
            id: boot.id,
            life: boot.life,
            config,
            shards: NodeShards::new(shards, drawn.next_u64()),
            local,
            tokens,
            last_tick_ms: boot.now.monotonic_ms,
            ticker: Ticker::new(
                Duration::from_millis(boot.now.monotonic_ms),
                Duration::from_millis(config.tick_ms),
            ),
            passing: false,
            disk_failed: false,
            counters,
            rng: Rng::new(boot.seed ^ 0x6170_706c_7968_6f6c),
            votes: Vec::new(),
            emptied: boot.emptied,
            first: members,
            founding,
            leave_left: config.leave_ticks,
        };
        if node.speaks() {
            node.open_links();
            if let Some((founding, _)) = &node.founding {
                let says = founding.says();
                for shard in 0..config.shards {
                    node.shards.links_mut(shard).say(says.clone());
                }
            }
        }
        node
    }

    /// A shard finds every damage before the last sync mark of its log:
    /// in the segment file that mark is in, before the mark, and anywhere
    /// in the segment files before that one. From there on it takes damage
    /// for what a crash left of a write (see [`crate::wal`]), and in a
    /// snapshot file it takes any damage for that.
    fn guarded_len(disk: &Disk, file: &str) -> usize {
        let Some((shard, segment)) = segment_of(file) else {
            return 0;
        };
        let mut marks = segments_of(disk, shard)
            .into_iter()
            .filter_map(|(segment, bytes)| Some((segment, crate::wal::last_sync_mark(bytes)?)));
        match marks.next_back() {
            Some((last, mark)) if last == segment => mark,
            Some((last, _)) if last > segment => disk.read(file).map_or(0, <[u8]>::len),
            _ => 0,
        }
    }

    fn step(&mut self, now: Now, input: Input<Packet>, out: &mut Output<Packet>) {
        if let Some(shard) = self.kept_from(&input)
            && let Some(away) = &mut self.local[shard as usize].away
        {
            away.inputs.push(input);
            return;
        }
        self.take(now, input, out);
        self.follow_founding(out);
    }
}

impl ShardNode {
    /// Does what follows from an input that the node, and the thread of
    /// the shard it is for, is there to take.
    fn take(&mut self, now: Now, input: Input<Packet>, out: &mut Output<Packet>) {
        match input {
            Input::Storage {
                token,
                result: Err(_),
            } if self.config.fault != Fault::TrustFailedDisk => {
                // What the file holds is not known any more. The shard
                // stops and gives back what waited in it; the node starts
                // over from the disk with its next tick.
                // An operation on the log of a shard stops that shard. Of
                // any other the node does not know what it was about.
                let stopped = match self.tokens.pending.remove(&token) {
                    Some(Done::Written { shard, .. } | Done::Synced { shard, .. }) => {
                        shard..shard + 1
                    }
                    _ => 0..self.config.shards,
                };
                self.disk_failed = true;
                for shard in stopped {
                    self.shards.shard_mut(shard).wal_failed();
                    self.finish(shard, now, &[], out);
                }
            }
            Input::Storage { token, .. } => {
                let Some(done) = self.tokens.pending.remove(&token) else {
                    return;
                };
                let fault = self.config.fault;
                let about_log = matches!(done, Done::Written { .. } | Done::Synced { .. });
                if self.disk_failed && !about_log && fault != Fault::TrustFailedDisk {
                    // The operation that failed may have been part of
                    // this snapshot: its file is not one to count on.
                    return;
                }
                let shard = match done {
                    Done::Founding => {
                        self.take_founding(now, out);
                        return;
                    }
                    Done::Written {
                        shard,
                        segment,
                        end,
                    } => {
                        self.shards.shard_mut(shard).wal_written(segment, end);
                        shard
                    }
                    Done::Synced {
                        shard,
                        segment,
                        end,
                    } => {
                        self.shards.shard_mut(shard).wal_synced(segment, end);
                        shard
                    }
                    Done::Kept { shard, index } => {
                        let local = &mut self.local[shard as usize];
                        if local.writing.as_ref().is_some_and(|(at, _)| *at == index)
                            && let Some(written) = local.writing.take()
                        {
                            let sending = self.shards.shard(shard).snapshots_sending();
                            Self::keep_snapshot(local, shard, written, &sending, out);
                            self.shards.shard_mut(shard).snapshot_durable(index);
                        }
                        shard
                    }
                    Done::Made {
                        shard,
                        segment,
                        end,
                    } => {
                        let file = opened_file(shard);
                        out.truncate(NOTHING, &file, 0);
                        out.write(NOTHING, &file, 0, OPENED.to_vec());
                        let done = Done::Synced {
                            shard,
                            segment,
                            end,
                        };
                        out.sync(self.tokens.token(done), &file);
                        return;
                    }
                    Done::Recorded { shard } => {
                        self.shards.shard_mut(shard).caught_up_recorded();
                        shard
                    }
                    Done::Stored { shard, serial } => {
                        let arriving = &self.local[shard as usize].arriving;
                        if let Some(arriving) = arriving
                            && arriving.serial == serial
                        {
                            // Loading takes its time: that of another sync.
                            let index = arriving.meta.mark.index;
                            let done = Done::Loaded { shard, serial };
                            out.sync(self.tokens.token(done), &snapshot_file(shard, index));
                        }
                        return;
                    }
                    Done::Loaded { shard, serial } => {
                        let local = &mut self.local[shard as usize];
                        let arrived = |arriving: &Arriving| {
                            arriving.serial == serial && arriving.store.is_some()
                        };
                        if local.arriving.as_ref().is_some_and(arrived)
                            && let Some(arriving) = local.arriving.take()
                            && let Some(store) = arriving.store
                        {
                            let index = arriving.meta.mark.index;
                            local.store = store;
                            local.table = arriving.meta.members.clone();
                            let sending = self.shards.shard(shard).snapshots_sending();
                            Self::keep_snapshot(
                                local,
                                shard,
                                (index, arriving.bytes),
                                &sending,
                                out,
                            );
                            if fault != Fault::StepBeforeLoaded {
                                self.shards.shard_mut(shard).snapshot_loaded(index);
                            }
                        }
                        shard
                    }
                };
                self.finish(shard, now, &[], out);
            }
            Input::Propose(payload) => self.requests(now, &payload, out),
            Input::Tick if self.disk_failed => out.exit(),
            Input::Tick => {
                // After a stall more than one tick is due.
                let passed = now.monotonic_ms.saturating_sub(self.last_tick_ms);
                let due = (passed / self.config.tick_ms).clamp(1, MAX_TICKS);
                self.last_tick_ms = now.monotonic_ms;
                let rule = self.config.ticks;
                let ticks = match rule {
                    Ticks::MadeUp => {
                        self.counters.ticks_made_up += due - 1;
                        due
                    }
                    Ticks::OneLate => {
                        // One tick per timer. A timer that finds the
                        // node late by its own clock (it was stalled, or
                        // the clock jumped) is none: what arrived
                        // meanwhile is delivered after this timer, and
                        // the next timer is the tick that a server gives
                        // once it has taken it. A clock that runs slower
                        // than the timers come takes no tick away.
                        let at = Duration::from_millis(now.monotonic_ms);
                        if self.ticker.due(at) == Due::Late {
                            self.counters.ticks_dropped += due - 1;
                            return;
                        }
                        1
                    }
                };
                // A node that was removed from the cluster ends, once
                // every one of its shards knows: a group that has not
                // made the removal still counts the node, and may need
                // its vote to make it. No number of ticks ends that
                // wait: a shard that never learns of the removal keeps
                // the node up until the operator stops it.
                let left = |shard| self.shards.shard(shard).removed();
                if left(0) {
                    let early = self.config.fault == Fault::LeaveBeforeFollowed;
                    let all = early || (1..self.config.shards).all(left);
                    if all {
                        if self.leave_left == 0 {
                            out.exit_because(format!(
                                "node {} is no longer a member of the cluster: it was removed",
                                self.id
                            ));
                            return;
                        }
                        self.leave_left = self.leave_left.saturating_sub(ticks);
                    }
                }
                // The threads that run at this tick, and the ticks each
                // gives its shard: one that was away gives those it
                // missed as the rule says.
                let mut given = vec![ticks; self.config.shards as usize];
                let mut back = Vec::new();
                for shard in 0..self.config.shards {
                    let Some(away) = &mut self.local[shard as usize].away else {
                        continue;
                    };
                    if now.monotonic_ms < away.until_ms {
                        away.missed += ticks;
                        given[shard as usize] = 0;
                        continue;
                    }
                    let missed = away.missed;
                    back.push(shard);
                    if self.local[shard as usize].fed_late {
                        self.counters.stalls_over_late += 1;
                    }
                    match rule {
                        Ticks::MadeUp => {
                            given[shard as usize] = (missed + ticks).min(MAX_TICKS);
                            self.counters.ticks_made_up += missed;
                        }
                        Ticks::OneLate => {
                            self.counters.ticks_dropped += missed;
                            self.take_missed(shard, now, out);
                        }
                    }
                }
                let most = given.iter().copied().max().unwrap_or(0);
                for round in 0..most {
                    for shard in 0..self.config.shards {
                        if given[shard as usize] > round {
                            self.shards.tick_shard(shard);
                        }
                    }
                }
                self.age_connections(ticks);
                self.knock(ticks, out);
                let nodes = self.local[0].peers.len() as u64;
                for shard in 0..self.config.shards {
                    if given[shard as usize] == 0 {
                        // Its thread does not run.
                        continue;
                    }
                    if rule == Ticks::MadeUp && back.contains(&shard) {
                        // Behind the ticks, and before the pass ends.
                        self.take_missed(shard, now, out);
                    }
                    // What a snapshot's frames of the last tick were sent
                    // on has taken them by now.
                    let driver = self.shards.shard_mut(shard);
                    if driver.sending() > 0 {
                        for node in 1..=nodes {
                            driver.snapshot_sent(node);
                        }
                    }
                    let local = &mut self.local[shard as usize];
                    // Apply is held for a while after some of the ticks at
                    // which the store was busy.
                    let busy = std::mem::take(&mut local.busy);
                    if local.held > 0 {
                        local.held = local.held.saturating_sub(ticks);
                        if local.held == 0 {
                            driver.release_apply();
                        }
                    } else if busy && self.rng.chance(self.config.hold_permille) {
                        local.held = self.rng.between(1, MAX_HOLD_TICKS);
                        driver.hold_apply();
                        self.counters.holds_begun += 1;
                    }
                    // The frames of the shard are kept back for a while at
                    // some of the ticks before which bytes of a snapshot
                    // arrived: the node has something to load. A node
                    // that said it waits when nothing has come in would
                    // keep a snapshot alive that nobody sends any more.
                    let arrived = std::mem::take(&mut local.arrived);
                    let taken = if local.waiting > 0 {
                        driver.snapshot_waits();
                        local.waiting = local.waiting.saturating_sub(ticks);
                        local.waiting == 0
                    } else {
                        if self.config.wait_permille > 0
                            && arrived
                            && local.arriving.is_some()
                            && self.rng.chance(self.config.wait_permille)
                        {
                            local.waiting = self.rng.between(1, MAX_WAIT_TICKS);
                            driver.snapshot_waits();
                            self.counters.waits_begun += 1;
                        }
                        false
                    };
                    // The store's time, where no write moves it.
                    let behind = driver.applied_time() + TIME_BEHIND_MS < now.wall_ms;
                    if self.config.time_entries
                        && local.time_left > 0
                        && behind
                        && driver.advance_time()
                    {
                        local.time_left -= 1;
                    }
                    // The sync of what was written since the last one.
                    if self.config.lazy_sync && local.unsynced && self.rng.chance(500) {
                        local.unsynced = false;
                        let done = Done::Synced {
                            shard,
                            segment: local.segment,
                            end: local.end,
                        };
                        let file = segment_file(shard, local.segment);
                        out.sync(self.tokens.token(done), &file);
                        self.counters.late_syncs += 1;
                    }
                    self.finish(shard, now, &[], out);
                    if taken {
                        let kept = std::mem::take(&mut self.local[shard as usize].kept);
                        for (from, message) in kept {
                            self.receive(from, message, now, out);
                        }
                    }
                }
            }
            Input::Receive { from, message } => {
                let shard = message.shard;
                if shard >= self.config.shards {
                    self.counters.packets_refused += 1;
                    return;
                }
                let local = &mut self.local[shard as usize];
                if local.waiting > 0 {
                    local.kept.push((from, message));
                    self.counters.packets_kept += 1;
                    return;
                }
                self.receive(from, message, now, out);
            }
        }
    }
}

#[cfg(test)]
mod tests;
