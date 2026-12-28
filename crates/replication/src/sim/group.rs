//! A member of a real group as a node of the simulation.
//!
//! [`GroupNode`] puts the parts of a replica together the way a server
//! thread will, with the simulation in the place of the kernel:
//!
//! * **The protocol** is a [`Group`]. Its timer is the node's tick, drawn
//!   from the node's monotonic clock, and its election timeouts follow from
//!   the seed the node is started with.
//! * **The disk.** The records a [`Ready`](crate::group::Ready) appends are
//!   written to one segment of the [write-ahead log](crate::wal) on the
//!   simulated disk, and synced if the ready asks for it;
//!   [`Group::persisted`] is called when the disk says so. A node that
//!   starts reads the segment back, cuts off a torn tail, and rebuilds its
//!   [`ShardLog`] with [`ShardLog::recover`]. It then syncs the file once
//!   and does nothing before that has completed: after a process crash the
//!   file may hold records that were written and never synced, and a
//!   member that acknowledged them again from memory would have promised
//!   what a power loss can still take.
//! * **The network.** Every message is encoded with the protocol's own
//!   encoding and wrapped into a [frame](crate::peer); the receiver checks
//!   and decodes it. One frame travels as one packet.
//! * **Clients.** A request is an append to a key or a read of a key
//!   ([`Request`]), and several may arrive together, as a pipeline does.
//!   A leader queues them in a [`CommitQueue`]: the appends of one arrival
//!   become one [log entry](crate::entry), a read waits for a read index
//!   and for the writes before it, and each is answered when the queue
//!   says so. A member that does not lead refuses. The store is a
//!   [`KvStore`].
//!
//! A leader that has not yet committed an entry of its term cannot take a
//! read index request of its own ([`Group::read_index`] says so). The node
//! keeps the batch and asks again after every step until it is taken.
//!
//! [`Fault`] leaves out one of the rules the above depends on, to see
//! whether the checks notice.

use std::collections::VecDeque;

use raft::protocompat::PbMessage;
use xxhash_rust::xxh3::xxh3_64;

use crate::commit::{ClientError, CommitQueue, Step};
use crate::entry::{Entry, EntryWriter, OpKind};
use crate::group::{Committed, Group, GroupConfig, Message, Role, silent};
use crate::log::ShardLog;
use crate::peer::{Frame, FrameKind, encode_frame};
use crate::wal::{Identity, RecordWriter, Replay, ReplayError, SegmentHeader, SnapshotMark};

use super::history::{Action, History, Outcome};
use super::store::Op;
use super::world::ClientEvent;
use super::{Boot, EntryId, Input, KvStore, Node, NodeId, Now, Output, Replica, Rng, View};

/// The file a node keeps its log in.
pub const FILE: &str = "wal";
/// The group every frame is for.
const GROUP: u32 = 0;
/// The token of the sync a node starts with.
const START: u64 = 1;
/// Most ticks made up for at once after a stall.
const MAX_TICKS: u64 = 100;

/// A rule that a node leaves out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// None: the node as it should be.
    None,
    /// The node tells the protocol that a ready is on disk when it has
    /// only been handed to the disk, so that votes and acknowledgements
    /// leave before the sync.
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
}

/// The settings of the nodes of a group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupNodeConfig {
    /// The tick interval the simulation runs with, in milliseconds.
    pub tick_ms: u64,
    /// See [`GroupConfig::election_ticks`].
    pub election_ticks: usize,
    /// See [`GroupConfig::heartbeat_ticks`].
    pub heartbeat_ticks: usize,
    /// See [`GroupConfig::max_message_bytes`]. Small, so that catching a
    /// follower up takes several messages.
    pub max_message_bytes: u64,
    /// The rule to leave out.
    pub fault: Fault,
}

impl Default for GroupNodeConfig {
    /// Ticks of 100 ms, an election after 10 to 19 of them, a heartbeat
    /// every tick, 512 bytes of entries per message, and no fault.
    fn default() -> Self {
        Self {
            tick_ms: 100,
            election_ticks: 10,
            heartbeat_ticks: 1,
            max_message_bytes: 512,
            fault: Fault::None,
        }
    }
}

/// One frame on its way between two nodes.
#[derive(Clone, PartialEq, Eq)]
pub struct Packet(pub Vec<u8>);

impl std::fmt::Debug for Packet {
    /// The length and a checksum: enough to tell two packets apart in a
    /// trace.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "frame {} bytes {:016x}", self.0.len(), xxh3_64(&self.0))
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

/// Where the reply to a queued request goes.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Ticket {
    id: u64,
    /// The key to read; empty for a write.
    key: Vec<u8>,
}

/// A ready whose records are on their way to the disk.
#[derive(Clone, Copy, Debug)]
struct Unpersisted {
    number: u64,
    /// The token of the disk operation it waits for, if it still waits.
    waits_for: Option<u64>,
}

/// A committed entry that is being applied.
#[derive(Clone, Debug)]
struct Applying {
    index: u64,
    id: EntryId,
    ops: Vec<Vec<u8>>,
    /// The next operation to apply.
    next: usize,
}

/// What a node counts of what it did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counters {
    /// Packets that were not a valid frame with a message for this group.
    pub packets_refused: u64,
    /// Messages the protocol refused.
    pub messages_refused: u64,
    /// Read index requests the protocol dropped at once, to be made again.
    pub read_index_retries: u64,
    /// Entries applied whose time is before that of the entry before
    /// them. A leader stamps an entry with its wall clock, or with the
    /// latest time it has proposed or applied if that is later; it has not
    /// applied, and so not seen, what an earlier leader proposed last.
    pub time_went_back: u64,
    /// Operations of an entry that had to wait for a read queued before
    /// them.
    pub holds: u64,
}

/// A member of a group as a node of the simulation; see the
/// [module](self).
pub struct GroupNode {
    id: NodeId,
    config: GroupNodeConfig,
    group: Group,
    /// `false` until the sync a node starts with has completed.
    started: bool,
    last_tick_ms: u64,

    wal: RecordWriter,
    file_len: u64,
    unpersisted: VecDeque<Unpersisted>,

    queue: CommitQueue<Ticket>,
    store: KvStore,
    committed: VecDeque<Committed>,
    applying: Option<Applying>,
    /// The term this node leads and queues requests in.
    leading: Option<u64>,
    /// The batch of reads whose read index request was dropped.
    read_retry: Option<u64>,
    /// The latest time an entry was proposed or applied with.
    last_stamp: u64,
    /// The time of the entry applied last.
    applied_stamp: u64,
    counters: Counters,
}

impl GroupNode {
    /// The protocol's side of the node.
    pub fn group(&self) -> &Group {
        &self.group
    }

    /// The node's store.
    pub fn store(&self) -> &KvStore {
        &self.store
    }

    /// Number of requests that wait in the node's queue.
    pub fn queued(&self) -> usize {
        self.queue.len()
    }

    /// What the node counted.
    pub fn counters(&self) -> Counters {
        self.counters
    }

    fn leads(&self) -> bool {
        self.group.role() == Role::Leader
    }

    fn send(&self, messages: Vec<Message>, out: &mut Output<Packet>) {
        for message in messages {
            let Some(to) = message.to.checked_sub(1) else {
                continue;
            };
            let mut bytes = Vec::new();
            encode_frame(
                &mut bytes,
                FrameKind::Message,
                GROUP,
                &message.encode_to_vec(),
            )
            .expect("a message is far below the longest payload");
            out.send(to as NodeId, Packet(bytes));
        }
    }

    fn receive(&mut self, packet: &Packet) {
        let message = match Frame::decode(&packet.0) {
            Ok(Some((frame, len)))
                if len == packet.0.len()
                    && frame.kind == FrameKind::Message
                    && frame.group == GROUP =>
            {
                Message::decode(frame.payload).ok()
            }
            _ => None,
        };
        let Some(message) = message else {
            self.counters.packets_refused += 1;
            return;
        };
        if self.group.step(message).is_err() {
            self.counters.messages_refused += 1;
        }
    }

    fn refuse(&self, id: u64, out: &mut Output<Packet>) {
        // Another member is known to lead: the request belongs there.
        let leader = self.group.leader();
        let error = if leader != 0 && leader != self.group.id() {
            ClientError::ReadOnly
        } else {
            ClientError::TryAgain
        };
        let result = Err(error);
        out.reply(Reply { id, result }.encode());
    }

    fn answer_read(&self, ticket: Ticket, out: &mut Output<Packet>) {
        let value = self.store.get(&ticket.key).unwrap_or_default().to_vec();
        let reply = Reply {
            id: ticket.id,
            result: Ok(value),
        };
        out.reply(reply.encode());
    }

    fn answer_rejected(&mut self, out: &mut Output<Packet>) {
        let leader = self.group.leader();
        let leader_known = leader != 0 && leader != self.group.id();
        while let Some((ticket, rejection)) = self.queue.pop_rejected() {
            // A write that was acknowledged too early has had its reply.
            if self.config.fault == Fault::AckBeforeCommit && ticket.key.is_empty() {
                continue;
            }
            // Without an error that would be true, the client hears
            // nothing.
            if let Some(error) = rejection.client_error(leader_known) {
                let reply = Reply {
                    id: ticket.id,
                    result: Err(error),
                };
                out.reply(reply.encode());
            }
        }
    }

    /// Takes what a client sent at once.
    fn requests(&mut self, now: Now, payload: &[u8], out: &mut Output<Packet>) {
        let requests = Request::decode_all(payload).expect("what a client sends are requests");
        if !self.started || !self.leads() {
            for request in requests {
                self.refuse(request.id, out);
            }
            return;
        }
        let stamp = now.wall_ms.max(self.last_stamp);
        let mut entry = Vec::new();
        let mut writer = EntryWriter::new(&mut entry, stamp);
        let mut writes = Vec::new();
        for request in requests {
            let id = request.id;
            match request.action {
                Action::Append { key, element } => {
                    let value = element;
                    writer.command(&Op::Append { key, value }.encode());
                    let key = Vec::new();
                    self.queue.push_write(Ticket { id, key });
                    writes.push(id);
                }
                Action::Read { key } if self.config.fault == Fault::LocalRead => {
                    self.answer_read(Ticket { id, key }, out);
                }
                Action::Read { key } => self.queue.push_read(Ticket { id, key }),
            }
        }
        if !writes.is_empty() {
            let term = self.group.term();
            match self.group.propose(entry) {
                Ok(index) => {
                    self.last_stamp = stamp;
                    self.queue.proposed(term, index, writes.len());
                    if self.config.fault == Fault::AckBeforeCommit {
                        for id in writes {
                            let result = Ok(Vec::new());
                            out.reply(Reply { id, result }.encode());
                        }
                    }
                }
                Err(_) => {
                    self.queue.leadership_lost();
                    self.answer_rejected(out);
                }
            }
        }
        if let Some(batch) = self.queue.seal_reads() {
            self.read_retry = Some(batch);
        }
    }

    /// Asks again for the read index that the protocol dropped.
    fn retry_read_index(&mut self) {
        let Some(batch) = self.read_retry else {
            return;
        };
        // A member that leads no more has no reads left to ask for.
        if !self.leads() || self.group.read_index(batch) {
            self.read_retry = None;
        } else {
            self.counters.read_index_retries += 1;
        }
    }

    /// Follows the protocol in and out of leadership.
    fn follow_role(&mut self, out: &mut Output<Packet>) {
        let leading = self.leads().then(|| self.group.term());
        if leading == self.leading {
            return;
        }
        if self.leading.is_some() {
            self.queue.leadership_lost();
            self.answer_rejected(out);
            self.read_retry = None;
        }
        self.leading = leading;
    }

    /// Takes everything the protocol has to do. Returns `false` if there
    /// was nothing.
    fn take_readies(&mut self, out: &mut Output<Packet>) -> bool {
        let mut any = false;
        let mut records = Vec::new();
        while let Some(ready) = self.group.ready(&mut self.wal, &mut records) {
            any = true;
            self.send(ready.messages, out);
            self.committed.extend(ready.committed);
            for read in ready.reads {
                self.queue.read_confirmed(read.context, read.index);
            }
            let write = ready.number * 2;
            let mut waits_for = None;
            if !records.is_empty() {
                let len = records.len() as u64;
                out.write(write, FILE, self.file_len, std::mem::take(&mut records));
                self.file_len += len;
                waits_for = Some(write);
            }
            if ready.must_sync {
                out.sync(write + 1, FILE);
                waits_for = Some(write + 1);
            }
            if self.config.fault == Fault::SendBeforePersist {
                waits_for = None;
            }
            self.unpersisted.push_back(Unpersisted {
                number: ready.number,
                waits_for,
            });
        }
        any
    }

    /// Tells the protocol about the readies that are on disk, in order.
    /// Returns `false` if there was none.
    fn release_persisted(&mut self, out: &mut Output<Packet>) -> bool {
        let mut last = None;
        while let Some(ready) = self
            .unpersisted
            .pop_front_if(|ready| ready.waits_for.is_none())
        {
            last = Some(ready.number);
        }
        let Some(number) = last else {
            return false;
        };
        let messages = self.group.persisted(number);
        self.send(messages, out);
        true
    }

    /// Applies committed entries until none is left or the queue holds
    /// the next operation back. Returns `false` if nothing was done.
    fn apply(&mut self, out: &mut Output<Packet>) -> bool {
        let mut any = false;
        loop {
            // Reads that became free without an entry.
            if self.applying.is_none() {
                while let Some(ticket) = self.queue.next_read() {
                    self.answer_read(ticket, out);
                    any = true;
                }
            }
            let mut entry = match self.applying.take() {
                Some(entry) => entry,
                None => {
                    let Some(committed) = self.committed.pop_front() else {
                        return any;
                    };
                    let mut ops = Vec::new();
                    // The entry a leader begins its term with is empty.
                    if !committed.data.is_empty() {
                        let entry = Entry::parse(&committed.data).expect("an entry of this node");
                        if entry.now_ms() < self.applied_stamp {
                            self.counters.time_went_back += 1;
                        }
                        self.applied_stamp = entry.now_ms();
                        self.last_stamp = self.last_stamp.max(entry.now_ms());
                        for op in entry.ops() {
                            assert_eq!(op.kind, OpKind::Command);
                            ops.push(op.bytes.to_vec());
                        }
                    }
                    self.queue.begin_entry(committed.term, committed.index);
                    self.answer_rejected(out);
                    Applying {
                        index: committed.index,
                        id: EntryId::of(committed.term, &committed.data),
                        ops,
                        next: 0,
                    }
                }
            };
            while entry.next < entry.ops.len() {
                match self.queue.next_op() {
                    Step::Read(ticket) => self.answer_read(ticket, out),
                    Step::Apply(ticket) => {
                        let op = Op::decode(&entry.ops[entry.next]).expect("an operation");
                        self.store.execute(op);
                        entry.next += 1;
                        if let Some(Ticket { id, .. }) = ticket
                            && self.config.fault != Fault::AckBeforeCommit
                        {
                            let result = Ok(Vec::new());
                            out.reply(Reply { id, result }.encode());
                        }
                    }
                    Step::Hold => {
                        self.counters.holds += 1;
                        self.applying = Some(entry);
                        return any;
                    }
                }
                any = true;
            }
            self.queue.end_entry();
            self.answer_rejected(out);
            self.store
                .finish(entry.index)
                .expect("entries are applied in order");
            out.applied(entry.index, entry.id);
            self.group.applied(entry.index);
            any = true;
        }
    }

    /// Does what follows from an input, until nothing is left to do.
    fn settle(&mut self, out: &mut Output<Packet>) {
        loop {
            let mut any = self.take_readies(out);
            any |= self.release_persisted(out);
            self.follow_role(out);
            self.retry_read_index();
            any |= self.apply(out);
            if !any {
                break;
            }
        }
    }
}

impl Replica for GroupNode {
    fn view(&self) -> View {
        let log = self.group.log();
        View {
            term: self.group.term(),
            leader: self.leads(),
            first_index: log.first_index(),
            last_index: log.last_index(),
            commit: self.group.commit_index(),
        }
    }

    fn entry(&self, index: u64) -> Option<EntryId> {
        let entry = self.group.log().entry(index)?;
        Some(EntryId::of(entry.term, &entry.data))
    }

    fn state_digest(&self) -> u64 {
        self.store.digest()
    }
}

impl Node for GroupNode {
    type Message = Packet;
    type Config = GroupNodeConfig;

    /// # Panics
    ///
    /// If the node's file holds a log that cannot be used: one that is
    /// damaged before its end, or whose records contradict each other.
    /// Neither a crash nor a power loss of the simulated disk leaves one.
    fn start(boot: Boot<'_, GroupNodeConfig>, out: &mut Output<Packet>) -> Self {
        let config = *boot.config;
        let voters: Vec<u64> = (1..=boot.nodes as u64).collect();
        let identity = Identity {
            cluster: 1,
            node: boot.id as u64 + 1,
            shard: GROUP,
            shards: 1,
        };
        let mut replay = Replay::new(identity);
        let read = boot
            .disk
            .read(FILE)
            .map(|bytes| (bytes.len(), replay.segment(bytes)));
        let (log, wal, file_len) = match read {
            Some((len, Ok(report))) => {
                // What follows the last valid record is what a crash left
                // of a write.
                let mut end = len;
                if report.valid_len < len && config.fault != Fault::KeepTornTail {
                    out.truncate(0, FILE, report.valid_len as u64);
                    end = report.valid_len;
                }
                let log = ShardLog::recover(&voters, replay.state(), SnapshotMark::default())
                    .unwrap_or_else(|error| panic!("node {}: {error}", boot.id));
                (log, RecordWriter::new(report.chain), end as u64)
            }
            // No file, or one whose header never reached the disk: the
            // node has never done anything.
            None | Some((_, Err(ReplayError::Header(_)))) => {
                let header = SegmentHeader {
                    identity,
                    sequence: 0,
                    first_index: 1,
                };
                let mut bytes = Vec::new();
                let wal = RecordWriter::new(header.encode(&mut bytes));
                let len = bytes.len() as u64;
                out.truncate(0, FILE, 0);
                out.write(0, FILE, 0, bytes);
                (ShardLog::new(&voters), wal, len)
            }
            Some((_, Err(error))) => panic!("node {}: {error}", boot.id),
        };
        let started = config.fault == Fault::SkipStartSync;
        if !started {
            out.sync(START, FILE);
        }
        let group_config = GroupConfig {
            election_ticks: config.election_ticks,
            heartbeat_ticks: config.heartbeat_ticks,
            max_message_bytes: config.max_message_bytes,
            election_seed: Some(boot.seed),
            ..GroupConfig::new(boot.id as u64 + 1)
        };
        let group = Group::new(&group_config, log, &silent()).expect("valid settings");
        Self {
            id: boot.id,
            config,
            group,
            started,
            last_tick_ms: boot.now.monotonic_ms,
            wal,
            file_len,
            unpersisted: VecDeque::new(),
            queue: CommitQueue::new(0),
            store: KvStore::new(),
            committed: VecDeque::new(),
            applying: None,
            leading: None,
            read_retry: None,
            last_stamp: 0,
            applied_stamp: 0,
            counters: Counters::default(),
        }
    }

    fn step(&mut self, now: Now, input: Input<Packet>, out: &mut Output<Packet>) {
        match input {
            Input::Storage { result: Err(_), .. } => {
                // What the file holds is not known any more: start over
                // from the disk.
                out.exit();
                return;
            }
            Input::Storage { token: START, .. } => self.started = true,
            Input::Storage { token, .. } => {
                for ready in &mut self.unpersisted {
                    if ready.waits_for == Some(token) {
                        ready.waits_for = None;
                    }
                }
            }
            Input::Propose(payload) => self.requests(now, &payload, out),
            Input::Tick => {
                // After a stall more than one tick is due.
                let passed = now.monotonic_ms.saturating_sub(self.last_tick_ms);
                let ticks = (passed / self.config.tick_ms).clamp(1, MAX_TICKS);
                self.last_tick_ms = now.monotonic_ms;
                if self.started {
                    for _ in 0..ticks {
                        self.group.tick();
                    }
                }
            }
            Input::Receive { message, .. } => {
                if self.started {
                    self.receive(&message);
                }
            }
        }
        if self.started {
            self.settle(out);
        }
    }
}

impl std::fmt::Debug for GroupNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GroupNode")
            .field("id", &self.id)
            .field("role", &self.group.role())
            .field("term", &self.group.term())
            .field("commit", &self.group.commit_index())
            .field("applied", &self.store.applied())
            .field("queued", &self.queue.len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
