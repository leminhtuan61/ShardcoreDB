//! The members of real groups as a node of the simulation.
//!
//! [`GroupNode`] puts the parts of a replica together the way a server
//! will, with the simulation in the place of the kernel. A node has one
//! or more shards, and for each of them:
//!
//! * **The protocol** is a [`Group`]. Its timer is the node's tick, drawn
//!   from the node's monotonic clock, and its election timeouts follow from
//!   the seed the node is started with. After every tick the shard's
//!   [`ShardPolicy`] publishes the member's state to the node's
//!   [`NodeView`] and does what it takes to bring the leaders of all shards
//!   onto one node.
//! * **The disk.** The records a [`Ready`](crate::group::Ready) appends are
//!   written to one segment of the [write-ahead log](crate::wal) on the
//!   simulated disk, a file per shard, and synced if the ready asks for
//!   it; [`Group::persisted`] is called when the disk says so. A node that
//!   starts reads the segment back, cuts off a torn tail, and rebuilds its
//!   [`ShardLog`] with [`ShardLog::recover`]. It then syncs the file once
//!   and does nothing before that has completed: after a process crash the
//!   file may hold records that were written and never synced, and a
//!   member that acknowledged them again from memory would have promised
//!   what a power loss can still take.
//! * **The network.** Every message is encoded with the protocol's own
//!   encoding and wrapped into a [frame](crate::peer) that names the
//!   shard; the receiver checks and decodes it. One frame travels as one
//!   packet.
//! * **Clients.** A request is an append to a key or a read of a key
//!   ([`Request`]), and several may arrive together, as a pipeline does.
//!   Each goes to the shard of its key ([`shard_of`]). A member that
//!   serves its shard ([`status`]) queues them in a [`CommitQueue`]: the
//!   appends of one arrival become one [log entry](crate::entry), a read
//!   waits for a read index and for the writes before it, and each is
//!   answered when the queue says so. Any other member refuses. The store
//!   is a [`KvStore`].
//!
//! The checks of the simulation look at one log per node. A node with
//! several shards shows them the log of one shard
//! ([`GroupNodeConfig::checked_shard`]); what the other shards do is seen
//! by the clients, whose history covers all keys.
//!
//! [`Fault`] leaves out one of the rules the above depends on, to see
//! whether the checks notice.

use std::collections::VecDeque;

use raft::protocompat::PbMessage;
use xxhash_rust::xxh3::xxh3_64;

use crate::commit::{ClientError, CommitQueue, Step};
use crate::entry::{Entry, EntryWriter, OpKind};
use crate::group::{Committed, Group, Message, Role, silent};
use crate::log::ShardLog;
use crate::node::{NodeConfig, NodeReport, NodeView, ShardPolicy, ShardStatus, status};
use crate::peer::{Frame, FrameKind, encode_frame};
use crate::wal::{Identity, RecordWriter, Replay, ReplayError, SegmentHeader, SnapshotMark};

use super::history::{Action, History, Outcome};
use super::store::Op;
use super::world::ClientEvent;
use super::{Boot, EntryId, Input, KvStore, Node, NodeId, Now, Output, Replica, Rng, View};

/// The token of the sync a member starts with, within its shard.
const START: u64 = 1;
/// A token is the shard, shifted by this, and the token within the shard.
const SHARD_SHIFT: u32 = 32;

/// The file a node keeps the log of a shard in.
pub fn file(shard: u32) -> String {
    format!("wal-{shard}")
}

/// The shard a key belongs to on a node with `shards` shards.
pub fn shard_of(key: &[u8], shards: u32) -> u32 {
    (xxh3_64(key) % u64::from(shards)) as u32
}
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

/// The settings of the nodes of a simulation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupNodeConfig {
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
    /// See [`GroupConfig::max_message_bytes`]. Small, so that catching a
    /// follower up takes several messages.
    ///
    /// [`GroupConfig::max_message_bytes`]: crate::group::GroupConfig::max_message_bytes
    pub max_message_bytes: u64,
    /// `false`: a member takes requests when [`status`] says that it
    /// serves its shard, as a server does. `true`: as soon as it leads, so
    /// that requests arrive before the first entry of its term is
    /// committed, and reads wait in the group for that.
    pub admit_early: bool,
    /// The rule to leave out.
    pub fault: Fault,
}

impl Default for GroupNodeConfig {
    /// One shard, ticks of 100 ms, an election after 10 to 19 of them (25
    /// to 49 for shards other than the first), a heartbeat every tick, 512
    /// bytes of entries per message, requests taken when the shard is
    /// served, and no fault.
    fn default() -> Self {
        Self {
            tick_ms: 100,
            shards: 1,
            checked_shard: 0,
            election_ticks: 10,
            shard_election_ticks: 25,
            heartbeat_ticks: 1,
            max_message_bytes: 512,
            admit_early: false,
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
    /// Packets that were not a valid frame with a message for a shard of
    /// this node.
    pub packets_refused: u64,
    /// Messages the protocol refused.
    pub messages_refused: u64,
    /// Batches of reads that were asked for while the member led and had
    /// not yet applied an entry of its term.
    pub early_reads: u64,
    /// Read index requests that the group reported as lost.
    pub reads_lost: u64,
    /// Entries applied whose time is before that of the entry before
    /// them. A leader stamps an entry with its wall clock, or with the
    /// latest time it has proposed or applied if that is later; it has not
    /// applied, and so not seen, what an earlier leader proposed last.
    pub time_went_back: u64,
    /// Operations of an entry that had to wait for a read queued before
    /// them.
    pub holds: u64,
    /// What the leadership policy did: hand-overs of a shard to the node
    /// that leads the first, elections asked for on that node, and
    /// hand-overs of the first shard itself.
    pub policy_actions: u64,
}

impl Counters {
    fn add(&mut self, other: Counters) {
        self.packets_refused += other.packets_refused;
        self.messages_refused += other.messages_refused;
        self.early_reads += other.early_reads;
        self.reads_lost += other.reads_lost;
        self.time_went_back += other.time_went_back;
        self.holds += other.holds;
        self.policy_actions += other.policy_actions;
    }
}

/// A node's member of the group of one shard, with everything the shard
/// has on the node.
struct Member {
    shard: u32,
    file: String,
    config: GroupNodeConfig,
    group: Group,
    policy: ShardPolicy,
    /// `false` until the sync a member starts with has completed.
    started: bool,
    /// The entries applied are reported to the simulation.
    checked: bool,

    wal: RecordWriter,
    file_len: u64,
    unpersisted: VecDeque<Unpersisted>,
    /// The number of the last ready that had something for the disk or
    /// for the protocol to be told about.
    last_ready: u64,

    queue: CommitQueue<Ticket>,
    store: KvStore,
    committed: VecDeque<Committed>,
    applying: Option<Applying>,
    /// The term this member leads and queues requests in.
    leading: Option<u64>,
    /// The latest time an entry was proposed or applied with.
    last_stamp: u64,
    /// The time of the entry applied last.
    applied_stamp: u64,
    counters: Counters,
}

impl Member {
    fn token(&self, token: u64) -> u64 {
        u64::from(self.shard) << SHARD_SHIFT | token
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
            let payload = message.encode_to_vec();
            encode_frame(&mut bytes, FrameKind::Message, self.shard, &payload)
                .expect("a message is far below the longest payload");
            out.send(to as NodeId, Packet(bytes));
        }
    }

    fn receive(&mut self, payload: &[u8]) {
        let Ok(message) = Message::decode(payload) else {
            self.counters.packets_refused += 1;
            return;
        };
        if self.group.step(message).is_err() {
            self.counters.messages_refused += 1;
        }
    }

    /// Whether the member takes requests now, or what it tells the client
    /// if it does not.
    fn admits(&self) -> Result<(), ClientError> {
        if !self.started {
            return Err(ClientError::TryAgain);
        }
        match status(&self.group) {
            ShardStatus::Serving => Ok(()),
            // The member leads: with `admit_early`, that is enough.
            ShardStatus::ChangingLeader
                if self.config.admit_early && self.group.transferring().is_none() =>
            {
                Ok(())
            }
            ShardStatus::ChangingLeader | ShardStatus::NoLeader => Err(ClientError::TryAgain),
            // Another node is known to lead: the request belongs there.
            ShardStatus::NotLeader { .. } => Err(ClientError::ReadOnly),
        }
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

    /// Takes the requests for this shard of what a client sent at once.
    fn requests(&mut self, now: Now, requests: Vec<Request>, out: &mut Output<Packet>) {
        if let Err(error) = self.admits() {
            for request in requests {
                let (id, result) = (request.id, Err(error));
                out.reply(Reply { id, result }.encode());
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
            if !self.group.serving() {
                self.counters.early_reads += 1;
            }
            // The answer comes with a later ready, in `reads` or in
            // `reads_lost`.
            if self.group.read_index(batch).is_err() {
                self.queue.leadership_lost();
                self.answer_rejected(out);
            }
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
            if !ready.reads_lost.is_empty() {
                // The reads of those batches will not be confirmed: this
                // member stopped leading the term it asked in.
                self.counters.reads_lost += ready.reads_lost.len() as u64;
                self.queue.leadership_lost();
                self.answer_rejected(out);
            }
            if ready.number <= self.last_ready {
                // Nothing but news about reads: no records, and nothing
                // to tell the protocol.
                assert!(records.is_empty() && !ready.must_sync);
                continue;
            }
            self.last_ready = ready.number;
            let write = self.token(ready.number * 2);
            let mut waits_for = None;
            if !records.is_empty() {
                let len = records.len() as u64;
                out.write(
                    write,
                    &self.file,
                    self.file_len,
                    std::mem::take(&mut records),
                );
                self.file_len += len;
                waits_for = Some(write);
            }
            if ready.must_sync {
                out.sync(write + 1, &self.file);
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
                        let entry = Entry::parse(&committed.data).expect("an entry of a node");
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
            if self.checked {
                out.applied(entry.index, entry.id);
            }
            self.group.applied(entry.index);
            any = true;
        }
    }

    /// Does what follows from an input, until nothing is left to do.
    fn settle(&mut self, out: &mut Output<Packet>) {
        if !self.started {
            return;
        }
        loop {
            let mut any = self.take_readies(out);
            any |= self.release_persisted(out);
            self.follow_role(out);
            any |= self.apply(out);
            if !any {
                break;
            }
        }
    }

    /// The completion of a disk operation of this shard.
    fn storage(&mut self, token: u64) {
        if token == self.token(START) {
            self.started = true;
        }
        for ready in &mut self.unpersisted {
            if ready.waits_for == Some(token) {
                ready.waits_for = None;
            }
        }
    }

    /// # Panics
    ///
    /// If the shard's file holds a log that cannot be used: one that is
    /// damaged before its end, or whose records contradict each other.
    fn start(shard: u32, boot: &Boot<'_, GroupNodeConfig>, out: &mut Output<Packet>) -> Self {
        let config = *boot.config;
        let file = file(shard);
        let voters: Vec<u64> = (1..=boot.nodes as u64).collect();
        let identity = Identity {
            cluster: 1,
            node: boot.id as u64 + 1,
            shard,
            shards: config.shards,
        };
        let token = |token: u64| u64::from(shard) << SHARD_SHIFT | token;
        let mut replay = Replay::new(identity);
        let read = boot
            .disk
            .read(&file)
            .map(|bytes| (bytes.len(), replay.segment(bytes)));
        let (log, wal, file_len) = match read {
            Some((len, Ok(report))) => {
                // What follows the last valid record is what a crash left
                // of a write.
                let mut end = len;
                if report.valid_len < len && config.fault != Fault::KeepTornTail {
                    out.truncate(token(0), &file, report.valid_len as u64);
                    end = report.valid_len;
                }
                let log = ShardLog::recover(&voters, replay.state(), SnapshotMark::default())
                    .unwrap_or_else(|error| panic!("node {}, shard {shard}: {error}", boot.id));
                (log, RecordWriter::new(report.chain), end as u64)
            }
            // No file, or one whose header never reached the disk: the
            // member has never done anything.
            None | Some((_, Err(ReplayError::Header(_)))) => {
                let header = SegmentHeader {
                    identity,
                    sequence: 0,
                    first_index: 1,
                };
                let mut bytes = Vec::new();
                let wal = RecordWriter::new(header.encode(&mut bytes));
                let len = bytes.len() as u64;
                out.truncate(token(0), &file, 0);
                out.write(token(0), &file, 0, bytes);
                (ShardLog::new(&voters), wal, len)
            }
            Some((_, Err(error))) => panic!("node {}, shard {shard}: {error}", boot.id),
        };
        let started = config.fault == Fault::SkipStartSync;
        if !started {
            out.sync(token(START), &file);
        }
        let mut node_config = NodeConfig::new(boot.id as u64 + 1, &voters, config.shards);
        node_config.election_ticks = config.election_ticks;
        node_config.shard_election_ticks = config.shard_election_ticks;
        node_config.heartbeat_ticks = config.heartbeat_ticks;
        node_config.election_seed = Some(boot.seed);
        let mut group_config = node_config.group(shard);
        group_config.max_message_bytes = config.max_message_bytes;
        let group = Group::new(&group_config, log, &silent()).expect("valid settings");
        Self {
            shard,
            file,
            config,
            group,
            policy: ShardPolicy::new(&node_config, shard),
            started,
            checked: shard == config.checked_shard,
            wal,
            file_len,
            unpersisted: VecDeque::new(),
            last_ready: 0,
            queue: CommitQueue::new(0),
            store: KvStore::new(),
            committed: VecDeque::new(),
            applying: None,
            leading: None,
            last_stamp: 0,
            applied_stamp: 0,
            counters: Counters::default(),
        }
    }
}

/// The members of a node's shards as a node of the simulation; see the
/// [module](self).
pub struct GroupNode {
    id: NodeId,
    config: GroupNodeConfig,
    members: Vec<Member>,
    view: NodeView,
    last_tick_ms: u64,
    /// Packets that no member could be given.
    packets_refused: u64,
}

impl GroupNode {
    fn checked(&self) -> &Member {
        &self.members[self.config.checked_shard as usize]
    }

    /// The protocol's side of the shard that the checks look at.
    pub fn group(&self) -> &Group {
        &self.checked().group
    }

    /// The protocol's side of a shard.
    pub fn group_of(&self, shard: u32) -> &Group {
        &self.members[shard as usize].group
    }

    /// The store of the shard that the checks look at.
    pub fn store(&self) -> &KvStore {
        &self.checked().store
    }

    /// The store of a shard.
    pub fn store_of(&self, shard: u32) -> &KvStore {
        &self.members[shard as usize].store
    }

    /// Number of requests that wait in the node's queues.
    pub fn queued(&self) -> usize {
        self.members.iter().map(|member| member.queue.len()).sum()
    }

    /// What the node is as a whole, as its shards last published it.
    pub fn report(&self) -> NodeReport {
        self.view.report()
    }

    /// Number of shards whose group this node leads right now.
    pub fn shards_led(&self) -> u32 {
        self.members.iter().filter(|member| member.leads()).count() as u32
    }

    /// What the node counted, over all shards.
    pub fn counters(&self) -> Counters {
        let mut sum = Counters {
            packets_refused: self.packets_refused,
            ..Counters::default()
        };
        for member in &self.members {
            sum.add(member.counters);
        }
        sum
    }

    /// Hands a packet to the member of the shard it is for.
    fn receive(&mut self, packet: &Packet, out: &mut Output<Packet>) {
        let frame = match Frame::decode(&packet.0) {
            Ok(Some((frame, len))) if len == packet.0.len() => Some(frame),
            _ => None,
        };
        let member = frame
            .filter(|frame| frame.kind == FrameKind::Message)
            .and_then(|frame| Some((self.members.get_mut(frame.group as usize)?, frame.payload)));
        match member {
            Some((member, payload)) if member.started => {
                member.receive(payload);
                member.settle(out);
            }
            // A member that has not started hears nothing.
            Some(_) => {}
            None => self.packets_refused += 1,
        }
    }
}

impl Replica for GroupNode {
    fn view(&self) -> View {
        let member = self.checked();
        let log = member.group.log();
        View {
            term: member.group.term(),
            leader: member.leads(),
            first_index: log.first_index(),
            last_index: log.last_index(),
            commit: member.group.commit_index(),
        }
    }

    fn entry(&self, index: u64) -> Option<EntryId> {
        let entry = self.checked().group.log().entry(index)?;
        Some(EntryId::of(entry.term, &entry.data))
    }

    fn state_digest(&self) -> u64 {
        self.checked().store.digest()
    }
}

impl Node for GroupNode {
    type Message = Packet;
    type Config = GroupNodeConfig;

    /// # Panics
    ///
    /// If a file of the node holds a log that cannot be used: one that is
    /// damaged before its end, or whose records contradict each other.
    /// Neither a crash nor a power loss of the simulated disk leaves one.
    fn start(boot: Boot<'_, GroupNodeConfig>, out: &mut Output<Packet>) -> Self {
        let config = *boot.config;
        assert!(config.checked_shard < config.shards, "no such shard");
        Self {
            id: boot.id,
            config,
            members: (0..config.shards)
                .map(|shard| Member::start(shard, &boot, out))
                .collect(),
            view: NodeView::new(config.shards),
            last_tick_ms: boot.now.monotonic_ms,
            packets_refused: 0,
        }
    }

    fn step(&mut self, now: Now, input: Input<Packet>, out: &mut Output<Packet>) {
        match input {
            Input::Storage { result: Err(_), .. } => {
                // What the file holds is not known any more: start over
                // from the disk.
                out.exit();
            }
            Input::Storage { token, .. } => {
                let shard = (token >> SHARD_SHIFT) as usize;
                if let Some(member) = self.members.get_mut(shard) {
                    member.storage(token);
                    member.settle(out);
                }
            }
            Input::Propose(payload) => {
                let requests =
                    Request::decode_all(&payload).expect("what a client sends are requests");
                // Each shard gets its part, in the order of the whole.
                let mut parts: Vec<Vec<Request>> = vec![Vec::new(); self.members.len()];
                for request in requests {
                    let key = match &request.action {
                        Action::Append { key, .. } | Action::Read { key } => key,
                    };
                    parts[shard_of(key, self.config.shards) as usize].push(request);
                }
                for (member, part) in self.members.iter_mut().zip(parts) {
                    if !part.is_empty() {
                        member.requests(now, part, out);
                        member.settle(out);
                    }
                }
            }
            Input::Tick => {
                // After a stall more than one tick is due.
                let passed = now.monotonic_ms.saturating_sub(self.last_tick_ms);
                let ticks = (passed / self.config.tick_ms).clamp(1, MAX_TICKS);
                self.last_tick_ms = now.monotonic_ms;
                for _ in 0..ticks {
                    for member in &mut self.members {
                        if member.started {
                            member.group.tick();
                            if member.policy.tick(&mut member.group, &self.view).is_some() {
                                member.counters.policy_actions += 1;
                            }
                        }
                    }
                }
                for member in &mut self.members {
                    member.settle(out);
                }
            }
            Input::Receive { message, .. } => self.receive(&message, out),
        }
    }
}

impl std::fmt::Debug for GroupNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut list = f.debug_struct("GroupNode");
        list.field("id", &self.id);
        for member in &self.members {
            let state = (
                member.group.role(),
                member.group.term(),
                member.group.commit_index(),
                member.store.applied(),
                member.queue.len(),
            );
            list.field(&member.file, &state);
        }
        list.finish()
    }
}

#[cfg(test)]
mod tests;
