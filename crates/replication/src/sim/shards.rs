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
//! * **The disk.** A shard's log is one file. At the start the node hands
//!   what the file holds to [`Shard::open`] and does what the [`Start`]
//!   says; later it writes [`Output::wal`](crate::shard::Output::wal) where
//!   the shard says, syncs when asked, and reports each completion. A
//!   failed write or sync, or a write that ended early, is reported to
//!   the shard, which stops ([`Shard::wal_failed`]); the node goes on for
//!   the rest of its tick, with whatever its disk still completes, and
//!   then ends and starts over from the disk. A node that cannot read a
//!   file when it starts ends at once, and so does a node with a file
//!   that a shard will not open ([`OpenError`]): one that is damaged where
//!   it had been synced. Such a node ends again every time it is started
//!   ([`refusal`] says why); nothing in the simulation repairs its file.
//! * **The network**, in one of two ways ([`Transport`]). Either every
//!   packet is a connection of its own, with the handshake in front of its
//!   frames, so that the protocol sees every loss, duplicate and
//!   reordering of the simulated network; or packets carry the bytes of
//!   lasting connections ([`Links`](crate::shard::Links)), numbered so
//!   that a packet that is missing or out of order is noticed and ends the
//!   connection, as a transport would, and a new one begins with a new
//!   handshake.
//! * **Clients.** A request is an append to a key or a read of a key
//!   ([`Request`]), and several may arrive together, as a pipeline does.
//!   Each goes to the shard of its key ([`shard_of`]) as a write or a
//!   read, with a ticket that says which request it is. The steps a shard
//!   hands out are run against a [`KvStore`] per shard and answered.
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

use std::collections::{BTreeMap, VecDeque};

use xxhash_rust::xxh3::xxh3_64;

use crate::commit::ClientError;
use crate::entry::OpKind;
use crate::group::{Committed, Group, Role, silent};
use crate::node::{NodeConfig, NodeReport};
use crate::shard::{Do, Link, NodeShards, OpenError, Refusal, Shard, ShardConfig, Start, Stats};
use crate::wal::SnapshotMark;

use super::history::{Action, History, Outcome};
use super::store::Op;
use super::world::ClientEvent;
use super::{Boot, Disk, EntryId, Input, KvStore, Node, NodeId, Now, Output, Replica, Rng, View};

/// A token is the shard, what the completion means, and an offset of the
/// shard's file.
const SHARD_SHIFT: u32 = 48;
const KIND_SHIFT: u32 = 46;
const OFFSET_MASK: u64 = (1 << KIND_SHIFT) - 1;
/// The completion says nothing.
const NOTHING: u64 = 0;
/// The file is written up to the offset.
const WRITTEN: u64 = 1;
/// The file is synced up to the offset.
const SYNCED: u64 = 2;

fn token(shard: u32, kind: u64, offset: u64) -> u64 {
    assert!(offset <= OFFSET_MASK);
    u64::from(shard) << SHARD_SHIFT | kind << KIND_SHIFT | offset
}

/// The file a node keeps the log of a shard in.
pub fn file(shard: u32) -> String {
    format!("wal-{shard}")
}

/// The settings of a shard of node `id` in a group of `nodes` nodes.
fn settings(
    id: NodeId,
    nodes: usize,
    seed: u64,
    config: &ShardNodeConfig,
    shard: u32,
) -> ShardConfig {
    let voters: Vec<u64> = (1..=nodes as u64).collect();
    let mut node = NodeConfig::new(id as u64 + 1, &voters, config.shards);
    node.election_ticks = config.election_ticks;
    node.shard_election_ticks = config.shard_election_ticks;
    node.heartbeat_ticks = config.heartbeat_ticks;
    node.election_seed = Some(seed);
    ShardConfig {
        cluster: 1,
        shard_layout: 0x5eed,
        snapshot_format: 1,
        max_message_bytes: config.max_message_bytes,
        admit_leading: config.admit_early,
        ..ShardConfig::new(node, shard)
    }
}

/// Why node `id` of a group of `nodes` nodes does not start from what
/// `disk` holds: the refusal of the first shard that will not open its
/// file, which names the node, the file and where the file does not read.
/// `None` if every shard opens its file.
pub fn refusal(id: NodeId, nodes: usize, config: &ShardNodeConfig, disk: &Disk) -> Option<String> {
    (0..config.shards).find_map(|shard| {
        let settings = settings(id, nodes, 0, config, shard);
        let file = file(shard);
        let held = disk.read(&file);
        let opened: Result<(Shard<()>, Start), _> =
            Shard::open(settings, SnapshotMark::default(), held, &silent());
        match opened {
            Ok(_) | Err(OpenError::Settings(_)) => None,
            Err(error) => Some(format!("node {id}, file {file}: {error}")),
        }
    })
}

/// The shard a key belongs to on a node with `shards` shards.
pub fn shard_of(key: &[u8], shards: u32) -> u32 {
    (xxh3_64(key) % u64::from(shards)) as u32
}

/// How long a node waits for a packet that is missing from a lasting
/// connection before it gives the connection up, in ticks.
pub const GAP_TICKS: u64 = 3;

/// How far behind a node with [`Fault::ReadBeforeApplied`] applies, in
/// milliseconds of its clock: longer than an election takes.
pub const LATE_MS: u64 = 3_000;

/// Most ticks made up for at once after a stall.
const MAX_TICKS: u64 = 100;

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
    /// The node applies entries [`LATE_MS`] after the shard hands them
    /// out, and answers reads at once: before its store has come as far as
    /// their read index.
    ReadBeforeApplied,
    /// A write or a sync that failed, or a write that ended early, is
    /// reported to the shard as done, and the node goes on.
    TrustFailedDisk,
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
    /// See [`ShardConfig::admit_leading`].
    pub admit_early: bool,
    /// How frames travel.
    pub transport: Transport,
    /// The rule to break.
    pub fault: Fault,
}

impl Default for ShardNodeConfig {
    /// One shard, ticks of 100 ms, an election after 10 to 19 of them (25
    /// to 49 for shards other than the first), a heartbeat every tick, 512
    /// bytes of entries per message, requests taken when the shard is
    /// served, a connection per packet, and no fault.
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
            transport: Transport::Datagram,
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
    /// What the shards counted.
    pub shards: Stats,
}

#[cfg(test)]
impl Counters {
    fn add(&mut self, other: Counters) {
        self.packets_refused += other.packets_refused;
        self.reconnects += other.reconnects;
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
}

/// What the node keeps for a shard next to the [`Shard`] itself.
#[derive(Debug)]
struct Local {
    file: String,
    /// With [`Fault::KeepTornTail`]: how far behind the shard's offsets
    /// the node writes.
    shift: u64,
    store: KvStore,
    /// With [`Fault::ReadBeforeApplied`]: steps that are run later, with
    /// the entries they refer to and the time they are due.
    late: VecDeque<(u64, Vec<Committed>, Vec<Do<Ticket>>)>,
    /// By node; the entry of this node is not used.
    peers: Vec<Peer>,
}

/// The shards of a node as a node of the simulation; see the
/// [module](self).
#[derive(Debug)]
pub struct ShardNode {
    id: NodeId,
    config: ShardNodeConfig,
    shards: NodeShards<Ticket>,
    local: Vec<Local>,
    last_tick_ms: u64,
    /// A disk operation failed: the node ends with its next tick.
    disk_failed: bool,
    counters: Counters,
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

    /// The store of a shard.
    pub fn store_of(&self, shard: u32) -> &KvStore {
        &self.local[shard as usize].store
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

    /// Opens a shard from `held`, what its file holds, and does what its
    /// [`Start`] says. An error is the shard's refusal to open the file,
    /// with the node and the file in front.
    ///
    /// # Panics
    ///
    /// If the settings are not usable.
    fn open(
        shard: u32,
        held: Option<&[u8]>,
        boot: &Boot<'_, ShardNodeConfig>,
        out: &mut Output<Packet>,
    ) -> Result<(Shard<Ticket>, Local), String> {
        let config = *boot.config;
        let settings = settings(boot.id, boot.nodes, boot.seed, &config, shard);
        let file = file(shard);
        let base = SnapshotMark::default();
        let (mut opened, start): (Shard<Ticket>, Start) =
            match Shard::open(settings, base, held, &silent()) {
                Ok(opened) => opened,
                Err(OpenError::Settings(error)) => {
                    panic!("node {}, shard {shard}: {error}", boot.id)
                }
                Err(error) => return Err(format!("node {}, file {file}: {error}", boot.id)),
            };

        let len = held.map_or(0, |bytes| bytes.len() as u64);
        let mut shift = 0;
        if config.fault == Fault::KeepTornTail && held.is_some() && start.write.is_empty() {
            shift = len - start.len;
        } else if held.is_none() || len != start.len {
            out.truncate(token(shard, NOTHING, 0), &file, start.len);
        }
        if !start.write.is_empty() {
            out.write(token(shard, NOTHING, 0), &file, start.len, start.write);
        }
        if config.fault == Fault::SkipStartSync {
            opened.wal_synced(start.end);
        } else {
            out.sync(token(shard, SYNCED, start.end), &file);
        }
        let local = Local {
            file,
            shift,
            store: KvStore::new(),
            late: VecDeque::new(),
            peers: vec![Peer::default(); boot.nodes],
        };
        Ok((opened, local))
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
        let links = self.shards.links_mut(shard);
        links.close(link(peer, state.connection));
        *state = Peer {
            connection,
            ..Peer::default()
        };
        links.open(link(peer, connection), expected);
        self.counters.reconnects += 1;
    }

    /// A packet of a lasting connection.
    fn receive_stream(&mut self, from: NodeId, packet: Packet, out: &mut Output<Packet>) {
        let shard = packet.shard;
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
        }
    }

    /// Gives up the connections on which a packet has been missing for
    /// too long.
    fn age_connections(&mut self, ticks: u64) {
        for shard in 0..self.config.shards {
            for peer in 0..self.local[shard as usize].peers.len() {
                let state = &mut self.local[shard as usize].peers[peer];
                if state.early.is_empty() {
                    continue;
                }
                state.waited += ticks;
                if state.waited >= GAP_TICKS {
                    let next = state.connection + 1;
                    self.reconnect(shard, peer, next);
                }
            }
        }
    }

    /// A packet that is a connection of its own. It is taken as a whole
    /// or not at all: a handshake that is accepted, then one or more whole
    /// frames, and nothing behind them.
    fn receive_datagram(&mut self, packet: &Packet) {
        let shard = self.shards.shard_mut(packet.shard);
        let hello = shard.config().hello();
        let bytes = &packet.bytes;
        let mut whole = Link::new(hello, None);
        whole.push(bytes);
        let mut frames = 0;
        let read = loop {
            match whole.next_frame() {
                Ok(Some(_)) => frames += 1,
                Ok(None) => break Ok(()),
                Err(error) => break Err(error),
            }
        };
        if read.is_err() || frames == 0 || whole.buffered() > 0 {
            self.counters.packets_refused += 1;
            return;
        }
        // Read again as a connection is read: in pieces, here two, cut
        // somewhere that follows from the bytes.
        let cut = (xxh3_64(bytes) % (bytes.len() as u64 + 1)) as usize;
        let mut link = Link::new(hello, None);
        for piece in [&bytes[..cut], &bytes[cut..]] {
            link.push(piece);
            while let Some(frame) = link.next_frame().expect("the bytes were read before") {
                shard.frame(frame.kind, frame.group, frame.payload);
                frames -= 1;
            }
        }
        assert_eq!(frames, 0, "the pieces hold what the whole holds");
    }

    /// Ends an iteration of a shard and does what it asks for. `submitted`
    /// are the writes that were handed to the shard in this iteration.
    fn finish(&mut self, shard: u32, now: Now, submitted: &[u64], out: &mut Output<Packet>) {
        let fault = self.config.fault;
        let mut todo = crate::shard::Output::new();
        let mut first = true;
        loop {
            let result = match self.config.transport {
                Transport::Datagram => self.shards.shard_mut(shard).finish(now.wall_ms, &mut todo),
                Transport::Stream => self.shards.finish(shard, now.wall_ms, &mut todo),
            };
            if let Err(fatal) = result {
                panic!("node {}, shard {shard}: {fatal}", self.id);
            }
            let local = &mut self.local[shard as usize];

            // The log.
            let end = todo.wal_end();
            let mut early = false;
            if !todo.wal.is_empty() {
                let at = todo.wal_offset + local.shift;
                let wal = std::mem::take(&mut todo.wal);
                out.write(token(shard, WRITTEN, end), &local.file, at, wal);
            }
            if todo.sync {
                out.sync(token(shard, SYNCED, end), &local.file);
                early = fault == Fault::SendBeforePersist;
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
                    kind: PacketKind::Data,
                    bytes,
                };
                state.sent += 1;
                out.send(to, packet);
            }

            // The store and the clients.
            let checked = shard == self.config.checked_shard;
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
                        ..
                    } => {
                        assert_eq!(kind, OpKind::Command);
                        let op = Op::decode(&entries[entry].data[bytes]).expect("an operation");
                        local.store.execute(op);
                        if let Some(Ticket { id, .. }) = ticket
                            && fault != Fault::AckBeforeCommit
                        {
                            let result = Ok(Vec::new());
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
                        local
                            .store
                            .finish(entry.index)
                            .expect("entries are applied in order");
                        if checked {
                            out.applied(entry.index, EntryId::of(entry.term, &entry.data));
                        }
                    }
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
                let error = match refusal {
                    Refusal::TryAgain => Some(ClientError::TryAgain),
                    Refusal::ReadOnly => Some(ClientError::ReadOnly),
                    Refusal::TooLarge | Refusal::Unknown => None,
                };
                if let Some(error) = error
                    && !acknowledged
                {
                    let result = Err(error);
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

            if !early {
                break;
            }
            // Before the disk has said so.
            self.shards.shard_mut(shard).wal_synced(end);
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
            let shard = self.shards.shard_mut(number);
            let leads = shard.started() && shard.group().role() == Role::Leader;
            let mut submitted = Vec::new();
            for Request { id, action } in part {
                match action {
                    Action::Append { key, element } => {
                        let value = element;
                        let request = Op::Append { key, value }.encode();
                        let key = Vec::new();
                        shard.write(Ticket { id, key }, &request);
                        submitted.push(id);
                    }
                    Action::Read { key } if self.config.fault == Fault::LocalRead && leads => {
                        let store = &self.local[number as usize].store;
                        let result = Ok(store.get(&key).unwrap_or_default().to_vec());
                        out.reply(Reply { id, result }.encode());
                    }
                    Action::Read { key } => shard.read(Ticket { id, key }),
                }
            }
            self.finish(number, now, &submitted, out);
        }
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
        self.store().digest()
    }
}

impl Node for ShardNode {
    type Message = Packet;
    type Config = ShardNodeConfig;

    /// A node with a file that its shard will not open (one that is
    /// damaged where it had been synced, or whose records contradict each
    /// other) does nothing to any file and ends. Neither a crash nor a
    /// power loss of the simulated disk leaves such a file; a flipped bit
    /// does.
    fn start(boot: Boot<'_, ShardNodeConfig>, out: &mut Output<Packet>) -> Self {
        let config = *boot.config;
        assert!(config.checked_shard < config.shards, "no such shard");
        let unread = (0..config.shards).any(|shard| boot.disk.load(&file(shard)).is_err());
        let mut refused = None;
        let (shards, local): (Vec<_>, Vec<_>) = (0..config.shards)
            .map(|shard| {
                let held = boot.disk.read(&file(shard));
                Self::open(shard, held, &boot, out).unwrap_or_else(|error| {
                    refused.get_or_insert(error);
                    // In the place of the shard that is not there, one
                    // that never starts: the node ends before it could.
                    Self::open(shard, None, &boot, out).expect("a shard without a file")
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
        }
        let mut node = Self {
            id: boot.id,
            config,
            shards: NodeShards::new(shards),
            local,
            last_tick_ms: boot.now.monotonic_ms,
            disk_failed: false,
            counters: Counters::default(),
        };
        if config.transport == Transport::Stream {
            for shard in 0..config.shards {
                for peer in (0..boot.nodes).filter(|&peer| peer != boot.id) {
                    let expected = node.expected(peer);
                    node.shards.links_mut(shard).open(link(peer, 0), expected);
                }
            }
        }
        node
    }

    /// A shard finds every damage before the last sync mark of its file,
    /// and takes damage from there on for what a crash left of a write;
    /// see [`crate::wal`].
    fn guarded_len(_file: &str, bytes: &[u8]) -> usize {
        crate::wal::last_sync_mark(bytes).unwrap_or(0)
    }

    fn step(&mut self, now: Now, input: Input<Packet>, out: &mut Output<Packet>) {
        match input {
            Input::Storage {
                token,
                result: Err(_),
            } if self.config.fault != Fault::TrustFailedDisk => {
                // What the file holds is not known any more. The shard
                // stops and gives back what waited in it; the node starts
                // over from the disk with its next tick.
                let shard = (token >> SHARD_SHIFT) as u32;
                self.shards.shard_mut(shard).wal_failed();
                self.disk_failed = true;
                self.finish(shard, now, &[], out);
            }
            Input::Storage { token, .. } => {
                let shard = (token >> SHARD_SHIFT) as u32;
                let offset = token & OFFSET_MASK;
                match (token >> KIND_SHIFT) & 3 {
                    WRITTEN => self.shards.shard_mut(shard).wal_written(offset),
                    SYNCED => self.shards.shard_mut(shard).wal_synced(offset),
                    _ => return,
                }
                self.finish(shard, now, &[], out);
            }
            Input::Propose(payload) => self.requests(now, &payload, out),
            Input::Tick if self.disk_failed => out.exit(),
            Input::Tick => {
                // After a stall more than one tick is due.
                let passed = now.monotonic_ms.saturating_sub(self.last_tick_ms);
                let ticks = (passed / self.config.tick_ms).clamp(1, MAX_TICKS);
                self.last_tick_ms = now.monotonic_ms;
                for _ in 0..ticks {
                    self.shards.tick();
                }
                self.age_connections(ticks);
                for shard in 0..self.config.shards {
                    self.finish(shard, now, &[], out);
                }
            }
            Input::Receive { from, message } => {
                let shard = message.shard;
                if shard >= self.config.shards {
                    self.counters.packets_refused += 1;
                    return;
                }
                match self.config.transport {
                    Transport::Datagram => self.receive_datagram(&message),
                    Transport::Stream => self.receive_stream(from, message, out),
                }
                self.finish(shard, now, &[], out);
            }
        }
    }
}

#[cfg(test)]
mod tests;
