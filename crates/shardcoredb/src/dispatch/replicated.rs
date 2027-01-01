//! The dispatcher of a shard whose writes are replicated.
//!
//! A replicated shard does not execute a command on a key when it takes
//! it. The shard's member of its replication group
//! ([`Shard`](shardcoredb_replication::shard::Shard), here [`Replica`])
//! decides when: a write once its log entry is committed, a read once the
//! member has proven that it still leads and the writes taken before the
//! read have been executed. Until then the reply slot of the command stays
//! open, exactly as for a command that another thread executes.
//!
//! ```text
//! request ──> dispatch_replicated ──┬─> no key, nothing of a store: answered at once, as ever
//!                                   ├─> key of another shard: sent to its thread, as ever
//!                                   ├─> key of this shard:  write(ticket, request)
//!                                   │                       read(ticket), request parked
//!                                   └─> figures of the shards (DBSIZE, INFO, DEBUG KEYS):
//!                                       read(ticket) here, and one sent to every other thread
//! batch of another thread ─> receive ─> its writes and reads: the same
//!
//! finish_iteration ─> Replica::finish ─> steps:   Write  execute, reply to the ticket
//!                                                 Read   execute the parked request, reply
//!                                        refusals: an error, or the connection is closed
//! ```
//!
//! [`Dispatcher::replicate`] turns a dispatcher into this mode, before its
//! first request. From then on its owner hands every request to
//! [`Dispatcher::dispatch_replicated`] in place of [`Dispatcher::dispatch`]
//! and calls [`Dispatcher::finish_iteration`] once per iteration of its
//! loop. [`Dispatcher::receive`] takes the other path by itself, once per
//! batch. A dispatcher that was never switched runs none of this.
//!
//! This module does no I/O either. Bytes for the shard's log, frames for
//! other nodes and what the log says about its files are in the
//! [`Output`] that [`finish_iteration`](Dispatcher::finish_iteration)
//! leaves to its caller, and the caller tells the member what happened to
//! them through [`Dispatcher::replica_mut`].
//!
//! # What is handed to the log
//!
//! Whether a command is a write or a read is `Command::is_read`; the
//! commands that touch no store (`PING`, `HELLO`, `DEBUG CORE`, the
//! sections of `INFO` that hold no figure of a shard, ...) are answered by
//! the thread that receives them, as on a server that is not replicated.
//!
//! * **A write** is handed over as the request the client sent. The part
//!   of a multi-key `DEL` or `MSET` that belongs to one shard is turned
//!   back into a request of its own (`DEL k1 k2`, `MSET k1 v1 k2 v2`), so
//!   that the log holds nothing but requests. Every member of the group
//!   executes those bytes, at the time its log entry carries.
//! * **A read** is never logged. Its request, or the list of this shard's
//!   keys of an `MGET` or `EXISTS`, is kept here until the member says the
//!   read may run.
//!
//! * **A command that reports what the shards hold** names no key and is a
//!   read of every shard it asks; see *The figures of the shards*.
//!
//! A [`Waiting`] travels with each of them and says where the result goes:
//! to a reply slot of a connection of this thread, or back to the thread
//! that sent the operation. A write that comes back without one (it was
//! handed in on another node, or to this member before a restart) is
//! executed and its reply dropped.
//!
//! # The figures of the shards
//!
//! `DBSIZE`, the sections of `INFO` with figures of the shards (`Memory`,
//! `Persistence`, `Stats`, `Keyspace`) and `DEBUG KEYS` read the stores
//! without naming a key. Answered when they arrive, they would miss the
//! writes before them on the same connection, which still wait for the
//! log. So each shard they ask takes its part as a read: it reports its
//! figures once it has proven that it still leads and has executed the
//! writes it took before, those of the same connection among them. The
//! parts are gathered as on a server that is not replicated, and like the
//! parts of an `MGET` they are not one instant across shards.
//!
//! * **`DBSIZE`** is a read like `GET`: a node that does not serve every
//!   shard refuses it, with the error of a command on a key.
//! * **`INFO` and `DEBUG KEYS`** describe the node that is asked, and are
//!   how the state of a node that does not lead is looked at. A shard that
//!   is served here answers them as a read; a shard that is not answers
//!   with what this node holds of it as soon as its member has refused the
//!   read, which is at once unless the member lost its place while the read
//!   waited. A node that takes no writes has none to put them behind.
//!
//! `LASTSAVE` reads the state the threads share, not a store, and is
//! answered at once.
//!
//! # Time
//!
//! The members of a group must end up with the same contents, and a key
//! with a deadline is there or not depending on the time. So nothing that
//! changes the store goes by the clock of the node:
//!
//! * **A write** is executed at the time its log entry carries, on every
//!   member.
//! * **The expiry sweep and the log cleaner** remove what has expired by
//!   the time the log has been applied up to
//!   ([`Shard::applied_time`](shardcoredb_replication::shard::Shard::applied_time)),
//!   which is the same on every member after the same entry. A key they
//!   remove is one that every later write finds expired anyway.
//! * **A read** runs on the leader, at the member's time for reads
//!   ([`Shard::read_time`](shardcoredb_replication::shard::Shard::read_time)):
//!   the clock of the iteration, or the time of the log if that is later.
//!   It removes nothing ([`Engine::read`]): a key that has expired for the
//!   read is answered as missing and stays until a write, the sweep or the
//!   cleaner removes it, on every member alike.
//! * **A shard nobody writes to** would keep its keys for ever, so while
//!   the store holds keys with a deadline and its time is more than
//!   [`TIME_LAG_MS`] behind the clock, the leader puts an entry into the
//!   log that carries nothing but the time
//!   ([`Shard::advance_time`](shardcoredb_replication::shard::Shard::advance_time)).
//!
//! # Memory
//!
//! A write that is in the log is executed by every member, so none of them
//! may refuse it for its memory limit: what a member finds free depends on
//! what its cleaner has got to. The limit is therefore enforced where a
//! write is taken, on the leader, before anything is put into the log:
//!
//! * The write is taken if what it can need at most
//!   ([`Engine::write_need`]), together with what the writes need that
//!   were taken and are not executed yet (the reservation), is within
//!   what the store is sure to have free
//!   ([`ServerStore::free_bytes`]). Else the client gets `-OOM` at once
//!   and the log never sees the write. A write that stores nothing (`DEL`)
//!   is always taken.
//! * A write of the log is stored whatever the limit says
//!   ([`ServerStore::apply_writes`]). The store makes room with its cleaner and,
//!   if a member has none left, goes beyond its limit: a member that did
//!   not take the write itself may hold more garbage than the leader did.
//!   Only if there is no memory to be had at all does the member stop
//!   ([`Stop::Memory`]): it cannot skip a write the others have.
//!
//! The reservation is released when the write has been executed or
//! refused. It counts every write as a new item, so close to the limit a
//! write can be refused that would have fitted, in particular while other
//! writes are on their way.
//!
//! # What is refused
//!
//! An operation that will not run here comes back with the reason
//! ([`Refusal`]):
//!
//! | Refusal | The client gets |
//! |---|---|
//! | `TryAgain` | `-TRYAGAIN`: nothing happened |
//! | `ReadOnly` | `-READONLY`: nothing happened, another node leads the shard; the reply names that node by its id (`-READONLY Node 2 leads ...`), and is `-TRYAGAIN` if no leader is known by the time it is written |
//! | `TooLarge` | `-ERR`: a request this long cannot be replicated |
//! | `Unknown` | no reply; its connection is closed ([`Body::Abort`]) |
//!
//! The parts of a multi-key command are not atomic together, as on a
//! server that is not replicated, but its reply must not say what is not
//! so, and every one of these errors says that nothing was done:
//!
//! * Before a command is split, the thread looks at what the shards of the
//!   node last said about themselves ([`NodeStatus`]). If one of the shards
//!   involved is not served here, the command is refused as a whole and no
//!   shard is handed anything.
//! * A shard can still stop serving between that look and its part. A read
//!   (`MGET`, `EXISTS`) of which one shard refuses its part gets that error
//!   as its reply ([`Body::Failed`]). So does a write (`DEL`, `MSET`) of
//!   which every part was refused. A write of which one part was refused
//!   and another carried out, or of which the outcome of a part is not
//!   known, gets no reply and its connection is closed, like any write
//!   whose outcome is unknown ([`ReplyQueue::count_logged`],
//!   [`ReplyQueue::status_logged`]). `DEL` and `MSET` are safe to send
//!   again.
//!
//! # What a client is told about the node
//!
//! `HELLO` reports the role of the node (`master` on the node that leads
//! the first shard, which the other shards follow, else `replica`) with
//! the node's id and the leader's, and `INFO` has a `# Replication`
//! section ([`NodeStatus::info_section`]).
//!
//! # Hot keys
//!
//! Copies of hot keys are read without asking the log and written before
//! the log has the write, so a replicated shard has none:
//! [`Dispatcher::replicate`] turns them off.

mod members;

use std::sync::Arc;

use shardcoredb_replication::entry::OpKind as Logged;
use shardcoredb_replication::node::ShardStatus;
use shardcoredb_replication::shard::{Do, Fatal, MAX_REQUEST_LEN, Output, Refusal};
use shardcoredb_resp::{Parsed, Parser, Request, encode};
use shardcoredb_storage::StoreError;

use super::{
    Batch, CROSS_SHARD, Dispatcher, Elements, KeyList, Multi, Op, OpKind, Outcome, PREFETCH_BATCH,
    Reply, ServerCommand, ServerStore, Ticket, shard_of, stats_of,
};
use crate::cluster::NodeStatus;
use crate::command::{self, Command, Engine, Routing, store_error};
use crate::info::{Section, StatsReply};
use crate::replies::{Body, ReplyQueue};

use self::members::{Asked, Changes, Ended};
pub use self::members::{asked as members_asked, describe as describe_members};

/// The member of a shard's replication group, with the server's ticket.
pub type Replica = shardcoredb_replication::shard::Shard<Waiting>;

/// [`Waiting::from`] of an operation of a connection of this thread.
const LOCAL: u16 = u16::MAX;
/// The leader moves the time of a shard that holds keys with a deadline
/// by an entry of its own once the time the log has been applied up to is
/// this far behind the clock, in milliseconds; see *Time* in the
/// [module](self) documentation.
pub const TIME_LAG_MS: u64 = 1000;
/// A buffer of a parked read is kept for the next read unless it has grown
/// beyond this.
const KEEP_PARKED: usize = 64 * 1024;

const NOT_REPLICATED: &str = "the dispatcher is not replicated";
/// The reply to an operation whose bytes do not parse. They were parsed
/// before they were handed to the log.
const BAD_REQUEST: &str = "ERR internal error: bad request";

/// What kind of result the client's reply slot expects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// The whole reply of a command.
    Whole,
    /// One shard's part of a `DEL` or `EXISTS`.
    Count,
    /// One shard's part of an `MSET`.
    Status,
    /// One shard's part of an `MGET`.
    Elements,
    /// One shard's figures for a `DBSIZE`.
    Stats,
    /// One shard's figures for an `INFO`, which a member that does not
    /// serve reports too.
    Figures,
    /// The whole reply of a `DEBUG KEYS`: the number of keys the shard
    /// holds, which a member that does not serve reports too.
    Held,
}

impl Shape {
    /// `true` for the shapes of the commands that describe this node: a
    /// read of that shape that is refused is answered all the same, from
    /// what the node holds.
    fn of_the_node(self) -> bool {
        matches!(self, Self::Figures | Self::Held)
    }

    fn of(multi: Multi) -> Self {
        match multi {
            Multi::Mget => Self::Elements,
            Multi::Del | Multi::Exists => Self::Count,
            Multi::Mset => Self::Status,
        }
    }
}

/// Where the result of an operation that waits for the shard's log goes:
/// the ticket the server gives the shard's [`Replica`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Waiting {
    /// Slot number in the connection's [`ReplyQueue`].
    slot: u64,
    /// The connection, as numbered by the thread that owns it.
    conn: u32,
    /// For a read: where its request, or its list of keys, is kept. For a
    /// write: the bytes of the store that are reserved for it.
    parked: u32,
    /// How many outstanding results of the slot this one stands for: the
    /// keys of a part of a multi-key command, else 1.
    keys: u32,
    /// The thread the operation came from, or [`LOCAL`].
    from: u16,
    shape: Shape,
    read: bool,
}

/// Why a replicated shard cannot go on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// A committed entry of the log does not read, the log has lost
    /// entries that this node had acknowledged, or the shard does not know
    /// any more which client waits for which write.
    Log(Fatal),
    /// A write of the log could not be stored: there is no memory to be
    /// had, even beyond the limit.
    Memory,
}

impl std::fmt::Display for Stop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Log(fatal) => fatal.fmt(f),
            Self::Memory => f.write_str(
                "a write of the log cannot be stored: the shard gets no memory for it, even \
                 beyond --max-memory. The write stays in the log",
            ),
        }
    }
}

impl std::error::Error for Stop {}

impl Stop {
    /// `true` if the member found that it has lost entries of its log that
    /// it had acknowledged.
    pub fn lost_entries(&self) -> bool {
        matches!(self, Self::Log(Fatal::Behind(_) | Fatal::Emptied { .. }))
    }
}

impl Waiting {
    fn new(from: u16, ticket: Ticket) -> Self {
        Self {
            slot: ticket.slot,
            conn: ticket.conn,
            parked: 0,
            keys: 1,
            from,
            shape: Shape::Whole,
            read: false,
        }
    }

    /// The ticket of a write for which `reserved` bytes of the store are
    /// reserved.
    fn reserving(mut self, reserved: u32) -> Self {
        self.parked = reserved;
        self
    }

    fn shaped(mut self, shape: Shape) -> Self {
        self.shape = shape;
        self
    }

    fn part(mut self, multi: Multi, keys: u32) -> Self {
        self.shape = Shape::of(multi);
        self.keys = keys;
        self
    }

    fn ticket(&self) -> Ticket {
        Ticket {
            conn: self.conn,
            slot: self.slot,
        }
    }
}

/// The reads that wait for the log: the request of each, or its list of
/// keys. A slab, so that a ticket can name its read by a number.
#[derive(Debug, Default)]
struct Parked {
    reads: Vec<Vec<u8>>,
    /// Places of `reads` that are not in use; their buffers are empty.
    free: Vec<u32>,
}

impl Parked {
    fn park(&mut self, bytes: &[u8]) -> u32 {
        let at = self.free.pop().unwrap_or_else(|| {
            self.reads.push(Vec::new());
            u32::try_from(self.reads.len() - 1).expect("fewer than 2^32 reads wait")
        });
        self.reads[at as usize].extend_from_slice(bytes);
        at
    }

    fn get(&self, at: u32) -> &[u8] {
        &self.reads[at as usize]
    }

    fn release(&mut self, at: u32) {
        let read = &mut self.reads[at as usize];
        if read.capacity() > KEEP_PARKED {
            *read = Vec::new();
        } else {
            read.clear();
        }
        debug_assert!(!self.free.contains(&at), "a read is released once");
        self.free.push(at);
    }

    fn len(&self) -> usize {
        self.reads.len() - self.free.len()
    }
}

/// What a replicated dispatcher has on top of the others.
#[derive(Debug)]
pub(super) struct Replicated {
    replica: Replica,
    parked: Parked,
    /// Scratch space: this shard's part of a multi-key write as a request.
    part: Vec<u8>,
    /// Scratch space: the result of a step for a connection of this
    /// thread.
    reply: Vec<u8>,
    /// One parser per step of a chunk of [`PREFETCH_BATCH`]: a write of
    /// the log is parsed once, for its key and for its execution.
    parsers: Vec<Parser>,
    /// What the writes that were taken and are not executed yet can need
    /// of the store's free bytes, together.
    reserved: usize,
    /// The most one of those writes can need: no less than it, and 0
    /// when nothing is reserved.
    largest: usize,
    /// What the shards of the node say about themselves; `None` if the
    /// owner has not said ([`Dispatcher::set_node`]).
    node: Option<Arc<NodeStatus>>,
    /// On the thread of the first shard: the `MEMBER` commands that wait
    /// for their change.
    members: Changes,
}

impl Replicated {
    fn read(&mut self, mut ticket: Waiting, bytes: &[u8]) {
        ticket.parked = self.parked.park(bytes);
        ticket.read = true;
        self.replica.read(ticket);
    }

    /// Reserves room for a write that needs up to `need` bytes of the
    /// store, of which `free` are free, and returns what its ticket is to
    /// carry ([`Waiting::reserving`]). `None` if the store has no room
    /// for it: the write is not to be handed in, and the client is to be
    /// told.
    fn reserve(&mut self, need: usize, free: usize) -> Option<u32> {
        let need = u32::try_from(need).unwrap_or(u32::MAX);
        if need > 0 && self.reserved.saturating_add(need as usize) > free {
            // Only a member that takes writes says that it is full; any
            // other refuses the write for what it is.
            let takes = self.replica.status() == ShardStatus::Serving
                || self.replica.config().admit_leading;
            return (!takes).then_some(0);
        }
        self.reserved += need as usize;
        self.largest = self.largest.max(need as usize);
        Some(need)
    }

    /// The write of `ticket` has been executed, or will not be.
    fn release(&mut self, ticket: &Waiting) {
        debug_assert!(!ticket.read && self.reserved >= ticket.parked as usize);
        self.reserved = self.reserved.saturating_sub(ticket.parked as usize);
        if self.reserved == 0 {
            self.largest = 0;
        }
    }
}

/// The result of a write that the store has no room for.
fn out_of_memory(ticket: &Waiting, out: &mut Vec<u8>) -> Outcome {
    let start = out.len();
    store_error(out, StoreError::OutOfMemory);
    match ticket.shape {
        Shape::Status => Outcome::Status {
            error: start..out.len(),
            keys: ticket.keys,
        },
        _ => Outcome::Bytes(start..out.len()),
    }
}

/// Appends the request `name key [value] ...` to `out`: the keys of `list`
/// (and for `MSET` their values) as the one shard's own `DEL` or `MSET`.
fn part_as_request(out: &mut Vec<u8>, multi: Multi, keys: u32, list: &[u8]) {
    let (name, per_key): (&[u8], usize) = match multi {
        Multi::Mset => (b"MSET", 2),
        _ => (b"DEL", 1),
    };
    encode::array_header(out, 1 + keys as usize * per_key);
    encode::bulk_string(out, name);
    let mut list = KeyList { rest: list };
    while !list.is_empty() {
        encode::bulk_string(out, list.bytes());
    }
}

/// The number of an integer reply that is not negative.
fn count_of(reply: &[u8]) -> Option<u32> {
    let digits = reply.strip_prefix(b":")?.strip_suffix(b"\r\n")?;
    std::str::from_utf8(digits).ok()?.parse().ok()
}

/// Turns the reply of a write, which is all of `out` from `start`, into
/// the result its slot expects.
fn written(ticket: &Waiting, out: &mut Vec<u8>, start: usize) -> Outcome {
    let keys = ticket.keys;
    match ticket.shape {
        // The last three are shapes of reads.
        Shape::Whole | Shape::Elements | Shape::Stats | Shape::Figures | Shape::Held => {
            Outcome::Bytes(start..out.len())
        }
        Shape::Count => match count_of(&out[start..]) {
            Some(found) => {
                out.truncate(start);
                Outcome::Count { found, keys }
            }
            None => Outcome::Failed {
                error: start..out.len(),
                keys,
            },
        },
        Shape::Status => {
            if &out[start..] == b"+OK\r\n" {
                out.truncate(start);
            }
            Outcome::Status {
                error: start..out.len(),
                keys,
            }
        }
    }
}

const TRY_AGAIN: &str = "TRYAGAIN The shard of the key has no leader that serves it right now; \
     nothing was done, try again";

/// Appends `-READONLY` naming `leader`, the node that leads the shard of a
/// key, or `-TRYAGAIN` if no other node is known to (`leader` is 0 or
/// `node`, this node).
fn not_served(out: &mut Vec<u8>, leader: u64, node: u64) {
    if leader == 0 || leader == node {
        return encode::error(out, TRY_AGAIN);
    }
    let text = format!(
        "READONLY Node {leader} leads the shard of the key; nothing was done, send the request \
         there"
    );
    encode::error(out, &text);
}

/// Appends the error reply for an operation that was refused for good.
/// `leader` is the node that leads the shard, or 0, and `node` this node.
fn refusal_error(out: &mut Vec<u8>, refusal: Refusal, leader: u64, node: u64) {
    match refusal {
        Refusal::TryAgain => encode::error(out, TRY_AGAIN),
        Refusal::ReadOnly => not_served(out, leader, node),
        Refusal::TooLarge => encode::error(
            out,
            &format!(
                "ERR the request is too long to be replicated: more than {MAX_REQUEST_LEN} bytes"
            ),
        ),
        // No reply is true.
        Refusal::Unknown => {}
    }
}

/// The result `outcome`, whose bytes are in `data`, as a reply slot takes
/// it.
fn body_of<'a>(outcome: &Outcome, data: &'a [u8]) -> Body<'a> {
    match outcome {
        Outcome::Bytes(bytes) => Body::Bytes(&data[bytes.clone()]),
        Outcome::Elements(bytes) => Body::Elements(&data[bytes.clone()]),
        &Outcome::Count { found, keys } => Body::Count { found, keys },
        Outcome::Status { error, keys } => Body::Status {
            error: &data[error.clone()],
            keys: *keys,
        },
        Outcome::Failed { error, keys } => Body::Failed {
            error: &data[error.clone()],
            keys: *keys,
        },
        &Outcome::Abort { keys } => Body::Abort { keys },
        Outcome::Stats(stats) => Body::Stats(**stats),
        Outcome::Ack => unreachable!("not the result of an operation of the log"),
    }
}

/// The buffer the result for `ticket` is written to: the batch for the
/// thread it came from, or `local`, emptied.
fn result_buffer<'a>(
    outgoing: &'a mut [Batch],
    local: &'a mut Vec<u8>,
    ticket: &Waiting,
) -> &'a mut Vec<u8> {
    if ticket.from == LOCAL {
        local.clear();
        local
    } else {
        &mut outgoing[ticket.from as usize].data
    }
}

/// The key of a whole command in `bytes`, for [`Dispatcher::prefetch`].
fn key_of<'b>(parser: &mut Parser, bytes: &'b [u8]) -> Option<&'b [u8]> {
    match parser.parse(bytes) {
        Ok(Parsed::Request(request)) => request.get(1),
        _ => None,
    }
}

impl<S: ServerStore> Dispatcher<S> {
    /// Makes this the dispatcher of a replicated shard: from now on the
    /// commands on its keys wait for `replica`, the shard's member of its
    /// replication group. Hot-key copies are turned off. Only before the
    /// first request; see the [module](self).
    ///
    /// # Panics
    ///
    /// If the dispatcher is replicated already, or `replica` is not the
    /// member of this thread's shard out of as many shards as there are
    /// threads.
    pub fn replicate(&mut self, replica: Replica) {
        assert!(self.replicated.is_none(), "replicated twice");
        assert_eq!(replica.shard() as usize, self.id, "another shard's member");
        assert_eq!(
            replica.config().node.shards as usize,
            self.shards,
            "a member of a node with another number of shards"
        );
        assert!(self.shards < LOCAL as usize, "too many threads");
        self.set_hot_keys(None);
        // Commands are not ordered across replicated shards.
        self.set_multi_key(super::MultiKey::Split);
        self.replicated = Some(Box::new(Replicated {
            replica,
            parked: Parked::default(),
            part: Vec::new(),
            reply: Vec::new(),
            parsers: (0..PREFETCH_BATCH).map(|_| Parser::new()).collect(),
            reserved: 0,
            largest: 0,
            node: None,
            members: Changes::default(),
        }));
        self.engine.store_mut().apply_writes();
    }

    /// The time the shard's log has been applied up to, by which its keys
    /// expire; `None` if the shard is not replicated.
    pub fn applied_time(&self) -> Option<u64> {
        self.replicated
            .as_deref()
            .map(|state| state.replica.applied_time())
    }

    /// What the writes that are taken and not executed yet can need of
    /// the store's free bytes.
    pub fn reserved(&self) -> usize {
        self.replicated.as_deref().map_or(0, |state| state.reserved)
    }

    /// Gives a replicated dispatcher what the shards of its node say about
    /// themselves: from now on a multi-key command is refused as a whole
    /// while one of its shards is not served here, and `HELLO` and `INFO`
    /// report the node.
    ///
    /// # Panics
    ///
    /// If the dispatcher is not replicated.
    pub fn set_node(&mut self, node: Arc<NodeStatus>) {
        self.replicated.as_deref_mut().expect(NOT_REPLICATED).node = Some(node);
    }

    /// The store and the shard's member at once: what arrives from other
    /// nodes is handed to the member through requests queued on the store.
    pub fn store_and_replica(&mut self) -> (&mut S, Option<&mut Replica>) {
        let replica = self
            .replicated
            .as_deref_mut()
            .map(|state| &mut state.replica);
        (self.engine.store_mut(), replica)
    }

    /// `true` once [`replicate`](Self::replicate) was called.
    pub fn is_replicated(&self) -> bool {
        self.replicated.is_some()
    }

    /// The shard's member of its replication group, if the shard is
    /// replicated.
    pub fn replica(&self) -> Option<&Replica> {
        self.replicated.as_deref().map(|state| &state.replica)
    }

    /// The same, to tell it what happened: ticks, frames of other nodes,
    /// what became of the bytes of its log.
    pub fn replica_mut(&mut self) -> Option<&mut Replica> {
        self.replicated
            .as_deref_mut()
            .map(|state| &mut state.replica)
    }

    /// Number of reads whose requests are kept until the log lets them
    /// run.
    pub fn parked_reads(&self) -> usize {
        self.replicated
            .as_deref()
            .map_or(0, |state| state.parked.len())
    }

    /// [`dispatch`](Self::dispatch) for a replicated shard: a command on
    /// keys of this thread's shard is handed to the shard's log and
    /// answered by a later [`finish_iteration`](Self::finish_iteration).
    /// Everything else is handled as `dispatch` handles it.
    ///
    /// The caller chooses between the two once for all the requests it
    /// has received together, not per request.
    ///
    /// # Panics
    ///
    /// If the dispatcher is not replicated.
    pub fn dispatch_replicated(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        request: Request<'_, '_>,
        raw: &[u8],
    ) {
        debug_assert!(self.hot.is_none(), "a replicated shard has no hot keys");
        let Some(name) = request.name() else {
            return;
        };
        let (command, routing) = match Command::parse(name) {
            Some(command) => (command, command.routing(request.len())),
            None => match ServerCommand::parse(name) {
                // `BGSAVE` and `SAVE` among them: every shard is asked as
                // on a server that is not replicated, and the store of a
                // replicated shard keeps the question for its owner, who
                // begins the shard's own snapshot at the end of a log
                // entry.
                Some(ServerCommand::Info) => return self.info_replicated(conn, queue, request),
                Some(ServerCommand::Member) => return self.member(conn, queue, request, raw),
                Some(ServerCommand::Dbsize) if request.len() == 1 => {
                    return self.gather_replicated(conn, queue, StatsReply::Dbsize, Shape::Stats);
                }
                Some(ServerCommand::Debug) if Self::is_debug_keys(request) => {
                    let state = self.replicated.as_deref_mut().expect(NOT_REPLICATED);
                    let slot = queue.pending();
                    let ticket = Waiting::new(LOCAL, Ticket { conn, slot });
                    return state.read(ticket.shaped(Shape::Held), &[]);
                }
                Some(command) => return self.server_command(command, conn, queue, request),
                None => (Command::Ping, Routing::Anywhere),
            },
        };
        // Before anything that could bring it to the log, here and for a
        // command from another thread in `receive_replicated`.
        if let Command::Collection(refused) = command {
            return refused.refuse(queue.local());
        }
        match routing {
            Routing::Anywhere if command == Command::Hello => self.hello(queue, request),
            // Includes arity errors and unknown commands.
            Routing::Anywhere => self.engine.execute(request, queue.local()),
            Routing::Key => {
                let shard = shard_of(request.get(1).unwrap_or_default(), self.shards);
                if shard == self.id {
                    self.hand_in(conn, queue, command, request, raw);
                } else {
                    self.forward(shard, conn, queue, raw);
                }
            }
            Routing::OneShard => {
                let mut keys = request.args().skip(1).step_by(2);
                let shard = shard_of(keys.next().unwrap_or_default(), self.shards);
                if !keys.all(|key| shard_of(key, self.shards) == shard) {
                    encode::error(queue.local(), CROSS_SHARD);
                } else if shard == self.id {
                    self.hand_in(conn, queue, command, request, raw);
                } else {
                    self.forward(shard, conn, queue, raw);
                }
            }
            Routing::EachKey => match Multi::of(command) {
                Some(multi) => self.each_key_replicated(conn, queue, command, request, multi, raw),
                None => {
                    debug_assert!(false, "{command:?} is not split by key");
                    self.engine.execute(request, queue.local());
                }
            },
        }
    }

    /// `HELLO` on a node of a cluster: the role is that of the node. A
    /// node that is alone in its cluster answers as every server does.
    fn hello(&mut self, queue: &mut ReplyQueue, request: Request<'_, '_>) {
        let state = self.replicated.as_deref();
        match state.and_then(|state| state.node.as_deref()) {
            Some(node) if !node.alone() => {
                let role = if node.leads() { "master" } else { "replica" };
                let ids = Some((node.node(), node.leader()));
                command::hello_as(request, queue.local(), role, ids);
            }
            _ => self.engine.execute(request, queue.local()),
        }
    }

    /// `MEMBER`; see the module `members`. `LIST` is answered here, from
    /// what the threads of the node say of their shards. A command that
    /// changes the members is for the thread of the first shard: it is
    /// handed over, or looked at here if this is that thread, and its
    /// reply slot stays open until the change is made.
    fn member(&mut self, conn: u32, queue: &mut ReplyQueue, request: Request<'_, '_>, raw: &[u8]) {
        let Some(asked) = members::parse(request, queue.local()) else {
            return;
        };
        let change = match asked {
            Asked::Change(change) => change,
            Asked::List => {
                let state = self.replicated.as_deref();
                return match state.and_then(|state| state.node.as_deref()) {
                    Some(node) => members::list(node, queue.local()),
                    None => encode::array_header(queue.local(), 0),
                };
            }
        };
        let slot = queue.pending();
        let ticket = Ticket { conn, slot };
        if self.id != 0 {
            return self.send(0, OpKind::Member, ticket, raw);
        }
        let state = self.replicated.as_deref_mut().expect(NOT_REPLICATED);
        if let Some(reply) = state.member_change(LOCAL, ticket, change) {
            queue.complete(slot, Body::Bytes(&reply));
        }
    }

    /// The `MEMBER` commands that waited and have ended: their replies
    /// go to the connections of this thread through `deliver`, and into
    /// the batches for the threads the others came from.
    fn settle_members(
        &mut self,
        state: &mut Replicated,
        deliver: &mut impl FnMut(Ticket, Body<'_>),
    ) {
        let outgoing = &mut self.outgoing;
        state.settle_changes(|from, ticket, ended| {
            if from == LOCAL {
                return deliver(
                    ticket,
                    match &ended {
                        Ended::Reply(reply) => Body::Bytes(reply),
                        Ended::Unknown => Body::Abort { keys: 1 },
                    },
                );
            }
            let back = &mut outgoing[from as usize];
            let start = back.data.len();
            let outcome = match ended {
                Ended::Reply(reply) => {
                    back.data.extend_from_slice(&reply);
                    Outcome::Bytes(start..back.data.len())
                }
                Ended::Unknown => Outcome::Abort { keys: 1 },
            };
            back.replies.push(Reply { ticket, outcome });
        });
    }

    /// `DEBUG KEYS`, the one subcommand of `DEBUG` that reads the store.
    fn is_debug_keys(request: Request<'_, '_>) -> bool {
        let sub = request.get(1).unwrap_or_default();
        request.len() == 2 && sub.eq_ignore_ascii_case(b"KEYS")
    }

    /// `DBSIZE` and `INFO` on a replicated shard: every shard is asked for
    /// its figures by a read (`shape` says for which of the two), this
    /// thread's own included, and reports them when the read may run. See
    /// *The figures of the shards* in the [module](self) documentation.
    fn gather_replicated(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        reply: StatsReply,
        shape: Shape,
    ) {
        if !shape.of_the_node() {
            // All of the shards, or none, as for a command on many keys.
            self.owners.clear();
            self.owners.extend(0..self.shards as u32);
            if self.refused_as_a_whole(queue.local()) {
                return;
            }
        }
        let slot = queue.stats(self.shards, reply);
        let ticket = Ticket { conn, slot };
        for shard in 0..self.shards {
            if shard != self.id {
                self.send(shard, OpKind::Stats, ticket, &[shape as u8]);
            }
        }
        let state = self.replicated.as_deref_mut().expect(NOT_REPLICATED);
        state.read(Waiting::new(LOCAL, ticket).shaped(shape), &[]);
    }

    /// `INFO` on a replicated shard: the sections of every server, and
    /// `# Replication` when all sections or that one are asked for.
    /// Sections with figures of the shards wait for them as reads.
    fn info_replicated(&mut self, conn: u32, queue: &mut ReplyQueue, request: Request<'_, '_>) {
        let now_ms = self.engine.now_ms();
        let names = || request.args().skip(1);
        let is = |name: &[u8], section: &str| name.eq_ignore_ascii_case(section.as_bytes());
        let wanted = names().next().is_none()
            || names().any(|name| {
                ["all", "everything", "default", "replication"]
                    .iter()
                    .any(|section| is(name, section))
            });
        // The other sections are not all of them because this one was
        // named.
        let only = names().all(|name| is(name, "replication")) && names().next().is_some();
        let mut reply = if only {
            StatsReply::Info(Vec::new())
        } else {
            StatsReply::info(
                &self.state,
                self.shards,
                now_ms,
                names().filter(|name| !is(name, "replication")),
            )
        };
        let node = self
            .replicated
            .as_deref()
            .and_then(|state| state.node.as_deref());
        if let (true, Some(node), StatsReply::Info(sections)) = (wanted, node, &mut reply) {
            let mut text = String::new();
            node.info_section(&mut text);
            sections.push(Section::Text(text));
        }
        let figures =
            |section: &Section| !matches!(section, Section::Text(_) | Section::Clients(_));
        match &reply {
            StatsReply::Info(sections) if sections.iter().any(figures) => {
                self.gather_replicated(conn, queue, reply, Shape::Figures);
            }
            // Nothing of a store: not to wait for the log.
            _ => self.gather(conn, queue, reply),
        }
    }

    /// What a client is told in place of running a command with keys in
    /// several shards (those in `owners`), if one of them is not served
    /// by this node as far as its threads have said: appends the reply of
    /// the first such shard and returns `true`. `false`: all of them are
    /// served, or the node's status is not known here.
    fn refused_as_a_whole(&self, out: &mut Vec<u8>) -> bool {
        let Some(state) = self.replicated.as_deref() else {
            return false;
        };
        let Some(node) = state.node.as_deref() else {
            return false;
        };
        for &shard in &self.owners {
            // This thread's own shard is asked itself; of the others, what
            // their threads published last.
            let (serving, leader) = if shard as usize == self.id {
                let status = state.replica.status();
                (status == ShardStatus::Serving, state.replica.leader())
            } else {
                let shard = node.view.shard(shard);
                (shard.serving, shard.leader)
            };
            if !serving {
                not_served(out, leader, node.node());
                return true;
            }
        }
        false
    }

    /// Hands a whole command of a connection of this thread, whose keys
    /// all belong to this thread's shard, to the shard's log. A write the
    /// store has no room for is answered with `-OOM` instead.
    fn hand_in(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        command: Command,
        request: Request<'_, '_>,
        raw: &[u8],
    ) {
        let state = self.replicated.as_deref_mut().expect(NOT_REPLICATED);
        if command.is_read() {
            let slot = queue.pending();
            return state.read(Waiting::new(LOCAL, Ticket { conn, slot }), raw);
        }
        let need = self.engine.write_need(command, request, state.largest);
        let Some(reserved) = state.reserve(need, self.engine.store().free_bytes()) else {
            return store_error(queue.local(), StoreError::OutOfMemory);
        };
        let slot = queue.pending();
        let ticket = Waiting::new(LOCAL, Ticket { conn, slot }).reserving(reserved);
        state.replica.write(ticket, raw);
    }

    /// [`each_key`](Self::each_key) for a replicated shard: the keys of
    /// this thread's shard are handed to its log as one operation, and
    /// every other shard that owns some of the keys is sent one operation
    /// with all of them, as ever.
    fn each_key_replicated(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        command: Command,
        request: Request<'_, '_>,
        multi: Multi,
        raw: &[u8],
    ) {
        // `MSET` names a key in every other argument.
        let step = if multi == Multi::Mset { 2 } else { 1 };
        self.owners.clear();
        let mut local = 0u32;
        for key in request.args().skip(1).step_by(step) {
            let shard = shard_of(key, self.shards);
            local += u32::from(shard == self.id);
            self.owners.push(shard as u32);
        }
        if local as usize == self.owners.len() {
            return self.hand_in(conn, queue, command, request, raw);
        }
        // All of its shards, or none: a part that is refused after others
        // were handed in is the exception.
        if self.refused_as_a_whole(queue.local()) {
            return;
        }

        // One pass over the keys appends each to the operation of its
        // shard; this shard's go to `part`, as a list of keys.
        let state = self.replicated.as_deref_mut().expect(NOT_REPLICATED);
        let mut list = std::mem::take(&mut state.part);
        list.clear();
        let mut args = request.args().skip(1);
        for (position, &shard) in self.owners.iter().enumerate() {
            let key = args.next().unwrap_or_default();
            let value = if multi == Multi::Mset {
                args.next().unwrap_or_default()
            } else {
                &[]
            };
            let shard = shard as usize;
            let data = if shard == self.id {
                &mut list
            } else {
                let data = &mut self.outgoing[shard].data;
                if self.starts[shard].is_none() {
                    self.starts[shard] = Some(data.len());
                }
                data
            };
            if multi == Multi::Mget {
                data.extend_from_slice(&(position as u32).to_le_bytes());
            }
            KeyList::push(data, key);
            if multi == Multi::Mset {
                KeyList::push(data, value);
            }
        }

        let keys = self.owners.len();
        // A write that one shard refuses after another took it has no
        // reply: the queue closes the connection in its place.
        let slot = match multi {
            Multi::Mget => queue.mget(keys),
            Multi::Exists => queue.count(keys),
            Multi::Del => queue.count_logged(keys),
            Multi::Mset => queue.status_logged(keys),
        };
        let ticket = Ticket { conn, slot };
        for (shard, start) in self.starts.iter_mut().enumerate() {
            let Some(start) = start.take() else {
                continue;
            };
            let batch = &mut self.outgoing[shard];
            batch.ops.push(Op {
                ticket,
                kind: OpKind::Keys(multi),
                bytes: start..batch.data.len(),
            });
            self.awaiting += 1;
        }
        if local > 0 {
            let mut error = Vec::new();
            let waiting = Waiting::new(LOCAL, ticket);
            if let Some(refused) = self.hand_in_keys(waiting, multi, local, &list, &mut error) {
                queue.complete(slot, body_of(&refused, &error));
            }
        }
        if let Some(state) = self.replicated.as_deref_mut() {
            state.part = list;
        }
    }

    /// Hands the `keys` keys of this thread's shard of a multi-key
    /// command, listed in `list`, to the shard's log: a read as the list,
    /// a write as a request of its own. If it is a write the store has no
    /// room for, nothing is handed in: the result of the part is returned,
    /// with its bytes appended to `out`.
    fn hand_in_keys(
        &mut self,
        ticket: Waiting,
        multi: Multi,
        keys: u32,
        list: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<Outcome> {
        let state = self.replicated.as_deref_mut().expect(NOT_REPLICATED);
        let ticket = ticket.part(multi, keys);
        match multi {
            Multi::Mget | Multi::Exists => state.read(ticket, list),
            Multi::Del | Multi::Mset => {
                let mut need = 0usize;
                if multi == Multi::Mset {
                    let mut pairs = KeyList { rest: list };
                    while !pairs.is_empty() {
                        let (key, value) = (pairs.bytes(), pairs.bytes());
                        need = need.saturating_add(self.engine.pair_need(key, value));
                    }
                }
                let Some(reserved) = state.reserve(need, self.engine.store().free_bytes()) else {
                    return Some(out_of_memory(&ticket, out));
                };
                let mut request = std::mem::take(&mut state.reply);
                request.clear();
                part_as_request(&mut request, multi, keys, list);
                state.replica.write(ticket.reserving(reserved), &request);
                state.reply = request;
            }
        }
        None
    }

    /// The operations of a batch received from thread `from`, on a
    /// replicated shard: its writes and reads are handed to the shard's
    /// log, and their results go into the batch bound for `from` when the
    /// steps come back. The rest is answered on the spot, as in
    /// [`receive_ops`](Self::receive_ops).
    pub(super) fn receive_replicated(&mut self, from: usize, ops: &[Op], data: &[u8]) {
        // Taken out for the loop: a request it parses borrows it.
        let mut parser = std::mem::take(&mut self.parser);
        let sender = from as u16;
        for op in ops {
            let bytes = &data[op.bytes.clone()];
            match op.kind {
                OpKind::Command => {
                    let request = match parser.parse(bytes) {
                        Ok(Parsed::Request(request)) => Some(request),
                        _ => None,
                    };
                    let command =
                        request.and_then(|request| request.name().and_then(Command::parse));
                    let ticket = Waiting::new(sender, op.ticket);
                    let state = self.replicated.as_deref_mut().expect(NOT_REPLICATED);
                    match (command, request) {
                        // Never sent: the thread that received it from the
                        // client has refused it. The log and the reads
                        // from it must not get it in any case.
                        (Some(Command::Collection(refused)), _) => {
                            let back = &mut self.outgoing[from];
                            let start = back.data.len();
                            refused.refuse(&mut back.data);
                            back.replies.push(Reply {
                                ticket: op.ticket,
                                outcome: Outcome::Bytes(start..back.data.len()),
                            });
                        }
                        (Some(command), _) if command.is_read() => state.read(ticket, bytes),
                        (Some(command), Some(request)) => {
                            let need = self.engine.write_need(command, request, state.largest);
                            let free = self.engine.store().free_bytes();
                            match state.reserve(need, free) {
                                Some(reserved) => {
                                    state.replica.write(ticket.reserving(reserved), bytes);
                                }
                                None => {
                                    let back = &mut self.outgoing[from];
                                    let outcome = out_of_memory(&ticket, &mut back.data);
                                    back.replies.push(Reply {
                                        ticket: op.ticket,
                                        outcome,
                                    });
                                }
                            }
                        }
                        (Some(_), None) => unreachable!("a command has a request"),
                        // The sending thread routed these very bytes by
                        // the key of a command it knew. Whatever they
                        // are now, they touch no key.
                        (None, Some(request)) => self.execute_for(from, op.ticket, request),
                        (None, None) => {
                            let back = &mut self.outgoing[from];
                            let start = back.data.len();
                            encode::error(&mut back.data, BAD_REQUEST);
                            back.replies.push(Reply {
                                ticket: op.ticket,
                                outcome: Outcome::Bytes(start..back.data.len()),
                            });
                        }
                    }
                }
                OpKind::Keys(multi) => {
                    let keys = KeyList::keys(multi, bytes).count() as u32;
                    let waiting = Waiting::new(sender, op.ticket);
                    // The result of a refused part goes into the batch
                    // for the sender, which is taken out for the call.
                    let mut data = std::mem::take(&mut self.outgoing[from].data);
                    let refused = self.hand_in_keys(waiting, multi, keys, bytes, &mut data);
                    let back = &mut self.outgoing[from];
                    back.data = data;
                    if let Some(outcome) = refused {
                        back.replies.push(Reply {
                            ticket: op.ticket,
                            outcome,
                        });
                    }
                }
                // Asked for a reply none of whose sections holds a
                // figure: there is nothing to wait for.
                OpKind::Stats if bytes.is_empty() => {
                    let outcome = Outcome::Stats(Box::new(self.stats()));
                    self.outgoing[from].replies.push(Reply {
                        ticket: op.ticket,
                        outcome,
                    });
                }
                // The figures, as a read: behind the writes taken so far.
                OpKind::Stats => {
                    let shape = if bytes[0] == Shape::Stats as u8 {
                        Shape::Stats
                    } else {
                        Shape::Figures
                    };
                    let state = self.replicated.as_deref_mut().expect(NOT_REPLICATED);
                    state.read(Waiting::new(sender, op.ticket).shaped(shape), &[]);
                }
                OpKind::Snapshot => {
                    let generation = <[u8; 8]>::try_from(bytes).map(u64::from_le_bytes);
                    debug_assert!(generation.is_ok(), "malformed snapshot request");
                    if let Ok(generation) = generation {
                        self.coordinator = from;
                        let now_ms = self.engine.now_ms();
                        self.engine.store_mut().begin_snapshot(generation, now_ms);
                    }
                }
                OpKind::HotSet | OpKind::HotDrop => {
                    debug_assert!(false, "a replicated shard is sent no hot-key copy");
                    self.outgoing[from].push_ack(op.ticket.slot);
                }
                // Commands are ordered across shards only on a server
                // without replication, whose threads alone send these.
                OpKind::Ordered(step) => {
                    panic!(
                        "a replicated shard was sent a message of an ordered command \
                         ({step:?}) by thread {from}"
                    );
                }
                // The thread that sent it has read these very bytes as a
                // change of the members.
                OpKind::Member => {
                    let mut reply = Vec::new();
                    let asked = match parser.parse(bytes) {
                        Ok(Parsed::Request(request)) => members::parse(request, &mut reply),
                        _ => {
                            encode::error(&mut reply, BAD_REQUEST);
                            None
                        }
                    };
                    let state = self.replicated.as_deref_mut().expect(NOT_REPLICATED);
                    let reply = match asked {
                        Some(Asked::Change(change)) => {
                            state.member_change(sender, op.ticket, change)
                        }
                        // Answered by the thread that is asked.
                        Some(Asked::List) => {
                            encode::error(&mut reply, BAD_REQUEST);
                            Some(reply)
                        }
                        None => Some(reply),
                    };
                    if let Some(reply) = reply {
                        let back = &mut self.outgoing[from];
                        let start = back.data.len();
                        back.data.extend_from_slice(&reply);
                        back.replies.push(Reply {
                            ticket: op.ticket,
                            outcome: Outcome::Bytes(start..back.data.len()),
                        });
                    }
                }
            }
        }
        self.parser = parser;
    }

    /// Ends an iteration of a replicated shard: lets the shard's member
    /// put together what follows from everything it was told since the
    /// last call ([`Shard::finish`](shardcoredb_replication::shard::Shard::finish),
    /// with `now_ms` as the time of the writes handed in), then runs what
    /// it says against the store:
    ///
    /// * the steps, in their order: a write is executed at the time of
    ///   its log entry and a read at the member's time for reads
    ///   ([`Shard::read_time`](shardcoredb_replication::shard::Shard::read_time)):
    ///   `now_ms`, or the time of the log if that is later, and never
    ///   before the time of an earlier read. Before each
    ///   [`PREFETCH_BATCH`] steps, what they will read is started loading
    ///   (see [`prefetch`](Self::prefetch)): by now the lines that were
    ///   loaded when the requests arrived may be gone. The request of a
    ///   write is parsed once for both, its key and its execution;
    /// * the refusals, after the steps.
    ///
    /// A result for a connection of this thread is passed to `deliver`,
    /// as in [`receive`](Self::receive); one for another thread is
    /// appended to the batch bound for it.
    ///
    /// The rest of `out` is the caller's to act on before the member is
    /// told anything else: the bytes for the log with their place and
    /// whether to sync after them, the frames for other nodes, the files
    /// of the log that can go, and what is to be done about snapshots
    /// (among the steps, [`Do::Applied`] and [`Do::Snapshot`], which this
    /// function passes over). Afterwards the time of the commands that
    /// are not handed to the log is `now_ms` again;
    /// [`sweep`](Self::sweep) and [`clean`](Self::clean) go by the time
    /// the log has been applied up to.
    ///
    /// Before the member is asked, it is told to move its time with an
    /// entry of its own if the store holds keys with a deadline and its
    /// time is more than [`TIME_LAG_MS`] behind `now_ms`; only a leader
    /// that has no write on its way does.
    ///
    /// The member hands out a bounded part of what is committed per call.
    /// When `out.more` is set there is more: the caller acts on `out` and
    /// calls this again without waiting for anything else to happen. Of
    /// the two sync flags, `out.sync` is the one for a caller that syncs
    /// everything the member asks for; one that syncs entries later on
    /// its own schedule still syncs at once when `out.must_sync` is set.
    /// An entry that only moves the time gives no step but its
    /// [`Do::Applied`].
    ///
    /// An error is final: the shard cannot go on. Results that were
    /// delivered in a call that ends with one must not reach a client.
    ///
    /// # Panics
    ///
    /// If the dispatcher is not replicated.
    pub fn finish_iteration(
        &mut self,
        now_ms: u64,
        out: &mut Output<Waiting>,
        mut deliver: impl FnMut(Ticket, Body<'_>),
    ) -> Result<(), Stop> {
        // Taken out while the steps run against the other fields.
        let mut state = self.replicated.take().expect(NOT_REPLICATED);
        let behind = now_ms.saturating_sub(state.replica.applied_time()) > TIME_LAG_MS;
        if behind && self.engine.store().expiring() > 0 {
            state.replica.advance_time();
        }
        let mut finished = state.replica.finish(now_ms, out).map_err(Stop::Log);
        if finished.is_ok() {
            self.run(&mut state, now_ms, out, &mut deliver);
            if !state.members.is_empty() {
                self.settle_members(&mut state, &mut deliver);
            }
            if self.engine.store().exhausted() {
                finished = Err(Stop::Memory);
            }
        }
        self.replicated = Some(state);
        finished
    }

    /// Runs the steps of `out`, then answers what it refuses.
    fn run(
        &mut self,
        state: &mut Replicated,
        now_ms: u64,
        out: &Output<Waiting>,
        deliver: &mut impl FnMut(Ticket, Body<'_>),
    ) {
        // Taken out for the loop: a request it parses borrows it.
        let mut parser = std::mem::take(&mut self.parser);
        let mut parsers = std::mem::take(&mut state.parsers);
        for steps in out.steps.chunks(PREFETCH_BATCH) {
            // The requests of the writes, each parsed once and by a parser
            // of its own, so that all of them stay while the chunk runs.
            let mut requests: [Option<Request<'_, '_>>; PREFETCH_BATCH] = [None; PREFETCH_BATCH];
            let mut keys: [&[u8]; PREFETCH_BATCH] = [&[]; PREFETCH_BATCH];
            let mut n = 0;
            for ((step, own), request) in steps.iter().zip(&mut parsers).zip(&mut requests) {
                let key = match step {
                    Do::Write {
                        entry,
                        kind: Logged::Command,
                        bytes,
                        ..
                    } => {
                        if let Ok(Parsed::Request(parsed)) = own.parse(out.bytes(*entry, bytes)) {
                            *request = Some(parsed);
                        }
                        request.and_then(|request| request.get(1))
                    }
                    Do::Read(ticket) if steps.len() > 1 && ticket.shape == Shape::Whole => {
                        key_of(&mut parser, state.parked.get(ticket.parked))
                    }
                    // A list of keys is read one after another anyway.
                    _ => None,
                };
                if let Some(key) = key {
                    keys[n] = key;
                    n += 1;
                }
            }
            if steps.len() > 1 {
                self.prefetch(&keys[..n]);
            }
            for (step, request) in steps.iter().zip(requests) {
                match step {
                    Do::Write {
                        entry,
                        now_ms: at,
                        kind,
                        bytes,
                        ticket,
                    } => {
                        self.engine.set_now_ms(*at);
                        let bytes = out.bytes(*entry, bytes);
                        let Some(ticket) = ticket else {
                            // Nobody waits here for the reply.
                            state.reply.clear();
                            Self::apply(&mut self.engine, request, *kind, bytes, &mut state.reply);
                            continue;
                        };
                        state.release(ticket);
                        let buffer = result_buffer(&mut self.outgoing, &mut state.reply, ticket);
                        let start = buffer.len();
                        Self::apply(&mut self.engine, request, *kind, bytes, buffer);
                        let outcome = written(ticket, buffer, start);
                        self.settle(ticket, outcome, &state.reply, deliver);
                    }
                    Do::Read(ticket) => {
                        self.engine.set_now_ms(state.replica.read_time(now_ms));
                        let buffer = result_buffer(&mut self.outgoing, &mut state.reply, ticket);
                        let read = state.parked.get(ticket.parked);
                        let outcome =
                            Self::run_read(&self.engine, &mut parser, ticket, read, buffer);
                        state.parked.release(ticket.parked);
                        self.settle(ticket, outcome, &state.reply, deliver);
                    }
                    // The caller's: see `finish_iteration`.
                    Do::Applied { .. } | Do::Snapshot(_) => {}
                }
            }
        }
        let leader = state.replica.leader();
        let node = state.replica.config().node.id;
        for (ticket, refusal) in &out.rejected {
            if ticket.read {
                state.parked.release(ticket.parked);
            } else {
                state.release(ticket);
            }
            let buffer = result_buffer(&mut self.outgoing, &mut state.reply, ticket);
            if ticket.shape.of_the_node() {
                // What this node holds, though it does not serve the shard.
                let outcome = Self::run_read(&self.engine, &mut parser, ticket, &[], buffer);
                self.settle(ticket, outcome, &state.reply, deliver);
                continue;
            }
            let start = buffer.len();
            refusal_error(buffer, *refusal, leader, node);
            let error = start..buffer.len();
            let keys = ticket.keys;
            let outcome = match (refusal, ticket.shape) {
                (Refusal::Unknown, _) => Outcome::Abort { keys },
                (_, Shape::Whole) => Outcome::Bytes(error),
                _ => Outcome::Failed { error, keys },
            };
            self.settle(ticket, outcome, &state.reply, deliver);
        }
        self.parser = parser;
        state.parsers = parsers;
        self.engine.set_now_ms(now_ms);
    }

    /// Executes an operation of a committed log entry and appends its
    /// reply to `out`. Every member of the group does exactly this with
    /// the same bytes, whether or not a client waits for the reply.
    /// `request` is what the bytes of a [`Logged::Command`] parse to;
    /// `None` if they do not.
    fn apply(
        engine: &mut Engine<S>,
        request: Option<Request<'_, '_>>,
        kind: Logged,
        bytes: &[u8],
        out: &mut Vec<u8>,
    ) {
        match kind {
            Logged::Command => match request {
                Some(request) => engine.execute(request, out),
                None => encode::error(out, BAD_REQUEST),
            },
            Logged::DelKey => {
                let removed = engine.del_key(bytes);
                encode::integer(out, i64::from(removed));
            }
            // Only the time moves.
            Logged::Tick => {}
        }
    }

    /// Runs a read that waited, whose request or list of keys is `read`
    /// (nothing, if it reads the figures of the shard), and appends its
    /// result to `out`. Nothing is removed from the store,
    /// whatever has expired; see *Time* in the [module](self)
    /// documentation.
    fn run_read(
        engine: &Engine<S>,
        parser: &mut Parser,
        ticket: &Waiting,
        read: &[u8],
        out: &mut Vec<u8>,
    ) -> Outcome {
        let start = out.len();
        let mut keys = KeyList { rest: read };
        match ticket.shape {
            Shape::Elements => {
                let mut kept = 0;
                while !keys.is_empty() {
                    let (position, key) = (keys.u32(), keys.bytes());
                    let element = Elements::begin(out, position);
                    // See `Elements`.
                    if kept <= engine.limit() {
                        engine.peek_element(key, out);
                    }
                    kept += Elements::end(out, element);
                }
                Outcome::Elements(start..out.len())
            }
            Shape::Count => {
                let (mut handled, mut found) = (0u32, 0u32);
                while !keys.is_empty() {
                    handled += 1;
                    found += u32::from(engine.peek_exists(keys.bytes()));
                }
                Outcome::Count {
                    found,
                    keys: handled,
                }
            }
            // A replicated shard has no hot keys to count with them.
            Shape::Stats | Shape::Figures => Outcome::Stats(Box::new(stats_of(engine.store()))),
            Shape::Held => {
                encode::integer(out, engine.store().len() as i64);
                Outcome::Bytes(start..out.len())
            }
            Shape::Whole | Shape::Status => {
                match parser.parse(read) {
                    Ok(Parsed::Request(request)) => engine.read(request, out),
                    _ => encode::error(out, BAD_REQUEST),
                }
                Outcome::Bytes(start..out.len())
            }
        }
    }

    /// Gives a result to whoever waits for it: the reply slot of a
    /// connection of this thread, through `deliver`, or the thread the
    /// operation came from. The bytes of the result are in `local` in the
    /// first case and already in that thread's batch in the second.
    fn settle(
        &mut self,
        ticket: &Waiting,
        outcome: Outcome,
        local: &[u8],
        deliver: &mut impl FnMut(Ticket, Body<'_>),
    ) {
        if ticket.from == LOCAL {
            deliver(ticket.ticket(), body_of(&outcome, local));
        } else {
            self.outgoing[ticket.from as usize].replies.push(Reply {
                ticket: ticket.ticket(),
                outcome,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use shardcoredb_replication::commit::class::{COMMANDS, Class, classify};
    use shardcoredb_replication::group::silent;
    use shardcoredb_replication::node::{NodeConfig, NodeView, ShardState};
    use shardcoredb_replication::shard::{Shard, ShardConfig};

    use super::super::tests::{Recording, hints, keys_of_shard};
    use super::*;
    use crate::collections::CollectionCommand;

    #[test]
    fn a_ticket_is_three_words() {
        assert_eq!(size_of::<Waiting>(), 24);
    }

    /// Every command the engine knows by name.
    const KNOWN: [Command; 24] = [
        Command::Get,
        Command::Set,
        Command::Setex,
        Command::Psetex,
        Command::Del,
        Command::Mget,
        Command::Mset,
        Command::Msetnx,
        Command::Exists,
        Command::Incr,
        Command::Decr,
        Command::Incrby,
        Command::Decrby,
        Command::Expire,
        Command::Pexpire,
        Command::Expireat,
        Command::Pexpireat,
        Command::Ttl,
        Command::Pttl,
        Command::Persist,
        Command::Ping,
        Command::Hello,
        Command::Introspect,
        Command::Client,
    ];

    /// Does not compile once a command is added that [`KNOWN`] lacks.
    fn is_known(command: Command) -> bool {
        match command {
            Command::Get
            | Command::Set
            | Command::Setex
            | Command::Psetex
            | Command::Del
            | Command::Mget
            | Command::Mset
            | Command::Msetnx
            | Command::Exists
            | Command::Incr
            | Command::Decr
            | Command::Incrby
            | Command::Decrby
            | Command::Expire
            | Command::Pexpire
            | Command::Expireat
            | Command::Pexpireat
            | Command::Ttl
            | Command::Pttl
            | Command::Persist
            | Command::Ping
            | Command::Hello
            | Command::Introspect
            | Command::Client => KNOWN.contains(&command),
            // Refused before it gets anywhere, so without a class.
            Command::Collection(_) => false,
        }
    }

    #[test]
    fn writes_and_reads_are_those_of_the_replication_crate() {
        // Whether some number of arguments makes it a command on a key.
        let keyed =
            |command: Command| (1..=8).any(|args| command.routing(args) != Routing::Anywhere);
        let mut listed = Vec::new();
        for &(name, class) in COMMANDS {
            let command = Command::parse(name.as_bytes());
            let server = ServerCommand::parse(name.as_bytes());
            listed.extend(command);
            match class {
                Class::Write => {
                    let command = command.unwrap_or_else(|| panic!("{name} is not known"));
                    assert!(!command.is_read() && keyed(command), "{name} is a write");
                }
                Class::Read => {
                    let command = command.unwrap_or_else(|| panic!("{name} is not known"));
                    assert!(command.is_read() && keyed(command), "{name} is a read");
                }
                Class::Local => {
                    let command = command.unwrap_or_else(|| panic!("{name} is not known"));
                    assert!(!command.is_read() && !keyed(command), "{name} has no key");
                }
                Class::Server => {
                    assert!(
                        command.is_none() && server.is_some(),
                        "{name} is the server's"
                    );
                }
            }
            // The two tables do not disagree about a name either way.
            assert_eq!(server.is_some(), class == Class::Server, "{name}");
        }
        for command in KNOWN {
            assert!(is_known(command));
            assert!(listed.contains(&command), "{command:?} has no class");
        }
        assert_eq!(listed.len(), KNOWN.len(), "a command is listed twice");
        for refused in CollectionCommand::ALL {
            assert_eq!(classify(refused.name().as_bytes()), None);
            assert!(!is_known(Command::Collection(refused)));
        }
    }

    #[test]
    fn the_part_of_a_shard_becomes_a_request_of_its_own() {
        let mut list = Vec::new();
        for bytes in [&b"k1"[..], b"", b"k\r\n3"] {
            KeyList::push(&mut list, bytes);
        }
        let mut request = Vec::new();
        part_as_request(&mut request, Multi::Del, 3, &list);
        assert_eq!(
            request,
            b"*4\r\n$3\r\nDEL\r\n$2\r\nk1\r\n$0\r\n\r\n$4\r\nk\r\n3\r\n"
        );

        KeyList::push(&mut list, b"v2");
        request.clear();
        part_as_request(&mut request, Multi::Mset, 2, &list);
        assert_eq!(
            request,
            b"*5\r\n$4\r\nMSET\r\n$2\r\nk1\r\n$0\r\n\r\n$4\r\nk\r\n3\r\n$2\r\nv2\r\n"
        );
    }

    #[test]
    fn the_reply_of_a_part_becomes_the_part_of_a_reply() {
        let ticket = Waiting::new(LOCAL, Ticket { conn: 1, slot: 2 });
        let reply = |shape, bytes: &[u8]| {
            let mut out = b"before".to_vec();
            out.extend_from_slice(bytes);
            let mut ticket = ticket;
            ticket.shape = shape;
            ticket.keys = 3;
            let outcome = written(&ticket, &mut out, 6);
            let rest = String::from_utf8(out.split_off(6)).unwrap();
            (format!("{outcome:?}"), rest)
        };
        let whole = reply(Shape::Whole, b":2\r\n");
        assert_eq!(whole, ("Bytes(6..10)".to_owned(), ":2\r\n".to_owned()));
        let count = reply(Shape::Count, b":2\r\n");
        assert_eq!(count.0, "Count { found: 2, keys: 3 }");
        assert_eq!(count.1, "");
        // A count that is not one: the part has failed.
        let failed = reply(Shape::Count, b"-ERR no\r\n");
        assert_eq!(failed.0, "Failed { error: 6..15, keys: 3 }");
        let stored = reply(Shape::Status, b"+OK\r\n");
        assert_eq!(
            stored,
            ("Status { error: 6..6, keys: 3 }".to_owned(), String::new())
        );
        let refused = reply(Shape::Status, b"-OOM full\r\n");
        assert_eq!(refused.0, "Status { error: 6..17, keys: 3 }");
        assert_eq!(refused.1, "-OOM full\r\n");
        assert_eq!(count_of(b":-1\r\n"), None);
        assert_eq!(count_of(b":12\r\n"), Some(12));
        assert_eq!(count_of(b"+OK\r\n"), None);
    }

    #[test]
    fn parked_reads_reuse_their_places_and_their_small_buffers() {
        let mut parked = Parked::default();
        let first = parked.park(b"GET a");
        let second = parked.park(&vec![b'x'; KEEP_PARKED + 1]);
        assert_eq!((parked.get(first), parked.len()), (&b"GET a"[..], 2));
        parked.release(first);
        parked.release(second);
        assert_eq!(parked.len(), 0);
        assert!(parked.reads[first as usize].capacity() >= 5);
        assert_eq!(parked.reads[second as usize].capacity(), 0);
        // The place released last is taken first.
        assert_eq!(parked.park(b"GET b"), second);
        assert_eq!(parked.park(b"GET c"), first);
        assert_eq!(parked.get(first), b"GET c");
        assert_eq!(parked.reads.len(), 2);
    }

    const NOW_MS: u64 = 1_700_000_000_000;
    /// How many entries the member hands out per end of an iteration.
    const APPLY_ENTRIES: usize = 1;

    /// The dispatcher of the only shard of a node that is alone in its
    /// group, and serves.
    fn serving() -> (Dispatcher<Recording>, NodeView) {
        let mut config = ShardConfig::new(NodeConfig::new(1, &[1], 1), 0);
        config.apply_entries = APPLY_ENTRIES;
        let (mut replica, start) = Shard::open(config, None, &[], &silent()).unwrap();
        replica.wal_synced(start.segment, start.end);
        let mut dispatcher = Dispatcher::new(0, 1, Recording::default());
        dispatcher.replicate(replica);
        let view = NodeView::new(1);
        let mut queue = ReplyQueue::new();
        for _ in 0..200 {
            if dispatcher.replica().unwrap().status() == ShardStatus::Serving {
                return (dispatcher, view);
            }
            dispatcher.replica_mut().unwrap().tick(&view);
            finish(&mut dispatcher, &mut queue);
        }
        panic!("the member does not come to lead");
    }

    /// Ends an iteration of `dispatcher`, whose only connection has the
    /// replies `queue`, and reports what it wants in its log as synced.
    /// Returns the number of steps.
    fn finish(dispatcher: &mut Dispatcher<Recording>, queue: &mut ReplyQueue) -> usize {
        let mut out = Output::new();
        dispatcher
            .finish_iteration(NOW_MS, &mut out, |ticket, body| {
                assert_eq!(ticket.conn, 7);
                queue.complete(ticket.slot, body);
            })
            .unwrap();
        let (segment, end) = (out.wal_segment, out.wal_end());
        dispatcher.replica_mut().unwrap().wal_synced(segment, end);
        out.steps.len()
    }

    fn send(dispatcher: &mut Dispatcher<Recording>, queue: &mut ReplyQueue, argv: &[&[u8]]) {
        let mut raw = Vec::new();
        encode::command(&mut raw, argv);
        let mut parser = Parser::new();
        let request = parser.parse(&raw).unwrap().request().unwrap();
        dispatcher.dispatch_replicated(7, queue, request, &raw);
    }

    #[test]
    fn steps_are_prefetched_in_chunks_before_they_run() {
        let (mut dispatcher, _view) = serving();
        let mut queue = ReplyQueue::new();
        let keys = keys_of_shard(0, 1, 2 * PREFETCH_BATCH + 3);
        dispatcher.store().take_hints();

        for key in &keys {
            send(&mut dispatcher, &mut queue, &[b"SET", key.as_bytes(), b"v"]);
        }
        // The entry is proposed, then committed: its writes come back
        // together, with the end of the entry behind them.
        assert_eq!(finish(&mut dispatcher, &mut queue), 0);
        assert!(dispatcher.store().take_hints().is_empty());
        assert_eq!(finish(&mut dispatcher, &mut queue), keys.len() + 1);
        let expected: Vec<String> = keys.chunks(PREFETCH_BATCH).flat_map(hints).collect();
        assert_eq!(dispatcher.store().take_hints(), expected);
        let replies = String::from_utf8(std::mem::take(queue.ready_mut())).unwrap();
        assert_eq!(replies, "+OK\r\n".repeat(keys.len()));

        // Reads, and one list of keys, which gets no hint; a lone step
        // gets none either.
        for key in &keys {
            send(&mut dispatcher, &mut queue, &[b"GET", key.as_bytes()]);
        }
        let mut steps = 0;
        while !queue.is_settled() {
            steps += finish(&mut dispatcher, &mut queue);
        }
        assert_eq!(steps, keys.len());
        assert_eq!(dispatcher.store().take_hints(), expected);
        send(&mut dispatcher, &mut queue, &[b"TTL", keys[0].as_bytes()]);
        while !queue.is_settled() {
            finish(&mut dispatcher, &mut queue);
        }
        assert!(dispatcher.store().take_hints().is_empty());
        assert_eq!(dispatcher.parked_reads(), 0);
    }

    #[test]
    fn every_write_of_a_chunk_runs_as_the_request_it_was() {
        let (mut dispatcher, _view) = serving();
        let mut queue = ReplyQueue::new();
        // More than two chunks of writes in one entry, each with a value
        // of its own and arguments of its own number.
        let keys = keys_of_shard(0, 1, 2 * PREFETCH_BATCH + 3);
        for (at, key) in keys.iter().enumerate() {
            let value = format!("value-{at}");
            if at % 3 == 0 {
                let argv: [&[u8]; 5] = [b"SET", key.as_bytes(), value.as_bytes(), b"EX", b"100"];
                send(&mut dispatcher, &mut queue, &argv);
            } else {
                send(
                    &mut dispatcher,
                    &mut queue,
                    &[b"SET", key.as_bytes(), value.as_bytes()],
                );
            }
        }
        send(&mut dispatcher, &mut queue, &[b"APPEND", b"k", b"v"]);
        while !queue.is_settled() {
            finish(&mut dispatcher, &mut queue);
        }
        let replies = String::from_utf8(std::mem::take(queue.ready_mut())).unwrap();
        let unknown = replies.strip_prefix(&"+OK\r\n".repeat(keys.len())).unwrap();
        assert!(unknown.starts_with("-ERR unknown command"), "{unknown}");

        for key in &keys {
            send(&mut dispatcher, &mut queue, &[b"GET", key.as_bytes()]);
            send(&mut dispatcher, &mut queue, &[b"TTL", key.as_bytes()]);
        }
        while !queue.is_settled() {
            finish(&mut dispatcher, &mut queue);
        }
        let replies = String::from_utf8(std::mem::take(queue.ready_mut())).unwrap();
        let expected: String = (0..keys.len())
            .map(|at| {
                let value = format!("value-{at}");
                let ttl = if at % 3 == 0 { 100 } else { -1 };
                format!("${}\r\n{value}\r\n:{ttl}\r\n", value.len())
            })
            .collect();
        assert_eq!(replies, expected);
    }

    #[test]
    fn what_is_committed_is_run_in_bounded_parts() {
        let (mut dispatcher, _view) = serving();
        let mut queue = ReplyQueue::new();
        let keys = keys_of_shard(0, 1, 5);
        // An entry per write, all committed while apply is held.
        dispatcher.replica_mut().unwrap().hold_apply();
        for key in &keys {
            send(&mut dispatcher, &mut queue, &[b"SET", key.as_bytes(), b"v"]);
            assert_eq!(finish(&mut dispatcher, &mut queue), 0);
        }
        assert_eq!(finish(&mut dispatcher, &mut queue), 0);
        assert!(queue.ready_mut().is_empty());

        // Released, they come an entry at a time, and the dispatcher says
        // that more is waiting until the last.
        dispatcher.replica_mut().unwrap().release_apply();
        let mut parts = 0;
        loop {
            let mut out = Output::new();
            dispatcher
                .finish_iteration(NOW_MS, &mut out, |ticket, body| {
                    queue.complete(ticket.slot, body);
                })
                .unwrap();
            assert!(out.entries.len() <= 1, "more than the bound at once");
            parts += 1;
            if !out.more {
                break;
            }
        }
        assert_eq!(parts, keys.len());
        let replies = String::from_utf8(std::mem::take(queue.ready_mut())).unwrap();
        assert_eq!(replies, "+OK\r\n".repeat(keys.len()));
        send(&mut dispatcher, &mut queue, &[b"GET", keys[4].as_bytes()]);
        while !queue.is_settled() {
            finish(&mut dispatcher, &mut queue);
        }
        assert_eq!(queue.ready_mut().as_slice(), b"$1\r\nv\r\n");
    }

    fn ready(queue: &mut ReplyQueue) -> String {
        String::from_utf8(std::mem::take(queue.ready_mut())).unwrap()
    }

    #[test]
    fn a_shard_that_is_not_served_is_answered_with_its_leader() {
        let reply = |leader, node| {
            let mut out = Vec::new();
            not_served(&mut out, leader, node);
            String::from_utf8(out).unwrap()
        };
        assert!(reply(2, 1).starts_with("-READONLY Node 2 leads the shard of the key;"));
        // No leader is known, or the last one known is this node, which
        // does not serve the shard now.
        assert!(reply(0, 1).starts_with("-TRYAGAIN "));
        assert!(reply(1, 1).starts_with("-TRYAGAIN "));
        let mut out = Vec::new();
        refusal_error(&mut out, Refusal::ReadOnly, 3, 1);
        assert!(out.starts_with(b"-READONLY Node 3 "));
        out.clear();
        refusal_error(&mut out, Refusal::ReadOnly, 0, 1);
        assert!(out.starts_with(b"-TRYAGAIN "));
    }

    #[test]
    fn a_node_says_what_it_is() {
        let (mut dispatcher, _view) = serving();
        let mut queue = ReplyQueue::new();
        // Before the node's status is known here: as a server that stands
        // alone.
        send(&mut dispatcher, &mut queue, &[b"HELLO"]);
        assert!(ready(&mut queue).starts_with("*14\r\n"));

        let node = Arc::new(NodeStatus::new(4, 3, 1));
        dispatcher.set_node(Arc::clone(&node));
        send(&mut dispatcher, &mut queue, &[b"HELLO"]);
        let hello = ready(&mut queue);
        assert!(hello.starts_with("*18\r\n"), "{hello}");
        assert!(hello.contains("$4\r\nrole\r\n$7\r\nreplica\r\n"), "{hello}");
        assert!(hello.ends_with("$7\r\nnode_id\r\n:4\r\n$14\r\nleader_node_id\r\n:0\r\n"));
        send(&mut dispatcher, &mut queue, &[b"HELLO", b"3"]);
        assert!(ready(&mut queue).starts_with("-NOPROTO "));

        let leads = ShardState {
            leader: 4,
            term: 2,
            led: true,
            serving: true,
        };
        node.view.publish(0, leads);
        send(&mut dispatcher, &mut queue, &[b"HELLO", b"2"]);
        let hello = ready(&mut queue);
        assert!(hello.contains("$4\r\nrole\r\n$6\r\nmaster\r\n"), "{hello}");
        assert!(
            hello.ends_with("$14\r\nleader_node_id\r\n:4\r\n"),
            "{hello}"
        );

        // The section by its name, alone or with others, and with all.
        send(&mut dispatcher, &mut queue, &[b"INFO", b"Replication"]);
        let info = ready(&mut queue);
        let text = info.split_once("\r\n").unwrap().1;
        assert!(
            text.starts_with("# Replication\r\nrole:master\r\nnode_id:4\r\n"),
            "{info}"
        );
        assert!(text.contains("\r\nshard_0:role=leader,serving=1,leader=4,term=2,"));
        send(
            &mut dispatcher,
            &mut queue,
            &[b"INFO", b"keyspace", b"replication"],
        );
        // A section with figures of the shard is a read of the shard.
        assert!(!queue.is_settled());
        while !queue.is_settled() {
            finish(&mut dispatcher, &mut queue);
        }
        let info = ready(&mut queue);
        assert!(info.contains("# Keyspace\r\n") && info.contains("# Replication\r\n"));
        assert!(!info.contains("# Server"), "{info}");
        send(&mut dispatcher, &mut queue, &[b"INFO"]);
        while !queue.is_settled() {
            finish(&mut dispatcher, &mut queue);
        }
        let info = ready(&mut queue);
        assert!(info.contains("# Server\r\n") && info.contains("# Replication\r\n"));
        send(&mut dispatcher, &mut queue, &[b"INFO", b"server"]);
        assert!(!ready(&mut queue).contains("# Replication"));
    }

    #[test]
    fn a_command_on_several_shards_is_refused_as_a_whole() {
        // Shard 0 of two, served here; what the other thread says of
        // shard 1 is in the node's status.
        let mut config = ShardConfig::new(NodeConfig::new(1, &[1], 2), 0);
        config.apply_entries = APPLY_ENTRIES;
        let (mut replica, start) = Shard::open(config, None, &[], &silent()).unwrap();
        replica.wal_synced(start.segment, start.end);
        let mut dispatcher = Dispatcher::new(0, 2, Recording::default());
        dispatcher.replicate(replica);
        let node = Arc::new(NodeStatus::new(1, 3, 2));
        dispatcher.set_node(Arc::clone(&node));
        let mut queue = ReplyQueue::new();
        for _ in 0..200 {
            if dispatcher.replica().unwrap().status() == ShardStatus::Serving {
                break;
            }
            dispatcher.replica_mut().unwrap().tick(&node.view);
            finish(&mut dispatcher, &mut queue);
        }
        assert_eq!(dispatcher.replica().unwrap().status(), ShardStatus::Serving);

        let here = keys_of_shard(0, 2, 2);
        let there = keys_of_shard(1, 2, 2);
        let mset: Vec<&[u8]> = vec![b"MSET", here[0].as_bytes(), b"1", there[0].as_bytes(), b"2"];
        let mget: Vec<&[u8]> = vec![b"MGET", there[0].as_bytes(), here[0].as_bytes()];
        let handed_over = |dispatcher: &mut Dispatcher<Recording>| {
            !dispatcher.outgoing_mut(1).is_empty() || dispatcher.replica().unwrap().queued() > 0
        };

        // Shard 1 has no leader known: nothing is handed to either shard.
        for command in [&mset, &mget] {
            send(&mut dispatcher, &mut queue, command);
            assert!(ready(&mut queue).starts_with("-TRYAGAIN "));
            assert!(queue.is_settled() && !handed_over(&mut dispatcher));
        }
        // Another node leads it.
        let mut state = ShardState {
            leader: 3,
            term: 1,
            led: false,
            serving: false,
        };
        node.view.publish(1, state);
        for command in [&mset, &mget] {
            send(&mut dispatcher, &mut queue, command);
            assert!(ready(&mut queue).starts_with("-READONLY Node 3 leads "));
            assert!(queue.is_settled() && !handed_over(&mut dispatcher));
        }
        // Keys of this shard alone do not depend on the other.
        send(
            &mut dispatcher,
            &mut queue,
            &[b"MSET", here[0].as_bytes(), b"1", here[1].as_bytes(), b"2"],
        );
        while !queue.is_settled() {
            finish(&mut dispatcher, &mut queue);
        }
        assert_eq!(ready(&mut queue), "+OK\r\n");
        // This node serves both: the command is split.
        state.leader = 1;
        state.led = true;
        state.serving = true;
        node.view.publish(1, state);
        send(&mut dispatcher, &mut queue, &mset);
        assert!(!queue.is_settled() && handed_over(&mut dispatcher));

        // Shard 1 stops serving between that look and its part, which its
        // thread refuses when this shard has stored its own: the reply
        // would say that nothing was done. There is none, and the
        // connection is to be closed.
        let slot = dispatcher.outgoing_mut(1).ops[0].ticket.slot;
        while dispatcher.replica().unwrap().queued() > 0 {
            finish(&mut dispatcher, &mut queue);
        }
        assert!(!queue.is_aborted());
        let error = b"-TRYAGAIN The shard of the key has no leader that serves it right now\r\n";
        queue.complete(slot, Body::Failed { error, keys: 1 });
        assert!(queue.is_aborted());
        assert_eq!(ready(&mut queue), "");
    }

    #[test]
    fn a_write_of_the_log_that_cannot_be_stored_stops_the_shard() {
        let (mut dispatcher, _view) = serving();
        let mut queue = ReplyQueue::new();
        send(&mut dispatcher, &mut queue, &[b"SET", b"k", b"v"]);
        assert_eq!(finish(&mut dispatcher, &mut queue), 0);
        // The entry is committed, and the store gets no memory for it.
        dispatcher.store_mut().exhausted = true;
        let mut out = Output::new();
        let stopped = dispatcher.finish_iteration(NOW_MS, &mut out, |ticket, body| {
            queue.complete(ticket.slot, body);
        });
        assert_eq!(stopped, Err(Stop::Memory));
        assert!(stopped.unwrap_err().to_string().contains("--max-memory"));
    }

    /// On every way in: from a client of this thread, for a key of any
    /// shard, and from another thread, which never sends one.
    #[test]
    fn commands_on_collections_do_not_reach_the_log_or_another_thread() {
        let config = ShardConfig::new(NodeConfig::new(1, &[1], 2), 0);
        let (mut replica, start) = Shard::open(config, None, &[], &silent()).unwrap();
        replica.wal_synced(start.segment, start.end);
        let mut dispatcher = Dispatcher::new(0, 2, Recording::default());
        dispatcher.replicate(replica);
        let view = NodeView::new(2);
        let mut queue = ReplyQueue::new();
        for _ in 0..200 {
            if dispatcher.replica().unwrap().status() == ShardStatus::Serving {
                break;
            }
            dispatcher.replica_mut().unwrap().tick(&view);
            finish(&mut dispatcher, &mut queue);
        }
        assert_eq!(dispatcher.replica().unwrap().status(), ShardStatus::Serving);

        for refused in CollectionCommand::ALL {
            let name = refused.name().to_ascii_uppercase();
            let expected = format!(
                "-ERR '{}' is not supported on a server started with --peers\r\n",
                refused.name()
            );
            for shard in 0..2 {
                let key = &keys_of_shard(shard, 2, 1)[0];
                // With a number of arguments that is right for it, or not.
                for count in 0..4 {
                    let mut argv: Vec<&[u8]> = vec![name.as_bytes(), key.as_bytes()];
                    argv.extend([&b"1"[..]; 4].iter().take(count));
                    send(&mut dispatcher, &mut queue, &argv);
                    assert_eq!(ready(&mut queue), expected);
                    assert!(queue.is_settled());

                    let mut raw = Vec::new();
                    encode::command(&mut raw, argv.iter().copied());
                    let ticket = Ticket { conn: 3, slot: 9 };
                    let mut batch = Batch::new();
                    batch.ops.push(Op {
                        ticket,
                        kind: OpKind::Command,
                        bytes: 0..raw.len(),
                    });
                    batch.data = raw;
                    dispatcher.receive(1, &mut batch, |_, _| panic!("no reply was sent"));
                    let back = std::mem::take(dispatcher.outgoing_mut(1));
                    assert!(back.ops.is_empty() && back.replies.len() == 1);
                    assert_eq!(back.replies[0].ticket, ticket);
                    let Outcome::Bytes(bytes) = &back.replies[0].outcome else {
                        panic!("not a reply: {:?}", back.replies[0].outcome);
                    };
                    assert_eq!(back.data[bytes.clone()], *expected.as_bytes());
                }
            }
        }
        assert_eq!(dispatcher.replica().unwrap().queued(), 0);
        assert_eq!(dispatcher.parked_reads(), 0);
        assert!(dispatcher.outgoing_mut(1).is_empty());
        assert_eq!(finish(&mut dispatcher, &mut queue), 0);
    }

    #[test]
    fn a_ticket_says_what_is_reserved_for_its_write() {
        let (mut dispatcher, _view) = serving();
        let state = dispatcher.replicated.as_deref_mut().unwrap();
        // Two writes within what is free, a third beyond it, and one that
        // needs nothing.
        assert_eq!(state.reserve(600, 1000), Some(600));
        assert_eq!(state.reserve(400, 1000), Some(400));
        assert_eq!(state.reserve(1, 1000), None);
        assert_eq!(state.reserve(0, 0), Some(0));
        assert_eq!((state.reserved, state.largest), (1000, 600));
        let ticket = Waiting::new(LOCAL, Ticket { conn: 7, slot: 0 });
        state.release(&ticket.reserving(600));
        assert_eq!((state.reserved, state.largest), (400, 600));
        assert_eq!(state.reserve(600, 1000), Some(600));
        state.release(&ticket.reserving(600));
        state.release(&ticket.reserving(400));
        assert_eq!((state.reserved, state.largest), (0, 0));
    }

    #[test]
    fn a_replicated_dispatcher_has_no_hot_keys() {
        let config = ShardConfig::new(NodeConfig::new(1, &[1], 2), 1);
        let (replica, _) = Shard::open(config, None, &[], &silent()).unwrap();
        let mut dispatcher = Dispatcher::new(1, 2, Recording::default());
        assert!(dispatcher.hot.is_some() && !dispatcher.is_replicated());
        assert_eq!(dispatcher.parked_reads(), 0);
        dispatcher.replicate(replica);
        assert!(dispatcher.hot.is_none() && dispatcher.is_replicated());
    }
}
