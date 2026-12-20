//! Routing requests to the shard that owns their key.
//!
//! The keyspace is split into as many shards as there are threads:
//! `shard = xxh3(key) % threads` (see [`shard_of`]), and shard `i` is only
//! ever touched by thread `i`. A [`Dispatcher`] is the part of one thread that owns its shard
//! and decides, for every request, where it is executed:
//!
//! - A request without a key, or whose key belongs to this thread's shard, is
//!   executed at once.
//! - A request whose key belongs to another shard is appended to the
//!   [`Batch`] bound for that thread, and a slot is reserved for its reply in
//!   the connection's [`ReplyQueue`]. The owning thread executes it and sends
//!   the reply back in a batch of its own.
//! - `MGET`, multi-key `DEL` and multi-key `EXISTS` are split per key. Keys
//!   of this shard are handled at once, the others travel as single-key
//!   operations, and the connection's reply slot gathers the parts.
//!
//! # Batches
//!
//! Each thread keeps one open [`Batch`] per other thread. Everything bound
//! for that thread during one event-loop iteration (operations to execute,
//! and replies to operations it sent earlier) is appended to the batch, and
//! the batch is handed over as a whole at the end of the iteration. If the
//! transport is full, the batch stays open and keeps growing.
//!
//! Operations carry their arguments as bytes copied into the batch, because
//! the buffer a request was received in is reused as soon as the request has
//! been dispatched. A whole command is carried as the request bytes exactly
//! as the client sent them and parsed again by the executing thread.
//!
//! # Ordering
//!
//! Operations from one thread to another are executed in the order they were
//! dispatched: batches are handed over in order and executed front to back.
//! All operations on one key go to the same shard, so the commands a
//! connection sends for one key take effect in the order it sent them, and
//! each connection gets its replies in request order (see [`ReplyQueue`]).
//!
//! There is no ordering between shards, so **a multi-key command is not
//! atomic across shards**: each shard handles its keys when the operation
//! reaches it, each at its own time. Other connections can observe an
//! `MGET`, `DEL` or `EXISTS` half done (some keys deleted and others not
//! yet, or values read at different moments), and a key that expires while
//! the command is under way may count for one shard's part and not for
//! another's. Within one shard the keys of a command are handled together.
//!
//! This module does no I/O and knows nothing about threads or rings: a batch
//! is plain data, and the caller moves it. That keeps the routing testable on
//! any host, with any interleaving.

use std::ops::Range;

use overkilldb_resp::{Parsed, Parser, Request, encode};
use overkilldb_storage::{ShardStore, Sweep};
use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::command::{self, Command, Engine, Routing};
use crate::replies::{Body, ReplyQueue};

/// Seed of the hash that assigns keys to shards.
///
/// The storage engine indexes the keys of a shard by their unseeded xxh3
/// hash. If shards were chosen by that same hash, all keys of a shard would
/// agree in some of its bits (with a power-of-two number of shards, the low
/// ones) and the index would have that much less to tell keys apart with. A
/// seed makes the two hashes independent.
const SHARD_SEED: u64 = 0x6f76_6572_6b69_6c6c;

/// The shard that owns `key` when there are `shards` shards:
/// `xxh3(key) % shards`.
pub fn shard_of(key: &[u8], shards: usize) -> usize {
    if shards <= 1 {
        return 0;
    }
    (xxh3_64_with_seed(key, SHARD_SEED) % shards as u64) as usize
}

/// Where the result of a remote operation goes: a part of a reply slot of a
/// connection of the thread that sent the operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ticket {
    /// The connection, as numbered by the thread that owns it.
    pub conn: u32,
    /// Part of the slot; always 0 except for multi-key commands.
    pub part: u32,
    /// Slot number in the connection's [`ReplyQueue`].
    pub slot: u64,
}

#[derive(Debug, Clone, Copy)]
enum OpKind {
    /// A complete command, as the request bytes received from the client.
    /// The result is its encoded reply.
    Command,
    /// One key of an `MGET`. The result is the encoded element.
    MgetKey,
    /// One key of a `DEL`. The result says whether the key existed.
    DelKey,
    /// One key of an `EXISTS`. The result says whether the key exists.
    ExistsKey,
}

#[derive(Debug)]
struct Op {
    ticket: Ticket,
    kind: OpKind,
    /// The command or the key, in the batch's `data`.
    bytes: Range<usize>,
}

#[derive(Debug)]
enum Outcome {
    /// Encoded reply bytes, in the batch's `data`.
    Bytes(Range<usize>),
    /// Whether the key counts towards the reply of a `DEL` or `EXISTS`.
    Counted(bool),
}

#[derive(Debug)]
struct Reply {
    ticket: Ticket,
    outcome: Outcome,
}

/// What one thread hands to another in one go: operations to execute and
/// results of operations the other thread sent earlier.
#[derive(Debug, Default)]
pub struct Batch {
    /// Arguments of `ops` and reply bytes of `replies`.
    data: Vec<u8>,
    ops: Vec<Op>,
    replies: Vec<Reply>,
}

impl Batch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty() && self.replies.is_empty()
    }

    /// Number of operations and results in the batch.
    pub fn len(&self) -> usize {
        self.ops.len() + self.replies.len()
    }

    /// Bytes of heap memory the batch holds on to, used or not.
    pub fn allocated_bytes(&self) -> usize {
        self.data.capacity()
            + self.ops.capacity() * size_of::<Op>()
            + self.replies.capacity() * size_of::<Reply>()
    }

    /// Empties the batch, keeping its memory for reuse.
    pub fn clear(&mut self) {
        self.data.clear();
        self.ops.clear();
        self.replies.clear();
    }

    fn push_op(&mut self, kind: OpKind, ticket: Ticket, bytes: &[u8]) {
        let start = self.data.len();
        self.data.extend_from_slice(bytes);
        self.ops.push(Op {
            ticket,
            kind,
            bytes: start..self.data.len(),
        });
    }
}

/// One thread's shard, and the routing of that thread's requests.
#[derive(Debug)]
pub struct Dispatcher<S> {
    id: usize,
    shards: usize,
    engine: Engine<S>,
    /// Parses commands received from other threads.
    parser: Parser,
    /// The open batch for each thread (the entry for this thread stays
    /// empty).
    outgoing: Vec<Batch>,
    /// Operations sent to other threads whose results have not come back.
    awaiting: usize,
    /// Scratch space for one `MGET` element.
    element: Vec<u8>,
}

impl<S: ShardStore> Dispatcher<S> {
    /// The dispatcher of thread `id` out of `shards`, owning `store` as
    /// shard `id`.
    ///
    /// # Panics
    ///
    /// If `id` is not below `shards`.
    pub fn new(id: usize, shards: usize, store: S) -> Self {
        assert!(id < shards, "thread {id} out of {shards}");
        Self {
            id,
            shards,
            engine: Engine::new(store),
            parser: Parser::new(),
            outgoing: (0..shards).map(|_| Batch::new()).collect(),
            awaiting: 0,
            element: Vec::new(),
        }
    }

    pub fn id(&self) -> usize {
        self.id
    }

    pub fn shards(&self) -> usize {
        self.shards
    }

    /// Sets the current time; see [`Engine::set_now_ms`].
    pub fn set_now_ms(&mut self, now_ms: u64) {
        self.engine.set_now_ms(now_ms);
    }

    pub fn store(&self) -> &S {
        self.engine.store()
    }

    /// One step of the expiry sweep of this thread's shard; see
    /// [`Engine::sweep`].
    pub fn sweep(&mut self, budget: usize) -> Sweep {
        self.engine.sweep(budget)
    }

    /// Number of operations sent to other threads and not yet answered.
    pub fn awaiting(&self) -> usize {
        self.awaiting
    }

    /// The open batch bound for thread `to`. The caller hands it over by
    /// swapping in an empty one.
    pub fn outgoing_mut(&mut self, to: usize) -> &mut Batch {
        &mut self.outgoing[to]
    }

    /// Handles one request of connection `conn`, whose replies are ordered by
    /// `queue`. `raw` is the request as received.
    ///
    /// The reply is either appended to the queue right away or announced to
    /// it as outstanding; in that case the operation is in an outgoing batch
    /// and its result must be passed to the queue when it comes back (see
    /// [`receive`](Self::receive)).
    pub fn dispatch(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        request: Request<'_, '_>,
        raw: &[u8],
    ) {
        let Some(name) = request.name() else {
            return;
        };
        let routing = match Command::parse(name) {
            Some(command) => command.routing(request.len()),
            None if name.eq_ignore_ascii_case(b"DEBUG") => {
                return self.debug(queue.local(), request);
            }
            None => Routing::Anywhere,
        };
        match routing {
            // Includes arity errors and unknown commands.
            Routing::Anywhere => self.engine.execute(request, queue.local()),
            Routing::Key => {
                let shard = shard_of(request.get(1).unwrap_or_default(), self.shards);
                if shard == self.id {
                    self.engine.execute(request, queue.local());
                } else {
                    let ticket = Ticket {
                        conn,
                        part: 0,
                        slot: queue.pending(),
                    };
                    self.send(shard, OpKind::Command, ticket, raw);
                }
            }
            Routing::EachKey => self.each_key(conn, queue, request),
        }
    }

    fn send(&mut self, shard: usize, kind: OpKind, ticket: Ticket, bytes: &[u8]) {
        self.outgoing[shard].push_op(kind, ticket, bytes);
        self.awaiting += 1;
    }

    /// `MGET`, `DEL` or `EXISTS` with several keys: every key is handled by
    /// the shard that owns it and the reply is put together from the parts.
    ///
    /// The command is **not atomic across shards**: each shard handles its
    /// keys at its own time, in between whatever else it is doing. Other
    /// connections can see some keys of a `DEL` gone and others still there,
    /// and an `MGET` or `EXISTS` can combine states of different moments.
    /// When all keys belong to this thread's shard the command is executed
    /// in one go.
    fn each_key(&mut self, conn: u32, queue: &mut ReplyQueue, request: Request<'_, '_>) {
        let all_local = self.shards == 1
            || request
                .args()
                .skip(1)
                .all(|key| shard_of(key, self.shards) == self.id);
        if all_local {
            return self.engine.execute(request, queue.local());
        }
        let keys = request.len() - 1;
        let name = request.name().unwrap_or_default();
        let (kind, slot) = if name.eq_ignore_ascii_case(b"MGET") {
            (OpKind::MgetKey, queue.mget(keys))
        } else if name.eq_ignore_ascii_case(b"DEL") {
            (OpKind::DelKey, queue.count(keys))
        } else {
            (OpKind::ExistsKey, queue.count(keys))
        };
        for (part, key) in request.args().skip(1).enumerate() {
            let part = part as u32;
            let shard = shard_of(key, self.shards);
            if shard != self.id {
                self.send(shard, kind, Ticket { conn, part, slot }, key);
                continue;
            }
            let body = match kind {
                OpKind::MgetKey => {
                    self.element.clear();
                    self.engine.mget_element(key, &mut self.element);
                    Body::Bytes(&self.element)
                }
                OpKind::DelKey => Body::Counted(self.engine.del_key(key)),
                _ => Body::Counted(self.engine.exists_key(key)),
            };
            queue.complete(slot, part, body);
        }
    }

    /// `DEBUG CORE`: the number of the thread serving this connection.
    /// `DEBUG SHARD key`: the number of the shard (and thread) that owns
    /// `key`. Tools use the two to choose keys that are, or are not, local to
    /// a connection.
    /// `DEBUG KEYS`: the number of keys stored in the shard of the thread
    /// serving this connection, including expired keys that have not been
    /// removed yet. Tests use it to watch the expiry sweep.
    fn debug(&self, out: &mut Vec<u8>, request: Request<'_, '_>) {
        match (request.get(1), request.len()) {
            (None, _) => command::wrong_arity(out, "debug"),
            (Some(sub), 2) if sub.eq_ignore_ascii_case(b"CORE") => {
                encode::integer(out, self.id as i64);
            }
            (Some(sub), 2) if sub.eq_ignore_ascii_case(b"KEYS") => {
                encode::integer(out, self.engine.store().len() as i64);
            }
            (Some(sub), 3) if sub.eq_ignore_ascii_case(b"SHARD") => {
                let key = request.get(2).unwrap_or_default();
                encode::integer(out, shard_of(key, self.shards) as i64);
            }
            (Some(sub), _) => command::unknown_subcommand(out, "DEBUG", sub),
        }
    }

    /// Handles a batch received from thread `from`, then empties it.
    ///
    /// Each result in the batch is passed to `deliver`, which must give it to
    /// the [`ReplyQueue`] of the connection named by the ticket
    /// ([`ReplyQueue::complete`]). Each operation in the batch is executed on
    /// this thread's shard, and its result is appended to the batch bound for
    /// `from`.
    pub fn receive(
        &mut self,
        from: usize,
        batch: &mut Batch,
        mut deliver: impl FnMut(Ticket, Body<'_>),
    ) {
        for reply in &batch.replies {
            let body = match &reply.outcome {
                Outcome::Bytes(bytes) => Body::Bytes(&batch.data[bytes.clone()]),
                Outcome::Counted(counted) => Body::Counted(*counted),
            };
            deliver(reply.ticket, body);
        }
        self.awaiting = self.awaiting.saturating_sub(batch.replies.len());

        let back = &mut self.outgoing[from];
        for op in &batch.ops {
            let bytes = &batch.data[op.bytes.clone()];
            let start = back.data.len();
            let outcome = match op.kind {
                OpKind::Command => {
                    match self.parser.parse(bytes) {
                        Ok(Parsed::Request(request)) => {
                            self.engine.execute(request, &mut back.data);
                        }
                        // The sending thread parsed these very bytes.
                        _ => encode::error(&mut back.data, "ERR internal error: bad request"),
                    }
                    Outcome::Bytes(start..back.data.len())
                }
                OpKind::MgetKey => {
                    self.engine.mget_element(bytes, &mut back.data);
                    Outcome::Bytes(start..back.data.len())
                }
                OpKind::DelKey => Outcome::Counted(self.engine.del_key(bytes)),
                OpKind::ExistsKey => Outcome::Counted(self.engine.exists_key(bytes)),
            };
            back.replies.push(Reply {
                ticket: op.ticket,
                outcome,
            });
        }
        batch.clear();
    }
}

#[cfg(test)]
mod tests {
    use overkilldb_storage::HashMapStore;

    use super::*;

    /// Two keys per shard for `shards` shards: `keys[shard]`.
    fn keys_by_shard(shards: usize) -> Vec<[String; 2]> {
        let mut found: Vec<Vec<String>> = vec![Vec::new(); shards];
        for i in 0.. {
            let key = format!("key:{i}");
            let shard = shard_of(key.as_bytes(), shards);
            if found[shard].len() < 2 {
                found[shard].push(key);
            }
            if found.iter().all(|keys| keys.len() == 2) {
                break;
            }
        }
        found
            .into_iter()
            .map(|keys| <[String; 2]>::try_from(keys).unwrap())
            .collect()
    }

    fn dispatch(dispatcher: &mut Dispatcher<HashMapStore>, queue: &mut ReplyQueue, argv: &[&[u8]]) {
        let mut raw = Vec::new();
        encode::command(&mut raw, argv);
        let mut parser = Parser::new();
        let Parsed::Request(request) = parser.parse(&raw).unwrap() else {
            panic!("incomplete request");
        };
        dispatcher.dispatch(7, queue, request, &raw);
    }

    /// Moves the open batch from `from` to `to` and lets `to` handle it,
    /// delivering results to `queue` (the only connection in these tests).
    fn hand_over(
        from: &mut Dispatcher<HashMapStore>,
        to: &mut Dispatcher<HashMapStore>,
        queue: &mut ReplyQueue,
    ) {
        let mut batch = std::mem::take(from.outgoing_mut(to.id()));
        to.receive(from.id(), &mut batch, |ticket, body| {
            assert_eq!(ticket.conn, 7);
            queue.complete(ticket.slot, ticket.part, body);
        });
        assert!(batch.is_empty());
    }

    fn ready(queue: &mut ReplyQueue) -> String {
        String::from_utf8(std::mem::take(queue.ready_mut())).unwrap()
    }

    #[test]
    fn shards_are_stable_and_in_range() {
        assert_eq!(shard_of(b"anything", 1), 0);
        assert_eq!(shard_of(b"anything", 0), 0);
        for shards in [2, 3, 7, 64] {
            let mut used = vec![false; shards];
            for i in 0..2000 {
                let key = format!("k{i}");
                let shard = shard_of(key.as_bytes(), shards);
                assert_eq!(shard, shard_of(key.as_bytes(), shards));
                used[shard] = true;
            }
            assert!(used.iter().all(|&used| used), "{shards} shards");
        }
        // The assignment must never change: it decides where existing keys
        // are looked for.
        let pinned: Vec<usize> = [&b""[..], b"a", b"key:1", b"user:1000:session"]
            .iter()
            .flat_map(|key| [2, 3, 8, 13].map(|shards| shard_of(key, shards)))
            .collect();
        assert_eq!(pinned, [1, 2, 3, 12, 0, 1, 4, 4, 0, 2, 2, 4, 1, 2, 5, 0]);
    }

    #[test]
    fn local_keys_are_answered_at_once() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let key = keys[0][0].as_bytes();
        dispatch(&mut d0, &mut queue, &[b"SET", key, b"v"]);
        dispatch(&mut d0, &mut queue, &[b"GET", key]);
        dispatch(&mut d0, &mut queue, &[b"PING"]);
        assert!(queue.is_settled());
        assert_eq!(d0.awaiting(), 0);
        assert!(d0.outgoing_mut(1).is_empty());
        assert_eq!(ready(&mut queue), "+OK\r\n$1\r\nv\r\n+PONG\r\n");
    }

    #[test]
    fn remote_keys_take_a_round_trip_and_replies_stay_in_order() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut d1 = Dispatcher::new(1, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let remote = keys[1][0].as_bytes();
        let local = keys[0][0].as_bytes();

        dispatch(&mut d0, &mut queue, &[b"SET", remote, b"far"]);
        dispatch(&mut d0, &mut queue, &[b"SET", local, b"near"]);
        dispatch(&mut d0, &mut queue, &[b"GET", remote]);
        dispatch(&mut d0, &mut queue, &[b"GET", local]);
        dispatch(&mut d0, &mut queue, &[b"DEL", remote]);
        assert_eq!(ready(&mut queue), "");
        assert_eq!(d0.awaiting(), 3);
        assert_eq!(d0.outgoing_mut(1).len(), 3);

        hand_over(&mut d0, &mut d1, &mut queue);
        // Executed on the other shard; nothing has come back yet.
        assert_eq!(ready(&mut queue), "");
        assert_eq!((d0.store().len(), d1.store().len()), (1, 0));

        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(
            ready(&mut queue),
            "+OK\r\n+OK\r\n$3\r\nfar\r\n$4\r\nnear\r\n:1\r\n"
        );
        assert!(queue.is_settled());
        assert_eq!(d0.awaiting(), 0);
    }

    #[test]
    fn mget_and_del_are_split_per_key_and_gathered() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3)
            .map(|id| Dispatcher::new(id, 3, HashMapStore::new()))
            .collect();
        let mut queue = ReplyQueue::new();
        let [a, b, c] = [&keys[0][0], &keys[1][0], &keys[2][0]].map(|key| key.as_bytes());
        let missing = keys[2][1].as_bytes();

        let (d0, rest) = d.split_first_mut().unwrap();
        let (d1, rest) = rest.split_first_mut().unwrap();
        let d2 = &mut rest[0];

        for (key, value) in [(a, &b"1"[..]), (b, b"2"), (c, b"3")] {
            dispatch(d0, &mut queue, &[b"SET", key, value]);
        }
        dispatch(d0, &mut queue, &[b"MGET", c, a, missing, b, c]);
        dispatch(d0, &mut queue, &[b"DEL", b, missing, a, c, b]);
        dispatch(d0, &mut queue, &[b"MGET", a, b, c]);

        // The two other shards answer in the "wrong" order.
        hand_over(d0, d2, &mut queue);
        hand_over(d2, d0, &mut queue);
        assert_eq!(ready(&mut queue), "+OK\r\n");
        hand_over(d0, d1, &mut queue);
        hand_over(d1, d0, &mut queue);
        assert_eq!(
            ready(&mut queue),
            "+OK\r\n+OK\r\n\
             *5\r\n$1\r\n3\r\n$1\r\n1\r\n$-1\r\n$1\r\n2\r\n$1\r\n3\r\n\
             :3\r\n\
             *3\r\n$-1\r\n$-1\r\n$-1\r\n"
        );
        assert!(queue.is_settled());
        assert_eq!(d0.awaiting(), 0);
    }

    #[test]
    fn exists_is_split_per_key_and_counts_duplicates() {
        let keys = keys_by_shard(3);
        let mut d: Vec<_> = (0..3)
            .map(|id| Dispatcher::new(id, 3, HashMapStore::new()))
            .collect();
        let mut queue = ReplyQueue::new();
        let [a, b, c] = [&keys[0][0], &keys[1][0], &keys[2][0]].map(|key| key.as_bytes());
        let missing = keys[1][1].as_bytes();
        let (d0, rest) = d.split_first_mut().unwrap();
        let (d1, rest) = rest.split_first_mut().unwrap();
        let d2 = &mut rest[0];

        for key in [a, b, c] {
            dispatch(d0, &mut queue, &[b"SET", key, b"v"]);
        }
        dispatch(d0, &mut queue, &[b"EXISTS", a, b, missing, c, b, a, a]);
        dispatch(d0, &mut queue, &[b"exists", b]);
        dispatch(d0, &mut queue, &[b"EXISTS", missing, missing]);
        assert_eq!(d0.awaiting(), 2 + 4 + 1 + 2);
        for other in [d1, d2] {
            hand_over(d0, other, &mut queue);
            hand_over(other, d0, &mut queue);
        }
        assert_eq!(ready(&mut queue), "+OK\r\n+OK\r\n+OK\r\n:6\r\n:1\r\n:0\r\n");
        assert!(queue.is_settled());
        assert_eq!(d0.awaiting(), 0);
    }

    #[test]
    fn single_key_commands_are_executed_by_the_owning_shard() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut d1 = Dispatcher::new(1, 2, HashMapStore::new());
        d0.set_now_ms(1_000_000);
        d1.set_now_ms(1_000_000);
        let mut queue = ReplyQueue::new();
        let k = keys[1][0].as_bytes();
        let commands: [&[&[u8]]; 14] = [
            &[b"INCR", k],
            &[b"INCRBY", k, b"41"],
            &[b"DECR", k],
            &[b"DECRBY", k, b"1"],
            &[b"TTL", k],
            &[b"EXPIRE", k, b"100"],
            &[b"PTTL", k],
            &[b"PERSIST", k],
            &[b"SETEX", k, b"10", b"v"],
            &[b"TTL", k],
            &[b"PSETEX", k, b"10", b"w"],
            &[b"PEXPIREAT", k, b"2000000", b"GT"],
            &[b"EXISTS", k],
            &[b"MGET", k],
        ];
        for command in commands {
            dispatch(&mut d0, &mut queue, command);
        }
        assert_eq!(d0.awaiting(), commands.len());
        assert_eq!(d0.store().len(), 0);
        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(
            ready(&mut queue),
            ":1\r\n:42\r\n:41\r\n:40\r\n:-1\r\n:1\r\n:100000\r\n:1\r\n+OK\r\n:10\r\n\
             +OK\r\n:1\r\n:1\r\n*1\r\n$1\r\nw\r\n"
        );
        assert_eq!((d0.store().len(), d1.store().len()), (0, 1));
    }

    #[test]
    fn multi_key_commands_on_one_shard_need_no_round_trip() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let [a, b] = [&keys[0][0], &keys[0][1]].map(|key| key.as_bytes());
        dispatch(&mut d0, &mut queue, &[b"SET", a, b"1"]);
        dispatch(&mut d0, &mut queue, &[b"MGET", a, b]);
        dispatch(&mut d0, &mut queue, &[b"EXISTS", a, b, a]);
        dispatch(&mut d0, &mut queue, &[b"DEL", a, b]);
        assert_eq!(d0.awaiting(), 0);
        assert_eq!(
            ready(&mut queue),
            "+OK\r\n*2\r\n$1\r\n1\r\n$-1\r\n:2\r\n:1\r\n"
        );
    }

    #[test]
    fn malformed_commands_are_answered_locally() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        let remote = keys[1][0].as_bytes();
        dispatch(&mut d0, &mut queue, &[b"GET"]);
        dispatch(&mut d0, &mut queue, &[b"GET", remote, remote]);
        dispatch(&mut d0, &mut queue, &[b"SET", remote]);
        dispatch(&mut d0, &mut queue, &[b"DEL"]);
        dispatch(&mut d0, &mut queue, &[b"MGET"]);
        dispatch(&mut d0, &mut queue, &[b"NOPE", remote]);
        dispatch(&mut d0, &mut queue, &[]);
        dispatch(&mut d0, &mut queue, &[b"EXISTS"]);
        dispatch(&mut d0, &mut queue, &[b"INCR", remote, remote]);
        dispatch(&mut d0, &mut queue, &[b"INCRBY", remote]);
        dispatch(&mut d0, &mut queue, &[b"EXPIRE", remote]);
        dispatch(&mut d0, &mut queue, &[b"TTL"]);
        dispatch(&mut d0, &mut queue, &[b"SETEX", remote, b"1"]);
        assert_eq!(d0.awaiting(), 0);
        assert_eq!(ready(&mut queue).matches("-ERR").count(), 12);
    }

    #[test]
    fn an_invalid_option_is_reported_by_the_owning_shard() {
        let keys = keys_by_shard(2);
        let mut d0 = Dispatcher::new(0, 2, HashMapStore::new());
        let mut d1 = Dispatcher::new(1, 2, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        dispatch(
            &mut d0,
            &mut queue,
            &[b"SET", keys[1][0].as_bytes(), b"v", b"GET"],
        );
        hand_over(&mut d0, &mut d1, &mut queue);
        hand_over(&mut d1, &mut d0, &mut queue);
        assert_eq!(ready(&mut queue), "-ERR syntax error\r\n");
        assert!(d1.store().is_empty());
    }

    #[test]
    fn debug_reports_the_thread_and_the_shard_of_a_key() {
        let keys = keys_by_shard(4);
        let mut d2 = Dispatcher::new(2, 4, HashMapStore::new());
        let mut queue = ReplyQueue::new();
        dispatch(&mut d2, &mut queue, &[b"DEBUG", b"CORE"]);
        dispatch(
            &mut d2,
            &mut queue,
            &[b"debug", b"shard", keys[3][0].as_bytes()],
        );
        dispatch(
            &mut d2,
            &mut queue,
            &[b"DEBUG", b"SHARD", keys[0][1].as_bytes()],
        );
        dispatch(&mut d2, &mut queue, &[b"DEBUG", b"KEYS"]);
        dispatch(&mut d2, &mut queue, &[b"DEBUG", b"SLEEP", b"1"]);
        dispatch(&mut d2, &mut queue, &[b"DEBUG"]);
        assert_eq!(
            ready(&mut queue),
            ":2\r\n:3\r\n:0\r\n:0\r\n\
             -ERR unknown subcommand 'SLEEP'. Try DEBUG HELP.\r\n\
             -ERR wrong number of arguments for 'debug' command\r\n"
        );
    }

    #[test]
    fn a_batch_keeps_its_memory_when_cleared() {
        let mut batch = Batch::new();
        assert_eq!(batch.allocated_bytes(), 0);
        let ticket = Ticket {
            conn: 0,
            part: 0,
            slot: 0,
        };
        batch.push_op(OpKind::DelKey, ticket, b"some key");
        assert_eq!(batch.len(), 1);
        let allocated = batch.allocated_bytes();
        assert!(allocated >= 8 + size_of::<Op>());
        batch.clear();
        assert!(batch.is_empty());
        assert_eq!(batch.allocated_bytes(), allocated);
    }
}
