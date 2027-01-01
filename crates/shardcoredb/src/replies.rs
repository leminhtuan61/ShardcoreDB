//! Per-connection reply ordering.
//!
//! A client may pipeline requests, and the replies must go out in request
//! order. Requests for keys of this thread's shard are answered at once, but a
//! request for a key owned by another thread is answered later, when that
//! thread's result comes back, and results from different threads come back
//! in any order.
//!
//! A [`ReplyQueue`] therefore keeps a queue of numbered *slots*, one per
//! request whose reply is not known yet. A result is written into its slot
//! when it arrives, and only the completed prefix of the queue is moved to the
//! connection's output: a reply never overtakes an earlier one.
//!
//! ```text
//! request:   GET a     GET b     PING      GET c
//!            (remote)  (remote)  (local)   (remote)
//! slot:      7         8         9         10
//!
//! result for 8 arrives:    7 pending | 8 ready | 9 ready | 10 pending   -> nothing sent
//! result for 7 arrives:    10 pending                                   -> 7, 8, 9 sent
//! ```
//!
//! Two shortcuts keep the common cases cheap:
//!
//! - While no slot is open, replies are appended directly to the output
//!   buffer. A connection that only touches local keys never creates a slot.
//! - Consecutive replies that are known immediately share one slot (in the
//!   picture above, a second local request after `PING` would be appended to
//!   slot 9).
//!
//! - A reply that has to wait in its slot is written into a buffer that an
//!   earlier slot of the same connection has used, so replies that keep
//!   arriving out of order do not allocate.
//!
//! A multi-key command occupies a single slot that collects one part per
//! shard its keys belong to, and completes when the last part arrives. A
//! part carries the results of all keys of its shard: the elements of an
//! `MGET` (each tagged with the position of its key, see [`Elements`]), the
//! number of keys a `DEL` removed or an `EXISTS` found, or whether an `MSET`
//! stored its pairs. So does a command about the whole server (`DBSIZE`,
//! `INFO`), with one part per shard.
//!
//! A part can also say that its shard did not carry the command out
//! ([`Body::Failed`]). The first such part decides the reply: it is that
//! part's error, sent when the last part is in, and the parts that arrive
//! in between are only counted.
//!
//! # Transactions
//!
//! An `EXEC` occupies one slot, and the replies of its commands are put
//! together in a [`ReplyQueue`] of their own in that slot
//! ([`ReplyQueue::transaction`]), by the same rules: a command in it opens a
//! slot there and gathers parts like one outside. What a shard sends back
//! for the commands it had is one result ([`Body::Share`]), a list of the
//! results of each ([`Results`]).
//!
//! # A result that closes the connection
//!
//! When it is not known whether a command was carried out, no reply is
//! true, and the connection has to be closed in its place
//! ([`Body::Abort`]). So it is for a write whose parts go through the logs
//! of several shards ([`ReplyQueue::count_logged`],
//! [`ReplyQueue::status_logged`]) when one part was carried out and another
//! was not: the error of the part that failed says that nothing was done,
//! which is true of its shard only. Such a command is answered with the
//! error if every part failed, and not at all otherwise. The slot of such a result stays in the queue for
//! good: the replies to the requests before it are released as usual, and
//! nothing after it ever is. [`ReplyQueue::is_aborted`] and
//! [`ReplyQueue::is_cut_off`] tell the connection when to stop taking
//! requests and when the last reply it will send has been released.
//!
//! # How much output is pending
//!
//! The queue knows how many bytes of replies it holds
//! ([`ReplyQueue::buffered`]) and how many results it is still waiting for
//! ([`ReplyQueue::outstanding`]), and from the two it estimates how much
//! output the requests seen so far will come to
//! ([`ReplyQueue::pending_output`]). [`OutputLimits`] turns those figures
//! into the decisions of a connection: stop taking requests, take them
//! again, or give up on a client that does not read. A connection that is
//! given up abandons its queue ([`ReplyQueue::abandon`]): the results still
//! on their way are dropped when they arrive.

use std::collections::VecDeque;
use std::ops::Range;

use shardcoredb_resp::encode;

use crate::info::{ShardStats, StatsReply};
use crate::transaction::{Queued, Watching, numbers_in};

/// The result of one remote operation, as delivered to a [`ReplyQueue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Body<'a> {
    /// Encoded reply bytes: a complete reply.
    Bytes(&'a [u8]),
    /// Elements of an `MGET` reply, with the positions of their keys; see
    /// [`Elements`].
    Elements(&'a [u8]),
    /// How many of `keys` keys of one shard count towards the reply of a
    /// multi-key `DEL` or `EXISTS`: were removed, or exist.
    Count { found: u32, keys: u32 },
    /// Whether one shard stored the `keys` pairs it had of an `MSET`:
    /// `error` is empty if it did, and the error reply if it did not.
    Status { error: &'a [u8], keys: u32 },
    /// The figures of one shard, for a `DBSIZE` or `INFO`.
    Stats(ShardStats),
    /// One shard did not carry out its part of a command that gathers its
    /// reply: `error` is the error reply, and `keys` is how many
    /// outstanding results the part stands for (the keys it had of a
    /// multi-key command, or 1 for the figures of a shard). The first such
    /// part of a command becomes its reply.
    Failed { error: &'a [u8], keys: u32 },
    /// It is not known whether the command, or one shard's part of it, was
    /// carried out, so there is no reply to give: the connection is to be
    /// closed once the replies to the requests before this one have been
    /// sent. `keys` is how many outstanding results it stands for, as for
    /// [`Failed`](Self::Failed); 1 for a command that does not gather.
    Abort { keys: u32 },
    /// Not a result: the command of the slot no longer occupies the bytes
    /// that were counted for it with [`ReplyQueue::charge`].
    Uncharge(usize),
    /// The elements that have arrived for the slot of an ordered `MGET`
    /// ([`ReplyQueue::mget_ordered`]) are void, and all of them will arrive
    /// once more.
    Restart,
    /// The elements of an ordered `MGET` have all arrived and are its
    /// reply.
    Decided,
    /// The results of the commands of a transaction that one shard carried
    /// out; see [`Results`].
    Share(&'a [u8]),
    /// A shard has entered keys the connection watches: the index and the
    /// number of each; see [`Watching`].
    Watched(&'a [u8]),
}

impl Body<'_> {
    /// How many outstanding results a part of a gathered reply stands for.
    /// For the parts that arrive after the reply has been decided.
    fn results(&self) -> usize {
        match *self {
            Body::Bytes(_) | Body::Stats(_) | Body::Decided => 1,
            Body::Uncharge(_) | Body::Restart => 0,
            Body::Elements(elements) => Elements::new(elements).count(),
            Body::Share(results) => Results::new(results).map(|(_, body)| body.results()).sum(),
            Body::Watched(numbers) => numbers_in(numbers).len(),
            Body::Count { keys, .. }
            | Body::Status { keys, .. }
            | Body::Failed { keys, .. }
            | Body::Abort { keys } => keys as usize,
        }
    }
}

/// What an error as the reply of a slot that gathers parts says about the
/// parts that were carried out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Whole {
    /// Nothing: the error is the reply whatever the other parts did.
    Any,
    /// That there are none, and none has arrived so far.
    Asked,
    /// The same, and a part that was carried out has arrived.
    Begun,
}

#[derive(Debug)]
enum Slot {
    /// The complete reply (or several consecutive ones).
    Ready(Vec<u8>),
    /// Waiting for the reply of a command executed by another thread.
    Pending,
    /// An `MGET` collecting the elements of its keys, shard by shard.
    Mget {
        /// Keys whose element has not arrived, and one more for an ordered
        /// `MGET` until it is decided.
        missing: usize,
        /// The elements received so far, in arrival order.
        data: Vec<u8>,
        /// Where the element of each key is in `data`.
        elements: Vec<Range<usize>>,
    },
    /// A multi-key `DEL` or `EXISTS` adding up the keys that each shard
    /// removed or found. `missing` counts keys, as for an `MGET`.
    Count {
        missing: usize,
        total: i64,
        whole: Whole,
    },
    /// An `MSET` waiting for every shard to store its pairs. `missing`
    /// counts keys; `error` is the first error reply a shard sent, if any.
    Status {
        missing: usize,
        error: Vec<u8>,
        whole: Whole,
    },
    /// A `DBSIZE` or `INFO` adding up the figures of every shard.
    Stats {
        missing: usize,
        /// Boxed, so that the figures do not set the size of every slot.
        total: Box<ShardStats>,
        reply: StatsReply,
    },
    /// An `EXEC` of `commands` commands. Their replies are put together in
    /// `inner`, a queue of its own. `missing` counts the results still to
    /// arrive, where the figures of one shard are one result however many
    /// commands in the transaction want them.
    Transaction {
        missing: usize,
        commands: usize,
        inner: Box<ReplyQueue>,
    },
    /// A slot that gathers parts, after a part that failed
    /// ([`Body::Failed`]): `error` is the reply, and `missing` counts the
    /// results still to arrive, which change nothing any more.
    /// `whole` is [`Whole::Asked`] if a part that was carried out would
    /// make the error untrue.
    Failed {
        missing: usize,
        error: Vec<u8>,
        whole: Whole,
    },
    /// A slot whose result was a [`Body::Abort`]. `missing` counts the
    /// results still to arrive. It is never completed, so that it keeps
    /// everything behind it in the queue.
    Aborted { missing: usize },
}

impl Slot {
    /// Results the slot is waiting for.
    fn missing(&self) -> usize {
        match self {
            Slot::Ready(_) => 0,
            Slot::Pending => 1,
            Slot::Mget { missing, .. }
            | Slot::Count { missing, .. }
            | Slot::Status { missing, .. }
            | Slot::Stats { missing, .. }
            | Slot::Transaction { missing, .. }
            | Slot::Failed { missing, .. }
            | Slot::Aborted { missing } => *missing,
        }
    }

    /// Bytes of parts the slot holds, as counted in [`ReplyQueue::held`].
    fn parts_len(&self) -> usize {
        match self {
            Slot::Mget { data, .. } => data.len(),
            Slot::Status { error, .. } | Slot::Failed { error, .. } => error.len(),
            Slot::Transaction { inner, .. } => inner.buffered(),
            Slot::Ready(_)
            | Slot::Pending
            | Slot::Count { .. }
            | Slot::Stats { .. }
            | Slot::Aborted { .. } => 0,
        }
    }
}

/// Elements of an `MGET` reply as they travel between threads: for each
/// key, the position of the key in the command (4 bytes, little-endian),
/// the length of the element (4 bytes, little-endian) and the element, an
/// encoded bulk string or null.
///
/// A shard adds no more values once those it has added are longer than the
/// hard limit of a connection ([`OutputLimits::hard`]), and the elements of
/// the keys that are left are empty. They are not a reply, and never become
/// one: the connection is closed when the values before them arrive.
///
/// Written with [`Elements::begin`] and [`Elements::end`], read by iterating.
#[derive(Debug, Clone)]
pub struct Elements<'a> {
    rest: &'a [u8],
}

impl<'a> Elements<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { rest: bytes }
    }

    /// Starts the element of the key at position `key`; the caller appends
    /// the element to `out` and then calls [`end`](Self::end) with the
    /// value returned here.
    pub fn begin(out: &mut Vec<u8>, key: u32) -> usize {
        out.extend_from_slice(&key.to_le_bytes());
        out.extend_from_slice(&[0; 4]);
        out.len()
    }

    /// Ends an element started with [`begin`](Self::begin) at `start`, and
    /// returns its length.
    pub fn end(out: &mut [u8], start: usize) -> usize {
        let len = u32::try_from(out.len() - start).expect("an element of 4 GiB or more");
        out[start - 4..start].copy_from_slice(&len.to_le_bytes());
        out.len() - start
    }

    /// The length of all elements together.
    pub fn bytes(self) -> usize {
        self.map(|(_, element)| element.len()).sum()
    }
}

impl<'a> Iterator for Elements<'a> {
    /// The position of the key and its element.
    type Item = (u32, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let (head, rest) = self.rest.split_first_chunk::<8>()?;
        let key = u32::from_le_bytes([head[0], head[1], head[2], head[3]]);
        let len = u32::from_le_bytes([head[4], head[5], head[6], head[7]]) as usize;
        debug_assert!(len <= rest.len(), "an element runs past its buffer");
        let (element, rest) = rest.split_at(len.min(rest.len()));
        self.rest = rest;
        Some((key, element))
    }
}

/// The results of the commands of a transaction that one shard carried out,
/// as they travel between threads: for each command the number of its slot
/// in the queue of the transaction (4 bytes), the kind of result (1 byte),
/// for how many keys it stands and how many of them count (4 bytes each),
/// the length of its bytes (4 bytes), and the bytes. Numbers are
/// little-endian.
///
/// Written with [`Results::begin`] and [`Results::end`], read by iterating.
#[derive(Debug, Clone)]
pub struct Results<'a> {
    rest: &'a [u8],
}

/// What [`Results::end`] says about the bytes appended since
/// [`Results::begin`]; see the variants of [`Body`] of the same names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultKind {
    Bytes,
    Elements,
    Count { found: u32, keys: u32 },
    Status { keys: u32 },
}

impl<'a> Results<'a> {
    const HEAD: usize = 17;

    /// In place of the slot of a command: the shard has compared watched
    /// keys, which is a result without a reply.
    pub const NO_SLOT: u32 = u32::MAX;

    pub fn new(bytes: &'a [u8]) -> Self {
        Self { rest: bytes }
    }

    /// Starts the result of the command whose slot is `slot`; the caller
    /// appends its bytes to `out` and then calls [`end`](Self::end) with the
    /// value returned here.
    pub fn begin(out: &mut Vec<u8>, slot: u32) -> usize {
        out.extend_from_slice(&slot.to_le_bytes());
        out.extend_from_slice(&[0; Self::HEAD - 4]);
        out.len()
    }

    /// Ends a result started with [`begin`](Self::begin) at `start`.
    pub fn end(out: &mut [u8], start: usize, kind: ResultKind) {
        let len = u32::try_from(out.len() - start).expect("a result of 4 GiB or more");
        let (kind, keys, found) = match kind {
            ResultKind::Bytes => (0, 1, 0),
            ResultKind::Elements => (1, 0, 0),
            ResultKind::Count { found, keys } => (2, keys, found),
            ResultKind::Status { keys } => (3, keys, 0),
        };
        let head = &mut out[start - Self::HEAD + 4..start];
        head[0] = kind;
        head[1..5].copy_from_slice(&u32::to_le_bytes(keys));
        head[5..9].copy_from_slice(&u32::to_le_bytes(found));
        head[9..13].copy_from_slice(&len.to_le_bytes());
    }
}

impl<'a> Iterator for Results<'a> {
    /// The slot of the command and its result.
    type Item = (u32, Body<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        let (head, rest) = self.rest.split_first_chunk::<{ Results::HEAD }>()?;
        let number =
            |at: usize| u32::from_le_bytes([head[at], head[at + 1], head[at + 2], head[at + 3]]);
        let (slot, keys, found, len) = (number(0), number(5), number(9), number(13) as usize);
        debug_assert!(len <= rest.len(), "a result runs past its buffer");
        let (bytes, rest) = rest.split_at(len.min(rest.len()));
        self.rest = rest;
        let body = match head[4] {
            0 => Body::Bytes(bytes),
            1 => Body::Elements(bytes),
            2 => Body::Count { found, keys },
            _ => Body::Status { error: bytes, keys },
        };
        Some((slot, body))
    }
}

/// Emptied slot buffers a queue keeps for reuse; see [`ReplyQueue::recycle`].
const MAX_SPARE_BUFFERS: usize = 16;
/// A slot buffer larger than this is freed instead of being kept for reuse.
const MAX_SPARE_CAPACITY: usize = 512;

/// The least a result still outstanding on another thread counts for in
/// [`ReplyQueue::pending_output`]: roughly what the operation and its result
/// occupy in the batches that carry them, whatever the size of the reply.
pub const MIN_RESULT_ESTIMATE: usize = 64;

/// The unit in which [`ReplyQueue::charge`] counts.
const CHARGE_UNIT: usize = 64;

fn charge_units(bytes: usize) -> u32 {
    u32::try_from(bytes.div_ceil(CHARGE_UNIT)).unwrap_or(u32::MAX)
}

/// Whether a [`ReplyQueue`] waits until no result is outstanding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Waits {
    No,
    Yes,
    /// Yes, and the request handled last is to be handled again.
    Again,
}

#[derive(Debug)]
pub struct ReplyQueue {
    /// Replies ready to be sent, in request order.
    ready: Vec<u8>,
    /// Number of the slot at the front of `slots`.
    first: u64,
    slots: VecDeque<Slot>,
    /// Bytes of replies and of parts of replies in `slots`. The last slot is
    /// left out if it is a `Ready` one: replies are still being appended to
    /// it from outside, so its length is added when the total is asked for.
    held: usize,
    /// Results that other threads still owe to the slots.
    outstanding: usize,
    /// What one outstanding result is expected to add to the output, in
    /// bytes; see [`pending_output`](Self::pending_output).
    estimate: usize,
    /// The estimate is still what the queue began with and falls by half
    /// with every result; see [`with_quick_estimate`](Self::with_quick_estimate).
    quick: bool,
    /// The replies are not wanted any more; see [`abandon`](Self::abandon).
    abandoned: bool,
    /// A result was a [`Body::Abort`]; see [`is_aborted`](Self::is_aborted).
    aborted: bool,
    /// The slot whose reply the ready replies are waiting for before they
    /// are sent; see [`hold_back`](Self::hold_back).
    wait_for: Option<u64>,
    /// What commands that wait elsewhere in the server occupy there, in
    /// units of [`CHARGE_UNIT`] bytes; see [`charge`](Self::charge). Small,
    /// so that it lies next to the flags and a connection is no larger
    /// for it.
    charged: u32,
    /// Whether more requests are taken before no result is outstanding;
    /// see [`wait_for_replies`](Self::wait_for_replies).
    waits: Waits,
    /// Emptied buffers of `Ready` slots. A reply that has to wait in a slot
    /// takes its buffer from here, so that a connection whose replies keep
    /// arriving out of order does not allocate one per reply.
    spare: Vec<Vec<u8>>,
    /// The commands the connection has sent since its `MULTI`, if it is in
    /// a transaction. Here because this is what the dispatcher keeps for a
    /// connection; it has nothing to do with the replies.
    queued: Option<Box<Queued>>,
    /// The keys the connection watches, if there are any. They stay here
    /// when the replies are given up: their shards have to be told.
    watching: Option<Box<Watching>>,
}

impl Default for ReplyQueue {
    fn default() -> Self {
        Self {
            ready: Vec::new(),
            first: 0,
            slots: VecDeque::new(),
            held: 0,
            outstanding: 0,
            estimate: MIN_RESULT_ESTIMATE,
            quick: false,
            abandoned: false,
            aborted: false,
            wait_for: None,
            charged: 0,
            waits: Waits::No,
            spare: Vec::new(),
            queued: None,
            watching: None,
        }
    }
}

impl ReplyQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// A queue that expects each result to be `estimate` bytes long until
    /// it has seen some.
    pub fn with_estimate(estimate: usize) -> Self {
        Self {
            estimate: estimate.max(MIN_RESULT_ESTIMATE),
            ..Self::default()
        }
    }

    /// [`with_estimate`](Self::with_estimate) for a connection of which
    /// nearly every result is outstanding for a while, as on a replicated
    /// shard, where a command on a key waits for the log. Until the queue
    /// has seen how long its results are, the estimate falls by half with
    /// every result in place of an eighth: from a megabyte it is down to
    /// the least there is after 14 results, and since the results a
    /// connection may wait for double with each, that is three or four
    /// turns of the log and not some seventy. It falls that fast until a
    /// result is as long as the estimate or the estimate has reached
    /// [`MIN_RESULT_ESTIMATE`], and by an eighth from then on.
    pub fn with_quick_estimate(estimate: usize) -> Self {
        Self {
            quick: true,
            ..Self::with_estimate(estimate)
        }
    }

    /// The replies that can be sent now. The caller takes bytes out of this
    /// buffer as it sends them.
    pub fn ready_mut(&mut self) -> &mut Vec<u8> {
        &mut self.ready
    }

    /// Whether the replies in the ready buffer should wait a little before
    /// they are sent, because the replies to requests received along with
    /// theirs are about to follow.
    ///
    /// The requests of one pipeline may go to several threads, and their
    /// results come back thread by thread, so the replies become ready in
    /// several steps. Sending after every step costs one system call per
    /// step, here and in the client, for replies the client asked for in
    /// one go. So the first time this is asked while replies are missing,
    /// the queue notes the last request it has seen so far, and answers
    /// `true` until the replies to everything up to that request are ready.
    /// Requests that arrive in the meantime do not prolong the wait: once
    /// it is over the answer is `false`, and the next call starts over.
    ///
    /// The caller decides how long it is willing to wait and ends a wait
    /// that takes too long with [`send_now`](Self::send_now).
    pub fn hold_back(&mut self) -> bool {
        if self.slots.is_empty() {
            self.wait_for = None;
            return false;
        }
        match self.wait_for {
            Some(last) if self.first > last => {
                self.wait_for = None;
                false
            }
            Some(_) => true,
            None => {
                self.wait_for = Some(self.first + (self.slots.len() - 1) as u64);
                true
            }
        }
    }

    /// Ends the wait [`hold_back`](Self::hold_back) asked for, if any: the
    /// caller sends the ready replies now.
    pub fn send_now(&mut self) {
        self.wait_for = None;
    }

    /// The transaction the connection has open: the commands it has sent
    /// since its `MULTI`.
    pub(crate) fn queued(&mut self) -> &mut Option<Box<Queued>> {
        &mut self.queued
    }

    /// The keys the connection watches.
    pub(crate) fn watching(&mut self) -> &mut Option<Box<Watching>> {
        &mut self.watching
    }

    /// `true` if no result is outstanding. Everything requested so far is
    /// then in the ready buffer (or has been taken from it), unless the
    /// queue is [cut off](Self::is_cut_off).
    pub fn is_settled(&self) -> bool {
        // A slot is open exactly while a result is outstanding for it or
        // for an earlier one, except for a slot that aborted, which stays.
        self.outstanding == 0
    }

    /// `true` once a result has said that the connection must be closed
    /// ([`Body::Abort`]). The replies to the requests before that one are
    /// still released as they complete; nothing after it is.
    pub fn is_aborted(&self) -> bool {
        self.aborted
    }

    /// `true` if the queue is [aborted](Self::is_aborted) and every reply
    /// to a request before the one that aborted has been released: no more
    /// will be.
    pub fn is_cut_off(&self) -> bool {
        matches!(self.slots.front(), Some(Slot::Aborted { .. }))
    }

    /// Number of results other threads still owe to this queue: one per
    /// command executed elsewhere, and one per key (or shard) that has not
    /// answered for a command that gathers its reply.
    pub fn outstanding(&self) -> usize {
        self.outstanding
    }

    /// Bytes of replies the queue holds: those ready to be sent and those
    /// waiting in slots for an earlier reply.
    pub fn buffered(&self) -> usize {
        self.ready.len() + self.held + self.tail_len()
    }

    /// Asks the caller to take no more requests of this connection until no
    /// result is outstanding ([`OutputLimits::is_over`] says so): for a
    /// command that looks at all shards at once, and so has no key that
    /// would keep it in order with the commands before and after it. With
    /// `again`, the request that is being handled has not been carried out
    /// and is to be handled once more then
    /// ([`take_again`](Self::take_again)).
    pub fn wait_for_replies(&mut self, again: bool) {
        self.waits = match (self.outstanding, again) {
            (0, _) => Waits::No,
            (_, false) => Waits::Yes,
            (_, true) => Waits::Again,
        };
    }

    /// `true` while [`wait_for_replies`](Self::wait_for_replies) holds back
    /// the requests of the connection.
    pub fn waits_for_replies(&self) -> bool {
        self.waits != Waits::No
    }

    /// `true`, once, if the request just handled is to be handled again.
    pub fn take_again(&mut self) -> bool {
        let again = self.waits == Waits::Again;
        if again {
            self.waits = Waits::Yes;
        }
        again
    }

    /// Counts `bytes` in [`pending_output`](Self::pending_output) until a
    /// [`Body::Uncharge`] of as many bytes is delivered: the memory a
    /// command occupies elsewhere in the server while it waits, which is
    /// the keys and values of a command that is ordered across shards. A
    /// connection is paused for it like for replies it does not read, but
    /// not given up: it is not part of [`buffered`](Self::buffered).
    pub fn charge(&mut self, bytes: usize) {
        self.charged = self.charged.saturating_add(charge_units(bytes));
    }

    /// The memory the replies to the requests seen so far are expected to
    /// take: [`buffered`](Self::buffered) plus an estimate for every result
    /// that is still outstanding.
    ///
    /// How long a result is only becomes known when it arrives, so the
    /// estimate follows what has arrived: it is the size of the largest
    /// recent result, a peak that falls by an eighth with every smaller
    /// result, and never less than [`MIN_RESULT_ESTIMATE`]. A connection
    /// that reads large values is thus charged for large values soon after
    /// the first ones have come back, and no longer once it has moved on to
    /// small ones.
    pub fn pending_output(&self) -> usize {
        self.buffered()
            .saturating_add((self.charged as usize).saturating_mul(CHARGE_UNIT))
            .saturating_add(self.outstanding.saturating_mul(self.estimate))
    }

    /// Gives up on the replies: frees the ones held and, from now on, drops
    /// results as they arrive. The slots stay open until their results are
    /// in, so [`is_settled`](Self::is_settled) still tells when the last one
    /// has come back. For a connection that is being closed.
    pub fn abandon(&mut self) {
        self.abandoned = true;
        self.ready = Vec::new();
        self.spare = Vec::new();
        self.queued = None;
        for slot in &mut self.slots {
            match slot {
                Slot::Ready(reply) => *reply = Vec::new(),
                Slot::Mget { data, .. } => *data = Vec::new(),
                Slot::Status { error, .. } | Slot::Failed { error, .. } => *error = Vec::new(),
                Slot::Transaction { inner, .. } => inner.abandon(),
                Slot::Pending | Slot::Count { .. } | Slot::Stats { .. } | Slot::Aborted { .. } => {}
            }
        }
        self.held = 0;
    }

    /// `true` once the replies have been given up
    /// ([`abandon`](Self::abandon)).
    pub fn is_abandoned(&self) -> bool {
        self.abandoned
    }

    /// Length of the last slot if replies are still being appended to it.
    fn tail_len(&self) -> usize {
        match self.slots.back() {
            Some(Slot::Ready(reply)) => reply.len(),
            _ => 0,
        }
    }

    /// The buffer to append a reply to when it is known immediately. The
    /// reply takes its place after every request seen so far.
    pub fn local(&mut self) -> &mut Vec<u8> {
        if self.slots.is_empty() {
            return &mut self.ready;
        }
        if !matches!(self.slots.back(), Some(Slot::Ready(_))) {
            let buffer = self.spare.pop().unwrap_or_default();
            self.slots.push_back(Slot::Ready(buffer));
        }
        match self.slots.back_mut() {
            Some(Slot::Ready(buf)) => buf,
            _ => unreachable!("a ready slot was just ensured"),
        }
    }

    /// Opens a slot for a command executed by another thread. Its reply is
    /// supplied with [`complete`](Self::complete), part 0.
    pub fn pending(&mut self) -> u64 {
        self.open(Slot::Pending, 1)
    }

    /// Opens a slot for an `MGET` of `keys` keys. Each part is a
    /// [`Body::Elements`] with the elements of the keys of one shard: an
    /// encoded bulk string or null for each, tagged with the position of
    /// its key in the command.
    ///
    /// Like the other slots that gather parts per shard, it counts as one
    /// outstanding result per key, not per part, both in
    /// [`outstanding`](Self::outstanding) and in the estimate of
    /// [`pending_output`](Self::pending_output): how many shards the keys
    /// are spread over does not change how much output a command makes.
    pub fn mget(&mut self, keys: usize) -> u64 {
        let slot = Slot::Mget {
            missing: keys,
            data: Vec::new(),
            elements: vec![0..0; keys],
        };
        self.open(slot, keys)
    }

    /// Opens a slot for an `MGET` that is ordered across shards. Its
    /// elements arrive before it is certain that they are the reply, so
    /// they can be taken back ([`Body::Restart`]), and the reply is made
    /// when the command is decided ([`Body::Decided`]), which counts as one
    /// more outstanding result. In between they are part of what the
    /// connection holds, like the elements of any `MGET`.
    pub fn mget_ordered(&mut self, keys: usize) -> u64 {
        let slot = Slot::Mget {
            missing: keys + 1,
            data: Vec::new(),
            elements: vec![0..0; keys],
        };
        self.open(slot, keys + 1)
    }

    /// See [`Body::Restart`].
    fn restart(&mut self, slot: u64) {
        let index = slot.checked_sub(self.first).map(|index| index as usize);
        let slot = index.and_then(|index| self.slots.get_mut(index));
        let Some(Slot::Mget {
            missing,
            data,
            elements,
        }) = slot
        else {
            debug_assert!(false, "no ordered MGET to start again");
            return;
        };
        let received = (elements.len() + 1).saturating_sub(*missing);
        *missing += received;
        self.outstanding += received;
        self.held -= data.len();
        data.clear();
        elements.fill(0..0);
    }

    /// Opens a slot for a `DEL` or `EXISTS` of `keys` keys. Each part is a
    /// [`Body::Count`] of the keys of one shard that count (were removed, or
    /// exist); the reply is their sum.
    pub fn count(&mut self, keys: usize) -> u64 {
        let slot = Slot::Count {
            missing: keys,
            total: 0,
            whole: Whole::Any,
        };
        self.open(slot, keys)
    }

    /// [`count`](Self::count) for a `DEL` whose parts go through the logs
    /// of their shards: an error reply says that no key was removed, so if
    /// one part fails and another was carried out the slot is aborted
    /// instead (see [`Body::Abort`]).
    pub fn count_logged(&mut self, keys: usize) -> u64 {
        let slot = Slot::Count {
            missing: keys,
            total: 0,
            whole: Whole::Asked,
        };
        self.open(slot, keys)
    }

    /// Opens a slot for an `MSET` of `keys` pairs. Each part is a
    /// [`Body::Status`] of the pairs of one shard. The reply is `+OK`, or
    /// the first error that arrived.
    pub fn status(&mut self, keys: usize) -> u64 {
        let slot = Slot::Status {
            missing: keys,
            error: Vec::new(),
            whole: Whole::Any,
        };
        self.open(slot, keys)
    }

    /// [`status`](Self::status) for an `MSET` whose parts go through the
    /// logs of their shards: an error reply says that no pair was stored,
    /// so if one part fails and another was carried out the slot is aborted
    /// instead (see [`Body::Abort`]).
    pub fn status_logged(&mut self, keys: usize) -> u64 {
        let slot = Slot::Status {
            missing: keys,
            error: Vec::new(),
            whole: Whole::Asked,
        };
        self.open(slot, keys)
    }

    /// Opens a slot for a reply made from the figures of `shards` shards.
    /// Each part is the [`ShardStats`] of one shard, in any order; `reply`
    /// turns their sum into the reply.
    pub fn stats(&mut self, shards: usize, reply: StatsReply) -> u64 {
        let slot = Slot::Stats {
            missing: shards,
            total: Box::default(),
            reply,
        };
        self.open(slot, shards)
    }

    /// Opens a slot for an `EXEC` of `commands` commands whose replies come
    /// together in `inner`, where every command has its slot already or its
    /// reply. It waits for `results` results: those `inner` waits for, but
    /// one for the figures of a shard however many of its slots want them.
    pub fn transaction(&mut self, commands: usize, results: usize, inner: ReplyQueue) -> u64 {
        debug_assert!(results > 0, "nothing to wait for");
        let held = inner.buffered();
        let slot = Slot::Transaction {
            missing: results,
            commands,
            inner: Box::new(inner),
        };
        let slot = self.open(slot, results);
        self.held += held;
        slot
    }

    /// The figures of one shard, for every slot that adds them up.
    fn complete_stats(&mut self, stats: ShardStats) {
        let first = self.first;
        let waiting: Vec<u64> = (first..)
            .zip(&self.slots)
            .filter(|(_, slot)| matches!(slot, Slot::Stats { .. }))
            .map(|(number, _)| number)
            .collect();
        for slot in waiting {
            self.complete(slot, Body::Stats(stats));
        }
    }

    /// Appends a slot that waits for `results` results.
    fn open(&mut self, slot: Slot, results: usize) -> u64 {
        // The slot that was last until now gets no more replies appended.
        self.held += self.tail_len();
        self.outstanding += results;
        self.slots.push_back(slot);
        self.first + (self.slots.len() - 1) as u64
    }

    /// By how much the result `body` for slot `slot` makes the replies
    /// longer, if it is a part of an `MGET` or of a transaction: those can
    /// be as long as a connection may hold, each of them, so they are not
    /// added up first and measured then. 0 for every other result.
    pub fn added_by(&self, slot: u64, body: &Body<'_>) -> usize {
        if !matches!(body, Body::Elements(_) | Body::Share(_)) {
            return 0;
        }
        let index = slot.checked_sub(self.first).map(|index| index as usize);
        match (index.and_then(|index| self.slots.get(index)), body) {
            (Some(Slot::Mget { .. }), Body::Elements(elements)) => Elements::new(elements).bytes(),
            (Some(Slot::Transaction { .. }), Body::Share(results)) => Results::new(results)
                .map(|(_, body)| match body {
                    Body::Bytes(reply) => reply.len(),
                    Body::Elements(elements) => Elements::new(elements).bytes(),
                    _ => 0,
                })
                .sum(),
            _ => 0,
        }
    }

    /// Supplies one result for slot `slot`: the reply of a command, or the
    /// part of one shard of a reply that gathers parts. When that completes
    /// the slot and every slot before it, their replies move to the ready
    /// buffer.
    ///
    /// A part that failed ([`Body::Failed`]) fits every slot that gathers
    /// parts, and a [`Body::Abort`] fits every slot. A result that does not
    /// match an open slot is ignored.
    pub fn complete(&mut self, slot: u64, body: Body<'_>) {
        if let Body::Uncharge(bytes) = body {
            self.charged = self.charged.saturating_sub(charge_units(bytes));
            return;
        }
        if let Body::Restart = body {
            return self.restart(slot);
        }
        let body = match body {
            Body::Watched(numbers) => {
                // They are gone if the connection has sent `UNWATCH` since.
                if let Some(watching) = &mut self.watching {
                    watching.learn(numbers);
                }
                Body::Status {
                    error: &[],
                    keys: numbers_in(numbers).len() as u32,
                }
            }
            body => body,
        };
        let index = slot
            .checked_sub(self.first)
            .and_then(|index| usize::try_from(index).ok());
        let Some(index) = index.filter(|&index| index < self.slots.len()) else {
            debug_assert!(false, "result for unknown slot {slot}");
            return;
        };
        let last = index + 1 == self.slots.len();
        // An abandoned queue only keeps count of what is missing.
        let keep = !self.abandoned;

        // The reply of the slot at the front goes straight to the ready
        // buffer; a later one has to wait in its slot.
        let mut parked = if index == 0 {
            Vec::new()
        } else {
            self.spare.pop().unwrap_or_default()
        };
        let out = if index == 0 {
            &mut self.ready
        } else {
            &mut parked
        };
        // A part that was carried out and a part that was not, of a command
        // whose error says that nothing was: no reply is true.
        let failed = match body {
            Body::Failed { .. } => Some(true),
            Body::Status { error, .. } => Some(!error.is_empty()),
            Body::Count { .. } => Some(false),
            _ => None,
        };
        let (begun, refused) = match &self.slots[index] {
            Slot::Count { whole, .. } => (*whole == Whole::Begun, false),
            Slot::Status { whole, error, .. } => (
                *whole == Whole::Begun,
                *whole == Whole::Asked && !error.is_empty(),
            ),
            Slot::Failed { whole, .. } => (false, *whole == Whole::Asked),
            _ => (false, false),
        };
        let body = match failed {
            Some(true) if begun => Body::Abort {
                keys: body.results() as u32,
            },
            Some(false) if refused => Body::Abort {
                keys: body.results() as u32,
            },
            _ => body,
        };
        // How many outstanding results this one stands for: one per key of
        // a part of a multi-key command, else one.
        let mut results = 1;
        let finished = match (&mut self.slots[index], body) {
            (Slot::Pending, Body::Bytes(reply)) => {
                if keep {
                    out.extend_from_slice(reply);
                }
                true
            }
            (
                Slot::Mget {
                    missing,
                    data,
                    elements,
                },
                Body::Elements(received),
            ) if *missing > 0 => {
                results = 0;
                for (key, element) in Elements::new(received) {
                    results += 1;
                    if !keep {
                        continue;
                    }
                    let Some(range) = elements.get_mut(key as usize) else {
                        debug_assert!(false, "element for key {key} of {}", elements.len());
                        continue;
                    };
                    let start = data.len();
                    data.extend_from_slice(element);
                    *range = start..data.len();
                    self.held += element.len();
                }
                debug_assert!(results <= *missing, "more elements than keys");
                *missing = missing.saturating_sub(results);
                if keep && *missing == 0 {
                    encode::array_header(out, elements.len());
                    for element in elements.iter() {
                        out.extend_from_slice(&data[element.clone()]);
                    }
                    // The parts are dropped with the slot, below.
                    self.held -= data.len();
                }
                *missing == 0
            }
            (
                Slot::Mget {
                    missing,
                    data,
                    elements,
                },
                Body::Decided,
            ) if *missing == 1 => {
                *missing = 0;
                if keep {
                    encode::array_header(out, elements.len());
                    for element in elements.iter() {
                        out.extend_from_slice(&data[element.clone()]);
                    }
                    self.held -= data.len();
                }
                true
            }
            (
                Slot::Count {
                    missing,
                    total,
                    whole,
                },
                Body::Count { found, keys },
            ) if *missing > 0 => {
                if *whole == Whole::Asked {
                    *whole = Whole::Begun;
                }
                *total += i64::from(found);
                results = keys as usize;
                debug_assert!(results <= *missing, "more keys counted than asked for");
                *missing = missing.saturating_sub(results);
                if *missing == 0 && keep {
                    encode::integer(out, *total);
                }
                *missing == 0
            }
            (
                Slot::Status {
                    missing,
                    error,
                    whole,
                },
                Body::Status {
                    error: failed,
                    keys,
                },
            ) if *missing > 0 => {
                if *whole == Whole::Asked && failed.is_empty() {
                    *whole = Whole::Begun;
                }
                results = keys as usize;
                debug_assert!(results <= *missing, "more pairs stored than asked for");
                *missing = missing.saturating_sub(results);
                if keep && error.is_empty() && !failed.is_empty() {
                    error.extend_from_slice(failed);
                    self.held += failed.len();
                }
                if *missing == 0 && keep {
                    if error.is_empty() {
                        encode::simple_string(out, "OK");
                    } else {
                        out.extend_from_slice(error);
                        self.held -= error.len();
                    }
                }
                *missing == 0
            }
            (
                Slot::Stats {
                    missing,
                    total,
                    reply,
                },
                Body::Stats(stats),
            ) if *missing > 0 => {
                total.add(&stats);
                *missing -= 1;
                if *missing == 0 && keep {
                    reply.render(total, out);
                }
                *missing == 0
            }
            (
                Slot::Transaction {
                    missing,
                    commands,
                    inner,
                },
                Body::Share(_) | Body::Stats(_),
            ) if *missing > 0 => {
                let before = inner.buffered();
                if let Body::Share(received) = body {
                    results = 0;
                    for (slot, body) in Results::new(received) {
                        results += body.results();
                        if slot != Results::NO_SLOT {
                            inner.complete(u64::from(slot), body);
                        }
                    }
                } else if let Body::Stats(stats) = body {
                    inner.complete_stats(stats);
                }
                self.held = self.held + inner.buffered() - before;
                debug_assert!(results <= *missing, "more results than commands");
                *missing = missing.saturating_sub(results);
                if *missing == 0 && keep {
                    debug_assert!(inner.is_settled(), "a command without a result");
                    encode::array_header(out, *commands);
                    self.held -= inner.buffered();
                    out.append(inner.ready_mut());
                }
                *missing == 0
            }
            // No reply is true any more. The slot stays where it is for
            // good, whatever else arrives for it, and holds back everything
            // behind it.
            (slot, Body::Abort { keys }) if slot.missing() > 0 => {
                let missing = slot.missing();
                results = keys as usize;
                debug_assert!(results <= missing, "more results aborted than asked for");
                self.held -= slot.parts_len();
                *slot = Slot::Aborted {
                    missing: missing.saturating_sub(results),
                };
                self.aborted = true;
                false
            }
            // The first part that failed: its error is the reply, unless a
            // shard of an `MSET` has sent an error before.
            (
                slot @ (Slot::Mget { .. }
                | Slot::Count { .. }
                | Slot::Status { .. }
                | Slot::Stats { .. }
                | Slot::Transaction { .. }),
                Body::Failed {
                    error: failed,
                    keys,
                },
            ) if slot.missing() > 0 => {
                let missing = slot.missing();
                results = keys as usize;
                debug_assert!(results <= missing, "more keys failed than asked for");
                let missing = missing.saturating_sub(results);
                // Not `Begun`: such a slot was aborted above.
                let whole = match slot {
                    Slot::Count { whole, .. } | Slot::Status { whole, .. } => *whole,
                    _ => Whole::Any,
                };
                let error = match slot {
                    Slot::Status { error, .. } if !error.is_empty() => std::mem::take(error),
                    _ => {
                        self.held -= slot.parts_len();
                        let mut error = Vec::new();
                        if keep {
                            error.extend_from_slice(failed);
                            self.held += failed.len();
                        }
                        error
                    }
                };
                if missing == 0 {
                    out.extend_from_slice(&error);
                    self.held -= error.len();
                }
                *slot = Slot::Failed {
                    missing,
                    error,
                    whole,
                };
                missing == 0
            }
            // The reply is decided: what else arrives is only counted.
            (
                Slot::Failed { missing, error, .. },
                body @ (Body::Elements(_)
                | Body::Count { .. }
                | Body::Status { .. }
                | Body::Stats(_)
                | Body::Share(_)
                | Body::Failed { .. }),
            ) if *missing > 0 => {
                results = body.results();
                debug_assert!(results <= *missing, "more results than asked for");
                *missing = missing.saturating_sub(results);
                if *missing == 0 {
                    out.extend_from_slice(error);
                    self.held -= error.len();
                }
                *missing == 0
            }
            (
                Slot::Aborted { missing },
                body @ (Body::Elements(_)
                | Body::Count { .. }
                | Body::Status { .. }
                | Body::Stats(_)
                | Body::Share(_)
                | Body::Failed { .. }),
            ) if *missing > 0 => {
                results = body.results();
                debug_assert!(results <= *missing, "more results than asked for");
                *missing = missing.saturating_sub(results);
                false
            }
            (slot, body) => {
                debug_assert!(false, "result {body:?} does not fit {slot:?}");
                return;
            }
        };
        self.outstanding = self.outstanding.saturating_sub(results);
        if self.outstanding == 0 {
            self.waits = Waits::No;
        }
        let decided = matches!(body, Body::Decided);
        let size = match body {
            Body::Bytes(bytes) | Body::Elements(bytes) | Body::Share(bytes) => bytes.len(),
            Body::Status { error, .. } => error.len(),
            Body::Count { .. } | Body::Stats(_) => 0,
            Body::Failed { error, .. } => error.len(),
            Body::Abort { .. }
            | Body::Uncharge(_)
            | Body::Restart
            | Body::Decided
            | Body::Watched(_) => 0,
        };
        // A peak that decays: see `pending_output`. A part of a multi-key
        // command counts as that many results of its average size.
        let size = size / results.max(1);
        let mut estimate = self.estimate;
        if self.quick {
            // See `with_quick_estimate`.
            estimate >>= results.min(63);
            self.quick = size < estimate && estimate > MIN_RESULT_ESTIMATE;
        } else if !decided {
            for _ in 0..results.min(64) {
                estimate -= estimate / 8;
            }
        }
        self.estimate = size.max(estimate).max(MIN_RESULT_ESTIMATE);
        if !finished {
            self.recycle(parked);
            return;
        }

        if index > 0 {
            if !last {
                self.held += parked.len();
            }
            self.slots[index] = Slot::Ready(parked);
            return;
        }
        self.slots.pop_front();
        self.first += 1;
        while let Some(Slot::Ready(reply)) = self.slots.front() {
            self.ready.extend_from_slice(reply);
            // The last slot was not counted; see `held`.
            if self.slots.len() > 1 {
                self.held -= reply.len();
            }
            if let Some(Slot::Ready(buffer)) = self.slots.pop_front() {
                self.recycle(buffer);
            }
            self.first += 1;
        }
    }

    /// Keeps the buffer of a slot that has been emptied for the next reply
    /// that has to wait in one, unless enough are kept already or it is
    /// larger than a small reply needs.
    fn recycle(&mut self, mut buffer: Vec<u8>) {
        let capacity = buffer.capacity();
        if capacity > 0
            && capacity <= MAX_SPARE_CAPACITY
            && self.spare.len() < MAX_SPARE_BUFFERS
            && !self.abandoned
        {
            buffer.clear();
            self.spare.push(buffer);
        }
    }

    /// Number of emptied slot buffers kept for reuse. For tests.
    #[doc(hidden)]
    pub fn spare_buffers(&self) -> usize {
        self.spare.len()
    }

    /// The bytes held in slots and the number of outstanding results,
    /// counted slot by slot. For tests: these are the figures the queue
    /// keeps up to date as it goes, in [`buffered`](Self::buffered) (which
    /// also includes the ready buffer) and
    /// [`outstanding`](Self::outstanding).
    #[doc(hidden)]
    pub fn recount(&self) -> (usize, usize) {
        let mut held = 0;
        let mut outstanding = 0;
        for slot in &self.slots {
            match slot {
                Slot::Ready(reply) => held += reply.len(),
                Slot::Pending => outstanding += 1,
                Slot::Mget { missing, data, .. } => {
                    held += data.len();
                    outstanding += missing;
                }
                Slot::Status { missing, error, .. } => {
                    held += error.len();
                    outstanding += missing;
                }
                Slot::Count { missing, .. } | Slot::Stats { missing, .. } => {
                    outstanding += missing;
                }
                Slot::Transaction { missing, inner, .. } => {
                    held += inner.ready.len() + inner.recount().0;
                    outstanding += missing;
                }
                Slot::Failed { missing, error, .. } => {
                    held += error.len();
                    outstanding += missing;
                }
                Slot::Aborted { missing } => outstanding += missing,
            }
        }
        (held, outstanding)
    }
}

/// Results one connection may have outstanding on other threads before it
/// stops taking requests, whatever their size.
pub const MAX_OUTSTANDING_RESULTS: usize = 1024;

/// When a connection stops taking requests because of the replies it has
/// not been able to send, and when it is given up.
///
/// A client that sends requests and does not read the replies would
/// otherwise make the server buffer them without end, and, through requests
/// for keys of other shards, queue work without end on other threads too.
/// So a connection whose pending output reaches the soft limit is *paused*:
/// no more of its requests are parsed (the event loop also stops reading
/// its socket, which lets TCP flow control hold the client back), until the
/// output has fallen to half the limit. Requests parsed before the pause
/// are answered as usual.
///
/// Pending output is what [`ReplyQueue::pending_output`] reports plus the
/// bytes handed to the socket layer and not yet sent. The number of results
/// outstanding on other threads is limited separately, because their size
/// is only estimated.
///
/// The limits are checked between requests, so one request is always taken
/// when the connection is below them, however large its reply: pending
/// output can exceed the soft limit by the replies to one request, plus the
/// error of the estimate for outstanding results.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputLimits {
    /// Pending output, in bytes, at which a connection is paused; 0 means
    /// never.
    pub soft: usize,
    /// Buffered replies, in bytes, above which a connection is closed; 0
    /// means never.
    pub hard: usize,
    /// Outstanding results at which a connection is paused.
    pub max_outstanding: usize,
}

impl OutputLimits {
    /// The default soft limit: 1 MiB.
    pub const DEFAULT_SOFT: usize = 1024 * 1024;
    /// The default hard limit: 64 MiB.
    pub const DEFAULT_HARD: usize = 64 * 1024 * 1024;

    pub fn new(soft: usize, hard: usize) -> Self {
        Self {
            soft,
            hard,
            max_outstanding: MAX_OUTSTANDING_RESULTS,
        }
    }

    /// No limits at all.
    pub fn unlimited() -> Self {
        Self::new(0, 0)
    }

    /// What a new connection's queue takes the size of a result to be (see
    /// [`ReplyQueue::with_estimate`]): the soft limit itself. A connection
    /// therefore starts with one request at a time on other threads, and is
    /// given more as the results turn out to be small: the estimate falls
    /// by an eighth with each of them, so a few dozen results later
    /// hundreds may be outstanding. Starting the other way round would let
    /// the first pipeline of large values overshoot both limits.
    pub fn initial_estimate(&self) -> usize {
        self.soft.max(MIN_RESULT_ESTIMATE)
    }

    /// `true` if the connection must not take another request. `unsent` is
    /// the number of bytes taken from the queue's ready buffer that have
    /// not been sent yet.
    pub fn is_over(&self, queue: &ReplyQueue, unsent: usize) -> bool {
        queue.waits_for_replies()
            || self.soft != 0
                && (queue.pending_output().saturating_add(unsent) >= self.soft
                    || queue.outstanding() >= self.max_outstanding)
    }

    /// `true` if a paused connection may take requests again: its pending
    /// output is down to half the soft limit, and so is the number of its
    /// outstanding results with regard to their limit.
    pub fn is_under(&self, queue: &ReplyQueue, unsent: usize) -> bool {
        !queue.waits_for_replies()
            && (self.soft == 0
                || (queue.pending_output().saturating_add(unsent) <= self.soft / 2
                    && queue.outstanding() <= self.max_outstanding / 2))
    }

    /// `true` if the connection holds more replies than the hard limit
    /// allows and must be closed. Only replies that exist count, not the
    /// estimate for outstanding results.
    pub fn is_exceeded(&self, queue: &ReplyQueue, unsent: usize) -> bool {
        self.hard != 0 && queue.buffered().saturating_add(unsent) > self.hard
    }
}

impl Default for OutputLimits {
    fn default() -> Self {
        Self::new(Self::DEFAULT_SOFT, Self::DEFAULT_HARD)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ready(queue: &mut ReplyQueue) -> String {
        String::from_utf8(queue.ready_mut().clone()).unwrap()
    }

    /// One element of an `MGET`, for the key at `position`.
    fn element(position: u32, bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let start = Elements::begin(&mut out, position);
        out.extend_from_slice(bytes);
        Elements::end(&mut out, start);
        out
    }

    #[test]
    fn local_replies_go_straight_to_the_output() {
        let mut queue = ReplyQueue::new();
        queue.local().extend_from_slice(b"+a\r\n");
        queue.local().extend_from_slice(b"+b\r\n");
        assert!(queue.is_settled());
        assert_eq!(ready(&mut queue), "+a\r\n+b\r\n");
    }

    #[test]
    fn replies_are_released_in_request_order() {
        let mut queue = ReplyQueue::new();
        queue.local().extend_from_slice(b"+0\r\n");
        let first = queue.pending();
        let second = queue.pending();
        queue.local().extend_from_slice(b"+3\r\n");
        queue.local().extend_from_slice(b"+4\r\n");
        let third = queue.pending();
        queue.local().extend_from_slice(b"+6\r\n");
        assert_eq!(ready(&mut queue), "+0\r\n");

        queue.complete(third, Body::Bytes(b"+5\r\n"));
        queue.complete(second, Body::Bytes(b"+2\r\n"));
        assert_eq!(ready(&mut queue), "+0\r\n");
        assert!(!queue.is_settled());

        queue.complete(first, Body::Bytes(b"+1\r\n"));
        assert_eq!(
            ready(&mut queue),
            "+0\r\n+1\r\n+2\r\n+3\r\n+4\r\n+5\r\n+6\r\n"
        );
        assert!(queue.is_settled());

        // Settled again: the next local reply needs no slot.
        queue.ready_mut().clear();
        queue.local().extend_from_slice(b"+7\r\n");
        assert!(queue.is_settled());
        assert_eq!(ready(&mut queue), "+7\r\n");
    }

    /// One pipeline of `replies` requests, each answered by `len` bytes,
    /// whose results come back in reverse order, so that every reply but
    /// the first one requested has to wait in its slot. Returns the output.
    fn out_of_order_round(queue: &mut ReplyQueue, replies: usize, len: usize) -> Vec<u8> {
        let slots: Vec<u64> = (0..replies).map(|_| queue.pending()).collect();
        let reply = |index: usize| vec![b'a' + (index % 26) as u8; len];
        for (index, &slot) in slots.iter().enumerate().rev() {
            assert_eq!(queue.recount(), (queue.buffered(), queue.outstanding()));
            queue.complete(slot, Body::Bytes(&reply(index)));
        }
        assert!(queue.is_settled());
        assert_eq!(queue.recount(), (0, 0));
        let expected: Vec<u8> = (0..replies).flat_map(reply).collect();
        assert_eq!(*queue.ready_mut(), expected);
        std::mem::take(queue.ready_mut())
    }

    #[test]
    fn buffers_of_waiting_replies_are_reused() {
        let mut queue = ReplyQueue::new();
        assert_eq!(queue.spare_buffers(), 0);
        out_of_order_round(&mut queue, 8, 70);
        // Seven replies waited in their slots; their buffers are kept.
        assert_eq!(queue.spare_buffers(), 7);
        // The next rounds take their buffers from there and give them back.
        for _ in 0..10 {
            out_of_order_round(&mut queue, 8, 70);
            assert_eq!(queue.spare_buffers(), 7);
        }
        // A slot of local replies behind an outstanding one is filled into
        // such a buffer too.
        let slot = queue.pending();
        queue.local().extend_from_slice(b"+local\r\n");
        assert_eq!(queue.spare_buffers(), 6);
        queue.complete(slot, Body::Bytes(b"+remote\r\n"));
        assert_eq!(ready(&mut queue), "+remote\r\n+local\r\n");
        assert_eq!(queue.spare_buffers(), 7);
    }

    #[test]
    fn the_buffers_kept_for_reuse_are_bounded_in_number_and_size() {
        let mut queue = ReplyQueue::new();
        out_of_order_round(&mut queue, 4 * MAX_SPARE_BUFFERS, 70);
        assert_eq!(queue.spare_buffers(), MAX_SPARE_BUFFERS);

        // Buffers that held large replies are freed, not kept.
        let mut queue = ReplyQueue::new();
        out_of_order_round(&mut queue, 8, MAX_SPARE_CAPACITY + 1);
        assert_eq!(queue.spare_buffers(), 0);
        // A kept buffer that a large reply made grow is freed afterwards.
        out_of_order_round(&mut queue, 3, 70);
        assert_eq!(queue.spare_buffers(), 2);
        out_of_order_round(&mut queue, 3, 4 * MAX_SPARE_CAPACITY);
        assert_eq!(queue.spare_buffers(), 0);
    }

    #[test]
    fn a_reused_buffer_never_leaks_an_earlier_reply() {
        let mut queue = ReplyQueue::new();
        // Long replies first, then shorter ones through the same buffers,
        // then parts of gathered replies.
        out_of_order_round(&mut queue, 6, 200);
        out_of_order_round(&mut queue, 6, 3);
        let blocker = queue.pending();
        let mget = queue.mget(2);
        let count = queue.count(2);
        queue.complete(count, Body::Count { found: 1, keys: 1 });
        queue.complete(mget, Body::Elements(&element(1, b"$1\r\nb\r\n")));
        queue.complete(count, Body::Count { found: 1, keys: 1 });
        queue.complete(mget, Body::Elements(&element(0, b"$1\r\na\r\n")));
        assert_eq!(queue.recount(), (queue.buffered(), queue.outstanding()));
        queue.complete(blocker, Body::Bytes(b"+x\r\n"));
        assert_eq!(
            ready(&mut queue),
            "+x\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n:2\r\n"
        );
        assert_eq!(queue.recount(), (0, 0));
    }

    #[test]
    fn an_abandoned_queue_keeps_no_buffers() {
        let mut queue = ReplyQueue::new();
        out_of_order_round(&mut queue, 8, 70);
        let slots = [queue.pending(), queue.pending(), queue.pending()];
        queue.complete(slots[2], Body::Bytes(b"+c\r\n"));
        queue.abandon();
        assert_eq!(queue.spare_buffers(), 0);
        queue.complete(slots[1], Body::Bytes(b"+b\r\n"));
        queue.complete(slots[0], Body::Bytes(b"+a\r\n"));
        assert!(queue.is_settled());
        assert_eq!(queue.buffered(), 0);
        assert_eq!(queue.spare_buffers(), 0);
    }

    #[test]
    fn ready_replies_wait_for_the_rest_of_their_pipeline() {
        let mut queue = ReplyQueue::new();
        // Nothing is outstanding: nothing to wait for.
        queue.local().extend_from_slice(b"+local\r\n");
        assert!(!queue.hold_back());
        queue.ready_mut().clear();

        // A pipeline whose requests went to three threads.
        let slots: Vec<u64> = (0..6).map(|_| queue.pending()).collect();
        queue.local().extend_from_slice(b"+last\r\n");
        for &slot in &[slots[0], slots[3]] {
            queue.complete(slot, Body::Bytes(b"+a\r\n"));
        }
        assert_eq!(ready(&mut queue), "+a\r\n");
        assert!(queue.hold_back());
        for &slot in &[slots[1], slots[4]] {
            queue.complete(slot, Body::Bytes(b"+b\r\n"));
        }
        assert!(queue.hold_back());
        for &slot in &[slots[5], slots[2]] {
            queue.complete(slot, Body::Bytes(b"+c\r\n"));
        }
        // Complete: sent in one go.
        assert!(!queue.hold_back());
        assert_eq!(
            ready(&mut queue),
            "+a\r\n+b\r\n+c\r\n+a\r\n+b\r\n+c\r\n+last\r\n"
        );
    }

    #[test]
    fn later_requests_do_not_prolong_the_wait() {
        let mut queue = ReplyQueue::new();
        let first = [queue.pending(), queue.pending()];
        queue.complete(first[0], Body::Bytes(b"+1\r\n"));
        assert!(queue.hold_back());

        // More requests arrive while the first two are being waited for.
        let second = [queue.pending(), queue.pending()];
        assert!(queue.hold_back());
        queue.complete(second[0], Body::Bytes(b"+3\r\n"));
        assert!(queue.hold_back());
        queue.complete(first[1], Body::Bytes(b"+2\r\n"));
        // The first two are answered, and what else is ready goes with
        // them, although the fourth reply is still missing.
        assert!(!queue.hold_back());
        assert_eq!(ready(&mut queue), "+1\r\n+2\r\n+3\r\n");
        queue.ready_mut().clear();

        // Nothing is ready, so nothing is held back; when the rest arrives
        // it is complete.
        queue.complete(second[1], Body::Bytes(b"+4\r\n"));
        assert!(!queue.hold_back());
        assert_eq!(ready(&mut queue), "+4\r\n");
    }

    #[test]
    fn a_wait_can_be_ended_by_the_caller() {
        let mut queue = ReplyQueue::new();
        let slots = [queue.pending(), queue.pending(), queue.pending()];
        queue.complete(slots[0], Body::Bytes(b"+1\r\n"));
        assert!(queue.hold_back());
        assert!(queue.hold_back());
        // The caller has waited long enough and sends what there is.
        queue.send_now();
        queue.ready_mut().clear();
        // What becomes ready next waits for the rest again.
        queue.complete(slots[1], Body::Bytes(b"+2\r\n"));
        assert!(queue.hold_back());
        queue.complete(slots[2], Body::Bytes(b"+3\r\n"));
        assert!(!queue.hold_back());
        assert_eq!(ready(&mut queue), "+2\r\n+3\r\n");
        assert!(queue.is_settled());
    }

    #[test]
    fn slot_numbers_keep_counting_after_slots_are_released() {
        let mut queue = ReplyQueue::new();
        let a = queue.pending();
        let b = queue.pending();
        queue.complete(a, Body::Bytes(b"a"));
        let c = queue.pending();
        assert_eq!((a, b, c), (0, 1, 2));
        queue.complete(c, Body::Bytes(b"c"));
        queue.complete(b, Body::Bytes(b"b"));
        assert_eq!(ready(&mut queue), "abc");
        assert_eq!(queue.pending(), 3);
    }

    #[test]
    fn mget_elements_are_assembled_in_key_order() {
        let mut queue = ReplyQueue::new();
        let blocker = queue.pending();
        let mget = queue.mget(4);
        queue.complete(mget, Body::Elements(&element(2, b"$1\r\nc\r\n")));
        queue.complete(mget, Body::Elements(&element(0, b"$1\r\na\r\n")));
        queue.complete(mget, Body::Elements(&element(3, b"$-1\r\n")));
        queue.local().extend_from_slice(b"+after\r\n");
        queue.complete(mget, Body::Elements(&element(1, b"$0\r\n\r\n")));
        assert_eq!(ready(&mut queue), "");

        queue.complete(blocker, Body::Bytes(b"+first\r\n"));
        assert_eq!(
            ready(&mut queue),
            "+first\r\n*4\r\n$1\r\na\r\n$0\r\n\r\n$1\r\nc\r\n$-1\r\n+after\r\n"
        );
        assert!(queue.is_settled());
    }

    #[test]
    fn one_part_carries_the_elements_of_all_keys_of_a_shard() {
        let mut queue = ReplyQueue::new();
        let blocker = queue.pending();
        let mget = queue.mget(5);
        let mut first = element(4, b"$1\r\ne\r\n");
        first.extend(element(0, b"$1\r\na\r\n"));
        first.extend(element(2, b"$-1\r\n"));
        let mut second = element(1, b"$0\r\n\r\n");
        second.extend(element(3, &[b'x'; 300]));
        let parsed: Vec<(u32, usize)> = Elements::new(&second)
            .map(|(key, element)| (key, element.len()))
            .collect();
        assert_eq!(parsed, [(1, 6), (3, 300)]);

        queue.complete(mget, Body::Elements(&first));
        check(&queue);
        // The blocker and the two keys of the second part.
        assert_eq!(queue.outstanding(), 3);
        queue.complete(mget, Body::Elements(&second));
        check(&queue);
        assert_eq!(ready(&mut queue), "");
        queue.complete(blocker, Body::Bytes(b"+first\r\n"));
        let expected = format!(
            "+first\r\n*5\r\n$1\r\na\r\n$0\r\n\r\n$-1\r\n{}$1\r\ne\r\n",
            "x".repeat(300)
        );
        assert_eq!(ready(&mut queue), expected);
        assert!(queue.is_settled());
        assert_eq!(queue.recount(), (0, 0));
    }

    #[test]
    fn a_status_is_ok_unless_a_shard_failed() {
        let mut queue = ReplyQueue::new();
        let blocker = queue.pending();
        let fine = queue.status(3);
        let failed = queue.status(3);
        queue.complete(
            fine,
            Body::Status {
                error: b"",
                keys: 2,
            },
        );
        queue.complete(
            fine,
            Body::Status {
                error: b"",
                keys: 1,
            },
        );
        for error in [&b""[..], b"-OOM first\r\n", b"-OOM second\r\n"] {
            queue.complete(failed, Body::Status { error, keys: 1 });
            check(&queue);
        }
        queue.complete(blocker, Body::Bytes(b"+x\r\n"));
        assert_eq!(ready(&mut queue), "+x\r\n+OK\r\n-OOM first\r\n");
        assert_eq!(queue.recount(), (0, 0));
        assert_eq!(queue.buffered(), "+x\r\n+OK\r\n-OOM first\r\n".len());
    }

    #[test]
    fn a_count_adds_up_its_parts() {
        let mut queue = ReplyQueue::new();
        let del = queue.count(3);
        queue.complete(del, Body::Count { found: 1, keys: 1 });
        queue.complete(del, Body::Count { found: 0, keys: 1 });
        assert_eq!(ready(&mut queue), "");
        queue.complete(del, Body::Count { found: 1, keys: 1 });
        assert_eq!(ready(&mut queue), ":2\r\n");
        assert!(queue.is_settled());
    }

    #[test]
    fn stats_of_all_shards_are_added_up() {
        let mut queue = ReplyQueue::new();
        let blocker = queue.pending();
        let dbsize = queue.stats(3, StatsReply::Dbsize);
        for keys in [5, 0, 37] {
            let stats = ShardStats {
                keys,
                ..ShardStats::default()
            };
            queue.complete(dbsize, Body::Stats(stats));
        }
        assert_eq!(ready(&mut queue), "");
        queue.complete(blocker, Body::Bytes(b"+first\r\n"));
        assert_eq!(ready(&mut queue), "+first\r\n:42\r\n");
        assert!(queue.is_settled());
    }

    #[test]
    fn a_gather_at_the_front_releases_what_follows() {
        let mut queue = ReplyQueue::new();
        let mget = queue.mget(1);
        let del = queue.count(1);
        queue.complete(del, Body::Count { found: 1, keys: 1 });
        queue.complete(mget, Body::Elements(&element(0, b"$-1\r\n")));
        assert_eq!(ready(&mut queue), "*1\r\n$-1\r\n:1\r\n");
    }

    /// The queue's own figures against a count slot by slot.
    #[track_caller]
    fn check(queue: &ReplyQueue) {
        let (held, outstanding) = queue.recount();
        assert_eq!(queue.buffered(), queue.ready.len() + held);
        assert_eq!(queue.outstanding(), outstanding);
    }

    #[test]
    fn buffered_bytes_and_outstanding_results_are_kept_up_to_date() {
        let mut queue = ReplyQueue::new();
        queue.local().extend_from_slice(b"+ready\r\n");
        assert_eq!((queue.buffered(), queue.outstanding()), (8, 0));

        let first = queue.pending();
        queue.local().extend_from_slice(b"+a\r\n");
        check(&queue);
        let mget = queue.mget(3);
        check(&queue);
        assert_eq!((queue.buffered(), queue.outstanding()), (12, 4));
        queue.local().extend_from_slice(b"+b\r\n");
        queue.local().extend_from_slice(b"+c\r\n");
        check(&queue);
        let count = queue.count(2);
        let last = queue.pending();
        assert_eq!((queue.buffered(), queue.outstanding()), (20, 7));

        queue.complete(mget, Body::Elements(&element(1, b"$1\r\nx\r\n")));
        check(&queue);
        assert_eq!((queue.buffered(), queue.outstanding()), (27, 6));
        // A slot in the middle that becomes ready, and the last one.
        queue.complete(count, Body::Count { found: 1, keys: 1 });
        queue.complete(count, Body::Count { found: 1, keys: 1 });
        check(&queue);
        queue.complete(last, Body::Bytes(b"+last\r\n"));
        check(&queue);
        assert_eq!((queue.buffered(), queue.outstanding()), (27 + 4 + 7, 3));
        // Replies appended behind a slot that became ready while last.
        queue.local().extend_from_slice(b"+d\r\n");
        check(&queue);
        let tail = queue.pending();
        check(&queue);

        queue.complete(mget, Body::Elements(&element(0, b"$-1\r\n")));
        queue.complete(mget, Body::Elements(&element(2, b"$-1\r\n")));
        check(&queue);
        queue.complete(first, Body::Bytes(b"+first\r\n"));
        check(&queue);
        assert_eq!(queue.outstanding(), 1);
        let ready = ready(&mut queue);
        assert_eq!(
            ready,
            "+ready\r\n+first\r\n+a\r\n*3\r\n$-1\r\n$1\r\nx\r\n$-1\r\n+b\r\n+c\r\n:2\r\n\
             +last\r\n+d\r\n"
        );
        assert_eq!(queue.buffered(), ready.len());
        queue.complete(tail, Body::Bytes(b"+tail\r\n"));
        check(&queue);
        assert!(queue.is_settled());
        assert_eq!(queue.buffered(), ready.len() + 7);
        assert_eq!(queue.pending_output(), queue.buffered());
    }

    /// A connection of which every result is outstanding for a while
    /// takes one request at first, then twice as many with every result
    /// that turns out to be short, and is charged what a long one took as
    /// soon as it has seen it.
    #[test]
    fn a_quick_estimate_halves_until_it_has_seen_a_result_of_its_size() {
        let limits = OutputLimits::new(1 << 20, 0);
        let short = |queue: &mut ReplyQueue| {
            let slot = queue.pending();
            queue.complete(slot, Body::Bytes(b"+OK\r\n"));
            queue.ready_mut().clear();
        };
        for results in 0..=14 {
            let mut queue = ReplyQueue::with_quick_estimate(limits.initial_estimate());
            (0..results).for_each(|_| short(&mut queue));
            assert_eq!(queue.estimate, (1 << 20) >> results);
            assert_eq!(queue.quick, results < 14);
            // What the connection may wait for at once.
            let mut waits = 0;
            while !limits.is_over(&queue, 0) {
                queue.pending();
                waits += 1;
            }
            assert_eq!(
                waits,
                (1 << results).min(MAX_OUTSTANDING_RESULTS),
                "after {results} results"
            );
        }

        // A result as long as the estimate, or longer, ends it at once,
        // and from there on the estimate is that of any other queue.
        let mut queue = ReplyQueue::with_quick_estimate(1 << 20);
        short(&mut queue);
        assert_eq!((queue.estimate, queue.quick), (1 << 19, true));
        let slot = queue.pending();
        queue.complete(slot, Body::Bytes(&[b'x'; 300_000]));
        queue.ready_mut().clear();
        assert_eq!((queue.estimate, queue.quick), (300_000, false));
        short(&mut queue);
        assert_eq!(queue.estimate, 300_000 - 300_000 / 8);

        // Without a limit there is nothing to let go of.
        let mut queue = ReplyQueue::with_quick_estimate(0);
        assert_eq!(queue.estimate, MIN_RESULT_ESTIMATE);
        short(&mut queue);
        assert_eq!((queue.estimate, queue.quick), (MIN_RESULT_ESTIMATE, false));
    }

    #[test]
    fn outstanding_results_are_charged_what_recent_ones_took() {
        let mut queue = ReplyQueue::with_estimate(1000);
        let a = queue.pending();
        let b = queue.pending();
        assert_eq!(queue.pending_output(), 2000);
        // A larger result raises the estimate at once.
        queue.complete(a, Body::Bytes(&[b'x'; 5000]));
        queue.ready_mut().clear();
        assert_eq!(queue.pending_output(), 5000);
        // Smaller ones lower it step by step, down to the minimum.
        queue.complete(b, Body::Bytes(b"+OK\r\n"));
        queue.ready_mut().clear();
        let c = queue.pending();
        assert_eq!(queue.pending_output(), 5000 - 5000 / 8);
        queue.complete(c, Body::Bytes(b"+OK\r\n"));
        for _ in 0..100 {
            let slot = queue.count(1);
            queue.complete(slot, Body::Count { found: 1, keys: 1 });
        }
        queue.ready_mut().clear();
        queue.mget(3);
        assert_eq!(queue.pending_output(), 3 * MIN_RESULT_ESTIMATE);
        assert_eq!(ReplyQueue::with_estimate(0).estimate, MIN_RESULT_ESTIMATE);
    }

    #[test]
    fn an_abandoned_queue_drops_results_and_still_settles() {
        let mut queue = ReplyQueue::new();
        queue.local().extend_from_slice(b"+ready\r\n");
        let first = queue.pending();
        queue.local().extend_from_slice(b"+held\r\n");
        let mget = queue.mget(2);
        let count = queue.count(2);
        let stats = queue.stats(2, StatsReply::Dbsize);
        queue.complete(mget, Body::Elements(&element(0, b"$1\r\nx\r\n")));
        queue.complete(count, Body::Count { found: 1, keys: 1 });
        queue.local().extend_from_slice(b"+tail\r\n");

        queue.abandon();
        assert_eq!(queue.buffered(), 0);
        assert_eq!(queue.outstanding(), 1 + 1 + 1 + 2);
        check(&queue);
        assert!(!queue.is_settled());

        queue.complete(stats, Body::Stats(ShardStats::default()));
        queue.complete(stats, Body::Stats(ShardStats::default()));
        queue.complete(mget, Body::Elements(&element(1, &[b'y'; 1000])));
        queue.complete(count, Body::Count { found: 1, keys: 1 });
        check(&queue);
        assert!(!queue.is_settled());
        queue.complete(first, Body::Bytes(&[b'z'; 1000]));
        check(&queue);
        assert!(queue.is_settled());
        assert_eq!((queue.buffered(), queue.outstanding()), (0, 0));
        assert_eq!(ready(&mut queue), "");
    }

    #[test]
    fn limits_pause_at_the_soft_limit_and_resume_at_half() {
        let limits = OutputLimits::new(1000, 5000);
        assert_eq!(limits.initial_estimate(), 1000);
        assert_eq!(OutputLimits::default().initial_estimate(), 1024 * 1024);
        assert_eq!(
            OutputLimits::unlimited().initial_estimate(),
            MIN_RESULT_ESTIMATE
        );
        // A new connection has one result outstanding at a time...
        let mut queue = ReplyQueue::with_estimate(limits.initial_estimate());
        let slot = queue.pending();
        assert!(limits.is_over(&queue, 0));
        queue.complete(slot, Body::Bytes(b"+OK\r\n"));
        queue.ready_mut().clear();
        // ...and more and more as they turn out to be small.
        let mut window = 1;
        for _ in 0..40 {
            let mut slots = Vec::new();
            while !limits.is_over(&queue, 0) {
                slots.push(queue.pending());
            }
            assert!(slots.len() >= window);
            window = slots.len();
            for slot in slots {
                queue.complete(slot, Body::Bytes(b"+OK\r\n"));
            }
            queue.ready_mut().clear();
        }
        assert_eq!(window, 1000 / MIN_RESULT_ESTIMATE + 1);

        let mut queue = ReplyQueue::new();
        assert!(!limits.is_over(&queue, 0) && limits.is_under(&queue, 0));

        queue.local().extend_from_slice(&[b'x'; 600]);
        // Neither over nor low enough to resume: a paused connection stays
        // paused, one that is not goes on.
        assert!(!limits.is_over(&queue, 0) && !limits.is_under(&queue, 0));
        // Bytes on their way to the socket count as well.
        assert!(limits.is_over(&queue, 400));
        queue.ready_mut().truncate(500);
        assert!(limits.is_under(&queue, 0) && !limits.is_under(&queue, 1));

        // Outstanding results count with their estimate...
        queue.ready_mut().clear();
        for _ in 0..1000 / MIN_RESULT_ESTIMATE {
            assert!(!limits.is_over(&queue, 0));
            queue.pending();
        }
        assert!(!limits.is_over(&queue, 0));
        queue.pending();
        assert!(limits.is_over(&queue, 0));
        // ...and by their number.
        let few = OutputLimits {
            max_outstanding: 4,
            ..OutputLimits::new(1 << 30, 0)
        };
        let mut queue = ReplyQueue::new();
        let slots: Vec<u64> = (0..4).map(|_| queue.pending()).collect();
        assert!(few.is_over(&queue, 0));
        queue.complete(slots[3], Body::Bytes(b"+OK\r\n"));
        assert!(!few.is_over(&queue, 0) && !few.is_under(&queue, 0));
        queue.complete(slots[1], Body::Bytes(b"+OK\r\n"));
        assert!(few.is_under(&queue, 0));

        // The hard limit is about replies that exist.
        let mut queue = ReplyQueue::with_estimate(1 << 20);
        let slot = queue.pending();
        assert!(limits.is_over(&queue, 0) && !limits.is_exceeded(&queue, 0));
        queue.complete(slot, Body::Bytes(&[b'x'; 5000]));
        assert!(!limits.is_exceeded(&queue, 0) && limits.is_exceeded(&queue, 1));

        // No limits.
        let unlimited = OutputLimits::unlimited();
        assert!(!unlimited.is_over(&queue, usize::MAX) && unlimited.is_under(&queue, usize::MAX));
        assert!(!unlimited.is_exceeded(&queue, usize::MAX));
    }

    #[test]
    fn a_slot_keeps_its_size() {
        assert_eq!(size_of::<Slot>(), 56);
    }

    /// A command that gathers its reply from parts.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Gather {
        Mget,
        /// `DEL` and `EXISTS` use the same slot; they differ in what a shard
        /// counts.
        Del,
        Exists,
        Mset,
    }

    const GATHERS: [Gather; 4] = [Gather::Mget, Gather::Del, Gather::Exists, Gather::Mset];

    impl Gather {
        fn open(self, queue: &mut ReplyQueue, keys: usize) -> u64 {
            match self {
                Gather::Mget => queue.mget(keys),
                Gather::Del | Gather::Exists => queue.count(keys),
                Gather::Mset => queue.status(keys),
            }
        }

        /// Delivers the part of a shard that carried out the keys at
        /// `positions`.
        fn deliver(self, queue: &mut ReplyQueue, slot: u64, positions: &[u32]) {
            let keys = positions.len() as u32;
            match self {
                Gather::Mget => {
                    let mut part = Vec::new();
                    for &position in positions {
                        part.extend(element(
                            position,
                            format!("$1\r\n{position}\r\n").as_bytes(),
                        ));
                    }
                    queue.complete(slot, Body::Elements(&part));
                }
                Gather::Del => queue.complete(slot, Body::Count { found: keys, keys }),
                Gather::Exists => queue.complete(slot, Body::Count { found: 1, keys }),
                Gather::Mset => queue.complete(slot, Body::Status { error: b"", keys }),
            }
        }

        /// The reply when the shards carried out their parts, of sizes
        /// `parts`.
        fn reply(self, parts: &[Vec<u32>]) -> String {
            let keys: usize = parts.iter().map(Vec::len).sum();
            match self {
                Gather::Mget => {
                    let elements: String =
                        (0..keys).map(|key| format!("$1\r\n{key}\r\n")).collect();
                    format!("*{keys}\r\n{elements}")
                }
                Gather::Del => format!(":{keys}\r\n"),
                Gather::Exists => format!(":{}\r\n", parts.len()),
                Gather::Mset => "+OK\r\n".to_owned(),
            }
        }
    }

    /// Every order of `0..n`.
    fn orders(n: usize) -> Vec<Vec<usize>> {
        if n == 0 {
            return vec![Vec::new()];
        }
        let mut all = Vec::new();
        for order in orders(n - 1) {
            for at in 0..n {
                let mut order = order.clone();
                order.insert(at, n - 1);
                all.push(order);
            }
        }
        all
    }

    /// The error with which the shard of part `part` refuses its keys.
    fn refusal(part: usize) -> Vec<u8> {
        format!("-TRYAGAIN shard {part} does not lead\r\n").into_bytes()
    }

    /// The keys of a command of six keys, shard by shard: parts of one,
    /// two, one and two keys.
    fn four_parts() -> Vec<Vec<u32>> {
        vec![vec![3], vec![0, 4], vec![1], vec![5, 2]]
    }

    #[test]
    fn a_failed_part_in_any_position_is_the_reply() {
        let parts = four_parts();
        let failing: [&[usize]; 8] = [&[], &[0], &[1], &[2], &[3], &[0, 2], &[1, 3], &[0, 1, 2, 3]];
        for gather in GATHERS {
            for failed in failing {
                for order in orders(parts.len()) {
                    // At the front of the queue, and behind another slot.
                    for blocked in [false, true] {
                        let context = format!("{gather:?}, {failed:?} fail, order {order:?}");
                        let mut queue = ReplyQueue::new();
                        let blocker = blocked.then(|| queue.pending());
                        let slot = gather.open(&mut queue, 6);
                        queue.local().extend_from_slice(b"+after\r\n");
                        let mut outstanding = 6 + usize::from(blocked);
                        for &part in &order {
                            assert_eq!(ready(&mut queue), "", "{context}");
                            if failed.contains(&part) {
                                let body = Body::Failed {
                                    error: &refusal(part),
                                    keys: parts[part].len() as u32,
                                };
                                queue.complete(slot, body);
                            } else {
                                gather.deliver(&mut queue, slot, &parts[part]);
                            }
                            outstanding -= parts[part].len();
                            check(&queue);
                            assert_eq!(queue.outstanding(), outstanding, "{context}");
                            assert_eq!(
                                queue.pending_output(),
                                queue.buffered() + outstanding * queue.estimate,
                                "{context}"
                            );
                        }
                        // The part that failed first decides.
                        let reply = match order.iter().find(|part| failed.contains(part)) {
                            Some(&part) => String::from_utf8(refusal(part)).unwrap(),
                            None => gather.reply(&parts),
                        };
                        let mut expected = String::new();
                        if let Some(blocker) = blocker {
                            assert_eq!(ready(&mut queue), "", "{context}");
                            // Only the reply is kept, not the parts.
                            assert_eq!(queue.buffered(), reply.len() + 8, "{context}");
                            queue.complete(blocker, Body::Bytes(b"+first\r\n"));
                            expected.push_str("+first\r\n");
                        }
                        expected.push_str(&reply);
                        expected.push_str("+after\r\n");
                        assert_eq!(ready(&mut queue), expected, "{context}");
                        assert!(queue.is_settled() && !queue.is_aborted(), "{context}");
                        assert_eq!(queue.recount(), (0, 0), "{context}");
                        assert_eq!(queue.buffered(), expected.len(), "{context}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_part_that_fails_frees_the_parts_gathered_so_far() {
        let mut queue = ReplyQueue::new();
        let blocker = queue.pending();
        let mget = queue.mget(3);
        queue.complete(mget, Body::Elements(&element(2, &[b'x'; 500])));
        assert_eq!(queue.buffered(), 500);
        let error = b"-READONLY not the leader\r\n";
        queue.complete(mget, Body::Failed { error, keys: 1 });
        check(&queue);
        assert_eq!(queue.buffered(), error.len());
        // What arrives afterwards is not kept either.
        queue.complete(mget, Body::Elements(&element(0, &[b'y'; 500])));
        check(&queue);
        assert_eq!((queue.buffered(), queue.outstanding()), (error.len(), 1));
        queue.complete(blocker, Body::Bytes(b"+x\r\n"));
        assert_eq!(ready(&mut queue), "+x\r\n-READONLY not the leader\r\n");
        assert_eq!(queue.recount(), (0, 0));
    }

    #[test]
    fn an_ordered_mget_is_answered_when_it_is_decided_and_can_start_again() {
        let part = |keys: &[u32], value: &str| {
            let mut out = Vec::new();
            for &key in keys {
                let start = Elements::begin(&mut out, key);
                encode::bulk_string(&mut out, value.as_bytes());
                Elements::end(&mut out, start);
            }
            out
        };
        let mut queue = ReplyQueue::new();
        let slot = queue.mget_ordered(3);
        encode::simple_string(queue.local(), "after");
        assert_eq!(queue.outstanding(), 4);

        // What has arrived counts as output, and not as outstanding.
        queue.complete(slot, Body::Elements(&part(&[0, 2], "old")));
        assert_eq!(queue.buffered(), 2 * 9 + "+after\r\n".len());
        assert_eq!(queue.outstanding(), 2);
        assert_eq!(queue.recount().1, 2);

        queue.complete(slot, Body::Restart);
        assert_eq!(queue.buffered(), "+after\r\n".len());
        assert_eq!((queue.outstanding(), queue.recount()), (4, (8, 4)));

        // Not the reply before the command is decided.
        queue.complete(slot, Body::Elements(&part(&[1], "b")));
        queue.complete(slot, Body::Elements(&part(&[0, 2], "a")));
        assert_eq!((ready(&mut queue).as_str(), queue.outstanding()), ("", 1));
        queue.complete(slot, Body::Decided);
        assert_eq!(
            ready(&mut queue),
            "*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\na\r\n+after\r\n"
        );
        assert!(queue.is_settled());
        queue.ready_mut().clear();
        assert_eq!((queue.buffered(), queue.recount()), (0, (0, 0)));

        // The replies are given up in between: only counted from there on.
        let slot = queue.mget_ordered(2);
        queue.complete(slot, Body::Elements(&part(&[0], "x")));
        queue.abandon();
        queue.complete(slot, Body::Restart);
        queue.complete(slot, Body::Elements(&part(&[0, 1], "x")));
        assert!(!queue.is_settled());
        queue.complete(slot, Body::Decided);
        assert!(queue.is_settled());
        assert_eq!(queue.buffered(), 0);
    }

    #[test]
    fn the_first_error_of_an_mset_is_its_reply_whatever_its_kind() {
        let stored = Body::Status {
            error: b"",
            keys: 1,
        };
        let full = Body::Status {
            error: b"-OOM full\r\n",
            keys: 1,
        };
        let refused = Body::Failed {
            error: b"-TRYAGAIN later\r\n",
            keys: 1,
        };
        let cases: [(&[Body<'_>], &str); 6] = [
            (&[full, refused, stored], "-OOM full\r\n"),
            (&[refused, full, stored], "-TRYAGAIN later\r\n"),
            (&[stored, full, refused], "-OOM full\r\n"),
            (&[stored, refused, full], "-TRYAGAIN later\r\n"),
            (&[refused, stored, refused], "-TRYAGAIN later\r\n"),
            (&[full, stored, full], "-OOM full\r\n"),
        ];
        for (parts, reply) in cases {
            for blocked in [false, true] {
                let mut queue = ReplyQueue::new();
                let blocker = blocked.then(|| queue.pending());
                let mset = queue.status(3);
                for &part in parts {
                    queue.complete(mset, part);
                    check(&queue);
                }
                if let Some(blocker) = blocker {
                    assert_eq!(queue.buffered(), reply.len());
                    queue.complete(blocker, Body::Bytes(b""));
                }
                assert_eq!(ready(&mut queue), reply, "{parts:?}");
                assert_eq!(queue.recount(), (0, 0));
            }
        }
    }

    #[test]
    fn a_logged_write_that_one_shard_refused_and_another_carried_out_has_no_reply() {
        let stored = Body::Status {
            error: b"",
            keys: 1,
        };
        let removed = Body::Count { found: 1, keys: 1 };
        let refused = Body::Failed {
            error: b"-TRYAGAIN later\r\n",
            keys: 1,
        };
        let full = Body::Failed {
            error: b"-OOM full\r\n",
            keys: 1,
        };
        // Every part refused: nothing was done, and the first error says so.
        // Every part carried out: the reply. Anything between: no reply.
        let cases: [(&[Body<'_>], Option<&str>); 8] = [
            (&[refused, full, refused], Some("-TRYAGAIN later\r\n")),
            (&[full, refused, refused], Some("-OOM full\r\n")),
            (&[stored, stored, stored], Some("+OK\r\n")),
            (&[stored, refused, stored], None),
            (&[refused, stored, stored], None),
            (&[refused, refused, stored], None),
            (&[stored, stored, refused], None),
            (&[stored, Body::Abort { keys: 1 }, refused], None),
        ];
        for (parts, reply) in cases {
            for del in [false, true] {
                let mut queue = ReplyQueue::new();
                let before = queue.pending();
                let slot = if del {
                    queue.count_logged(3)
                } else {
                    queue.status_logged(3)
                };
                let after = queue.pending();
                for &part in parts {
                    let part = if del && part == stored { removed } else { part };
                    queue.complete(slot, part);
                    check(&queue);
                }
                queue.complete(after, Body::Bytes(b"+after\r\n"));
                queue.complete(before, Body::Bytes(b"+before\r\n"));
                check(&queue);
                let expected = match reply {
                    Some("+OK\r\n") if del => "+before\r\n:3\r\n+after\r\n".to_owned(),
                    Some(reply) => format!("+before\r\n{reply}+after\r\n"),
                    // What was asked before is answered, nothing after.
                    None => "+before\r\n".to_owned(),
                };
                assert_eq!(queue.is_aborted(), reply.is_none(), "{parts:?}");
                assert_eq!(ready(&mut queue), expected, "{parts:?}");
            }
        }

        // A write that is not logged, and a read, are answered as before.
        let mut queue = ReplyQueue::new();
        let (mset, exists) = (queue.status(2), queue.count(2));
        queue.complete(mset, stored);
        queue.complete(mset, refused);
        queue.complete(exists, removed);
        queue.complete(exists, refused);
        assert!(!queue.is_aborted());
        assert_eq!(ready(&mut queue), "-TRYAGAIN later\r\n-TRYAGAIN later\r\n");
    }

    #[test]
    fn stats_fail_with_the_shard_that_failed_first() {
        let mut queue = ReplyQueue::new();
        let dbsize = queue.stats(3, StatsReply::Dbsize);
        queue.complete(dbsize, Body::Stats(ShardStats::default()));
        for error in [&b"-TRYAGAIN one\r\n"[..], b"-TRYAGAIN two\r\n"] {
            check(&queue);
            assert_eq!(ready(&mut queue), "");
            queue.complete(dbsize, Body::Failed { error, keys: 1 });
        }
        assert_eq!(ready(&mut queue), "-TRYAGAIN one\r\n");
        assert!(queue.is_settled());
    }

    #[test]
    fn failed_parts_count_towards_the_estimate_as_their_keys() {
        let mut queue = ReplyQueue::with_estimate(1000);
        let mget = queue.mget(4);
        let error = [b'e'; 20];
        queue.complete(
            mget,
            Body::Failed {
                error: &error,
                keys: 2,
            },
        );
        check(&queue);
        // Two results, each an eighth below the one before.
        assert_eq!(queue.estimate, 766);
        assert_eq!((queue.buffered(), queue.outstanding()), (20, 2));
        assert_eq!(queue.pending_output(), 20 + 2 * 766);
        // A part that is dropped still tells how large the values are.
        queue.complete(mget, Body::Elements(&element(1, &[b'x'; 5000])));
        check(&queue);
        assert_eq!(queue.pending_output(), 20 + 5008);
        // An error much longer than a value raises the estimate at once.
        let slot = queue.count(2);
        queue.complete(
            slot,
            Body::Failed {
                error: &[b'e'; 9000],
                keys: 1,
            },
        );
        check(&queue);
        assert_eq!(queue.estimate, 9000);
        assert_eq!(queue.pending_output(), 20 + 9000 + 2 * 9000);
        // A result that closes the connection has no size.
        queue.complete(slot, Body::Abort { keys: 1 });
        check(&queue);
        assert_eq!(queue.estimate, 9000 - 9000 / 8);
        assert_eq!(queue.pending_output(), 20 + queue.estimate);
    }

    #[test]
    fn an_abort_lets_out_what_came_before_it_and_nothing_after() {
        let mut queue = ReplyQueue::new();
        queue.local().extend_from_slice(b"+0\r\n");
        let first = queue.pending();
        queue.local().extend_from_slice(b"+2\r\n");
        let unknown = queue.pending();
        queue.local().extend_from_slice(b"+4\r\n");
        let after = queue.pending();
        let gathered = queue.count(2);
        assert!(!queue.is_aborted() && !queue.is_cut_off());

        queue.complete(after, Body::Bytes(b"+5\r\n"));
        queue.complete(unknown, Body::Abort { keys: 1 });
        check(&queue);
        // Known at once, although the replies before it are not all in.
        assert!(queue.is_aborted() && !queue.is_cut_off());
        assert_eq!(ready(&mut queue), "+0\r\n");
        assert_eq!(queue.outstanding(), 3);

        queue.complete(first, Body::Bytes(b"+1\r\n"));
        check(&queue);
        assert!(queue.is_aborted() && queue.is_cut_off());
        assert_eq!(ready(&mut queue), "+0\r\n+1\r\n+2\r\n");
        assert!(!queue.is_settled());

        // Whatever is asked for or arrives afterwards stays in the queue.
        queue.local().extend_from_slice(b"+8\r\n");
        let late = queue.pending();
        queue.complete(gathered, Body::Count { found: 2, keys: 2 });
        queue.complete(late, Body::Bytes(b"+9\r\n"));
        check(&queue);
        assert!(queue.is_settled() && queue.is_cut_off());
        queue.local().extend_from_slice(b"+10\r\n");
        check(&queue);
        assert!(queue.hold_back());
        assert_eq!(ready(&mut queue), "+0\r\n+1\r\n+2\r\n");
        assert_eq!(queue.pending_output(), queue.buffered());

        // The connection is closed: the rest is freed.
        queue.ready_mut().clear();
        queue.abandon();
        check(&queue);
        assert_eq!((queue.buffered(), queue.outstanding()), (0, 0));
        assert!(queue.is_settled());
    }

    #[test]
    fn an_abort_at_the_front_cuts_the_queue_off_at_once() {
        let mut queue = ReplyQueue::new();
        queue.local().extend_from_slice(b"+before\r\n");
        let unknown = queue.pending();
        let after = queue.pending();
        queue.complete(unknown, Body::Abort { keys: 1 });
        assert!(queue.is_aborted() && queue.is_cut_off() && !queue.is_settled());
        queue.complete(after, Body::Bytes(b"+after\r\n"));
        queue.local().extend_from_slice(b"+local\r\n");
        check(&queue);
        assert!(queue.is_settled());
        assert_eq!(ready(&mut queue), "+before\r\n");
        // A second one changes nothing.
        let again = queue.pending();
        queue.complete(again, Body::Abort { keys: 1 });
        check(&queue);
        assert!(queue.is_settled() && queue.is_cut_off());
        assert_eq!(ready(&mut queue), "+before\r\n");
    }

    #[test]
    fn an_aborted_part_aborts_its_command_in_any_position() {
        let parts = four_parts();
        for gather in GATHERS {
            for aborted in 0..parts.len() {
                // Another part fails as well, before or after: no error is
                // a true reply either.
                for failed in [None, Some((aborted + 1) % parts.len())] {
                    for order in orders(parts.len()) {
                        let context = format!("{gather:?}, part {aborted}, order {order:?}");
                        let mut queue = ReplyQueue::new();
                        let before = queue.pending();
                        let slot = gather.open(&mut queue, 6);
                        queue.local().extend_from_slice(b"+after\r\n");
                        let mut outstanding = 7;
                        let mut seen = false;
                        for &part in &order {
                            let keys = parts[part].len() as u32;
                            if part == aborted {
                                queue.complete(slot, Body::Abort { keys });
                                seen = true;
                            } else if failed == Some(part) {
                                let error = &refusal(part);
                                queue.complete(slot, Body::Failed { error, keys });
                            } else {
                                gather.deliver(&mut queue, slot, &parts[part]);
                            }
                            outstanding -= parts[part].len();
                            check(&queue);
                            assert_eq!(queue.outstanding(), outstanding, "{context}");
                            assert_eq!(queue.is_aborted(), seen, "{context}");
                            assert!(!queue.is_cut_off() && !queue.is_settled(), "{context}");
                        }
                        // Nothing of the command is kept.
                        assert_eq!(queue.buffered(), 8, "{context}");
                        queue.complete(before, Body::Bytes(b"+before\r\n"));
                        check(&queue);
                        assert!(queue.is_cut_off() && queue.is_settled(), "{context}");
                        assert_eq!(ready(&mut queue), "+before\r\n", "{context}");
                    }
                }
            }
        }
        // The figures of the shards, likewise.
        let mut queue = ReplyQueue::new();
        let dbsize = queue.stats(3, StatsReply::Dbsize);
        queue.complete(dbsize, Body::Stats(ShardStats::default()));
        queue.complete(dbsize, Body::Abort { keys: 1 });
        assert!(queue.is_cut_off() && !queue.is_settled());
        queue.complete(dbsize, Body::Stats(ShardStats::default()));
        check(&queue);
        assert!(queue.is_settled());
        assert_eq!(ready(&mut queue), "");
    }

    #[test]
    fn a_queue_given_up_while_parts_are_outstanding_still_settles() {
        let parts = four_parts();
        for gather in GATHERS {
            // Given up after `given_up` of the parts; the one at `failed`
            // fails, before or after that, and in one round the last part
            // is an abort.
            for given_up in 0..parts.len() {
                for failed in 0..parts.len() {
                    for abort_last in [false, true] {
                        let context = format!("{gather:?}, {given_up} parts in, {failed} fails");
                        let mut queue = ReplyQueue::new();
                        queue.local().extend_from_slice(b"+ready\r\n");
                        let blocker = queue.pending();
                        let slot = gather.open(&mut queue, 6);
                        queue.local().extend_from_slice(b"+tail\r\n");
                        let mut outstanding = 7;
                        for (part, positions) in parts.iter().enumerate() {
                            if part == given_up {
                                queue.abandon();
                                assert_eq!(queue.buffered(), 0, "{context}");
                            }
                            let keys = positions.len() as u32;
                            if abort_last && part + 1 == parts.len() {
                                queue.complete(slot, Body::Abort { keys });
                            } else if part == failed {
                                let error = &refusal(part);
                                queue.complete(slot, Body::Failed { error, keys });
                            } else {
                                gather.deliver(&mut queue, slot, positions);
                            }
                            outstanding -= positions.len();
                            check(&queue);
                            assert_eq!(queue.outstanding(), outstanding, "{context}");
                            assert!(!queue.is_settled(), "{context}");
                            if part >= given_up {
                                assert_eq!(queue.buffered(), 0, "{context}");
                            }
                        }
                        queue.complete(blocker, Body::Bytes(&[b'z'; 100]));
                        check(&queue);
                        assert!(queue.is_settled(), "{context}");
                        assert_eq!((queue.buffered(), queue.outstanding()), (0, 0));
                        assert_eq!(queue.spare_buffers(), 0);
                        assert_eq!(ready(&mut queue), "", "{context}");
                    }
                }
            }
        }
    }
}
