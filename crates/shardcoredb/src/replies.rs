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
}

#[derive(Debug)]
enum Slot {
    /// The complete reply (or several consecutive ones).
    Ready(Vec<u8>),
    /// Waiting for the reply of a command executed by another thread.
    Pending,
    /// An `MGET` collecting the elements of its keys, shard by shard.
    Mget {
        /// Keys whose element has not arrived.
        missing: usize,
        /// The elements received so far, in arrival order.
        data: Vec<u8>,
        /// Where the element of each key is in `data`.
        elements: Vec<Range<usize>>,
    },
    /// A multi-key `DEL` or `EXISTS` adding up the keys that each shard
    /// removed or found. `missing` counts keys, as for an `MGET`.
    Count { missing: usize, total: i64 },
    /// An `MSET` waiting for every shard to store its pairs. `missing`
    /// counts keys; `error` is the first error reply a shard sent, if any.
    Status { missing: usize, error: Vec<u8> },
    /// A `DBSIZE` or `INFO` adding up the figures of every shard.
    Stats {
        missing: usize,
        /// Boxed, so that the figures do not set the size of every slot.
        total: Box<ShardStats>,
        reply: StatsReply,
    },
}

/// Elements of an `MGET` reply as they travel between threads: for each
/// key, the position of the key in the command (4 bytes, little-endian),
/// the length of the element (4 bytes, little-endian) and the element, an
/// encoded bulk string or null.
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

    /// Ends an element started with [`begin`](Self::begin) at `start`.
    pub fn end(out: &mut [u8], start: usize) {
        let len = u32::try_from(out.len() - start).expect("an element of 4 GiB or more");
        out[start - 4..start].copy_from_slice(&len.to_le_bytes());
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

/// Emptied slot buffers a queue keeps for reuse; see [`ReplyQueue::recycle`].
const MAX_SPARE_BUFFERS: usize = 16;
/// A slot buffer larger than this is freed instead of being kept for reuse.
const MAX_SPARE_CAPACITY: usize = 512;

/// The least a result still outstanding on another thread counts for in
/// [`ReplyQueue::pending_output`]: roughly what the operation and its result
/// occupy in the batches that carry them, whatever the size of the reply.
pub const MIN_RESULT_ESTIMATE: usize = 64;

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
    /// The replies are not wanted any more; see [`abandon`](Self::abandon).
    abandoned: bool,
    /// The slot whose reply the ready replies are waiting for before they
    /// are sent; see [`hold_back`](Self::hold_back).
    wait_for: Option<u64>,
    /// Emptied buffers of `Ready` slots. A reply that has to wait in a slot
    /// takes its buffer from here, so that a connection whose replies keep
    /// arriving out of order does not allocate one per reply.
    spare: Vec<Vec<u8>>,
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
            abandoned: false,
            wait_for: None,
            spare: Vec::new(),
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

    /// `true` if no reply is outstanding: everything requested so far is in
    /// the ready buffer (or has been taken from it).
    pub fn is_settled(&self) -> bool {
        self.slots.is_empty()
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
        for slot in &mut self.slots {
            match slot {
                Slot::Ready(reply) => *reply = Vec::new(),
                Slot::Mget { data, .. } => *data = Vec::new(),
                Slot::Status { error, .. } => *error = Vec::new(),
                Slot::Pending | Slot::Count { .. } | Slot::Stats { .. } => {}
            }
        }
        self.held = 0;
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

    /// Opens a slot for a `DEL` or `EXISTS` of `keys` keys. Each part is a
    /// [`Body::Count`] of the keys of one shard that count (were removed, or
    /// exist); the reply is their sum.
    pub fn count(&mut self, keys: usize) -> u64 {
        let slot = Slot::Count {
            missing: keys,
            total: 0,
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

    /// Appends a slot that waits for `results` results.
    fn open(&mut self, slot: Slot, results: usize) -> u64 {
        // The slot that was last until now gets no more replies appended.
        self.held += self.tail_len();
        self.outstanding += results;
        self.slots.push_back(slot);
        self.first + (self.slots.len() - 1) as u64
    }

    /// Supplies one result for slot `slot`: the reply of a command, or the
    /// part of one shard of a reply that gathers parts. When that completes
    /// the slot and every slot before it, their replies move to the ready
    /// buffer.
    ///
    /// A result that does not match an open slot is ignored.
    pub fn complete(&mut self, slot: u64, body: Body<'_>) {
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
            (Slot::Count { missing, total }, Body::Count { found, keys }) if *missing > 0 => {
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
                Slot::Status { missing, error },
                Body::Status {
                    error: failed,
                    keys,
                },
            ) if *missing > 0 => {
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
            (slot, body) => {
                debug_assert!(false, "result {body:?} does not fit {slot:?}");
                return;
            }
        };
        self.outstanding = self.outstanding.saturating_sub(results);
        let size = match body {
            Body::Bytes(bytes) | Body::Elements(bytes) => bytes.len(),
            Body::Status { error, .. } => error.len(),
            Body::Count { .. } | Body::Stats(_) => 0,
        };
        // A peak that decays: see `pending_output`. A part of a multi-key
        // command counts as that many results of its average size.
        let size = size / results.max(1);
        let mut estimate = self.estimate;
        for _ in 0..results.min(64) {
            estimate -= estimate / 8;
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
                Slot::Status { missing, error } => {
                    held += error.len();
                    outstanding += missing;
                }
                Slot::Count { missing, .. } | Slot::Stats { missing, .. } => {
                    outstanding += missing;
                }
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
        self.soft != 0
            && (queue.pending_output().saturating_add(unsent) >= self.soft
                || queue.outstanding() >= self.max_outstanding)
    }

    /// `true` if a paused connection may take requests again: its pending
    /// output is down to half the soft limit, and so is the number of its
    /// outstanding results with regard to their limit.
    pub fn is_under(&self, queue: &ReplyQueue, unsent: usize) -> bool {
        self.soft == 0
            || (queue.pending_output().saturating_add(unsent) <= self.soft / 2
                && queue.outstanding() <= self.max_outstanding / 2)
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
}
