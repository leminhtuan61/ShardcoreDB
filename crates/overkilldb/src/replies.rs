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
//! A multi-key command occupies a single slot that collects one part per key
//! and completes when the last part arrives. So does a command about the
//! whole server (`DBSIZE`, `INFO`), with one part per shard.

use std::collections::VecDeque;
use std::ops::Range;

use overkilldb_resp::encode;

use crate::info::{ShardStats, StatsReply};

/// The result of one remote operation, as delivered to a [`ReplyQueue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Body<'a> {
    /// Encoded reply bytes: a complete reply, or one element of an `MGET`
    /// reply.
    Bytes(&'a [u8]),
    /// Whether one key of a multi-key `DEL` or `EXISTS` counts towards the
    /// reply: it was removed, or it exists.
    Counted(bool),
    /// The figures of one shard, for a `DBSIZE` or `INFO`.
    Stats(ShardStats),
}

#[derive(Debug)]
enum Slot {
    /// The complete reply (or several consecutive ones).
    Ready(Vec<u8>),
    /// Waiting for the reply of a command executed by another thread.
    Pending,
    /// An `MGET` collecting one element per key.
    Mget {
        missing: usize,
        /// The elements received so far, in arrival order.
        data: Vec<u8>,
        /// Where the element of each key is in `data`.
        elements: Vec<Range<usize>>,
    },
    /// A multi-key `DEL` or `EXISTS` adding up the keys that each shard
    /// removed or found.
    Count { missing: usize, total: i64 },
    /// A `DBSIZE` or `INFO` adding up the figures of every shard.
    Stats {
        missing: usize,
        total: ShardStats,
        reply: StatsReply,
    },
}

#[derive(Debug, Default)]
pub struct ReplyQueue {
    /// Replies ready to be sent, in request order.
    ready: Vec<u8>,
    /// Number of the slot at the front of `slots`.
    first: u64,
    slots: VecDeque<Slot>,
}

impl ReplyQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// The replies that can be sent now. The caller takes bytes out of this
    /// buffer as it sends them.
    pub fn ready_mut(&mut self) -> &mut Vec<u8> {
        &mut self.ready
    }

    /// `true` if no reply is outstanding: everything requested so far is in
    /// the ready buffer (or has been taken from it).
    pub fn is_settled(&self) -> bool {
        self.slots.is_empty()
    }

    /// The buffer to append a reply to when it is known immediately. The
    /// reply takes its place after every request seen so far.
    pub fn local(&mut self) -> &mut Vec<u8> {
        if self.slots.is_empty() {
            return &mut self.ready;
        }
        if !matches!(self.slots.back(), Some(Slot::Ready(_))) {
            self.slots.push_back(Slot::Ready(Vec::new()));
        }
        match self.slots.back_mut() {
            Some(Slot::Ready(buf)) => buf,
            _ => unreachable!("a ready slot was just ensured"),
        }
    }

    /// Opens a slot for a command executed by another thread. Its reply is
    /// supplied with [`complete`](Self::complete), part 0.
    pub fn pending(&mut self) -> u64 {
        self.open(Slot::Pending)
    }

    /// Opens a slot for an `MGET` of `keys` keys. Part `i` is the element for
    /// the `i`-th key: an encoded bulk string or null.
    pub fn mget(&mut self, keys: usize) -> u64 {
        self.open(Slot::Mget {
            missing: keys,
            data: Vec::new(),
            elements: vec![0..0; keys],
        })
    }

    /// Opens a slot for a `DEL` or `EXISTS` of `keys` keys. Each part says
    /// whether one key counts (was removed, or exists); the reply is the
    /// number of parts that do.
    pub fn count(&mut self, keys: usize) -> u64 {
        self.open(Slot::Count {
            missing: keys,
            total: 0,
        })
    }

    /// Opens a slot for a reply made from the figures of `shards` shards.
    /// Each part is the [`ShardStats`] of one shard, in any order; `reply`
    /// turns their sum into the reply.
    pub fn stats(&mut self, shards: usize, reply: StatsReply) -> u64 {
        self.open(Slot::Stats {
            missing: shards,
            total: ShardStats::default(),
            reply,
        })
    }

    fn open(&mut self, slot: Slot) -> u64 {
        self.slots.push_back(slot);
        self.first + (self.slots.len() - 1) as u64
    }

    /// Supplies part `part` of slot `slot`. When that completes the slot and
    /// every slot before it, their replies move to the ready buffer.
    ///
    /// A result that does not match an open slot is ignored.
    pub fn complete(&mut self, slot: u64, part: u32, body: Body<'_>) {
        let index = slot
            .checked_sub(self.first)
            .and_then(|index| usize::try_from(index).ok());
        let Some(index) = index.filter(|&index| index < self.slots.len()) else {
            debug_assert!(false, "result for unknown slot {slot}");
            return;
        };

        // The reply of the slot at the front goes straight to the ready
        // buffer; a later one has to wait in its slot.
        let mut held = Vec::new();
        let out = if index == 0 {
            &mut self.ready
        } else {
            &mut held
        };
        let finished = match (&mut self.slots[index], body) {
            (Slot::Pending, Body::Bytes(reply)) => {
                out.extend_from_slice(reply);
                true
            }
            (
                Slot::Mget {
                    missing,
                    data,
                    elements,
                },
                Body::Bytes(element),
            ) if *missing > 0 && (part as usize) < elements.len() => {
                let start = data.len();
                data.extend_from_slice(element);
                elements[part as usize] = start..data.len();
                *missing -= 1;
                if *missing == 0 {
                    encode::array_header(out, elements.len());
                    for element in elements.iter() {
                        out.extend_from_slice(&data[element.clone()]);
                    }
                }
                *missing == 0
            }
            (Slot::Count { missing, total }, Body::Counted(counted)) if *missing > 0 => {
                *total += i64::from(counted);
                *missing -= 1;
                if *missing == 0 {
                    encode::integer(out, *total);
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
                if *missing == 0 {
                    reply.render(total, out);
                }
                *missing == 0
            }
            (slot, body) => {
                debug_assert!(false, "result {body:?} does not fit {slot:?}");
                false
            }
        };
        if !finished {
            return;
        }

        if index > 0 {
            self.slots[index] = Slot::Ready(held);
            return;
        }
        self.slots.pop_front();
        self.first += 1;
        while let Some(Slot::Ready(reply)) = self.slots.front() {
            self.ready.extend_from_slice(reply);
            self.slots.pop_front();
            self.first += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ready(queue: &mut ReplyQueue) -> String {
        String::from_utf8(queue.ready_mut().clone()).unwrap()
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

        queue.complete(third, 0, Body::Bytes(b"+5\r\n"));
        queue.complete(second, 0, Body::Bytes(b"+2\r\n"));
        assert_eq!(ready(&mut queue), "+0\r\n");
        assert!(!queue.is_settled());

        queue.complete(first, 0, Body::Bytes(b"+1\r\n"));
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

    #[test]
    fn slot_numbers_keep_counting_after_slots_are_released() {
        let mut queue = ReplyQueue::new();
        let a = queue.pending();
        let b = queue.pending();
        queue.complete(a, 0, Body::Bytes(b"a"));
        let c = queue.pending();
        assert_eq!((a, b, c), (0, 1, 2));
        queue.complete(c, 0, Body::Bytes(b"c"));
        queue.complete(b, 0, Body::Bytes(b"b"));
        assert_eq!(ready(&mut queue), "abc");
        assert_eq!(queue.pending(), 3);
    }

    #[test]
    fn mget_elements_are_assembled_in_key_order() {
        let mut queue = ReplyQueue::new();
        let blocker = queue.pending();
        let mget = queue.mget(4);
        queue.complete(mget, 2, Body::Bytes(b"$1\r\nc\r\n"));
        queue.complete(mget, 0, Body::Bytes(b"$1\r\na\r\n"));
        queue.complete(mget, 3, Body::Bytes(b"$-1\r\n"));
        queue.local().extend_from_slice(b"+after\r\n");
        queue.complete(mget, 1, Body::Bytes(b"$0\r\n\r\n"));
        assert_eq!(ready(&mut queue), "");

        queue.complete(blocker, 0, Body::Bytes(b"+first\r\n"));
        assert_eq!(
            ready(&mut queue),
            "+first\r\n*4\r\n$1\r\na\r\n$0\r\n\r\n$1\r\nc\r\n$-1\r\n+after\r\n"
        );
        assert!(queue.is_settled());
    }

    #[test]
    fn a_count_adds_up_its_parts() {
        let mut queue = ReplyQueue::new();
        let del = queue.count(3);
        queue.complete(del, 1, Body::Counted(true));
        queue.complete(del, 0, Body::Counted(false));
        assert_eq!(ready(&mut queue), "");
        queue.complete(del, 2, Body::Counted(true));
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
            queue.complete(dbsize, 0, Body::Stats(stats));
        }
        assert_eq!(ready(&mut queue), "");
        queue.complete(blocker, 0, Body::Bytes(b"+first\r\n"));
        assert_eq!(ready(&mut queue), "+first\r\n:42\r\n");
        assert!(queue.is_settled());
    }

    #[test]
    fn a_gather_at_the_front_releases_what_follows() {
        let mut queue = ReplyQueue::new();
        let mget = queue.mget(1);
        let del = queue.count(1);
        queue.complete(del, 0, Body::Counted(true));
        queue.complete(mget, 0, Body::Bytes(b"$-1\r\n"));
        assert_eq!(ready(&mut queue), "*1\r\n$-1\r\n:1\r\n");
    }
}
