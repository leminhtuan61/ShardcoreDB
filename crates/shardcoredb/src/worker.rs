//! The event loop of one thread: one io_uring, one listening socket, one
//! shard, no async runtime.
//!
//! I/O model (needs Linux 6.0 or later):
//!
//! - **Multishot accept**: one request on the listening socket produces a
//!   completion per incoming connection. Every thread listens on the same
//!   port with `SO_REUSEPORT`, and the kernel spreads connections over them;
//!   a connection stays with the thread that accepted it.
//! - **Multishot receive with a provided buffer ring**: one request per
//!   connection; the kernel picks a buffer from the thread's [`BufRing`] for
//!   each chunk of data and names it in the completion. The buffer is parsed
//!   in place and handed back before the next completion is handled, so
//!   buffers are only ever held within one loop iteration.
//! - **Batched send**: replies are appended to a per-connection output
//!   buffer; at the end of the iteration each connection with output gets at
//!   most one send request. Pipelined requests therefore share one send.
//! - **Deferred task running** (Linux 6.1; cooperative on 6.0): the kernel's
//!   work for a completion is queued for this thread and run in one batch
//!   when it enters the kernel to wait, not whenever data arrives.
//! - **One submit per iteration**: all requests queued during an iteration
//!   are submitted by the single `io_uring_enter` call that also waits for
//!   the next completions. (The only exception is a full submission queue,
//!   which forces an early submit.)
//!
//! # Work from other threads
//!
//! Requests for keys of another shard, and their results, travel in
//! [`Batch`]es over single-producer/single-consumer rings, one ring per
//! ordered pair of threads (see [`dispatch`](crate::dispatch)). One loop
//! iteration is:
//!
//! 1. submit queued requests and wait for completions;
//! 2. handle the completions: parse and dispatch what was received;
//! 3. drain the incoming rings: deliver results to connections and execute
//!    the operations other threads sent;
//! 4. queue a send for every connection that has replies ready (but see
//!    "Replies to a pipeline" below);
//! 5. hand the batches filled in steps 2 and 3 to their threads.
//!
//! Between steps 3 and 4 the thread also spends a bounded amount of time on
//! looking for expired keys in its shard, and on the snapshot of its shard
//! if one is being taken (see below).
//!
//! So ring work and I/O are interleaved, each thread hands over at most one
//! batch per destination and iteration, and a full ring never blocks: the
//! batch stays open, keeps growing and is offered again next time round.
//!
//! A batch that has been emptied keeps its memory, and the thread keeps
//! such batches to hand over again, so that steady traffic allocates
//! nothing. A thread that goes round more often than another hands it more
//! batches than it is handed, one per iteration against one for several, so
//! the batches would all end up with the slower thread, which frees what
//! it has no room for, while the faster one allocates new ones and grows
//! them again. So a thread counts, for every other thread, the batches it
//! was handed and has not handed one back for, and puts that many emptied
//! ones into the next batch for that thread ([`Batch::returned_mut`]),
//! once the thread has taken everything handed to it before.
//!
//! What a thread holds of emptied batches is bounded in number and in
//! bytes ([`MAX_SPARE_BATCHES`], [`MAX_SPARE_BYTES`]), counting the ones
//! it has put into a batch until it sees that batch taken: a batch has
//! room for the most it has carried, which for results is everything one
//! iteration had for the connections of one thread, and on a replicated
//! shard everything one turn of the log released for them.
//!
//! # Sleeping and waking
//!
//! A thread with nothing to do blocks in `io_uring_enter`. To be woken by
//! ring work as well as by I/O, each thread owns an eventfd and keeps a read
//! on it queued in its io_uring: a write to the eventfd then completes that
//! read and ends the wait like any other completion. A thread that hands
//! over a batch writes to the destination's eventfd only if the destination
//! announced that it is going to sleep, so busy threads exchange batches
//! without any system call; [`Waker`](crate::sys::Waker) describes the
//! handshake that makes this free of lost wake-ups.
//!
//! Optionally (`Config::spin`) a thread that is waiting for results from
//! other threads polls its rings for a bounded time before blocking, which
//! trades CPU for skipping one sleep and wake-up per round trip. The poll
//! also ends as soon as the kernel has completions for the thread to reap
//! (the ring is set up to say so in memory the thread can read), so a
//! thread that polls for results does not keep its own connections waiting.
//!
//! # Turns
//!
//! What a connection may have handled in one iteration, its *turn*, is
//! limited: [`TURN_BYTES`] of input, each command counted as
//! [`COMMAND_COST`] bytes more, and the command that reaches the limit is
//! the last. A connection that has used up its turn is stopped: what is
//! left of its input is kept, unparsed, in its [`Session`], and its receive
//! is cancelled. The iteration goes on with the other connections, sends
//! the replies there are, and the next one begins the connection's next turn
//! ([`Worker::take_turns`]); the thread does not sleep before. A connection
//! that sends less than a turn per iteration never notices.
//!
//! That alone is not enough, because the kernel hands out the receive
//! buffers: a multishot receive goes on for as long as its socket has data
//! and there are buffers, so one connection can take all of them, and the
//! receives of the others end with `ENOBUFS`. So a connection that was
//! stopped with its receive going on, or was refused a buffer, next
//! receives one buffer only ([`NextRecv`]), and goes back to the multishot
//! receive when a buffer comes back that is not full: its socket is empty.
//! And the receives of an iteration are queued at its end and in order:
//! those that were refused a buffer, the others for one buffer, the
//! multishot receives ([`Worker::arm_receives`]). The kernel starts
//! requests in the order in which they were queued, and before it goes on
//! with receives that wait for data. So up to as many connections as there
//! are buffers can be refused in one iteration, and all of them get a
//! buffer in the next.
//!
//! # Lost wake-ups
//!
//! Kernels before the repair can lose the wake-up of a multishot request,
//! and what has arrived then stays in its socket. So a connection from which
//! something was received is looked at once when it has become quiet
//! ([`Worker::look_at_quiet`]), and the listening socket likewise; the
//! module [`looks`] describes the fault and the way round it. The other
//! requests that wait for something do not need it: the read of the eventfd
//! by which other threads wake this one, the receives of one buffer, and the
//! sends are requests for one completion, which leave the wait queue at the
//! first wake-up and ask the file again when they are made anew.
//!
//! # Replies to a pipeline
//!
//! The requests of one pipeline can go to several threads, and their results
//! come back thread by thread, in different loop iterations. Sending what
//! is ready after each of them would cost a send, and the client a read,
//! per thread involved. So the ready replies of a connection are held back
//! while replies to requests that were received before them or along with
//! them are still missing ([`ReplyQueue::hold_back`]), and all go out in
//! one send. The wait has two limits: a connection with [`HOLD_BYTES`] of
//! replies ready sends them, and so does one that has waited for about
//! [`HOLD_MS`] milliseconds, which only happens when another thread is held
//! up (by a snapshot waiting for the disk, say) or the missing reply is that
//! of a `SAVE`. While replies are held back the thread sleeps for at most
//! [`HOLD_WAIT`], so the second limit holds on an otherwise idle thread
//! too. Requests that arrive during the wait do not prolong it, and a
//! connection whose requests are all for its own thread's shard never
//! waits.
//!
//! # Expiry
//!
//! The time is read once per iteration and every command executed in that
//! iteration sees it. A command that finds an expired key removes it on the
//! spot. Keys that expire and are never asked for again are found by a sweep:
//! at most once per millisecond the thread looks at [`SWEEP_SLOTS`] slots of
//! its shard's index, continuing where the previous step stopped, and
//! removes the expired keys among them. There is no table of keys with
//! deadlines and no timer per key; the sweep just walks the index round and
//! round.
//!
//! A thread whose shard holds keys with a deadline does not block
//! indefinitely: its wait for completions is given a timeout, so that the
//! sweep also advances while no client is talking to it. A shard without
//! such keys is not swept, and its thread sleeps until there is work.
//!
//! # Cleaning the log
//!
//! Deleted, replaced and expired items leave dead bytes in the shard's log.
//! While there are enough of them to be worth collecting, every iteration
//! runs one step of the log cleaner, which looks at [`CLEAN_BYTES`] of the
//! log, copies what is still in use out of a segment and gives the
//! segment's memory back; the thread does not go to sleep until the cleaner
//! is done. Otherwise a step runs at most once per millisecond, and all it
//! does is look for segments in which every item has expired.
//!
//! The step is fixed, the amount of garbage an iteration produces is not:
//! one iteration executes up to a turn of every connection. With a
//! memory limit the log can therefore fill up with garbage. A write that
//! finds it full runs the cleaner itself until a segment is free
//! ([`Shard::set`]) and is refused only if there is nothing to reclaim.
//!
//! # Snapshots
//!
//! While a snapshot is being taken, an iteration may serialize a bounded
//! part of the shard, and keeps one file write going on the ring
//! ([`Shard::tick`]). How much of the thread's time that takes is paced: an
//! idle thread does not sleep as long as there is more to serialize, a busy
//! one gives it a small share of its time and otherwise sleeps at most
//! until the next part is due ([`Shard::snapshot_wait`]). The file
//! operations are requests on this ring like the socket operations, so the
//! loop itself never waits for the disk. When writes copy keys faster than
//! the disk takes them, a connection is stopped in front of its next write,
//! the way a client that does not read is paused (see below), and goes on
//! when the disk has caught up ([`Worker::resume_writes`]); reads go on.
//! [`persist`] describes that, the one case
//! in which a thread does wait for writes of its own, and how the files
//! come about; [`dispatch`](crate::dispatch) says what a snapshot contains.
//!
//! At startup, before the thread accepts connections, it loads the keys of
//! its shard from the snapshot directory, if there is a snapshot.
//!
//! [`persist`]: crate::persist
//!
//! # Clients that do not read
//!
//! Replies wait in memory until the client's socket takes them, so a client
//! that sends requests and does not read would make its connection's buffers
//! grow without end. Two limits prevent that ([`OutputLimits`]):
//!
//! - A connection whose pending output reaches the soft limit is *paused*:
//!   the requests it has sent are not parsed any further, and its multishot
//!   receive is cancelled, so that what the client goes on sending stays in
//!   the kernel's socket buffer and TCP flow control stops the client. What
//!   had already been received when the pause began (the rest of the buffer
//!   being parsed, and data the kernel delivered before the cancellation
//!   took effect) is kept, unparsed, in the connection's [`Session`]. When
//!   the output has drained to half the limit, those requests are taken up
//!   where parsing stopped and the receive is armed again. Nothing is
//!   dropped or reordered: pausing only delays the parsing of requests, and
//!   every request parsed is answered as usual.
//! - A connection that nevertheless holds more replies than the hard limit
//!   is closed, and its replies are dropped.
//!
//! Pending output is checked after every request, and once more for every
//! connection whose state changed in an iteration. It includes an estimate
//! for the results the connection is waiting for from other threads, and
//! their number has a limit of its own, so a paused connection has a bounded
//! number of operations in the batches and rings between threads as well.
//!
//! The hard limit is not left for the end of an iteration, which can bring
//! any number of replies: a connection that is not paused has as many
//! results outstanding as its client has sent requests for, and its input
//! can come in many receive buffers at once. It is looked at after every
//! request, after every result of another thread, and when the input of a
//! receive buffer has been parsed, so a connection is given up holding the
//! limit and one reply more at most.
//!
//! On a replicated shard every command on a key is a result the connection
//! waits for, and one turn of the log can bring the results of all the
//! commands a connection has sent. So a new connection is charged the soft
//! limit for each of them until it has seen how long they are
//! ([`ReplyQueue::with_quick_estimate`]), and requests that a paused
//! connection hands in when it goes on, which is at the end of an
//! iteration, keep the thread from sleeping before the shard has seen them.
//!
//! # Connection lifetime
//!
//! A connection slot is released only when none of its requests is
//! outstanding in the kernel and no result is outstanding on another thread,
//! so neither a completion nor a result ever refers to a reused slot, and an
//! in-flight send buffer is never freed. A connection that fails or is closed
//! by its peer while results are outstanding lingers, without its socket
//! being read or written, until they have come back.
//!
//! # A replicated shard
//!
//! On a server started with `--peers` the commands on keys wait for the
//! shard's log, and the loop does a few things more in every iteration;
//! see the child module `replicated` (only with the feature
//! `replication`). A server that is not replicated runs none of it.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::io;
use std::mem;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd};
use std::ptr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use io_uring::{IoUring, cqueue, opcode, squeue, types};
use shardcoredb_resp::{Parser, Request, encode};
use shardcoredb_spsc::{Consumer, Producer};
use shardcoredb_storage::snapshot::Entry;
use shardcoredb_storage::{Engine, LoadError, ShardStore, StoreError};

use crate::bufring::BufRing;
use crate::command::Command;
use crate::dispatch::{Batch, Dispatcher, SHARD_LAYOUT};
use crate::info::{ServerState, unix_time_ms};
use crate::persist::{Shard, SnapshotDir, is_retryable};
use crate::replies::{Body, OutputLimits, ReplyQueue};
use crate::server::{Config, Shared, StartError};
use crate::session::{Flow, Input, ProtocolError, Session};
use crate::snapshot::{self, Loaded, Manifest, SnapshotError};
use crate::sys;

mod looks;
#[cfg(feature = "replication")]
mod replicated;

use looks::{LISTENER, Looks};

/// Preferred submission queue size. Requests beyond this within one
/// iteration force an early submit, so this bounds batching, not the number
/// of connections.
pub(crate) const SQ_ENTRIES: u32 = 1024;
/// Completion queue entries per submission queue entry. Multishot requests
/// complete without a matching submission, so the completion queue is larger
/// than the submission queue; anything beyond it is kept by the kernel in
/// its overflow list, not dropped.
const CQ_PER_SQ: u32 = 8;
/// Smallest submission queue tried when the kernel cannot allocate the ring.
const MIN_SQ_ENTRIES: u32 = 32;
/// Buffer group id of the receive buffer ring.
const RECV_GROUP: u16 = 0;
/// An idle connection does not keep output buffers larger than this, and an
/// emptied batch larger than this is not kept for reuse.
const MAX_IDLE_CAPACITY: usize = 1024 * 1024;
/// Emptied batches kept for reuse.
const MAX_SPARE_BATCHES: usize = 64;
/// What the emptied batches of a thread may have allocated together, those
/// it keeps and those it is handing back: room for sixteen of the largest
/// that are kept. A batch keeps the size of the most it has carried, and one
/// iteration can put hundreds of kilobytes of results into one, so the
/// number alone would let a thread keep 64 MiB that it has no use for. It
/// is not less because a thread needs, between taking what the others
/// handed it and handing over its own, a batch for every one it takes, and
/// with values of a few kilobytes and a hundred pipelines those are of half
/// a megabyte each: with room for four of them, batches were freed and
/// grown again all the time.
const MAX_SPARE_BYTES: usize = 16 * MAX_IDLE_CAPACITY;

/// Slots of the shard's index one sweep step looks at.
///
/// A step runs at most once per millisecond, on the event loop, between two
/// rounds of serving clients, so this bounds both the latency a step adds
/// (1024 slots are at most 1024 item headers read, tens of microseconds even
/// when none is cached) and the rate of the sweep (at most a million slots
/// per second and shard, which walks a shard of a million keys about once a
/// second; an idle thread, woken by a timer for every step, gets through
/// fewer).
const SWEEP_SLOTS: usize = 1024;
/// Bytes of the shard's log one step of the cleaner looks at.
///
/// A step runs on the event loop, between two rounds of serving clients:
/// in every iteration while the cleaner has garbage to collect, and
/// otherwise at most once per millisecond, to look for log segments in
/// which everything has expired. 64 KiB are at most 1024 entries to look up
/// in the index and at most 64 KiB to copy (one item more at the end), so a
/// step is of the order of the expiry sweep's. A thread whose cleaner has
/// work does not go to sleep, so an idle shard is cleaned as fast as one
/// core can do it, and a busy one at one step per round of requests.
const CLEAN_BYTES: usize = 64 * 1024;
/// How long an idle thread sleeps before the next sweep step when the last
/// step found expired keys: there are probably more, so the sweep keeps its
/// full rate of one step per millisecond.
const SWEEP_BUSY_WAIT: Duration = Duration::from_millis(1);
/// How long an idle thread sleeps before the next sweep step when the last
/// step found nothing. Waking up a thousand times a second to find nothing
/// would be a waste, so an idle sweep slows down to 50 steps per second
/// until a step finds something again.
const SWEEP_IDLE_WAIT: Duration = Duration::from_millis(20);

/// Input of one connection that is handled in one iteration, each command
/// counted as [`COMMAND_COST`] bytes more: 1 MiB or 4096 commands, whichever
/// comes first, and the command that reaches the limit is handled whole.
///
/// This is what one connection can add to the time another one waits for
/// its next reply, per iteration: of the order of a millisecond. A pipeline
/// of a thousand small commands is well below it, so that it is neither
/// split nor costs a request to cancel its receive.
const TURN_BYTES: u32 = 1024 * 1024;
/// What a command counts for in a turn on top of its bytes.
const COMMAND_COST: u32 = TURN_BYTES / 4096;

/// Ready replies of a connection are not held back for the rest of their
/// pipeline once there are this many bytes of them.
const HOLD_BYTES: usize = 16 * 1024;
/// How long replies may be held back for the rest of their pipeline, in
/// milliseconds of the coarse clock: at least one millisecond less than
/// this, at most [`HOLD_WAIT`] more.
const HOLD_MS: u64 = 2;
/// How long a thread sleeps at most while it holds replies back.
const HOLD_WAIT: Duration = Duration::from_millis(1);

const OP_ACCEPT: u64 = 0;
const OP_RECV: u64 = 1;
const OP_SEND: u64 = 2;
const OP_WAKE: u64 = 3;
// 4 is `persist::OP_FILE`.
const OP_CANCEL: u64 = 5;
// 6 to 10 are those of `peer`.
const OP_LOOK: u64 = 11;

/// `user_data` layout: operation in the high half, connection slot in the low
/// half.
fn user_data(op: u64, slot: u32) -> u64 {
    (op << 32) | u64::from(slot)
}

/// Who runs the kernel's completion work of a thread's ring (receiving
/// into a buffer, posting a completion), and when.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TaskRun {
    /// `IORING_SETUP_DEFER_TASKRUN` (Linux 6.1): the thread runs it itself,
    /// in batches, when it enters the kernel to reap completions. Nothing
    /// interrupts the thread while it works in user space.
    Deferred,
    /// `IORING_SETUP_COOP_TASKRUN`: the work is queued on the thread and
    /// run the next time it enters the kernel; the fallback on Linux 6.0.
    Cooperative,
}

impl TaskRun {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Deferred => "deferred",
            Self::Cooperative => "cooperative",
        }
    }
}

/// Everything a thread needs to start; built by `Server::start`.
pub(crate) struct Setup {
    pub id: usize,
    pub listener: TcpListener,
    /// The receiving end of the ring from each other thread, with the
    /// number of that thread.
    pub inboxes: Vec<(usize, Consumer<Batch>)>,
    /// The sending end of the ring to each thread; `None` for this thread.
    pub outboxes: Vec<Option<Producer<Batch>>>,
    pub shared: Arc<Shared>,
    pub state: Arc<ServerState>,
    /// Where snapshots go, if the server takes any.
    pub snapshot_dir: Option<Arc<SnapshotDir>>,
    /// The snapshot found there at startup, to load this shard from.
    pub manifest: Option<Arc<Manifest>>,
    /// What the shards of a replicated server know of each other; `None`
    /// on a server that is not replicated.
    #[cfg(feature = "replication")]
    pub view: Option<Arc<crate::cluster::NodeStatus>>,
    /// The socket this thread listens on for the same thread of the other
    /// nodes; `None` on a server that is not replicated, or is alone.
    #[cfg(feature = "replication")]
    pub peer_listener: Option<std::net::TcpListener>,
}

/// Something a thread keeps for reuse once it is emptied, with the heap
/// memory it holds on to.
trait Reusable: Default {
    fn allocated(&self) -> usize;
}

impl Reusable for Batch {
    fn allocated(&self) -> usize {
        self.allocated_bytes()
    }
}

/// Emptied batches, kept so that steady traffic allocates nothing: a thread
/// takes one for every batch it hands over and puts back the ones it is
/// handed. Those it was handed by a thread beyond the ones it handed that
/// thread go back to it, inside the next batch for it.
///
/// What is kept and what is on its way back is bounded together, in number
/// and in bytes ([`MAX_SPARE_BATCHES`], [`MAX_SPARE_BYTES`]); a batch
/// beyond either is freed.
struct Spare<T = Batch> {
    kept: Vec<T>,
    /// What `kept` have allocated together.
    bytes: usize,
    /// For each thread, the batches it has handed this one less those it has
    /// been handed, by either counting the ones on their way back as well.
    /// Below zero the other thread is the one that owes: two threads that
    /// each hand over two batches at a time are even again after both have,
    /// and if the first two were forgotten, each of them would hand batches
    /// to the other that it needs itself.
    owed: Vec<isize>,
    /// For each thread, what the emptied batches have allocated that were
    /// put into a batch for it which it is not known to have taken.
    lent: Vec<usize>,
    /// The sum of `lent`.
    lent_bytes: usize,
}

impl<T: Reusable> Spare<T> {
    /// For a server of `threads` threads.
    fn new(threads: usize) -> Self {
        Self {
            kept: Vec::new(),
            bytes: 0,
            owed: vec![0; threads],
            lent: vec![0; threads],
            lent_bytes: 0,
        }
    }

    /// Keeps an emptied batch for reuse, or frees it: if it is larger than
    /// [`MAX_IDLE_CAPACITY`], if there are [`MAX_SPARE_BATCHES`] already, or
    /// if those kept and those on their way back would hold more than
    /// [`MAX_SPARE_BYTES`] with it.
    fn put(&mut self, batch: T) {
        let allocated = batch.allocated();
        if allocated <= MAX_IDLE_CAPACITY
            && self.kept.len() < MAX_SPARE_BATCHES
            && self.bytes + self.lent_bytes + allocated <= MAX_SPARE_BYTES
        {
            self.bytes += allocated;
            self.kept.push(batch);
        }
    }

    /// An empty batch: the one kept last, if any is kept.
    fn take(&mut self) -> T {
        let batch = self.kept.pop().unwrap_or_default();
        self.bytes -= batch.allocated();
        batch
    }

    /// Thread `from` has handed this one a batch.
    fn handed_by(&mut self, from: usize) {
        // No more than can be kept: a thread that is never handed anything
        // in return is not owed without end.
        self.owed[from] = (self.owed[from] + 1).min(MAX_SPARE_BATCHES as isize);
    }

    /// This thread has handed thread `to` a batch.
    fn handed_to(&mut self, to: usize) {
        self.owed[to] = (self.owed[to] - 1).max(-(MAX_SPARE_BATCHES as isize));
    }

    /// `true` if it matters whether thread `to` has taken everything that
    /// was handed to it: batches are on their way back to it, or it is owed
    /// more than the batch that is handed to it next.
    fn asks_about(&self, to: usize) -> bool {
        self.lent[to] > 0 || self.owed[to] > 1
    }

    /// Thread `to` has taken everything that was handed to it, and with it
    /// the batches that were on their way back: they are its own now.
    fn taken_by(&mut self, to: usize) {
        self.lent_bytes -= self.lent[to];
        self.lent[to] = 0;
    }

    /// Moves into `returned`, which travels with the batch handed to thread
    /// `to` next, the kept batches that `to` is owed beyond that one. Only
    /// once `to` has taken what was on its way before
    /// ([`taken_by`](Self::taken_by)), so that at most one batch for each
    /// thread carries some.
    fn give_back(&mut self, to: usize, returned: &mut Vec<T>) {
        debug_assert_eq!(self.lent[to], 0);
        while self.owed[to] > 1 && !self.kept.is_empty() {
            let batch = self.take();
            let allocated = batch.allocated();
            self.lent[to] += allocated;
            self.lent_bytes += allocated;
            self.owed[to] -= 1;
            returned.push(batch);
        }
    }
}

/// Whether a connection is stopped because its next request is a write and
/// the snapshot of a shard has too much waiting for the disk to take one: as
/// if paused, until the disk has caught up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiskHold {
    No,
    /// Stopped, and not in `Worker::disk_held` yet: `advance` puts it there.
    New,
    /// Stopped, and in `Worker::disk_held`.
    Listed,
}

/// How a connection receives next, in the order in which the receives of an
/// iteration are queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum NextRecv {
    /// One buffer, before all others: the last receive found none free.
    Refused,
    /// One buffer: there is probably more in the socket than that.
    One,
    /// As much as comes, until there is no free buffer (multishot).
    Many,
}

struct Conn {
    stream: TcpStream,
    session: Session,
    /// Replies, in request order; its ready buffer holds what has not been
    /// handed to the kernel yet.
    replies: ReplyQueue,
    /// The buffer being sent; `sending[..sent]` has been written to the
    /// socket. Must not be touched while `send_in_flight`: the kernel holds a
    /// pointer into it.
    sending: Vec<u8>,
    sent: usize,
    send_in_flight: bool,
    /// When the ready replies began to be held back for the rest of their
    /// pipeline, on the coarse clock.
    held_since_ms: Option<u64>,
    /// Listed in `Worker::holding`.
    holding: bool,
    /// The multishot receive is still active in the kernel.
    recv_armed: bool,
    /// A request to cancel the receive is on its way, and the receive has
    /// not ended yet.
    recv_cancelling: bool,
    /// What the next receive asks for.
    next_recv: NextRecv,
    /// What is left of the turn of this iteration; see [`TURN_BYTES`].
    turn_left: u32,
    /// The turn is used up: as if paused, until the next iteration.
    turn_over: bool,
    /// The pending output is over the soft limit: requests are neither read
    /// from the socket nor parsed until it has drained. Input that arrives
    /// anyway is held in `session`.
    paused: bool,
    /// The pause is counted in `INFO` (`clients_paused_for_output`).
    counted: bool,
    /// Whether the connection is stopped in front of a write.
    disk: DiskHold,
    /// The peer has closed its sending side. Seen while paused; the
    /// requests held are still to be answered.
    eof: bool,
    /// Stop reading and parsing; close once all replies have been sent. Set
    /// on end of stream, once every request received has been parsed, and
    /// after a protocol error.
    closing: bool,
    /// The connection failed; drop its replies and close.
    dead: bool,
    /// `shutdown` was called to terminate the receive.
    shut_down: bool,
    /// Queued in `Worker::dirty`.
    dirty: bool,
}

impl Conn {
    /// A connection that takes each result it waits for to be `estimate`
    /// bytes long until it has seen some; with `quick`, it lets go of
    /// that sooner ([`ReplyQueue::with_quick_estimate`]).
    fn new(stream: TcpStream, estimate: usize, quick: bool) -> Self {
        let replies = if quick {
            ReplyQueue::with_quick_estimate(estimate)
        } else {
            ReplyQueue::with_estimate(estimate)
        };
        Self {
            stream,
            session: Session::new(),
            replies,
            sending: Vec::new(),
            sent: 0,
            send_in_flight: false,
            held_since_ms: None,
            holding: false,
            recv_armed: false,
            recv_cancelling: false,
            next_recv: NextRecv::Many,
            turn_left: TURN_BYTES,
            turn_over: false,
            paused: false,
            counted: false,
            disk: DiskHold::No,
            eof: false,
            closing: false,
            dead: false,
            shut_down: false,
            dirty: false,
        }
    }

    /// Bytes handed to `sending` that the socket has not taken yet.
    fn unsent(&self) -> usize {
        self.sending.len() - self.sent
    }

    /// Gives the connection up if it holds more replies than the hard
    /// limit allows: it is dead from here on, and says why.
    fn give_up_over(&mut self, limits: &OutputLimits, state: &ServerState) {
        self.give_up_with(0, limits, state);
    }

    /// [`give_up_over`](Self::give_up_over) with `more` bytes that are
    /// about to be added to the replies.
    fn give_up_with(&mut self, more: usize, limits: &OutputLimits, state: &ServerState) {
        if self.dead || !limits.is_exceeded(&self.replies, self.unsent() + more) {
            return;
        }
        let peer = self
            .stream
            .peer_addr()
            .map_or_else(|_| "unknown address".to_owned(), |addr| addr.to_string());
        eprintln!(
            "shardcoredb: closing the connection from {peer}: {} bytes of replies are \
             waiting to be read by the client, more than the hard limit of {} bytes \
             (--output-buffer-hard-limit)",
            self.replies.buffered() + self.unsent() + more,
            limits.hard,
        );
        state.client_overflowed();
        self.dead = true;
    }

    /// Supplies the result of another thread for the reply slot `slot`, and
    /// gives the connection up if it makes its replies too long.
    fn deliver(&mut self, slot: u64, body: Body<'_>, limits: &OutputLimits, state: &ServerState) {
        // Before they are copied, if they can be as long as the limit.
        let more = self.replies.added_by(slot, &body);
        if more > 0 {
            self.give_up_with(more, limits, state);
            self.let_go();
        }
        self.replies.complete(slot, body);
        self.give_up_over(limits, state);
        self.let_go();
    }

    /// Gives up the replies of a connection that is dead. Once, not for
    /// every result that is still to come: it looks at every slot.
    fn let_go(&mut self) {
        if self.dead && !self.replies.is_abandoned() {
            self.replies.abandon();
        }
    }

    /// No requests are taken from this connection for now.
    fn stopped(&self) -> bool {
        self.paused || self.disk != DiskHold::No || self.turn_over
    }

    /// Pauses the connection for its pending output, or lets it go on,
    /// whatever it was stopped for.
    fn set_paused(&mut self, paused: bool, state: &ServerState) {
        if !paused {
            self.disk = DiskHold::No;
            self.turn_over = false;
        }
        if self.paused != paused {
            self.paused = paused;
            // One that only waits for the replies to its earlier commands
            // is not reported as paused for its output.
            if paused {
                self.counted = !self.replies.waits_for_replies();
            }
            if self.counted {
                state.client_paused(paused);
            }
        }
    }

    /// Parses the input held in the session followed by `data`, and
    /// dispatches the requests, until the input is used up, the pending
    /// output is over the limit (which pauses the connection) or its turn
    /// is over. What is not parsed stays in the session.
    fn feed(
        &mut self,
        slot: u32,
        data: &[u8],
        dispatcher: &mut Dispatcher<Shard>,
        parser: &mut Parser,
        limits: &OutputLimits,
        state: &ServerState,
    ) {
        // Which of the two ways a request goes is decided once for all the
        // requests of this input, not for each of them.
        #[cfg(feature = "replication")]
        if dispatcher.is_replicated() {
            // Nothing is looked ahead at: a replicated shard reads its
            // store when the log lets a command run, and starts loading
            // what the command reads then.
            return self.feed_with::<false>(
                slot,
                data,
                dispatcher,
                parser,
                limits,
                state,
                Dispatcher::dispatch_on_node,
            );
        }
        self.feed_with::<true>(
            slot,
            data,
            dispatcher,
            parser,
            limits,
            state,
            Dispatcher::dispatch,
        );
        // Here and not when the iteration is over: one iteration can bring
        // the input of this connection in many receive buffers, and each
        // of them would add the reply to its first request. (A replicated
        // shard answers no command on a key here.)
        self.give_up_over(limits, state);
    }

    /// [`feed`](Self::feed), with the function of the dispatcher that
    /// takes a request. With `AHEAD`, what the requests of a pipeline read
    /// is started loading before they are dispatched.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    fn feed_with<const AHEAD: bool>(
        &mut self,
        slot: u32,
        data: &[u8],
        dispatcher: &mut Dispatcher<Shard>,
        parser: &mut Parser,
        limits: &OutputLimits,
        state: &ServerState,
        dispatch: impl Fn(&mut Dispatcher<Shard>, u32, &mut ReplyQueue, Request<'_, '_>, &[u8]),
    ) {
        let unsent = self.unsent();
        let replies = &mut self.replies;
        // Only looked up now and then: the few writes that slip through
        // right after a snapshot has begun do no harm.
        let mut saving = AHEAD && state.saving();
        let mut held = false;
        // Input is charged to the turn in which it was received, and what
        // was kept from an earlier turn when it is handled.
        let kept = data.is_empty();
        let received = u32::try_from(data.len()).unwrap_or(u32::MAX);
        let mut turn_left = self.turn_left.saturating_sub(received);
        let handle = |input: Input<'_, '_, '_>| match input {
            Input::Request(request, raw) => {
                if AHEAD && saving && writes_wait(dispatcher, state) && is_write(&request, replies)
                {
                    held = true;
                    return Flow::Again;
                }
                dispatch(dispatcher, slot, replies, request, raw);
                let bytes = if kept { raw.len() } else { 0 };
                let bytes = u32::try_from(bytes).unwrap_or(u32::MAX);
                turn_left = turn_left.saturating_sub(bytes.saturating_add(COMMAND_COST));
                // Beyond the hard limit the connection is about to be closed
                // (by `advance`): no point in taking more of its requests.
                if limits.is_over(replies, unsent) || limits.is_exceeded(replies, unsent) {
                    if replies.take_again() {
                        Flow::Again
                    } else {
                        Flow::Stop
                    }
                } else if turn_left == 0 {
                    Flow::Stop
                } else {
                    Flow::Continue
                }
            }
            Input::Ahead(keys) => {
                saving = AHEAD && state.saving();
                dispatcher.prefetch(keys);
                Flow::Continue
            }
        };
        let fed = if AHEAD {
            self.session.feed_ahead(data, parser, handle)
        } else {
            self.session.feed_once(data, parser, handle)
        };
        self.turn_left = turn_left;
        match fed {
            Ok(()) => {
                let over = limits.is_over(&self.replies, unsent);
                self.set_paused(over, state);
                self.disk = if held { DiskHold::New } else { DiskHold::No };
                // Stopped for one reason at a time: each has its own way
                // to go on, and all of them begin a new turn.
                self.turn_over = turn_left == 0 && !over && !held;
                // The end of the stream was seen while requests were held
                // back, and now the last of them has been parsed.
                if self.eof && !self.stopped() {
                    self.closing = true;
                }
            }
            Err(ProtocolError(message)) => {
                // Queued behind the replies to the requests that came
                // before the invalid one.
                encode::error(self.replies.local(), &message);
                self.closing = true;
                self.set_paused(false, state);
            }
        }
    }
}

/// `true` while no write is to be taken from a client, because the snapshot
/// of a shard, this thread's or another's, has too much waiting for the
/// disk.
#[inline]
fn writes_wait(dispatcher: &Dispatcher<Shard>, state: &ServerState) -> bool {
    dispatcher.store().behind_disk() || state.any_shard_behind()
}

/// `true` if the request can change a key. In a transaction only `EXEC` can,
/// if one of the commands queued can.
#[cold]
fn is_write(request: &Request<'_, '_>, replies: &mut ReplyQueue) -> bool {
    let Some(name) = request.name() else {
        return false;
    };
    if let Some(queued) = replies.queued() {
        return queued.writes && name.eq_ignore_ascii_case(b"EXEC");
    }
    Command::parse(name).is_some_and(|command| {
        !command.is_read()
            && !matches!(
                command,
                Command::Ping | Command::Hello | Command::Introspect | Command::Client
            )
    })
}

pub(crate) struct Worker {
    id: usize,
    listener: TcpListener,
    /// Receive buffers. Leaked on purpose: the kernel may write into them
    /// until the ring is completely torn down, which happens asynchronously
    /// after the ring's file descriptor is closed, so there is no point at
    /// which freeing them is known to be safe.
    bufs: &'static mut BufRing,
    conns: Vec<Option<Conn>>,
    free_slots: Vec<u32>,
    live_conns: usize,
    /// Connections whose state changed in this iteration.
    dirty: Vec<u32>,
    /// Connections whose ready replies are being held back for the rest of
    /// their pipeline.
    holding: Vec<u32>,
    /// Connections held back with a write until the disk has caught up with
    /// a snapshot, the one that has waited longest first.
    disk_held: VecDeque<u32>,
    /// Connections whose turn was over in the last iteration: the next one
    /// takes them up again.
    turns: Vec<u32>,
    /// Connections whose receive is to be queued at the end of this
    /// iteration.
    arming: Vec<u32>,
    /// The sockets that are still to be looked at for input whose wake-up
    /// the kernel has lost.
    looks: Looks,
    /// What this thread has told the others about its shard:
    /// [`Shard::behind_disk`].
    behind_disk: bool,
    /// The time of this iteration, in milliseconds.
    now_ms: u64,
    /// Shared by all connections: the parser keeps no per-connection state.
    parser: Parser,
    /// This thread's shard and the routing of its requests. The shard also
    /// holds the thread's io_uring and the completions copied out of it
    /// that are waiting to be handled; see [`Shard`].
    dispatcher: Dispatcher<Shard>,
    inboxes: Vec<(usize, Consumer<Batch>)>,
    outboxes: Vec<Option<Producer<Batch>>>,
    /// Emptied batches, kept so that steady traffic allocates nothing, and
    /// the count of those to hand back to each thread.
    spare: Spare,
    /// A batch could not be handed over because its ring was full.
    backlog: bool,
    shared: Arc<Shared>,
    /// The counts of connections that `INFO` reports.
    state: Arc<ServerState>,
    /// When a connection is paused and when it is given up.
    limits: OutputLimits,
    /// Where the kernel puts the eventfd counter when the wake-up read
    /// completes. Leaked for the same reason as `bufs`, and never read.
    wake_buf: *mut u64,
    accept_armed: bool,
    /// Accepting is suspended after running out of file descriptors or
    /// memory; it resumes when a connection closes.
    accept_paused: bool,
    /// How long to poll the rings before blocking while results from other
    /// threads are outstanding.
    spin: Duration,
    /// The time of the last sweep step, in milliseconds.
    swept_at_ms: u64,
    /// The last sweep step removed expired keys.
    sweep_found: bool,
    /// The time of the last step of the log cleaner, in milliseconds.
    cleaned_at_ms: u64,
    /// The last step of the log cleaner left work to do right away.
    clean_pending: bool,
    /// How long replies may be held back for the rest of their pipeline,
    /// in milliseconds; see [`HOLD_MS`]. 0: they never are.
    hold_ms: u64,
    /// What a new connection takes the size of a result to be that it
    /// waits for; see [`ReplyQueue::with_estimate`].
    result_estimate: usize,
    /// Nearly every result of a connection is one it waits for; see
    /// [`ReplyQueue::with_quick_estimate`].
    quick_estimate: bool,
    /// Requests of a connection that had been paused were taken at the
    /// end of the iteration, after the place where a replicated shard
    /// looks at what it was handed: it must look again before it sleeps.
    #[cfg(feature = "replication")]
    fed_late: bool,
    /// What the loop of a replicated shard keeps; `None` on a server that
    /// is not replicated.
    #[cfg(feature = "replication")]
    replication: Option<Box<replicated::Replication>>,
}

impl Worker {
    /// Sets up the ring and loads the shard from the snapshot directory, if
    /// there is a snapshot. Must be called on the thread that will run the
    /// loop: the ring only accepts submissions from the thread that created
    /// it.
    ///
    /// What [`new`](Self::new) can refuse for a reason that has nothing to
    /// do with what the server stores: receive buffers that cannot be asked
    /// for, and an io_uring that cannot be set up here. A server that would
    /// write before its threads start asks first.
    #[cfg(feature = "replication")]
    pub fn check(config: &Config) -> Result<(), StartError> {
        BufRing::check(config.recv_buffers, config.recv_buffer_size)
            .map_err(StartError::InvalidConfig)?;
        build_ring(config.exact_queue_size)
            .map(|_| ())
            .map_err(StartError::Uring)
    }

    /// Returns the worker and what it loaded.
    pub fn new(setup: Setup, config: &Config) -> Result<(Self, Loaded), StartError> {
        let bufs = BufRing::new(config.recv_buffers, config.recv_buffer_size)
            .map_err(StartError::InvalidConfig)?;
        let (ring, sq_entries, task_run) =
            build_ring(config.exact_queue_size).map_err(StartError::Uring)?;
        setup.state.set_task_run(task_run.name());
        if sq_entries != SQ_ENTRIES {
            eprintln!(
                "shardcoredb: warning: thread {}: the kernel could not allocate io_uring queues \
                 of the preferred size ({SQ_ENTRIES} submission / {} completion entries); \
                 running with {sq_entries} / {}. This changes how much work is batched per \
                 system call, so do not take measurements in this state \
                 (--exact-queue-size turns it into a startup error).",
                setup.id,
                SQ_ENTRIES * CQ_PER_SQ,
                sq_entries * CQ_PER_SQ,
            );
        }

        let bufs: &'static mut BufRing = Box::leak(Box::new(bufs));
        // SAFETY: the ring memory is `entries` descriptors long and, being
        // leaked, stays valid for as long as the io_uring instance exists.
        unsafe {
            ring.submitter()
                .register_buf_ring_with_flags(
                    bufs.ring_addr() as u64,
                    bufs.entries(),
                    RECV_GROUP,
                    0,
                )
                .map_err(StartError::Uring)?;
        }

        let threads = setup.outboxes.len();
        let mut engine = match config.max_memory {
            0 => Engine::new(),
            // Every shard gets the same share, whatever its share of the
            // keys turns out to be.
            max_memory => Engine::with_memory_limit(max_memory / threads),
        };
        engine.set_eviction(config.max_memory_policy);
        let mut loaded = Loaded::default();
        if let (Some(dir), Some(manifest)) = (&setup.snapshot_dir, &setup.manifest) {
            let now_ms = unix_time_ms();
            let mut refused = None;
            let insert = |entry: Entry<'_>| {
                // The reader has checked the lengths: what is left to go
                // wrong is that there is no memory for the key. A server
                // that evicts keeps what fits of a snapshot that does not.
                if refused.is_none()
                    && let Err(error) = engine.load(entry, now_ms)
                {
                    refused = Some(error);
                }
            };
            loaded = snapshot::load_shard(
                dir.path(),
                manifest,
                setup.id,
                threads,
                SHARD_LAYOUT,
                now_ms,
                insert,
            )
            .map_err(StartError::Snapshot)?;
            // A snapshot that is served in part is worse than none.
            let refused = refused.or_else(|| engine.load_end().err());
            if let Some(error) = refused {
                let mut problem = format!("cannot load shard {}: {error}", setup.id);
                // If there is room for what was refused, it was not the
                // limit that refused it.
                if error == LoadError::Store(StoreError::OutOfMemory)
                    && config.max_memory > 0
                    && !engine.refused_fits()
                {
                    problem += &format!(
                        ": it holds more than its share of the memory limit, which is {} of {} \
                         bytes. With a higher --max-memory, or with fewer --threads, a share is \
                         larger",
                        config.max_memory / threads,
                        config.max_memory,
                    );
                }
                return Err(StartError::Snapshot(SnapshotError::new(
                    dir.path(),
                    problem,
                )));
            }
            let evicted = engine.eviction_stats().evicted_keys;
            if evicted > 0 {
                eprintln!(
                    "shardcoredb: thread {}: the snapshot does not fit into the memory limit: \
                     {evicted} of the {} keys of the shard were evicted while it was loaded",
                    setup.id, loaded.keys,
                );
            }
        }
        #[cfg_attr(not(feature = "replication"), allow(unused_mut))]
        let mut snapshot_dir = setup.snapshot_dir;
        // A replicated shard starts from its own newest snapshot.
        #[cfg(feature = "replication")]
        let mut restored = None;
        #[cfg(feature = "replication")]
        if let (Some(settings), Some(view)) = (&config.replication, &setup.view) {
            let first = &view.roster().first;
            let (store, dir, found) =
                replicated::restore(settings, first, setup.id, threads, config.max_memory)?;
            (engine, snapshot_dir, restored) = (store, Some(dir), Some(found));
        }
        let shard = Shard::new(engine, ring, setup.id, threads, snapshot_dir);
        let limits = OutputLimits::new(config.output_buffer_limit, config.output_buffer_hard_limit);
        let reply_limit = config.output_buffer_hard_limit;
        let mut worker = Self {
            id: setup.id,
            listener: setup.listener,
            bufs,
            conns: Vec::new(),
            free_slots: Vec::new(),
            live_conns: 0,
            dirty: Vec::new(),
            holding: Vec::new(),
            disk_held: VecDeque::new(),
            turns: Vec::new(),
            arming: Vec::new(),
            looks: Looks::default(),
            behind_disk: false,
            now_ms: 0,
            parser: Parser::new(),
            dispatcher: Dispatcher::with_state(setup.id, threads, shard, Arc::clone(&setup.state)),
            inboxes: setup.inboxes,
            outboxes: setup.outboxes,
            spare: Spare::new(threads),
            backlog: false,
            shared: setup.shared,
            state: setup.state,
            limits,
            wake_buf: Box::leak(Box::new(0u64)),
            accept_armed: false,
            accept_paused: false,
            spin: config.spin,
            swept_at_ms: 0,
            sweep_found: false,
            cleaned_at_ms: 0,
            clean_pending: false,
            hold_ms: HOLD_MS,
            result_estimate: limits.initial_estimate(),
            quick_estimate: false,
            #[cfg(feature = "replication")]
            fed_late: false,
            #[cfg(feature = "replication")]
            replication: None,
        };
        if !config.hot_keys {
            worker.dispatcher.set_hot_keys(None);
        }
        worker.dispatcher.set_reply_limit(reply_limit);
        #[cfg(feature = "replication")]
        if let (Some(settings), Some(view), Some(restored)) =
            (&config.replication, setup.view, restored)
        {
            // Opens the shard from its log; what it then holds is what was
            // "loaded".
            loaded.keys = worker.replicate(
                settings,
                view,
                setup.peer_listener,
                config.max_memory,
                restored,
            )?;
        }
        Ok((worker, loaded))
    }

    /// The thread's shard, which holds its io_uring.
    fn shard(&mut self) -> &mut Shard {
        self.dispatcher.store_mut()
    }

    /// Runs the event loop until the server is stopped (`Ok`) or an
    /// unrecoverable error occurs.
    pub fn run(&mut self) -> io::Result<()> {
        self.arm_accept()?;
        self.arm_wake()?;
        loop {
            if self.shared.stopping() {
                return Ok(());
            }
            // Do not block if there is something to do right away:
            // completions already reaped (a full submission queue forces an
            // early submit), a batch that did not fit into its ring, a
            // connection whose input waits for its next turn, a snapshot
            // with more to serialize or a block to write, or garbage in the
            // log to collect.
            let block = self.dispatcher.store().completions.is_empty()
                && !self.backlog
                && !self.clean_pending
                && self.turns.is_empty()
                && !self.dispatcher.store().busy()
                && !self.log_wants_loop()
                && !self.dispatcher.is_asked()
                && self.prepare_to_block();
            let result = match self.wait_limit().filter(|_| block) {
                // Keys with a deadline are stored, replies are being held
                // back, or the walk of a snapshot has used its share of the
                // thread: wake up in time for the next sweep step, to send
                // those replies, or to go on walking, even if nothing else
                // happens.
                Some(wait) => {
                    let timeout = types::Timespec::from(wait);
                    let args = types::SubmitArgs::new().timespec(&timeout);
                    self.shard().ring.submitter().submit_with_args(1, &args)
                }
                None => self.shard().ring.submit_and_wait(usize::from(block)),
            };
            if block {
                self.shared.wakers[self.id].end_sleep();
            }
            match result {
                Ok(_) => {}
                // EINTR: interrupted by a signal. EBUSY: the kernel wants
                // completions reaped before it accepts more submissions.
                // ETIME: the timeout of the wait ran out.
                Err(error) if is_retryable(&error) => {}
                Err(error) => return Err(error),
            }
            self.shard().reap();
            self.publish_backlog();
            let work = !self.shard().completions.is_empty();
            self.shard().note_iteration(block, work);
            // A coarse clock: read once per iteration, so every command
            // executed in it sees the same time and none of them pays for a
            // clock read.
            let now_ms = unix_time_ms();
            self.now_ms = now_ms;
            self.dispatcher.set_now_ms(now_ms);
            #[cfg(feature = "replication")]
            if self.replication.is_some() {
                self.begin_replicated()?;
            }

            let mut look = false;
            let mut batch = mem::take(&mut self.shard().completions);
            for (user_data, result, flags) in batch.drain(..) {
                let slot = user_data as u32;
                match user_data >> 32 {
                    OP_ACCEPT => self.on_accept(result, flags)?,
                    OP_RECV => self.on_recv(slot, result, flags),
                    OP_SEND => self.on_send(slot, result),
                    OP_WAKE => self.on_wake(result)?,
                    OP_CANCEL => self.on_cancel(slot, result),
                    OP_LOOK => look = true,
                    #[cfg(feature = "replication")]
                    crate::peer::OP_PEER_ACCEPT..=crate::peer::OP_PEER_CANCEL => {
                        self.on_peer((user_data, result, flags))?;
                    }
                    // Completions of file operations (`OP_FILE`) are handled
                    // by the shard when they are reaped.
                    op => unreachable!("completion for unknown operation {op}"),
                }
            }
            if self.shard().completions.is_empty() {
                // Keep the allocation for the next iteration.
                self.shard().completions = batch;
            }
            if look {
                // Once everything is known that was received.
                self.look_at_quiet()?;
            }

            self.take_turns();
            self.publish_backlog();
            self.drain_inboxes();
            #[cfg(feature = "replication")]
            if self.replication.is_some() {
                self.end_replicated()?;
            }
            self.sweep(now_ms);
            self.clean(now_ms);
            self.snapshot();
            self.publish_backlog();
            if self.dispatcher.is_asked() {
                self.describe_connections();
            }

            self.resume_writes()?;
            self.release_held(true);
            let mut dirty = mem::take(&mut self.dirty);
            for slot in dirty.drain(..) {
                self.advance(slot)?;
            }
            self.dirty = dirty;
            self.arm_receives()?;
            if self.shard().take_file_ops() {
                self.looks.closed();
            }
            self.arm_look()?;
            // Forget the connections that have just sent their replies, so
            // that they do not limit how long the thread may sleep.
            self.release_held(false);

            self.flush_outboxes();
        }
    }

    /// Decides whether the thread may block waiting for completions, and if
    /// so announces it to the other threads.
    fn prepare_to_block(&mut self) -> bool {
        if !self.spin.is_zero() && self.dispatcher.awaiting() > 0 {
            // Results are on their way: watch for them for a while before
            // paying for a sleep and a wake-up.
            let deadline = Instant::now() + self.spin;
            loop {
                // Work from another thread, or I/O of this thread's own
                // connections that the kernel has ready to be reaped: either
                // ends the wait, so that polling for results never keeps
                // the thread from its clients.
                if self.has_ring_work() || self.shard().ring.submission().taskrun() {
                    return false;
                }
                if Instant::now() >= deadline {
                    break;
                }
                std::hint::spin_loop();
            }
        }
        // The other half of this handshake is `Waker::wake_if_sleeping`,
        // called after publishing a batch: either that thread sees the flag
        // set here, or the check below sees its batch.
        let waker = &self.shared.wakers[self.id];
        waker.begin_sleep();
        if self.has_ring_work() || self.shared.stopping() {
            waker.end_sleep();
            return false;
        }
        true
    }

    /// One step of the expiry sweep, unless one was already done in this
    /// millisecond.
    ///
    /// The step is bounded by [`SWEEP_SLOTS`], not by the number of expired
    /// keys or the size of the shard, so the loop is never kept from its
    /// clients for long.
    fn sweep(&mut self, now_ms: u64) {
        if now_ms == self.swept_at_ms {
            return;
        }
        self.swept_at_ms = now_ms;
        self.sweep_found = self.dispatcher.sweep(SWEEP_SLOTS).removed > 0;
    }

    /// One step of the log cleaner: in every iteration while it has garbage
    /// to collect, and otherwise at most once per millisecond.
    ///
    /// The step is bounded by [`CLEAN_BYTES`], not by the amount of garbage
    /// or the size of the shard.
    fn clean(&mut self, now_ms: u64) {
        if !self.clean_pending && now_ms == self.cleaned_at_ms {
            return;
        }
        self.cleaned_at_ms = now_ms;
        self.clean_pending = self.dispatcher.clean(CLEAN_BYTES);
    }

    /// How long the thread may sleep at most: until the next sweep step is
    /// due, no longer than [`HOLD_WAIT`] while replies are held back,
    /// until the walk of a snapshot in progress may go on, and on a
    /// replicated shard until the next tick of its replication is due.
    /// `None` if nothing sets a limit.
    fn wait_limit(&self) -> Option<Duration> {
        // The disk of another thread's shard is looked at just as often: no
        // completion on this ring says that it has caught up.
        let disk = !self.disk_held.is_empty() && !self.behind_disk;
        let hold = (disk || !self.holding.is_empty()).then_some(HOLD_WAIT);
        [
            self.sweep_wait(),
            hold,
            self.dispatcher.store().snapshot_wait(),
            #[cfg(feature = "replication")]
            self.tick_wait(),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// `true` if the log of a replicated shard keeps the loop from
    /// sleeping; never on a server that is not replicated.
    #[inline]
    fn log_wants_loop(&self) -> bool {
        #[cfg(feature = "replication")]
        {
            self.replication.is_some() && self.replicated_wants_loop()
        }
        #[cfg(not(feature = "replication"))]
        {
            false
        }
    }

    /// Looks at the connections whose replies are being held back and
    /// forgets those that have sent them in the meantime. If `expire`, one
    /// that has waited long enough is queued for
    /// [`advance`](Self::advance), which sends what it has.
    fn release_held(&mut self, expire: bool) {
        if self.holding.is_empty() {
            return;
        }
        let now_ms = self.now_ms;
        let hold_ms = self.hold_ms;
        let mut holding = mem::take(&mut self.holding);
        holding.retain(|&slot| {
            // The connection may have been released, and its slot reused.
            let Some(conn) = self.conns.get_mut(slot as usize).and_then(Option::as_mut) else {
                return false;
            };
            match conn.held_since_ms {
                Some(since) if !expire || now_ms.abs_diff(since) < hold_ms => true,
                Some(_) => {
                    conn.holding = false;
                    if !conn.dirty {
                        conn.dirty = true;
                        self.dirty.push(slot);
                    }
                    false
                }
                // Its replies have been sent in the meantime.
                None => {
                    conn.holding = false;
                    false
                }
            }
        });
        self.holding = holding;
    }

    /// Tells the other threads whether the snapshot of this thread's shard
    /// has too much waiting for the disk to take a write.
    fn publish_backlog(&mut self) {
        let behind = self.dispatcher.store().behind_disk();
        if behind != self.behind_disk {
            self.behind_disk = behind;
            self.state.shard_behind(behind);
        }
    }

    /// Lets the connections that were held back with a write go on, one
    /// after the other for as long as the disk keeps up; one that is held
    /// back again queues behind the others.
    fn resume_writes(&mut self) -> io::Result<()> {
        for _ in 0..self.disk_held.len() {
            if writes_wait(&self.dispatcher, &self.state) {
                break;
            }
            let Some(slot) = self.disk_held.pop_front() else {
                break;
            };
            // The connection may have been released, and its slot reused.
            let Some(conn) = self.conns.get_mut(slot as usize).and_then(Option::as_mut) else {
                continue;
            };
            if conn.disk != DiskHold::Listed {
                continue;
            }
            // From here on it is like any connection that is paused:
            // `advance` lets it go on as soon as its output allows.
            conn.disk = DiskHold::No;
            conn.set_paused(true, &self.state);
            if !conn.dirty {
                self.advance(slot)?;
            }
        }
        Ok(())
    }

    /// Begins the next turn of the connections that had used up their last
    /// one. Every connection in the list is taken out of it and goes through
    /// [`advance`](Self::advance) in this iteration, which puts it back if
    /// its turn is over again.
    ///
    /// This is done after the completions, so that connections with new
    /// input come first, and before a replicated shard looks at what it was
    /// handed.
    fn take_turns(&mut self) {
        let mut turns = mem::take(&mut self.turns);
        for slot in turns.drain(..) {
            // The connection may have been released, and its slot reused.
            let Some(conn) = self.conns.get_mut(slot as usize).and_then(Option::as_mut) else {
                continue;
            };
            if !conn.turn_over {
                continue;
            }
            conn.turn_over = false;
            if !conn.dead && !conn.closing {
                conn.feed(
                    slot,
                    &[],
                    &mut self.dispatcher,
                    &mut self.parser,
                    &self.limits,
                    &self.state,
                );
            }
            self.mark_dirty(slot);
        }
        self.turns = turns;
    }

    /// How long the thread may sleep before the next sweep step is due, or
    /// `None` if the shard holds no key with a deadline.
    fn sweep_wait(&self) -> Option<Duration> {
        if self.dispatcher.store().expiring() == 0 {
            return None;
        }
        Some(if self.sweep_found {
            SWEEP_BUSY_WAIT
        } else {
            SWEEP_IDLE_WAIT
        })
    }

    /// One step of the snapshot in progress, if there is one, and the
    /// bookkeeping between the shard, which writes the files, and the
    /// dispatcher, which coordinates the shards.
    fn snapshot(&mut self) {
        self.shard().tick();
        if let Some(outcome) = self.shard().take_outcome() {
            let parts = self.shard().take_parts();
            self.state.add_snapshot_parts(parts);
            self.dispatcher.shard_saved(outcome);
        }
        // Only on the thread that received the `BGSAVE` or `SAVE`.
        if let Some(finished) = self.dispatcher.take_finished_save() {
            let previous = self.dispatcher.state().committed();
            self.shard().begin_commit(finished, previous);
        }
        if let Some(keys) = self.shard().take_committed() {
            let (reply, waiters) = self.dispatcher.save_committed(keys);
            for ticket in waiters {
                // The connection is still there: a slot is not released
                // while a reply is outstanding.
                let Some(conn) = self
                    .conns
                    .get_mut(ticket.conn as usize)
                    .and_then(Option::as_mut)
                else {
                    debug_assert!(false, "reply for a released connection");
                    continue;
                };
                conn.replies.complete(ticket.slot, Body::Bytes(reply));
                if !conn.dirty {
                    conn.dirty = true;
                    self.dirty.push(ticket.conn);
                }
            }
        }
    }

    /// Answers `DEBUG CONNECTIONS`: what this thread waits for, and for
    /// each of its connections what it holds and why it takes no requests,
    /// if it does not. One line for the thread and one for each connection,
    /// each a list of `name=value`.
    #[cold]
    fn describe_connections(&mut self) {
        let asked = self.dispatcher.take_asked();
        let flag = u8::from;
        let waiting = self.inboxes.iter().filter(|(_, inbox)| !inbox.is_empty());
        let not_handed_over = (0..self.outboxes.len())
            .map(|to| self.dispatcher.not_handed_over(to))
            .fold((0, 0), |sum, of| (sum.0 + of.0, sum.1 + of.1));
        let mut text = format!(
            "thread={} ring={} connections={} awaiting={} hot_rounds={} operations_not_handed_over={} \
             results_not_handed_over={} ring_was_full={} rings_with_work={} turns={} \
             held_for_disk={} holding={}\r\n",
            self.id,
            self.dispatcher.store().ring.as_raw_fd(),
            self.live_conns,
            self.dispatcher.awaiting(),
            self.dispatcher.hot_rounds(),
            not_handed_over.0,
            not_handed_over.1,
            flag(self.backlog),
            waiting.count(),
            self.turns.len(),
            self.disk_held.len(),
            self.holding.len(),
        );
        for conn in self.conns.iter_mut().flatten() {
            let peer = conn
                .stream
                .peer_addr()
                .map_or_else(|_| "unknown".to_owned(), |addr| addr.to_string());
            let ready = conn.replies.ready_mut().len();
            let _ = write!(
                text,
                "peer={peer} unparsed={} needed={} results_awaited={} waits_for_replies={} \
                 paused={} turn_over={} disk_hold={} recv_armed={} recv_cancelling={} ready={} \
                 buffered={} held_back={} send_in_flight={} unsent={} queued_to_advance={} \
                 eof={} closing={} dead={}\r\n",
                conn.session.buffered(),
                conn.session.needed(),
                conn.replies.outstanding(),
                flag(conn.replies.waits_for_replies()),
                flag(conn.paused),
                flag(conn.turn_over),
                flag(conn.disk != DiskHold::No),
                flag(conn.recv_armed),
                flag(conn.recv_cancelling),
                ready,
                conn.replies.buffered(),
                flag(conn.held_since_ms.is_some()),
                flag(conn.send_in_flight),
                conn.unsent(),
                flag(conn.dirty),
                flag(conn.eof),
                flag(conn.closing),
                flag(conn.dead),
            );
        }
        let mut reply = Vec::new();
        encode::bulk_string(&mut reply, text.as_bytes());
        for ticket in asked {
            // The connection is still there: a slot is not released while a
            // reply is outstanding.
            let Some(conn) = self
                .conns
                .get_mut(ticket.conn as usize)
                .and_then(Option::as_mut)
            else {
                debug_assert!(false, "reply for a released connection");
                continue;
            };
            conn.replies.complete(ticket.slot, Body::Bytes(&reply));
            self.mark_dirty(ticket.conn);
        }
    }

    /// Another thread has handed over work that this one takes.
    fn has_ring_work(&self) -> bool {
        !self.dispatcher.store().near_last_resort()
            && self.inboxes.iter().any(|(_, inbox)| !inbox.is_empty())
    }

    /// Queues a request; it is submitted by the next `io_uring_enter`.
    ///
    /// # Safety
    ///
    /// Any memory the request refers to must stay valid, and must not be
    /// accessed in a way that conflicts with the kernel's use of it, until
    /// the request's final completion has been reaped.
    unsafe fn push(&mut self, sqe: squeue::Entry) -> io::Result<()> {
        // SAFETY: guaranteed by the caller.
        unsafe { self.shard().push(sqe) }
    }

    fn arm_accept(&mut self) -> io::Result<()> {
        let fd = types::Fd(self.listener.as_raw_fd());
        let sqe = opcode::AcceptMulti::new(fd)
            .build()
            .user_data(user_data(OP_ACCEPT, 0));
        self.accept_armed = true;
        self.accept_paused = false;
        // SAFETY: the request carries no pointers (the peer address is not
        // requested).
        unsafe { self.push(sqe) }
    }

    /// Queues the read on this thread's eventfd that turns a wake-up from
    /// another thread into a completion.
    fn arm_wake(&mut self) -> io::Result<()> {
        let fd = types::Fd(self.shared.wakers[self.id].fd());
        let sqe = opcode::Read::new(fd, self.wake_buf.cast::<u8>(), 8)
            .build()
            .user_data(user_data(OP_WAKE, 0));
        // SAFETY: the request writes 8 bytes to `wake_buf`, a leaked `u64`
        // that nothing else reads or writes. The eventfd stays open at least
        // as long as this worker, which holds `shared`.
        unsafe { self.push(sqe) }
    }

    fn on_wake(&mut self, result: i32) -> io::Result<()> {
        // The completion itself is the wake-up: the loop goes on to drain
        // the rings. All that is left to do is to wait for the next one.
        if result < 0 && !matches!(-result, libc::EINTR | libc::EAGAIN) {
            return Err(io::Error::from_raw_os_error(-result));
        }
        self.arm_wake()
    }

    /// Has the connection receive again: queued by
    /// [`arm_receives`](Self::arm_receives) at the end of this iteration.
    fn arm_recv(&mut self, slot: u32) {
        let conn = self.conns[slot as usize].as_mut().expect("live connection");
        conn.recv_armed = true;
        self.arming.push(slot);
    }

    /// Queues the receives of this iteration, in the order that lets every
    /// connection get a buffer; see "Turns" in the module documentation.
    fn arm_receives(&mut self) -> io::Result<()> {
        if self.arming.is_empty() {
            return Ok(());
        }
        let mut arming = mem::take(&mut self.arming);
        // A slot is not released while its receive is armed.
        let conns = &self.conns;
        let next = |slot: u32| conns[slot as usize].as_ref().expect("live connection");
        // Stable: those that were refused stay in the order in which they
        // asked.
        arming.sort_by_key(|&slot| next(slot).next_recv);
        for slot in arming.drain(..) {
            let conn = self.conns[slot as usize].as_ref().expect("live connection");
            let fd = types::Fd(conn.stream.as_raw_fd());
            let sqe = match conn.next_recv {
                NextRecv::Many => opcode::RecvMulti::new(fd, RECV_GROUP).build(),
                NextRecv::One | NextRecv::Refused => {
                    let len = u32::try_from(self.bufs.buf_len()).expect("checked by `BufRing`");
                    opcode::Recv::new(fd, ptr::null_mut(), len)
                        .buf_group(RECV_GROUP)
                        .build()
                        .flags(squeue::Flags::BUFFER_SELECT)
                }
            };
            // SAFETY: the request carries no pointers of its own. The kernel
            // writes received data into buffers of the registered ring, which
            // is never freed, and only into buffers currently published in
            // it; those are not accessed by this process until a completion
            // hands them back (see `on_recv`).
            unsafe { self.push(sqe.user_data(user_data(OP_RECV, slot))) }?;
        }
        self.arming = arming;
        Ok(())
    }

    fn on_accept(&mut self, result: i32, flags: u32) -> io::Result<()> {
        if !cqueue::more(flags) {
            self.accept_armed = false;
        }
        if result >= 0 {
            self.looks.heard_listener();
            // SAFETY: `result` is a file descriptor just created by the
            // kernel for this accept; nothing else owns it.
            let stream = unsafe { TcpStream::from_raw_fd(result) };
            // Replies are written in one send per batch, so there is nothing
            // for Nagle's algorithm to coalesce; it would only add latency.
            let _ = stream.set_nodelay(true);
            let slot = self.insert(Conn::new(stream, self.result_estimate, self.quick_estimate));
            self.arm_recv(slot);
        } else {
            match -result {
                // The connection went away before it was accepted, or the
                // request was interrupted or cancelled: nothing to do but
                // accept again.
                libc::ECONNABORTED | libc::EINTR | libc::EAGAIN | libc::ECANCELED => {}
                libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM => {
                    let error = io::Error::from_raw_os_error(-result);
                    eprintln!("shardcoredb: cannot accept a connection: {error}");
                    // Re-arming right away would fail the same way and spin.
                    // If this thread holds connections, wait for one of them
                    // to close.
                    self.accept_paused = self.live_conns > 0;
                }
                errno => return Err(io::Error::from_raw_os_error(errno)),
            }
        }
        if !self.accept_armed && !self.accept_paused {
            self.arm_accept()?;
        }
        Ok(())
    }

    /// Asks the kernel to end the receive of a connection that is stopped.
    /// The receive then completes one last time, which clears `recv_armed`.
    fn cancel_recv(&mut self, slot: u32) -> io::Result<()> {
        let conn = self.conns[slot as usize].as_mut().expect("live connection");
        conn.recv_cancelling = true;
        // By the time the connection goes on its socket may hold a lot.
        conn.next_recv = NextRecv::One;
        let sqe = opcode::AsyncCancel::new(user_data(OP_RECV, slot))
            .build()
            .user_data(user_data(OP_CANCEL, slot));
        // SAFETY: the request carries no pointers.
        unsafe { self.push(sqe) }
    }

    fn on_cancel(&mut self, slot: u32, result: i32) {
        if slot == LISTENER {
            // As below: if the accept is still there, it is looked at again.
            if result < 0 && self.accept_armed {
                self.looks.heard_listener();
            }
            return;
        }
        // A cancellation that found its receive (0) is followed by the last
        // completion of that receive, and one that found none (ENOENT) was
        // preceded by it; either way there is nothing to do here. The slot
        // may even belong to another connection by now. Only if the receive
        // is somehow still armed is the cancellation tried again.
        let Some(conn) = self.conns.get_mut(slot as usize).and_then(Option::as_mut) else {
            return;
        };
        if result < 0 && conn.recv_armed && conn.recv_cancelling {
            conn.recv_cancelling = false;
            self.looks.heard(slot);
            self.mark_dirty(slot);
        }
    }

    /// Goes through the connections that have become quiet, and the
    /// listening socket, for input whose wake-up the kernel has lost; see
    /// [`looks`].
    fn look_at_quiet(&mut self) -> io::Result<()> {
        let mut looks = mem::take(&mut self.looks);
        looks.timer_ended();
        for slot in looks.take_lost() {
            if !self.is_receiving(slot) {
                continue;
            }
            self.state.wakeup_lost();
            if slot == LISTENER {
                let sqe = opcode::AsyncCancel::new(user_data(OP_ACCEPT, 0))
                    .build()
                    .user_data(user_data(OP_CANCEL, LISTENER));
                // SAFETY: the request carries no pointers.
                unsafe { self.push(sqe) }?;
            } else {
                // Its last completion has the connection receive again.
                self.cancel_recv(slot)?;
            }
        }
        looks.step(|slot| {
            self.is_receiving(slot)
                && match slot {
                    LISTENER => sys::has_connection(self.listener.as_raw_fd()),
                    _ => self.conns[slot as usize]
                        .as_ref()
                        .is_some_and(|conn| sys::has_input(conn.stream.as_raw_fd())),
                }
        });
        self.looks = looks;
        Ok(())
    }

    /// `true` if what arrives in the socket is wanted and a request that
    /// takes it is in the kernel. Otherwise there is nothing to repair: the
    /// request that is made when it is wanted again begins with a look at the
    /// socket.
    fn is_receiving(&self, slot: u32) -> bool {
        if slot == LISTENER {
            return self.accept_armed;
        }
        self.conns
            .get(slot as usize)
            .and_then(Option::as_ref)
            .is_some_and(|conn| {
                conn.recv_armed
                    && !conn.recv_cancelling
                    && !conn.stopped()
                    && !conn.closing
                    && !conn.dead
            })
    }

    /// Has the next step of [`look_at_quiet`](Self::look_at_quiet) come, if
    /// there is anything to look at.
    #[inline]
    fn arm_look(&mut self) -> io::Result<()> {
        let Some(wait) = self.looks.take_timer() else {
            return Ok(());
        };
        let sqe = opcode::Timeout::new(wait.timespec())
            .build()
            .user_data(user_data(OP_LOOK, 0));
        // SAFETY: the request points to a static.
        unsafe { self.push(sqe) }
    }

    fn on_recv(&mut self, slot: u32, result: i32, flags: u32) {
        self.looks.heard(slot);
        let Self {
            conns,
            bufs,
            dispatcher,
            parser,
            limits,
            state,
            ..
        } = self;
        let conn = conns[slot as usize].as_mut().expect("live connection");
        if !cqueue::more(flags) {
            conn.recv_armed = false;
            conn.recv_cancelling = false;
            if result > 0 {
                conn.next_recv = if result as usize == bufs.buf_len() {
                    NextRecv::One
                } else {
                    NextRecv::Many
                };
            } else if result == -libc::ENOBUFS {
                conn.next_recv = NextRecv::Refused;
            }
        }
        if result > 0 {
            match cqueue::buffer_select(flags) {
                Some(bid) => {
                    // SAFETY: this completion selected buffer `bid` from the
                    // registered ring and is redeemed exactly once, here.
                    let data = unsafe { bufs.take(bid, result as usize) };
                    if conn.closing || conn.dead {
                        // Not wanted any more.
                    } else if conn.stopped() {
                        // Delivered before the cancellation of the receive
                        // took effect: kept for when the connection resumes.
                        if let Err(ProtocolError(message)) = conn.session.hold(data) {
                            encode::error(conn.replies.local(), &message);
                            conn.closing = true;
                            conn.set_paused(false, state);
                        }
                    } else {
                        conn.feed(slot, data, dispatcher, parser, limits, state);
                    }
                    bufs.recycle(bid);
                }
                // Data without a buffer cannot happen with buffer selection.
                None => conn.dead = true,
            }
        } else if result == 0 {
            // End of stream. Replies to requests already received are still
            // sent, since the peer may have closed only its sending side;
            // that includes the requests a paused connection has not parsed
            // yet.
            if conn.stopped() {
                conn.eof = true;
            } else {
                conn.closing = true;
            }
        } else {
            match -result {
                // ENOBUFS: every buffer was in use when data arrived. They
                // are all recycled by the time the receive is queued again
                // (by `arm_receives`), before those that were not refused.
                // The place in that queue is taken here, so that whoever
                // asked first is first again: `advance` comes in the order
                // in which anything happened to the connections, and one
                // that also gets replies sent would overtake the others.
                libc::ENOBUFS if !conn.stopped() && !conn.closing && !conn.dead => {
                    self.arm_recv(slot);
                }
                // ECANCELED: the receive was cancelled because the
                // connection is stopped.
                libc::ENOBUFS | libc::EINTR | libc::EAGAIN | libc::ECANCELED => {}
                _ => conn.dead = true,
            }
        }
        self.mark_dirty(slot);
    }

    fn on_send(&mut self, slot: u32, result: i32) {
        let conn = self.conns[slot as usize].as_mut().expect("live connection");
        conn.send_in_flight = false;
        match result {
            1.. => conn.sent += result as usize,
            // Retried by `advance`.
            _ if matches!(-result, libc::EINTR | libc::EAGAIN) => {}
            _ => conn.dead = true,
        }
        self.mark_dirty(slot);
    }

    fn mark_dirty(&mut self, slot: u32) {
        let conn = self.conns[slot as usize].as_mut().expect("live connection");
        if !conn.dirty {
            conn.dirty = true;
            self.dirty.push(slot);
        }
    }

    /// Takes the batches other threads have handed over: delivers the
    /// results in them to this thread's connections and executes their
    /// operations on this thread's shard.
    ///
    /// The hard limit is looked at after every result, not when the
    /// iteration is over: the batches taken in one iteration can hold the
    /// results of everything a connection has asked other threads for,
    /// which without a soft limit is as much as its client has sent, and
    /// on a replicated shard all that a commit has released.
    fn drain_inboxes(&mut self) {
        let Self {
            inboxes,
            dispatcher,
            conns,
            dirty,
            spare,
            limits,
            state,
            ..
        } = self;
        for (from, inbox) in inboxes {
            // At most a ring's worth per iteration, so that a thread that
            // keeps producing cannot keep this one away from its I/O.
            for _ in 0..inbox.capacity() {
                // The writes in it must not make this thread wait for the
                // disk with replies in its hands: they wait in the ring.
                if dispatcher.store().near_last_resort() {
                    break;
                }
                let Some(mut batch) = inbox.pop() else {
                    break;
                };
                dispatcher.receive(*from, &mut batch, |ticket, body| {
                    // The connection is still there: a slot is not released
                    // while results are outstanding.
                    let Some(conn) = conns.get_mut(ticket.conn as usize).and_then(Option::as_mut)
                    else {
                        debug_assert!(false, "result for a released connection");
                        return;
                    };
                    conn.deliver(ticket.slot, body, limits, state);
                    if !conn.dirty {
                        conn.dirty = true;
                        dirty.push(ticket.conn);
                    }
                });
                spare.handed_by(*from);
                for returned in batch.returned_mut().drain(..) {
                    spare.handed_by(*from);
                    spare.put(returned);
                }
                spare.put(batch);
            }
        }
    }

    /// Hands every non-empty outgoing batch to its thread, waking the thread
    /// if it sleeps. A batch whose ring is full stays where it is.
    fn flush_outboxes(&mut self) {
        self.backlog = false;
        for (to, outbox) in self.outboxes.iter_mut().enumerate() {
            let Some(outbox) = outbox else {
                continue;
            };
            // Looking at the other end of the ring costs a cache line that
            // the other thread writes, so only when something depends on
            // it.
            let drained = self.spare.asks_about(to) && outbox.is_drained();
            if drained {
                self.spare.taken_by(to);
            }
            let open = self.dispatcher.outgoing_mut(to);
            if open.is_empty() {
                continue;
            }
            let mut batch = mem::replace(open, self.spare.take());
            if drained {
                self.spare.give_back(to, batch.returned_mut());
            }
            match outbox.send(batch) {
                Ok(()) => {
                    self.spare.handed_to(to);
                    self.shared.wakers[to].wake_if_sleeping();
                }
                Err(mut batch) => {
                    // Put it back; the empty replacement goes back to the
                    // pool. The loop does not block while this is pending.
                    // Nothing travels with it: the ring is full, so it was
                    // not found drained.
                    debug_assert!(batch.returned_mut().is_empty());
                    let replacement = mem::replace(self.dispatcher.outgoing_mut(to), batch);
                    self.spare.put(replacement);
                    self.backlog = true;
                }
            }
        }
    }

    /// Moves a connection forward after its state changed: pauses or
    /// resumes it according to its pending output, gives it up if that is
    /// beyond the hard limit, starts the next send if there is output and
    /// none is in flight, and closes the connection once it is finished and
    /// idle.
    fn advance(&mut self, slot: u32) -> io::Result<()> {
        let now_ms = self.now_ms;
        let hold_ms = self.hold_ms;
        let Self {
            conns,
            disk_held,
            turns,
            dispatcher,
            parser,
            limits,
            state,
            #[cfg(feature = "replication")]
            fed_late,
            ..
        } = self;
        let conn = conns[slot as usize].as_mut().expect("live connection");
        conn.dirty = false;

        if conn.paused
            && conn.disk == DiskHold::No
            && !conn.dead
            && !conn.closing
            && limits.is_under(&conn.replies, conn.unsent())
        {
            // Room again: go on where parsing stopped. This may pause the
            // connection again at once.
            conn.feed(slot, &[], dispatcher, parser, limits, state);
            #[cfg(feature = "replication")]
            {
                *fed_late = true;
            }
        }
        // Everything this iteration handles of the connection's input has
        // been handled.
        conn.turn_left = TURN_BYTES;
        if conn.turn_over {
            debug_assert!(!conn.paused && conn.disk == DiskHold::No);
            turns.push(slot);
        }
        if conn.disk == DiskHold::New {
            conn.disk = DiskHold::Listed;
            disk_held.push_back(slot);
            state.write_held();
        }
        conn.give_up_over(limits, state);
        if conn.replies.is_aborted() && !conn.dead {
            // One of the requests cannot be answered. The replies to the
            // requests before it are still sent, as for a connection that
            // is closing; when the last of them has gone out the connection
            // is closed without waiting for the results still outstanding.
            if conn.replies.is_cut_off()
                && conn.replies.ready_mut().is_empty()
                && conn.unsent() == 0
            {
                conn.dead = true;
            } else if !conn.closing {
                conn.closing = true;
                conn.set_paused(false, state);
            }
        }
        if conn.dead {
            // Free what the connection holds without waiting for it to be
            // released: results for it may be outstanding for a while.
            conn.set_paused(false, state);
            conn.replies.abandon();
            conn.session.clear();
            // A send to a peer that does not read would never complete, and
            // neither does the receive by itself. This ends both.
            if !conn.shut_down && (conn.send_in_flight || conn.recv_armed) {
                conn.shut_down = true;
                let _ = conn.stream.shutdown(Shutdown::Both);
            }
        } else if !conn.closing {
            // Read from the socket exactly while requests are wanted.
            if conn.stopped() {
                if conn.recv_armed && !conn.recv_cancelling {
                    self.cancel_recv(slot)?;
                }
            } else if !conn.recv_armed {
                self.arm_recv(slot);
            }
        }

        let conn = self.conns[slot as usize].as_mut().expect("live connection");
        if conn.send_in_flight {
            // Its completion will bring us back here.
            return Ok(());
        }

        if conn.dead {
            conn.sending = Vec::new();
            conn.sent = 0;
            conn.held_since_ms = None;
        } else {
            if conn.sent == conn.sending.len() {
                // The replies to a pipeline whose requests went to several
                // threads become ready in several steps. They are sent in
                // one go when the last of them is in, unless that takes too
                // long or there is a lot to send already.
                let ready = conn.replies.ready_mut().len();
                let waited = conn.held_since_ms.map_or(0, |since| now_ms.abs_diff(since));
                if ready > 0 && ready < HOLD_BYTES && waited < hold_ms && conn.replies.hold_back() {
                    conn.held_since_ms.get_or_insert(now_ms);
                    if !conn.holding {
                        conn.holding = true;
                        self.holding.push(slot);
                    }
                    return Ok(());
                }
                conn.held_since_ms = None;
                conn.replies.send_now();
                // Everything was sent: the ready replies become the next
                // buffer to send, and the old buffer is reused for output.
                conn.sending.clear();
                conn.sent = 0;
                if conn.sending.capacity() > MAX_IDLE_CAPACITY {
                    conn.sending = Vec::new();
                }
                mem::swap(&mut conn.sending, conn.replies.ready_mut());
            }
            let rest = &conn.sending[conn.sent..];
            if !rest.is_empty() {
                let fd = types::Fd(conn.stream.as_raw_fd());
                let len = u32::try_from(rest.len()).unwrap_or(u32::MAX);
                let sqe = opcode::Send::new(fd, rest.as_ptr(), len)
                    .build()
                    .user_data(user_data(OP_SEND, slot));
                conn.send_in_flight = true;
                // SAFETY: the request points into `conn.sending`. While
                // `send_in_flight` is set, `sending` is neither modified nor
                // dropped: `advance` returns early above, `on_send` only
                // clears the flag once the completion has arrived, the slot
                // is released only when the flag is clear, and `Drop` leaks
                // the buffer of a send still in flight. Moving the `Conn`
                // (when `conns` grows) does not move the heap buffer.
                return unsafe { self.push(sqe) };
            }
        }

        // Nothing to send and nothing in flight.
        if !conn.dead && !conn.closing {
            return Ok(());
        }
        let settled = conn.replies.is_settled();
        if !conn.dead && !settled {
            // Closing, but replies to requests already received are still
            // being produced by other threads. Their arrival brings us back
            // here.
            return Ok(());
        }
        if conn.recv_armed {
            // Make the multishot receive complete so that no request refers
            // to this slot when it is released.
            if !conn.shut_down {
                conn.shut_down = true;
                let _ = conn.stream.shutdown(Shutdown::Both);
            }
        } else if settled {
            self.remove(slot);
            if self.accept_paused {
                self.arm_accept()?;
            }
        }
        // Otherwise the connection is dead but results for it are still on
        // their way: the slot is kept until the last one has arrived, so that
        // none of them can reach a connection that reused the slot.
        Ok(())
    }

    fn insert(&mut self, conn: Conn) -> u32 {
        self.live_conns += 1;
        self.state.client_connected();
        let slot = match self.free_slots.pop() {
            Some(slot) => {
                self.conns[slot as usize] = Some(conn);
                slot
            }
            None => {
                let slot = u32::try_from(self.conns.len()).expect("fewer than 2^32 connections");
                self.conns.push(Some(conn));
                slot
            }
        };
        self.looks.insert(slot);
        slot
    }

    /// Releases a slot; dropping the connection closes its socket.
    ///
    /// The connection is ended first, if that was not done to make its receive
    /// complete. Closing the descriptor does it only if nobody else has the
    /// socket, and a worker thread of the kernel that has carried out a send
    /// can have it a moment longer, or much longer (see [`looks`]). What was
    /// sent is delivered before the end, as with a close. If the client has
    /// sent something that was not read, it gets a reset when the socket is
    /// closed, as it would without this.
    fn remove(&mut self, slot: u32) {
        let mut conn = self.conns[slot as usize].take().expect("live connection");
        self.dispatcher.unwatch_all(&mut conn.replies);
        debug_assert!(!conn.send_in_flight && !conn.recv_armed && conn.replies.is_settled());
        debug_assert!(
            !conn.stopped(),
            "a paused connection is neither closing nor dead"
        );
        // Fails if the client has reset the connection: it has ended.
        let _ = conn.stream.shutdown(Shutdown::Both);
        self.looks.closed();
        self.live_conns -= 1;
        self.state.client_disconnected();
        self.free_slots.push(slot);
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // The connections to other nodes go before the ring their requests
        // are on, which the dispatcher holds.
        #[cfg(feature = "replication")]
        {
            self.replication = None;
        }
        // The kernel may still read a buffer whose send is in flight: tearing
        // down the ring cancels requests asynchronously. Leak those buffers
        // rather than free memory the kernel can still touch.
        for conn in self.conns.iter_mut().flatten() {
            // The requests on the ring have the socket until then as well.
            let _ = conn.stream.shutdown(Shutdown::Both);
            if conn.send_in_flight {
                mem::forget(mem::take(&mut conn.sending));
            }
        }
    }
}

/// Creates the ring; returns it with the size of its submission queue.
///
/// The kernel backs each queue with one contiguous allocation, which can fail
/// with `ENOMEM` when memory is fragmented even though plenty is free. Queue
/// sizes only affect batching (a full submission queue is submitted early, and
/// completions beyond the completion queue wait in the kernel), so unless
/// `exact` is set, smaller queues are tried: a smaller ring is better than
/// not starting. The caller reports it, because it does change how the
/// server performs.
fn build_ring(exact: bool) -> io::Result<(IoUring, u32, TaskRun)> {
    let build = |defer: bool| {
        with_fallback(exact, |sq_entries| {
            let mut builder = IoUring::builder();
            // `SINGLE_ISSUER` arrived in Linux 6.0, the same release as
            // multishot receive, so an older kernel fails here with a clear
            // error instead of misbehaving later.
            builder.setup_single_issuer();
            if defer {
                builder.setup_defer_taskrun();
            } else {
                builder.setup_coop_taskrun();
            }
            builder
                // Lets a thread that polls see, without a system call, that
                // completions are waiting to be reaped (Linux 5.19); with
                // `DEFER_TASKRUN`, that completion work is waiting to be run.
                .setup_taskrun_flag()
                .setup_cqsize(sq_entries * CQ_PER_SQ)
                .build(sq_entries)
        })
    };
    with_task_run_fallback(build).map(|((ring, sq_entries), task_run)| (ring, sq_entries, task_run))
}

/// Calls `build` asking for `DEFER_TASKRUN` (`true`), and once more without
/// it (`false`) if the kernel refuses the flag. `DEFER_TASKRUN` arrived in
/// Linux 6.1; 6.0 refuses it with `EINVAL`.
fn with_task_run_fallback<T>(
    mut build: impl FnMut(bool) -> io::Result<T>,
) -> io::Result<(T, TaskRun)> {
    match build(true) {
        Ok(built) => Ok((built, TaskRun::Deferred)),
        Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {
            build(false).map(|built| (built, TaskRun::Cooperative))
        }
        Err(error) => Err(error),
    }
}

/// Calls `build` with the preferred submission queue size and, unless
/// `exact`, with ever smaller sizes for as long as it fails with `ENOMEM`.
/// Returns what was built and the size that worked.
fn with_fallback<T>(
    exact: bool,
    mut build: impl FnMut(u32) -> io::Result<T>,
) -> io::Result<(T, u32)> {
    let mut sq_entries = SQ_ENTRIES;
    loop {
        match build(sq_entries) {
            Err(error)
                if error.raw_os_error() == Some(libc::ENOMEM)
                    && sq_entries > MIN_SQ_ENTRIES
                    && !exact =>
            {
                sq_entries /= 2;
            }
            result => return result.map(|built| (built, sq_entries)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A server holds one `Conn` per connection: what a replicated shard
    /// needs is kept out of it, and of a transaction there is a pointer, and
    /// one of the keys that are watched for it.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn a_connection_is_280_bytes() {
        assert_eq!(size_of::<Conn>(), 280);
    }

    /// There is one `Worker` per thread. Replication adds a pointer to it,
    /// one to its dispatcher and one to its shard, and to the shard a list
    /// that stays empty, whether or not the server is replicated; everything
    /// else is behind them. Of the rest, 256 bytes are what the engine keeps
    /// for eviction, whatever the policy, 56 bytes what `Spare` counts to
    /// hand batches back, 56 bytes what the dispatcher has for commands
    /// across shards and for the hot keys whose copies they take back,
    /// 40 bytes the list of connections whose writes wait while the disk is
    /// slow to take a snapshot, and the size of the largest block of one,
    /// 48 bytes the lists of connections whose turn was over and of those
    /// that are to receive again, 256 bytes what it takes to hold
    /// collections, 8 bytes the pointer to the table of watched keys, and
    /// 24 bytes the list of those who have asked what the thread holds for
    /// its connections, and 72 bytes what is known of the sockets that are
    /// to be looked at.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn replication_adds_three_pointers_to_a_worker() {
        #[cfg(feature = "replication")]
        assert_eq!(
            size_of::<Option<Box<replicated::Replication>>>(),
            size_of::<usize>()
        );
        let replication = if cfg!(feature = "replication") {
            3 * size_of::<usize>() + size_of::<Vec<usize>>()
        } else {
            0
        };
        assert!(
            size_of::<Worker>() <= 2960 + replication,
            "{}",
            size_of::<Worker>()
        );
    }

    impl Reusable for Vec<u8> {
        fn allocated(&self) -> usize {
            self.capacity()
        }
    }

    /// What `spare` holds on to, counted one by one.
    fn kept_bytes(spare: &Spare<Vec<u8>>) -> usize {
        spare.kept.iter().map(Vec::capacity).sum()
    }

    #[test]
    fn small_batches_are_kept_for_reuse_up_to_their_number() {
        let mut spare = Spare::new(2);
        for _ in 0..2 * MAX_SPARE_BATCHES {
            spare.put(Vec::<u8>::with_capacity(1024));
        }
        assert_eq!(spare.kept.len(), MAX_SPARE_BATCHES);
        assert_eq!(spare.bytes, kept_bytes(&spare));
        // Each is handed out again with its memory, and then new ones.
        for _ in 0..MAX_SPARE_BATCHES {
            assert!(spare.take().capacity() >= 1024);
        }
        assert_eq!(spare.take().capacity(), 0);
        assert_eq!((spare.kept.len(), spare.bytes), (0, 0));
    }

    /// A thread that is handed large batches, one after another, does not
    /// keep as many as it would keep small ones: a connection that takes
    /// its replies half a megabyte at a time from another thread would
    /// leave 32 MiB behind on its own.
    #[test]
    fn large_batches_are_kept_for_reuse_up_to_their_bytes() {
        let mut spare = Spare::new(2);
        for _ in 0..MAX_SPARE_BATCHES {
            spare.put(Vec::<u8>::with_capacity(512 * 1024));
        }
        assert_eq!(spare.bytes, kept_bytes(&spare));
        // The figure itself, not the constant: it is what the documentation
        // promises for a thread.
        assert!(spare.bytes <= 16 * 1024 * 1024, "{} bytes", spare.bytes);
        // There is use for some of them.
        assert!(spare.kept.len() >= 16, "{} batches", spare.kept.len());

        // One more does not fit, until one is taken.
        let full = spare.kept.len();
        spare.put(Vec::<u8>::with_capacity(512 * 1024));
        assert_eq!(spare.kept.len(), full);
        assert!(spare.take().capacity() >= 512 * 1024);
        spare.put(Vec::<u8>::with_capacity(1024));
        spare.put(Vec::<u8>::with_capacity(1024));
        assert_eq!(spare.kept.len(), full + 1);
        assert_eq!(spare.bytes, kept_bytes(&spare));
        assert!(spare.bytes <= MAX_SPARE_BYTES);
    }

    #[test]
    fn a_batch_larger_than_an_idle_buffer_is_not_kept() {
        let mut spare = Spare::new(2);
        spare.put(Vec::<u8>::with_capacity(MAX_IDLE_CAPACITY + 1));
        assert_eq!((spare.kept.len(), spare.bytes), (0, 0));
        spare.put(Vec::<u8>::with_capacity(MAX_IDLE_CAPACITY));
        assert_eq!(spare.kept.len(), 1);
    }

    /// What `spare` answers for: what it keeps and what is on its way
    /// back.
    fn held_bytes(spare: &Spare<Vec<u8>>) -> usize {
        assert_eq!(spare.bytes, kept_bytes(spare));
        assert_eq!(spare.lent_bytes, spare.lent.iter().sum::<usize>());
        spare.bytes + spare.lent_bytes
    }

    /// A thread that is handed three batches by another for every one it
    /// hands back, as it is by a thread that goes round three times as
    /// often, gives the other two back with the one it hands over.
    #[test]
    fn batches_handed_over_beyond_those_handed_back_are_returned() {
        const OTHER: usize = 1;
        let mut spare = Spare::new(2);
        for round in 0..100 {
            for _ in 0..3 {
                spare.handed_by(OTHER);
                spare.put(Vec::<u8>::with_capacity(64 * 1024));
            }
            // The other thread took the batch of the round before.
            assert!(spare.asks_about(OTHER), "round {round}");
            spare.taken_by(OTHER);
            let _handed_over = spare.take();
            let mut returned = Vec::new();
            spare.give_back(OTHER, &mut returned);
            spare.handed_to(OTHER);
            assert_eq!(returned.len(), 2, "round {round}");
            assert!(returned.iter().all(|batch| batch.capacity() >= 64 * 1024));
            // Nothing piles up here.
            assert_eq!((spare.kept.len(), spare.owed[OTHER]), (0, 0));
            assert_eq!(held_bytes(&spare), spare.lent[OTHER]);
        }
    }

    /// Two threads that hand each other one batch at a time return
    /// nothing, and neither looks at the other end of the ring.
    #[test]
    fn nothing_is_returned_between_threads_that_take_turns() {
        let mut spare = Spare::new(2);
        spare.put(Vec::<u8>::with_capacity(1024));
        for _ in 0..100 {
            spare.handed_by(1);
            spare.put(Vec::<u8>::with_capacity(1024));
            assert!(!spare.asks_about(1));
            let _handed_over = spare.take();
            spare.handed_to(1);
            assert_eq!(spare.owed[1], 0);
        }
        assert_eq!(spare.kept.len(), 1);
    }

    /// Two threads that each hand over two batches before they take what the
    /// other has handed over owe each other nothing after each round. No
    /// batch is handed back beyond those, so neither ends up with the
    /// batches of the other, which would then have to allocate new ones.
    #[test]
    fn threads_that_hand_over_in_turns_of_two_keep_their_batches() {
        let mut threads: [Spare<Vec<u8>>; 2] = [Spare::new(2), Spare::new(2)];
        let mut made = 0;
        for round in 0..1000 {
            for id in [0, 1] {
                let mut handed_over = Vec::new();
                let spare = &mut threads[id];
                for _ in 0..2 {
                    made += usize::from(spare.kept.is_empty());
                    let mut batch = spare.take();
                    batch.reserve_exact(1024);
                    handed_over.push(batch);
                    if spare.asks_about(1 - id) {
                        spare.taken_by(1 - id);
                        spare.give_back(1 - id, &mut handed_over);
                    }
                    spare.handed_to(1 - id);
                }
                let other = &mut threads[1 - id];
                for batch in handed_over {
                    other.handed_by(id);
                    other.put(batch);
                }
            }
            assert!(made <= 4, "round {round}: {made} batches were made");
        }
        assert_eq!(threads[0].kept.len() + threads[1].kept.len(), made);
    }

    /// The batches on their way back count towards the bound until the
    /// other thread is seen to have taken them, and no more are sent after
    /// them before that.
    #[test]
    fn batches_on_their_way_back_count_towards_the_bound() {
        const LARGE: usize = 1024 * 1024;
        let mut spare = Spare::new(3);
        let full = MAX_SPARE_BYTES / LARGE;
        for _ in 0..full {
            spare.handed_by(1);
            spare.put(Vec::<u8>::with_capacity(LARGE));
        }
        assert_eq!(held_bytes(&spare), MAX_SPARE_BYTES);

        // All but the one that is handed over go back.
        let handed_over = spare.take();
        let mut returned = Vec::new();
        spare.give_back(1, &mut returned);
        spare.handed_to(1);
        assert_eq!(returned.len(), full - 1);
        assert_eq!(spare.kept.len(), 0);
        assert_eq!(held_bytes(&spare), MAX_SPARE_BYTES - LARGE);
        drop(handed_over);

        // There is room for the one that was handed over, and for no more,
        // whichever thread they come from.
        for _ in 0..4 {
            spare.handed_by(2);
            spare.put(Vec::<u8>::with_capacity(LARGE));
        }
        assert_eq!(spare.kept.len(), 1);
        assert_eq!(held_bytes(&spare), MAX_SPARE_BYTES);
        // While the others are under way the first thread is still asked
        // about, though it is owed nothing.
        assert_eq!(spare.owed[1], 0);
        assert!(spare.asks_about(1));

        // Once it has taken them they are its own.
        spare.taken_by(1);
        assert!(!spare.asks_about(1));
        assert_eq!(held_bytes(&spare), LARGE);
        for _ in 0..2 * full {
            spare.put(Vec::<u8>::with_capacity(LARGE));
        }
        assert_eq!(held_bytes(&spare), MAX_SPARE_BYTES);
    }

    /// Whatever threads hand over and take, in whatever order, what a
    /// thread keeps and has on its way back stays within the bound.
    #[test]
    fn the_bound_holds_for_any_order_of_handing_over() {
        const THREADS: usize = 4;
        let mut spare = Spare::new(THREADS);
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % below) as usize
        };
        let mut most = 0;
        for _ in 0..200_000 {
            let other = 1 + next(THREADS as u64 - 1);
            match next(4) {
                0 | 1 => {
                    spare.handed_by(other);
                    spare.put(Vec::<u8>::with_capacity(next(1200 * 1024)));
                }
                2 => {
                    let drained = spare.asks_about(other) && next(2) == 0;
                    if drained {
                        spare.taken_by(other);
                    }
                    let _handed_over = spare.take();
                    if drained {
                        spare.give_back(other, &mut Vec::new());
                    }
                    spare.handed_to(other);
                }
                _ => {
                    if spare.asks_about(other) {
                        spare.taken_by(other);
                    }
                }
            }
            let held = held_bytes(&spare);
            assert!(held <= MAX_SPARE_BYTES, "{held} bytes");
            assert!(spare.kept.len() <= MAX_SPARE_BATCHES);
            let most_owed = MAX_SPARE_BATCHES as isize;
            assert!(spare.owed.iter().all(|owed| owed.abs() <= most_owed));
            most = most.max(held);
        }
        // The bound was reached, not merely stayed below.
        assert!(most > MAX_SPARE_BYTES - 1200 * 1024, "{most} bytes");
    }

    fn out_of_memory() -> io::Error {
        io::Error::from_raw_os_error(libc::ENOMEM)
    }

    #[test]
    fn the_preferred_queue_size_is_used_when_it_can_be_allocated() {
        let mut tried = Vec::new();
        let built = with_fallback(false, |entries| {
            tried.push(entries);
            Ok(())
        });
        assert_eq!(built.unwrap().1, SQ_ENTRIES);
        assert_eq!(tried, [SQ_ENTRIES]);
    }

    #[test]
    fn smaller_queues_are_tried_when_memory_is_short() {
        let built = with_fallback(false, |entries| {
            if entries > SQ_ENTRIES / 4 {
                Err(out_of_memory())
            } else {
                Ok(entries)
            }
        });
        assert_eq!(built.unwrap(), (SQ_ENTRIES / 4, SQ_ENTRIES / 4));

        // Down to the minimum, and no further.
        let mut tried = Vec::new();
        let built = with_fallback(false, |entries| {
            tried.push(entries);
            Err::<(), _>(out_of_memory())
        });
        assert_eq!(built.unwrap_err().raw_os_error(), Some(libc::ENOMEM));
        assert_eq!(tried.first(), Some(&SQ_ENTRIES));
        assert_eq!(tried.last(), Some(&MIN_SQ_ENTRIES));
    }

    #[test]
    fn exact_queue_size_makes_a_failed_allocation_an_error() {
        let mut tried = Vec::new();
        let built = with_fallback(true, |entries| {
            tried.push(entries);
            Err::<(), _>(out_of_memory())
        });
        assert_eq!(built.unwrap_err().raw_os_error(), Some(libc::ENOMEM));
        assert_eq!(tried, [SQ_ENTRIES]);
    }

    #[test]
    fn deferred_task_running_is_preferred() {
        let mut tried = Vec::new();
        let built = with_task_run_fallback(|defer| {
            tried.push(defer);
            Ok(())
        });
        assert_eq!(built.unwrap().1, TaskRun::Deferred);
        assert_eq!(tried, [true]);
    }

    #[test]
    fn a_kernel_without_deferred_task_running_gets_the_cooperative_ring() {
        let mut tried = Vec::new();
        let built = with_task_run_fallback(|defer| {
            tried.push(defer);
            if defer {
                Err(io::Error::from_raw_os_error(libc::EINVAL))
            } else {
                Ok(())
            }
        });
        assert_eq!(built.unwrap().1, TaskRun::Cooperative);
        assert_eq!(tried, [true, false]);

        // Other failures are not a missing flag.
        let mut tried = Vec::new();
        let built = with_task_run_fallback(|defer| {
            tried.push(defer);
            Err::<(), _>(out_of_memory())
        });
        assert_eq!(built.unwrap_err().raw_os_error(), Some(libc::ENOMEM));
        assert_eq!(tried, [true]);
    }

    #[test]
    fn other_errors_are_not_retried() {
        let mut tried = 0;
        let built = with_fallback(false, |_| {
            tried += 1;
            Err::<(), _>(io::Error::from_raw_os_error(libc::EPERM))
        });
        assert_eq!(built.unwrap_err().raw_os_error(), Some(libc::EPERM));
        assert_eq!(tried, 1);
    }
}
