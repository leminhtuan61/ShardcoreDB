//! Multi-key commands on keys of several shards, made atomic by ordering
//! them.
//!
//! This is locking with an order by age. A command asks every shard that
//! owns some of its keys for all of them at once (a *reservation*), a shard
//! *holds* the keys for the command from the moment its turn has come until
//! the command has run there, and the command is carried out only when
//! every shard holds its keys. From Ren, Thomson and Abadi, "VLL: a lock
//! manager redesign for main memory database systems" (The VLDB Journal
//! 24(5), 2015), it takes the request for all keys in one step and the
//! small state per key in place of a lock manager (kept here only for the
//! keys that are reserved, in [`Ordered::keys`]). It does not take the
//! paper's agreement on one order before anything is requested (Calvin's
//! sequencing): the order is found shard by shard, and where two shards
//! disagree the older command wins.
//!
//! # The three steps
//!
//! The thread that receives a command is its *coordinator*
//! ([`Dispatcher::start_ordered`]).
//!
//! 1. **Reserve** ([`Step::Reserve`]). The coordinator gives the command an
//!    age ([`Ages`]) and sends every shard involved the keys it owns, its
//!    own shard included. A shard puts the reservation in age order
//!    ([`Dispatcher::shard_reserve`]).
//! 2. **Accepted** ([`Step::Accepted`]). A shard accepts a reservation when
//!    its turn has come on every key ([`Ordered::can_hold`]). It then holds
//!    the keys, sets memory aside for what the command stores, takes back
//!    the copies of hot keys the command writes, and answers with what the
//!    reply needs from it. When all shards have accepted, the command is
//!    *decided* ([`Dispatcher::decide`]): the client is answered.
//! 3. **Run** ([`Step::Run`]), or [`Step::Withdraw`] for a command that
//!    only reads: each shard carries out its part and lets go of the keys.
//!
//! Two reservations conflict if they share a key that one of them writes.
//! A shard on which an older reservation arrives while a conflicting
//! younger one holds the keys asks the coordinator of the younger one to
//! give way ([`Step::GiveWay`]). If that command is not decided yet, it is
//! reserved again on every shard with the same age, which takes the place of
//! the reservation that is there: the shard lets go of the keys and puts the
//! command behind the older one in one step, so no younger one gets in
//! between. If it is decided, its `Run` is on the way and the request is
//! ignored.
//!
//! # Why a command is seen whole
//!
//! Every key of a command is held on every shard from before the command
//! is decided until its part has run there, and a held key is neither read
//! nor written by anything that conflicts ([`Ordered::must_wait`]): not by
//! another reservation, and not by a plain command (one on keys of a single
//! shard), which waits in [`Ordered::plain`]. So everything else happens
//! either before the first shard accepted, and sees nothing of the command,
//! or after the part has run, and sees all of it. Two commands that
//! conflict run in the same order on every shard, the order in which they
//! were decided.
//!
//! # Why every command is decided in the end
//!
//! Take the oldest command that is not decided. On a shard it waits for
//!
//! - no reservation that waits, since none is older;
//! - reservations that hold a key it wants. Those that are not decided are
//!   younger and have been asked to give way when it arrived; those that
//!   are have their `Run` on the way;
//! - plain commands that arrived before it and wait for one of its keys.
//!   When it arrives they *inherit* its age, and so do the ones they wait
//!   for in turn ([`Ordered::inherit`]): younger commands that hold a key
//!   of theirs are asked to give way, and no younger one gets to hold such
//!   a key before them any more. Plain commands that arrive later do not
//!   keep it waiting.
//!
//! None of these waits for it, so it waits for messages only, and is
//! decided. Ages never change, and every thread gives out growing ones, so
//! every command becomes the oldest. A plain command waits for the
//! reservations that had arrived on its shard before it did, and for no
//! others.
//!
//! How many commands can go first: only older ones that arrive later. Every
//! answer of a shard carries the highest counter the shard has seen
//! ([`answer_head`]), and the coordinator goes on from there ([`Ages`]). So
//! once a command has reached a shard, another thread gives out ages older
//! than that of the command only until it hears from that shard. All it has
//! sent there by then, or sends until then, is undecided at that moment,
//! since the answer is missing. A command is therefore overtaken, for each
//! other thread, by no more commands than that thread has under way at one
//! moment: what each of its connections has sent and not been answered,
//! however far apart the counters of the threads were before. Commands that
//! another shard refuses for want of memory come on top, for as long as one
//! message and its answer take: a shard that is told to drop one answers
//! with its counter too ([`Step::Cancel`]).
//!
//! # Memory
//!
//! A command is answered before it has run, so a shard that accepts one
//! must be certain to have the memory for its pairs. It sets aside what
//! they need ([`Ordered::set_aside`]), and no plain write gets to use that
//! ([`Dispatcher::make_room`]). Without a policy for eviction a shard that
//! has less free than that refuses the command. With one it evicts other
//! keys until there is enough, and refuses only if nothing more may be
//! evicted.
//!
//! The store evicts nothing that an accepted reservation names, read or
//! written, from before the coordinator is told until the part has run or
//! the command is withdrawn ([`Dispatcher::keep_keys`]). So what a shard has
//! told about a key stays true, and of the pairs of one command none goes
//! to make room for another.
//!
//! All of this is plain data and function calls, like the rest of the
//! dispatcher: messages to another thread go into its batch, and messages
//! of a thread to its own shard into [`Ordered::local`].

use std::collections::hash_map::Entry;
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};

use shardcoredb_resp::{Parsed, Parser, Request, encode};
use shardcoredb_storage::{KeyExpiry, SetExpiry, StoreError};

use super::transaction::{self, After, Share};
use super::{
    Dispatcher, KeyList, Multi, Op, OpKind, Outcome, Reply, ServerStore, Ticket, key_hash,
    shard_of, shard_of_hashed,
};
use crate::command::{self, Command, Routing};
use crate::hot::{Held, HeldBody, HotKeys};
use crate::replies::{Body, Elements, ReplyQueue};

/// The messages of an ordered command, between its coordinator and the
/// shards that own its keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Step {
    /// Coordinator to shard: place this reservation, in the place of the
    /// one the command has there if it gave way.
    Reserve,
    /// Shard to coordinator: the keys are held for the command.
    Accepted,
    /// Shard to coordinator: the shard has no memory for the command, and
    /// has dropped the reservation.
    Refused,
    /// Shard to coordinator: an older command wants keys this one holds.
    GiveWay,
    /// Coordinator to shard: carry the part out and let go of the keys.
    Run,
    /// Coordinator to shard: let go of the keys.
    Withdraw,
    /// Coordinator to shard: let go of the keys of a command that another
    /// shard has refused.
    Cancel,
    /// Shard to coordinator: the answer to [`Step::Cancel`] if the shard had
    /// not given one before. It is only about the counter it carries.
    Counter,
    /// Not of an ordered command: a transaction whose keys are all on the
    /// shard, which carries it out as one plain operation. The bytes are a
    /// [`Share`](super::transaction::Share).
    Share,
    /// Shard to coordinator: the results of a share of a transaction,
    /// ordered or not; see [`Body::Share`].
    Results,
    /// Not of an ordered command: enter these keys in the table of watched
    /// keys, each with its index on the connection. Waits like a read.
    Watch,
    /// Shard to coordinator: the numbers of these keys; see
    /// [`Body::Watched`].
    Watched,
    /// Coordinator to shard: these keys are not watched any more, once for
    /// each time they are named.
    Unwatch,
}

/// What an ordered command does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum What {
    Mget,
    Exists,
    Mset,
    Del,
    Msetnx,
    /// A whole command on keys of one shard, as the bytes of the request:
    /// one that follows an undecided command of its connection and names
    /// one of its keys.
    Whole,
    /// A shard's share of a transaction; see the sibling module
    /// `transaction`.
    Share,
    /// Only in a share: a key that is watched, with its number.
    Watched,
}

impl What {
    pub(super) fn of(multi: Multi) -> Self {
        match multi {
            Multi::Mget => Self::Mget,
            Multi::Exists => Self::Exists,
            Multi::Mset => Self::Mset,
            Multi::Del => Self::Del,
        }
    }

    pub(super) fn from_byte(byte: u8) -> Self {
        match byte {
            0 => Self::Mget,
            1 => Self::Exists,
            2 => Self::Mset,
            3 => Self::Del,
            4 => Self::Msetnx,
            5 => Self::Whole,
            6 => Self::Share,
            _ => Self::Watched,
        }
    }

    /// The layout of the keys a shard is sent; see [`KeyList`].
    pub(super) fn list(self) -> Multi {
        match self {
            Self::Mget => Multi::Mget,
            Self::Exists => Multi::Exists,
            Self::Del => Multi::Del,
            Self::Mset | Self::Msetnx | Self::Whole | Self::Share | Self::Watched => Multi::Mset,
        }
    }

    /// `true` if the part of a shard is pairs to store.
    fn stores(self) -> bool {
        matches!(self, Self::Mset | Self::Msetnx)
    }
}

/// Gives out the ages of this thread's commands: a counter with the number
/// of the thread below it, so that no two commands of a server have the
/// same age. The age of a command is also its name in every message about
/// it.
///
/// The counter is raised past every age that reaches the shard of this
/// thread and to the counter of every shard that answers a command of this
/// thread. The second is what keeps a thread whose own shard is not asked
/// for anything from giving out ages older than everybody else's for as
/// many commands as the others are ahead.
///
/// Nothing is shared between threads. The order of ages is only used to
/// decide who waits, so a counter shared by all threads (one `fetch_add`
/// per command) could take the place of this type without any other change.
#[derive(Debug, Default)]
struct Ages {
    counter: u64,
}

impl Ages {
    /// Threads a server can have at most are far fewer.
    const THREAD_BITS: u32 = 16;

    fn next(&mut self, thread: usize) -> u64 {
        debug_assert!(thread < 1 << Self::THREAD_BITS);
        self.counter += 1;
        self.counter << Self::THREAD_BITS | thread as u64
    }

    fn see(&mut self, age: u64) {
        self.raise(age >> Self::THREAD_BITS);
    }

    /// Goes on from `counter`, that of another thread, if it is ahead.
    fn raise(&mut self, counter: u64) {
        self.counter = self.counter.max(counter);
    }

    /// The thread that gave out `age`: the coordinator of the command.
    fn thread(age: u64) -> usize {
        (age & ((1 << Self::THREAD_BITS) - 1)) as usize
    }
}

/// A hasher for ages and other counters, which come from this server and
/// need no protection from chosen keys, and for the hashes of keys: those of
/// one shard are equal modulo the number of shards, so with a power of two
/// they have their low bits in common, where a hash table looks first.
#[derive(Debug, Default)]
struct CounterHasher(u64);

impl Hasher for CounterHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.write_u64(self.0 ^ u64::from(byte));
        }
    }

    fn write_u64(&mut self, value: u64) {
        // The low bits of an age are the number of a thread, and a hash
        // table looks at the low bits and at the highest ones.
        let value = value.rotate_right(Ages::THREAD_BITS);
        let mixed = u128::from(value) * 0x9e37_79b9_7f4a_7c15;
        self.0 = mixed as u64 ^ (mixed >> 64) as u64;
    }
}

type ByCounter<V> = HashMap<u64, V, BuildHasherDefault<CounterHasher>>;

/// How many entries a table or list keeps room for when it has become
/// small again.
const KEPT: usize = 1024;

/// Gives back most of the memory of a table that has room for far more than
/// it holds: one command can name millions of keys. What this costs has
/// been paid for by the entries that were removed since the table was full.
fn trim<V>(table: &mut ByCounter<V>) {
    if table.capacity() > 2 * KEPT && table.len() < table.capacity() / 8 {
        table.shrink_to(KEPT.max(2 * table.len()));
    }
}

/// One shard's share of an undecided command.
#[derive(Debug)]
pub(super) struct Part {
    pub(super) shard: usize,
    /// The message [`Step::Reserve`]; its head is written each time the
    /// part is reserved.
    pub(super) message: Vec<u8>,
    accepted: bool,
    /// Nothing more is expected for the reservation sent last.
    answered: bool,
}

/// A command this thread coordinates, until it is decided.
#[derive(Debug)]
pub(super) struct Undecided {
    conn: u32,
    slot: u64,
    /// Counts the times the command was reserved; answers to an earlier
    /// attempt are ignored.
    attempt: u32,
    what: What,
    /// Results the reply slot waits for.
    pub(super) keys: u32,
    /// Bytes counted for the connection while the command is undecided.
    charge: usize,
    parts: Vec<Part>,
    /// The [`key_hash`] of every key; sorted if there are more than
    /// [`Self::FEW`].
    hashes: Vec<u64>,
    /// What the shards that accepted have sent for the reply. (The
    /// elements of an `MGET` go to the reply slot as they arrive, where
    /// they count as output of the connection.)
    found: u32,
    exists: bool,
    /// The earliest deadline of the watched keys of a transaction: when it
    /// has passed, one of them has changed.
    deadline_ms: Option<u64>,
    /// What a transaction has to do when its shares have been told to run.
    pub(super) after: After,
}

impl Undecided {
    pub(super) fn new(
        ticket: Ticket,
        what: What,
        parts: Vec<Part>,
        mut hashes: Vec<u64>,
        charge: usize,
    ) -> Self {
        if hashes.len() > Self::FEW {
            hashes.sort_unstable();
        }
        Self {
            conn: ticket.conn,
            slot: ticket.slot,
            attempt: 0,
            what,
            keys: hashes.len() as u32,
            charge,
            parts,
            hashes,
            found: 0,
            exists: false,
            deadline_ms: None,
            after: After::default(),
        }
    }

    /// So few hashes are gone through one by one.
    const FEW: usize = 32;

    fn names(&self, hash: u64) -> bool {
        if self.hashes.len() <= Self::FEW {
            self.hashes.contains(&hash)
        } else {
            self.hashes.binary_search(&hash).is_ok()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Placed {
    /// It has just arrived and is in no list yet.
    New,
    /// Its turn has not come: it is in [`KeyState::waiting`] of its keys.
    Waiting,
    /// It holds its keys, and the copies of hot keys it writes are being
    /// taken back.
    Preparing,
    /// It holds its keys and the coordinator has been told.
    Accepted,
}

/// A command's reservation on this shard.
#[derive(Debug)]
struct Reservation {
    attempt: u32,
    /// Its place among everything that has arrived on this shard.
    arrival: u64,
    /// The time by which the command judges deadlines, on every shard.
    time_ms: u64,
    what: What,
    ticket: Ticket,
    /// The [`key_hash`] of each key and whether it is written, sorted.
    keys: Vec<(u64, bool)>,
    writes: bool,
    payload: Vec<u8>,
    state: Placed,
    /// The index in `keys` of the one that kept it waiting when it was
    /// looked at last; see [`Ordered::can_hold`].
    stuck_at: usize,
    /// Its coordinator has been asked to give way.
    asked: bool,
    /// Bytes set aside for it.
    need: usize,
    /// The store does not evict its keys; see [`Dispatcher::keep_keys`].
    kept: bool,
    /// The count of arrivals when it was accepted; see [`Barrier`].
    accepted_at: u64,
}

/// What wants a key of this shard, for each key that is wanted. A command
/// can name very many keys that nobody else wants, so one that is held once
/// takes no more than this.
#[derive(Debug, Default)]
struct KeyState {
    /// The reservation that holds the key is a write.
    written: bool,
    /// The ages of the reservations that hold the key, one that writes it or
    /// any number that read it: the first is here (0: none), the others in
    /// [`Crowd::holders`].
    holder: u64,
    /// Everybody else who wants the key.
    crowd: Option<Box<Crowd>>,
}

#[derive(Debug, Default)]
struct Crowd {
    holders: Vec<u64>,
    /// The reservations that wait and name the key: their ages, oldest
    /// first, and whether they write it.
    waiting: Vec<(u64, bool)>,
    /// The plain commands that wait and name the key, in arrival order.
    plain: VecDeque<u64>,
}

impl KeyState {
    fn is_held(&self) -> bool {
        self.holder != 0
    }

    /// `true` if a command that writes the key, or one that reads it, must
    /// not have it now.
    fn is_held_against(&self, write: bool) -> bool {
        self.written || (write && self.is_held())
    }

    fn holders(&self) -> impl Iterator<Item = u64> + '_ {
        let first = (self.holder != 0).then_some(self.holder);
        let others = self.crowd.iter().flat_map(|crowd| &crowd.holders);
        first.into_iter().chain(others.copied())
    }

    /// See [`Crowd::waiting`].
    fn waiting(&self) -> &[(u64, bool)] {
        self.crowd.as_ref().map_or(&[], |crowd| &crowd.waiting)
    }

    /// The first of the plain commands that wait for the key.
    fn first_plain(&self) -> Option<u64> {
        self.crowd.as_ref()?.plain.front().copied()
    }

    fn last_plain(&self) -> Option<u64> {
        self.crowd.as_ref()?.plain.back().copied()
    }

    fn crowd(&mut self) -> &mut Crowd {
        self.crowd.get_or_insert_default()
    }

    fn hold(&mut self, age: u64, write: bool) {
        debug_assert!(!self.is_held_against(write));
        self.written = write;
        if self.holder == 0 {
            self.holder = age;
        } else {
            self.crowd().holders.push(age);
        }
    }

    fn let_go(&mut self, age: u64) {
        self.written = false;
        let others = self.crowd.as_mut().map(|crowd| &mut crowd.holders);
        if self.holder == age {
            self.holder = others.and_then(Vec::pop).unwrap_or(0);
        } else if let Some(others) = others
            && let Some(at) = others.iter().position(|&other| other == age)
        {
            others.swap_remove(at);
        } else {
            debug_assert!(false, "a key that was held is not");
        }
    }

    /// Takes the reservation `age` out of those that wait, if it is there.
    fn stop_waiting(&mut self, age: u64) {
        if let Some(crowd) = &mut self.crowd
            && let Ok(at) = crowd.waiting.binary_search_by_key(&age, |other| other.0)
        {
            crowd.waiting.remove(at);
        }
    }

    fn is_unused(&self) -> bool {
        !self.is_held()
            && self.crowd.as_ref().is_none_or(|crowd| {
                crowd.holders.is_empty() && crowd.waiting.is_empty() && crowd.plain.is_empty()
            })
    }
}

/// A command that is not ordered, as it reaches the shard that executes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Plain {
    /// The bytes of a request.
    Command,
    /// The keys of a multi-key command that are all on this shard.
    Keys(Multi),
    /// A transaction whose keys are all on this shard.
    Share,
    /// The keys of a `WATCH` on this shard.
    Watch,
}

/// A plain command that waits for a held key.
#[derive(Debug)]
struct Waiter {
    from: usize,
    ticket: Ticket,
    plain: Plain,
    bytes: Vec<u8>,
    keys: Vec<(u64, bool)>,
    /// As in [`Reservation`].
    stuck_at: usize,
    /// The age of the oldest reservation that waits for it, `u64::MAX` if
    /// none does. A younger reservation does not get a key of it first.
    inherited: u64,
}

/// What looks at the shard as a whole and so must not miss a write that
/// has been answered.
#[derive(Debug, Clone, Copy)]
pub(super) enum Look {
    /// Start the snapshot of this generation.
    Snapshot(u64),
    /// Send the figures of the shard to thread `from`.
    Stats { from: usize, ticket: Ticket },
}

/// A [`Look`] that waits for the writes that were accepted when it arrived.
/// Any of them may have been answered already. Reservations accepted later
/// are not waited for, so they cannot put it off.
#[derive(Debug)]
struct Barrier {
    /// The count of arrivals when it arrived.
    arrival: u64,
    /// Accepted writes that have not run or been let go yet.
    left: usize,
    look: Look,
}

/// Counts of what ordered commands did on one thread, for tests.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct OrderedStats {
    /// Commands this thread coordinated.
    pub commands: u64,
    /// Whole single-shard commands among them.
    pub followers: u64,
    /// Times a command of this thread gave way and was reserved again.
    pub gave_way: u64,
    /// Requests to give way that came too late: the command was decided.
    pub kept: u64,
    /// Reservations this shard refused for want of memory.
    pub refused: u64,
    /// Plain commands that waited for a held key on this shard.
    pub waited: u64,
    /// Plain commands that inherited the age of a reservation.
    pub inherited: u64,
    /// Reservations that waited for their turn on this shard.
    pub queued: u64,
    /// Snapshots of this shard that waited for accepted writes to run.
    pub snapshots_postponed: u64,
    /// Requests for the figures of this shard that did.
    pub counts_postponed: u64,
}

/// The state of ordered commands on one thread: those it coordinates, and
/// the reservations on its shard.
#[derive(Debug, Default)]
pub(super) struct Ordered {
    ages: Ages,
    /// By age.
    undecided: ByCounter<Undecided>,
    /// The ages of the undecided commands of each connection, in the order
    /// sent.
    by_conn: ByCounter<VecDeque<u64>>,

    /// Counts what arrives on this shard and may have to wait.
    arrivals: u64,
    /// The reservations on this shard, by age.
    placed: ByCounter<Reservation>,
    /// Plain commands waiting for a held key, by arrival.
    plain: ByCounter<Waiter>,
    /// Every key that is named by one of `placed` or `plain`.
    keys: ByCounter<KeyState>,
    /// Keys that were let go and that something may be waiting for; see
    /// [`Dispatcher::shard_settle`].
    freed: Vec<u64>,
    /// Bytes set aside for the pairs of accepted reservations.
    set_aside: usize,
    barriers: Vec<Barrier>,

    /// Messages of this thread to itself.
    local: VecDeque<(Step, Ticket, Vec<u8>)>,
    stats: OrderedStats,
}

/// The hashes of `keys`, sorted, each once.
fn hashed<'k>(keys: impl IntoIterator<Item = &'k [u8]>, write: bool) -> Vec<(u64, bool)> {
    hashed_each(keys.into_iter().map(|key| (key, write)))
}

/// The hashes of `keys`, sorted, each once: as written if any of its
/// mentions is a write.
fn hashed_each<'k>(keys: impl IntoIterator<Item = (&'k [u8], bool)>) -> Vec<(u64, bool)> {
    let keys = keys.into_iter().map(|(key, write)| (key_hash(key), write));
    let mut keys: Vec<(u64, bool)> = keys.collect();
    keys.sort_unstable();
    keys.dedup_by(|later, first| {
        let same = later.0 == first.0;
        if same {
            first.1 |= later.1;
        }
        same
    });
    keys
}

/// The keys of a request on `routing`, which is not
/// [`Routing::Anywhere`].
pub(super) fn keys_of<'r, 'k>(
    command: Command,
    routing: Routing,
    request: &'r Request<'_, 'k>,
) -> impl Iterator<Item = &'k [u8]> + Clone + 'r {
    let (step, most) = match routing {
        Routing::Anywhere => (1, 0),
        Routing::Key => (1, 1),
        Routing::EachKey | Routing::OneShard => match command {
            Command::Mset | Command::Msetnx => (2, usize::MAX),
            _ => (1, usize::MAX),
        },
    };
    request.args().skip(1).step_by(step).take(most)
}

/// The keys of a plain write whose present values must not be evicted to
/// make room for it: it may go on from them, as a counter does. Those an
/// `MSET` replaces may go.
fn kept_keys<'r, 'k>(
    command: Command,
    routing: Routing,
    request: &'r Request<'_, 'k>,
) -> impl Iterator<Item = &'k [u8]> + Clone + 'r {
    let most = if command == Command::Mset {
        0
    } else {
        usize::MAX
    };
    keys_of(command, routing, request).take(most)
}

/// The command of a request on keys of one shard and the keys it names.
pub(super) fn parse_whole(bytes: &[u8]) -> Option<(Command, Vec<&[u8]>)> {
    let mut parser = Parser::new();
    let Ok(Parsed::Request(request)) = parser.parse(bytes) else {
        return None;
    };
    let command = Command::parse(request.name()?)?;
    let keys = keys_of(command, command.routing(request.len()), &request).collect();
    Some((command, keys))
}

/// The keys of the part of a shard, as often as they are named.
fn keys_in(what: What, payload: &[u8]) -> Vec<&[u8]> {
    match what {
        What::Whole => parse_whole(payload)
            .map(|(_, keys)| keys)
            .unwrap_or_default(),
        What::Share => {
            let keys = Share::new(payload).keys().into_iter();
            keys.map(|key| key.0).collect()
        }
        _ => KeyList::keys(what.list(), payload).collect(),
    }
}

/// The head of every message: the command and the attempt it is about.
fn head(age: u64, attempt: u32) -> [u8; 12] {
    let mut head = [0; 12];
    head[..8].copy_from_slice(&age.to_le_bytes());
    head[8..].copy_from_slice(&attempt.to_le_bytes());
    head
}

/// Length of the head of an answer: the common head and a counter.
const ANSWER_HEAD: usize = 12 + 8;

/// The head of every message from a shard to a coordinator, which also
/// carries the counter of the ages of the thread that sends it.
fn answer_head(age: u64, attempt: u32, ages: &Ages) -> [u8; ANSWER_HEAD] {
    let mut bytes = [0; ANSWER_HEAD];
    bytes[..12].copy_from_slice(&head(age, attempt));
    bytes[12..].copy_from_slice(&ages.counter.to_le_bytes());
    bytes
}

/// Length of the head of a [`Step::Reserve`]: the common head, the time and
/// the kind of command. The keys of the shard follow.
pub(super) const RESERVE_HEAD: usize = 12 + 8 + 1;

/// Reads the fixed fields at the front of a message.
struct Fields<'a>(&'a [u8]);

impl<'a> Fields<'a> {
    fn take<const N: usize>(&mut self) -> [u8; N] {
        match self.0.split_first_chunk::<N>() {
            Some((head, rest)) => {
                self.0 = rest;
                *head
            }
            None => {
                debug_assert!(false, "a message of an ordered command ends early");
                self.0 = &[];
                [0; N]
            }
        }
    }

    fn u64(&mut self) -> u64 {
        u64::from_le_bytes(self.take())
    }

    fn u32(&mut self) -> u32 {
        u32::from_le_bytes(self.take())
    }

    fn u8(&mut self) -> u8 {
        self.take::<1>()[0]
    }
}

/// The index of the first of `keys` that `keeps_waiting`, from `start` on and
/// then from the front.
fn next_stuck(
    keys: &[(u64, bool)],
    start: usize,
    keeps_waiting: impl Fn(&(u64, bool)) -> bool,
) -> Option<usize> {
    let (before, from) = keys.split_at(start.min(keys.len()));
    let after = from.iter().position(&keeps_waiting);
    after
        .map(|at| before.len() + at)
        .or_else(|| before.iter().position(&keeps_waiting))
}

impl Ordered {
    /// `true` if a plain command on `keys` has to wait: a reservation holds
    /// one of the keys in a way that conflicts, or a plain command that
    /// arrived earlier waits for one of them.
    ///
    /// A reservation that only waits does not count. Its command cannot be
    /// decided before this shard has accepted it, so nobody can have seen
    /// its reply. One that holds a key may be decided already.
    fn must_wait(&self, keys: &[(u64, bool)]) -> bool {
        !self.keys.is_empty()
            && keys.iter().any(|&(hash, write)| {
                self.keys
                    .get(&hash)
                    .is_some_and(|key| key.first_plain().is_some() || key.is_held_against(write))
            })
    }

    /// `true` if the turn of the reservation `age` has come. On each of its
    /// keys
    ///
    /// - no reservation holds the key in a way that conflicts;
    /// - no older one that conflicts waits for it;
    /// - no plain command waits for it that arrived earlier (it may be of
    ///   the same connection, and it must not wait for ever) or that has
    ///   inherited an older age.
    ///
    /// The key that keeps it waiting is remembered and looked at first the
    /// next time. So while its keys are let go one after another, each time
    /// with a look at who can have them, a command of many keys goes through
    /// all of them about once, and not once for each of them.
    fn can_hold(&mut self, age: u64) -> bool {
        let Some(placed) = self.placed.get(&age) else {
            return false;
        };
        let is_new = placed.state == Placed::New;
        if is_new && self.keys.is_empty() {
            return true;
        }
        let keeps_waiting = |&(hash, write): &(u64, bool)| {
            let Some(key) = self.keys.get(&hash) else {
                return !is_new;
            };
            key.is_held_against(write)
                || key
                    .waiting()
                    .iter()
                    .take_while(|other| other.0 < age)
                    .any(|other| write || other.1)
                // The first one arrived first, and has inherited the
                // oldest age of them all: whoever waits for a later one
                // waits for it too.
                || key.first_plain().is_some_and(|first| {
                    placed.arrival > first
                        || self.plain.get(&first).is_some_and(|plain| plain.inherited <= age)
                })
        };
        match next_stuck(&placed.keys, placed.stuck_at, keeps_waiting) {
            None => true,
            Some(at) => {
                if let Some(placed) = self.placed.get_mut(&age) {
                    placed.stuck_at = at;
                }
                false
            }
        }
    }

    /// Marks the reservations younger than `age` that hold one of `keys`
    /// in a way that conflicts, and appends them to `ask`: they are to be
    /// asked to give way, each once.
    fn ask_holders(&mut self, keys: &[(u64, bool)], age: u64, ask: &mut Vec<(u64, u32, Ticket)>) {
        for &(hash, write) in keys {
            let Some(key) = self.keys.get(&hash) else {
                continue;
            };
            if !key.is_held_against(write) {
                continue;
            }
            for holder in key.holders().filter(|&holder| holder > age) {
                if let Some(other) = self.placed.get_mut(&holder)
                    && !other.asked
                {
                    other.asked = true;
                    ask.push((holder, other.attempt, other.ticket));
                }
            }
        }
    }

    /// A reservation of `age` waits for the plain command `arrival`, which
    /// takes over its age if it is older than what it has: with an age of
    /// its own, a plain command is waited for and lets others pass like a
    /// reservation. The same goes for the plain commands it waits for in
    /// turn, those before it on one of its keys.
    fn inherit(&mut self, arrival: u64, age: u64, ask: &mut Vec<(u64, u32, Ticket)>) {
        let mut next = vec![arrival];
        while let Some(arrival) = next.pop() {
            let Some(plain) = self.plain.get_mut(&arrival) else {
                debug_assert!(false, "a command waits for one that is gone");
                continue;
            };
            if plain.inherited <= age {
                continue;
            }
            plain.inherited = age;
            self.stats.inherited += 1;
            let keys = plain.keys.clone();
            self.ask_holders(&keys, age, ask);
            for (hash, _) in keys {
                let key = self.keys.get(&hash).and_then(|key| key.crowd.as_ref());
                let queue = key.map(|crowd| &crowd.plain);
                let before = queue.and_then(|queue| {
                    let at = queue.binary_search(&arrival).ok()?;
                    at.checked_sub(1).map(|at| queue[at])
                });
                next.extend(before);
            }
        }
    }

    /// Puts the reservation `age`, whose turn has not come, in the lists of
    /// its keys. Returns who is to be asked to give way for it.
    fn queue(&mut self, age: u64) -> Vec<(u64, u32, Ticket)> {
        let mut ask = Vec::new();
        let Some(placed) = self.placed.get_mut(&age) else {
            return ask;
        };
        placed.state = Placed::Waiting;
        // Taken out while the lists of the keys are worked on.
        let keys = std::mem::take(&mut placed.keys);
        for &(hash, write) in &keys {
            let waiting = &mut self.keys.entry(hash).or_default().crowd().waiting;
            let at = waiting.partition_point(|other| other.0 < age);
            waiting.insert(at, (age, write));
        }
        self.ask_holders(&keys, age, &mut ask);
        for (hash, _) in &keys {
            let last = self.keys.get(hash).and_then(KeyState::last_plain);
            if let Some(last) = last {
                self.inherit(last, age, &mut ask);
            }
        }
        if let Some(placed) = self.placed.get_mut(&age) {
            placed.keys = keys;
        }
        ask
    }

    /// Lets the reservation `age`, whose turn has come, hold its keys, and
    /// sets `need` bytes aside for it.
    fn hold(&mut self, age: u64, need: usize) {
        let Some(placed) = self.placed.get_mut(&age) else {
            return;
        };
        let waited = placed.state == Placed::Waiting;
        placed.state = Placed::Preparing;
        placed.need = need;
        self.set_aside += need;
        for &(hash, write) in &placed.keys {
            let key = self.keys.entry(hash).or_default();
            if waited {
                key.stop_waiting(age);
            }
            key.hold(age, write);
        }
    }

    /// Takes the reservation `age` off the shard and lets go of what it
    /// held.
    fn take(&mut self, age: u64) -> Option<Reservation> {
        let placed = self.placed.remove(&age)?;
        self.set_aside -= placed.need;
        if placed.state == Placed::New {
            return Some(placed);
        }
        for &(hash, _) in &placed.keys {
            let Entry::Occupied(mut entry) = self.keys.entry(hash) else {
                debug_assert!(false, "a key of a reservation is not in the table");
                continue;
            };
            let key = entry.get_mut();
            if placed.state == Placed::Waiting {
                key.stop_waiting(age);
            } else {
                key.let_go(age);
            }
            if key.is_unused() {
                entry.remove();
            } else if !key.is_held() || placed.state == Placed::Waiting {
                // While others still read the key, what waits for it is a
                // write, and goes on waiting.
                self.freed.push(hash);
            }
        }
        Some(placed)
    }

    /// The plain command to execute next among those that wait for the key
    /// `hash`: the one that arrived first, if nothing keeps it waiting any
    /// more. It is taken off the shard.
    fn next_plain(&mut self, hash: u64) -> Option<Waiter> {
        let arrival = self.keys.get(&hash)?.first_plain()?;
        let waiter = self.plain.get_mut(&arrival)?;
        let stuck = next_stuck(&waiter.keys, waiter.stuck_at, |&(hash, write)| {
            self.keys
                .get(&hash)
                .is_none_or(|key| key.first_plain() != Some(arrival) || key.is_held_against(write))
        });
        if let Some(at) = stuck {
            waiter.stuck_at = at;
            return None;
        }
        let waiter = self.plain.remove(&arrival)?;
        for &(hash, _) in &waiter.keys {
            if let Entry::Occupied(mut entry) = self.keys.entry(hash) {
                entry.get_mut().crowd().plain.pop_front();
                if entry.get().is_unused() {
                    entry.remove();
                } else {
                    self.freed.push(hash);
                }
            }
        }
        Some(waiter)
    }

    /// Appends to `ages` the reservations waiting for the key `hash` whose
    /// turn may have come: the oldest, and if it only reads the key those
    /// after it that do so too.
    fn next_reservations(&self, hash: u64, ages: &mut Vec<u64>) {
        let Some(key) = self.keys.get(&hash) else {
            return;
        };
        match key.waiting().first() {
            Some(&(age, true)) => ages.push(age),
            Some(_) => ages.extend(
                key.waiting()
                    .iter()
                    .take_while(|other| !other.1)
                    .map(|other| other.0),
            ),
            None => {}
        }
    }

    /// `true` if the part of `conn`'s commands that are not decided yet
    /// name the key `hash`.
    pub(super) fn follows_undecided(&self, conn: u32, hash: u64) -> bool {
        self.by_conn.get(&u64::from(conn)).is_some_and(|sent| {
            sent.iter()
                .filter_map(|age| self.undecided.get(age))
                .any(|command| command.names(hash))
        })
    }
}

impl<S: ServerStore> Dispatcher<S> {
    /// What ordered commands did on this thread.
    pub fn ordered_stats(&self) -> OrderedStats {
        self.ordered.stats
    }

    /// The age of the first command of connection `conn` that this thread
    /// has not decided yet.
    pub fn first_undecided(&self, conn: u32) -> Option<u64> {
        let sent = self.ordered.by_conn.get(&u64::from(conn))?;
        sent.front().copied()
    }

    /// `true` if nothing of an ordered command is left on this thread: no
    /// command to decide, no reservation, no held key, no command waiting
    /// for one, no byte set aside.
    pub fn ordered_idle(&self) -> bool {
        let ordered = &self.ordered;
        self.busy == 0
            && ordered.undecided.is_empty()
            && ordered.by_conn.is_empty()
            && ordered.placed.is_empty()
            && ordered.plain.is_empty()
            && ordered.keys.is_empty()
            && ordered.freed.is_empty()
            && ordered.set_aside == 0
            && ordered.barriers.is_empty()
            && ordered.local.is_empty()
    }

    /// Brings up to date what the fast path of every command tests: 0 if
    /// this thread coordinates no command and its shard has no reservation
    /// and no command that waits.
    fn note_busy(&mut self) {
        let ordered = &self.ordered;
        self.busy = ordered.undecided.len()
            + ordered.placed.len()
            + ordered.plain.len()
            + ordered.barriers.len()
            + ordered.local.len();
    }

    /// Sends a message of an ordered command to thread `to`.
    fn post(&mut self, to: usize, step: Step, ticket: Ticket, bytes: &[u8]) {
        if to == self.id {
            let message = (step, ticket, bytes.to_vec());
            self.ordered.local.push_back(message);
        } else {
            self.outgoing[to].push_op(OpKind::Ordered(step), ticket, bytes);
        }
    }

    /// Handles the messages this thread has sent to itself.
    pub(super) fn run_local(&mut self, deliver: &mut impl FnMut(Ticket, Body<'_>)) {
        if self.ordered.local.is_empty() {
            return;
        }
        while let Some((step, ticket, bytes)) = self.ordered.local.pop_front() {
            self.ordered_step(self.id, step, ticket, &bytes, deliver);
        }
        self.note_busy();
    }

    /// Handles one message of an ordered command from thread `from`.
    pub(super) fn ordered_step(
        &mut self,
        from: usize,
        step: Step,
        ticket: Ticket,
        bytes: &[u8],
        deliver: &mut impl FnMut(Ticket, Body<'_>),
    ) {
        match step {
            Step::Reserve => self.shard_reserve(ticket, bytes),
            Step::Run => self.shard_run(bytes),
            Step::Withdraw => {
                self.shard_withdraw(bytes);
            }
            Step::Cancel => self.shard_cancel(ticket, bytes),
            Step::Counter => {
                self.read_answer(bytes);
            }
            Step::Accepted => self.accepted(from, bytes, deliver),
            Step::Refused => self.refused(from, bytes),
            Step::GiveWay => self.give_way(bytes, deliver),
            Step::Share => {
                if self.busy == 0 || !self.receive_share_busy(from, ticket, bytes) {
                    self.run_share(from, ticket, bytes);
                }
            }
            Step::Results => {
                self.awaiting = self.awaiting.saturating_sub(1);
                deliver(ticket, Body::Share(bytes));
            }
            Step::Watch => self.receive_watch(from, ticket, bytes),
            Step::Watched => {
                self.awaiting = self.awaiting.saturating_sub(1);
                deliver(ticket, Body::Watched(bytes));
            }
            Step::Unwatch => self.unwatch_keys(bytes),
        }
        self.note_busy();
    }

    // The coordinator.

    /// Step 1 for `MGET`, `MSET`, `DEL`, `EXISTS` or `MSETNX` on keys of
    /// more than one shard: splits the keys by shard and reserves them.
    pub(super) fn start_ordered(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        request: Request<'_, '_>,
        what: What,
    ) {
        let mut parts: Vec<Part> = Vec::new();
        let mut hashes = Vec::with_capacity(request.len());
        let mut bytes = 0;
        let mut args = request.args().skip(1);
        while let Some(key) = args.next() {
            let value: &[u8] = if what.stores() {
                args.next().unwrap_or_default()
            } else {
                &[]
            };
            let hash = key_hash(key);
            let shard = shard_of_hashed(key, hash, self.shards);
            let index = match parts.iter().position(|part| part.shard == shard) {
                Some(index) => index,
                None => {
                    parts.push(Part::new(shard, what));
                    parts.len() - 1
                }
            };
            let list = &mut parts[index].message;
            if what == What::Mget {
                list.extend_from_slice(&(hashes.len() as u32).to_le_bytes());
            }
            KeyList::push(list, key);
            if what.stores() {
                KeyList::push(list, value);
            }
            hashes.push(hash);
            bytes += key.len() + value.len();
        }
        let keys = hashes.len();
        let slot = match what {
            What::Mget => queue.mget_ordered(keys),
            What::Mset => queue.status(keys),
            _ => queue.count(keys),
        };
        let ticket = Ticket { conn, slot };
        self.begin(queue, Undecided::new(ticket, what, parts, hashes, bytes));
    }

    /// Gives `command` its age and reserves its keys. Its bytes are counted
    /// for its connection until it is decided.
    pub(super) fn begin(&mut self, queue: &mut ReplyQueue, command: Undecided) {
        queue.charge(command.charge);
        let conn = command.conn;
        let ordered = &mut *self.ordered;
        let age = ordered.ages.next(self.id);
        ordered.stats.commands += 1;
        ordered.stats.followers += u64::from(command.what == What::Whole);
        ordered.undecided.insert(age, command);
        let sent = ordered.by_conn.entry(u64::from(conn)).or_default();
        sent.push_back(age);
        self.reserve(age);
        self.note_busy();
        // This thread's own shard can refuse here and now, and no message
        // from another thread need follow that would deliver the refusal.
        self.release_all(&mut |ticket, body| {
            debug_assert_eq!(ticket.conn, conn, "a reply for another connection");
            queue.complete(ticket.slot, body);
        });
    }

    /// Sends the reservation of every part of the command `age`.
    fn reserve(&mut self, age: u64) {
        let now_ms = self.engine.now_ms();
        let own = self.id;
        let Some(command) = self.ordered.undecided.get_mut(&age) else {
            return;
        };
        command.found = 0;
        command.exists = false;
        command.deadline_ms = None;
        let ticket = Ticket {
            conn: command.conn,
            slot: command.slot,
        };
        let mut mine = None;
        for part in &mut command.parts {
            part.accepted = false;
            part.answered = false;
            part.message[..12].copy_from_slice(&head(age, command.attempt));
            part.message[12..20].copy_from_slice(&now_ms.to_le_bytes());
            if part.shard == own {
                mine = Some(part.message.clone());
            } else {
                self.awaiting += 1;
                self.outgoing[part.shard].push_op(
                    OpKind::Ordered(Step::Reserve),
                    ticket,
                    &part.message,
                );
            }
        }
        if let Some(message) = mine {
            let message = (Step::Reserve, ticket, message);
            self.ordered.local.push_back(message);
        }
    }

    /// Tells every shard but `refused`, which has refused it, to let go of
    /// the command `age`.
    fn cancel(&mut self, age: u64, refused: usize) {
        self.expect_nothing(age);
        let Some(command) = self.ordered.undecided.get_mut(&age) else {
            return;
        };
        let ticket = Ticket {
            conn: command.conn,
            slot: command.slot,
        };
        let shards: Vec<usize> = command.parts.iter().map(|part| part.shard).collect();
        for shard in shards.into_iter().filter(|&shard| shard != refused) {
            self.post(shard, Step::Cancel, ticket, &head(age, 0));
        }
    }

    /// The shards that have not answered the last reservation of `age` are
    /// not waited for any more.
    fn expect_nothing(&mut self, age: u64) {
        let Some(command) = self.ordered.undecided.get_mut(&age) else {
            return;
        };
        for part in &mut command.parts {
            if !part.answered && part.shard != self.id {
                self.awaiting = self.awaiting.saturating_sub(1);
            }
            part.answered = true;
            part.accepted = false;
        }
    }

    /// The command and attempt an answer of a shard is about, and the rest
    /// of the message. The ages of this thread go on from the counter it
    /// carries, whatever becomes of the answer.
    fn read_answer<'b>(&mut self, bytes: &'b [u8]) -> (u64, u32, Fields<'b>) {
        let mut fields = Fields(bytes);
        let (age, attempt) = (fields.u64(), fields.u32());
        self.ordered.ages.raise(fields.u64());
        (age, attempt, fields)
    }

    /// The undecided command of this thread that the message `bytes` from
    /// `from` answers, with the rest of the message; `None` if it answers
    /// an earlier attempt.
    fn answered<'b>(&mut self, from: usize, bytes: &'b [u8]) -> Option<(u64, Fields<'b>)> {
        let (age, attempt, fields) = self.read_answer(bytes);
        let command = self.ordered.undecided.get_mut(&age)?;
        if command.attempt != attempt {
            return None;
        }
        let part = command.parts.iter_mut().find(|part| part.shard == from)?;
        if part.answered {
            return None;
        }
        part.answered = true;
        if from != self.id {
            self.awaiting = self.awaiting.saturating_sub(1);
        }
        Some((age, fields))
    }

    /// Step 2, on the coordinator: shard `from` holds its keys.
    /// The values of an `MGET` go on to its reply slot at once, straight
    /// out of the message.
    fn accepted(&mut self, from: usize, bytes: &[u8], deliver: &mut impl FnMut(Ticket, Body<'_>)) {
        let Some((age, mut fields)) = self.answered(from, bytes) else {
            return;
        };
        let (found, exists) = (fields.u32(), fields.u8() != 0);
        let Some(command) = self.ordered.undecided.get_mut(&age) else {
            return;
        };
        if let Some(part) = command.parts.iter_mut().find(|part| part.shard == from) {
            part.accepted = true;
        }
        command.found += found;
        command.exists |= exists;
        if command.what == What::Share && !fields.0.is_empty() {
            let deadline_ms = fields.u64();
            let earliest = command.deadline_ms.unwrap_or(u64::MAX).min(deadline_ms);
            command.deadline_ms = Some(earliest);
        }
        let conn = command.conn;
        if command.what == What::Mget {
            let slot = command.slot;
            deliver(Ticket { conn, slot }, Body::Elements(fields.0));
        }
        self.decide_ready(conn);
    }

    /// A shard has no memory for its part: the command stores nothing.
    fn refused(&mut self, from: usize, bytes: &[u8]) {
        let Some((age, fields)) = self.answered(from, bytes) else {
            return;
        };
        self.cancel(age, from);
        let Some(command) = self.forget(age) else {
            return;
        };
        let ticket = Ticket {
            conn: command.conn,
            slot: command.slot,
        };
        let body = HeldBody::Failed {
            error: fields.0.to_vec(),
            keys: command.keys,
        };
        self.released.push(Held::Local { ticket, body });
        self.unwatch_parts(&command);
        self.decide_ready(command.conn);
    }

    /// A shard asks a command of this thread to give way to an older one.
    fn give_way(&mut self, bytes: &[u8], deliver: &mut impl FnMut(Ticket, Body<'_>)) {
        let (age, attempt, _) = self.read_answer(bytes);
        let current = self.ordered.undecided.get(&age);
        match current.map(|command| command.attempt) {
            Some(current) if current == attempt => {
                self.ordered.stats.gave_way += 1;
                self.expect_nothing(age);
                if let Some(command) = self.ordered.undecided.get_mut(&age) {
                    command.attempt += 1;
                    if command.what == What::Mget {
                        let ticket = Ticket {
                            conn: command.conn,
                            slot: command.slot,
                        };
                        deliver(ticket, Body::Restart);
                    }
                }
                self.reserve(age);
            }
            // It gave way already, to this or another shard.
            Some(_) => {}
            // Decided: its keys are let go when its `Run` arrives.
            None => self.ordered.stats.kept += 1,
        }
    }

    /// Takes a command that is decided or refused off the list, and its
    /// bytes off the account of its connection.
    fn forget(&mut self, age: u64) -> Option<Undecided> {
        let ordered = &mut *self.ordered;
        let command = ordered.undecided.remove(&age)?;
        if command.charge > 0 {
            let ticket = Ticket {
                conn: command.conn,
                slot: command.slot,
            };
            let body = HeldBody::Uncharge(command.charge);
            self.released.push(Held::Local { ticket, body });
        }
        if let Entry::Occupied(mut sent) = ordered.by_conn.entry(u64::from(command.conn)) {
            sent.get_mut().retain(|&other| other != age);
            if sent.get().is_empty() {
                sent.remove();
            }
        }
        trim(&mut ordered.undecided);
        trim(&mut ordered.by_conn);
        Some(command)
    }

    /// Decides the commands of connection `conn` that every shard has
    /// accepted, in the order the connection sent them: a command waits
    /// for the ones before it.
    fn decide_ready(&mut self, conn: u32) {
        loop {
            let ordered = &self.ordered;
            let sent = ordered.by_conn.get(&u64::from(conn));
            let Some(&age) = sent.and_then(|sent| sent.front()) else {
                return;
            };
            let ready = ordered
                .undecided
                .get(&age)
                .is_some_and(|command| command.parts.iter().all(|part| part.accepted));
            if !ready {
                return;
            }
            self.decide(age);
        }
    }

    /// "All accepted": every key of the command is held on every shard.
    /// The reply is known, and what the command writes cannot fail, so the
    /// client is answered here; step 3 goes out to the shards.
    fn decide(&mut self, age: u64) {
        let Some(command) = self.forget(age) else {
            return;
        };
        let ticket = Ticket {
            conn: command.conn,
            slot: command.slot,
        };
        let keys = command.keys;
        let count = |found| Some(HeldBody::Count { found, keys });
        // A watched key that has expired has changed.
        let now_ms = self.engine.now_ms();
        let expired = command.deadline_ms.is_some_and(|d| now_ms > d);
        let (run, body) = match command.what {
            What::Mget => (false, Some(HeldBody::Decided)),
            What::Exists => (false, count(command.found)),
            What::Del => (true, count(command.found)),
            What::Msetnx => (!command.exists, count(u32::from(!command.exists))),
            What::Mset => {
                let error = Vec::new();
                (true, Some(HeldBody::Status { error, keys }))
            }
            What::Share if expired => {
                let mut error = Vec::new();
                encode::null_array(&mut error);
                (false, Some(HeldBody::Failed { error, keys }))
            }
            What::Watched => {
                debug_assert!(false, "a watched key is not a command");
                (false, None)
            }
            // The shards that run it send the reply.
            What::Whole | What::Share => (true, None),
        };
        let step = if run { Step::Run } else { Step::Withdraw };
        let mut message = head(age, command.attempt).to_vec();
        if command.what == What::Share {
            // The one time of the transaction.
            message.extend_from_slice(&now_ms.to_le_bytes());
        }
        for part in &command.parts {
            if body.is_none() && part.shard != self.id {
                self.awaiting += 1;
            }
            self.post(part.shard, step, ticket, &message);
        }
        self.unwatch_parts(&command);
        if let Some(body) = body {
            self.released.push(Held::Local { ticket, body });
        }
        if run {
            self.look_after(ticket, &command.after);
        }
    }

    /// The watched keys of a transaction that is decided or refused are not
    /// watched any more. To each shard this goes behind what ends its
    /// reservation.
    fn unwatch_parts(&mut self, command: &Undecided) {
        if command.what != What::Share {
            return;
        }
        for part in &command.parts {
            let mut list = Vec::new();
            for (key, _) in Share::new(&part.message[RESERVE_HEAD..]).watched() {
                KeyList::push(&mut list, key);
            }
            if !list.is_empty() {
                let ticket = Ticket { conn: 0, slot: 0 };
                self.post(part.shard, Step::Unwatch, ticket, &list);
            }
        }
    }

    /// A request of connection `conn` that is not ordered, while this
    /// thread coordinates commands or its shard has reservations. Returns
    /// `true` if the request has been dealt with here, `false` if it is to
    /// be executed as always.
    ///
    /// - A command on keys of one shard that follows an undecided command
    ///   of its connection and names one of its keys takes effect after
    ///   it: it is reserved on its shard and decided after it.
    /// - A command on keys of this shard waits if one of them is held.
    /// - A write on this shard is refused if it would use memory that is
    ///   set aside for accepted reservations, and no other can be made free
    ///   by eviction.
    pub(super) fn dispatch_busy(
        &mut self,
        conn: u32,
        queue: &mut ReplyQueue,
        command: Command,
        routing: Routing,
        request: Request<'_, '_>,
        raw: &[u8],
    ) -> bool {
        let mut keys = keys_of(command, routing, &request);
        let Some(first) = keys.next() else {
            return false;
        };
        let first_hash = key_hash(first);
        let shard = shard_of_hashed(first, first_hash, self.shards);
        let write = !command.is_read();
        // Most commands name one key and are not concerned.
        if matches!(routing, Routing::Key)
            && !self.ordered.follows_undecided(conn, first_hash)
            && (shard != self.id
                || (!self.ordered.keys.contains_key(&first_hash)
                    && (!write || self.ordered.set_aside == 0)))
        {
            return false;
        }
        if keys.any(|key| shard_of(key, self.shards) != shard) {
            return false;
        }
        let (one, all);
        let keys: &[(u64, bool)] = if matches!(routing, Routing::Key) {
            one = [(first_hash, write)];
            &one
        } else {
            all = hashed(keys_of(command, routing, &request), write);
            &all
        };
        if keys
            .iter()
            .any(|key| self.ordered.follows_undecided(conn, key.0))
        {
            let slot = queue.pending();
            let mut part = Part::new(shard, What::Whole);
            part.message.extend_from_slice(raw);
            let hashes = keys.iter().map(|key| key.0).collect();
            let ticket = Ticket { conn, slot };
            let command = Undecided::new(ticket, What::Whole, vec![part], hashes, raw.len());
            self.begin(queue, command);
            return true;
        }
        if shard != self.id {
            return false;
        }
        if self.ordered.must_wait(keys) {
            let ticket = Ticket {
                conn,
                slot: queue.pending(),
            };
            self.wait(self.id, ticket, Plain::Command, raw, keys.to_vec());
            return true;
        }
        let need = self.plain_need(command, request);
        if !self.make_room(need, kept_keys(command, routing, &request)) {
            command::store_error(queue.local(), StoreError::OutOfMemory);
            return true;
        }
        false
    }

    // The shard.

    /// The request `request`, whose bytes are `raw`, from thread `from`,
    /// while this shard has reservations. Returns `true` if it has been
    /// dealt with here: it waits for a held key, or it is refused for memory
    /// that is set aside. Of a command on one key that does not wait, which
    /// is nearly every one, only the key is hashed and looked up.
    pub(super) fn receive_busy(
        &mut self,
        from: usize,
        ticket: Ticket,
        request: Request<'_, '_>,
        raw: &[u8],
    ) -> bool {
        if self.ordered.keys.is_empty() {
            // This thread only coordinates, or its shard only has figures
            // to send: nothing is held and nothing is set aside.
            return false;
        }
        let Some(command) = request.name().and_then(Command::parse) else {
            return false;
        };
        let routing = command.routing(request.len());
        let write = !command.is_read();
        let (one, all);
        let keys: &[(u64, bool)] = match routing {
            Routing::Key => {
                one = [(key_hash(request.get(1).unwrap_or_default()), write)];
                &one
            }
            _ => {
                all = hashed(keys_of(command, routing, &request), write);
                &all
            }
        };
        if self.ordered.must_wait(keys) {
            self.wait(from, ticket, Plain::Command, raw, keys.to_vec());
            return true;
        }
        let need = self.plain_need(command, request);
        let kept = kept_keys(command, routing, &request);
        self.refuse_if_short(from, ticket, need, kept, None)
    }

    /// [`receive_busy`](Self::receive_busy) for the keys of a multi-key
    /// command that are all on this shard.
    pub(super) fn receive_keys_busy(
        &mut self,
        from: usize,
        ticket: Ticket,
        multi: Multi,
        bytes: &[u8],
    ) -> bool {
        if self.ordered.keys.is_empty() {
            return false;
        }
        let write = matches!(multi, Multi::Del | Multi::Mset);
        let keys = hashed(KeyList::keys(multi, bytes), write);
        if self.ordered.must_wait(&keys) {
            self.wait(from, ticket, Plain::Keys(multi), bytes, keys);
            return true;
        }
        self.refuse_keys_if_short(from, ticket, multi, bytes)
    }

    /// [`receive_busy`](Self::receive_busy) for a transaction whose keys are
    /// all on this shard. Whether there is the memory for it is asked when
    /// it runs, whether or not any is set aside.
    pub(super) fn receive_share_busy(&mut self, from: usize, ticket: Ticket, share: &[u8]) -> bool {
        if self.ordered.keys.is_empty() {
            return false;
        }
        let keys = hashed_each(Share::new(share).keys());
        if self.ordered.must_wait(&keys) {
            self.wait(from, ticket, Plain::Share, share, keys);
            return true;
        }
        false
    }

    fn wait(
        &mut self,
        from: usize,
        ticket: Ticket,
        plain: Plain,
        bytes: &[u8],
        keys: Vec<(u64, bool)>,
    ) {
        let ordered = &mut *self.ordered;
        ordered.stats.waited += 1;
        ordered.arrivals += 1;
        for &(hash, _) in &keys {
            let key = ordered.keys.entry(hash).or_default();
            key.crowd().plain.push_back(ordered.arrivals);
        }
        ordered.plain.insert(
            ordered.arrivals,
            Waiter {
                from,
                ticket,
                plain,
                bytes: bytes.to_vec(),
                keys,
                stuck_at: 0,
                inherited: u64::MAX,
            },
        );
        self.note_busy();
    }

    /// The keys `bytes` of a `WATCH` of a connection of thread `from`. From
    /// here on no change of them is missed. Their numbers are read like a
    /// value: if a key is held for a write, once that has run. It may have
    /// been answered already, and is not a change after the `WATCH`.
    pub(super) fn receive_watch(&mut self, from: usize, ticket: Ticket, bytes: &[u8]) {
        for key in KeyList::keys(Multi::Mget, bytes) {
            self.engine.store_mut().watch(key);
        }
        if !self.ordered.keys.is_empty() {
            let keys = hashed(KeyList::keys(Multi::Mget, bytes), false);
            if self.ordered.must_wait(&keys) {
                return self.wait(from, ticket, Plain::Watch, bytes, keys);
            }
        }
        self.answer_watch(from, ticket, bytes);
    }

    /// Executes a plain command for thread `from` (this thread: for one
    /// of its own connections) and sends the reply to `ticket`.
    fn run_plain(&mut self, from: usize, ticket: Ticket, plain: Plain, bytes: &[u8]) {
        match plain {
            Plain::Keys(multi) => {
                if !self.refuse_keys_if_short(from, ticket, multi, bytes) {
                    self.execute_keys_for(from, ticket, multi, bytes);
                }
            }
            Plain::Share => self.run_share(from, ticket, bytes),
            Plain::Watch => self.answer_watch(from, ticket, bytes),
            Plain::Command => {
                let mut parser = Parser::new();
                let Ok(Parsed::Request(request)) = parser.parse(bytes) else {
                    debug_assert!(false, "a request that was parsed before is malformed");
                    return;
                };
                if let Some(command) = request.name().and_then(Command::parse) {
                    let need = self.plain_need(command, request);
                    let kept = kept_keys(command, command.routing(request.len()), &request);
                    if self.refuse_if_short(from, ticket, need, kept, None) {
                        return;
                    }
                }
                if from == self.id {
                    self.execute_ticket(ticket, request);
                } else {
                    self.execute_for(from, ticket, request);
                }
            }
        }
    }

    /// Executes a command of one of this thread's connections whose reply
    /// slot is `ticket`: one that had to wait, so its reply is delivered
    /// with the results of other threads.
    fn execute_ticket(&mut self, ticket: Ticket, request: Request<'_, '_>) {
        let mut reply = Vec::new();
        let command = request.name().and_then(Command::parse);
        if let Some(command) = command
            && !command.is_read()
            && self.hot.as_ref().is_some_and(HotKeys::has_replicated)
        {
            let keys = self.written_keys(request, command);
            if !keys.is_empty() {
                self.engine.execute(request, &mut reply);
                let body = HeldBody::Bytes(reply);
                return self.update_copies(&keys, Held::Local { ticket, body });
            }
        }
        self.engine.execute(request, &mut reply);
        let body = HeldBody::Bytes(reply);
        self.released.push(Held::Local { ticket, body });
    }

    /// Makes certain that a plain write can store `need` bytes without
    /// using memory that is set aside: `false` if it cannot, and no other
    /// key may be evicted for it. `kept` are keys of its own that it needs
    /// as they are.
    fn make_room<'k>(&mut self, need: usize, kept: impl Iterator<Item = &'k [u8]> + Clone) -> bool {
        if need == 0 || self.ordered.set_aside == 0 {
            return true;
        }
        let bytes = self.ordered.set_aside.saturating_add(need);
        if self.engine.store().free_bytes() >= bytes {
            return true;
        }
        if !self.engine.store().evicts() {
            return false;
        }
        for key in kept.clone() {
            self.engine.store_mut().hold(key);
        }
        let made = self.make_free(need);
        for key in kept {
            self.engine.store_mut().unhold(key);
        }
        made
    }

    /// What the pairs of `payload` take from the free memory at most.
    pub(super) fn pairs_need(&self, payload: &[u8]) -> usize {
        let store = self.engine.store();
        let mut list = KeyList { rest: payload };
        let mut need = 0usize;
        while !list.is_empty() {
            let (key, value) = (list.bytes(), list.bytes());
            need = need.saturating_add(store.set_need(key.len(), value.len(), SetExpiry::Keep));
        }
        need
    }

    /// What a plain command takes from the free memory at most. Only asked
    /// while memory is set aside, so it errs on the high side: a command
    /// that stores one value is taken to store its longest argument.
    fn plain_need(&self, command: Command, request: Request<'_, '_>) -> usize {
        if self.ordered.set_aside == 0 {
            return 0;
        }
        self.command_need(command, request, 0)
    }

    /// What a command on keys of this shard takes from the free memory at
    /// most. `value` is how long the value of its key may be by the time it
    /// runs if something before it stores one: a command that changes only
    /// the deadline writes the value anew.
    pub(super) fn command_need(
        &self,
        command: Command,
        request: Request<'_, '_>,
        value: usize,
    ) -> usize {
        if command.is_read() {
            return 0;
        }
        let store = self.engine.store();
        let key = request.get(1).unwrap_or_default();
        match command {
            Command::Del | Command::Ping | Command::Hello | Command::Introspect => 0,
            Command::Client => 0,
            Command::Mset | Command::Msetnx => {
                let mut args = request.args().skip(1);
                let mut need = 0usize;
                while let (Some(key), Some(value)) = (args.next(), args.next()) {
                    let pair = store.set_need(key.len(), value.len(), SetExpiry::Keep);
                    need = need.saturating_add(pair);
                }
                need
            }
            Command::Expire
            | Command::Pexpire
            | Command::Expireat
            | Command::Pexpireat
            | Command::Persist => {
                let now_ms = self.engine.now_ms();
                let stored = store.peek(key, now_ms).map_or(0, <[u8]>::len);
                let value = value.max(stored);
                // A collection has no value to peek at.
                [SetExpiry::At(u64::MAX), SetExpiry::Never]
                    .map(|expiry| store.set_expiry_need(key, expiry, now_ms))
                    .into_iter()
                    .fold(
                        store.set_need(key.len(), value, SetExpiry::Keep),
                        usize::max,
                    )
            }
            Command::Collection(command) => command.need(request, store, self.engine.now_ms()),
            _ => {
                // A counter stores at most the 20 digits of an integer.
                let value = request.args().skip(2).map(<[u8]>::len).max().unwrap_or(0);
                store.set_need(key.len(), value.max(20), SetExpiry::Keep)
            }
        }
    }

    /// [`refuse_if_short`](Self::refuse_if_short) for the keys of a
    /// multi-key command.
    fn refuse_keys_if_short(
        &mut self,
        from: usize,
        ticket: Ticket,
        multi: Multi,
        bytes: &[u8],
    ) -> bool {
        if self.ordered.set_aside == 0 || multi != Multi::Mset {
            return false;
        }
        let keys = KeyList::keys(multi, bytes).count() as u32;
        let need = self.pairs_need(bytes);
        self.refuse_if_short(from, ticket, need, std::iter::empty(), Some(keys))
    }

    /// Answers a plain write that stores `need` bytes with the
    /// out-of-memory error if it would use memory that is set aside and
    /// [`make_room`](Self::make_room) finds no other; `true` if it did.
    /// `keys` is how many pairs it has if it is the part of this shard of an
    /// `MSET`.
    fn refuse_if_short<'k>(
        &mut self,
        from: usize,
        ticket: Ticket,
        need: usize,
        kept: impl Iterator<Item = &'k [u8]> + Clone,
        keys: Option<u32>,
    ) -> bool {
        if self.make_room(need, kept) {
            return false;
        }
        let mut error = Vec::new();
        command::store_error(&mut error, StoreError::OutOfMemory);
        if from == self.id {
            let body = HeldBody::Bytes(error);
            self.released.push(Held::Local { ticket, body });
            return true;
        }
        let back = &mut self.outgoing[from];
        let start = back.data.len();
        back.data.extend_from_slice(&error);
        let range = start..back.data.len();
        let outcome = match keys {
            Some(keys) => Outcome::Status { error: range, keys },
            None => Outcome::Bytes(range),
        };
        back.replies.push(Reply { ticket, outcome });
        true
    }

    /// Step 1, on a shard: accepts the reservation if its turn has come
    /// already, or else puts it in the lists of its keys, and asks the
    /// younger commands it waits for to give way.
    ///
    /// A command that gave way is reserved again in place of what it has
    /// here. Who can have its keys now is only looked at when it is in its
    /// new place: it is at no moment missing on a shard it has reached.
    fn shard_reserve(&mut self, ticket: Ticket, bytes: &[u8]) {
        let mut fields = Fields(bytes);
        let (age, attempt) = (fields.u64(), fields.u32());
        let time_ms = fields.u64();
        let what = What::from_byte(fields.u8());
        let payload = fields.0;
        // A time another thread has read is not in the future: the
        // commands of this shard do not see an earlier one from here on.
        if time_ms > self.engine.now_ms() {
            self.engine.set_now_ms(time_ms);
        }
        let keys = match what {
            What::Whole => parse_whole(payload)
                .map(|(command, keys)| hashed(keys, !command.is_read()))
                .unwrap_or_default(),
            What::Mget | What::Exists => hashed(KeyList::keys(what.list(), payload), false),
            What::Mset | What::Msetnx | What::Del => {
                hashed(KeyList::keys(what.list(), payload), true)
            }
            What::Share => hashed_each(Share::new(payload).keys()),
            What::Watched => Vec::new(),
        };
        let before = self.ordered.take(age);
        if let Some(before) = &before {
            debug_assert!(before.attempt < attempt, "a command is reserved twice");
            self.let_keys_go(before);
            self.passed(before);
        }
        let ordered = &mut *self.ordered;
        ordered.ages.see(age);
        ordered.arrivals += 1;
        ordered.keys.reserve(keys.len());
        ordered.placed.insert(
            age,
            Reservation {
                attempt,
                arrival: ordered.arrivals,
                time_ms,
                what,
                ticket,
                writes: keys.iter().any(|key| key.1),
                keys,
                payload: payload.to_vec(),
                state: Placed::New,
                stuck_at: 0,
                asked: false,
                need: 0,
                kept: false,
                accepted_at: 0,
            },
        );
        if ordered.can_hold(age) {
            self.shard_hold(age);
        } else {
            ordered.stats.queued += 1;
            for (younger, attempt, ticket) in ordered.queue(age) {
                let to = Ages::thread(younger);
                let bytes = answer_head(younger, attempt, &self.ordered.ages);
                self.post(to, Step::GiveWay, ticket, &bytes);
            }
        }
        if before.is_some() {
            self.shard_settle();
        }
    }

    /// After keys were let go ([`Ordered::freed`]): executes the plain
    /// commands that waited for them, in arrival order, and then accepts
    /// the reservations whose turn has come. The keys of those that have
    /// had their turn are looked at in the same way.
    fn shard_settle(&mut self) {
        let mut at = 0;
        while let Some(&hash) = self.ordered.freed.get(at) {
            at += 1;
            while let Some(waiter) = self.ordered.next_plain(hash) {
                self.run_plain(waiter.from, waiter.ticket, waiter.plain, &waiter.bytes);
            }
        }
        let mut ages = Vec::new();
        let mut at = 0;
        // A reservation that is refused lets go of its keys as well.
        while let Some(&hash) = self.ordered.freed.get(at) {
            at += 1;
            self.ordered.next_reservations(hash, &mut ages);
            for age in ages.drain(..) {
                let waits = self.ordered.placed.get(&age).map(|placed| placed.state);
                if waits == Some(Placed::Waiting) && self.ordered.can_hold(age) {
                    self.shard_hold(age);
                }
            }
        }
        let ordered = &mut *self.ordered;
        ordered.freed.clear();
        ordered.freed.shrink_to(KEPT);
        trim(&mut ordered.keys);
        trim(&mut ordered.placed);
        trim(&mut ordered.plain);
    }

    /// The turn of the reservation `age` has come: its keys are held from
    /// here on, and the memory its pairs need is set aside. A shard that
    /// has not got that memory, and cannot get it by evicting other keys,
    /// refuses.
    fn shard_hold(&mut self, age: u64) {
        let Some(placed) = self.ordered.placed.get(&age) else {
            return;
        };
        let (attempt, ticket, what) = (placed.attempt, placed.ticket, placed.what);
        // A transaction whose watched key has changed will store nothing.
        // But it is accepted like any other, and the coordinator learns of
        // the change with that: the client is told that the key has changed,
        // so the transaction has a place in the order of all commands, behind
        // what its connection has sent before. It has one when every shard
        // holds its keys, and not when one shard has seen the change.
        let changed = what == What::Share && Self::is_changed(&mut self.engine, &placed.payload);
        let need = match what {
            _ if changed => 0,
            What::Share => self.share_need(&placed.payload),
            what if what.stores() => self.pairs_need(&placed.payload),
            _ => 0,
        };
        let error = match what {
            What::Share => transaction::out_of_memory,
            _ => |out: &mut Vec<u8>| command::store_error(out, StoreError::OutOfMemory),
        };
        // What an `MSET` replaces may go for its own pairs. An `MSETNX` must
        // not evict the key that it is about to find.
        let replaces = what == What::Mset;
        if !replaces {
            self.keep_keys(age);
        }
        // Other than for a plain write, the shard's own free bytes count
        // even when nothing is set aside.
        if need > 0 && !self.make_free(need) {
            self.ordered.stats.refused += 1;
            if let Some(placed) = self.ordered.take(age) {
                self.let_keys_go(&placed);
            }
            let mut bytes = answer_head(age, attempt, &self.ordered.ages).to_vec();
            error(&mut bytes);
            return self.post(Ages::thread(age), Step::Refused, ticket, &bytes);
        }
        if replaces {
            self.keep_keys(age);
        }
        self.ordered.hold(age, need);
        if changed || !self.take_copies_back(age, attempt) {
            self.shard_accept(age, attempt);
        }
    }

    /// From here on the store evicts no key of the reservation `age`.
    fn keep_keys(&mut self, age: u64) {
        let store = self.engine.store_mut();
        if !store.evicts() {
            return;
        }
        if let Some(placed) = self.ordered.placed.get_mut(&age) {
            debug_assert!(!placed.kept, "the keys are kept already");
            placed.kept = true;
            for key in keys_in(placed.what, &placed.payload) {
                store.hold(key);
            }
        }
    }

    /// The reservation is off the shard: its keys may be evicted again.
    fn let_keys_go(&mut self, placed: &Reservation) {
        if placed.kept {
            let store = self.engine.store_mut();
            for key in keys_in(placed.what, &placed.payload) {
                store.unhold(key);
            }
        }
    }

    /// Makes room for `need` bytes next to what is set aside, by eviction if
    /// the store evicts. `false` if there is none to be had.
    pub(super) fn make_free(&mut self, need: usize) -> bool {
        let bytes = self.ordered.set_aside.saturating_add(need);
        let now_ms = self.engine.now_ms();
        self.engine.store_mut().make_free(bytes, now_ms)
    }

    /// No thread may answer from a copy of a key once the command that
    /// writes it can be decided. If the reservation `age` writes keys this
    /// shard has copied out, tells every thread to drop them and returns
    /// `true`: [`copies_taken_back`](Self::copies_taken_back) follows.
    fn take_copies_back(&mut self, age: u64, attempt: u32) -> bool {
        let Some(placed) = self.ordered.placed.get(&age) else {
            return false;
        };
        let Some(hot) = self.hot.as_mut().filter(|hot| hot.has_replicated()) else {
            return false;
        };
        if !placed.writes {
            return false;
        }
        let keys = match placed.what {
            What::Share => {
                let keys = Share::new(&placed.payload).keys().into_iter();
                keys.filter(|key| key.1).map(|key| key.0).collect()
            }
            what => keys_in(what, &placed.payload),
        };
        let mut copied: Vec<(u64, Vec<u8>)> = Vec::new();
        for key in keys {
            let hash = key_hash(key);
            if hot.is_replicated(hash, key) && !copied.iter().any(|found| found.0 == hash) {
                hot.take_back(hash);
                copied.push((hash, key.to_vec()));
            }
        }
        if copied.is_empty() {
            return false;
        }
        let hashes = copied.iter().map(|found| found.0).collect();
        let round = hot.begin_round(hashes, vec![Held::Reserved { age, attempt }]);
        for (_, key) in &copied {
            self.send_copy_update(round, key, None);
        }
        true
    }

    /// Every thread has given up its copies of the keys the reservation
    /// writes.
    pub(super) fn copies_taken_back(&mut self, age: u64, attempt: u32) {
        self.shard_accept(age, attempt);
        self.note_busy();
    }

    /// Step 2, on a shard: tells the coordinator that the keys are held,
    /// with what the reply needs from this shard. Deadlines are judged by
    /// the time the reservation carries, the same on every shard; a key
    /// that has run out by then is removed, as by any other command, so
    /// that a command with an earlier time does not find it again.
    fn shard_accept(&mut self, age: u64, attempt: u32) {
        let ordered = &mut *self.ordered;
        let Some(placed) = ordered.placed.get_mut(&age) else {
            return;
        };
        // The answer to a round of an earlier attempt.
        if placed.attempt != attempt || placed.state != Placed::Preparing {
            return;
        }
        placed.state = Placed::Accepted;
        placed.accepted_at = ordered.arrivals;
        let head = answer_head(age, attempt, &ordered.ages);
        let time_ms = placed.time_ms;
        let now_ms = self.engine.now_ms();
        let limit = self.engine.limit();
        let store = self.engine.store_mut();
        let exists = |store: &mut S, key: &[u8]| store.expiry(key, time_ms) != KeyExpiry::Missing;
        let (mut found, mut any) = (0u32, false);
        // The values of an `MGET` are written where they are sent from.
        let to = Ages::thread(age);
        let mut own = Vec::new();
        let bytes = if to == self.id {
            &mut own
        } else {
            &mut self.outgoing[to].data
        };
        let begin = bytes.len();
        bytes.extend_from_slice(&head);
        // `found` and `any`, which are known at the end.
        let results = bytes.len();
        bytes.extend_from_slice(&[0; 5]);
        match placed.what {
            What::Mget => {
                let mut list = KeyList {
                    rest: &placed.payload,
                };
                let mut kept = 0;
                while !list.is_empty() {
                    let (position, key) = (list.u32(), list.bytes());
                    let start = Elements::begin(bytes, position);
                    // See `Elements`.
                    if kept <= limit {
                        match store.get(key, time_ms) {
                            Some(value) => encode::bulk_string(bytes, value),
                            None => encode::null(bytes),
                        }
                    }
                    kept += Elements::end(bytes, start);
                }
            }
            What::Exists => {
                let keys = KeyList::keys(Multi::Exists, &placed.payload);
                found = keys.filter(|key| exists(store, key)).count() as u32;
            }
            What::Del => {
                // A key named twice is removed once. There is none if there
                // are as many hashes, each of which is listed once.
                let mut keys: Vec<&[u8]> = KeyList::keys(Multi::Del, &placed.payload).collect();
                if keys.len() != placed.keys.len() {
                    keys.sort_unstable();
                    keys.dedup();
                }
                found = keys.into_iter().filter(|key| exists(store, key)).count() as u32;
            }
            What::Msetnx => {
                let mut keys = KeyList::keys(Multi::Mset, &placed.payload);
                any = keys.any(|key| exists(store, key));
            }
            What::Share => {
                let watched = Share::new(&placed.payload).watched();
                let deadline_ms = watched.map(|(key, number)| {
                    // It had changed before the key was held, or it has
                    // expired since: a deadline that has passed.
                    if store.watched_number(key, now_ms) != number {
                        return 0;
                    }
                    match store.expiry(key, now_ms) {
                        KeyExpiry::At(deadline_ms) => deadline_ms,
                        _ => u64::MAX,
                    }
                });
                if let Some(deadline_ms) = deadline_ms.min() {
                    bytes.extend_from_slice(&deadline_ms.to_le_bytes());
                }
            }
            What::Mset | What::Whole | What::Watched => {}
        }
        let ticket = placed.ticket;
        bytes[results..results + 4].copy_from_slice(&found.to_le_bytes());
        bytes[results + 4] = u8::from(any);
        if to == self.id {
            self.ordered.local.push_back((Step::Accepted, ticket, own));
        } else {
            let bytes = begin..bytes.len();
            self.outgoing[to].ops.push(Op {
                ticket,
                kind: OpKind::Ordered(Step::Accepted),
                bytes,
            });
        }
    }

    /// Step 3, on a shard: carries out the part of the command and lets
    /// go of its keys.
    fn shard_run(&mut self, bytes: &[u8]) {
        let mut fields = Fields(bytes);
        let (age, _) = (fields.u64(), fields.u32());
        let Some(placed) = self.ordered.take(age) else {
            debug_assert!(false, "a command to run has no reservation");
            return;
        };
        debug_assert_eq!(placed.state, Placed::Accepted);
        match placed.what {
            What::Mset | What::Msetnx => {
                let mut list = KeyList {
                    rest: &placed.payload,
                };
                while !list.is_empty() {
                    let (key, value) = (list.bytes(), list.bytes());
                    if let Err(error) = self.engine.mset_pair(key, value) {
                        // The memory for it was set aside.
                        debug_assert!(false, "a pair that was accepted is refused: {error}");
                        eprintln!(
                            "shardcoredb: a pair of a command that was answered could not be \
                             stored: {error}"
                        );
                    }
                }
            }
            What::Del => {
                for key in KeyList::keys(Multi::Del, &placed.payload) {
                    self.engine.del_key(key);
                }
            }
            What::Whole => {
                let from = Ages::thread(age);
                self.run_plain(from, placed.ticket, Plain::Command, &placed.payload);
            }
            What::Share => {
                // Every shard judges and computes deadlines by the same
                // time, also if its own clock is a little ahead.
                let (own, time_ms) = (self.engine.now_ms(), fields.u64());
                self.engine.set_now_ms(time_ms);
                let from = Ages::thread(age);
                self.answer_share(from, placed.ticket, &placed.payload);
                self.engine.set_now_ms(own.max(time_ms));
            }
            What::Mget | What::Exists | What::Watched => {
                debug_assert!(false, "a read has nothing to run");
            }
        }
        // Not before all of it has run: a pair must not go for a later one.
        self.let_keys_go(&placed);
        self.passed(&placed);
        self.shard_settle();
    }

    /// Lets go of the keys of a command that only read, or found that it has
    /// nothing to do.
    /// Returns in which state it was.
    fn shard_withdraw(&mut self, bytes: &[u8]) -> Option<Placed> {
        let age = Fields(bytes).u64();
        // A shard that refused has dropped the reservation itself.
        let placed = self.ordered.take(age)?;
        self.let_keys_go(&placed);
        self.passed(&placed);
        self.shard_settle();
        Some(placed.state)
    }

    /// Lets go of the keys of a command that another shard has refused. If
    /// this shard has not accepted it, the coordinator has not heard from
    /// it, and need not ever: it could go on with commands that are refused
    /// and are older than one that waits here, which would be asked to give
    /// way to each of them. So it is told the counter.
    fn shard_cancel(&mut self, ticket: Ticket, bytes: &[u8]) {
        let state = self.shard_withdraw(bytes);
        let age = Fields(bytes).u64();
        let to = Ages::thread(age);
        if to != self.id && state.is_some_and(|state| state != Placed::Accepted) {
            let bytes = answer_head(age, 0, &self.ordered.ages);
            self.post(to, Step::Counter, ticket, &bytes);
        }
    }

    // What looks at the whole shard.

    /// Does `look` once every write that this shard has accepted by now
    /// has run or been let go. Such a write may have been answered: the
    /// coordinator answers before the last `Run` has arrived.
    pub(super) fn look(&mut self, look: Look) {
        let left = if self.busy == 0 {
            0
        } else {
            let placed = self.ordered.placed.values();
            placed
                .filter(|placed| placed.state == Placed::Accepted && placed.writes)
                .count()
        };
        if left == 0 {
            return self.look_now(look);
        }
        let ordered = &mut *self.ordered;
        match look {
            Look::Snapshot(_) => ordered.stats.snapshots_postponed += 1,
            Look::Stats { .. } => ordered.stats.counts_postponed += 1,
        }
        // What is accepted from now on has a count at least as high.
        ordered.arrivals += 1;
        ordered.barriers.push(Barrier {
            arrival: ordered.arrivals,
            left,
            look,
        });
        self.note_busy();
    }

    /// An accepted reservation has run or been let go.
    fn passed(&mut self, placed: &Reservation) {
        if self.ordered.barriers.is_empty() || placed.state != Placed::Accepted || !placed.writes {
            return;
        }
        for barrier in &mut self.ordered.barriers {
            if placed.accepted_at < barrier.arrival {
                barrier.left -= 1;
            }
        }
        while let Some(at) = self.ordered.barriers.iter().position(|one| one.left == 0) {
            let barrier = self.ordered.barriers.remove(at);
            self.look_now(barrier.look);
        }
    }

    fn look_now(&mut self, look: Look) {
        match look {
            Look::Snapshot(generation) => {
                let now_ms = self.engine.now_ms();
                self.engine.store_mut().begin_snapshot(generation, now_ms);
            }
            Look::Stats { from, ticket } => {
                let stats = Box::new(self.stats());
                if from == self.id {
                    let body = HeldBody::Stats(stats);
                    self.released.push(Held::Local { ticket, body });
                } else {
                    let outcome = Outcome::Stats(stats);
                    self.outgoing[from].replies.push(Reply { ticket, outcome });
                }
            }
        }
    }
}

impl Part {
    /// The part of `shard`, without keys yet.
    pub(super) fn new(shard: usize, what: What) -> Self {
        let mut message = vec![0; RESERVE_HEAD];
        message[RESERVE_HEAD - 1] = what as u8;
        Self {
            shard,
            message,
            accepted: false,
            answered: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ages_are_unique_and_follow_what_a_thread_has_seen() {
        let (mut a, mut b) = (Ages::default(), Ages::default());
        let first = a.next(0);
        let second = a.next(0);
        assert!(second > first);
        // Thread 1 has given out nothing, and is not older for it once it
        // has seen an age of thread 0.
        b.see(second);
        let late = b.next(1);
        assert!(late > second);
        assert_eq!((Ages::thread(second), Ages::thread(late)), (0, 1));
        assert_ne!(a.next(0), late);
    }

    /// Places a reservation as `shard_reserve` does, without sending
    /// anything; returns whether it holds its keys and who is asked.
    fn place(ordered: &mut Ordered, age: u64, keys: &[(u64, bool)]) -> (bool, Vec<u64>) {
        ordered.arrivals += 1;
        let reservation = Reservation {
            attempt: 0,
            arrival: ordered.arrivals,
            time_ms: 0,
            what: What::Mget,
            ticket: Ticket { conn: 0, slot: 0 },
            keys: keys.to_vec(),
            writes: keys.iter().any(|key| key.1),
            payload: Vec::new(),
            state: Placed::New,
            stuck_at: 0,
            asked: false,
            need: 0,
            kept: false,
            accepted_at: 0,
        };
        ordered.placed.insert(age, reservation);
        if ordered.can_hold(age) {
            ordered.hold(age, 0);
            return (true, Vec::new());
        }
        let asked = ordered.queue(age);
        (false, asked.into_iter().map(|asked| asked.0).collect())
    }

    /// A plain command that waits; returns its number.
    fn wait(ordered: &mut Ordered, keys: &[(u64, bool)]) -> u64 {
        assert!(ordered.must_wait(keys));
        ordered.arrivals += 1;
        for (hash, _) in keys {
            let key = ordered.keys.entry(*hash).or_default();
            key.crowd().plain.push_back(ordered.arrivals);
        }
        let waiter = Waiter {
            from: 0,
            ticket: Ticket { conn: 0, slot: 0 },
            plain: Plain::Command,
            bytes: Vec::new(),
            keys: keys.to_vec(),
            stuck_at: 0,
            inherited: u64::MAX,
        };
        ordered.plain.insert(ordered.arrivals, waiter);
        ordered.arrivals
    }

    const READ: bool = false;
    const WRITE: bool = true;

    #[test]
    fn reads_hold_a_key_together_and_a_write_holds_it_alone() {
        let mut ordered = Ordered::default();
        assert_eq!(place(&mut ordered, 10, &[(1, READ)]), (true, vec![]));
        assert!(place(&mut ordered, 20, &[(1, READ), (2, READ)]).0);
        assert!(!ordered.must_wait(&[(1, READ)]));
        assert!(ordered.must_wait(&[(1, WRITE)]));
        // The younger of the two that hold the key is asked, once.
        assert_eq!(place(&mut ordered, 15, &[(1, WRITE)]), (false, vec![20]));
        assert_eq!(place(&mut ordered, 5, &[(2, WRITE)]), (false, vec![]));
        // A read younger than the write that waits does not overtake it.
        assert_eq!(place(&mut ordered, 30, &[(1, READ)]), (false, vec![]));
        ordered.take(10);
        assert!(!ordered.can_hold(15), "20 still reads the key");
        ordered.take(20);
        assert!(ordered.can_hold(15) && ordered.can_hold(5));
        assert!(!ordered.can_hold(30));
        ordered.take(15);
        assert!(ordered.can_hold(30));
        ordered.take(30);
        ordered.take(5);
        assert!(ordered.keys.is_empty() && ordered.placed.is_empty());
    }

    /// `R`, the oldest, waits for a plain command that waits for `Y`,
    /// which does not conflict with `R` itself.
    #[test]
    fn a_plain_command_inherits_the_age_of_what_waits_for_it() {
        let mut ordered = Ordered::default();
        assert!(place(&mut ordered, 20, &[(1, WRITE)]).0);
        let first = wait(&mut ordered, &[(1, READ), (2, READ)]);
        let second = wait(&mut ordered, &[(2, WRITE), (3, WRITE)]);
        assert!(place(&mut ordered, 30, &[(4, WRITE)]).0);
        // Waits for `second`, which waits for `first`, which waits for 20.
        assert_eq!(place(&mut ordered, 10, &[(3, WRITE)]), (false, vec![20]));
        assert_eq!(ordered.plain[&first].inherited, 10);
        assert_eq!(ordered.plain[&second].inherited, 10);
        // A plain command that arrives after `R` is not waited for.
        let third = wait(&mut ordered, &[(3, WRITE), (4, WRITE)]);
        assert_eq!(ordered.plain[&third].inherited, u64::MAX);
        ordered.take(20);
        assert!(ordered.next_plain(1).is_some());
        assert!(!ordered.can_hold(10));
        assert!(ordered.next_plain(3).is_some());
        assert!(ordered.can_hold(10), "only what arrived later is left");
        assert!(ordered.next_plain(3).is_none(), "30 holds its other key");
    }

    /// A reservation that had arrived before the plain command would get
    /// its key first, but not once an older one waits for that command.
    #[test]
    fn a_younger_reservation_does_not_pass_a_command_that_has_inherited() {
        let mut ordered = Ordered::default();
        assert!(place(&mut ordered, 5, &[(1, WRITE), (9, WRITE)]).0);
        assert!(!place(&mut ordered, 30, &[(1, WRITE), (2, WRITE)]).0);
        assert!(place(&mut ordered, 6, &[(3, WRITE)]).0);
        wait(&mut ordered, &[(1, WRITE), (3, WRITE)]);
        assert!(place(&mut ordered, 40, &[(4, READ)]).0);
        ordered.take(5);
        assert!(ordered.can_hold(30), "nothing older waits");
        assert_eq!(place(&mut ordered, 10, &[(3, WRITE)]), (false, vec![]));
        assert!(!ordered.can_hold(30));
        ordered.take(6);
        assert!(ordered.next_plain(3).is_some());
        assert!(ordered.can_hold(10) && ordered.can_hold(30));
    }
}
