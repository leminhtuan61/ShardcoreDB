//! A deterministic simulation of a group of replicas.
//!
//! A replicated protocol is hard to test with real threads, disks and
//! sockets: the interleavings that break it are rare, and a failure cannot
//! be run again. Here the replicas of a group run in one thread, and
//! everything around them is simulated and decided by one seed:
//!
//! * [`clock`]: time only advances when the scheduler says so. Every node
//!   has a monotonic clock that may run fast or slow and a wall clock that
//!   can jump.
//! * [`disk`]: every node has files with a synced part and an unsynced
//!   part. Writes and syncs complete later; a power loss keeps the synced
//!   part and some beginning of the rest, possibly cut inside a write, and
//!   undoes renames and removals that the directory was not synced after;
//!   writes, syncs and reads can fail, a write can end early, and a bit
//!   can flip.
//! * [`net`]: messages between nodes are delayed, lost, duplicated and
//!   overtaken; links are cut in one or both directions, reset and healed.
//! * [`world`]: the scheduler. It keeps the pending events (timer ticks,
//!   messages on their way, disk operations in progress, faults, client
//!   requests) and handles them one at a time in an order drawn from the
//!   seed. The same seed gives the same run, event for event, which
//!   [`World::trace_hash`] makes checkable.
//! * [`check`]: after every event the replicas are compared with each
//!   other and with what was seen before, and the run stops at the first
//!   [`Violation`] of a safety property of a replicated log.
//! * [`store`]: a small state machine to replicate.
//! * [`shards`]: the shards of a node as the server will drive them
//!   ([`Shard`](crate::shard::Shard)) as a node of the simulation, with
//!   clients.
//! * [`every_shard`]: the checks of [`check`] for every log of a node that
//!   has one per shard.
//! * [`history`]: the requests of clients and their replies, and whether
//!   the replies are those of a store that took one request at a time.
//! * [`members`]: an operator that changes the members of the groups of
//!   such nodes, and the checks of what the members then are.
//!
//! # What a replica looks like to the simulation
//!
//! A replica is a [`Node`]: a state machine without I/O, clock or
//! randomness of its own. The scheduler hands it one [`Input`] at a time
//! (a timer tick, a message, the completion of a disk operation, a client
//! request) together with what its clocks show, and the replica answers
//! through an [`Output`]: messages to send, disk operations to start, and
//! the entries it has just applied. It starts from the files on its disk,
//! and starts again from them after every crash.
//!
//! For the checks a replica also shows its side of the replicated log
//! ([`Replica`]): its term, whether it leads, the entries it holds as
//! pairs of term and checksum, and how far it knows them to be committed.
//!
//! ```
//! use shardcoredb_replication::sim::{
//!     Boot, Config, EntryId, Input, Node, Now, Output, Replica, View, World,
//! };
//!
//! /// A replica that does nothing but count its timer ticks.
//! struct Idle(u64);
//!
//! impl Replica for Idle {
//!     fn view(&self) -> View {
//!         View::default()
//!     }
//!     fn entry(&self, _index: u64) -> Option<EntryId> {
//!         None
//!     }
//!     fn state_digest(&self) -> u64 {
//!         0
//!     }
//! }
//!
//! impl Node for Idle {
//!     type Message = ();
//!     type Config = ();
//!     fn start(_boot: Boot<'_, ()>, _out: &mut Output<()>) -> Self {
//!         Idle(0)
//!     }
//!     fn step(&mut self, _now: Now, input: Input<()>, _out: &mut Output<()>) {
//!         if matches!(input, Input::Tick) {
//!             self.0 += 1;
//!         }
//!     }
//! }
//!
//! let mut world: World<Idle> = World::new(42, Config::new(3, ()));
//! world.run_for(1_000_000).unwrap();
//! // One second of ticks every 100 ms, give or take the first.
//! assert!((9..=10).contains(&world.node(0).unwrap().0));
//! ```

pub mod check;
pub mod clock;
pub mod disk;
pub mod every_shard;
pub mod history;
pub mod members;
pub mod net;
pub mod rng;
pub mod shards;
pub mod store;
pub mod world;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod toy;

use xxhash_rust::xxh3::xxh3_64;

pub use check::{Checker, Kind, Violation};
pub use clock::{Micros, Now};
pub use disk::{Crash, Disk, DiskConfig, DiskError, DiskOp};
pub use net::{Net, NetConfig};
pub use rng::Rng;
pub use store::KvStore;
pub use world::{ClientEvent, Config, Nemesis, Workload, World};

/// A node of the simulated group: its position, from 0.
pub type NodeId = usize;

/// What identifies an entry of a replicated log apart from its index: the
/// term in which it was created and a checksum of its payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct EntryId {
    /// The term in which the entry was created.
    pub term: u64,
    /// A checksum of its payload.
    pub digest: u64,
}

impl EntryId {
    /// The identity of an entry of `term` with this payload.
    pub fn of(term: u64, payload: &[u8]) -> Self {
        Self {
            term,
            digest: xxh3_64(payload),
        }
    }
}

/// Where a replica stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct View {
    /// The replica's current term.
    pub term: u64,
    /// Whether it considers itself the leader of that term.
    pub leader: bool,
    /// The index of the first entry it holds. Entries before it have been
    /// replaced by a snapshot and are not compared.
    pub first_index: u64,
    /// The index of the last entry it holds; `first_index - 1` if it
    /// holds none.
    pub last_index: u64,
    /// The index up to which it knows the log to be committed.
    pub commit: u64,
}

impl Default for View {
    /// A replica in term 0 with an empty log.
    fn default() -> Self {
        Self {
            term: 0,
            leader: false,
            first_index: 1,
            last_index: 0,
            commit: 0,
        }
    }
}

/// A replica's side of the replicated log, as far as the checks need it.
pub trait Replica {
    /// Where the replica stands.
    fn view(&self) -> View;

    /// The entry at `index`, for every index from the view's `first_index`
    /// to its `last_index`.
    fn entry(&self, index: u64) -> Option<EntryId>;

    /// A checksum of the replica's state machine, the same on two replicas
    /// whose state machines have the same contents.
    fn state_digest(&self) -> u64;
}

/// What a node is started with.
#[derive(Debug)]
pub struct Boot<'a, C> {
    /// Which node of the group this is.
    pub id: NodeId,
    /// Number of nodes there are, with those that are kept in reserve
    /// ([`Config::spares`]): a node may hear from any of them.
    pub nodes: usize,
    /// Number of nodes the group began with: the nodes `0..founders`.
    pub founders: usize,
    /// How the node is started if its disk holds nothing: to join a group
    /// that exists and tells it who its members are, or (`false`) as one
    /// of the nodes that the group began with. A node that finds on its
    /// disk how it was first started goes by that.
    pub join: bool,
    /// The ids the node is told are those of the nodes the group began
    /// with, if that is not what they are: whoever started it was wrong
    /// ([`World::enlist_among`]).
    pub peers: Option<&'a [u64]>,
    /// The node ran before, and its disk was emptied since
    /// ([`World::wipe`]).
    pub emptied: bool,
    /// Which start of the node this is, in ascending order.
    pub life: u64,
    /// A seed for the node's own random choices (its election timeout,
    /// say). It differs between nodes and between starts of one node.
    pub seed: u64,
    /// What the node's clocks show.
    pub now: Now,
    /// The node's disk as the last run of the node, and what ended it,
    /// left it. Reading is immediate; changes go through the [`Output`].
    pub disk: &'a Disk,
    /// The part of the configuration that is the node's own.
    pub config: &'a C,
}

/// One thing that happens to a node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Input<M> {
    /// The node's timer: one tick interval has passed on its monotonic
    /// clock, or more if the node was stalled. A node that counts time in
    /// ticks finds out how many are due from the clock it is given.
    Tick,
    /// A message from another node arrived.
    Receive {
        /// The node that sent it.
        from: NodeId,
        /// The message.
        message: M,
    },
    /// A disk operation the node started is done.
    Storage {
        /// The token the node gave the operation.
        token: u64,
        /// How it ended.
        result: Result<(), DiskError>,
    },
    /// A client asks for this payload to be appended to the log.
    Propose(Vec<u8>),
}

/// What happened to the state machine of a node, for the checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreEvent {
    /// The entry `index` was applied.
    Applied {
        /// The index of the entry.
        index: u64,
        /// The checksum of the state machine after it
        /// ([`Replica::state_digest`]).
        state: u64,
        /// The time the entry carries, if it carries one.
        time: Option<u64>,
    },
    /// The contents were replaced by a snapshot, or loaded from one at the
    /// start.
    Restored {
        /// The index of the last entry the snapshot holds.
        index: u64,
        /// The checksum of the state machine with the snapshot's contents.
        state: u64,
    },
}

/// What a node wants done in answer to an input.
#[derive(Clone, Debug)]
pub struct Output<M> {
    pub(crate) sends: Vec<(NodeId, M)>,
    pub(crate) disk: Vec<(u64, DiskOp)>,
    pub(crate) applied: Vec<(u64, EntryId)>,
    pub(crate) store: Vec<StoreEvent>,
    /// The index a snapshot ended at, and how many entries were reported
    /// as applied before it.
    pub(crate) restores: Vec<(usize, u64)>,
    pub(crate) replies: Vec<Vec<u8>>,
    pub(crate) exit: bool,
    pub(crate) reason: Option<String>,
}

impl<M> Default for Output<M> {
    fn default() -> Self {
        Self {
            sends: Vec::new(),
            disk: Vec::new(),
            applied: Vec::new(),
            store: Vec::new(),
            restores: Vec::new(),
            replies: Vec::new(),
            exit: false,
            reason: None,
        }
    }
}

impl<M> Output<M> {
    /// An output that asks for nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sends a message to another node. It may arrive late, twice, after
    /// a message sent later, or never.
    pub fn send(&mut self, to: NodeId, message: M) {
        self.sends.push((to, message));
    }

    /// Starts a write of `data` at `offset` of a file. The disk carries
    /// out a node's operations in the order they were started, and reports
    /// each with an [`Input::Storage`] that carries its `token`.
    pub fn write(&mut self, token: u64, file: &str, offset: u64, data: Vec<u8>) {
        let file = file.to_owned();
        self.disk
            .push((token, DiskOp::Write { file, offset, data }));
    }

    /// Starts a sync of a file: when it completes, what was written to the
    /// file before survives a power loss.
    pub fn sync(&mut self, token: u64, file: &str) {
        let file = file.to_owned();
        self.disk.push((token, DiskOp::Sync { file }));
    }

    /// Starts cutting a file to `len` bytes.
    pub fn truncate(&mut self, token: u64, file: &str, len: u64) {
        let file = file.to_owned();
        self.disk.push((token, DiskOp::Truncate { file, len }));
    }

    /// Starts removing a file.
    pub fn remove(&mut self, token: u64, file: &str) {
        let file = file.to_owned();
        self.disk.push((token, DiskOp::Remove { file }));
    }

    /// Starts giving the file `from` the name `to`, in the place of a file
    /// that has that name.
    pub fn rename(&mut self, token: u64, from: &str, to: &str) {
        let (from, to) = (from.to_owned(), to.to_owned());
        self.disk.push((token, DiskOp::Rename { from, to }));
    }

    /// Starts a sync of the directory: when it completes, the renames and
    /// removals before it survive a power loss.
    pub fn sync_dir(&mut self, token: u64) {
        self.disk.push((token, DiskOp::SyncDir));
    }

    /// Reports that the node's state machine has applied the entry
    /// `index`.
    pub fn applied(&mut self, index: u64, entry: EntryId) {
        self.applied.push((index, entry));
    }

    /// Reports the state machine after the entry `index`, which was just
    /// reported as [`applied`](Self::applied), and the time the entry
    /// carries, if any: for the checks that state machines agree at every
    /// index and that time does not go back along the log.
    pub fn applied_state(&mut self, index: u64, state: u64, time: Option<u64>) {
        self.store.push(StoreEvent::Applied { index, state, time });
    }

    /// Reports that the node's state machine now holds the contents of a
    /// snapshot that ends at `index`, in the place of what it held: the
    /// next entry it applies is the one behind `index`.
    pub fn restored(&mut self, index: u64, state: u64) {
        self.store.push(StoreEvent::Restored { index, state });
        self.restores.push((self.applied.len(), index));
    }

    /// Answers a client. What the bytes mean is between the node and
    /// whoever reads [`World::client_log`].
    pub fn reply(&mut self, reply: Vec<u8>) {
        self.replies.push(reply);
    }

    /// The node gives up, as a process does that exits on an error it
    /// cannot handle. It is down from now on, with its disk as after a
    /// process crash, until it is restarted.
    pub fn exit(&mut self) {
        self.exit = true;
    }

    /// The node gives up ([`exit`](Self::exit)) and says why; the reason
    /// goes into the trace.
    pub fn exit_because(&mut self, reason: String) {
        self.exit = true;
        self.reason = Some(reason);
    }

    /// The messages to send, with their receivers.
    pub fn messages(&self) -> &[(NodeId, M)] {
        &self.sends
    }

    /// The disk operations to start, with their tokens.
    pub fn disk_ops(&self) -> &[(u64, DiskOp)] {
        &self.disk
    }

    /// The entries reported as applied, with their indices.
    pub fn applied_entries(&self) -> &[(u64, EntryId)] {
        &self.applied
    }

    /// What was reported of the state machine.
    pub fn store_events(&self) -> &[StoreEvent] {
        &self.store
    }

    /// The answers to clients.
    pub fn replies(&self) -> &[Vec<u8>] {
        &self.replies
    }

    /// Whether the node gives up.
    pub fn exits(&self) -> bool {
        self.exit
    }
}

/// A replica that the scheduler can drive.
///
/// A node must not read a clock, draw random numbers from anywhere but a
/// generator seeded with [`Boot::seed`], or keep anything outside itself:
/// what it does must follow from its inputs alone, or a run cannot be
/// repeated.
pub trait Node: Replica + Sized {
    /// What nodes send each other. Its `Debug` form goes into the trace.
    type Message: Clone + std::fmt::Debug;
    /// Settings that every node of a group is started with.
    type Config;

    /// Starts a node, the first time on an empty disk and after a crash on
    /// whatever the crash left. Whatever the node knew and did not get
    /// onto its disk is gone.
    fn start(boot: Boot<'_, Self::Config>, out: &mut Output<Self::Message>) -> Self;

    /// Handles one input.
    fn step(&mut self, now: Now, input: Input<Self::Message>, out: &mut Output<Self::Message>);

    /// How many bytes at the beginning of a file on the disk of such a
    /// node are guarded: a node that starts from the disk finds every
    /// damage in them and does not take it for what a crash left. A
    /// nemesis that flips bits keeps to this part unless it is told
    /// otherwise ([`Nemesis::corruption`]).
    ///
    /// The whole file, unless the node says otherwise.
    fn guarded_len(disk: &Disk, file: &str) -> usize {
        disk.read(file).map_or(0, <[u8]>::len)
    }
}
