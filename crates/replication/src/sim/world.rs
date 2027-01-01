//! The scheduler: a group of nodes, their clocks, disks and network, and
//! the events still to come.
//!
//! A [`World`] holds a queue of events ordered by simulated time; events
//! due at the same time are ordered by a number drawn from the seed, so
//! that a run also explores the orders in which simultaneous things can
//! happen. [`World::step`] takes the next event, lets the node concerned
//! handle it, turns what the node asks for into new events (a message
//! becomes an arrival after the delay the network draws, a disk operation
//! a completion after the time the disk draws), and checks the safety
//! properties.
//!
//! Faults come from two sides. A test can inject them itself, at the
//! moments it chooses ([`World::crash`], [`World::partition`] and so on).
//! Or it leaves them to the [`Nemesis`], which acts at random times drawn
//! from the same seed. A [`Workload`] proposes entries in the same way.
//!
//! Every event handled and every choice made is added to the trace, of
//! which the world always keeps a running checksum and, if asked to, the
//! lines themselves.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::fmt::Write as _;

use xxhash_rust::xxh3::xxh3_64_with_seed;

use super::check::{Checker, Violation};
use super::clock::{Micros, NodeClock};
use super::disk::{Crash, Disk, DiskConfig};
use super::net::{Net, NetConfig};
use super::rng::Rng;
use super::store::Op;
use super::{Boot, Input, Node, NodeId, Output};

/// The faults a simulation injects on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Nemesis {
    /// The shortest and the longest time between two actions.
    pub interval: (Micros, Micros),
    /// Crash nodes and start them again.
    pub crashes: bool,
    /// Whether a crash may be a power loss, which loses unsynced data.
    pub power_loss: bool,
    /// The most nodes that are down at the same time.
    pub max_down: usize,
    /// Cut links (both ways, one way), reset connections, and heal.
    pub partitions: bool,
    /// Stall nodes: a stalled node handles nothing for a while and finds
    /// its events waiting.
    pub stalls: bool,
    /// The longest a node is stalled.
    pub max_stall: Micros,
    /// Move wall clocks and change the rates of monotonic clocks.
    pub clocks: bool,
    /// Flip a bit on the disk of a node that is down, in the part of a
    /// file in which the node finds every damage
    /// ([`Node::guarded_len`]). Off in [`Nemesis::all`]: a protocol can at
    /// best detect this.
    pub corruption: bool,
    /// With `corruption`: flip the bit in the rest of a file instead, where
    /// the node does not claim to tell damage from what a crash left.
    pub corruption_unguarded: bool,
}

impl Nemesis {
    /// Every kind of fault but corruption, every 0.2 to 2 s, with at most
    /// `max_down` nodes down at a time.
    pub fn all(max_down: usize) -> Self {
        Self {
            interval: (200_000, 2_000_000),
            crashes: true,
            power_loss: true,
            max_down,
            partitions: true,
            stalls: true,
            max_stall: 3_000_000,
            clocks: true,
            corruption: false,
            corruption_unguarded: false,
        }
    }
}

/// The client requests a simulation makes on its own.
#[derive(Clone, Copy, Debug)]
pub struct Workload {
    /// The shortest and the longest time between two requests.
    pub interval: (Micros, Micros),
    /// Makes the payload of a request from the number of the request.
    pub payload: fn(&mut Rng, u64) -> Vec<u8>,
}

impl Default for Workload {
    /// A random [`Op`] on a [`KvStore`](super::KvStore) every 10 to
    /// 300 ms.
    fn default() -> Self {
        Self {
            interval: (10_000, 300_000),
            payload: Op::random,
        }
    }
}

/// The settings of a simulation. `C` is the part that the nodes are
/// started with ([`Node::Config`]).
#[derive(Clone, Debug)]
pub struct Config<C> {
    /// Number of nodes the group begins with.
    pub nodes: usize,
    /// Number of nodes in reserve: they have empty disks and are down
    /// until a test starts them ([`World::enlist`]), to join the group.
    /// They come after the others: the nodes `nodes..nodes + spares`.
    pub spares: usize,
    /// The settings of the nodes.
    pub node: C,
    /// The interval of a node's timer on its monotonic clock, in
    /// milliseconds.
    pub tick_ms: u64,
    /// How the network treats messages.
    pub net: NetConfig,
    /// How the disks behave.
    pub disk: DiskConfig,
    /// The most a node's monotonic clock runs fast or slow at the start,
    /// in parts per million; each node's rate is drawn from the seed.
    pub clock_skew_ppm: u32,
    /// The most a node's wall clock is ahead or behind at the start, in
    /// milliseconds; each node's offset is drawn from the seed.
    pub wall_offset_ms: u32,
    /// Faults at random times, if any.
    pub nemesis: Option<Nemesis>,
    /// Client requests at random times, if any.
    pub workload: Option<Workload>,
    /// Keep the lines of the trace, not only their checksum.
    pub record_trace: bool,
}

impl<C> Config<C> {
    /// A quiet simulation of `nodes` nodes: a tick every 100 ms, a
    /// reliable network, disks without errors, clocks that agree, and no
    /// faults or requests but those the test makes.
    pub fn new(nodes: usize, node: C) -> Self {
        Self {
            nodes,
            spares: 0,
            node,
            tick_ms: 100,
            net: NetConfig::reliable(),
            disk: DiskConfig::default(),
            clock_skew_ppm: 0,
            wall_offset_ms: 0,
            nemesis: None,
            workload: None,
            record_trace: false,
        }
    }

    /// A simulation with everything switched on: a lossy network, clocks
    /// that differ, every fault of [`Nemesis::all`] with at most
    /// `max_down` nodes down at a time, and the default [`Workload`].
    pub fn chaos(nodes: usize, node: C, max_down: usize) -> Self {
        Self {
            net: NetConfig::lossy(),
            clock_skew_ppm: 50_000,
            wall_offset_ms: 5_000,
            nemesis: Some(Nemesis::all(max_down)),
            workload: Some(Workload::default()),
            ..Self::new(nodes, node)
        }
    }
}

/// A request a client made, or a reply a node gave.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientEvent {
    /// The simulated time.
    pub time: Micros,
    /// The node that was asked, or that answered.
    pub node: NodeId,
    /// `true` for a reply, `false` for a request.
    pub reply: bool,
    /// The bytes of the request or the reply.
    pub payload: Vec<u8>,
}

enum Event<M> {
    /// The timer of a node.
    Tick { node: NodeId, incarnation: u64 },
    /// A message arrives.
    Deliver {
        from: NodeId,
        to: NodeId,
        epoch: u64,
        message: M,
    },
    /// The disk operation at the head of a node's queue is done.
    Disk { node: NodeId, incarnation: u64 },
    /// The nemesis acts.
    Nemesis,
    /// A client makes a request.
    Propose,
}

impl<M> Event<M> {
    /// The node that has to handle the event, if it is for one.
    fn node(&self) -> Option<NodeId> {
        match self {
            Self::Tick { node, .. } | Self::Disk { node, .. } => Some(*node),
            Self::Deliver { to, .. } => Some(*to),
            Self::Nemesis | Self::Propose => None,
        }
    }
}

struct Queued<M> {
    time: Micros,
    /// Orders events due at the same time.
    tie: u64,
    /// Orders events with the same time and tie: the order of queueing.
    number: u64,
    event: Event<M>,
}

impl<M> Queued<M> {
    fn key(&self) -> (Micros, u64, u64) {
        (self.time, self.tie, self.number)
    }
}

impl<M> PartialEq for Queued<M> {
    fn eq(&self, other: &Self) -> bool {
        self.key() == other.key()
    }
}

impl<M> Eq for Queued<M> {}

impl<M> PartialOrd for Queued<M> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<M> Ord for Queued<M> {
    /// Reversed, so that the heap gives the earliest event first.
    fn cmp(&self, other: &Self) -> Ordering {
        other.key().cmp(&self.key())
    }
}

struct Slot<N> {
    /// `None` while the node is down.
    node: Option<N>,
    disk: Disk,
    clock: NodeClock,
    /// Counts the starts of the node, so that timers and completions of an
    /// earlier run of it are told apart.
    incarnation: u64,
    stalled_until: Micros,
    /// The node is not there: in reserve, or its disk was emptied. It
    /// stays down until it is enlisted.
    absent: bool,
    /// How the node is started on an empty disk; see [`Boot::join`].
    join: bool,
    /// See [`Boot::peers`].
    peers: Option<Vec<u64>>,
    /// How often the disk was emptied.
    wipes: u64,
}

/// A simulated group of nodes; see the [module](self).
pub struct World<N: Node> {
    config: Config<N::Config>,
    rng: Rng,
    now: Micros,
    queued: u64,
    queue: BinaryHeap<Queued<N::Message>>,
    slots: Vec<Slot<N>>,
    net: Net,
    checker: Checker,
    steps: u64,
    proposals: u64,
    trace_hash: u64,
    trace: Vec<String>,
    line: String,
    client_log: Vec<ClientEvent>,
    watcher: Option<Watcher<N>>,
}

/// A check of a test's own; see [`World::watch`].
type Watcher<N> = Box<dyn FnMut(&World<N>) -> Result<(), Violation>>;

/// Adds a line to the trace.
macro_rules! trace {
    ($world:expr, $($arg:tt)*) => {{
        let world = &mut *$world;
        world.line.clear();
        let _ = write!(world.line, "{:>10} ", world.now);
        let _ = write!(world.line, $($arg)*);
        world.trace_line();
    }};
}

impl<N: Node> World<N> {
    /// A group as `config` describes it, with every node started on an
    /// empty disk at time 0. Everything that is left to chance is drawn
    /// from `seed`.
    ///
    /// # Panics
    ///
    /// If the group has no node, or the tick interval is zero.
    pub fn new(seed: u64, config: Config<N::Config>) -> Self {
        assert!(config.nodes > 0, "a group has at least one node");
        assert!(config.tick_ms > 0, "the tick interval is not zero");
        let mut rng = Rng::new(seed);
        let founders = config.nodes;
        let slots = (0..config.nodes + config.spares)
            .map(|node| {
                let skew = i64::from(config.clock_skew_ppm);
                let offset = i64::from(config.wall_offset_ms);
                let rate = rng.between(0, 2 * skew as u64) as i64 - skew;
                let wall = rng.between(0, 2 * offset as u64) as i64 - offset;
                Slot {
                    node: None,
                    disk: Disk::new(config.disk),
                    clock: NodeClock::new(rate, wall),
                    incarnation: 0,
                    stalled_until: 0,
                    absent: node >= founders,
                    join: node >= founders,
                    peers: None,
                    wipes: 0,
                }
            })
            .collect();
        let mut world = Self {
            net: Net::new(config.nodes + config.spares, config.net),
            checker: Checker::new(config.nodes + config.spares),
            config,
            rng,
            now: 0,
            queued: 0,
            queue: BinaryHeap::new(),
            slots,
            steps: 0,
            proposals: 0,
            trace_hash: seed,
            trace: Vec::new(),
            line: String::new(),
            client_log: Vec::new(),
            watcher: None,
        };
        for node in 0..founders {
            world
                .boot(node)
                .expect("a group that has just started violates nothing");
        }
        if let Some(nemesis) = world.config.nemesis {
            let delay = world.rng.between(nemesis.interval.0, nemesis.interval.1);
            world.push(delay, Event::Nemesis);
        }
        if let Some(workload) = world.config.workload {
            let delay = world.rng.between(workload.interval.0, workload.interval.1);
            world.push(delay, Event::Propose);
        }
        world
    }

    // ---- what a test can look at ----

    /// The simulated time.
    pub fn now(&self) -> Micros {
        self.now
    }

    /// Number of nodes, up or down, with those in reserve.
    pub fn nodes(&self) -> usize {
        self.slots.len()
    }

    /// What every node is set up with.
    pub fn node_config(&self) -> &N::Config {
        &self.config.node
    }

    /// Number of nodes the group began with: the nodes before those in
    /// reserve.
    pub fn founders(&self) -> usize {
        self.config.nodes
    }

    /// `true` if the node is not there: it is in reserve, or its disk was
    /// emptied, and it was not [enlisted](Self::enlist) since. Such a node
    /// is down, and neither [`restart`](Self::restart) nor the nemesis
    /// starts it.
    pub fn is_absent(&self, node: NodeId) -> bool {
        self.slots[node].absent
    }

    /// How often the disk of the node was emptied ([`wipe`](Self::wipe)).
    pub fn wipes(&self, node: NodeId) -> u64 {
        self.slots[node].wipes
    }

    /// A node, unless it is down.
    pub fn node(&self, node: NodeId) -> Option<&N> {
        self.slots[node].node.as_ref()
    }

    /// `true` if the node is up.
    pub fn is_up(&self, node: NodeId) -> bool {
        self.slots[node].node.is_some()
    }

    /// How often the node was started or taken down. A check that
    /// remembers what it saw of a node tells from this that the node it
    /// sees now may be a new run of it.
    pub fn starts(&self, node: NodeId) -> u64 {
        self.slots[node].incarnation
    }

    /// Adds a check of the test's own to those of the [`Checker`]: `watch`
    /// is shown the world every time a node has started or has handled an
    /// input, and what it returns as a violation ends the run like one of
    /// the checker's. It replaces the check given before.
    pub fn watch(&mut self, watch: impl FnMut(&Self) -> Result<(), Violation> + 'static) {
        self.watcher = Some(Box::new(watch));
    }

    /// The disk of a node.
    pub fn disk(&self, node: NodeId) -> &Disk {
        &self.slots[node].disk
    }

    /// The disk of a node, to change how it behaves or what it holds.
    pub fn disk_mut(&mut self, node: NodeId) -> &mut Disk {
        &mut self.slots[node].disk
    }

    /// The network.
    pub fn net(&self) -> &Net {
        &self.net
    }

    /// What the clocks of a node show.
    pub fn clock(&self, node: NodeId) -> super::Now {
        self.slots[node].clock.now(self.now)
    }

    /// The checker that has watched the run.
    pub fn checker(&self) -> &Checker {
        &self.checker
    }

    /// Number of events handled.
    pub fn steps(&self) -> u64 {
        self.steps
    }

    /// A checksum of the trace so far. Two runs with the same seed and
    /// settings, driven the same way, have the same checksum at every
    /// step.
    pub fn trace_hash(&self) -> u64 {
        self.trace_hash
    }

    /// The lines of the trace, if [`Config::record_trace`] is set.
    pub fn trace(&self) -> &[String] {
        &self.trace
    }

    /// Every request handed to a node that was up, and every reply a node
    /// gave, in the order they happened.
    pub fn client_log(&self) -> &[ClientEvent] {
        &self.client_log
    }

    fn trace_line(&mut self) {
        self.trace_hash = xxh3_64_with_seed(self.line.as_bytes(), self.trace_hash);
        if self.config.record_trace {
            self.trace.push(self.line.clone());
        }
    }

    // ---- running ----

    /// Handles the next event. Returns `false` if there is none: every
    /// node is down and nothing is on its way.
    ///
    /// An error is the first safety property found violated; the run is
    /// then over.
    pub fn step(&mut self) -> Result<bool, Violation> {
        let Some(queued) = self.queue.pop() else {
            return Ok(false);
        };
        self.now = self.now.max(queued.time);
        // A stalled node finds its events when the stall ends.
        if let Some(node) = queued.event.node()
            && self.slots[node].stalled_until > self.now
        {
            let time = self.slots[node].stalled_until;
            self.queued += 1;
            self.queue.push(Queued {
                time,
                number: self.queued,
                ..queued
            });
            return Ok(true);
        }
        self.steps += 1;
        match queued.event {
            Event::Tick { node, incarnation } => {
                let slot = &self.slots[node];
                if slot.node.is_none() || slot.incarnation != incarnation {
                    return Ok(true);
                }
                self.schedule_tick(node);
                trace!(self, "n{node} tick");
                self.handle(node, Input::Tick)?;
            }
            Event::Deliver {
                from,
                to,
                epoch,
                message,
            } => {
                if !self.net.arrives(from, to, epoch) {
                    trace!(self, "n{from}>n{to} lost on the way {message:?}");
                } else if self.slots[to].node.is_none() {
                    trace!(self, "n{from}>n{to} to a node that is down {message:?}");
                } else {
                    trace!(self, "n{from}>n{to} {message:?}");
                    self.handle(to, Input::Receive { from, message })?;
                }
            }
            Event::Disk { node, incarnation } => {
                if self.slots[node].incarnation != incarnation {
                    return Ok(true);
                }
                let done = self.slots[node].disk.complete(&mut self.rng);
                self.schedule_disk(node);
                if let Some((token, result)) = done {
                    trace!(self, "n{node} disk {token} {result:?}");
                    self.handle(node, Input::Storage { token, result })?;
                }
            }
            Event::Nemesis => {
                if let Some(nemesis) = self.config.nemesis {
                    let delay = self.rng.between(nemesis.interval.0, nemesis.interval.1);
                    self.push(delay, Event::Nemesis);
                    self.nemesis(nemesis)?;
                }
            }
            Event::Propose => {
                if let Some(workload) = self.config.workload {
                    let delay = self.rng.between(workload.interval.0, workload.interval.1);
                    self.push(delay, Event::Propose);
                    self.request(workload)?;
                }
            }
        }
        Ok(true)
    }

    /// Handles events until the simulated time reaches `time` or no event
    /// is left.
    pub fn run_until(&mut self, time: Micros) -> Result<(), Violation> {
        while self.queue.peek().is_some_and(|next| next.time <= time) {
            self.step()?;
        }
        self.now = self.now.max(time);
        Ok(())
    }

    /// Handles the events of the next `span` of simulated time.
    pub fn run_for(&mut self, span: Micros) -> Result<(), Violation> {
        self.run_until(self.now + span)
    }

    /// Ends all faults and gives the group `span` to come to rest: the
    /// nemesis and the workload stop, the network becomes reliable and
    /// whole, disks stop failing, stalls end, and nodes that are down are
    /// started, now and once more when half of the span has passed, for a
    /// node that ended itself over a fault from before. Then checks that
    /// the group has converged ([`Checker::converged`]).
    pub fn settle(&mut self, span: Micros) -> Result<(), Violation> {
        self.quiesce(span)?;
        self.check_converged()
    }

    /// What [`settle`](Self::settle) does, without the check at the end:
    /// for a group of which a node may stay down because it will not start
    /// from what its disk holds.
    pub fn quiesce(&mut self, span: Micros) -> Result<(), Violation> {
        trace!(self, "settle");
        self.config.nemesis = None;
        self.config.workload = None;
        self.net.set_config(NetConfig::reliable());
        self.net.heal();
        for node in 0..self.slots.len() {
            let slot = &mut self.slots[node];
            slot.stalled_until = 0;
            let quiet = slot.disk.config().without_errors();
            slot.disk.set_config(quiet);
            self.restart(node)?;
        }
        self.run_for(span / 2)?;
        for node in 0..self.slots.len() {
            self.restart(node)?;
        }
        self.run_for(span - span / 2)
    }

    /// Checks that the group is at rest and in agreement; see
    /// [`Checker::converged`].
    pub fn check_converged(&self) -> Result<(), Violation> {
        let replicas: Vec<Option<&N>> = self.slots.iter().map(|slot| slot.node.as_ref()).collect();
        self.checker.converged(&replicas)
    }

    /// Checks that the nodes that are up are a majority, at rest and in
    /// agreement; see [`Checker::converged_up`].
    pub fn check_converged_up(&self) -> Result<(), Violation> {
        let replicas: Vec<Option<&N>> = self.slots.iter().map(|slot| slot.node.as_ref()).collect();
        self.checker.converged_up(&replicas)
    }

    /// Checks that the nodes `members`, all of them up, are at rest and
    /// in agreement, whatever the other nodes are; see
    /// [`Checker::converged_among`].
    pub fn check_converged_among(&self, members: &[NodeId]) -> Result<(), Violation> {
        let replicas: Vec<Option<&N>> = self.slots.iter().map(|slot| slot.node.as_ref()).collect();
        self.checker.converged_among(&replicas, members)
    }

    // ---- faults and requests a test makes itself ----

    /// Takes a node down. Nothing happens if it is down already.
    pub fn crash(&mut self, node: NodeId, crash: Crash) {
        if self.slots[node].node.is_none() {
            return;
        }
        trace!(self, "n{node} crash {crash:?}");
        let slot = &mut self.slots[node];
        slot.node = None;
        slot.incarnation += 1;
        slot.stalled_until = 0;
        slot.disk.crash(&mut self.rng, crash);
        self.checker.restarted(node);
    }

    /// Starts a node that is down from what its disk holds. Nothing
    /// happens if it is up, or [absent](Self::is_absent).
    pub fn restart(&mut self, node: NodeId) -> Result<(), Violation> {
        let slot = &self.slots[node];
        if slot.node.is_some() || slot.absent {
            return Ok(());
        }
        self.boot(node)
    }

    /// Starts a node that was [absent](Self::is_absent): one in reserve,
    /// for the first time, or one whose disk was emptied. From now on it
    /// is a node like the others, which goes down and is started again.
    /// With `join` it starts as a node does that joins a group
    /// ([`Boot::join`]), without as one of the nodes the group began with.
    pub fn enlist(&mut self, node: NodeId, join: bool) -> Result<(), Violation> {
        trace!(self, "n{node} enlist join {join}");
        let slot = &mut self.slots[node];
        slot.absent = false;
        slot.join = join;
        slot.peers = None;
        self.restart(node)
    }

    /// As [`enlist`](Self::enlist) as one of the nodes the group began
    /// with, with a wrong idea of who those are ([`Boot::peers`]).
    pub fn enlist_among(&mut self, node: NodeId, peers: Vec<u64>) -> Result<(), Violation> {
        trace!(self, "n{node} enlist among {peers:?}");
        let slot = &mut self.slots[node];
        slot.absent = false;
        slot.join = false;
        slot.peers = Some(peers);
        self.restart(node)
    }

    /// The machine is taken out for good: the node goes down, if it is
    /// up, as when its process is stopped, and is
    /// [absent](Self::is_absent) from then on, so that nothing but
    /// [`enlist`](Self::enlist) starts it again. Its disk keeps what it
    /// holds.
    pub fn dismiss(&mut self, node: NodeId) {
        self.crash(node, Crash::Process);
        trace!(self, "n{node} dismiss");
        self.slots[node].absent = true;
    }

    /// The node loses its disk: it goes down, as with the power, and what
    /// its disk held is gone. The node is [absent](Self::is_absent) from
    /// then on; a test decides whether the machine comes back, as another
    /// node or as this one ([`enlist`](Self::enlist)).
    pub fn wipe(&mut self, node: NodeId) {
        self.crash(node, Crash::Power);
        trace!(self, "n{node} wipe");
        let slot = &mut self.slots[node];
        slot.disk = Disk::new(slot.disk.config());
        slot.incarnation += 1;
        slot.absent = true;
        slot.wipes += 1;
        self.checker.restarted(node);
    }

    /// The node goes down, as with the power, and loses the files that
    /// `gone` names. It is a node like the others afterwards, and is
    /// started again from what is left.
    pub fn lose_files(&mut self, node: NodeId, gone: impl Fn(&str) -> bool) {
        self.crash(node, Crash::Power);
        trace!(self, "n{node} loses files");
        self.slots[node].disk.lose(gone);
    }

    /// Lets something from outside act on a node that is up, as an
    /// operator does with a command: `act` is given the node, what its
    /// clocks show and an [`Output`], and what the node asks for there is
    /// carried out and checked as after an input. `what` goes into the
    /// trace. Returns what `act` returns, or `None` if the node is down.
    pub fn operate<T>(
        &mut self,
        node: NodeId,
        what: &str,
        act: impl FnOnce(&mut N, super::Now, &mut Output<N::Message>) -> T,
    ) -> Result<Option<T>, Violation> {
        let slot = &mut self.slots[node];
        let now = slot.clock.now(self.now);
        let Some(target) = slot.node.as_mut() else {
            return Ok(None);
        };
        let mut out = Output::new();
        let done = act(target, now, &mut out);
        trace!(self, "n{node} operate {what}");
        self.flush(node, out)?;
        Ok(Some(done))
    }

    /// Splits the network; see [`Net::partition`].
    pub fn partition(&mut self, groups: &[&[NodeId]]) {
        trace!(self, "partition {groups:?}");
        self.net.partition(groups);
    }

    /// Cuts the link from `from` to `to`, in that direction only.
    pub fn block(&mut self, from: NodeId, to: NodeId) {
        trace!(self, "block n{from}>n{to}");
        self.net.block(from, to);
    }

    /// Cuts a node off from all others.
    pub fn isolate(&mut self, node: NodeId) {
        trace!(self, "isolate n{node}");
        self.net.isolate(node);
    }

    /// Opens every link.
    pub fn heal(&mut self) {
        trace!(self, "heal");
        self.net.heal();
    }

    /// Resets the connection between two nodes; see [`Net::reset`].
    pub fn reset_link(&mut self, a: NodeId, b: NodeId) {
        trace!(self, "reset n{a}-n{b}");
        self.net.reset(a, b);
    }

    /// Changes how the network treats the messages sent from now on.
    pub fn set_net(&mut self, config: NetConfig) {
        trace!(self, "net {config:?}");
        self.net.set_config(config);
    }

    /// Stalls a node: it handles nothing for `span`, and then finds
    /// everything that happened to it in the meantime.
    pub fn stall(&mut self, node: NodeId, span: Micros) {
        trace!(self, "n{node} stall {span}");
        let slot = &mut self.slots[node];
        slot.stalled_until = slot.stalled_until.max(self.now + span);
    }

    /// Moves the wall clock of a node, forwards or backwards.
    pub fn jump_wall_clock(&mut self, node: NodeId, delta_ms: i64) {
        trace!(self, "n{node} wall clock {delta_ms:+}");
        self.slots[node].clock.jump(delta_ms);
    }

    /// Makes the monotonic clock of a node run `rate_ppm` parts per
    /// million faster than simulated time (slower, if negative).
    pub fn set_clock_rate(&mut self, node: NodeId, rate_ppm: i64) {
        trace!(self, "n{node} clock rate {rate_ppm:+}");
        self.slots[node].clock.set_rate(self.now, rate_ppm);
    }

    /// Flips one bit in one file of a node; returns the file and the
    /// number of the bit, or `None` if the node has no file with content.
    pub fn corrupt(&mut self, node: NodeId) -> Option<(String, u64)> {
        let flipped = self.slots[node].disk.flip_bit(&mut self.rng);
        trace!(self, "n{node} corrupt {flipped:?}");
        flipped
    }

    /// Flips one bit in one file of a node like
    /// [`corrupt`](Self::corrupt): with `guarded` in the part of a file in
    /// which the node finds every damage ([`Node::guarded_len`]), without
    /// in the rest of it.
    pub fn corrupt_part(&mut self, node: NodeId, guarded: bool) -> Option<(String, u64)> {
        let disk = &self.slots[node].disk;
        let part = |file: &str| {
            let whole = disk.read(file).map_or(0, <[u8]>::len);
            let len = N::guarded_len(disk, file).min(whole);
            (file.to_owned(), if guarded { 0..len } else { len..whole })
        };
        let parts: Vec<_> = disk.files().map(part).collect();
        let flipped = self.slots[node].disk.flip_bit_in(&mut self.rng, &parts);
        trace!(self, "n{node} corrupt {flipped:?}");
        flipped
    }

    /// Hands a client request to a node, if it is up.
    pub fn propose(&mut self, node: NodeId, payload: Vec<u8>) -> Result<(), Violation> {
        if self.slots[node].node.is_none() {
            return Ok(());
        }
        trace!(self, "n{node} propose {payload:?}");
        self.client_log.push(ClientEvent {
            time: self.now,
            node,
            reply: false,
            payload: payload.clone(),
        });
        self.handle(node, Input::Propose(payload))
    }

    // ---- the machinery ----

    fn push(&mut self, delay: Micros, event: Event<N::Message>) {
        self.queued += 1;
        let queued = Queued {
            time: self.now + delay,
            tie: self.rng.next_u64(),
            number: self.queued,
            event,
        };
        self.queue.push(queued);
    }

    fn schedule_tick(&mut self, node: NodeId) {
        let slot = &self.slots[node];
        let delay = slot.clock.simulated(self.config.tick_ms * 1000);
        let incarnation = slot.incarnation;
        self.push(delay, Event::Tick { node, incarnation });
    }

    /// Arranges for the completion of the operation at the head of the
    /// node's disk queue, if there is one.
    fn schedule_disk(&mut self, node: NodeId) {
        let slot = &self.slots[node];
        if let Some(delay) = slot.disk.latency(&mut self.rng) {
            let incarnation = slot.incarnation;
            self.push(delay, Event::Disk { node, incarnation });
        }
    }

    fn boot(&mut self, node: NodeId) -> Result<(), Violation> {
        trace!(self, "n{node} start");
        let seed = self.rng.next_u64();
        // A disk that fails reads fails the first read of this start.
        let read_fails = self
            .rng
            .chance(self.slots[node].disk.config().read_error_permille);
        let mut out = Output::new();
        let slot = &mut self.slots[node];
        slot.incarnation += 1;
        slot.disk.fail_reads(u32::from(read_fails));
        let boot = Boot {
            id: node,
            nodes: self.config.nodes + self.config.spares,
            founders: self.config.nodes,
            join: slot.join,
            peers: slot.peers.as_deref(),
            emptied: slot.wipes > 0,
            life: slot.incarnation,
            seed,
            now: slot.clock.now(self.now),
            disk: &slot.disk,
            config: &self.config.node,
        };
        slot.node = Some(N::start(boot, &mut out));
        self.checker.restarted(node);
        // The timers of the nodes are not in step with each other.
        let period = self.slots[node].clock.simulated(self.config.tick_ms * 1000);
        let incarnation = self.slots[node].incarnation;
        let delay = self.rng.between(1, period);
        self.push(delay, Event::Tick { node, incarnation });
        self.flush(node, out)
    }

    fn handle(&mut self, node: NodeId, input: Input<N::Message>) -> Result<(), Violation> {
        let slot = &mut self.slots[node];
        let now = slot.clock.now(self.now);
        let Some(target) = slot.node.as_mut() else {
            return Ok(());
        };
        let mut out = Output::new();
        target.step(now, input, &mut out);
        self.flush(node, out)
    }

    /// Carries out what a node asked for, and checks the group.
    fn flush(&mut self, node: NodeId, out: Output<N::Message>) -> Result<(), Violation> {
        for (to, message) in out.sends {
            let deliveries = self.net.send(&mut self.rng, node, to);
            trace!(
                self,
                "  n{node}>n{to} send {message:?} {:?}", deliveries.delays
            );
            let copies = deliveries.copies();
            let mut message = Some(message);
            for (copy, delay) in deliveries.delays.into_iter().flatten().enumerate() {
                // The last copy takes the message itself.
                let message = if copy + 1 == copies {
                    message.take()
                } else {
                    message.clone()
                };
                if let Some(message) = message {
                    let event = Event::Deliver {
                        from: node,
                        to,
                        epoch: deliveries.epoch,
                        message,
                    };
                    self.push(delay, event);
                }
            }
        }
        for (token, op) in out.disk {
            trace!(self, "  n{node} disk {token} begin {op:?}");
            if self.slots[node].disk.submit(token, op) {
                self.schedule_disk(node);
            }
        }
        for payload in out.replies {
            trace!(self, "  n{node} reply {payload:?}");
            self.client_log.push(ClientEvent {
                time: self.now,
                node,
                reply: true,
                payload,
            });
        }
        for &(index, entry) in &out.applied {
            trace!(self, "  n{node} applied {index} {entry:?}");
        }
        for &(_, index) in &out.restores {
            trace!(self, "  n{node} restored {index}");
        }
        let replicas: Vec<Option<&N>> = self.slots.iter().map(|slot| slot.node.as_ref()).collect();
        // The entries a node applied before its contents were replaced by
        // a snapshot, the snapshot, then the rest.
        let mut from = 0;
        let mut checked = self.checker.observe_store(node, &out.store);
        for &(at, index) in &out.restores {
            checked = checked
                .and_then(|()| self.checker.observe_applied(node, &out.applied[from..at]))
                .and_then(|()| self.checker.restored(node, index));
            from = at;
        }
        let mut checked =
            checked.and_then(|()| self.checker.observe(node, &out.applied[from..], &replicas));
        if checked.is_ok()
            && let Some(mut watch) = self.watcher.take()
        {
            checked = watch(self);
            self.watcher = Some(watch);
        }
        if let Err(violation) = &checked {
            trace!(self, "violation: {violation}");
        }
        if out.exit {
            match &out.reason {
                Some(reason) => trace!(self, "n{node} exit: {reason}"),
                None => trace!(self, "n{node} exit"),
            }
            self.crash(node, Crash::Process);
        }
        checked
    }

    fn request(&mut self, workload: Workload) -> Result<(), Violation> {
        // A node that is kept from running takes no request either.
        let up: Vec<NodeId> = (0..self.slots.len())
            .filter(|&node| self.is_up(node) && self.slots[node].stalled_until <= self.now)
            .collect();
        if up.is_empty() {
            return Ok(());
        }
        // Mostly to a node that thinks it leads, as a client would that
        // follows redirections; sometimes to any node.
        let leaders: Vec<NodeId> = up
            .iter()
            .copied()
            .filter(|&node| self.node(node).is_some_and(|node| node.view().leader))
            .collect();
        let node = if !leaders.is_empty() && self.rng.chance(800) {
            leaders[self.rng.index(leaders.len())]
        } else {
            up[self.rng.index(up.len())]
        };
        self.proposals += 1;
        let payload = (workload.payload)(&mut self.rng, self.proposals);
        self.propose(node, payload)
    }

    fn nemesis(&mut self, nemesis: Nemesis) -> Result<(), Violation> {
        let nodes = self.slots.len();
        let there = (0..nodes).filter(|&node| !self.slots[node].absent);
        let (up, down): (Vec<NodeId>, Vec<NodeId>) = there.partition(|&node| self.is_up(node));
        let any = self.rng.index(nodes);
        let other = (any + 1 + self.rng.index(nodes.saturating_sub(1))) % nodes;
        match self.rng.below(14) {
            0 | 1 if nemesis.crashes && down.len() < nemesis.max_down && !up.is_empty() => {
                let node = up[self.rng.index(up.len())];
                let power = nemesis.power_loss && self.rng.chance(500);
                self.crash(node, if power { Crash::Power } else { Crash::Process });
                if nemesis.corruption && self.rng.chance(200) {
                    self.corrupt_part(node, !nemesis.corruption_unguarded);
                }
            }
            2..=4 if nemesis.crashes && !down.is_empty() => {
                let node = down[self.rng.index(down.len())];
                self.restart(node)?;
            }
            5 if nemesis.partitions => {
                let (mut left, mut right) = (Vec::new(), Vec::new());
                for node in 0..nodes {
                    if self.rng.chance(500) {
                        left.push(node);
                    } else {
                        right.push(node);
                    }
                }
                self.partition(&[&left, &right]);
            }
            6 if nemesis.partitions => self.isolate(any),
            7 if nemesis.partitions && nodes > 1 => self.block(any, other),
            8 if nemesis.partitions && nodes > 1 => self.reset_link(any, other),
            9 | 10 if nemesis.partitions => self.heal(),
            11 if nemesis.stalls => {
                let span = self.rng.between(1, nemesis.max_stall);
                self.stall(any, span);
            }
            12 if nemesis.clocks => {
                let delta = self.rng.between(0, 20_000) as i64 - 10_000;
                self.jump_wall_clock(any, delta);
            }
            13 if nemesis.clocks => {
                let rate = self.rng.between(0, 200_000) as i64 - 100_000;
                self.set_clock_rate(any, rate);
            }
            _ => {}
        }
        Ok(())
    }
}
