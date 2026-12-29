//! The simulated network: one link in each direction between every two
//! nodes.
//!
//! The network decides the fate of a message when it is sent (lost, how
//! late, how often) and once more when it would arrive: a message that is
//! on its way when its link is cut or reset does not arrive. Every message
//! draws its own delay, so messages overtake each other whenever the
//! delays are not all the same.

use super::NodeId;
use super::clock::Micros;
use super::rng::Rng;

/// How the links treat messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NetConfig {
    /// The shortest and the longest time a message takes.
    pub delay: (Micros, Micros),
    /// How many messages in a thousand are lost.
    pub drop_permille: u32,
    /// How many messages in a thousand arrive twice.
    pub duplicate_permille: u32,
    /// How many messages in a thousand are held back by up to
    /// `reorder_delay` on top of their delay, so that later ones overtake
    /// them.
    pub reorder_permille: u32,
    /// The longest a message is held back.
    pub reorder_delay: Micros,
}

impl NetConfig {
    /// Links that lose nothing and deliver once, after 0.2 to 2 ms.
    pub fn reliable() -> Self {
        Self {
            delay: (200, 2_000),
            drop_permille: 0,
            duplicate_permille: 0,
            reorder_permille: 0,
            reorder_delay: 0,
        }
    }

    /// Links that lose, duplicate and hold back a few messages in a
    /// hundred, with delays from 0.2 to 20 ms.
    pub fn lossy() -> Self {
        Self {
            delay: (200, 20_000),
            drop_permille: 30,
            duplicate_permille: 30,
            reorder_permille: 50,
            reorder_delay: 200_000,
        }
    }
}

/// When the copies of a message arrive, as delays from the moment it was
/// sent. No copy: the message is lost.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Deliveries {
    /// The delay of each copy.
    pub delays: [Option<Micros>; 2],
    /// The state of the link when the message was sent; see
    /// [`Net::arrives`].
    pub epoch: u64,
}

impl Deliveries {
    /// Number of copies that were sent on their way.
    pub fn copies(&self) -> usize {
        self.delays.iter().flatten().count()
    }
}

/// The links between the nodes.
#[derive(Clone, Debug)]
pub struct Net {
    nodes: usize,
    config: NetConfig,
    /// `blocked[from * nodes + to]`: the link carries nothing.
    blocked: Vec<bool>,
    /// Counts the resets of each link.
    epochs: Vec<u64>,
}

impl Net {
    /// A network between `nodes` nodes with every link open.
    pub fn new(nodes: usize, config: NetConfig) -> Self {
        Self {
            nodes,
            config,
            blocked: vec![false; nodes * nodes],
            epochs: vec![0; nodes * nodes],
        }
    }

    /// How the links treat messages.
    pub fn config(&self) -> NetConfig {
        self.config
    }

    /// Changes how the links treat the messages sent from now on.
    pub fn set_config(&mut self, config: NetConfig) {
        self.config = config;
    }

    fn link(&self, from: NodeId, to: NodeId) -> usize {
        assert!(from < self.nodes && to < self.nodes, "no such node");
        from * self.nodes + to
    }

    /// Decides what happens to a message sent from `from` to `to`.
    pub fn send(&mut self, rng: &mut Rng, from: NodeId, to: NodeId) -> Deliveries {
        let link = self.link(from, to);
        let mut deliveries = Deliveries {
            delays: [None; 2],
            epoch: self.epochs[link],
        };
        if self.blocked[link] || rng.chance(self.config.drop_permille) {
            return deliveries;
        }
        let copies = if rng.chance(self.config.duplicate_permille) {
            2
        } else {
            1
        };
        for delay in deliveries.delays.iter_mut().take(copies) {
            let mut time = rng.between(self.config.delay.0, self.config.delay.1);
            if rng.chance(self.config.reorder_permille) {
                time += rng.between(0, self.config.reorder_delay);
            }
            *delay = Some(time);
        }
        deliveries
    }

    /// Whether a message sent from `from` to `to` when the link was in
    /// state `epoch` arrives now: the link is open and has not been reset
    /// since.
    pub fn arrives(&self, from: NodeId, to: NodeId, epoch: u64) -> bool {
        let link = self.link(from, to);
        !self.blocked[link] && self.epochs[link] == epoch
    }

    /// `true` if nothing gets from `from` to `to`.
    pub fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.blocked[self.link(from, to)]
    }

    /// Cuts the link from `from` to `to`; the other direction stays as it
    /// is.
    pub fn block(&mut self, from: NodeId, to: NodeId) {
        let link = self.link(from, to);
        self.blocked[link] = true;
    }

    /// Opens the link from `from` to `to`.
    pub fn unblock(&mut self, from: NodeId, to: NodeId) {
        let link = self.link(from, to);
        self.blocked[link] = false;
    }

    /// Splits the nodes into `groups`: links within a group are opened,
    /// links between groups are cut in both directions. A node in no group
    /// is on its own.
    pub fn partition(&mut self, groups: &[&[NodeId]]) {
        let mut group_of = vec![None; self.nodes];
        for (number, group) in groups.iter().enumerate() {
            for &node in *group {
                assert!(node < self.nodes, "no such node");
                group_of[node] = Some(number);
            }
        }
        for from in 0..self.nodes {
            for to in 0..self.nodes {
                let together =
                    from == to || (group_of[from].is_some() && group_of[from] == group_of[to]);
                self.blocked[from * self.nodes + to] = !together;
            }
        }
    }

    /// Cuts every link from and to `node`.
    pub fn isolate(&mut self, node: NodeId) {
        for other in 0..self.nodes {
            if other != node {
                self.block(node, other);
                self.block(other, node);
            }
        }
    }

    /// Opens every link.
    pub fn heal(&mut self) {
        self.blocked.fill(false);
    }

    /// Resets the connection between `a` and `b`: the messages on their
    /// way between the two, in either direction, are lost. Messages sent
    /// afterwards are not affected.
    pub fn reset(&mut self, a: NodeId, b: NodeId) {
        for link in [self.link(a, b), self.link(b, a)] {
            self.epochs[link] += 1;
        }
    }
}
