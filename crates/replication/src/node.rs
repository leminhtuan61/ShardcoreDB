//! One leader node for all shards.
//!
//! Every shard is replicated by a [group](crate::group) of its own, and
//! every group elects its leader on its own. Left alone, the leaders of the
//! shards end up on different nodes, and a client would have to find the
//! right node for every key. The policy in this module makes them come
//! together on one node, the *leader node*. It only ever asks the groups for
//! things any member may ask for (an election, a hand-over of leadership),
//! so what the groups guarantee does not depend on it: with a wrong or a
//! stale picture of the node, the policy can cost time, not correctness.
//!
//! # The rules
//!
//! The group of shard 0 is the **anchor**: the leader node is, by
//! definition, the node that leads the anchor. Each member of a node runs a
//! [`ShardPolicy`] once per tick, which sees its own group and, through the
//! node's [`NodeView`], what the other shards of the node last published.
//!
//! * **Following the anchor.** A member that leads a shard other than the
//!   anchor while another node leads the anchor hands its shard to that
//!   node ([`Action::Give`]). The group brings the other node's log up to
//!   date first, so this works where an election by that node would fail.
//! * **Taking what has no leader.** On the node that leads the anchor, a
//!   member whose group has no leader, or has not heard from its leader for
//!   as long as it takes the anchor to notice that a leader is gone, asks
//!   to be elected at once ([`Action::Take`]). In the second case it does
//!   so in the way that the other members do not ignore, since they may
//!   not have given up on the old leader yet.
//! * **The anchor first.** The groups of the other shards wait longer for a
//!   leader than the anchor does ([`NodeConfig::shard_election_ticks`]).
//!   When a leader node fails, the anchor has a new leader, and that node
//!   has taken the other shards, before their own timers run out and split
//!   the leaders at random.
//! * **The anchor moves only when it must.** If the node that leads the
//!   anchor has not got hold of some shard after a long time
//!   ([`NodeConfig::split_ticks`]), for instance because its member for
//!   that shard cannot reach the others, it hands the anchor itself to the
//!   node that leads the shard ([`Action::MoveAnchor`]), or to the next
//!   node in turn if it does not know which that is.
//!
//! # Against churn
//!
//! Every change of leader costs the clients of a shard a moment of
//! refusals, so the policy is slow to act and slower to repeat itself:
//!
//! * It acts on the anchor's leader only after that has been the same for
//!   [`NodeConfig::settle_ticks`].
//! * A hand-over that did not happen is tried again after a pause that
//!   doubles each time, up to [`NodeConfig::split_ticks`]; in between the
//!   member goes on serving its shard. An election that was asked for is
//!   asked for again only after the group's election timeout.
//! * The time after which the anchor is moved doubles each time this node
//!   moves it, up to eight times, until the node has had all shards once.
//! * Nothing is done while everything is in place: a node that leads all
//!   its shards, or none, never acts.
//!
//! # When the members change
//!
//! The members of a group change ([`crate::group`]), and the groups of a
//! node do not change at the same moment: a node can vote in the anchor and
//! be a learner in another shard for a while, or be removed from the anchor
//! and still lead another shard. The policy works on the members each
//! group has now, as its member on this node has applied them:
//!
//! * Leadership is handed only to a node that votes in the group; a
//!   learner would not take it. The member that leads tries again once the
//!   group has caught up with the anchor ([`crate::shard`]).
//! * A member that does not vote in its group does not ask to be elected.
//! * The anchor is moved only to a node that votes in the anchor.
//! * On the node that leads the anchor, a member whose group is led by a
//!   node that the anchor has removed takes the group over, whether or not
//!   that leader is heard: nobody would hand the shard over otherwise,
//!   since the removed node may never be told who leads the anchor now.
//!
//! The anchor's members are published with the rest of what the shards of
//! a node know of each other ([`NodeView::publish_members`]).
//!
//! # What clients are told
//!
//! While the leaders are split, and at any other time, [`status`] says for
//! one shard whether this node serves it and where else to go, and
//! [`NodeView::report`] says what the node is as a whole.

use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::group::{Group, GroupConfig, Role};
use crate::members::{MemberTable, Standing};

/// The shard whose group decides which node is the leader node.
pub const ANCHOR: u32 = 0;

/// The longest the time before the anchor is moved gets: this many times
/// [`NodeConfig::split_ticks`].
const MOVE_BACKOFF_LIMIT: u32 = 3;

/// How the shards of a node are replicated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeConfig {
    /// The id of this node: the id of its member in every group.
    pub id: u64,
    /// The members every group of the node began with: those of entry 0
    /// of the logs, the same on every node that was a member then. Empty
    /// on a node that joined the cluster later; it is told the members by
    /// the log or by a snapshot.
    ///
    /// This is not the members of today. A shard takes those from the
    /// snapshot it is opened with and from the changes in its log
    /// ([`crate::shard::Shard::members`]), and falls back on this table
    /// only where it has no snapshot. So the table has to stay what it
    /// was when the node first started, however the members change.
    pub members: MemberTable,
    /// Number of shards, at least 1.
    pub shards: u32,
    /// Election timeout of the anchor, in ticks; see
    /// [`GroupConfig::election_ticks`].
    pub election_ticks: usize,
    /// Election timeout of every other shard's group. Long enough for the
    /// anchor to elect a leader and for that node to ask for the other
    /// shards first: more than twice `election_ticks` plus `settle_ticks`.
    pub shard_election_ticks: usize,
    /// A leader sends a heartbeat every this many ticks.
    pub heartbeat_ticks: usize,
    /// The policy acts on the anchor's leader once it has been the same
    /// for this many ticks.
    pub settle_ticks: u32,
    /// The node that leads the anchor gives the anchor away when it has
    /// not led every shard for this many ticks.
    pub split_ticks: u32,
    /// Seed of the election timeouts of this node's members; see
    /// [`GroupConfig::election_seed`]. Give every node a different one.
    pub election_seed: Option<u64>,
}

impl NodeConfig {
    /// The settings of node `id` in a cluster that begins with `voters`,
    /// with the defaults for everything else: the anchor elects after 10
    /// to 19 ticks of silence and the other shards after 25 to 49, a
    /// heartbeat every tick, the policy acts after 2 ticks and moves the
    /// anchor after 100. No voters: the node joins a cluster.
    pub fn new(id: u64, voters: &[u64], shards: u32) -> Self {
        Self::with_members(id, MemberTable::from_ids(voters, &[]), shards)
    }

    /// As [`new`](Self::new), in a cluster that begins with `members`.
    pub fn with_members(id: u64, members: MemberTable, shards: u32) -> Self {
        assert!(shards > 0, "a node has at least one shard");
        assert!(id != 0, "a node id is not 0");
        Self {
            id,
            members,
            shards,
            election_ticks: 10,
            shard_election_ticks: 25,
            heartbeat_ticks: 1,
            settle_ticks: 2,
            split_ticks: 100,
            election_seed: None,
        }
    }

    /// The settings of this node's member in the group of `shard`.
    pub fn group(&self, shard: u32) -> GroupConfig {
        let mut config = GroupConfig::new(self.id);
        config.election_ticks = self.election_ticks_of(shard);
        config.heartbeat_ticks = self.heartbeat_ticks;
        // In every shard, a leader that is cut off stops serving after
        // the time in which the anchor would have chosen another node.
        config.contact_ticks = self.election_ticks;
        // Another sequence for every shard, or the members of a node would
        // all time out together.
        config.election_seed = self
            .election_seed
            .map(|seed| seed ^ u64::from(shard).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        config
    }

    fn election_ticks_of(&self, shard: u32) -> usize {
        if shard == ANCHOR {
            self.election_ticks
        } else {
            self.shard_election_ticks
        }
    }
}

/// What a member publishes about its shard for the other shards of its
/// node.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardState {
    /// The node that leads the shard's group as far as this node knows, or
    /// 0 if it knows none.
    pub leader: u64,
    /// The term of the shard's group on this node.
    pub term: u64,
    /// `true` if this node leads the shard's group.
    pub led: bool,
    /// `true` if this node serves the shard's clients; see
    /// [`Group::serving`].
    pub serving: bool,
}

const LED: u8 = 1;
const SERVING: u8 = 2;

#[derive(Debug, Default)]
struct Slot {
    leader: AtomicU64,
    term: AtomicU64,
    flags: AtomicU8,
}

/// What the shards of one node know of each other: one [`ShardState`] per
/// shard, written by the shard's own thread and read by all.
///
/// The fields of a state are stored one by one. A reader on another thread
/// can see the leader of one moment with the term of the next; the policy
/// waits for the anchor to settle before it acts, and what it then does is
/// safe to do on a stale picture.
#[derive(Debug)]
pub struct NodeView {
    slots: Vec<Slot>,
    /// The members of the anchor as its member on this node has applied
    /// them, and how often they were published. The lock is taken by a
    /// shard only when the count has moved.
    members: Mutex<Option<Arc<MemberTable>>>,
    members_version: AtomicU64,
}

impl NodeView {
    /// The view of a node with this many shards, none of which has
    /// published anything.
    pub fn new(shards: u32) -> Self {
        Self {
            slots: (0..shards).map(|_| Slot::default()).collect(),
            members: Mutex::new(None),
            members_version: AtomicU64::new(0),
        }
    }

    /// Publishes the members of the anchor as its member on this node has
    /// applied them: what the node takes the members of the cluster to
    /// be, and what its other shards follow.
    pub fn publish_members(&self, members: &MemberTable) {
        let mut held = self.members.lock().unwrap_or_else(|held| held.into_inner());
        *held = Some(Arc::new(members.clone()));
        self.members_version.fetch_add(1, Ordering::Release);
    }

    /// How often the members of the anchor were published; 0 if they were
    /// not.
    pub fn members_version(&self) -> u64 {
        self.members_version.load(Ordering::Acquire)
    }

    /// The members of the anchor as last published, with the count they
    /// were published as; `None` before the anchor has published any.
    pub fn members(&self) -> Option<(u64, Arc<MemberTable>)> {
        let held = self.members.lock().unwrap_or_else(|held| held.into_inner());
        // Under the lock, so that the count is that of these members or
        // an earlier one: a reader that compares counts looks again.
        let version = self.members_version();
        held.clone().map(|members| (version, members))
    }

    /// Number of shards.
    pub fn shards(&self) -> u32 {
        self.slots.len() as u32
    }

    /// Publishes the state of `shard`.
    pub fn publish(&self, shard: u32, state: ShardState) {
        let slot = &self.slots[shard as usize];
        slot.leader.store(state.leader, Ordering::Relaxed);
        slot.term.store(state.term, Ordering::Relaxed);
        let flags = if state.led { LED } else { 0 } | if state.serving { SERVING } else { 0 };
        slot.flags.store(flags, Ordering::Relaxed);
    }

    /// The state `shard` last published.
    pub fn shard(&self, shard: u32) -> ShardState {
        let slot = &self.slots[shard as usize];
        let flags = slot.flags.load(Ordering::Relaxed);
        ShardState {
            leader: slot.leader.load(Ordering::Relaxed),
            term: slot.term.load(Ordering::Relaxed),
            led: flags & LED != 0,
            serving: flags & SERVING != 0,
        }
    }

    /// `true` if this node serves every one of `shards`: what a command
    /// with keys in several shards needs before any part of it is run.
    pub fn serves_all(&self, shards: impl IntoIterator<Item = u32>) -> bool {
        shards.into_iter().all(|shard| self.shard(shard).serving)
    }

    /// What the node is as a whole.
    pub fn report(&self) -> NodeReport {
        let anchor = self.shard(ANCHOR);
        let states = || (0..self.shards()).map(|shard| self.shard(shard));
        NodeReport {
            leads: anchor.led,
            leader: anchor.leader,
            shards: self.shards(),
            shards_led: states().filter(|state| state.led).count() as u32,
            shards_served: states().filter(|state| state.serving).count() as u32,
        }
    }
}

/// What a node is as a whole, for a client that asks where to go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeReport {
    /// `true` if this is the leader node: it leads the anchor.
    pub leads: bool,
    /// The leader node as far as this node knows, or 0 if it knows none.
    pub leader: u64,
    /// Number of shards.
    pub shards: u32,
    /// Number of shards whose group this node leads. On the leader node
    /// this is `shards` except while the leaders are split; elsewhere it is
    /// 0 except then.
    pub shards_led: u32,
    /// Number of shards this node serves to clients.
    pub shards_served: u32,
}

/// What a client with a key of one shard is told on this node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardStatus {
    /// The node leads the shard and serves it.
    Serving,
    /// The node leads the shard but cannot serve it right now: it is
    /// handing leadership over, has become the leader and not yet applied
    /// an entry of its term, or has not heard from a majority of the nodes
    /// for an election timeout of the anchor and may have been replaced.
    /// The client should try again.
    ChangingLeader,
    /// Another node leads the shard. The client should go there.
    NotLeader {
        /// That node.
        leader: u64,
    },
    /// The shard has no leader that this node knows of. The client should
    /// try again.
    NoLeader,
}

/// What a client with a key of the shard of `group` is told.
pub fn status(group: &Group) -> ShardStatus {
    if group.role() == Role::Leader {
        if group.serving() {
            ShardStatus::Serving
        } else {
            ShardStatus::ChangingLeader
        }
    } else {
        match group.leader() {
            0 => ShardStatus::NoLeader,
            leader => ShardStatus::NotLeader { leader },
        }
    }
}

/// What a [`ShardPolicy`] did in a tick.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// It asked its group, which it leads, to hand leadership to the node
    /// that leads the anchor.
    Give {
        /// That node.
        to: u64,
    },
    /// On the node that leads the anchor, it asked to be elected in its
    /// group.
    Take,
    /// As the anchor's leader, it asked the anchor to hand leadership to
    /// another node, because this node did not get hold of every shard.
    MoveAnchor {
        /// That node.
        to: u64,
    },
}

/// The leadership policy of one member: of one shard on one node. See the
/// [module](self).
#[derive(Clone, Debug)]
pub struct ShardPolicy {
    config: NodeConfig,
    shard: u32,
    /// Leader and term of the anchor as last seen, and for how many ticks
    /// they have been the same.
    anchor: (u64, u64),
    anchor_ticks: u32,
    /// Ticks until leadership may be handed over again, and how often that
    /// was tried for the anchor leader last seen.
    give_wait: u32,
    give_tries: u32,
    /// Ticks until an election may be asked for again.
    take_wait: u32,
    /// On the anchor: for how many ticks this node has led the anchor
    /// without leading every shard, how often it has moved the anchor for
    /// that, and whom it would give it to next without a better idea.
    split: u32,
    moves: u32,
    next_peer: usize,
    /// The members of the anchor as last read from the view, and the
    /// count they were published as.
    anchor_members: Option<Arc<MemberTable>>,
    members_version: u64,
}

impl ShardPolicy {
    /// The policy of this node's member for `shard`.
    pub fn new(config: &NodeConfig, shard: u32) -> Self {
        assert!(shard < config.shards);
        Self {
            config: config.clone(),
            shard,
            anchor: (0, 0),
            anchor_ticks: 0,
            give_wait: 0,
            give_tries: 0,
            take_wait: 0,
            split: 0,
            moves: 0,
            next_peer: 0,
            anchor_members: None,
            members_version: 0,
        }
    }

    /// The members of the anchor as its member on this node has applied
    /// them, as of the last [`tick`](Self::tick) or
    /// [`publish`](Self::publish); `None` before the anchor has published
    /// any.
    pub fn anchor_members(&self) -> Option<&MemberTable> {
        self.anchor_members.as_deref()
    }

    /// Reads the members of the anchor from `view` if they were published
    /// anew.
    fn read_members(&mut self, view: &NodeView) {
        if view.members_version() != self.members_version
            && let Some((version, members)) = view.members()
        {
            self.members_version = version;
            self.anchor_members = Some(members);
        }
    }

    /// The shard this policy is for.
    pub fn shard(&self) -> u32 {
        self.shard
    }

    /// Publishes the state of `group`, this node's member for the shard, to
    /// `view`, and does nothing else: for a member that is in no state to
    /// lead.
    pub fn publish(&mut self, group: &Group, view: &NodeView) {
        self.read_members(view);
        view.publish(
            self.shard,
            ShardState {
                leader: group.leader(),
                term: group.term(),
                led: group.role() == Role::Leader,
                serving: group.serving(),
            },
        );
    }

    /// Publishes the state of `group`, this node's member for the shard, to
    /// `view`, and does what the rules ask for. To be called once per tick,
    /// after [`Group::tick`]. Returns what it did, if anything.
    pub fn tick(&mut self, group: &mut Group, view: &NodeView) -> Option<Action> {
        self.publish(group, view);
        if self.shard == ANCHOR {
            self.tick_anchor(group, view)
        } else {
            self.tick_shard(group, view)
        }
    }

    fn tick_shard(&mut self, group: &mut Group, view: &NodeView) -> Option<Action> {
        let anchor = view.shard(ANCHOR);
        let seen = (anchor.leader, anchor.term);
        if seen != self.anchor {
            // Another leader node, or none: what was tried for the last one
            // does not count.
            self.anchor = seen;
            self.anchor_ticks = 0;
            self.give_wait = 0;
            self.give_tries = 0;
            self.take_wait = 0;
        } else {
            self.anchor_ticks = self.anchor_ticks.saturating_add(1);
        }
        self.give_wait = self.give_wait.saturating_sub(1);
        self.take_wait = self.take_wait.saturating_sub(1);
        if anchor.leader == 0 || self.anchor_ticks < self.config.settle_ticks {
            return None;
        }
        let ticks = self.config.shard_election_ticks as u32;

        if group.role() == Role::Leader {
            if anchor.leader == self.config.id
                || group.transferring().is_some()
                || self.give_wait > 0
                // A learner of this group, or no member of it yet: it
                // would not take the shard.
                || !group.members().is_voter(anchor.leader)
            {
                return None;
            }
            group.transfer_leader(anchor.leader);
            // The group gives a hand-over up after its election timeout.
            // The pause after that doubles each time.
            let pause = ticks
                .saturating_mul(1 << self.give_tries.min(16))
                .min(self.config.split_ticks.max(ticks));
            self.give_wait = pause;
            self.give_tries += 1;
            return Some(Action::Give { to: anchor.leader });
        }

        // The anchor needed `election_ticks` of silence to decide that its
        // leader was gone. The same silence in this group is taken to mean
        // the same.
        let leaderless = group.leader() == 0 || group.silence() >= self.config.election_ticks;
        // A leader that the anchor has removed is not waited for.
        let removed = |leader: u64| {
            let members = self.anchor_members.as_deref();
            members.is_some_and(|members| members.standing(leader) == Standing::Removed)
        };
        if anchor.leader == self.config.id
            && anchor.led
            && (leaderless || removed(group.leader()))
            && group.votes()
            && group.role() != Role::Candidate
            && self.take_wait == 0
        {
            if group.leader() == 0 {
                // Nobody is in the way. Asking is enough, and unlike taking
                // over it costs nothing where the others cannot be reached.
                group.campaign();
            } else {
                group.take_over();
            }
            self.take_wait = ticks;
            return Some(Action::Take);
        }
        None
    }

    fn tick_anchor(&mut self, group: &mut Group, view: &NodeView) -> Option<Action> {
        if group.role() != Role::Leader {
            self.split = 0;
            return None;
        }
        let others = || (1..self.config.shards).map(|shard| view.shard(shard));
        if others().all(|state| state.led) {
            // All in place. What it took to get here is forgotten.
            self.split = 0;
            self.moves = 0;
            return None;
        }
        self.split = self.split.saturating_add(1);
        let bound = self
            .config
            .split_ticks
            .saturating_mul(1 << self.moves.min(MOVE_BACKOFF_LIMIT));
        if self.split < bound || group.transferring().is_some() {
            return None;
        }
        // The node that leads a shard this node could not get, if this
        // node knows it and it votes in the anchor; otherwise the other
        // voters in turn.
        let id = self.config.id;
        let voters = group.members().voters();
        let known = others()
            .filter(|state| !state.led && state.leader != 0 && state.leader != id)
            .map(|state| state.leader)
            .find(|leader| voters.contains(leader));
        let to = known.or_else(|| {
            let peers: Vec<u64> = voters
                .iter()
                .copied()
                .filter(|voter| *voter != id)
                .collect();
            let peer = peers.get(self.next_peer % peers.len().max(1)).copied();
            self.next_peer = self.next_peer.wrapping_add(1);
            peer
        })?;
        group.transfer_leader(to);
        self.split = 0;
        self.moves += 1;
        Some(Action::MoveAnchor { to })
    }
}

#[cfg(test)]
mod tests;
