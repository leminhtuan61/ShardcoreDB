//! What the threads of a replicated node know of each other, and what the
//! node tells its clients about itself.
//!
//! Every thread has its own shard and its own member of that shard's
//! replication group. [`NodeStatus`] is the one thing they share: the
//! [`NodeView`] through which the leadership policy brings the leaders of
//! all shards to one node, and a few figures per shard that the thread of
//! the shard writes and any thread reads when a client asks (`INFO`,
//! `HELLO`). Everything is behind atomics that are stored one by one, so a
//! reader can see figures of two moments next to each other; none of them
//! decides anything.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

use shardcoredb_replication::node::NodeView;
use shardcoredb_replication::shard::Stats;

/// The figures of [`Stats`] by the names `INFO` gives them.
fn counted(stats: &Stats) -> [(&'static str, u64); COUNTERS] {
    [
        ("frames_refused", stats.frames_refused),
        ("messages_refused", stats.messages_refused),
        ("messages_too_long", stats.messages_too_long),
        ("early_reads", stats.early_reads),
        ("reads_lost", stats.reads_lost),
        ("holds", stats.holds),
        ("policy_actions", stats.policy_actions),
        ("snapshots_asked", stats.snapshots_asked),
        ("compactions", stats.compactions),
        ("snapshots_sent", stats.snapshots_sent),
        ("sends_failed", stats.sends_failed),
        ("snapshots_declined", stats.snapshots_declined),
        ("loads_begun", stats.loads_begun),
        ("loads_done", stats.loads_done),
        ("loads_failed", stats.loads_failed),
        ("applies_cut", stats.applies_cut),
        ("time_entries", stats.time_entries),
        ("writes_shed", stats.writes_shed),
        ("changes_applied", stats.changes_applied),
        ("changes_ignored", stats.changes_ignored),
        ("changes_followed", stats.changes_followed),
        ("members_diverged", stats.members_diverged),
        ("removals_told", stats.removals_told),
    ]
}

/// Number of figures in [`Stats`].
const COUNTERS: usize = 23;

/// What the thread of a shard says about it besides what is in the
/// [`NodeView`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardFigures {
    /// The index up to which the log is known to be committed.
    pub commit: u64,
    /// The index of the last entry whose effect the store holds.
    pub applied: u64,
    /// Other nodes the thread has a connection to whose handshake was
    /// accepted.
    pub peers_connected: u32,
    /// Frames for other nodes that were dropped because the output of
    /// their connection was full.
    pub frames_dropped: u64,
    /// Other nodes that the shard is sending a snapshot to.
    pub sending: u32,
    /// A snapshot of another node is arriving or being loaded, or the
    /// shard waits for one because its store holds nothing to go on from.
    pub loading: bool,
    /// What the shard's member counted.
    pub stats: Stats,
}

#[derive(Debug, Default)]
struct Slot {
    commit: AtomicU64,
    applied: AtomicU64,
    peers_connected: AtomicU32,
    frames_dropped: AtomicU64,
    sending: AtomicU32,
    loading: AtomicBool,
    /// See [`NodeStatus::set_ready`].
    ready: AtomicBool,
    counters: [AtomicU64; COUNTERS],
}

/// The state all threads of a replicated node share; see the
/// [module](self).
#[derive(Debug)]
pub struct NodeStatus {
    /// What the shards know of each other's leaders.
    pub view: NodeView,
    /// The id of this node.
    node: u64,
    /// Number of nodes of the cluster, this one included.
    nodes: usize,
    /// A handshake of another node was accepted on some thread since the
    /// server started.
    matched: AtomicBool,
    slots: Box<[Slot]>,
    /// The memory limit of this node (`--max-memory`; 0 for none), and of
    /// every other node once a handshake of it was accepted.
    max_memory: u64,
    memory: Box<[PeerMemory]>,
    /// The data directory, if this start has written its `node.meta`.
    new_directory: Option<PathBuf>,
    /// See [`NodeStatus::set_refused`].
    refused: AtomicBool,
}

/// What another node said its memory limit is.
#[derive(Debug)]
struct PeerMemory {
    node: u64,
    known: AtomicBool,
    limit: AtomicU64,
}

fn limit(max_memory: u64) -> String {
    match max_memory {
        0 => "--max-memory 0 (no limit)".to_owned(),
        bytes => format!("--max-memory {bytes}"),
    }
}

impl NodeStatus {
    /// The status of node `node`, one of `nodes`, with `shards` shards,
    /// none of which has said anything yet.
    pub fn new(node: u64, nodes: usize, shards: u32) -> Self {
        Self {
            view: NodeView::new(shards),
            node,
            nodes,
            matched: AtomicBool::new(false),
            slots: (0..shards).map(|_| Slot::default()).collect(),
            max_memory: 0,
            memory: Box::default(),
            new_directory: None,
            refused: AtomicBool::new(false),
        }
    }

    /// With the memory limit of this node, and the ids of the other nodes,
    /// whose limits are learned from their handshakes.
    pub fn with_memory(mut self, max_memory: u64, others: &[u64]) -> Self {
        self.max_memory = max_memory;
        let unknown = |node: &u64| PeerMemory {
            node: *node,
            known: AtomicBool::new(false),
            limit: AtomicU64::new(0),
        };
        self.memory = others.iter().map(unknown).collect();
        self
    }

    /// With the data directory, for a start that has written its
    /// `node.meta`: the first start of the node.
    pub fn with_new_directory(mut self, dir: &Path) -> Self {
        self.new_directory = Some(dir.to_owned());
        self
    }

    /// The data directory if this start is the first on it.
    pub fn new_directory(&self) -> Option<&Path> {
        self.new_directory.as_deref()
    }

    /// Node `node` said in its handshake that its memory limit is
    /// `theirs`. Returns what to tell the operator if that is not the
    /// limit of this node, the first time the node says so. Nodes with
    /// different limits replicate all the same: the leader decides which
    /// writes are refused, and every node stores what the log holds.
    pub fn memory_of(&self, node: u64, theirs: u64) -> Option<String> {
        let peer = self.memory.iter().find(|peer| peer.node == node)?;
        let before = peer.limit.swap(theirs, Ordering::Relaxed);
        let known = peer.known.swap(true, Ordering::Relaxed);
        if theirs == self.max_memory || (known && before == theirs) {
            return None;
        }
        Some(format!(
            "node {node} runs with {}, this node with {}: writes are refused with -OOM by \
             the limit of the node that leads, so the limit of the cluster changes with its \
             leader, and a node stores what the log holds beyond its own limit. Give every \
             node the same --max-memory",
            limit(theirs),
            limit(self.max_memory)
        ))
    }

    /// The id of this node.
    pub fn node(&self) -> u64 {
        self.node
    }

    /// This node is the only one of its cluster.
    pub fn alone(&self) -> bool {
        self.nodes <= 1
    }

    /// A handshake of another node was accepted on a thread of this node.
    pub fn set_matched(&self) {
        self.matched.store(true, Ordering::Relaxed);
    }

    /// `true` once any thread of this node has accepted the handshake of
    /// another node.
    pub fn matched(&self) -> bool {
        self.matched.load(Ordering::Relaxed)
    }

    /// A thread of this node stops the server because another node
    /// refused it, or it the other, before any node had accepted it.
    pub fn set_refused(&self) {
        self.refused.store(true, Ordering::Relaxed);
    }

    /// `true` once a thread has stopped the server for a refusal; see
    /// [`set_refused`](Self::set_refused).
    pub fn refused(&self) -> bool {
        self.refused.load(Ordering::Relaxed)
    }

    /// Publishes the figures of `shard`.
    pub fn publish(&self, shard: u32, figures: &ShardFigures) {
        let slot = &self.slots[shard as usize];
        slot.commit.store(figures.commit, Ordering::Relaxed);
        slot.applied.store(figures.applied, Ordering::Relaxed);
        slot.peers_connected
            .store(figures.peers_connected, Ordering::Relaxed);
        slot.frames_dropped
            .store(figures.frames_dropped, Ordering::Relaxed);
        slot.sending.store(figures.sending, Ordering::Relaxed);
        slot.loading.store(figures.loading, Ordering::Relaxed);
        for (counter, (_, value)) in slot.counters.iter().zip(counted(&figures.stats)) {
            counter.store(value, Ordering::Relaxed);
        }
    }

    /// `true` if this is the leader node as far as it knows: it leads the
    /// first shard, which the others follow.
    pub fn leads(&self) -> bool {
        self.view.report().leads
    }

    /// The leader node as far as this node knows, or 0.
    pub fn leader(&self) -> u64 {
        self.view.report().leader
    }

    /// Says whether `shard` is ready: it knows a leader, its store holds
    /// the effect of the log up to the entry that was known to be
    /// committed when it first knew one after the start of the server,
    /// and it is not waiting for a snapshot of another node. On the node
    /// that leads the shard, also that it serves it. The thread of the
    /// shard says so whenever it changes, not only at its ticks.
    pub fn set_ready(&self, shard: u32, ready: bool) {
        self.slots[shard as usize]
            .ready
            .store(ready, Ordering::Relaxed);
    }

    /// Number of shards that are ready; see [`set_ready`](Self::set_ready).
    pub fn shards_ready(&self) -> usize {
        let ready = |slot: &&Slot| slot.ready.load(Ordering::Relaxed);
        self.slots.iter().filter(ready).count()
    }

    /// `true` if every shard of the node is ready: a command on any key
    /// is then served here or answered with the node that serves it, and
    /// neither waits for the log of a restart to be executed nor is told
    /// to try again for that reason.
    pub fn ready(&self) -> bool {
        self.shards_ready() == self.slots.len()
    }

    /// Appends the `# Replication` section of `INFO`: what the node is,
    /// one line per shard, and the sums of what the members counted.
    pub fn info_section(&self, out: &mut String) {
        let report = self.view.report();
        let _ = write!(
            out,
            "# Replication\r\n\
             role:{}\r\n\
             node_id:{}\r\n\
             leader_node_id:{}\r\n\
             cluster_nodes:{}\r\n\
             shards_led:{}\r\n\
             shards_served:{}\r\n\
             shards_ready:{}\r\n\
             ready:{}\r\n",
            if report.leads { "master" } else { "slave" },
            self.node,
            report.leader,
            self.nodes,
            report.shards_led,
            report.shards_served,
            self.shards_ready(),
            u8::from(self.ready()),
        );
        let mut sums = [0u64; COUNTERS];
        let mut dropped = 0;
        for (shard, slot) in self.slots.iter().enumerate() {
            let state = self.view.shard(shard as u32);
            let _ = write!(
                out,
                "shard_{shard}:role={},serving={},leader={},term={},commit={},applied={},\
                 peers_connected={},ready={},sending={},loading={}\r\n",
                if state.led { "leader" } else { "follower" },
                u8::from(state.serving),
                state.leader,
                state.term,
                slot.commit.load(Ordering::Relaxed),
                slot.applied.load(Ordering::Relaxed),
                slot.peers_connected.load(Ordering::Relaxed),
                u8::from(slot.ready.load(Ordering::Relaxed)),
                slot.sending.load(Ordering::Relaxed),
                u8::from(slot.loading.load(Ordering::Relaxed)),
            );
            dropped += slot.frames_dropped.load(Ordering::Relaxed);
            for (sum, counter) in sums.iter_mut().zip(&slot.counters) {
                *sum += counter.load(Ordering::Relaxed);
            }
        }
        let _ = write!(out, "peer_frames_dropped:{dropped}\r\n");
        for ((name, _), sum) in counted(&Stats::default()).into_iter().zip(sums) {
            let _ = write!(out, "raft_{name}:{sum}\r\n");
        }
        // The limit of this node, of every node that has said its own, and
        // how many of those differ from this node's.
        let _ = write!(out, "max_memory:{}\r\n", self.max_memory);
        let mut differ = 0;
        for peer in &self.memory {
            if peer.known.load(Ordering::Relaxed) {
                let theirs = peer.limit.load(Ordering::Relaxed);
                differ += u32::from(theirs != self.max_memory);
                let _ = write!(out, "node_{}_max_memory:{theirs}\r\n", peer.node);
            }
        }
        let _ = write!(out, "max_memory_mismatches:{differ}\r\n");
    }
}

#[cfg(test)]
mod tests {
    use shardcoredb_replication::node::ShardState;

    use super::*;

    #[test]
    fn every_figure_of_the_member_has_a_name() {
        // Does not compile once `Stats` has a field that `counted` lacks.
        let Stats {
            frames_refused: _,
            messages_refused: _,
            messages_too_long: _,
            early_reads: _,
            reads_lost: _,
            holds: _,
            policy_actions: _,
            snapshots_asked: _,
            compactions: _,
            snapshots_sent: _,
            sends_failed: _,
            snapshots_declined: _,
            loads_begun: _,
            loads_done: _,
            loads_failed: _,
            applies_cut: _,
            time_entries: _,
            writes_shed: _,
            changes_applied: _,
            changes_ignored: _,
            changes_followed: _,
            members_diverged: _,
            removals_told: _,
        } = Stats::default();
        let names: Vec<&str> = counted(&Stats::default())
            .iter()
            .map(|(name, _)| *name)
            .collect();
        let mut unique = names.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), COUNTERS);
    }

    #[test]
    fn the_section_names_the_node_every_shard_and_the_sums() {
        let status = NodeStatus::new(2, 3, 2);
        let mut text = String::new();
        status.info_section(&mut text);
        assert!(
            text.starts_with("# Replication\r\nrole:slave\r\nnode_id:2\r\nleader_node_id:0\r\n")
        );
        assert!(!status.leads() && status.leader() == 0 && !status.matched());

        let leads = ShardState {
            leader: 2,
            term: 7,
            led: true,
            serving: true,
        };
        status.view.publish(0, leads);
        let follows = ShardState {
            leader: 3,
            term: 5,
            led: false,
            serving: false,
        };
        status.view.publish(1, follows);
        let mut figures = ShardFigures {
            commit: 40,
            applied: 39,
            peers_connected: 2,
            frames_dropped: 1,
            sending: 1,
            loading: false,
            stats: Stats::default(),
        };
        figures.stats.holds = 3;
        figures.stats.writes_shed = 4;
        status.publish(0, &figures);
        figures.commit = 11;
        figures.applied = 11;
        figures.peers_connected = 1;
        status.publish(1, &figures);
        status.set_matched();
        status.set_ready(1, true);
        assert!(!status.ready());

        let mut text = String::new();
        status.info_section(&mut text);
        let lines: Vec<&str> = text.split("\r\n").collect();
        assert_eq!(
            &lines[..11],
            [
                "# Replication",
                "role:master",
                "node_id:2",
                "leader_node_id:2",
                "cluster_nodes:3",
                "shards_led:1",
                "shards_served:1",
                "shards_ready:1",
                "ready:0",
                "shard_0:role=leader,serving=1,leader=2,term=7,commit=40,applied=39,\
                 peers_connected=2,ready=0,sending=1,loading=0",
                "shard_1:role=follower,serving=0,leader=3,term=5,commit=11,applied=11,\
                 peers_connected=1,ready=1,sending=1,loading=0",
            ]
        );
        status.set_ready(0, true);
        assert!(status.ready());
        assert!(lines.contains(&"peer_frames_dropped:2"));
        assert!(lines.contains(&"raft_holds:6"));
        assert!(lines.contains(&"raft_writes_shed:8"));
        assert!(lines.contains(&"raft_frames_refused:0"));
        assert_eq!(lines.len(), 11 + 1 + COUNTERS + 2 + 1);
        assert_eq!(
            &lines[lines.len() - 3..],
            ["max_memory:0", "max_memory_mismatches:0", ""]
        );
        assert!(status.leads() && status.leader() == 2 && status.matched());
    }

    #[test]
    fn a_node_with_another_memory_limit_is_named_once_and_shown() {
        let status = NodeStatus::new(2, 3, 1).with_memory(64 << 20, &[1, 3]);
        // The same limit, and a node that is not of the cluster.
        assert_eq!(status.memory_of(1, 64 << 20), None);
        assert_eq!(status.memory_of(9, 1), None);
        let warning = status.memory_of(3, 0).expect("the limits differ");
        for part in [
            "node 3 runs with --max-memory 0 (no limit)",
            "this node with --max-memory 67108864",
        ] {
            assert!(warning.contains(part), "{warning}");
        }
        // Once: every thread of the node hears the same.
        assert_eq!(status.memory_of(3, 0), None);
        // Again when the node comes back with yet another limit.
        let warning = status.memory_of(3, 32 << 20).expect("another limit");
        assert!(warning.contains("node 3 runs with --max-memory 33554432"));

        let mut text = String::new();
        status.info_section(&mut text);
        let lines: Vec<&str> = text.split("\r\n").collect();
        let from = lines.iter().position(|line| *line == "max_memory:67108864");
        assert_eq!(
            &lines[from.expect("the limit of this node")..],
            [
                "max_memory:67108864",
                "node_1_max_memory:67108864",
                "node_3_max_memory:33554432",
                "max_memory_mismatches:1",
                ""
            ]
        );
        assert_eq!(status.new_directory(), None);
        assert!(!status.refused());
        status.set_refused();
        assert!(status.refused());
        let status = status.with_new_directory(Path::new("/data/n2"));
        assert_eq!(status.new_directory(), Some(Path::new("/data/n2")));
    }
}
