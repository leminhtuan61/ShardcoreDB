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
//!
//! The members of the cluster change. What the node says of them (how
//! many there are, whether it is alone) follows the members that the
//! group of the first shard has applied, which the thread of that shard
//! reports ([`NodeStatus::set_members`]).
//!
//! Every thread also says what the members of its own shard's group are
//! and, where it leads, how far each of them has got
//! ([`NodeStatus::publish_members`]). `MEMBER LIST` and `INFO` are put
//! together from that on whichever thread is asked, and the thread of the
//! first shard goes by it when it is asked to change the members, and when
//! it waits for a change to have reached every shard of the node.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use shardcoredb_replication::founding::{Record, Says};
use shardcoredb_replication::group::{Began, Follower};
use shardcoredb_replication::members::{Member, MemberRole, MemberTable, Standing};
use shardcoredb_replication::node::NodeView;
use shardcoredb_replication::shard::Stats;

use super::Roster;
use super::names::Names;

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
        ("members_differed", stats.members_differed),
        ("short_answers", stats.short_answers),
        ("snapshots_held", stats.snapshots_held),
    ]
}

/// Number of figures in [`Stats`].
const COUNTERS: usize = 26;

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
    /// The number of changes the members of the shard's group have been
    /// through.
    pub members_epoch: u64,
    /// What the shard's member counted.
    pub stats: Stats,
}

/// What the thread of a shard knows of one member of its group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemberFigures {
    /// The id of the member.
    pub id: u64,
    /// The thread has a connection to it whose handshake was accepted; for
    /// this node itself, `true`.
    pub connected: bool,
    /// On the node that leads the shard: what the leader knows of the
    /// member.
    pub follower: Option<Follower>,
}

/// What the thread of a shard says of the members of its group; see
/// [`NodeStatus::publish_members`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShardMembers {
    /// The members as the shard has applied them.
    pub table: MemberTable,
    /// The [`members_version`] of the shard's member that `table` is of; 0
    /// before the thread has said anything.
    ///
    /// [`members_version`]: shardcoredb_replication::shard::Shard::members_version
    pub version: u64,
    /// The shard is led here, and its members are more than one change
    /// from those of the first shard.
    pub diverged: bool,
    /// The last question to the members ([`NodeStatus::ask_members`])
    /// that the thread has passed on to its group: what `figures` say of
    /// fresh answers is about answers after it.
    pub asked: u64,
    /// On the node that leads the shard: the index of the last entry of
    /// its log.
    pub last: Option<u64>,
    /// One for every member of `table`, in its order, as of the last tick.
    pub figures: Vec<MemberFigures>,
}

impl ShardMembers {
    /// What the thread knows of member `id`.
    pub fn of(&self, id: u64) -> Option<&MemberFigures> {
        self.figures.iter().find(|figures| figures.id == id)
    }

    /// As the leader: how many entries member `id` is behind the end of
    /// the log.
    pub fn behind(&self, id: u64) -> Option<u64> {
        let follower = self.of(id)?.follower?;
        Some(self.last?.saturating_sub(follower.matched))
    }
}

#[derive(Debug, Default)]
struct Slot {
    commit: AtomicU64,
    applied: AtomicU64,
    peers_connected: AtomicU32,
    frames_dropped: AtomicU64,
    sending: AtomicU32,
    loading: AtomicBool,
    members_epoch: AtomicU64,
    /// See [`NodeStatus::set_removed`].
    removed: AtomicBool,
    /// See [`NodeStatus::set_ready`].
    ready: AtomicBool,
    /// See [`NodeStatus::set_caught_up`].
    caught_up: AtomicBool,
    /// See [`NodeStatus::set_caught_up_recorded`].
    caught_up_recorded: AtomicBool,
    /// See [`NodeStatus::set_catching_up`].
    catching_up: AtomicU8,
    /// See [`NodeStatus::set_log`].
    log: AtomicU64,
    counters: [AtomicU64; COUNTERS],
    /// See [`NodeStatus::publish_members`]. Locked for a moment, by the
    /// thread of the shard at its ticks and by whoever answers `MEMBER`
    /// or `INFO`; no command on a key comes here.
    members: Mutex<ShardMembers>,
}

/// The state all threads of a replicated node share; see the
/// [module](self).
#[derive(Debug)]
pub struct NodeStatus {
    /// What the shards know of each other's leaders.
    pub view: NodeView,
    /// The id of this node.
    node: u64,
    /// The members of the cluster as the first shard has applied them:
    /// how many there are, how many of them vote, and how many changes
    /// they have been through.
    nodes: AtomicUsize,
    voters: AtomicUsize,
    members_epoch: AtomicU64,
    /// See [`NodeStatus::ask_members`].
    members_asked: AtomicU64,
    /// What the start knew of the members.
    roster: Roster,
    /// The addresses of the host names of the other nodes.
    names: Names,
    /// A handshake of another node was accepted on some thread since the
    /// server started.
    matched: AtomicBool,
    /// A shard of the node has committed an entry or been ready, in this
    /// run of the server.
    took_part: AtomicBool,
    slots: Box<[Slot]>,
    /// The memory limit of this node (`--max-memory`; 0 for none), and of
    /// every other node once a handshake of it was accepted.
    max_memory: u64,
    memory: Mutex<Vec<PeerMemory>>,
    /// The data directory, if this start has written its `node.meta`.
    new_directory: Option<PathBuf>,
    /// See [`NodeStatus::set_refused`].
    refused: AtomicBool,
    /// See [`NodeStatus::set_founding`]; how often it was set is beside it,
    /// so that a thread looks only when there is something new.
    founding: Mutex<FoundingStatus>,
    founding_version: AtomicU64,
    /// See [`NodeStatus::set_founding_waits`].
    founding_waits: Mutex<Vec<u64>>,
}

/// How far the node is with the founding of its cluster, for the threads
/// of all shards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoundingStatus {
    /// What the node tells the others, which is what its disk holds.
    pub says: Says,
    /// Once the cluster is founded: how the shards of this node begin in
    /// it. `None` on a founder, which is a member like any other.
    pub began: Option<Began>,
    /// The cluster was founded with the nodes that this one was started
    /// with; `false` if it does not know that
    /// ([`Founding::unsure`](shardcoredb_replication::founding::Founding::unsure)).
    pub named: bool,
}

/// What another node said its memory limit is.
#[derive(Debug)]
struct PeerMemory {
    node: u64,
    known: bool,
    limit: u64,
}

fn role_name(member: &Member) -> &'static str {
    match member.role {
        MemberRole::Voter => "voter",
        MemberRole::Learner => "learner",
    }
}

fn limit(max_memory: u64) -> String {
    match max_memory {
        0 => "--max-memory 0 (no limit)".to_owned(),
        bytes => format!("--max-memory {bytes}"),
    }
}

impl NodeStatus {
    /// The status of node `node`, one of `nodes` that all vote (none, for
    /// a node that joins a cluster and has not been told its members),
    /// with `shards` shards, none of which has said anything yet.
    pub fn new(node: u64, nodes: usize, shards: u32) -> Self {
        Self {
            view: NodeView::new(shards),
            node,
            nodes: AtomicUsize::new(nodes),
            voters: AtomicUsize::new(nodes),
            members_epoch: AtomicU64::new(0),
            members_asked: AtomicU64::new(0),
            roster: Roster::default(),
            names: Names::new(),
            matched: AtomicBool::new(false),
            took_part: AtomicBool::new(false),
            slots: (0..shards).map(|_| Slot::default()).collect(),
            max_memory: 0,
            memory: Mutex::default(),
            new_directory: None,
            refused: AtomicBool::new(false),
            founding: Mutex::new(FoundingStatus {
                says: Says::of(Record::unmarked()),
                began: None,
                named: true,
            }),
            founding_version: AtomicU64::new(1),
            founding_waits: Mutex::default(),
        }
    }

    /// With the memory limit of this node, and the ids of the other nodes,
    /// whose limits are learned from their handshakes; so is that of a
    /// node that becomes a member later.
    pub fn with_memory(mut self, max_memory: u64, others: &[u64]) -> Self {
        self.max_memory = max_memory;
        let unknown = |node: &u64| PeerMemory {
            node: *node,
            known: false,
            limit: 0,
        };
        self.memory = Mutex::new(others.iter().map(unknown).collect());
        self
    }

    /// With what the start knows of the members, and the members of today
    /// among it as those of the node until the first shard says otherwise.
    pub fn with_roster(mut self, roster: Roster) -> Self {
        self.set_members(&roster.known);
        let founding = roster.founding(self.node);
        self.set_founding_waits(founding.waits_for());
        self.founding = Mutex::new(FoundingStatus {
            says: founding.says(),
            began: roster.catching_up.as_ref().map(|shards| shards.began),
            named: true,
        });
        self.roster = roster;
        self
    }

    /// The thread of the first shard says what the founding of the cluster
    /// has come to, when `node.meta` has it. The thread of every shard
    /// takes it from here ([`founding`](Self::founding)).
    pub fn set_founding(&self, founding: FoundingStatus) {
        let mut now = self
            .founding
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        *now = founding;
        self.founding_version.fetch_add(1, Ordering::Release);
    }

    /// What [`set_founding`](Self::set_founding) said last, or else the
    /// start, if that is not what `seen` stands for, which is then brought
    /// up to date; 0 stands for nothing.
    pub fn founding(&self, seen: &mut u64) -> Option<FoundingStatus> {
        let version = self.founding_version.load(Ordering::Acquire);
        if *seen == version {
            return None;
        }
        *seen = version;
        let now = self
            .founding
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        Some(now.clone())
    }

    /// The nodes that the founding of the cluster waits for.
    pub fn set_founding_waits(&self, nodes: Vec<u64>) {
        let mut waits = self
            .founding_waits
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        *waits = nodes;
    }

    /// `true` once the node is of a cluster that is founded.
    pub fn founded(&self) -> bool {
        let now = self
            .founding
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        now.says.record.mark().is_some()
    }

    /// What the start knew of the members.
    pub fn roster(&self) -> &Roster {
        &self.roster
    }

    /// With the names the start has looked up already.
    pub fn with_names(mut self, names: Names) -> Self {
        self.names = names;
        self
    }

    /// The addresses of the host names of the other nodes, which a thread
    /// asks without waiting for the resolver.
    pub fn names(&self) -> &Names {
        &self.names
    }

    /// The members of the cluster are `members`: the group of the first
    /// shard has applied them. What a node that is no longer among them
    /// said about itself is forgotten.
    pub fn set_members(&self, members: &MemberTable) {
        self.nodes.store(members.members().len(), Ordering::Relaxed);
        self.voters.store(members.voters().len(), Ordering::Relaxed);
        self.members_epoch.store(members.epoch(), Ordering::Relaxed);
        let mut memory = self.memory.lock().unwrap_or_else(|held| held.into_inner());
        memory.retain(|peer| members.standing(peer.node) != Standing::Removed);
    }

    /// Lets the thread of `shard` say what the members of its group are:
    /// `say` is given what the thread said last, to bring up to date.
    ///
    /// The number of changes the shard has been through is said with it,
    /// and not only at the thread's next tick: a client that has been
    /// told that a change is made finds it in `INFO` as well.
    pub fn publish_members(&self, shard: u32, say: impl FnOnce(&mut ShardMembers)) {
        let mut members = self.shard_members(shard);
        say(&mut members);
        let slot = &self.slots[shard as usize];
        slot.members_epoch
            .store(members.table.epoch(), Ordering::Relaxed);
    }

    /// What the thread of `shard` last said of the members of its group.
    pub fn shard_members(&self, shard: u32) -> MutexGuard<'_, ShardMembers> {
        let members = &self.slots[shard as usize].members;
        members.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// Number of shards.
    pub fn shards(&self) -> u32 {
        self.slots.len() as u32
    }

    /// Asks every shard of the node to have its members answer now: a
    /// `MEMBER` command decides by who is there, and wants answers that
    /// are newer than itself. Returns the number of the question; the
    /// thread of a shard passes it on to its group at its next tick and
    /// says so ([`ShardMembers::asked`]).
    pub fn ask_members(&self) -> u64 {
        self.members_asked.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// The number of the last question of [`ask_members`](Self::ask_members);
    /// 0 if there was none.
    pub fn members_asked(&self) -> u64 {
        self.members_asked.load(Ordering::Relaxed)
    }

    /// Number of shards other than `but` whose thread has said that its
    /// group has exactly the members `table`.
    pub fn shards_with(&self, table: &MemberTable, but: u32) -> usize {
        let has = |shard: &u32| *shard != but && self.shard_members(*shard).table == *table;
        (0..self.shards()).filter(has).count()
    }

    /// The lines of `MEMBER LIST`: the members of the cluster as the first
    /// shard of this node has applied them, and for each of them what the
    /// shards of this node know of it.
    ///
    /// ```text
    /// epoch=5 highest_id=4 leader=2
    /// id=4 addr=127.0.0.1:7030 role=learner shards=2/2 connected=1 behind=0
    /// ```
    ///
    /// `shards` is in how many groups of this node the member has this
    /// role, `connected` whether every thread of this node has a
    /// connection to it, and `behind`, which only a node that leads every
    /// shard says, the most entries that it is behind the end of the
    /// leader's log in any shard.
    pub fn member_lines(&self) -> Vec<String> {
        let shards: Vec<ShardMembers> = (0..self.shards())
            .map(|shard| self.shard_members(shard).clone())
            .collect();
        let Some(first) = shards.first() else {
            return Vec::new();
        };
        let table = &first.table;
        let mut lines = vec![format!(
            "epoch={} highest_id={} leader={}",
            table.epoch(),
            table.highest_id(),
            self.leader()
        )];
        let leads = shards.iter().all(|shard| shard.last.is_some());
        for member in table.members() {
            let same = |shard: &&ShardMembers| shard.table.get(member.id) == Some(member);
            let connected =
                |shard: &ShardMembers| shard.of(member.id).is_some_and(|figures| figures.connected);
            let mut line = format!(
                "id={} addr={} role={} shards={}/{} connected={}",
                member.id,
                member.address,
                role_name(member),
                shards.iter().filter(same).count(),
                shards.len(),
                u8::from(shards.iter().all(connected)),
            );
            let behind = shards.iter().map(|shard| shard.behind(member.id)).max();
            if let (true, Some(Some(behind))) = (leads, behind) {
                let _ = write!(line, " behind={behind}");
            }
            lines.push(line);
        }
        lines
    }

    /// The number of changes the members of the cluster have been through,
    /// as far as the first shard of this node has applied them.
    pub fn members_epoch(&self) -> u64 {
        self.members_epoch.load(Ordering::Relaxed)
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
        let mut memory = self.memory.lock().unwrap_or_else(|held| held.into_inner());
        let said = PeerMemory {
            node,
            known: true,
            limit: theirs,
        };
        let (known, before) = match memory.iter_mut().find(|peer| peer.node == node) {
            Some(peer) => {
                let was = std::mem::replace(peer, said);
                (was.known, was.limit)
            }
            None => {
                memory.push(said);
                memory.sort_by_key(|peer| peer.node);
                (false, 0)
            }
        };
        drop(memory);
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

    /// This node is the only one of its cluster. Not so a node that
    /// joins a cluster and has not been told its members.
    pub fn alone(&self) -> bool {
        self.nodes.load(Ordering::Relaxed) == 1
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
        if figures.commit > 0 {
            self.took_part.store(true, Ordering::Relaxed);
        }
        let slot = &self.slots[shard as usize];
        slot.commit.store(figures.commit, Ordering::Relaxed);
        slot.applied.store(figures.applied, Ordering::Relaxed);
        slot.peers_connected
            .store(figures.peers_connected, Ordering::Relaxed);
        slot.frames_dropped
            .store(figures.frames_dropped, Ordering::Relaxed);
        slot.sending.store(figures.sending, Ordering::Relaxed);
        slot.loading.store(figures.loading, Ordering::Relaxed);
        slot.members_epoch
            .store(figures.members_epoch, Ordering::Relaxed);
        for (counter, (_, value)) in slot.counters.iter().zip(counted(&figures.stats)) {
            counter.store(value, Ordering::Relaxed);
        }
    }

    /// The group of `shard` has removed this node, and the shard has had
    /// the time to hand over what it led.
    pub fn set_removed(&self, shard: u32) {
        self.slots[shard as usize]
            .removed
            .store(true, Ordering::Relaxed);
    }

    /// `true` once the group of every shard has removed this node
    /// ([`set_removed`](Self::set_removed)). Until then the node is a
    /// member of the groups that have not, with a vote they may need, and
    /// goes on.
    pub fn removed_everywhere(&self) -> bool {
        self.slots
            .iter()
            .all(|slot| slot.removed.load(Ordering::Relaxed))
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

    /// `shard`, which had not caught up since the node started on an
    /// empty data directory ([`Roster::began`]), has. The thread of the
    /// first shard has `node.meta` say so.
    pub fn set_caught_up(&self, shard: u32) {
        self.slots[shard as usize]
            .caught_up
            .store(true, Ordering::Relaxed);
    }

    /// `true` once [`set_caught_up`](Self::set_caught_up) was called for
    /// `shard` in this run of the server.
    pub fn caught_up(&self, shard: u32) -> bool {
        self.slots
            .get(shard as usize)
            .is_some_and(|slot| slot.caught_up.load(Ordering::Relaxed))
    }

    /// `node.meta` no longer names `shard` among those that have not
    /// caught up, and is on the disk. Said by the thread of the first
    /// shard; the thread of `shard` then lets it vote.
    pub fn set_caught_up_recorded(&self, shard: u32) {
        self.slots[shard as usize]
            .caught_up_recorded
            .store(true, Ordering::Relaxed);
    }

    /// `true` once
    /// [`set_caught_up_recorded`](Self::set_caught_up_recorded) was called
    /// for `shard` in this run of the server.
    pub fn caught_up_recorded(&self, shard: u32) -> bool {
        self.slots
            .get(shard as usize)
            .is_some_and(|slot| slot.caught_up_recorded.load(Ordering::Relaxed))
    }

    /// The log of `shard` has been through this many files that are synced
    /// with records in them. Said by the thread of the shard; the thread of
    /// the first one writes it down.
    pub fn set_log(&self, shard: u32, files: u64) {
        self.slots[shard as usize]
            .log
            .store(files, Ordering::Relaxed);
    }

    /// What [`set_log`](Self::set_log) was last told for `shard`.
    pub fn log(&self, shard: u32) -> u64 {
        let slot = self.slots.get(shard as usize);
        slot.map_or(0, |slot| slot.log.load(Ordering::Relaxed))
    }

    /// Says whether `shard` has not caught up since the node was empty, and
    /// how that came about (`"back"`, as a member that has lost what it
    /// held, or `"join"`): it gives no vote until it has. `None` once
    /// `node.meta` says that it has. The thread of the shard says so.
    pub fn set_catching_up(&self, shard: u32, began: Option<&str>) {
        let mark = match began {
            None => 0,
            Some("back") => 1,
            Some(_) => 2,
        };
        self.slots[shard as usize]
            .catching_up
            .store(mark, Ordering::Relaxed);
    }

    /// Number of shards that have not caught up; see
    /// [`set_catching_up`](Self::set_catching_up).
    pub fn shards_catching_up(&self) -> usize {
        let marked = |slot: &&Slot| slot.catching_up.load(Ordering::Relaxed) != 0;
        self.slots.iter().filter(marked).count()
    }

    /// Says whether `shard` is ready: it knows a leader, its store holds
    /// the effect of the log up to the entry that was known to be
    /// committed when it first knew one after the start of the server,
    /// and it is not waiting for a snapshot of another node. On the node
    /// that leads the shard, also that it serves it. The thread of the
    /// shard says so whenever it changes, not only at its ticks.
    pub fn set_ready(&self, shard: u32, ready: bool) {
        if ready {
            self.took_part.store(true, Ordering::Relaxed);
        }
        self.slots[shard as usize]
            .ready
            .store(ready, Ordering::Relaxed);
    }

    /// `true` once a shard of the node has committed an entry or been
    /// ready, in this run of the server: the node holds something of its
    /// cluster, or has served it. What such a node wrote to its data
    /// directory is never removed, and it does not stop because another
    /// node is set up differently.
    pub fn took_part(&self) -> bool {
        self.took_part.load(Ordering::Relaxed)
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
        let waits = self
            .founding_waits
            .lock()
            .unwrap_or_else(|held| held.into_inner());
        let waits: Vec<String> = waits.iter().map(u64::to_string).collect();
        let _ = write!(
            out,
            "# Replication\r\n\
             role:{}\r\n\
             node_id:{}\r\n\
             leader_node_id:{}\r\n\
             cluster_nodes:{}\r\n\
             cluster_voters:{}\r\n\
             cluster_learners:{}\r\n\
             members_epoch:{}\r\n\
             members_diverged:{}\r\n\
             shards_led:{}\r\n\
             shards_served:{}\r\n\
             shards_ready:{}\r\n\
             ready:{}\r\n\
             shards_catching_up:{}\r\n\
             founded:{}\r\n\
             founding_waits_for:{}\r\n",
            if report.leads { "master" } else { "slave" },
            self.node,
            report.leader,
            self.voters.load(Ordering::Relaxed),
            self.voters.load(Ordering::Relaxed),
            (self.nodes.load(Ordering::Relaxed))
                .saturating_sub(self.voters.load(Ordering::Relaxed)),
            self.members_epoch(),
            (0..self.shards())
                .filter(|shard| self.shard_members(*shard).diverged)
                .count(),
            report.shards_led,
            report.shards_served,
            self.shards_ready(),
            u8::from(self.ready()),
            self.shards_catching_up(),
            u8::from(self.founded()),
            waits.join(","),
        );
        let mut sums = [0u64; COUNTERS];
        let mut dropped = 0;
        for (shard, slot) in self.slots.iter().enumerate() {
            let state = self.view.shard(shard as u32);
            let _ = write!(
                out,
                "shard_{shard}:role={},serving={},leader={},term={},commit={},applied={},\
                 peers_connected={},ready={},sending={},loading={},catching_up={},\
                 members_epoch={}\r\n",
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
                ["0", "back", "join"][usize::from(slot.catching_up.load(Ordering::Relaxed))],
                slot.members_epoch.load(Ordering::Relaxed),
            );
            dropped += slot.frames_dropped.load(Ordering::Relaxed);
            for (sum, counter) in sums.iter_mut().zip(&slot.counters) {
                *sum += counter.load(Ordering::Relaxed);
            }
        }
        // A line per member, with what `MEMBER LIST` says of it.
        for line in self.member_lines().iter().skip(1) {
            let (id, rest) = line.split_once(' ').unwrap_or((line, ""));
            let id = id.strip_prefix("id=").unwrap_or(id);
            let _ = write!(out, "member_{id}:{}\r\n", rest.replace(' ', ","));
        }
        let _ = write!(out, "peer_frames_dropped:{dropped}\r\n");
        for ((name, _), sum) in counted(&Stats::default()).into_iter().zip(sums) {
            let _ = write!(out, "raft_{name}:{sum}\r\n");
        }
        // The limit of this node, of every node that has said its own, and
        // how many of those differ from this node's.
        let _ = write!(out, "max_memory:{}\r\n", self.max_memory);
        let mut differ = 0;
        let memory = self.memory.lock().unwrap_or_else(|held| held.into_inner());
        for peer in memory.iter().filter(|peer| peer.known) {
            differ += u32::from(peer.limit != self.max_memory);
            let _ = write!(out, "node_{}_max_memory:{}\r\n", peer.node, peer.limit);
        }
        drop(memory);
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
            members_differed: _,
            short_answers: _,
            snapshots_held: _,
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
            members_epoch: 0,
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
        status.set_catching_up(1, Some("join"));
        assert!(!status.ready());

        let mut text = String::new();
        status.info_section(&mut text);
        let lines: Vec<&str> = text.split("\r\n").collect();
        assert_eq!(
            &lines[..18],
            [
                "# Replication",
                "role:master",
                "node_id:2",
                "leader_node_id:2",
                "cluster_nodes:3",
                "cluster_voters:3",
                "cluster_learners:0",
                "members_epoch:0",
                "members_diverged:0",
                "shards_led:1",
                "shards_served:1",
                "shards_ready:1",
                "ready:0",
                "shards_catching_up:1",
                "founded:1",
                "founding_waits_for:",
                "shard_0:role=leader,serving=1,leader=2,term=7,commit=40,applied=39,\
                 peers_connected=2,ready=0,sending=1,loading=0,catching_up=0,\
                 members_epoch=0",
                "shard_1:role=follower,serving=0,leader=3,term=5,commit=11,applied=11,\
                 peers_connected=1,ready=1,sending=1,loading=0,catching_up=join,\
                 members_epoch=0",
            ]
        );
        status.set_ready(0, true);
        assert!(status.ready());
        assert!(lines.contains(&"peer_frames_dropped:2"));
        assert!(lines.contains(&"raft_holds:6"));
        assert!(lines.contains(&"raft_writes_shed:8"));
        assert!(lines.contains(&"raft_frames_refused:0"));
        assert_eq!(lines.len(), 18 + 1 + COUNTERS + 2 + 1);
        assert_eq!(
            &lines[lines.len() - 3..],
            ["max_memory:0", "max_memory_mismatches:0", ""]
        );
        assert!(status.leads() && status.leader() == 2 && status.matched());
    }

    #[test]
    fn what_the_node_says_of_its_cluster_follows_the_members() {
        use shardcoredb_replication::members::{MemberChange, MemberTable};

        let lines = |status: &NodeStatus| {
            let mut text = String::new();
            status.info_section(&mut text);
            let lines: Vec<String> = text.split("\r\n").map(str::to_owned).collect();
            lines
        };
        let has = |status: &NodeStatus, line: &str| lines(status).iter().any(|l| l == line);
        let status = NodeStatus::new(1, 3, 2).with_memory(0, &[2, 3]);
        assert!(!status.alone());
        status.memory_of(3, 5);
        assert!(has(&status, "node_3_max_memory:5"));

        // A learner is a node of the cluster and not one that votes.
        let table = MemberTable::from_ids(&[1, 2, 3], &[]);
        let add = MemberChange::Add {
            id: 4,
            address: "10.0.0.4:7000".to_owned(),
        };
        let table = table.change(&add).unwrap();
        status.set_members(&table);
        status.memory_of(4, 6);
        for line in [
            "cluster_nodes:3",
            "cluster_voters:3",
            "cluster_learners:1",
            "members_epoch:1",
        ] {
            assert!(has(&status, line), "{line}: {:?}", lines(&status));
        }
        assert!(has(&status, "node_4_max_memory:6"));
        assert_eq!(status.members_epoch(), 1);

        // The node is removed when every shard says so, not before.
        assert!(!status.removed_everywhere());
        status.set_removed(1);
        status.set_removed(1);
        assert!(!status.removed_everywhere());
        status.set_removed(0);
        assert!(status.removed_everywhere());

        // A node that was removed is forgotten.
        let table = table.change(&MemberChange::Remove { id: 3 }).unwrap();
        let table = table.change(&MemberChange::Promote { id: 4 }).unwrap();
        status.set_members(&table);
        for line in ["cluster_nodes:3", "cluster_learners:0", "members_epoch:3"] {
            assert!(has(&status, line), "{line}: {:?}", lines(&status));
        }
        assert!(!has(&status, "node_3_max_memory:5"));
        assert!(has(&status, "node_4_max_memory:6"));

        // Down to one node, and a node that joins and knows no members.
        let table = table.change(&MemberChange::Remove { id: 2 }).unwrap();
        status.set_members(&table.change(&MemberChange::Remove { id: 4 }).unwrap());
        assert!(status.alone());
        let joining = NodeStatus::new(5, 0, 2);
        assert!(!joining.alone());
        assert!(has(&joining, "cluster_nodes:0"));
    }

    #[test]
    fn the_members_are_listed_with_what_the_shards_of_the_node_know_of_them() {
        use shardcoredb_replication::group::Follower;
        use shardcoredb_replication::members::{MemberChange, MemberTable};

        let status = NodeStatus::new(1, 3, 2);
        // Before a thread has said anything there are no members.
        assert_eq!(status.member_lines(), ["epoch=0 highest_id=0 leader=0"]);

        let began = MemberTable::from_ids(&[1, 2, 3], &[]);
        let add = MemberChange::Add {
            id: 4,
            address: "10.0.0.4:7000".to_owned(),
        };
        let added = began.change(&add).unwrap();
        let figures = |table: &MemberTable, last: Option<u64>, down: u64| {
            let of = |member: &shardcoredb_replication::members::Member| MemberFigures {
                id: member.id,
                connected: member.id != down,
                follower: last.map(|last| Follower {
                    matched: if member.id == 4 { last - 7 } else { last },
                    replicating: true,
                    answers: true,
                    fresh: false,
                }),
            };
            table.members().iter().map(of).collect::<Vec<_>>()
        };
        // The first shard has the change, the other does not; the node
        // leads neither, and one thread has no connection to node 3.
        status.publish_members(0, |members| {
            members.figures = figures(&added, None, 0);
            members.table = added.clone();
        });
        status.publish_members(1, |members| {
            members.figures = figures(&began, None, 3);
            members.table = began.clone();
        });
        assert_eq!(
            status.member_lines(),
            [
                "epoch=1 highest_id=4 leader=0",
                "id=1 addr= role=voter shards=2/2 connected=1",
                "id=2 addr= role=voter shards=2/2 connected=1",
                "id=3 addr= role=voter shards=2/2 connected=0",
                "id=4 addr=10.0.0.4:7000 role=learner shards=1/2 connected=0",
            ]
        );
        assert_eq!(status.shards_with(&added, 0), 0);

        // It leads the first shard only: still nothing on how far behind.
        status.publish_members(0, |members| {
            members.last = Some(100);
            members.figures = figures(&added, Some(100), 0);
        });
        assert!(!status.member_lines()[4].contains("behind"));

        // It leads both, and the other shard has followed: the most that
        // the member is behind in any shard.
        status.publish_members(1, |members| {
            members.last = Some(40);
            members.figures = figures(&added, Some(40), 0);
            members.table = added.clone();
        });
        assert_eq!(status.shards_with(&added, 0), 1);
        let lines = status.member_lines();
        assert_eq!(
            lines[3],
            "id=3 addr= role=voter shards=2/2 connected=1 behind=0"
        );
        assert_eq!(
            lines[4],
            "id=4 addr=10.0.0.4:7000 role=learner shards=2/2 connected=1 behind=7"
        );
        let mut info = String::new();
        status.info_section(&mut info);
        let line =
            "\r\nmember_4:addr=10.0.0.4:7000,role=learner,shards=2/2,connected=1,behind=7\r\n";
        assert!(info.contains(line), "{info}");
        assert!(info.contains("\r\nmembers_diverged:0\r\n"), "{info}");
        status.publish_members(1, |members| members.diverged = true);
        let mut info = String::new();
        status.info_section(&mut info);
        assert!(info.contains("\r\nmembers_diverged:1\r\n"), "{info}");
    }

    #[test]
    fn a_node_with_another_memory_limit_is_named_once_and_shown() {
        let status = NodeStatus::new(2, 3, 1).with_memory(64 << 20, &[1, 3]);
        // The same limit.
        assert_eq!(status.memory_of(1, 64 << 20), None);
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
