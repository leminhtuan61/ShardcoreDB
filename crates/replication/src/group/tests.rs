//! Groups of members in one process: a queue for the network, a byte vector
//! per member for its disk.

use std::collections::{BTreeMap, VecDeque};

use raft::eraftpb::MessageType;

use super::*;
use crate::log::KIND_CONF;
use crate::wal::{Identity, LogState, Replay, SegmentHeader, SnapshotMark, Stop};

mod members;
mod under_way;

/// One member, its disk, and the shard it applies entries to.
pub(crate) struct Node {
    pub(crate) id: u64,
    /// What the member's data directory says of a start on an empty one
    /// that it has not caught up from: what a restart is given.
    pub(crate) began: Option<Began>,
    /// The member has caught up, and that is not recorded yet.
    pub(crate) caught_up: bool,
    /// The record that the member has caught up is written only when the
    /// test says so ([`Cluster::record`]), as by an owner whose disk is
    /// slow.
    pub(crate) record_later: bool,
    /// `None` while the member is down.
    pub(crate) group: Option<Group>,
    /// The write-ahead log, one segment: everything written, synced or not.
    pub(crate) segment: Vec<u8>,
    pub(crate) wal: RecordWriter,
    /// How much of `segment` is on disk.
    pub(crate) synced: usize,
    /// Sync after every ready, as a disk without latency would.
    pub(crate) auto_sync: bool,
    /// The last ready whose records are not on disk yet.
    pub(crate) unsynced: Option<u64>,
    /// The shard: the entries applied since the member started.
    pub(crate) applied: Vec<Committed>,
    pub(crate) reads: Vec<Read>,
    /// Contexts of the read requests that were reported lost.
    pub(crate) reads_lost: Vec<u64>,
    /// Role and leader as last reported by a ready.
    pub(crate) role: (Role, u64),
    pub(crate) seed: u64,
    /// The members the group began with, as this member was told: none for
    /// a member that joins.
    pub(crate) initial: Members,
    /// The snapshot the shard was last made into or loaded from: where it
    /// ends, and the members as of its end. A restart begins there.
    pub(crate) snapshot: Option<(SnapshotMark, Members)>,
    /// Index of the entry before the first of `applied`.
    pub(crate) base: u64,
    /// The changes of the members applied since the member started: the
    /// index of the entry and what it did.
    pub(crate) changes: Vec<(u64, Result<ConfApplied, ConfIgnored>)>,
    /// The commit index up to which the log was searched for changes of
    /// the members since the member started.
    pub(crate) searched: u64,
}

impl Node {
    pub(crate) fn identity(id: u64) -> Identity {
        Identity {
            cluster: 9,
            node: id,
            shard: 0,
            shards: 1,
        }
    }

    pub(crate) fn group(&mut self) -> &mut Group {
        self.group.as_mut().expect("the member is up")
    }

    pub(crate) fn is_leader(&self) -> bool {
        self.group
            .as_ref()
            .is_some_and(|g| g.role() == Role::Leader)
    }

    /// Indices and payloads of the entries applied that carry a payload.
    pub(crate) fn payloads(&self) -> Vec<(u64, Vec<u8>)> {
        self.applied
            .iter()
            .filter(|entry| !entry.data.is_empty())
            .map(|entry| (entry.index, entry.data.to_vec()))
            .collect()
    }

    pub(crate) fn last_applied(&self) -> u64 {
        self.applied.last().map_or(self.base, |entry| entry.index)
    }

    /// A member that has never run, with an empty disk.
    fn new(id: u64, seed: Option<u64>, initial: Members) -> Self {
        let mut segment = Vec::new();
        let header = SegmentHeader {
            identity: Node::identity(id),
            sequence: 0,
            first_index: 1,
        };
        let wal = RecordWriter::new(header.encode(&mut segment));
        let synced = segment.len();
        Self {
            id,
            began: None,
            caught_up: false,
            record_later: false,
            group: None,
            segment,
            wal,
            synced,
            auto_sync: true,
            unsynced: None,
            applied: Vec::new(),
            reads: Vec::new(),
            reads_lost: Vec::new(),
            role: (Role::Follower, 0),
            seed: seed.map_or(0, |seed| seed.wrapping_mul(1000).wrapping_add(id)),
            initial,
            snapshot: None,
            base: 0,
            changes: Vec::new(),
            searched: 0,
        }
    }
}

pub(crate) struct Cluster {
    pub(crate) voters: Vec<u64>,
    pub(crate) nodes: Vec<Node>,
    /// Messages sent and not yet delivered, in the order they were sent.
    pub(crate) network: VecDeque<Message>,
    /// Members whose messages, in both directions, are lost.
    pub(crate) cut: Vec<u64>,
    /// While set, messages stay in `network`.
    pub(crate) hold: bool,
    /// Every message delivered, for comparing two runs.
    pub(crate) trace: Vec<String>,
    /// Every entry any member ever applied. Two members, or one member
    /// before and after a restart, must never apply different entries at
    /// one index.
    pub(crate) ledger: BTreeMap<u64, (u64, Vec<u8>)>,
    /// The leader of every term in which a member was seen to lead.
    pub(crate) leaders: BTreeMap<u64, u64>,
    /// For a test that makes two leaders of one term.
    rivals: bool,
    /// Election timeout of the members, in ticks.
    pub(crate) election_ticks: usize,
    /// Pairs of members between which messages are lost, in addition to
    /// `cut`.
    pub(crate) cut_links: Vec<(u64, u64)>,
    /// The read requests that were taken and not answered yet, by member
    /// and context, each with the highest index any member had applied
    /// when the request was made: the answer must not be below it.
    pub(crate) reading: BTreeMap<(u64, u64), u64>,
    pub(crate) read_contexts: u64,
    /// What the members were given their election timeouts from.
    pub(crate) seed: Option<u64>,
    /// What every change of the members that any member ever applied did,
    /// by the index of its entry. Two members must never find different
    /// members behind one entry.
    pub(crate) tables: BTreeMap<u64, Result<ConfApplied, ConfIgnored>>,
    /// Indices of the changes of the members that some member knew to be
    /// committed.
    pub(crate) changes_committed: std::collections::BTreeSet<u64>,
    /// The test hands messages over in another order than they were sent
    /// in. An answer that comes behind a later one can then look like one
    /// of a member that has lost entries, and is dropped like it.
    pub(crate) reorders: bool,
    /// Whether what a member's disk holds is looked at whenever it has
    /// been synced; see [`Cluster::check_disk`].
    pub(crate) disk_checked: bool,
    /// Readies taken in [`Cluster::pump`] so far.
    pub(crate) steps: u64,
    /// A member to stop and start again when `steps` gets to a number.
    pub(crate) restart_at: Option<(u64, u64)>,
}

impl Cluster {
    /// `members` members with the ids 1, 2, ..., none of them started
    /// before. Their election timeouts follow from `seed`.
    pub(crate) fn new(members: u64, seed: u64) -> Self {
        Self::with_seeds(members, Some(seed))
    }

    pub(crate) fn with_seeds(members: u64, seed: Option<u64>) -> Self {
        Self::build(members, seed, GroupConfig::new(1).election_ticks)
    }

    /// As `with_seeds`, with an election timeout of `election_ticks`.
    pub(crate) fn build(members: u64, seed: Option<u64>, election_ticks: usize) -> Self {
        let voters: Vec<u64> = (1..=members).collect();
        let mut cluster = Self {
            voters: voters.clone(),
            nodes: Vec::new(),
            network: VecDeque::new(),
            cut: Vec::new(),
            hold: false,
            trace: Vec::new(),
            ledger: BTreeMap::new(),
            leaders: BTreeMap::new(),
            rivals: false,
            election_ticks,
            cut_links: Vec::new(),
            reading: BTreeMap::new(),
            read_contexts: 0,
            seed,
            tables: BTreeMap::new(),
            changes_committed: std::collections::BTreeSet::new(),
            reorders: false,
            disk_checked: false,
            steps: 0,
            restart_at: None,
        };
        for id in voters {
            let mut node = Node::new(id, seed, Members::new(&cluster.voters, &[]));
            let mut config = GroupConfig::new(id);
            config.election_ticks = election_ticks;
            config.election_seed = seed.map(|_| node.seed);
            let log = ShardLog::new(&cluster.voters);
            node.group = Some(Group::new(&config, log, &silent()).unwrap());
            cluster.nodes.push(node);
        }
        cluster
    }

    /// Starts one more member, with the next id and an empty disk, that
    /// has not been told who the members are. It is not a member until a
    /// leader adds it. Returns its id.
    pub(crate) fn join(&mut self) -> u64 {
        let id = self.nodes.len() as u64 + 1;
        let mut node = Node::new(id, self.seed, Members::default());
        let mut config = GroupConfig::new(id);
        config.election_ticks = self.election_ticks;
        config.election_seed = self.seed.map(|_| node.seed);
        let log = ShardLog::with_members(Members::default());
        node.group = Some(Group::new(&config, log, &silent()).unwrap());
        self.nodes.push(node);
        id
    }

    /// Member `id` loses its disk and is started on an empty one under
    /// its id, as `began` says.
    pub(crate) fn lose_disk(&mut self, id: u64, began: Began) {
        let initial = match began {
            Began::Back => Members::new(&self.voters, &[]),
            Began::Join => Members::default(),
        };
        let mut node = Node::new(id, self.seed, initial.clone());
        // Another machine's timeouts.
        node.seed = node.seed.wrapping_add(0x77_0000);
        node.began = Some(began);
        let mut config = GroupConfig::new(id);
        config.election_ticks = self.election_ticks;
        config.election_seed = self.seed.map(|_| node.seed);
        config.began = Some(began);
        let log = ShardLog::with_members(initial);
        node.group = Some(Group::new(&config, log, &silent()).unwrap());
        self.reading.retain(|(member, _), _| *member != id);
        self.nodes[(id - 1) as usize] = node;
    }

    pub(crate) fn node(&mut self, id: u64) -> &mut Node {
        &mut self.nodes[(id - 1) as usize]
    }

    pub(crate) fn group(&mut self, id: u64) -> &mut Group {
        self.node(id).group()
    }

    /// Takes the readies of member `id` until it has none: queues its
    /// messages, applies its committed entries, leaves its records in its
    /// segment. Returns whether there was a ready.
    pub(crate) fn process(&mut self, id: u64) -> bool {
        let mut any = false;
        loop {
            let node = &mut self.nodes[(id - 1) as usize];
            let Some(group) = node.group.as_mut() else {
                return any;
            };
            let Some(ready) = group.ready(&mut node.wal, &mut node.segment) else {
                return any;
            };
            any = true;
            // Its messages wait for a sync that somebody has to ask for.
            assert!(!ready.sync_state || ready.must_sync, "member {id}");
            self.network.extend(ready.messages);
            if let Some(mark) = ready.snapshot {
                // The shard holds the snapshot's contents since the message
                // was taken.
                node.applied.clear();
                node.changes.clear();
                node.base = mark.index;
                node.snapshot = Some((mark, group.log().base_members().clone()));
                group.applied(mark.index);
            }
            for entry in ready.committed {
                let last = node.applied.last().map_or(node.base, |entry| entry.index);
                assert_eq!(entry.index, last + 1, "applied in order");
                let known = self
                    .ledger
                    .entry(entry.index)
                    .or_insert_with(|| (entry.term, entry.data.to_vec()));
                assert_eq!(
                    *known,
                    (entry.term, entry.data.to_vec()),
                    "member {id} applies another entry {} than was applied before",
                    entry.index
                );
                if ready.conf_changes.contains(&entry.index) {
                    let outcome = group.apply_conf_change(entry.index);
                    let known = self.tables.entry(entry.index);
                    let known = known.or_insert_with(|| outcome.clone());
                    assert_eq!(
                        *known, outcome,
                        "member {id} finds other members behind entry {} than were found before",
                        entry.index
                    );
                    node.changes.push((entry.index, outcome));
                }
                group.applied(entry.index);
                node.applied.push(entry);
            }
            // What argument the safety of a change rests on: a member asks
            // to be elected with the members it has applied, and it has
            // applied every change in its log but the last.
            let commit = group.commit_index();
            for index in node.searched + 1..=commit {
                if group.log().is_conf(index) {
                    self.changes_committed.insert(index);
                }
            }
            node.searched = node.searched.max(commit);
            if let Some((Role::PreCandidate | Role::Candidate, _)) = ready.role {
                let log = group.log();
                let waiting = (group.applied_index() + 1..=log.last_index())
                    .filter(|index| log.is_conf(*index))
                    .count();
                assert!(
                    waiting <= 1,
                    "member {id} asks to be elected {waiting} changes of the members behind its log"
                );
                assert!(
                    group.votes(),
                    "member {id} asks to be elected and does not vote"
                );
            }
            for read in &ready.reads {
                let floor = self.reading.remove(&(id, read.context));
                let floor = floor.expect("an answer to a read that is open");
                assert!(
                    read.index >= floor,
                    "member {id} may read at {} what was applied up to {floor} before",
                    read.index
                );
            }
            for context in &ready.reads_lost {
                let open = self.reading.remove(&(id, *context));
                assert!(open.is_some(), "a read is lost that is not open");
            }
            node.reads.extend(ready.reads);
            node.reads_lost.extend(ready.reads_lost);
            if let Some(role) = ready.role {
                node.role = role;
            }
            if group.role() == Role::Leader {
                let leader = self.leaders.entry(group.term()).or_insert(id);
                let alone = *leader == id || self.rivals;
                assert!(alone, "two leaders in term {}", group.term());
            }
            node.unsynced = Some(ready.number);
            // A ready that left nothing to write is persisted as soon as
            // everything before it is.
            if node.auto_sync || node.synced == node.segment.len() {
                self.sync(id);
            }
        }
    }

    /// The disk of member `id` has everything written so far.
    pub(crate) fn sync(&mut self, id: u64) {
        let node = self.node(id);
        node.synced = node.segment.len();
        if self.disk_checked {
            self.check_disk(id);
        }
        let node = self.node(id);
        if let Some(number) = node.unsynced.take() {
            let messages = node.group().persisted(number);
            self.network.extend(messages);
        }
        let node = self.node(id);
        node.caught_up |= node.group().take_caught_up();
        if node.caught_up && !node.record_later {
            self.record(id);
        }
    }

    /// The owner of member `id` records that it has caught up, and tells
    /// it so.
    pub(crate) fn record(&mut self, id: u64) {
        let node = self.node(id);
        assert!(std::mem::take(&mut node.caught_up), "nothing to record");
        node.began = None;
        node.group().recorded();
    }

    /// What is on the disk of member `id` must do without what is not:
    /// of the changes of the members it holds, all but the last are known
    /// to be committed by the hard state that is on the disk with them.
    /// The commit index a member learns with the entries of a message is
    /// written with them, in the records of one ready, and so is synced no
    /// later than they are.
    pub(crate) fn check_disk(&mut self, id: u64) {
        let node = self.node(id);
        let mut replay = Replay::new(Node::identity(id));
        replay.segment(&node.segment[..node.synced]).unwrap();
        let state = replay.into_state();
        let commit = state.hard_state().map_or(0, |hard_state| hard_state.commit);
        let mut changes: Vec<u64> = state
            .entries()
            .filter(|(_, entry)| entry.kind == KIND_CONF)
            .map(|(index, _)| index)
            .collect();
        let last = changes.pop();
        if let Some(earlier) = changes.pop() {
            assert!(
                commit >= earlier,
                "the disk of member {id} holds the changes of the members at {earlier} and \
                 {last:?}, and commit index {commit}"
            );
        }
    }

    pub(crate) fn lost(&self, message: &Message) -> bool {
        let (from, to) = (message.from, message.to);
        self.cut.contains(&from)
            || self.cut.contains(&to)
            || self.cut_links.contains(&(from, to))
            || self.cut_links.contains(&(to, from))
            || self
                .nodes
                .get((message.to - 1) as usize)
                .is_none_or(|node| node.group.is_none())
    }

    pub(crate) fn deliver(&mut self, message: Message) {
        let (from, to) = (message.from, message.to);
        let snapshot = message.get_msg_type() == MessageType::MsgSnapshot;
        if self.lost(&message) {
            if snapshot {
                self.report_snapshot(from, to, false);
            }
            return;
        }
        self.trace.push(format!("{message:?}"));
        if snapshot {
            // The contents of a shard are the entries applied, which every
            // member has in the ledger: there is nothing to move.
            self.group(to).step_snapshot(message).unwrap();
            self.report_snapshot(from, to, true);
        } else {
            match self.group(to).step(message) {
                // An answer of a node that the receiver has removed.
                Err(StepError::Refused(raft::Error::StepPeerNotFound))
                    if !self.group(to).members().contains(from) => {}
                Err(StepError::Short(_)) if self.reorders => {}
                result => result.unwrap(),
            }
        }
    }

    /// Tells `from`, if it is up, whether its snapshot got to `to`.
    fn report_snapshot(&mut self, from: u64, to: u64, arrived: bool) {
        if let Some(group) = self.node(from).group.as_mut() {
            group.report_snapshot(to, arrived);
        }
    }

    /// Member `id` keeps a snapshot of its shard as it is, and from then
    /// on holds only the entries behind it.
    pub(crate) fn checkpoint(&mut self, id: u64) -> SnapshotMark {
        let node = self.node(id);
        let group = node.group.as_mut().expect("the member is up");
        let index = group.applied_index();
        let mark = SnapshotMark {
            index,
            term: group
                .log()
                .term(index)
                .expect("the term of an applied entry"),
        };
        group.snapshot_made(&mut node.wal, &mut node.segment, mark);
        node.snapshot = Some((mark, group.log().snapshot_members().clone()));
        group.compact(index);
        mark
    }

    /// Delivers the queued messages that `wanted` picks; the others stay.
    pub(crate) fn deliver_where(&mut self, wanted: impl Fn(&Message) -> bool) {
        let queued = std::mem::take(&mut self.network);
        for message in queued {
            if wanted(&message) {
                self.deliver(message);
            } else {
                self.network.push_back(message);
            }
        }
    }

    /// Lets the members work and their messages arrive until nothing moves.
    pub(crate) fn pump(&mut self) {
        loop {
            let mut moved = false;
            for id in 1..=self.nodes.len() as u64 {
                let stepped = self.process(id);
                moved |= stepped;
                self.steps += u64::from(stepped);
                if stepped && self.restart_at.is_some_and(|(at, _)| at == self.steps) {
                    let (_, victim) = self.restart_at.take().unwrap();
                    let node = self.nodes.get((victim - 1) as usize);
                    if node.is_some_and(|node| node.group.is_some()) {
                        self.crash(victim, 0);
                        self.restart(victim);
                    }
                }
            }
            if !self.hold {
                while let Some(message) = self.network.pop_front() {
                    moved = true;
                    self.deliver(message);
                }
            }
            if !moved {
                return;
            }
        }
    }

    /// One tick on every member that is up, and what follows from it.
    pub(crate) fn tick(&mut self) {
        for node in &mut self.nodes {
            if let Some(group) = node.group.as_mut() {
                group.tick();
            }
        }
        self.pump();
    }

    /// Asks member `id` for a read index, with a context of its own.
    pub(crate) fn read(&mut self, id: u64) -> Result<u64, NotLeader> {
        self.read_contexts += 1;
        let context = self.read_contexts;
        self.group(id).read_index(context)?;
        // What any member has applied was committed, and a write is
        // acknowledged no earlier than that.
        let floor = self.ledger.keys().next_back().copied().unwrap_or(0);
        self.reading.insert((id, context), floor);
        Ok(context)
    }

    pub(crate) fn ticks(&mut self, count: usize) {
        for _ in 0..count {
            self.tick();
        }
    }

    /// The member that leads the highest term among those not cut off.
    pub(crate) fn leader(&self) -> Option<u64> {
        self.nodes
            .iter()
            .filter(|node| node.is_leader() && !self.cut.contains(&node.id))
            .max_by_key(|node| node.group.as_ref().unwrap().term())
            .map(|node| node.id)
    }

    /// `true` if `id` leads and every member that is up and reachable
    /// follows it in its term. The members are those the leader has
    /// applied: nobody tells a node that was removed, or has yet to be
    /// added, who leads.
    pub(crate) fn settled_on(&self, id: u64) -> bool {
        let leader = self.nodes[(id - 1) as usize].group.as_ref().unwrap();
        let term = leader.term();
        self.nodes
            .iter()
            .filter(|node| !self.cut.contains(&node.id) && leader.members().contains(node.id))
            .filter_map(|node| node.group.as_ref())
            .all(|group| group.leader() == id && group.term() == term)
    }

    /// Ticks until the reachable members agree on a leader, and returns it.
    pub(crate) fn elect(&mut self) -> u64 {
        for _ in 0..200 {
            self.pump();
            if let Some(id) = self.leader()
                && self.settled_on(id)
            {
                return id;
            }
            self.tick();
        }
        panic!("no leader after 200 ticks");
    }

    /// Proposes on member `id` and returns the index.
    pub(crate) fn propose(&mut self, id: u64, data: &[u8]) -> u64 {
        self.group(id).propose(data.to_vec()).unwrap()
    }

    /// Member `id` stops. Of what it wrote and did not sync, `kept` bytes
    /// happen to have reached the disk.
    pub(crate) fn crash(&mut self, id: u64, kept: usize) {
        let node = self.node(id);
        node.group = None;
        node.caught_up = false;
        let unsynced = node.segment.len() - node.synced;
        node.segment.truncate(node.synced + kept.min(unsynced));
        node.unsynced = None;
        node.applied.clear();
        node.changes.clear();
        node.searched = 0;
        node.reads.clear();
        node.reads_lost.clear();
        // Whoever asked the member is gone with it.
        self.reading.retain(|(member, _), _| *member != id);
    }

    /// What is on the disk of member `id`, read back.
    pub(crate) fn replay(&mut self, id: u64) -> LogState {
        let node = self.node(id);
        let mut replay = Replay::new(Node::identity(id));
        let report = replay.segment(&node.segment).unwrap();
        // What follows the last whole record is the torn end of a write.
        node.segment.truncate(report.valid_len);
        node.synced = report.valid_len;
        node.wal = RecordWriter::new(report.chain);
        assert!(matches!(report.stop, Stop::End | Stop::Invalid(_)));
        replay.into_state()
    }

    /// Member `id` starts again from its disk, with the shard as its
    /// latest snapshot holds it: empty if there is none.
    pub(crate) fn restart(&mut self, id: u64) {
        let state = self.replay(id);
        let election_ticks = self.election_ticks;
        let node = self.node(id);
        let (mark, members) = match &node.snapshot {
            Some((mark, members)) => (*mark, members.clone()),
            None => (SnapshotMark::default(), node.initial.clone()),
        };
        let mut log = ShardLog::recover_with(members, &state, mark).unwrap();
        if node.snapshot.is_some() {
            // The log on the disk may end before the snapshot. What is
            // written from here on follows the snapshot, and says so.
            log.checkpoint(&mut node.wal, &mut node.segment, mark);
            node.synced = node.segment.len();
        }
        node.base = mark.index;
        let mut config = GroupConfig::new(id);
        config.applied = mark.index;
        config.election_ticks = election_ticks;
        config.began = node.began;
        // Another sequence than before the restart, as a real member's
        // would be.
        node.seed = node.seed.wrapping_add(0x1_0000);
        config.election_seed = Some(node.seed);
        node.group = Some(Group::new(&config, log, &silent()).unwrap());
    }

    /// Every member that is up has applied the same entries, up to `index`.
    pub(crate) fn assert_applied_alike(&self, index: u64) {
        let up: Vec<&Node> = self.nodes.iter().filter(|n| n.group.is_some()).collect();
        for node in &up {
            assert_eq!(node.last_applied(), index, "member {}", node.id);
            assert_eq!(node.applied, up[0].applied, "member {}", node.id);
        }
    }
}

pub(crate) fn kinds(messages: &[Message]) -> Vec<MessageType> {
    messages.iter().map(|m| m.get_msg_type()).collect()
}

#[test]
fn three_members_elect_one_leader() {
    let mut cluster = Cluster::new(3, 1);
    // Nobody leads before an election timeout has passed.
    cluster.ticks(9);
    assert_eq!(cluster.leader(), None);
    let leader = cluster.elect();
    for node in &cluster.nodes {
        let group = node.group.as_ref().unwrap();
        assert_eq!(group.leader(), leader);
        assert_eq!(group.term(), 1);
        assert_eq!(node.role.1, leader);
        let expected = if node.id == leader {
            Role::Leader
        } else {
            Role::Follower
        };
        assert_eq!(group.role(), expected);
        assert_eq!(node.role.0, expected);
        // The new leader's first entry carries nothing and is committed.
        assert_eq!(group.commit_index(), 1);
        assert_eq!(node.applied.len(), 1);
        assert_eq!(&node.applied[0].data[..], b"");
        // The vote is on disk.
        assert_eq!(group.log().hard_state().term, 1);
        assert_eq!(group.log().hard_state().vote, leader);
    }
    // It stays the leader while it is heard.
    cluster.ticks(100);
    assert_eq!(cluster.leader(), Some(leader));
    assert_eq!(cluster.group(leader).term(), 1);
    assert_eq!(cluster.leaders.len(), 1);
}

#[test]
fn members_without_a_seed_elect_a_leader_too() {
    let mut cluster = Cluster::with_seeds(3, None);
    for node in &cluster.nodes {
        let timeout = node.group.as_ref().unwrap().election_timeout();
        assert!((10..20).contains(&timeout));
    }
    cluster.elect();
}

#[test]
fn a_seeded_timeout_stays_within_one_to_two_election_timeouts() {
    let mut cluster = Cluster::new(3, 5);
    let mut seen = std::collections::BTreeSet::new();
    cluster.cut = vec![1, 2, 3];
    for _ in 0..2000 {
        cluster.tick();
        for node in &cluster.nodes {
            let timeout = node.group.as_ref().unwrap().election_timeout();
            assert!((10..20).contains(&timeout));
            seen.insert(timeout);
        }
    }
    // Members that cannot reach each other time out over and over, each
    // time with a new timeout.
    assert_eq!(seen.len(), 10);
}

#[test]
fn only_the_leader_takes_proposals() {
    let mut cluster = Cluster::new(3, 2);
    assert_eq!(cluster.group(1).propose(b"early".to_vec()), Err(Dropped));
    let leader = cluster.elect();
    for id in 1..=3 {
        let result = cluster.group(id).propose(b"w".to_vec());
        if id == leader {
            assert_eq!(result, Ok(2));
        } else {
            assert_eq!(result, Err(Dropped));
        }
    }
    cluster.pump();
    cluster.assert_applied_alike(2);
    // Nothing was forwarded: one entry, not three.
    assert_eq!(cluster.node(leader).payloads(), [(2, b"w".to_vec())]);
}

#[test]
fn proposals_are_applied_by_every_member_in_order() {
    let mut cluster = Cluster::new(3, 3);
    let leader = cluster.elect();
    let mut expected = Vec::new();
    for round in 0u32..20 {
        // Several proposals between two readies travel together.
        for part in 0..=(round % 3) {
            let data = format!("write {round}.{part}").into_bytes();
            let index = cluster.propose(leader, &data);
            expected.push((index, data));
        }
        cluster.pump();
    }
    let last = expected.last().unwrap().0;
    cluster.assert_applied_alike(last);
    for node in &cluster.nodes {
        assert_eq!(node.payloads(), expected);
        let term = node.group.as_ref().unwrap().term();
        assert!(node.applied.iter().all(|entry| entry.term == term));
    }

    // Every member's disk holds the same entries and the commit index.
    for id in 1..=3 {
        let state = cluster.replay(id);
        assert_eq!(state.first_index(), Some(1));
        assert_eq!(state.last_index(), Some(last));
        assert_eq!(state.hard_state().unwrap().commit, last);
        for (index, data) in &expected {
            assert_eq!(&state.entry(*index).unwrap().data, data);
        }
    }
}

#[test]
fn a_large_backlog_is_sent_in_messages_of_limited_size() {
    let mut cluster = Cluster::new(3, 4);
    let leader = cluster.elect();
    let behind = if leader == 1 { 2 } else { 1 };
    cluster.cut = vec![behind];
    // 3 MiB of entries while one member is away.
    for i in 0u8..48 {
        cluster.propose(leader, &vec![i + 1; 64 << 10]);
        cluster.pump();
    }
    cluster.cut.clear();
    cluster.trace.clear();
    cluster.ticks(3);
    cluster.assert_applied_alike(49);
    let largest = cluster.trace.iter().map(String::len).max().unwrap();
    let appends = cluster
        .trace
        .iter()
        .filter(|line| line.contains("MsgAppend ") || line.contains("MsgAppend,"))
        .count();
    // The limit is 1 MiB per message; a debug line of that is longer than
    // its message, but not by a factor of eight.
    assert!(largest < 8 << 20, "{largest}");
    assert!(appends >= 3, "{appends}");
}

/// The messages with entries that are on their way to `to`.
fn backlogs_for(cluster: &Cluster, to: u64) -> Vec<&Message> {
    let carries = |m: &&Message| {
        m.to == to && m.get_msg_type() == MessageType::MsgAppend && !m.entries.is_empty()
    };
    cluster.network.iter().filter(carries).collect()
}

#[test]
fn a_member_that_is_behind_is_sent_its_backlog_once_per_tick_not_per_heartbeat() {
    let mut cluster = Cluster::new(3, 4);
    // One member is away while the others elect a leader, which therefore
    // has no answer from it: it does not know where the member's log ends.
    let behind = 3;
    cluster.cut = vec![behind];
    let leader = cluster.elect();
    // 256 KiB of entries meanwhile.
    for i in 0u8..16 {
        cluster.propose(leader, &vec![i + 1; 16 << 10]);
        cluster.pump();
    }
    let last = cluster.group(leader).commit_index();

    // The member is back. It answers heartbeats at once; the entries it is
    // sent take it longer, so its answer to them is not there yet. Every
    // read asks the members with a heartbeat of its own: a leader whose
    // clients read gets many answers to heartbeats within one tick.
    cluster.cut.clear();
    cluster.hold = true;
    let is = |kind: MessageType| move |m: &Message| m.get_msg_type() == kind;
    let rounds = |cluster: &mut Cluster| {
        for _ in 0..20 {
            cluster.read(leader).unwrap();
            cluster.pump();
            cluster.deliver_where(is(MessageType::MsgHeartbeat));
            cluster.pump();
            cluster.deliver_where(is(MessageType::MsgHeartbeatResponse));
            cluster.pump();
        }
    };
    rounds(&mut cluster);
    assert_eq!(
        cluster.node(leader).reads.len(),
        20,
        "the reads are confirmed"
    );
    let sent = backlogs_for(&cluster, behind);
    assert_eq!(
        sent.len(),
        1,
        "the entries the member lacks were sent {} times for 20 answered heartbeats",
        sent.len()
    );
    assert_eq!(sent[0].entries.last().map(|entry| entry.index), Some(last));

    // A tick later they are sent again, once: the first time may have been
    // lost.
    for node in &mut cluster.nodes {
        node.group().tick();
    }
    rounds(&mut cluster);
    assert_eq!(backlogs_for(&cluster, behind).len(), 2);
    assert_eq!(cluster.node(leader).reads.len(), 40);

    // And the member catches up from what it was sent.
    cluster.hold = false;
    cluster.pump();
    cluster.assert_applied_alike(last);
}

#[test]
fn a_member_that_restarts_applies_its_log_again_and_catches_up() {
    let mut cluster = Cluster::new(3, 6);
    let leader = cluster.elect();
    let follower = if leader == 3 { 2 } else { 3 };
    for i in 0..5u8 {
        cluster.propose(leader, &[b'a', i]);
    }
    cluster.pump();
    cluster.assert_applied_alike(6);
    let before = cluster.node(follower).applied.clone();

    cluster.crash(follower, 0);
    for i in 0..5u8 {
        cluster.propose(leader, &[b'b', i]);
    }
    cluster.pump();

    cluster.restart(follower);
    // What the log knows to be committed is handed out again at once,
    // before the member has heard from anyone.
    assert_eq!(cluster.group(follower).commit_index(), 6);
    cluster.hold = true;
    cluster.pump();
    assert_eq!(cluster.node(follower).applied, before);
    assert_eq!(cluster.group(follower).term(), 1);
    assert_eq!(cluster.group(follower).leader(), 0);

    // The rest arrives from the leader.
    cluster.hold = false;
    cluster.ticks(2);
    cluster.assert_applied_alike(11);
    assert_eq!(cluster.leader(), Some(leader));
    assert_eq!(cluster.group(follower).term(), 1);
}

#[test]
fn a_group_that_restarts_as_a_whole_keeps_what_was_committed() {
    let mut cluster = Cluster::new(3, 7);
    let leader = cluster.elect();
    let mut expected = Vec::new();
    for i in 0..10u8 {
        expected.push((cluster.propose(leader, &[i + 1]), vec![i + 1]));
        cluster.pump();
    }
    for id in 1..=3 {
        cluster.crash(id, 0);
    }
    cluster.network.clear();
    for id in 1..=3 {
        cluster.restart(id);
        // Term and vote survive: nobody can vote twice in term 1.
        let hard_state = cluster.group(id).log().hard_state();
        assert_eq!((hard_state.term, hard_state.vote), (1, leader));
        assert_eq!(cluster.group(id).term(), 1);
    }
    let next = cluster.elect();
    assert_eq!(cluster.group(next).term(), 2);
    expected.push((cluster.propose(next, b"after"), b"after".to_vec()));
    cluster.pump();
    // Index 12 is the entry the leader of term 2 began with.
    cluster.assert_applied_alike(13);
    for node in &cluster.nodes {
        assert_eq!(node.payloads(), expected);
    }
}

#[test]
fn an_unsynced_tail_is_lost_in_a_crash_and_filled_in_again() {
    let mut cluster = Cluster::new(3, 8);
    let leader = cluster.elect();
    let slow = if leader == 1 { 2 } else { 1 };
    cluster.node(slow).auto_sync = false;
    for i in 0..4u8 {
        cluster.propose(leader, &[i + 1; 40]);
    }
    cluster.pump();
    // The slow member has the entries in memory and in its write buffer.
    assert_eq!(cluster.group(slow).log().last_index(), 5);
    let unsynced = cluster.node(slow).segment.len() - cluster.node(slow).synced;
    assert!(unsynced > 160);
    assert_eq!(cluster.node(slow).last_applied(), 1);

    // It stops with half of the buffer written: the last record is torn.
    cluster.crash(slow, unsynced / 2);
    cluster.restart(slow);
    let kept = cluster.group(slow).log().last_index();
    assert!(kept < 5, "{kept}");
    cluster.node(slow).auto_sync = true;
    cluster.ticks(2);
    cluster.assert_applied_alike(5);
}

#[test]
fn a_new_leader_replaces_what_the_old_one_did_not_commit() {
    let mut cluster = Cluster::new(3, 9);
    let old = cluster.elect();
    cluster.propose(old, b"kept");
    cluster.pump();
    // Cut off, the old leader still takes proposals, and writes them.
    cluster.cut = vec![old];
    assert_eq!(cluster.propose(old, b"lost 1"), 3);
    assert_eq!(cluster.propose(old, b"lost 2"), 4);
    cluster.pump();
    assert_eq!(cluster.group(old).log().last_index(), 4);
    assert_eq!(cluster.group(old).commit_index(), 2);

    let new = cluster.elect();
    assert_ne!(new, old);
    assert_eq!(cluster.propose(new, b"other"), 4);
    cluster.pump();
    // A leader that a majority does not answer steps down by itself.
    cluster.ticks(20);
    assert_ne!(cluster.group(old).role(), Role::Leader);
    assert_eq!(cluster.group(old).propose(b"late".to_vec()), Err(Dropped));

    cluster.cut.clear();
    cluster.ticks(3);
    cluster.assert_applied_alike(4);
    let expected = [(2, b"kept".to_vec()), (4, b"other".to_vec())];
    assert_eq!(cluster.node(old).payloads(), expected);
    assert_eq!(cluster.leader(), Some(new));

    // The old leader's disk says the same after the entries were replaced.
    let state = cluster.replay(old);
    assert_eq!(state.last_index(), Some(4));
    assert_eq!(&state.entry(3).unwrap().data[..], b"");
    assert_eq!(&state.entry(4).unwrap().data[..], b"other");
}

#[test]
fn leadership_is_handed_over_on_request() {
    let mut cluster = Cluster::new(3, 10);
    let leader = cluster.elect();
    let target = if leader == 1 { 2 } else { 1 };
    cluster.group(leader).transfer_leader(target);
    cluster.pump();
    assert_eq!(cluster.leader(), Some(target));
    assert!(cluster.settled_on(target));
    assert_eq!(cluster.group(target).term(), 2);
}

#[test]
fn messages_that_a_group_cannot_use_are_refused() {
    let mut cluster = Cluster::new(3, 11);
    let leader = cluster.elect();
    let follower = if leader == 1 { 2 } else { 1 };
    let mut message = Message::default();
    message.set_msg_type(MessageType::MsgSnapshot);
    message.from = leader;
    message.to = follower;
    message.term = 1;
    assert!(matches!(
        cluster.group(follower).step(message),
        Err(StepError::Snapshot)
    ));

    let mut entry = raft::eraftpb::Entry::default();
    entry.set_entry_type(raft::eraftpb::EntryType::EntryConfChange);
    entry.index = 2;
    entry.term = 1;
    let mut message = Message::default();
    message.set_msg_type(MessageType::MsgAppend);
    message.from = leader;
    message.to = follower;
    message.term = 1;
    message.index = 1;
    message.log_term = 1;
    message.entries = vec![entry];
    assert!(matches!(
        cluster.group(follower).step(message),
        Err(StepError::Entry)
    ));

    let mut message = Message::default();
    message.set_msg_type(MessageType::MsgHup);
    assert!(matches!(
        cluster.group(follower).step(message),
        Err(StepError::Refused(raft::Error::StepLocalMsg))
    ));

    let mut message = Message::default();
    message.set_msg_type(MessageType::MsgAppendResponse);
    message.from = 7;
    message.to = leader;
    message.term = 1;
    assert!(matches!(
        cluster.group(leader).step(message),
        Err(StepError::Refused(raft::Error::StepPeerNotFound))
    ));
    // None of it changed anything.
    cluster.ticks(5);
    assert_eq!(cluster.leader(), Some(leader));
    cluster.assert_applied_alike(1);
}

// ---------------------------------------------------------------------
// Waiting for the disk.
// ---------------------------------------------------------------------

#[test]
fn a_group_of_one_commits_only_what_is_on_its_disk() {
    let mut cluster = Cluster::new(1, 12);
    cluster.node(1).auto_sync = false;
    cluster.group(1).campaign();
    // It is the leader at once: its own vote is the majority.
    assert_eq!(cluster.group(1).role(), Role::Leader);

    let node = cluster.node(1);
    let group = node.group.as_mut().unwrap();
    let first = group.ready(&mut node.wal, &mut node.segment).unwrap();
    assert_eq!(first.number, 1);
    assert!(first.must_sync);
    assert_eq!(first.role, Some((Role::Leader, 1)));
    assert!(first.messages.is_empty());
    assert!(first.committed.is_empty());
    // Term, vote and the first entry of the term are in the buffer.
    assert_eq!(group.log().hard_state().term, 1);
    assert_eq!(group.log().last_index(), 1);
    assert_eq!(group.commit_index(), 0);
    assert!(group.ready(&mut node.wal, &mut node.segment).is_none());

    // More can be proposed, and taken as a ready, before the first is on
    // disk.
    assert_eq!(group.propose(b"a".to_vec()), Ok(2));
    assert_eq!(group.propose(b"b".to_vec()), Ok(3));
    let second = group.ready(&mut node.wal, &mut node.segment).unwrap();
    assert_eq!(second.number, 2);
    assert!(second.must_sync);
    assert!(second.committed.is_empty());
    assert_eq!(group.log().last_index(), 3);
    assert_eq!(group.commit_index(), 0);

    // The first ready is on disk: its entry is committed, the others not.
    assert!(group.persisted(1).is_empty());
    assert_eq!(group.commit_index(), 1);
    let third = group.ready(&mut node.wal, &mut node.segment).unwrap();
    assert_eq!(
        third.committed,
        [Committed {
            index: 1,
            term: 1,
            data: Bytes::new()
        }]
    );
    // Only the commit index is new, and that needs no sync.
    assert!(!third.must_sync);
    assert_eq!(group.log().hard_state().commit, 1);

    // One call covers every ready up to its number.
    assert!(group.persisted(3).is_empty());
    assert_eq!(group.commit_index(), 3);
    let fourth = group.ready(&mut node.wal, &mut node.segment).unwrap();
    assert_eq!(fourth.committed.len(), 2);
    assert_eq!(&fourth.committed[1].data[..], b"b");
    assert!(group.ready(&mut node.wal, &mut node.segment).is_none());
}

/// A group of one whose member was never started, with `config` changed
/// by `tune`, its segment and the writer of it.
fn alone(tune: fn(&mut GroupConfig)) -> (Group, RecordWriter, Vec<u8>) {
    let mut segment = Vec::new();
    let header = SegmentHeader {
        identity: Node::identity(1),
        sequence: 0,
        first_index: 1,
    };
    let wal = RecordWriter::new(header.encode(&mut segment));
    let mut config = GroupConfig::new(1);
    config.election_seed = Some(1);
    tune(&mut config);
    let group = Group::new(&config, ShardLog::new(&[1]), &silent()).unwrap();
    (group, wal, segment)
}

#[test]
fn a_ready_names_the_committed_entries_where_they_are_taken_from_the_log() {
    let (mut group, mut wal, mut segment) = alone(|config| config.committed_in_ready = false);
    group.campaign();
    let first = group.ready(&mut wal, &mut segment).unwrap();
    assert_eq!(first.committed_to, None);
    assert_eq!(group.propose(b"a".to_vec()), Ok(2));
    assert_eq!(group.propose(vec![7; 4000]), Ok(3));
    let second = group.ready(&mut wal, &mut segment).unwrap();
    assert_eq!(second.committed_to, None, "nothing is on the disk");
    assert!(group.persisted(second.number).is_empty());

    let third = group.ready(&mut wal, &mut segment).unwrap();
    assert_eq!(third.committed, [], "the entries are not copied");
    assert_eq!(third.committed_to, Some(3));
    // They are in the log, whole.
    let log = group.log();
    assert_eq!(&log.entry(1).unwrap().data[..], b"");
    assert_eq!(&log.entry(2).unwrap().data[..], b"a");
    assert_eq!(log.entry(3).unwrap().data, vec![7; 4000]);
    // Each range is named once.
    group.applied(3);
    assert!(group.ready(&mut wal, &mut segment).is_none());
    assert_eq!(group.propose(b"c".to_vec()), Ok(4));
    let fourth = group.ready(&mut wal, &mut segment).unwrap();
    group.persisted(fourth.number);
    let fifth = group.ready(&mut wal, &mut segment).unwrap();
    assert_eq!((fifth.committed.len(), fifth.committed_to), (0, Some(4)));
}

#[test]
fn a_ready_with_the_entries_says_how_far_they_go_as_well() {
    let (mut group, mut wal, mut segment) = alone(|_| {});
    group.campaign();
    let first = group.ready(&mut wal, &mut segment).unwrap();
    group.persisted(first.number);
    let second = group.ready(&mut wal, &mut segment).unwrap();
    assert_eq!(second.committed.len(), 1);
    assert_eq!(second.committed_to, Some(1));
}

#[test]
fn a_ready_says_whether_it_holds_a_term_or_a_vote() {
    let (mut group, mut wal, mut segment) = alone(|_| {});
    group.campaign();
    // The term, the member's vote for itself and the first entry.
    let first = group.ready(&mut wal, &mut segment).unwrap();
    assert!(first.must_sync && first.sync_state);
    group.persisted(first.number);
    // The commit index alone.
    let second = group.ready(&mut wal, &mut segment).unwrap();
    assert!(!second.must_sync && !second.sync_state);
    // An entry, with the same term and vote.
    group.propose(b"a".to_vec()).unwrap();
    let third = group.ready(&mut wal, &mut segment).unwrap();
    assert!(third.must_sync && !third.sync_state);
    group.persisted(third.number);
    // An entry and the commit index of the one before in one ready.
    group.propose(b"b".to_vec()).unwrap();
    let fourth = group.ready(&mut wal, &mut segment).unwrap();
    assert_eq!(group.log().hard_state().commit, 2);
    assert!(fourth.must_sync && !fourth.sync_state);
}

#[test]
fn a_member_that_starts_again_has_no_new_term_or_vote_to_sync() {
    let (mut group, mut wal, mut segment) = alone(|_| {});
    group.campaign();
    let first = group.ready(&mut wal, &mut segment).unwrap();
    group.persisted(first.number);
    group.ready(&mut wal, &mut segment).unwrap();

    let mut replay = Replay::new(Node::identity(1));
    replay.segment(&segment).unwrap();
    let log = ShardLog::recover(&[1], replay.state(), SnapshotMark::default()).unwrap();
    let mut config = GroupConfig::new(1);
    config.election_seed = Some(1);
    let mut again = Group::new(&config, log, &silent()).unwrap();
    assert_eq!(again.term(), 1);
    // What it read back is applied again; nothing of it is new.
    let ready = again.ready(&mut wal, &mut segment).unwrap();
    assert!(!ready.sync_state, "the term and the vote are on the disk");
    assert_eq!(ready.committed_to, Some(1));
}

#[test]
#[should_panic(expected = "ready 1 was not handed out")]
fn a_ready_that_was_not_handed_out_cannot_be_persisted() {
    let mut cluster = Cluster::new(1, 12);
    cluster.group(1).persisted(1);
}

#[test]
fn a_leader_sends_entries_before_its_own_disk_has_them() {
    let mut cluster = Cluster::new(3, 13);
    let leader = cluster.elect();
    cluster.node(leader).auto_sync = false;
    cluster.hold = true;
    let index = cluster.propose(leader, b"w");

    let node = cluster.node(leader);
    let group = node.group.as_mut().unwrap();
    let ready = group.ready(&mut node.wal, &mut node.segment).unwrap();
    // The entry is in the buffer, and on its way to both followers.
    assert!(ready.must_sync);
    assert_eq!(group.log().last_index(), index);
    assert_eq!(
        kinds(&ready.messages),
        [MessageType::MsgAppend, MessageType::MsgAppend]
    );
    assert!(ready.messages.iter().all(|m| m.entries.len() == 1));
    let number = ready.number;
    node.unsynced = Some(number);
    cluster.network.extend(ready.messages);

    // The followers write it and acknowledge it: it is committed by two of
    // three, without the leader's own copy.
    cluster.hold = false;
    cluster.pump();
    assert_eq!(cluster.group(leader).commit_index(), index);
    for id in 1..=3 {
        let applied = cluster.node(id).last_applied();
        if id == leader {
            // The leader knows it is committed and has said so, but does
            // not apply what is not on its own disk.
            assert_eq!(applied, index - 1);
        } else {
            assert_eq!(applied, index);
        }
    }
    assert!(cluster.node(leader).synced < cluster.node(leader).segment.len());

    // Nothing was held back on the leader.
    cluster.hold = true;
    assert!(cluster.group(leader).persisted(number).is_empty());
    cluster.node(leader).unsynced = None;
    cluster.pump();
    assert_eq!(cluster.node(leader).last_applied(), index);
    assert!(cluster.network.is_empty());
}

#[test]
fn a_follower_answers_only_after_its_disk_has_the_entries() {
    let mut cluster = Cluster::new(3, 14);
    let leader = cluster.elect();
    let (slow, away) = match leader {
        1 => (2, 3),
        2 => (1, 3),
        _ => (1, 2),
    };
    // With one follower away, the other is needed for a majority.
    cluster.cut = vec![away];
    cluster.node(slow).auto_sync = false;
    let index = cluster.propose(leader, b"w");
    cluster.pump();

    // The follower has the entry, but has not said so.
    assert_eq!(cluster.group(slow).log().last_index(), index);
    assert_eq!(cluster.group(leader).commit_index(), index - 1);
    assert_eq!(cluster.node(leader).last_applied(), index - 1);
    assert!(cluster.network.is_empty());

    // Its acknowledgement is what `persisted` returns.
    let number = cluster.node(slow).unsynced.take().unwrap();
    let released = cluster.group(slow).persisted(number);
    assert_eq!(kinds(&released), [MessageType::MsgAppendResponse]);
    assert_eq!(released[0].index, index);
    cluster.network.extend(released);
    cluster.node(slow).synced = cluster.node(slow).segment.len();
    cluster.pump();
    assert_eq!(cluster.group(leader).commit_index(), index);
    assert_eq!(cluster.node(leader).last_applied(), index);
    // The follower learns of the commit with the next message.
    cluster.node(slow).auto_sync = true;
    cluster.tick();
    assert_eq!(cluster.node(slow).last_applied(), index);
}

#[test]
fn a_vote_is_given_only_after_it_is_on_disk() {
    let mut cluster = Cluster::new(3, 15);
    for id in 1..=3 {
        cluster.node(id).auto_sync = false;
    }
    cluster.hold = true;
    cluster.group(1).campaign();
    cluster.pump();
    // Asking whether one would be voted for changes nothing on disk.
    assert_eq!(cluster.group(1).role(), Role::PreCandidate);
    assert_eq!(cluster.node(1).segment.len(), cluster.node(1).synced);
    cluster.hold = false;
    cluster.pump();

    // Now member 1 asks for votes in term 1. Its own vote is in its buffer;
    // the requests wait for it.
    assert_eq!(cluster.group(1).role(), Role::Candidate);
    assert_eq!(cluster.group(1).log().hard_state().vote, 1);
    assert!(cluster.network.is_empty());
    assert_eq!(cluster.group(2).term(), 0);
    cluster.sync(1);
    assert_eq!(
        kinds(cluster.network.make_contiguous()),
        [MessageType::MsgRequestVote, MessageType::MsgRequestVote]
    );

    // The others vote for it in memory and in their buffers, and say so
    // only once the vote is kept.
    cluster.pump();
    assert_eq!(cluster.group(2).log().hard_state().vote, 1);
    assert_eq!(cluster.group(3).log().hard_state().vote, 1);
    assert_eq!(cluster.group(1).role(), Role::Candidate);
    cluster.sync(2);
    assert_eq!(
        kinds(cluster.network.make_contiguous()),
        [MessageType::MsgRequestVoteResponse]
    );
    cluster.pump();
    assert_eq!(cluster.group(1).role(), Role::Leader);
}

// ---------------------------------------------------------------------
// Reads.
// ---------------------------------------------------------------------

#[test]
fn a_read_is_answered_after_a_majority_confirmed_the_leader() {
    let mut cluster = Cluster::new(3, 16);
    let leader = cluster.elect();
    let index = cluster.propose(leader, b"w");
    cluster.pump();

    cluster.hold = true;
    let context = cluster.read(leader).unwrap();
    cluster.pump();
    // The request went out with heartbeats; there is no answer yet.
    assert_eq!(
        kinds(cluster.network.make_contiguous()),
        [MessageType::MsgHeartbeat, MessageType::MsgHeartbeat]
    );
    assert!(cluster.node(leader).reads.is_empty());

    // A write that is proposed after the read was requested does not move
    // the index of the read.
    let later = cluster.propose(leader, b"later");
    cluster.hold = false;
    cluster.pump();
    assert_eq!(cluster.node(leader).reads, [Read { context, index }]);
    assert!(cluster.node(leader).reads_lost.is_empty());
    assert_eq!(cluster.group(leader).commit_index(), later);
}

#[test]
fn a_leader_that_is_cut_off_reports_its_reads_lost_when_it_steps_down() {
    let mut cluster = Cluster::new(3, 17);
    let leader = cluster.elect();
    cluster.cut = vec![leader];
    // It still believes it leads, and takes the requests.
    let first = cluster.read(leader).unwrap();
    cluster.ticks(5);
    let second = cluster.read(leader).unwrap();
    cluster.ticks(4);
    assert_eq!(cluster.group(leader).role(), Role::Leader);
    assert!(cluster.node(leader).reads.is_empty());
    assert!(cluster.node(leader).reads_lost.is_empty());
    // A leader that a majority does not answer steps down within two
    // election timeouts. That is when the requests get their answer.
    cluster.ticks(11);
    assert_ne!(cluster.group(leader).role(), Role::Leader);
    assert!(cluster.node(leader).reads.is_empty());
    assert_eq!(cluster.node(leader).reads_lost, [first, second]);
    assert!(cluster.reading.is_empty());
    // From then on it refuses at once.
    let refused = cluster.group(leader).read_index(99);
    assert_eq!(refused, Err(NotLeader { leader: 0 }));
    cluster.ticks(30);
    assert_eq!(cluster.node(leader).reads_lost, [first, second]);
}

#[test]
fn only_the_leader_takes_a_read() {
    let mut cluster = Cluster::new(3, 18);
    // Without a leader.
    assert_eq!(cluster.group(1).read_index(1), Err(NotLeader { leader: 0 }));
    let leader = cluster.elect();
    let follower = if leader == 1 { 2 } else { 1 };
    // A follower names the leader, and sends nothing.
    cluster.hold = true;
    assert_eq!(
        cluster.group(follower).read_index(5),
        Err(NotLeader { leader })
    );
    cluster.pump();
    assert!(cluster.network.is_empty());
    cluster.hold = false;
    cluster.ticks(30);
    for node in &cluster.nodes {
        assert!(node.reads.is_empty());
        assert!(node.reads_lost.is_empty());
    }
}

/// Elects a leader whose first entry is not committed yet: the followers'
/// acknowledgements of it are still in the network, which is held.
fn leader_before_its_first_commit(seed: u64) -> (Cluster, u64) {
    let mut cluster = Cluster::new(3, seed);
    cluster.hold = true;
    let mut leader = None;
    for _ in 0..200 {
        cluster.tick();
        cluster.deliver_where(|m| m.get_msg_type() != MessageType::MsgAppendResponse);
        cluster.pump();
        leader = cluster.leader();
        if leader.is_some() {
            break;
        }
    }
    let leader = leader.unwrap();
    cluster.deliver_where(|m| m.get_msg_type() != MessageType::MsgAppendResponse);
    cluster.pump();
    assert_eq!(cluster.group(leader).commit_index(), 0);
    (cluster, leader)
}

#[test]
fn a_read_on_a_new_leader_waits_for_its_first_commit() {
    let (mut cluster, leader) = leader_before_its_first_commit(20);
    // The leader cannot say yet what is committed. It takes the requests
    // all the same, and sends nothing for them.
    let first = cluster.read(leader).unwrap();
    let second = cluster.read(leader).unwrap();
    cluster.pump();
    cluster.deliver_where(|m| m.get_msg_type() != MessageType::MsgAppendResponse);
    cluster.pump();
    assert!(cluster.node(leader).reads.is_empty());
    assert!(cluster.node(leader).reads_lost.is_empty());
    assert!(!cluster.group(leader).serving());

    // With the first entry of the term committed, they are asked and
    // answered.
    cluster.hold = false;
    cluster.pump();
    assert_eq!(cluster.group(leader).commit_index(), 1);
    assert!(cluster.group(leader).serving());
    let mut reads = cluster.node(leader).reads.clone();
    reads.sort_by_key(|read| read.context);
    let at = |context| Read { context, index: 1 };
    assert_eq!(reads, [at(first), at(second)]);
    assert!(cluster.node(leader).reads_lost.is_empty());
    assert!(cluster.reading.is_empty());
}

#[test]
fn a_read_that_waits_on_a_new_leader_is_lost_with_its_leadership() {
    let (mut cluster, leader) = leader_before_its_first_commit(22);
    let context = cluster.read(leader).unwrap();
    // The acknowledgements never arrive, and nothing else does.
    cluster.network.clear();
    cluster.cut = vec![leader];
    cluster.hold = false;
    cluster.ticks(9);
    assert!(cluster.node(leader).reads_lost.is_empty());
    cluster.ticks(11);
    assert_ne!(cluster.group(leader).role(), Role::Leader);
    assert_eq!(cluster.node(leader).reads_lost, [context]);
    assert!(cluster.node(leader).reads.is_empty());

    // The others elect a leader. Back among them, the old one does not
    // come up with an answer to the old request.
    let new = cluster.elect();
    cluster.cut.clear();
    cluster.ticks(30);
    assert_eq!(cluster.leader(), Some(new));
    assert!(cluster.node(leader).reads.is_empty());
    assert_eq!(cluster.node(leader).reads_lost, [context]);
}

#[test]
fn a_read_is_lost_when_leadership_is_handed_over() {
    let mut cluster = Cluster::new(3, 23);
    let leader = cluster.elect();
    let target = if leader == 1 { 2 } else { 1 };
    cluster.hold = true;
    let context = cluster.read(leader).unwrap();
    cluster.pump();
    // The heartbeats that would confirm the read are lost; the hand-over
    // goes through.
    cluster.network.clear();
    cluster.hold = false;
    cluster.group(leader).transfer_leader(target);
    assert_eq!(cluster.group(leader).transferring(), Some(target));
    assert!(!cluster.group(leader).serving());
    cluster.pump();
    assert_eq!(cluster.leader(), Some(target));
    assert_eq!(cluster.node(leader).reads_lost, [context]);
    assert!(cluster.node(leader).reads.is_empty());
    assert!(cluster.group(target).serving());
}

#[test]
fn a_leader_serves_only_while_a_majority_answers_it() {
    // An election timeout of 25 ticks, so that the leader does not give up
    // while this looks at it; contact is asked for within 10.
    let mut cluster = Cluster::build(3, Some(25), 25);
    let leader = cluster.elect();
    let (a, b) = match leader {
        1 => (2, 3),
        2 => (1, 3),
        _ => (1, 2),
    };
    cluster.ticks(30);
    assert!(cluster.group(leader).serving());
    assert!(!cluster.group(a).in_contact());
    assert!(!cluster.group(a).serving());

    // One follower is enough for a majority of three.
    cluster.cut = vec![a];
    cluster.ticks(40);
    assert!(cluster.group(leader).serving());

    // Without either, the leader serves for ten more ticks and then not,
    // long before it stops being the leader.
    cluster.cut = vec![a, b];
    cluster.ticks(10);
    assert!(cluster.group(leader).serving());
    cluster.tick();
    assert!(!cluster.group(leader).serving());
    assert!(!cluster.group(leader).in_contact());
    assert_eq!(cluster.group(leader).role(), Role::Leader);
    // It still takes a write and a read; neither gets anywhere.
    let index = cluster.propose(leader, b"w");
    let context = cluster.read(leader).unwrap();
    cluster.ticks(3);
    assert!(cluster.group(leader).commit_index() < index);
    assert!(cluster.node(leader).reads.is_empty());

    // An answer from one follower brings it back, and both through.
    cluster.cut = vec![a];
    cluster.tick();
    assert_eq!(cluster.group(leader).role(), Role::Leader);
    assert!(cluster.group(leader).serving());
    assert_eq!(cluster.group(leader).commit_index(), index);
    assert_eq!(
        cluster.node(leader).reads,
        [Read {
            context,
            index: index - 1
        }]
    );
}

#[test]
fn a_new_leader_is_in_contact_through_the_votes_it_got() {
    let (mut cluster, leader) = leader_before_its_first_commit(26);
    // Elected, and nothing else has reached it yet.
    assert!(cluster.group(leader).in_contact());
    assert!(!cluster.group(leader).serving());
    cluster.hold = false;
    cluster.pump();
    assert!(cluster.group(leader).serving());
    // Contact with the followers of an earlier term does not count.
    let next = if leader == 1 { 2 } else { 1 };
    cluster.group(next).take_over();
    cluster.pump();
    assert!(cluster.group(next).serving());
    assert!(!cluster.group(leader).in_contact());
}

#[test]
fn a_group_of_one_is_always_in_contact() {
    let mut cluster = Cluster::new(1, 27);
    let leader = cluster.elect();
    cluster.ticks(100);
    assert!(cluster.group(leader).in_contact());
    assert!(cluster.group(leader).serving());
}

#[test]
fn a_group_of_one_answers_a_read_at_once() {
    let mut cluster = Cluster::new(1, 21);
    let leader = cluster.elect();
    let index = cluster.propose(leader, b"w");
    let context = cluster.read(leader).unwrap();
    cluster.pump();
    // The index is the commit index at the time of the request, which the
    // proposal made just before has not moved yet.
    assert_eq!(
        cluster.node(leader).reads,
        [Read {
            context,
            index: index - 1
        }]
    );
}

#[test]
fn a_member_takes_leadership_from_a_leader_that_is_alive() {
    let mut cluster = Cluster::new(3, 24);
    let leader = cluster.elect();
    let other = if leader == 1 { 2 } else { 1 };
    // An election that is merely asked for is ignored by members that
    // hear the leader.
    cluster.group(other).campaign();
    cluster.pump();
    assert_eq!(cluster.leader(), Some(leader));
    assert_eq!(cluster.group(leader).term(), 1);
    // Taking over is not.
    cluster.group(other).take_over();
    cluster.pump();
    assert_eq!(cluster.leader(), Some(other));
    assert!(cluster.settled_on(other));
    assert_eq!(cluster.group(other).term(), 2);
    // On the leader it changes nothing.
    cluster.group(other).take_over();
    cluster.ticks(5);
    assert_eq!(cluster.group(other).term(), 2);
}

// ---------------------------------------------------------------------
// Runs that follow from a seed.
// ---------------------------------------------------------------------

/// A run with an election, writes, a leader that is cut off and comes
/// back, and a restart. Returns every message delivered and where the
/// members ended up.
fn scripted_run(seed: u64) -> Vec<String> {
    let mut cluster = Cluster::new(3, seed);
    let first = cluster.elect();
    for i in 0..5u8 {
        cluster.propose(first, &[i + 1]);
        cluster.tick();
    }
    cluster.cut = vec![first];
    cluster.ticks(40);
    let second = cluster.elect();
    cluster.propose(second, b"second");
    cluster.cut.clear();
    cluster.ticks(30);
    let other = (1..=3).find(|id| *id != first && *id != second).unwrap();
    cluster.crash(other, 0);
    cluster.ticks(5);
    cluster.restart(other);
    cluster.ticks(30);
    let last = cluster.node(1).last_applied();
    cluster.assert_applied_alike(last);

    let mut trace = std::mem::take(&mut cluster.trace);
    for node in &cluster.nodes {
        let group = node.group.as_ref().unwrap();
        trace.push(format!(
            "member {} role {:?} leader {} term {} applied {} timeout {}",
            node.id,
            group.role(),
            group.leader(),
            group.term(),
            node.last_applied(),
            group.election_timeout(),
        ));
    }
    trace
}

#[test]
fn a_run_follows_from_its_seed() {
    let mut distinct = std::collections::BTreeSet::new();
    for seed in 0..8 {
        let trace = scripted_run(seed);
        assert!(trace.len() > 100);
        for _ in 0..3 {
            assert_eq!(scripted_run(seed), trace, "seed {seed}");
        }
        distinct.insert(trace);
    }
    // Other seeds, other elections.
    assert!(distinct.len() > 1);
}

/// A run in which the network loses and reorders messages, disks are slow,
/// and members crash and restart, all chosen by `seed`; then everything is
/// repaired. The checks are those of `Cluster::process` (no two members
/// ever apply different entries at one index, one leader per term), and
/// that every write whose proposer saw it committed is applied by all in
/// the end.
fn random_run(seed: u64) -> (usize, usize, usize) {
    let mut random = Sequence(seed ^ 0xD1B5_4A32_D192_ED03);
    let mut cluster = Cluster::new(3, seed);
    for id in 1..=3 {
        cluster.node(id).auto_sync = false;
    }
    cluster.hold = true;
    cluster.reorders = true;
    // Payload -> (member, term and index it was proposed with).
    let mut proposed: BTreeMap<Vec<u8>, (u64, u64, u64)> = BTreeMap::new();
    let mut down: Vec<u64> = Vec::new();
    let mut writes = 0u32;

    for _ in 0..4000 {
        let id = 1 + random.next() % 3;
        let up = cluster.node(id).group.is_some();
        match random.next() % 100 {
            0..25 if up => cluster.group(id).tick(),
            25..60 => {
                // Deliver one of the oldest few messages.
                if !cluster.network.is_empty() {
                    let at = (random.next() % 4) as usize % cluster.network.len();
                    let message = cluster.network.remove(at).unwrap();
                    cluster.deliver(message);
                }
            }
            60..64 => {
                cluster.network.pop_front();
            }
            64..80 if up => cluster.sync(id),
            80..83 if up => {
                // Taken or refused; an answer that is too low, or two
                // answers, fail in `Cluster::process`.
                let _ = cluster.read(id);
            }
            83..92 if up => {
                writes += 1;
                let data = writes.to_le_bytes().to_vec();
                let group = cluster.group(id);
                if let Ok(index) = group.propose(data.clone()) {
                    proposed.insert(data, (id, group.term(), index));
                }
            }
            92..94 if up && down.is_empty() => {
                let node = cluster.node(id);
                let unsynced = node.segment.len() - node.synced;
                let kept = (random.next() % (unsynced as u64 + 1)) as usize;
                cluster.crash(id, kept);
                down.push(id);
            }
            94..100 if !up => {
                cluster.restart(id);
                down.retain(|other| *other != id);
            }
            _ => {}
        }
        for id in 1..=3 {
            cluster.process(id);
        }
    }

    // Repair: every member up, fast disks, a network that delivers.
    for id in down {
        cluster.restart(id);
    }
    for id in 1..=3 {
        cluster.node(id).auto_sync = true;
        cluster.sync(id);
    }
    cluster.hold = false;
    let leader = cluster.elect();
    cluster.propose(leader, b"last");
    cluster.ticks(5);
    let last = cluster.node(leader).last_applied();
    cluster.assert_applied_alike(last);
    assert_eq!(
        &cluster.node(leader).applied.last().unwrap().data[..],
        b"last"
    );
    // Every read that a member took and that did not go down with it was
    // answered or reported lost.
    assert_eq!(cluster.reading, BTreeMap::new(), "seed {seed}");

    // A proposal was committed exactly if the entry at its index has its
    // term; then it is that entry, and every member has applied it.
    let applied = &cluster.nodes[0].applied;
    let mut committed = 0;
    for (data, (_, term, index)) in &proposed {
        // The log may have ended up shorter than a proposal that was lost.
        let entry = applied.get((*index - 1) as usize);
        if let Some(entry) = entry.filter(|entry| entry.term == *term) {
            assert_eq!(entry.index, *index);
            assert_eq!(&entry.data, data, "seed {seed}");
            committed += 1;
        } else {
            assert!(!applied.iter().any(|entry| entry.data == data));
        }
    }
    let with_payload = applied.iter().filter(|e| !e.data.is_empty()).count();
    assert_eq!(with_payload, committed + 1);
    (proposed.len(), committed, cluster.leaders.len())
}

#[test]
fn random_faults_never_make_members_disagree() {
    let (mut proposed, mut committed, mut terms) = (0, 0, 0);
    for seed in 0..300 {
        let (p, c, t) = random_run(seed);
        proposed += p;
        committed += c;
        terms += t;
    }
    // The runs had what they are meant to have: writes that were committed,
    // writes that were lost with their leader, and many elections.
    assert!(committed > 10_000, "{committed}");
    assert!(proposed - committed > 500, "{proposed} {committed}");
    assert!(terms > 1500, "{terms}");
}

// ---- A member that started empty ----

/// Three members of which `leader` leads; `behind` was cut off for the
/// last five entries, which the leader and `lost` hold and the leader has
/// committed. Then the leader goes down, `lost` loses its disk and is
/// started under its id, and `behind` is reachable again.
fn behind_and_empty(seed: u64, began: Began) -> (Cluster, u64, u64, u64) {
    let mut cluster = Cluster::new(3, seed);
    let leader = cluster.elect();
    let others: Vec<u64> = (1..=3).filter(|id| *id != leader).collect();
    let (behind, lost) = (others[0], others[1]);
    for i in 0..5u8 {
        cluster.propose(leader, &[b'a', i]);
    }
    cluster.pump();
    cluster.assert_applied_alike(6);
    cluster.cut.push(behind);
    for i in 0..5u8 {
        cluster.propose(leader, &[b'w', i]);
    }
    cluster.pump();
    assert_eq!(cluster.node(lost).last_applied(), 11);
    assert_eq!(cluster.node(leader).last_applied(), 11);
    cluster.crash(leader, 0);
    cluster.lose_disk(lost, began);
    cluster.cut.clear();
    (cluster, leader, behind, lost)
}

#[test]
fn a_member_that_came_back_empty_gives_no_vote_to_a_member_that_is_behind() {
    for began in [Began::Back, Began::Join] {
        for seed in 0..8 {
            let (mut cluster, leader, behind, lost) = behind_and_empty(seed, began);
            let terms = cluster.leaders.len();
            cluster.ticks(200);
            // Nobody leads: the member that is behind lacks what was
            // committed, and the empty one counts for nobody.
            assert_eq!(cluster.leader(), None, "{began:?}, seed {seed}");
            assert_eq!(cluster.leaders.len(), terms, "{began:?}, seed {seed}");
            assert_eq!(cluster.group(lost).catching_up(), Some(began));
            assert_eq!(cluster.node(behind).last_applied(), 6);

            // The member that led is back, and holds what it committed.
            cluster.restart(leader);
            let now = cluster.elect();
            assert_eq!(now, leader, "{began:?}, seed {seed}");
            cluster.ticks(5);
            assert_eq!(
                cluster.node(lost).last_applied(),
                cluster.node(leader).last_applied()
            );
            let applied = cluster.node(leader).applied.clone();
            assert_eq!(cluster.node(behind).applied, applied);
            let written = cluster.node(leader).payloads();
            assert_eq!(written.len(), 10, "{began:?}, seed {seed}");
            if began == Began::Join {
                // The log does not say that it is a member: it was one from
                // the beginning, and nobody has told it.
                assert_eq!(cluster.group(lost).catching_up(), Some(began));
                continue;
            }
            // The member that was empty has caught up, and counts again.
            assert_eq!(cluster.group(lost).catching_up(), None);
            cluster.crash(leader, 0);
            let next = cluster.elect();
            assert_ne!(next, leader);
            assert_eq!(cluster.node(next).payloads().len(), 10);
        }
    }
}

/// A member that lost its disk and was started under its id, and the
/// append with which the leader sends it the log: more than three entries,
/// and the leader's commit index. Returns the group, the leader, the
/// member and the append, which has not arrived.
fn the_log_on_its_way(began: Began) -> (Cluster, u64, u64, Message) {
    let (mut cluster, leader, behind, lost) = behind_and_empty(3, began);
    // The member that led is back and leads again. It sends the log
    // in pieces of one entry.
    cluster.restart(leader);
    assert_eq!(cluster.elect(), leader);
    cluster.ticks(5);
    assert_eq!(cluster.group(lost).catching_up(), None);

    // Once more, and this time the empty member gets only a part.
    cluster.cut.push(behind);
    for i in 0..5u8 {
        cluster.propose(leader, &[b'x', i]);
    }
    cluster.pump();
    cluster.crash(leader, 0);
    cluster.lose_disk(lost, began);
    cluster.cut.clear();
    // The leader is elected by the member that is behind, before the
    // empty one hears of it.
    cluster.cut.push(lost);
    cluster.restart(leader);
    assert_eq!(cluster.elect(), leader);
    cluster.cut.clear();
    // Of what the leader sends the empty member, the first three
    // entries arrive, and nothing after them.
    cluster.hold = true;
    let mut part = None;
    'ticks: for _ in 0..40 {
        cluster.tick();
        while let Some(message) = cluster.network.pop_front() {
            if message.to == lost
                && message.get_msg_type() == MessageType::MsgAppend
                && message.entries.len() > 3
            {
                part = Some(message);
                break 'ticks;
            }
            let to = message.to;
            if cluster.node(to).group.is_some() {
                let _ = cluster.group(to).step(message);
                cluster.process(to);
            }
        }
    }
    let part = part.expect("an append with the log");
    (cluster, leader, lost, part)
}

#[test]
fn a_member_that_was_sent_a_part_of_the_log_has_not_caught_up() {
    let (mut cluster, leader, lost, mut part) = the_log_on_its_way(Began::Back);
    part.entries.truncate(3);
    cluster.group(lost).step(part).unwrap();
    cluster.process(lost);
    let held = cluster.group(lost).commit_index();
    let all = cluster.group(leader).commit_index();
    assert!(held > 0 && held < all, "{held} of {all}");
    assert_eq!(cluster.group(lost).catching_up(), Some(Began::Back));

    // The leader goes down. The member with a part of the log gives
    // no vote and asks for none, also after a restart.
    cluster.network.clear();
    cluster.hold = false;
    cluster.crash(leader, 0);
    let terms = cluster.leaders.len();
    cluster.ticks(100);
    assert_eq!(cluster.leader(), None);
    cluster.crash(lost, 0);
    cluster.restart(lost);
    assert_eq!(cluster.group(lost).catching_up(), Some(Began::Back));
    cluster.ticks(100);
    assert_eq!(cluster.leader(), None);
    assert_eq!(cluster.leaders.len(), terms);

    // With the member that led back, there is a majority that holds
    // the log: one of the two leads, and the third catches up.
    cluster.restart(leader);
    let leader = cluster.elect();
    assert_ne!(leader, lost);
    cluster.ticks(5);
    assert_eq!(cluster.group(lost).catching_up(), None);
    let last = cluster.node(leader).applied.last().cloned();
    assert_eq!(cluster.node(lost).applied.last().cloned(), last);
}

/// A leader that was just elected may know less to be committed than is:
/// the commit index it gives is at an entry of an earlier term until it has
/// committed one of its own. A member that holds the log up to there has not
/// caught up.
#[test]
fn a_commit_index_at_an_entry_of_an_earlier_term_is_not_enough() {
    let (mut cluster, leader, lost, mut part) = the_log_on_its_way(Began::Back);
    part.entries.truncate(3);
    part.commit = 3;
    assert!(part.entries[2].term < part.term);
    cluster.group(lost).step(part).unwrap();
    cluster.process(lost);
    assert_eq!(cluster.group(lost).commit_index(), 3);
    assert!(cluster.group(leader).commit_index() > 3);
    assert_eq!(cluster.group(lost).catching_up(), Some(Began::Back));
}

#[test]
fn a_member_has_not_caught_up_before_what_it_was_sent_is_on_the_disk() {
    let (mut cluster, leader, lost, mut part) = the_log_on_its_way(Began::Back);
    part.commit = cluster.group(leader).log().last_index();
    assert_eq!(part.entries.len() as u64, part.commit);
    cluster.group(lost).step(part).unwrap();
    assert!(!cluster.group(lost).take_caught_up(), "nothing is written");
    cluster.process(lost);
    assert_eq!(cluster.group(lost).catching_up(), None);
}

/// As with a commit index: a snapshot that ends at an entry of an earlier
/// term than that of the leader that sent it may end before something that
/// is committed.
#[test]
fn a_snapshot_that_ends_at_an_entry_of_an_earlier_term_is_not_enough() {
    let (mut cluster, first, lost) = behind_the_log(2);
    // More is committed behind the snapshot.
    cluster.propose(first, b"more");
    cluster.pump();
    cluster.crash(first, 0);
    cluster.lose_disk(lost, Began::Back);
    cluster.restart(first);
    let leader = cluster.elect();
    let term = cluster.group(leader).term();
    cluster.cut.clear();
    cluster.hold = true;
    let snapshot = |m: &Message| m.get_msg_type() == MessageType::MsgSnapshot;
    while !cluster.network.iter().any(snapshot) {
        cluster.tick();
        cluster.deliver_where(|m| !snapshot(m));
        cluster.pump();
    }
    let sent = taken(&mut cluster, snapshot);
    let (index, of) = {
        let mark = sent.get_snapshot().get_metadata();
        (mark.index, mark.term)
    };
    assert!(of < term && index < cluster.group(leader).commit_index());
    cluster.network.clear();
    cluster.deliver(sent);
    cluster.process(lost);
    assert_eq!(cluster.group(lost).log().last_index(), index);
    assert_eq!(cluster.group(lost).catching_up(), Some(Began::Back));
    // The rest of the log brings it there.
    cluster.hold = false;
    cluster.ticks(5);
    assert_eq!(cluster.group(lost).catching_up(), None);
}

/// A member that holds the log and misses the append that says what of it is
/// committed: the connection with it is another one now. The leader says it
/// again when the member answers the next heartbeat.
#[test]
fn a_member_that_misses_the_commit_index_is_told_it_on_the_next_connection() {
    let (mut cluster, leader, lost, mut part) = the_log_on_its_way(Began::Back);
    // All entries arrive, and what the leader says of them is of before
    // they were committed.
    let commit = cluster.group(leader).commit_index();
    assert_eq!(part.entries.len() as u64, commit);
    part.commit = 3;
    cluster.deliver(part);
    cluster.pump();
    cluster.deliver_where(|m| m.from == lost);
    cluster.pump();
    cluster.network.clear();
    assert_eq!(cluster.group(leader).matched(lost), Some(commit));
    assert_eq!(cluster.group(lost).catching_up(), Some(Began::Back));
    cluster.group(leader).unheard(lost);
    cluster.hold = false;
    cluster.ticks(5);
    assert_eq!(cluster.group(lost).commit_index(), commit);
    assert_eq!(cluster.group(lost).catching_up(), None);
}

#[test]
fn a_member_that_catches_up_records_the_leader_as_its_vote() {
    let (mut cluster, leader, _, lost) = behind_and_empty(1, Began::Join);
    cluster.restart(leader);
    assert_eq!(cluster.elect(), leader);
    cluster.ticks(5);
    let term = cluster.group(leader).term();
    assert_eq!(cluster.group(lost).voted, (term, leader));
    // The vote is on its disk: after a restart it is still given.
    cluster.crash(lost, 0);
    cluster.restart(lost);
    assert_eq!(cluster.group(lost).voted, (term, leader));
}

/// Takes the first queued message that `wanted` picks off the network.
fn taken(cluster: &mut Cluster, wanted: impl Fn(&Message) -> bool) -> Message {
    let at = cluster.network.iter().position(wanted);
    let at = at.expect("a message of the kind is on its way");
    cluster.network.remove(at).unwrap()
}

#[test]
fn a_leader_drops_what_a_member_answers_that_has_lost_its_log() {
    for began in [Began::Back, Began::Join] {
        let mut cluster = Cluster::new(3, 5);
        let leader = cluster.elect();
        let lost = (1..=3).find(|id| *id != leader).unwrap();
        for i in 0..5u8 {
            cluster.propose(leader, &[b'a', i]);
        }
        cluster.pump();
        let matched = cluster.group(leader).matched(lost).unwrap();
        assert_eq!(matched, 6);
        cluster.lose_disk(lost, began);

        // The leader sends the next entry, and the member, which holds
        // nothing, refuses it.
        cluster.hold = true;
        cluster.propose(leader, b"more");
        cluster.pump();
        let to_lost = move |m: &Message| m.to == lost;
        let append = taken(&mut cluster, |m| {
            m.to == lost && m.get_msg_type() == MessageType::MsgAppend
        });
        cluster.group(lost).step(append).unwrap();
        cluster.pump();
        let refusal = taken(&mut cluster, |m| {
            m.from == lost && m.get_msg_type() == MessageType::MsgAppendResponse
        });
        assert!(refusal.reject);
        assert_eq!(refusal.reject_hint, 0);
        cluster.network.retain(|m| !to_lost(m));

        // The leader does not take the answer, and sends nothing for it.
        let said = cluster.group(leader).step(refusal);
        let Err(StepError::Short(short)) = said else {
            panic!("{began:?}: {said:?}");
        };
        let term = cluster.group(leader).term();
        assert_eq!((short.from, short.term), (lost, term));
        assert_eq!((short.matched, short.ends), (matched, 0));
        cluster.pump();
        assert!(!cluster.network.iter().any(to_lost), "{began:?}");
        assert_eq!(cluster.group(leader).matched(lost), Some(matched));

        // Its next heartbeat tells the member, which stops.
        cluster.group(leader).tick();
        cluster.pump();
        let heartbeat = taken(&mut cluster, |m| {
            m.to == lost && m.get_msg_type() == MessageType::MsgHeartbeat
        });
        let end = cluster.group(lost).step(heartbeat);
        assert!(
            matches!(end, Err(StepError::Behind(_))),
            "{began:?}: {end:?}"
        );
    }
}

/// A leader, and a member whose log ends before the leader's log begins:
/// the leader has kept a snapshot and dropped the entries before it.
fn behind_the_log(seed: u64) -> (Cluster, u64, u64) {
    let mut cluster = Cluster::new(3, seed);
    let leader = cluster.elect();
    let behind = (1..=3).find(|id| *id != leader).unwrap();
    for i in 0..3u8 {
        cluster.propose(leader, &[b'a', i]);
    }
    cluster.pump();
    cluster.cut.push(behind);
    for i in 0..20u8 {
        cluster.propose(leader, &[b'b', i]);
    }
    cluster.pump();
    for id in 1..=3 {
        if id != behind {
            cluster.checkpoint(id);
        }
    }
    (cluster, leader, behind)
}

#[test]
fn a_snapshot_for_a_member_that_is_counted_waits_for_its_answer_to_a_heartbeat() {
    let (mut cluster, leader, behind) = behind_the_log(2);
    assert!(cluster.group(leader).matched(behind).unwrap() > 0);
    // It has answered on the connection of before.
    let answered = Message {
        from: behind,
        to: leader,
        term: cluster.group(leader).term(),
        msg_type: MessageType::MsgHeartbeatResponse.into(),
        ..Message::default()
    };
    cluster.group(leader).step(answered).unwrap();
    cluster.process(leader);
    assert!(!cluster.group(leader).holds_snapshot_for(behind));
    // The connection ended and there is a new one. What arrives first is
    // an entry, which the member refuses: its log ends before it.
    cluster.group(leader).unheard(behind);
    cluster.cut.clear();
    cluster.hold = true;
    cluster.network.clear();
    cluster.propose(leader, b"next");
    cluster.pump();
    let append = taken(&mut cluster, |m| {
        m.to == behind && m.get_msg_type() == MessageType::MsgAppend
    });
    cluster.network.clear();
    cluster.deliver(append);
    cluster.pump();
    let refusal = taken(&mut cluster, |m| {
        m.from == behind && m.get_msg_type() == MessageType::MsgAppendResponse
    });
    assert!(refusal.reject);
    cluster.deliver(refusal);
    cluster.pump();

    // The leader has nothing but a snapshot for the member, and holds it
    // back: it asks with a heartbeat first, at once.
    let snapshot = |m: &Message| m.get_msg_type() == MessageType::MsgSnapshot;
    assert_eq!(cluster.group(leader).snapshots_held(), 1);
    assert!(!cluster.network.iter().any(snapshot));
    let heartbeat = taken(&mut cluster, |m| {
        m.to == behind && m.get_msg_type() == MessageType::MsgHeartbeat
    });
    cluster.deliver(heartbeat);
    cluster.pump();
    let answer = taken(&mut cluster, |m| {
        m.from == behind && m.get_msg_type() == MessageType::MsgHeartbeatResponse
    });
    cluster.deliver(answer);
    cluster.pump();
    // The answer brings the snapshot, with no tick in between.
    assert!(cluster.network.iter().any(snapshot));
    assert_eq!(cluster.group(leader).snapshots_held(), 1);

    cluster.hold = false;
    cluster.ticks(3);
    let last = cluster.node(leader).last_applied();
    assert_eq!(cluster.node(behind).last_applied(), last);
    assert_eq!(cluster.group(leader).snapshots_held(), 1);
}

#[test]
fn an_answer_to_a_heartbeat_that_is_lost_is_made_up_for_by_the_next() {
    let (mut cluster, leader, behind) = behind_the_log(2);
    cluster.group(leader).unheard(behind);
    cluster.cut.clear();
    cluster.hold = true;
    cluster.network.clear();
    cluster.propose(leader, b"next");
    cluster.pump();
    let append = taken(&mut cluster, |m| {
        m.to == behind && m.get_msg_type() == MessageType::MsgAppend
    });
    cluster.deliver(append);
    cluster.pump();
    let refusal = taken(&mut cluster, |m| {
        m.from == behind && m.get_msg_type() == MessageType::MsgAppendResponse
    });
    cluster.deliver(refusal);
    cluster.pump();
    assert_eq!(cluster.group(leader).snapshots_held(), 1);
    // The heartbeat that asks is lost, and so is everything else.
    cluster.network.clear();
    cluster.hold = false;
    cluster.ticks(2);
    let last = cluster.node(leader).last_applied();
    assert_eq!(cluster.node(behind).last_applied(), last);
    assert_eq!(cluster.group(leader).snapshots_held(), 1);
}

#[test]
fn a_member_that_the_leader_counts_nothing_of_is_sent_its_snapshot_at_once() {
    let (mut cluster, leader, behind) = behind_the_log(2);
    // Another term: its leader has no answer of the member yet.
    cluster.crash(leader, 0);
    cluster.restart(leader);
    let leader = cluster.elect();
    assert_eq!(cluster.group(leader).matched(behind), Some(0));
    cluster.group(leader).unheard(behind);
    cluster.cut.clear();
    cluster.ticks(3);
    let last = cluster.node(leader).last_applied();
    assert_eq!(cluster.node(behind).last_applied(), last);
    assert_eq!(cluster.group(leader).snapshots_held(), 0);
}

/// A leader hands leadership to a member that holds the log, and goes on
/// asking when it was removed. If that member has lost its disk since, it
/// does not take it: it would vote for itself in a term in which it may
/// have voted for another.
#[test]
fn a_member_that_comes_back_empty_does_not_take_leadership_over() {
    for began in [Began::Back, Began::Join] {
        let mut cluster = Cluster::new(3, 5);
        let leader = cluster.elect();
        let heir = (1..=3).find(|id| *id != leader).unwrap();
        cluster.ticks(3);
        cluster.hold = true;
        cluster.group(leader).transfer_leader(heir);
        cluster.pump();
        let hand_over = taken(&mut cluster, |m| {
            m.to == heir && m.get_msg_type() == MessageType::MsgTimeoutNow
        });
        cluster.lose_disk(heir, began);
        cluster.deliver(hand_over);
        cluster.pump();
        let asks = |m: &Message| m.from == heir && m.get_msg_type() == MessageType::MsgRequestVote;
        assert!(!cluster.network.iter().any(asks), "{began:?}");
        assert_eq!(cluster.group(heir).log().hard_state().vote, 0, "{began:?}");
    }
}

#[test]
fn a_member_gives_its_vote_again_when_its_owner_has_recorded_that_it_caught_up() {
    let (mut cluster, leader, behind, lost) = behind_and_empty(2, Began::Back);
    cluster.node(lost).record_later = true;
    cluster.restart(leader);
    assert_eq!(cluster.elect(), leader);
    cluster.ticks(5);
    // It holds everything and takes entries, and is not asked again
    // whether it has caught up.
    assert!(cluster.node(lost).caught_up);
    assert_eq!(cluster.group(lost).catching_up(), Some(Began::Back));
    cluster.propose(leader, b"more");
    cluster.ticks(3);
    let last = cluster.node(leader).last_applied();
    assert_eq!(cluster.node(lost).last_applied(), last);
    // The other two are gone: with its vote one of them would do.
    cluster.crash(leader, 0);
    cluster.crash(behind, 0);
    cluster.restart(behind);
    cluster.ticks(100);
    assert_eq!(cluster.leader(), None);
    cluster.record(lost);
    cluster.elect();
}

/// A member without members holds everything there is and could not ask
/// to be elected: it has not caught up before it has been told that it is
/// one.
#[test]
fn a_member_that_knows_of_no_members_has_not_caught_up() {
    let mut cluster = Cluster::new(3, 4);
    let leader = cluster.elect();
    cluster.propose(leader, b"a");
    cluster.pump();
    let joins = cluster.join();
    cluster.node(joins).began = Some(Began::Join);
    cluster.group(joins).begin(Some(Began::Join));
    let change = ConfChange {
        step: Step::AddLearner,
        id: joins,
        context: Vec::new(),
    };
    // All of the log but the entry that adds the member, with a commit
    // index at its end.
    let index = cluster.group(leader).propose_conf(&change).unwrap();
    cluster.hold = true;
    let whole = |m: &Message| m.to == joins && m.entries.len() as u64 == index;
    while !cluster.network.iter().any(whole) {
        cluster.tick();
        cluster.pump();
        cluster.deliver_where(|m| !whole(m));
    }
    let mut part = taken(&mut cluster, whole);
    part.entries.pop();
    part.commit = index - 1;
    cluster.network.clear();
    cluster.hold = false;
    cluster.group(joins).step(part).unwrap();
    cluster.process(joins);
    assert_eq!(cluster.group(joins).commit_index(), index - 1);
    assert_eq!(cluster.group(joins).catching_up(), Some(Began::Join));
    // The entry says so, and nothing is written after it.
    cluster.ticks(5);
    assert!(cluster.group(joins).members().contains(joins));
    assert_eq!(cluster.group(joins).catching_up(), None);
}

#[test]
fn a_member_that_misses_the_last_commit_index_is_told_it_by_the_next_heartbeat() {
    let (mut cluster, leader, behind, lost) = behind_and_empty(5, Began::Back);
    cluster.restart(leader);
    cluster.cut.push(lost);
    assert_eq!(cluster.elect(), leader);
    cluster.cut.clear();
    let append = |m: &Message| m.to == lost && m.get_msg_type() == MessageType::MsgAppend;
    // It answers a heartbeat before it has the log: its appends are late.
    cluster.hold = true;
    for _ in 0..3 {
        cluster.tick();
        for _ in 0..5 {
            cluster.deliver_where(|m| !append(m));
            cluster.network.retain(|m| !append(m));
            cluster.pump();
        }
    }
    // Then the log comes, with a write that is not committed yet, and
    // after it the append that says it is: that one is dropped, once.
    cluster.cut.push(behind);
    let last = cluster.propose(leader, b"b");
    let says = |m: &Message| append(m) && m.entries.is_empty() && m.commit == last;
    let mut dropped = 0;
    for _ in 0..4 {
        cluster.tick();
        for _ in 0..8 {
            if dropped == 0 {
                dropped = cluster.network.iter().filter(|m| says(m)).count();
                cluster.network.retain(|m| !says(m));
            }
            cluster.deliver_where(|_| true);
            cluster.pump();
        }
    }
    assert_eq!(dropped, 1);
    // Nothing is lost any more, and nobody writes.
    cluster.cut.clear();
    cluster.hold = false;
    cluster.ticks(1000);
    assert_eq!(cluster.group(lost).commit_index(), last);
    assert_eq!(cluster.group(lost).catching_up(), None);
}

/// A leads term 1 with the vote of B, and nothing is committed. B loses
/// its disk, and C, which A does not reach, asks for votes in the same
/// term.
fn a_vote_that_was_lost(began: Option<Began>) -> Cluster {
    let (a, b, c) = (1, 2, 3);
    let mut cluster = Cluster::new(3, 5);
    cluster.hold = true;
    cluster.cut_links.push((a, c));
    cluster.group(a).campaign();
    let append = |m: &Message| m.get_msg_type() == MessageType::MsgAppend;
    while !cluster.node(a).is_leader() {
        cluster.pump();
        cluster.deliver_where(|m| !append(m));
    }
    cluster.pump();
    cluster.network.clear();
    assert_eq!(cluster.group(a).term(), 1);
    assert_eq!(cluster.group(a).commit_index(), 0);
    cluster.lose_disk(b, Began::Back);
    if began.is_none() {
        // A member that does not know that it came back.
        cluster.node(b).began = None;
        cluster.group(b).begin(None);
    }
    cluster.group(c).campaign();
    cluster
}

#[test]
fn a_member_that_lost_its_vote_gives_none_to_another_in_the_same_term() {
    let mut cluster = a_vote_that_was_lost(Some(Began::Back));
    // `Cluster::process` asserts that a term has one leader.
    for _ in 0..10 {
        cluster.pump();
        cluster.deliver_where(|m| m.from != 1 && m.to != 1);
    }
    assert!(!cluster.node(3).is_leader());
}

/// Should a member have voted twice in a term all the same, neither of
/// the two leaders goes on beside the other.
#[test]
fn of_two_leaders_of_a_term_each_stops_at_the_word_of_the_other() {
    let (a, b, c) = (1, 2, 3);
    let mut cluster = a_vote_that_was_lost(None);
    cluster.rivals = true;
    for _ in 0..10 {
        cluster.pump();
        cluster.deliver_where(|m| m.from != a && m.to != a);
    }
    assert!(cluster.node(a).is_leader() && cluster.node(c).is_leader());
    assert_eq!(cluster.group(a).term(), cluster.group(c).term());
    // The member between them takes what the one it follows sends, and
    // nothing of the other.
    cluster.cut_links.clear();
    cluster.network.clear();
    assert_eq!(cluster.group(b).leader(), c);
    for (leader, follows) in [(c, true), (a, false)] {
        cluster.group(leader).tick();
        cluster.pump();
        let to = |id: u64| {
            move |m: &Message| m.to == id && m.get_msg_type() == MessageType::MsgHeartbeat
        };
        let heartbeat = taken(&mut cluster, to(b));
        let said = cluster.group(b).step(heartbeat);
        let second = matches!(
            said,
            Err(StepError::SecondLeader { from, term: 1 }) if from == leader
        );
        assert!(said.is_ok() == follows && second != follows, "{said:?}");
        let other = a + c - leader;
        let heartbeat = taken(&mut cluster, to(other));
        let said = cluster.group(other).step(heartbeat);
        let rival = matches!(
            said,
            Err(StepError::Rival { from, term: 1 }) if from == leader
        );
        assert!(rival, "{said:?}");
        cluster.network.clear();
    }
}

/// Five members. One leads, and another has acknowledged an entry that
/// nobody else holds, and loses its disk. Two of the five stay away. The
/// member is told that it lost something, or is sent the log.
#[test]
fn a_member_that_lost_an_acknowledgement_of_what_is_not_committed_is_told() {
    let mut cluster = Cluster::new(5, 5);
    cluster.hold = true;
    let (a, b) = (1, 2);
    cluster.group(a).campaign();
    let append = |m: &Message| m.get_msg_type() == MessageType::MsgAppend;
    while !cluster.node(a).is_leader() {
        cluster.pump();
        cluster.deliver_where(|m| !append(m));
    }
    cluster.pump();
    cluster.deliver_where(|m| m.to == b);
    cluster.pump();
    cluster.deliver_where(|m| m.to == a);
    cluster.network.clear();
    assert_eq!(cluster.group(a).matched(b), Some(1));
    assert_eq!(cluster.group(a).commit_index(), 0);
    cluster.lose_disk(b, Began::Back);
    cluster.cut = vec![4, 5];
    cluster.reorders = true;
    for _ in 0..100 {
        cluster.tick();
        while let Some(message) = cluster.network.pop_front() {
            if message.to == b && message.get_msg_type() == MessageType::MsgHeartbeat {
                if let Err(StepError::Behind(_)) = cluster.group(b).step(message) {
                    return;
                }
            } else {
                cluster.deliver(message);
            }
            cluster.pump();
        }
    }
    assert_eq!(cluster.group(b).catching_up(), None);
}

/// A follower compares what its leader sends with what it has committed.
/// What is sent again late is the same; whatever differs ends the member.
#[test]
fn a_member_stops_when_its_leader_has_another_entry_than_it_has_committed() {
    let mut cluster = Cluster::new(3, 5);
    let leader = cluster.elect();
    let follower = (1..=3).find(|id| *id != leader).unwrap();
    for i in 0..5u8 {
        cluster.propose(leader, &[b'a', i]);
    }
    cluster.pump();
    cluster.tick();
    cluster.pump();
    let group = cluster.group(follower);
    let (term, commit) = (group.term(), group.commit_index());
    assert!(commit >= 5, "{commit}");
    let entry = |group: &Group, index: u64| {
        let stored = group.log().entry(index).expect("an entry that is held");
        let mut entry = raft::eraftpb::Entry::default();
        (entry.index, entry.term) = (index, stored.term);
        entry.data = stored.data.to_vec();
        entry
    };
    let late = |group: &Group| {
        let mut message = Message::default();
        message.set_msg_type(MessageType::MsgAppend);
        (message.from, message.to, message.term) = (leader, follower, term);
        (message.index, message.log_term) = (2, group.log().term(2).unwrap());
        message.commit = 3;
        message.entries = vec![entry(group, 3), entry(group, 4)];
        message
    };

    let same = late(group);
    group.step(same).unwrap();

    type Change = fn(&mut Message);
    let changes: [(Change, u64); 4] = [
        (|m| m.log_term += 1, 2),
        (|m| m.entries[1].term += 1, 4),
        (|m| m.entries[0].data = b"other".to_vec(), 3),
        (
            |m| {
                m.set_msg_type(MessageType::MsgSnapshot);
                m.entries.clear();
                let metadata = m.mut_snapshot().mut_metadata();
                (metadata.index, metadata.term) = (3, 9);
            },
            3,
        ),
    ];
    for (change, index) in changes {
        let mut message = late(group);
        change(&mut message);
        let said = match message.get_msg_type() {
            MessageType::MsgSnapshot => group.step_snapshot(message).map(|_| ()),
            _ => group.step(message),
        };
        let Err(StepError::Diverged(diverged)) = said else {
            panic!("{said:?}");
        };
        assert_eq!((diverged.from, diverged.term), (leader, term));
        assert_eq!((diverged.index, diverged.commit), (index, commit));
    }

    // Of a term that has passed nothing is taken, and nothing is said.
    let mut old = late(group);
    old.term -= 1;
    old.log_term += 1;
    assert!(!matches!(group.step(old), Err(StepError::Diverged(_))));
}

/// A member holds an entry that was never committed. The leader of a later
/// term has another one there, and a snapshot that ends at it. Until the
/// snapshot has reached the store, that still holds the entry of before,
/// which is not compared with the one of the leader.
#[test]
fn an_entry_that_a_snapshot_is_about_to_replace_is_not_compared() {
    let mut cluster = Cluster::new(3, 5);
    let leader = cluster.elect();
    let follower = (1..=3).find(|id| *id != leader).unwrap();
    cluster.propose(leader, b"first");
    cluster.pump();
    cluster.tick();
    cluster.pump();
    let group = cluster.group(follower);
    let (term, last) = (group.term(), group.log().last_index());
    assert_eq!(group.commit_index(), last);
    let index = last + 1;
    let append = |term: u64, before: (u64, u64), data: &[u8]| {
        let mut entry = raft::eraftpb::Entry::default();
        (entry.index, entry.term) = (index, term);
        entry.data = data.to_vec();
        let mut message = Message::default();
        message.set_msg_type(MessageType::MsgAppend);
        (message.from, message.to, message.term) = (leader, follower, term);
        (message.index, message.log_term) = before;
        message.commit = last;
        message.entries = vec![entry];
        message
    };
    let before = (last, group.log().term(last).unwrap());
    group
        .step(append(term, before, b"never committed"))
        .unwrap();
    cluster.process(follower);
    let group = cluster.group(follower);
    assert_eq!(group.log().last_index(), index);
    assert_eq!(group.commit_index(), last);

    let mut message = Message::default();
    message.set_msg_type(MessageType::MsgSnapshot);
    (message.from, message.to, message.term) = (leader, follower, term + 1);
    let metadata = message.mut_snapshot().mut_metadata();
    (metadata.index, metadata.term) = (index, term + 1);
    metadata.mut_conf_state().voters = vec![1, 2, 3];
    assert!(group.step_snapshot(message).unwrap());
    assert_eq!(group.commit_index(), index);
    let stored = group.log().entry(index).expect("the entry of before");
    assert_eq!(stored.term, term);

    let sent = append(term + 1, before, b"committed");
    group.same_log(&sent).unwrap();
    // The entry of before is another one than the snapshot ends at.
    let said = group.same_log(&append(term + 2, before, b"committed"));
    assert!(matches!(said, Err(StepError::Diverged(_))), "{said:?}");
}
