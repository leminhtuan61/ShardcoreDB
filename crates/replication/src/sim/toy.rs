//! A small replicated protocol to try the simulation on: leader election
//! and log replication in the manner of Raft, without snapshots and with
//! a fixed group.
//!
//! A node keeps its term, its vote and its entries in one segment of a
//! write-ahead log ([`wal`](crate::wal)) on the simulated disk and reads
//! it back when it starts, so a run also puts the recovery code in front
//! of torn tails. Nothing that tells another node what this node holds
//! (a vote, an acknowledgement, the leader's own count) leaves before the
//! sync that covers it has completed.
//!
//! [`Bug`] switches one rule of the protocol off, to see whether the
//! checks notice.

use std::collections::{BTreeSet, VecDeque};

use crate::wal::{EntryRef, HardState, Identity, RecordWriter, Replay, SegmentHeader};

use super::{Boot, EntryId, Input, KvStore, Node, NodeId, Now, Output, Replica, Rng, View};

const FILE: &str = "wal";
/// Ticks without a sign of a leader after which a node asks for votes;
/// each node adds a random number of ticks below this.
const ELECTION_TICKS: u64 = 10;
/// Most entries in one message.
const BATCH: usize = 8;

/// A rule of the protocol that a node leaves out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bug {
    /// None: the protocol as it should be.
    None,
    /// A node votes for every candidate that asks, also when it has voted
    /// for another in the same term.
    DoubleVote,
    /// A node votes for a candidate whose log is behind its own.
    StaleVote,
    /// A follower takes entries without checking that its log agrees with
    /// the leader's on the entry before them.
    SkipPrevCheck,
    /// A node applies entries as soon as it holds them, committed or not.
    ApplyUncommitted,
    /// A node does not wait for its disk: votes and acknowledgements
    /// leave, and the leader counts itself, before the sync.
    AckBeforeSync,
}

/// The settings of the toy nodes.
#[derive(Clone, Copy, Debug)]
pub struct ToyConfig {
    /// The tick interval the simulation runs with, in milliseconds.
    pub tick_ms: u64,
    /// The rule to leave out.
    pub bug: Bug,
}

#[derive(Clone, Debug)]
pub enum Message {
    RequestVote {
        term: u64,
        last_index: u64,
        last_term: u64,
    },
    Vote {
        term: u64,
        granted: bool,
    },
    Append {
        term: u64,
        prev_index: u64,
        prev_term: u64,
        entries: Vec<(u64, Vec<u8>)>,
        commit: u64,
    },
    AppendReply {
        term: u64,
        success: bool,
        /// On success the last index the follower is known to hold; on
        /// failure the highest index worth trying next.
        index: u64,
    },
}

#[derive(Clone, Debug)]
enum Role {
    Follower,
    Candidate { votes: BTreeSet<NodeId> },
    Leader { next: Vec<u64>, matched: Vec<u64> },
}

#[derive(Clone, Debug)]
struct Entry {
    term: u64,
    data: Vec<u8>,
}

pub struct Toy {
    id: NodeId,
    nodes: usize,
    config: ToyConfig,
    rng: Rng,
    /// The node has given up and handles nothing.
    halted: bool,

    term: u64,
    vote: Option<NodeId>,
    /// The entry with index `i` is `log[i - 1]`.
    log: Vec<Entry>,
    commit: u64,
    role: Role,
    store: KvStore,

    last_tick_ms: u64,
    election_elapsed: u64,
    election_timeout: u64,

    writer: RecordWriter,
    file_len: u64,
    /// The term or the vote changed since they were last written.
    dirty_state: bool,
    /// The first entry that is not written yet.
    dirty_from: Option<u64>,
    /// Number of the last batch handed to the disk, and of the last whose
    /// sync has completed.
    issued: u64,
    synced: u64,
    /// The batches on their way, with the last index of the log when each
    /// was issued.
    batches: VecDeque<(u64, u64)>,
    /// The last index that is known to be on the disk.
    synced_last: u64,
    /// Messages of this step, and messages waiting for a batch.
    outbox: Vec<(NodeId, Message)>,
    held: VecDeque<(u64, NodeId, Message)>,
}

impl Toy {
    pub fn store(&self) -> &KvStore {
        &self.store
    }

    fn last_index(&self) -> u64 {
        self.log.len() as u64
    }

    fn term_at(&self, index: u64) -> u64 {
        match index {
            0 => 0,
            _ => self
                .log
                .get(index as usize - 1)
                .map_or(0, |entry| entry.term),
        }
    }

    fn is_leader(&self) -> bool {
        matches!(self.role, Role::Leader { .. })
    }

    fn peers(&self) -> impl Iterator<Item = NodeId> + use<> {
        let id = self.id;
        (0..self.nodes).filter(move |&node| node != id)
    }

    fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
        self.election_timeout = ELECTION_TICKS + self.rng.below(ELECTION_TICKS);
    }

    fn append(&mut self, term: u64, data: Vec<u8>) {
        self.log.push(Entry { term, data });
        let index = self.last_index();
        self.dirty_from = Some(self.dirty_from.map_or(index, |from| from.min(index)));
    }

    /// Drops the entries from `index` on.
    fn truncate(&mut self, index: u64) {
        self.log.truncate(index as usize - 1);
        self.synced_last = self.synced_last.min(index - 1);
        for (_, last) in &mut self.batches {
            *last = (*last).min(index - 1);
        }
        self.dirty_from = Some(self.dirty_from.map_or(index, |from| from.min(index)));
    }

    fn become_follower(&mut self, term: u64) {
        if term > self.term {
            self.term = term;
            self.vote = None;
            self.dirty_state = true;
        }
        self.role = Role::Follower;
        self.reset_election_timer();
    }

    fn campaign(&mut self) {
        self.term += 1;
        self.vote = Some(self.id);
        self.dirty_state = true;
        self.role = Role::Candidate {
            votes: BTreeSet::from([self.id]),
        };
        self.reset_election_timer();
        let message = Message::RequestVote {
            term: self.term,
            last_index: self.last_index(),
            last_term: self.term_at(self.last_index()),
        };
        for peer in self.peers() {
            self.outbox.push((peer, message.clone()));
        }
        self.count_votes();
    }

    fn count_votes(&mut self) {
        let Role::Candidate { votes } = &self.role else {
            return;
        };
        if votes.len() * 2 <= self.nodes {
            return;
        }
        self.role = Role::Leader {
            next: vec![self.last_index() + 1; self.nodes],
            matched: vec![0; self.nodes],
        };
        // An entry of the new term, so that everything before it can be
        // committed.
        self.append(self.term, Vec::new());
        self.broadcast();
    }

    fn broadcast(&mut self) {
        for peer in self.peers() {
            self.send_entries(peer);
        }
    }

    fn send_entries(&mut self, to: NodeId) {
        let Role::Leader { next, .. } = &self.role else {
            return;
        };
        let prev_index = next[to] - 1;
        let entries = self.log[prev_index as usize..]
            .iter()
            .take(BATCH)
            .map(|entry| (entry.term, entry.data.clone()))
            .collect();
        let message = Message::Append {
            term: self.term,
            prev_index,
            prev_term: self.term_at(prev_index),
            entries,
            commit: self.commit,
        };
        self.outbox.push((to, message));
    }

    fn tick(&mut self, now: Now) {
        // After a stall more than one tick is due.
        let ticks =
            (now.monotonic_ms.saturating_sub(self.last_tick_ms) / self.config.tick_ms).max(1);
        self.last_tick_ms = now.monotonic_ms;
        if self.is_leader() {
            self.broadcast();
            return;
        }
        self.election_elapsed += ticks;
        if self.election_elapsed >= self.election_timeout {
            self.campaign();
        }
    }

    fn receive(&mut self, from: NodeId, message: Message) {
        match message {
            Message::RequestVote {
                term,
                last_index,
                last_term,
            } => {
                if term > self.term {
                    self.become_follower(term);
                }
                let mine = (self.term_at(self.last_index()), self.last_index());
                let free =
                    self.vote.is_none_or(|vote| vote == from) || self.config.bug == Bug::DoubleVote;
                let current = (last_term, last_index) >= mine || self.config.bug == Bug::StaleVote;
                let granted = term == self.term && free && current;
                if granted {
                    if self.vote != Some(from) {
                        self.vote = Some(from);
                        self.dirty_state = true;
                    }
                    self.election_elapsed = 0;
                }
                let term = self.term;
                self.outbox.push((from, Message::Vote { term, granted }));
            }
            Message::Vote { term, granted } => {
                if term > self.term {
                    self.become_follower(term);
                }
                if term == self.term
                    && granted
                    && let Role::Candidate { votes } = &mut self.role
                {
                    votes.insert(from);
                    self.count_votes();
                }
            }
            Message::Append {
                term,
                prev_index,
                prev_term,
                entries,
                commit,
            } => {
                if term < self.term {
                    let reply = Message::AppendReply {
                        term: self.term,
                        success: false,
                        index: 0,
                    };
                    self.outbox.push((from, reply));
                    return;
                }
                self.become_follower(term);
                let agrees =
                    self.term_at(prev_index) == prev_term || self.config.bug == Bug::SkipPrevCheck;
                if prev_index > self.last_index() || !agrees {
                    let reply = Message::AppendReply {
                        term,
                        success: false,
                        index: self.last_index().min(prev_index.saturating_sub(1)),
                    };
                    self.outbox.push((from, reply));
                    return;
                }
                let last_new = prev_index + entries.len() as u64;
                for (at, (entry_term, data)) in entries.into_iter().enumerate() {
                    let index = prev_index + 1 + at as u64;
                    if index <= self.last_index() {
                        if self.term_at(index) == entry_term {
                            continue;
                        }
                        self.truncate(index);
                    }
                    self.append(entry_term, data);
                }
                self.commit = self.commit.max(commit.min(last_new));
                let reply = Message::AppendReply {
                    term,
                    success: true,
                    index: last_new,
                };
                self.outbox.push((from, reply));
            }
            Message::AppendReply {
                term,
                success,
                index,
            } => {
                if term > self.term {
                    self.become_follower(term);
                }
                let last = self.last_index();
                let Role::Leader { next, matched } = &mut self.role else {
                    return;
                };
                if term != self.term {
                    return;
                }
                if success {
                    matched[from] = matched[from].max(index);
                    next[from] = next[from].max(matched[from] + 1);
                    if next[from] <= last {
                        self.send_entries(from);
                    }
                } else {
                    let retry = next[from]
                        .saturating_sub(1)
                        .min(index + 1)
                        .max(matched[from] + 1);
                    // Nothing new to try: the next tick sends again.
                    if retry < next[from] {
                        next[from] = retry;
                        self.send_entries(from);
                    }
                }
            }
        }
    }

    /// As the leader: commits what a majority holds on disk.
    fn advance_commit(&mut self) {
        let Role::Leader { matched, .. } = &self.role else {
            return;
        };
        let mut held = matched.clone();
        held[self.id] = self.synced_last;
        held.sort_unstable();
        // The highest index that more than half of the nodes hold.
        let index = held[(self.nodes - 1) / 2];
        if index > self.commit && self.term_at(index) == self.term {
            self.commit = index;
        }
    }

    fn apply(&mut self, out: &mut Output<Message>) {
        let target = match self.config.bug {
            Bug::ApplyUncommitted => self.last_index(),
            _ => self.commit.min(self.last_index()),
        };
        while self.store.applied() < target {
            let index = self.store.applied() + 1;
            let entry = &self.log[index as usize - 1];
            if self.store.apply(index, &entry.data).is_err() {
                out.exit();
                self.halted = true;
                return;
            }
            out.applied(index, EntryId::of(entry.term, &entry.data));
        }
    }

    /// Hands what changed in this step to the disk, and the messages of
    /// this step to the network or to the queue behind the disk.
    fn finish(&mut self, out: &mut Output<Message>) {
        if self.dirty_state || self.dirty_from.is_some() {
            let mut bytes = Vec::new();
            if let Some(from) = self.dirty_from.take() {
                let entries = self.log[from as usize - 1..].iter().map(|entry| EntryRef {
                    term: entry.term,
                    kind: 0,
                    data: &entry.data,
                });
                self.writer.entries(&mut bytes, from, entries);
            }
            if std::mem::take(&mut self.dirty_state) {
                let state = HardState {
                    term: self.term,
                    vote: self.vote.map_or(0, |vote| vote as u64 + 1),
                    commit: self.commit,
                };
                self.writer.hard_state(&mut bytes, state);
            }
            self.issued += 1;
            let len = bytes.len() as u64;
            out.write(self.issued * 2, FILE, self.file_len, bytes);
            out.sync(self.issued * 2 + 1, FILE);
            self.file_len += len;
            self.batches.push_back((self.issued, self.last_index()));
        }
        if self.config.bug == Bug::AckBeforeSync {
            self.synced_last = self.last_index();
        }
        self.advance_commit();
        self.apply(out);
        let wait = self.issued > self.synced && self.config.bug != Bug::AckBeforeSync;
        for (to, message) in self.outbox.drain(..) {
            if wait {
                self.held.push_back((self.issued, to, message));
            } else {
                out.send(to, message);
            }
        }
    }

    fn storage(&mut self, token: u64, failed: bool, out: &mut Output<Message>) {
        if failed {
            // The file is in a state the node does not know: start over
            // from what the disk holds.
            self.halted = true;
            out.exit();
            return;
        }
        if token.is_multiple_of(2) {
            return;
        }
        self.synced = token / 2;
        while let Some(&(batch, last)) = self.batches.front() {
            if batch > self.synced {
                break;
            }
            self.batches.pop_front();
            self.synced_last = self.synced_last.max(last);
        }
        while let Some((batch, _, _)) = self.held.front() {
            if *batch > self.synced {
                break;
            }
            if let Some((_, to, message)) = self.held.pop_front() {
                out.send(to, message);
            }
        }
    }
}

impl Replica for Toy {
    fn view(&self) -> View {
        View {
            term: self.term,
            leader: self.is_leader(),
            first_index: 1,
            last_index: self.last_index(),
            commit: self.commit,
        }
    }

    fn entry(&self, index: u64) -> Option<EntryId> {
        let entry = self.log.get(index.checked_sub(1)? as usize)?;
        Some(EntryId::of(entry.term, &entry.data))
    }

    fn state_digest(&self) -> u64 {
        self.store.digest()
    }
}

impl Node for Toy {
    type Message = Message;
    type Config = ToyConfig;

    fn start(boot: Boot<'_, ToyConfig>, out: &mut Output<Message>) -> Self {
        let identity = Identity {
            cluster: 1,
            node: boot.id as u64 + 1,
            shard: 0,
            shards: 1,
        };
        let mut node = Self {
            id: boot.id,
            nodes: boot.nodes,
            config: *boot.config,
            rng: Rng::new(boot.seed),
            halted: false,
            term: 0,
            vote: None,
            log: Vec::new(),
            commit: 0,
            role: Role::Follower,
            store: KvStore::new(),
            last_tick_ms: boot.now.monotonic_ms,
            election_elapsed: 0,
            election_timeout: 0,
            writer: RecordWriter::new(0),
            file_len: 0,
            dirty_state: false,
            dirty_from: None,
            // The first batch is what this function hands to the disk.
            issued: 1,
            synced: 0,
            batches: VecDeque::new(),
            synced_last: 0,
            outbox: Vec::new(),
            held: VecDeque::new(),
        };
        node.reset_election_timer();

        let mut replay = Replay::new(identity);
        match boot
            .disk
            .read(FILE)
            .map(|bytes| (bytes.len(), replay.segment(bytes)))
        {
            Some((len, Ok(report))) => {
                // What follows the last valid record is what a crash left
                // of a write: cut it off.
                if report.valid_len < len {
                    out.truncate(0, FILE, report.valid_len as u64);
                }
                node.writer = RecordWriter::new(report.chain);
                node.file_len = report.valid_len as u64;
                let state = replay.into_state();
                if let Some(hard) = state.hard_state() {
                    node.term = hard.term;
                    node.vote = hard.vote.checked_sub(1).map(|vote| vote as NodeId);
                    node.commit = hard.commit;
                }
                node.log = state
                    .entries()
                    .map(|(_, entry)| Entry {
                        term: entry.term,
                        data: entry.data.to_vec(),
                    })
                    .collect();
                node.commit = node.commit.min(node.last_index());
            }
            // No file, or one whose header never reached the disk: nothing
            // was ever promised to anyone.
            None | Some((_, Err(crate::wal::ReplayError::Header(_)))) => {
                let header = SegmentHeader {
                    identity,
                    sequence: 0,
                    first_index: 1,
                };
                let mut bytes = Vec::new();
                node.writer = RecordWriter::new(header.encode(&mut bytes));
                node.file_len = bytes.len() as u64;
                out.truncate(0, FILE, 0);
                out.write(0, FILE, 0, bytes);
            }
            Some((_, Err(_))) => {
                node.halted = true;
                out.exit();
                return node;
            }
        }
        // What was read may be in the page cache only. It counts once it
        // is synced.
        out.sync(3, FILE);
        node.batches.push_back((1, node.last_index()));
        if node.config.bug == Bug::AckBeforeSync {
            node.synced_last = node.last_index();
        }
        node.apply(out);
        node
    }

    fn step(&mut self, now: Now, input: Input<Message>, out: &mut Output<Message>) {
        if self.halted {
            return;
        }
        match input {
            Input::Tick => self.tick(now),
            Input::Receive { from, message } => self.receive(from, message),
            Input::Storage { token, result } => self.storage(token, result.is_err(), out),
            Input::Propose(payload) => {
                if self.is_leader() {
                    self.append(self.term, payload);
                    self.broadcast();
                }
            }
        }
        if !self.halted {
            self.finish(out);
        }
    }
}
