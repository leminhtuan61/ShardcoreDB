//! One member of the group of nodes that replicates one shard.
//!
//! [`Group`] wraps the consensus protocol (the Raft implementation of the
//! `raft` crate) for a group with fixed members, and turns it into plain
//! data in and plain data out. It reads no clock, sends nothing and writes
//! nothing; the caller does:
//!
//! * time passes when the caller says so, with [`Group::tick`];
//! * what peers sent goes in with [`Group::step`], writes for the shard
//!   with [`Group::propose`], and requests for a consistent read with
//!   [`Group::read_index`];
//! * [`Group::ready`] hands out what there is to do: records for the
//!   write-ahead log (appended to a buffer of the caller), messages for the
//!   peers, entries to apply to the shard, and answered read requests;
//! * [`Group::persisted`] tells the group that the records of a ready have
//!   reached the disk, and hands out the messages that had to wait for
//!   that;
//! * [`Group::applied`] tells it how far the shard has applied the entries.
//!
//! # Snapshots
//!
//! The group never holds the contents of a shard. A leader whose log no
//! longer holds what a member needs sends that member a message that names
//! the latest snapshot ([`Group::snapshot_made`]); the caller moves the
//! snapshot's contents itself, hands the message over only when the other
//! member's shard holds them ([`Group::step_snapshot`]), and tells the
//! leader how it went ([`Group::report_snapshot`]). The ready that follows
//! on the member that took it says so ([`Ready::snapshot`]) and has
//! written the snapshot's mark to the log.
//!
//! # Waiting for the disk
//!
//! Nothing here waits. A ready's records are in the caller's buffer and in
//! the [`ShardLog`]'s memory when [`Group::ready`] returns, and the caller
//! may take further readies before the first is on disk. What the protocol
//! must not do before a record is kept, it does not do before
//! [`Group::persisted`]:
//!
//! * A follower's answers (its vote, its acknowledgement of entries) are
//!   held back and returned by `persisted`.
//! * A leader sends new entries to its followers at once, in parallel with
//!   its own write. It counts itself towards the majority only after
//!   `persisted`.
//! * An entry is handed out to be applied only when it is committed and this
//!   member's own copy is on disk. So a leader whose followers were faster
//!   than its disk knows the entry to be committed, and tells the followers
//!   so, before it applies the entry itself.
//!
//! # Reads
//!
//! [`Group::read_index`] asks for the commit index at the time of the
//! request, confirmed by a majority to still be the leader's: a read that
//! waits until the shard has applied that index sees every write that was
//! acknowledged before the read was made. Only the leader takes such a
//! request; another member refuses it at once and names the leader it
//! knows.
//!
//! A request that was taken always gets one of two answers in a later
//! ready, never silence:
//!
//! * [`Ready::reads`]: the index, after a round of heartbeats that a
//!   majority answered. A leader that has not yet committed an entry of its
//!   own term cannot say what is committed; the request waits in the group
//!   for that first commit.
//! * [`Ready::reads_lost`]: this member stopped being the leader of the
//!   term it took the request in, so the request will not be answered. A
//!   leader that a majority no longer answers steps down within two
//!   election timeouts, so this bounds the wait.

use std::collections::VecDeque;

use bytes::Bytes;

use raft::eraftpb::{HardState as RaftHardState, MessageType};
use raft::{RawNode, ReadOnlyOption, SnapshotStatus, StateRole};

pub use raft::eraftpb::Message;

use crate::log::{ShardLog, plain_entry};
use crate::wal::{HardState, RecordWriter, SnapshotMark};

/// How a member of a group is set up.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupConfig {
    /// The id of this member; one of the members of the [`ShardLog`], and
    /// not 0.
    pub id: u64,
    /// A member that has heard nothing from a leader for this many ticks,
    /// plus a random number of ticks below the same, asks to be elected.
    pub election_ticks: usize,
    /// A leader sends a heartbeat every this many ticks.
    pub heartbeat_ticks: usize,
    /// Index of the last entry the shard has applied: where the snapshot
    /// ends that it was loaded from. Entries behind it are handed out to be
    /// applied.
    pub applied: u64,
    /// A message carries at most this many bytes of entries, but always at
    /// least one entry.
    pub max_message_bytes: u64,
    /// At most this many messages with entries are on their way to one
    /// follower at a time.
    pub max_inflight_messages: usize,
    /// Where the random part of the election timeout comes from. `None`:
    /// from the operating system, so that members started together do not
    /// time out together. `Some`: a sequence that follows from this seed
    /// alone, so that a test or a simulation can be repeated exactly; give
    /// every member a different one.
    pub election_seed: Option<u64>,
    /// A leader serves its shard's clients only while a majority of the
    /// members, itself included, has answered it within this many ticks;
    /// see [`Group::serving`]. More than a few heartbeat intervals, so that
    /// a late answer does not interrupt service, and not more than
    /// `election_ticks`.
    pub contact_ticks: usize,
    /// `true`: a ready carries the committed entries
    /// ([`Ready::committed`]). `false`: it only says how far the log is
    /// committed and may be applied ([`Ready::committed_to`]), and the
    /// caller takes the entries from [`Group::log`] when it applies them,
    /// as many at a time as it wants. After a restart, or on a member that
    /// was behind, the entries to apply are a long stretch of the log, and
    /// a ready that carried them would be a copy of it.
    pub committed_in_ready: bool,
}

impl GroupConfig {
    /// The settings of member `id` with the defaults for everything else:
    /// an election after 10 to 19 ticks of silence, a heartbeat every tick,
    /// nothing applied, 1 MiB of entries per message, 256 messages on
    /// their way, and committed entries handed out with the ready.
    pub fn new(id: u64) -> Self {
        Self {
            id,
            election_ticks: 10,
            heartbeat_ticks: 1,
            applied: 0,
            max_message_bytes: 1 << 20,
            max_inflight_messages: 256,
            election_seed: None,
            contact_ticks: 10,
            committed_in_ready: true,
        }
    }
}

/// What a member currently is in its group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// It follows a leader, or waits to hear from one.
    Follower,
    /// It asks the others whether they would vote for it, before it
    /// disturbs them with a new term.
    PreCandidate,
    /// It asks for votes in a new term.
    Candidate,
    /// It is the leader of its term.
    Leader,
}

/// A committed entry, to be applied to the shard. Entries are handed out
/// once each (again after a restart, from the snapshot on) and in index
/// order without gaps.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Committed {
    /// The index of the entry.
    pub index: u64,
    /// The term in which the entry was proposed.
    pub term: u64,
    /// What was proposed. Empty for the entry a new leader begins its term
    /// with; there is nothing to apply then, but the index counts. The
    /// bytes are those the log holds, shared and not copied.
    pub data: Bytes,
}

/// The answer to a [`Group::read_index`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Read {
    /// What the request was made with.
    pub context: u64,
    /// The read may be served once the shard has applied this index.
    pub index: u64,
}

/// What a member has to do next. See [`Group::ready`].
#[derive(Debug, Default)]
pub struct Ready {
    /// The number of this ready, for [`Group::persisted`]. Numbers ascend.
    pub number: u64,
    /// The snapshot that the log now begins behind: the one of the message
    /// that [`Group::step_snapshot`] took. The shard has applied the log up
    /// to its index; tell the group so with [`Group::applied`].
    pub snapshot: Option<SnapshotMark>,
    /// `true` if the records of this ready have to be synced to the disk
    /// before [`Group::persisted`] may be called for it: it has entries, or
    /// a new term or vote. Otherwise it has at most a new commit index,
    /// which a restart could also do without.
    pub must_sync: bool,
    /// `true` if the ready has a new term or vote, or a snapshot: what
    /// the protocol's safety rests on. A member that says something on the
    /// strength of a vote it can still lose may vote twice in a term. A
    /// caller that lets entries go without a sync, and with them what was
    /// acknowledged if the power fails, still syncs these.
    pub sync_state: bool,
    /// Messages to send now.
    pub messages: Vec<Message>,
    /// Entries to apply now, in this order; none with
    /// [`GroupConfig::committed_in_ready`] off.
    pub committed: Vec<Committed>,
    /// The index of the last entry that may be applied now, if this ready
    /// moved it: the entry is committed and in this member's log, and so
    /// are all before it.
    pub committed_to: Option<u64>,
    /// Read requests that were answered.
    pub reads: Vec<Read>,
    /// The contexts of read requests that will not be answered, because
    /// this member is no longer the leader of the term it took them in.
    pub reads_lost: Vec<u64>,
    /// The role of this member and the leader it knows (0 for none), if
    /// either has changed.
    pub role: Option<(Role, u64)>,
}

/// Why a message from a peer was not taken.
#[derive(Debug)]
pub enum StepError {
    /// It carries an entry that is not [plain](plain_entry). The members of
    /// a group are fixed, and entries carry nothing but their payload.
    Entry,
    /// It names a snapshot, which [`Group::step`] does not take, or it
    /// names none, which [`Group::step_snapshot`] does not take.
    Snapshot,
    /// The protocol refused it: it is not from a member of the group, or it
    /// is of a kind that peers do not send.
    Refused(raft::Error),
    /// It shows that this member has lost entries it had acknowledged; see
    /// [`Behind`]. The message was not handed to the protocol.
    Behind(Behind),
}

/// A leader counts entries as held by this member that its log does not
/// reach: the member acknowledged them once and has come back without them,
/// from a data directory that was emptied or put back from a copy, or after
/// a loss of what was written and not synced.
///
/// A heartbeat says so: it carries the commit index of the leader, or the
/// index up to which this member has acknowledged the leader's log if that
/// is lower. Neither can be beyond the end of this member's log unless the
/// log has lost its end. A member that went on would count towards
/// majorities with a log it does not hold, and could vote a second time in
/// a term it has voted in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Behind {
    /// The member that sent the heartbeat.
    pub from: u64,
    /// The term of that member.
    pub term: u64,
    /// The index the heartbeat says this member holds and is committed.
    pub commit: u64,
    /// The index of the last entry of this member's log.
    pub last_index: u64,
}

impl std::fmt::Display for Behind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "member {} (term {}) counts on this member to hold the log up to entry {}, and \
             its log ends at entry {}: this member has lost entries that it had acknowledged",
            self.from, self.term, self.commit, self.last_index
        )
    }
}

impl std::fmt::Display for StepError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Entry => write!(f, "the message carries an entry that is not a plain entry"),
            Self::Snapshot => write!(f, "the message is not of the kind for a snapshot"),
            Self::Refused(error) => write!(f, "the message was refused: {error}"),
            Self::Behind(behind) => behind.fmt(f),
        }
    }
}

impl std::error::Error for StepError {}

/// A proposal was not taken: this member is not the leader, the leader is
/// handing leadership over, or too much is waiting to be committed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dropped;

impl std::fmt::Display for Dropped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the proposal was dropped")
    }
}

impl std::error::Error for Dropped {}

/// A read request was not taken: this member is not the leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotLeader {
    /// The leader this member knows of, or 0 if it knows none.
    pub leader: u64,
}

impl std::fmt::Display for NotLeader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.leader {
            0 => write!(f, "not the leader; there is no leader"),
            leader => write!(f, "not the leader; the leader is member {leader}"),
        }
    }
}

impl std::error::Error for NotLeader {}

/// A logger that drops everything.
pub fn silent() -> slog::Logger {
    slog::Logger::root(slog::Discard, slog::o!())
}

/// A logger that writes warnings and errors to standard error, one line
/// each.
pub fn warnings_to_stderr() -> slog::Logger {
    struct Stderr;
    impl slog::Drain for Stderr {
        type Ok = ();
        type Err = slog::Never;
        fn log(
            &self,
            record: &slog::Record<'_>,
            _values: &slog::OwnedKVList,
        ) -> Result<(), slog::Never> {
            if record.level().is_at_least(slog::Level::Warning) {
                eprintln!("shardcoredb: replication: {}", record.msg());
            }
            Ok(())
        }
    }
    slog::Logger::root(Stderr, slog::o!())
}

/// A sequence of numbers that follows from its seed alone (SplitMix64).
#[derive(Clone, Debug)]
struct Sequence(u64);

impl Sequence {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// One member of the group that replicates a shard. See the
/// [module](self).
pub struct Group {
    raw: RawNode<ShardLog>,
    /// Messages that wait for the ready with this number to be persisted.
    held: VecDeque<(u64, Vec<Message>)>,
    /// The number of the last ready handed out.
    number: u64,
    election_ticks: usize,
    timeouts: Option<Sequence>,
    contact_ticks: u64,
    /// Ticks since this member started.
    now: u64,
    /// The other members, each with the tick at which it last answered
    /// this member as the leader of the current term, or voted for it in
    /// that term; `None` if it has not.
    heard: Vec<(u64, Option<u64>)>,
    /// The term `heard` is about.
    heard_term: u64,
    /// Read requests taken as the leader of `read_term`, in three stages:
    /// those that wait for the first commit of the term, those the protocol
    /// has and will answer, and those that are lost and not yet reported.
    reads_waiting: Vec<u64>,
    reads_asked: Vec<u64>,
    reads_lost: Vec<u64>,
    read_term: u64,
    committed_in_ready: bool,
    /// The term and the vote of the last hard state handed out.
    voted: (u64, u64),
}

impl Group {
    /// A member with the log `log`: an empty one for a member that starts
    /// for the first time, or what [`ShardLog::recover`] returned after a
    /// restart.
    ///
    /// The error says what is wrong with the settings, e.g. that the
    /// election timeout is not longer than the heartbeat interval.
    ///
    /// # Panics
    ///
    /// If `config.applied` is not the index the log begins behind, i.e. the
    /// shard's contents and the log do not belong together.
    pub fn new(
        config: &GroupConfig,
        log: ShardLog,
        logger: &slog::Logger,
    ) -> Result<Self, raft::Error> {
        assert_eq!(
            config.applied,
            log.base().index,
            "the shard has applied what the log begins behind"
        );
        let raft_config = raft::Config {
            id: config.id,
            election_tick: config.election_ticks,
            heartbeat_tick: config.heartbeat_ticks,
            applied: config.applied,
            max_size_per_msg: config.max_message_bytes,
            max_inflight_msgs: config.max_inflight_messages,
            // A leader that a majority does not answer steps down, and a
            // member that hears a leader does not vote against it.
            check_quorum: true,
            // A member that was cut off does not disturb the others with a
            // higher term when it comes back.
            pre_vote: true,
            // A read is confirmed by a majority, not by a clock.
            read_only_option: ReadOnlyOption::Safe,
            // A write goes to the leader, or it is refused.
            disable_proposal_forwarding: true,
            ..Default::default()
        };
        let others = log.voters().iter().filter(|voter| **voter != config.id);
        let heard = others.map(|voter| (*voter, None)).collect();
        let voted = (log.hard_state().term, log.hard_state().vote);
        let raw = RawNode::new(&raft_config, log, logger)?;
        let mut group = Self {
            raw,
            held: VecDeque::new(),
            number: 0,
            election_ticks: config.election_ticks,
            timeouts: config.election_seed.map(Sequence),
            contact_ticks: config.contact_ticks as u64,
            now: 0,
            heard,
            heard_term: 0,
            reads_waiting: Vec::new(),
            reads_asked: Vec::new(),
            reads_lost: Vec::new(),
            read_term: 0,
            committed_in_ready: config.committed_in_ready,
            voted,
        };
        group.draw_timeout();
        Ok(group)
    }

    /// The protocol draws a new election timeout whenever it starts to wait
    /// for a leader anew, from a source that cannot be seeded. Where a seed
    /// was given, the timeout is replaced here, after every call that can
    /// have made the protocol start to wait anew. The protocol does not look
    /// at its own choice before the call returns: it compares the timeout
    /// only at the start of a tick.
    fn draw_timeout(&mut self) {
        if let Some(timeouts) = &mut self.timeouts
            && self.raw.raft.election_elapsed == 0
        {
            let more = timeouts.next() % self.election_ticks as u64;
            self.raw
                .raft
                .set_randomized_election_timeout(self.election_ticks + more as usize);
        }
    }

    /// One unit of time has passed. The caller chooses how long that is.
    pub fn tick(&mut self) {
        self.now += 1;
        self.raw.tick();
        self.draw_timeout();
    }

    /// Takes a message that a peer sent.
    pub fn step(&mut self, message: Message) -> Result<(), StepError> {
        if message.get_msg_type() == MessageType::MsgSnapshot {
            return Err(StepError::Snapshot);
        }
        if !message.entries.iter().all(plain_entry) {
            return Err(StepError::Entry);
        }
        // What a member sends to the leader of its term, and only to it.
        let answers = match message.get_msg_type() {
            MessageType::MsgAppendResponse | MessageType::MsgHeartbeatResponse => true,
            MessageType::MsgRequestVoteResponse => !message.reject,
            _ => false,
        };
        let (from, term) = (message.from, message.term);
        // Before the protocol sees it: the protocol would take the term of
        // the message, and then fail on the commit index.
        let last_index = self.raw.raft.raft_log.last_index();
        if message.get_msg_type() == MessageType::MsgHeartbeat && message.commit > last_index {
            return Err(StepError::Behind(Behind {
                from,
                term,
                commit: message.commit,
                last_index,
            }));
        }
        let result = self.raw.step(message).map_err(StepError::Refused);
        if answers && result.is_ok() && term == self.raw.raft.term {
            if term != self.heard_term {
                self.heard_term = term;
                self.heard.iter_mut().for_each(|(_, at)| *at = None);
            }
            if let Some((_, at)) = self.heard.iter_mut().find(|(id, _)| *id == from) {
                *at = Some(self.now);
            }
        }
        self.draw_timeout();
        result
    }

    /// Proposes an entry with this payload, and returns the index it will
    /// have if it is committed. Only a leader takes proposals.
    ///
    /// That the proposal was taken does not mean that the entry will be
    /// committed: if the leader is replaced first, another entry may get
    /// the index. The entry was committed if a [`Committed`] with the index
    /// has the term this member had when it proposed.
    pub fn propose(&mut self, data: Vec<u8>) -> Result<u64, Dropped> {
        let result = self.raw.propose(Vec::new(), data);
        self.draw_timeout();
        match result {
            Ok(()) => Ok(self.raw.raft.raft_log.last_index()),
            Err(_) => Err(Dropped),
        }
    }

    /// Asks for an index that a read may be served at; see the
    /// [module](self). Only the leader takes the request; then the answer
    /// comes in a later ready, in [`Ready::reads`] or in
    /// [`Ready::reads_lost`], with the same `context`.
    ///
    /// Requests that are open at the same time need different contexts.
    pub fn read_index(&mut self, context: u64) -> Result<(), NotLeader> {
        self.settle_reads();
        if self.raw.raft.state != StateRole::Leader {
            return Err(NotLeader {
                leader: self.raw.raft.leader_id,
            });
        }
        self.read_term = self.raw.raft.term;
        if self.raw.raft.commit_to_current_term() {
            self.ask(context);
        } else {
            // The protocol would drop it. It is asked once the first entry
            // of the term is committed.
            self.reads_waiting.push(context);
        }
        Ok(())
    }

    /// Hands a read request to the protocol, as the leader that has
    /// committed in its term.
    fn ask(&mut self, context: u64) {
        let raft = &self.raw.raft;
        let before = (raft.pending_read_count(), raft.ready_read_count());
        self.raw.read_index(context.to_le_bytes().to_vec());
        let raft = &self.raw.raft;
        if (raft.pending_read_count(), raft.ready_read_count()) == before {
            // Dropped all the same. The caller is told so.
            self.reads_lost.push(context);
        } else {
            self.reads_asked.push(context);
        }
        self.draw_timeout();
    }

    /// Moves the read requests on: all of them are lost if this member is
    /// no longer the leader of the term it took them in; those that waited
    /// for the first commit of the term are asked once there is one.
    fn settle_reads(&mut self) {
        if self.reads_waiting.is_empty() && self.reads_asked.is_empty() {
            return;
        }
        let raft = &self.raw.raft;
        if raft.state != StateRole::Leader || raft.term != self.read_term {
            self.reads_lost.append(&mut self.reads_asked);
            self.reads_lost.append(&mut self.reads_waiting);
        } else if !self.reads_waiting.is_empty() && raft.commit_to_current_term() {
            for context in std::mem::take(&mut self.reads_waiting) {
                self.ask(context);
            }
        }
    }

    /// Takes the message with which a leader says that this member has to
    /// go on from a snapshot. To be called when the shard holds the
    /// contents of that snapshot, and not before: the protocol counts the
    /// log as applied up to the snapshot from here on.
    ///
    /// Returns `true` if the protocol goes on from the snapshot; the next
    /// ready then has it ([`Ready::snapshot`]). `false` if it does not,
    /// because its own log has got as far in the meantime or the message
    /// is not from the leader of its term. The shard's contents are then
    /// not those the protocol goes on from.
    pub fn step_snapshot(&mut self, message: Message) -> Result<bool, StepError> {
        if message.get_msg_type() != MessageType::MsgSnapshot {
            return Err(StepError::Snapshot);
        }
        let index = message.get_snapshot().get_metadata().index;
        let result = self.raw.step(message).map_err(StepError::Refused);
        self.draw_timeout();
        result?;
        let pending = self.raw.raft.snap();
        Ok(pending.is_some_and(|snapshot| snapshot.get_metadata().index == index))
    }

    /// As a member whose shard has lost its contents, asks the leader for
    /// a snapshot, whatever this member's log holds. Returns `false` if
    /// there is no leader to ask or the request is on its way.
    pub fn request_snapshot(&mut self) -> bool {
        let asked = self.raw.request_snapshot().is_ok();
        self.draw_timeout();
        asked
    }

    /// Tells the leader's side whether the snapshot it named for `to` has
    /// arrived there. Until then the protocol sends that member nothing
    /// else; after a failure it names a snapshot again.
    pub fn report_snapshot(&mut self, to: u64, arrived: bool) {
        let status = if arrived {
            SnapshotStatus::Finish
        } else {
            SnapshotStatus::Failure
        };
        self.raw.report_snapshot(to, status);
        self.draw_timeout();
    }

    /// A snapshot of the shard that ends at `mark` is kept, and can be
    /// sent to a member that needs it. Writes the log as it follows that
    /// snapshot; see [`ShardLog::checkpoint`].
    pub fn snapshot_made(&mut self, wal: &mut RecordWriter, out: &mut Vec<u8>, mark: SnapshotMark) {
        self.raw.mut_store().checkpoint(wal, out, mark);
    }

    /// The index at or above which a member needs a snapshot that this
    /// member does not have; see [`ShardLog::take_wanted`].
    pub fn snapshot_wanted(&self) -> Option<u64> {
        self.raw.store().take_wanted()
    }

    /// One unit of time has passed for a member that must not ask to be
    /// elected: its shard does not hold the contents the log goes on from.
    /// It forgets a leader it has not heard from within the election
    /// timeout, so that it can vote for another, and goes on waiting.
    pub fn tick_behind(&mut self) {
        self.now += 1;
        let raft = &mut self.raw.raft;
        let waited_out = raft.election_elapsed + 1 >= raft.randomized_election_timeout();
        if raft.state != StateRole::Leader && waited_out {
            let term = raft.term;
            raft.become_follower(term, 0);
        } else {
            self.raw.tick();
        }
        self.draw_timeout();
    }

    /// Asks to be elected now, without waiting for the election timeout.
    pub fn campaign(&mut self) {
        // The only error is that of a message a peer must not send.
        let _ = self.raw.campaign();
        self.draw_timeout();
    }

    /// Asks to be elected now, and to be voted for even by members that
    /// have heard from a leader within the election timeout and would
    /// ignore [`campaign`](Self::campaign). This is what a member does that
    /// leadership is handed to; a member that does it on its own takes
    /// leadership from a leader that may be alive.
    ///
    pub fn take_over(&mut self) {
        let raft = &mut self.raw.raft;
        if raft.state == StateRole::Leader {
            return;
        }
        if raft.state != StateRole::Follower {
            // The protocol takes the request only from a follower. A member
            // that asks for votes has not been answered, or it would lead;
            // it asks anew.
            let term = raft.term;
            raft.become_follower(term, 0);
        }
        let mut message = Message::default();
        message.set_msg_type(MessageType::MsgTimeoutNow);
        message.from = self.raw.raft.id;
        message.to = self.raw.raft.id;
        // Not an error: the message is one that peers send.
        let _ = self.raw.step(message);
        self.draw_timeout();
    }

    /// As the leader, asks `to` to take leadership over. Proposals are
    /// dropped until that has happened or an election timeout has passed.
    pub fn transfer_leader(&mut self, to: u64) {
        self.raw.transfer_leader(to);
        self.draw_timeout();
    }

    /// What there is to do, or `None` if there is nothing.
    ///
    /// The records to write are appended to `out` with `wal`, which says
    /// where in the write-ahead log `out` continues. The rest is in the
    /// [`Ready`]. The caller
    ///
    /// 1. sends [`Ready::messages`], which need not wait for anything;
    /// 2. applies [`Ready::committed`] and calls [`Group::applied`];
    /// 3. writes `out` to the disk (and syncs it, if [`Ready::must_sync`]),
    ///    then calls [`Group::persisted`] with [`Ready::number`] and sends
    ///    what that returns;
    /// 4. calls `ready` again, since each of these can make more to do.
    ///
    /// The caller need not wait for step 3 before it goes on with other
    /// calls, including `ready`. Step 3 is due for every ready, also for
    /// one that appended nothing to `out`: its messages still wait for
    /// what earlier readies appended.
    pub fn ready(&mut self, wal: &mut RecordWriter, out: &mut Vec<u8>) -> Option<Ready> {
        if !self.raw.has_ready() {
            // Read requests that can be asked now give the protocol
            // something to do; lost ones are reported without it.
            self.settle_reads();
            if !self.raw.has_ready() {
                if self.reads_lost.is_empty() {
                    return None;
                }
                return Some(Ready {
                    number: self.number,
                    reads_lost: std::mem::take(&mut self.reads_lost),
                    ..Ready::default()
                });
            }
        }
        // The only entries the protocol reads here are the committed ones
        // it hands out.
        self.raw.store().name_committed(!self.committed_in_ready);
        let mut ready = self.raw.ready();
        self.raw.store().name_committed(false);
        let log = self.raw.mut_store();
        let mut snapshot = None;
        let mut sync_state = !ready.snapshot().is_empty();
        if !ready.snapshot().is_empty() {
            let metadata = ready.snapshot().get_metadata();
            let mark = SnapshotMark {
                index: metadata.index,
                term: metadata.term,
            };
            log.install_snapshot(wal, out, mark);
            snapshot = Some(mark);
        }
        // The protocol has its own copy of the entries until they are
        // persisted; this one is the log's to keep.
        log.append(wal, out, ready.take_entries());
        if let Some(hard_state) = ready.hs() {
            log.set_hard_state(wal, out, from_raft(hard_state));
            let voted = (hard_state.term, hard_state.vote);
            sync_state |= voted != self.voted;
            self.voted = voted;
        }
        let number = ready.number();
        self.number = number;
        let held = ready.take_persisted_messages();
        if !held.is_empty() {
            self.held.push_back((number, held));
        }
        let mut committed = ready.take_committed_entries();
        let committed_to = committed.last().map(|entry| entry.index);
        if !self.committed_in_ready {
            committed.clear();
        }
        let mut result = Ready {
            number,
            snapshot,
            must_sync: ready.must_sync(),
            sync_state,
            messages: ready.take_messages(),
            committed: committed
                .into_iter()
                .map(|entry| Committed {
                    index: entry.index,
                    term: entry.term,
                    data: entry.data.into(),
                })
                .collect(),
            committed_to,
            reads: ready
                .take_read_states()
                .into_iter()
                .filter_map(|state| {
                    let context = state.request_ctx.as_slice().try_into().ok()?;
                    let context = u64::from_le_bytes(context);
                    // An answer to a request that was reported lost, or
                    // that was not made here, is not passed on.
                    let at = self.reads_asked.iter().position(|c| *c == context)?;
                    self.reads_asked.swap_remove(at);
                    Some(Read {
                        context,
                        index: state.index,
                    })
                })
                .collect(),
            reads_lost: Vec::new(),
            role: ready
                .ss()
                .map(|state| (role(state.raft_state), state.leader_id)),
        };
        self.raw.advance_append_async(ready);
        self.settle_reads();
        result.reads_lost = std::mem::take(&mut self.reads_lost);
        Some(result)
    }

    /// The records of the ready `number`, and of all readies before it, are
    /// on the disk. Returns the messages that waited for that, to be sent
    /// now.
    ///
    /// # Panics
    ///
    /// If no ready with this number was handed out.
    pub fn persisted(&mut self, number: u64) -> Vec<Message> {
        assert!(number <= self.number, "ready {number} was not handed out");
        self.raw.on_persist_ready(number);
        let mut messages = Vec::new();
        while let Some((_, held)) = self.held.pop_front_if(|(of, _)| *of <= number) {
            messages.extend(held);
        }
        messages
    }

    /// The shard has applied the entries up to and including `index`.
    pub fn applied(&mut self, index: u64) {
        self.raw.advance_apply_to(index);
    }

    /// Drops the log's entries up to and including `index` from memory; see
    /// [`ShardLog::compact`].
    pub fn compact(&mut self, index: u64) {
        self.raw.mut_store().compact(index);
    }

    /// The index of the last entry the protocol counts as applied.
    pub fn applied_index(&self) -> u64 {
        self.raw.raft.raft_log.applied
    }

    /// The id of this member.
    pub fn id(&self) -> u64 {
        self.raw.raft.id
    }

    /// What this member currently is.
    pub fn role(&self) -> Role {
        role(self.raw.raft.state)
    }

    /// The leader this member knows of, or 0.
    pub fn leader(&self) -> u64 {
        self.raw.raft.leader_id
    }

    /// The member this leader is handing leadership to, if it is doing so.
    pub fn transferring(&self) -> Option<u64> {
        self.raw.raft.lead_transferee
    }

    /// `true` if this member can serve its shard's clients:
    ///
    /// * it is the leader and is not handing leadership over;
    /// * the shard has applied an entry of the current term, so that it
    ///   holds every write that was acknowledged in an earlier term;
    /// * it is [in contact](Self::in_contact) with a majority.
    ///
    /// The last is not needed for correctness: a leader that is cut off
    /// commits nothing and gets no read confirmed. It is what makes such a
    /// leader say so after [`GroupConfig::contact_ticks`], long before it
    /// gives leadership up, so that clients look elsewhere.
    pub fn serving(&self) -> bool {
        let raft = &self.raw.raft;
        raft.state == StateRole::Leader
            && raft.lead_transferee.is_none()
            && raft.apply_to_current_term()
            && self.in_contact()
    }

    /// `true` if a majority of the members, this one included, has
    /// answered this member as the leader of the current term within the
    /// last [`GroupConfig::contact_ticks`] ticks, or voted for it within
    /// that time.
    pub fn in_contact(&self) -> bool {
        let raft = &self.raw.raft;
        if raft.state != StateRole::Leader || self.heard_term != raft.term {
            // A group of one has nobody to hear from.
            return raft.state == StateRole::Leader && self.heard.is_empty();
        }
        let recent = |at: &Option<u64>| at.is_some_and(|at| self.now - at <= self.contact_ticks);
        let answered = self.heard.iter().filter(|(_, at)| recent(at)).count();
        // With this member: more than half of all members.
        2 * (answered + 1) > self.heard.len() + 1
    }

    /// For a member that is not the leader: the number of ticks since it
    /// last heard from a leader, or since it began to wait for one.
    pub fn silence(&self) -> usize {
        self.raw.raft.election_elapsed
    }

    /// The current term.
    pub fn term(&self) -> u64 {
        self.raw.raft.term
    }

    /// Index of the last entry known to be committed.
    pub fn commit_index(&self) -> u64 {
        self.raw.raft.raft_log.committed
    }

    /// Number of ticks without a leader after which this member asks to be
    /// elected, as drawn for the current wait.
    pub fn election_timeout(&self) -> usize {
        self.raw.raft.randomized_election_timeout()
    }

    /// The log of this member. It holds what was handed to
    /// [`Group::ready`]'s buffer, whether or not that is on disk yet.
    pub fn log(&self) -> &ShardLog {
        self.raw.store()
    }
}

fn role(state: StateRole) -> Role {
    match state {
        StateRole::Follower => Role::Follower,
        StateRole::PreCandidate => Role::PreCandidate,
        StateRole::Candidate => Role::Candidate,
        StateRole::Leader => Role::Leader,
    }
}

fn from_raft(state: &RaftHardState) -> HardState {
    HardState {
        term: state.term,
        vote: state.vote,
        commit: state.commit,
    }
}

#[cfg(test)]
pub(crate) mod tests;
