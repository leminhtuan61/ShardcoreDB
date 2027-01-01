//! One member of the group of nodes that replicates one shard.
//!
//! [`Group`] wraps the consensus protocol (the Raft implementation of the
//! `raft` crate) and turns it into plain data in and plain data out. It
//! reads no clock, sends nothing and writes nothing; the caller does:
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
//! # A member that is behind
//!
//! A leader that has no answer yet from a member in its term does not
//! know where that member's log ends. It sends the member the entries
//! behind its guess, up to [`GroupConfig::max_message_bytes`] of them, and
//! waits for the answer. Because the entries may have been lost on the
//! way, the protocol sends them again whenever the member answers a
//! heartbeat. A leader sends heartbeats not only at its ticks: every
//! request for a consistent read asks the members with one of its own. A
//! member that has come back answers them at once, while its answer to the
//! entries waits for its disk, so a leader whose clients read would send
//! the same entries once per batch of reads, hundreds of times before the
//! first answer to them, and do little else meanwhile.
//!
//! [`Group::step`] therefore lets the answer to a heartbeat have the
//! entries sent again at most once per tick and member. The other answers
//! of that tick do what they are for (they confirm reads and say that the
//! member is there), and the leader goes on waiting. An answer to the
//! entries themselves is not held back: it says where the logs agree, and
//! what follows it is sent at once.
//!
//! # What is under way
//!
//! The protocol sends a follower the entries behind those it has sent
//! already without waiting for the answers, and limits how many messages
//! may be under way ([`GroupConfig::max_inflight_messages`]). With small
//! entries that is little. With messages of the longest kind it is far more
//! than a connection takes: one answer could then make the leader read
//! hundreds of megabytes from its log in one call, most of which the
//! connection drops, with the heartbeats among them, and which is sent
//! again later.
//!
//! So there is a limit in bytes as well,
//! [`GroupConfig::max_under_way_bytes`]: a follower for which that much or
//! more is under way is sent no entries. The message that reaches the limit
//! still goes, however long it is, so a follower for which nothing is under
//! way is always sent something.
//!
//! **Nothing is counted up and down.** What is under way to a follower
//! ([`Group::under_way`]) is the stretch of the log between the last entry
//! it has acknowledged and the last one it was sent, both of which the
//! protocol keeps. Whatever moves one of them gives back what is no longer
//! under way: an answer, a refusal, a change of the leader, a snapshot.
//! Three things the protocol does not see, and is told
//! ([`Group::unreachable`]): that the connection was lost, that it was
//! replaced, and that entries were dropped for want of room. It then goes
//! back to the last acknowledged entry and sends one message to find out
//! where the follower's log ends.
//!
//! A follower at the limit is sent nothing that it could refuse, so entries
//! that were lost in any other way would never be noticed. If it has
//! acknowledged nothing for ten election timeouts, the leader takes the
//! entries for lost. That is long, because entries that are only late must
//! not be taken for lost: they would be sent again behind those that are
//! still on their way, and on a connection that is full already, where that
//! makes the next ones late too. And it can be long, because nothing that
//! is known to lose entries is left to it.
//!
//! Heartbeats and votes are not entries and are never held back, and
//! neither are the pieces of a snapshot, of which the owner sends one at a
//! time.
//!
//! # A member that comes back without its log
//!
//! A member whose data directory was emptied and that is started under
//! its id has forgotten what it acknowledged and whom it voted for. Three
//! things keep it from doing harm with that:
//!
//! * A heartbeat carries how far its leader counts on the member, and a
//!   member whose log does not reach that far stops ([`Behind`]).
//! * A leader takes care that the heartbeat gets there before anything that
//!   would fill the member up again. A refusal of entries that says the
//!   member's log ends before what it has acknowledged in this term is
//!   dropped ([`Short`]); an answer that arrives behind a later one looks
//!   the same, so nothing is said about it. And a snapshot for a member
//!   that the leader counts entries of waits until the member has answered
//!   a heartbeat since its connection was last lost or a snapshot for it
//!   last failed on its way ([`Group::unheard`]). A request for a snapshot
//!   counts as that answer: it is what a member that waits for one answers
//!   a heartbeat with, and it says where the member's log ends. The leader
//!   sends a heartbeat at once, and the protocol names the snapshot again
//!   when the answer comes; an answer that is lost is made up for by the
//!   next heartbeat. A member that holds what it acknowledged answers. A
//!   member that the leader counts nothing of (a new learner, a member of a
//!   new group that starts late) is sent its snapshot at once.
//! * A member that knows it started empty stands back until it has caught
//!   up ([`GroupConfig::began`]): it grants no vote, also none that only
//!   says how it would vote, asks for none and is not handed leadership.
//!   It has caught up when its log holds everything up to a commit index
//!   that the leader of its term sent with entries, at an entry of that
//!   term, and the records that say so are on the disk; a snapshot that
//!   ends at an entry of the leader's term does the same. A member that
//!   does not know the members of its group has not caught up, whatever it
//!   holds: it could not ask to be elected. Until then it records the
//!   leader whose term it takes as the member it voted for, so that after a
//!   restart it cannot vote for another in that term, and it follows no
//!   other in that term.
//!
//!   When the member finds that it has caught up, its owner records that
//!   ([`Group::take_caught_up`], [`Group::recorded`]). The member does not
//!   wait for its owner: it goes on taking and acknowledging entries, and
//!   only its vote waits. A member that is stopped in between has either
//!   caught up by what its owner recorded, or has not, and catches up
//!   again: its leader answers the first heartbeat reply of a member that
//!   holds the whole log with an empty append, which carries the commit
//!   index.
//!
//! The members that begin a group have no part in this: a new cluster is
//! founded by all of them before they vote for the first time
//! ([`founding`](crate::founding)).
//!
//! # One leader per term
//!
//! The protocol elects one leader in a term, as long as no member votes
//! twice. Should one have done so all the same, its group must not go on
//! with two: a member takes the entries and heartbeats of a term from one
//! leader only, and a leader that hears of another in its own term stops
//! ([`StepError::Rival`]).
//!
//! # One log
//!
//! What is committed is the same on every member. A member that compares
//! what it is sent with what it has committed, and finds a difference,
//! stops ([`Diverged`]). The protocol leaves that comparison out where the
//! entries begin before the commit index of the member, and has the leader
//! count the member for entries that it does not hold.
//!
//! # What stays open
//!
//! What the leader of an earlier term cannot know stays open: a leader
//! that has counted nothing of the member in its term sends it the log,
//! and counts its answers. If that leader was kept from running while the
//! member voted for another, and the member lost its disk in between, the
//! two can form a majority that the member has already given to somebody
//! else.
//!
//! # Members
//!
//! The members of a group change one at a time, by entries of the log
//! ([`Group::propose_conf`]): a member is added as a learner, which is sent
//! the log and neither votes nor counts towards a majority; a learner is
//! promoted to a voter; a member is removed. One voter changes per step, so
//! that every majority of the members before a step and every majority of
//! those after it have a member in common.
//!
//! A change takes effect on a member when that member applies the entry
//! ([`Group::apply_conf_change`]), not when the entry is appended. Until
//! then the member counts majorities, and asks to be elected, with the
//! members it had. Three rules keep members that are at different places
//! from electing two leaders:
//!
//! * A leader takes a change only when it has applied every earlier one,
//!   and an entry of its own term. So a change is in the log only behind
//!   changes that are committed.
//! * A member does not ask to be elected while a change is committed and
//!   not applied by it (the protocol looks for one in the log).
//! * A member knows the changes before the last one in its log to be
//!   committed. The commit index comes in the message that brings the
//!   entries behind a change, and is written with them, in the records of
//!   one ready. After a restart the log says so by itself
//!   ([`ShardLog::recover_with`](crate::log::ShardLog::recover_with)), also
//!   where a write was cut short between the entries and the commit index.
//!
//! Together: whoever asks to be elected is at most one change behind what
//! is committed anywhere.
//!
//! A member that is started with no members ([`ShardLog::with_members`])
//! joins a group: it never asks to be elected and takes what a leader
//! sends it. It learns the members from the first change it applies (an
//! entry that changes the members names the members it makes, since those
//! the group began with are not in the log), or from a snapshot that names
//! it, and is a learner from the entry that added it on.
//!
//! A leader that applies its own removal stops leading at once. The
//! protocol would leave it in place, and it fails on a leader that is not
//! among its own members as soon as the commit index moves. So that the
//! others need not wait for an election timeout, the member asks the voter
//! that holds most of its log to take over: when it steps down, and again
//! at every tick for one election timeout, since a voter that has not
//! applied the removal yet cannot.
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

use raft::eraftpb::{
    ConfChangeSingle, ConfChangeTransition, ConfChangeType, ConfChangeV2, EntryType,
    HardState as RaftHardState, MessageType,
};
use raft::protocompat::PbMessageExt;
use raft::{Progress, ProgressState, RawNode, ReadOnlyOption, SnapshotStatus, StateRole};

pub use raft::eraftpb::Message;

use crate::log::{ENTRY_OVERHEAD, Members, ShardLog, kept_entry};
use crate::wal::{HardState, RecordWriter, SnapshotMark};

/// How long a follower to which enough is under way may acknowledge nothing
/// before that is taken for lost, in election timeouts. See *What is under
/// way* in the [module](self) documentation.
pub(crate) const LOST_AFTER_ELECTIONS: u64 = 10;

/// The default of [`GroupConfig::max_under_way_bytes`].
pub const MAX_UNDER_WAY_BYTES: u64 = 6 << 20;

/// How a member of a group is set up.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupConfig {
    /// The id of this member, not 0. One of the members of the
    /// [`ShardLog`], unless the member joins the group or was removed from
    /// it.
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
    /// A follower is sent no entries while this many bytes of them, or
    /// more, are on their way to it; see *What is under way* in the
    /// [module](self) documentation. Together with the longest message it
    /// should fit into what a connection takes.
    pub max_under_way_bytes: u64,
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
    /// `Some`: the member started on an empty data directory and has not
    /// caught up since; see *A member that comes back without its log*
    /// in the [module](self) documentation.
    pub began: Option<Began>,
}

/// How a member that started on an empty data directory was started.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Began {
    /// As one of the members the group began with: it is to be one of them
    /// again.
    Back,
    /// As a member that a group is to add.
    Join,
}

impl GroupConfig {
    /// The settings of member `id` with the defaults for everything else:
    /// an election after 10 to 19 ticks of silence, a heartbeat every tick,
    /// nothing applied, 1 MiB of entries per message, 256 messages and 6
    /// MiB on their way, and committed entries handed out with the ready.
    pub fn new(id: u64) -> Self {
        Self {
            id,
            election_ticks: 10,
            heartbeat_ticks: 1,
            applied: 0,
            max_message_bytes: 1 << 20,
            max_inflight_messages: 256,
            max_under_way_bytes: MAX_UNDER_WAY_BYTES,
            election_seed: None,
            contact_ticks: 10,
            committed_in_ready: true,
            began: None,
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

/// What one change of the members does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Step {
    /// A node that is not a member becomes a learner.
    AddLearner,
    /// A learner becomes a voter.
    Promote,
    /// A member, voter or learner, is a member no more.
    Remove,
}

/// A change of the members of a group, by one member.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfChange {
    /// What happens to the member.
    pub step: Step,
    /// The member.
    pub id: u64,
    /// Bytes that go with the change into the entry and come back when it
    /// is applied, e.g. the address of a new member. Opaque to the group.
    pub context: Vec<u8>,
}

impl ConfChange {
    /// The change as the protocol reads it: one step of one member.
    fn single(&self) -> ConfChangeV2 {
        let mut single = ConfChangeSingle {
            node_id: self.id,
            ..Default::default()
        };
        single.set_change_type(match self.step {
            Step::AddLearner => ConfChangeType::AddLearnerNode,
            Step::Promote => ConfChangeType::AddNode,
            Step::Remove => ConfChangeType::RemoveNode,
        });
        ConfChangeV2 {
            changes: vec![single],
            ..Default::default()
        }
    }

    /// The change as it is written into an entry: the step, and with it
    /// the members it makes of `before` and the context.
    ///
    /// ```text
    /// offset  size  field
    ///      0     4  number of voters, LE
    ///      4     4  number of learners, LE
    ///      8        the voters, then the learners: 8 bytes each, LE,
    ///               each list in ascending order
    ///               the context of the change
    /// ```
    ///
    /// These bytes are what the protocol calls the context of the change.
    /// The step alone says what changes, not from what: a member that was
    /// started with no members applies the log from its first entry, and
    /// the members the group began with are not in the log.
    fn encode(&self, before: &Members) -> ConfChangeV2 {
        let after = self.after(before);
        let (voters, learners) = (after.voters(), after.learners());
        let mut named = Vec::with_capacity(8 + 8 * (voters.len() + learners.len()));
        named.extend_from_slice(&(voters.len() as u32).to_le_bytes());
        named.extend_from_slice(&(learners.len() as u32).to_le_bytes());
        for id in voters.iter().chain(learners) {
            named.extend_from_slice(&id.to_le_bytes());
        }
        named.extend_from_slice(&self.context);
        let mut change = self.single();
        change.context = named;
        change
    }

    /// The change an entry holds and the members it names, if it is one
    /// this crate proposes: of one member, in one step.
    pub(crate) fn decode(data: &[u8]) -> Option<(Self, Members)> {
        let mut change = ConfChangeV2::default();
        change.merge_from_bytes(data).ok()?;
        let [single] = change.changes.as_slice() else {
            return None;
        };
        if change.get_transition() != ConfChangeTransition::Auto {
            return None;
        }
        let step = match single.get_change_type() {
            ConfChangeType::AddLearnerNode => Step::AddLearner,
            ConfChangeType::AddNode => Step::Promote,
            ConfChangeType::RemoveNode => Step::Remove,
        };
        let named = &change.context[..];
        let count = |at: usize| {
            let bytes = named.get(at..at + 4)?;
            Some(u32::from_le_bytes(bytes.try_into().ok()?) as usize)
        };
        let (voters, learners) = (count(0)?, count(4)?);
        let end = voters
            .checked_add(learners)?
            .checked_mul(8)?
            .checked_add(8)?;
        let ids: Vec<u64> = named
            .get(8..end)?
            .as_chunks::<8>()
            .0
            .iter()
            .map(|id| u64::from_le_bytes(*id))
            .collect();
        // Lists that `Members` takes, as `encode` writes them.
        let ascending = |ids: &[u64]| ids.windows(2).all(|pair| pair[0] < pair[1]);
        let (voters, learners) = ids.split_at(voters);
        let distinct = voters.iter().all(|id| !learners.contains(id));
        if ids.contains(&0) || !ascending(voters) || !ascending(learners) || !distinct {
            return None;
        }
        let decoded = Self {
            step,
            id: single.node_id,
            context: named[end..].to_vec(),
        };
        Some((decoded, Members::new(voters, learners)))
    }

    /// The members after the change was made to `before`.
    fn after(&self, before: &Members) -> Members {
        let mut voters = before.voters().to_vec();
        let mut learners = before.learners().to_vec();
        voters.retain(|id| *id != self.id);
        learners.retain(|id| *id != self.id);
        match self.step {
            Step::AddLearner => learners.push(self.id),
            Step::Promote => voters.push(self.id),
            Step::Remove => {}
        }
        Members::new(&voters, &learners)
    }

    /// Why the change cannot be made to `members`, if it cannot.
    fn unfit(&self, members: &Members) -> Option<Unfit> {
        if self.id == 0 {
            return Some(Unfit::NoId);
        }
        match self.step {
            Step::AddLearner if members.contains(self.id) => Some(Unfit::Member),
            Step::Promote if !members.is_learner(self.id) => Some(Unfit::NotLearner),
            Step::Remove if !members.contains(self.id) => Some(Unfit::NotMember),
            Step::Remove if members.voters() == [self.id] => Some(Unfit::LastVoter),
            _ => None,
        }
    }
}

/// Why a change does not fit the members of the group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unfit {
    /// The id is 0, which no member has.
    NoId,
    /// The node to add is a member already.
    Member,
    /// The member to promote is not a learner: it votes already, or it is
    /// not a member.
    NotLearner,
    /// The member to remove is not a member.
    NotMember,
    /// The member to remove is the only one that votes.
    LastVoter,
}

impl std::fmt::Display for Unfit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NoId => "0 is not the id of a member",
            Self::Member => "the node is a member already",
            Self::NotLearner => "the node is not a learner",
            Self::NotMember => "the node is not a member",
            Self::LastVoter => "the member is the only one that votes",
        })
    }
}

/// Why [`Group::propose_conf`] did not take a change. Nothing was added to
/// the log that changes the members.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfError {
    /// This member is not the leader.
    NotLeader(NotLeader),
    /// The leader is handing leadership over.
    Transferring,
    /// The leader has not applied an entry of its own term yet: it does
    /// not know what the members are that it would change.
    NewTerm,
    /// An earlier change is in the log and not applied by the leader.
    Pending,
    /// The change does not fit the members as they are.
    Unfit(Unfit),
    /// The protocol did not take the change: the leader was removed from
    /// the group, or too much is waiting to be committed.
    Dropped,
}

impl std::fmt::Display for ConfError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotLeader(not_leader) => not_leader.fmt(f),
            Self::Transferring => write!(f, "the leader is handing leadership over"),
            Self::NewTerm => write!(f, "the leader has not applied an entry of its term yet"),
            Self::Pending => write!(f, "an earlier change of the members is not applied yet"),
            Self::Unfit(unfit) => unfit.fmt(f),
            Self::Dropped => Dropped.fmt(f),
        }
    }
}

impl std::error::Error for ConfError {}

/// What a leader knows of a member of its group; see [`Group::follower`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Follower {
    /// The index up to which the member is known to hold the leader's log.
    pub matched: u64,
    /// The leader sends the member entries as they come. `false` while it
    /// looks for where the member's log ends, which is also the state of
    /// a member that does not answer, and while the member is sent a
    /// snapshot.
    pub replicating: bool,
    /// The member has answered this leader within the last
    /// [`GroupConfig::contact_ticks`] ticks, the time
    /// [`Group::in_contact`] counts with.
    pub answers: bool,
    /// The member has answered this leader since the leader last asked the
    /// members ([`Group::ask_members`]): it was there after that moment, where
    /// `answers` can be about a moment an election timeout ago. Of a
    /// leader that has not asked in its term it says who has answered in
    /// that term.
    pub fresh: bool,
}

/// A committed change of the members that took effect.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfApplied {
    /// The change.
    pub change: ConfChange,
    /// The members from this entry on.
    pub members: Members,
}

/// A committed entry of the kind that changes the members, which changed
/// nothing: the members are as they were. Every member that has members
/// finds the same, since each applies the entry to the same members. A
/// member that joins and has none cannot tell whether a change fits; it
/// takes the members an entry names as they are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfIgnored {
    /// The entry does not hold a change of one member in one step, or
    /// names other members than the step makes. No leader that runs this
    /// code proposes such an entry.
    Unreadable,
    /// The change does not fit the members. A leader checks that before it
    /// proposes, so no leader that runs this code proposed it.
    Unfit(Unfit),
}

impl std::fmt::Display for ConfIgnored {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unreadable => write!(f, "the entry holds no change of one member"),
            Self::Unfit(unfit) => unfit.fmt(f),
        }
    }
}

impl std::error::Error for ConfIgnored {}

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
    /// The indices of those entries in [`committed`](Self::committed) that
    /// are changes of the members and not payloads for the shard, in
    /// ascending order. Each is applied with
    /// [`Group::apply_conf_change`] when its turn comes. With
    /// [`GroupConfig::committed_in_ready`] off there are none, and
    /// [`ShardLog::is_conf`] says it of an entry taken from the log.
    pub conf_changes: Vec<u64>,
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
    /// It carries an entry that the log does not [keep](kept_entry): one
    /// with a context, or a change of the members in the protocol's first
    /// form, which this crate does not propose.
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
    /// The log of the sender is not the one this member has committed; see
    /// [`Diverged`]. The message was not handed to the protocol.
    Diverged(Diverged),
    /// As the leader: the member that sent it says that its log ends
    /// before entries it has acknowledged in this term; see [`Short`]. The
    /// message was not handed to the protocol.
    Short(Short),
    /// As the leader: another member leads in the same term. One member has
    /// voted for both, and the entries of the two cannot be told apart by
    /// their index and term. The message was not handed to the protocol,
    /// and the member must not go on.
    Rival {
        /// The other leader.
        from: u64,
        /// The term both lead in.
        term: u64,
    },
    /// Another member than the one this member follows leads in the same
    /// term. The message was not handed to the protocol.
    SecondLeader {
        /// The member that sent the message.
        from: u64,
        /// The term both lead in.
        term: u64,
    },
}

/// A member refused entries and says that its log ends before the index
/// up to which it has acknowledged this leader's log in this term.
///
/// Either the answer was sent before that acknowledgement and arrives
/// behind it, or the member has come back without what it had, on a data
/// directory that was emptied or put back from a copy. The leader cannot
/// tell the two apart and acts on neither: nothing is sent because of the
/// message. For an answer that is late there is nothing to do. A member
/// that lost its log would be sent the log again, or a snapshot, and
/// would then count towards majorities although it may have forgotten a
/// vote; the leader's next heartbeat tells that member, which stops
/// ([`Behind`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Short {
    /// The member that sent the message.
    pub from: u64,
    /// The term this member leads in.
    pub term: u64,
    /// The index up to which the member has acknowledged the log.
    pub matched: u64,
    /// The index at which it says its log ends.
    pub ends: u64,
}

impl std::fmt::Display for Short {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "member {} has acknowledged the log up to entry {} in term {}, and an answer of \
             it says that its log ends at entry {}: the answer is late, or the member has \
             lost entries that it had acknowledged; nothing is sent for it",
            self.from, self.matched, self.term, self.ends
        )
    }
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

/// A leader has another entry at an index up to which this member has
/// committed its own log: one of the two has committed what a majority of
/// the group never held. A member gets there by leading without the entries
/// and the votes it had given before, as one that has lost the log of a
/// shard does.
///
/// The protocol does not see it. Entries that begin before the commit index
/// of a follower are answered with that index and not looked at, and the
/// leader takes the answer for the length of the log that the follower has
/// in common with it. It would count the follower towards majorities for
/// entries that the follower does not hold, and send it none of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Diverged {
    /// The member that sent the message.
    pub from: u64,
    /// The term of that member.
    pub term: u64,
    /// The first index the message has at which the two differ.
    pub index: u64,
    /// The term of the entry there in the log of the sender,
    pub theirs: u64,
    /// and in the log of this member. The same if only the contents of
    /// the two entries differ.
    pub ours: u64,
    /// The index up to which this member has committed its log.
    pub commit: u64,
}

impl std::fmt::Display for Diverged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "member {} leads term {} and has another entry {} (of term {}) than this member (of \
             term {}), which has committed its log up to entry {}: the two have not been \
             members of one group all the time",
            self.from, self.term, self.index, self.theirs, self.ours, self.commit
        )
    }
}

impl std::fmt::Display for StepError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Entry => write!(
                f,
                "the message carries an entry that is neither a plain entry nor a change of the \
                 members as this server makes them"
            ),
            Self::Snapshot => write!(f, "the message is not of the kind for a snapshot"),
            Self::Refused(error) => write!(f, "the message was refused: {error}"),
            Self::Behind(behind) => behind.fmt(f),
            Self::Diverged(diverged) => diverged.fmt(f),
            Self::Short(short) => short.fmt(f),
            Self::Rival { from, term } => write!(
                f,
                "member {from} leads term {term}, and so does this member: a member of the group \
                 has voted twice in that term"
            ),
            Self::SecondLeader { from, term } => write!(
                f,
                "member {from} leads term {term}, in which this member follows another"
            ),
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

/// A follower that is sent no entries because enough is under way to it.
#[derive(Clone, Copy, Debug)]
struct Full {
    id: u64,
    /// The last entry it has acknowledged,
    matched: u64,
    /// and the tick at which that was last another one.
    since: u64,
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
    /// The other members, voters and learners, each with the tick at which
    /// it last answered this member as the leader of the current term, or
    /// voted for it in that term; `None` if it has not. Learners are kept
    /// so that one which is promoted counts from its last answer on.
    heard: Vec<(u64, Option<u64>)>,
    /// The term `heard` is about.
    heard_term: u64,
    /// The members that have answered this member, as the leader of the
    /// term `heard` is about, since it last asked them ([`Group::ask_members`]).
    fresh: Vec<u64>,
    /// The members whose answer to a heartbeat had this member, as the
    /// leader, send them entries whose answer it then waited for, each
    /// with the tick at which that last happened; see
    /// *A member that is behind* in the [module](self) documentation.
    resent: Vec<(u64, u64)>,
    max_under_way: u64,
    max_messages: usize,
    /// The followers that are sent no entries because enough is under way
    /// to them.
    full: Vec<Full>,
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
    /// As a member that led and was removed: the voter it asks to take
    /// over, the term it led in, and for how many more ticks it asks.
    heir: Option<(u64, u64, usize)>,
    /// The members that have answered a heartbeat of this member, as the
    /// leader of `answered_term`, since the connection with them was last
    /// lost or a snapshot for them last failed; see *A member that comes
    /// back without its log* in the [module](self) documentation.
    answered: Vec<u64>,
    answered_term: u64,
    /// Snapshots that were held back because the member they were for had
    /// not answered a heartbeat.
    snapshots_held: u64,
    /// `Some` while the member has not caught up since it started on an
    /// empty data directory.
    began: Option<Began>,
    /// The number of the ready whose records must be on the disk for the
    /// member to have caught up: its log reaches a commit index that the
    /// leader of its term gave with an append, at an entry of that term.
    reached: Option<u64>,
    /// The last ready whose records are on the disk.
    persisted: u64,
    /// The commit index that came with the last append of the leader, and
    /// the term of that leader, while the member has not caught up.
    announced: (u64, u64),
    /// The member has caught up, and the caller was not told yet.
    caught_up: bool,
    /// The member has caught up, and its owner has not recorded that yet
    /// ([`Group::recorded`]).
    waits: bool,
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
        let heard = others(log.members(), config.id, &[]);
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
            fresh: Vec::new(),
            resent: Vec::new(),
            max_under_way: config.max_under_way_bytes,
            max_messages: config.max_inflight_messages,
            full: Vec::new(),
            reads_waiting: Vec::new(),
            reads_asked: Vec::new(),
            reads_lost: Vec::new(),
            read_term: 0,
            committed_in_ready: config.committed_in_ready,
            voted,
            heir: None,
            answered: Vec::new(),
            answered_term: 0,
            snapshots_held: 0,
            began: config.began,
            reached: None,
            persisted: 0,
            announced: (0, 0),
            waits: false,
            caught_up: false,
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

    /// `Some` while the member has not caught up since it started on an
    /// empty data directory, with how it was started. It grants no vote
    /// and asks for none; see the [module](self) documentation.
    pub fn catching_up(&self) -> Option<Began> {
        self.began
    }

    /// Sets [`GroupConfig::began`] for a member that was opened before its
    /// owner knew it, and that has neither taken a message nor a tick.
    pub fn begin(&mut self, began: Option<Began>) {
        self.began = began;
    }

    /// `true` once, when the member has caught up and the records that
    /// show it are on the disk. The owner records that where it keeps how
    /// the member was started, durably, and then calls
    /// [`recorded`](Self::recorded). Until then the member goes on as
    /// before: it takes and acknowledges entries and hands out what is
    /// committed, and only its vote waits.
    pub fn take_caught_up(&mut self) -> bool {
        std::mem::take(&mut self.caught_up)
    }

    /// The owner has recorded that the member has caught up:
    /// [`catching_up`](Self::catching_up) is `None` from here on.
    ///
    /// # Panics
    ///
    /// If the member has not said that it has caught up.
    pub fn recorded(&mut self) {
        assert!(self.waits, "the member has not caught up");
        self.waits = false;
        self.began = None;
    }

    /// Looks whether the member has caught up with the leader of its term,
    /// by the commit index that this leader gave with its last append. One
    /// at an entry of its own term says that everything before it is
    /// committed, and no candidate that lacks any of it can be elected.
    fn look_caught_up(&mut self) {
        if self.began.is_none() || self.reached.is_some() || self.waits {
            return;
        }
        let raft = &self.raw.raft;
        let (term, commit) = self.announced;
        let holds = term == raft.term
            && raft.raft_log.last_index() >= commit
            && raft.raft_log.term(commit).is_ok_and(|at| at == term);
        // Without members it could not ask to be elected, and is looked at
        // again when it has been told them.
        if holds && raft.prs().get(raft.id).is_some() {
            self.reach();
        }
    }

    /// The member has caught up once everything it has taken in so far is
    /// on the disk.
    fn reach(&mut self) {
        self.reached = Some(self.number + u64::from(self.raw.has_ready()));
        self.settle_reached();
    }

    fn settle_reached(&mut self) {
        if self
            .reached
            .is_some_and(|reached| reached <= self.persisted)
        {
            self.reached = None;
            self.waits = true;
            self.caught_up = true;
        }
    }

    /// As the leader, sends `to` an append without entries if it holds the
    /// whole log, at its first answer to a heartbeat since the connection
    /// with it was last lost. A member that has not caught up learns the
    /// commit index from an append only, and one that holds the log is not
    /// sent another until there is an entry to send.
    fn announce_commit(&mut self, to: u64) {
        let raft = &mut self.raw.raft;
        let last = raft.raft_log.last_index();
        let whole = raft
            .prs()
            .get(to)
            .is_some_and(|progress| progress.matched == last);
        if raft.state == StateRole::Leader && whole {
            raft.send_append(to);
        }
    }

    /// A member that has not caught up records the leader of its term as
    /// the member it voted for, if it has voted for nobody in that term:
    /// after a restart it would otherwise be free to vote for another,
    /// and it does not know whether it has done so before it lost what it
    /// had.
    fn vote_for_leader(&mut self) {
        let raft = &mut self.raw.raft;
        if self.began.is_some() && raft.vote == 0 && raft.leader_id != 0 {
            raft.vote = raft.leader_id;
        }
    }

    /// One unit of time has passed. The caller chooses how long that is.
    pub fn tick(&mut self) {
        if self.began.is_some() {
            return self.tick_behind();
        }
        self.now += 1;
        self.raw.tick();
        self.ask_heir();
        self.give_up_lost();
        self.pace();
        self.draw_timeout();
    }

    /// Takes a message that a peer sent.
    pub fn step(&mut self, message: Message) -> Result<(), StepError> {
        if message.get_msg_type() == MessageType::MsgSnapshot {
            return Err(StepError::Snapshot);
        }
        if !message.entries.iter().all(kept_entry) {
            return Err(StepError::Entry);
        }
        // What a member sends to the leader of its term, and only to it.
        let answers = match message.get_msg_type() {
            MessageType::MsgAppendResponse | MessageType::MsgHeartbeatResponse => true,
            MessageType::MsgRequestVoteResponse => !message.reject,
            _ => false,
        };
        let (from, term) = (message.from, message.term);
        let kind = message.get_msg_type();
        // Before the protocol sees it: the protocol would take the term of
        // the message, and then fail on the commit index.
        let last_index = self.raw.raft.raft_log.last_index();
        if self.began.is_some() {
            match kind {
                // No vote, also none that only says how the member would
                // vote.
                MessageType::MsgRequestVote | MessageType::MsgRequestPreVote => return Ok(()),
                // Leadership is not handed to it: whoever hands it over has
                // seen this member hold the log, before it lost it.
                MessageType::MsgTimeoutNow => return Ok(()),
                _ => {}
            }
        }
        self.one_leader(&message)?;
        self.same_log(&message)?;
        let mut first_answer = false;
        if self.raw.raft.state == StateRole::Leader && term == self.raw.raft.term {
            if self.answered_term != term {
                self.answered_term = term;
                self.answered.clear();
            }
            match kind {
                MessageType::MsgHeartbeatResponse if !self.answered.contains(&from) => {
                    self.answered.push(from);
                    first_answer = true;
                }
                MessageType::MsgAppendResponse if message.reject => {
                    if let Some(short) = self.short_of(&message) {
                        return Err(StepError::Short(short));
                    }
                    // A member that waits for a snapshot answers a
                    // heartbeat with its request, and with nothing else.
                    // The request says where its log ends, which is not
                    // before what this leader counts.
                    if message.request_snapshot != 0 && !self.answered.contains(&from) {
                        self.answered.push(from);
                    }
                }
                _ => {}
            }
        }
        if message.get_msg_type() == MessageType::MsgHeartbeat && message.commit > last_index {
            return Err(StepError::Behind(Behind {
                from,
                term,
                commit: message.commit,
                last_index,
            }));
        }
        // See *A member that is behind* in the module documentation.
        let heartbeat = message.get_msg_type() == MessageType::MsgHeartbeatResponse;
        let hold =
            heartbeat && self.waits_for_entries_of(from) && self.resent.contains(&(from, self.now));
        self.raw.store().hold_sends(hold);
        let append = (kind == MessageType::MsgAppend).then_some(message.commit);
        // The protocol would answer with everything that the number of
        // messages allows, or with nothing if the follower was full.
        let acknowledged = kind == MessageType::MsgAppendResponse && !message.reject;
        let was_full = acknowledged && self.full.iter().any(|full| full.id == from);
        let fills = was_full || acknowledged && self.could_fill(from, message.index);
        if fills {
            self.close(from);
        }
        let committed = self.raw.raft.raft_log.committed;
        let result = self.raw.step(message).map_err(StepError::Refused);
        self.raw.store().hold_sends(false);
        if fills {
            // A full follower was not told of what was committed meanwhile.
            let tell = was_full || self.raw.raft.raft_log.committed > committed;
            self.fill(from, tell);
        }
        if first_answer && result.is_ok() {
            self.announce_commit(from);
        }
        if self.began.is_some() && result.is_ok() {
            self.vote_for_leader();
            let raft = &self.raw.raft;
            if let Some(commit) = append
                && term == raft.term
                && from == raft.leader_id
            {
                self.announced = (term, commit);
                self.look_caught_up();
            }
        }
        if hold {
            // The protocol ended the wait to send the entries again, and
            // sent nothing.
            if let Some(progress) = self.raw.raft.mut_prs().get_mut(from)
                && progress.state == ProgressState::Probe
            {
                progress.pause();
            }
        } else if heartbeat && self.waits_for_entries_of(from) {
            // It has sent the entries, for the first time or again.
            self.resent.retain(|(id, _)| *id != from);
            self.resent.push((from, self.now));
        }
        self.pace();
        if answers && result.is_ok() && term == self.raw.raft.term {
            if term != self.heard_term {
                self.heard_term = term;
                self.heard.iter_mut().for_each(|(_, at)| *at = None);
                self.fresh.clear();
            }
            if let Some((_, at)) = self.heard.iter_mut().find(|(id, _)| *id == from) {
                *at = Some(self.now);
            }
            if !self.fresh.contains(&from) {
                self.fresh.push(from);
            }
        }
        self.draw_timeout();
        result
    }

    /// Whether `message`, if it is one that only a leader sends, is from
    /// the leader of its term as far as this member knows; see *One leader
    /// per term* in the [module](self) documentation.
    fn one_leader(&self, message: &Message) -> Result<(), StepError> {
        let leads = matches!(
            message.get_msg_type(),
            MessageType::MsgAppend | MessageType::MsgHeartbeat | MessageType::MsgSnapshot
        );
        let (raft, from, term) = (&self.raw.raft, message.from, message.term);
        if !leads || term != raft.term || from == raft.id {
            return Ok(());
        }
        if raft.state == StateRole::Leader {
            return Err(StepError::Rival { from, term });
        }
        // What a member that has not caught up voted for is the leader it
        // followed in this term, before a restart too.
        let followed = match self.began {
            Some(_) if raft.vote != 0 => raft.vote,
            _ => raft.leader_id,
        };
        if followed != 0 && followed != from {
            return Err(StepError::SecondLeader { from, term });
        }
        Ok(())
    }

    /// Whether `message`, if it carries entries or names a snapshot, goes
    /// with the log that this member has committed; see [`Diverged`]. A
    /// leader of this member's term or a later one holds every entry that
    /// was ever committed, so there is no honest way to differ. What lies
    /// before this member's log cannot be compared.
    pub fn same_log(&self, message: &Message) -> Result<(), StepError> {
        let raft = &self.raw.raft;
        if message.term < raft.term || message.from == raft.id {
            return Ok(());
        }
        let commit = raft.raft_log.committed;
        let log = &raft.raft_log;
        let differs = |index: u64, theirs: u64, data: Option<&[u8]>| {
            if index == 0 || index > commit {
                return None;
            }
            // 0 for an entry that is not held any more.
            let ours = log.term(index).ok().filter(|term| *term != 0)?;
            // From the offset on the entries are on their way to the store,
            // which may still hold those that they replace. So may it below
            // the offset if a snapshot is on its way: what it then holds at
            // the end of the snapshot is of another term.
            let stored = || {
                log.store
                    .entry(index)
                    .filter(|entry| index < log.unstable.offset && entry.term == ours)
            };
            let other = |data: &[u8]| stored().is_some_and(|entry| entry.data != data);
            (ours != theirs || data.is_some_and(other)).then_some(Diverged {
                from: message.from,
                term: message.term,
                index,
                theirs,
                ours,
                commit,
            })
        };
        let found = match message.get_msg_type() {
            MessageType::MsgAppend => {
                differs(message.index, message.log_term, None).or_else(|| {
                    let entries = message.entries.iter();
                    entries
                        .take_while(|entry| entry.index <= commit)
                        .find_map(|entry| differs(entry.index, entry.term, Some(&entry.data)))
                })
            }
            MessageType::MsgSnapshot => {
                let snapshot = message.get_snapshot().get_metadata();
                differs(snapshot.index, snapshot.term, None)
            }
            _ => None,
        };
        found.map_or(Ok(()), |diverged| Err(StepError::Diverged(diverged)))
    }

    /// As the leader of the term of `message`, a refusal of entries:
    /// `Some` if it answers what this member last sent and says that the
    /// log of the sender ends before what the sender has acknowledged.
    fn short_of(&self, message: &Message) -> Option<Short> {
        let raft = &self.raw.raft;
        let progress = raft.prs().get(message.from)?;
        if progress.matched == 0 || message.reject_hint >= progress.matched {
            return None;
        }
        // An answer to entries sent before the member acknowledged what
        // it has is not looked at, as in the protocol. A refusal of the
        // entries right behind what it acknowledged is: the protocol
        // would take it for an old one, and here it says the same as the
        // others. A request for a snapshot is never an old one.
        let current = message.request_snapshot != 0
            || match progress.state {
                ProgressState::Replicate => message.index >= progress.matched,
                _ => progress.next_idx > 0 && message.index == progress.next_idx - 1,
            };
        current.then_some(Short {
            from: message.from,
            term: raft.term,
            matched: progress.matched,
            ends: message.reject_hint,
        })
    }

    /// The connection with member `id` has ended, another one has taken
    /// its place, or a snapshot for `id` was given up on its way: what
    /// `id` answered before does not say that the member behind the
    /// connection of now holds what the leader counts.
    pub fn unheard(&mut self, id: u64) {
        self.answered.retain(|member| *member != id);
    }

    /// What was sent to member `id` and not acknowledged may be lost: the
    /// connection with it has ended or was replaced, or entries for it
    /// were dropped on their way. As the leader, this member goes back to
    /// the last entry that `id` has acknowledged, and sends what follows
    /// it once more with the next entry, or when `id` answers a heartbeat.
    ///
    /// Nothing changes if nothing is under way: the protocol would go back
    /// all the same, and would not find out that `id` holds everything
    /// before there is another entry to send. Until then `id` would not
    /// count as one that has caught up.
    pub fn unreachable(&mut self, id: u64) {
        let sent = |progress: &Progress| progress.next_idx > progress.matched + 1;
        if self.raw.raft.prs().get(id).is_some_and(sent) {
            self.raw.report_unreachable(id);
        }
        self.pace();
        self.draw_timeout();
    }

    /// As the leader, the bytes of entries that are on their way to member
    /// `id`: sent, and neither acknowledged nor given up. See *What is
    /// under way* in the [module](self) documentation.
    pub fn under_way(&self, id: u64) -> u64 {
        let raft = &self.raw.raft;
        match raft.prs().get(id) {
            Some(progress)
                if raft.state == StateRole::Leader
                    && id != raft.id
                    && progress.state == ProgressState::Replicate =>
            {
                self.bytes_between(progress.matched, progress.next_idx - 1)
            }
            // One message at most, or a snapshot.
            _ => 0,
        }
    }

    /// What the entries behind `after` up to `to` count for, also those
    /// that were proposed since the last ready.
    fn bytes_between(&self, after: u64, to: u64) -> u64 {
        let log = &self.raw.raft.raft_log;
        let stored = log.store.last_index();
        let mut bytes = log.store.bytes_between(after, to);
        if to > stored {
            let new = |entry: &&raft::eraftpb::Entry| {
                entry.index > stored.max(after) && entry.index <= to
            };
            let size = |entry: &raft::eraftpb::Entry| entry.data.len() as u64 + ENTRY_OVERHEAD;
            bytes += log
                .unstable
                .entries
                .iter()
                .filter(new)
                .map(size)
                .sum::<u64>();
        }
        bytes
    }

    /// `true` if the entries behind `acknowledged` are enough to take what
    /// is under way to follower `id` to the limit.
    fn could_fill(&self, id: u64, acknowledged: u64) -> bool {
        let raft = &self.raw.raft;
        let Some(progress) = raft
            .prs()
            .get(id)
            .filter(|_| raft.state == StateRole::Leader)
        else {
            return false;
        };
        let after = progress.matched.max(acknowledged);
        self.bytes_between(after, raft.raft_log.last_index()) >= self.max_under_way
    }

    /// Has the protocol send no more entries to follower `id`.
    fn close(&mut self, id: u64) {
        if let Some(progress) = self.raw.raft.mut_prs().get_mut(id)
            && !self.full.iter().any(|full| full.id == id)
        {
            progress.ins.set_cap(0);
            self.full.push(Full {
                id,
                matched: progress.matched,
                since: self.now,
            });
        }
    }

    /// Has the protocol send entries to `id` again.
    fn open(&mut self, id: u64) {
        let before = self.full.len();
        self.full.retain(|full| full.id != id);
        if self.full.len() < before
            && let Some(progress) = self.raw.raft.mut_prs().get_mut(id)
        {
            progress.ins.set_cap(self.max_messages);
        }
    }

    /// Sends follower `id` entries until enough is under way to it or there
    /// are no more. With `tell`, it is sent a message in any case, if it
    /// may be sent one: for the commit index.
    fn fill(&mut self, id: u64, mut tell: bool) {
        // When it last acknowledged something is kept if it stays full.
        let was = self.full.iter().find(|full| full.id == id).copied();
        self.open(id);
        while self.under_way(id) < self.max_under_way {
            let raft = &mut self.raw.raft;
            let last = raft.raft_log.last_index();
            let next = |raft: &raft::Raft<ShardLog>| {
                let progress = raft.prs().get(id).filter(|progress| !progress.is_paused());
                progress.map(|progress| progress.next_idx)
            };
            let Some(before) = next(raft).filter(|_| raft.state == StateRole::Leader) else {
                break;
            };
            if before > last && !tell {
                break;
            }
            raft.send_append(id);
            tell = false;
            if next(raft) == Some(before) {
                break;
            }
        }
        if self.under_way(id) >= self.max_under_way {
            self.close(id);
            if let (Some(was), Some(full)) = (was, self.full.iter_mut().find(|full| full.id == id))
                && was.matched == full.matched
            {
                full.since = was.since;
            }
        }
    }

    /// Closes the followers to which enough is under way, and opens those
    /// to which it is not any more. To be called after everything that may
    /// have the protocol send entries; it sends each follower one message
    /// at a time there.
    fn pace(&mut self) {
        if self.raw.raft.state != StateRole::Leader {
            return;
        }
        for at in 0..self.heard.len() {
            let id = self.heard[at].0;
            if self.under_way(id) < self.max_under_way {
                self.open(id);
                continue;
            }
            self.close(id);
            let matched = self.raw.raft.prs().get(id).map(|progress| progress.matched);
            if let (Some(matched), Some(full)) =
                (matched, self.full.iter_mut().find(|full| full.id == id))
                && full.matched != matched
            {
                full.matched = matched;
                full.since = self.now;
            }
        }
    }

    /// Takes the entries under way to a follower for lost if it is full
    /// and has acknowledged nothing for [`LOST_AFTER_ELECTIONS`].
    fn give_up_lost(&mut self) {
        let patience = LOST_AFTER_ELECTIONS * self.election_ticks as u64;
        let now = self.now;
        while let Some(full) = self.full.iter().find(|full| now - full.since >= patience) {
            let id = full.id;
            self.raw.report_unreachable(id);
            self.open(id);
        }
    }

    /// `true` if this member would hold a snapshot for `id` back: it
    /// counts entries as held by `id`, and `id` has not answered a
    /// heartbeat since its connection was last lost.
    fn holds_snapshot_for(&self, id: u64) -> bool {
        let raft = &self.raw.raft;
        let counted = raft
            .prs()
            .get(id)
            .is_some_and(|progress| progress.matched > 0);
        counted && !(self.answered_term == raft.term && self.answered.contains(&id))
    }

    /// Snapshots that were held back so far, because the member they were
    /// for had not answered a heartbeat since its connection was lost.
    pub fn snapshots_held(&self) -> u64 {
        self.snapshots_held
    }

    /// `true` if this member leads, has sent `id` entries without knowing
    /// where the log of `id` ends, and waits for the answer.
    fn waits_for_entries_of(&self, id: u64) -> bool {
        let raft = &self.raw.raft;
        let waits = |progress: &Progress| progress.state == ProgressState::Probe && progress.paused;
        raft.state == StateRole::Leader && raft.prs().get(id).is_some_and(waits)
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
        self.pace();
        self.draw_timeout();
        match result {
            Ok(()) => Ok(self.raw.raft.raft_log.last_index()),
            Err(_) => Err(Dropped),
        }
    }

    /// Proposes a change of the members, and returns the index its entry
    /// will have if it is committed. As for [`propose`](Self::propose),
    /// that the change was taken does not mean that it will be committed.
    /// It takes effect on each member when that member applies the entry
    /// ([`apply_conf_change`](Self::apply_conf_change)).
    ///
    /// Only a leader takes a change, and only one that
    ///
    /// * is not handing leadership over;
    /// * has applied an entry of its own term, and with it everything that
    ///   was committed before it was elected;
    /// * has applied every change of the members in its log: there is one
    ///   change under way at a time;
    /// * finds that the change fits the members: the node to add is not a
    ///   member, the one to promote is a learner, the one to remove is a
    ///   member and not the only voter.
    ///
    /// The protocol asks for less and does not say when it refuses: it
    /// replaces a change it does not want by an empty entry and reports
    /// success. So after the protocol took the proposal, the last entry of
    /// the log is looked at, and the change counts as taken only if that
    /// entry is one.
    pub fn propose_conf(&mut self, change: &ConfChange) -> Result<u64, ConfError> {
        let raft = &self.raw.raft;
        if raft.state != StateRole::Leader {
            return Err(ConfError::NotLeader(NotLeader {
                leader: raft.leader_id,
            }));
        }
        if raft.lead_transferee.is_some() {
            return Err(ConfError::Transferring);
        }
        if !raft.apply_to_current_term() {
            return Err(ConfError::NewTerm);
        }
        if raft.has_pending_conf() {
            return Err(ConfError::Pending);
        }
        // Nothing is pending, so the members that are applied are those the
        // entry will be applied to.
        if let Some(unfit) = change.unfit(self.raw.store().members()) {
            return Err(ConfError::Unfit(unfit));
        }
        self.hand_conf(change)
    }

    /// Hands a change of the members to the protocol, and finds out
    /// whether the protocol took it.
    pub(crate) fn hand_conf(&mut self, change: &ConfChange) -> Result<u64, ConfError> {
        let before = self.raw.raft.raft_log.last_index();
        let encoded = change.encode(self.raw.store().members());
        let result = self.raw.propose_conf_change(Vec::new(), encoded);
        self.pace();
        self.draw_timeout();
        if result.is_err() {
            return Err(ConfError::Dropped);
        }
        let log = &self.raw.raft.raft_log;
        let index = log.last_index();
        // A proposal that was taken is at the end of what is not written
        // yet.
        let taken = log.unstable.entries.last().is_some_and(|entry| {
            entry.index == index && entry.get_entry_type() == EntryType::EntryConfChangeV2
        });
        if index == before + 1 && taken {
            Ok(index)
        } else {
            Err(ConfError::Dropped)
        }
    }

    /// Applies the committed entry `index`, a change of the members
    /// ([`Ready::conf_changes`], or [`ShardLog::is_conf`] where the entries
    /// are taken from the log). From here on this member counts majorities
    /// with the new members. The caller reports the entry as applied with
    /// [`applied`](Self::applied) afterwards, as any other.
    ///
    /// An entry that changes nothing is an error that says why; it counts
    /// as applied all the same.
    ///
    /// # Panics
    ///
    /// If `index` is not the entry behind the last one applied, is not
    /// committed, or is not a change of the members.
    pub fn apply_conf_change(&mut self, index: u64) -> Result<ConfApplied, ConfIgnored> {
        let raft = &self.raw.raft;
        assert_eq!(
            index,
            raft.raft_log.applied + 1,
            "changes of the members are applied in the order of the log"
        );
        assert!(
            index <= raft.raft_log.committed,
            "entry {index} is not committed (commit index {})",
            raft.raft_log.committed
        );
        let log = self.raw.store();
        assert!(log.is_conf(index), "entry {index} changes no members");
        let data = &log.entry(index).expect("the entry is held").data;
        let (change, named) = ConfChange::decode(data).ok_or(ConfIgnored::Unreadable)?;
        let before = log.members();
        let steps = if before.is_empty() {
            // A member that joins, or that came back and was not told the
            // members the group began with: it applies the log from the
            // beginning and does not know what they were then. It takes
            // the entry's word for what they are now, and gets there one
            // member at a time, as the protocol wants it.
            let made = match change.step {
                Step::AddLearner => named.is_learner(change.id),
                Step::Promote => named.is_voter(change.id),
                Step::Remove => !named.contains(change.id),
            };
            if !made || named.voters().is_empty() {
                return Err(ConfIgnored::Unreadable);
            }
            let voters = named.voters().iter().map(|id| (Step::Promote, *id));
            let learners = named.learners().iter().map(|id| (Step::AddLearner, *id));
            voters.chain(learners).collect()
        } else {
            if let Some(unfit) = change.unfit(before) {
                return Err(ConfIgnored::Unfit(unfit));
            }
            if change.after(before) != named {
                return Err(ConfIgnored::Unreadable);
            }
            vec![(change.step, change.id)]
        };
        for (step, id) in steps {
            let single = ConfChange {
                step,
                id,
                context: Vec::new(),
            };
            // The protocol refuses what the checks above let through only
            // if its members and the log's differ, and they are changed
            // together.
            self.raw
                .apply_conf_change(&single.single())
                .expect("a change that fits the members");
        }
        let state = self.raw.raft.prs().conf().to_conf_state();
        let members = Members::from_conf_state(&state);
        assert_eq!(members, named, "the members behind entry {index}");
        self.raw.mut_store().set_members(index, members.clone());
        self.look_caught_up();
        self.heard = others(&members, self.raw.raft.id, &self.heard);
        self.pace();
        if self.raw.raft.state == StateRole::Leader && !self.raw.raft.promotable() {
            self.step_down_removed(&members);
        }
        self.draw_timeout();
        Ok(ConfApplied { change, members })
    }

    /// Names the members the group began with, for a member that was opened
    /// without any because it was not certain who they are.
    ///
    /// # Panics
    ///
    /// If the member has members or a log.
    pub fn set_first_members(&mut self, members: &Members) {
        let log = self.raw.store();
        assert!(
            log.members().is_empty() && log.last_index() == 0,
            "the group has begun"
        );
        let voters = members.voters().iter().map(|id| (Step::Promote, *id));
        let learners = members.learners().iter().map(|id| (Step::AddLearner, *id));
        for (step, id) in voters.chain(learners) {
            let single = ConfChange {
                step,
                id,
                context: Vec::new(),
            };
            self.raw
                .apply_conf_change(&single.single())
                .expect("a member of a group without members");
        }
        self.raw.mut_store().set_first_members(members.clone());
        self.heard = others(members, self.raw.raft.id, &self.heard);
        self.draw_timeout();
    }

    /// As a leader that has applied its own removal, stops leading and
    /// asks a voter to take over. See "Members" in the [module](self).
    fn step_down_removed(&mut self, members: &Members) {
        let raft = &mut self.raw.raft;
        // The voter that answered last and holds most of this member's
        // log; of two alike, the one with the lower id.
        let heir = members
            .voters()
            .iter()
            .filter_map(|id| Some((raft.prs().get(*id)?, *id)))
            .max_by_key(|(progress, id)| {
                let held = (progress.recent_active, progress.matched);
                (held, std::cmp::Reverse(*id))
            })
            .map(|(_, id)| id);
        let term = raft.term;
        raft.become_follower(term, 0);
        self.heir = heir.map(|heir| (heir, term, self.election_ticks));
        self.ask_heir();
    }

    /// Asks the voter that a removed leader chose to take over, once more.
    /// The request does what [`take_over`](Self::take_over) does on that
    /// voter. One that leads by now, or follows a later leader, ignores
    /// it: it is of an earlier term.
    fn ask_heir(&mut self) {
        let Some((heir, term, left)) = self.heir else {
            return;
        };
        let raft = &mut self.raw.raft;
        if raft.term != term || raft.state != StateRole::Follower || left == 0 {
            self.heir = None;
            return;
        }
        raft.send_timeout_now(heir);
        self.heir = Some((heir, term, left - 1));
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
        self.one_leader(&message)?;
        self.same_log(&message)?;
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
        self.pace();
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
        self.ask_heir();
        self.draw_timeout();
    }

    /// Asks to be elected now, without waiting for the election timeout.
    /// A member that does not [vote](Self::votes) does not ask.
    pub fn campaign(&mut self) {
        if !self.raw.raft.promotable() || self.began.is_some() {
            // The protocol would let it, and count the votes of members it
            // does not have.
            return;
        }
        // The only error is that of a message a peer must not send.
        let _ = self.raw.campaign();
        self.draw_timeout();
    }

    /// Asks to be elected now, and to be voted for even by members that
    /// have heard from a leader within the election timeout and would
    /// ignore [`campaign`](Self::campaign). This is what a member does that
    /// leadership is handed to; a member that does it on its own takes
    /// leadership from a leader that may be alive. A member that does not
    /// [vote](Self::votes) does not ask.
    pub fn take_over(&mut self) {
        if self.began.is_some() {
            return;
        }
        let raft = &mut self.raw.raft;
        if raft.state == StateRole::Leader || !raft.promotable() {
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

    /// What this member answers a heartbeat of `to` with, without a
    /// heartbeat: it tells the leader of this member's term that the
    /// member is there, and nothing else. It confirms no read, which only
    /// the answer to the heartbeat of that read does. For a member that
    /// cannot take the heartbeats for a while; see
    /// [`Shard::snapshot_waits`](crate::shard::Shard::snapshot_waits).
    pub fn here(&self, to: u64) -> Message {
        let raft = &self.raw.raft;
        let mut message = Message::default();
        message.set_msg_type(MessageType::MsgHeartbeatResponse);
        message.from = raft.id;
        message.to = to;
        message.term = raft.term;
        message.commit = raft.raft_log.committed;
        message
    }

    /// As the leader, asks `to` to take leadership over. Proposals are
    /// dropped until that has happened or an election timeout has passed.
    pub fn transfer_leader(&mut self, to: u64) {
        self.raw.transfer_leader(to);
        self.pace();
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
        let mut snapshot = None;
        let mut sync_state = !ready.snapshot().is_empty();
        if !ready.snapshot().is_empty() {
            let metadata = ready.snapshot().get_metadata();
            let mark = SnapshotMark {
                index: metadata.index,
                term: metadata.term,
            };
            // The protocol counts with the snapshot's members since it took
            // the message.
            let members = Members::from_conf_state(metadata.get_conf_state());
            self.heard = others(&members, self.raw.raft.id, &self.heard);
            let log = self.raw.mut_store();
            log.install_snapshot_with(wal, out, mark, members);
            snapshot = Some(mark);
        }
        // A member that was sent a snapshot has caught up when the snapshot
        // ends at an entry of the term of the leader that sent it: it holds
        // everything up to there.
        let sent = snapshot.is_some_and(|mark| mark.term == self.raw.raft.term);
        let member = self.raw.raft.prs().get(self.raw.raft.id).is_some();
        if sent && member && self.began.is_some() && self.reached.is_none() && !self.waits {
            self.reached = Some(ready.number());
        }
        // The protocol has its own copy of the entries until they are
        // persisted; this one is the log's to keep.
        //
        // The entries go into the buffer before the hard state, and both
        // into the same buffer: the commit index a message came with is
        // written with the entries of that message, and reaches the disk
        // no later than they do. See "Members" in the [module](self).
        let log = self.raw.mut_store();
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
        let conf_changes = committed
            .iter()
            .filter(|entry| entry.get_entry_type() == EntryType::EntryConfChangeV2)
            .map(|entry| entry.index)
            .collect();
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
            conf_changes,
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
        // A snapshot for a member that this leader counts entries of waits
        // until that member has answered a heartbeat: the protocol is
        // told that it did not arrive, and names it again at the member's
        // next answer to a heartbeat.
        let mut held = Vec::new();
        result.messages.retain(|message| {
            let hold = message.get_msg_type() == MessageType::MsgSnapshot
                && self.holds_snapshot_for(message.to);
            if hold {
                held.push(message.to);
            }
            !hold
        });
        if !held.is_empty() {
            for to in held {
                self.snapshots_held += 1;
                self.raw.report_snapshot(to, SnapshotStatus::Failure);
            }
            // Asked at once, not at the next tick with a heartbeat.
            self.raw.ping();
        }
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
        self.pace();
        self.persisted = number;
        self.settle_reached();
        let mut messages = Vec::new();
        while let Some((_, held)) = self.held.pop_front_if(|(of, _)| *of <= number) {
            messages.extend(held);
        }
        messages
    }

    /// The shard has applied the entries up to and including `index`.
    pub fn applied(&mut self, index: u64) {
        self.raw.advance_apply_to(index);
        self.pace();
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

    /// The members of the group as of the last entry this member applied.
    pub fn members(&self) -> &Members {
        self.raw.store().members()
    }

    /// `true` if this member votes, and so can ask to be elected. `false`
    /// for a learner, for a member that joins and has not been told that
    /// it is a member, and for one that was removed.
    pub fn votes(&self) -> bool {
        self.raw.raft.promotable()
    }

    /// As the leader: the index up to which member `id` is known to hold
    /// this member's log, e.g. to see how far a learner has got.
    pub fn matched(&self, id: u64) -> Option<u64> {
        let raft = &self.raw.raft;
        if raft.state != StateRole::Leader {
            return None;
        }
        if id == raft.id {
            return Some(raft.raft_log.last_index());
        }
        raft.prs().get(id).map(|progress| progress.matched)
    }

    /// As the leader: what it knows of member `id` of the group, itself
    /// included. `None` on a member that does not lead, and for a node
    /// that is not a member.
    pub fn follower(&self, id: u64) -> Option<Follower> {
        let raft = &self.raw.raft;
        if raft.state != StateRole::Leader {
            return None;
        }
        if id == raft.id {
            return Some(Follower {
                matched: raft.raft_log.last_index(),
                replicating: true,
                answers: true,
                fresh: true,
            });
        }
        let progress = raft.prs().get(id)?;
        let current = self.heard_term == raft.term;
        let heard = self.heard.iter().find(|(member, _)| *member == id);
        let recent = |at: u64| self.now - at <= self.contact_ticks;
        Some(Follower {
            matched: progress.matched,
            replicating: progress.state == ProgressState::Replicate,
            answers: current && heard.is_some_and(|(_, at)| at.is_some_and(recent)),
            fresh: current && self.fresh.contains(&id),
        })
    }

    /// As the leader, asks every member to answer now, with a heartbeat
    /// that does not wait for the next one that is due, and forgets who
    /// had answered before: [`Follower::fresh`] is from then on about
    /// answers that came after this call. Nothing on a member that does
    /// not lead.
    pub fn ask_members(&mut self) {
        if self.raw.raft.state != StateRole::Leader {
            return;
        }
        self.fresh.clear();
        self.raw.ping();
    }

    /// The number of ticks this member has counted since it was opened.
    pub fn ticks(&self) -> u64 {
        self.now
    }

    /// `true` if the leader has an earlier change of the members in its
    /// log that it has not applied, or has not applied what it held when
    /// it was elected; [`propose_conf`](Self::propose_conf) then takes no
    /// change.
    pub fn conf_pending(&self) -> bool {
        self.raw.raft.has_pending_conf()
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

    /// `true` if a majority of the voters, this member included if it is
    /// one, has answered this member as the leader of the current term
    /// within the last [`GroupConfig::contact_ticks`] ticks, or voted for
    /// it within that time. The voters are those of the last entry this
    /// member applied; learners do not count.
    pub fn in_contact(&self) -> bool {
        let raft = &self.raw.raft;
        if raft.state != StateRole::Leader {
            return false;
        }
        let members = self.raw.store().members();
        // Nobody has answered in a term that `heard` is not about; a group
        // of one has nobody to hear from.
        let current = self.heard_term == raft.term;
        let recent = |at: &Option<u64>| at.is_some_and(|at| self.now - at <= self.contact_ticks);
        let answered = self
            .heard
            .iter()
            .filter(|(id, at)| current && members.is_voter(*id) && recent(at))
            .count();
        let own = usize::from(members.is_voter(raft.id));
        // More than half of the voters.
        2 * (answered + own) > members.voters().len()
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

/// The members other than `id`, each with the tick it was last heard at
/// according to `heard`, if it is in there.
fn others(members: &Members, id: u64, heard: &[(u64, Option<u64>)]) -> Vec<(u64, Option<u64>)> {
    let known = |member: u64| heard.iter().find(|(id, _)| *id == member);
    members
        .voters()
        .iter()
        .chain(members.learners())
        .filter(|member| **member != id)
        .map(|member| (*member, known(*member).and_then(|(_, at)| *at)))
        .collect()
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
