//! The log of one shard as the consensus protocol sees it.
//!
//! [`ShardLog`] holds, in memory, the entries behind the shard's latest
//! snapshot, the hard state, and the members of the group. It implements
//! [`raft::Storage`], so that no call the protocol makes into its storage
//! ever touches a disk.
//!
//! # Members
//!
//! The members of a group change when an entry that says so is applied, not
//! when it is appended, so a log has members *as of an index*. The log
//! keeps them for three indices, which the protocol asks for at different
//! times:
//!
//! * as of [`base`](ShardLog::base), the entry the log begins behind: what
//!   the protocol starts from, since the entries behind the base are applied
//!   again after a restart, changes of the members among them;
//! * as of the last entry applied ([`ShardLog::members`]);
//! * as of the end of the latest snapshot that can be sent to another
//!   member ([`ShardLog::snapshot_members`]): a member that goes on from
//!   the snapshot applies the entries behind it, and must not be handed a
//!   change that one of them is going to make.
//!
//! The members a group begins with are not written to the log. Whoever
//! keeps the snapshot of the shard keeps the members as of its end with
//! it, and hands them to [`ShardLog::recover_with`]; the changes behind
//! the snapshot are entries of the log.
//!
//! Every change is made in memory and, in the same call, written as a record
//! of the [write-ahead log](crate::wal) to a buffer of the caller. The
//! caller decides when the buffer reaches a disk, and tells the protocol
//! once it has; until then the protocol reads the change from memory but
//! does not count it as kept.
//!
//! After a restart the log is rebuilt by [`ShardLog::recover`] from what
//! [`Replay`](crate::wal::Replay) read back.

use std::cell::Cell;
use std::collections::VecDeque;

use raft::eraftpb::{
    ConfState, Entry, EntryType, HardState as RaftHardState, Snapshot, SnapshotMetadata,
};
use raft::{GetEntriesContext, RaftState, Storage, StorageError};

use crate::wal::{EntryRef, HardState, LogState, RecordWriter, SnapshotMark, StoredEntry};

/// Why a log that was read back cannot be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoverError {
    /// The log says that a snapshot up to `mark` was installed, but the
    /// snapshot the shard was loaded from ends at `base`, before it. The
    /// entries between the two are gone.
    SnapshotBehindLog {
        /// Index of the snapshot the shard was loaded from.
        base: u64,
        /// Index of the snapshot mark in the log.
        mark: u64,
    },
    /// The first entry of the log is not the one behind the snapshot the
    /// shard was loaded from: the entries from `expected` up to `found` are
    /// missing.
    Gap {
        /// Index of the entry right behind the snapshot.
        expected: u64,
        /// Index of the first entry of the log.
        found: u64,
    },
    /// The log holds the entry the snapshot ends at, with another term, and
    /// knows its own to be committed. The log and the snapshot are not of
    /// the same history.
    TermMismatch {
        /// Index the snapshot ends at.
        index: u64,
        /// Term of that entry according to the snapshot.
        snapshot: u64,
        /// Term of that entry in the log.
        log: u64,
    },
    /// The hard state says that entries up to `commit` are committed, but
    /// the log ends at `last`.
    CommitBeyondLog {
        /// Commit index of the hard state.
        commit: u64,
        /// Index of the last entry, or of the snapshot if there is none.
        last: u64,
    },
    /// An entry is of a kind this crate does not write.
    EntryKind {
        /// Index of the entry.
        index: u64,
        /// Its kind.
        kind: u8,
    },
}

impl std::fmt::Display for RecoverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            Self::SnapshotBehindLog { base, mark } => write!(
                f,
                "the log follows a snapshot at index {mark}, the snapshot loaded ends at {base}"
            ),
            Self::Gap { expected, found } => write!(
                f,
                "the log begins at entry {found}, the snapshot loaded needs it from {expected}"
            ),
            Self::TermMismatch {
                index,
                snapshot,
                log,
            } => write!(
                f,
                "entry {index} has term {log} in the log and term {snapshot} in the snapshot"
            ),
            Self::CommitBeyondLog { commit, last } => write!(
                f,
                "the hard state commits entry {commit}, the log ends at {last}"
            ),
            Self::EntryKind { index, kind } => {
                write!(f, "entry {index} is of the unknown kind {kind}")
            }
        }
    }
}

impl std::error::Error for RecoverError {}

/// The kind of an entry that carries a payload for the shard, or nothing
/// (the entry a new leader begins its term with).
pub(crate) const KIND_NORMAL: u8 = EntryType::EntryNormal as u8;

/// The kind of an entry that changes the members of the group.
pub(crate) const KIND_CONF: u8 = EntryType::EntryConfChangeV2 as u8;

/// The members of a group: those that vote and count towards a majority,
/// and the learners, which are sent the log and neither vote nor count.
///
/// Empty for a member that was started to join a group and has not been
/// told yet who is in it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Members {
    /// In ascending order.
    voters: Vec<u64>,
    /// In ascending order.
    learners: Vec<u64>,
}

impl Members {
    /// # Panics
    ///
    /// If a member is named twice or has the id 0, which is not a valid id.
    pub fn new(voters: &[u64], learners: &[u64]) -> Self {
        let mut members = Self {
            voters: voters.to_vec(),
            learners: learners.to_vec(),
        };
        members.voters.sort_unstable();
        members.learners.sort_unstable();
        let mut all: Vec<u64> = voters.iter().chain(learners).copied().collect();
        all.sort_unstable();
        assert!(!all.contains(&0), "0 is not the id of a member");
        assert!(
            all.windows(2).all(|pair| pair[0] != pair[1]),
            "a member is named twice"
        );
        members
    }

    /// The members that vote, in ascending order.
    pub fn voters(&self) -> &[u64] {
        &self.voters
    }

    /// The learners, in ascending order.
    pub fn learners(&self) -> &[u64] {
        &self.learners
    }

    /// `true` if `id` votes.
    pub fn is_voter(&self, id: u64) -> bool {
        self.voters.binary_search(&id).is_ok()
    }

    /// `true` if `id` is a learner.
    pub fn is_learner(&self, id: u64) -> bool {
        self.learners.binary_search(&id).is_ok()
    }

    /// `true` if `id` is a member of either kind.
    pub fn contains(&self, id: u64) -> bool {
        self.is_voter(id) || self.is_learner(id)
    }

    /// `true` if there is no member.
    pub fn is_empty(&self) -> bool {
        self.voters.is_empty() && self.learners.is_empty()
    }

    /// The members the protocol names. It hands them out in no order.
    ///
    /// This crate makes no change that takes two steps, so nobody is on
    /// the way out (`voters_outgoing`) or due to become a learner
    /// (`learners_next`). A state that says otherwise came from a leader
    /// that does not run this code; who is on the way out still votes.
    pub(crate) fn from_conf_state(state: &ConfState) -> Self {
        let mut voters = state.voters.clone();
        for id in &state.voters_outgoing {
            if !voters.contains(id) {
                voters.push(*id);
            }
        }
        let learners: Vec<u64> = state
            .learners
            .iter()
            .chain(&state.learners_next)
            .copied()
            .filter(|id| !voters.contains(id))
            .collect();
        Self::new(&voters, &learners)
    }

    fn conf_state(&self) -> ConfState {
        ConfState {
            voters: self.voters.clone(),
            learners: self.learners.clone(),
            ..Default::default()
        }
    }
}

/// What an entry counts for on its way to another member on top of its
/// payload: its index, its term and what frames them.
pub const ENTRY_OVERHEAD: u64 = 24;

/// How long the entries of a log are, as running totals, so that the length
/// of any stretch of them is the difference of two numbers.
#[derive(Clone, Debug, Default)]
struct Sizes {
    /// The total in front of the first entry held.
    before: u64,
    /// The total at the end of every entry held.
    ends: VecDeque<u64>,
}

impl Sizes {
    fn push(&mut self, payload: usize) {
        let end = self.up_to(self.ends.len());
        self.ends.push_back(end + payload as u64 + ENTRY_OVERHEAD);
    }

    fn truncate(&mut self, entries: usize) {
        self.ends.truncate(entries);
    }

    fn drop_first(&mut self, entries: usize) {
        self.before = self.up_to(entries);
        self.ends.drain(..entries);
    }

    /// The total at the end of the first `entries` entries.
    fn up_to(&self, entries: usize) -> u64 {
        match entries {
            0 => self.before,
            entries => self.ends[entries - 1],
        }
    }
}

/// Logs that hold the same entries are equal. Where the totals begin
/// depends on what a log held before, and says nothing about it.
impl PartialEq for Sizes {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for Sizes {}

/// The log of one shard: the entries behind its latest snapshot, the hard
/// state and the members of the group. See the [module](self).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardLog {
    /// The members as of `base`.
    base_members: Members,
    /// The changes of the members that were applied behind `base`, in
    /// ascending order: the index of the entry and the members from that
    /// entry on.
    changes: Vec<(u64, Members)>,
    /// The members as of `snapshot`; those as of `base` while there is no
    /// snapshot.
    snapshot_members: Members,
    hard_state: HardState,
    /// The entry all held entries follow: where the latest snapshot ends,
    /// or index 0 and term 0 in a log that has not had a snapshot.
    base: SnapshotMark,
    /// The entries `base.index + 1`, `base.index + 2`, and so on.
    entries: VecDeque<StoredEntry>,
    /// How long those entries are.
    sizes: Sizes,
    /// Where the latest snapshot of the shard ends that can be sent to
    /// another member; at or behind `base`.
    snapshot: Option<SnapshotMark>,
    /// The highest index the protocol asked a snapshot for and got none;
    /// 0 if it has not.
    wanted: Cell<u64>,
    /// See [`name_committed`](Self::name_committed).
    name_committed: Cell<bool>,
    /// See [`hold_sends`](Self::hold_sends).
    hold_sends: Cell<bool>,
}

impl ShardLog {
    /// The log of a shard that has never held anything, in a group that
    /// begins with these members, all of them voting.
    ///
    /// # Panics
    ///
    /// If `voters` is empty, names a member twice or names member 0, which
    /// is not a valid id.
    pub fn new(voters: &[u64]) -> Self {
        assert!(!voters.is_empty(), "a group has at least one member");
        Self::with_members(Members::new(voters, &[]))
    }

    /// The log of a shard that has never held anything, in a group that
    /// begins with these members. With no members, it is the log of a
    /// member that joins a group: it takes what a leader sends it, and
    /// learns the members from the entries or from a snapshot.
    pub fn with_members(members: Members) -> Self {
        Self {
            base_members: members.clone(),
            changes: Vec::new(),
            snapshot_members: members,
            hard_state: HardState::default(),
            base: SnapshotMark::default(),
            entries: VecDeque::new(),
            sizes: Sizes::default(),
            snapshot: None,
            wanted: Cell::new(0),
            name_committed: Cell::new(false),
            hold_sends: Cell::new(false),
        }
    }

    /// The log after a restart.
    ///
    /// `state` is what was read back from the write-ahead log, and `base`
    /// says where the snapshot ends that the shard's contents were loaded
    /// from (index 0 and term 0 if there was none). Entries up to `base`
    /// are dropped: the snapshot holds their effect. If the whole log ends
    /// before `base`, it is void and the log begins anew behind `base`. So
    /// it is if the log holds another entry at `base.index` than the
    /// snapshot ends at and does not know its own to be committed: a
    /// snapshot holds committed entries only, so the log's entry was never
    /// committed, and neither was what follows it. That is the log of a
    /// member that was sent a snapshot and went down before it had written
    /// the snapshot's mark.
    ///
    /// `voters` are the members as of `base`, all of them voting; see
    /// [`recover_with`](Self::recover_with) for a group that has learners,
    /// or none yet.
    pub fn recover(
        voters: &[u64],
        state: &LogState,
        base: SnapshotMark,
    ) -> Result<Self, RecoverError> {
        assert!(!voters.is_empty(), "a group has at least one member");
        Self::recover_with(Members::new(voters, &[]), state, base)
    }

    /// As [`recover`](Self::recover), with the members as of `base`: those
    /// the snapshot was kept with, or those the group began with if there
    /// was none. Changes of the members behind `base` are entries of the
    /// log and take effect when they are applied again.
    ///
    /// # What is committed
    ///
    /// A leader proposes a change of the members only when it has applied
    /// every earlier one in its log, and what is applied is committed. So
    /// of the changes a log holds, all but the last are committed, whatever
    /// the hard state says, and the log that is returned knows it: its
    /// commit index is at least the index of the last change but one.
    ///
    /// That matters to a member which asks to be elected. It does so with
    /// the members it has applied, and the protocol holds it back while a
    /// change is committed and not applied. The members it asks with are
    /// then at most one change behind those of any other member, and two
    /// groups one change apart cannot both find a majority. The hard state
    /// alone gives that only if it reached the disk with the entries: a
    /// ready writes the entries first and the commit index behind them
    /// ([`Group::ready`](crate::group::Group::ready)), and a write that was
    /// cut short between the two leaves the later change without the commit
    /// of the earlier one.
    pub fn recover_with(
        members: Members,
        state: &LogState,
        base: SnapshotMark,
    ) -> Result<Self, RecoverError> {
        let mut log = Self::with_members(members);
        log.base = base;
        log.snapshot = (base.index > 0).then_some(base);
        if let Some(mark) = state.snapshot()
            && mark.index > base.index
        {
            return Err(RecoverError::SnapshotBehindLog {
                base: base.index,
                mark: mark.index,
            });
        }
        let committed = state.hard_state().map_or(0, |hard_state| hard_state.commit);
        let reaches_base = state.last_index().is_some_and(|last| last >= base.index);
        let diverges = state
            .entry(base.index)
            .is_some_and(|entry| entry.term != base.term && committed < base.index);
        if reaches_base && !diverges {
            let first = state.first_index().unwrap_or(0);
            if first > base.index + 1 {
                return Err(RecoverError::Gap {
                    expected: base.index + 1,
                    found: first,
                });
            }
            if let Some(entry) = state.entry(base.index)
                && entry.term != base.term
            {
                return Err(RecoverError::TermMismatch {
                    index: base.index,
                    snapshot: base.term,
                    log: entry.term,
                });
            }
            for (index, entry) in state.entries().filter(|(index, _)| *index > base.index) {
                if entry.kind != KIND_NORMAL && entry.kind != KIND_CONF {
                    return Err(RecoverError::EntryKind {
                        index,
                        kind: entry.kind,
                    });
                }
                log.entries.push_back(entry.clone());
                log.sizes.push(entry.data.len());
            }
        }
        if let Some(hard_state) = state.hard_state() {
            log.hard_state = hard_state;
        }
        // What a snapshot holds is committed, whether or not the hard state
        // that said so was written. So is every change of the members but
        // the last.
        log.hard_state.commit = log.hard_state.commit.max(base.index);
        let mut changes = (log.first_index()..=log.last_index())
            .rev()
            .filter(|index| log.is_conf(*index));
        if let Some(earlier) = changes.nth(1) {
            log.hard_state.commit = log.hard_state.commit.max(earlier);
        }
        if log.hard_state.commit > log.last_index() {
            return Err(RecoverError::CommitBeyondLog {
                commit: log.hard_state.commit,
                last: log.last_index(),
            });
        }
        Ok(log)
    }

    /// The members of the group that vote, as of the last entry applied.
    pub fn voters(&self) -> &[u64] {
        self.members().voters()
    }

    /// The members of the group as of the last entry applied.
    pub fn members(&self) -> &Members {
        match self.changes.last() {
            Some((_, members)) => members,
            None => &self.base_members,
        }
    }

    /// The members as of [`base`](Self::base), the entry the log begins
    /// behind.
    pub fn base_members(&self) -> &Members {
        &self.base_members
    }

    /// The members as of the end of the latest snapshot that can be sent to
    /// another member ([`snapshot_mark`](Self::snapshot_mark)): what the
    /// snapshot has to be kept and sent with. Those the log was made with
    /// while there is no snapshot.
    pub fn snapshot_members(&self) -> &Members {
        &self.snapshot_members
    }

    /// The members as of the entry `index`, which is applied and not
    /// before [`base`](Self::base).
    fn members_at(&self, index: u64) -> &Members {
        debug_assert!(index >= self.base.index);
        let later = self.changes.partition_point(|(at, _)| *at <= index);
        match later.checked_sub(1) {
            Some(last) => &self.changes[last].1,
            None => &self.base_members,
        }
    }

    /// The members the group began with, in a log that was opened without
    /// any and holds nothing.
    pub(crate) fn set_first_members(&mut self, members: Members) {
        debug_assert!(self.base.index == 0 && self.changes.is_empty());
        self.base_members = members;
    }

    /// The entry `index` was applied and changed the members to `members`.
    ///
    /// # Panics
    ///
    /// If the log does not hold a change of the members at `index`, or has
    /// been told of a change at or behind it.
    pub(crate) fn set_members(&mut self, index: u64, members: Members) {
        assert!(self.is_conf(index), "entry {index} changes no members");
        assert!(
            self.changes.last().is_none_or(|(last, _)| *last < index),
            "the change of the members at {index} is not the latest"
        );
        self.changes.push((index, members));
    }

    /// `true` if the log holds the entry `index` and it is a change of the
    /// members.
    pub fn is_conf(&self, index: u64) -> bool {
        self.entry(index)
            .is_some_and(|entry| entry.kind == KIND_CONF)
    }

    /// The hard state last set.
    pub fn hard_state(&self) -> HardState {
        self.hard_state
    }

    /// The entry all held entries follow: where the latest snapshot ends,
    /// or index 0 and term 0.
    pub fn base(&self) -> SnapshotMark {
        self.base
    }

    /// Index of the first entry the log can hold: the one behind
    /// [`base`](Self::base).
    pub fn first_index(&self) -> u64 {
        self.base.index + 1
    }

    /// Index of the last entry held, or of [`base`](Self::base) if none is.
    pub fn last_index(&self) -> u64 {
        self.base.index + self.entries.len() as u64
    }

    /// The entry with this index, if it is held.
    pub fn entry(&self, index: u64) -> Option<&StoredEntry> {
        let at = index.checked_sub(self.first_index())?;
        self.entries.get(usize::try_from(at).ok()?)
    }

    /// The term of the entry with this index, if the log knows it: of an
    /// entry it holds, or of [`base`](Self::base).
    pub fn term(&self, index: u64) -> Option<u64> {
        if index == self.base.index {
            return Some(self.base.term);
        }
        self.entry(index).map(|entry| entry.term)
    }

    /// Sets the hard state and writes it to the log.
    pub fn set_hard_state(&mut self, wal: &mut RecordWriter, out: &mut Vec<u8>, state: HardState) {
        wal.hard_state(out, state);
        self.hard_state = state;
    }

    /// Appends consecutive entries and writes them to the log. If the log
    /// already holds the first of them, that entry and all behind it are
    /// replaced.
    ///
    /// # Panics
    ///
    /// If the entries are not consecutive, do not begin within or right
    /// behind the entries held, or are not entries the log keeps (see
    /// [`kept_entry`]). The consensus protocol never appends such entries
    /// from messages that passed [`Group::step`](crate::group::Group::step).
    /// If an entry is replaced behind which a change of the members was
    /// applied: what is applied is committed and is never replaced.
    pub fn append(&mut self, wal: &mut RecordWriter, out: &mut Vec<u8>, entries: Vec<Entry>) {
        let Some(first) = entries.first() else {
            return;
        };
        assert!(
            first.index >= self.first_index() && first.index <= self.last_index() + 1,
            "entries from {} do not continue a log that holds {} to {}",
            first.index,
            self.first_index(),
            self.last_index()
        );
        for (at, entry) in entries.iter().enumerate() {
            assert_eq!(entry.index, first.index + at as u64, "entries in order");
            assert!(
                kept_entry(entry),
                "entry {} is not plain or a change of the members",
                entry.index
            );
        }
        assert!(
            self.changes.last().is_none_or(|(at, _)| *at < first.index),
            "entries from {} replace a change of the members that was applied",
            first.index
        );
        wal.entries(
            out,
            first.index,
            entries.iter().map(|entry| EntryRef {
                term: entry.term,
                kind: kind_of(entry),
                data: &entry.data,
            }),
        );
        let kept = (first.index - self.first_index()) as usize;
        self.entries.truncate(kept);
        self.sizes.truncate(kept);
        for entry in &entries {
            self.sizes.push(entry.data.len());
        }
        // The payloads are moved, not copied: the log keeps the very
        // allocation the protocol handed over.
        self.entries
            .extend(entries.into_iter().map(|entry| StoredEntry {
                term: entry.term,
                kind: kind_of(&entry),
                data: entry.data.into(),
            }));
    }

    /// Records that the shard's contents were replaced by a snapshot that
    /// ends at `mark` and has the members this log has, and writes that to
    /// the log. Every entry held is dropped; the log goes on behind `mark`.
    pub fn install_snapshot(
        &mut self,
        wal: &mut RecordWriter,
        out: &mut Vec<u8>,
        mark: SnapshotMark,
    ) {
        let members = self.members().clone();
        self.install_snapshot_with(wal, out, mark, members);
    }

    /// As [`install_snapshot`](Self::install_snapshot), for a snapshot with
    /// `members` as of its end; the log goes on with them.
    pub fn install_snapshot_with(
        &mut self,
        wal: &mut RecordWriter,
        out: &mut Vec<u8>,
        mark: SnapshotMark,
        members: Members,
    ) {
        wal.snapshot(out, mark);
        self.entries.clear();
        self.sizes = Sizes::default();
        self.base = mark;
        self.changes.clear();
        self.base_members = members.clone();
        self.snapshot_members = members;
        self.snapshot = Some(mark);
        self.hard_state.commit = self.hard_state.commit.max(mark.index);
    }

    /// Where the latest snapshot ends that can be sent to another member.
    pub fn snapshot_mark(&self) -> Option<SnapshotMark> {
        self.snapshot
    }

    /// The index at or above which the protocol wanted a snapshot for
    /// another member since the last call, when the log had none to offer.
    pub fn take_wanted(&self) -> Option<u64> {
        let wanted = self.wanted.replace(0);
        (wanted > 0).then_some(wanted)
    }

    /// Writes the log as it follows a snapshot of the shard that ends at
    /// `mark` and is kept: the mark, the entries behind it and the hard
    /// state. Written at the beginning of a segment, this makes the
    /// segments before it dispensable. The snapshot is the one offered to
    /// other members from now on, with the members as of `mark`
    /// ([`snapshot_members`](Self::snapshot_members)).
    ///
    /// The shard has applied the entries up to `mark`, or it could not have
    /// made the snapshot: the changes of the members among them are known
    /// to the log.
    ///
    /// # Panics
    ///
    /// If `mark` is before [`base`](Self::base), is not committed, or names
    /// another term than the log holds at its index.
    pub fn checkpoint(&mut self, wal: &mut RecordWriter, out: &mut Vec<u8>, mark: SnapshotMark) {
        assert!(
            mark.index >= self.base.index && mark.index <= self.hard_state.commit,
            "a snapshot at {} of a log that begins behind {} and has committed {}",
            mark.index,
            self.base.index,
            self.hard_state.commit
        );
        assert_eq!(
            self.term(mark.index),
            Some(mark.term),
            "the term at the mark"
        );
        wal.snapshot(out, mark);
        let behind = (mark.index - self.base.index) as usize;
        wal.entries(
            out,
            mark.index + 1,
            self.entries.iter().skip(behind).map(|entry| EntryRef {
                term: entry.term,
                kind: entry.kind,
                data: &entry.data,
            }),
        );
        wal.hard_state(out, self.hard_state);
        self.snapshot = Some(mark);
        self.snapshot_members = self.members_at(mark.index).clone();
    }

    /// While `on`, the protocol is told where a range of entries ends
    /// instead of being handed the entries: [`Storage::entries`] returns
    /// the last entry of the range alone, without its payload.
    ///
    /// For the one place where the protocol reads entries only to hand
    /// them on: the committed entries of a ready, which it takes from the
    /// range it is given and counts as handed out up to the last of them.
    /// A caller that applies entries from this log itself
    /// ([`GroupConfig::committed_in_ready`](crate::group::GroupConfig::committed_in_ready))
    /// switches this on around that call, so that a long range of
    /// committed entries is not copied to be dropped.
    pub(crate) fn name_committed(&self, on: bool) {
        self.name_committed.set(on);
    }

    /// While `on`, the protocol gets no entries to send to another member:
    /// [`Storage::entries`] answers a request for them with "temporarily
    /// unavailable", which makes the protocol send nothing where it would
    /// have sent them, and leaves everything else as it is. Entries for any
    /// other purpose are handed out as always.
    ///
    /// For a step of the protocol that would send a member entries it was
    /// sent a moment ago; see *A member that is behind* in
    /// [`group`](crate::group).
    pub(crate) fn hold_sends(&self, on: bool) {
        self.hold_sends.set(on);
    }

    /// The index to [`compact`](Self::compact) to after a snapshot that
    /// ends at `index`, if the entries before the snapshot's end are kept
    /// until they add up to `bytes` of payload: with them a member that is
    /// a little behind is brought up to date from the log.
    pub fn keep_before(&self, index: u64, bytes: u64) -> u64 {
        let mut at = index.min(self.last_index());
        let mut kept: u64 = 0;
        while at > self.base.index && kept < bytes {
            kept += self.entry(at).map_or(0, |entry| entry.data.len() as u64);
            at -= 1;
        }
        at.max(self.base.index)
    }

    /// What the entries behind `after` up to and including `to` count for
    /// on their way to another member: their payloads and
    /// [`ENTRY_OVERHEAD`] for each. Entries this log does not hold count
    /// for nothing. Takes the same time for any number of entries.
    pub fn bytes_between(&self, after: u64, to: u64) -> u64 {
        let place = |index: u64| index.clamp(self.base.index, self.last_index()) - self.base.index;
        let (after, to) = (place(after), place(to));
        if after >= to {
            return 0;
        }
        self.sizes.up_to(to as usize) - self.sizes.up_to(after as usize)
    }

    /// Drops the entries up to and including `index` from memory, after a
    /// snapshot of the shard that ends there or later was made. A member
    /// that still needs one of them can then only be brought up to date
    /// with a snapshot.
    ///
    /// Nothing is written to the log: the snapshot itself is what makes the
    /// entries dispensable, and [`recover`](Self::recover) drops them again.
    /// An `index` at or before [`base`](Self::base) changes nothing.
    ///
    /// # Panics
    ///
    /// If `index` is not committed, or behind the latest snapshot.
    pub fn compact(&mut self, index: u64) {
        if index <= self.base.index {
            return;
        }
        assert!(
            index <= self.hard_state.commit,
            "entry {index} is not committed (commit index {})",
            self.hard_state.commit
        );
        assert!(
            self.snapshot.is_some_and(|mark| mark.index >= index),
            "no snapshot holds entry {index}"
        );
        let term = self.term(index).expect("a committed entry is held");
        // The changes up to `index` are applied: the snapshot that holds
        // the entry was made of what the shard had applied.
        let members = self.members_at(index).clone();
        self.changes.retain(|(at, _)| *at > index);
        self.base_members = members;
        let dropped = (index - self.base.index) as usize;
        self.entries.drain(..dropped);
        self.sizes.drop_first(dropped);
        self.base = SnapshotMark { index, term };
    }
}

/// `true` for an entry that carries a payload for the shard or nothing at
/// all, and neither a change of the group's members nor a context.
pub fn plain_entry(entry: &Entry) -> bool {
    entry.get_entry_type() == EntryType::EntryNormal && entry.context.is_empty() && !entry.sync_log
}

/// `true` for an entry as this crate proposes and stores them: a
/// [plain](plain_entry) one, or a change of the group's members in the
/// form this crate proposes (the protocol's second form, which can name
/// learners), without a context. The log keeps the kind and the payload of
/// an entry and nothing else of it.
pub fn kept_entry(entry: &Entry) -> bool {
    let kind = entry.get_entry_type();
    (kind == EntryType::EntryNormal || kind == EntryType::EntryConfChangeV2)
        && entry.context.is_empty()
        && !entry.sync_log
}

/// The kind an entry is stored with.
fn kind_of(entry: &Entry) -> u8 {
    entry.get_entry_type() as u8
}

/// An entry as the protocol is handed it: index, term and kind, without
/// the payload.
fn bare_entry(index: u64, stored: &StoredEntry) -> Entry {
    let mut entry = Entry {
        term: stored.term,
        index,
        ..Default::default()
    };
    if stored.kind == KIND_CONF {
        entry.set_entry_type(EntryType::EntryConfChangeV2);
    }
    entry
}

impl Storage for ShardLog {
    fn initial_state(&self) -> raft::Result<RaftState> {
        let hard_state = RaftHardState {
            term: self.hard_state.term,
            vote: self.hard_state.vote,
            commit: self.hard_state.commit,
        };
        // The protocol starts from the entry the shard has applied, which
        // is the one the log begins behind.
        Ok(RaftState::new(hard_state, self.base_members.conf_state()))
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        // Only a request for entries to send may be answered this way.
        if self.hold_sends.get() && context.can_async() {
            return Err(StorageError::LogTemporarilyUnavailable.into());
        }
        if low < self.first_index() {
            return Err(StorageError::Compacted.into());
        }
        assert!(
            high <= self.last_index() + 1,
            "entries up to {high} asked of a log that ends at {}",
            self.last_index()
        );
        if self.name_committed.get() && low < high {
            let stored = self.entry(high - 1).expect("the range was checked");
            return Ok(vec![bare_entry(high - 1, stored)]);
        }
        let max_size = max_size.into();
        let mut entries = Vec::new();
        let mut payload: u64 = 0;
        for index in low..high {
            let stored = self.entry(index).expect("the range was checked");
            // With its kind: before it asks to be elected, the protocol
            // looks for changes of the members that are committed and not
            // applied.
            let mut entry = bare_entry(index, stored);
            entry.data = stored.data.to_vec();
            entries.push(entry);
            // An entry is longer than its payload, so once the payloads
            // exceed the limit the entries do, and the exact cut below
            // needs no more of them.
            payload += stored.data.len() as u64;
            if max_size.is_some_and(|max| payload > max) {
                break;
            }
        }
        raft::util::limit_size(&mut entries, max_size);
        Ok(entries)
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        if idx < self.base.index {
            return Err(StorageError::Compacted.into());
        }
        ShardLog::term(self, idx).ok_or_else(|| StorageError::Unavailable.into())
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(ShardLog::first_index(self))
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(ShardLog::last_index(self))
    }

    /// Where the latest snapshot ends and who the members were as of its
    /// end, without the snapshot's contents: this log does not hold them.
    /// "Temporarily unavailable" while there is no snapshot at or above
    /// `request_index`, or none that names the member `to` it is for;
    /// [`take_wanted`](ShardLog::take_wanted) then says that one is wanted.
    ///
    /// A member goes on from a snapshot only if the snapshot names it. One
    /// that was added behind the end of the latest snapshot needs a later
    /// one, which ends at or behind the entry that added it.
    fn snapshot(&self, request_index: u64, to: u64) -> raft::Result<Snapshot> {
        match self.snapshot {
            Some(mark) if mark.index >= request_index && self.snapshot_members.contains(to) => {
                Ok(Snapshot {
                    metadata: Some(SnapshotMetadata {
                        conf_state: Some(self.snapshot_members.conf_state()),
                        index: mark.index,
                        term: mark.term,
                    }),
                    ..Default::default()
                })
            }
            _ => {
                // Where the member was added, if that is why: the first
                // change that names it. A snapshot that does not name it
                // ends before that change.
                let added = self
                    .changes
                    .iter()
                    .find(|(_, members)| members.contains(to));
                let added = added.map_or(0, |(index, _)| *index);
                let wanted = self.wanted.get().max(request_index).max(added);
                self.wanted.set(wanted.max(1));
                Err(StorageError::SnapshotTemporarilyUnavailable.into())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use raft::Error;

    use super::*;
    use crate::wal::{Identity, Replay, SegmentHeader};

    fn entry(index: u64, term: u64, data: &[u8]) -> Entry {
        Entry {
            index,
            term,
            data: data.to_vec(),
            ..Default::default()
        }
    }

    const IDENTITY: Identity = Identity {
        cluster: 1,
        node: 1,
        shard: 0,
        shards: 1,
    };

    /// A segment and the writer behind its header.
    fn segment() -> (Vec<u8>, RecordWriter) {
        segment_at(0, 1)
    }

    /// Segment `sequence` of a log, begun for the entry at `first_index`.
    fn segment_at(sequence: u64, first_index: u64) -> (Vec<u8>, RecordWriter) {
        let mut bytes = Vec::new();
        let header = SegmentHeader {
            identity: IDENTITY,
            sequence,
            first_index,
        };
        let wal = RecordWriter::new(header.encode(&mut bytes));
        (bytes, wal)
    }

    fn replay(bytes: &[u8]) -> LogState {
        replay_all(&[bytes])
    }

    fn replay_all(segments: &[&[u8]]) -> LogState {
        let mut replay = Replay::new(IDENTITY);
        for bytes in segments {
            replay.segment(bytes).unwrap();
        }
        replay.into_state()
    }

    fn compacted<T: std::fmt::Debug>(result: raft::Result<T>) -> bool {
        matches!(result, Err(Error::Store(StorageError::Compacted)))
    }

    fn context() -> GetEntriesContext {
        GetEntriesContext::empty(false)
    }

    #[test]
    fn an_empty_log_is_what_the_protocol_expects_of_a_new_member() {
        let log = ShardLog::new(&[1, 2, 3]);
        let state = log.initial_state().unwrap();
        assert!(state.initialized());
        assert_eq!(state.conf_state.voters, [1, 2, 3]);
        assert_eq!(state.hard_state, RaftHardState::default());
        assert_eq!(Storage::first_index(&log).unwrap(), 1);
        assert_eq!(Storage::last_index(&log).unwrap(), 0);
        assert_eq!(Storage::term(&log, 0).unwrap(), 0);
        assert!(matches!(
            Storage::term(&log, 1),
            Err(Error::Store(StorageError::Unavailable))
        ));
        assert!(matches!(
            log.snapshot(0, 2),
            Err(Error::Store(StorageError::SnapshotTemporarilyUnavailable))
        ));
    }

    #[test]
    fn appended_entries_are_read_back_and_a_run_replaces_what_it_overlaps() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        log.append(
            &mut wal,
            &mut bytes,
            vec![entry(1, 1, b"a"), entry(2, 1, b"b"), entry(3, 1, b"c")],
        );
        log.append(&mut wal, &mut bytes, vec![]);
        assert_eq!(log.last_index(), 3);
        let read = log.entries(1, 4, None, context()).unwrap();
        assert_eq!(
            read,
            [entry(1, 1, b"a"), entry(2, 1, b"b"), entry(3, 1, b"c")]
        );
        assert_eq!(log.entries(2, 3, None, context()).unwrap().len(), 1);
        assert!(log.entries(2, 2, None, context()).unwrap().is_empty());

        log.append(&mut wal, &mut bytes, vec![entry(2, 2, b"x")]);
        assert_eq!(log.last_index(), 2);
        assert_eq!(Storage::term(&log, 2).unwrap(), 2);
        assert_eq!(
            log.entries(1, 3, None, context()).unwrap(),
            [entry(1, 1, b"a"), entry(2, 2, b"x")]
        );

        // The records written say the same as the memory.
        let recovered = ShardLog::recover(&[1], &replay(&bytes), SnapshotMark::default()).unwrap();
        assert_eq!(recovered, log);
    }

    #[test]
    fn a_size_limit_cuts_the_entries_returned_but_never_to_none() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        let entries: Vec<Entry> = (1..=10).map(|i| entry(i, 1, &[7; 100])).collect();
        log.append(&mut wal, &mut bytes, entries.clone());
        let all = log.entries(1, 11, None, context()).unwrap();
        assert_eq!(all.len(), 10);
        let one = u64::from(raft::util::entry_approximate_size(&all[0]) as u32);
        for (limit, expected) in [(0, 1), (one, 1), (2 * one + 20, 2), (5 * one + 50, 5)] {
            let read = log.entries(1, 11, limit, context()).unwrap();
            assert_eq!(read.len(), expected, "limit {limit}");
            assert_eq!(read[..], all[..expected]);
        }
        assert_eq!(log.entries(1, 11, u64::MAX, context()).unwrap(), all);
    }

    #[test]
    #[should_panic(expected = "asked of a log that ends at 1")]
    fn entries_beyond_the_end_are_a_bug_of_the_caller() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        log.append(&mut wal, &mut bytes, vec![entry(1, 1, b"a")]);
        let _ = log.entries(1, 3, None, context());
    }

    #[test]
    #[should_panic(expected = "do not continue a log")]
    fn a_gap_is_not_appended() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        log.append(&mut wal, &mut bytes, vec![entry(2, 1, b"a")]);
    }

    #[test]
    #[should_panic(expected = "is not plain")]
    fn an_entry_with_a_context_is_not_appended() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        let mut with_context = entry(1, 1, b"a");
        with_context.context = b"c".to_vec();
        log.append(&mut wal, &mut bytes, vec![with_context]);
    }

    #[test]
    fn compaction_drops_entries_from_memory_and_keeps_the_term_before_the_first() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        let entries: Vec<Entry> = (1..=5).map(|i| entry(i, i, b"d")).collect();
        log.append(&mut wal, &mut bytes, entries.clone());
        log.set_hard_state(
            &mut wal,
            &mut bytes,
            HardState {
                term: 5,
                vote: 1,
                commit: 4,
            },
        );
        let mark = SnapshotMark { index: 3, term: 3 };
        let (mut next, mut next_wal) = segment_at(1, 4);
        log.checkpoint(&mut next_wal, &mut next, mark);
        log.compact(3);
        log.compact(2);
        assert_eq!(log.base(), mark);
        assert_eq!(Storage::first_index(&log).unwrap(), 4);
        assert_eq!(Storage::last_index(&log).unwrap(), 5);
        assert_eq!(Storage::term(&log, 3).unwrap(), 3);
        assert!(compacted(Storage::term(&log, 2)));
        assert!(compacted(log.entries(3, 5, None, context())));
        assert_eq!(log.entries(4, 6, None, context()).unwrap(), entries[3..]);

        // A restart from the same snapshot finds the same log: in the
        // segment that was written to before, in the one that was begun
        // for the snapshot, whatever of it reached the disk, and in both.
        let recovered = ShardLog::recover(&[1], &replay(&bytes), mark).unwrap();
        assert_eq!(recovered, log);
        let recovered = ShardLog::recover(&[1], &replay(&next), mark).unwrap();
        assert_eq!(recovered, log);
        let header = crate::wal::SEGMENT_HEADER_LEN;
        for len in header..=next.len() {
            let mut replay = Replay::new(IDENTITY);
            replay.segment(&bytes).unwrap();
            replay.segment(&next[..len]).unwrap();
            let recovered = ShardLog::recover(&[1], replay.state(), mark).unwrap();
            assert_eq!(recovered, log, "{len} bytes of the new segment");
        }

        let mark = SnapshotMark { index: 4, term: 4 };
        log.checkpoint(&mut next_wal, &mut next, mark);
        log.compact(4);
        assert_eq!(log.last_index(), 5);
        assert_eq!(log.first_index(), 5);
        let state = replay_all(&[&bytes, &next]);
        assert_eq!(ShardLog::recover(&[1], &state, mark).unwrap(), log);
    }

    #[test]
    fn a_snapshot_is_offered_once_one_is_kept_and_asked_for_until_then() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1, 2]);
        let entries: Vec<Entry> = (1..=4).map(|i| entry(i, 1, b"data")).collect();
        log.append(&mut wal, &mut bytes, entries.clone());
        let hard_state = HardState {
            term: 1,
            vote: 1,
            commit: 4,
        };
        log.set_hard_state(&mut wal, &mut bytes, hard_state);
        let unavailable = |result: raft::Result<Snapshot>| {
            matches!(
                result,
                Err(Error::Store(StorageError::SnapshotTemporarilyUnavailable))
            )
        };

        assert_eq!(log.take_wanted(), None);
        assert!(unavailable(log.snapshot(0, 2)));
        assert_eq!(log.take_wanted(), Some(1));
        assert_eq!(log.take_wanted(), None);

        let mark = SnapshotMark { index: 2, term: 1 };
        log.checkpoint(&mut wal, &mut bytes, mark);
        assert_eq!(log.snapshot_mark(), Some(mark));
        // The entries stay until they are compacted.
        assert_eq!(log.first_index(), 1);
        let snapshot = log.snapshot(2, 2).unwrap();
        let metadata = snapshot.metadata.unwrap();
        assert_eq!((metadata.index, metadata.term), (2, 1));
        assert_eq!(metadata.conf_state.unwrap().voters, [1, 2]);
        assert!(snapshot.data.is_empty());
        assert_eq!(log.take_wanted(), None);

        // A member that asks for a later one waits for it.
        assert!(unavailable(log.snapshot(4, 2)));
        assert!(unavailable(log.snapshot(3, 2)));
        assert_eq!(log.take_wanted(), Some(4));
    }

    #[test]
    fn entries_before_a_snapshot_are_kept_up_to_a_size() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        let entries: Vec<Entry> = (1..=6).map(|i| entry(i, 1, b"0123456789")).collect();
        log.append(&mut wal, &mut bytes, entries.clone());
        assert_eq!(log.keep_before(5, 0), 5);
        assert_eq!(log.keep_before(5, 1), 4);
        assert_eq!(log.keep_before(5, 10), 4);
        assert_eq!(log.keep_before(5, 11), 3);
        assert_eq!(log.keep_before(5, 1 << 30), 0);
        assert_eq!(log.keep_before(9, 20), 4);
    }

    #[test]
    fn the_length_of_a_stretch_is_that_of_its_entries() {
        // Against the entries themselves, for every stretch, also one that
        // begins before the log or ends behind it.
        fn check(log: &ShardLog) {
            let end = log.last_index() + 3;
            for after in 0..end {
                for to in 0..end {
                    let entries = (after + 1).max(log.first_index())..=to.min(log.last_index());
                    let expected: u64 = entries
                        .map(|index| {
                            let entry = &log.entries[(index - log.first_index()) as usize];
                            entry.data.len() as u64 + ENTRY_OVERHEAD
                        })
                        .sum();
                    assert_eq!(log.bytes_between(after, to), expected, "({after}, {to}]");
                }
            }
        }
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        check(&log);
        let run = |from: u64, to: u64, term: u64| -> Vec<Entry> {
            let data = |index: u64| vec![7; (index * 10 * term) as usize];
            (from..=to).map(|i| entry(i, term, &data(i))).collect()
        };
        log.append(&mut wal, &mut bytes, run(1, 8, 1));
        check(&log);
        // A run replaces what it overlaps.
        log.append(&mut wal, &mut bytes, run(5, 9, 2));
        check(&log);
        committed(&mut log, &mut wal, &mut bytes, 9);
        let mark = SnapshotMark { index: 7, term: 2 };
        log.checkpoint(&mut wal, &mut bytes, mark);
        for index in [3, 7] {
            log.compact(index);
            check(&log);
        }
        log.append(&mut wal, &mut bytes, run(10, 11, 3));
        check(&log);
        let recovered = ShardLog::recover(&[1], &replay(&bytes), mark).unwrap();
        assert_eq!(recovered.last_index(), 11);
        check(&recovered);
        let mark = SnapshotMark { index: 20, term: 3 };
        log.install_snapshot(&mut wal, &mut bytes, mark);
        check(&log);
        log.append(&mut wal, &mut bytes, run(21, 23, 3));
        check(&log);
    }

    #[test]
    #[should_panic(expected = "no snapshot holds entry 1")]
    fn an_entry_that_no_snapshot_holds_is_not_compacted() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        log.append(&mut wal, &mut bytes, vec![entry(1, 1, b"a")]);
        let hard_state = HardState {
            term: 1,
            vote: 1,
            commit: 1,
        };
        log.set_hard_state(&mut wal, &mut bytes, hard_state);
        log.compact(1);
    }

    #[test]
    #[should_panic(expected = "is not committed")]
    fn an_uncommitted_entry_is_not_compacted() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        log.append(&mut wal, &mut bytes, vec![entry(1, 1, b"a")]);
        log.compact(1);
    }

    #[test]
    fn an_installed_snapshot_replaces_the_entries() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1, 2]);
        log.append(
            &mut wal,
            &mut bytes,
            vec![entry(1, 1, b"a"), entry(2, 1, b"b")],
        );
        let mark = SnapshotMark { index: 9, term: 3 };
        log.install_snapshot(&mut wal, &mut bytes, mark);
        assert_eq!(log.base(), mark);
        assert_eq!(log.first_index(), 10);
        assert_eq!(log.last_index(), 9);
        assert_eq!(log.hard_state().commit, 9);
        log.append(&mut wal, &mut bytes, vec![entry(10, 3, b"c")]);

        let state = replay(&bytes);
        let recovered = ShardLog::recover(&[1, 2], &state, mark).unwrap();
        assert_eq!(recovered, log);
        // Without the snapshot the shard's contents are not those the log
        // goes on from.
        assert_eq!(
            ShardLog::recover(&[1, 2], &state, SnapshotMark::default()),
            Err(RecoverError::SnapshotBehindLog { base: 0, mark: 9 })
        );
    }

    #[test]
    fn recovery_checks_the_log_against_the_snapshot() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        let entries: Vec<Entry> = (3..=6).map(|i| entry(i, 2, b"d")).collect();
        // A log whose first segments were removed begins in the middle.
        wal.entries(
            &mut bytes,
            3,
            entries.iter().map(|e| EntryRef {
                term: e.term,
                kind: KIND_NORMAL,
                data: &e.data,
            }),
        );
        log.set_hard_state(
            &mut wal,
            &mut bytes,
            HardState {
                term: 2,
                vote: 1,
                commit: 5,
            },
        );
        let state = replay(&bytes);
        let at = |index, term| SnapshotMark { index, term };

        let recovered = ShardLog::recover(&[1], &state, at(4, 2)).unwrap();
        assert_eq!(recovered.first_index(), 5);
        assert_eq!(recovered.last_index(), 6);
        assert_eq!(recovered.hard_state().commit, 5);
        // The entry right behind the snapshot is the first of the log.
        assert_eq!(
            ShardLog::recover(&[1], &state, at(2, 1))
                .unwrap()
                .first_index(),
            3
        );

        assert_eq!(
            ShardLog::recover(&[1], &state, at(1, 1)),
            Err(RecoverError::Gap {
                expected: 2,
                found: 3
            })
        );
        assert_eq!(
            ShardLog::recover(&[1], &state, at(4, 1)),
            Err(RecoverError::TermMismatch {
                index: 4,
                snapshot: 1,
                log: 2
            })
        );
        assert_eq!(
            ShardLog::recover(&[1], &state, SnapshotMark::default()),
            Err(RecoverError::Gap {
                expected: 1,
                found: 3
            })
        );

        // A snapshot that ends behind the log makes the log void.
        let ahead = ShardLog::recover(&[1], &state, at(8, 3)).unwrap();
        assert_eq!(ahead.first_index(), 9);
        assert_eq!(ahead.last_index(), 8);
        assert_eq!(ahead.hard_state().commit, 8);
        assert_eq!(ahead.hard_state().term, 2);

        // So does one that ends at an entry which the log holds with
        // another term and has not committed: the snapshot was sent by a
        // later leader, and the member went down before it wrote that to
        // its log.
        log.set_hard_state(
            &mut wal,
            &mut bytes,
            HardState {
                term: 2,
                vote: 1,
                commit: 3,
            },
        );
        let other = ShardLog::recover(&[1], &replay(&bytes), at(4, 3)).unwrap();
        assert_eq!(other.first_index(), 5);
        assert_eq!(other.last_index(), 4);
        assert_eq!(other.hard_state().commit, 4);
    }

    #[test]
    fn recovery_refuses_a_commit_index_behind_the_log_and_foreign_entries() {
        let (mut bytes, mut wal) = segment();
        wal.entries(
            &mut bytes,
            1,
            [EntryRef {
                term: 1,
                kind: KIND_NORMAL,
                data: b"a",
            }],
        );
        wal.hard_state(
            &mut bytes,
            HardState {
                term: 1,
                vote: 1,
                commit: 2,
            },
        );
        assert_eq!(
            ShardLog::recover(&[1], &replay(&bytes), SnapshotMark::default()),
            Err(RecoverError::CommitBeyondLog { commit: 2, last: 1 })
        );

        let (mut bytes, mut wal) = segment();
        wal.entries(
            &mut bytes,
            1,
            [EntryRef {
                term: 1,
                kind: 1,
                data: b"a",
            }],
        );
        assert_eq!(
            ShardLog::recover(&[1], &replay(&bytes), SnapshotMark::default()),
            Err(RecoverError::EntryKind { index: 1, kind: 1 })
        );
    }

    fn change(index: u64, term: u64, data: &[u8]) -> Entry {
        let mut entry = entry(index, term, data);
        entry.set_entry_type(EntryType::EntryConfChangeV2);
        entry
    }

    fn committed(log: &mut ShardLog, wal: &mut RecordWriter, bytes: &mut Vec<u8>, commit: u64) {
        let hard_state = HardState {
            term: 1,
            vote: 1,
            commit,
        };
        log.set_hard_state(wal, bytes, hard_state);
    }

    #[test]
    fn members_are_kept_in_order_and_named_once() {
        let members = Members::new(&[3, 1, 2], &[9, 4]);
        assert_eq!(members.voters(), [1, 2, 3]);
        assert_eq!(members.learners(), [4, 9]);
        assert!(members.is_voter(2) && !members.is_learner(2) && members.contains(2));
        assert!(members.is_learner(9) && !members.is_voter(9) && members.contains(9));
        assert!(!members.contains(5));
        assert!(!members.is_empty());
        assert!(Members::default().is_empty());
        assert_eq!(Members::new(&[], &[]), Members::default());

        // The protocol names members in no order, and in a change of two
        // steps some of them twice.
        let state = ConfState {
            voters: vec![3, 1],
            learners: vec![7],
            voters_outgoing: vec![1, 2],
            learners_next: vec![2, 8],
            auto_leave: false,
        };
        let members = Members::from_conf_state(&state);
        assert_eq!(members, Members::new(&[1, 2, 3], &[7, 8]));
        let state = members.conf_state();
        assert_eq!((state.voters, state.learners), (vec![1, 2, 3], vec![7, 8]));
        assert!(state.voters_outgoing.is_empty() && state.learners_next.is_empty());
    }

    #[test]
    #[should_panic(expected = "a member is named twice")]
    fn a_member_is_a_voter_or_a_learner() {
        let _ = Members::new(&[1, 2], &[2]);
    }

    #[test]
    #[should_panic(expected = "0 is not the id of a member")]
    fn a_learner_has_an_id_as_well() {
        let _ = Members::new(&[1], &[0]);
    }

    #[test]
    fn a_log_without_members_is_that_of_a_member_that_joins() {
        let log = ShardLog::with_members(Members::default());
        let state = log.initial_state().unwrap();
        assert!(!state.initialized());
        assert_eq!(state.conf_state, ConfState::default());
        assert!(log.members().is_empty());
        assert!(log.voters().is_empty());
        let (bytes, _) = segment();
        let recovered =
            ShardLog::recover_with(Members::default(), &replay(&bytes), SnapshotMark::default());
        assert_eq!(recovered.unwrap(), log);

        let log = ShardLog::with_members(Members::new(&[1, 2], &[3]));
        let state = log.initial_state().unwrap().conf_state;
        assert_eq!((state.voters, state.learners), (vec![1, 2], vec![3]));
    }

    #[test]
    fn the_kind_of_an_entry_is_kept_and_read_back() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        let entries = vec![
            entry(1, 1, b""),
            change(2, 1, b"first"),
            entry(3, 1, b"write"),
            change(4, 1, b""),
        ];
        log.append(&mut wal, &mut bytes, entries.clone());
        let kinds: Vec<bool> = (0..=5).map(|index| log.is_conf(index)).collect();
        assert_eq!(kinds, [false, false, true, false, true, false]);

        // The protocol is handed the kind with the entry: it looks for
        // changes among the entries that are committed and not applied.
        let read = log.entries(1, 5, None, context()).unwrap();
        assert_eq!(read, entries);
        assert_eq!(
            read[1].get_entry_type(),
            EntryType::EntryConfChangeV2,
            "not the default"
        );
        // Also where it is only told where a range ends.
        log.name_committed(true);
        let named = log.entries(1, 5, None, context()).unwrap();
        assert_eq!(named, [change(4, 1, b"")]);
        let named = log.entries(1, 4, None, context()).unwrap();
        assert_eq!(named, [entry(3, 1, b"")]);
        log.name_committed(false);
        // While sends are held, entries to send are not handed out, and
        // entries for anything else are.
        log.hold_sends(true);
        let to_send = log.entries(1, 5, None, GetEntriesContext::empty(true));
        assert!(matches!(
            to_send,
            Err(Error::Store(StorageError::LogTemporarilyUnavailable))
        ));
        assert_eq!(log.entries(1, 5, None, context()).unwrap(), entries);
        log.hold_sends(false);
        let to_send = log.entries(1, 5, None, GetEntriesContext::empty(true));
        assert_eq!(to_send.unwrap(), entries);

        // A restart finds the same, from the records as they were written
        // and from those written anew behind a snapshot.
        let recovered = ShardLog::recover(&[1], &replay(&bytes), SnapshotMark::default()).unwrap();
        assert_eq!(recovered.entries(1, 5, None, context()).unwrap(), entries);
        committed(&mut log, &mut wal, &mut bytes, 1);
        let mark = SnapshotMark { index: 1, term: 1 };
        let (mut next, mut next_wal) = segment_at(1, 2);
        log.checkpoint(&mut next_wal, &mut next, mark);
        let recovered = ShardLog::recover(&[1], &replay(&next), mark).unwrap();
        assert_eq!(
            recovered.entries(2, 5, None, context()).unwrap(),
            entries[1..]
        );

        // A run that replaces entries replaces their kinds.
        log.append(&mut wal, &mut bytes, vec![entry(2, 2, b"x")]);
        assert!(!log.is_conf(2));
        assert_eq!(log.last_index(), 2);
        let recovered = ShardLog::recover(&[1], &replay(&bytes), SnapshotMark::default()).unwrap();
        assert!(!recovered.is_conf(2));
    }

    #[test]
    fn a_change_of_the_members_in_the_first_form_is_not_kept() {
        let mut first_form = entry(1, 1, b"a");
        first_form.set_entry_type(EntryType::EntryConfChange);
        assert!(!kept_entry(&first_form));
        assert!(!plain_entry(&first_form));
        assert!(kept_entry(&change(1, 1, b"a")));
        assert!(!plain_entry(&change(1, 1, b"a")));
        assert!(kept_entry(&entry(1, 1, b"a")));
        let mut with_context = change(1, 1, b"a");
        with_context.context = b"c".to_vec();
        assert!(!kept_entry(&with_context));
    }

    #[test]
    #[should_panic(expected = "is not plain or a change of the members")]
    fn a_change_of_the_members_in_the_first_form_is_not_appended() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        let mut first_form = entry(1, 1, b"a");
        first_form.set_entry_type(EntryType::EntryConfChange);
        log.append(&mut wal, &mut bytes, vec![first_form]);
    }

    /// A log of nine entries with changes of the members at 3 and 6, both
    /// applied, and everything committed.
    fn changed_twice() -> (ShardLog, RecordWriter, Vec<u8>) {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1, 2, 3]);
        let entries = (1..=9).map(|index| match index {
            3 | 6 => change(index, 1, b"c"),
            _ => entry(index, 1, b"w"),
        });
        log.append(&mut wal, &mut bytes, entries.collect());
        committed(&mut log, &mut wal, &mut bytes, 9);
        log.set_members(3, Members::new(&[1, 2, 3], &[4]));
        log.set_members(6, Members::new(&[1, 2, 3, 4], &[]));
        (log, wal, bytes)
    }

    #[test]
    fn the_members_are_kept_as_of_the_base_the_last_entry_and_the_snapshot() {
        let (mut log, mut wal, mut bytes) = changed_twice();
        let began = Members::new(&[1, 2, 3], &[]);
        let with_learner = Members::new(&[1, 2, 3], &[4]);
        let four = Members::new(&[1, 2, 3, 4], &[]);
        let offered = |log: &ShardLog, to| {
            let metadata = log.snapshot(0, to).unwrap().metadata.unwrap();
            let members = Members::from_conf_state(&metadata.conf_state.unwrap());
            (metadata.index, members)
        };
        assert_eq!(log.members(), &four);
        assert_eq!(log.voters(), [1, 2, 3, 4]);
        assert_eq!(log.base_members(), &began);
        assert_eq!(log.snapshot_members(), &began);
        for (index, members) in [
            (0, &began),
            (2, &began),
            (3, &with_learner),
            (5, &with_learner),
        ] {
            assert_eq!(log.members_at(index), members, "entry {index}");
        }
        assert_eq!(log.members_at(6), &four);
        assert_eq!(log.members_at(9), &four);

        // A snapshot is offered with the members as of its end, not with
        // those of now: whoever goes on from it applies the entries behind
        // it, the change at 6 among them.
        log.checkpoint(&mut wal, &mut bytes, SnapshotMark { index: 4, term: 1 });
        assert_eq!(log.snapshot_members(), &with_learner);
        assert_eq!(offered(&log, 2), (4, with_learner.clone()));
        assert_eq!(log.members(), &four);
        // The protocol starts from the base, which has not moved.
        assert_eq!(log.base_members(), &began);
        let state = log.initial_state().unwrap().conf_state;
        assert_eq!(Members::from_conf_state(&state), began);

        // Entries are dropped up to the snapshot, or not as far.
        log.compact(2);
        assert_eq!(log.base_members(), &began);
        log.compact(4);
        assert_eq!(log.base_members(), &with_learner);
        assert_eq!(log.members(), &four);
        let state = log.initial_state().unwrap().conf_state;
        assert_eq!(Members::from_conf_state(&state), with_learner);
        assert_eq!(log.members_at(5), &with_learner);
        assert_eq!(log.members_at(6), &four);

        // A restart from that snapshot is given its members, and has yet
        // to apply the change behind it.
        let recovered = ShardLog::recover_with(
            with_learner.clone(),
            &replay(&bytes),
            SnapshotMark { index: 4, term: 1 },
        )
        .unwrap();
        assert_eq!(recovered.members(), &with_learner);
        assert_eq!(recovered.base_members(), &with_learner);
        assert_eq!(recovered.snapshot_members(), &with_learner);
        assert!(recovered.is_conf(6));
        assert_eq!(recovered.hard_state().commit, 9);

        // A snapshot at the very change, and one behind it.
        log.checkpoint(&mut wal, &mut bytes, SnapshotMark { index: 6, term: 1 });
        assert_eq!(offered(&log, 4), (6, four.clone()));
        log.compact(6);
        assert_eq!(log.base_members(), &four);
        log.checkpoint(&mut wal, &mut bytes, SnapshotMark { index: 9, term: 1 });
        log.compact(9);
        assert_eq!(offered(&log, 4), (9, four.clone()));
        assert_eq!((log.base_members(), log.members()), (&four, &four));
    }

    #[test]
    fn a_snapshot_is_not_offered_to_a_member_it_does_not_name() {
        let (mut log, mut wal, mut bytes) = changed_twice();
        let unavailable = |result: raft::Result<Snapshot>| {
            matches!(
                result,
                Err(Error::Store(StorageError::SnapshotTemporarilyUnavailable))
            )
        };
        log.checkpoint(&mut wal, &mut bytes, SnapshotMark { index: 2, term: 1 });
        assert!(log.snapshot(0, 2).is_ok());
        assert_eq!(log.take_wanted(), None);
        // Member 4 was added at entry 3: it needs a snapshot that ends
        // there or later.
        assert!(unavailable(log.snapshot(0, 4)));
        assert_eq!(log.take_wanted(), Some(3));
        assert!(unavailable(log.snapshot(5, 4)));
        assert_eq!(log.take_wanted(), Some(5));
        // A node that is no member at all is offered none, and none is
        // made for it.
        assert!(unavailable(log.snapshot(0, 7)));
        assert_eq!(log.take_wanted(), Some(1));

        log.checkpoint(&mut wal, &mut bytes, SnapshotMark { index: 3, term: 1 });
        let snapshot = log.snapshot(0, 4).unwrap().metadata.unwrap();
        assert_eq!(snapshot.index, 3);
        assert_eq!(snapshot.conf_state.unwrap().learners, [4]);
    }

    #[test]
    fn an_installed_snapshot_brings_its_members() {
        let (mut log, mut wal, mut bytes) = changed_twice();
        let mark = SnapshotMark { index: 20, term: 2 };
        let members = Members::new(&[2, 3, 4], &[5]);
        log.install_snapshot_with(&mut wal, &mut bytes, mark, members.clone());
        assert_eq!(log.members(), &members);
        assert_eq!(log.base_members(), &members);
        assert_eq!(log.snapshot_members(), &members);
        assert_eq!(log.last_index(), 20);
        let state = log.initial_state().unwrap().conf_state;
        assert_eq!(Members::from_conf_state(&state), members);
        let recovered = ShardLog::recover_with(members, &replay(&bytes), mark).unwrap();
        assert_eq!(recovered, log);

        // Without members of its own, it keeps those the log has.
        let (mut log, mut wal, mut bytes) = changed_twice();
        log.install_snapshot(&mut wal, &mut bytes, mark);
        let four = Members::new(&[1, 2, 3, 4], &[]);
        assert_eq!((log.members(), log.base_members()), (&four, &four));
    }

    #[test]
    #[should_panic(expected = "replace a change of the members that was applied")]
    fn a_change_that_was_applied_is_not_replaced() {
        let (mut log, mut wal, mut bytes) = changed_twice();
        log.append(&mut wal, &mut bytes, vec![entry(6, 2, b"x")]);
    }

    #[test]
    #[should_panic(expected = "entry 5 changes no members")]
    fn only_a_change_changes_the_members() {
        let (mut log, _, _) = changed_twice();
        log.compact(0);
        log.set_members(5, Members::new(&[1], &[]));
    }

    #[test]
    fn of_the_changes_a_log_holds_all_but_the_last_are_committed() {
        // The commit index was written before the entries, or not at all.
        for written in [None, Some(0), Some(2), Some(4), Some(7)] {
            let (mut bytes, mut wal) = segment();
            let mut scratch = ShardLog::new(&[1]);
            if let Some(commit) = written.filter(|commit| *commit <= 2) {
                scratch.append(
                    &mut wal,
                    &mut bytes,
                    vec![entry(1, 1, b"w"), entry(2, 1, b"w")],
                );
                committed(&mut scratch, &mut wal, &mut bytes, commit);
            }
            let entries = (1..=8).map(|index| match index {
                3 | 5 | 7 => change(index, 1, b"c"),
                _ => entry(index, 1, b"w"),
            });
            scratch.append(&mut wal, &mut bytes, entries.collect());
            if let Some(commit) = written.filter(|commit| *commit > 2) {
                committed(&mut scratch, &mut wal, &mut bytes, commit);
            }
            let log = ShardLog::recover(&[1], &replay(&bytes), SnapshotMark::default()).unwrap();
            // The change at 5 is committed: the one at 7 was proposed by a
            // leader that had applied it.
            let expected = written.unwrap_or(0).max(5);
            assert_eq!(log.hard_state().commit, expected, "{written:?}");
        }

        // One change, or none, says nothing.
        let (mut bytes, mut wal) = segment();
        let mut scratch = ShardLog::new(&[1]);
        scratch.append(
            &mut wal,
            &mut bytes,
            vec![entry(1, 1, b"w"), change(2, 1, b"c"), entry(3, 1, b"w")],
        );
        let log = ShardLog::recover(&[1], &replay(&bytes), SnapshotMark::default()).unwrap();
        assert_eq!(log.hard_state().commit, 0);
        // Changes before the snapshot the shard was loaded from are not in
        // the log.
        let at = SnapshotMark { index: 2, term: 1 };
        let log = ShardLog::recover(&[1], &replay(&bytes), at).unwrap();
        assert_eq!(log.hard_state().commit, 2);
    }
}
