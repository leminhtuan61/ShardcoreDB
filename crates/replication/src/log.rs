//! The log of one shard as the consensus protocol sees it.
//!
//! [`ShardLog`] holds, in memory, the entries behind the shard's latest
//! snapshot, the hard state, and the members of the group. It implements
//! [`raft::Storage`], so that no call the protocol makes into its storage
//! ever touches a disk.
//!
//! Every change is made in memory and, in the same call, written as a record
//! of the [write-ahead log](crate::wal) to a buffer of the caller. The
//! caller decides when the buffer reaches a disk, and tells the protocol
//! once it has; until then the protocol reads the change from memory but
//! does not count it as kept.
//!
//! After a restart the log is rebuilt by [`ShardLog::recover`] from what
//! [`Replay`](crate::wal::Replay) read back.

use std::collections::VecDeque;

use raft::eraftpb::{ConfState, Entry, EntryType, HardState as RaftHardState, Snapshot};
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
    /// The log holds the entry the snapshot ends at, with another term. The
    /// log and the snapshot are not of the same history.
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

/// The kind of entry this crate writes: one that carries a payload for the
/// shard, or nothing (the entry a new leader begins its term with).
pub(crate) const KIND_NORMAL: u8 = EntryType::EntryNormal as u8;

/// The log of one shard: the entries behind its latest snapshot, the hard
/// state and the members of the group. See the [module](self).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardLog {
    voters: Vec<u64>,
    hard_state: HardState,
    /// The entry all held entries follow: where the latest snapshot ends,
    /// or index 0 and term 0 in a log that has not had a snapshot.
    base: SnapshotMark,
    /// The entries `base.index + 1`, `base.index + 2`, and so on.
    entries: VecDeque<StoredEntry>,
}

impl ShardLog {
    /// The log of a shard that has never held anything, in a group with
    /// these members. The members never change.
    ///
    /// # Panics
    ///
    /// If `voters` is empty or names member 0, which is not a valid id.
    pub fn new(voters: &[u64]) -> Self {
        assert!(!voters.is_empty(), "a group has at least one member");
        assert!(!voters.contains(&0), "0 is not the id of a member");
        Self {
            voters: voters.to_vec(),
            hard_state: HardState::default(),
            base: SnapshotMark::default(),
            entries: VecDeque::new(),
        }
    }

    /// The log after a restart.
    ///
    /// `state` is what was read back from the write-ahead log, and `base`
    /// says where the snapshot ends that the shard's contents were loaded
    /// from (index 0 and term 0 if there was none). Entries up to `base`
    /// are dropped: the snapshot holds their effect. If the whole log ends
    /// before `base`, it is void and the log begins anew behind `base`.
    pub fn recover(
        voters: &[u64],
        state: &LogState,
        base: SnapshotMark,
    ) -> Result<Self, RecoverError> {
        let mut log = Self::new(voters);
        log.base = base;
        if let Some(mark) = state.snapshot()
            && mark.index > base.index
        {
            return Err(RecoverError::SnapshotBehindLog {
                base: base.index,
                mark: mark.index,
            });
        }
        let reaches_base = state.last_index().is_some_and(|last| last >= base.index);
        if reaches_base {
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
                if entry.kind != KIND_NORMAL {
                    return Err(RecoverError::EntryKind {
                        index,
                        kind: entry.kind,
                    });
                }
                log.entries.push_back(entry.clone());
            }
        }
        if let Some(hard_state) = state.hard_state() {
            log.hard_state = hard_state;
        }
        // What a snapshot holds is committed, whether or not the hard state
        // that said so was written.
        log.hard_state.commit = log.hard_state.commit.max(base.index);
        if log.hard_state.commit > log.last_index() {
            return Err(RecoverError::CommitBeyondLog {
                commit: log.hard_state.commit,
                last: log.last_index(),
            });
        }
        Ok(log)
    }

    /// The members of the group.
    pub fn voters(&self) -> &[u64] {
        &self.voters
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
    /// behind the entries held, or are not plain entries (see
    /// [`plain_entry`]). The consensus protocol never appends such entries
    /// from messages that passed [`Group::step`](crate::group::Group::step).
    pub fn append(&mut self, wal: &mut RecordWriter, out: &mut Vec<u8>, entries: &[Entry]) {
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
            assert!(plain_entry(entry), "entry {} is not plain", entry.index);
        }
        wal.entries(
            out,
            first.index,
            entries.iter().map(|entry| EntryRef {
                term: entry.term,
                kind: KIND_NORMAL,
                data: &entry.data,
            }),
        );
        self.entries
            .truncate((first.index - self.first_index()) as usize);
        self.entries.extend(entries.iter().map(|entry| StoredEntry {
            term: entry.term,
            kind: KIND_NORMAL,
            data: entry.data.to_vec(),
        }));
    }

    /// Records that the shard's contents were replaced by a snapshot that
    /// ends at `mark`, and writes that to the log. Every entry held is
    /// dropped; the log goes on behind `mark`.
    pub fn install_snapshot(
        &mut self,
        wal: &mut RecordWriter,
        out: &mut Vec<u8>,
        mark: SnapshotMark,
    ) {
        wal.snapshot(out, mark);
        self.entries.clear();
        self.base = mark;
        self.hard_state.commit = self.hard_state.commit.max(mark.index);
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
    /// If `index` is not committed.
    pub fn compact(&mut self, index: u64) {
        if index <= self.base.index {
            return;
        }
        assert!(
            index <= self.hard_state.commit,
            "entry {index} is not committed (commit index {})",
            self.hard_state.commit
        );
        let term = self.term(index).expect("a committed entry is held");
        self.entries.drain(..(index - self.base.index) as usize);
        self.base = SnapshotMark { index, term };
    }
}

/// `true` for an entry as this crate proposes and stores them: one that
/// carries a payload for the shard or nothing at all, and neither a change
/// of the group's members nor a context. The members of a group are fixed.
pub fn plain_entry(entry: &Entry) -> bool {
    entry.get_entry_type() == EntryType::EntryNormal && entry.context.is_empty() && !entry.sync_log
}

impl Storage for ShardLog {
    fn initial_state(&self) -> raft::Result<RaftState> {
        let hard_state = RaftHardState {
            term: self.hard_state.term,
            vote: self.hard_state.vote,
            commit: self.hard_state.commit,
        };
        let conf_state = ConfState {
            voters: self.voters.clone(),
            ..Default::default()
        };
        Ok(RaftState::new(hard_state, conf_state))
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        if low < self.first_index() {
            return Err(StorageError::Compacted.into());
        }
        assert!(
            high <= self.last_index() + 1,
            "entries up to {high} asked of a log that ends at {}",
            self.last_index()
        );
        let max_size = max_size.into();
        let mut entries = Vec::new();
        let mut payload: u64 = 0;
        for index in low..high {
            let stored = self.entry(index).expect("the range was checked");
            entries.push(Entry {
                term: stored.term,
                index,
                data: stored.data.clone(),
                ..Default::default()
            });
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

    /// Always "temporarily unavailable": this log knows where the shard's
    /// snapshot ends, but does not hold its contents.
    fn snapshot(&self, _request_index: u64, _to: u64) -> raft::Result<Snapshot> {
        Err(StorageError::SnapshotTemporarilyUnavailable.into())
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
        let mut bytes = Vec::new();
        let header = SegmentHeader {
            identity: IDENTITY,
            sequence: 0,
            first_index: 1,
        };
        let wal = RecordWriter::new(header.encode(&mut bytes));
        (bytes, wal)
    }

    fn replay(bytes: &[u8]) -> LogState {
        let mut replay = Replay::new(IDENTITY);
        replay.segment(bytes).unwrap();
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
            &[entry(1, 1, b"a"), entry(2, 1, b"b"), entry(3, 1, b"c")],
        );
        log.append(&mut wal, &mut bytes, &[]);
        assert_eq!(log.last_index(), 3);
        let read = log.entries(1, 4, None, context()).unwrap();
        assert_eq!(
            read,
            [entry(1, 1, b"a"), entry(2, 1, b"b"), entry(3, 1, b"c")]
        );
        assert_eq!(log.entries(2, 3, None, context()).unwrap().len(), 1);
        assert!(log.entries(2, 2, None, context()).unwrap().is_empty());

        log.append(&mut wal, &mut bytes, &[entry(2, 2, b"x")]);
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
        log.append(&mut wal, &mut bytes, &entries);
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
        log.append(&mut wal, &mut bytes, &[entry(1, 1, b"a")]);
        let _ = log.entries(1, 3, None, context());
    }

    #[test]
    #[should_panic(expected = "do not continue a log")]
    fn a_gap_is_not_appended() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        log.append(&mut wal, &mut bytes, &[entry(2, 1, b"a")]);
    }

    #[test]
    #[should_panic(expected = "is not plain")]
    fn an_entry_with_a_context_is_not_appended() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        let mut with_context = entry(1, 1, b"a");
        with_context.context = b"c".to_vec();
        log.append(&mut wal, &mut bytes, &[with_context]);
    }

    #[test]
    fn compaction_drops_entries_from_memory_and_keeps_the_term_before_the_first() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        let entries: Vec<Entry> = (1..=5).map(|i| entry(i, i, b"d")).collect();
        log.append(&mut wal, &mut bytes, &entries);
        log.set_hard_state(
            &mut wal,
            &mut bytes,
            HardState {
                term: 5,
                vote: 1,
                commit: 4,
            },
        );
        log.compact(3);
        log.compact(2);
        assert_eq!(log.base(), SnapshotMark { index: 3, term: 3 });
        assert_eq!(Storage::first_index(&log).unwrap(), 4);
        assert_eq!(Storage::last_index(&log).unwrap(), 5);
        assert_eq!(Storage::term(&log, 3).unwrap(), 3);
        assert!(compacted(Storage::term(&log, 2)));
        assert!(compacted(log.entries(3, 5, None, context())));
        assert_eq!(log.entries(4, 6, None, context()).unwrap(), entries[3..]);

        // A restart from the same snapshot finds the same log.
        let recovered = ShardLog::recover(&[1], &replay(&bytes), log.base()).unwrap();
        assert_eq!(recovered, log);

        log.compact(4);
        assert_eq!(log.last_index(), 5);
        assert_eq!(log.first_index(), 5);
    }

    #[test]
    #[should_panic(expected = "is not committed")]
    fn an_uncommitted_entry_is_not_compacted() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1]);
        log.append(&mut wal, &mut bytes, &[entry(1, 1, b"a")]);
        log.compact(1);
    }

    #[test]
    fn an_installed_snapshot_replaces_the_entries() {
        let (mut bytes, mut wal) = segment();
        let mut log = ShardLog::new(&[1, 2]);
        log.append(
            &mut wal,
            &mut bytes,
            &[entry(1, 1, b"a"), entry(2, 1, b"b")],
        );
        let mark = SnapshotMark { index: 9, term: 3 };
        log.install_snapshot(&mut wal, &mut bytes, mark);
        assert_eq!(log.base(), mark);
        assert_eq!(log.first_index(), 10);
        assert_eq!(log.last_index(), 9);
        assert_eq!(log.hard_state().commit, 9);
        log.append(&mut wal, &mut bytes, &[entry(10, 3, b"c")]);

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
}
