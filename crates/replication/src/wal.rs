//! The write-ahead log of one shard: its format, and reading it back.
//!
//! A log is a sequence of *segments*, numbered consecutively, each a header
//! followed by *records*. A record is one of three things:
//!
//! * a run of consecutive log entries;
//! * the hard state of the consensus protocol (term, vote and commit index);
//! * the mark of a snapshot of the shard's contents, which stands for
//!   every entry up to the one it ends at.
//!
//! Records are only ever appended. Entries that turn out to be wrong (a
//! follower's entries that conflict with its leader's) are not erased: a run
//! that starts at or before the last entry of the log *replaces* everything
//! from its first index on. A snapshot mark drops the entries up to its
//! index; the entries behind it stay if they go on from the snapshot (the
//! log holds the entry the mark names, with its term, or begins right
//! behind it), and are dropped with the rest if they do not. Reading the
//! records in order and applying these rules gives the log as it is
//! ([`LogState`]).
//!
//! # Segment
//!
//! All integers are little-endian. A checksum is an XXH3-64.
//!
//! ```text
//! header, 64 bytes
//!    0   8  magic "SCDBWAL1"
//!    8   4  format version (1)
//!   12   4  number of the shard
//!   16   4  number of shards
//!   20   4  reserved, zero
//!   24   8  cluster
//!   32   8  node
//!   40   8  sequence number of the segment in the log of this shard
//!   48   8  index of the first entry the segment was begun for
//!   56   8  checksum of bytes 0..56
//!
//! record, any number of them
//!    0   4  length of the payload in bytes
//!    4   1  kind: 1 entries, 2 hard state, 3 snapshot mark
//!    5   3  reserved, zero
//!    8   8  checksum of bytes 0..8 and the payload, seeded with the
//!           checksum of the record before it (of the header, for the first)
//!   16      payload
//! ```
//!
//! | Kind | Payload |
//! |---|---|
//! | entries | index of the first entry (8), number of entries (4, at least one), then for each entry: term (8), kind (1), length of its data (4), data |
//! | hard state | term (8), vote (8), commit index (8) |
//! | snapshot mark | index (8) and term (8) of the last entry the snapshot includes |
//!
//! **The checksums form a chain.** A record is valid only as the successor
//! of the record before it in this very segment, because the checksum of
//! one is the seed of the next, and the first is seeded by the header, which
//! names the shard, the node and the segment. So bytes that happen to be in
//! the file behind the last record (what an earlier use of the same disk
//! blocks left there, or records of another segment) are never taken for
//! records, and neither is a record that has been moved or left out.
//!
//! **Where a segment ends.** A segment has no end marker and no count: it
//! ends where the next record is not valid ([`Stop`]). A file may be longer
//! than what has been written to it (space reserved in advance reads as
//! zeroes), which is a clean end. Anything else that is not a valid record
//! is what a crash in the middle of a write leaves behind, in the last
//! segment of a log; anywhere else it is damage. The format cannot tell the
//! two apart, the position can: [`Replay`] accepts an invalid tail only in
//! the last segment it is given.
//!
//! # Reading
//!
//! [`Scanner`] walks the records of one segment. [`Replay`] takes the
//! segments of a log in order, checks that they belong together, and
//! applies their records to a [`LogState`].
//!
//! This module does no I/O: a segment is a byte slice, and the writing side
//! ([`SegmentHeader::encode`], [`RecordWriter`]) appends to a byte vector.

use std::collections::VecDeque;

use xxhash_rust::xxh3::{Xxh3, xxh3_64};

/// The version of the format this code writes and reads.
pub const FORMAT_VERSION: u32 = 1;

/// Length of the header of a segment.
pub const SEGMENT_HEADER_LEN: usize = 64;
/// Length of the header in front of the payload of a record.
pub const RECORD_HEADER_LEN: usize = 16;

const MAGIC: &[u8; 8] = b"SCDBWAL1";

const HARD_STATE_LEN: usize = 24;
const SNAPSHOT_MARK_LEN: usize = 16;
/// Bytes of an entries payload before the entries.
const RUN_HEADER_LEN: usize = 12;
/// Bytes of an entry in a run before its data.
const RUN_ENTRY_HEADER_LEN: usize = 13;

/// Whose log a segment is part of.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Identity {
    /// The cluster the node belongs to.
    pub cluster: u64,
    /// The node that wrote the log.
    pub node: u64,
    /// The shard the log is of.
    pub shard: u32,
    /// The number of shards of the node.
    pub shards: u32,
}

/// The header of a segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentHeader {
    /// Whose log the segment is part of.
    pub identity: Identity,
    /// The number of the segment in its log; segments are numbered
    /// consecutively.
    pub sequence: u64,
    /// The index of the first entry the segment was begun for: one more
    /// than the last index of the log at that moment. Informational; a run
    /// in the segment may start earlier (when it replaces entries of an
    /// earlier segment).
    pub first_index: u64,
}

/// Why the first bytes of a file are not the header of a segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderError {
    /// There are fewer bytes than a header has.
    Truncated,
    /// The bytes do not begin with the magic number of a segment.
    BadMagic,
    /// The checksum of the header does not match.
    BadChecksum,
    /// The segment was written in a format this code does not know.
    UnknownVersion(u32),
    /// A reserved field is not zero.
    Reserved,
}

impl std::fmt::Display for HeaderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated => write!(f, "the file is shorter than the header of a log segment"),
            Self::BadMagic => write!(f, "the file is not a log segment"),
            Self::BadChecksum => write!(f, "the header of the log segment is damaged"),
            Self::UnknownVersion(version) => write!(
                f,
                "the log segment has format version {version}, this server reads version \
                 {FORMAT_VERSION}"
            ),
            Self::Reserved => write!(f, "a reserved field of the segment header is not zero"),
        }
    }
}

impl std::error::Error for HeaderError {}

impl SegmentHeader {
    /// Appends the header to `out` and returns its checksum, which is where
    /// the chain of the segment's records starts (see
    /// [`RecordWriter::new`]).
    pub fn encode(&self, out: &mut Vec<u8>) -> u64 {
        let start = out.len();
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&self.identity.shard.to_le_bytes());
        out.extend_from_slice(&self.identity.shards.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&self.identity.cluster.to_le_bytes());
        out.extend_from_slice(&self.identity.node.to_le_bytes());
        out.extend_from_slice(&self.sequence.to_le_bytes());
        out.extend_from_slice(&self.first_index.to_le_bytes());
        let checksum = xxh3_64(&out[start..]);
        out.extend_from_slice(&checksum.to_le_bytes());
        debug_assert_eq!(out.len() - start, SEGMENT_HEADER_LEN);
        checksum
    }

    /// Reads the header at the start of `bytes`. Returns it with its
    /// checksum.
    pub fn decode(bytes: &[u8]) -> Result<(Self, u64), HeaderError> {
        let header = bytes
            .get(..SEGMENT_HEADER_LEN)
            .ok_or(HeaderError::Truncated)?;
        if &header[..8] != MAGIC {
            return Err(HeaderError::BadMagic);
        }
        // Before anything else is believed. Every version keeps the length
        // of the header and the place of its checksum, so that a segment of
        // another version is told apart from a damaged one.
        let checksum = u64_at(header, 56);
        if xxh3_64(&header[..56]) != checksum {
            return Err(HeaderError::BadChecksum);
        }
        let version = u32_at(header, 8);
        if version != FORMAT_VERSION {
            return Err(HeaderError::UnknownVersion(version));
        }
        if u32_at(header, 20) != 0 {
            return Err(HeaderError::Reserved);
        }
        let header = Self {
            identity: Identity {
                shard: u32_at(header, 12),
                shards: u32_at(header, 16),
                cluster: u64_at(header, 24),
                node: u64_at(header, 32),
            },
            sequence: u64_at(header, 40),
            first_index: u64_at(header, 48),
        };
        Ok((header, checksum))
    }
}

/// What a record holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RecordKind {
    /// A run of consecutive log entries.
    Entries,
    /// The hard state of the consensus protocol.
    HardState,
    /// The mark of a snapshot of the shard's contents.
    Snapshot,
}

impl RecordKind {
    fn code(self) -> u8 {
        match self {
            Self::Entries => 1,
            Self::HardState => 2,
            Self::Snapshot => 3,
        }
    }

    fn from_code(code: u8) -> Option<Self> {
        Some(match code {
            1 => Self::Entries,
            2 => Self::HardState,
            3 => Self::Snapshot,
            _ => return None,
        })
    }
}

/// What a node must not forget across a restart, apart from its entries:
/// the hard state of the consensus protocol.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HardState {
    /// The latest term the node has seen.
    pub term: u64,
    /// The node this one voted for in that term; 0 if none.
    pub vote: u64,
    /// The index of the last entry known to be committed.
    pub commit: u64,
}

/// The last entry a snapshot includes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SnapshotMark {
    /// Its index.
    pub index: u64,
    /// Its term.
    pub term: u64,
}

/// One entry of a run, without its index: that follows from its position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryRef<'a> {
    /// The term in which the entry was created.
    pub term: u64,
    /// The kind of entry, as the consensus protocol numbers its kinds.
    /// Opaque to the log.
    pub kind: u8,
    /// The payload of the entry. Opaque to the log; for entries that carry
    /// writes, see [`entry`](crate::entry).
    pub data: &'a [u8],
}

/// Appends records to a segment.
///
/// The writer holds the one thing a record depends on apart from its own
/// content: the checksum of the record before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordWriter {
    chain: u64,
}

impl RecordWriter {
    /// A writer for the record that follows the one with checksum `chain`:
    /// the value [`SegmentHeader::encode`] returned for a new segment, or
    /// [`SegmentReport::chain`] to go on writing behind the last valid
    /// record of a segment that was read back.
    pub fn new(chain: u64) -> Self {
        Self { chain }
    }

    /// The checksum of the last record written.
    pub fn chain(&self) -> u64 {
        self.chain
    }

    /// Appends a record with the hard state.
    pub fn hard_state(&mut self, out: &mut Vec<u8>, state: HardState) {
        let at = begin(out, RecordKind::HardState);
        out.extend_from_slice(&state.term.to_le_bytes());
        out.extend_from_slice(&state.vote.to_le_bytes());
        out.extend_from_slice(&state.commit.to_le_bytes());
        self.seal(out, at);
    }

    /// Appends the mark of a snapshot. The entries up to `mark.index` are
    /// void. So are those behind it, unless the log holds the entry
    /// `mark.index` with the term `mark.term` or begins right behind it;
    /// the next run must then begin right behind `mark.index`.
    pub fn snapshot(&mut self, out: &mut Vec<u8>, mark: SnapshotMark) {
        let at = begin(out, RecordKind::Snapshot);
        out.extend_from_slice(&mark.index.to_le_bytes());
        out.extend_from_slice(&mark.term.to_le_bytes());
        self.seal(out, at);
    }

    /// Appends a record with the entries `first_index`, `first_index + 1`
    /// and so on. If the log already has an entry `first_index`, that entry
    /// and all after it are replaced.
    ///
    /// Returns the number of entries. A run without entries is not written
    /// at all.
    ///
    /// # Panics
    ///
    /// If `first_index` is 0 (indices start at 1), if the indices of the
    /// run would exceed `u64::MAX`, or if an entry or the record is 4 GiB
    /// or longer.
    pub fn entries<'a>(
        &mut self,
        out: &mut Vec<u8>,
        first_index: u64,
        entries: impl IntoIterator<Item = EntryRef<'a>>,
    ) -> u32 {
        assert!(first_index > 0, "the indices of log entries start at 1");
        let at = begin(out, RecordKind::Entries);
        out.extend_from_slice(&first_index.to_le_bytes());
        let count_at = out.len();
        out.extend_from_slice(&0u32.to_le_bytes());
        let mut count: u32 = 0;
        for entry in entries {
            let len = u32::try_from(entry.data.len()).expect("an entry is shorter than 4 GiB");
            count = count.checked_add(1).expect("fewer than 2^32 entries");
            out.extend_from_slice(&entry.term.to_le_bytes());
            out.push(entry.kind);
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(entry.data);
        }
        if count == 0 {
            out.truncate(at);
            return 0;
        }
        assert!(
            first_index.checked_add(u64::from(count) - 1).is_some(),
            "the index of a log entry exceeds u64::MAX"
        );
        out[count_at..count_at + 4].copy_from_slice(&count.to_le_bytes());
        self.seal(out, at);
        count
    }

    /// Fills in the length and the checksum of the record that starts at
    /// `at` and ends with `out`.
    fn seal(&mut self, out: &mut [u8], at: usize) {
        let payload = out.len() - at - RECORD_HEADER_LEN;
        let len = u32::try_from(payload).expect("a record is shorter than 4 GiB");
        out[at..at + 4].copy_from_slice(&len.to_le_bytes());
        let checksum =
            record_checksum(self.chain, &out[at..at + 8], &out[at + RECORD_HEADER_LEN..]);
        out[at + 8..at + RECORD_HEADER_LEN].copy_from_slice(&checksum.to_le_bytes());
        self.chain = checksum;
    }
}

/// Appends the header of a record, with its length and checksum still to be
/// filled in; returns where the record starts.
fn begin(out: &mut Vec<u8>, kind: RecordKind) -> usize {
    let at = out.len();
    out.extend_from_slice(&[0; 4]);
    out.push(kind.code());
    out.extend_from_slice(&[0; 3]);
    out.extend_from_slice(&[0; 8]);
    at
}

/// The checksum of a record: of the first half of its header and its
/// payload, seeded with the checksum of the record before it.
fn record_checksum(chain: u64, head: &[u8], payload: &[u8]) -> u64 {
    let mut hasher = Xxh3::with_seed(chain);
    hasher.update(head);
    hasher.update(payload);
    hasher.digest()
}

/// Why the bytes at some position of a segment are not a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invalid {
    /// The segment ends within the header of a record.
    HeaderCut,
    /// The record is of no known kind.
    UnknownKind(u8),
    /// A reserved field of the header is not zero.
    Reserved,
    /// The segment ends before the payload does.
    PayloadCut,
    /// The checksum does not match: the record is damaged or incomplete, or
    /// it is not the successor of the record before it.
    Checksum,
}

impl std::fmt::Display for Invalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HeaderCut => write!(f, "the segment ends within the header of a record"),
            Self::UnknownKind(kind) => write!(f, "a record of unknown kind {kind}"),
            Self::Reserved => write!(f, "a reserved field of a record header is not zero"),
            Self::PayloadCut => write!(f, "the segment ends within a record"),
            Self::Checksum => write!(f, "the checksum of a record does not match"),
        }
    }
}

/// Why the records of a segment end where they do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// The segment ends with its last record.
    End,
    /// Everything behind the last record is zero: space that was reserved
    /// and never written.
    Unwritten,
    /// What follows the last record is not a record. In the last segment of
    /// a log this is what a crash during a write leaves behind, and the log
    /// ends before it; in any other segment it is damage.
    Invalid(Invalid),
}

/// A record of a segment whose checksum has been verified.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RawRecord<'a> {
    /// Where the record starts in the segment.
    pub offset: usize,
    /// What it holds.
    pub kind: RecordKind,
    /// Its payload; see [`Record::decode`].
    pub payload: &'a [u8],
}

/// Walks the records of one segment.
///
/// Nothing is allocated, and no length found in the segment is believed
/// before the checksum that covers it has been verified.
#[derive(Clone, Debug)]
pub struct Scanner<'a> {
    bytes: &'a [u8],
    at: usize,
    chain: u64,
    stop: Option<Stop>,
}

impl<'a> Scanner<'a> {
    /// Reads the header of `segment`, and returns it with a scanner placed
    /// at the first record.
    pub fn new(segment: &'a [u8]) -> Result<(SegmentHeader, Self), HeaderError> {
        let (header, chain) = SegmentHeader::decode(segment)?;
        let scanner = Self {
            bytes: segment,
            at: SEGMENT_HEADER_LEN,
            chain,
            stop: None,
        };
        Ok((header, scanner))
    }

    /// The next record, or `None` when the records have ended;
    /// [`stop`](Self::stop) then says why.
    pub fn next_record(&mut self) -> Option<RawRecord<'a>> {
        if self.stop.is_some() {
            return None;
        }
        match self.read() {
            Ok(record) => Some(record),
            Err(stop) => {
                self.stop = Some(stop);
                None
            }
        }
    }

    fn read(&mut self) -> Result<RawRecord<'a>, Stop> {
        let rest = &self.bytes[self.at..];
        if rest.is_empty() {
            return Err(Stop::End);
        }
        // A record has a kind that is not zero, so this ends at the fifth
        // byte of every record and only goes on over unwritten space.
        if rest.iter().all(|&byte| byte == 0) {
            return Err(Stop::Unwritten);
        }
        let header = rest
            .get(..RECORD_HEADER_LEN)
            .ok_or(Stop::Invalid(Invalid::HeaderCut))?;
        let kind = RecordKind::from_code(header[4])
            .ok_or(Stop::Invalid(Invalid::UnknownKind(header[4])))?;
        if header[5..8] != [0; 3] {
            return Err(Stop::Invalid(Invalid::Reserved));
        }
        let len = u32_at(header, 0) as usize;
        let payload = &rest[RECORD_HEADER_LEN..];
        if payload.len() < len {
            return Err(Stop::Invalid(Invalid::PayloadCut));
        }
        let payload = &payload[..len];
        let checksum = record_checksum(self.chain, &header[..8], payload);
        if checksum != u64_at(header, 8) {
            return Err(Stop::Invalid(Invalid::Checksum));
        }
        let offset = self.at;
        self.at += RECORD_HEADER_LEN + len;
        self.chain = checksum;
        Ok(RawRecord {
            offset,
            kind,
            payload,
        })
    }

    /// Length of the segment up to the end of the last record returned: the
    /// header and the valid records.
    pub fn valid_len(&self) -> usize {
        self.at
    }

    /// The checksum of the last record returned (of the header, if none
    /// was): what a record appended at [`valid_len`](Self::valid_len) has to
    /// be chained to.
    pub fn chain(&self) -> u64 {
        self.chain
    }

    /// Why the records ended; `None` as long as
    /// [`next_record`](Self::next_record) has not returned `None`.
    pub fn stop(&self) -> Option<Stop> {
        self.stop
    }
}

/// Why the payload of a record with a valid checksum makes no sense, by
/// itself or after the records before it. Unlike an invalid record, this
/// is never what a crash leaves behind: the record was written like this.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Malformed {
    /// A hard state or snapshot mark of the wrong length.
    Length,
    /// A run of entries that ends in the middle of an entry or of its own
    /// header.
    RunTruncated,
    /// A run without entries.
    RunEmpty,
    /// Bytes behind the last entry of a run.
    RunTrailingBytes,
    /// A run that starts at index 0, or an index beyond `u64::MAX`.
    Index,
    /// A run that does not continue the log: it starts behind the entry
    /// that would come next.
    Gap {
        /// The index the run may start at, at most.
        expected: u64,
        /// The index it starts at.
        found: u64,
    },
    /// A run that starts before the first entry the log holds, or not
    /// right behind a snapshot mark.
    BeforeFirst {
        /// The first index a run can start at.
        first: u64,
        /// The index it starts at.
        found: u64,
    },
}

impl std::fmt::Display for Malformed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Length => write!(f, "a record of the wrong length for its kind"),
            Self::RunTruncated => write!(f, "a run of entries that ends in the middle"),
            Self::RunEmpty => write!(f, "a run without entries"),
            Self::RunTrailingBytes => write!(f, "bytes behind the last entry of a run"),
            Self::Index => write!(f, "an entry index that is zero or too large"),
            Self::Gap { expected, found } => write!(
                f,
                "entries are missing: a run starts at index {found}, the log ends before \
                 {expected}"
            ),
            Self::BeforeFirst { first, found } => write!(
                f,
                "a run starts at index {found}, before index {first} where the log starts"
            ),
        }
    }
}

/// A run of consecutive entries, read from a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntriesRun<'a> {
    first_index: u64,
    count: u32,
    /// The entries, already checked.
    body: &'a [u8],
}

impl<'a> EntriesRun<'a> {
    fn decode(payload: &'a [u8]) -> Result<Self, Malformed> {
        let header = payload
            .get(..RUN_HEADER_LEN)
            .ok_or(Malformed::RunTruncated)?;
        let first_index = u64_at(header, 0);
        let count = u32_at(header, 8);
        if count == 0 {
            return Err(Malformed::RunEmpty);
        }
        if first_index == 0 || first_index.checked_add(u64::from(count) - 1).is_none() {
            return Err(Malformed::Index);
        }
        let body = &payload[RUN_HEADER_LEN..];
        let mut rest = body;
        for _ in 0..count {
            let (_, after) = split_entry(rest).ok_or(Malformed::RunTruncated)?;
            rest = after;
        }
        if !rest.is_empty() {
            return Err(Malformed::RunTrailingBytes);
        }
        Ok(Self {
            first_index,
            count,
            body,
        })
    }

    /// The index of the first entry of the run.
    pub fn first_index(&self) -> u64 {
        self.first_index
    }

    /// The index of the last entry of the run.
    pub fn last_index(&self) -> u64 {
        self.first_index + (u64::from(self.count) - 1)
    }

    /// Number of entries; at least one.
    pub fn len(&self) -> usize {
        self.count as usize
    }

    /// Always `false`: a run has at least one entry.
    pub fn is_empty(&self) -> bool {
        false
    }

    /// The entries, in index order.
    pub fn entries(&self) -> RunEntries<'a> {
        RunEntries {
            rest: self.body,
            left: self.count,
        }
    }
}

/// The entries of an [`EntriesRun`].
#[derive(Clone, Debug)]
pub struct RunEntries<'a> {
    rest: &'a [u8],
    left: u32,
}

impl<'a> Iterator for RunEntries<'a> {
    type Item = EntryRef<'a>;

    fn next(&mut self) -> Option<EntryRef<'a>> {
        if self.left == 0 {
            return None;
        }
        // `EntriesRun::decode` has been through these very bytes.
        let (entry, after) = split_entry(self.rest)?;
        self.rest = after;
        self.left -= 1;
        Some(entry)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left as usize, Some(self.left as usize))
    }
}

impl ExactSizeIterator for RunEntries<'_> {}

/// Takes one entry off the front of the entries of a run.
fn split_entry(bytes: &[u8]) -> Option<(EntryRef<'_>, &[u8])> {
    let header = bytes.get(..RUN_ENTRY_HEADER_LEN)?;
    let len = u32_at(header, 9) as usize;
    let rest = &bytes[RUN_ENTRY_HEADER_LEN..];
    if rest.len() < len {
        return None;
    }
    let (data, after) = rest.split_at(len);
    let entry = EntryRef {
        term: u64_at(header, 0),
        kind: header[8],
        data,
    };
    Some((entry, after))
}

/// The content of a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Record<'a> {
    /// A run of consecutive entries.
    Entries(EntriesRun<'a>),
    /// The hard state.
    HardState(HardState),
    /// The mark of a snapshot.
    Snapshot(SnapshotMark),
}

impl<'a> Record<'a> {
    /// Reads the payload of a record of the given kind.
    pub fn decode(kind: RecordKind, payload: &'a [u8]) -> Result<Self, Malformed> {
        match kind {
            RecordKind::Entries => EntriesRun::decode(payload).map(Self::Entries),
            RecordKind::HardState => {
                if payload.len() != HARD_STATE_LEN {
                    return Err(Malformed::Length);
                }
                Ok(Self::HardState(HardState {
                    term: u64_at(payload, 0),
                    vote: u64_at(payload, 8),
                    commit: u64_at(payload, 16),
                }))
            }
            RecordKind::Snapshot => {
                if payload.len() != SNAPSHOT_MARK_LEN {
                    return Err(Malformed::Length);
                }
                Ok(Self::Snapshot(SnapshotMark {
                    index: u64_at(payload, 0),
                    term: u64_at(payload, 8),
                }))
            }
        }
    }
}

/// An entry held by a [`LogState`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredEntry {
    /// The term in which the entry was created.
    pub term: u64,
    /// The kind of entry; see [`EntryRef::kind`].
    pub kind: u8,
    /// The payload of the entry.
    pub data: Vec<u8>,
}

/// What the records of a log add up to: the latest hard state, the latest
/// snapshot mark, and the entries the log holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogState {
    hard_state: Option<HardState>,
    snapshot: Option<SnapshotMark>,
    /// The index of `entries[0]`; meaningless while there are no entries.
    first: u64,
    /// The index the next run must start at while there are no entries:
    /// set by a snapshot mark, `None` in a log that has not had one.
    after_snapshot: Option<u64>,
    entries: VecDeque<StoredEntry>,
}

impl LogState {
    /// A log without records.
    pub fn new() -> Self {
        Self::default()
    }

    /// The hard state last written, if any.
    pub fn hard_state(&self) -> Option<HardState> {
        self.hard_state
    }

    /// The snapshot mark last written, if any.
    pub fn snapshot(&self) -> Option<SnapshotMark> {
        self.snapshot
    }

    /// The index of the first entry held, or `None` if there is none.
    pub fn first_index(&self) -> Option<u64> {
        (!self.entries.is_empty()).then_some(self.first)
    }

    /// The index of the last entry held, or `None` if there is none.
    pub fn last_index(&self) -> Option<u64> {
        let more = u64::try_from(self.entries.len()).ok()?.checked_sub(1)?;
        Some(self.first + more)
    }

    /// Number of entries held.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// `true` if no entry is held.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The entry with this index, if it is held.
    pub fn entry(&self, index: u64) -> Option<&StoredEntry> {
        let at = index.checked_sub(self.first_index()?)?;
        self.entries.get(usize::try_from(at).ok()?)
    }

    /// The entries held with their indices, in index order.
    pub fn entries(&self) -> impl ExactSizeIterator<Item = (u64, &StoredEntry)> {
        let first = self.first;
        self.entries
            .iter()
            .enumerate()
            .map(move |(at, entry)| (first + at as u64, entry))
    }

    /// Applies one record: what was written after everything applied so
    /// far. On an error nothing has changed.
    pub fn apply(&mut self, record: Record<'_>) -> Result<(), Malformed> {
        match record {
            Record::HardState(state) => self.hard_state = Some(state),
            Record::Snapshot(mark) => {
                let next = mark.index.checked_add(1).ok_or(Malformed::Index)?;
                // The entries behind the mark go on from the snapshot if
                // the log holds the entry the snapshot ends at, or begins
                // right behind it. Otherwise no entry written before says
                // anything about the shard's contents.
                let continues = match (self.first_index(), self.last_index()) {
                    (Some(first), Some(last)) if last >= mark.index => {
                        first == next
                            || self
                                .entry(mark.index)
                                .is_some_and(|entry| entry.term == mark.term)
                    }
                    _ => false,
                };
                if continues {
                    // The difference is at most the number of entries held.
                    self.entries.drain(..(next - self.first) as usize);
                    self.first = next;
                } else {
                    self.entries.clear();
                }
                self.after_snapshot = Some(next);
                self.snapshot = Some(mark);
            }
            Record::Entries(run) => {
                let found = run.first_index();
                match self.last_index() {
                    None => {
                        if let Some(first) = self.after_snapshot
                            && found != first
                        {
                            return Err(if found > first {
                                Malformed::Gap {
                                    expected: first,
                                    found,
                                }
                            } else {
                                Malformed::BeforeFirst { first, found }
                            });
                        }
                        self.first = found;
                    }
                    Some(last) => {
                        // `last` is the index of an entry, and a run can
                        // have that index too, so it is below `u64::MAX`.
                        let next = last.saturating_add(1);
                        if found > next {
                            return Err(Malformed::Gap {
                                expected: next,
                                found,
                            });
                        }
                        if found < self.first {
                            return Err(Malformed::BeforeFirst {
                                first: self.first,
                                found,
                            });
                        }
                        // Entries from `found` on are replaced. The
                        // difference is below the number of entries held.
                        self.entries.truncate((found - self.first) as usize);
                    }
                }
                self.entries.extend(run.entries().map(|entry| StoredEntry {
                    term: entry.term,
                    kind: entry.kind,
                    data: entry.data.to_vec(),
                }));
            }
        }
        Ok(())
    }
}

/// Why the segments given to a [`Replay`] are not a log that can be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayError {
    /// A segment does not begin with a valid header.
    Header(HeaderError),
    /// A segment is part of another log.
    Identity {
        /// Whose log is being read.
        expected: Identity,
        /// Whose log the segment is part of.
        found: Identity,
    },
    /// A segment is missing, or the segments are out of order.
    Sequence {
        /// The sequence number that comes next.
        expected: u64,
        /// The sequence number of the segment given.
        found: u64,
    },
    /// The segment before this one does not end cleanly. An invalid tail
    /// is what a crash leaves at the end of a log; with a segment after it,
    /// it is damage in the middle, and records are missing.
    DamagedBefore,
    /// A record with a valid checksum makes no sense.
    Malformed {
        /// Where the record starts in its segment.
        offset: usize,
        /// What is wrong with it.
        problem: Malformed,
    },
}

impl std::fmt::Display for ReplayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Header(error) => error.fmt(f),
            Self::Identity { expected, found } => write!(
                f,
                "the log segment belongs to shard {} of {} of node {} in cluster {}, not to \
                 shard {} of {} of node {} in cluster {}",
                found.shard,
                found.shards,
                found.node,
                found.cluster,
                expected.shard,
                expected.shards,
                expected.node,
                expected.cluster,
            ),
            Self::Sequence { expected, found } => write!(
                f,
                "log segment {found} follows segment {}: segment {expected} is missing or the \
                 segments are out of order",
                expected.wrapping_sub(1)
            ),
            Self::DamagedBefore => write!(
                f,
                "the log segment before this one is damaged: it ends with something that is \
                 not a record"
            ),
            Self::Malformed { offset, problem } => {
                write!(
                    f,
                    "the record at offset {offset} of the log segment has {problem}"
                )
            }
        }
    }
}

impl std::error::Error for ReplayError {}

/// What [`Replay::segment`] found in one segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentReport {
    /// The header of the segment.
    pub header: SegmentHeader,
    /// Number of records applied.
    pub records: u64,
    /// Length of the header and the records applied. If the segment is the
    /// last of its log and is to be written to again, this is where: what
    /// lies behind it is not part of the log.
    pub valid_len: usize,
    /// The checksum the next record of this segment has to be chained to;
    /// see [`RecordWriter::new`].
    pub chain: u64,
    /// Why the records end at `valid_len`.
    pub stop: Stop,
}

/// Rebuilds the state of a log from its segments.
///
/// Give it the segments in the order of their sequence numbers, starting
/// with the oldest one kept. For every segment it reports where the records
/// end and why. An end that is not clean ([`Stop::Invalid`]) is accepted in
/// the segment given last and nowhere else: a segment given after it is
/// refused. After an error the replay holds a log that is not complete and
/// must not be used.
#[derive(Clone, Debug)]
pub struct Replay {
    identity: Identity,
    /// The sequence number the next segment must have, once a segment has
    /// been read.
    next_sequence: Option<u64>,
    /// The last segment read does not end cleanly.
    damaged: bool,
    state: LogState,
}

impl Replay {
    /// A replay of the log that `identity` names, with no segment read.
    pub fn new(identity: Identity) -> Self {
        Self {
            identity,
            next_sequence: None,
            damaged: false,
            state: LogState::new(),
        }
    }

    /// Reads the next segment of the log and applies its records.
    pub fn segment(&mut self, bytes: &[u8]) -> Result<SegmentReport, ReplayError> {
        if self.damaged {
            return Err(ReplayError::DamagedBefore);
        }
        let (header, mut scanner) = Scanner::new(bytes).map_err(ReplayError::Header)?;
        if header.identity != self.identity {
            return Err(ReplayError::Identity {
                expected: self.identity,
                found: header.identity,
            });
        }
        if let Some(expected) = self.next_sequence
            && header.sequence != expected
        {
            return Err(ReplayError::Sequence {
                expected,
                found: header.sequence,
            });
        }
        self.next_sequence = Some(header.sequence.wrapping_add(1));

        let mut records = 0;
        while let Some(raw) = scanner.next_record() {
            Record::decode(raw.kind, raw.payload)
                .and_then(|record| self.state.apply(record))
                .map_err(|problem| ReplayError::Malformed {
                    offset: raw.offset,
                    problem,
                })?;
            records += 1;
        }
        // The loop ends only when the scanner has stopped.
        let stop = scanner.stop().unwrap_or(Stop::End);
        self.damaged = matches!(stop, Stop::Invalid(_));
        Ok(SegmentReport {
            header,
            records,
            valid_len: scanner.valid_len(),
            chain: scanner.chain(),
            stop,
        })
    }

    /// The log as the segments read so far describe it.
    pub fn state(&self) -> &LogState {
        &self.state
    }

    /// Ends the replay and returns the log.
    pub fn into_state(self) -> LogState {
        self.state
    }
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"))
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes"))
}

#[cfg(test)]
mod tests;
