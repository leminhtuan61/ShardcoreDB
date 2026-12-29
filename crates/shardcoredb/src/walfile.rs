//! The write-ahead log of a replicated shard as files, written through the
//! io_uring of the thread that owns the shard.
//!
//! The replication of a shard ([`shardcoredb_replication::shard`]) does no
//! I/O: it says which bytes its log gains in every iteration, in which
//! segment, and waits to be told how far they are written and synced.
//! [`WalFile`] is the other half. It keeps the segments of the log as
//! files,
//!
//! ```text
//! <data directory>/shard-<shard>/wal-<first index, 16 hex digits>.log
//! ```
//!
//! named for the first index in the segment's header, which rises from
//! one segment to the next. It reads them at a start and appends to the
//! last of them with the requests of one [`Job`]. Like the job it owns no
//! ring: its owner submits the requests it builds
//! ([`WalFile::next_entry`]) and hands it their completions
//! ([`WalFile::complete`]).
//!
//! # A start
//!
//! [`WalFile::open`] reads the files with blocking calls, before the
//! thread serves anything, and hands their contents out in the order of
//! their segments: what
//! [`Shard::open`](shardcoredb_replication::shard::Shard::open) takes.
//! The shard reads the records, decides where the log ends, and says what
//! to do first ([`Start`]); [`WalFile::start`] does it:
//!
//! * the files the log does not consist of are removed (segments that
//!   were begun and never synced, and segments from before a snapshot
//!   whose removal a crash interrupted);
//! * the file the log goes on in is cut where its last whole record ends,
//!   if anything but unwritten space lies behind: a later record would
//!   otherwise be followed by the rest of the old bytes;
//! * its space is reserved, what the shard wants written is written, and
//!   the file and the directory are synced.
//!
//! The offset to report to the shard then appears in [`WalFile::synced`]
//! like any other.
//!
//! One case is settled here and not by the shard: if the only file has
//! no header at all (its first bytes are zero, or it is empty), a crash
//! came between creating it and syncing its header. Nothing was ever
//! acknowledged, the file is removed, and the shard starts as new. The
//! shard settles the same for an only file with anything else in the place
//! of the header and nothing behind it: it has the file begun anew.
//!
//! Damage is refused, and the files stay as they are. Some of it is found
//! here ([`WalError::Damaged`]): a file whose name is not the first index
//! of its header, and a segment with a later segment behind it that has no
//! header or ends in something that is not a record. A crash leaves
//! neither, because a segment is synced before the file of the next one is
//! created; the shard alone would take such a segment for the end of the
//! log and have the later ones removed, unless one of them holds a sync
//! mark (see [`shardcoredb_replication::shard`]). The rest is found by the
//! shard when it reads the records: among it, anything that does not read
//! before a sync mark of the log, which the shard wrote when everything
//! before it was synced. [`WalFile::locate`] says which file its refusal
//! is about, and where in it.
//!
//! Bytes that an earlier use of the same disk blocks left behind the last
//! record are never read as records: the checksum of a record is seeded
//! with that of the record before it, back to the header, which names the
//! segment (see [`shardcoredb_replication::wal`]).
//!
//! # Appending
//!
//! [`WalFile::append`] takes the log bytes of one iteration. If nothing of
//! the log is in the kernel they go out at once, as one write at their
//! offset, followed by a data sync if the iteration asked for one. If
//! something is, they are added to the batch that waits, and the whole
//! batch goes out as one write when the kernel is done: the slower the
//! disk, the larger the batches, with no timer involved.
//!
//! [`WalFile::written`] and [`WalFile::synced`] say how far the log has
//! come, as the shard wants it reported: a segment, and an offset in its
//! file.
//!
//! The space of a file is reserved ahead of the writes, in steps of
//! [`WalConfig::reserve_bytes`], so that a write changes neither the
//! length of the file nor its block allocation and a data sync has no
//! metadata to write, except once per step.
//!
//! # Segments
//!
//! The shard begins a segment when a snapshot lets it cut the log short,
//! and the iteration that begins one says so. Its bytes, which start with
//! the header, become a new file: the file before is synced if it has to
//! be, the new one is created, reserved, written and synced, and then the
//! directory is. Only then is anything reported as synced for the new
//! segment, which tells the shard that the segments before it are whole.
//!
//! [`WalFile::remove`] removes the segments the shard names. The removal
//! is queued behind everything accepted before it, so no file goes before
//! the segment that replaced it is in the directory for good.
//!
//! # Errors
//!
//! A write or a sync that fails with anything but `EINTR` or `EAGAIN`
//! ends the log of this shard ([`WalFile::failed`]): the offsets stay
//! where they were, what was queued is dropped and nothing more is
//! accepted. After a failed sync the kernel may have dropped the pages it
//! could not write, so trying again would report as synced what is not.
//! The owner tells the shard
//! ([`Shard::wal_failed`](shardcoredb_replication::shard::Shard::wal_failed)),
//! which stops for good and hands back the operations that waited; the
//! shard is opened again from the files, where the records that did not
//! make it are cut off like any other torn tail.

use std::collections::VecDeque;
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};

use io_uring::squeue;
use shardcoredb_replication::shard::{OpenError, Output, Start};
use shardcoredb_replication::wal::{
    Identity, Invalid, Replay, ReplayError, Scanner, SegmentHeader, Stop,
};

use crate::filejob::{Finished, Job, Step, c_name};

/// The space reserved for a segment at a time unless the owner says
/// otherwise.
pub(crate) const RESERVE_BYTES: u64 = 64 << 20;

/// A buffer that held a batch is kept for the next one if it is no larger
/// than this.
const SPARE_BUFFER_BYTES: usize = 4 << 20;

/// Where the log of a shard is kept, and how.
#[derive(Clone, Debug)]
pub(crate) struct WalConfig {
    /// The data directory of the node. The segments of the shard are in
    /// the directory `shard-<shard>` under it.
    pub data_dir: PathBuf,
    /// Whose log it is; see
    /// [`ShardConfig::identity`](shardcoredb_replication::shard::ShardConfig::identity).
    pub identity: Identity,
    /// The space of a segment file is reserved this many bytes at a time:
    /// when the file is created, and again whenever the log comes to the
    /// end of what is reserved. Not 0.
    pub reserve_bytes: u64,
    /// The `user_data` of the requests, by which the owner knows their
    /// completions.
    pub user_data: u64,
}

impl WalConfig {
    /// The log of `identity` under `data_dir`, reserved
    /// [`RESERVE_BYTES`] at a time.
    pub fn new(data_dir: &Path, identity: Identity, user_data: u64) -> Self {
        Self {
            data_dir: data_dir.to_owned(),
            identity,
            reserve_bytes: RESERVE_BYTES,
            user_data,
        }
    }

    /// The directory of the shard's segments.
    pub fn dir(&self) -> PathBuf {
        self.data_dir.join(format!("shard-{}", self.identity.shard))
    }

    /// The space to reserve for a file that holds `len` bytes: the next
    /// multiple of the step behind `len`.
    fn reserve_for(&self, len: u64) -> u64 {
        (len / self.reserve_bytes + 1).saturating_mul(self.reserve_bytes)
    }
}

/// The name of the segment whose header has this first index.
pub(crate) fn segment_name(first_index: u64) -> String {
    format!("wal-{first_index:016x}.log")
}

/// The first index in the name of a segment file, or `None` for any other
/// file.
fn parse_segment_name(name: &str) -> Option<u64> {
    let digits = name.strip_prefix("wal-")?.strip_suffix(".log")?;
    let plain = digits.len() == 16
        && digits
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    if !plain {
        return None;
    }
    u64::from_str_radix(digits, 16).ok()
}

/// What is wrong with a segment file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Problem {
    /// What the shard found when it read the file, or would.
    Replay(ReplayError),
    /// What follows the last record is not a record, in a segment that is
    /// not the last, or in one that was synced up to a later place (a
    /// sync mark of the shard says so).
    Record(Invalid),
    /// The header names another first index than the name of the file.
    Name {
        /// The first index in the header.
        header: u64,
    },
}

impl std::fmt::Display for Problem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Replay(error) => error.fmt(f),
            Self::Record(invalid) => invalid.fmt(f),
            Self::Name { header } => write!(
                f,
                "the header says the segment begins at entry {header}, the name of the file \
                 says otherwise"
            ),
        }
    }
}

/// Why the log of a shard cannot be used.
#[derive(Debug)]
pub(crate) enum WalError {
    /// A file or directory could not be read or changed.
    Io {
        /// The file or directory.
        path: PathBuf,
        /// What the system said.
        error: io::Error,
    },
    /// A segment is not what this shard wrote.
    Damaged {
        /// The file.
        path: PathBuf,
        /// Where in the file.
        offset: u64,
        /// What is there.
        problem: Problem,
    },
}

impl std::fmt::Display for WalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io { path, error } => write!(f, "{}: {error}", path.display()),
            Self::Damaged {
                path,
                offset,
                problem,
            } => write!(f, "{} at offset {offset}: {problem}", path.display()),
        }
    }
}

impl std::error::Error for WalError {}

/// What [`WalFile::open`] read: the contents of the segment files, in the
/// order of their segments.
#[derive(Debug, Default)]
pub(crate) struct Recovered {
    files: Vec<Vec<u8>>,
}

impl Recovered {
    /// What [`Shard::open`](shardcoredb_replication::shard::Shard::open)
    /// takes as the segments of the log.
    pub fn segments(&self) -> Vec<&[u8]> {
        self.files.iter().map(Vec::as_slice).collect()
    }
}

/// The log of this shard has failed; see the [module](self).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Closed;

/// A segment file of the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Segment {
    /// The number of the segment, as the shard counts.
    pub number: u64,
    /// The first index in its header, which names the file.
    pub first_index: u64,
    /// Where the unwritten space at the end of the file begins, as it was
    /// read at the start: behind the last byte that is not zero.
    used: u64,
}

impl Segment {
    fn name(&self) -> CString {
        c_name(&segment_name(self.first_index))
    }
}

/// Something to do with the files, in the order it was asked for.
#[derive(Debug)]
enum Item {
    /// What [`WalFile::start`] was given. `create`: the file is new.
    Start {
        remove: Vec<CString>,
        file: Segment,
        create: bool,
        len: u64,
        write: Vec<u8>,
    },
    /// Bytes for the segment written to, which end at `end` of its file.
    Append {
        bytes: Vec<u8>,
        end: u64,
        sync: bool,
    },
    /// Bytes that begin a segment and end at `end` of its file.
    Begin {
        file: Segment,
        bytes: Vec<u8>,
        end: u64,
    },
    /// Segments to remove.
    Remove(Vec<CString>),
}

/// What is in the kernel, as counts of the job's completed steps.
#[derive(Clone, Copy, Debug)]
struct Flight {
    /// Where the log is once this is done: a segment and an offset.
    end: (u64, u64),
    /// The log is written up to `end` when the job has done this many
    /// steps.
    written_at: Option<usize>,
    /// And synced, when it has done this many.
    synced_at: Option<usize>,
    /// Nothing of it is left when the job has done this many.
    done_at: usize,
}

/// The log files of one shard; see the [module](self).
#[derive(Debug)]
pub(crate) struct WalFile {
    config: WalConfig,
    path: PathBuf,
    dir: File,
    job: Job,
    /// The segment files, in the order of their numbers. The last is the
    /// one written to, once the log has started.
    segments: Vec<Segment>,
    /// The segment whose file the job has open, or opens next.
    current: u64,
    /// How far that file is reserved, once that is asked for.
    reserved: u64,
    /// Where the log ends with everything that was accepted: a segment
    /// and an offset.
    accepted: (u64, u64),
    written: (u64, u64),
    synced: (u64, u64),
    started: bool,
    queue: VecDeque<Item>,
    flight: Option<Flight>,
    /// What the job is doing, or did last, as one word: for the names of
    /// the places in [`killpoint`](crate::killpoint).
    doing: &'static str,
    spare: Vec<u8>,
    failed: Option<io::Error>,
}

fn io_error(path: &Path) -> impl FnOnce(io::Error) -> WalError + '_ {
    move |error| WalError::Io {
        path: path.to_owned(),
        error,
    }
}

impl WalFile {
    /// Reads the files of a shard's log; see the [module](self). Blocks.
    pub fn open(config: WalConfig) -> Result<(Self, Recovered), WalError> {
        assert!(config.reserve_bytes > 0, "space is reserved in steps");
        let path = config.dir();
        if !path.is_dir() {
            fs::create_dir_all(&path).map_err(io_error(&path))?;
            // The entry of the new directory in the data directory.
            File::open(&config.data_dir)
                .and_then(|dir| dir.sync_all())
                .map_err(io_error(&config.data_dir))?;
        }
        let dir = File::open(&path).map_err(io_error(&path))?;

        let mut found = Vec::new();
        for entry in fs::read_dir(&path).map_err(io_error(&path))? {
            let entry = entry.map_err(io_error(&path))?;
            if let Some(first_index) = entry.file_name().to_str().and_then(parse_segment_name) {
                found.push(first_index);
            }
        }
        // The first indices rise with the numbers of the segments.
        found.sort_unstable();

        let mut segments: Vec<Segment> = Vec::new();
        let mut files = Vec::new();
        for &first_index in &found {
            let file = path.join(segment_name(first_index));
            let bytes = fs::read(&file).map_err(io_error(&file))?;
            let used = bytes
                .iter()
                .rposition(|&byte| byte != 0)
                .map_or(0, |last| last as u64 + 1);
            if found.len() == 1 && used == 0 {
                // Created, and its header never synced: there is no log.
                fs::remove_file(&file).map_err(io_error(&file))?;
                dir.sync_all().map_err(io_error(&path))?;
                break;
            }
            // A file without a header was begun and never synced, behind
            // the segment before it: the shard has it removed.
            let behind = segments.last().map_or(0, |before| before.number + 1);
            let number = match SegmentHeader::decode(&bytes) {
                Ok((header, _)) if header.first_index != first_index => {
                    return Err(WalError::Damaged {
                        path: file,
                        offset: 0,
                        problem: Problem::Name {
                            header: header.first_index,
                        },
                    });
                }
                Ok((header, _)) => header.sequence,
                Err(_) => behind,
            };
            segments.push(Segment {
                number,
                first_index,
                used,
            });
            files.push(bytes);
        }
        // A segment with a segment behind it was synced as a whole.
        let last_whole = files
            .iter()
            .rposition(|bytes| SegmentHeader::decode(bytes).is_ok())
            .unwrap_or(0);
        for (segment, bytes) in segments.iter().zip(&files).take(last_whole) {
            let (offset, problem) = match Scanner::new(bytes) {
                Err(error) => (0, Problem::Replay(ReplayError::Header(error))),
                Ok((_, mut scanner)) => {
                    while scanner.next_record().is_some() {}
                    match scanner.stop() {
                        Some(Stop::Invalid(invalid)) => {
                            (scanner.valid_len() as u64, Problem::Record(invalid))
                        }
                        _ => continue,
                    }
                }
            };
            return Err(WalError::Damaged {
                path: path.join(segment_name(segment.first_index)),
                offset,
                problem,
            });
        }

        let wal = Self {
            config,
            path,
            dir,
            job: Job::default(),
            segments,
            current: 0,
            reserved: 0,
            accepted: (0, 0),
            written: (0, 0),
            synced: (0, 0),
            started: false,
            queue: VecDeque::new(),
            flight: None,
            doing: "start",
            spare: Vec::new(),
            failed: None,
        };
        Ok((wal, Recovered { files }))
    }

    /// Which file a refusal of the shard to open the log is about, and
    /// where in it; `None` if the refusal is not about a file. `recovered`
    /// is what was handed to the shard.
    pub fn locate(&self, recovered: &Recovered, error: &OpenError) -> Option<WalError> {
        // The shard names the file itself where a sync mark behind the
        // place says that what does not read there had been synced.
        if let OpenError::Damaged { file, offset, .. } = error {
            let segment = self.segments.get(*file)?;
            let problem = match Scanner::new(recovered.files.get(*file)?) {
                Err(error) => Problem::Replay(ReplayError::Header(error)),
                Ok((_, mut scanner)) => {
                    while scanner.next_record().is_some() {}
                    match scanner.stop() {
                        Some(Stop::Invalid(invalid)) => Problem::Record(invalid),
                        _ => return None,
                    }
                }
            };
            return Some(WalError::Damaged {
                path: self.path.join(segment_name(segment.first_index)),
                offset: *offset,
                problem,
            });
        }
        let (OpenError::Header(error) | OpenError::Replay(error)) = error else {
            return None;
        };
        // The shard's own way through the files, up to the one it refused.
        let mut replay = Replay::new(self.config.identity);
        for (segment, bytes) in self.segments.iter().zip(&recovered.files) {
            let found = match replay.segment(bytes) {
                Ok(_) => continue,
                Err(ReplayError::Sequence { expected, found }) if found > expected => {
                    replay = Replay::new(self.config.identity);
                    match replay.segment(bytes) {
                        Ok(_) => continue,
                        Err(found) => found,
                    }
                }
                Err(found) => found,
            };
            if found != *error {
                return None;
            }
            let offset = match found {
                ReplayError::Malformed { offset, .. } => offset as u64,
                _ => 0,
            };
            return Some(WalError::Damaged {
                path: self.path.join(segment_name(segment.first_index)),
                offset,
                problem: Problem::Replay(found),
            });
        }
        None
    }

    /// Does what the shard asks for at its start; see the [module](self).
    /// The cut is made here, with a blocking call, and so are the syncs of
    /// the files before the one the log goes on in; the rest goes through
    /// the ring, and [`synced`](Self::synced) reaches `start.segment` and
    /// `start.end` when it is done.
    ///
    /// That report says that every file before is synced in full, and the
    /// shard writes it into the log with its next sync mark. A file is
    /// synced before the next one is created, but a start does not rely
    /// on what a process before it did: files that were put back by hand,
    /// or written by a process that went down over them, are synced here.
    /// For the same reason the directory is synced between the removal of
    /// files and the creation of a file, whose name may be one of theirs.
    ///
    /// # Panics
    ///
    /// If called twice, or with a start that is not the one of the files
    /// that were opened: one that names a segment that is not there to
    /// remove, or that has no file and no header to begin one with.
    pub fn start(&mut self, start: &Start) -> Result<(), WalError> {
        assert!(!self.started, "the log is started once");
        let mut remove = Vec::new();
        for number in &start.remove {
            let at = self
                .segments
                .iter()
                .position(|segment| segment.number == *number)
                .expect("a segment that was handed in");
            remove.push(self.segments.remove(at).name());
        }
        let known = self
            .segments
            .iter()
            .position(|segment| segment.number == start.segment);
        let (file, create) = match known {
            Some(at) => {
                assert_eq!(at + 1, self.segments.len(), "the log goes on in the last");
                for earlier in &self.segments[..at] {
                    let name = self.path.join(segment_name(earlier.first_index));
                    File::open(&name)
                        .and_then(|segment| segment.sync_all())
                        .map_err(io_error(&name))?;
                }
                let file = self.segments[at];
                if file.used > start.len {
                    // What a crash left of a write.
                    let name = self.path.join(segment_name(file.first_index));
                    OpenOptions::new()
                        .write(true)
                        .open(&name)
                        .and_then(|segment| segment.set_len(start.len))
                        .map_err(io_error(&name))?;
                }
                (file, false)
            }
            None => {
                assert!(self.segments.is_empty(), "the log goes on in the last");
                assert_eq!(start.len, 0, "a new segment is written from its start");
                let (header, _) =
                    SegmentHeader::decode(&start.write).expect("the header of a segment");
                let file = Segment {
                    number: start.segment,
                    first_index: header.first_index,
                    used: 0,
                };
                self.segments.push(file);
                (file, true)
            }
        };
        self.started = true;
        self.accepted = (start.segment, start.end);
        self.queue.push_back(Item::Start {
            remove,
            file,
            create,
            len: start.len,
            write: start.write.clone(),
        });
        self.pump();
        Ok(())
    }

    /// Takes the log bytes of one iteration: `bytes`, which belong at
    /// `offset` of the file of `segment` and have to be synced if `sync`
    /// is set. A segment one higher than the one written to begins a
    /// file; its bytes start with the header and are always synced.
    ///
    /// # Panics
    ///
    /// If the log was not started, or the bytes are not for the end of
    /// what was accepted so far.
    pub fn append(
        &mut self,
        segment: u64,
        offset: u64,
        bytes: &[u8],
        sync: bool,
    ) -> Result<(), Closed> {
        if self.failed.is_some() {
            return Err(Closed);
        }
        assert!(self.started, "the log is started before it is appended to");
        if bytes.is_empty() {
            if sync && (self.synced < self.accepted || !self.idle()) {
                self.add(bytes, true);
                self.pump();
            }
            return Ok(());
        }
        if segment == self.accepted.0 {
            assert_eq!(offset, self.accepted.1, "the log is appended to at its end");
            self.add(bytes, sync);
        } else {
            assert_eq!(
                (segment, offset),
                (self.accepted.0 + 1, 0),
                "the next segment begins at its start"
            );
            let (header, _) = SegmentHeader::decode(bytes).expect("the header of a segment");
            let file = Segment {
                number: segment,
                first_index: header.first_index,
                used: 0,
            };
            assert!(
                self.segments
                    .iter()
                    .all(|before| before.first_index < file.first_index),
                "the first indices of segments rise"
            );
            self.segments.push(file);
            self.accepted = (segment, bytes.len() as u64);
            let mut buffer = std::mem::take(&mut self.spare);
            buffer.extend_from_slice(bytes);
            self.queue.push_back(Item::Begin {
                file,
                bytes: buffer,
                end: self.accepted.1,
            });
        }
        self.pump();
        Ok(())
    }

    /// Adds bytes for the segment written to: to the batch that waits, if
    /// there is one.
    fn add(&mut self, bytes: &[u8], sync: bool) {
        self.accepted.1 += bytes.len() as u64;
        let accepted = self.accepted.1;
        match self.queue.back_mut() {
            Some(Item::Append {
                bytes: batch,
                end,
                sync: batch_sync,
            }) => {
                batch.extend_from_slice(bytes);
                *end = accepted;
                *batch_sync |= sync;
            }
            // A new segment is synced as a whole.
            Some(Item::Begin {
                bytes: batch, end, ..
            }) => {
                batch.extend_from_slice(bytes);
                *end = accepted;
            }
            _ => {
                let mut buffer = std::mem::take(&mut self.spare);
                buffer.extend_from_slice(bytes);
                self.queue.push_back(Item::Append {
                    bytes: buffer,
                    end: accepted,
                    sync,
                });
            }
        }
    }

    /// Removes the files of the segments with these numbers, as far as
    /// they are there; never the one written to. Returns how many will be
    /// removed.
    pub fn remove(&mut self, numbers: &[u64]) -> usize {
        if self.failed.is_some() {
            return 0;
        }
        let current = self.accepted.0;
        let mut names = Vec::new();
        // Oldest first: if a crash keeps only the first part of the
        // removal, the shard knows what is left for what it is.
        self.segments.retain(|segment| {
            let goes = segment.number != current && numbers.contains(&segment.number);
            if goes {
                names.push(segment.name());
            }
            !goes
        });
        let count = names.len();
        if count > 0 {
            self.queue.push_back(Item::Remove(names));
            self.pump();
        }
        count
    }

    /// Takes what an iteration of the shard put out for its log: the
    /// bytes, and the segments to remove. With `sync_entries` the bytes
    /// are synced whenever the shard asks for it (`out.sync`); without,
    /// only when it holds what the shard waits for the sync of under
    /// every setting (`out.must_sync`), and entries are left to the
    /// kernel to write out.
    pub fn output<T>(&mut self, out: &Output<T>, sync_entries: bool) -> Result<(), Closed> {
        let sync = if sync_entries {
            out.sync
        } else {
            out.must_sync
        };
        self.append(out.wal_segment, out.wal_offset, &out.wal, sync)?;
        self.remove(&out.remove_segments);
        Ok(())
    }

    /// The segment files of the log, in the order of their numbers,
    /// without those that are being removed.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn segments(&self) -> &[Segment] {
        &self.segments
    }

    /// How far the log is written: a segment, and an offset in its file.
    pub fn written(&self) -> (u64, u64) {
        self.written
    }

    /// How far the log is synced: a segment, and an offset in its file.
    /// The segments before it are synced in full.
    pub fn synced(&self) -> (u64, u64) {
        self.synced
    }

    /// `true` if nothing is in the kernel and nothing waits.
    pub fn idle(&self) -> bool {
        self.flight.is_none() && self.queue.is_empty()
    }

    /// The error that ended the log, if one did.
    pub fn failed(&self) -> Option<&io::Error> {
        self.failed.as_ref()
    }

    /// `true` if the owner has something to do without waiting for a
    /// completion: a request to submit ([`next_entry`](Self::next_entry)
    /// has one), or the end of the log to act on. Its loop must not sleep
    /// until it has done so.
    pub fn wants_owner(&self) -> bool {
        self.failed.is_some() || (self.job.current.is_none() && !self.job.steps.is_empty())
    }

    /// The next request to submit, if there is one and none is in the
    /// kernel. The rule of
    /// [`JobTable::next_entry`](crate::filejob::JobTable::next_entry)
    /// applies: the request points into this value, which must stay where
    /// it is and alive until the completion has been given to
    /// [`complete`](Self::complete). A request that cannot be submitted is
    /// reported with [`not_submitted`](Self::not_submitted).
    pub fn next_entry(&mut self) -> Option<squeue::Entry> {
        if crate::killpoint::armed()
            && self.job.current.is_none()
            && self.job.error.is_none()
            && let Some(step) = self.job.steps.front()
        {
            crate::killpoint::reached(&format!("log-{}-{}", self.doing, step.name()));
        }
        let entry = self.job.next_entry(self.dir.as_raw_fd());
        self.check();
        Some(entry?.user_data(self.config.user_data))
    }

    /// The request [`next_entry`](Self::next_entry) built never reached
    /// the kernel.
    pub fn not_submitted(&mut self, error: io::Error) {
        self.job.not_submitted(error);
        self.check();
    }

    /// The request in the kernel has completed with `result`.
    pub fn complete(&mut self, result: i32) {
        if let Some(Finished::Written(mut buffer)) = self.job.complete(result)
            && buffer.capacity() <= SPARE_BUFFER_BYTES
            && buffer.capacity() > self.spare.capacity()
        {
            buffer.clear();
            self.spare = buffer;
        }
        if self.check() {
            return;
        }
        let Some(flight) = self.flight else {
            return;
        };
        let done = self.job.done;
        if flight.written_at.is_some_and(|at| done >= at) {
            self.written = self.written.max(flight.end);
        }
        if flight.synced_at.is_some_and(|at| done >= at) {
            self.synced = self.synced.max(flight.end);
            self.written = self.written.max(flight.end);
        }
        if done >= flight.done_at {
            self.flight = None;
            self.pump();
        }
    }

    /// Ends the log if the job has failed. Returns `true` if the log has
    /// ended.
    fn check(&mut self) -> bool {
        if let Some(error) = self.job.error.take() {
            self.failed.get_or_insert(error);
            self.queue.clear();
            self.flight = None;
        }
        self.failed.is_some()
    }

    /// Hands the next thing to do to the job, if the job has nothing.
    fn pump(&mut self) {
        while self.flight.is_none() && self.failed.is_none() {
            let Some(item) = self.queue.pop_front() else {
                return;
            };
            let done = self.job.done;
            let steps = &mut self.job.steps;
            let before = steps.len();
            let mut flight = Flight {
                end: (0, 0),
                written_at: None,
                synced_at: None,
                done_at: 0,
            };
            match item {
                Item::Start {
                    remove,
                    file,
                    create,
                    len,
                    write,
                } => {
                    let end = len + write.len() as u64;
                    flight.end = (file.number, end);
                    self.current = file.number;
                    self.doing = "start";
                    if !remove.is_empty() {
                        steps.extend(remove.into_iter().map(Step::Remove));
                        // Before a name among them is used again.
                        steps.push_back(Step::SyncDir);
                    }
                    if create {
                        steps.push_back(Step::Create(file.name()));
                    } else {
                        steps.push_back(Step::Reopen(file.name(), len));
                    }
                    // Behind `len` the file holds zeroes or nothing.
                    self.reserved = self.config.reserve_for(end);
                    steps.push_back(Step::Fallocate(self.reserved));
                    if !write.is_empty() {
                        steps.push_back(Step::Write(write));
                    }
                    steps.push_back(Step::Sync);
                    steps.push_back(Step::SyncDir);
                    flight.synced_at = Some(done + steps.len() - before);
                }
                Item::Append { bytes, end, sync } => {
                    flight.end = (self.current, end);
                    self.doing = "append";
                    if end > self.reserved {
                        self.reserved = self.config.reserve_for(end);
                        steps.push_back(Step::Fallocate(self.reserved));
                    }
                    if bytes.is_empty() {
                        self.spare = bytes;
                    } else {
                        steps.push_back(Step::Write(bytes));
                        flight.written_at = Some(done + steps.len() - before);
                    }
                    if sync {
                        steps.push_back(Step::SyncData);
                        flight.synced_at = Some(done + steps.len() - before);
                    }
                }
                Item::Begin { file, bytes, end } => {
                    flight.end = (file.number, end);
                    self.current = file.number;
                    self.doing = "cut";
                    if self.synced < self.written {
                        // The file before is not written to again, and a
                        // report for this segment says that it is whole.
                        steps.push_back(Step::SyncData);
                    }
                    steps.push_back(Step::Create(file.name()));
                    self.reserved = self.config.reserve_for(end);
                    steps.push_back(Step::Fallocate(self.reserved));
                    steps.push_back(Step::Write(bytes));
                    flight.written_at = Some(done + steps.len() - before);
                    steps.push_back(Step::Sync);
                    steps.push_back(Step::SyncDir);
                    flight.synced_at = Some(done + steps.len() - before);
                }
                Item::Remove(names) => {
                    self.doing = "remove";
                    steps.extend(names.into_iter().map(Step::Remove));
                    steps.push_back(Step::SyncDir);
                }
            }
            let added = steps.len() - before;
            if added > 0 {
                flight.done_at = done + added;
                self.flight = Some(flight);
            }
        }
    }

    /// The step in the kernel.
    #[cfg(test)]
    fn in_kernel(&self) -> Option<&Step> {
        self.job.current.as_ref()
    }
}

#[cfg(test)]
mod tests;
