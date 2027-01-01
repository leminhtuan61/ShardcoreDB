//! The log files on a real ring and real files.
//!
//! The tests of the first half hand the writer bytes made up here, to pin
//! down which requests it makes and what it does with files in every
//! state a crash can leave. Those of the second half put it under real
//! shards (`shardcoredb_replication::shard::Shard`), one member and three,
//! and check that what a client was answered is in the files, whenever the
//! process stops and whatever a power loss then takes.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::fs::MetadataExt;

use io_uring::IoUring;
use shardcoredb_replication::entry::Entry;
use shardcoredb_replication::group::silent;
use shardcoredb_replication::members::MemberTable;
use shardcoredb_replication::node::{NodeConfig, NodeView, ShardStatus};
use shardcoredb_replication::shard::{Do, Links, Refusal, Shard, ShardConfig, SnapshotMeta};
use shardcoredb_replication::wal::{
    EntryRef, HardState, HeaderError, Malformed, RecordWriter, SnapshotMark,
};

use super::*;
use crate::filejob::wait_for;

/// A data directory of its own for a test, removed when the test ends.
struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("scdb-walfile-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self { path }
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn names(dir: &Path) -> BTreeSet<String> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

/// What a power loss leaves of a directory, at the least: the files whose
/// directory entry was synced, with what they held when they were last
/// synced themselves. A file that was removed counts as gone at once, and
/// one that was created as not there until the directory is synced.
#[derive(Clone, Debug, Default)]
struct Durable {
    listed: BTreeSet<String>,
    contents: BTreeMap<String, Vec<u8>>,
}

impl Durable {
    /// Everything in the directory is on the disk.
    fn all(dir: &Path) -> Self {
        let listed = names(dir);
        let contents = listed
            .iter()
            .map(|name| (name.clone(), fs::read(dir.join(name)).unwrap()))
            .collect();
        Self { listed, contents }
    }

    /// Makes the directory what the power loss left.
    fn restore(&self, dir: &Path) {
        for name in names(dir) {
            fs::remove_file(dir.join(name)).unwrap();
        }
        for name in &self.listed {
            let contents = self.contents.get(name).cloned().unwrap_or_default();
            fs::write(dir.join(name), contents).unwrap();
        }
    }
}

/// The log files of a shard with the ring they are written through, a
/// record of the requests, and the faults a test asks for.
struct Disk {
    wal: WalFile,
    ring: IoUring,
    dir: PathBuf,
    /// The request in the kernel.
    current: Option<String>,
    /// The file the job has open.
    file: Option<String>,
    /// The requests that completed, in order.
    ops: Vec<String>,
    durable: Durable,
    /// The next request whose name begins like this completes with this
    /// error, whatever the kernel did.
    fail: Option<(&'static str, i32)>,
    /// The next write asks the kernel for no more than this many bytes.
    short: Option<u32>,
    /// The process stops when this many requests have completed.
    stop_after: usize,
}

fn label(step: &Step) -> String {
    let name = |name: &CString| name.to_str().unwrap().to_owned();
    match step {
        Step::Create(file) => format!("create {}", name(file)),
        Step::Reopen(file, at) => format!("reopen {} at {at}", name(file)),
        Step::Fallocate(len) => format!("fallocate {len}"),
        Step::Write(buffer) => format!("write {}", buffer.len()),
        Step::Sync => "sync".to_owned(),
        Step::SyncData => "syncdata".to_owned(),
        Step::SyncDir => "syncdir".to_owned(),
        Step::Remove(file) => format!("remove {}", name(file)),
        other => panic!("{other:?}"),
    }
}

/// The request with the length of its write cut down.
fn shorten(mut entry: squeue::Entry, len: u32) -> squeue::Entry {
    assert_eq!(size_of::<squeue::Entry>(), 64);
    // SAFETY: an entry is 64 bytes of plain data (`struct io_uring_sqe`),
    // of which bytes 24 to 28 are the length.
    unsafe {
        let field = std::ptr::from_mut(&mut entry).cast::<u8>().add(24);
        let asked = field.cast::<u32>().read_unaligned();
        field.cast::<u32>().write_unaligned(asked.min(len));
    }
    entry
}

const USER_DATA: u64 = 0x77;
impl Durable {
    /// What the files hold, in the order of their segments, as
    /// [`WalFile::open`] would hand them out.
    fn segments(&self) -> Vec<Vec<u8>> {
        let files: Vec<Vec<u8>> = self
            .listed
            .iter()
            .filter(|name| parse_segment_name(name).is_some())
            .map(|name| self.contents.get(name).cloned().unwrap_or_default())
            .collect();
        if files.len() == 1 && files[0].iter().all(|&byte| byte == 0) {
            return Vec::new();
        }
        files
    }
}

impl Disk {
    fn open(data: &Path, identity: Identity, reserve: u64) -> Result<(Self, Recovered), WalError> {
        let mut config = WalConfig::new(data, identity, USER_DATA);
        config.reserve_bytes = reserve;
        let dir = config.dir();
        let (wal, recovered) = WalFile::open(config)?;
        let disk = Self {
            wal,
            ring: IoUring::new(8).unwrap(),
            durable: Durable::all(&dir),
            dir,
            current: None,
            file: None,
            ops: Vec::new(),
            fail: None,
            short: None,
            stop_after: usize::MAX,
        };
        Ok((disk, recovered))
    }

    fn stopped(&self) -> bool {
        self.ops.len() >= self.stop_after
    }

    /// Submits the next request if none is in the kernel. Returns whether
    /// one is now.
    fn submit(&mut self) -> bool {
        if self.current.is_none()
            && !self.stopped()
            && let Some(mut entry) = self.wal.next_entry()
        {
            assert_eq!(entry.get_user_data(), USER_DATA);
            let op = label(self.wal.in_kernel().unwrap());
            if op.starts_with("write")
                && let Some(len) = self.short.take()
            {
                entry = shorten(entry, len);
            }
            // SAFETY: the writer stays in this value, which is not moved
            // while the request is in the kernel, and the completion is
            // handed to it in `reap`.
            unsafe { self.ring.submission().push(&entry).unwrap() };
            self.ring.submit().unwrap();
            self.current = Some(op);
        }
        self.current.is_some()
    }

    /// Waits for the request in the kernel and returns its result.
    fn completion(&mut self) -> i32 {
        wait_for(&mut self.ring, 1);
        let cqe = self.ring.completion().next().unwrap();
        assert_eq!(cqe.user_data(), USER_DATA);
        cqe.result()
    }

    /// Waits for the request in the kernel and hands its completion over.
    fn reap(&mut self) {
        let mut result = self.completion();
        while result == -libc::EINTR {
            // A signal to this process: the writer makes the request again.
            self.wal.complete(result);
            let entry = self.wal.next_entry().expect("the same request");
            // SAFETY: as in `submit`.
            unsafe { self.ring.submission().push(&entry).unwrap() };
            result = self.completion();
        }
        let op = self.current.take().unwrap();
        assert!(
            result >= 0,
            "{op}: {}",
            io::Error::from_raw_os_error(-result)
        );
        if let Some((prefix, errno)) = self.fail
            && op.starts_with(prefix)
        {
            self.fail = None;
            if op.starts_with("create") || op.starts_with("reopen") {
                // SAFETY: a file the kernel has just opened for the
                // request, which the writer is not told of.
                drop(unsafe { OwnedFd::from_raw_fd(result) });
            }
            result = -errno;
        }
        let mut words = op.split(' ');
        let kind = words.next().unwrap();
        let name = words.next().map(str::to_owned);
        if result >= 0 {
            match kind {
                "create" | "reopen" => self.file = name,
                "sync" | "syncdata" => {
                    let file = self.file.clone().unwrap();
                    let contents = fs::read(self.dir.join(&file)).unwrap();
                    self.durable.contents.insert(file, contents);
                }
                "syncdir" => self.durable.listed = names(&self.dir),
                "remove" => {
                    self.durable.listed.remove(&name.unwrap());
                }
                _ => {}
            }
        }
        let before = (self.wal.written(), self.wal.synced());
        self.wal.complete(result);
        // Nothing is reported that the kernel has not just confirmed.
        let syncs = matches!(kind, "sync" | "syncdata" | "syncdir") && result >= 0;
        if self.wal.synced() != before.1 {
            assert!(syncs, "synced after {op}");
        }
        if self.wal.written() != before.0 {
            assert!(
                syncs || (kind == "write" && result > 0),
                "written after {op}"
            );
        }
        assert!(self.wal.synced() <= self.wal.written());
        self.ops.push(op);
    }

    /// Runs the requests until none is left, or the process stops.
    fn run(&mut self) {
        while self.submit() {
            self.reap();
        }
    }

    /// The requests completed since the last call.
    fn take_ops(&mut self) -> Vec<String> {
        std::mem::take(&mut self.ops)
    }

    fn read(&self, first_index: u64) -> Vec<u8> {
        fs::read(self.dir.join(segment_name(first_index))).unwrap()
    }

    /// The first indices of the segments.
    fn firsts(&self) -> Vec<u64> {
        let segments = self.wal.segments();
        segments.iter().map(|segment| segment.first_index).collect()
    }
}

fn identity() -> Identity {
    Identity {
        cluster: 9,
        node: 1,
        shard: 0,
        shards: 1,
    }
}

/// A snapshot is asked for when a segment has this many bytes, in the
/// tests under real shards: every few iterations.
const SNAPSHOT_BYTES: u64 = 700;

fn settings(id: u64, voters: &[u64]) -> ShardConfig {
    let mut node = NodeConfig::new(id, voters, 1);
    node.election_seed = Some(id * 7);
    ShardConfig {
        cluster: 9,
        snapshot_bytes: SNAPSHOT_BYTES,
        ..ShardConfig::new(node, 0)
    }
}

/// What a snapshot up to this entry stands for; the entries made up here
/// are of term 1.
fn meta(index: u64) -> Option<SnapshotMeta> {
    (index > 0).then(|| SnapshotMeta {
        mark: SnapshotMark { index, term: 1 },
        members: MemberTable::from_ids(&[1], &[]),
        now_ms: 0,
    })
}

/// Makes up the bytes of a log, as a shard would.
struct Synth {
    writer: RecordWriter,
    /// The segment written to.
    segment: u64,
    /// The index of the next entry.
    next_index: u64,
    /// Where the file of the segment ends.
    offset: u64,
}

impl Synth {
    /// A log that goes on behind a start. `file` is what the file of the
    /// start's segment held; `None` if the start begins it. `last` is the
    /// last entry of the log.
    fn after(file: Option<&[u8]>, start: &Start, last: u64) -> Self {
        let chain = match file {
            None => SegmentHeader::decode(&start.write).unwrap().1,
            Some(bytes) => {
                assert!(start.write.is_empty());
                let (_, mut scanner) = Scanner::new(bytes).unwrap();
                while scanner.next_record().is_some() {}
                assert_eq!(scanner.valid_len() as u64, start.len);
                scanner.chain()
            }
        };
        Self {
            writer: RecordWriter::new(chain),
            segment: start.segment,
            next_index: last + 1,
            offset: start.end,
        }
    }

    fn data(index: u64, len: usize) -> Vec<u8> {
        vec![index as u8; len]
    }

    fn hard_state(&mut self, commit: u64) -> Vec<u8> {
        let mut bytes = Vec::new();
        let state = HardState {
            term: 1,
            vote: 1,
            commit,
        };
        self.writer.hard_state(&mut bytes, state);
        self.offset += bytes.len() as u64;
        bytes
    }

    /// A record with the next entry, which has `len` bytes.
    fn entry(&mut self, len: usize) -> Vec<u8> {
        let mut bytes = Vec::new();
        let data = Self::data(self.next_index, len);
        let entry = EntryRef {
            term: 1,
            kind: 0,
            data: &data,
        };
        self.writer.entries(&mut bytes, self.next_index, [entry]);
        self.next_index += 1;
        self.offset += bytes.len() as u64;
        bytes
    }

    /// The beginning of the next segment, behind a snapshot of all the
    /// entries so far: its first index and its bytes.
    fn begin(&mut self) -> (u64, Vec<u8>) {
        self.segment += 1;
        let header = SegmentHeader {
            identity: identity(),
            sequence: self.segment,
            first_index: self.next_index,
        };
        let mut bytes = Vec::new();
        self.writer = RecordWriter::new(header.encode(&mut bytes));
        let mark = SnapshotMark {
            index: self.next_index - 1,
            term: 1,
        };
        self.writer.snapshot(&mut bytes, mark);
        self.offset = bytes.len() as u64;
        bytes.extend(self.hard_state(mark.index));
        (self.next_index, bytes)
    }
}

impl Disk {
    /// Appends a record with one entry of `len` bytes.
    fn put(&mut self, synth: &mut Synth, len: usize, sync: bool) {
        let offset = synth.offset;
        let bytes = synth.entry(len);
        self.wal
            .append(synth.segment, offset, &bytes, sync)
            .unwrap();
    }

    /// Begins a segment. Returns its first index.
    fn roll(&mut self, synth: &mut Synth) -> u64 {
        let (first_index, bytes) = synth.begin();
        self.wal.append(synth.segment, 0, &bytes, true).unwrap();
        first_index
    }
}

/// The step of the reservation in the tests with made-up logs.
const SMALL: u64 = 4096;

/// The header of a segment, a record with a hard state, and what a record
/// with one entry has besides the entry's bytes.
const HEADER: u64 = 64;
const HARD_STATE: u64 = 40;
const RECORD: u64 = 41;

/// Opens the log in `dir` and the shard on it, whose store was loaded from
/// a snapshot up to entry `base`; none if 0.
fn try_open(dir: &TestDir, base: u64) -> Result<(Disk, Recovered, Shard<u32>, Start), WalError> {
    let (disk, recovered) = Disk::open(&dir.path, identity(), SMALL)?;
    let config = settings(1, &[1]);
    match Shard::open(
        config,
        meta(base).as_ref(),
        &recovered.segments(),
        &silent(),
    ) {
        Ok((shard, start)) => Ok((disk, recovered, shard, start)),
        Err(error) => Err(disk
            .wal
            .locate(&recovered, &error)
            .unwrap_or_else(|| panic!("{error}"))),
    }
}

/// Opens the log in `dir` and starts it.
fn reopen(dir: &TestDir, base: u64) -> (Disk, Synth, Shard<u32>) {
    let (mut disk, recovered, shard, start) =
        try_open(dir, base).unwrap_or_else(|error| panic!("{error}"));
    let segments = disk.wal.segments();
    let file = segments
        .iter()
        .position(|segment| segment.number == start.segment)
        .map(|at| recovered.files[at].as_slice());
    let synth = Synth::after(file, &start, shard.group().log().last_index());
    disk.wal.start(&start).unwrap();
    disk.run();
    assert_eq!(disk.wal.synced(), (start.segment, start.end));
    (disk, synth, shard)
}

/// A started log in a new directory, with the hard state a shard writes
/// before its first entry.
fn new_log(dir: &TestDir) -> (Disk, Synth) {
    let (mut disk, mut synth, _) = reopen(dir, 0);
    let bytes = synth.hard_state(0);
    disk.wal.append(0, HEADER, &bytes, true).unwrap();
    disk.run();
    assert_eq!(disk.wal.synced(), (0, HEADER + HARD_STATE));
    disk.take_ops();
    (disk, synth)
}

/// The lengths of the entries the shard holds behind its snapshot.
fn lens(shard: &Shard<u32>) -> Vec<usize> {
    let log = shard.group().log();
    (log.first_index()..=log.last_index())
        .map(|index| {
            let entry = log.entry(index).unwrap();
            assert_eq!(entry.data, Synth::data(index, entry.data.len()));
            entry.data.len()
        })
        .collect()
}

#[test]
fn segment_files_are_named_for_their_first_index() {
    assert_eq!(segment_name(1), "wal-0000000000000001.log");
    assert_eq!(segment_name(u64::MAX), "wal-ffffffffffffffff.log");
    assert_eq!(parse_segment_name("wal-00000000000000ff.log"), Some(255));
    for other in [
        "wal-00000000000000FF.log",
        "wal-ff.log",
        "wal-00000000000000ff.log.tmp",
        "snap-00000000000000ff.log",
        "wal-+0000000000000ff.log",
        "wal-000000000000000ff.log",
    ] {
        assert_eq!(parse_segment_name(other), None, "{other}");
    }
}

#[test]
fn a_new_log_is_a_segment_with_its_space_reserved_and_its_header_synced() {
    let dir = TestDir::new("new");
    let (mut disk, recovered, _, start) = try_open(&dir, 0).unwrap();
    assert!(recovered.segments().is_empty());
    assert_eq!(disk.dir, dir.path.join("shard-0"));
    assert!(disk.wal.segments().is_empty());
    assert_eq!((start.segment, start.len, start.end), (0, 0, HEADER));
    disk.wal.start(&start).unwrap();
    assert_eq!((disk.wal.written(), disk.wal.synced()), ((0, 0), (0, 0)));
    disk.run();
    assert_eq!(
        disk.take_ops(),
        [
            "create wal-0000000000000001.log",
            "fallocate 4096",
            "write 64",
            "sync",
            "syncdir"
        ]
    );
    assert_eq!((disk.wal.written(), disk.wal.synced()), ((0, 64), (0, 64)));
    assert!(disk.wal.idle() && disk.wal.failed().is_none());
    assert_eq!(disk.firsts(), [1]);
    assert_eq!(disk.wal.segments()[0].number, 0);

    let bytes = disk.read(1);
    assert_eq!(bytes.len() as u64, SMALL);
    assert_eq!(bytes[..64], start.write[..]);
    assert!(bytes[64..].iter().all(|&byte| byte == 0));
    let path = disk.dir.join(segment_name(1));
    assert!(fs::metadata(path).unwrap().blocks() * 512 >= SMALL);
}

#[test]
fn an_iteration_is_one_write_and_a_sync_only_if_it_asks_for_one() {
    let dir = TestDir::new("append");
    let (mut disk, mut synth) = new_log(&dir);
    let start = synth.offset;

    disk.put(&mut synth, 100, false);
    let first = synth.offset;
    disk.run();
    assert_eq!(disk.take_ops(), [format!("write {}", first - start)]);
    assert_eq!(
        (disk.wal.written(), disk.wal.synced()),
        ((0, first), (0, start))
    );

    disk.put(&mut synth, 50, true);
    let second = synth.offset;
    disk.run();
    assert_eq!(
        disk.take_ops(),
        [format!("write {}", second - first).as_str(), "syncdata"]
    );
    assert_eq!(
        (disk.wal.written(), disk.wal.synced()),
        ((0, second), (0, second))
    );

    // A sync of what is synced already is nothing to do, and neither is
    // an iteration without bytes.
    disk.wal.append(0, second, &[], true).unwrap();
    disk.wal.append(0, second, &[], false).unwrap();
    assert!(disk.wal.idle());
    // A sync without bytes syncs what was written before.
    disk.put(&mut synth, 10, false);
    disk.run();
    disk.take_ops();
    disk.wal.append(0, synth.offset, &[], true).unwrap();
    disk.run();
    assert_eq!(disk.take_ops(), ["syncdata"]);
    assert_eq!(disk.wal.synced(), (0, synth.offset));

    // The bytes are where the offsets say, and nothing else changed.
    let bytes = disk.read(1);
    assert_eq!(bytes.len() as u64, SMALL);
    assert!(bytes[synth.offset as usize..].iter().all(|&byte| byte == 0));
    drop(disk);
    let (_, _, shard) = reopen(&dir, 0);
    assert_eq!(lens(&shard), [100, 50, 10]);
}

#[test]
fn what_arrives_while_the_disk_is_busy_goes_out_as_one_write() {
    let dir = TestDir::new("batch");
    let (mut disk, mut synth) = new_log(&dir);
    let start = synth.offset;

    disk.put(&mut synth, 100, true);
    let first = synth.offset;
    assert!(disk.submit());
    // The write is in the kernel. Three iterations pass, of which one
    // wants a sync.
    disk.put(&mut synth, 10, false);
    disk.put(&mut synth, 20, true);
    disk.put(&mut synth, 30, false);
    assert!(disk.submit(), "one request at a time");
    disk.reap();
    assert_eq!(
        (disk.wal.written(), disk.wal.synced()),
        ((0, first), (0, start))
    );
    // The sync of the first is in the kernel: still nothing else moves.
    disk.submit();
    disk.put(&mut synth, 40, false);
    let batch = synth.offset;
    disk.reap();
    assert_eq!(
        (disk.wal.written(), disk.wal.synced()),
        ((0, first), (0, first))
    );
    assert!(!disk.wal.idle());
    disk.run();
    assert_eq!(
        disk.take_ops(),
        [
            format!("write {}", first - start).as_str(),
            "syncdata",
            format!("write {}", batch - first).as_str(),
            "syncdata"
        ]
    );
    assert_eq!(
        (disk.wal.written(), disk.wal.synced()),
        ((0, batch), (0, batch))
    );
    assert!(disk.wal.idle());
    drop(disk);
    let (_, _, shard) = reopen(&dir, 0);
    assert_eq!(lens(&shard), [100, 10, 20, 30, 40]);
}

#[test]
fn the_space_of_a_file_is_reserved_a_step_ahead_of_the_log() {
    let dir = TestDir::new("reserve");
    let (mut disk, mut synth) = new_log(&dir);
    let mut written = Vec::new();
    while synth.offset + RECORD + 500 <= SMALL {
        disk.put(&mut synth, 500, false);
        written.push(500);
        disk.run();
    }
    // Within what was reserved with the file there is nothing but writes.
    assert!(disk.take_ops().iter().all(|op| op == "write 541"));
    assert_eq!(disk.read(1).len() as u64, SMALL);

    // The record that does not fit has the next step reserved first.
    disk.put(&mut synth, 500, true);
    written.push(500);
    disk.run();
    assert_eq!(disk.take_ops(), ["fallocate 8192", "write 541", "syncdata"]);
    assert_eq!(disk.wal.synced(), (0, synth.offset));
    assert_eq!(disk.read(1).len() as u64, 2 * SMALL);
    // A batch longer than a step, which ends on a boundary: the step
    // behind it is reserved as well.
    let len = (4 * SMALL - synth.offset - RECORD) as usize;
    disk.put(&mut synth, len, true);
    written.push(len);
    disk.run();
    assert_eq!(synth.offset, 4 * SMALL);
    assert_eq!(disk.take_ops()[0], "fallocate 20480");
    let bytes = disk.read(1);
    assert_eq!(bytes.len() as u64, 5 * SMALL);
    assert!(bytes[synth.offset as usize..].iter().all(|&byte| byte == 0));
    drop(disk);

    // A start reserves from where the log ends.
    let (mut disk, _, shard) = reopen(&dir, 0);
    assert_eq!(lens(&shard), written);
    assert_eq!(
        disk.take_ops(),
        [
            "reopen wal-0000000000000001.log at 16384",
            "fallocate 20480",
            "sync",
            "syncdir"
        ]
    );
}

#[test]
fn a_segment_the_shard_begins_is_a_new_file() {
    let dir = TestDir::new("roll");
    let (mut disk, mut synth) = new_log(&dir);
    disk.put(&mut synth, 100, false);
    disk.put(&mut synth, 100, false);
    disk.run();
    let end = synth.offset;
    disk.take_ops();

    let first_index = disk.roll(&mut synth);
    assert_eq!(first_index, 3);
    assert_eq!(disk.firsts(), [1, 3]);
    let begun = synth.offset;
    // The disk has nothing else to do, so the segment begins at once;
    // what follows is appended to the new file.
    disk.put(&mut synth, 70, false);
    disk.run();
    let name = segment_name(first_index);
    assert_eq!(
        disk.take_ops(),
        [
            // The file before was written to without a sync.
            "syncdata",
            format!("create {name}").as_str(),
            "fallocate 4096",
            format!("write {begun}").as_str(),
            "sync",
            "syncdir",
            "write 111"
        ]
    );
    assert_eq!(
        (disk.wal.written(), disk.wal.synced()),
        ((1, synth.offset), (1, begun))
    );
    disk.put(&mut synth, 80, true);
    disk.run();
    assert_eq!(disk.wal.synced(), (1, synth.offset));

    // The file before is as it was, and the new one begins with its
    // header.
    let old = disk.read(1);
    assert_eq!(old.len() as u64, SMALL);
    assert!(old[end as usize..].iter().all(|&byte| byte == 0));
    let new = disk.read(first_index);
    assert_eq!(new.len() as u64, SMALL);
    let (header, _) = SegmentHeader::decode(&new).unwrap();
    assert_eq!((header.sequence, header.first_index), (1, first_index));
    let len = synth.offset as usize;
    assert!(new[..len].iter().any(|&byte| byte != 0));
    assert!(new[len..].iter().all(|&byte| byte == 0));
    drop(disk);

    // Both are read back, and the log goes on in the second.
    let (mut disk, mut synth, shard) = reopen(&dir, 2);
    assert_eq!(lens(&shard), [70, 80]);
    assert_eq!(disk.firsts(), [1, first_index]);
    assert_eq!(
        disk.take_ops(),
        [
            format!("reopen {name} at {len}").as_str(),
            "fallocate 4096",
            "sync",
            "syncdir"
        ]
    );
    let len = len as u64;
    assert_eq!(
        (disk.wal.written(), disk.wal.synced()),
        ((1, len), (1, len))
    );
    disk.put(&mut synth, 90, true);
    disk.run();
    // The record is where the last one ended: it begins with the length
    // of its payload.
    let payload = 12 + 13 + 90u32;
    let at = len as usize;
    assert_eq!(disk.read(first_index)[at..at + 4], payload.to_le_bytes());
    assert_eq!(disk.read(1), old);
    drop(disk);
    let (_, _, shard) = reopen(&dir, 2);
    assert_eq!(lens(&shard), [70, 80, 90]);
}

/// A log of three segments with two entries of 100 bytes each. The second
/// segment begins behind a snapshot up to entry 2, the third behind one up
/// to entry 4.
fn three_segments(dir: &TestDir) -> (Disk, Synth) {
    let (mut disk, mut synth) = new_log(dir);
    for segment in 0..3 {
        if segment > 0 {
            disk.roll(&mut synth);
        }
        disk.put(&mut synth, 100, true);
        disk.put(&mut synth, 100, true);
        disk.run();
    }
    assert_eq!(disk.firsts(), [1, 3, 5]);
    disk.take_ops();
    (disk, synth)
}

#[test]
fn the_segments_the_shard_names_are_removed() {
    let dir = TestDir::new("remove");
    let (mut disk, mut synth) = three_segments(&dir);
    assert_eq!(disk.wal.remove(&[]), 0);
    assert_eq!(disk.wal.remove(&[7]), 0);
    assert!(disk.wal.idle());
    assert_eq!(disk.wal.remove(&[0]), 1);
    assert_eq!(disk.firsts(), [3, 5]);
    disk.run();
    assert_eq!(
        disk.take_ops(),
        ["remove wal-0000000000000001.log", "syncdir"]
    );
    assert_eq!(
        names(&disk.dir),
        BTreeSet::from([segment_name(3), segment_name(5)])
    );
    // The segment written to stays, whoever names it.
    assert_eq!(disk.wal.remove(&[0, 1, 2]), 1);
    assert_eq!(disk.wal.remove(&[0, 1, 2]), 0);
    assert_eq!(disk.firsts(), [5]);
    disk.run();
    assert_eq!(
        disk.take_ops(),
        ["remove wal-0000000000000003.log", "syncdir"]
    );
    assert_eq!(names(&disk.dir), BTreeSet::from([segment_name(5)]));

    // The log goes on, and what is left reads back.
    disk.put(&mut synth, 30, true);
    disk.run();
    drop(disk);
    let (disk, _, shard) = reopen(&dir, 4);
    assert_eq!(lens(&shard), [100, 100, 30]);
    assert_eq!(disk.wal.segments()[0].number, 2);
}

#[test]
fn a_segment_is_not_removed_before_the_one_behind_it_is_in_the_directory() {
    let dir = TestDir::new("remove-order");
    let (mut disk, mut synth) = three_segments(&dir);
    // A write is in the kernel when an iteration begins a segment and
    // names everything before it.
    disk.put(&mut synth, 100, true);
    assert!(disk.submit());
    let mut out = Output::<u32>::new();
    let (first_index, bytes) = synth.begin();
    let begun = bytes.len();
    out.wal = bytes;
    out.wal_segment = synth.segment;
    out.wal_offset = 0;
    out.sync = true;
    out.remove_segments = vec![0, 1, 2];
    disk.wal.output(&out, true).unwrap();
    assert_eq!(disk.firsts(), [first_index]);
    disk.run();
    let ops = disk.take_ops();
    let name = segment_name(first_index);
    assert_eq!(
        ops[2..],
        [
            format!("create {name}").as_str(),
            "fallocate 4096",
            format!("write {begun}").as_str(),
            "sync",
            "syncdir",
            "remove wal-0000000000000001.log",
            "remove wal-0000000000000003.log",
            "remove wal-0000000000000005.log",
            "syncdir"
        ]
    );
    assert_eq!(names(&disk.dir), BTreeSet::from([name]));
    assert_eq!(disk.wal.synced(), (3, begun as u64));
}

/// Runs the disk and expects the log to fail with `errno`.
fn expect_failure(disk: &mut Disk, errno: i32) {
    disk.run();
    assert_eq!(
        disk.wal.failed().and_then(io::Error::raw_os_error),
        Some(errno)
    );
    assert!(disk.wal.idle());
    assert!(disk.wal.next_entry().is_none());
}

#[test]
fn a_write_error_ends_the_log() {
    let dir = TestDir::new("write-error");
    let (mut disk, mut synth) = new_log(&dir);
    disk.put(&mut synth, 100, true);
    disk.run();
    let safe = (0, synth.offset);
    disk.take_ops();

    disk.fail = Some(("write", libc::EIO));
    disk.put(&mut synth, 100, true);
    assert!(disk.submit());
    // More arrives before the error is known.
    disk.put(&mut synth, 100, true);
    disk.roll(&mut synth);
    expect_failure(&mut disk, libc::EIO);
    // The sync was not asked for, and nothing behind the error was
    // started.
    assert_eq!(disk.take_ops(), ["write 141"]);
    assert_eq!((disk.wal.written(), disk.wal.synced()), (safe, safe));
    // Nothing more is taken.
    let bytes = synth.entry(10);
    assert_eq!(disk.wal.append(1, 0, &bytes, true), Err(Closed));
    assert_eq!(disk.wal.append(2, 0, &bytes, true), Err(Closed));
    assert_eq!(disk.wal.output(&Output::<u32>::new(), true), Err(Closed));
    assert_eq!(disk.wal.remove(&[0]), 0);
    assert!(disk.wal.next_entry().is_none());
    assert_eq!(names(&disk.dir).len(), 1);
}

#[test]
fn a_sync_error_ends_the_log() {
    let dir = TestDir::new("sync-error");
    let (mut disk, mut synth) = new_log(&dir);
    disk.put(&mut synth, 100, true);
    disk.run();
    let safe = (0, synth.offset);
    disk.take_ops();

    disk.fail = Some(("syncdata", libc::EIO));
    disk.put(&mut synth, 100, true);
    let written = (0, synth.offset);
    assert!(disk.submit());
    disk.put(&mut synth, 100, true);
    expect_failure(&mut disk, libc::EIO);
    assert_eq!(disk.take_ops(), ["write 141", "syncdata"]);
    // The bytes are written and not synced, and stay so.
    assert_eq!((disk.wal.written(), disk.wal.synced()), (written, safe));
    assert_eq!(disk.wal.append(0, 0, &[1], true), Err(Closed));

    // The same for the sync of a new segment, of the directory, and of
    // the first segment of all.
    for (failing, ops) in [("sync", 4), ("syncdir", 5)] {
        let dir = TestDir::new("sync-error-roll");
        let (mut disk, mut synth) = new_log(&dir);
        disk.put(&mut synth, 100, true);
        disk.run();
        let safe = (0, synth.offset);
        disk.take_ops();
        disk.fail = Some((failing, libc::ENOSPC));
        disk.roll(&mut synth);
        expect_failure(&mut disk, libc::ENOSPC);
        assert_eq!(disk.take_ops().len(), ops);
        assert_eq!(
            (disk.wal.written(), disk.wal.synced()),
            ((1, synth.offset), safe)
        );

        let dir = TestDir::new("sync-error-start");
        let (mut disk, _, _, start) = try_open(&dir, 0).unwrap();
        disk.fail = Some((failing, libc::ENOSPC));
        disk.wal.start(&start).unwrap();
        expect_failure(&mut disk, libc::ENOSPC);
        assert_eq!((disk.wal.written(), disk.wal.synced()), ((0, 0), (0, 0)));
    }
}

#[test]
fn a_request_that_cannot_be_submitted_ends_the_log() {
    let dir = TestDir::new("not-submitted");
    let (mut disk, mut synth) = new_log(&dir);
    let safe = (0, synth.offset);
    disk.put(&mut synth, 100, true);
    assert!(disk.wal.next_entry().is_some());
    // The ring took no more requests.
    disk.wal
        .not_submitted(io::Error::from_raw_os_error(libc::EBUSY));
    expect_failure(&mut disk, libc::EBUSY);
    assert_eq!((disk.wal.written(), disk.wal.synced()), (safe, safe));
    assert_eq!(disk.wal.append(0, 0, &[1], false), Err(Closed));
}

#[test]
fn interrupted_writes_and_syncs_are_made_again() {
    let dir = TestDir::new("interrupted");
    let (mut disk, mut synth) = new_log(&dir);
    for (failing, errno) in [
        ("write", libc::EINTR),
        ("write", libc::EAGAIN),
        ("syncdata", libc::EINTR),
        ("syncdata", libc::EAGAIN),
    ] {
        let before = (0, synth.offset);
        disk.fail = Some((failing, errno));
        disk.put(&mut synth, 100, true);
        assert!(disk.submit());
        disk.reap();
        if failing == "write" {
            assert_eq!(disk.wal.written(), before);
        }
        assert_eq!(disk.wal.synced(), before);
        disk.run();
        assert!(disk.wal.failed().is_none());
        assert_eq!(disk.take_ops().len(), 3, "{failing}");
        let end = (0, synth.offset);
        assert_eq!((disk.wal.written(), disk.wal.synced()), (end, end));
    }
    drop(disk);
    let (_, _, shard) = reopen(&dir, 0);
    assert_eq!(lens(&shard), [100; 4]);
}

/// A signal to the process can end any request, also those around a new
/// segment: the log goes on, and its files are as if nothing had happened.
#[test]
fn what_is_interrupted_around_a_new_segment_is_made_again() {
    for failing in ["create", "fallocate", "write", "syncdata", "syncdir"] {
        let dir = TestDir::new("interrupted-segment");
        let (mut disk, mut synth) = new_log(&dir);
        disk.put(&mut synth, 100, true);
        disk.run();
        disk.take_ops();

        disk.fail = Some((failing, libc::EINTR));
        disk.roll(&mut synth);
        disk.put(&mut synth, 50, true);
        disk.run();
        assert_eq!(disk.wal.remove(&[0]), 1);
        disk.run();
        assert!(disk.fail.is_none(), "{failing} was not asked for");
        assert!(disk.wal.failed().is_none(), "{failing}");
        let ops = disk.take_ops();
        let twice = ops.windows(2).filter(|pair| pair[0] == pair[1]).count();
        assert_eq!(twice, 1, "{failing}: {ops:?}");
        let end = (1, synth.offset);
        assert_eq!((disk.wal.written(), disk.wal.synced()), (end, end));
        assert_eq!(names(&disk.dir).len(), 1, "{failing}");
    }
}

#[test]
fn a_short_write_is_continued_where_it_stopped() {
    let dir = TestDir::new("short");
    let (mut disk, mut synth) = new_log(&dir);
    let before = (0, synth.offset);
    disk.short = Some(40);
    disk.put(&mut synth, 100, true);
    assert!(disk.submit());
    disk.reap();
    // Part of the record is in the file: that is not written.
    assert_eq!((disk.wal.written(), disk.wal.synced()), (before, before));
    disk.short = Some(1);
    disk.run();
    assert_eq!(
        disk.take_ops(),
        ["write 141", "write 141", "write 141", "syncdata"]
    );
    let end = (0, synth.offset);
    assert_eq!((disk.wal.written(), disk.wal.synced()), (end, end));
    disk.put(&mut synth, 50, true);
    disk.run();
    drop(disk);
    let (_, _, shard) = reopen(&dir, 0);
    assert_eq!(lens(&shard), [100, 50]);
}

/// A log of one segment with three entries, as the bytes of its file and
/// the offsets at which the records of the entries begin and the last one
/// ends.
fn one_segment(dir: &TestDir) -> (Vec<u8>, [usize; 4]) {
    let (mut disk, mut synth) = new_log(dir);
    let mut marks = [0; 4];
    for (at, len) in [40, 50, 60].into_iter().enumerate() {
        marks[at] = synth.offset as usize;
        disk.put(&mut synth, len, true);
    }
    marks[3] = synth.offset as usize;
    disk.run();
    (disk.read(1), marks)
}

/// The log that was started goes on: with a short record, and then with a
/// new segment, and reads back each time. `held` is what it holds.
fn goes_on(dir: &TestDir, mut disk: Disk, mut synth: Synth, mut held: Vec<usize>, what: &str) {
    disk.put(&mut synth, 7, true);
    held.push(7);
    disk.run();
    drop(disk);
    let (mut disk, mut synth, shard) = reopen(dir, 0);
    assert_eq!(lens(&shard), held, "{what}");
    let first_index = disk.roll(&mut synth);
    disk.put(&mut synth, 8, true);
    disk.run();
    drop(disk);
    let (_, _, shard) = reopen(dir, first_index - 1);
    assert_eq!(lens(&shard), [8], "{what}");
    fs::remove_file(dir.path.join("shard-0").join(segment_name(first_index))).unwrap();
}

#[test]
fn a_record_cut_at_any_byte_is_cut_off_before_the_log_goes_on() {
    let dir = TestDir::new("torn");
    let (whole, marks) = one_segment(&dir);
    let path = dir.path.join("shard-0").join(segment_name(1));
    let [_, _, last, end] = marks;
    for cut in last..end {
        // The write of the last record got as far as `cut`. What lies
        // behind is unwritten space, or the file ends there, or it is
        // what the blocks held before.
        let mut torn = whole.clone();
        match cut % 3 {
            0 => torn[cut..end].fill(0),
            1 => torn.truncate(cut),
            _ => torn[cut..].fill(0xA5),
        }
        fs::write(&path, &torn).unwrap();

        let what = format!("cut at {cut}");
        let (mut disk, recovered, shard, start) = try_open(&dir, 0).unwrap();
        assert_eq!(lens(&shard), [40, 50], "{what}");
        let len = last as u64;
        assert_eq!((start.segment, start.len, start.end), (0, len, len));
        assert!(start.write.is_empty() && start.remove.is_empty());
        let synth = Synth::after(Some(&recovered.files[0]), &start, 2);
        disk.wal.start(&start).unwrap();
        disk.run();
        assert_eq!(disk.wal.synced(), (0, len));
        // Nothing is left of the record, and the space is reserved again.
        let bytes = disk.read(1);
        assert_eq!(bytes.len() as u64, SMALL, "{what}");
        assert_eq!(bytes[..last], whole[..last]);
        assert!(bytes[last..].iter().all(|&byte| byte == 0), "{what}");

        goes_on(&dir, disk, synth, vec![40, 50], &what);
    }
}

#[test]
fn what_lies_behind_the_last_record_is_never_read_as_records() {
    let dir = TestDir::new("stale");
    let (whole, marks) = one_segment(&dir);
    let path = dir.path.join("shard-0").join(segment_name(1));
    let [_, second, last, end] = marks;

    // Garbage far behind the records, with unwritten space in between.
    let mut file = whole.clone();
    file[end + 500..end + 600].fill(0x3C);
    // The records of an earlier use of the same blocks: whole records
    // with valid checksums, of another segment of the same shard.
    let stale = TestDir::new("stale-other");
    let (mut other, mut synth) = new_log(&stale);
    other.put(&mut synth, 50, true);
    let first_index = other.roll(&mut synth);
    let begun = synth.offset as usize;
    for _ in 0..3 {
        other.put(&mut synth, 50, true);
    }
    other.run();
    let records = other.read(first_index);
    let mut reused = whole.clone();
    reused.truncate(last);
    reused.extend_from_slice(&records[begun..]);
    // And the tail of this very segment, moved: a record that is valid
    // behind the second is not valid behind the first.
    let mut moved = whole.clone();
    moved.copy_within(last..end, second);
    moved[second + end - last..].fill(0);

    for (what, file, valid, held) in [
        ("garbage", file, end, vec![40, 50, 60]),
        ("reused", reused, last, vec![40, 50]),
        ("moved", moved, second, vec![40]),
    ] {
        fs::write(&path, &file).unwrap();
        let (mut disk, recovered, shard, start) = try_open(&dir, 0).unwrap();
        assert_eq!(lens(&shard), held, "{what}");
        assert_eq!(start.len, valid as u64, "{what}");
        let synth = Synth::after(Some(&recovered.files[0]), &start, held.len() as u64);
        disk.wal.start(&start).unwrap();
        disk.run();
        let bytes = disk.read(1);
        assert_eq!(bytes[..valid], whole[..valid], "{what}");
        assert!(bytes[valid..].iter().all(|&byte| byte == 0), "{what}");
        // A short record, and then a new segment: what was behind the
        // tail must not turn up behind the record.
        goes_on(&dir, disk, synth, held, what);
    }
}

#[test]
fn a_snapshot_the_log_does_not_lead_up_to_is_marked_before_the_log_goes_on() {
    let dir = TestDir::new("mark");
    let (whole, marks) = one_segment(&dir);
    let end = marks[3];
    // The store was loaded from a snapshot up to entry 10; the log ends
    // with entry 3.
    let (mut disk, _, shard, start) = try_open(&dir, 10).unwrap();
    assert_eq!((start.segment, start.len), (0, end as u64));
    assert!(!start.write.is_empty());
    assert_eq!(start.end, start.len + start.write.len() as u64);
    assert_eq!(shard.group().log().last_index(), 10);
    disk.wal.start(&start).unwrap();
    disk.run();
    assert_eq!(
        disk.take_ops(),
        [
            format!("reopen wal-0000000000000001.log at {end}").as_str(),
            "fallocate 4096",
            format!("write {}", start.write.len()).as_str(),
            "sync",
            "syncdir"
        ]
    );
    assert_eq!(disk.wal.synced(), (0, start.end));
    let bytes = disk.read(1);
    let marked = start.end as usize;
    assert_eq!(bytes[..end], whole[..end]);
    assert_eq!(bytes[end..marked], start.write[..]);
    assert!(bytes[marked..].iter().all(|&byte| byte == 0));
    drop(disk);

    // The log goes on behind the snapshot.
    let (mut disk, mut synth, shard) = reopen(&dir, 10);
    assert!(lens(&shard).is_empty());
    assert_eq!(synth.next_index, 11);
    disk.put(&mut synth, 20, true);
    disk.run();
    drop(disk);
    let (_, _, shard) = reopen(&dir, 10);
    assert_eq!(lens(&shard), [20]);
}

#[test]
fn files_the_log_does_not_consist_of_are_removed_at_the_start() {
    let dir = TestDir::new("blank");
    let (disk, _) = three_segments(&dir);
    let shard_dir = disk.dir.clone();
    drop(disk);
    // A crash after the file of a fourth segment was created and before
    // it was synced: reserved and unwritten, or empty, or with something
    // in it that is not a header.
    for blank in [
        vec![0; SMALL as usize],
        Vec::new(),
        vec![0; 10],
        vec![0x5A; 300],
    ] {
        fs::write(shard_dir.join(segment_name(7)), blank).unwrap();
        let (mut disk, _, shard, start) = try_open(&dir, 4).unwrap();
        assert_eq!(disk.firsts(), [1, 3, 5, 7]);
        assert_eq!((start.segment, start.remove.as_slice()), (2, &[3][..]));
        assert_eq!(lens(&shard), [100, 100]);
        disk.wal.start(&start).unwrap();
        assert_eq!(disk.firsts(), [1, 3, 5]);
        disk.run();
        let ops = disk.take_ops();
        assert_eq!(ops[0], "remove wal-0000000000000007.log");
        // Before a name is used again.
        assert_eq!(ops[1], "syncdir");
        assert!(ops[2].starts_with("reopen wal-0000000000000005.log at "));
        assert_eq!(ops.last().unwrap(), "syncdir");
        assert!(!shard_dir.join(segment_name(7)).exists());
        assert!(disk.durable.listed.len() == 3);
    }

    // Segments from before a snapshot, of which a crash left the later
    // ones: the first is gone, the second is still there.
    fs::remove_file(shard_dir.join(segment_name(1))).unwrap();
    let (mut disk, mut synth, shard) = reopen(&dir, 4);
    assert_eq!(lens(&shard), [100, 100]);
    assert_eq!(disk.firsts(), [3, 5]);
    fs::remove_file(shard_dir.join(segment_name(3))).unwrap();
    // Other files are left alone.
    fs::write(shard_dir.join("wal-7.log"), b"x").unwrap();
    fs::write(shard_dir.join("snap-0000000000000007-1.scdb"), b"x").unwrap();
    disk.put(&mut synth, 9, true);
    disk.run();
    drop(disk);
    let (disk, _, shard) = reopen(&dir, 4);
    assert_eq!(lens(&shard), [100, 100, 9]);
    assert_eq!(disk.firsts(), [5]);
    assert_eq!(names(&shard_dir).len(), 3);
    drop(disk);

    // A missing segment in the middle: the ones before it are what a
    // removal left.
    let dir = TestDir::new("blank-gap");
    let (disk, _) = three_segments(&dir);
    let shard_dir = disk.dir.clone();
    drop(disk);
    fs::remove_file(shard_dir.join(segment_name(3))).unwrap();
    let (mut disk, _, shard, start) = try_open(&dir, 4).unwrap();
    assert_eq!((start.segment, start.remove.as_slice()), (2, &[0][..]));
    assert_eq!(lens(&shard), [100, 100]);
    disk.wal.start(&start).unwrap();
    disk.run();
    assert_eq!(disk.take_ops()[0], "remove wal-0000000000000001.log");
    assert_eq!(names(&shard_dir), BTreeSet::from([segment_name(5)]));
    drop(disk);

    // The only file of a log, with no header: the shard starts as new.
    let dir = TestDir::new("blank-only");
    fs::create_dir_all(dir.path.join("shard-0")).unwrap();
    fs::write(dir.path.join("shard-0").join(segment_name(1)), [0; 64]).unwrap();
    let (disk, recovered) = Disk::open(&dir.path, identity(), SMALL).unwrap();
    assert!(recovered.segments().is_empty() && disk.wal.segments().is_empty());
    assert!(names(&disk.dir).is_empty());
    drop(disk);
    // Something in the place of the header and nothing behind it: that
    // is for the shard to say. A record is written only behind a header
    // that was synced, so the shard never wrote one, and it begins the
    // file anew.
    let only = dir.path.join("shard-0").join(segment_name(1));
    fs::write(&only, [0x5A; 64]).unwrap();
    let (mut disk, _, _, start) = try_open(&dir, 0).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!((start.segment, start.len, start.write.len()), (0, 0, 64));
    disk.wal.start(&start).unwrap();
    disk.run();
    drop(disk);
    let (disk, _, shard) = reopen(&dir, 0);
    assert!(lens(&shard).is_empty());
    assert_eq!(disk.firsts(), [1]);
    drop(disk);
    // Anything behind the place of the header: the file is not one that
    // was only begun, and it is not dropped.
    fs::write(&only, [0x5A; 65]).unwrap();
    match try_open(&dir, 0) {
        Err(WalError::Damaged {
            path,
            offset,
            problem,
        }) => {
            assert_eq!((path, offset), (only.clone(), 0));
            let header = ReplayError::Header(HeaderError::BadMagic);
            assert_eq!(problem, Problem::Replay(header));
        }
        other => panic!("{:?}", other.err()),
    }
    assert!(only.exists());
}

/// Damage before a sync mark of the shard, in the only file of a log:
/// the shard refuses the log, and [`WalFile::locate`] names the file and
/// the place. Behind the last sync mark the same damage is what a crash
/// leaves of a write, and is cut off.
#[test]
fn damage_before_a_sync_mark_is_refused_with_the_file_and_the_offset() {
    let dir = TestDir::new("damage-synced");
    let shard_dir = dir.path.join("shard-0");
    fs::create_dir_all(&shard_dir).unwrap();
    let state = |commit| HardState {
        term: 1,
        vote: 1,
        commit,
    };
    let mut file = Vec::new();
    let header = SegmentHeader {
        identity: identity(),
        sequence: 0,
        first_index: 1,
    };
    let seed = header.encode(&mut file);
    let mut writer = RecordWriter::new(seed);
    writer.hard_state(&mut file, state(0));
    let record = file.len();
    let data = Synth::data(1, 20);
    let entry = EntryRef {
        term: 1,
        kind: 0,
        data: &data,
    };
    writer.entries(&mut file, 1, [entry]);
    // What the shard writes first when it appends behind bytes that are
    // synced.
    let mark = file.len();
    writer.sync_mark(&mut file, seed, mark as u64);
    let behind = file.len();
    writer.hard_state(&mut file, state(1));
    let only = shard_dir.join(segment_name(1));
    let write = |bytes: &[u8]| fs::write(&only, bytes).unwrap();
    let flipped = |at: usize| {
        let mut damaged = file.clone();
        damaged[at] ^= 1;
        damaged
    };
    let refused = || match try_open(&dir, 0) {
        Err(WalError::Damaged {
            path,
            offset,
            problem,
        }) => {
            assert_eq!(path, only);
            (offset, problem)
        }
        other => panic!("{:?}", other.err()),
    };

    write(&file);
    let (_, _, shard, start) = try_open(&dir, 0).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!((start.len, lens(&shard)), (file.len() as u64, vec![20]));

    write(&flipped(record + 30));
    assert_eq!(
        refused(),
        (record as u64, Problem::Record(Invalid::Checksum))
    );
    write(&flipped(20));
    let header = ReplayError::Header(HeaderError::BadChecksum);
    assert_eq!(refused(), (0, Problem::Replay(header)));

    write(&flipped(file.len() - 1));
    let (_, _, shard, start) = try_open(&dir, 0).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!((start.len, lens(&shard)), (behind as u64, vec![20]));
    write(&flipped(mark + 3));
    let (_, _, shard, start) = try_open(&dir, 0).unwrap_or_else(|error| panic!("{error}"));
    assert_eq!((start.len, lens(&shard)), (mark as u64, vec![20]));
}

#[test]
fn damage_anywhere_but_at_the_end_of_the_log_is_refused() {
    let dir = TestDir::new("damage");
    let (disk, _) = three_segments(&dir);
    let shard_dir = disk.dir.clone();
    let files: Vec<Vec<u8>> = [1, 3, 5].iter().map(|first| disk.read(*first)).collect();
    drop(disk);
    let restore = || {
        for name in names(&shard_dir) {
            fs::remove_file(shard_dir.join(name)).unwrap();
        }
        for (first, file) in [1, 3, 5].iter().zip(&files) {
            fs::write(shard_dir.join(segment_name(*first)), file).unwrap();
        }
    };
    let open = || match try_open(&dir, 4) {
        Ok(_) => panic!("opened"),
        Err(WalError::Damaged {
            path,
            offset,
            problem,
        }) => {
            let name = path.file_name().unwrap().to_str().unwrap().to_owned();
            assert_eq!(path, shard_dir.join(&name));
            (name, offset, problem)
        }
        Err(other) => panic!("{other}"),
    };
    // Where the record of the second entry of a segment begins: behind
    // the header, the hard state and one record in the first segment, and
    // behind the header, the mark of the snapshot, the hard state and one
    // record in the others.
    let record = (RECORD + 100) as usize;
    let second_first = (HEADER + HARD_STATE) as usize + record;
    let (_, mut scanner) = Scanner::new(&files[1]).unwrap();
    scanner.next_record().unwrap();
    scanner.next_record().unwrap();
    let second = scanner.valid_len() + record;

    // A flipped bit in a record of the first segment.
    restore();
    let mut bytes = files[0].clone();
    bytes[second_first + 30] ^= 1;
    fs::write(shard_dir.join(segment_name(1)), bytes).unwrap();
    let (name, offset, problem) = open();
    assert_eq!(
        (name.as_str(), offset),
        ("wal-0000000000000001.log", second_first as u64)
    );
    assert_eq!(problem, Problem::Record(Invalid::Checksum));
    let message = try_open(&dir, 4).err().unwrap().to_string();
    assert!(
        message.contains("shard-0/wal-0000000000000001.log at offset 245: the checksum"),
        "{message}"
    );

    // The same in the last segment is the end of the log.
    restore();
    let mut bytes = files[2].clone();
    bytes[second + 30] ^= 1;
    fs::write(shard_dir.join(segment_name(5)), bytes).unwrap();
    let (_, _, shard, start) = try_open(&dir, 4).unwrap();
    assert_eq!(lens(&shard), [100]);
    assert_eq!((start.segment, start.len), (2, second as u64));

    // A middle segment that was cut short.
    restore();
    fs::write(shard_dir.join(segment_name(3)), &files[1][..second + 5]).unwrap();
    let (name, offset, problem) = open();
    assert_eq!(
        (name.as_str(), offset),
        ("wal-0000000000000003.log", second as u64)
    );
    assert_eq!(problem, Problem::Record(Invalid::HeaderCut));

    // A header that does not read, or none, in a segment that is not the
    // last.
    for (at, first) in [(0, 1), (1, 3)] {
        restore();
        let mut bytes = files[at].clone();
        bytes[20] ^= 1;
        fs::write(shard_dir.join(segment_name(first)), bytes).unwrap();
        let (name, offset, problem) = open();
        assert_eq!((name, offset), (segment_name(first), 0));
        let header = ReplayError::Header(HeaderError::BadChecksum);
        assert_eq!(problem, Problem::Replay(header));
    }
    restore();
    fs::write(shard_dir.join(segment_name(3)), [0; 4096]).unwrap();
    let (name, _, problem) = open();
    assert_eq!(name, segment_name(3));
    let header = ReplayError::Header(HeaderError::BadMagic);
    assert_eq!(problem, Problem::Replay(header));

    // A file under the name of another segment.
    restore();
    fs::rename(
        shard_dir.join(segment_name(5)),
        shard_dir.join(segment_name(6)),
    )
    .unwrap();
    let (name, _, problem) = open();
    assert_eq!(name, segment_name(6));
    assert_eq!(problem, Problem::Name { header: 5 });

    // The log of another shard.
    restore();
    let node = NodeConfig::new(1, &[1], 2);
    let other = ShardConfig {
        cluster: 9,
        ..ShardConfig::new(node, 1)
    };
    fs::rename(&shard_dir, dir.path.join("shard-1")).unwrap();
    let (disk, recovered) = Disk::open(&dir.path, other.identity(), SMALL).unwrap();
    let base = meta(4);
    let refused = Shard::<u32>::open(other, base.as_ref(), &recovered.segments(), &silent())
        .err()
        .unwrap();
    match disk.wal.locate(&recovered, &refused) {
        Some(WalError::Damaged { path, problem, .. }) => {
            assert_eq!(path, dir.path.join("shard-1").join(segment_name(1)));
            assert!(matches!(
                problem,
                Problem::Replay(ReplayError::Identity { .. })
            ));
        }
        other => panic!("{other:?}"),
    }
    drop(disk);
    fs::rename(dir.path.join("shard-1"), &shard_dir).unwrap();

    // Untouched, it opens.
    let (_, _, shard, _) = try_open(&dir, 4).unwrap();
    assert_eq!(lens(&shard), [100, 100]);
}

#[test]
fn a_record_that_makes_no_sense_is_refused_where_it_is() {
    let dir = TestDir::new("malformed");
    let (mut disk, mut synth) = new_log(&dir);
    disk.put(&mut synth, 100, true);
    // Entry 2 is followed by entry 6.
    disk.put(&mut synth, 100, true);
    let at = synth.offset;
    synth.next_index += 3;
    disk.put(&mut synth, 100, true);
    disk.roll(&mut synth);
    disk.put(&mut synth, 100, true);
    disk.run();
    drop(disk);
    match try_open(&dir, 6) {
        Err(WalError::Damaged {
            path,
            offset,
            problem,
        }) => {
            assert_eq!(path, dir.path.join("shard-0").join(segment_name(1)));
            assert_eq!(offset, at);
            let gap = Malformed::Gap {
                expected: 3,
                found: 6,
            };
            let malformed = ReplayError::Malformed {
                offset: at as usize,
                problem: gap,
            };
            assert_eq!(problem, Problem::Replay(malformed));
        }
        other => panic!("{:?}", other.err()),
    }
}

// ---------------------------------------------------------------------
// Under real shards.
// ---------------------------------------------------------------------

/// The step of the reservation under the shards below: a segment goes
/// past it now and then.
const TINY: u64 = 512;

/// The requests of the entries a shard holds behind its snapshot, in
/// order.
fn log_requests(shard: &Shard<u32>) -> Vec<Vec<u8>> {
    let log = shard.group().log();
    let mut requests = Vec::new();
    for index in log.first_index()..=log.last_index() {
        let entry = log.entry(index).unwrap();
        if entry.data.is_empty() {
            continue;
        }
        let parsed = Entry::parse(&entry.data).unwrap();
        requests.extend(parsed.ops().map(|op| op.bytes.to_vec()));
    }
    requests
}

/// A snapshot of a store: what it stands for, and what it holds.
type Snapshot = (SnapshotMeta, Vec<Vec<u8>>);

/// The requests that a snapshot and the log files behind it hold, as a
/// shard reads them at a start.
fn held(config: ShardConfig, snapshot: &Option<Snapshot>, files: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let node = config.node.id;
    let base = snapshot.as_ref().map(|(meta, _)| meta);
    let files: Vec<&[u8]> = files.iter().map(Vec::as_slice).collect();
    let (shard, _) = Shard::<u32>::open(config, base, &files, &silent())
        .unwrap_or_else(|error| panic!("node {node}: {error}"));
    let mut held = snapshot
        .as_ref()
        .map_or(Vec::new(), |(_, executed)| executed.clone());
    held.extend(log_requests(&shard));
    held
}

/// What drives a shard: this is what the script below runs against.
trait Host {
    fn shard(&mut self) -> &mut Shard<u32>;
    /// One iteration of the shard, and of its disk. `None`: the process
    /// has stopped. Otherwise, whether anything happened.
    fn turn(&mut self) -> Option<bool>;
    fn tick(&mut self);
    /// The owner takes a snapshot of the store of its own accord.
    fn snapshot(&mut self);
}

/// The store of a shard, as far as these tests need one: the requests
/// executed, and those among them whose client was answered.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Store {
    executed: Vec<Vec<u8>>,
    answered: Vec<Vec<u8>>,
    /// The index of the last entry applied in full.
    applied: u64,
    /// The operations that were handed back, by ticket.
    refused: Vec<(u32, Refusal)>,
    /// The snapshots the shard asked for, taken at their step.
    taken: Vec<Snapshot>,
}

impl Store {
    fn apply(&mut self, out: &Output<u32>) {
        for step in &out.steps {
            match step {
                Do::Write {
                    entry,
                    bytes,
                    ticket,
                    ..
                } => {
                    let request = out.bytes(*entry, bytes).to_vec();
                    if ticket.is_some() {
                        self.answered.push(request.clone());
                    }
                    self.executed.push(request);
                }
                Do::Read(_) => {}
                Do::Applied { entry } => {
                    let index = out.entries[*entry].index;
                    assert_eq!(index, self.applied + 1, "entries in order");
                    self.applied = index;
                }
                Do::Snapshot(meta) => {
                    assert_eq!(meta.mark.index, self.applied);
                    self.taken.push((meta.clone(), self.executed.clone()));
                }
            }
        }
        self.refused.extend(out.rejected.iter().copied());
    }
}

/// One member of a shard's group with its log files.
struct Node {
    id: u64,
    disk: Disk,
    shard: Shard<u32>,
    links: Links,
    view: NodeView,
    out: Output<u32>,
    store: Store,
    /// What the shard was told of the disk: written, and synced.
    reported: ((u64, u64), (u64, u64)),
    /// The requests in the log that was read back, behind the snapshot.
    read_back: Vec<Vec<u8>>,
    /// The latest snapshot of the store. It is kept the moment it is
    /// taken, and no crash takes it.
    snapshot: Option<Snapshot>,
    /// Number of snapshots taken.
    snapshots: usize,
    /// The disk finishes all it has before the shard goes on.
    eager: bool,
    /// When the disk stops, the shard still has one iteration: the
    /// process stops after it has acted on the last completion.
    late: bool,
    now_ms: u64,
}

impl Node {
    fn open(
        config: ShardConfig,
        data: &Path,
        snapshot: Option<Snapshot>,
        reserve: u64,
    ) -> Result<Self, WalError> {
        let id = config.node.id;
        let (mut disk, recovered) = Disk::open(data, config.identity(), reserve)?;
        let links = Links::new(config.hello(), config.node.id);
        let base = snapshot.as_ref().map(|(meta, _)| meta);
        let (shard, start) = match Shard::open(config, base, &recovered.segments(), &silent()) {
            Ok(opened) => opened,
            Err(error) => {
                return Err(disk
                    .wal
                    .locate(&recovered, &error)
                    .unwrap_or_else(|| panic!("node {id}: {error}")));
            }
        };
        disk.wal.start(&start)?;
        let store = Store {
            executed: base_requests(&snapshot),
            applied: snapshot.as_ref().map_or(0, |(meta, _)| meta.mark.index),
            ..Store::default()
        };
        Ok(Self {
            id,
            disk,
            read_back: log_requests(&shard),
            shard,
            links,
            view: NodeView::new(1),
            out: Output::new(),
            store,
            reported: ((0, 0), (0, 0)),
            snapshot,
            snapshots: 0,
            eager: false,
            late: false,
            now_ms: 1_000,
        })
    }

    /// One iteration of the shard: it is told how far the disk has come,
    /// and what it puts out goes to the disk and the store. Returns what
    /// to send, by connection, and whether anything happened.
    fn iterate(&mut self) -> (Vec<(u64, Vec<u8>)>, bool) {
        let now = (self.disk.wal.written(), self.disk.wal.synced());
        let mut busy = now != self.reported;
        let (written, synced) = now;
        if written > self.reported.0 {
            self.shard.wal_written(written.0, written.1);
        }
        if synced > self.reported.1 {
            self.shard.wal_synced(synced.0, synced.1);
        }
        self.reported = now;
        if self.disk.wal.failed().is_some() {
            self.shard.wal_failed();
        }
        self.shard.finish(self.now_ms, &mut self.out).unwrap();
        self.links.route(&mut self.out, &self.shard);
        busy |= !self.out.is_empty();
        let taken = self.disk.wal.output(&self.out, true);
        assert_eq!(taken.is_err(), self.disk.wal.failed().is_some());
        assert!(
            self.out.loads.is_empty() && self.out.reads.is_empty(),
            "no member is so far behind that it is sent a snapshot"
        );
        self.store.apply(&self.out);
        for snapshot in std::mem::take(&mut self.store.taken) {
            self.keep(snapshot);
        }
        (std::mem::take(&mut self.out.sends), busy)
    }

    /// A snapshot is kept: the log can be cut short behind it.
    fn keep(&mut self, snapshot: Snapshot) {
        let index = snapshot.0.mark.index;
        self.snapshot = Some(snapshot);
        self.snapshots += 1;
        self.shard.snapshot_durable(index);
    }

    /// Lets the disk do one request, or all it has.
    fn disk_turn(&mut self) -> bool {
        let mut any = false;
        while self.disk.submit() {
            self.disk.reap();
            any = true;
            if !self.eager {
                break;
            }
        }
        any
    }

    /// The files of the shard as they are now.
    fn files(&self) -> Vec<Vec<u8>> {
        self.disk
            .firsts()
            .into_iter()
            .map(|first| self.disk.read(first))
            .collect()
    }

    fn count(&self, op: &str) -> usize {
        let ops = &self.disk.ops;
        ops.iter().filter(|done| done.starts_with(op)).count()
    }
}

fn base_requests(snapshot: &Option<Snapshot>) -> Vec<Vec<u8>> {
    snapshot
        .as_ref()
        .map_or(Vec::new(), |(_, executed)| executed.clone())
}

impl Host for Node {
    fn shard(&mut self) -> &mut Shard<u32> {
        &mut self.shard
    }

    fn turn(&mut self) -> Option<bool> {
        if self.disk.stopped() {
            if std::mem::take(&mut self.late) {
                self.iterate();
            }
            return None;
        }
        let (sends, busy) = self.iterate();
        assert!(sends.is_empty());
        let io = self.disk_turn();
        Some(busy || io)
    }

    fn tick(&mut self) {
        self.now_ms += 100;
        self.shard.tick(&self.view);
    }

    fn snapshot(&mut self) {
        if let Some(meta) = self.shard.begin_snapshot() {
            assert_eq!(meta.mark.index, self.store.applied);
            self.keep((meta, self.store.executed.clone()));
        }
    }
}

fn settle(host: &mut impl Host) -> Option<()> {
    while host.turn()? {}
    Some(())
}

fn until_serving(host: &mut impl Host) -> Option<()> {
    for _ in 0..500 {
        if host.shard().status() == ShardStatus::Serving {
            return Some(());
        }
        host.tick();
        settle(host)?;
    }
    panic!("the shard does not serve");
}

fn request(number: u32) -> Vec<u8> {
    let value = "v".repeat(20 + (number as usize * 7) % 60);
    format!("SET key{number} {value}").into_bytes()
}

/// Hands the next write to the shard.
fn write(host: &mut impl Host, ticket: &mut u32) {
    host.shard().write(*ticket, &request(*ticket));
    *ticket += 1;
}

/// What the clients of a shard do in these tests. Returns `None` if the
/// process stopped before the end.
fn script(host: &mut impl Host, snapshots: bool) -> Option<()> {
    let mut ticket = 0;
    settle(host)?;
    until_serving(host)?;
    // One write at a time.
    for _ in 0..6 {
        write(host, &mut ticket);
        settle(host)?;
    }
    // Several in one iteration, and more while the disk works on them.
    for _ in 0..4 {
        for _ in 0..3 {
            write(host, &mut ticket);
        }
        host.turn()?;
        for _ in 0..2 {
            write(host, &mut ticket);
        }
        host.turn()?;
        write(host, &mut ticket);
    }
    settle(host)?;
    if snapshots {
        host.snapshot();
    }
    for round in 0..8 {
        write(host, &mut ticket);
        write(host, &mut ticket);
        settle(host)?;
        if snapshots && round == 5 {
            host.snapshot();
        }
    }
    host.tick();
    settle(host)?;
    Some(())
}

/// Number of writes the script makes.
const WRITES: usize = 6 + 4 * 6 + 8 * 2;

/// Starts a node from its files and checks that they hold what its
/// clients were answered before; then that it serves again.
fn restart(dir: &TestDir, answered: &[Vec<u8>], snapshot: &Option<Snapshot>, what: &str) {
    let mut node = Node::open(settings(1, &[1]), &dir.path, snapshot.clone(), TINY)
        .unwrap_or_else(|error| panic!("{what}: {error}"));
    let mut held = base_requests(snapshot);
    held.extend(node.read_back.iter().cloned());
    assert!(
        held.starts_with(answered),
        "{what}: {} requests were answered, the snapshot and the log hold {}",
        answered.len(),
        held.len()
    );
    settle(&mut node).unwrap();
    until_serving(&mut node).unwrap();
    node.shard.write(1000, b"SET after restart");
    settle(&mut node).unwrap();
    assert!(node.store.executed.starts_with(answered), "{what}");
    assert_eq!(
        node.store.answered,
        [b"SET after restart".to_vec()],
        "{what}"
    );
}

#[test]
fn one_member_answers_only_what_its_files_hold_wherever_it_stops() {
    // The whole script, to know how many requests the disk gets.
    let dir = TestDir::new("crash-whole");
    let mut node = Node::open(settings(1, &[1]), &dir.path, None, TINY).unwrap();
    script(&mut node, true).unwrap();
    let total = node.disk.ops.len();
    let whole = node.store.clone();
    assert_eq!(whole.answered.len(), WRITES);
    assert!(whole.refused.is_empty());
    assert_eq!(
        whole.answered,
        (0..WRITES as u32).map(request).collect::<Vec<_>>()
    );
    // It went through several segments, behind snapshots that the shard
    // asked for and that the script took, removed the ones before, and
    // reserved more space for a long one.
    assert!(node.snapshots >= 4, "{} snapshots", node.snapshots);
    assert!(node.count("create") >= 4);
    assert!(node.count("remove") >= 3);
    assert!(node.count("fallocate") > node.count("create"));
    assert!(node.disk.firsts()[0] > 1);
    // Iterations that found the disk busy went out together.
    let writes = node.count("write");
    assert!(writes < WRITES, "{writes} writes");
    drop(node);

    for (stop, late) in (0..=total).flat_map(|stop| [(stop, false), (stop, true)]) {
        let dir = TestDir::new("crash");
        let mut node = Node::open(settings(1, &[1]), &dir.path, None, TINY).unwrap();
        node.disk.stop_after = stop;
        node.late = late;
        assert!(script(&mut node, true).is_none(), "stop {stop}");
        assert_eq!(node.disk.ops.len(), stop);
        let last = node.disk.ops.last().cloned().unwrap_or_default();
        let then = if late {
            ", after one more iteration"
        } else {
            ""
        };
        let what = format!("stopped after request {stop} ({last}){then}");
        let answered = node.store.answered.clone();
        assert!(whole.answered.starts_with(&answered), "{what}");
        let snapshot = node.snapshot.clone();
        let durable = node.disk.durable.clone();
        let shard_dir = node.disk.dir.clone();
        drop(node);

        // The process alone stopped: the files are as it left them.
        restart(&dir, &answered, &snapshot, &what);
        // The power went as well: back to what was synced, without
        // whatever the restart above did.
        durable.restore(&shard_dir);
        restart(&dir, &answered, &snapshot, &format!("{what}, power lost"));
    }
}

/// A shard whose log is a byte vector that is synced the moment it is
/// written, as in the shard's own tests.
struct Memory {
    shard: Shard<u32>,
    view: NodeView,
    out: Output<u32>,
    file: Vec<u8>,
    store: Store,
    now_ms: u64,
}

/// Settings with which a shard never asks for a snapshot in these tests.
fn one_segment_settings() -> ShardConfig {
    ShardConfig {
        snapshot_bytes: 1 << 30,
        ..settings(1, &[1])
    }
}

impl Memory {
    fn new() -> Self {
        let config = one_segment_settings();
        let (mut shard, start) = Shard::open(config, None, &[], &silent()).unwrap();
        shard.wal_synced(start.segment, start.end);
        Self {
            shard,
            view: NodeView::new(1),
            out: Output::new(),
            file: start.write,
            store: Store::default(),
            now_ms: 1_000,
        }
    }
}

impl Host for Memory {
    fn shard(&mut self) -> &mut Shard<u32> {
        &mut self.shard
    }

    fn turn(&mut self) -> Option<bool> {
        self.shard.finish(self.now_ms, &mut self.out).unwrap();
        assert_eq!(self.out.wal_segment, 0);
        assert_eq!(self.out.wal_offset as usize, self.file.len());
        self.file.extend_from_slice(&self.out.wal);
        if self.out.sync {
            self.shard.wal_synced(0, self.out.wal_end());
        } else if !self.out.wal.is_empty() {
            self.shard.wal_written(0, self.out.wal_end());
        }
        self.store.apply(&self.out);
        Some(!self.out.is_empty())
    }

    fn tick(&mut self) {
        self.now_ms += 100;
        self.shard.tick(&self.view);
    }

    fn snapshot(&mut self) {}
}

#[test]
fn the_files_hold_what_a_log_in_memory_holds() {
    let mut memory = Memory::new();
    script(&mut memory, false).unwrap();
    assert_eq!(memory.store.answered.len(), WRITES);

    // The same shard with a file, and a disk that is done before the next
    // iteration.
    let dir = TestDir::new("memory");
    let reserve = 1 << 20;
    let mut node = Node::open(one_segment_settings(), &dir.path, None, reserve).unwrap();
    node.eager = true;
    script(&mut node, false).unwrap();
    assert_eq!(node.store, memory.store);
    assert_eq!(node.disk.firsts(), [1]);
    let file = node.disk.read(1);
    assert_eq!(file.len() as u64, reserve);
    assert!(file[..memory.file.len()] == memory.file[..]);
    assert!(file[memory.file.len()..].iter().all(|&byte| byte == 0));
    // The last thing written was a commit index, which needs no sync.
    assert_eq!(node.disk.wal.written(), (0, memory.file.len() as u64));
    assert!(node.disk.wal.synced() < node.disk.wal.written());

    // With snapshots that cut the log into segments and a disk that takes
    // its time the bytes are laid out differently, and say the same.
    let dir = TestDir::new("memory-small");
    let config = settings(1, &[1]);
    let mut small = Node::open(config.clone(), &dir.path, None, TINY).unwrap();
    script(&mut small, false).unwrap();
    assert_eq!(small.store.executed, memory.store.executed);
    assert_eq!(small.store.answered, memory.store.answered);
    assert!(small.count("create") > 3);
    assert_eq!(
        held(config, &small.snapshot, &small.files()),
        memory.store.executed
    );
}

#[test]
fn a_shard_whose_disk_fails_answers_nothing_more() {
    for failing in ["write", "syncdata"] {
        let dir = TestDir::new("shard-error");
        let mut node = Node::open(settings(1, &[1]), &dir.path, None, TINY).unwrap();
        settle(&mut node).unwrap();
        until_serving(&mut node).unwrap();
        node.shard.write(0, &request(0));
        settle(&mut node).unwrap();
        assert_eq!(node.store.answered.len(), 1);

        node.disk.fail = Some((failing, libc::EIO));
        for ticket in 1..5 {
            node.shard.write(ticket, &request(ticket));
            node.turn().unwrap();
        }
        settle(&mut node).unwrap();
        assert!(node.disk.wal.failed().is_some(), "{failing}");
        for _ in 0..20 {
            node.tick();
            settle(&mut node).unwrap();
        }
        // Whether or not the bytes are in the file, the shard was never
        // told so. It was told that the log failed, and handed back what
        // waited.
        assert_eq!(node.store.answered, [request(0)], "{failing}");
        assert!(node.shard.stopped(), "{failing}");
        let mut refused: Vec<u32> = node
            .store
            .refused
            .iter()
            .map(|(ticket, _)| *ticket)
            .collect();
        refused.sort_unstable();
        assert_eq!(refused, [1, 2, 3, 4], "{failing}");
        node.shard.write(5, &request(5));
        settle(&mut node).unwrap();
        assert_eq!(node.store.refused.len(), 5, "{failing}");
        assert_eq!(node.store.answered, [request(0)], "{failing}");
        let snapshot = node.snapshot.clone();
        drop(node);
        // The shard is opened again from its files.
        restart(&dir, &[request(0)], &snapshot, failing);
    }
}

#[test]
fn a_short_write_under_a_shard_loses_nothing() {
    let dir = TestDir::new("shard-short");
    let mut node = Node::open(settings(1, &[1]), &dir.path, None, TINY).unwrap();
    settle(&mut node).unwrap();
    until_serving(&mut node).unwrap();
    for ticket in 0..12 {
        node.disk.short = Some(1 + ticket * 9);
        node.shard.write(ticket, &request(ticket));
        settle(&mut node).unwrap();
    }
    let answered = node.store.answered.clone();
    assert_eq!(answered.len(), 12);
    let snapshot = node.snapshot.clone();
    let durable = node.disk.durable.clone();
    let shard_dir = node.disk.dir.clone();
    drop(node);
    durable.restore(&shard_dir);
    restart(&dir, &answered, &snapshot, "short writes");
}

/// Three nodes in one process. What one sends reaches the others when the
/// test passes it on.
struct Cluster {
    nodes: Vec<Node>,
    /// Bytes on their way: to this node, from this node.
    wire: VecDeque<(u64, u64, Vec<u8>)>,
    turns: usize,
}

impl Cluster {
    fn open(dirs: &[TestDir], snapshots: Vec<Option<Snapshot>>) -> Self {
        let mut nodes: Vec<Node> = (1..=3u64)
            .zip(snapshots)
            .map(|(id, snapshot)| {
                let data = &dirs[id as usize - 1].path;
                Node::open(settings(id, &[1, 2, 3]), data, snapshot, TINY).unwrap()
            })
            .collect();
        // The node with the lower id made the connection, which has the
        // number of the node at its other end.
        for node in &mut nodes {
            for peer in (1..=3).filter(|peer| *peer != node.id) {
                node.links.open(peer, (node.id < peer).then_some(peer));
            }
        }
        Self {
            nodes,
            wire: VecDeque::new(),
            turns: 0,
        }
    }

    /// An iteration of every node, then of every disk; a disk completes
    /// a request in two turns of three, so that iterations find it busy.
    /// In between, when the nodes have acted on all they know and the
    /// disks have not gone on, what was answered is checked.
    fn turn(&mut self) -> bool {
        self.turns += 1;
        let mut busy = false;
        for node in &mut self.nodes {
            let (sends, did) = node.iterate();
            busy |= did;
            for (to, bytes) in sends {
                self.wire.push_back((to, node.id, bytes));
            }
        }
        self.check_answered();
        for node in &mut self.nodes {
            if node.disk.submit() {
                busy = true;
                if (self.turns + node.id as usize) % 3 != 0 {
                    node.disk.reap();
                }
            }
        }
        while let Some((to, from, bytes)) = self.wire.pop_front() {
            busy = true;
            let node = &mut self.nodes[to as usize - 1];
            node.links.received(from, &bytes, &mut node.shard).unwrap();
        }
        busy
    }

    fn settle(&mut self) {
        while self.turn() {}
    }

    fn tick(&mut self) {
        for node in &mut self.nodes {
            node.tick();
        }
        self.settle();
    }

    /// Ticks until a node serves, and returns its place.
    fn serving(&mut self) -> usize {
        for _ in 0..500 {
            let serving = |node: &Node| node.shard.status() == ShardStatus::Serving;
            if let Some(at) = self.nodes.iter().position(serving) {
                return at;
            }
            self.tick();
        }
        panic!("no node serves");
    }

    /// Every request a client was answered is in what a power loss would
    /// leave of two nodes at least: their snapshots and the synced files
    /// behind them.
    fn check_answered(&self) {
        let answered = self
            .nodes
            .iter()
            .any(|node| !node.store.answered.is_empty());
        if !answered {
            return;
        }
        let synced: Vec<Vec<Vec<u8>>> = self
            .nodes
            .iter()
            .map(|node| {
                let config = settings(node.id, &[1, 2, 3]);
                held(config, &node.snapshot, &node.disk.durable.segments())
            })
            .collect();
        for node in &self.nodes {
            for request in &node.store.answered {
                let holders = synced.iter().filter(|log| log.contains(request)).count();
                assert!(
                    holders >= 2,
                    "node {}: an answered request is in {holders} logs",
                    node.id
                );
            }
        }
    }
}

#[test]
fn three_members_answer_what_the_files_of_a_majority_hold() {
    let dirs: Vec<TestDir> = (1..=3)
        .map(|id| TestDir::new(&format!("three-{id}")))
        .collect();
    let mut cluster = Cluster::open(&dirs, vec![None; 3]);
    let leader = cluster.serving();
    let mut ticket = 0;
    for round in 0..12 {
        for _ in 0..1 + round % 4 {
            cluster.nodes[leader].shard.write(ticket, &request(ticket));
            ticket += 1;
            if round % 2 == 0 {
                cluster.turn();
            }
        }
        cluster.settle();
    }
    cluster.tick();
    cluster.tick();
    let answered = cluster.nodes[leader].store.answered.clone();
    assert_eq!(answered, (0..ticket).map(request).collect::<Vec<_>>());
    assert!(cluster.nodes[leader].store.refused.is_empty());
    for node in &cluster.nodes {
        assert_eq!(node.store.executed, answered, "node {}", node.id);
        // Every node went through several segments, and its snapshot and
        // its files hold the requests.
        assert!(node.snapshots >= 2, "node {}", node.id);
        assert!(node.count("create") > 2, "node {}", node.id);
        assert!(node.count("remove") >= 2, "node {}", node.id);
        assert!(node.disk.wal.failed().is_none());
        let config = settings(node.id, &[1, 2, 3]);
        let holds = held(config, &node.snapshot, &node.files());
        assert_eq!(holds, answered, "node {}", node.id);
    }
    // Iterations that found the disk busy went out together.
    let syncs = cluster.nodes[leader].count("syncdata");
    assert!(syncs < ticket as usize * 2, "{syncs} syncs");

    // All three stop, each at another point of its work, and start again
    // from their snapshots and files.
    let stopped: Vec<Durable> = cluster
        .nodes
        .iter()
        .map(|node| node.disk.durable.clone())
        .collect();
    let snapshots: Vec<Option<Snapshot>> = cluster
        .nodes
        .iter()
        .map(|node| node.snapshot.clone())
        .collect();
    drop(cluster);
    for (dir, durable) in dirs.iter().zip(&stopped).skip(1) {
        // Two of them lost power as well.
        durable.restore(&dir.path.join("shard-0"));
    }
    let mut cluster = Cluster::open(&dirs, snapshots);
    for node in &cluster.nodes {
        let mut holds = base_requests(&node.snapshot);
        holds.extend(node.read_back.iter().cloned());
        assert_eq!(holds, answered, "node {}", node.id);
    }
    let leader = cluster.serving();
    cluster.nodes[leader].shard.write(999, b"SET after restart");
    cluster.settle();
    cluster.tick();
    cluster.tick();
    let mut all = answered.clone();
    all.push(b"SET after restart".to_vec());
    for node in &cluster.nodes {
        assert_eq!(node.store.executed, all, "node {}", node.id);
    }
}
