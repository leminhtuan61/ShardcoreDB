//! A thread's shard together with the thread's io_uring, and the writing of
//! snapshot files through it.
//!
//! [`Shard`] is the store the event loop works with: the storage engine of
//! the thread's shard, wrapped so that taking a snapshot of it is a matter
//! of calling [`Shard::tick`] once per loop iteration. It owns the thread's
//! io_uring because it has to be able to wait for a file write of its own in
//! the middle of an operation (see *Memory* below); the event loop reaches
//! the ring through it.
//!
//! # Writing a snapshot file
//!
//! Nothing here calls `write`, `fsync` or `rename`: every file operation is
//! a request on the thread's io_uring, and its completion arrives in the
//! event loop like any other. The operations on one file form a
//! [`Job`](crate::filejob::Job): a queue of steps of which one at a time is
//! in the kernel. The shard keeps its jobs in a table, by the number that
//! comes back in the completions of their requests.
//!
//! ```text
//! create "snapshot-<generation>-<shard>.scdb.tmp"
//! write   header + first block
//! write   block                     as long as the engine produces records,
//!                                   with a start of the writeback every 8 MiB
//! write   last block + end marker
//! fsync
//! rename  to "snapshot-<generation>-<shard>.scdb"
//! ```
//!
//! Each [`tick`](Shard::tick) lets the engine walk about one index segment
//! ([`STEP_SLOTS`]) into its buffer and, when no write is under way, hands
//! the buffer to the kernel as the next block. So the snapshot advances by
//! a bounded amount of work per loop iteration, and blocks are as large as
//! what was serialized while the previous write was in flight.
//!
//! When every shard has its file, the thread that coordinates the snapshot
//! writes the manifest the same way (create, write, fsync, rename, fsync of
//! the directory) and then removes the files of the previous snapshot; see
//! [`snapshot`](crate::snapshot) for why the rename of the manifest is the
//! commit.
//!
//! # Keeping the disk out of the event loop
//!
//! A snapshot must not take the thread away from its clients. Four things
//! see to it:
//!
//! * **A change costs one record.** Before a command changes a key that
//!   the walk has not reached yet, the engine serializes that key, not its
//!   index segment (see `Engine::snapshot_begin`). What writes add to the
//!   snapshot grows with the number of writes, some 60 bytes each for small
//!   keys, not with the size of the store.
//! * **Writes are queued, not waited for.** When the engine's buffer holds
//!   more than [`BUFFER_LIMIT`], it is sealed as a block and queued behind
//!   the write in flight, and the engine gets an empty one; nothing waits
//!   for the queue to drain. The file operations themselves are requests
//!   on the io_uring, executed by the kernel.
//! * **The walk follows the disk.** A tick lets the engine walk only while
//!   no block is queued behind the write in flight and its buffer holds no
//!   more than [`BUFFER_LIMIT`]. The completion of the write lets it go on.
//! * **The walk takes a bounded share of a busy thread.** In an iteration
//!   that served clients, the walk may take no more than one
//!   [`WALK_SHARE_INV`]th of the time since the snapshot began. When the
//!   thread has nothing else to do, it walks as fast as the disk allows.
//!   A step is charged with no more than [`MAX_STEP_CHARGE`], so that a
//!   thread that loses its processor does not pay for it many times over:
//!   a busy thread is through after 200 ms per step at the latest, as far
//!   as the disk allows.
//!   Serializing the store costs the same CPU time either way, so under
//!   load the snapshot takes longer instead of taking that time from the
//!   clients in one go.
//!
//! So the memory a snapshot needs is what the writes copied while the disk
//! was busy, plus about two buffers. (What follows is a shard of a server
//! that stands alone; the thread of a replicated shard never waits, see
//! [`replicated`].) If writes copy keys faster than
//! the disk takes them for long enough that the queued blocks
//! exceed the *backlog limit* (a 32nd of the store's memory when the
//! snapshot began, and at least [`MIN_BACKLOG`]), the writers are slowed
//! down to the speed of the disk, rather than let a burst of writes make
//! the memory grow without limit:
//!
//! * **No write is taken from a client** while the backlog is over the
//!   limit ([`Shard::behind_disk`]). The event loop stops in front of the
//!   next write of a connection, on whatever thread that is, and goes on
//!   there when the disk has caught up. The replies to what the connection
//!   has sent before go out, and reads and all other connections are
//!   served: a disk that is slow, or takes nothing at all, holds back
//!   writes and nothing else.
//! * **Nothing is taken from other threads** when the backlog is halfway
//!   to twice the limit ([`Shard::near_last_resort`]). What they had handed
//!   over before they knew can bring it there.
//! * **As a last resort an operation waits**, right there, when the backlog
//!   is over twice the limit: a single command that changes megabytes of
//!   keys, say. The wait is on the io_uring, so completions for connections
//!   that arrive in the meantime are kept for the event loop, but nothing
//!   else is served by this thread while it lasts, and the replies of the
//!   iteration it is in are not sent before it ends.
//!
//! The blocks that the walk fills count for the first of these limits, but
//! not for the other two: with large values a single one, which holds a
//! whole segment of the index, is over the limit. Then writes wait until it
//! is written, and everything else goes on.
//!
//! `INFO persistence` counts how often a connection was held back
//! (`snapshot_write_holds`), the waits of the last resort
//! (`snapshot_backpressure_waits`) and the keys copied ahead of a change
//! (`snapshot_copied_keys`).
//!
//! # A shard that snapshots on its own
//!
//! A shard whose writes go through a replicated log is not part of a
//! snapshot of the whole server. It writes a file of its own when it is
//! told to, commits it by itself and removes its older files; see
//! [`replicated`]. The file is walked, paced and written by the code in
//! this module, exactly as above.

use std::fs::{self, File};
use std::io;
use std::mem;
use std::ops::ControlFlow;
use std::os::fd::{AsRawFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use io_uring::{IoUring, squeue};
use shardcoredb_storage::{
    ApplyError, CleanerStats, CollectionError, CollectionStore, Demand, Element, End, Engine,
    EvictionStats, HashSize, KeyExpiry, KeyType, ListSize, ListStore, LogStats, Room, ScoreBound,
    SetExpiry, SetOptions, SetOutcome, SetSize, SetStore, ShardStore, SnapshotProgress,
    SortedAddRule, SortedAdded, SortedSetSize, SortedSetStore, StoreError, Sweep, WrongType,
};

use crate::dispatch::{FinishedSave, SHARD_LAYOUT, ServerStore, ShardOutcome};
pub(crate) use crate::filejob::OP_FILE;
use crate::filejob::{Finished, Job, JobTable, Step, c_name};
use crate::snapshot::{
    self, LastIncluded, MANIFEST_NAME, Manifest, ShardFile, ShardHeader, TMP_SUFFIX,
    shard_file_name,
};

pub(crate) mod replicated;

#[cfg(feature = "replication")]
use crate::walfile::{Closed, WalFile};

/// The job that writes this shard's file.
const JOB_SHARD: u32 = 0;
/// The job that commits a snapshot, or cleans up after one that failed.
const JOB_COMMIT: u32 = 1;
/// Number of jobs in a shard's table.
const JOBS: usize = 2;
/// The job that writes the log of a replicated shard. It is not in the
/// table: the log keeps its own job ([`WalFile`]), and this is the number
/// its completions come back with.
#[cfg(feature = "replication")]
const JOB_WAL: u32 = JOBS as u32;

/// The first of the jobs that read and write the snapshots which travel
/// between the nodes of a replicated shard; see
/// [`Shard::add_lane`](Shard::add_lane). They are not in the table
/// either. The low byte of the number such a request comes back with is
/// this plus the number of the lane, and the three bytes above it are the
/// generation of the lane's job.
#[cfg(feature = "replication")]
const JOB_LANE: u32 = JOBS as u32 + 1;

/// The `user_data` of the requests of a shard's log.
#[cfg(feature = "replication")]
pub(crate) const WAL_USER_DATA: u64 = (OP_FILE << 32) | JOB_WAL as u64;

/// Slots of the index one [`Shard::tick`] serializes: one segment of full
/// size, or a few smaller ones. A segment holds at most 3584 keys, so this
/// bounds what a tick adds to an iteration of the event loop to copying
/// that many keys and values.
const STEP_SLOTS: usize = 4096;

/// The walk does not add to the engine's buffer while it holds more than
/// this.
const BUFFER_LIMIT: usize = 1 << 20;

/// When no write is in flight, a block is started once the buffer holds at
/// least this much, or the walk is complete: blocks of a few records
/// written one after the other would cost a request each.
const MIN_BLOCK: usize = 256 * 1024;

/// The writeback of the file to the disk is started each time this much
/// has been written to it since the last time, so that the page cache does
/// not pile up the whole file for the final fsync: that would do all the
/// work of writing it back at once, at the end, and on the cores of the
/// server when the kernel's io_uring workers run there.
const WRITEBACK_EVERY: usize = 8 << 20;

/// The backlog limit is at least this; see *Keeping the disk out of the
/// event loop*.
const MIN_BACKLOG: usize = 8 << 20;

/// The backlog limit is the store's memory divided by this.
const BACKLOG_FRACTION: usize = 32;

/// An operation waits in place for the disk only when the queued blocks
/// exceed this many times the backlog limit.
const LAST_RESORT: usize = 2;

/// A thread busy with clients gives the walk of a snapshot at most one
/// `WALK_SHARE_INV`th of its time: 2.5%.
const WALK_SHARE_INV: u32 = 40;

/// What one step of the walk is charged with at most. Steps are timed by
/// the clock on the wall, and a thread can lose its processor in the middle
/// of one, for seconds on a machine that is overloaded; paid back
/// [`WALK_SHARE_INV`] times over, a second lost would be 40 seconds in
/// which the walk stands still. So a step keeps the walk waiting for 200 ms
/// at most.
///
/// A step that really computes for longer than this is charged too little,
/// and the walk takes more than its share: the step's time in every 200 ms,
/// so 5% with steps of 10 ms and 25% with steps of 50 ms. A step copies at
/// most one segment of the index, some 3500 keys with their values; it
/// takes that long only if the values are large (or the build is not
/// optimized), and then it fills the buffer with megabytes, which the disk
/// has to take before the next step.
const MAX_STEP_CHARGE: Duration = Duration::from_millis(5);

/// How long a thread whose walk is not due yet sleeps at most. If nothing
/// has happened when it wakes up, it is idle, and the walk goes on at once
/// ([`Shard::note_iteration`]).
const IDLE_AFTER: Duration = Duration::from_millis(10);

/// Bytes of the log one step of the cleaner looks at when a write has found
/// the log full and waits for room (see `Shard::make_room`): the same as a
/// step of the event loop.
const ROOM_STEP_BYTES: usize = 64 * 1024;

/// How often a write to a collection is tried again after room was made for
/// it. Each time a segment or more has been released, so this is room for
/// more than any command brings; it is there for the case that the
/// allocator refuses memory the limit allows, when a write of many items
/// can fail half way each time and leave the cleaner something to collect.
const ROOM_TRIES: usize = 4096;

pub(crate) fn is_retryable(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::EINTR | libc::EBUSY | libc::ETIME)
    )
}

/// The directory snapshots are written to and loaded from.
#[derive(Debug)]
pub(crate) struct SnapshotDir {
    path: PathBuf,
    /// The open directory: file names in requests are relative to it, and
    /// syncing it makes renames durable.
    handle: File,
}

impl SnapshotDir {
    /// Opens the directory, creating it if it does not exist.
    pub fn open(path: &Path) -> io::Result<Self> {
        fs::create_dir_all(path)?;
        Ok(Self {
            path: path.to_owned(),
            handle: File::open(path)?,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn fd(&self) -> RawFd {
        self.handle.as_raw_fd()
    }
}

/// The snapshot file of this shard, being written by job [`JOB_SHARD`].
#[derive(Debug)]
struct Saving {
    generation: u64,
    /// The final name of the file, for messages.
    name: String,
    /// Blocks written or queued so far.
    blocks: u64,
    /// Where the block being filled starts in the engine's buffer (after
    /// the file header, in the first buffer).
    block_at: usize,
    /// The engine has serialized every key.
    walked: bool,
    /// The end marker, the sync and the rename are queued; `records` and
    /// `len` are final.
    sealed: bool,
    records: u64,
    /// Bytes written or queued so far.
    len: u64,
    /// Bytes queued since the last [`Step::StartWriteback`].
    unsynced: usize,
    /// When the snapshot began.
    begun: Instant,
    /// Time the walk has taken in iterations that served clients, as far as
    /// it is charged for it.
    walk_time: Duration,
    /// Memory held by the blocks queued or being written.
    queued: usize,
    /// Queued bytes beyond which no write is taken from a client, and,
    /// [`LAST_RESORT`] times over, an operation waits for the disk (see
    /// [`walk_room`](Self::walk_room)).
    backlog_limit: usize,
    /// The walk has added to the engine's buffer since it was last queued.
    walk_in_buffer: bool,
    /// Memory of the largest block so far that the walk had a part in.
    walk_block: usize,
}

impl Saving {
    /// Charges the walk with a step that took `elapsed` and was done in an
    /// iteration that served clients.
    fn charge(&mut self, elapsed: Duration) {
        self.walk_time += elapsed.min(MAX_STEP_CHARGE);
    }

    /// What the walk itself can have waiting for the disk: one block in
    /// flight and one behind it, since it does not go on before that one
    /// has its turn. A block holds a whole segment of the index, which is
    /// more than the backlog limit if the values are large. The thread must
    /// not stop for that: there would be nothing it could do about it, and
    /// even a read would wait for the disk.
    fn walk_room(&self) -> usize {
        2 * self.walk_block
    }

    /// Queued bytes beyond which an operation waits for the disk.
    fn last_resort(&self) -> usize {
        LAST_RESORT * self.backlog_limit + self.walk_room()
    }

    /// How long the walk has to wait before it may take more of a busy
    /// thread's time, at `now`; zero if it may go on now.
    fn walk_delay(&self, now: Instant) -> Duration {
        (self.walk_time * WALK_SHARE_INV).saturating_sub(now.saturating_duration_since(self.begun))
    }
}

/// The last steps of a snapshot, on the thread that coordinates it, done by
/// job [`JOB_COMMIT`].
#[derive(Debug)]
struct Commit {
    generation: u64,
    /// Number of keys of the snapshot if the job writes the manifest;
    /// `None` if it only cleans up after a failure.
    keys: Option<u64>,
}

/// Steps of a commit job before and including the rename of the manifest.
const COMMIT_STEPS: usize = 4;

/// The store of one thread: the storage engine of its shard, the thread's
/// io_uring, and the snapshot being written, if any. See the module
/// documentation.
pub(crate) struct Shard {
    engine: Engine,
    pub ring: IoUring,
    /// Completions taken out of the ring and not handled yet, as
    /// `(user_data, result, flags)`. Completions of file operations never
    /// get here; [`reap`](Self::reap) handles them at once.
    pub completions: Vec<(u64, i32, u32)>,
    id: usize,
    shards: usize,
    dir: Option<Arc<SnapshotDir>>,
    /// The file jobs of this thread. Those of `saving` and `commit` are
    /// empty when there is none.
    jobs: JobTable<JOBS>,
    saving: Option<Saving>,
    /// How writing this shard's file ended, until the event loop takes it.
    outcome: Option<ShardOutcome>,
    commit: Option<Commit>,
    /// How the commit ended, until the event loop takes it: the number of
    /// keys of the snapshot, or `None` if it failed.
    committed: Option<Option<u64>>,
    /// A buffer to give the engine in exchange for a full one.
    spare: Vec<u8>,
    /// Keys copied ahead of a change by the snapshots that have ended.
    copied: u64,
    /// The records of the last file that are not keys but parts of large
    /// collections, until they are asked for.
    parts: u64,
    /// How often an operation waited for the disk; see `wait_for_disk`.
    waits: u64,
    /// See [`note_iteration`](Self::note_iteration).
    idle: bool,
    /// See [`take_file_ops`](Self::take_file_ops).
    file_ops: bool,
    /// What a shard that snapshots on its own keeps for that; `None` on a
    /// server that stands alone. Boxed: a shard that stands alone does not
    /// pay for it.
    own: Option<Box<replicated::Own>>,
    /// The writes are those of a replicated log: none is refused for the
    /// memory limit ([`ServerStore::apply_writes`]).
    applies: bool,
    /// Such a write could not be stored at all.
    exhausted: bool,
    /// The files of the shard's log, if the shard is replicated. Boxed:
    /// its request in the kernel points into it.
    #[cfg(feature = "replication")]
    wal: Option<Box<WalFile>>,
    /// The file jobs of the snapshots that travel between this node and
    /// the others, if the shard is replicated.
    #[cfg(feature = "replication")]
    lanes: Vec<replicated::Lane>,
}

impl Shard {
    /// Shard `id` of `shards`, holding `engine`, on the thread that created
    /// `ring`. Without a directory no snapshot can be taken.
    pub fn new(
        engine: Engine,
        ring: IoUring,
        id: usize,
        shards: usize,
        dir: Option<Arc<SnapshotDir>>,
    ) -> Self {
        Self {
            engine,
            ring,
            completions: Vec::new(),
            id,
            shards,
            dir,
            jobs: JobTable::new(),
            saving: None,
            outcome: None,
            commit: None,
            committed: None,
            spare: Vec::new(),
            copied: 0,
            parts: 0,
            waits: 0,
            idle: false,
            file_ops: false,
            own: None,
            applies: false,
            exhausted: false,
            #[cfg(feature = "replication")]
            wal: None,
            #[cfg(feature = "replication")]
            lanes: Vec::new(),
        }
    }

    /// `true` if a file operation has ended since the last call. Its file may
    /// be closed by now, and the kernel may still have it.
    #[inline]
    pub fn take_file_ops(&mut self) -> bool {
        mem::take(&mut self.file_ops)
    }

    /// Takes all available completions out of the ring. Those of file
    /// operations are handled here and now; the others are appended to
    /// [`completions`](Self::completions) for the event loop.
    pub fn reap(&mut self) {
        for cqe in self.ring.completion() {
            let user_data = cqe.user_data();
            if user_data >> 32 != OP_FILE {
                self.completions
                    .push((user_data, cqe.result(), cqe.flags()));
                continue;
            }
            self.file_ops = true;
            // The low half is the job. Each job has at most one request in
            // the kernel, and the next one is only started after this.
            let job_id = user_data as u32;
            #[cfg(feature = "replication")]
            if job_id == JOB_WAL {
                // Only recorded here: completions are also reaped in the
                // middle of an iteration, and the event loop tells the
                // shard's replication how far its log is at one place.
                if let Some(wal) = &mut self.wal {
                    wal.complete(cqe.result());
                }
                continue;
            }
            #[cfg(feature = "replication")]
            if job_id & 0xff >= JOB_LANE {
                replicated::lane_completed(&mut self.lanes, job_id, cqe.result());
                continue;
            }
            let Some(Finished::Written(mut buffer)) = self.jobs.complete(job_id, cqe.result())
            else {
                continue;
            };
            if job_id == JOB_SHARD
                && let Some(saving) = &mut self.saving
            {
                saving.queued -= buffer.capacity();
            }
            if self.spare.capacity() == 0 {
                buffer.clear();
                self.spare = buffer;
            }
        }
    }

    /// Queues a request; it is submitted by the next `io_uring_enter`.
    ///
    /// # Safety
    ///
    /// Any memory the request refers to must stay valid, and must not be
    /// accessed in a way that conflicts with the kernel's use of it, until
    /// the request's final completion has been reaped.
    pub unsafe fn push(&mut self, sqe: squeue::Entry) -> io::Result<()> {
        loop {
            // SAFETY: guaranteed by the caller.
            if unsafe { self.ring.submission().push(&sqe) }.is_ok() {
                return Ok(());
            }
            // The submission queue is full: submit what is queued. Reaping
            // makes room in the completion queue in case the kernel refused
            // because it is backed up (EBUSY).
            match self.ring.submit() {
                Ok(_) => {}
                Err(error) if is_retryable(&error) => self.reap(),
                Err(error) => return Err(error),
            }
        }
    }

    /// Starts the next step of a job, if it has one and none is under way.
    fn start_next(&mut self, which: u32) {
        let Some(dir) = self.dir.as_ref().map(|dir| dir.fd()) else {
            return;
        };
        if which == JOB_SHARD {
            self.own_kill_point();
        }
        let Some(entry) = self.jobs.next_entry(which, dir) else {
            return;
        };
        // SAFETY: the request refers to the directory, which is open for as
        // long as this shard exists, to the job's file, which is only closed
        // when the job has no request in flight, and to memory of the step
        // that is now the job's `current`: the bytes of a file name or of a
        // buffer. `current` is not touched until the completion of this
        // request has been reaped (`JobTable::complete`), and a job that is
        // dropped with a request in flight leaks it.
        let pushed = unsafe { self.push(entry) };
        if let Err(error) = pushed {
            self.jobs[which].not_submitted(error);
        }
    }

    /// Makes this the shard of a replicated server: `wal` is the log of
    /// the shard, whose requests carry [`WAL_USER_DATA`]. From now on the
    /// completions of those requests are handed to it as they are reaped.
    #[cfg(feature = "replication")]
    pub fn set_wal(&mut self, wal: Box<WalFile>) {
        debug_assert!(self.wal.is_none(), "a shard has one log");
        self.wal = Some(wal);
    }

    /// The files of the shard's log, if the shard is replicated.
    #[cfg(feature = "replication")]
    pub fn wal(&self) -> Option<&WalFile> {
        self.wal.as_deref()
    }

    /// Queues the next request of the log's job, if it has one and none is
    /// in the kernel.
    #[cfg(feature = "replication")]
    pub fn start_wal(&mut self) {
        let Some(entry) = self.wal.as_mut().and_then(|wal| wal.next_entry()) else {
            return;
        };
        // SAFETY: the request refers to the directory of the log and to the
        // job's file, both open for as long as the log exists, and to
        // memory of the job's current step. The log is boxed and stays in
        // this shard, which keeps it until it is dropped itself; the step
        // is not touched before the completion of this request has been
        // reaped (`WalFile::complete`), and a job that is dropped with a
        // request in flight leaks it.
        let pushed = unsafe { self.push(entry) };
        if let Err(error) = pushed
            && let Some(wal) = &mut self.wal
        {
            wal.not_submitted(error);
        }
    }

    /// Hands what an iteration of the shard's replication put out for its
    /// log to the files, and queues the first request for it unless one is
    /// in the kernel: then it goes out with what else waits when that
    /// request completes.
    #[cfg(feature = "replication")]
    pub fn wal_output<T>(
        &mut self,
        out: &shardcoredb_replication::shard::Output<T>,
        sync_entries: bool,
    ) -> Result<(), Closed> {
        let Some(wal) = &mut self.wal else {
            return Err(Closed);
        };
        wal.output(out, sync_entries)?;
        self.start_wal();
        Ok(())
    }

    /// Waits until the log has nothing in the kernel and nothing queued,
    /// or has failed. For the start of a thread, before it serves: the
    /// completions of other requests that arrive meanwhile are kept for
    /// the event loop.
    #[cfg(feature = "replication")]
    pub fn settle_wal(&mut self) -> io::Result<()> {
        loop {
            let Some(wal) = &self.wal else {
                return Ok(());
            };
            if let Some(error) = wal.failed() {
                return Err(io::Error::new(error.kind(), error.to_string()));
            }
            if wal.idle() {
                return Ok(());
            }
            self.start_wal();
            match self.ring.submit_and_wait(1) {
                Ok(_) => {}
                Err(error) if is_retryable(&error) => {}
                Err(error) => return Err(error),
            }
            self.reap();
        }
    }

    /// Takes the engine's buffer and queues it as the next write: the block
    /// it holds, and with `last` the end marker, the sync and the rename.
    fn flush(&mut self, last: bool) {
        let Some(saving) = &mut self.saving else {
            return;
        };
        let job = &mut self.jobs[JOB_SHARD];
        let mut buffer = mem::take(&mut self.spare);
        buffer.clear();
        if !last {
            snapshot::begin_block(&mut buffer);
        }
        self.engine.snapshot_swap_buffer(&mut buffer);
        // Rare: an operation has copied gigabytes.
        while let Some(rest) = snapshot::divide_block(&mut buffer, saving.block_at) {
            let block = snapshot::seal_block(&mut buffer, saving.block_at, saving.blocks);
            saving.blocks += u64::from(block);
            saving.block_at = 0;
            saving.len += buffer.len() as u64;
            saving.unsynced += buffer.len();
            saving.queued += buffer.capacity();
            job.steps
                .push_back(Step::Write(mem::replace(&mut buffer, rest)));
        }
        let block = snapshot::seal_block(&mut buffer, saving.block_at, saving.blocks);
        saving.blocks += u64::from(block);
        saving.block_at = 0;
        if last {
            saving.records = self.engine.snapshot_records();
            self.copied += self.engine.snapshot_copied();
            self.parts = self.engine.snapshot_parts();
            snapshot::end_marker(
                &mut buffer,
                saving.generation,
                saving.blocks,
                saving.records,
            );
            self.engine.snapshot_end();
        }
        saving.len += buffer.len() as u64;
        saving.unsynced += buffer.len();
        if mem::take(&mut saving.walk_in_buffer) {
            saving.walk_block = saving.walk_block.max(buffer.capacity());
        }
        if !buffer.is_empty() {
            saving.queued += buffer.capacity();
            job.steps.push_back(Step::Write(buffer));
        }
        if !last && saving.unsynced >= WRITEBACK_EVERY {
            saving.unsynced = 0;
            job.steps.push_back(Step::StartWriteback);
        }
        if last {
            let tmp = format!("{}{TMP_SUFFIX}", saving.name);
            job.steps.push_back(Step::Sync);
            job.steps
                .push_back(Step::Rename(c_name(&tmp), c_name(&saving.name)));
            if self.own.as_deref().is_some_and(replicated::Own::is_writing) {
                // No manifest commits this file: the shard is done with it
                // when its own rename is durable.
                job.steps.push_back(Step::SyncDir);
            }
            saving.sealed = true;
        }
    }

    /// Gives up the snapshot file being written and records the failure.
    /// Only called when the job has no request in flight.
    fn fail_saving(&mut self) {
        let Some(saving) = self.saving.take() else {
            return;
        };
        self.copied += self.engine.snapshot_copied();
        self.engine.snapshot_end();
        self.spare = Vec::new();
        let error = self.jobs[JOB_SHARD]
            .error
            .take()
            .unwrap_or_else(|| io::Error::other("unknown error"));
        self.jobs.clear(JOB_SHARD);
        eprintln!(
            "shardcoredb: thread {}: cannot write the snapshot file {}: {error}",
            self.id, saving.name
        );
        if let Some(own) = &mut self.own {
            own.keep_error(error);
        }
        self.outcome = Some(ShardOutcome {
            generation: saving.generation,
            file: None,
        });
    }

    /// Called before every operation on the engine: queues the engine's
    /// buffer once it holds more than [`BUFFER_LIMIT`], so that what one
    /// operation finds in it is bounded.
    #[inline]
    fn relieve(&mut self) {
        if self.engine.snapshot_buffered() > BUFFER_LIMIT {
            self.queue_buffer();
        }
    }

    /// See [`relieve`](Self::relieve) and *Keeping the disk out of the event
    /// loop* in the module documentation.
    #[cold]
    fn queue_buffer(&mut self) {
        if self.saving.is_none() {
            // No file to write to: nothing can be done with the records.
            self.engine.snapshot_end();
            return;
        }
        if self.jobs[JOB_SHARD].error.is_some() {
            // The file is lost; `tick` reports it once the job has nothing
            // in flight. The records are of no use any more.
            self.engine.snapshot_end();
            return;
        }
        self.flush(false);
        self.start_next(JOB_SHARD);
        // A replicated shard never waits here: its thread has a log to
        // write and other nodes to answer. Its owner stops applying entries
        // while the backlog is over the limit
        // ([`snapshot_backlog`](Self::snapshot_backlog)).
        if self.own.is_none()
            && self
                .saving
                .as_ref()
                .is_some_and(|saving| saving.queued > saving.last_resort())
        {
            self.wait_for_disk();
        }
    }

    /// `true` while the snapshot of a shard that stands alone has more
    /// blocks waiting for the disk than the backlog limit: no write is to
    /// be taken from a client. Reads, and everything else, go on.
    #[inline]
    pub fn behind_disk(&self) -> bool {
        self.saving
            .as_ref()
            .is_some_and(|saving| self.waiting_exceeds(saving, saving.backlog_limit))
    }

    /// `true` when, in spite of that, so much is waiting that the next
    /// writes could have to wait in place: halfway from the backlog limit
    /// to the last resort. Nothing is to be taken from other threads, whose
    /// requests cannot be looked at one by one.
    #[inline]
    pub fn near_last_resort(&self) -> bool {
        self.saving.as_ref().is_some_and(|saving| {
            let halfway = (1 + LAST_RESORT) * saving.backlog_limit / 2;
            self.waiting_exceeds(saving, halfway + saving.walk_room())
        })
    }

    /// `false` for a replicated shard, whose owner looks after that itself
    /// ([`snapshot_backlog`](Self::snapshot_backlog)), and once the file
    /// has failed: then nothing waits for the disk any more.
    fn waiting_exceeds(&self, saving: &Saving, limit: usize) -> bool {
        saving.queued > limit && self.own.is_none() && self.jobs[JOB_SHARD].error.is_none()
    }

    /// Waits until the queued blocks are back under the last resort, or
    /// the file has failed.
    #[cold]
    fn wait_for_disk(&mut self) {
        assert!(
            self.own.is_none(),
            "the thread of a replicated shard does not wait for the disk"
        );
        self.waits += 1;
        loop {
            match &self.saving {
                Some(saving)
                    if self.jobs[JOB_SHARD].error.is_none()
                        && saving.queued > saving.last_resort() => {}
                _ => return,
            }
            self.start_next(JOB_SHARD);
            match self.ring.submit_and_wait(1) {
                Ok(_) => {}
                Err(error) if is_retryable(&error) => {}
                Err(error) => {
                    // The ring itself failed; the event loop will find out
                    // and stop the server.
                    self.jobs[JOB_SHARD].error.get_or_insert(error);
                }
            }
            self.reap();
        }
    }

    /// A write found no room in the log. If the log holds garbage that the
    /// cleaner has not got to yet, there is room after all: runs the
    /// cleaner, here and now, until it has made the room the write asked for,
    /// or has made some and can make no more. Returns `true` then: the write is
    /// worth trying again; `false` if there is nothing left to reclaim, and the
    /// shard is full (of what exactly, see [`Engine::room_pending`]).
    ///
    /// The cleaner otherwise does one small step per iteration of the event
    /// loop, which a burst of writes can outrun. Without this such a burst
    /// is refused while most of the log is garbage; with it the writes that
    /// find the log full pay for the cleaning, which also slows them down
    /// to the pace of the cleaner.
    ///
    /// # Termination
    ///
    /// Nothing but the cleaner runs between the steps of this loop, and a
    /// step that does not release a segment does one of three things, each
    /// of which can only happen a bounded number of times in a row:
    ///
    /// * It gets further in the segment being cleaned, by at least one
    ///   entry: a step that stops early for a snapshot stops before the
    ///   second index segment it would serialize, after the first. A
    ///   segment has a bounded number of entries, and when the walk is
    ///   through, the segment is released; if the cleaner cannot get memory
    ///   to move an entry, it gives the segment up and marks itself as
    ///   having nothing to do.
    /// * It gets further in the search of the segment table, by at least
    ///   one segment. A search that reaches the end either takes a
    ///   segment, or marks the cleaner as having nothing to do, or (its
    ///   candidate, chosen before this loop began, has been released
    ///   meanwhile) starts once more from the beginning, and nothing
    ///   changes under that second search. A segment of expired items,
    ///   which keeps `room_pending` true by itself, is taken as soon as the
    ///   search comes to it, and walking it only removes keys.
    /// * It finds the cleaner marked as having nothing to do, and no
    ///   segment of expired items: then `room_pending` is false.
    ///
    /// The write that called this tries again after every `true`, so the
    /// number of segments the cleaner releases for one write must be
    /// bounded as well. It is. A segment of expired items is simply gone.
    /// Any other segment is only cleaned when at least one item's worth
    /// (the largest the log stores) of it is dead or unused, and moving its
    /// live entries leaves less than one item's worth unused at the end of
    /// at most one survivor segment: every such segment leaves the log
    /// with fewer bytes in dead entries and unused ends of closed segments.
    /// The write itself adds to them only by closing the head and the
    /// survivor segment, each at most once. (An item that fits in the log
    /// does not get that far: it has room as soon as a segment has been
    /// released and none is being cleaned.)
    #[cold]
    fn make_room(&mut self, now_ms: u64) -> bool {
        let mut made = false;
        loop {
            if !self.engine.room_pending(now_ms) {
                return made;
            }
            // A step can copy keys for a snapshot in progress.
            self.relieve();
            made |= self.engine.clean(ROOM_STEP_BYTES, now_ms).made_room();
            if made && self.engine.refused_fits() {
                return true;
            }
        }
    }

    /// `write`, which has just found no room on a shard that evicts: lets
    /// the engine evict until there is some, and writes. Fails like `write`,
    /// and with [`StoreError::OutOfMemory`] once nothing more can be evicted
    /// for it; [`Engine::evict_step`] says why that comes and what it costs
    /// at most.
    #[cold]
    fn with_eviction<T>(
        &mut self,
        now_ms: u64,
        mut write: impl FnMut(&mut Engine) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let mut demand = Demand::default();
        loop {
            // A step can copy keys for a snapshot in progress.
            self.relieve();
            match self.engine.evict_step(&mut demand, now_ms) {
                Room::Working => continue,
                Room::Full => return Err(StoreError::OutOfMemory),
                Room::Made => {}
            }
            self.relieve();
            match write(&mut self.engine) {
                Err(StoreError::OutOfMemory) => {}
                result => return result,
            }
        }
    }

    /// Makes room for a write to a collection that has just found none, by
    /// cleaning or, on a shard that evicts, by eviction. `false` if nothing
    /// more can be done for it.
    #[cold]
    fn room_for_collection(&mut self, demand: &mut Demand, now_ms: u64) -> bool {
        if !self.engine.evicts() {
            return self.make_room(now_ms);
        }
        loop {
            // A step can copy keys for a snapshot in progress.
            self.relieve();
            match self.engine.evict_step(demand, now_ms) {
                Room::Working => {}
                Room::Made => return true,
                Room::Full => return false,
            }
        }
    }

    /// Runs a write to a collection, and again for as long as it finds no
    /// memory and room can be made for it.
    fn write_collection<T>(
        &mut self,
        now_ms: u64,
        mut write: impl FnMut(&mut Engine) -> Result<T, CollectionError>,
    ) -> Result<T, CollectionError> {
        // A replicated log holds no such write.
        debug_assert!(!self.applies);
        let mut demand = Demand::default();
        for _ in 0..ROOM_TRIES {
            self.relieve();
            match write(&mut self.engine) {
                Err(CollectionError::Store(StoreError::OutOfMemory))
                    if self.room_for_collection(&mut demand, now_ms) => {}
                result => return result,
            }
        }
        Err(StoreError::OutOfMemory.into())
    }

    /// Runs `remove` for `entries` of a collection and returns how many it
    /// has removed. While a snapshot is being taken each entry can bring a
    /// part of the collection into its buffer: then it is run for one after
    /// the other, so that the buffer is bounded in between.
    fn remove_entries(
        &mut self,
        entries: &[&[u8]],
        mut remove: impl FnMut(&mut Engine, &[&[u8]]) -> Result<usize, WrongType>,
    ) -> Result<usize, WrongType> {
        self.relieve();
        if !self.engine.snapshot_active() {
            return remove(&mut self.engine, entries);
        }
        let mut removed = 0;
        for entry in entries {
            self.relieve();
            removed += remove(&mut self.engine, &[entry])?;
        }
        Ok(removed)
    }

    /// The result of a write of a replicated log, which was not refused
    /// for the memory limit, as the result of a write: if there was no
    /// memory to be had at all, the shard remembers that it lacks a write.
    #[cold]
    fn applied<T>(&mut self, result: Result<T, ApplyError>) -> Result<T, StoreError> {
        result.map_err(|error| match error {
            ApplyError::KeyTooLong => StoreError::KeyTooLong,
            ApplyError::ValueTooLong => StoreError::ValueTooLong,
            ApplyError::Exhausted => {
                self.exhausted = true;
                StoreError::OutOfMemory
            }
        })
    }

    /// Runs `write`, a write of the engine that is not refused for the
    /// memory limit and makes room with the cleaner first. A step of the
    /// cleaner can copy keys for a snapshot in progress, so before each
    /// the snapshot's buffer is bounded as before any operation
    /// ([`relieve`](Self::relieve)).
    #[cold]
    fn beyond_limit<T>(
        &mut self,
        write: impl FnOnce(&mut Engine, &mut dyn FnMut(&mut Engine)) -> T,
    ) -> T {
        // Relieving needs the whole shard, with its engine in its place;
        // the write holds the engine. It is taken out for the write and
        // put back for every relief.
        let mut engine = std::mem::take(&mut self.engine);
        let result = write(&mut engine, &mut |engine| {
            std::mem::swap(engine, &mut self.engine);
            self.relieve();
            std::mem::swap(engine, &mut self.engine);
        });
        self.engine = engine;
        result
    }

    /// Tells the shard how the last iteration of the event loop went: it
    /// slept until something happened, and it found completions to handle
    /// (`work`) or not. A thread that slept and woke up to nothing is idle,
    /// and stays idle until a completion arrives: in the meantime the walk
    /// of a snapshot may take all the time it wants.
    pub fn note_iteration(&mut self, slept: bool, work: bool) {
        if work {
            self.idle = false;
        } else if slept {
            self.idle = true;
        }
    }

    /// One step of the snapshot in progress, if there is one: lets the
    /// engine walk some more, starts the next file operation, and notices
    /// when a file is complete. Called once per iteration of the event loop.
    /// Never waits; see *Keeping the disk out of the event loop* in the
    /// module documentation.
    pub fn tick(&mut self) {
        if let Some(saving) = &mut self.saving {
            let job = &self.jobs[JOB_SHARD];
            if job.error.is_some() {
                if job.current.is_none() {
                    self.fail_saving();
                }
            } else {
                if !saving.walked
                    && job.steps.is_empty()
                    && self.engine.snapshot_buffered() <= BUFFER_LIMIT
                {
                    let now = Instant::now();
                    if self.idle || saving.walk_delay(now).is_zero() {
                        let progress = self.engine.snapshot_step(STEP_SLOTS);
                        saving.walk_in_buffer = true;
                        if !self.idle {
                            saving.charge(now.elapsed());
                        }
                        saving.walked = progress == SnapshotProgress::Complete;
                    }
                }
                if job.is_idle() {
                    if saving.sealed {
                        self.outcome = Some(ShardOutcome {
                            generation: saving.generation,
                            file: Some(ShardFile {
                                len: saving.len,
                                records: saving.records,
                            }),
                        });
                        self.saving = None;
                        self.jobs.clear(JOB_SHARD);
                        self.spare = Vec::new();
                    } else if saving.walked {
                        self.flush(true);
                    } else if self.engine.snapshot_buffered() >= saving.block_at + MIN_BLOCK {
                        self.flush(false);
                    }
                } else if !saving.walked && self.engine.snapshot_buffered() > BUFFER_LIMIT {
                    // What the writes have copied meanwhile: queue it.
                    self.flush(false);
                }
                self.start_next(JOB_SHARD);
            }
        }

        if self.own.is_some() {
            self.tick_own();
        }

        if let Some(commit) = &self.commit {
            let job = &mut self.jobs[JOB_COMMIT];
            if job.error.is_some() && job.current.is_none() {
                let error = job.error.take();
                eprintln!(
                    "shardcoredb: cannot commit snapshot {}: {}",
                    commit.generation,
                    error.map_or_else(String::new, |error| error.to_string())
                );
                if commit.keys.is_some() && job.done < COMMIT_STEPS {
                    // The manifest was not replaced, so the previous
                    // snapshot is still the current one: remove the files of
                    // this one.
                    let generation = commit.generation;
                    self.begin_cleanup(generation);
                } else {
                    // Either this was the cleanup, or the manifest is in
                    // place and only syncing the directory failed; then the
                    // files must stay, and the save is reported as failed
                    // because it may not survive a power failure.
                    self.commit = None;
                    self.jobs.clear(JOB_COMMIT);
                    self.committed = Some(None);
                }
            } else if job.is_idle() {
                self.committed = Some(commit.keys);
                self.commit = None;
                self.jobs.clear(JOB_COMMIT);
            }
            self.start_next(JOB_COMMIT);
        }
    }

    /// `true` if [`tick`](Self::tick) has something to do right now, without
    /// waiting for a completion: the event loop must not block.
    pub fn busy(&self) -> bool {
        if self.own_busy() {
            return true;
        }
        let saving = self.saving.as_ref().is_some_and(|saving| {
            let job = &self.jobs[JOB_SHARD];
            if job.error.is_some() {
                return job.current.is_none();
            }
            let buffered = self.engine.snapshot_buffered();
            let write = (job.current.is_none()
                && (!job.steps.is_empty()
                    || saving.sealed
                    || saving.walked
                    || buffered >= saving.block_at + MIN_BLOCK))
                || (!saving.walked && buffered > BUFFER_LIMIT);
            let walk = !saving.walked
                && job.steps.is_empty()
                && buffered <= BUFFER_LIMIT
                && (self.idle || saving.walk_delay(Instant::now()).is_zero());
            write || walk
        });
        let commit = self.commit.is_some() && self.jobs[JOB_COMMIT].current.is_none();
        saving || commit || self.outcome.is_some() || self.committed.is_some()
    }

    /// How long the event loop may sleep at most because of the snapshot in
    /// progress: until the walk may take more of the thread's time, and no
    /// longer than it takes to find out that the thread is idle. `None`
    /// if the snapshot sets no limit (it waits for a completion, or there
    /// is none).
    pub fn snapshot_wait(&self) -> Option<Duration> {
        let saving = self.saving.as_ref()?;
        let job = &self.jobs[JOB_SHARD];
        if job.error.is_some()
            || saving.walked
            || !job.steps.is_empty()
            || self.engine.snapshot_buffered() > BUFFER_LIMIT
        {
            return None;
        }
        let delay = saving.walk_delay(Instant::now());
        (!delay.is_zero()).then_some(delay.min(IDLE_AFTER))
    }

    /// Starts writing a snapshot file of this shard under `name`: the image
    /// of the engine as it is now, at `now_ms`. With `last` the file is that
    /// of a replicated shard, which says what of the shard's log it
    /// includes; without, that of a server that stands alone.
    ///
    /// Only called when no snapshot is in progress, with a directory.
    fn start_saving(
        &mut self,
        generation: u64,
        now_ms: u64,
        name: String,
        last: Option<&LastIncluded>,
    ) {
        self.engine.snapshot_begin(now_ms);
        // The first buffer starts with the file header; the engine appends
        // the records of the first block behind it.
        let mut buffer = mem::take(&mut self.spare);
        buffer.clear();
        let header = ShardHeader {
            shard: self.id as u32,
            shards: self.shards as u32,
            seed: SHARD_LAYOUT,
            generation,
            started_ms: now_ms,
        };
        match last {
            Some(last) => header.encode_replicated(&mut buffer, last),
            None => header.encode(&mut buffer),
        }
        let block_at = buffer.len();
        snapshot::begin_block(&mut buffer);
        self.engine.snapshot_swap_buffer(&mut buffer);
        self.spare = buffer;

        let mut job = Job::default();
        job.steps
            .push_back(Step::Create(c_name(&format!("{name}{TMP_SUFFIX}"))));
        self.jobs.set(JOB_SHARD, job);
        self.saving = Some(Saving {
            generation,
            name,
            blocks: 0,
            block_at,
            walked: false,
            sealed: false,
            records: 0,
            len: 0,
            unsynced: 0,
            begun: Instant::now(),
            walk_time: Duration::ZERO,
            queued: 0,
            backlog_limit: (self.engine.memory_usage().total() / BACKLOG_FRACTION).max(MIN_BACKLOG),
            walk_in_buffer: false,
            walk_block: 0,
        });
    }

    /// How many records of the file that [`take_outcome`](Self::take_outcome)
    /// tells of are not keys but parts of large collections, once.
    pub fn take_parts(&mut self) -> u64 {
        mem::take(&mut self.parts)
    }

    /// How writing this shard's snapshot file ended, once.
    pub fn take_outcome(&mut self) -> Option<ShardOutcome> {
        self.outcome.take()
    }

    /// Starts a commit that removes every file of a snapshot that failed.
    fn begin_cleanup(&mut self, generation: u64) {
        let mut job = Job::default();
        for shard in 0..self.shards {
            let name = shard_file_name(generation, shard);
            job.steps
                .push_back(Step::Remove(c_name(&format!("{name}{TMP_SUFFIX}"))));
            job.steps.push_back(Step::Remove(c_name(&name)));
        }
        job.steps.push_back(Step::Remove(c_name(&format!(
            "{MANIFEST_NAME}{TMP_SUFFIX}"
        ))));
        self.jobs.set(JOB_COMMIT, job);
        self.commit = Some(Commit {
            generation,
            keys: None,
        });
    }

    /// On the coordinating thread, when every shard has reported: makes the
    /// snapshot the current one by writing its manifest, and then removes
    /// the files of `previous` (generation and number of shards); or, if a
    /// shard failed, removes the files of this snapshot. The outcome is
    /// available from [`take_committed`](Self::take_committed) later.
    pub fn begin_commit(&mut self, finished: FinishedSave, previous: Option<(u64, usize)>) {
        if self.own.is_some() {
            // Every shard has committed its own file: there is no manifest
            // to write and nothing to clean up.
            let keys = |files: Vec<ShardFile>| files.iter().map(|file| file.records).sum();
            self.committed = Some(finished.files.map(keys));
            return;
        }
        let Some(files) = finished.files else {
            self.begin_cleanup(finished.generation);
            return;
        };
        let manifest = Manifest {
            generation: finished.generation,
            seed: SHARD_LAYOUT,
            started_ms: finished.started_ms,
            files,
        };
        let tmp = format!("{MANIFEST_NAME}{TMP_SUFFIX}");
        let mut job = Job::default();
        // `COMMIT_STEPS` counts the steps up to the rename.
        job.steps.push_back(Step::Create(c_name(&tmp)));
        job.steps.push_back(Step::Write(manifest.encode()));
        job.steps.push_back(Step::Sync);
        job.steps
            .push_back(Step::Rename(c_name(&tmp), c_name(MANIFEST_NAME)));
        // Covers the renames of the shard files as well.
        job.steps.push_back(Step::SyncDir);
        if let Some((generation, shards)) = previous {
            for shard in 0..shards {
                job.steps
                    .push_back(Step::Remove(c_name(&shard_file_name(generation, shard))));
            }
        }
        self.jobs.set(JOB_COMMIT, job);
        self.commit = Some(Commit {
            generation: finished.generation,
            keys: Some(manifest.records()),
        });
    }

    /// How the commit ended, once: the number of keys of the snapshot that
    /// is now the current one, or `None` if it failed.
    pub fn take_committed(&mut self) -> Option<Option<u64>> {
        self.committed.take()
    }
}

impl ShardStore for Shard {
    #[inline]
    fn prefetch_index(&self, key: &[u8]) {
        self.engine.prefetch_index(key);
    }

    #[inline]
    fn prefetch_item(&self, key: &[u8]) {
        self.engine.prefetch_item(key);
    }

    fn get(&mut self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        // A read can remove an expired key, which is a change.
        self.relieve();
        self.engine.get(key, now_ms)
    }

    fn set(
        &mut self,
        key: &[u8],
        value: &[u8],
        options: SetOptions,
        now_ms: u64,
    ) -> Result<SetOutcome, StoreError> {
        loop {
            self.relieve();
            match self.engine.set(key, value, options, now_ms) {
                Err(StoreError::OutOfMemory) if self.applies => {
                    let applied = self.beyond_limit(|engine, relieve| {
                        engine.apply_set(key, value, options, now_ms, relieve)
                    });
                    return self.applied(applied);
                }
                Err(StoreError::OutOfMemory) if self.engine.evicts() => {
                    return self
                        .with_eviction(now_ms, |engine| engine.set(key, value, options, now_ms));
                }
                Err(StoreError::OutOfMemory) if self.make_room(now_ms) => {}
                result => return result,
            }
        }
    }

    fn del(&mut self, key: &[u8], now_ms: u64) -> bool {
        self.relieve();
        self.engine.del(key, now_ms)
    }

    fn expiry(&mut self, key: &[u8], now_ms: u64) -> KeyExpiry {
        self.relieve();
        self.engine.expiry(key, now_ms)
    }

    fn set_expiry(
        &mut self,
        key: &[u8],
        expiry: SetExpiry,
        now_ms: u64,
    ) -> Result<bool, StoreError> {
        loop {
            self.relieve();
            match self.engine.set_expiry(key, expiry, now_ms) {
                Err(StoreError::OutOfMemory) if self.applies => {
                    let applied = self.beyond_limit(|engine, relieve| {
                        engine.apply_set_expiry(key, expiry, now_ms, relieve)
                    });
                    return self.applied(applied);
                }
                Err(StoreError::OutOfMemory) if self.engine.evicts() => {
                    return self
                        .with_eviction(now_ms, |engine| engine.set_expiry(key, expiry, now_ms));
                }
                Err(StoreError::OutOfMemory) if self.make_room(now_ms) => {}
                result => return result,
            }
        }
    }

    fn sweep(&mut self, budget: usize, now_ms: u64) -> Sweep {
        if self.own_backlog_over() || self.behind_disk() {
            // Removing a key copies it for the snapshot first.
            return Sweep::default();
        }
        self.relieve();
        self.engine.sweep(budget, now_ms)
    }

    fn expiring(&self) -> usize {
        self.engine.expiring()
    }

    fn len(&self) -> usize {
        self.engine.len()
    }
}

impl CollectionStore for Shard {
    fn key_type(&mut self, key: &[u8], now_ms: u64) -> Option<KeyType> {
        self.relieve();
        self.engine.key_type(key, now_ms)
    }

    fn get_string(&mut self, key: &[u8], now_ms: u64) -> Result<Option<&[u8]>, WrongType> {
        self.relieve();
        self.engine.get_string(key, now_ms)
    }

    fn hash_set(
        &mut self,
        key: &[u8],
        pairs: &[(&[u8], &[u8])],
        only_new: bool,
        now_ms: u64,
    ) -> Result<usize, CollectionError> {
        self.write_collection(now_ms, |engine| {
            engine.hash_set(key, pairs, only_new, now_ms)
        })
    }

    fn hash_del(&mut self, key: &[u8], fields: &[&[u8]], now_ms: u64) -> Result<usize, WrongType> {
        self.remove_entries(fields, |engine, fields| {
            engine.hash_del(key, fields, now_ms)
        })
    }

    fn hash_get(
        &mut self,
        key: &[u8],
        fields: &[&[u8]],
        now_ms: u64,
        visit: &mut dyn FnMut(Option<Element<'_>>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        self.relieve();
        self.engine.hash_get(key, fields, now_ms, visit)
    }

    fn hash_size(&mut self, key: &[u8], now_ms: u64) -> Result<HashSize, WrongType> {
        self.relieve();
        self.engine.hash_size(key, now_ms)
    }

    fn hash_each(
        &mut self,
        key: &[u8],
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>, Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        self.relieve();
        self.engine.hash_each(key, now_ms, visit)
    }
}

/// The most elements that are taken off a list between two looks at the buffer
/// of the snapshot in progress. Each can bring a part of the list into it.
const POPPED_AT_ONCE: usize = 64;

impl ListStore for Shard {
    fn list_push(
        &mut self,
        key: &[u8],
        end: End,
        elements: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, CollectionError> {
        self.write_collection(now_ms, |engine| {
            engine.list_push(key, end, elements, now_ms)
        })
    }

    fn list_pop(
        &mut self,
        key: &[u8],
        end: End,
        count: usize,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>),
    ) -> Result<usize, WrongType> {
        self.relieve();
        if !self.engine.snapshot_active() {
            return self.engine.list_pop(key, end, count, now_ms, visit);
        }
        let mut popped = 0;
        loop {
            self.relieve();
            let some = (count - popped).min(POPPED_AT_ONCE);
            let taken = self.engine.list_pop(key, end, some, now_ms, visit)?;
            popped += taken;
            if taken < some || popped == count {
                return Ok(popped);
            }
        }
    }

    fn list_size(&mut self, key: &[u8], now_ms: u64) -> Result<ListSize, WrongType> {
        self.relieve();
        self.engine.list_size(key, now_ms)
    }

    fn list_range(
        &mut self,
        key: &[u8],
        from: usize,
        count: usize,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        self.relieve();
        self.engine.list_range(key, from, count, now_ms, visit)
    }
}

impl SortedSetStore for Shard {
    fn sorted_add(
        &mut self,
        key: &[u8],
        members: &[(&[u8], f64)],
        rule: SortedAddRule,
        now_ms: u64,
    ) -> Result<SortedAdded, CollectionError> {
        self.write_collection(now_ms, |engine| {
            engine.sorted_add(key, members, rule, now_ms)
        })
    }

    fn sorted_remove(
        &mut self,
        key: &[u8],
        members: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, WrongType> {
        self.remove_entries(members, |engine, members| {
            engine.sorted_remove(key, members, now_ms)
        })
    }

    fn sorted_score(
        &mut self,
        key: &[u8],
        member: &[u8],
        now_ms: u64,
    ) -> Result<Option<f64>, WrongType> {
        self.relieve();
        self.engine.sorted_score(key, member, now_ms)
    }

    fn sorted_rank(
        &mut self,
        key: &[u8],
        member: &[u8],
        now_ms: u64,
    ) -> Result<Option<(usize, f64)>, WrongType> {
        self.relieve();
        self.engine.sorted_rank(key, member, now_ms)
    }

    fn sorted_before(
        &mut self,
        key: &[u8],
        bound: ScoreBound,
        now_ms: u64,
    ) -> Result<usize, WrongType> {
        self.relieve();
        self.engine.sorted_before(key, bound, now_ms)
    }

    fn sorted_size(&mut self, key: &[u8], now_ms: u64) -> Result<SortedSetSize, WrongType> {
        self.relieve();
        self.engine.sorted_size(key, now_ms)
    }

    fn sorted_range(
        &mut self,
        key: &[u8],
        from_and_count: (usize, usize),
        reversed: bool,
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>, f64) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        self.relieve();
        self.engine
            .sorted_range(key, from_and_count, reversed, now_ms, visit)
    }
}

impl SetStore for Shard {
    fn set_add(
        &mut self,
        key: &[u8],
        members: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, CollectionError> {
        self.write_collection(now_ms, |engine| engine.set_add(key, members, now_ms))
    }

    fn set_remove(
        &mut self,
        key: &[u8],
        members: &[&[u8]],
        now_ms: u64,
    ) -> Result<usize, WrongType> {
        self.remove_entries(members, |engine, members| {
            engine.set_remove(key, members, now_ms)
        })
    }

    fn set_has(&mut self, key: &[u8], member: &[u8], now_ms: u64) -> Result<bool, WrongType> {
        self.relieve();
        self.engine.set_has(key, member, now_ms)
    }

    fn set_size(&mut self, key: &[u8], now_ms: u64) -> Result<SetSize, WrongType> {
        self.relieve();
        self.engine.set_size(key, now_ms)
    }

    fn set_each(
        &mut self,
        key: &[u8],
        now_ms: u64,
        visit: &mut dyn FnMut(Element<'_>) -> ControlFlow<()>,
    ) -> Result<(), WrongType> {
        self.relieve();
        self.engine.set_each(key, now_ms, visit)
    }
}

impl ServerStore for Shard {
    fn used_memory(&self) -> usize {
        // The buffers queued or being written are not the engine's any
        // more, and the spare one is not yet.
        self.engine.memory_usage().total()
            + self.spare.capacity()
            + self
                .saving
                .as_ref()
                .map_or(0, |_| self.jobs[JOB_SHARD].write_memory())
    }

    fn snapshot_copied(&self) -> u64 {
        self.copied + self.engine.snapshot_copied()
    }

    fn snapshot_waits(&self) -> u64 {
        self.waits
    }

    fn log_stats(&self) -> LogStats {
        self.engine.log_stats()
    }

    fn cleaner_stats(&self) -> CleanerStats {
        self.engine.cleaner_stats()
    }

    fn clean(&mut self, budget: usize, now_ms: u64) -> bool {
        if self.own_backlog_over() || self.behind_disk() {
            return false;
        }
        self.relieve();
        self.engine.clean(budget, now_ms).pending
    }

    // A read that changes nothing copies nothing for a snapshot.
    fn peek(&self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        self.engine.peek(key, now_ms)
    }

    fn peek_expiry(&self, key: &[u8], now_ms: u64) -> KeyExpiry {
        self.engine.peek_expiry(key, now_ms)
    }

    fn eviction_stats(&self) -> EvictionStats {
        self.engine.eviction_stats()
    }

    fn evicts(&self) -> bool {
        self.engine.evicts()
    }

    fn make_free(&mut self, bytes: usize, now_ms: u64) -> bool {
        let mut demand = Demand::default();
        loop {
            // A step can copy keys for a snapshot in progress.
            self.relieve();
            match self.engine.evict_until_free(bytes, &mut demand, now_ms) {
                Room::Working => {}
                room => return room == Room::Made,
            }
        }
    }

    fn hold(&mut self, key: &[u8]) {
        self.engine.hold(key);
    }

    fn unhold(&mut self, key: &[u8]) {
        self.engine.unhold(key);
    }

    fn watch(&mut self, key: &[u8]) {
        self.engine.watch(key);
    }

    fn unwatch(&mut self, key: &[u8]) {
        self.engine.unwatch(key);
    }

    fn watched_keys(&self) -> usize {
        self.engine.watched_keys()
    }

    fn watched_number(&mut self, key: &[u8], now_ms: u64) -> u64 {
        self.engine.watched_number(key, now_ms)
    }

    fn begin_batch<'k>(
        &mut self,
        pairs: impl Iterator<Item = (&'k [u8], usize)> + Clone,
    ) -> Result<(), StoreError> {
        self.engine.begin_batch(pairs)
    }

    fn end_batch(&mut self) {
        self.engine.end_batch();
    }

    fn apply_writes(&mut self) {
        self.applies = true;
        // The other copies of the shard would not evict the same keys. The
        // server refuses the option; this holds whatever it was given.
        self.engine.disable_eviction();
    }

    fn exhausted(&self) -> bool {
        self.exhausted
    }

    fn free_bytes(&self) -> usize {
        self.engine.free_bytes()
    }

    fn set_need(&self, key_len: usize, value_len: usize, expiry: SetExpiry) -> usize {
        self.engine.set_need(key_len, value_len, expiry)
    }

    fn set_expiry_need(&self, key: &[u8], expiry: SetExpiry, now_ms: u64) -> usize {
        self.engine.set_expiry_need(key, expiry, now_ms)
    }

    fn hash_set_need(&self, key: &[u8], pairs: &[(&[u8], &[u8])], now_ms: u64) -> usize {
        self.engine.hash_set_need(key, pairs, now_ms)
    }

    fn set_add_need(&self, key: &[u8], members: &[&[u8]], now_ms: u64) -> usize {
        self.engine.set_add_need(key, members, now_ms)
    }

    fn hash_changes_need(&self, key: &[u8], pairs: &[(&[u8], &[u8])], now_ms: u64) -> usize {
        self.engine.hash_changes_need(key, pairs, now_ms)
    }

    fn set_changes_need(&self, key: &[u8], members: &[&[u8]], now_ms: u64) -> usize {
        self.engine.set_changes_need(key, members, now_ms)
    }

    fn list_push_need(&self, key: &[u8], end: End, elements: &[&[u8]], now_ms: u64) -> usize {
        self.engine.list_push_need(key, end, elements, now_ms)
    }

    fn list_changes_need(&self, key: &[u8], elements: &[&[u8]], now_ms: u64) -> usize {
        self.engine.list_changes_need(key, elements, now_ms)
    }

    fn sorted_add_need(&self, key: &[u8], members: &[(&[u8], Option<f64>)], now_ms: u64) -> usize {
        self.engine.sorted_add_need(key, members, now_ms)
    }

    fn sorted_changes_need(
        &self,
        key: &[u8],
        members: &[(&[u8], Option<f64>)],
        now_ms: u64,
    ) -> usize {
        self.engine.sorted_changes_need(key, members, now_ms)
    }

    fn begin_snapshot(&mut self, generation: u64, now_ms: u64) {
        if self.ask_own_snapshot(generation) {
            return;
        }
        let failed = ShardOutcome {
            generation,
            file: None,
        };
        if self.saving.is_some() || self.dir.is_none() || self.engine.snapshot_active() {
            // Cannot happen: the server takes one snapshot at a time, and
            // only with a directory.
            debug_assert!(false, "snapshot {generation} cannot be started");
            self.outcome = Some(failed);
            return;
        }
        self.start_saving(
            generation,
            now_ms,
            shard_file_name(generation, self.id),
            None,
        );
    }
}

#[cfg(test)]
mod tests {
    use shardcoredb_storage::EvictionPolicy;

    use super::*;

    const MIB: usize = 1 << 20;

    /// A shard of its own, without a directory. `None` where io_uring is
    /// not available.
    fn shard(engine: Engine) -> Option<Shard> {
        let ring = match IoUring::new(8) {
            Ok(ring) => ring,
            Err(error) => {
                assert!(
                    std::env::var_os("SHARDCOREDB_REQUIRE_IO_URING").is_none(),
                    "io_uring is not available: {error}"
                );
                return None;
            }
        };
        Some(Shard::new(engine, ring, 0, 1, None))
    }

    /// The store of a replicated shard holds every write of its log,
    /// whatever its limit and whatever policy it was given: no write, no
    /// step of the cleaner and no step of the sweep evicts.
    #[test]
    fn a_store_that_applies_writes_evicts_nothing() {
        for policy in EvictionPolicy::ALL {
            let mut engine = Engine::with_memory_limit(8 * MIB);
            engine.set_eviction(policy);
            let Some(mut shard) = shard(engine) else {
                return;
            };
            shard.apply_writes();
            let value = [7; 1_000];
            let options = SetOptions::new().expire_at(1 << 40);
            // Three times the limit, every key with a deadline.
            let count = 24_000u32;
            for i in 0..count {
                let key = i.to_le_bytes();
                assert_eq!(shard.set(&key, &value, options, 1), Ok(SetOutcome::Stored));
                if i % 16 == 0 {
                    // Written anew, with nothing to make room with.
                    assert_eq!(shard.set_expiry(&key, SetExpiry::Never, 1), Ok(true));
                    shard.clean(64 * 1024, 1);
                    shard.sweep(1_024, 1);
                }
            }
            assert!(shard.engine.over_limit());
            assert_eq!(shard.len(), count as usize);
            for i in 0..count {
                assert_eq!(shard.peek(&i.to_le_bytes(), 1), Some(&value[..]));
            }
            assert_eq!(shard.eviction_stats(), EvictionStats::default());
            assert_eq!(shard.engine.evictable_bytes(), 0);
            assert!(!shard.exhausted());
        }
    }

    /// A shard with `keys` keys, and a snapshot of it that has just begun,
    /// in a directory of its own.
    fn saving(name: &str, keys: usize) -> Option<(Shard, PathBuf)> {
        let path =
            std::env::temp_dir().join(format!("scdb-persist-test-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        let dir = Arc::new(SnapshotDir::open(&path).unwrap());
        let mut shard = shard(Engine::new())?;
        shard.dir = Some(dir);
        for key in 0..keys {
            let key = format!("key:{key}");
            shard
                .set(key.as_bytes(), b"value", SetOptions::default(), 1)
                .unwrap();
        }
        shard.begin_snapshot(1, 1);
        Some((shard, path))
    }

    /// A step in which the thread lost its processor for a minute keeps the
    /// walk waiting for a moment, not for forty minutes.
    #[test]
    fn a_step_that_lost_the_processor_is_not_paid_forty_times() {
        let Some((mut shard, path)) = saving("charge", 10) else {
            return;
        };
        let saving = shard.saving.as_mut().unwrap();
        let begun = saving.begun;
        saving.charge(Duration::from_millis(2));
        assert_eq!(saving.walk_delay(begun), Duration::from_millis(80));
        saving.charge(Duration::from_secs(60));
        assert_eq!(saving.walk_delay(begun), Duration::from_millis(280));
        fs::remove_dir_all(path).unwrap();
    }

    /// Whatever the walk has been charged with while the thread was busy:
    /// once no client talks to it, the thread finds that out at once, and
    /// the snapshot ends as fast as the disk allows.
    #[test]
    fn a_snapshot_ends_when_the_clients_are_gone() {
        let Some((mut shard, path)) = saving("idle", 100_000) else {
            return;
        };
        shard.note_iteration(false, true);
        shard.saving.as_mut().unwrap().walk_time = Duration::from_secs(3_600);
        let mut slept = 0;
        while shard.take_outcome().is_none() {
            if !shard.busy() {
                // The event loop: it sleeps until something completes, or
                // for as long as the snapshot allows.
                match shard.snapshot_wait() {
                    Some(wait) => {
                        assert!(wait <= IDLE_AFTER, "the thread sleeps for {wait:?}");
                        slept += 1;
                        assert!(slept < 1_000, "the walk does not go on");
                        std::thread::sleep(wait);
                        shard.ring.submit().unwrap();
                    }
                    None => {
                        shard.ring.submit_and_wait(1).unwrap();
                    }
                }
                shard.reap();
                shard.note_iteration(true, false);
            }
            shard.tick();
        }
        assert!(slept > 0, "the walk never had to wait");
        fs::remove_dir_all(path).unwrap();
    }
}
