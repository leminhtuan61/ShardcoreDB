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
//! event loop like any other. The operations on one file form a [`Job`]: a
//! queue of steps of which one at a time is in the kernel.
//!
//! ```text
//! create "snapshot-<generation>-<shard>.scdb.tmp"
//! write   header + first block
//! write   block                     as long as the engine produces records
//! write   last block + end marker
//! fsync
//! rename  to "snapshot-<generation>-<shard>.scdb"
//! ```
//!
//! Each [`tick`](Shard::tick) lets the engine serialize about one index
//! segment ([`STEP_SLOTS`]) into its buffer and, when no write is under
//! way, hands the buffer to the kernel as the next block. So the snapshot
//! advances by a bounded amount of work per loop iteration, and blocks are
//! as large as what was serialized while the previous write was in flight.
//!
//! When every shard has its file, the thread that coordinates the snapshot
//! writes the manifest the same way (create, write, fsync, rename, fsync of
//! the directory) and then removes the files of the previous snapshot; see
//! [`snapshot`](crate::snapshot) for why the rename of the manifest is the
//! commit.
//!
//! # Memory
//!
//! The engine serializes a segment before a write changes it for the first
//! time during a snapshot. Under a write load that touches segments faster
//! than the disk takes them, the serialized records would pile up without
//! limit. They do not, because every operation on the store first checks
//! the engine's buffer, and if it holds more than [`BUFFER_LIMIT`] bytes the
//! thread waits, right there, for the write in flight to complete and
//! starts the next one with the buffer. The wait is on the io_uring, so
//! completions for connections that arrive in the meantime are kept for the
//! event loop, but nothing else is served by this thread while it lasts:
//! writers are slowed down to the speed of the disk instead of the memory
//! growing. The memory a snapshot needs on top of the store is therefore
//! bounded by two buffers (one being filled, one being written), each of at
//! most [`BUFFER_LIMIT`] plus the records of the segments one operation or
//! one step touches, whatever the size of the store.

use std::collections::VecDeque;
use std::ffi::CString;
use std::fs::{self, File};
use std::io;
use std::mem;
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use io_uring::{IoUring, opcode, squeue, types};
use shardcoredb_storage::{
    CleanerStats, Engine, KeyExpiry, LogStats, SetExpiry, SetOptions, SetOutcome, ShardStore,
    SnapshotProgress, StoreError, Sweep,
};

use crate::dispatch::{FinishedSave, SHARD_SEED, ServerStore, ShardOutcome};
use crate::snapshot::{
    self, BLOCK_HEADER_LEN, MANIFEST_NAME, Manifest, ShardFile, ShardHeader, TMP_SUFFIX,
    shard_file_name,
};

/// The operation, in the high half of `user_data`, of requests that belong
/// to a [`Job`]; the low half says which one.
pub(crate) const OP_FILE: u64 = 4;
/// The job that writes this shard's file.
const JOB_SHARD: u32 = 0;
/// The job that commits a snapshot, or cleans up after one that failed.
const JOB_COMMIT: u32 = 1;

/// Slots of the index one [`Shard::tick`] serializes: one segment of full
/// size, or a few smaller ones. A segment holds at most 3584 keys, so this
/// bounds what a tick adds to an iteration of the event loop to copying
/// that many keys and values.
const STEP_SLOTS: usize = 4096;

/// The engine's buffer is not filled beyond this by the walk, and an
/// operation that finds more than this in it waits for the disk first.
const BUFFER_LIMIT: usize = 1 << 20;

/// Bytes of the log one step of the cleaner looks at when a write has found
/// the log full and waits for room (see `Shard::make_room`): the same as a
/// step of the event loop.
const ROOM_STEP_BYTES: usize = 64 * 1024;

/// Most bytes passed to one write request; the kernel refuses more than
/// `i32::MAX`.
const MAX_WRITE: usize = 1 << 30;

fn user_data(job: u32) -> u64 {
    (OP_FILE << 32) | u64::from(job)
}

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

/// One file operation. Names are relative to the snapshot directory.
#[derive(Debug)]
enum Step {
    /// Creates (or empties) a file and makes it the job's file.
    Create(CString),
    /// Appends to the job's file.
    Write(Vec<u8>),
    /// Syncs the job's file.
    Sync,
    Rename(CString, CString),
    /// Syncs the directory, which makes renames in it durable.
    SyncDir,
    /// Removes a file. Failing to is not an error: the file may not exist,
    /// and a file left behind is removed at the next start.
    Remove(CString),
}

/// A sequence of file operations, executed one at a time through the ring.
#[derive(Debug, Default)]
struct Job {
    steps: VecDeque<Step>,
    /// The step in the kernel. The request points into it, so it stays here,
    /// untouched, until its completion has arrived.
    current: Option<Step>,
    file: Option<File>,
    /// Where the next write goes in the file.
    offset: u64,
    /// How much of the `Write` in `current` earlier requests have written.
    written: usize,
    /// Steps completed.
    done: usize,
    /// The first error. Once set, no further step is started.
    error: Option<io::Error>,
}

impl Job {
    /// `true` if nothing is in the kernel and nothing is queued.
    fn is_idle(&self) -> bool {
        self.current.is_none() && self.steps.is_empty()
    }

    /// The request for the next step, if one can be started now. The step
    /// becomes `current`.
    fn next_entry(&mut self, dir: RawFd) -> Option<squeue::Entry> {
        if self.current.is_some() || self.error.is_some() {
            return None;
        }
        let step = self.steps.pop_front()?;
        let dir = types::Fd(dir);
        let file = self.file.as_ref().map(|file| types::Fd(file.as_raw_fd()));
        let entry = match (&step, file) {
            (Step::Create(name), _) => opcode::OpenAt::new(dir, name.as_ptr())
                .flags(libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC | libc::O_CLOEXEC)
                .mode(0o644)
                .build(),
            (Step::Write(buffer), Some(file)) => {
                let rest = &buffer[self.written..];
                let len = rest.len().min(MAX_WRITE) as u32;
                opcode::Write::new(file, rest.as_ptr(), len)
                    .offset(self.offset)
                    .build()
            }
            (Step::Sync, Some(file)) => opcode::Fsync::new(file).build(),
            (Step::Rename(from, to), _) => {
                opcode::RenameAt::new(dir, from.as_ptr(), dir, to.as_ptr()).build()
            }
            (Step::SyncDir, _) => opcode::Fsync::new(dir).build(),
            (Step::Remove(name), _) => opcode::UnlinkAt::new(dir, name.as_ptr()).build(),
            (Step::Write(_) | Step::Sync, None) => {
                self.fail(io::Error::other("no file has been created"));
                return None;
            }
        };
        // Moving the step does not move the heap memory the request points
        // to (the bytes of a name or of a buffer).
        self.current = Some(step);
        Some(entry)
    }

    /// The request built by [`next_entry`](Self::next_entry) never reached
    /// the kernel.
    fn not_submitted(&mut self, error: io::Error) {
        self.current = None;
        self.fail(error);
    }

    fn fail(&mut self, error: io::Error) {
        self.steps.clear();
        self.file = None;
        self.error.get_or_insert(error);
    }

    /// Handles the completion of the current step. Returns the buffer of a
    /// write that is now complete, for reuse.
    fn complete(&mut self, result: i32) -> Option<Vec<u8>> {
        let step = self.current.take()?;
        let error = || io::Error::from_raw_os_error(-result);
        match step {
            Step::Write(buffer) => {
                if result < 0 {
                    if matches!(-result, libc::EINTR | libc::EAGAIN) {
                        self.steps.push_front(Step::Write(buffer));
                    } else {
                        self.fail(error());
                    }
                    return None;
                }
                if result == 0 {
                    self.fail(io::ErrorKind::WriteZero.into());
                    return None;
                }
                self.written += result as usize;
                self.offset += result as u64;
                if self.written < buffer.len() {
                    // A short write: go on where it stopped.
                    self.steps.push_front(Step::Write(buffer));
                    return None;
                }
                self.written = 0;
                self.done += 1;
                return Some(buffer);
            }
            Step::Create(_) if result >= 0 => {
                // SAFETY: `result` is a file descriptor the kernel just
                // opened for this request; nothing else owns it.
                self.file = Some(unsafe { File::from_raw_fd(result) });
            }
            Step::Remove(_) => {}
            _ if result < 0 => {
                self.fail(error());
                return None;
            }
            _ => {}
        }
        self.done += 1;
        None
    }
}

impl Drop for Job {
    fn drop(&mut self) {
        // The kernel may still read the memory of a request in flight (the
        // ring is torn down asynchronously): leak it rather than free it.
        if let Some(step) = self.current.take() {
            mem::forget(step);
        }
    }
}

fn c_name(name: &str) -> CString {
    CString::new(name).expect("file names have no NUL bytes")
}

/// The snapshot file of this shard, being written.
#[derive(Debug)]
struct Saving {
    generation: u64,
    job: Job,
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
}

/// The last steps of a snapshot, on the thread that coordinates it.
#[derive(Debug)]
struct Commit {
    job: Job,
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
    saving: Option<Saving>,
    /// How writing this shard's file ended, until the event loop takes it.
    outcome: Option<ShardOutcome>,
    commit: Option<Commit>,
    /// How the commit ended, until the event loop takes it: the number of
    /// keys of the snapshot, or `None` if it failed.
    committed: Option<Option<u64>>,
    /// A buffer to give the engine in exchange for a full one.
    spare: Vec<u8>,
    /// How often an operation waited for a write; see `wait_for_room`.
    waits: u64,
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
            saving: None,
            outcome: None,
            commit: None,
            committed: None,
            spare: Vec::new(),
            waits: 0,
        }
    }

    /// Takes all available completions out of the ring. Those of file
    /// operations are handled here and now; the others are appended to
    /// [`completions`](Self::completions) for the event loop.
    pub fn reap(&mut self) {
        // Each job has at most one request in the kernel.
        let mut files = [(0u32, 0i32); 2];
        let mut count = 0;
        for cqe in self.ring.completion() {
            let user_data = cqe.user_data();
            if user_data >> 32 == OP_FILE && count < files.len() {
                files[count] = (user_data as u32, cqe.result());
                count += 1;
            } else {
                self.completions
                    .push((user_data, cqe.result(), cqe.flags()));
            }
        }
        for &(job, result) in &files[..count] {
            let job = match job {
                JOB_SHARD => self.saving.as_mut().map(|saving| &mut saving.job),
                _ => self.commit.as_mut().map(|commit| &mut commit.job),
            };
            let buffer = job.and_then(|job| job.complete(result));
            if let Some(mut buffer) = buffer
                && self.spare.capacity() == 0
            {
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
        let job = match which {
            JOB_SHARD => self.saving.as_mut().map(|saving| &mut saving.job),
            _ => self.commit.as_mut().map(|commit| &mut commit.job),
        };
        let Some(entry) = job.and_then(|job| job.next_entry(dir)) else {
            return;
        };
        // SAFETY: the request refers to the directory, which is open for as
        // long as this shard exists, to the job's file, which is only closed
        // when the job has no request in flight, and to memory of the step
        // that is now the job's `current`: the bytes of a file name or of a
        // write buffer. `current` is not touched until the completion of
        // this request has been reaped (`Job::complete`), and a job that is
        // dropped with a request in flight leaks it.
        let pushed = unsafe { self.push(entry.user_data(user_data(which))) };
        if let Err(error) = pushed {
            let job = match which {
                JOB_SHARD => self.saving.as_mut().map(|saving| &mut saving.job),
                _ => self.commit.as_mut().map(|commit| &mut commit.job),
            };
            if let Some(job) = job {
                job.not_submitted(error);
            }
        }
    }

    /// Takes the engine's buffer and queues it as the next write: the block
    /// it holds, and with `last` the end marker, the sync and the rename.
    fn flush(&mut self, last: bool) {
        let Some(saving) = &mut self.saving else {
            return;
        };
        let mut buffer = mem::take(&mut self.spare);
        buffer.clear();
        if !last {
            snapshot::begin_block(&mut buffer);
        }
        self.engine.snapshot_swap_buffer(&mut buffer);
        let block = snapshot::seal_block(&mut buffer, saving.block_at, saving.blocks);
        saving.blocks += u64::from(block);
        saving.block_at = 0;
        if last {
            saving.records = self.engine.snapshot_records();
            snapshot::end_marker(
                &mut buffer,
                saving.generation,
                saving.blocks,
                saving.records,
            );
            self.engine.snapshot_end();
        }
        saving.len += buffer.len() as u64;
        if !buffer.is_empty() {
            saving.job.steps.push_back(Step::Write(buffer));
        }
        if last {
            let tmp = format!("{}{TMP_SUFFIX}", saving.name);
            saving.job.steps.push_back(Step::Sync);
            saving
                .job
                .steps
                .push_back(Step::Rename(c_name(&tmp), c_name(&saving.name)));
            saving.sealed = true;
        }
    }

    /// Gives up the snapshot file being written and records the failure.
    /// Only called when the job has no request in flight.
    fn fail_saving(&mut self) {
        let Some(mut saving) = self.saving.take() else {
            return;
        };
        self.engine.snapshot_end();
        self.spare = Vec::new();
        let error = saving
            .job
            .error
            .take()
            .unwrap_or_else(|| io::Error::other("unknown error"));
        eprintln!(
            "shardcoredb: thread {}: cannot write the snapshot file {}: {error}",
            self.id, saving.name
        );
        self.outcome = Some(ShardOutcome {
            generation: saving.generation,
            file: None,
        });
    }

    /// Called before every operation on the engine: keeps the snapshot
    /// buffer from growing beyond [`BUFFER_LIMIT`] by more than what one
    /// operation adds.
    #[inline]
    fn relieve(&mut self) {
        if self.engine.snapshot_buffered() > BUFFER_LIMIT {
            self.wait_for_room();
        }
    }

    /// A write found no room in the log. If the log holds garbage that the
    /// cleaner has not got to yet, there is room after all: runs the
    /// cleaner, here and now, until it has released a segment. Returns
    /// `true` if it has, and the write is worth trying again; `false` if
    /// there is nothing left to reclaim, and the shard is full (of what
    /// exactly, see [`Engine::room_pending`]).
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
    ///
    /// With a snapshot in progress a step can wait for the disk
    /// ([`wait_for_room`](Self::wait_for_room)), which returns when the
    /// write in flight completes or fails.
    #[cold]
    fn make_room(&mut self, now_ms: u64) -> bool {
        loop {
            if !self.engine.room_pending(now_ms) {
                return false;
            }
            // A step can add an index segment's worth of records to the
            // buffer of a snapshot in progress.
            self.relieve();
            if self.engine.clean(ROOM_STEP_BYTES, now_ms).segments_freed > 0 {
                return true;
            }
        }
    }

    /// Waits until the buffer can be handed to the kernel, and hands it
    /// over. See *Memory* in the module documentation.
    #[cold]
    fn wait_for_room(&mut self) {
        self.waits += 1;
        loop {
            let Some(saving) = &self.saving else {
                // No file to write to: nothing can be done with the buffer.
                self.engine.snapshot_end();
                return;
            };
            if saving.job.error.is_some() {
                // The file is lost; `tick` reports it once the job has
                // nothing in flight. The records are of no use any more.
                self.engine.snapshot_end();
                return;
            }
            if saving.job.is_idle() {
                self.flush(false);
                self.start_next(JOB_SHARD);
                return;
            }
            self.start_next(JOB_SHARD);
            match self.ring.submit_and_wait(1) {
                Ok(_) => {}
                Err(error) if is_retryable(&error) => {}
                Err(error) => {
                    // The ring itself failed; the event loop will find out
                    // and stop the server.
                    if let Some(saving) = &mut self.saving {
                        saving.job.error.get_or_insert(error);
                    }
                }
            }
            self.reap();
        }
    }

    /// One step of the snapshot in progress, if there is one: lets the
    /// engine serialize some more, starts the next file operation, and
    /// notices when a file is complete. Called once per iteration of the
    /// event loop.
    pub fn tick(&mut self) {
        if let Some(saving) = &mut self.saving {
            if saving.job.error.is_some() {
                if saving.job.current.is_none() {
                    self.fail_saving();
                }
            } else {
                if !saving.walked && self.engine.snapshot_buffered() <= BUFFER_LIMIT {
                    saving.walked =
                        self.engine.snapshot_step(STEP_SLOTS) == SnapshotProgress::Complete;
                }
                if saving.job.is_idle() {
                    if saving.sealed {
                        self.outcome = Some(ShardOutcome {
                            generation: saving.generation,
                            file: Some(ShardFile {
                                len: saving.len,
                                records: saving.records,
                            }),
                        });
                        self.saving = None;
                        self.spare = Vec::new();
                    } else if saving.walked {
                        self.flush(true);
                    } else if self.engine.snapshot_buffered() > saving.block_at + BLOCK_HEADER_LEN {
                        self.flush(false);
                    }
                }
                self.start_next(JOB_SHARD);
            }
        }

        if let Some(commit) = &mut self.commit {
            if commit.job.error.is_some() && commit.job.current.is_none() {
                let error = commit.job.error.take();
                eprintln!(
                    "shardcoredb: cannot commit snapshot {}: {}",
                    commit.generation,
                    error.map_or_else(String::new, |error| error.to_string())
                );
                if commit.keys.is_some() && commit.job.done < COMMIT_STEPS {
                    // The manifest was not replaced, so the previous
                    // snapshot is still the current one: remove the files of
                    // this one.
                    let generation = commit.generation;
                    self.commit = Some(self.cleanup_job(generation));
                } else {
                    // Either this was the cleanup, or the manifest is in
                    // place and only syncing the directory failed; then the
                    // files must stay, and the save is reported as failed
                    // because it may not survive a power failure.
                    self.commit = None;
                    self.committed = Some(None);
                }
            } else if commit.job.is_idle() {
                self.committed = Some(commit.keys);
                self.commit = None;
            }
            self.start_next(JOB_COMMIT);
        }
    }

    /// `true` if [`tick`](Self::tick) has something to do right now, without
    /// waiting for a completion: the event loop must not block.
    pub fn busy(&self) -> bool {
        let saving = self.saving.as_ref().is_some_and(|saving| {
            saving.job.current.is_none()
                || (saving.job.error.is_none()
                    && !saving.walked
                    && self.engine.snapshot_buffered() <= BUFFER_LIMIT)
        });
        let commit = self
            .commit
            .as_ref()
            .is_some_and(|commit| commit.job.current.is_none());
        saving || commit || self.outcome.is_some() || self.committed.is_some()
    }

    /// How writing this shard's snapshot file ended, once.
    pub fn take_outcome(&mut self) -> Option<ShardOutcome> {
        self.outcome.take()
    }

    /// A job that removes every file of a snapshot that failed.
    fn cleanup_job(&self, generation: u64) -> Commit {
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
        Commit {
            job,
            generation,
            keys: None,
        }
    }

    /// On the coordinating thread, when every shard has reported: makes the
    /// snapshot the current one by writing its manifest, and then removes
    /// the files of `previous` (generation and number of shards); or, if a
    /// shard failed, removes the files of this snapshot. The outcome is
    /// available from [`take_committed`](Self::take_committed) later.
    pub fn begin_commit(&mut self, finished: FinishedSave, previous: Option<(u64, usize)>) {
        let Some(files) = finished.files else {
            self.commit = Some(self.cleanup_job(finished.generation));
            return;
        };
        let manifest = Manifest {
            generation: finished.generation,
            seed: SHARD_SEED,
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
        self.commit = Some(Commit {
            job,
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
                Err(StoreError::OutOfMemory) if self.make_room(now_ms) => {}
                result => return result,
            }
        }
    }

    fn sweep(&mut self, budget: usize, now_ms: u64) -> Sweep {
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

impl ServerStore for Shard {
    fn used_memory(&self) -> usize {
        // The buffer being written is not the engine's any more, and the
        // spare one is not yet.
        let in_flight = |job: &Job| match &job.current {
            Some(Step::Write(buffer)) => buffer.capacity(),
            _ => 0,
        };
        self.engine.memory_usage().total()
            + self.spare.capacity()
            + self
                .saving
                .as_ref()
                .map_or(0, |saving| in_flight(&saving.job))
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
        // A cleaner step can add an index segment's worth of records to the
        // buffer of a snapshot in progress. It is background work, so while
        // the buffer is over its limit the step is skipped, not made to wait
        // for the disk like an operation of a client; the event loop comes
        // back to it once a write has completed.
        if self.engine.snapshot_buffered() > BUFFER_LIMIT {
            return false;
        }
        self.engine.clean(budget, now_ms).pending
    }

    fn begin_snapshot(&mut self, generation: u64, now_ms: u64) {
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
        self.engine.snapshot_begin(now_ms);
        // The first buffer starts with the file header; the engine appends
        // the records of the first block behind it.
        let mut buffer = mem::take(&mut self.spare);
        buffer.clear();
        ShardHeader {
            shard: self.id as u32,
            shards: self.shards as u32,
            seed: SHARD_SEED,
            generation,
            started_ms: now_ms,
        }
        .encode(&mut buffer);
        let block_at = buffer.len();
        snapshot::begin_block(&mut buffer);
        self.engine.snapshot_swap_buffer(&mut buffer);
        self.spare = buffer;

        let name = shard_file_name(generation, self.id);
        let mut job = Job::default();
        job.steps
            .push_back(Step::Create(c_name(&format!("{name}{TMP_SUFFIX}"))));
        self.saving = Some(Saving {
            generation,
            job,
            name,
            blocks: 0,
            block_at,
            walked: false,
            sealed: false,
            records: 0,
            len: 0,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs a job to its end against a fake kernel that completes every
    /// request with the result `kernel` gives for it.
    fn run(job: &mut Job, mut kernel: impl FnMut(&Step, usize) -> i32) -> Vec<String> {
        let mut log = Vec::new();
        while job.next_entry(-1).is_some() {
            let step = job.current.as_ref().unwrap();
            let rest = match step {
                Step::Write(buffer) => buffer.len() - job.written,
                _ => 0,
            };
            let result = kernel(step, rest);
            log.push(match step {
                Step::Create(name) => format!("create {}", name.to_str().unwrap()),
                Step::Write(_) => format!("write {rest} at {} -> {result}", job.offset),
                Step::Sync => "sync".to_owned(),
                Step::Rename(from, to) => {
                    format!("rename {} {}", from.to_str().unwrap(), to.to_str().unwrap())
                }
                Step::SyncDir => "syncdir".to_owned(),
                Step::Remove(name) => format!("remove {}", name.to_str().unwrap()),
            });
            if matches!(step, Step::Create(_)) && result >= 0 {
                // Stand in for the descriptor the kernel would return: a
                // real one, because the job owns and closes it.
                let file = File::open("/dev/null").unwrap();
                job.current = None;
                job.file = Some(file);
                job.done += 1;
            } else {
                job.complete(result);
            }
        }
        log
    }

    fn job(steps: Vec<Step>) -> Job {
        let mut job = Job::default();
        job.steps = steps.into();
        job
    }

    fn file_steps() -> Vec<Step> {
        vec![
            Step::Create(c_name("f.tmp")),
            Step::Write(vec![1; 100]),
            Step::Write(vec![2; 50]),
            Step::Sync,
            Step::Rename(c_name("f.tmp"), c_name("f")),
            Step::SyncDir,
            Step::Remove(c_name("old")),
        ]
    }

    #[test]
    fn steps_run_in_order() {
        let mut job = job(file_steps());
        let log = run(&mut job, |_, rest| rest as i32);
        assert_eq!(
            log,
            [
                "create f.tmp",
                "write 100 at 0 -> 100",
                "write 50 at 100 -> 50",
                "sync",
                "rename f.tmp f",
                "syncdir",
                "remove old",
            ]
        );
        assert!(job.is_idle() && job.error.is_none());
        assert_eq!((job.offset, job.done), (150, 7));
    }

    #[test]
    fn short_and_interrupted_writes_continue_where_they_stopped() {
        let mut job = job(file_steps());
        let mut calls = 0;
        let log = run(&mut job, |step, rest| {
            calls += 1;
            match step {
                Step::Write(_) if calls % 3 == 0 => -libc::EINTR,
                Step::Write(_) => rest.min(40) as i32,
                _ => 0,
            }
        });
        assert_eq!(
            log[1..7],
            [
                "write 100 at 0 -> 40",
                "write 60 at 40 -> -4",
                "write 60 at 40 -> 40",
                "write 20 at 80 -> 20",
                "write 50 at 100 -> -4",
                "write 50 at 100 -> 40",
            ]
        );
        assert!(job.is_idle() && job.error.is_none());
        assert_eq!((job.offset, job.done), (150, 7));
    }

    #[test]
    fn the_first_error_stops_the_job() {
        for failing in 0..6 {
            let mut job = job(file_steps());
            let mut calls = 0;
            let log = run(&mut job, |_, rest| {
                calls += 1;
                if calls == failing + 1 {
                    -libc::ENOSPC
                } else {
                    rest as i32
                }
            });
            assert_eq!(log.len(), failing + 1, "{log:?}");
            assert_eq!(
                job.error.as_ref().and_then(io::Error::raw_os_error),
                Some(libc::ENOSPC)
            );
            assert_eq!(job.done, failing);
            assert!(job.is_idle() && job.file.is_none());
        }
        // A write that writes nothing would never end.
        let mut job = job(file_steps());
        run(&mut job, |step, _| {
            i32::from(!matches!(step, Step::Write(_)))
        });
        assert_eq!(
            job.error.as_ref().map(io::Error::kind),
            Some(io::ErrorKind::WriteZero)
        );
    }

    #[test]
    fn a_file_that_cannot_be_removed_is_not_an_error() {
        let mut job = job(vec![Step::Remove(c_name("a")), Step::Remove(c_name("b"))]);
        let log = run(&mut job, |_, _| -libc::ENOENT);
        assert_eq!(log, ["remove a", "remove b"]);
        assert!(job.is_idle() && job.error.is_none());
    }
}
