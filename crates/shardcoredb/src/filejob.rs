//! File operations as requests on a thread's io_uring.
//!
//! Nothing here calls `open`, `write`, `fsync` or `rename`: every operation
//! on a file is a request on the io_uring of the thread that wants it, and
//! its completion arrives in that thread's event loop like any other.
//!
//! The operations on one file form a [`Job`]: a queue of [`Step`]s of which
//! one at a time is in the kernel, so they take effect in the order they
//! were queued. A thread keeps its jobs in a [`JobTable`]. The table gives
//! every request the `user_data` that leads its completion back to the job
//! ([`OP_FILE`] in the high half, the job's index in the low half), so any
//! number of jobs can have a request in the kernel at the same time.
//!
//! This module builds requests and handles their results; it does not own a
//! ring. Whoever submits a request built here has to keep to the rule in
//! [`JobTable::next_entry`].

use std::collections::VecDeque;
use std::ffi::CString;
use std::fs::File;
use std::io;
use std::mem;
use std::ops::{Index, IndexMut};
use std::os::fd::{AsRawFd, FromRawFd, RawFd};

use io_uring::{opcode, squeue, types};

/// The operation, in the high half of `user_data`, of requests that belong
/// to a [`Job`]; the low half is the job's index in its [`JobTable`].
pub(crate) const OP_FILE: u64 = 4;

/// Most bytes passed to one read or write request; the kernel refuses more
/// than `i32::MAX`.
const MAX_IO: usize = 1 << 30;

/// One file operation. Names are relative to the directory given to
/// [`JobTable::next_entry`].
#[derive(Debug)]
pub(crate) enum Step {
    /// Creates (or empties) a file, opens it for writing and makes it the
    /// job's file, with the job's position at its start.
    Create(CString),
    /// Opens an existing file for reading and makes it the job's file, with
    /// the job's position at its start.
    #[cfg_attr(not(test), allow(dead_code))]
    Open(CString),
    /// Opens an existing file for writing, without emptying it, and makes
    /// it the job's file, with the job's position at this offset: the next
    /// write goes there.
    #[cfg_attr(not(test), allow(dead_code))]
    Reopen(CString, u64),
    /// Reserves disk space for this many bytes from the start of the job's
    /// file, and makes the file at least that long: `fallocate` with mode 0.
    /// Writes into the reserved range then change neither the length of the
    /// file nor its block allocation, which is what lets a
    /// [`SyncData`](Self::SyncData) get away without writing metadata. Not
    /// every file system can do it; one that cannot fails the job.
    #[cfg_attr(not(test), allow(dead_code))]
    Fallocate(u64),
    /// Writes the buffer at the job's position in its file and moves the
    /// position behind it.
    Write(Vec<u8>),
    /// Reads from the job's position in its file, which moves along, until
    /// the buffer holds this many bytes more than it did or the file ends.
    /// The buffer comes back as [`Finished::Read`]; if it holds less than
    /// was asked for, the file ended there. Build it with [`Step::read`].
    #[cfg_attr(not(test), allow(dead_code))]
    Read(Vec<u8>, usize),
    /// Syncs the job's file, data and metadata: `fsync`.
    Sync,
    /// Syncs the data of the job's file, and of its metadata only what is
    /// needed to read that data back (the length, if it grew): `fdatasync`.
    #[cfg_attr(not(test), allow(dead_code))]
    SyncData,
    /// Starts writing back the job's file to the disk, without waiting for
    /// it: `sync_file_range` with `SYNC_FILE_RANGE_WRITE` over the whole
    /// file. Makes nothing durable by itself.
    StartWriteback,
    Rename(CString, CString),
    /// Syncs the directory, which makes renames in it durable.
    SyncDir,
    /// Removes a file. Failing to is not an error: the file may not exist,
    /// and a file left behind is removed at the next start.
    Remove(CString),
}

impl Step {
    /// What the step does, as one word: for the names of the places in
    /// [`killpoint`](crate::killpoint).
    pub fn name(&self) -> &'static str {
        match self {
            Self::Create(_) => "create",
            Self::Open(_) => "open",
            Self::Reopen(..) => "reopen",
            Self::Fallocate(_) => "fallocate",
            Self::Write(_) => "write",
            Self::Read(..) => "read",
            Self::Sync => "sync",
            Self::SyncData => "syncdata",
            Self::StartWriteback => "writeback",
            Self::Rename(..) => "rename",
            Self::SyncDir => "syncdir",
            Self::Remove(_) => "remove",
        }
    }

    /// A [`Read`](Self::Read) of up to `len` bytes into `buffer`, behind
    /// what it already holds.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn read(mut buffer: Vec<u8>, len: usize) -> Self {
        buffer.reserve(len);
        Self::Read(buffer, len)
    }
}

/// What the completion of a step hands back.
#[derive(Debug)]
pub(crate) enum Finished {
    /// The buffer of a [`Step::Write`] that is now complete, for reuse.
    Written(Vec<u8>),
    /// The buffer of a [`Step::Read`], with what was read appended.
    Read(#[cfg_attr(not(test), allow(dead_code))] Vec<u8>),
}

/// A sequence of file operations, executed one at a time through the ring.
#[derive(Debug, Default)]
pub(crate) struct Job {
    pub steps: VecDeque<Step>,
    /// The step in the kernel. The request points into it, so it stays here,
    /// untouched, until its completion has arrived.
    pub current: Option<Step>,
    file: Option<File>,
    /// Where the next write or read goes in the file.
    offset: u64,
    /// How much of the `Write` or `Read` in `current` earlier requests have
    /// transferred.
    transferred: usize,
    /// Steps completed.
    pub done: usize,
    /// The first error. Once set, no further step is started.
    pub error: Option<io::Error>,
}

impl Job {
    /// `true` if nothing is in the kernel and nothing is queued.
    pub fn is_idle(&self) -> bool {
        self.current.is_none() && self.steps.is_empty()
    }

    /// Moves the job's position in its file: the next read or write that is
    /// started goes to `offset`. Only for a job whose file is open and
    /// that has no request in the kernel: the completion of an open sets
    /// the position to the start of the file.
    #[cfg_attr(not(feature = "replication"), allow(dead_code))]
    pub fn seek(&mut self, offset: u64) {
        debug_assert!(self.current.is_none(), "a request is in the kernel");
        self.offset = offset;
    }

    /// The length of the job's file as the kernel has it now, or `None`
    /// if the job has no file open. Reads the file's entry in memory, not
    /// the disk.
    #[cfg_attr(not(feature = "replication"), allow(dead_code))]
    pub fn file_len(&self) -> Option<io::Result<u64>> {
        let file = self.file.as_ref()?;
        Some(file.metadata().map(|metadata| metadata.len()))
    }

    /// Memory held by the buffers of the writes queued or in the kernel.
    pub fn write_memory(&self) -> usize {
        self.current
            .iter()
            .chain(&self.steps)
            .map(|step| match step {
                Step::Write(buffer) => buffer.capacity(),
                _ => 0,
            })
            .sum()
    }

    /// The request for the next step, if one can be started now, without a
    /// `user_data`. The step becomes `current`. The rule of
    /// [`JobTable::next_entry`] applies to a request taken here as well.
    pub fn next_entry(&mut self, dir: RawFd) -> Option<squeue::Entry> {
        if self.current.is_some() || self.error.is_some() {
            return None;
        }
        let mut step = self.steps.pop_front()?;
        let dir = types::Fd(dir);
        let file = self.file.as_ref().map(|file| types::Fd(file.as_raw_fd()));
        let entry = match (&mut step, file) {
            (Step::Create(name), _) => opcode::OpenAt::new(dir, name.as_ptr())
                .flags(libc::O_WRONLY | libc::O_CREAT | libc::O_TRUNC | libc::O_CLOEXEC)
                .mode(0o644)
                .build(),
            (Step::Open(name), _) => opcode::OpenAt::new(dir, name.as_ptr())
                .flags(libc::O_RDONLY | libc::O_CLOEXEC)
                .build(),
            (Step::Reopen(name, _), _) => opcode::OpenAt::new(dir, name.as_ptr())
                .flags(libc::O_WRONLY | libc::O_CLOEXEC)
                .build(),
            (Step::Fallocate(len), Some(file)) => opcode::Fallocate::new(file, *len).build(),
            (Step::Write(buffer), Some(file)) => {
                let rest = &buffer[self.transferred..];
                let len = rest.len().min(MAX_IO) as u32;
                opcode::Write::new(file, rest.as_ptr(), len)
                    .offset(self.offset)
                    .build()
            }
            (Step::Read(buffer, len), Some(file)) => {
                let rest = len.saturating_sub(self.transferred);
                // `Step::read` has reserved the room; this is for a step
                // built by hand.
                buffer.reserve(rest);
                let room = buffer.spare_capacity_mut();
                let len = rest.min(MAX_IO) as u32;
                opcode::Read::new(file, room.as_mut_ptr().cast::<u8>(), len)
                    .offset(self.offset)
                    .build()
            }
            (Step::Sync, Some(file)) => opcode::Fsync::new(file).build(),
            (Step::SyncData, Some(file)) => opcode::Fsync::new(file)
                .flags(types::FsyncFlags::DATASYNC)
                .build(),
            (Step::StartWriteback, Some(file)) => opcode::SyncFileRange::new(file, 0)
                .flags(libc::SYNC_FILE_RANGE_WRITE)
                .build(),
            (Step::Rename(from, to), _) => {
                opcode::RenameAt::new(dir, from.as_ptr(), dir, to.as_ptr()).build()
            }
            (Step::SyncDir, _) => opcode::Fsync::new(dir).build(),
            (Step::Remove(name), _) => opcode::UnlinkAt::new(dir, name.as_ptr()).build(),
            (
                Step::Fallocate(_)
                | Step::Write(_)
                | Step::Read(..)
                | Step::Sync
                | Step::SyncData
                | Step::StartWriteback,
                None,
            ) => {
                self.fail(io::Error::other("no file has been opened"));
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
    pub fn not_submitted(&mut self, error: io::Error) {
        self.current = None;
        self.fail(error);
    }

    fn fail(&mut self, error: io::Error) {
        self.steps.clear();
        self.file = None;
        self.transferred = 0;
        self.error.get_or_insert(error);
    }

    /// Handles the completion of the current step. A step that was
    /// interrupted (`EINTR`) is started again, and so is a write, a read or
    /// a sync that ends with `EAGAIN`; any other error fails the job.
    ///
    /// A signal to the process is enough for an interruption: stopping and
    /// continuing it ends an `fallocate` on tmpfs with `EINTR`. That says
    /// nothing about the disk, and each step may be made twice:
    ///
    /// - a write or a read that moved bytes reports how many instead, and
    ///   goes on at an offset of its own;
    /// - a sync has not promised anything;
    /// - an open has not handed out a descriptor, and a file that is
    ///   created is cut to nothing again before anything is written to it;
    /// - reserving space that is reserved, and starting a writeback that
    ///   has started, change nothing;
    /// - a rename or a removal has not happened. If it had, the second
    ///   rename would fail the job for want of the file, and the second
    ///   removal would find nothing to do.
    pub fn complete(&mut self, result: i32) -> Option<Finished> {
        let step = self.current.take()?;
        let error = || io::Error::from_raw_os_error(-result);
        let interrupted = matches!(-result, libc::EINTR | libc::EAGAIN);
        match step {
            Step::Write(buffer) => {
                if result < 0 {
                    if interrupted {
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
                self.transferred += result as usize;
                self.offset += result as u64;
                if self.transferred < buffer.len() {
                    // A short write: go on where it stopped.
                    self.steps.push_front(Step::Write(buffer));
                    return None;
                }
                self.transferred = 0;
                self.done += 1;
                return Some(Finished::Written(buffer));
            }
            Step::Read(mut buffer, len) => {
                if result < 0 {
                    if interrupted {
                        self.steps.push_front(Step::Read(buffer, len));
                    } else {
                        self.fail(error());
                    }
                    return None;
                }
                let read = result as usize;
                if read > buffer.capacity() - buffer.len() {
                    self.fail(io::Error::other("a read returned more than was asked for"));
                    return None;
                }
                // SAFETY: the request asked for no more bytes than the
                // buffer has room for behind its contents, at that address,
                // and the kernel has written `read` of them; that they fit
                // was checked just above.
                unsafe { buffer.set_len(buffer.len() + read) };
                self.transferred += read;
                self.offset += read as u64;
                if read != 0 && self.transferred < len {
                    // A short read: go on where it stopped.
                    self.steps.push_front(Step::Read(buffer, len));
                    return None;
                }
                // Complete, or the file ends here.
                self.transferred = 0;
                self.done += 1;
                return Some(Finished::Read(buffer));
            }
            Step::Create(_) | Step::Open(_) if result >= 0 => {
                // SAFETY: `result` is a file descriptor the kernel just
                // opened for this request; nothing else owns it.
                self.file = Some(unsafe { File::from_raw_fd(result) });
                self.offset = 0;
            }
            Step::Reopen(_, offset) if result >= 0 => {
                // SAFETY: as above.
                self.file = Some(unsafe { File::from_raw_fd(result) });
                self.offset = offset;
            }
            Step::Sync | Step::SyncData | Step::SyncDir if interrupted => {
                // Nothing was promised yet; ask again.
                self.steps.push_front(step);
                return None;
            }
            _ if result == -libc::EINTR => {
                self.steps.push_front(step);
                return None;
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
        // The kernel may still use the memory of a request in flight (the
        // ring is torn down asynchronously): leak it rather than free it.
        if let Some(step) = self.current.take() {
            mem::forget(step);
        }
    }
}

/// The file jobs of one thread, by index. Every index always has a job; one
/// that is not in use is empty.
#[derive(Debug)]
pub(crate) struct JobTable<const N: usize> {
    jobs: [Job; N],
}

impl<const N: usize> JobTable<N> {
    pub fn new() -> Self {
        Self {
            jobs: std::array::from_fn(|_| Job::default()),
        }
    }

    /// Replaces job `id`. The job that was there is dropped: its file is
    /// closed, and a request it has in flight is left to itself, so do this
    /// only to a job that has none.
    pub fn set(&mut self, id: u32, job: Job) {
        self[id] = job;
    }

    /// Empties job `id`; see [`set`](Self::set).
    pub fn clear(&mut self, id: u32) {
        self.set(id, Job::default());
    }

    /// The request for the next step of job `id`, if it has one and none is
    /// under way, marked as that job's. File names are relative to `dir`.
    ///
    /// The request refers to `dir`, to the job's file, and to memory of the
    /// step, which is now the job's `current`: the bytes of a file name or
    /// of a buffer. Whoever submits it must keep `dir` open and leave
    /// `current` alone until its completion has been given to
    /// [`complete`](Self::complete). The job does its part: it closes its
    /// file only when it has no request in flight, and if it is dropped
    /// with one, it leaks the step. A request that could not be submitted
    /// is reported with [`Job::not_submitted`].
    pub fn next_entry(&mut self, id: u32, dir: RawFd) -> Option<squeue::Entry> {
        let entry = self[id].next_entry(dir)?;
        Some(entry.user_data((OP_FILE << 32) | u64::from(id)))
    }

    /// Handles the completion, with `result`, of the request in flight of
    /// the job named by the low half of the completion's `user_data`. A
    /// completion for a job that does not exist or has no request in flight
    /// is ignored.
    pub fn complete(&mut self, id: u32, result: i32) -> Option<Finished> {
        self.jobs.get_mut(id as usize)?.complete(result)
    }
}

impl<const N: usize> Index<u32> for JobTable<N> {
    type Output = Job;

    fn index(&self, id: u32) -> &Job {
        &self.jobs[id as usize]
    }
}

impl<const N: usize> IndexMut<u32> for JobTable<N> {
    fn index_mut(&mut self, id: u32) -> &mut Job {
        &mut self.jobs[id as usize]
    }
}

pub(crate) fn c_name(name: &str) -> CString {
    CString::new(name).expect("file names have no NUL bytes")
}

/// Submits what is queued in the ring of a test and waits for `want`
/// completions. A signal ends the wait early, also the two that stop and
/// continue the process: it is made again, as the event loop does.
#[cfg(test)]
pub(crate) fn wait_for(ring: &mut io_uring::IoUring, want: usize) {
    while let Err(error) = ring.submit_and_wait(want) {
        assert_eq!(error.raw_os_error(), Some(libc::EINTR), "{error}");
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::MetadataExt;
    use std::path::PathBuf;

    use io_uring::IoUring;

    use super::*;

    /// Runs a job to its end against a fake kernel that completes every
    /// request with the result `kernel` gives for it; a read that returns
    /// bytes returns 7s. Returns what was requested and what `complete`
    /// handed back.
    fn run(
        job: &mut Job,
        mut kernel: impl FnMut(&Step, usize) -> i32,
    ) -> (Vec<String>, Vec<Finished>) {
        let mut log = Vec::new();
        let mut finished = Vec::new();
        while job.next_entry(-1).is_some() {
            let transferred = job.transferred;
            let offset = job.offset;
            let step = job.current.as_mut().unwrap();
            let rest = match step {
                Step::Write(buffer) => buffer.len() - transferred,
                Step::Read(_, len) => *len - transferred,
                _ => 0,
            };
            let result = kernel(step, rest);
            log.push(match step {
                Step::Create(name) => format!("create {}", name.to_str().unwrap()),
                Step::Open(name) => format!("open {}", name.to_str().unwrap()),
                Step::Reopen(name, at) => format!("reopen {} at {at}", name.to_str().unwrap()),
                Step::Fallocate(len) => format!("fallocate {len}"),
                Step::Write(_) => format!("write {rest} at {offset} -> {result}"),
                Step::Read(..) => format!("read {rest} at {offset} -> {result}"),
                Step::Sync => "sync".to_owned(),
                Step::SyncData => "syncdata".to_owned(),
                Step::StartWriteback => "writeback".to_owned(),
                Step::Rename(from, to) => {
                    format!("rename {} {}", from.to_str().unwrap(), to.to_str().unwrap())
                }
                Step::SyncDir => "syncdir".to_owned(),
                Step::Remove(name) => format!("remove {}", name.to_str().unwrap()),
            });
            if let Step::Read(buffer, _) = step
                && result > 0
            {
                // What the kernel would have done.
                let room = buffer.spare_capacity_mut();
                for byte in &mut room[..(result as usize).min(rest)] {
                    byte.write(7);
                }
            }
            let opens = match step {
                Step::Create(_) | Step::Open(_) => Some(0),
                Step::Reopen(_, offset) => Some(*offset),
                _ => None,
            };
            if let Some(offset) = opens
                && result >= 0
            {
                // Stand in for the descriptor the kernel would return: a
                // real one, because the job owns and closes it.
                let file = File::open("/dev/null").unwrap();
                job.current = None;
                job.file = Some(file);
                job.offset = offset;
                job.done += 1;
            } else {
                finished.extend(job.complete(result));
            }
        }
        (log, finished)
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
            Step::StartWriteback,
            Step::Sync,
            Step::Rename(c_name("f.tmp"), c_name("f")),
            Step::SyncDir,
            Step::Remove(c_name("old")),
        ]
    }

    /// The steps of a file that is preallocated, written and synced without
    /// its metadata, and of reading one.
    fn log_steps() -> Vec<Step> {
        vec![
            Step::Create(c_name("log")),
            Step::Fallocate(4096),
            Step::Write(vec![1; 100]),
            Step::SyncData,
            Step::Open(c_name("log")),
            Step::read(Vec::new(), 100),
            Step::read(vec![9; 3], 50),
        ]
    }

    fn os_error(job: &Job) -> Option<i32> {
        job.error.as_ref().and_then(io::Error::raw_os_error)
    }

    #[test]
    fn steps_run_in_order() {
        let mut job = job(file_steps());
        let (log, finished) = run(&mut job, |_, rest| rest as i32);
        assert_eq!(
            log,
            [
                "create f.tmp",
                "write 100 at 0 -> 100",
                "write 50 at 100 -> 50",
                "writeback",
                "sync",
                "rename f.tmp f",
                "syncdir",
                "remove old",
            ]
        );
        assert!(job.is_idle() && job.error.is_none());
        assert_eq!((job.offset, job.done), (150, 8));
        // The buffers of the writes come back, in order.
        match &finished[..] {
            [Finished::Written(first), Finished::Written(second)] => {
                assert_eq!((first.len(), second.len()), (100, 50));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn short_and_interrupted_writes_continue_where_they_stopped() {
        let mut job = job(file_steps());
        let mut calls = 0;
        let (log, _) = run(&mut job, |step, rest| {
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
        assert_eq!((job.offset, job.done), (150, 8));
    }

    #[test]
    fn the_first_error_stops_the_job() {
        for failing in 0..7 {
            let mut job = job(file_steps());
            let mut calls = 0;
            let (log, _) = run(&mut job, |_, rest| {
                calls += 1;
                if calls == failing + 1 {
                    -libc::ENOSPC
                } else {
                    rest as i32
                }
            });
            assert_eq!(log.len(), failing + 1, "{log:?}");
            assert_eq!(os_error(&job), Some(libc::ENOSPC));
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
        let (log, _) = run(&mut job, |_, _| -libc::ENOENT);
        assert_eq!(log, ["remove a", "remove b"]);
        assert!(job.is_idle() && job.error.is_none());
    }

    #[test]
    fn preallocation_data_sync_and_reads_run_in_order() {
        let mut job = job(log_steps());
        let (log, finished) = run(&mut job, |_, rest| rest as i32);
        assert_eq!(
            log,
            [
                "create log",
                "fallocate 4096",
                "write 100 at 0 -> 100",
                "syncdata",
                "open log",
                // A file that has just been opened is read from its start.
                "read 100 at 0 -> 100",
                "read 50 at 100 -> 50",
            ]
        );
        assert!(job.is_idle() && job.error.is_none());
        assert_eq!((job.offset, job.done), (150, 7));
        match &finished[..] {
            [
                Finished::Written(_),
                Finished::Read(first),
                Finished::Read(second),
            ] => {
                assert_eq!(first, &[7; 100]);
                // What the buffer held stays in front of what was read.
                assert_eq!(second[..3], [9; 3]);
                assert_eq!(second[3..], [7; 50]);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_reopened_file_is_written_from_the_offset_given() {
        let mut job = job(vec![
            Step::Reopen(c_name("log"), 700),
            Step::Write(vec![1; 30]),
            Step::Write(vec![2; 20]),
        ]);
        let (log, _) = run(&mut job, |_, rest| rest as i32);
        assert_eq!(
            log,
            [
                "reopen log at 700",
                "write 30 at 700 -> 30",
                "write 20 at 730 -> 20"
            ]
        );
        assert!(job.is_idle() && job.error.is_none());
        assert_eq!((job.offset, job.done), (750, 3));
        // A file that cannot be opened fails the job.
        let mut job = self::job(vec![
            Step::Reopen(c_name("log"), 700),
            Step::Write(vec![1; 30]),
        ]);
        let (log, _) = run(&mut job, |_, _| -libc::ENOENT);
        assert_eq!(log.len(), 1);
        assert_eq!(os_error(&job), Some(libc::ENOENT));
    }

    #[test]
    fn an_interrupted_sync_is_asked_for_again() {
        let mut job = job(vec![
            Step::Create(c_name("f")),
            Step::Write(vec![1; 10]),
            Step::SyncData,
            Step::Sync,
            Step::SyncDir,
        ]);
        let mut calls = 0;
        let (log, _) = run(&mut job, |step, rest| {
            calls += 1;
            match step {
                Step::Sync | Step::SyncData | Step::SyncDir if calls % 2 == 1 => {
                    if calls % 4 == 1 {
                        -libc::EINTR
                    } else {
                        -libc::EAGAIN
                    }
                }
                _ => rest as i32,
            }
        });
        assert_eq!(
            log[2..],
            ["syncdata", "syncdata", "sync", "sync", "syncdir", "syncdir"]
        );
        assert!(job.is_idle() && job.error.is_none());
        assert_eq!(job.done, 5);
    }

    #[test]
    fn every_step_that_is_interrupted_is_made_again() {
        let mut steps = file_steps();
        steps.extend(log_steps());
        steps.push(Step::Reopen(c_name("log"), 700));
        let count = steps.len();
        let mut plain = job(steps);
        let (made, _) = run(&mut plain, |_, rest| rest as i32);
        assert_eq!(made.len(), count);

        let mut steps = file_steps();
        steps.extend(log_steps());
        steps.push(Step::Reopen(c_name("log"), 700));
        let mut job = job(steps);
        let mut calls = 0;
        let (log, _) = run(&mut job, |_, rest| {
            calls += 1;
            if calls % 2 == 1 {
                -libc::EINTR
            } else {
                rest as i32
            }
        });
        assert!(job.is_idle() && job.error.is_none(), "{:?}", job.error);
        assert_eq!((job.offset, job.done), (700, count));
        // Each step twice, the second time with what it gives undisturbed.
        assert_eq!(log.len(), 2 * count, "{log:?}");
        for (pair, made) in log.chunks(2).zip(&made) {
            let what = |line: &str| line.split(" -> ").next().unwrap().to_owned();
            assert_eq!(what(&pair[0]), what(made));
            assert_eq!(pair[1], *made);
        }
    }

    #[test]
    fn short_and_interrupted_reads_continue_where_they_stopped() {
        let mut job = job(vec![
            Step::Open(c_name("f")),
            Step::read(vec![9; 2], 100),
            Step::read(Vec::new(), 50),
        ]);
        let mut calls = 0;
        let (log, finished) = run(&mut job, |step, rest| {
            calls += 1;
            match step {
                Step::Read(..) if calls % 3 == 0 => -libc::EINTR,
                Step::Read(..) => rest.min(40) as i32,
                _ => 0,
            }
        });
        assert_eq!(
            log[1..],
            [
                "read 100 at 0 -> 40",
                "read 60 at 40 -> -4",
                "read 60 at 40 -> 40",
                "read 20 at 80 -> 20",
                "read 50 at 100 -> -4",
                "read 50 at 100 -> 40",
                "read 10 at 140 -> 10",
            ]
        );
        assert!(job.is_idle() && job.error.is_none());
        assert_eq!((job.offset, job.done), (150, 3));
        match &finished[..] {
            [Finished::Read(first), Finished::Read(second)] => {
                assert_eq!(first[..2], [9; 2]);
                assert_eq!(first[2..], [7; 100]);
                assert_eq!(second, &[7; 50]);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_read_stops_at_the_end_of_the_file() {
        // The file holds 130 bytes.
        let mut left = 130usize;
        let mut job = job(vec![
            Step::Open(c_name("f")),
            Step::read(Vec::new(), 100),
            Step::read(Vec::new(), 100),
            Step::read(Vec::new(), 100),
        ]);
        let (log, finished) = run(&mut job, |step, rest| match step {
            Step::Read(..) => {
                let read = rest.min(left);
                left -= read;
                read as i32
            }
            _ => 0,
        });
        assert_eq!(
            log[1..],
            [
                "read 100 at 0 -> 100",
                "read 100 at 100 -> 30",
                // Only this tells a short read from the end of the file.
                "read 70 at 130 -> 0",
                "read 100 at 130 -> 0",
            ]
        );
        // Reading less than was asked for is not an error.
        assert!(job.is_idle() && job.error.is_none());
        assert_eq!((job.offset, job.done), (130, 4));
        let lens: Vec<usize> = finished
            .iter()
            .map(|finished| match finished {
                Finished::Read(buffer) => buffer.len(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(lens, [100, 30, 0]);
    }

    #[test]
    fn an_error_in_any_of_the_new_steps_stops_the_job() {
        for failing in 0..7 {
            let mut job = job(log_steps());
            let mut calls = 0;
            let (log, finished) = run(&mut job, |_, rest| {
                calls += 1;
                if calls == failing + 1 {
                    -libc::EIO
                } else {
                    rest as i32
                }
            });
            assert_eq!(log.len(), failing + 1, "{log:?}");
            assert_eq!(os_error(&job), Some(libc::EIO));
            assert_eq!(job.done, failing);
            assert!(job.is_idle() && job.file.is_none());
            // A read that failed hands nothing back.
            let read = finished
                .iter()
                .filter(|finished| matches!(finished, Finished::Read(_)))
                .count();
            assert_eq!(read, failing.saturating_sub(5));
        }
        // A result the request cannot have had is an error, not a buffer
        // that claims to hold more than it does.
        let mut job = job(vec![Step::Open(c_name("f")), Step::read(Vec::new(), 10)]);
        let capacity = match &job.steps[1] {
            Step::Read(buffer, _) => buffer.capacity(),
            _ => unreachable!(),
        };
        run(&mut job, |step, _| match step {
            Step::Read(..) => capacity as i32 + 1,
            _ => 0,
        });
        assert!(job.error.is_some());
    }

    /// The fields of a request as the kernel reads them (`struct
    /// io_uring_sqe`): the operation, the file, the offset, the address, the
    /// length and the flags of the operation.
    fn fields(entry: &squeue::Entry) -> (u8, i32, u64, u64, u32, u32) {
        assert_eq!(size_of::<squeue::Entry>(), 64);
        // SAFETY: an entry is 64 bytes of plain data.
        let bytes: [u8; 64] = unsafe { std::ptr::read(std::ptr::from_ref(entry).cast()) };
        let u32_at = |at: usize| u32::from_ne_bytes(bytes[at..at + 4].try_into().unwrap());
        let u64_at = |at: usize| u64::from_ne_bytes(bytes[at..at + 8].try_into().unwrap());
        (
            bytes[0],
            u32_at(4) as i32,
            u64_at(8),
            u64_at(16),
            u32_at(24),
            u32_at(28),
        )
    }

    #[test]
    fn the_requests_are_what_the_steps_say() {
        const DIR: RawFd = 1000;
        let mut job = job(vec![
            Step::Fallocate(1 << 26),
            Step::SyncData,
            Step::Sync,
            Step::StartWriteback,
            Step::read(vec![9; 5], 300),
            Step::SyncDir,
        ]);
        job.file = Some(File::open("/dev/null").unwrap());
        job.offset = 77;
        let fd = job.file.as_ref().unwrap().as_raw_fd();
        let next = |job: &mut Job| {
            let fields = fields(&job.next_entry(DIR).unwrap());
            job.current = None;
            fields
        };

        // fallocate(fd, 0, 0, len): the length travels in the address.
        assert_eq!(
            next(&mut job),
            (opcode::Fallocate::CODE, fd, 0, 1 << 26, 0, 0)
        );
        // A data sync is an fsync with the flag that makes it one, of the
        // whole file.
        let datasync = types::FsyncFlags::DATASYNC.bits();
        assert_ne!(datasync, 0);
        assert_eq!(next(&mut job), (opcode::Fsync::CODE, fd, 0, 0, 0, datasync));
        assert_eq!(next(&mut job), (opcode::Fsync::CODE, fd, 0, 0, 0, 0));
        assert_eq!(
            next(&mut job),
            (
                opcode::SyncFileRange::CODE,
                fd,
                0,
                0,
                0,
                libc::SYNC_FILE_RANGE_WRITE
            )
        );
        // A read goes behind what the buffer holds, at the job's position.
        let Some(Step::Read(buffer, _)) = job.steps.front() else {
            unreachable!()
        };
        let behind = buffer.as_ptr() as u64 + 5;
        assert_eq!(next(&mut job), (opcode::Read::CODE, fd, 77, behind, 300, 0));
        assert_eq!(next(&mut job), (opcode::Fsync::CODE, DIR, 0, 0, 0, 0));
    }

    #[test]
    fn steps_on_a_file_need_one() {
        let steps: [fn() -> Step; 6] = [
            || Step::Fallocate(4096),
            || Step::Write(vec![1; 10]),
            || Step::read(Vec::new(), 10),
            || Step::Sync,
            || Step::SyncData,
            || Step::StartWriteback,
        ];
        for step in steps {
            let mut job = job(vec![step(), Step::SyncDir]);
            let (log, _) = run(&mut job, |_, _| 0);
            assert!(log.is_empty(), "{log:?}");
            assert!(job.is_idle() && job.error.is_some());
        }
    }

    #[test]
    fn a_completion_goes_to_the_job_it_names() {
        let mut jobs = JobTable::<5>::new();
        for id in 0..5 {
            jobs[id].steps.push_back(Step::Remove(c_name("a")));
            jobs[id].steps.push_back(Step::SyncDir);
        }
        // Every job gets a request into the kernel, marked as its own.
        for id in 0..5 {
            let entry = jobs.next_entry(id, -1).unwrap();
            assert_eq!(
                entry.get_user_data(),
                (OP_FILE << 32) | u64::from(id),
                "job {id}"
            );
            // One at a time.
            assert!(jobs.next_entry(id, -1).is_none());
        }
        // The completions arrive in any order, all of them at once.
        for id in [3, 0, 4, 1, 2] {
            assert!(jobs.complete(id, 0).is_none());
            assert_eq!(jobs[id].done, 1);
        }
        // A job fails on its own.
        for id in 0..5 {
            jobs.next_entry(id, -1).unwrap();
        }
        jobs.complete(2, -libc::EIO);
        for id in 0..5 {
            assert_eq!(jobs[id].error.is_some(), id == 2, "job {id}");
        }
        // Completions for a job that is not in the table, and for one that
        // has nothing in flight, are ignored.
        assert!(jobs.complete(5, 0).is_none());
        assert!(jobs.complete(u32::MAX, 0).is_none());
        assert!(jobs.complete(2, 0).is_none());
        assert_eq!(jobs[2].done, 1);
        // A job that is replaced starts from nothing.
        jobs.complete(0, 0);
        jobs.clear(0);
        assert!(jobs[0].is_idle() && jobs[0].done == 0);
    }

    /// A directory of its own for a test, removed when the test ends.
    struct TestDir {
        path: PathBuf,
        handle: File,
    }

    impl TestDir {
        fn new(name: &str) -> Self {
            let path =
                std::env::temp_dir().join(format!("scdb-filejob-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            let handle = File::open(&path).unwrap();
            Self { path, handle }
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    /// Runs every job of the table to its end on a real ring, with the
    /// requests of all jobs in the kernel at the same time. Returns what
    /// the completions handed back, by job.
    fn drive<const N: usize>(dir: &TestDir, jobs: &mut JobTable<N>) -> Vec<Vec<Finished>> {
        let mut ring = IoUring::new(8).unwrap();
        let mut finished: Vec<Vec<Finished>> = (0..N).map(|_| Vec::new()).collect();
        loop {
            let mut in_flight = 0;
            for id in 0..N as u32 {
                if let Some(entry) = jobs.next_entry(id, dir.handle.as_raw_fd()) {
                    // SAFETY: the directory outlives the ring, and the job's
                    // `current` is left alone until the completion of the
                    // request has been reaped below.
                    unsafe { ring.submission().push(&entry).unwrap() };
                }
                in_flight += usize::from(jobs[id].current.is_some());
            }
            if in_flight == 0 {
                return finished;
            }
            wait_for(&mut ring, in_flight);
            let completions: Vec<(u64, i32)> = ring
                .completion()
                .map(|cqe| (cqe.user_data(), cqe.result()))
                .collect();
            assert_eq!(completions.len(), in_flight);
            for (user_data, result) in completions {
                assert_eq!(user_data >> 32, OP_FILE);
                let id = user_data as u32;
                finished[id as usize].extend(jobs.complete(id, result));
            }
        }
    }

    fn written(seed: u8, len: usize) -> Vec<u8> {
        (0..len).map(|at| seed.wrapping_add(at as u8)).collect()
    }

    #[test]
    fn jobs_do_their_work_on_real_files() {
        const FILES: usize = 4;
        const RESERVED: u64 = 1 << 20;
        let dir = TestDir::new("real");

        // More jobs than a snapshot needs, all at once: each preallocates
        // its file, writes two blocks and syncs the data.
        let mut jobs = JobTable::<FILES>::new();
        for id in 0..FILES as u32 {
            let seed = id as u8;
            jobs.set(
                id,
                job(vec![
                    Step::Create(c_name(&format!("log-{id}.tmp"))),
                    Step::Fallocate(RESERVED),
                    Step::Write(written(seed, 3000)),
                    Step::StartWriteback,
                    Step::Write(written(seed.wrapping_add(100), 5000)),
                    Step::SyncData,
                    Step::Rename(
                        c_name(&format!("log-{id}.tmp")),
                        c_name(&format!("log-{id}")),
                    ),
                    Step::SyncDir,
                ]),
            );
        }
        let finished = drive(&dir, &mut jobs);
        for id in 0..FILES as u32 {
            let job = &jobs[id];
            assert!(job.error.is_none(), "job {id}: {:?}", job.error);
            assert_eq!((job.done, job.offset), (8, 8000), "job {id}");
            assert_eq!(finished[id as usize].len(), 2, "job {id}");

            let seed = id as u8;
            let path = dir.path.join(format!("log-{id}"));
            // The file has the reserved length, the blocks at its start and
            // zeroes behind them.
            let bytes = fs::read(&path).unwrap();
            assert_eq!(bytes.len() as u64, RESERVED);
            assert_eq!(bytes[..3000], written(seed, 3000));
            assert_eq!(bytes[3000..8000], written(seed.wrapping_add(100), 5000));
            assert!(bytes[8000..].iter().all(|&byte| byte == 0));
            // And the space is reserved, not just the length set.
            assert!(fs::metadata(&path).unwrap().blocks() * 512 >= RESERVED);
            assert!(!dir.path.join(format!("log-{id}.tmp")).exists());
        }

        // Reading them back, again all at once: in pieces, into a buffer
        // that holds something already, and past the end of the file.
        for id in 0..FILES as u32 {
            jobs.set(
                id,
                job(vec![
                    Step::Open(c_name(&format!("log-{id}"))),
                    Step::read(Vec::new(), 3000),
                    Step::read(vec![0xEE; 4], 5000),
                    Step::read(Vec::new(), RESERVED as usize),
                    Step::read(Vec::new(), 100),
                ]),
            );
        }
        let finished = drive(&dir, &mut jobs);
        for id in 0..FILES as u32 {
            let job = &jobs[id];
            assert!(job.error.is_none(), "job {id}: {:?}", job.error);
            assert_eq!((job.done, job.offset), (5, RESERVED), "job {id}");
            let seed = id as u8;
            match &finished[id as usize][..] {
                [
                    Finished::Read(first),
                    Finished::Read(second),
                    Finished::Read(rest),
                    Finished::Read(end),
                ] => {
                    assert_eq!(first, &written(seed, 3000));
                    assert_eq!(second[..4], [0xEE; 4]);
                    assert_eq!(second[4..], written(seed.wrapping_add(100), 5000));
                    // The file ended before the buffer was full.
                    assert_eq!(rest.len() as u64, RESERVED - 8000);
                    assert!(rest.iter().all(|&byte| byte == 0));
                    assert!(end.is_empty());
                }
                other => panic!("job {id}: {} buffers", other.len()),
            }
        }
    }

    #[test]
    fn a_job_reads_the_file_it_wrote_from_the_start() {
        let dir = TestDir::new("reopen");
        let mut jobs = JobTable::<1>::new();
        jobs.set(
            0,
            job(vec![
                Step::Create(c_name("x")),
                Step::Write(written(1, 500)),
                Step::SyncData,
                // Opening a file puts the job's position at its start.
                Step::Open(c_name("x")),
                Step::read(Vec::new(), 200),
                Step::read(Vec::new(), 300),
            ]),
        );
        let finished = drive(&dir, &mut jobs);
        assert!(jobs[0].error.is_none(), "{:?}", jobs[0].error);
        assert_eq!((jobs[0].done, jobs[0].offset), (6, 500));
        match &finished[0][..] {
            [
                Finished::Written(_),
                Finished::Read(first),
                Finished::Read(second),
            ] => {
                assert_eq!(first, &written(1, 500)[..200]);
                assert_eq!(second, &written(1, 500)[200..]);
            }
            other => panic!("{} buffers", other.len()),
        }
    }

    #[test]
    fn errors_of_real_files_reach_the_job() {
        let dir = TestDir::new("errors");
        let mut jobs = JobTable::<3>::new();
        // A file that does not exist cannot be opened; one opened for
        // writing cannot be read; one opened for reading cannot be
        // preallocated. The steps behind the failure do not run.
        jobs.set(
            0,
            job(vec![
                Step::Open(c_name("missing")),
                Step::read(Vec::new(), 10),
            ]),
        );
        jobs.set(
            1,
            job(vec![
                Step::Create(c_name("a")),
                Step::Write(vec![1; 10]),
                Step::read(Vec::new(), 10),
                Step::Remove(c_name("a")),
            ]),
        );
        jobs.set(
            2,
            job(vec![
                Step::Create(c_name("b")),
                Step::Open(c_name("b")),
                Step::Fallocate(4096),
                Step::Remove(c_name("b")),
            ]),
        );
        let finished = drive(&dir, &mut jobs);
        assert_eq!(os_error(&jobs[0]), Some(libc::ENOENT));
        assert_eq!(jobs[0].done, 0);
        assert_eq!(os_error(&jobs[1]), Some(libc::EBADF));
        assert_eq!(jobs[1].done, 2);
        assert_eq!(os_error(&jobs[2]), Some(libc::EBADF));
        assert_eq!(jobs[2].done, 2);
        assert!(finished[0].is_empty() && finished[2].is_empty());
        assert!(matches!(finished[1][..], [Finished::Written(_)]));
        assert!(dir.path.join("a").exists() && dir.path.join("b").exists());
    }

    #[test]
    fn a_reopened_real_file_keeps_what_it_held() {
        let dir = TestDir::new("reopen-write");
        fs::write(dir.path.join("log"), written(3, 1000)).unwrap();
        let mut jobs = JobTable::<1>::new();
        jobs.set(
            0,
            job(vec![
                Step::Reopen(c_name("log"), 400),
                Step::Fallocate(4096),
                Step::Write(vec![0xAB; 100]),
                Step::SyncData,
            ]),
        );
        drive(&dir, &mut jobs);
        assert!(jobs[0].error.is_none(), "{:?}", jobs[0].error);
        let bytes = fs::read(dir.path.join("log")).unwrap();
        assert_eq!(bytes.len(), 4096);
        assert_eq!(bytes[..400], written(3, 1000)[..400]);
        assert_eq!(bytes[400..500], [0xAB; 100]);
        assert_eq!(bytes[500..1000], written(3, 1000)[500..]);
        assert!(bytes[1000..].iter().all(|&byte| byte == 0));
    }
}
