//! The snapshots of a shard that snapshots on its own: a shard whose writes
//! go through a replicated log, on a node where no thread coordinates a
//! snapshot of all shards and no manifest commits one.
//!
//! The directory of such a shard is its own directory under the data
//! directory, and its files are named after the log entry they include; see
//! [`shardsnap`](crate::shardsnap) for the names and for how a shard starts
//! from them.
//!
//! ```text
//! create "snap-<index>-<term>.scdb.tmp"
//! write   header + membership + first block
//! write   block                     as in a snapshot of the whole server
//! write   last block + end marker
//! fsync
//! rename  to "snap-<index>-<term>.scdb"
//! fsync   of the directory          the snapshot is durable: report it
//! unlink  the older snapshot files of the shard
//! ```
//!
//! [`Shard::begin_own_snapshot`] is called between two operations on the
//! shard, with the [`Mark`] the shard is at: the last log entry applied,
//! the members of its group and the time the log has been applied up to.
//! The file then holds the state of the shard at that entry, whatever is
//! applied while it is written. It is walked, paced and written like the
//! file of any snapshot ([`Shard::tick`]); what differs is the beginning of
//! the file (format version 3), its name, and how it ends:
//!
//! * **The shard commits its file itself.** The rename is followed by a
//!   sync of the directory. Only when that has completed is the snapshot
//!   reported ([`Shard::take_own_snapshot`]): from then on the log up to the
//!   mark is not needed to restore the shard, and the caller may drop it.
//! * **Older files go last.** The other snapshot files of the shard are
//!   removed after the report, never before the new file is durable, so at
//!   every moment the directory holds a complete snapshot that a restart
//!   finds. A file that could not be removed is removed after the next
//!   snapshot.
//! * **A failure costs nothing but the attempt.** If creating, writing or
//!   syncing the file or renaming it fails, the temporary file is removed,
//!   the files that were there stay, and the failure is reported with the
//!   mark; the shard can be told to snapshot again. If the rename succeeded
//!   and only the sync of the directory failed, the snapshot is reported as
//!   failed as well, because it may not survive a power failure, but the new
//!   file stays where it is: it is complete, and a restart may use it.
//! * **One at a time, and two per node.** A request while the shard is
//!   still writing a snapshot, or cleaning up after one, is refused
//!   ([`Refused::Busy`]). It is not remembered: the image is that of the
//!   moment of the request, so a request kept for later would be for a mark
//!   the shard has moved on from. A shard also needs one of the node's
//!   [`SnapshotSlots`] for the time it writes; if both are taken it is
//!   refused ([`Refused::NoSlot`]) and asks again later, with the mark it
//!   has then.
//!
//!
//! # The owner of the shard
//!
//! The thread's loop decides when a snapshot begins: when the shard's log
//! has grown long enough, and when `BGSAVE` or `SAVE` asks every shard for
//! one. The latter reaches the shard as it reaches the shard of a server
//! that stands alone, and is only kept here until the loop takes note of it
//! ([`Shard::take_snapshot_request`]): the snapshot has to begin at the end
//! of a log entry, which the loop knows and the shard does not.
//!
//! **The thread never waits for the disk.** A server that stands alone
//! makes an operation wait when the changes copied for the snapshot pile up
//! faster than the disk takes them. The thread of a replicated shard has a
//! log to write and other nodes to answer, so it must not: its loop asks
//! how much is waiting ([`Shard::snapshot_backlog`]) and stops applying
//! log entries while that is over the limit, which is what copies the
//! changes. The expiry sweep and the log cleaner, which change the store
//! as well, do nothing during that time.
//!
//! # Snapshots that travel
//!
//! A shard of a cluster also reads its snapshot files for other nodes and
//! writes nothing but its own; reading is a job on the ring like writing.
//! The shard has a number of *lanes* for that ([`Shard::add_lane`]), each
//! a file job of its own that the loop fills and looks at
//! ([`Shard::lane_queue`], [`Shard::lane`], [`Shard::lane_read`]). A lane
//! can be begun anew while its request is in the kernel
//! ([`Shard::lane_reset`]): the completion of that request carries the
//! generation of the job it was for and is not taken for the new one.

#![cfg_attr(not(feature = "replication"), allow(dead_code))]

use std::io;

use shardcoredb_storage::Engine;

#[cfg(feature = "replication")]
use super::JOB_LANE;
use super::{JOB_SHARD, Shard};
#[cfg(feature = "replication")]
use crate::filejob::{Finished, OP_FILE};
use crate::filejob::{Job, Step, c_name};
use crate::shardsnap::{Mark, SnapshotSlot, SnapshotSlots, file_name, position_of};
use crate::snapshot::{ShardFile, TMP_SUFFIX};

/// A snapshot of the shard that is durable.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Written {
    /// What it stands for, as it was given when the snapshot began.
    pub mark: Mark,
    /// The name of the file in the shard's directory.
    pub name: String,
    /// Length of the file in bytes.
    pub len: u64,
    /// Number of keys in it.
    pub records: u64,
}

/// A snapshot of the shard that could not be written.
#[derive(Debug)]
pub(crate) struct Failed {
    /// What it was to stand for.
    pub mark: Mark,
    pub error: io::Error,
}

/// Why a shard does not start a snapshot.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// The shard has not been set up to snapshot on its own
    /// ([`Shard::snapshot_on_its_own`]), or has no directory.
    NotSetUp,
    /// The shard is writing a snapshot or cleaning up after one, or the
    /// outcome of the last one has not been taken.
    Busy,
    /// As many shards of the node as may are writing a snapshot.
    NoSlot,
    /// The membership in the mark is not one a file can hold; this says
    /// what is wrong with it.
    Membership(String),
}

/// What a shard that snapshots on its own keeps for that.
#[derive(Debug)]
pub(super) struct Own {
    slots: SnapshotSlots,
    /// The finished snapshot files of the shard in its directory, as far as
    /// the shard knows: those found at start and those it has written.
    files: Vec<String>,
    /// The snapshot being written, with the slot it holds.
    writing: Option<(Mark, SnapshotSlot)>,
    /// Why the file being written was given up.
    error: Option<io::Error>,
    /// The shard's file job is removing files.
    clearing: bool,
    /// How the last snapshot ended, until the caller takes it.
    ended: Option<Result<Written, Failed>>,
    /// The generation of a snapshot of every shard (`BGSAVE`, `SAVE`) that
    /// this shard was asked to take part in, until the owner takes it.
    asked: Option<u64>,
    /// The store is being filled from a snapshot of another node: nothing
    /// else changes it.
    loading: bool,
}

/// A file job of a snapshot that travels between nodes; see *Snapshots
/// that travel* in the [module](self) documentation.
#[cfg(feature = "replication")]
#[derive(Debug, Default)]
pub(super) struct Lane {
    job: Job,
    /// Counts the jobs the lane has had; 24 bits of it are in the
    /// `user_data` of a request.
    generation: u32,
    /// The buffer of a read that has completed, until it is taken.
    read: Option<Vec<u8>>,
}

/// The number that the requests of the job of `lane` come back with, in
/// the low half of their `user_data`.
#[cfg(feature = "replication")]
fn lane_id(lane: usize, generation: u32) -> u32 {
    ((generation & 0x00ff_ffff) << 8) | (JOB_LANE + lane as u32)
}

/// Handles the completion, with `result`, of a request of a lane's job
/// that came back with `id`. One of a job that the lane no longer has is
/// dropped.
#[cfg(feature = "replication")]
pub(super) fn lane_completed(lanes: &mut [Lane], id: u32, result: i32) {
    let at = ((id & 0xff) - JOB_LANE) as usize;
    let Some(lane) = lanes.get_mut(at) else {
        return;
    };
    if lane_id(at, lane.generation) != id {
        return;
    }
    if let Some(Finished::Read(buffer)) = lane.job.complete(result) {
        lane.read = Some(buffer);
    }
}

impl Own {
    /// Whether the snapshot file being written is one of this kind.
    pub(super) fn is_writing(&self) -> bool {
        self.writing.is_some()
    }

    /// Keeps the error that ended the file being written, for the report.
    pub(super) fn keep_error(&mut self, error: io::Error) {
        self.error = Some(error);
    }
}

impl Shard {
    /// Makes this a shard that snapshots on its own. Its directory must be
    /// the shard's own; `files` are the finished snapshot files in it
    /// ([`Recovered::files`](crate::shardsnap::Recovered::files)), which
    /// are removed once a newer snapshot is durable; `slots` is shared by
    /// the shards of the node.
    pub fn snapshot_on_its_own(&mut self, slots: SnapshotSlots, files: Vec<String>) {
        self.own = Some(Box::new(Own {
            slots,
            files,
            writing: None,
            error: None,
            clearing: false,
            ended: None,
            asked: None,
            loading: false,
        }));
    }

    /// `true` while the shard writes a snapshot of its own.
    pub fn own_snapshot_writing(&self) -> bool {
        self.own.as_deref().is_some_and(Own::is_writing)
    }

    /// Keeps the request to take part in the snapshot of every shard with
    /// this generation, if this is a shard that snapshots on its own;
    /// `false` if it is not.
    pub(super) fn ask_own_snapshot(&mut self, generation: u64) -> bool {
        match &mut self.own {
            Some(own) => {
                own.asked = Some(generation);
                true
            }
            None => false,
        }
    }

    /// The generation of the snapshot of every shard that this shard was
    /// asked to take part in, once. The owner begins a snapshot at the next
    /// end of a log entry and reports how it ended under this generation
    /// ([`Dispatcher::shard_saved`](crate::dispatch::Dispatcher::shard_saved)).
    pub fn take_snapshot_request(&mut self) -> Option<u64> {
        self.own.as_mut()?.asked.take()
    }

    /// The bytes of the snapshot being written that wait for the disk
    /// (blocks queued behind the write in the kernel, and what the engine
    /// has in its buffer), and the limit they are to stay under; `None` if
    /// no snapshot is being written. See *The owner of the shard* in the
    /// [module](self) documentation.
    pub fn snapshot_backlog(&self) -> Option<(usize, usize)> {
        let saving = self.saving.as_ref()?;
        let waiting = saving.queued + self.engine.snapshot_buffered();
        Some((waiting, saving.backlog_limit))
    }

    /// `true` while a shard that snapshots on its own has more waiting for
    /// the disk than it may: nothing that changes the store is to run.
    pub(super) fn own_backlog_over(&self) -> bool {
        self.own.as_deref().is_some_and(|own| own.loading)
            || (self.own.is_some()
                && self
                    .snapshot_backlog()
                    .is_some_and(|(waiting, limit)| waiting > limit))
    }

    /// The name of the shard's snapshot file that ends at the log entry
    /// `index`, if the shard has one.
    pub fn own_snapshot_file(&self, index: u64) -> Option<&str> {
        let ends_there = |name: &&String| position_of(name).is_some_and(|at| at.0 == index);
        let own = self.own.as_deref()?;
        own.files.iter().find(ends_there).map(String::as_str)
    }

    /// Gives up the snapshot that the shard is writing, if any, so that
    /// its store can be replaced. `true` once nothing of a snapshot is
    /// under way: giving one up takes until the request in the kernel has
    /// completed and the outcome was taken
    /// ([`take_own_snapshot`](Self::take_own_snapshot)), a few iterations
    /// of the event loop.
    pub fn give_up_own_snapshot(&mut self) -> bool {
        let Some(own) = self.own.as_deref() else {
            return true;
        };
        if self.saving.is_some() {
            let job = &mut self.jobs[JOB_SHARD];
            if job.error.is_none() {
                job.error = Some(io::Error::other(
                    "the store is replaced by a snapshot of another node",
                ));
            }
            return false;
        }
        own.writing.is_none()
            && !own.clearing
            && own.ended.is_none()
            && !self.engine.snapshot_active()
    }

    /// Replaces the store of the shard by `engine` and returns the one it
    /// had. With `loading`, the store is about to be filled from a
    /// snapshot of another node: until it is replaced again or the snapshot is kept
    /// ([`own_snapshot_installed`](Self::own_snapshot_installed)), the
    /// expiry sweep and the log cleaner leave it alone. Only when
    /// [`give_up_own_snapshot`](Self::give_up_own_snapshot) has said that
    /// no snapshot of the store is under way.
    pub fn replace_store(&mut self, engine: Engine, loading: bool) -> Engine {
        debug_assert!(self.saving.is_none() && !self.engine.snapshot_active());
        if let Some(own) = self.own.as_deref_mut() {
            own.loading = loading;
        }
        std::mem::replace(&mut self.engine, engine)
    }

    /// The store was filled from the snapshot file `name`, which another
    /// node sent and which is durable in the shard's directory: the older
    /// snapshot files of the shard are removed, as after a snapshot of
    /// its own.
    pub fn own_snapshot_installed(&mut self, name: String) {
        let Some(own) = self.own.as_deref_mut() else {
            return;
        };
        own.loading = false;
        // If the shard is busy removing files, these go after its next
        // snapshot.
        if !own.clearing && self.jobs[JOB_SHARD].is_idle() {
            let mut job = Job::default();
            for old in own.files.drain(..).filter(|old| *old != name) {
                job.steps.push_back(Step::Remove(c_name(&old)));
            }
            if !job.steps.is_empty() {
                self.jobs.set(JOB_SHARD, job);
                own.clearing = true;
            }
        }
        if !own.files.contains(&name) {
            own.files.push(name);
        }
    }

    /// Names the file operation that the snapshot job of a shard that
    /// snapshots on its own starts next; see
    /// [`killpoint`](crate::killpoint).
    pub(super) fn own_kill_point(&self) {
        if !crate::killpoint::armed() || self.own.is_none() {
            return;
        }
        let job = &self.jobs[JOB_SHARD];
        if job.current.is_none()
            && job.error.is_none()
            && let Some(step) = job.steps.front()
        {
            crate::killpoint::reached(&format!("snapshot-{}", step.name()));
        }
    }

    /// Starts a snapshot of the shard as it is now, which is the state
    /// `mark` names: call it between two operations on the shard, with the
    /// last entry applied. The outcome is available from
    /// [`take_own_snapshot`](Self::take_own_snapshot) later.
    ///
    /// # Errors
    ///
    /// If the snapshot is not started; nothing has changed then. See
    /// [`Refused`].
    pub fn begin_own_snapshot(&mut self, mark: Mark) -> Result<(), Refused> {
        let Some(own) = &self.own else {
            return Err(Refused::NotSetUp);
        };
        if self.dir.is_none() {
            return Err(Refused::NotSetUp);
        }
        if own.writing.is_some()
            || own.clearing
            || own.ended.is_some()
            || self.saving.is_some()
            || self.engine.snapshot_active()
        {
            return Err(Refused::Busy);
        }
        mark.last.check_members().map_err(Refused::Membership)?;
        let slot = own.slots.try_take().ok_or(Refused::NoSlot)?;
        // The index stands in where a snapshot of the whole server has its
        // generation: it ties the end of the file to its beginning.
        self.start_saving(
            mark.last.index,
            mark.applied_ms,
            file_name(mark.last.index, mark.last.term),
            Some(&mark.last),
        );
        if let Some(own) = &mut self.own {
            own.error = None;
            own.writing = Some((mark, slot));
        }
        Ok(())
    }

    /// How the snapshot started with
    /// [`begin_own_snapshot`](Self::begin_own_snapshot) ended, once: durable,
    /// or failed. Either way the shard can snapshot again as soon as it has
    /// cleaned up, which takes a few iterations of the event loop.
    pub fn take_own_snapshot(&mut self) -> Option<Result<Written, Failed>> {
        self.own.as_mut()?.ended.take()
    }

    /// The part of [`tick`](Self::tick) of a shard that snapshots on its
    /// own: turns the end of the file job into the outcome of the snapshot,
    /// and removes the files that are no longer needed.
    pub(super) fn tick_own(&mut self) {
        let Some(own) = &mut self.own else {
            return;
        };
        if own.writing.is_some()
            && let Some(outcome) = self.outcome.take()
            && let Some((mark, slot)) = own.writing.take()
        {
            // The disk is free for another shard.
            drop(slot);
            let name = file_name(mark.last.index, mark.last.term);
            let mut job = Job::default();
            match outcome.file {
                // The job ended with the sync of the directory: the
                // snapshot is durable, and the files before it can go.
                Some(ShardFile { len, records }) => {
                    for old in own.files.drain(..).filter(|old| *old != name) {
                        job.steps.push_back(Step::Remove(c_name(&old)));
                    }
                    own.files.push(name.clone());
                    own.ended = Some(Ok(Written {
                        mark,
                        name,
                        len,
                        records,
                    }));
                }
                None => {
                    job.steps
                        .push_back(Step::Remove(c_name(&format!("{name}{TMP_SUFFIX}"))));
                    // If the rename got through, the file is there under
                    // its final name; then it goes with the next snapshot.
                    if !own.files.contains(&name) {
                        own.files.push(name);
                    }
                    let error = own
                        .error
                        .take()
                        .unwrap_or_else(|| io::Error::other("unknown error"));
                    own.ended = Some(Err(Failed { mark, error }));
                }
            }
            if !job.steps.is_empty() {
                // The job that wrote the file has ended and been cleared.
                self.jobs.set(JOB_SHARD, job);
                own.clearing = true;
            }
        }
        if own.clearing {
            if self.jobs[JOB_SHARD].is_idle() {
                own.clearing = false;
                self.jobs.clear(JOB_SHARD);
            } else {
                self.start_next(JOB_SHARD);
            }
        }
    }

    /// The part of [`busy`](Self::busy) of a shard that snapshots on its
    /// own: an outcome waits to be taken, or a file to be removed.
    pub(super) fn own_busy(&self) -> bool {
        self.own.as_ref().is_some_and(|own| {
            own.ended.is_some() || (own.clearing && self.jobs[JOB_SHARD].current.is_none())
        })
    }
}

#[cfg(feature = "replication")]
impl Shard {
    /// Adds a lane, a file job for a snapshot that travels between the
    /// shard's node and another, and returns its number: lanes are
    /// numbered from 0, and a shard begins with none. `None` if the shard
    /// has as many as it can. See *Snapshots that travel* in the
    /// [module](self) documentation.
    pub fn add_lane(&mut self) -> Option<usize> {
        if JOB_LANE as usize + self.lanes.len() >= 0x100 {
            return None;
        }
        self.lanes.push(Lane::default());
        Some(self.lanes.len() - 1)
    }

    /// The job of `lane`.
    pub fn lane(&self, lane: usize) -> &Job {
        &self.lanes[lane].job
    }

    /// Gives `lane` a new, empty job. The one it had is dropped: its file
    /// is closed, what it had queued is forgotten, and a request it has in
    /// the kernel is left to itself, as is a read that completed and was
    /// not taken.
    pub fn lane_reset(&mut self, lane: usize) {
        let lane = &mut self.lanes[lane];
        lane.job = Job::default();
        lane.generation = lane.generation.wrapping_add(1);
        lane.read = None;
    }

    /// Queues `step` on the job of `lane`. It is started by
    /// [`lane_start`](Self::lane_start) when the steps before it are done.
    pub fn lane_queue(&mut self, lane: usize, step: Step) {
        self.lanes[lane].job.steps.push_back(step);
    }

    /// Moves the place in its file that the job of `lane` reads at next.
    /// Only while the job has no request in the kernel.
    pub fn lane_seek(&mut self, lane: usize, offset: u64) {
        self.lanes[lane].job.seek(offset);
    }

    /// The buffer of a read of `lane` that has completed, once.
    pub fn lane_read(&mut self, lane: usize) -> Option<Vec<u8>> {
        self.lanes[lane].read.take()
    }

    /// Starts the next step of the job of `lane`, if it has one and none
    /// is in the kernel. File names are relative to the shard's directory.
    pub fn lane_start(&mut self, lane: usize) {
        let Some(dir) = self.dir.as_ref().map(|dir| dir.fd()) else {
            return;
        };
        let at = &mut self.lanes[lane];
        let Some(entry) = at.job.next_entry(dir) else {
            return;
        };
        let id = lane_id(lane, at.generation);
        let entry = entry.user_data((OP_FILE << 32) | u64::from(id));
        // SAFETY: the request refers to the directory, which is open for
        // as long as this shard exists, to the job's file, which the
        // kernel keeps open for a request it has, and to memory of the
        // step that is now the job's `current`: the bytes of a file name
        // or of a buffer. `current` is not touched until the completion
        // of this request has been reaped (`lane_completed`), and a job
        // that is dropped with a request in flight leaks it.
        let pushed = unsafe { self.push(entry) };
        if let Err(error) = pushed {
            self.lanes[lane].job.not_submitted(error);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use io_uring::IoUring;
    use shardcoredb_storage::{Engine, KeyExpiry, SetCondition, SetExpiry, SetOptions, ShardStore};

    use super::*;
    use crate::dispatch::{FinishedSave, SHARD_LAYOUT, ServerStore, shard_of};
    use crate::filejob::OP_FILE;
    use crate::persist::{JOB_COMMIT, SnapshotDir};
    use crate::shardsnap::{Restored, recover_engine, shard_dir_name};
    use crate::snapshot::{
        LastIncluded, MemberDetails, REPLICATED_FORMAT_VERSION, ShardSummary, SnapshotError,
        read_shard_file, shard_file_name,
    };

    /// A data directory of its own for one test, removed when dropped.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            static NEXT: AtomicU32 = AtomicU32::new(0);
            let path = std::env::temp_dir().join(format!(
                "scdb-replicated-{name}-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    const SHARDS: usize = 4;
    /// The time the log has been applied up to in these tests: long ago by
    /// the clock of the machine.
    const APPLIED: u64 = 1_000_000;

    type Image = BTreeMap<Vec<u8>, (Vec<u8>, Option<u64>)>;

    fn mark(index: u64) -> Mark {
        Mark {
            last: LastIncluded {
                index,
                term: 3,
                voters: vec![1, 2, 3],
                learners: vec![7],
                details: Some(MemberDetails {
                    epoch: 4,
                    highest_id: 9,
                    addresses: [1, 2, 3, 7]
                        .map(|id| (id, format!("10.0.0.{id}:7000")))
                        .to_vec(),
                }),
            },
            applied_ms: APPLIED + index,
        }
    }

    fn name_of(index: u64) -> String {
        file_name(index, 3)
    }

    fn shard_dir(data: &Path, id: usize) -> PathBuf {
        data.join(shard_dir_name(id))
    }

    /// The names of the files in the directory of shard `id`, sorted.
    fn names(data: &Path, id: usize) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(shard_dir(data, id))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    /// What starting a shard found.
    struct Started {
        shard: Shard,
        snapshot: Option<Restored>,
        passed_over: Vec<SnapshotError>,
    }

    /// Starts shard `id` from its directory under `data`, the way a node
    /// does: loads the newest snapshot that is intact, and makes the shard
    /// one that snapshots on its own, on a ring of its own.
    fn start(data: &Path, id: usize, slots: &SnapshotSlots) -> Started {
        let dir = shard_dir(data, id);
        let recovered = recover_engine(&dir, id, SHARDS, SHARD_LAYOUT, Engine::new).unwrap();
        let ring = IoUring::new(8).unwrap();
        let dir = Arc::new(SnapshotDir::open(&dir).unwrap());
        let mut shard = Shard::new(recovered.store, ring, id, SHARDS, Some(dir));
        shard.snapshot_on_its_own(slots.clone(), recovered.files);
        Started {
            shard,
            snapshot: recovered.snapshot,
            passed_over: recovered.passed_over,
        }
    }

    /// `count` keys of shard `id`, told apart by `tag`.
    fn keys(id: usize, tag: &str, count: usize) -> Vec<Vec<u8>> {
        (0..)
            .map(|i| format!("{tag}:{i}").into_bytes())
            .filter(|key| shard_of(key, SHARDS) == id)
            .take(count)
            .collect()
    }

    fn put(
        shard: &mut Shard,
        image: &mut Image,
        key: &[u8],
        value: &[u8],
        deadline: Option<u64>,
        now: u64,
    ) {
        let options = SetOptions {
            condition: SetCondition::Always,
            expiry: deadline.map_or(SetExpiry::Never, SetExpiry::At),
        };
        shard.set(key, value, options, now).unwrap();
        image.insert(key.to_vec(), (value.to_vec(), deadline));
    }

    /// Stores `count` keys in the shard, some with a deadline far behind `now`,
    /// and returns what the shard then holds of them.
    fn fill(shard: &mut Shard, tag: &str, count: usize, now: u64) -> Image {
        let mut image = Image::new();
        for (i, key) in keys(shard.id, tag, count).iter().enumerate() {
            let value = format!("value-{tag}-{i}-{}", "x".repeat(i % 40));
            let deadline = (i % 4 == 0).then_some(now + 1_000_000 + i as u64);
            put(shard, &mut image, key, value.as_bytes(), deadline, now);
        }
        image
    }

    /// Checks that the shard holds exactly `image` at `now`.
    fn assert_holds(shard: &mut Shard, image: &Image, now: u64) {
        assert_eq!(shard.len(), image.len());
        for (key, (value, deadline)) in image {
            assert_eq!(
                shard.get(key, now),
                Some(&value[..]),
                "{}",
                String::from_utf8_lossy(key)
            );
            let expected = deadline.map_or(KeyExpiry::Never, KeyExpiry::At);
            assert_eq!(shard.expiry(key, now), expected);
        }
    }

    /// What a snapshot file holds.
    fn read(path: &Path) -> (ShardSummary, Image) {
        let mut image = Image::new();
        let summary = read_shard_file(path, |_, record| {
            let old = image.insert(
                record.key.to_vec(),
                (record.value.to_vec(), record.deadline_ms),
            );
            assert!(old.is_none(), "a key is in the file twice");
            Ok(())
        })
        .unwrap();
        (summary, image)
    }

    /// What a test does about the file request a shard is about to hand to
    /// the kernel.
    #[derive(Clone, Copy)]
    enum Act {
        /// Let it run.
        Go,
        /// Let it run, and tell the shard this was its result.
        Fail(i32),
        /// The server stops here: the request never reaches the kernel.
        Stop,
    }

    fn go(_: &Step) -> Act {
        Act::Go
    }

    /// The first half of an iteration of an event loop that has nothing
    /// else to do.
    fn tick(shard: &mut Shard) {
        shard.note_iteration(true, false);
        shard.tick();
    }

    /// The second half: submits what the shard has queued, waits for the
    /// completion of its file request and lets the shard handle it. `act`
    /// sees the request first. Returns `false` if the server stopped.
    fn pump(shard: &mut Shard, mut act: impl FnMut(&Step) -> Act) -> bool {
        let Some(step) = &shard.jobs[JOB_SHARD].current else {
            return true;
        };
        let act = act(step);
        if matches!(act, Act::Stop) {
            return false;
        }
        shard.ring.submit_and_wait(1).unwrap();
        match act {
            Act::Fail(result) => {
                let done: Vec<u64> = shard.ring.completion().map(|cqe| cqe.user_data()).collect();
                assert_eq!(done, [(OP_FILE << 32) | u64::from(JOB_SHARD)]);
                assert!(shard.jobs.complete(JOB_SHARD, result).is_none());
            }
            _ => shard.reap(),
        }
        true
    }

    /// Runs the shard until it has nothing left to do for its snapshot.
    fn settle(shard: &mut Shard) {
        while shard.own.as_ref().unwrap().clearing {
            tick(shard);
            pump(shard, go);
        }
        assert!(shard.jobs[JOB_SHARD].is_idle());
        assert!(!shard.busy());
    }

    /// Runs the shard until its snapshot has ended, and the cleaning up
    /// after it; `act` sees every file request before it is submitted.
    /// Returns the outcome, or `None` if the server stopped.
    fn run(
        shard: &mut Shard,
        mut act: impl FnMut(&Step) -> Act,
    ) -> Option<Result<Written, Failed>> {
        loop {
            tick(shard);
            if let Some(ended) = shard.take_own_snapshot() {
                settle(shard);
                return Some(ended);
            }
            assert!(
                shard.busy() || shard.jobs[JOB_SHARD].current.is_some(),
                "the snapshot neither ends nor goes on"
            );
            if !pump(shard, &mut act) {
                return None;
            }
        }
    }

    /// Takes a snapshot at `index` and expects it to be durable.
    fn snapshot(shard: &mut Shard, index: u64) -> Written {
        shard.begin_own_snapshot(mark(index)).unwrap();
        run(shard, go).unwrap().unwrap()
    }

    fn step_name(step: &Step) -> &'static str {
        match step {
            Step::Create(_) => "create",
            Step::Write(_) => "write",
            Step::Sync => "sync",
            Step::StartWriteback => "writeback",
            Step::Rename(..) => "rename",
            Step::SyncDir => "syncdir",
            Step::Remove(_) => "remove",
            _ => "other",
        }
    }

    #[test]
    fn a_snapshot_is_written_and_the_shard_starts_from_it() {
        let data = TempDir::new("round-trip");
        let slots = SnapshotSlots::default();
        let mut started = start(&data.0, 2, &slots);
        // A shard without files starts empty.
        assert!(started.snapshot.is_none() && started.passed_over.is_empty());
        assert_eq!(started.shard.len(), 0);

        let image = fill(&mut started.shard, "k", 5_000, APPLIED);
        let mark = mark(0x1234);
        started.shard.begin_own_snapshot(mark.clone()).unwrap();
        assert_eq!(slots.taken(), 1);
        let mut steps = Vec::new();
        let written = run(&mut started.shard, |step| {
            steps.push(step_name(step));
            Act::Go
        })
        .unwrap()
        .unwrap();

        // The report is the mark the snapshot was asked for.
        let name = "snap-0000000000001234-3.scdb";
        assert_eq!(written.mark, mark);
        assert_eq!(written.name, name);
        assert_eq!(written.records, 5_000);
        assert_eq!(slots.taken(), 0);
        // The file is committed by its own rename and directory sync, and
        // nothing else is in the directory: no temporary file, no manifest.
        steps.dedup();
        assert_eq!(steps, ["create", "write", "sync", "rename", "syncdir"]);
        assert_eq!(names(&data.0, 2), [name]);
        let path = shard_dir(&data.0, 2).join(name);
        assert_eq!(fs::metadata(&path).unwrap().len(), written.len);

        // It is a file of version 2 that holds the mark and the keys.
        let bytes = fs::read(&path).unwrap();
        assert_eq!(bytes[8..12], REPLICATED_FORMAT_VERSION.to_le_bytes());
        let (summary, in_file) = read(&path);
        assert_eq!(summary.last_included.as_ref(), Some(&mark.last));
        assert_eq!(summary.header.started_ms, mark.applied_ms);
        assert_eq!((summary.header.shard, summary.header.shards), (2, 4));
        assert_eq!(summary.header.seed, SHARD_LAYOUT);
        assert_eq!(in_file, image);

        // The server stops and starts again.
        drop(started);
        let mut again = start(&data.0, 2, &slots);
        assert!(again.passed_over.is_empty());
        let restored = again.snapshot.take().unwrap();
        assert_eq!(restored.name, name);
        assert_eq!(restored.mark, mark);
        assert_eq!((restored.loaded.keys, restored.loaded.expired), (5_000, 0));
        assert_holds(&mut again.shard, &image, mark.applied_ms);
    }

    #[test]
    fn the_image_is_the_state_at_the_mark_whatever_is_applied_meanwhile() {
        let data = TempDir::new("mark");
        let slots = SnapshotSlots::default();
        let mut started = start(&data.0, 1, &slots);
        let shard = &mut started.shard;
        let at_mark = fill(shard, "k", 60_000, APPLIED);
        let existing: Vec<Vec<u8>> = at_mark.keys().cloned().collect();
        let fresh = keys(1, "fresh", 20_000);

        // The state the shard is in when it is told to snapshot.
        let mark = mark(500);
        shard.begin_own_snapshot(mark.clone()).unwrap();

        // What is applied from here on belongs to later entries: changed
        // values, changed deadlines, removed keys and new keys, all over
        // the keyspace, in front of the walk and behind it.
        let mut now_holds = at_mark.clone();
        let mut later = mark.applied_ms;
        let (mut next, mut during_walk) = (0, 0);
        let written = loop {
            tick(shard);
            if let Some(ended) = shard.take_own_snapshot() {
                settle(shard);
                break ended.unwrap();
            }
            if shard.saving.as_ref().is_some_and(|saving| !saving.walked) {
                for _ in 0..300 {
                    later += 1;
                    let key = &existing[(next * 7919) % existing.len()];
                    match next % 4 {
                        0 => put(shard, &mut now_holds, key, b"changed", None, later),
                        1 => {
                            shard.del(key, later);
                            now_holds.remove(key);
                        }
                        2 => {
                            let deadline = later + 1_000_000;
                            if shard
                                .set_expiry(key, SetExpiry::At(deadline), later)
                                .unwrap()
                            {
                                now_holds.get_mut(key).unwrap().1 = Some(deadline);
                            }
                        }
                        _ => {
                            let key = &fresh[next % fresh.len()];
                            put(shard, &mut now_holds, key, b"new", None, later);
                        }
                    }
                    next += 1;
                    during_walk += 1;
                }
            }
            pump(shard, go);
        };
        // The walk took many iterations, with changes between them, and
        // some of them hit keys the walk had not reached.
        assert!(during_walk >= 3_000, "{during_walk}");
        assert!(shard.snapshot_copied() > 0);
        assert_ne!(now_holds, at_mark);

        // The file holds the state at the mark, to the key.
        assert_eq!(written.mark, mark);
        assert_eq!(written.records, at_mark.len() as u64);
        let path = shard_dir(&data.0, 1).join(&written.name);
        let (summary, in_file) = read(&path);
        assert_eq!(summary.last_included, Some(mark.last.clone()));
        assert!(in_file == at_mark, "the image is not the state at the mark");

        // The running shard holds what was applied since.
        assert_holds(shard, &now_holds, later);

        // And a shard started from the file is at the mark again.
        drop(started);
        let mut again = start(&data.0, 1, &slots);
        assert_eq!(again.snapshot.as_ref().unwrap().mark, mark);
        assert_holds(&mut again.shard, &at_mark, mark.applied_ms);
    }

    #[test]
    fn keys_expire_by_the_applied_time_and_not_by_the_clock() {
        let data = TempDir::new("expiry");
        let slots = SnapshotSlots::default();
        let mut started = start(&data.0, 0, &slots);
        let shard = &mut started.shard;
        let mark = mark(40);
        let applied = mark.applied_ms;
        let names = keys(0, "k", 300);
        let (gone, kept) = names.split_at(100);

        // Every deadline here passed decades ago by the clock of this
        // machine. By the time of the log, a third of the keys have
        // expired when the snapshot is taken, a third expire later and a
        // third never.
        let mut image = Image::new();
        for key in gone {
            put(
                shard,
                &mut Image::new(),
                key,
                b"gone",
                Some(applied - 1),
                applied - 50,
            );
        }
        for (i, key) in kept.iter().enumerate() {
            let deadline = (i % 2 == 0).then_some(applied + 1_000);
            put(shard, &mut image, key, b"kept", deadline, applied - 50);
        }
        assert_eq!(shard.len(), 300);

        shard.begin_own_snapshot(mark.clone()).unwrap();
        let written = run(shard, go).unwrap().unwrap();
        // The file leaves out what had expired at the applied time, and
        // nothing else.
        assert_eq!(written.records, 200);
        let (summary, in_file) = read(&shard_dir(&data.0, 0).join(&written.name));
        assert_eq!(summary.header.started_ms, applied);
        assert_eq!(in_file, image);

        // Loading it leaves out nothing, although the clock of the machine
        // is far beyond every deadline, and gives the applied time back.
        drop(started);
        let mut again = start(&data.0, 0, &slots);
        let restored = again.snapshot.take().unwrap();
        assert_eq!(restored.mark.applied_ms, applied);
        assert_eq!((restored.loaded.keys, restored.loaded.expired), (200, 0));
        assert_holds(&mut again.shard, &image, applied);
        // The keys go when the time of the log gets there.
        let shard = &mut again.shard;
        assert_eq!(shard.get(&kept[0], applied + 1_000), Some(&b"kept"[..]));
        assert_eq!(shard.get(&kept[0], applied + 1_001), None);
        assert_eq!(shard.get(&kept[1], applied + 1_001), Some(&b"kept"[..]));
    }

    #[test]
    fn older_files_go_only_when_the_new_one_is_durable() {
        let data = TempDir::new("older");
        let slots = SnapshotSlots::default();
        let mut started = start(&data.0, 3, &slots);
        let shard = &mut started.shard;
        let first = fill(shard, "a", 2_000, APPLIED);
        snapshot(shard, 10);
        assert_eq!(names(&data.0, 3), [name_of(10)]);

        let mut second = first.clone();
        second.extend(fill(shard, "b", 2_000, APPLIED + 10));
        shard.begin_own_snapshot(mark(20)).unwrap();
        // The server stops when the new file has its name and the
        // directory has not been synced yet.
        let mut steps = Vec::new();
        let ended = run(shard, |step| {
            steps.push(step_name(step));
            match step {
                Step::SyncDir => Act::Stop,
                _ => Act::Go,
            }
        });
        steps.dedup();
        assert_eq!(steps, ["create", "write", "sync", "rename", "syncdir"]);
        // Nothing was reported, so the caller still has its log, and the
        // older file is still there.
        assert!(ended.is_none());
        assert!(shard.take_own_snapshot().is_none());
        assert_eq!(slots.taken(), 1);
        assert_eq!(names(&data.0, 3), [name_of(10), name_of(20)]);
        let (_, old_file) = read(&shard_dir(&data.0, 3).join(name_of(10)));
        assert_eq!(old_file, first);
        drop(started);
        assert_eq!(slots.taken(), 0);

        // The rename survived (no power failure here): the newer file is
        // complete, and the shard starts from it. Starting removes neither.
        let mut again = start(&data.0, 3, &slots);
        assert!(again.passed_over.is_empty());
        assert_eq!(again.snapshot.as_ref().unwrap().mark, mark(20));
        assert_holds(&mut again.shard, &second, mark(20).applied_ms);
        assert_eq!(names(&data.0, 3), [name_of(10), name_of(20)]);

        // The next snapshot removes both, after it has been reported.
        let shard = &mut again.shard;
        shard.begin_own_snapshot(mark(30)).unwrap();
        let mut steps = Vec::new();
        let reported = loop {
            tick(shard);
            if let Some(ended) = shard.take_own_snapshot() {
                break ended.unwrap();
            }
            pump(shard, |step| {
                steps.push(step_name(step));
                Act::Go
            });
        };
        assert_eq!(reported.mark, mark(30));
        assert_eq!(steps.last(), Some(&"syncdir"));
        assert_eq!(names(&data.0, 3), [name_of(10), name_of(20), name_of(30)]);
        // Their removal is the next request, not yet with the kernel.
        assert!(matches!(
            shard.jobs[JOB_SHARD].current,
            Some(Step::Remove(_))
        ));
        settle(shard);
        assert_eq!(names(&data.0, 3), [name_of(30)]);
    }

    #[test]
    fn a_damaged_newest_file_is_passed_over_and_goes_with_the_next_snapshot() {
        let data = TempDir::new("damaged");
        let slots = SnapshotSlots::default();
        let mut started = start(&data.0, 0, &slots);
        let first = fill(&mut started.shard, "a", 1_000, APPLIED);
        snapshot(&mut started.shard, 10);
        drop(started);
        // A newer file that lost its end.
        let dir = shard_dir(&data.0, 0);
        let bytes = fs::read(dir.join(name_of(10))).unwrap();
        fs::write(dir.join(name_of(20)), &bytes[..bytes.len() - 7]).unwrap();

        let mut again = start(&data.0, 0, &slots);
        // The result says that the shard is not where its newest file was.
        assert_eq!(again.passed_over.len(), 1);
        assert_eq!(again.passed_over[0].path(), dir.join(name_of(20)));
        assert_eq!(again.snapshot.as_ref().unwrap().mark, mark(10));
        assert_holds(&mut again.shard, &first, mark(10).applied_ms);
        assert_eq!(names(&data.0, 0), [name_of(10), name_of(20)]);

        // The shard goes on from the older state; its next snapshot is
        // below the damaged file, and takes both files with it.
        snapshot(&mut again.shard, 15);
        assert_eq!(names(&data.0, 0), [name_of(15)]);
        drop(again);
        let again = start(&data.0, 0, &slots);
        assert!(again.passed_over.is_empty());
        assert_eq!(again.snapshot.unwrap().mark, mark(15));
    }

    #[test]
    fn at_most_two_shards_of_a_node_write_a_snapshot_at_once() {
        let data = TempDir::new("slots");
        let slots = SnapshotSlots::default();
        let mut shards: Vec<Shard> = (0..SHARDS)
            .map(|id| start(&data.0, id, &slots).shard)
            .collect();
        let images: Vec<Image> = shards
            .iter_mut()
            .map(|shard| fill(shard, "k", 30_000, APPLIED))
            .collect();

        let mut asked = [false; SHARDS];
        let mut written: Vec<Option<Written>> = (0..SHARDS).map(|_| None).collect();
        let mut refusals = [0usize; SHARDS];
        let mut most = 0;
        let mut order = Vec::new();
        // The four event loops, an iteration of each in turn. Every shard
        // wants a snapshot from the start and asks until it gets one.
        while written.iter().any(Option::is_none) {
            for (id, shard) in shards.iter_mut().enumerate() {
                if !asked[id] {
                    match shard.begin_own_snapshot(mark(100 + id as u64)) {
                        Ok(()) => {
                            asked[id] = true;
                            order.push(id);
                        }
                        Err(refused) => {
                            assert_eq!(refused, Refused::NoSlot);
                            refusals[id] += 1;
                        }
                    }
                }
                tick(shard);
                if let Some(ended) = shard.take_own_snapshot() {
                    written[id] = Some(ended.unwrap());
                }
                pump(shard, go);
            }
            let writing = shards.iter().filter(|shard| shard.saving.is_some()).count();
            assert!(writing <= 2, "{writing} shards write at once");
            assert!(slots.taken() <= 2);
            assert!(writing <= slots.taken());
            most = most.max(writing);
        }
        assert_eq!(most, 2);
        // The first two got their slots at once; the others were turned
        // away, many times, until one came back, and then got theirs.
        assert_eq!(order, [0, 1, 2, 3]);
        assert_eq!((refusals[0], refusals[1]), (0, 0));
        assert!(refusals[2] > 3 && refusals[3] > 3, "{refusals:?}");
        assert_eq!(slots.taken(), 0);
        for shard in &mut shards {
            settle(shard);
        }
        drop(shards);
        for (id, image) in images.iter().enumerate() {
            let written = written[id].as_ref().unwrap();
            assert_eq!(written.mark, mark(100 + id as u64));
            assert_eq!(names(&data.0, id), [name_of(100 + id as u64)]);
            let mut again = start(&data.0, id, &slots);
            assert_holds(&mut again.shard, image, written.mark.applied_ms);
        }
    }

    #[test]
    fn a_request_that_cannot_be_served_is_refused_and_changes_nothing() {
        let data = TempDir::new("refused");
        let slots = SnapshotSlots::default();

        // A shard of a server that stands alone.
        let dir = Arc::new(SnapshotDir::open(&data.0.join("alone")).unwrap());
        let ring = IoUring::new(8).unwrap();
        let mut alone = Shard::new(Engine::new(), ring, 0, SHARDS, Some(dir));
        assert_eq!(alone.begin_own_snapshot(mark(1)), Err(Refused::NotSetUp));
        // And one without a directory.
        let ring = IoUring::new(8).unwrap();
        let mut nowhere = Shard::new(Engine::new(), ring, 0, SHARDS, None);
        nowhere.snapshot_on_its_own(slots.clone(), Vec::new());
        assert_eq!(nowhere.begin_own_snapshot(mark(1)), Err(Refused::NotSetUp));

        let mut started = start(&data.0, 0, &slots);
        let shard = &mut started.shard;
        let image = fill(shard, "k", 3_000, APPLIED);

        // A membership no file can hold.
        let mut bad = mark(5);
        bad.last.voters.clear();
        assert!(matches!(
            shard.begin_own_snapshot(bad),
            Err(Refused::Membership(_))
        ));
        // Both slots of the node are taken by other shards.
        let others = (slots.try_take().unwrap(), slots.try_take().unwrap());
        assert_eq!(shard.begin_own_snapshot(mark(5)), Err(Refused::NoSlot));
        assert!(!shard.engine.snapshot_active() && shard.saving.is_none());
        drop(others);
        assert_eq!(slots.taken(), 0);
        assert_eq!(names(&data.0, 0), Vec::<String>::new());

        // While a snapshot runs, a second request is refused, at any point
        // of the first, and the first is none the worse for it.
        shard.begin_own_snapshot(mark(5)).unwrap();
        let mut refused = 0;
        let written = loop {
            assert_eq!(shard.begin_own_snapshot(mark(6)), Err(Refused::Busy));
            refused += 1;
            tick(shard);
            // Also while its outcome waits to be taken.
            assert_eq!(shard.begin_own_snapshot(mark(6)), Err(Refused::Busy));
            if let Some(ended) = shard.take_own_snapshot() {
                break ended.unwrap();
            }
            pump(shard, go);
        };
        assert!(refused > 3);
        assert_eq!(slots.taken(), 0);
        assert_eq!(written.mark, mark(5));
        let (_, in_file) = read(&shard_dir(&data.0, 0).join(&written.name));
        assert_eq!(in_file, image);
        settle(shard);
        // Then the next one is taken.
        snapshot(shard, 6);
        assert_eq!(names(&data.0, 0), [name_of(6)]);
    }

    /// The state of the directory of shard 0 and of the shard after a
    /// snapshot at 20 failed, the one at 10 being in place.
    fn assert_failed(
        data: &Path,
        shard: &mut Shard,
        slots: &SnapshotSlots,
        ended: Result<Written, Failed>,
        code: i32,
        what: &str,
    ) {
        // The failure is reported, with the mark and the error.
        let failed = ended.expect_err(what);
        assert_eq!(failed.mark, mark(20), "{what}");
        assert_eq!(failed.error.raw_os_error(), Some(code), "{what}");
        // The shard has let go of everything.
        assert_eq!(slots.taken(), 0, "{what}");
        assert!(shard.saving.is_none() && !shard.engine.snapshot_active());
        assert!(shard.take_own_snapshot().is_none());
        // The partial file is gone and the previous snapshot is in place.
        let left = names(data, 0);
        assert!(left.contains(&name_of(10)), "{what}: {left:?}");
        assert!(
            !left.iter().any(|name| name.ends_with(TMP_SUFFIX)),
            "{what}: {left:?}"
        );
    }

    #[test]
    fn a_failed_snapshot_leaves_the_previous_one_and_the_shard_can_try_again() {
        // The request that fails, and whether the new file has its final
        // name by then.
        type Case = (&'static str, fn(&Step) -> bool, bool);
        let cases: [Case; 5] = [
            ("create", |step| matches!(step, Step::Create(_)), false),
            ("write", |step| matches!(step, Step::Write(_)), false),
            ("sync", |step| matches!(step, Step::Sync), false),
            ("rename", |step| matches!(step, Step::Rename(..)), true),
            ("syncdir", |step| matches!(step, Step::SyncDir), true),
        ];
        for (what, fails, renamed) in cases {
            for nth in [0usize, 3] {
                if nth > 0 && what != "write" {
                    continue;
                }
                let data = TempDir::new("failure");
                let slots = SnapshotSlots::default();
                let mut started = start(&data.0, 0, &slots);
                let shard = &mut started.shard;
                let first = fill(shard, "a", 2_000, APPLIED);
                snapshot(shard, 10);
                let mut second = first.clone();
                // Enough for several writes.
                second.extend(fill(shard, "b", 60_000, APPLIED + 10));

                shard.begin_own_snapshot(mark(20)).unwrap();
                let mut seen = 0;
                let mut injected = false;
                let ended = run(shard, |step| {
                    if !injected && fails(step) {
                        seen += 1;
                        if seen > nth {
                            injected = true;
                            // The kernel does the work; the shard is told
                            // it failed.
                            return Act::Fail(-libc::EIO);
                        }
                    }
                    Act::Go
                })
                .unwrap();
                assert!(injected, "{what}");
                assert_failed(&data.0, shard, &slots, ended, libc::EIO, what);
                // (Where the test let the kernel rename the file, it is
                // there; the shard believes otherwise only in the test.)
                let both = [name_of(10), name_of(20)];
                assert_eq!(
                    names(&data.0, 0),
                    if renamed { &both[..] } else { &both[..1] },
                    "{what}"
                );
                let (_, old_file) = read(&shard_dir(&data.0, 0).join(name_of(10)));
                assert_eq!(old_file, first, "{what}");

                // The shard is as it was, and snapshots again; that one
                // takes the older files with it, also one whose sync of the
                // directory failed.
                assert_holds(shard, &second, mark(30).applied_ms);
                let written = snapshot(shard, 30);
                assert_eq!(written.records, second.len() as u64, "{what}");
                assert_eq!(names(&data.0, 0), [name_of(30)], "{what}");
                drop(started);
                let mut again = start(&data.0, 0, &slots);
                assert_eq!(again.snapshot.as_ref().unwrap().mark, mark(30));
                assert_holds(&mut again.shard, &second, mark(30).applied_ms);
            }
        }
    }

    #[test]
    fn a_disk_that_is_full_fails_the_snapshot_and_not_the_shard() {
        let data = TempDir::new("full");
        let slots = SnapshotSlots::default();
        let mut started = start(&data.0, 0, &slots);
        let shard = &mut started.shard;
        let first = fill(shard, "a", 2_000, APPLIED);
        snapshot(shard, 10);
        let mut second = first.clone();
        second.extend(fill(shard, "b", 2_000, APPLIED + 10));

        // A file every write to which finds no space left: the temporary
        // name of the next snapshot leads to it.
        let dir = shard_dir(&data.0, 0);
        let tmp = dir.join(format!("{}{TMP_SUFFIX}", name_of(20)));
        symlink("/dev/full", &tmp).unwrap();
        shard.begin_own_snapshot(mark(20)).unwrap();
        let ended = run(shard, go).unwrap();
        assert_failed(&data.0, shard, &slots, ended, libc::ENOSPC, "full");
        assert_eq!(names(&data.0, 0), [name_of(10)]);

        // A server that stopped now would start from the previous snapshot.
        let mut again = start(&data.0, 0, &slots);
        assert_eq!(again.snapshot.as_ref().unwrap().mark, mark(10));
        assert_holds(&mut again.shard, &first, mark(10).applied_ms);
        drop(again);

        // With room again, the same snapshot succeeds.
        let written = snapshot(shard, 20);
        assert_eq!(written.records, second.len() as u64);
        assert_eq!(names(&data.0, 0), [name_of(20)]);
    }

    #[test]
    fn a_rename_that_fails_leaves_no_partial_file() {
        let data = TempDir::new("rename");
        let slots = SnapshotSlots::default();
        let mut started = start(&data.0, 0, &slots);
        let shard = &mut started.shard;
        let first = fill(shard, "a", 2_000, APPLIED);
        snapshot(shard, 10);
        fill(shard, "b", 2_000, APPLIED + 10);

        // Something that is not a file has the name the snapshot is to get.
        let dir = shard_dir(&data.0, 0);
        let blocker = dir.join(name_of(20));
        fs::create_dir(&blocker).unwrap();
        fs::write(blocker.join("in-the-way"), b"x").unwrap();
        shard.begin_own_snapshot(mark(20)).unwrap();
        let mut steps = Vec::new();
        let ended = run(shard, |step| {
            steps.push(step_name(step));
            Act::Go
        })
        .unwrap();
        // The file was complete and synced, and the rename was the last
        // thing tried.
        steps.dedup();
        assert_eq!(steps, ["create", "write", "sync", "rename"]);
        let failed = ended.unwrap_err();
        assert_eq!(failed.mark, mark(20));
        assert!(
            matches!(
                failed.error.raw_os_error(),
                Some(libc::EISDIR | libc::ENOTEMPTY | libc::EEXIST)
            ),
            "{:?}",
            failed.error
        );
        assert_eq!(slots.taken(), 0);
        assert_eq!(names(&data.0, 0), [name_of(10), name_of(20)]);
        assert!(blocker.is_dir());

        // A start passes over what is not a snapshot and says so.
        let mut again = start(&data.0, 0, &slots);
        assert_eq!(again.passed_over.len(), 1);
        assert_eq!(again.passed_over[0].path(), blocker);
        assert_eq!(again.snapshot.as_ref().unwrap().mark, mark(10));
        assert_holds(&mut again.shard, &first, mark(10).applied_ms);
    }

    /// Keys of shard `id` with values large enough that a few thousand
    /// changes copy more for a snapshot than the backlog limit.
    fn fill_large(shard: &mut Shard, count: usize) -> Image {
        let mut image = Image::new();
        for (i, key) in keys(shard.id, "large", count).iter().enumerate() {
            let value = vec![b'a' + (i % 26) as u8; 2_000];
            put(shard, &mut image, key, &value, None, APPLIED);
        }
        image
    }

    #[test]
    fn a_disk_that_does_not_keep_up_never_makes_the_thread_wait() {
        let data = TempDir::new("backlog");
        let slots = SnapshotSlots::default();

        // What a shard of a server that stands alone does when the changes
        // copy keys faster than the disk takes them: the operation waits.
        // Here the disk takes nothing unless it is waited for.
        let dir = Arc::new(SnapshotDir::open(&data.0.join("alone")).unwrap());
        let ring = IoUring::new(8).unwrap();
        let mut alone = Shard::new(Engine::new(), ring, 0, SHARDS, Some(dir));
        let image = fill_large(&mut alone, 12_000);
        alone.begin_snapshot(1, APPLIED);
        for key in image.keys() {
            alone
                .set(key, b"changed", SetOptions::default(), APPLIED + 1)
                .unwrap();
        }
        assert!(
            alone.snapshot_waits() > 0,
            "the scenario makes a shard wait"
        );
        drop(alone);

        // The same on a replicated shard: no operation waits, whatever
        // piles up, and the shard says how much does.
        let mut started = start(&data.0, 0, &slots);
        let shard = &mut started.shard;
        let at_mark = fill_large(shard, 12_000);
        assert_eq!(shard.snapshot_backlog(), None);
        let mark = mark(7);
        shard.begin_own_snapshot(mark.clone()).unwrap();
        let (waiting, limit) = shard.snapshot_backlog().unwrap();
        assert!(waiting <= limit && !shard.own_backlog_over());
        let mut now_holds = at_mark.clone();
        for key in at_mark.keys() {
            put(shard, &mut now_holds, key, b"changed", None, APPLIED + 1);
        }
        assert_eq!(shard.snapshot_waits(), 0);
        let (waiting, limit) = shard.snapshot_backlog().unwrap();
        assert!(
            waiting > limit,
            "{waiting} bytes wait, the limit is {limit}"
        );
        assert!(shard.own_backlog_over());
        // Nothing of it has reached the kernel: the thread never entered it.
        assert!(matches!(
            shard.jobs[JOB_SHARD].current,
            Some(Step::Create(_))
        ));

        // While that lasts, the sweep and the cleaner leave the store
        // alone: a key they removed would be copied first.
        let expired = keys(0, "expired", 50);
        for key in &expired {
            put(
                shard,
                &mut now_holds,
                key,
                b"v",
                Some(APPLIED + 2),
                APPLIED + 1,
            );
        }
        let len = shard.len();
        assert_eq!(shard.sweep(1 << 20, APPLIED + 10).removed, 0);
        assert!(!shard.clean(1 << 20, APPLIED + 10));
        assert_eq!(shard.len(), len);

        // The disk catches up. The backlog falls under the limit long
        // before the file is complete, and the sweep goes on.
        let mut relieved = false;
        let written = loop {
            tick(shard);
            if let Some(ended) = shard.take_own_snapshot() {
                settle(shard);
                break ended.unwrap();
            }
            relieved |= shard
                .snapshot_backlog()
                .is_some_and(|(waiting, limit)| waiting <= limit / 2);
            pump(shard, go);
        };
        assert!(relieved);
        assert_eq!(shard.snapshot_backlog(), None);
        assert_eq!(shard.snapshot_waits(), 0);
        assert_eq!(shard.sweep(1 << 20, APPLIED + 10).removed, 50);
        // The file is the state at the mark all the same.
        assert_eq!(written.mark, mark);
        let (_, in_file) = read(&shard_dir(&data.0, 0).join(&written.name));
        assert!(in_file == at_mark, "the image is not the state at the mark");
    }

    #[test]
    fn a_snapshot_of_every_shard_is_kept_for_the_owner_and_needs_no_manifest() {
        let data = TempDir::new("asked");
        let slots = SnapshotSlots::default();
        let mut started = start(&data.0, 0, &slots);
        let shard = &mut started.shard;
        fill(shard, "k", 100, APPLIED);

        // `BGSAVE` reaches the store of every thread like this. A
        // replicated shard does not begin a file: its owner knows where a
        // log entry ends.
        assert_eq!(shard.take_snapshot_request(), None);
        shard.begin_snapshot(4, APPLIED);
        assert!(shard.saving.is_none() && !shard.engine.snapshot_active());
        assert!(!shard.busy());
        assert_eq!(shard.take_snapshot_request(), Some(4));
        assert_eq!(shard.take_snapshot_request(), None);

        // When every shard has reported, the thread that was asked has
        // nothing to write: the files are committed.
        let file = |records| ShardFile { len: 1, records };
        shard.begin_commit(
            FinishedSave {
                generation: 4,
                started_ms: APPLIED,
                files: Some(vec![file(100), file(0), file(7), file(1)]),
            },
            None,
        );
        assert!(shard.jobs[JOB_COMMIT].is_idle());
        assert_eq!(shard.take_committed(), Some(Some(108)));
        shard.begin_commit(
            FinishedSave {
                generation: 5,
                started_ms: APPLIED,
                files: None,
            },
            Some((4, SHARDS)),
        );
        assert_eq!(shard.take_committed(), Some(None));
        assert_eq!(names(&data.0, 0), Vec::<String>::new());
    }

    /// What the owner does to the store when another node sends a
    /// snapshot of the shard.
    #[test]
    fn the_store_is_replaced_by_a_snapshot_that_another_node_sent() {
        let data = TempDir::new("replaced");
        let slots = SnapshotSlots::default();
        let mut started = start(&data.0, 0, &slots);
        let shard = &mut started.shard;
        fill(shard, "a", 2_000, APPLIED);
        snapshot(shard, 10);
        assert_eq!(shard.own_snapshot_file(10), Some(name_of(10).as_str()));
        assert_eq!(shard.own_snapshot_file(11), None);
        assert!(shard.give_up_own_snapshot());

        // In the middle of a snapshot of its own the shard cannot let go
        // of its store at once: the snapshot is given up, which is
        // reported like any failure, and what it has written is removed.
        fill(shard, "b", 2_000, APPLIED);
        shard.begin_own_snapshot(mark(20)).unwrap();
        tick(shard);
        assert!(shard.jobs[JOB_SHARD].current.is_some());
        assert!(!shard.give_up_own_snapshot());
        let ended = loop {
            pump(shard, go);
            tick(shard);
            if let Some(ended) = shard.take_own_snapshot() {
                break ended;
            }
        };
        assert_eq!(ended.unwrap_err().mark, mark(20));
        while !shard.give_up_own_snapshot() {
            pump(shard, go);
            tick(shard);
        }
        assert_eq!(slots.taken(), 0);
        assert_eq!(names(&data.0, 0), [name_of(10)]);

        // The store goes, and nothing but the snapshot that arrives fills
        // the new one.
        let old = shard.replace_store(Engine::new(), true);
        assert_eq!((old.len(), shard.len()), (4_000, 0));
        assert!(shard.own_backlog_over());
        let options = SetOptions {
            condition: SetCondition::Always,
            expiry: SetExpiry::Never,
        };
        shard.set(b"sent", b"1", options, APPLIED).unwrap();
        assert_eq!(shard.len(), 1);

        // Once its file is kept, the files before it are removed.
        fs::write(shard_dir(&data.0, 0).join(name_of(30)), b"kept").unwrap();
        shard.own_snapshot_installed(name_of(30));
        assert!(!shard.own_backlog_over());
        assert_eq!(names(&data.0, 0), [name_of(10), name_of(30)]);
        settle(shard);
        assert_eq!(names(&data.0, 0), [name_of(30)]);
        assert_eq!(shard.own_snapshot_file(30), Some(name_of(30).as_str()));
        assert_eq!(shard.own_snapshot_file(10), None);
    }

    #[test]
    fn a_server_that_stands_alone_writes_its_shard_file_as_before() {
        let data = TempDir::new("alone");
        let dir = Arc::new(SnapshotDir::open(&data.0).unwrap());
        let ring = IoUring::new(8).unwrap();
        let mut shard = Shard::new(Engine::new(), ring, 1, SHARDS, Some(dir));
        let image = fill(&mut shard, "k", 5_000, APPLIED);

        shard.begin_snapshot(9, APPLIED);
        let mut steps = Vec::new();
        let outcome = loop {
            tick(&mut shard);
            if let Some(outcome) = shard.take_outcome() {
                break outcome;
            }
            pump(&mut shard, |step| {
                steps.push(step_name(step));
                Act::Go
            });
        };
        // The shard does not commit the file: no sync of the directory, and
        // nothing is left for the shard to do or to report.
        steps.dedup();
        assert_eq!(steps, ["create", "write", "sync", "rename"]);
        assert!(shard.jobs[JOB_SHARD].is_idle() && !shard.busy());
        assert!(shard.take_own_snapshot().is_none());
        // A file of version 1 under the name of its generation.
        let name = shard_file_name(9, 1);
        assert_eq!(fs::read_dir(&data.0).unwrap().count(), 1);
        let path = data.0.join(&name);
        let file = outcome.file.unwrap();
        assert_eq!(outcome.generation, 9);
        assert_eq!(fs::metadata(&path).unwrap().len(), file.len);
        assert_eq!(file.records, 5_000);
        assert_eq!(fs::read(&path).unwrap()[8..12], 1u32.to_le_bytes());
        let (summary, in_file) = read(&path);
        assert_eq!(summary.last_included, None);
        assert_eq!(summary.header.generation, 9);
        assert_eq!(summary.header.started_ms, APPLIED);
        assert_eq!(in_file, image);
    }

    /// Runs the job of `lane` until it has nothing in the kernel and
    /// nothing queued, or has failed.
    #[cfg(feature = "replication")]
    fn run_lane(shard: &mut Shard, lane: usize) {
        loop {
            shard.lane_start(lane);
            if shard.lane(lane).current.is_none() {
                return;
            }
            shard.ring.submit_and_wait(1).unwrap();
            shard.reap();
        }
    }

    /// A lane reads a file of the shard's directory piece by piece, at
    /// the places it is told, while the file is removed under it; a
    /// request of a job that the lane no longer has does not count for
    /// the job that took its place.
    #[cfg(feature = "replication")]
    #[test]
    fn a_lane_reads_pieces_of_a_file_through_the_ring() {
        const PIECE: usize = 256 * 1024;
        let data = TempDir::new("lane");
        let slots = SnapshotSlots::new(2);
        let mut shard = start(&data.0, 0, &slots).shard;
        let bytes: Vec<u8> = (0..2 * PIECE + 1000).map(|at| (at % 251) as u8).collect();
        fs::write(shard_dir(&data.0, 0).join("piece"), &bytes).unwrap();
        assert_eq!((shard.add_lane(), shard.add_lane()), (Some(0), Some(1)));

        shard.lane_queue(0, Step::Open(c_name("piece")));
        run_lane(&mut shard, 0);
        assert_eq!(
            shard.lane(0).file_len().unwrap().unwrap(),
            bytes.len() as u64
        );
        // The file can go: the lane has it open.
        fs::remove_file(shard_dir(&data.0, 0).join("piece")).unwrap();
        for (offset, len) in [
            (0, PIECE),
            (PIECE, PIECE),
            (2 * PIECE, 1000),
            (PIECE / 2, 777),
        ] {
            assert!(shard.lane_read(0).is_none());
            shard.lane_seek(0, offset as u64);
            shard.lane_queue(0, Step::read(Vec::new(), PIECE.min(len)));
            run_lane(&mut shard, 0);
            let read = shard.lane_read(0).expect("the read has completed");
            assert!(read == bytes[offset..offset + len], "at {offset}");
        }
        // Behind the end there is less than was asked for.
        shard.lane_seek(0, 2 * PIECE as u64);
        shard.lane_queue(0, Step::read(Vec::new(), PIECE));
        run_lane(&mut shard, 0);
        assert_eq!(shard.lane_read(0).unwrap().len(), 1000);

        // A file that is not there fails the job, and the lane can be
        // begun anew.
        shard.lane_queue(1, Step::Open(c_name("gone")));
        run_lane(&mut shard, 1);
        let error = shard.lane(1).error.as_ref().expect("no such file");
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        shard.lane_reset(1);
        assert!(shard.lane(1).error.is_none() && shard.lane(1).is_idle());

        // A read that is in the kernel when its lane is begun anew: its
        // completion is not that of the new job, which opens a file of
        // its own.
        fs::write(shard_dir(&data.0, 0).join("other"), b"other").unwrap();
        shard.lane_seek(0, 0);
        shard.lane_queue(0, Step::read(Vec::new(), PIECE));
        shard.lane_start(0);
        assert!(shard.lane(0).current.is_some());
        shard.lane_reset(0);
        shard.lane_queue(0, Step::Open(c_name("other")));
        shard.lane_queue(0, Step::read(Vec::new(), PIECE));
        shard.ring.submit_and_wait(1).unwrap();
        shard.reap();
        assert!(shard.lane_read(0).is_none());
        assert_eq!(
            shard.lane(0).steps.len(),
            2,
            "the old read was taken for the new job"
        );
        run_lane(&mut shard, 0);
        assert_eq!(shard.lane_read(0).unwrap(), b"other");
        assert!(shard.lane(0).error.is_none());
    }
}
