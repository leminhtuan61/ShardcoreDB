//! The event loop of a thread whose shard is replicated.
//!
//! On a server started with `--peers`, a command on a key is not executed
//! when it arrives. The dispatcher hands it to the shard's member of its
//! replication group ([`dispatch::replicated`](crate::dispatch::replicated)),
//! which says when it runs: a write once its log entry is in the shard's
//! log file, synced, and committed; a read once the member has confirmed
//! that it still leads. This module is the part of the loop that keeps the
//! member going. The member does no I/O and reads no clock, so every
//! iteration of the loop does this for it, around what the loop does
//! anyway:
//!
//! ```text
//! reap                    completions of the log file are recorded by the file
//! begin_replicated        the member is told how far its log is written and
//!                         synced; a log that failed ends the server here.
//!                         Then one tick for every tick interval that has passed,
//!                         for the member and for the connections to other nodes
//! bytes of other nodes    on_peer: what arrives on a connection to another node
//!                         goes through its link into the member, frame by frame
//! requests of clients     dispatch_replicated: writes and reads are handed in
//!                         (not executed)
//! batches of other threads    the same, for the keys of this shard
//! end_replicated          once: the member puts together what follows from all
//!                         of it. Committed writes are executed and reads run,
//!                         their replies complete reply slots or go into the
//!                         batches for other threads; refusals are answered.
//!                         The frames for other nodes are appended to the output
//!                         of their connections. The bytes for the log are
//!                         queued on the log file's job, one write and at most
//!                         one sync per iteration.
//!                         The member hands out a bounded part of what is
//!                         committed; if more is left, the loop does not sleep
//!                         before the next iteration
//! sweep, cleaner          by the time the log has been applied up to
//! send                    the replies of this iteration leave with the one
//!                         submit that also starts the write of the log
//! ```
//!
//! A write is therefore acknowledged at the earliest in the iteration after
//! the one that took it: the completion of its log write (and sync) ends
//! the wait of the loop, the member is told, and the same
//! [`end_replicated`](Worker::end_replicated) commits and executes it. While
//! a write of the log is in the kernel, what further iterations want
//! written queues up behind it and goes out as one write when it completes
//! ([`WalFile`]); that is all the batching there is, and it needs no timer.
//!
//! # Nodes
//!
//! `--peers` names every node of the cluster. Each shard is a group with
//! one member per node, and the thread of a shard talks to the same thread
//! of every other node over connections of its own ([`peer`](crate::peer)):
//! it listens on the node's peer port plus its own number, on the address
//! the server is bound to. What the member has for other nodes
//! ([`Output::frames`]) is routed to those connections by the shard's
//! [`Links`], which also take the handshake and the frames out of what
//! arrives; a frame for a node that is not connected is dropped, and the
//! protocol sends again what matters.
//!
//! The leaders of all shards are brought to one node by the policy of the
//! members, which see each other through the [`NodeStatus`] that the
//! threads of the node share. The thread publishes the state of its shard
//! there at every tick and after every iteration, and figures for `INFO`
//! at every tick.
//!
//! A node whose handshake is not accepted (another cluster id, another
//! number of threads, another layout of the shards) is refused: the
//! connection is closed and the difference is written to the error output
//! with the value of either side, once per difference and thread. If that
//! happens on a node of which no thread has accepted the handshake of any
//! other node since it started, the node takes itself for the one that is
//! set up wrongly and stops with that message. (Of two nodes that meet
//! first and differ, both stop: neither can tell which of them is right.)
//!
//! A server whose `--peers` names it alone runs none of the transport:
//! every shard is a group of one member, and the frames it has are for
//! nobody. Everything else is the same: a write is acknowledged only after
//! it is in the log file (and synced, see below), and a restart rebuilds
//! each shard from its newest snapshot and the log behind it.
//!
//! # Syncing
//!
//! With `--wal-sync always` the file is synced whenever the member says so
//! ([`Output::sync`]), which is after every write of entries: a write of a
//! client is answered when its entry is on the disk. With `never` the
//! member counts entries as safe once they are written
//! ([`ShardConfig::sync_entries`] off) and the file is synced only for what
//! the member waits for under every setting ([`Output::must_sync`]: a new
//! term or vote, a new segment). Entries reach the disk when the kernel
//! writes them out: an answered write survives the end of the process, and
//! not a loss of power or a crash of the machine.
//!
//! # Starting
//!
//! [`Worker::replicate`] runs on the thread, before it serves anything,
//! with blocking calls:
//!
//! 1. reads the files of the shard's log ([`WalFile::open`]) and opens the
//!    member from them and from what the snapshot stands for that the
//!    store was loaded from ([`Replica::open`]; see *Snapshots*), which
//!    says where the log ends and what to do with the files first;
//! 2. does that (cuts off what a crash left behind the last whole record,
//!    or begins the first file) and waits for the sync;
//! 3. on a node that is alone in its cluster, lets the member elect
//!    itself, without waiting for the election timeout to pass in real
//!    time: it has nobody to wait for. On the way the member hands out
//!    every entry of the log behind the snapshot, a bounded number at a
//!    time, and they are executed like any committed write, each at the
//!    time its entry carries, so the store is what it was when the last
//!    acknowledged write was executed;
//! 4. on a node of a cluster, begins to listen for the other nodes and to
//!    dial them. How much of the log is committed is for the group to
//!    say, so nothing of it is executed before the node has heard from a
//!    leader or become one; until then its clients are told to try again.
//!
//! Only then does the thread report that it is ready, and the server starts
//! to accept connections when all threads are.
//!
//! # Time
//!
//! A write is executed at the time of its log entry, which is the time of
//! the iteration that proposed it, and a read at the member's time for
//! reads: the clock of the iteration, or the time of the log if that is
//! later. A read removes no key that has expired. The expiry sweep and the
//! log cleaner go by the time the log has been applied up to, never by the
//! clock, so that what they remove is the same on every member, and after
//! a restart from the log; when they run still follows the clock. On a
//! shard that gets no writes the leader moves that time with entries of
//! its own. See *Time* in [`dispatch::replicated`](crate::dispatch::replicated).
//!
//! # Memory
//!
//! With `--max-memory` a write is refused (`-OOM`) before it is put into
//! the log, if the shard is not sure to have room for it and for the
//! writes that are on their way. What is in the log is stored by every
//! member, beyond the limit if it must be; a member that gets no memory at
//! all for a write of its log stops the server, like a log that fails. See
//! *Memory* in [`dispatch::replicated`](crate::dispatch::replicated).
//!
//! The ticks of the member are counted on a monotonic clock, read once per
//! iteration and only on a replicated server. The loop does not sleep past
//! the next tick.
//!
//! # Snapshots
//!
//! The log of a shard does not grow for ever. The member asks for a
//! snapshot of the store ([`Do::Snapshot`]) when the segment of the log it
//! writes to has `--raft-snapshot-bytes` bytes, and `BGSAVE` and `SAVE` ask
//! every shard for one. Either way the loop begins it between two
//! iterations, where the store is at the end of a log entry
//! ([`Replica::begin_snapshot`]), and the shard writes its own file
//! (`persist::replicated`, at most two shards of the node at a time). An
//! iteration that cannot begin one (the store is in the middle of an entry,
//! the shard is still removing the files of the snapshot before, both
//! slots of the node are taken) tries again shortly.
//!
//! ```text
//! begin_replicated   the snapshot has ended:  durable -> snapshot_durable
//!                                             failed  -> snapshot_failed
//!                    its backlog is over the limit -> hold_apply
//!                    and under half of it again    -> release_apply
//! end_replicated     finish: a member that was told of a durable snapshot
//!                    begins a new segment of its log with the snapshot's
//!                    mark, and names the segments before it once the new
//!                    one is synced; the log files do both ([`WalFile`])
//!                    a snapshot is wanted -> begin_snapshot, the shard
//!                    begins its file
//! snapshot           the file is written a step per iteration
//! ```
//!
//! **Truncation.** Only after the file is renamed and its directory synced
//! is the member told. It then cuts the log: a new segment file is
//! created, written, synced, and the directory synced; only then are the
//! files of the segments before it removed, and the directory synced
//! again. In memory the member drops the entries before the snapshot
//! except the last `--raft-snapshot-bytes` of them (64 MiB at most). The
//! snapshot files before the new one are removed by the shard once the new
//! one is durable.
//!
//! **The thread does not wait for the disk.** Writing the file is requests
//! on the ring like any other, and the walk through the store takes a
//! bounded step per iteration. What a server that stands alone does when
//! writes change keys faster than the disk takes their old values, which
//! is to wait in the middle of an operation, does not happen here: while
//! more than the limit is waiting to be written, the member is told to
//! hold apply. It goes on taking and committing entries and answering
//! heartbeats and reads; writes are answered when apply goes on, and above
//! [`ShardConfig::max_backlog`] unapplied entries they are refused
//! (`-TRYAGAIN`). The sweep and the cleaner do nothing meanwhile.
//! How long the iterations take meanwhile is measured; see *Bounded
//! iterations*.
//!
//! **`BGSAVE`, `SAVE`, `LASTSAVE`.** The thread that takes `BGSAVE` or
//! `SAVE` asks every shard, as on a server that stands alone, and each
//! answers when a snapshot it began after the question is durable, or at
//! once if its store holds nothing that its last snapshot does not. There
//! is no manifest to write: `SAVE` is answered when every shard has
//! answered. `LASTSAVE` is the oldest of the times at which the shards'
//! last snapshots were begun.
//!
//! **Starting.** A shard is loaded from its newest snapshot file that is
//! intact, with every key it holds whatever the clock says, and the member
//! is opened with what that snapshot stands for: it executes the log
//! behind it. The file and its directory are synced before the member is
//! told that its log is: a process that went down between the rename of a
//! snapshot and the sync of the directory leaves a file that a restart
//! uses and a loss of power could still take.
//!
//! **Other nodes.** A member that is too far behind for the log of the
//! leader, because the leader has cut it short or because the member is
//! new, is sent the leader's snapshot file, and replaces its store by it;
//! see the module `transfer`. Every node snapshots its shards and cuts
//! their logs on its own, whether it leads or not.
//!
//! # Bounded iterations
//!
//! How long an iteration takes does not depend on how much there is to
//! do, only on how much one iteration takes of it:
//!
//! * **Committed entries.** The writes that one iteration hands in are
//!   cut into log entries of about 256 KiB, and an iteration executes the
//!   committed entries that add up to as much (and one entry whatever its
//!   length: a single request can be longer); the member says that more
//!   is left ([`Output::more`]) and the loop goes round again without
//!   sleeping. A member that holds apply for a snapshot therefore stops
//!   changing the store within 256 KiB of writes.
//! * **A snapshot that arrives.** An iteration writes and loads one piece
//!   of it, 64 KiB, however many have arrived; see the module `transfer`.
//! * **A snapshot that is sent.** A piece is read by the kernel while the
//!   loop does other things, and an iteration copies one piece into its
//!   frames.
//! * **A snapshot that is written.** A bounded step of the walk through
//!   the store per iteration, as on a server that stands alone.
//!
//! `INFO persistence` says how long the longest iteration was during
//! which the shard of the thread was writing a snapshot or one was
//! travelling: `snapshot_longest_iteration_usec`, from the completions to
//! the next wait, by the clock; `snapshot_longest_iteration_cpu_usec`, the
//! processor time the thread used in that same iteration; and
//! `snapshot_longest_work_usec`, the most processor time that any such
//! iteration used. The last is what the loop did. Where the first is
//! longer than the second, the thread was not running for the difference:
//! the machine gave its processor to something else, or the thread waited
//! in the kernel.
//!
//! # Ready
//!
//! A node answers `PING` as soon as its threads have started, which on a
//! node of a cluster is before it has heard from the others: a command on
//! a key is then told to try again. `INFO replication` says when that is
//! over. A shard is ready (`ready=1` in its line) when
//!
//! * it knows a leader (on the node that leads it: it serves it),
//! * its store holds the effect of the log up to the entry that was known
//!   to be committed when it first knew a leader after the start of the
//!   server, so what the node had acknowledged before it went down has
//!   been executed again, and
//! * its store is not being replaced by a snapshot of another node.
//!
//! `shards_ready` counts them and `ready:1` says that all are. A shard is
//! no longer ready while it has no leader, and while a snapshot arrives. A
//! node that is behind the others counts as ready once it has executed
//! what it has itself: whether it has everything the leader has is in the
//! `commit` and `applied` of the shard's line on either node, and
//! `loading=1` says that it is being sent a snapshot.
//!
//! # What is not there yet
//!
//! * **`--wal-sync interval`.** Nothing syncs the file on a timer; the
//!   server does not start with it.
//! * **Waiting instead of refusing.** While more than
//!   [`ShardConfig::max_backlog`] entries of the log are not applied, the
//!   member refuses writes (`-TRYAGAIN`). The loop does not stop reading
//!   requests before that point.
//!
//! # Failures
//!
//! A write or a sync of the log file that fails ends the log
//! ([`WalFile::failed`]), and a committed entry that cannot be read or
//! cannot be stored ends the member ([`Stop`]). Either way the shard cannot go on, and the
//! server is no use without it: the loop returns the error, which stops
//! all threads. A restart opens the shard from its files again.

mod transfer;

use std::cell::Cell;
use std::fs::{self, File};
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use std::net::TcpListener;

use io_uring::squeue;
use shardcoredb_replication::group::{Role, warnings_to_stderr};
use shardcoredb_replication::members::MemberTable;
use shardcoredb_replication::node::{NodeConfig, ShardState, ShardStatus};
use shardcoredb_replication::peer::Mismatch;
use shardcoredb_replication::shard::{Do, Links, Output, ShardConfig, SnapshotMeta};
use shardcoredb_replication::wal::SnapshotMark;
use shardcoredb_storage::{Engine, ShardStore};

use self::transfer::Transfers;
use super::{RECV_GROUP, Worker};
use crate::cluster::{NodeStatus, Settings, ShardFigures, WalSync};
use crate::dispatch::replicated::{Replica, Stop, Waiting};
use crate::dispatch::{SHARD_LAYOUT, ShardOutcome};
use crate::info::unix_time_ms;
use crate::peer::{self, Event, Peers};
use crate::persist::replicated::Refused;
use crate::persist::{Shard, SnapshotDir, WAL_USER_DATA};
use crate::server::StartError;
use crate::shardsnap::{Mark, recover_engine, shard_dir_name};
use crate::snapshot::{LastIncluded, REPLICATED_FORMAT_VERSION, ShardFile};
use crate::walfile::{RESERVE_BYTES, WalConfig, WalFile};

/// The policy that brings the leaders of all shards to one node acts on
/// the leader of the first shard once it has been the same for this many
/// ticks.
const SETTLE_TICKS: u32 = 2;

/// A shard writes a snapshot when the segment of its log has this many
/// bytes, unless `--raft-snapshot-bytes` says otherwise.
const SNAPSHOT_BYTES: u64 = 64 << 20;

/// After a snapshot, the member keeps at most this many bytes of the
/// entries before it in memory, and no more than a segment of the log
/// holds.
const KEEP_BYTES: u64 = 64 << 20;

/// The writes that one iteration hands in go into log entries of about
/// this many bytes, and an iteration executes the committed entries that
/// add up to this many; see *Bounded iterations* in the [module](self)
/// documentation. A single request that is longer is an entry of its own.
const APPLY_BYTES: usize = 256 * 1024;

/// The space of a log file is reserved at least this many bytes at a time.
const MIN_RESERVE_BYTES: u64 = 1 << 20;

/// A snapshot that could not be begun because the shard was still busy
/// with the one before, or because as many shards as may were writing one,
/// is tried again after this long.
const RETRY_BUSY: Duration = Duration::from_millis(20);

/// A snapshot that could not be written is tried again after this long at
/// the earliest.
const RETRY_FAILED: Duration = Duration::from_secs(1);

/// While a snapshot that arrived is made durable on another thread, or a
/// step of one waits for the shard to let go of its store, the loop looks
/// this often.
const TRANSFER_POLL: Duration = Duration::from_millis(1);

/// The snapshot a shard is writing.
#[derive(Debug, Clone, Copy)]
struct Writing {
    /// The log entry it ends at.
    index: u64,
    /// The generation of the snapshot of every shard that it answers
    /// (`BGSAVE`, `SAVE`), if it was begun after such a question.
    generation: Option<u64>,
    /// When it was begun, in Unix seconds.
    begun_s: u64,
}

/// What the loop keeps about the snapshots of its shard; see *Snapshots*
/// in the [module](self) documentation.
#[derive(Debug, Default)]
struct Snapshots {
    /// The member asked for a snapshot, and none was begun since.
    wanted: bool,
    /// `BGSAVE` or `SAVE` asked for one under this generation, and none
    /// was begun since.
    asked: Option<u64>,
    writing: Option<Writing>,
    /// No snapshot is begun before this.
    retry_at: Option<Instant>,
    /// The file of the last snapshot that is durable; of the one the shard
    /// was loaded from, at first.
    last: ShardFile,
    /// The member holds apply because of the backlog of the snapshot.
    holding: bool,
    /// The thread is past its start, where the log of a node that is
    /// alone is executed.
    serving: bool,
}

/// What a shard was loaded from at the start of its thread.
#[derive(Debug)]
pub(super) struct Restored {
    /// What the snapshot stands for; `None` if the shard has none.
    base: Option<SnapshotMeta>,
    /// Its file.
    file: ShardFile,
    /// The finished snapshot files in the shard's directory.
    files: Vec<String>,
    /// Number of files newer than the one loaded that could not be used.
    passed_over: usize,
}

/// Loads shard `shard` of a server with `threads` threads from the newest
/// snapshot file in its directory that is intact, and syncs that file and
/// the directory; see *Snapshots* in the [module](self) documentation.
/// Returns the store, the directory and what was found. Blocks.
pub(super) fn restore(
    settings: &Settings,
    shard: usize,
    threads: usize,
    max_memory: usize,
) -> Result<(Engine, Arc<SnapshotDir>, Restored), StartError> {
    let path = settings.data_dir.join(shard_dir_name(shard));
    let failed = |what: &std::path::Path, error: io::Error| StartError::ReplicatedShard {
        shard,
        reason: format!("{}: {error}", what.display()),
    };
    if !path.is_dir() {
        fs::create_dir_all(&path).map_err(|error| failed(&path, error))?;
        // The entry of the new directory in the data directory.
        File::open(&settings.data_dir)
            .and_then(|dir| dir.sync_all())
            .map_err(|error| failed(&settings.data_dir, error))?;
    }
    let new = || transfer::new_store(max_memory / threads);
    let recovered =
        recover_engine(&path, shard, threads, SHARD_LAYOUT, new).map_err(StartError::Snapshot)?;
    for unusable in &recovered.passed_over {
        eprintln!(
            "shardcoredb: shard {shard}: a snapshot file cannot be used, an older one is              loaded in its place: {unusable}"
        );
    }
    let dir = SnapshotDir::open(&path).map_err(|error| failed(&path, error))?;
    let mut restored = Restored {
        base: None,
        file: ShardFile::default(),
        files: recovered.files,
        passed_over: recovered.passed_over.len(),
    };
    if let Some(snapshot) = recovered.snapshot {
        let name = path.join(&snapshot.name);
        let len = File::open(&name)
            .and_then(|file| {
                file.sync_all()?;
                Ok(file.metadata()?.len())
            })
            .map_err(|error| failed(&name, error))?;
        File::open(&path)
            .and_then(|dir| dir.sync_all())
            .map_err(|error| failed(&path, error))?;
        restored.file = ShardFile {
            len,
            records: snapshot.loaded.keys,
        };
        restored.base = Some(SnapshotMeta {
            mark: SnapshotMark {
                index: snapshot.mark.last.index,
                term: snapshot.mark.last.term,
            },
            // The file names the members by id; that is all a cluster
            // whose members never change has to know of them.
            members: MemberTable::from_ids(
                &snapshot.mark.last.voters,
                &snapshot.mark.last.learners,
            ),
            now_ms: snapshot.mark.applied_ms,
        });
    }
    Ok((recovered.store, Arc::new(dir), restored))
}

/// What the loop of a replicated shard keeps besides the dispatcher, which
/// holds the member, and the shard, which holds the log files.
pub(super) struct Replication {
    /// What the member wants done after an iteration; kept for its
    /// buffers.
    out: Output<Waiting>,
    /// What the shards of this node know of each other.
    status: Arc<NodeStatus>,
    /// The connections of the shard to the same shard of other nodes, as
    /// the member's protocol sees them,
    links: Links,
    /// and the sockets under them; `None` on a node that is alone.
    peers: Option<Peers>,
    /// The other nodes.
    others: Vec<u64>,
    /// Differences in setup for which a connection was refused; each is
    /// reported once.
    refused: Vec<Mismatch>,
    /// Frames for other nodes that were dropped because the output of
    /// their connection was full.
    frames_dropped: u64,
    /// Length of one tick.
    tick: Duration,
    /// When the next tick is due.
    next_tick: Instant,
    /// `false` with `--wal-sync never`: the log is synced only where the
    /// member waits for the sync under every setting.
    sync_entries: bool,
    snapshots: Snapshots,
    /// The snapshots that travel between this node and the others.
    transfers: Transfers,
    /// When this iteration began, and when the loop was last about to wait
    /// for completions: an iteration lasts from the one to the other. With
    /// each, the processor time the thread had used by then, if the
    /// iteration is measured.
    began: Instant,
    began_cpu: Duration,
    idle_at: Cell<(Instant, Duration)>,
    /// The shard was writing a snapshot when this iteration began, or one
    /// was travelling: the iteration is measured.
    measured: bool,
    /// The entry up to which the log was known to be committed when the
    /// shard first knew a leader after the start of the server; `None`
    /// before that. See *Ready* in the [module](self) documentation.
    caught_up: Option<u64>,
    /// What the shard last said about being ready.
    ready: bool,
}

/// How shard `shard` of a server with `threads` threads is replicated
/// under `settings`.
fn shard_config(
    settings: &Settings,
    shard: usize,
    threads: usize,
    max_memory: usize,
) -> ShardConfig {
    let voters: Vec<u64> = settings.peers.iter().map(|peer| peer.id).collect();
    let mut node = NodeConfig::new(settings.node_id, &voters, threads as u32);
    node.election_ticks = settings.election_ticks;
    // The other shards give the first one time to find a leader, and that
    // node time to ask for them.
    node.shard_election_ticks = 2 * settings.election_ticks + SETTLE_TICKS as usize + 3;
    node.heartbeat_ticks = settings.heartbeat_ticks;
    node.settle_ticks = SETTLE_TICKS;
    let mut config = ShardConfig::new(node, shard as u32);
    config.cluster = settings.cluster_id;
    config.shard_layout = SHARD_LAYOUT;
    config.snapshot_format = REPLICATED_FORMAT_VERSION;
    config.max_memory = max_memory as u64;
    config.snapshot_bytes = settings.snapshot_bytes.unwrap_or(SNAPSHOT_BYTES);
    config.keep_bytes = KEEP_BYTES.min(config.snapshot_bytes);
    config.snapshot_chunk_bytes = transfer::CHUNK_BYTES;
    config.max_entry_bytes = APPLY_BYTES;
    config.apply_bytes = APPLY_BYTES;
    config.sync_entries = settings.wal_sync != WalSync::Never;
    config
}

/// The processor time this thread has used since it started.
fn thread_cpu_time() -> Duration {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `time` is a timespec of this thread's own; the clock is one
    // that every thread has.
    let failed = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) } != 0;
    if failed {
        return Duration::ZERO;
    }
    Duration::new(time.tv_sec as u64, time.tv_nsec as u32)
}

fn log_failed(shard: usize, error: &dyn std::fmt::Display) -> io::Error {
    io::Error::other(format!(
        "the write-ahead log of shard {shard} cannot be written: {error}. Nothing that was \
         answered is lost; the server stops, and starts again from the log files"
    ))
}

impl peer::Submit for Shard {
    unsafe fn push(&mut self, sqe: squeue::Entry) -> io::Result<()> {
        // SAFETY: the contract is the caller's, and the same.
        unsafe { Shard::push(self, sqe) }
    }
}

fn member_failed(shard: usize, stop: Stop) -> io::Error {
    let lost = if stop.lost_entries() {
        " without having voted or answered another node since it found out. That is what a \
         data directory that was emptied or put back from a copy looks like, or one whose \
         disk lost what was written and not synced. Such a node cannot rejoin its cluster: \
         the nodes of a cluster are fixed, and the others count on what this one had \
         acknowledged. Do not start it again on this directory"
    } else {
        ""
    };
    io::Error::other(format!(
        "shard {shard} cannot go on: {stop}. The server stops{lost}"
    ))
}

impl Worker {
    /// Makes this the thread of a replicated shard, whose store was loaded
    /// from `restored`; see *Starting* in the [module](self) documentation.
    /// Blocks. Returns the number of keys the shard holds after its log
    /// was executed.
    pub(super) fn replicate(
        &mut self,
        settings: &Settings,
        status: Arc<NodeStatus>,
        listener: Option<TcpListener>,
        max_memory: usize,
        restored: Restored,
    ) -> Result<u64, StartError> {
        let shard = self.id;
        let threads = self.outboxes.len();
        let failed = |reason: String| StartError::ReplicatedShard { shard, reason };

        let config = shard_config(settings, shard, threads, max_memory);
        let links = Links::new(config.hello());
        let mut wal_config = WalConfig::new(&settings.data_dir, config.identity(), WAL_USER_DATA);
        // A segment ends at about the length a snapshot is taken at.
        wal_config.reserve_bytes = RESERVE_BYTES.min(config.snapshot_bytes.max(MIN_RESERVE_BYTES));
        let (mut wal, recovered) =
            WalFile::open(wal_config).map_err(|error| failed(error.to_string()))?;
        let base = restored.base.as_ref();
        let based_on = base.map_or(0, |base| base.mark.index);
        let opened = Replica::open(config, base, &recovered.segments(), &warnings_to_stderr());
        let (mut replica, start) = match opened {
            Ok(opened) => opened,
            Err(error) => {
                // Which file, and where in it, if it is about a file.
                let mut reason = match wal.locate(&recovered, &error) {
                    Some(located) => located.to_string(),
                    None => format!("{}: {error}", wal_dir(settings, shard)),
                };
                if restored.passed_over > 0 {
                    reason.push_str(
                        " (the newest snapshot file of the shard could not be used, and the \
                         log may not reach back to the one before it)",
                    );
                }
                return Err(failed(reason));
            }
        };
        wal.start(&start)
            .map_err(|error| failed(error.to_string()))?;
        // The member holds the entries now.
        drop(recovered);

        let store = self.dispatcher.store_mut();
        if let Some(slots) = self.state.snapshot_slots() {
            store.snapshot_on_its_own(slots, restored.files);
        }
        store.set_wal(Box::new(wal));
        // A file job for every other node, to read the snapshots they are
        // sent.
        store.set_lanes(settings.peers.len().saturating_sub(1));
        store
            .settle_wal()
            .map_err(|error| failed(format!("{}: {error}", wal_dir(settings, shard))))?;
        // Only what the file says is synced is reported, and with it
        // every file before the one the log goes on in.
        let synced = store.wal().map(WalFile::synced);
        if synced != Some((start.segment, start.end)) {
            return Err(failed(format!(
                "{}: the log files were not synced",
                wal_dir(settings, shard)
            )));
        }
        replica.wal_synced(start.segment, start.end);
        self.dispatcher.replicate(replica);
        self.dispatcher.set_node(Arc::clone(&status));

        // The listener is bound before the data directory is written: on
        // the address the server is bound to, at the port of this thread
        // in the node's range.
        let others: Vec<u64> = settings
            .peers
            .iter()
            .map(|peer| peer.id)
            .filter(|id| *id != settings.node_id)
            .collect();
        let mut peers = None;
        if let Some(listener) = listener.filter(|_| !others.is_empty()) {
            let unreachable = |error: &dyn std::fmt::Display| StartError::Peers(error.to_string());
            let remotes = peer::remotes(settings, shard).map_err(|error| {
                unreachable(&format!(
                    "thread {shard} cannot find the other nodes of --peers: {error}"
                ))
            })?;
            let config = peer::Config::new(settings.node_id, remotes, RECV_GROUP);
            let mut transport = Peers::new(config, listener);
            transport
                .start(self.dispatcher.store_mut())
                .map_err(StartError::Uring)?;
            peers = Some(transport);
        }

        self.replication = Some(Box::new(Replication {
            out: Output::new(),
            status,
            links,
            peers,
            others: others.clone(),
            refused: Vec::new(),
            frames_dropped: 0,
            tick: settings.tick,
            next_tick: Instant::now() + settings.tick,
            sync_entries: settings.wal_sync != WalSync::Never,
            snapshots: Snapshots {
                last: restored.file,
                ..Snapshots::default()
            },
            transfers: Transfers::new(
                settings.data_dir.join(shard_dir_name(shard)),
                shard,
                threads,
                max_memory / threads,
                others,
            ),
            began: Instant::now(),
            began_cpu: Duration::ZERO,
            idle_at: Cell::new((Instant::now(), Duration::ZERO)),
            measured: false,
            caught_up: None,
            ready: false,
        }));
        // The commit of a write already gathers the replies of a
        // connection: holding them back for each other would only add a
        // wake-up per millisecond.
        self.hold_ms = 0;
        // Nearly every result of a connection now waits for the log. A
        // new connection is charged the soft limit for each, as on a
        // server that executes most commands at once, or its first
        // pipeline would have all its replies made before any of them
        // counts. It is let off sooner, so that it does not get one
        // request through per commit for long.
        self.quick_estimate = true;

        if settings.peers.len() == 1 {
            self.elect_alone(settings)
                .map_err(|error| failed(error.to_string()))?;
        }
        if let Some(replication) = self.replication.as_deref_mut() {
            replication.snapshots.serving = true;
        }
        let executed = self.dispatcher.replica().map_or(0, |replica| {
            replica.applied().0.index.saturating_sub(based_on)
        });
        // On a node of a cluster the log is executed once a leader says how
        // much of it is committed.
        let alone = settings.peers.len() == 1;
        match restored.base {
            Some(_) if alone => eprintln!(
                "shardcoredb: shard {shard}: loaded {} keys from the snapshot at log entry \
                 {based_on}, executed {executed} log entries behind it",
                restored.file.records
            ),
            Some(_) => eprintln!(
                "shardcoredb: shard {shard}: loaded {} keys from the snapshot at log entry \
                 {based_on}",
                restored.file.records
            ),
            None if alone => eprintln!(
                "shardcoredb: shard {shard}: no snapshot, executed {executed} log entries"
            ),
            None => {}
        }
        Ok(self.dispatcher.store().len() as u64)
    }

    /// Lets the member of a group of one become its leader, and with that
    /// execute the log, before the thread serves; see *Starting* in the
    /// [module](self) documentation. The ticks an election takes are given
    /// one after another, each followed by what the loop does for the
    /// member in an iteration, with the writes of the log waited for.
    /// While the member has more of the log to hand out, no tick is given:
    /// the log is executed a bounded part per iteration.
    fn elect_alone(&mut self, settings: &Settings) -> io::Result<()> {
        // The shards other than the first wait longest, twice their
        // election timeout at most.
        let mut ticks = 4 * (2 * settings.election_ticks + SETTLE_TICKS as usize + 3) + 16;
        loop {
            self.report_wal()?;
            let more = self.wants_finish();
            let restored = self.dispatcher.replica().is_some_and(|replica| {
                replica.status() == ShardStatus::Serving && replica.backlog() == 0
            });
            if restored && !more {
                break;
            }
            if !more {
                if ticks == 0 {
                    break;
                }
                ticks -= 1;
                if let (Some(replication), Some(replica)) =
                    (self.replication.as_deref(), self.dispatcher.replica_mut())
                {
                    replica.tick(&replication.status.view);
                }
            }
            self.now_ms = unix_time_ms();
            self.end_replicated()?;
            self.dispatcher
                .store_mut()
                .settle_wal()
                .map_err(|error| log_failed(self.id, &error))?;
        }
        // A member that does not serve yet gets there by the ticks of the
        // loop; until then its clients are told to try again.
        if let Some(replication) = self.replication.as_deref_mut() {
            replication.next_tick = Instant::now() + replication.tick;
        }
        Ok(())
    }

    /// Tells the member how far its log is written and synced, and starts
    /// the next request of the log's job if the completion of the last one
    /// left it one. A log that has failed is the end.
    fn report_wal(&mut self) -> io::Result<()> {
        let Some(wal) = self.dispatcher.store().wal() else {
            return Ok(());
        };
        if let Some(error) = wal.failed() {
            return Err(log_failed(self.id, error));
        }
        let (written, synced) = (wal.written(), wal.synced());
        if let Some(replica) = self.dispatcher.replica_mut() {
            replica.wal_written(written.0, written.1);
            replica.wal_synced(synced.0, synced.1);
        }
        self.dispatcher.store_mut().start_wal();
        Ok(())
    }

    /// The beginning of an iteration of a replicated shard, after the
    /// completions were reaped and before any request is looked at: what
    /// became of the log, then the ticks that are due. In this order a
    /// sync that has completed lets this very iteration answer what waited
    /// for it, and a member that has lost its place refuses the requests
    /// of this iteration instead of taking them.
    pub(super) fn begin_replicated(&mut self) -> io::Result<()> {
        self.report_wal()?;
        self.snapshot_ended();
        self.pace_apply();
        let now = Instant::now();
        let id = self.id as u32;
        let writing = self.dispatcher.store().own_snapshot_writing();
        let travelling = self
            .replication
            .as_deref()
            .is_some_and(|replication| replication.transfers.active());
        let Self {
            dispatcher,
            replication,
            state,
            ..
        } = self;
        let (Some(replication), (store, Some(replica))) =
            (replication.as_deref_mut(), dispatcher.store_and_replica())
        else {
            return Ok(());
        };
        if replication.measured {
            let (idle_at, idle_cpu) = replication.idle_at.get();
            state.snapshot_iteration(
                idle_at.saturating_duration_since(replication.began),
                idle_cpu.saturating_sub(replication.began_cpu),
            );
        }
        replication.began = now;
        replication.measured = writing || travelling;
        if replication.measured {
            replication.began_cpu = thread_cpu_time();
        }
        if now < replication.next_tick {
            return Ok(());
        }
        // Every tick that is due, however late the thread is: the member
        // counts its timeouts in them, and so does the transport.
        while now >= replication.next_tick {
            replica.tick(&replication.status.view);
            // The thread takes nothing from the other nodes while it has
            // more of a snapshot than it has loaded: the member answers
            // for the heartbeats it does not see meanwhile.
            if replication.transfers.congested() {
                replica.snapshot_waits();
            }
            if let Some(peers) = &mut replication.peers {
                peers.tick(store, &mut replication.links)?;
            }
            replication.next_tick += replication.tick;
        }
        let peers = replication.peers.as_ref();
        let connected = |node: &&u64| peers.is_some_and(|peers| peers.connected(**node));
        let figures = ShardFigures {
            commit: replica.group().commit_index(),
            applied: replica.applied().0.index,
            peers_connected: replication.others.iter().filter(connected).count() as u32,
            frames_dropped: replication.frames_dropped,
            sending: replica.sending() as u32,
            loading: replica.empty() || replica.loading(),
            stats: replica.stats(),
        };
        replication.status.publish(id, &figures);
        Ok(())
    }

    /// A completion of a request of a connection to another node, or of
    /// the listener for them: bytes that arrived go through the link of
    /// their connection into the member.
    pub(super) fn on_peer(&mut self, completion: (u64, i32, u32)) -> io::Result<()> {
        let Self {
            dispatcher,
            replication,
            bufs,
            ..
        } = self;
        let (Some(replication), (store, Some(replica))) =
            (replication.as_deref_mut(), dispatcher.store_and_replica())
        else {
            return Ok(());
        };
        let Some(peers) = &mut replication.peers else {
            return Ok(());
        };
        // SAFETY: the completion was reaped from this thread's ring, which
        // `store` queues on, and is handed in once; `bufs` is registered
        // there as `RECV_GROUP`, the group the transport was set up with.
        unsafe { peers.complete(store, bufs, &mut replication.links, replica, completion)? };
        Ok(())
    }

    /// Sends what the member has for other nodes, and acts on what became
    /// of the connections to them since the last iteration: a node that
    /// is gone is reported to the member, and one that is set up
    /// differently is refused; see *Nodes* in the [module](self)
    /// documentation.
    fn talk_to_peers(&mut self) -> io::Result<()> {
        let id = self.id;
        let Self {
            dispatcher,
            replication,
            ..
        } = self;
        let (Some(replication), (store, Some(replica))) =
            (replication.as_deref_mut(), dispatcher.store_and_replica())
        else {
            return Ok(());
        };
        // What the other shards of the node go by, and multi-key commands:
        // not only at the ticks, so that a shard that has just begun to
        // serve is known to.
        let group = replica.group();
        let state = ShardState {
            leader: group.leader(),
            term: group.term(),
            led: group.role() == Role::Leader,
            serving: replica.status() == ShardStatus::Serving,
        };
        replication.status.view.publish(id as u32, state);
        // See *Ready* in the module documentation.
        if replication.caught_up.is_none() && state.leader != 0 {
            replication.caught_up = Some(group.commit_index());
        }
        let applied = replica.applied().0.index;
        let ready = replication
            .caught_up
            .is_some_and(|commit| applied >= commit)
            && !replica.empty()
            && (state.serving || (!state.led && state.leader != 0));
        if ready != replication.ready {
            replication.ready = ready;
            replication.status.set_ready(id as u32, ready);
        }

        // The handshake of a new connection, and the frames by connection.
        replication.links.route(&mut replication.out, replica);
        let Some(peers) = &mut replication.peers else {
            replication.out.sends.clear();
            return Ok(());
        };
        peers.send(store, &mut replication.out.sends)?;
        let events: Vec<Event> = peers.events().collect();
        for event in events {
            let mismatch = event.mismatch();
            match event {
                Event::Up { node, connection } => {
                    replication.status.set_matched();
                    eprintln!("shardcoredb: shard {id}: connected to node {node}");
                    // Not a reason to refuse the node: the leader decides
                    // what is taken, and every node stores what the log
                    // says. Said once for a node, not once per thread.
                    let theirs = replication.links.hello(connection);
                    if let Some(warning) = theirs
                        .and_then(|hello| replication.status.memory_of(node, hello.max_memory))
                    {
                        eprintln!("shardcoredb: {warning}");
                    }
                }
                Event::Down {
                    node, matched, why, ..
                } => {
                    if let Some(node) = node.filter(|node| !peers.connected(*node)) {
                        replica.peer_lost(node);
                        replication.transfers.lost(store, node);
                        if matched {
                            eprintln!(
                                "shardcoredb: shard {id}: the connection to node {node} is \
                                 gone ({why:?})"
                            );
                        }
                    }
                }
                Event::Dropped { frames, .. } => replication.frames_dropped += frames,
            }
            let Some(mismatch) = mismatch else {
                continue;
            };
            if !replication.refused.contains(&mismatch) {
                replication.refused.push(mismatch);
                eprintln!(
                    "shardcoredb: shard {id}: refused a connection with another node of \
                     --peers: {mismatch}"
                );
            }
            if !replication.status.matched() {
                // Nothing of another node was taken in and nothing was
                // sent to one. If this start was the first on the data
                // directory, the server removes what it wrote there when
                // its threads have ended.
                replication.status.set_refused();
                return Err(io::Error::other(format!(
                    "this node cannot join its cluster: {mismatch}. No other node of --peers \
                     has accepted this one since it started, so the server stops; start it \
                     with the settings of the other nodes"
                )));
            }
        }
        // A piece of a snapshot that is on its connection lets the member
        // ask for the next one, in an iteration of its own.
        let unsent = |node| peers.unsent(node);
        if replication.transfers.sent(store, replica, unsent) {
            replication.out.more = true;
        }
        // While more of a snapshot has arrived than the shard wants to
        // hold, the rest waits in the kernel.
        peers.hold(store, replication.transfers.congested())?;
        Ok(())
    }

    /// The end of an iteration of a replicated shard, once, after the
    /// requests of the connections and of the other threads were handed
    /// in: executes what the member releases, delivers the replies, and
    /// queues what the member wants in its log.
    pub(super) fn end_replicated(&mut self) -> io::Result<()> {
        let now_ms = self.now_ms;
        self.fed_late = false;
        let Self {
            id,
            dispatcher,
            conns,
            dirty,
            replication,
            state,
            limits,
            ..
        } = self;
        let Some(replication) = replication.as_deref_mut() else {
            return Ok(());
        };
        let out = &mut replication.out;
        // The pieces of a snapshot that were read for other nodes since
        // the last iteration leave with this one.
        if let (store, Some(replica)) = dispatcher.store_and_replica() {
            replication.transfers.pieces(store, replica);
        }
        dispatcher
            .finish_iteration(now_ms, out, |ticket, body| {
                // The connection is still there: a slot is not released
                // while results are outstanding.
                let Some(conn) = conns.get_mut(ticket.conn as usize).and_then(Option::as_mut)
                else {
                    debug_assert!(false, "result for a released connection");
                    return;
                };
                conn.replies.complete(ticket.slot, body);
                // One commit can release every command a connection has
                // sent: the hard limit holds between two of their
                // replies, not only once all of them are there.
                conn.give_up_over(limits, state);
                if conn.dead {
                    conn.replies.abandon();
                }
                if !conn.dirty {
                    conn.dirty = true;
                    dirty.push(ticket.conn);
                }
            })
            .map_err(|fatal| member_failed(*id, fatal))?;
        // A snapshot that another node needs, and one that arrives; see
        // the module `transfer`.
        replication.transfers.routed(&out.frames);
        if let (store, Some(replica)) = dispatcher.store_and_replica() {
            let transfers = &mut replication.transfers;
            transfers.read(store, replica, &out.reads);
            let loaded = transfers.load(store, replica, &mut out.loads);
            if let Some(file) = loaded.installed {
                replication.snapshots.last = file;
                state.shard_saved(*id, now_ms / 1000);
            }
            // The rest of what has arrived is loaded by the iterations
            // that follow, which do not wait for anything to happen.
            out.more |= loaded.more;
        }
        let sync_entries = replication.sync_entries;
        if dispatcher
            .store_mut()
            .wal_output(out, sync_entries)
            .is_err()
        {
            let reason = dispatcher
                .store()
                .wal()
                .and_then(WalFile::failed)
                .map_or_else(|| "the log is closed".to_owned(), ToString::to_string);
            return Err(log_failed(*id, &reason));
        }
        self.drive_snapshots();
        self.pace_apply();
        self.talk_to_peers()
    }

    /// Tells the member how the snapshot that the shard was writing has
    /// ended, and whoever asked every shard for one (`BGSAVE`, `SAVE`).
    fn snapshot_ended(&mut self) {
        let Some(ended) = self.dispatcher.store_mut().take_own_snapshot() else {
            return;
        };
        let Some(replication) = self.replication.as_deref_mut() else {
            return;
        };
        let snapshots = &mut replication.snapshots;
        let writing = snapshots.writing.take();
        let file = match ended {
            Ok(written) => {
                if let Some(replica) = self.dispatcher.replica_mut() {
                    replica.snapshot_durable(written.mark.last.index);
                }
                snapshots.last = ShardFile {
                    len: written.len,
                    records: written.records,
                };
                if let Some(writing) = writing {
                    self.state.shard_saved(self.id, writing.begun_s);
                }
                Some(snapshots.last)
            }
            Err(failed) => {
                eprintln!(
                    "shardcoredb: shard {}: no snapshot at log entry {}: {}. The log is kept \
                     as it is, and a snapshot is tried again",
                    self.id, failed.mark.last.index, failed.error
                );
                if let Some(replica) = self.dispatcher.replica_mut() {
                    replica.snapshot_failed(failed.mark.last.index);
                }
                snapshots.retry_at = Some(Instant::now() + RETRY_FAILED);
                None
            }
        };
        if let Some(generation) = writing.and_then(|writing| writing.generation) {
            self.dispatcher
                .shard_saved(ShardOutcome { generation, file });
        }
    }

    /// Begins a snapshot of the shard if the member or a client has asked
    /// for one and the store is at the end of a log entry; see *Snapshots*
    /// in the [module](self) documentation. After the steps of an
    /// iteration.
    fn drive_snapshots(&mut self) {
        let now_s = self.now_ms / 1000;
        let Self {
            id,
            dispatcher,
            replication,
            state,
            ..
        } = self;
        let Some(replication) = replication.as_deref_mut() else {
            return;
        };
        let asks = |step: &Do<Waiting>| matches!(step, Do::Snapshot(_));
        let snapshots = &mut replication.snapshots;
        snapshots.wanted |= replication.out.steps.iter().any(asks);
        if let Some(generation) = dispatcher.store_mut().take_snapshot_request() {
            snapshots.asked = Some(generation);
        }
        let due = snapshots.retry_at.is_none_or(|at| Instant::now() >= at);
        let pending = snapshots.wanted || snapshots.asked.is_some();
        if !pending || snapshots.writing.is_some() || !snapshots.serving || !due {
            return;
        }
        snapshots.retry_at = None;
        let Some(replica) = dispatcher.replica_mut() else {
            return;
        };
        let begun = replica.begin_snapshot();
        let whole = replica.applied_mark().is_some();
        let gone = replica.empty() || replica.stopped() || !replica.started();
        // What whoever asked every shard is told now, if anything.
        let mut answer = None;
        match begun {
            Some(meta) => {
                let index = meta.mark.index;
                let mark = Mark {
                    last: LastIncluded {
                        index,
                        term: meta.mark.term,
                        voters: meta.members.voters(),
                        learners: meta.members.learners(),
                    },
                    applied_ms: meta.now_ms,
                };
                match dispatcher.store_mut().begin_own_snapshot(mark) {
                    Ok(()) => {
                        snapshots.wanted = false;
                        snapshots.writing = Some(Writing {
                            index,
                            generation: snapshots.asked.take(),
                            begun_s: now_s,
                        });
                    }
                    Err(refused) => {
                        if let Some(replica) = dispatcher.replica_mut() {
                            replica.snapshot_failed(index);
                        }
                        let wait = match refused {
                            Refused::Busy | Refused::NoSlot => RETRY_BUSY,
                            Refused::NotSetUp | Refused::Membership(_) => {
                                eprintln!(
                                    "shardcoredb: shard {id}: cannot write a snapshot: \
                                     {refused:?}"
                                );
                                answer = snapshots.asked.take().map(|asked| (asked, None));
                                RETRY_FAILED
                            }
                        };
                        snapshots.retry_at = Some(Instant::now() + wait);
                    }
                }
            }
            // The store holds nothing that the last snapshot does not.
            None if whole => {
                snapshots.wanted = false;
                if let Some(asked) = snapshots.asked.take() {
                    state.shard_saved(*id, now_s);
                    answer = Some((asked, Some(snapshots.last)));
                }
            }
            // There is no store to take a snapshot of.
            None if gone => {
                snapshots.wanted = false;
                answer = snapshots.asked.take().map(|asked| (asked, None));
            }
            // In the middle of an entry: at its end.
            None => {}
        }
        debug_assert!(
            snapshots.writing.is_none_or(|writing| writing.index > 0),
            "a snapshot ends at an entry"
        );
        if let Some((generation, file)) = answer {
            dispatcher.shard_saved(ShardOutcome { generation, file });
        }
    }

    /// Has the member hold apply while the snapshot being written has more
    /// waiting for the disk than it may, and go on once that is under half
    /// the limit; see *Snapshots* in the [module](self) documentation.
    fn pace_apply(&mut self) {
        let backlog = self.dispatcher.store().snapshot_backlog();
        let (Some(replication), Some(replica)) = (
            self.replication.as_deref_mut(),
            self.dispatcher.replica_mut(),
        ) else {
            return;
        };
        let holding = &mut replication.snapshots.holding;
        match backlog {
            Some((waiting, limit)) if waiting > limit => {
                if !*holding {
                    *holding = true;
                    replica.hold_apply();
                    self.state.snapshot_apply_held();
                }
            }
            Some((waiting, limit)) if waiting > limit / 2 => {}
            _ => {
                if std::mem::take(holding) {
                    replica.release_apply();
                    // What waited is handed out without waiting for
                    // anything else to happen.
                    replication.out.more = true;
                }
            }
        }
    }

    /// How long the thread may sleep before the next tick of the shard's
    /// member is due, or a snapshot that could not be begun is tried again.
    pub(super) fn tick_wait(&self) -> Option<Duration> {
        let replication = self.replication.as_deref()?;
        let now = Instant::now();
        let cpu = match replication.measured {
            true => thread_cpu_time(),
            false => Duration::ZERO,
        };
        replication.idle_at.set((now, cpu));
        let snapshots = &replication.snapshots;
        let pending = snapshots.wanted || snapshots.asked.is_some();
        let retry = snapshots
            .retry_at
            .filter(|_| pending && snapshots.writing.is_none());
        let next = retry.map_or(replication.next_tick, |at| at.min(replication.next_tick));
        let wait = next.saturating_duration_since(now);
        if replication.transfers.busy() {
            return Some(wait.min(TRANSFER_POLL));
        }
        Some(wait)
    }

    /// `true` if the member left committed entries for the next
    /// iteration because the last one had handed out as many as one may.
    fn wants_finish(&self) -> bool {
        self.replication
            .as_deref()
            .is_some_and(|replication| replication.out.more)
    }

    /// `true` if the loop must not sleep before its next iteration: the
    /// member has more committed entries to hand out, a connection that
    /// had been paused handed it requests after it was last asked what
    /// there is to do (they would wait for the next tick), or the log of the
    /// shard has a request to submit or has failed. A completion of the
    /// log can be reaped in the middle of an iteration, after the place
    /// where the next request is started.
    pub(super) fn replicated_wants_loop(&self) -> bool {
        self.wants_finish()
            || self.fed_late
            || self
                .dispatcher
                .store()
                .wal()
                .is_some_and(WalFile::wants_owner)
    }
}

/// The directory of the log of `shard`, for messages.
fn wal_dir(settings: &Settings, shard: usize) -> String {
    settings
        .data_dir
        .join(format!("shard-{shard}"))
        .display()
        .to_string()
}
