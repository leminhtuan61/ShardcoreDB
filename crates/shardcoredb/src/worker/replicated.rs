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
//!                         Then one tick for every tick interval that has passed
//! requests of clients     dispatch_replicated: writes and reads are handed in
//!                         (not executed)
//! batches of other threads    the same, for the keys of this shard
//! end_replicated          once: the member puts together what follows from all
//!                         of it. Committed writes are executed and reads run,
//!                         their replies complete reply slots or go into the
//!                         batches for other threads; refusals are answered.
//!                         The bytes for the log are queued on the log file's
//!                         job, one write and at most one sync per iteration.
//!                         The member hands out a bounded part of what is
//!                         committed; if more is left, the loop does not sleep
//!                         before the next iteration
//! sweep, cleaner          as ever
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
//! # One node
//!
//! The nodes of a cluster cannot talk to each other yet, so the server runs
//! with `--peers` naming this node alone: every shard is a group of one
//! member. The frames the member has for other nodes are dropped (there
//! are none). Nothing is replicated to anywhere, but everything else is as
//! it will be: a write is acknowledged only after it is in the log file
//! (and synced, see below), and a restart rebuilds each shard from its
//! newest snapshot and the log behind it.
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
//! 3. lets the member, which is alone in its group, elect itself, without
//!    waiting for the election timeout to pass in real time: it has nobody
//!    to wait for. On the way the member hands out every entry of the log
//!    behind the snapshot, a bounded number at a time, and they are executed like any committed
//!    write, each at the time its entry carries, so the store is what it
//!    was when the last acknowledged write was executed.
//!
//! Only then does the thread report that it is ready, and the server starts
//! to accept connections when all threads are.
//!
//! # Time
//!
//! A write is executed at the time of its log entry, which is the time of
//! the iteration that proposed it, and a read at the member's time for
//! reads: the clock of the iteration, or the time of the log if that is
//! later. The expiry sweep and the log cleaner go by the clock of the
//! iteration, as on a server that is not replicated: with one member there
//! is no other copy of the shard to differ from.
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
//! `snapshot_longest_iteration_usec` of `INFO persistence` is the longest
//! iteration, from the completions to the next wait, of a thread whose
//! shard was writing a snapshot.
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
//! **Other nodes.** Sending a snapshot to a member that is too far behind
//! for the log, and installing one that arrives, need connections to other
//! nodes, which a single node has none of. A request of the member for the
//! bytes of a snapshot is answered as unreadable, and a snapshot that
//! arrives stops the server with a message.
//!
//! # What is not there yet
//!
//! * **A memory limit.** A write that is refused for lack of memory when
//!   it is first executed might not be when the log is executed again, and
//!   the other way round; the server does not start with both `--peers`
//!   and `--max-memory`.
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
//! ([`WalFile::failed`]), and a committed entry that cannot be read ends
//! the member ([`Fatal`]). Either way the shard cannot go on, and the
//! server is no use without it: the loop returns the error, which stops
//! all threads. A restart opens the shard from its files again.

use std::cell::Cell;
use std::fs::{self, File};
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use shardcoredb_replication::group::warnings_to_stderr;
use shardcoredb_replication::node::{NodeConfig, NodeView, ShardStatus};
use shardcoredb_replication::shard::{Do, Fatal, Output, ShardConfig, SnapshotMeta};
use shardcoredb_replication::wal::SnapshotMark;
use shardcoredb_storage::{Engine, ShardStore};

use super::Worker;
use crate::cluster::{Settings, WalSync};
use crate::dispatch::replicated::{Replica, Waiting};
use crate::dispatch::{SHARD_LAYOUT, ShardOutcome};
use crate::info::unix_time_ms;
use crate::persist::replicated::Refused;
use crate::persist::{SnapshotDir, WAL_USER_DATA};
use crate::replies::MIN_RESULT_ESTIMATE;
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

/// The space of a log file is reserved at least this many bytes at a time.
const MIN_RESERVE_BYTES: u64 = 1 << 20;

/// A snapshot that could not be begun because the shard was still busy
/// with the one before, or because as many shards as may were writing one,
/// is tried again after this long.
const RETRY_BUSY: Duration = Duration::from_millis(20);

/// A snapshot that could not be written is tried again after this long at
/// the earliest.
const RETRY_FAILED: Duration = Duration::from_secs(1);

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
    /// The thread serves: the log was executed at the start.
    serving: bool,
    /// It was said once that no snapshot is sent to another node.
    unsent: bool,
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
    let recovered = recover_engine(&path, shard, threads, SHARD_LAYOUT, Engine::new)
        .map_err(StartError::Snapshot)?;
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
            voters: snapshot.mark.last.voters,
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
    view: Arc<NodeView>,
    /// Length of one tick.
    tick: Duration,
    /// When the next tick is due.
    next_tick: Instant,
    /// `false` with `--wal-sync never`: the log is synced only where the
    /// member waits for the sync under every setting.
    sync_entries: bool,
    snapshots: Snapshots,
    /// When this iteration began, and when the loop was last about to wait
    /// for completions: an iteration lasts from the one to the other.
    began: Instant,
    idle_at: Cell<Instant>,
    /// The shard was writing a snapshot when this iteration began.
    measured: bool,
}

/// How shard `shard` of a server with `threads` threads is replicated
/// under `settings`.
fn shard_config(settings: &Settings, shard: usize, threads: usize) -> ShardConfig {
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
    config.snapshot_bytes = settings.snapshot_bytes.unwrap_or(SNAPSHOT_BYTES);
    config.keep_bytes = KEEP_BYTES.min(config.snapshot_bytes);
    config.sync_entries = settings.wal_sync != WalSync::Never;
    config
}

fn log_failed(shard: usize, error: &dyn std::fmt::Display) -> io::Error {
    io::Error::other(format!(
        "the write-ahead log of shard {shard} cannot be written: {error}. Nothing that was \
         answered is lost; the server stops, and starts again from the log files"
    ))
}

fn member_failed(shard: usize, fatal: Fatal) -> io::Error {
    io::Error::other(format!(
        "shard {shard} cannot go on: {fatal}. The server stops"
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
        view: Arc<NodeView>,
        restored: Restored,
    ) -> Result<u64, StartError> {
        let shard = self.id;
        let threads = self.outboxes.len();
        let failed = |reason: String| StartError::ReplicatedShard { shard, reason };

        let config = shard_config(settings, shard, threads);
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

        self.replication = Some(Box::new(Replication {
            out: Output::new(),
            view,
            tick: settings.tick,
            next_tick: Instant::now() + settings.tick,
            sync_entries: settings.wal_sync != WalSync::Never,
            snapshots: Snapshots {
                last: restored.file,
                ..Snapshots::default()
            },
            began: Instant::now(),
            idle_at: Cell::new(Instant::now()),
            measured: false,
        }));
        // The commit of a write already gathers the replies of a
        // connection: holding them back for each other would only add a
        // wake-up per millisecond.
        self.hold_ms = 0;
        // Nearly every result of a connection now waits for the log. If a
        // new connection were charged the soft limit for each, as on a
        // server that executes most commands at once, it would get one
        // request through per commit until enough results were in.
        self.result_estimate = MIN_RESULT_ESTIMATE;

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
        match restored.base {
            Some(_) => eprintln!(
                "shardcoredb: shard {shard}: loaded {} keys from the snapshot at log entry \
                 {based_on}, executed {executed} log entries behind it",
                restored.file.records
            ),
            None => eprintln!(
                "shardcoredb: shard {shard}: no snapshot, executed {executed} log entries"
            ),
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
                    replica.tick(&replication.view);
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
        let writing = self.dispatcher.store().own_snapshot_writing();
        let (Some(replication), Some(replica)) = (
            self.replication.as_deref_mut(),
            self.dispatcher.replica_mut(),
        ) else {
            return Ok(());
        };
        if replication.measured {
            let idle_at = replication.idle_at.get();
            self.state
                .snapshot_iteration(idle_at.saturating_duration_since(replication.began));
        }
        replication.began = now;
        replication.measured = writing;
        // Every tick that is due, however late the thread is: the member
        // counts its timeouts in them.
        while now >= replication.next_tick {
            replica.tick(&replication.view);
            replication.next_tick += replication.tick;
        }
        Ok(())
    }

    /// The end of an iteration of a replicated shard, once, after the
    /// requests of the connections and of the other threads were handed
    /// in: executes what the member releases, delivers the replies, and
    /// queues what the member wants in its log.
    pub(super) fn end_replicated(&mut self) -> io::Result<()> {
        let now_ms = self.now_ms;
        let Self {
            id,
            dispatcher,
            conns,
            dirty,
            replication,
            ..
        } = self;
        let Some(replication) = replication.as_deref_mut() else {
            return Ok(());
        };
        let out = &mut replication.out;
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
                if !conn.dirty {
                    conn.dirty = true;
                    dirty.push(ticket.conn);
                }
            })
            .map_err(|fatal| member_failed(*id, fatal))?;
        // A group of one sends no snapshot and is sent none, and its
        // frames have nowhere to go.
        if !out.reads.is_empty()
            && let Some(replica) = dispatcher.replica_mut()
        {
            for read in &out.reads {
                replica.snapshot_unread(read.to);
            }
            if !std::mem::replace(&mut replication.snapshots.unsent, true) {
                eprintln!(
                    "shardcoredb: shard {id}: a member of the group needs a snapshot, and \
                     sending one to another node is not available yet"
                );
            }
        }
        if !out.loads.is_empty() {
            return Err(io::Error::other(format!(
                "shard {id} was sent a snapshot by another node, and installing one is not \
                 available yet. The server stops"
            )));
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
        Ok(())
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
        let gone = replica.empty() || replica.stopped();
        // What whoever asked every shard is told now, if anything.
        let mut answer = None;
        match begun {
            Some(meta) => {
                let index = meta.mark.index;
                let mark = Mark {
                    last: LastIncluded {
                        index,
                        term: meta.mark.term,
                        voters: meta.voters,
                        learners: Vec::new(),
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
        replication.idle_at.set(now);
        let snapshots = &replication.snapshots;
        let pending = snapshots.wanted || snapshots.asked.is_some();
        let retry = snapshots
            .retry_at
            .filter(|_| pending && snapshots.writing.is_none());
        let next = retry.map_or(replication.next_tick, |at| at.min(replication.next_tick));
        Some(next.saturating_duration_since(now))
    }

    /// `true` if the member left committed entries for the next
    /// iteration because the last one had handed out as many as one may.
    fn wants_finish(&self) -> bool {
        self.replication
            .as_deref()
            .is_some_and(|replication| replication.out.more)
    }

    /// `true` if the loop must not sleep before its next iteration: the
    /// member has more committed entries to hand out, or the log of the
    /// shard has a request to submit or has failed. A completion of the
    /// log can be reaped in the middle of an iteration, after the place
    /// where the next request is started.
    pub(super) fn replicated_wants_loop(&self) -> bool {
        self.wants_finish()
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
