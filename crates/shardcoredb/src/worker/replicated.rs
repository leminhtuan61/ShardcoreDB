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
//! # One node
//!
//! The nodes of a cluster cannot talk to each other yet, so the server runs
//! with `--peers` naming this node alone: every shard is a group of one
//! member. The frames the member has for other nodes are dropped (there
//! are none). Nothing is replicated to anywhere, but everything else is as
//! it will be: a write is acknowledged only after it is in the log file
//! (and synced, see below), and a restart rebuilds each shard from its log.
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
//!    member from them ([`Replica::open`]), which says where the log ends
//!    and what to do with the files first;
//! 2. does that (cuts off what a crash left behind the last whole record,
//!    or begins the first file) and waits for the sync;
//! 3. lets the member, which is alone in its group, elect itself, without
//!    waiting for the election timeout to pass in real time: it has nobody
//!    to wait for. On the way the member hands out every entry of the log,
//!    a bounded number at a time, and they are executed like any committed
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
//! # What is not there yet
//!
//! * **Snapshots.** `BGSAVE` and `SAVE` are answered with an error, the
//!   member is never told that a snapshot exists, and so the log is never
//!   cut short: it grows with every write, in its file and in memory, and
//!   a restart executes all of it.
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

use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

use shardcoredb_replication::group::warnings_to_stderr;
use shardcoredb_replication::node::{NodeConfig, NodeView, ShardStatus};
use shardcoredb_replication::shard::{Output, ShardConfig};
use shardcoredb_storage::ShardStore;

use super::Worker;
use crate::cluster::{Settings, WalSync};
use crate::dispatch::SHARD_LAYOUT;
use crate::dispatch::replicated::{Replica, Stop, Waiting};
use crate::info::unix_time_ms;
use crate::persist::WAL_USER_DATA;
use crate::replies::MIN_RESULT_ESTIMATE;
use crate::server::StartError;
use crate::snapshot::REPLICATED_FORMAT_VERSION;
use crate::walfile::{WalConfig, WalFile};

/// The policy that brings the leaders of all shards to one node acts on
/// the leader of the first shard once it has been the same for this many
/// ticks.
const SETTLE_TICKS: u32 = 2;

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
    // No snapshot is ever asked for: the server takes none yet.
    config.snapshot_bytes = u64::MAX;
    config.sync_entries = settings.wal_sync != WalSync::Never;
    config
}

fn log_failed(shard: usize, error: &dyn std::fmt::Display) -> io::Error {
    io::Error::other(format!(
        "the write-ahead log of shard {shard} cannot be written: {error}. Nothing that was \
         answered is lost; the server stops, and starts again from the log files"
    ))
}

fn member_failed(shard: usize, stop: Stop) -> io::Error {
    io::Error::other(format!(
        "shard {shard} cannot go on: {stop}. The server stops"
    ))
}

impl Worker {
    /// Makes this the thread of a replicated shard; see *Starting* in the
    /// [module](self) documentation. Blocks. Returns the number of keys the
    /// shard holds after its log was executed.
    pub(super) fn replicate(
        &mut self,
        settings: &Settings,
        view: Arc<NodeView>,
        max_memory: usize,
    ) -> Result<u64, StartError> {
        let shard = self.id;
        let threads = self.outboxes.len();
        let failed = |reason: String| StartError::ReplicatedShard { shard, reason };

        let config = shard_config(settings, shard, threads, max_memory);
        let wal_config = WalConfig::new(&settings.data_dir, config.identity(), WAL_USER_DATA);
        let (mut wal, recovered) =
            WalFile::open(wal_config).map_err(|error| failed(error.to_string()))?;
        let opened = Replica::open(config, None, &recovered.segments(), &warnings_to_stderr());
        let (mut replica, start) = match opened {
            Ok(opened) => opened,
            Err(error) => {
                // Which file, and where in it, if it is about a file.
                let reason = match wal.locate(&recovered, &error) {
                    Some(located) => located.to_string(),
                    None => format!("{}: {error}", wal_dir(settings, shard)),
                };
                return Err(failed(reason));
            }
        };
        wal.start(&start)
            .map_err(|error| failed(error.to_string()))?;
        // The member holds the entries now.
        drop(recovered);

        let store = self.dispatcher.store_mut();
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
        let now = Instant::now();
        let (Some(replication), Some(replica)) = (
            self.replication.as_deref_mut(),
            self.dispatcher.replica_mut(),
        ) else {
            return Ok(());
        };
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
        // A group of one asks for no snapshot (none is ever wanted for the
        // length of the log, see `shard_config`), sends none and is sent
        // none, and its frames have nowhere to go.
        debug_assert!(out.loads.is_empty() && out.reads.is_empty());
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
        Ok(())
    }

    /// How long the thread may sleep before the next tick of the shard's
    /// member is due.
    pub(super) fn tick_wait(&self) -> Option<Duration> {
        let replication = self.replication.as_deref()?;
        Some(
            replication
                .next_tick
                .saturating_duration_since(Instant::now()),
        )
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
