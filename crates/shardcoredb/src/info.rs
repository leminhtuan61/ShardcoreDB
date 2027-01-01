//! What the server knows about itself: the state shared by its threads that
//! `INFO`, `DBSIZE`, `LASTSAVE` and the snapshot commands report and change.
//!
//! Each thread only knows its own shard, so the figures that describe the
//! data ([`ShardStats`]) are asked of every shard and added up; the reply is
//! put together when the last answer is in ([`StatsReply`]). Everything else
//! is in [`ServerState`], which every thread can read at any time: a few
//! numbers behind atomics, none of them on the path of a data command.

use std::fmt::Write as _;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use shardcoredb_resp::encode;
use shardcoredb_storage::EvictionPolicy;

use crate::shardsnap::SnapshotSlots;

/// The Redis version reported by `INFO`, for clients that choose their
/// commands by it. The commands this server implements behave as they do in
/// that version.
const REDIS_VERSION: &str = "7.4.0";

/// Milliseconds since the Unix epoch.
pub fn unix_time_ms() -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64);
    #[cfg(feature = "replication")]
    let now = now.saturating_add_signed(test_clock::offset_ms());
    now
}

/// For tests only: a wall clock that is off. If the environment variable
/// `SHARDCOREDB_TEST_CLOCK_OFFSET_FILE` names a file, the number of
/// milliseconds in it (signed; anything else counts as 0) is added to every
/// reading of the clock. The file is read again at most every 20 ms, so a
/// test can move the clock of a running node, as a clock that is stepped.
/// Without the variable nothing is read.
#[cfg(feature = "replication")]
mod test_clock {
    use std::cell::Cell;
    use std::path::PathBuf;
    use std::sync::OnceLock;
    use std::time::{Duration, Instant};

    static FILE: OnceLock<Option<PathBuf>> = OnceLock::new();

    thread_local! {
        static LAST: Cell<Option<(Instant, i64)>> = const { Cell::new(None) };
    }

    pub(super) fn offset_ms() -> i64 {
        let file = FILE.get_or_init(|| {
            std::env::var_os("SHARDCOREDB_TEST_CLOCK_OFFSET_FILE").map(PathBuf::from)
        });
        let Some(file) = file else {
            return 0;
        };
        LAST.with(|last| match last.get() {
            Some((read, offset)) if read.elapsed() < Duration::from_millis(20) => offset,
            _ => {
                let offset = std::fs::read_to_string(file)
                    .ok()
                    .and_then(|text| text.trim().parse().ok())
                    .unwrap_or(0);
                last.set(Some((Instant::now(), offset)));
                offset
            }
        })
    }
}

/// Figures of one shard, or their sum over all shards.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardStats {
    /// Keys stored, including expired ones that have not been removed yet.
    pub keys: u64,
    /// Keys with a deadline among them.
    pub expiring: u64,
    /// Bytes of memory the store uses, by its own accounting.
    pub memory: u64,
    /// Bytes of the items in the log that are in use.
    pub log_live: u64,
    /// Bytes of the log that hold nothing in use: the sum of the three
    /// figures that follow.
    pub log_dead: u64,
    /// Bytes of dead entries in closed segments, which the cleaner
    /// reclaims.
    pub log_dead_closed: u64,
    /// Bytes never written at the ends of closed segments.
    pub log_dead_tail: u64,
    /// Bytes of dead entries in the segments still being filled.
    pub log_dead_open: u64,
    /// Log segments that hold memory.
    pub log_segments: u64,
    /// Keys that snapshots have serialized just before a change to them,
    /// rather than in their walk, since the server started.
    pub snapshot_copied: u64,
    /// How often the thread has waited for snapshot writes to complete
    /// before it went on with an operation, since the server started.
    pub snapshot_waits: u64,
    /// Log segments the cleaner has emptied and released, since the server
    /// started.
    pub cleaner_segments: u64,
    /// Live items the cleaner has copied out of the segments it emptied,
    /// and their bytes.
    pub cleaner_copied_items: u64,
    pub cleaner_copied_bytes: u64,
    /// Expired keys the cleaner has removed instead of copying them.
    pub cleaner_expired_keys: u64,
    /// Keys evicted to make room for others, since the server started.
    pub evicted_keys: u64,
    /// Keys among them that had been used since the eviction last came by:
    /// they went because a write could not wait.
    pub evicted_used_keys: u64,
    /// Keys that some connection watches.
    pub watched_keys: u64,
    /// Keys of the shard copied to the other threads as hot keys.
    pub hot_keys: u64,
    /// Copies of other shards' hot keys the thread holds, and their bytes
    /// (keys and values).
    pub hot_copies: u64,
    pub hot_copy_bytes: u64,
    /// Reads answered from a copy, since the server started.
    pub hot_hits: u64,
    /// Writes to copied keys, each held until every copy had the result,
    /// since the server started.
    pub hot_writes: u64,
}

impl ShardStats {
    pub fn add(&mut self, other: &Self) {
        self.keys += other.keys;
        self.expiring += other.expiring;
        self.memory += other.memory;
        self.log_live += other.log_live;
        self.log_dead += other.log_dead;
        self.log_dead_closed += other.log_dead_closed;
        self.log_dead_tail += other.log_dead_tail;
        self.log_dead_open += other.log_dead_open;
        self.log_segments += other.log_segments;
        self.snapshot_copied += other.snapshot_copied;
        self.snapshot_waits += other.snapshot_waits;
        self.cleaner_segments += other.cleaner_segments;
        self.cleaner_copied_items += other.cleaner_copied_items;
        self.cleaner_copied_bytes += other.cleaner_copied_bytes;
        self.cleaner_expired_keys += other.cleaner_expired_keys;
        self.evicted_keys += other.evicted_keys;
        self.evicted_used_keys += other.evicted_used_keys;
        self.watched_keys += other.watched_keys;
        self.hot_keys += other.hot_keys;
        self.hot_copies += other.hot_copies;
        self.hot_copy_bytes += other.hot_copy_bytes;
        self.hot_hits += other.hot_hits;
        self.hot_writes += other.hot_writes;
    }
}

/// The outcome of the last snapshot, the progress of the current one, and
/// a few counts of connections. Shared by all threads.
#[derive(Debug)]
pub struct ServerState {
    /// When the server started, Unix time in milliseconds.
    started_ms: u64,
    /// The port the server listens on, as reported by `INFO`.
    port: u16,
    /// Snapshots can be taken: the server has a snapshot directory.
    snapshots: bool,
    /// The memory limit of the server in bytes, 0 if it has none.
    max_memory: u64,
    /// What the server does when a write finds its shard full.
    policy: EvictionPolicy,
    /// A snapshot is being taken. Set by the thread that starts one, which
    /// from then on coordinates it, and cleared by that thread at the end.
    saving: AtomicBool,
    /// When the snapshot in progress was started, Unix time in ms.
    save_started_ms: AtomicU64,
    /// The generation of the last snapshot started.
    generation: AtomicU64,
    /// The generation of the snapshot the manifest names, 0 if there is
    /// none, and the number of shard files it has.
    committed_generation: AtomicU64,
    committed_shards: AtomicU32,
    /// When the last snapshot that succeeded was started, in Unix seconds;
    /// the start of the server before the first one, as in Redis.
    last_save_s: AtomicU64,
    /// The last snapshot attempted succeeded (true before the first one).
    last_ok: AtomicBool,
    /// How long the last snapshot attempted took, in ms; `u64::MAX` before
    /// the first one.
    last_duration_ms: AtomicU64,
    /// Number of keys in the last snapshot that succeeded.
    last_keys: AtomicU64,
    /// Records of the snapshot in progress that are no keys but parts of
    /// large collections, as far as its shards have reported them.
    saving_parts: AtomicU64,
    /// Connections open, over all threads.
    clients: AtomicU64,
    /// Connections among them that are paused: no requests are taken from
    /// them until the client has read more of its replies.
    paused_clients: AtomicU64,
    /// Connections closed because their replies exceeded the hard limit of
    /// the output buffer, since the server started.
    overflow_closed: AtomicU64,
    /// Wake-ups of sockets that the kernel has lost and that were made up
    /// for.
    lost_wakeups: AtomicU64,
    /// What the server does with commands on keys of several shards.
    multi_key: crate::dispatch::MultiKey,
    /// Shards whose snapshot has more waiting for the disk than it may: no
    /// thread takes a write from a client while there is one.
    shards_behind: AtomicU32,
    /// How often a connection was held back with a write for that reason,
    /// since the server started.
    write_holds: AtomicU64,
    /// How the threads' io_uring instances run their completion work; set
    /// by the threads when they create their rings.
    task_run: OnceLock<&'static str>,
    /// What the shards of a replicated server, each of which snapshots on
    /// its own, share about that; `None` on a server that stands alone.
    shard_snapshots: Option<ShardSnapshots>,
}

/// See [`ServerState::with_shard_snapshots`].
#[derive(Debug)]
struct ShardSnapshots {
    slots: SnapshotSlots,
    /// By shard: when its last snapshot became durable, in Unix seconds;
    /// the start of the server before the first one.
    saved_s: Box<[AtomicU64]>,
    /// The longest iteration of the loop of a thread while its shard wrote
    /// a snapshot, in microseconds.
    longest_iteration_us: AtomicU64,
    /// The processor time the thread used in that iteration, in
    /// microseconds,
    longest_iteration_cpu_us: AtomicU64,
    /// and the most that it used in any such iteration.
    longest_work_us: AtomicU64,
    /// How often a shard stopped applying its log because the snapshot it
    /// was writing had too much waiting for the disk.
    apply_holds: AtomicU64,
}

impl ServerState {
    /// The state of a server that listens on `port`, with (`snapshots`) or
    /// without a snapshot directory. `committed` is the generation and
    /// number of shards of the snapshot found there at startup.
    pub fn new(port: u16, snapshots: bool, committed: Option<(u64, usize)>) -> Self {
        let started_ms = unix_time_ms();
        let (generation, shards) = committed.unwrap_or_default();
        Self {
            started_ms,
            port,
            snapshots,
            max_memory: 0,
            policy: EvictionPolicy::NoEviction,
            saving: AtomicBool::new(false),
            save_started_ms: AtomicU64::new(0),
            generation: AtomicU64::new(generation),
            committed_generation: AtomicU64::new(generation),
            committed_shards: AtomicU32::new(shards as u32),
            last_save_s: AtomicU64::new(started_ms / 1000),
            last_ok: AtomicBool::new(true),
            last_duration_ms: AtomicU64::new(u64::MAX),
            last_keys: AtomicU64::new(0),
            saving_parts: AtomicU64::new(0),
            clients: AtomicU64::new(0),
            paused_clients: AtomicU64::new(0),
            shards_behind: AtomicU32::new(0),
            write_holds: AtomicU64::new(0),
            overflow_closed: AtomicU64::new(0),
            lost_wakeups: AtomicU64::new(0),
            multi_key: crate::dispatch::MultiKey::DEFAULT,
            task_run: OnceLock::new(),
            shard_snapshots: None,
        }
    }

    /// Makes this the state of a replicated server with `shards` shards,
    /// each of which snapshots on its own: there is no snapshot of the
    /// server as a whole whose time [`last_save_s`](Self::last_save_s)
    /// could report, so it reports the oldest of the shards' last
    /// snapshots.
    pub fn with_shard_snapshots(mut self, shards: usize) -> Self {
        let started_s = self.started_ms / 1000;
        self.shard_snapshots = Some(ShardSnapshots {
            slots: SnapshotSlots::default(),
            saved_s: (0..shards).map(|_| AtomicU64::new(started_s)).collect(),
            longest_iteration_us: AtomicU64::new(0),
            longest_iteration_cpu_us: AtomicU64::new(0),
            longest_work_us: AtomicU64::new(0),
            apply_holds: AtomicU64::new(0),
        });
        self
    }

    /// The limit on how many shards write a snapshot at the same time, on
    /// a replicated server.
    pub fn snapshot_slots(&self) -> Option<SnapshotSlots> {
        Some(self.shard_snapshots.as_ref()?.slots.clone())
    }

    /// Records that the state of `shard` at the Unix time `unix_s`, in
    /// seconds, is in a snapshot of the shard that is durable.
    pub fn shard_saved(&self, shard: usize, unix_s: u64) {
        if let Some(saved) = self
            .shard_snapshots
            .as_ref()
            .and_then(|shards| shards.saved_s.get(shard))
        {
            saved.fetch_max(unix_s, Ordering::SeqCst);
        }
    }

    /// Counts a shard that stopped applying its log until the snapshot it
    /// is writing has less waiting for the disk.
    pub fn snapshot_apply_held(&self) {
        if let Some(shards) = &self.shard_snapshots {
            shards.apply_holds.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Records that an iteration of the loop of a thread whose shard was
    /// writing a snapshot, or sending or receiving one, took this long by
    /// the clock, and that the thread used `cpu` of processor time in it.
    pub fn snapshot_iteration(&self, took: std::time::Duration, cpu: std::time::Duration) {
        if let Some(shards) = &self.shard_snapshots {
            let us =
                |time: std::time::Duration| u64::try_from(time.as_micros()).unwrap_or(u64::MAX);
            let (took, cpu) = (us(took), us(cpu));
            // Two threads that both have a new longest iteration can leave
            // the processor time of the shorter of the two; the figures
            // are for a person to read.
            if shards
                .longest_iteration_us
                .fetch_max(took, Ordering::Relaxed)
                < took
            {
                shards
                    .longest_iteration_cpu_us
                    .store(cpu, Ordering::Relaxed);
            }
            shards.longest_work_us.fetch_max(cpu, Ordering::Relaxed);
        }
    }

    /// Sets the memory limit that `INFO` reports; 0 means none.
    pub fn with_max_memory(mut self, bytes: u64) -> Self {
        self.max_memory = bytes;
        self
    }

    /// Sets the policy for a full server that `INFO` reports.
    pub fn with_max_memory_policy(mut self, policy: EvictionPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Sets what the server does with commands on keys of several shards
    /// (`--multi-key`); without this it is
    /// [`MultiKey::DEFAULT`](crate::dispatch::MultiKey::DEFAULT).
    pub fn with_multi_key(mut self, multi_key: crate::dispatch::MultiKey) -> Self {
        self.multi_key = multi_key;
        self
    }

    /// What the server does with commands on keys of several shards.
    pub fn multi_key(&self) -> crate::dispatch::MultiKey {
        self.multi_key
    }

    /// Records how the io_uring instances run their completion work, for
    /// `INFO` (`io_uring_task_run`). Every thread makes the same choice; the
    /// first call wins.
    pub fn set_task_run(&self, name: &'static str) {
        let _ = self.task_run.set(name);
    }

    /// Counts a connection that was accepted.
    pub fn client_connected(&self) {
        self.clients.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a connection that is gone.
    pub fn client_disconnected(&self) {
        self.clients.fetch_sub(1, Ordering::Relaxed);
    }

    /// Counts a connection that was paused (`true`) or is no longer paused
    /// (`false`).
    pub fn client_paused(&self, paused: bool) {
        if paused {
            self.paused_clients.fetch_add(1, Ordering::Relaxed);
        } else {
            self.paused_clients.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// The snapshot of one more shard (`true`), or of one less (`false`),
    /// has more waiting for the disk than it may.
    pub fn shard_behind(&self, behind: bool) {
        if behind {
            self.shards_behind.fetch_add(1, Ordering::Relaxed);
        } else {
            self.shards_behind.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// `true` while the snapshot of some shard has more waiting for the
    /// disk than it may.
    pub fn any_shard_behind(&self) -> bool {
        self.shards_behind.load(Ordering::Relaxed) > 0
    }

    /// Counts a connection held back with a write until the disk has
    /// caught up with a snapshot.
    pub fn write_held(&self) {
        self.write_holds.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a connection closed for exceeding the hard limit of the
    /// output buffer.
    pub fn client_overflowed(&self) {
        self.overflow_closed.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a socket with something in it that the kernel did not say
    /// (see the module `looks` of the worker).
    pub fn wakeup_lost(&self) {
        self.lost_wakeups.fetch_add(1, Ordering::Relaxed);
    }

    /// `true` if the server has a snapshot directory.
    pub fn snapshots_enabled(&self) -> bool {
        self.snapshots
    }

    /// `true` while a snapshot is being taken.
    pub fn saving(&self) -> bool {
        self.saving.load(Ordering::SeqCst)
    }

    /// Unix time, in seconds, of the last snapshot that succeeded. On a
    /// replicated server: of the oldest among the last snapshots of its
    /// shards, which is the time from which on a write may not be in a
    /// snapshot yet.
    pub fn last_save_s(&self) -> u64 {
        let oldest = self.shard_snapshots.as_ref().and_then(|shards| {
            let saved = shards.saved_s.iter();
            saved.map(|saved| saved.load(Ordering::SeqCst)).min()
        });
        oldest.unwrap_or_else(|| self.last_save_s.load(Ordering::SeqCst))
    }

    /// The generation and number of shards of the snapshot the manifest
    /// names, if there is one.
    pub fn committed(&self) -> Option<(u64, usize)> {
        let generation = self.committed_generation.load(Ordering::SeqCst);
        let shards = self.committed_shards.load(Ordering::SeqCst) as usize;
        (generation != 0).then_some((generation, shards))
    }

    /// Claims the right to take a snapshot. Returns its generation, or
    /// `None` if a snapshot is already being taken. Whoever gets a
    /// generation must call [`end_save`](Self::end_save) in the end.
    pub fn begin_save(&self, now_ms: u64) -> Option<u64> {
        self.saving
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .ok()?;
        self.save_started_ms.store(now_ms, Ordering::SeqCst);
        self.saving_parts.store(0, Ordering::SeqCst);
        Some(self.generation.fetch_add(1, Ordering::SeqCst) + 1)
    }

    /// A shard has written its part of the snapshot in progress, and `parts`
    /// of its records are no keys but parts of large collections. Called
    /// before the shard reports that it is done.
    pub fn add_snapshot_parts(&self, parts: u64) {
        self.saving_parts.fetch_add(parts, Ordering::SeqCst);
    }

    /// Records how the snapshot in progress ended. `committed` describes it
    /// if it succeeded: generation, number of shards, number of records.
    pub fn end_save(&self, committed: Option<(u64, usize, u64)>, now_ms: u64) {
        let started_ms = self.save_started_ms.load(Ordering::SeqCst);
        self.last_duration_ms
            .store(now_ms.saturating_sub(started_ms), Ordering::SeqCst);
        self.last_ok.store(committed.is_some(), Ordering::SeqCst);
        if let Some((generation, shards, records)) = committed {
            let keys = records.saturating_sub(self.saving_parts.load(Ordering::SeqCst));
            self.committed_generation
                .store(generation, Ordering::SeqCst);
            self.committed_shards.store(shards as u32, Ordering::SeqCst);
            self.last_save_s.store(started_ms / 1000, Ordering::SeqCst);
            self.last_keys.store(keys, Ordering::SeqCst);
        }
        self.saving.store(false, Ordering::SeqCst);
    }

    fn server_section(&self, shards: usize, now_ms: u64, out: &mut String) {
        let uptime_s = now_ms.saturating_sub(self.started_ms) / 1000;
        let _ = write!(
            out,
            "# Server\r\n\
             redis_version:{REDIS_VERSION}\r\n\
             shardcoredb_version:{}\r\n\
             redis_mode:standalone\r\n\
             os:{} {}\r\n\
             arch_bits:{}\r\n\
             process_id:{}\r\n\
             tcp_port:{}\r\n\
             uptime_in_seconds:{uptime_s}\r\n\
             uptime_in_days:{}\r\n\
             shards:{shards}\r\n\
             multi_key:{}\r\n",
            env!("CARGO_PKG_VERSION"),
            std::env::consts::OS,
            std::env::consts::ARCH,
            usize::BITS,
            std::process::id(),
            self.port,
            uptime_s / 86_400,
            self.multi_key.name(),
        );
        if let Some(task_run) = self.task_run.get() {
            let _ = write!(out, "io_uring_task_run:{task_run}\r\n");
        }
    }

    fn clients_section(&self, out: &mut String) {
        let _ = write!(
            out,
            "# Clients\r\n\
             connected_clients:{}\r\n\
             clients_paused_for_output:{}\r\n",
            self.clients.load(Ordering::Relaxed),
            self.paused_clients.load(Ordering::Relaxed),
        );
    }

    fn stats_section(&self, out: &mut String) {
        let _ = write!(
            out,
            "# Stats\r\n\
             client_output_buffer_limit_disconnections:{}\r\n\
             lost_socket_wakeups:{}\r\n",
            self.overflow_closed.load(Ordering::Relaxed),
            self.lost_wakeups.load(Ordering::Relaxed),
        );
    }

    fn persistence_section(&self, now_ms: u64, out: &mut String) {
        let saving = self.saving();
        let seconds = |ms: u64| ms.div_ceil(1000);
        let current = if saving {
            let started_ms = self.save_started_ms.load(Ordering::SeqCst);
            seconds(now_ms.saturating_sub(started_ms)) as i64
        } else {
            -1
        };
        let last = match self.last_duration_ms.load(Ordering::SeqCst) {
            u64::MAX => -1,
            ms => seconds(ms) as i64,
        };
        let _ = write!(
            out,
            "# Persistence\r\n\
             loading:0\r\n\
             rdb_bgsave_in_progress:{}\r\n\
             rdb_last_save_time:{}\r\n\
             rdb_last_bgsave_status:{}\r\n\
             rdb_last_bgsave_time_sec:{last}\r\n\
             rdb_current_bgsave_time_sec:{current}\r\n\
             aof_enabled:0\r\n\
             snapshot_enabled:{}\r\n\
             snapshot_generation:{}\r\n\
             snapshot_last_keys:{}\r\n\
             snapshot_write_holds:{}\r\n",
            u8::from(saving),
            self.last_save_s(),
            if self.last_ok.load(Ordering::SeqCst) {
                "ok"
            } else {
                "err"
            },
            u8::from(self.snapshots),
            self.committed_generation.load(Ordering::SeqCst),
            self.last_keys.load(Ordering::SeqCst),
            self.write_holds.load(Ordering::Relaxed),
        );
        if let Some(shards) = &self.shard_snapshots {
            let _ = write!(
                out,
                "snapshot_shards_writing:{}\r\n\
                 snapshot_apply_holds:{}\r\n\
                 snapshot_longest_iteration_usec:{}\r\n\
                 snapshot_longest_iteration_cpu_usec:{}\r\n\
                 snapshot_longest_work_usec:{}\r\n",
                shards.slots.taken(),
                shards.apply_holds.load(Ordering::Relaxed),
                shards.longest_iteration_us.load(Ordering::Relaxed),
                shards.longest_iteration_cpu_us.load(Ordering::Relaxed),
                shards.longest_work_us.load(Ordering::Relaxed),
            );
        }
    }
}

/// One part of an `INFO` reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Section {
    /// Text that was complete when the command was received.
    Text(String),
    /// `# Clients`: text that was complete when the command was received,
    /// and a figure from the shards. A replicated node watches no keys, so
    /// there it does not wait for the log to be able to say 0.
    Clients(String),
    /// `# Persistence`: text that was complete when the command was
    /// received, and a figure from the shards.
    Persistence(String),
    /// `# Memory`, from the sum of the shards' figures, the memory limit
    /// of the server (0: none), and what it does when it is full.
    Memory(u64, EvictionPolicy),
    /// `# Stats`: text that was complete when the command was received,
    /// and figures from the shards.
    Stats(String),
    /// `# Keyspace`, from the sum of the shards' figures.
    Keyspace,
}

/// A reply that needs the figures of every shard: how to turn their sum
/// into the reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatsReply {
    /// `DBSIZE`: the number of keys, as an integer.
    Dbsize,
    /// `INFO`: the sections asked for, as one bulk string.
    Info(Vec<Section>),
}

impl StatsReply {
    /// The reply to `INFO` with the given section names (the arguments of
    /// the command; none means all sections). Sections that do not depend
    /// on the shards are filled in now.
    pub fn info<'a>(
        state: &ServerState,
        shards: usize,
        now_ms: u64,
        names: impl Iterator<Item = &'a [u8]>,
    ) -> Self {
        // Server, clients, memory, persistence, stats, keyspace.
        let mut wanted = [false; 6];
        let mut any = false;
        for name in names {
            any = true;
            let is = |section: &str| name.eq_ignore_ascii_case(section.as_bytes());
            if is("all") || is("everything") || is("default") {
                wanted = [true; 6];
            }
            let names = [
                "server",
                "clients",
                "memory",
                "persistence",
                "stats",
                "keyspace",
            ];
            for (wanted, name) in wanted.iter_mut().zip(names) {
                *wanted |= is(name);
            }
        }
        if !any {
            wanted = [true; 6];
        }
        let [server, clients, memory, persistence, stats, keyspace] = wanted;
        let mut sections = Vec::new();
        if server {
            let mut text = String::new();
            state.server_section(shards, now_ms, &mut text);
            sections.push(Section::Text(text));
        }
        if clients {
            let mut text = String::new();
            state.clients_section(&mut text);
            sections.push(Section::Clients(text));
        }
        if memory {
            sections.push(Section::Memory(state.max_memory, state.policy));
        }
        if persistence {
            let mut text = String::new();
            state.persistence_section(now_ms, &mut text);
            sections.push(Section::Persistence(text));
        }
        if stats {
            let mut text = String::new();
            state.stats_section(&mut text);
            sections.push(Section::Stats(text));
        }
        if keyspace {
            sections.push(Section::Keyspace);
        }
        Self::Info(sections)
    }

    /// Appends the reply, given the sum of the figures of all shards.
    pub fn render(&self, total: &ShardStats, out: &mut Vec<u8>) {
        let sections = match self {
            Self::Dbsize => return encode::integer(out, total.keys as i64),
            Self::Info(sections) => sections,
        };
        let mut text = String::new();
        for section in sections {
            if !text.is_empty() {
                text.push_str("\r\n");
            }
            match section {
                Section::Text(section) => text.push_str(section),
                Section::Clients(section) => {
                    let _ = write!(
                        text,
                        "{section}total_watched_keys:{}\r\n",
                        total.watched_keys
                    );
                }
                Section::Persistence(section) => {
                    let _ = write!(
                        text,
                        "{section}snapshot_copied_keys:{}\r\n\
                         snapshot_backpressure_waits:{}\r\n",
                        total.snapshot_copied, total.snapshot_waits
                    );
                }
                Section::Memory(max_memory, policy) => {
                    let _ = write!(
                        text,
                        "# Memory\r\n\
                         used_memory:{}\r\n\
                         used_memory_human:{}\r\n\
                         maxmemory:{max_memory}\r\n\
                         maxmemory_human:{}\r\n\
                         maxmemory_policy:{}\r\n\
                         log_live_bytes:{}\r\n\
                         log_dead_bytes:{}\r\n\
                         log_dead_closed_bytes:{}\r\n\
                         log_dead_tail_bytes:{}\r\n\
                         log_dead_open_bytes:{}\r\n\
                         log_segments:{}\r\n",
                        total.memory,
                        human(total.memory),
                        human(*max_memory),
                        policy.name(),
                        total.log_live,
                        total.log_dead,
                        total.log_dead_closed,
                        total.log_dead_tail,
                        total.log_dead_open,
                        total.log_segments
                    );
                }
                Section::Stats(section) => {
                    let _ = write!(
                        text,
                        "{section}\
                         evicted_keys:{}\r\n\
                         evicted_used_keys:{}\r\n\
                         log_cleaner_segments:{}\r\n\
                         log_cleaner_copied_items:{}\r\n\
                         log_cleaner_copied_bytes:{}\r\n\
                         log_cleaner_expired_keys:{}\r\n\
                         hotkeys_copied:{}\r\n\
                         hotkeys_copies:{}\r\n\
                         hotkeys_copy_bytes:{}\r\n\
                         hotkeys_copy_hits:{}\r\n\
                         hotkeys_held_writes:{}\r\n",
                        total.evicted_keys,
                        total.evicted_used_keys,
                        total.cleaner_segments,
                        total.cleaner_copied_items,
                        total.cleaner_copied_bytes,
                        total.cleaner_expired_keys,
                        total.hot_keys,
                        total.hot_copies,
                        total.hot_copy_bytes,
                        total.hot_hits,
                        total.hot_writes
                    );
                }
                Section::Keyspace => {
                    text.push_str("# Keyspace\r\n");
                    // As in Redis, a database without keys has no line.
                    if total.keys > 0 {
                        let _ = write!(
                            text,
                            "db0:keys={},expires={},avg_ttl=0\r\n",
                            total.keys, total.expiring
                        );
                    }
                }
            }
        }
        encode::bulk_string(out, text.as_bytes());
    }
}

/// A number of bytes the way Redis prints it: `1.50M`.
fn human(bytes: u64) -> String {
    const UNITS: [(&str, u64); 4] = [("G", 1 << 30), ("M", 1 << 20), ("K", 1 << 10), ("B", 1)];
    let (unit, size) = UNITS
        .into_iter()
        .find(|&(_, size)| bytes >= size)
        .unwrap_or(("B", 1));
    if size == 1 {
        format!("{bytes}B")
    } else {
        format!("{:.2}{unit}", bytes as f64 / size as f64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(reply: &StatsReply, total: &ShardStats) -> String {
        let mut out = Vec::new();
        reply.render(total, &mut out);
        let reply = String::from_utf8(out).unwrap();
        // A bulk string: "$<len>\r\n<text>\r\n".
        let (len, rest) = reply[1..].split_once("\r\n").unwrap();
        assert_eq!(len.parse::<usize>().unwrap() + 2, rest.len());
        rest[..rest.len() - 2].to_owned()
    }

    const TOTAL: ShardStats = ShardStats {
        keys: 1_500,
        expiring: 20,
        memory: 3 << 20,
        log_live: 2_000_000,
        log_dead: 500_000,
        log_dead_closed: 420_000,
        log_dead_tail: 300,
        log_dead_open: 79_700,
        log_segments: 3,
        snapshot_copied: 9,
        snapshot_waits: 4,
        cleaner_segments: 7,
        cleaner_copied_items: 6_000,
        cleaner_copied_bytes: 600_000,
        cleaner_expired_keys: 12,
        evicted_keys: 800,
        evicted_used_keys: 3,
        watched_keys: 8,
        hot_keys: 2,
        hot_copies: 6,
        hot_copy_bytes: 300,
        hot_hits: 77,
        hot_writes: 5,
    };

    #[test]
    fn dbsize_is_the_number_of_keys() {
        let mut out = Vec::new();
        StatsReply::Dbsize.render(&TOTAL, &mut out);
        assert_eq!(out, b":1500\r\n");
    }

    #[test]
    fn info_has_the_sections_clients_look_for() {
        let state = ServerState::new(6379, true, Some((4, 2))).with_max_memory(64 << 20);
        for _ in 0..3 {
            state.client_connected();
        }
        state.client_disconnected();
        state.client_paused(true);
        state.client_paused(true);
        state.client_paused(false);
        state.client_overflowed();
        let now = unix_time_ms();
        let all = text(
            &StatsReply::info(&state, 2, now, std::iter::empty()),
            &TOTAL,
        );
        for line in [
            "# Server",
            "redis_mode:standalone",
            "tcp_port:6379",
            "shards:2",
            "multi_key:atomic",
            "# Clients",
            "connected_clients:2",
            "clients_paused_for_output:1",
            "total_watched_keys:8",
            "# Memory",
            "used_memory:3145728",
            "used_memory_human:3.00M",
            "log_live_bytes:2000000",
            "maxmemory:67108864",
            "maxmemory_human:64.00M",
            "maxmemory_policy:noeviction",
            "log_dead_bytes:500000",
            "log_dead_closed_bytes:420000",
            "log_dead_tail_bytes:300",
            "log_dead_open_bytes:79700",
            "log_segments:3",
            "# Persistence",
            "rdb_bgsave_in_progress:0",
            "rdb_last_bgsave_status:ok",
            "rdb_last_bgsave_time_sec:-1",
            "snapshot_enabled:1",
            "snapshot_generation:4",
            "snapshot_copied_keys:9",
            "snapshot_backpressure_waits:4",
            "# Stats",
            "client_output_buffer_limit_disconnections:1",
            "evicted_keys:800",
            "evicted_used_keys:3",
            "log_cleaner_segments:7",
            "log_cleaner_copied_items:6000",
            "log_cleaner_copied_bytes:600000",
            "log_cleaner_expired_keys:12",
            "hotkeys_copied:2",
            "hotkeys_copies:6",
            "hotkeys_copy_bytes:300",
            "hotkeys_copy_hits:77",
            "hotkeys_held_writes:5",
            "# Keyspace",
            "db0:keys=1500,expires=20,avg_ttl=0",
        ] {
            assert!(
                all.split("\r\n").any(|found| found == line),
                "no line {line:?} in {all:?}"
            );
        }
        // Every line is a section title, a `name:value` pair or empty.
        assert!(
            all.split("\r\n")
                .all(|line| line.is_empty() || line.starts_with("# ") || line.contains(':'))
        );
        assert_eq!(
            all,
            text(
                &StatsReply::info(&state, 2, now, [&b"ALL"[..]].into_iter()),
                &TOTAL
            )
        );
    }

    #[test]
    fn info_names_the_policy() {
        for policy in EvictionPolicy::ALL {
            let state = ServerState::new(1, false, None).with_max_memory_policy(policy);
            let reply = StatsReply::info(&state, 1, 0, [&b"memory"[..]].into_iter());
            let line = format!("maxmemory_policy:{}\r\n", policy.name());
            assert!(text(&reply, &ShardStats::default()).contains(&line));
        }
    }

    #[test]
    fn info_sections_can_be_chosen() {
        let state = ServerState::new(1, false, None);
        let sections = |names: &[&[u8]]| {
            let reply = StatsReply::info(&state, 1, 0, names.iter().copied());
            text(&reply, &ShardStats::default())
                .split("\r\n")
                .filter(|line| line.starts_with('#'))
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        assert_eq!(sections(&[b"memory"]), ["# Memory"]);
        assert_eq!(
            sections(&[b"KEYSPACE", b"Server"]),
            ["# Server", "# Keyspace"]
        );
        assert_eq!(sections(&[b"nonsense"]), [""; 0]);
        assert_eq!(sections(&[b"nonsense", b"persistence"]), ["# Persistence"]);
        assert_eq!(sections(&[b"stats", b"CLIENTS"]), ["# Clients", "# Stats"]);
        // No keys: the keyspace section is there, without a line for db0.
        let empty = text(
            &StatsReply::info(&state, 1, 0, [&b"keyspace"[..]].into_iter()),
            &ShardStats::default(),
        );
        assert_eq!(empty, "# Keyspace\r\n");
    }

    #[test]
    fn only_one_snapshot_at_a_time_and_its_outcome_is_recorded() {
        let state = ServerState::new(1, true, None);
        assert_eq!(state.committed(), None);
        let started_s = state.last_save_s();
        assert!(!state.saving());

        let now = unix_time_ms() + 5_000;
        assert_eq!(state.begin_save(now), Some(1));
        assert!(state.saving());
        assert_eq!(state.begin_save(now), None);
        let mut section = String::new();
        state.persistence_section(now + 1_500, &mut section);
        assert!(
            section.contains("rdb_bgsave_in_progress:1\r\n"),
            "{section}"
        );
        assert!(
            section.contains("rdb_current_bgsave_time_sec:2\r\n"),
            "{section}"
        );

        // A failure changes neither the time of the last save nor what is
        // committed.
        state.end_save(None, now + 2_000);
        assert!(!state.saving());
        assert_eq!((state.last_save_s(), state.committed()), (started_s, None));
        let mut section = String::new();
        state.persistence_section(now + 9_000, &mut section);
        assert!(
            section.contains("rdb_last_bgsave_status:err\r\n"),
            "{section}"
        );
        assert!(
            section.contains("rdb_last_bgsave_time_sec:2\r\n"),
            "{section}"
        );

        assert_eq!(state.begin_save(now + 10_000), Some(2));
        state.end_save(Some((2, 4, 77)), now + 10_001);
        assert_eq!(state.last_save_s(), (now + 10_000) / 1000);
        assert_eq!(state.committed(), Some((2, 4)));
        let mut section = String::new();
        state.persistence_section(now + 20_000, &mut section);
        assert!(
            section.contains("rdb_last_bgsave_status:ok\r\n"),
            "{section}"
        );
        assert!(section.contains("snapshot_last_keys:77\r\n"), "{section}");
        assert_eq!(state.begin_save(now + 20_000), Some(3));
    }

    #[test]
    fn sizes_for_humans() {
        assert_eq!(human(0), "0B");
        assert_eq!(human(1023), "1023B");
        assert_eq!(human(1024), "1.00K");
        assert_eq!(human(1536 << 10), "1.50M");
        assert_eq!(human(5 << 30), "5.00G");
    }
}
