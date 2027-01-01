//! Starting and stopping the server's threads.
//!
//! [`Server::start`] binds one listening socket per thread, all on the same
//! port (`SO_REUSEPORT`), connects every ordered pair of threads with a ring,
//! and starts the threads, each pinned to a core and running the event loop
//! in `worker`. The threads share nothing but those rings, a stop flag, the
//! eventfds used to wake each other, and a few numbers about the server as
//! a whole ([`ServerState`]).
//!
//! With a snapshot directory, the server loads the snapshot found there
//! before it serves anything: each thread reads the keys of its shard. A
//! snapshot that cannot be read completely is a failure to start.
//!
//! A server started with `--peers` (and built with the feature
//! `replication`) makes the data directory its own, and each thread opens
//! its shard from the shard's newest snapshot and its log there before the
//! server serves anything; see the module `replicated` of the worker. Each
//! thread also listens for the same thread of other nodes, and the threads
//! share what the node knows of itself
//! ([`NodeStatus`](crate::cluster::NodeStatus)).
//!
//! Such a server holds a lock on its data directory for as long as it
//! runs, taken before anything in the directory is read. And it creates
//! and writes nothing there (but the lock file of a directory that exists)
//! before everything that this process can check has been checked: every
//! option, the `node.meta` of the directory, the ports for clients and for
//! the other nodes, the addresses of the other nodes, and that a thread
//! can set up its io_uring and its buffers. What only another node can
//! say, that this node is set up differently from the cluster, comes after
//! the start.

use std::fs::File;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use socket2::{Domain, Protocol, Socket, Type};

use crate::dispatch::{Batch, MultiKey};
use crate::info::ServerState;
use crate::persist::SnapshotDir;
use crate::replies::OutputLimits;
use crate::snapshot::{self, Loaded, Manifest, SnapshotError};
use crate::sys::Waker;
use crate::worker::{Setup, Worker};

pub use crate::sys::{
    block_termination_signals, return_freed_pages_to_os, wait_for_termination_signal,
};

/// Most threads a server can be started with. The number of rings grows with
/// the square of the number of threads.
pub const MAX_THREADS: usize = 256;

/// Connections waiting to be accepted, per listening socket.
const LISTEN_BACKLOG: i32 = 1024;

#[derive(Debug, Clone)]
pub struct Config {
    pub addr: SocketAddr,
    /// Number of threads, each with its own shard; 0 means one per core
    /// available to the process.
    pub threads: usize,
    /// Pin thread `i` to the `i`-th core available to the process (wrapping
    /// around if there are more threads than cores).
    pub pin: bool,
    /// Number of receive buffers per thread, shared by the thread's
    /// connections (a power of two).
    pub recv_buffers: u16,
    /// Size of each receive buffer in bytes.
    pub recv_buffer_size: usize,
    /// Capacity, in batches, of the ring between each pair of threads.
    pub ring_capacity: usize,
    /// How long a thread that is waiting for results from other threads
    /// polls its rings before it blocks. Zero: block at once. The poll
    /// ends early when the thread has I/O to handle.
    pub spin: Duration,
    /// Fail to start if the kernel cannot allocate io_uring queues of the
    /// preferred size, instead of falling back to smaller ones (which changes
    /// batching, and with it any measurement).
    pub exact_queue_size: bool,
    /// The directory snapshots are written to (`BGSAVE`, `SAVE`) and the
    /// keys are loaded from at startup. Created if it does not exist.
    /// `None`: the server takes no snapshots and starts empty.
    pub snapshot_dir: Option<PathBuf>,
    /// Pending output, in bytes, at which a connection stops taking
    /// requests until its client has read replies (see
    /// [`OutputLimits`]); 0 means never.
    pub output_buffer_limit: usize,
    /// Buffered replies, in bytes, above which a connection is closed; 0
    /// means never.
    pub output_buffer_hard_limit: usize,
    /// Most memory, in bytes, the stored items may take up over all shards;
    /// 0 means no limit. Every shard gets an equal share. See
    /// [`MIN_MEMORY_PER_THREAD`].
    pub max_memory: usize,
    /// What a shard does with a write that finds it full: refuse it, or
    /// evict other keys for it. See [`crate::eviction`].
    pub max_memory_policy: shardcoredb_storage::EvictionPolicy,
    /// Copy the keys that are read far more than others to every thread
    /// (see [`crate::hot`]).
    pub hot_keys: bool,
    /// What the server does with a command on keys of several shards
    /// (`--multi-key`). `None`: [`MultiKey::DEFAULT`] if it stands alone,
    /// [`MultiKey::Split`] if it replicates, which cannot order commands
    /// across shards and refuses [`MultiKey::Atomic`].
    pub multi_key: Option<MultiKey>,
    /// How the server replicates its shards (`--peers` and the options
    /// that go with it). `None`: it stands alone. A replicated server has
    /// no snapshot directory and no hot keys.
    pub replication: Option<crate::cluster::Settings>,
}

/// Why a replicated server is not started with `--multi-key atomic`.
pub const NO_ATOMIC_MULTI_KEY: &str = "commands on keys of several shards are not atomic with \
     replication: every shard carries out its part through its own log. Leave --multi-key out or \
     give it as split";

/// The smallest share of [`Config::max_memory`] a shard can work with.
pub const MIN_MEMORY_PER_THREAD: usize = shardcoredb_storage::Engine::MIN_MEMORY_LIMIT;

impl Default for Config {
    fn default() -> Self {
        Self {
            addr: SocketAddr::from(([127, 0, 0, 1], 6379)),
            threads: 0,
            pin: true,
            recv_buffers: 1024,
            recv_buffer_size: 16 * 1024,
            ring_capacity: 64,
            spin: Duration::ZERO,
            exact_queue_size: false,
            snapshot_dir: None,
            output_buffer_limit: OutputLimits::DEFAULT_SOFT,
            output_buffer_hard_limit: OutputLimits::DEFAULT_HARD,
            max_memory: 0,
            max_memory_policy: shardcoredb_storage::EvictionPolicy::NoEviction,
            hot_keys: true,
            multi_key: None,
            replication: None,
        }
    }
}

/// Why the server could not start.
#[derive(Debug)]
pub enum StartError {
    InvalidConfig(&'static str),
    /// Binding a listening socket failed.
    Bind(io::Error),
    /// Creating or configuring an io_uring instance failed.
    Uring(io::Error),
    /// Creating a thread or its wake-up eventfd failed.
    Thread(io::Error),
    /// The snapshot directory cannot be used.
    SnapshotDir(PathBuf, io::Error),
    /// The snapshot in the snapshot directory cannot be loaded. Nothing of
    /// it is served: the server does not start.
    Snapshot(SnapshotError),
    /// The replication settings or the data directory cannot be used.
    Replication(crate::cluster::Error),
    /// A thread cannot listen for the other nodes of `--peers`, or cannot
    /// find them.
    Peers(String),
    /// A thread could not open its shard from the shard's log in the data
    /// directory.
    ReplicatedShard {
        /// The shard, which is the number of the thread.
        shard: usize,
        /// What is wrong, with the file or directory it is about.
        reason: String,
    },
}

impl StartError {
    /// True if io_uring is missing or blocked in this environment (for
    /// example by a container seccomp profile), as opposed to misused.
    pub fn is_uring_unavailable(&self) -> bool {
        matches!(
            self,
            Self::Uring(error)
                if matches!(error.raw_os_error(), Some(libc::ENOSYS | libc::EPERM))
        )
    }
}

impl std::fmt::Display for StartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidConfig(reason) => write!(f, "invalid configuration: {reason}"),
            Self::Bind(error) => write!(f, "cannot listen: {error}"),
            Self::Uring(error) => write!(
                f,
                "cannot set up io_uring: {error} (Linux 6.0 or later is required; \
                 inside a container the io_uring system calls may be blocked by the \
                 seccomp profile)"
            ),
            Self::Thread(error) => write!(f, "cannot start a thread: {error}"),
            Self::SnapshotDir(path, error) => write!(
                f,
                "cannot use the snapshot directory {}: {error}",
                path.display()
            ),
            Self::Snapshot(error) => write!(
                f,
                "cannot load the snapshot: {error} (the server does not start with a snapshot \
                 it cannot read completely; move the snapshot files away to start empty)"
            ),
            Self::Replication(error) => write!(f, "{error}"),
            Self::Peers(reason) => write!(f, "{reason}"),
            Self::ReplicatedShard { shard, reason } => write!(
                f,
                "cannot open shard {shard} from its log: {reason}. The server does not start \
                 with a shard it cannot restore completely, and it does not repair one: an \
                 operator has to look at the files of the shard before this node can start"
            ),
        }
    }
}

impl std::error::Error for StartError {}

/// What the threads of one server share besides the rings.
#[derive(Debug)]
pub(crate) struct Shared {
    stop: AtomicBool,
    /// One per thread, indexed by thread number.
    pub wakers: Box<[Waker]>,
}

impl Shared {
    pub fn stopping(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }

    /// Asks every thread to leave its event loop.
    fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
        for waker in &self.wakers {
            waker.wake();
        }
    }
}

/// Stops the server when a thread ends for whatever reason, a panic
/// included: the shards of the other threads are no use without it.
struct StopOnExit(Arc<Shared>);

impl Drop for StopOnExit {
    fn drop(&mut self) {
        self.0.stop();
    }
}

/// Stops a [`Server`] from another thread.
#[derive(Debug, Clone)]
pub struct ShutdownHandle(Arc<Shared>);

impl ShutdownHandle {
    /// Asks the server to stop. Its threads close their connections and
    /// end, and [`Server::wait`] returns. Requests in progress are
    /// abandoned.
    pub fn shutdown(&self) {
        self.0.stop();
    }
}

/// A running server.
#[derive(Debug)]
pub struct Server {
    addr: SocketAddr,
    shared: Arc<Shared>,
    workers: Vec<JoinHandle<io::Result<()>>>,
    /// The lock on the data directory of a replicated server, held until
    /// the server is dropped, behind its threads.
    #[cfg(feature = "replication")]
    _data_dir: Option<crate::cluster::DirLock>,
    /// With the first start of a replicated node on its data directory:
    /// the status of the node, and `true` if the start made the directory.
    #[cfg(feature = "replication")]
    first_start: Option<(Arc<crate::cluster::NodeStatus>, bool)>,
}

impl Server {
    /// Binds the listening sockets and starts the threads. Connections are
    /// served from the moment this returns.
    pub fn start(config: &Config) -> Result<Self, StartError> {
        let cores = core_affinity::get_core_ids().unwrap_or_default();
        let threads = match config.threads {
            0 if !cores.is_empty() => cores.len(),
            0 => thread::available_parallelism().map_or(1, usize::from),
            threads => threads,
        };
        if threads > MAX_THREADS {
            return Err(StartError::InvalidConfig(
                "the number of threads must be at most 256",
            ));
        }
        if config.pin && !cores.is_empty() && threads > cores.len() {
            // Not an error: the server is correct with threads that share
            // cores, and tests rely on that. It is not what anyone wants
            // from a server under load, so say it.
            eprintln!(
                "shardcoredb: {threads} threads on {} available core{}: the threads share cores \
                 (thread i is pinned to core i modulo {})",
                cores.len(),
                if cores.len() == 1 { "" } else { "s" },
                cores.len(),
            );
        }
        if config.ring_capacity == 0 || config.ring_capacity > 1 << 20 {
            return Err(StartError::InvalidConfig(
                "the ring capacity must be between 1 and 1048576",
            ));
        }
        if config.output_buffer_hard_limit != 0
            && config.output_buffer_hard_limit < config.output_buffer_limit
        {
            return Err(StartError::InvalidConfig(
                "the output buffer hard limit must not be below the output buffer limit",
            ));
        }

        if config.max_memory != 0 && config.max_memory / threads < MIN_MEMORY_PER_THREAD {
            return Err(StartError::InvalidConfig(
                "the memory limit must be at least 4 MiB (4194304 bytes) per thread",
            ));
        }
        crate::eviction::check(
            config.max_memory_policy,
            config.max_memory,
            threads,
            config.replication.is_some(),
        )
        .map_err(StartError::InvalidConfig)?;

        #[cfg(feature = "replication")]
        let mut claim = None;
        #[cfg(not(feature = "replication"))]
        if config.replication.is_some() {
            return Err(StartError::InvalidConfig(crate::cluster::NOT_BUILT));
        }
        #[cfg(feature = "replication")]
        if let Some(replication) = &config.replication {
            if config.snapshot_dir.is_some() {
                return Err(StartError::InvalidConfig(
                    "a replicated server keeps its snapshots in the data directory; it takes \
                     no snapshot directory",
                ));
            }
            if config.hot_keys {
                return Err(StartError::InvalidConfig(crate::cluster::NO_HOT_KEYS));
            }
            if config.multi_key == Some(MultiKey::Atomic) {
                return Err(StartError::InvalidConfig(NO_ATOMIC_MULTI_KEY));
            }
            if let Some(warning) = replication.warning() {
                eprintln!("shardcoredb: {warning}");
            }
            if let crate::cluster::WalSync::Interval(_) = replication.wal_sync {
                return Err(StartError::InvalidConfig(
                    "--wal-sync: 'interval' is not available yet. Use 'always' (the log is \
                     synced before a write is answered) or 'never' (it is left to the \
                     operating system); 'interval' is refused rather than run as one of \
                     them under its name",
                ));
            }
            // What a thread would only find out with the directory written.
            Worker::check(config)?;
            // Locks the data directory if there is one, reads it, and
            // writes nothing else.
            claim = Some(
                replication
                    .prepare(threads, config.addr)
                    .map_err(StartError::Replication)?,
            );
            if replication.wal_sync == crate::cluster::WalSync::Never {
                eprintln!(
                    "shardcoredb: --wal-sync never: a write is answered when it is written to \
                     the log, not when it is synced. Writes that were answered can be lost if \
                     the machine loses power or crashes"
                );
            }
        }

        // Before anything else is set up: a snapshot that cannot be read is
        // a reason not to start at all.
        let mut snapshot_dir = None;
        let mut manifest = None;
        if let Some(path) = &config.snapshot_dir {
            let dir_error = |error| StartError::SnapshotDir(path.clone(), error);
            let dir = SnapshotDir::open(path).map_err(dir_error)?;
            manifest = Manifest::read(dir.path())
                .map_err(StartError::Snapshot)?
                .map(Arc::new);
            if manifest.is_some() {
                // The server that wrote it may have died before it synced
                // the directory. The files of the snapshot before are
                // removed next, and must not be gone while a power loss
                // could still bring the manifest that names them back.
                let synced = File::open(dir.path()).and_then(|dir| dir.sync_all());
                synced.map_err(dir_error)?;
            }
            // What a server that died while saving left behind.
            let current = manifest.as_ref().map(|manifest| manifest.generation);
            snapshot::remove_stale_files(dir.path(), current).map_err(dir_error)?;
            snapshot_dir = Some(Arc::new(dir));
        }

        let mut wait = ListenWait::default();
        let in_use = |error: &io::Error| error.kind() == io::ErrorKind::AddrInUse;
        let listeners = wait
            .retry(|| bind(config.addr, threads), in_use)
            .map_err(StartError::Bind)?;
        let addr = listeners[0].local_addr().map_err(StartError::Bind)?;
        if let Some(waited) = wait.waited() {
            eprintln!("shardcoredb: the port for clients, {addr}, was {waited}");
        }

        // The ports for the other nodes, and their addresses; then, with
        // nothing left that this process can find wrong, the directory is
        // made this node's.
        #[cfg(feature = "replication")]
        let mut peer_listeners = Vec::new();
        #[cfg(feature = "replication")]
        let mut view = None;
        #[cfg(feature = "replication")]
        let mut data_dir = None;
        #[cfg(feature = "replication")]
        let mut new_directory = None;
        #[cfg(feature = "replication")]
        if let (Some(replication), Some(claim)) = (&config.replication, claim) {
            for warning in claim.warnings() {
                eprintln!("shardcoredb: {warning}");
            }
            // The members as the node last recorded them, and what
            // --peers names beside them. A shard may know of a later
            // change, and then connects to the members it has.
            let roster = claim.roster().clone();
            let names = crate::cluster::names::Names::new();
            let wanted = roster.others(replication.node_id, &roster.known);
            let others: Vec<u64> = wanted.iter().map(|peer| peer.id).collect();
            // Where the node listens is where --peers says it is reached,
            // unless --peer-listen says otherwise; never what the members
            // say of it.
            if let Some(listens) = roster.listen {
                let unreachable =
                    |error: &dyn std::fmt::Display| StartError::Peers(error.to_string());
                // One wait for all of them: a server that has just ended
                // there leaves its ports together.
                let mut wait = ListenWait::default();
                let in_use = |error: &crate::peer::ListenError| {
                    error.error.kind() == io::ErrorKind::AddrInUse
                };
                for thread in 0..threads {
                    let listen = || crate::peer::listen(listens.ip(), listens.port(), thread);
                    let listener = wait
                        .retry(listen, in_use)
                        .map_err(|error| unreachable(&error))?;
                    peer_listeners.push(listener);
                }
                if let Some(waited) = wait.waited() {
                    eprintln!(
                        "shardcoredb: the ports for the other nodes, from {listens} on, were \
                         {waited}"
                    );
                }
                // Looked up here, where the resolver may take its time:
                // the threads find the answers and do not wait for it. A
                // name that is not found refuses the first start, whose
                // names are those of --peers. Later the members are in
                // the data directory and no option changes them: the node
                // starts, and looks for the member again as it runs.
                for other in &wanted {
                    let Err(error) = names.lookup_now(&other.host) else {
                        continue;
                    };
                    if claim.first_start() {
                        return Err(unreachable(&format!(
                            "cannot find the other nodes of --peers: node {} at {}: {error}",
                            other.id,
                            other.address()
                        )));
                    }
                    eprintln!(
                        "shardcoredb: cannot find node {} at {}, where the members of the \
                         cluster or --peers have it: {error}. The node starts without a \
                         connection to it and looks for it again",
                        other.id,
                        other.address()
                    );
                }
            }
            let first_start = claim.first_start();
            let created = !claim.directory_exists();
            data_dir = Some(
                claim
                    .open(&replication.data_dir)
                    .map_err(StartError::Replication)?,
            );
            let mut status = crate::cluster::NodeStatus::new(
                replication.node_id,
                roster.known.members().len(),
                threads as u32,
            )
            .with_memory(config.max_memory as u64, &others)
            .with_roster(roster)
            .with_names(names);
            if first_start {
                status = status.with_new_directory(&replication.data_dir);
            }
            let status = Arc::new(status);
            if first_start {
                new_directory = Some((Arc::clone(&status), created));
            }
            view = Some(status);
        }
        #[cfg(feature = "replication")]
        let mut peer_listeners = peer_listeners.into_iter();
        let mut state = ServerState::new(
            addr.port(),
            snapshot_dir.is_some() || config.replication.is_some(),
            manifest
                .as_ref()
                .map(|manifest| (manifest.generation, manifest.shards())),
        )
        .with_max_memory(config.max_memory as u64)
        .with_max_memory_policy(config.max_memory_policy)
        .with_multi_key(config.multi_key.unwrap_or(if config.replication.is_some() {
            MultiKey::Split
        } else {
            MultiKey::DEFAULT
        }));
        if config.replication.is_some() {
            // Every shard keeps its own snapshots, in the data directory.
            state = state.with_shard_snapshots(threads);
        }
        let state = Arc::new(state);

        let wakers = (0..threads)
            .map(|_| Waker::new())
            .collect::<io::Result<Box<[Waker]>>>()
            .map_err(StartError::Thread)?;
        let shared = Arc::new(Shared {
            stop: AtomicBool::new(false),
            wakers,
        });

        // One ring for every ordered pair of threads.
        let mut inboxes: Vec<Vec<_>> = (0..threads).map(|_| Vec::new()).collect();
        let mut outboxes: Vec<Vec<_>> = (0..threads).map(|_| Vec::new()).collect();
        for (from, outboxes) in outboxes.iter_mut().enumerate() {
            for (to, inboxes) in inboxes.iter_mut().enumerate() {
                if from == to {
                    outboxes.push(None);
                } else {
                    let (producer, consumer) =
                        shardcoredb_spsc::channel::<Batch>(config.ring_capacity);
                    outboxes.push(Some(producer));
                    inboxes.push((from, consumer));
                }
            }
        }

        let mut server = Self {
            addr,
            shared: Arc::clone(&shared),
            workers: Vec::with_capacity(threads),
            #[cfg(feature = "replication")]
            _data_dir: data_dir,
            #[cfg(feature = "replication")]
            first_start: new_directory,
        };
        let (ready_tx, ready_rx) = mpsc::channel();
        let setups = listeners.into_iter().zip(inboxes).zip(outboxes).enumerate();
        for (id, ((listener, inboxes), outboxes)) in setups {
            let setup = Setup {
                id,
                listener,
                inboxes,
                outboxes,
                shared: Arc::clone(&shared),
                state: Arc::clone(&state),
                snapshot_dir: snapshot_dir.clone(),
                manifest: manifest.clone(),
                #[cfg(feature = "replication")]
                view: view.clone(),
                #[cfg(feature = "replication")]
                peer_listener: peer_listeners.next(),
            };
            let core = (config.pin && !cores.is_empty()).then(|| cores[id % cores.len()]);
            let config = config.clone();
            let ready = ready_tx.clone();
            let spawned = thread::Builder::new()
                .name(format!("shardcoredb-{id}"))
                .spawn(move || {
                    let _stop_on_exit = StopOnExit(Arc::clone(&setup.shared));
                    if let Some(core) = core {
                        // Best effort: the set of allowed cores can change
                        // under us, and an unpinned thread still works.
                        core_affinity::set_for_current(core);
                    }
                    // The ring is created here, not by the caller: it only
                    // takes submissions from the thread that created it.
                    // The thread also loads its shard from the snapshot, or
                    // opens it from its log.
                    let (mut worker, loaded) = match Worker::new(setup, &config) {
                        Ok(worker) => worker,
                        Err(error) => {
                            let _ = ready.send(Err(error));
                            return Ok(());
                        }
                    };
                    let _ = ready.send(Ok(loaded));
                    drop(ready);
                    worker.run()
                });
            match spawned {
                Ok(worker) => server.workers.push(worker),
                // Dropping `server` stops the threads started so far.
                Err(error) => return Err(StartError::Thread(error)),
            }
        }
        drop(ready_tx);

        // Every thread must have loaded its shard: a server with some
        // shards loaded and others not must never serve.
        let mut loaded = Loaded::default();
        for _ in 0..threads {
            match ready_rx.recv() {
                Ok(Ok(shard)) => {
                    loaded.keys += shard.keys;
                    loaded.expired += shard.expired;
                }
                Ok(Err(error)) => return Err(error),
                Err(_) => {
                    return Err(StartError::Thread(io::Error::other(
                        "a thread ended while starting",
                    )));
                }
            }
        }
        if let (Some(manifest), Some(path)) = (&manifest, &config.snapshot_dir) {
            eprintln!(
                "shardcoredb: loaded {} keys from snapshot {} in {} (written with {} shard{}; {} \
                 expired keys left out)",
                loaded.keys,
                manifest.generation,
                path.display(),
                manifest.shards(),
                if manifest.shards() == 1 { "" } else { "s" },
                loaded.expired,
            );
        }
        #[cfg(feature = "replication")]
        if let (Some(replication), Some(view)) = (&config.replication, &view) {
            let nodes = view.roster().known.members().len();
            if nodes == 0 {
                eprintln!(
                    "shardcoredb: node {} joins cluster {} with an empty data directory in {}: \
                     it waits to be added to the cluster, by a change of the members asked of \
                     the node that leads, and holds no data until then",
                    replication.node_id,
                    replication.cluster_id,
                    replication.data_dir.display(),
                );
            } else if nodes == 1 {
                eprintln!(
                    "shardcoredb: node {} of cluster {}, alone in its cluster: {} keys \
                     restored from the snapshots and logs in {}",
                    replication.node_id,
                    replication.cluster_id,
                    loaded.keys,
                    replication.data_dir.display(),
                );
            } else {
                eprintln!(
                    "shardcoredb: node {} of cluster {}, one of {} nodes, with its snapshots and \
                     logs in {}: it serves clients once it leads, and answers -READONLY or \
                     -TRYAGAIN until then",
                    replication.node_id,
                    replication.cluster_id,
                    nodes,
                    replication.data_dir.display(),
                );
                if let (Some(listens), Some(this)) =
                    (replication.peer_listen, replication.this_node())
                {
                    let last = listens.port() as usize + threads - 1;
                    eprintln!(
                        "shardcoredb: --peer-listen: the node listens for the other nodes on \
                         {listens} (ports {} to {last}), and they reach it at '{this}' of \
                         --peers",
                        listens.port(),
                    );
                }
            }
        }
        Ok(server)
    }

    /// The address the server listens on, with the actual port if port 0 was
    /// asked for.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Number of threads, which is also the number of shards.
    pub fn threads(&self) -> usize {
        self.workers.len()
    }

    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle(Arc::clone(&self.shared))
    }

    /// Blocks until every thread has ended: after a shutdown (`Ok`), or
    /// because one of them failed, which stops the others too.
    pub fn wait(mut self) -> io::Result<()> {
        self.join()
    }

    fn join(&mut self) -> io::Result<()> {
        let mut result = Ok(());
        for worker in self.workers.drain(..) {
            let ended = worker
                .join()
                .unwrap_or_else(|_| Err(io::Error::other("a server thread panicked")));
            if result.is_ok() {
                result = ended;
            }
        }
        #[cfg(feature = "replication")]
        self.discard_refused_first_start();
        result
    }

    /// A node that stopped because it was refused before any other node
    /// had accepted it, and before a shard of it had committed anything,
    /// has taken nothing from the others, told them nothing and holds
    /// nothing. If its start was the first on the data directory, what it
    /// wrote there is the directory of a node with the wrong settings and
    /// is removed, so that the directory is as it was found. Called when
    /// every thread has ended: none can be accepted any more.
    #[cfg(feature = "replication")]
    fn discard_refused_first_start(&mut self) {
        let Some((status, created)) = self.first_start.take() else {
            return;
        };
        let (true, Some(dir)) = (status.refused(), status.new_directory()) else {
            return;
        };
        if status.matched() || status.took_part() {
            // Another thread was accepted while this one was refused, or
            // a shard has committed something: the node may have voted,
            // and may hold what nobody else does.
            eprintln!(
                "shardcoredb: the data directory {} was written by this start and is kept, \
                 because another node had accepted a thread of this one or a shard of it \
                 had committed an entry: remove it before the node is started with other \
                 settings",
                dir.display()
            );
            return;
        }
        match crate::cluster::discard_first_start(dir, created) {
            Ok(()) => eprintln!(
                "shardcoredb: this start was the first on the data directory {} and the node \
                 has taken no part in its cluster: what the start wrote there is removed",
                dir.display()
            ),
            Err(error) => eprintln!(
                "shardcoredb: what this start wrote to the data directory {} could not be \
                 removed ({error}): remove it before the node is started with other settings",
                dir.display()
            ),
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shared.stop();
        let _ = self.join();
    }
}

/// How long a start goes on asking for an address that is in use before
/// it gives up; see [`ListenWait`].
const LISTEN_WAIT: Duration = Duration::from_secs(2);

/// The time between two tries of [`ListenWait`].
const LISTEN_EVERY: Duration = Duration::from_millis(50);

/// The patience of a start with an address that is in use.
///
/// A server that is started right after another one has ended on the same
/// ports can find them in use although that process is gone: the kernel
/// takes the ring of a thread apart after the process, and the listening
/// socket that the ring still accepts on stays until then. That is a
/// matter of milliseconds, so a start asks again every [`LISTEN_EVERY`]
/// for up to [`LISTEN_WAIT`], counted from the first refusal over all the
/// sockets of one wait, and then fails as it would have at once: a port
/// that another server really holds is still refused.
#[derive(Debug, Default)]
struct ListenWait {
    /// When an address was first found in use.
    began: Option<Instant>,
    /// How often an address was found in use.
    refused: u32,
    /// How long the start has slept for it.
    slept: Duration,
}

impl ListenWait {
    /// What `open` returns, asked again while it fails with an error that
    /// `in_use` takes for an address in use and the time is not up.
    fn retry<T, E>(
        &mut self,
        mut open: impl FnMut() -> Result<T, E>,
        in_use: impl Fn(&E) -> bool,
    ) -> Result<T, E> {
        loop {
            match open() {
                Err(error) if in_use(&error) => {
                    let began = *self.began.get_or_insert_with(Instant::now);
                    if began.elapsed() >= LISTEN_WAIT {
                        return Err(error);
                    }
                    self.refused += 1;
                    thread::sleep(LISTEN_EVERY);
                    self.slept = began.elapsed();
                }
                other => return other,
            }
        }
    }

    /// What there is to say if the start had to wait, for the line it
    /// prints then: an operator who sees a start take longer finds the
    /// reason, and how long it was.
    fn waited(&self) -> Option<Waited> {
        (self.refused > 0).then_some(Waited {
            tries: self.refused + 1,
            slept: self.slept,
        })
    }
}

/// How a start came by an address that was in use at first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Waited {
    /// How often the address was asked for, the time it was given
    /// included.
    tries: u32,
    /// The time between the first refusal and the last try.
    slept: Duration,
}

impl std::fmt::Display for Waited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "still in use, as happens for a moment after a server that listened there has \
             ended: the start waited {} ms and listened at try {}",
            self.slept.as_millis(),
            self.tries
        )
    }
}

/// Binds `threads` listening sockets to `addr`, all to the same port.
fn bind(addr: SocketAddr, threads: usize) -> io::Result<Vec<TcpListener>> {
    if addr.port() != 0 {
        // `SO_REUSEPORT` would let this server share the port with another
        // instance already running, and the two would each get a share of
        // the connections. A socket without the option refuses to bind in
        // that case, so use one to find out. (With port 0 the kernel only
        // hands out a port nobody is bound to.)
        let probe = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
        probe.set_reuse_address(true)?;
        probe.bind(&addr.into())?;
    }
    let first = listener(addr)?;
    let addr = first.local_addr()?;
    let mut listeners = vec![first];
    for _ in 1..threads {
        listeners.push(listener(addr)?);
    }
    Ok(listeners)
}

fn listener(addr: SocketAddr) -> io::Result<TcpListener> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    // As `std::net::TcpListener` does: a restarted server can bind while
    // connections of its previous run linger.
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    socket.bind(&addr.into())?;
    socket.listen(LISTEN_BACKLOG)?;
    Ok(socket.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn in_use(error: &io::Error) -> bool {
        error.kind() == io::ErrorKind::AddrInUse
    }

    /// A listener on a port of its own, and its address.
    fn held() -> (TcpListener, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        (listener, addr)
    }

    #[test]
    fn an_address_that_is_let_go_a_moment_later_is_had_and_the_wait_is_told() {
        let (listener, addr) = held();
        let free = thread::spawn(move || {
            thread::sleep(Duration::from_millis(300));
            drop(listener);
        });
        let mut wait = ListenWait::default();
        let began = Instant::now();
        let second = wait.retry(|| TcpListener::bind(addr), in_use);
        free.join().unwrap();
        assert!(second.is_ok(), "{second:?}");
        assert!(began.elapsed() < LISTEN_WAIT);
        let waited = wait.waited().expect("the address was in use");
        assert!(waited.tries >= 2, "{waited:?}");
        assert!(waited.slept >= Duration::from_millis(250), "{waited:?}");
        let said = waited.to_string();
        let numbers = format!(
            "waited {} ms and listened at try {}",
            waited.slept.as_millis(),
            waited.tries
        );
        assert!(said.ends_with(&numbers), "{said}");
    }

    #[test]
    fn an_address_that_stays_in_use_is_refused_when_the_time_is_up() {
        let (_listener, addr) = held();
        let mut wait = ListenWait::default();
        let began = Instant::now();
        let refused = wait.retry(|| TcpListener::bind(addr), in_use);
        assert_eq!(refused.unwrap_err().kind(), io::ErrorKind::AddrInUse);
        assert!(began.elapsed() >= LISTEN_WAIT);
        // The time is one for all the sockets of a start: the next one
        // that is in use is refused at once.
        let began = Instant::now();
        let refused = wait.retry(|| TcpListener::bind(addr), in_use);
        assert_eq!(refused.unwrap_err().kind(), io::ErrorKind::AddrInUse);
        assert!(began.elapsed() < LISTEN_EVERY);
    }

    #[test]
    fn nothing_but_an_address_in_use_is_waited_for() {
        let mut wait = ListenWait::default();
        let mut asked = 0;
        let denied = wait.retry(
            || {
                asked += 1;
                Err::<(), _>(io::Error::from(io::ErrorKind::PermissionDenied))
            },
            in_use,
        );
        assert_eq!(denied.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(asked, 1);
        assert_eq!(wait.waited(), None);
        // Nor is anything said of a start that had its address at once.
        let (_listener, addr) = held();
        assert_ne!(addr.port(), 0);
        assert!(wait.retry(|| Ok::<_, io::Error>(()), in_use).is_ok());
        assert_eq!(wait.waited(), None);
    }
}
