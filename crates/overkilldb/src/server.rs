//! Starting and stopping the server's threads.
//!
//! [`Server::start`] binds one listening socket per thread, all on the same
//! port (`SO_REUSEPORT`), connects every ordered pair of threads with a ring,
//! and starts the threads, each pinned to a core and running the event loop
//! in `worker`. The threads share nothing but those rings, a stop flag and
//! the eventfds used to wake each other.

use std::io;
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};

use crate::dispatch::Batch;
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
    /// polls its rings before it blocks. Zero: block at once.
    pub spin: Duration,
    /// Fail to start if the kernel cannot allocate io_uring queues of the
    /// preferred size, instead of falling back to smaller ones (which changes
    /// batching, and with it any measurement).
    pub exact_queue_size: bool,
}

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
            return Err(StartError::InvalidConfig("too many threads"));
        }
        if config.ring_capacity == 0 || config.ring_capacity > 1 << 20 {
            return Err(StartError::InvalidConfig(
                "the ring capacity must be between 1 and 1048576",
            ));
        }

        let listeners = bind(config.addr, threads).map_err(StartError::Bind)?;
        let addr = listeners[0].local_addr().map_err(StartError::Bind)?;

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
                        overkilldb_spsc::channel::<Batch>(config.ring_capacity);
                    outboxes.push(Some(producer));
                    inboxes.push((from, consumer));
                }
            }
        }

        let mut server = Self {
            addr,
            shared: Arc::clone(&shared),
            workers: Vec::with_capacity(threads),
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
            };
            let core = (config.pin && !cores.is_empty()).then(|| cores[id % cores.len()]);
            let config = config.clone();
            let ready = ready_tx.clone();
            let spawned = thread::Builder::new()
                .name(format!("overkilldb-{id}"))
                .spawn(move || {
                    let _stop_on_exit = StopOnExit(Arc::clone(&setup.shared));
                    if let Some(core) = core {
                        // Best effort: the set of allowed cores can change
                        // under us, and an unpinned thread still works.
                        core_affinity::set_for_current(core);
                    }
                    // The ring is created here, not by the caller: it only
                    // takes submissions from the thread that created it.
                    let mut worker = match Worker::new(setup, &config) {
                        Ok(worker) => worker,
                        Err(error) => {
                            let _ = ready.send(Err(error));
                            return Ok(());
                        }
                    };
                    let _ = ready.send(Ok(()));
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

        for _ in 0..threads {
            match ready_rx.recv() {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(error),
                Err(_) => {
                    return Err(StartError::Thread(io::Error::other(
                        "a thread ended while starting",
                    )));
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
        result
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shared.stop();
        let _ = self.join();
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
