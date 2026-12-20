//! The io_uring event loop: one thread, one ring, no async runtime.
//!
//! I/O model (needs Linux 6.0 or later):
//!
//! - **Multishot accept**: one request on the listening socket produces a
//!   completion per incoming connection.
//! - **Multishot receive with a provided buffer ring**: one request per
//!   connection; the kernel picks a buffer from the shared
//!   [`BufRing`] for each chunk of data and names it in the completion. The
//!   buffer is parsed in place and handed back before the next completion is
//!   handled, so buffers are only ever held within one loop iteration.
//! - **Batched send**: replies are appended to a per-connection output
//!   buffer; at the end of the iteration each connection with output gets at
//!   most one send request. Pipelined requests therefore share one send.
//! - **One submit per iteration**: all requests queued during an iteration
//!   are submitted by the single `io_uring_enter` call that also waits for
//!   the next completions. (The only exception is a full submission queue,
//!   which forces an early submit.)
//!
//! Connection lifetime: a connection slot is released only when none of its
//! requests is outstanding in the kernel, so a completion never refers to a
//! reused slot and an in-flight send buffer is never freed.

use std::convert::Infallible;
use std::io;
use std::mem;
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd};

use std::time::{SystemTime, UNIX_EPOCH};

use io_uring::{IoUring, cqueue, opcode, squeue, types};
use overkilldb_resp::Parser;
use overkilldb_storage::HashMapStore;

use crate::bufring::BufRing;
use crate::command::Engine;
use crate::session::{Feed, Session};

/// Submission queue size. Requests beyond this within one iteration force an
/// early submit, so this bounds batching, not the number of connections.
const SQ_ENTRIES: u32 = 1024;
/// Completion queue size. Multishot requests complete without a matching
/// submission, so the queue is larger than the submission queue; anything
/// beyond it is kept by the kernel in its overflow list, not dropped.
const CQ_ENTRIES: u32 = 8192;
/// Smallest submission queue tried when the kernel cannot allocate the ring.
const MIN_SQ_ENTRIES: u32 = 32;
/// Buffer group id of the receive buffer ring.
const RECV_GROUP: u16 = 0;
/// An idle connection does not keep output buffers larger than this.
const MAX_IDLE_OUTPUT_CAPACITY: usize = 1024 * 1024;

const OP_ACCEPT: u64 = 0;
const OP_RECV: u64 = 1;
const OP_SEND: u64 = 2;

/// `user_data` layout: operation in the high half, connection slot in the low
/// half.
fn user_data(op: u64, slot: u32) -> u64 {
    (op << 32) | u64::from(slot)
}

#[derive(Debug, Clone)]
pub struct Config {
    pub addr: SocketAddr,
    /// Number of receive buffers shared by all connections (a power of two).
    pub recv_buffers: u16,
    /// Size of each receive buffer in bytes.
    pub recv_buffer_size: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            addr: SocketAddr::from(([127, 0, 0, 1], 6379)),
            recv_buffers: 1024,
            recv_buffer_size: 16 * 1024,
        }
    }
}

/// Why the server could not start.
#[derive(Debug)]
pub enum StartError {
    InvalidConfig(&'static str),
    /// Binding the listening socket failed.
    Bind(io::Error),
    /// Creating or configuring the io_uring instance failed.
    Uring(io::Error),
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
        }
    }
}

impl std::error::Error for StartError {}

struct Conn {
    stream: TcpStream,
    session: Session,
    /// Replies not yet handed to the kernel.
    out: Vec<u8>,
    /// The buffer being sent; `sending[..sent]` has been written to the
    /// socket. Must not be touched while `send_in_flight`: the kernel holds a
    /// pointer into it.
    sending: Vec<u8>,
    sent: usize,
    send_in_flight: bool,
    /// The multishot receive is still active in the kernel.
    recv_armed: bool,
    /// Stop reading; close once all queued output has been sent. Set on end
    /// of stream and after a protocol error.
    closing: bool,
    /// The connection failed; drop queued output and close.
    dead: bool,
    /// `shutdown` was called to terminate the receive.
    shut_down: bool,
    /// Queued in `Server::dirty`.
    dirty: bool,
}

impl Conn {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            session: Session::new(),
            out: Vec::new(),
            sending: Vec::new(),
            sent: 0,
            send_in_flight: false,
            recv_armed: false,
            closing: false,
            dead: false,
            shut_down: false,
            dirty: false,
        }
    }
}

pub struct Server {
    ring: IoUring,
    listener: TcpListener,
    /// Receive buffers. Leaked on purpose: the kernel may write into them
    /// until the ring is completely torn down, which happens asynchronously
    /// after the ring's file descriptor is closed, so there is no point at
    /// which freeing them is known to be safe. A server lives as long as its
    /// process, so nothing is lost.
    bufs: &'static mut BufRing,
    conns: Vec<Option<Conn>>,
    free_slots: Vec<u32>,
    live_conns: usize,
    /// Connections whose state changed in this iteration.
    dirty: Vec<u32>,
    /// Completions copied out of the ring, waiting to be handled.
    completions: Vec<(u64, i32, u32)>,
    /// Shared by all connections: the parser keeps no per-connection state.
    parser: Parser,
    /// The keyspace. `HashMapStore` stands in for the real storage engine.
    engine: Engine<HashMapStore>,
    accept_armed: bool,
    /// Accepting is suspended after running out of file descriptors or
    /// memory; it resumes when a connection closes.
    accept_paused: bool,
}

impl Server {
    /// Binds the listening socket and sets up the ring. No connection is
    /// accepted until [`run`](Self::run).
    pub fn bind(config: &Config) -> Result<Self, StartError> {
        let bufs = BufRing::new(config.recv_buffers, config.recv_buffer_size)
            .map_err(StartError::InvalidConfig)?;
        let listener = TcpListener::bind(config.addr).map_err(StartError::Bind)?;
        let ring = build_ring().map_err(StartError::Uring)?;

        let bufs: &'static mut BufRing = Box::leak(Box::new(bufs));
        // SAFETY: the ring memory is `entries` descriptors long and, being
        // leaked, stays valid for as long as the io_uring instance exists.
        unsafe {
            ring.submitter()
                .register_buf_ring_with_flags(
                    bufs.ring_addr() as u64,
                    bufs.entries(),
                    RECV_GROUP,
                    0,
                )
                .map_err(StartError::Uring)?;
        }

        Ok(Self {
            ring,
            listener,
            bufs,
            conns: Vec::new(),
            free_slots: Vec::new(),
            live_conns: 0,
            dirty: Vec::new(),
            completions: Vec::new(),
            parser: Parser::new(),
            engine: Engine::new(HashMapStore::new()),
            accept_armed: false,
            accept_paused: false,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Runs the event loop. Returns only on an unrecoverable error.
    pub fn run(&mut self) -> io::Result<Infallible> {
        self.arm_accept()?;
        loop {
            // Completions can already be queued here if a full submission
            // queue forced an early submit; do not block in that case.
            let want = usize::from(self.completions.is_empty());
            match self.ring.submit_and_wait(want) {
                Ok(_) => {}
                // EINTR: interrupted by a signal. EBUSY: the kernel wants
                // completions reaped before it accepts more submissions.
                Err(error) if is_retryable(&error) => {}
                Err(error) => return Err(error),
            }
            self.reap();
            // A coarse clock: read once per iteration, so every command
            // executed in it sees the same time and none of them pays for a
            // clock read.
            self.engine.set_now_ms(unix_time_ms());

            let mut batch = mem::take(&mut self.completions);
            for (user_data, result, flags) in batch.drain(..) {
                let slot = user_data as u32;
                match user_data >> 32 {
                    OP_ACCEPT => self.on_accept(result, flags)?,
                    OP_RECV => self.on_recv(slot, result, flags)?,
                    OP_SEND => self.on_send(slot, result),
                    op => unreachable!("completion for unknown operation {op}"),
                }
            }
            if self.completions.is_empty() {
                // Keep the allocation for the next iteration.
                self.completions = batch;
            }

            let mut dirty = mem::take(&mut self.dirty);
            for slot in dirty.drain(..) {
                self.advance(slot)?;
            }
            self.dirty = dirty;
        }
    }

    /// Copies all available completions out of the ring.
    fn reap(&mut self) {
        let completions = self.ring.completion();
        self.completions
            .extend(completions.map(|cqe| (cqe.user_data(), cqe.result(), cqe.flags())));
    }

    /// Queues a request; it is submitted by the next `io_uring_enter`.
    ///
    /// # Safety
    ///
    /// Any memory the request refers to must stay valid, and must not be
    /// accessed in a way that conflicts with the kernel's use of it, until
    /// the request's final completion has been reaped.
    unsafe fn push(&mut self, sqe: squeue::Entry) -> io::Result<()> {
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

    fn arm_accept(&mut self) -> io::Result<()> {
        let fd = types::Fd(self.listener.as_raw_fd());
        let sqe = opcode::AcceptMulti::new(fd)
            .build()
            .user_data(user_data(OP_ACCEPT, 0));
        self.accept_armed = true;
        self.accept_paused = false;
        // SAFETY: the request carries no pointers (the peer address is not
        // requested).
        unsafe { self.push(sqe) }
    }

    fn arm_recv(&mut self, slot: u32) -> io::Result<()> {
        let conn = self.conns[slot as usize].as_mut().expect("live connection");
        let fd = types::Fd(conn.stream.as_raw_fd());
        let sqe = opcode::RecvMulti::new(fd, RECV_GROUP)
            .build()
            .user_data(user_data(OP_RECV, slot));
        conn.recv_armed = true;
        // SAFETY: the request carries no pointers of its own. The kernel
        // writes received data into buffers of the registered ring, which is
        // never freed, and only into buffers currently published in it; those
        // are not accessed by this process until a completion hands them back
        // (see `on_recv`).
        unsafe { self.push(sqe) }
    }

    fn on_accept(&mut self, result: i32, flags: u32) -> io::Result<()> {
        if !cqueue::more(flags) {
            self.accept_armed = false;
        }
        if result >= 0 {
            // SAFETY: `result` is a file descriptor just created by the
            // kernel for this accept; nothing else owns it.
            let stream = unsafe { TcpStream::from_raw_fd(result) };
            // Replies are written in one send per batch, so there is nothing
            // for Nagle's algorithm to coalesce; it would only add latency.
            let _ = stream.set_nodelay(true);
            let slot = self.insert(Conn::new(stream));
            self.arm_recv(slot)?;
        } else {
            match -result {
                // The connection went away before it was accepted, or the
                // request was interrupted: nothing to do but accept again.
                libc::ECONNABORTED | libc::EINTR | libc::EAGAIN => {}
                libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM => {
                    let error = io::Error::from_raw_os_error(-result);
                    eprintln!("overkilldb: cannot accept a connection: {error}");
                    // Re-arming right away would fail the same way and spin.
                    // If this server holds connections, wait for one of them
                    // to close.
                    self.accept_paused = self.live_conns > 0;
                }
                errno => return Err(io::Error::from_raw_os_error(errno)),
            }
        }
        if !self.accept_armed && !self.accept_paused {
            self.arm_accept()?;
        }
        Ok(())
    }

    fn on_recv(&mut self, slot: u32, result: i32, flags: u32) -> io::Result<()> {
        let conn = self.conns[slot as usize].as_mut().expect("live connection");
        if !cqueue::more(flags) {
            conn.recv_armed = false;
        }
        if result > 0 {
            match cqueue::buffer_select(flags) {
                Some(bid) => {
                    // SAFETY: this completion selected buffer `bid` from the
                    // registered ring and is redeemed exactly once, here.
                    let data = unsafe { self.bufs.take(bid, result as usize) };
                    if !conn.closing && !conn.dead {
                        match conn.session.feed(
                            data,
                            &mut self.parser,
                            &mut self.engine,
                            &mut conn.out,
                        ) {
                            Feed::Continue => {}
                            Feed::Close => conn.closing = true,
                        }
                    }
                    self.bufs.recycle(bid);
                }
                // Data without a buffer cannot happen with buffer selection.
                None => conn.dead = true,
            }
        } else if result == 0 {
            // End of stream. Replies to requests already received are still
            // sent, since the peer may have closed only its sending side.
            conn.closing = true;
        } else {
            match -result {
                // ENOBUFS: every buffer was in use when data arrived. They
                // are all recycled by the time the receive is re-armed below
                // and submitted.
                libc::ENOBUFS | libc::EINTR | libc::EAGAIN => {}
                _ => conn.dead = true,
            }
        }
        if !conn.recv_armed && !conn.closing && !conn.dead {
            self.arm_recv(slot)?;
        }
        self.mark_dirty(slot);
        Ok(())
    }

    fn on_send(&mut self, slot: u32, result: i32) {
        let conn = self.conns[slot as usize].as_mut().expect("live connection");
        conn.send_in_flight = false;
        match result {
            1.. => conn.sent += result as usize,
            // Retried by `advance`.
            _ if matches!(-result, libc::EINTR | libc::EAGAIN) => {}
            _ => conn.dead = true,
        }
        self.mark_dirty(slot);
    }

    fn mark_dirty(&mut self, slot: u32) {
        let conn = self.conns[slot as usize].as_mut().expect("live connection");
        if !conn.dirty {
            conn.dirty = true;
            self.dirty.push(slot);
        }
    }

    /// Moves a connection forward after its state changed: starts the next
    /// send if there is output and none is in flight, and closes the
    /// connection once it is finished and idle.
    fn advance(&mut self, slot: u32) -> io::Result<()> {
        let conn = self.conns[slot as usize].as_mut().expect("live connection");
        conn.dirty = false;
        if conn.send_in_flight {
            // Its completion will bring us back here.
            return Ok(());
        }

        if conn.dead {
            conn.out.clear();
            conn.sending.clear();
            conn.sent = 0;
        } else {
            if conn.sent == conn.sending.len() {
                // Everything was sent: the queued replies become the next
                // buffer to send, and the old buffer is reused for output.
                conn.sending.clear();
                conn.sent = 0;
                if conn.sending.capacity() > MAX_IDLE_OUTPUT_CAPACITY {
                    conn.sending = Vec::new();
                }
                mem::swap(&mut conn.sending, &mut conn.out);
            }
            let rest = &conn.sending[conn.sent..];
            if !rest.is_empty() {
                let fd = types::Fd(conn.stream.as_raw_fd());
                let len = u32::try_from(rest.len()).unwrap_or(u32::MAX);
                let sqe = opcode::Send::new(fd, rest.as_ptr(), len)
                    .build()
                    .user_data(user_data(OP_SEND, slot));
                conn.send_in_flight = true;
                // SAFETY: the request points into `conn.sending`. While
                // `send_in_flight` is set, `sending` is neither modified nor
                // dropped: `advance` returns early above, `on_send` only
                // clears the flag once the completion has arrived, the slot
                // is released only when the flag is clear, and `Drop` leaks
                // the buffer of a send still in flight. Moving the `Conn`
                // (when `conns` grows) does not move the heap buffer.
                return unsafe { self.push(sqe) };
            }
        }

        // Nothing to send and nothing in flight.
        if conn.dead || conn.closing {
            if conn.recv_armed {
                // Make the multishot receive complete so that no request
                // refers to this slot when it is released.
                if !conn.shut_down {
                    conn.shut_down = true;
                    let _ = conn.stream.shutdown(Shutdown::Both);
                }
            } else {
                self.remove(slot);
                if self.accept_paused {
                    self.arm_accept()?;
                }
            }
        }
        Ok(())
    }

    fn insert(&mut self, conn: Conn) -> u32 {
        self.live_conns += 1;
        match self.free_slots.pop() {
            Some(slot) => {
                self.conns[slot as usize] = Some(conn);
                slot
            }
            None => {
                let slot = u32::try_from(self.conns.len()).expect("fewer than 2^32 connections");
                self.conns.push(Some(conn));
                slot
            }
        }
    }

    /// Releases a slot; dropping the connection closes its socket.
    fn remove(&mut self, slot: u32) {
        let conn = self.conns[slot as usize].take().expect("live connection");
        debug_assert!(!conn.send_in_flight && !conn.recv_armed);
        self.live_conns -= 1;
        self.free_slots.push(slot);
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // The kernel may still read a buffer whose send is in flight: tearing
        // down the ring cancels requests asynchronously. Leak those buffers
        // rather than free memory the kernel can still touch.
        for conn in self.conns.iter_mut().flatten() {
            if conn.send_in_flight {
                mem::forget(mem::take(&mut conn.sending));
            }
        }
    }
}

/// Creates the ring, with smaller queues if the kernel cannot allocate the
/// preferred size.
///
/// The kernel backs each queue with one contiguous allocation, which can fail
/// with `ENOMEM` when memory is fragmented even though plenty is free. Queue
/// sizes only affect batching (a full submission queue is submitted early, and
/// completions beyond the completion queue wait in the kernel), so a smaller
/// ring is always better than not starting.
fn build_ring() -> io::Result<IoUring> {
    let mut sq_entries = SQ_ENTRIES;
    loop {
        // `SINGLE_ISSUER` arrived in Linux 6.0, the same release as multishot
        // receive, so an older kernel fails here with a clear error instead of
        // misbehaving later.
        let result = IoUring::builder()
            .setup_single_issuer()
            .setup_coop_taskrun()
            .setup_cqsize(sq_entries * (CQ_ENTRIES / SQ_ENTRIES))
            .build(sq_entries);
        match result {
            Err(error)
                if error.raw_os_error() == Some(libc::ENOMEM) && sq_entries > MIN_SQ_ENTRIES =>
            {
                sq_entries /= 2;
            }
            result => return result,
        }
    }
}

/// Milliseconds since the Unix epoch.
fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

fn is_retryable(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::EINTR | libc::EBUSY))
}
