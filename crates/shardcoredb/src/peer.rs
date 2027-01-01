//! The connections of one thread to the same thread of the other nodes.
//!
//! A replicated server runs one group per shard, and a shard belongs to one
//! thread. Thread `i` of a node therefore only ever talks to thread `i` of
//! the other nodes, over connections of its own: it listens on the node's
//! peer port plus `i` ([`listen`]) and, of every pair of nodes, the one with
//! the lower id makes the connection. [`Peers`] is that transport for one
//! thread. It runs on the thread's io_uring, next to the client connections
//! and apart from them: it has its own table of connections, its own
//! operation codes, and shares only the ring and the provided buffer ring.
//!
//! What travels is decided elsewhere. The handshake, the frames and which
//! connection a frame leaves on are those of
//! [`Links`](shardcoredb_replication::shard::Links): this module tells the
//! `Links` when a connection is open or gone, hands it the bytes that
//! arrive, and sends the bytes it routes.
//!
//! # Driving it
//!
//! | When | Call |
//! |---|---|
//! | Once, before the first iteration | [`Peers::start`] |
//! | A completion that is not one of the thread's own | [`Peers::complete`] |
//! | The tick interval has passed | [`Peers::tick`] |
//! | After [`Links::route`](shardcoredb_replication::shard::Links::route) | [`Peers::send`] with the output's `sends` |
//! | Once per iteration | [`Peers::events`] |
//!
//! Requests are queued through [`Submit`] and leave with the thread's next
//! `io_uring_enter`. Nothing here blocks, sleeps or reads a clock: time is
//! counted in calls of [`Peers::tick`].
//!
//! # Completions
//!
//! `user_data` keeps the layout of the thread's other requests, the
//! operation in the high half:
//!
//! ```text
//!   63..32  operation: 6 accept, 7 receive, 8 send, 9 connect,
//!           10 the end of a receive
//!   31..16  generation of the connection
//!   15..0   slot of the connection in the table
//! ```
//!
//! The codes follow those of the event loop (0 to 5), so
//! [`Peers::complete`] can be given every completion the loop does not know:
//! it returns `false` for one that is not its own.
//!
//! # Connections
//!
//! A connection is named by a number, which is also its name in the
//! `Links`: the generation in the high half and the slot in the low half. A
//! slot is free again the moment its connection is closed, while requests
//! of that connection may still be in the kernel; their completions carry
//! the old generation and are not taken for the connection that has the
//! slot now. The closed connection, with its socket and the buffer of a
//! send in flight, is kept aside until the last of its requests has
//! completed.
//!
//! * **Dialling.** The node with the lower id dials. A connection that
//!   fails or ends is made again after a number of ticks that doubles with
//!   every failure, up to a limit, and starts over when a handshake is
//!   accepted. The node with the higher id dials as well, once it has had
//!   no connection with the other for [`Config::fallback_ticks`]: see
//!   *Nodes that come and go*.
//! * **Receiving.** One multishot receive per connection, from the buffer
//!   ring of the thread. The bytes of a completion are copied into the link
//!   and the buffer goes back to the ring before the handler returns. When
//!   the ring has run out of buffers the receive ends with `ENOBUFS` and is
//!   queued again. An owner that has more to work off than it wants to
//!   hold stops the receives of all connections for a while
//!   ([`Peers::hold`]): what the other nodes send then waits in the
//!   kernel, and their own outputs fill up, which is what slows them down.
//! * **Sending.** The bytes for a connection are appended to its output;
//!   one send is in flight at a time. A connection whose peer does not read
//!   stops taking frames at [`Config::max_unsent`] bytes: what is routed to
//!   it then is dropped and counted, and the protocol sends again what
//!   matters. Whole batches are dropped, never parts, so the stream stays a
//!   sequence of whole frames.
//! * **Closing.** An error on the socket, the end of the stream and a
//!   handshake that is not accepted close a connection, and so does one
//!   that stays without a handshake for too long. When a node's handshake
//!   is accepted on a new connection, older connections to that node are
//!   closed. Every close is reported ([`Event::Down`]) with its reason; for
//!   a node that is set up differently the reason names both values
//!   ([`Event::mismatch`]).
//!
//! # Nodes that come and go
//!
//! The nodes a thread connects to are those of its shard's group, and the
//! members of a group change. The owner says so: [`Peers::add_remote`] for
//! a node to connect to from now on, [`Peers::remove_remote`] for one that
//! is no longer dialled. A connection to a node that was removed is not
//! simply dropped: the links send that node the members, from which it
//! learns that it was removed, and name the connection
//! ([`Output::closes`](shardcoredb_replication::shard::Output::closes));
//! the owner hands it to [`Peers::close_when_sent`], which closes it once
//! those bytes have left.
//!
//! **A node that was removed while it could not be reached has to be
//! told too**, or it would wait for its cluster for ever. The members
//! stop dialling it the moment it is removed, and may have been started
//! again since, with nothing left that names it. So it is the node that
//! is left alone which asks: a node dials every node it knows of, also
//! those with a lower id, once it has had no connection with that node
//! for [`Config::fallback_ticks`]. A member that accepts the connection
//! of a node that was removed answers with the members and closes, as
//! above. Among nodes that are members this costs a connection attempt
//! now and then towards a node that is down, and nothing while they are
//! connected. Should both ends dial at the same moment, each keeps the
//! connection on which the other's handshake arrived last, which may be
//! two different ones; both are then closed, the node with the lower id
//! dials again after a tick, and the other waits out its
//! [`Config::fallback_ticks`] first.
//!
//! Whether a node that is refused by everyone should go on is not decided
//! here: [`Peers::ever_matched`] says whether any handshake was accepted on
//! this thread since it started.

use std::io;
use std::mem;
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener};
use std::os::fd::{AsRawFd, FromRawFd};
use std::time::Duration;

use io_uring::{cqueue, opcode, squeue, types};
use shardcoredb_replication::peer::{HELLO_LEN, Mismatch, holds_entries};
use shardcoredb_replication::shard::{LinkError, Links, Shard};
use socket2::{Domain, Protocol, SockAddr, Socket, TcpKeepalive, Type};

use crate::bufring::BufRing;
use crate::cluster::{Peer, Settings};

/// Operation code of the multishot accept on the peer listener.
pub const OP_PEER_ACCEPT: u64 = 6;
/// Operation code of the multishot receive of a peer connection.
pub const OP_PEER_RECV: u64 = 7;
/// Operation code of a send on a peer connection.
pub const OP_PEER_SEND: u64 = 8;
/// Operation code of the connect of a dialled peer connection.
pub const OP_PEER_CONNECT: u64 = 9;
/// Operation code of the request that ends the multishot receive of a peer
/// connection; see [`Peers::hold`].
pub const OP_PEER_CANCEL: u64 = 10;

/// The table has at most this many slots: a slot is 16 bits of `user_data`.
const MAX_SLOTS: usize = 1 << 16;
/// Pending connections the kernel keeps for the peer listener.
const LISTEN_BACKLOG: i32 = 128;
/// An idle connection does not keep output buffers larger than this.
const MAX_IDLE_CAPACITY: usize = 1024 * 1024;

/// Queues requests on the io_uring of the thread.
pub trait Submit {
    /// Queues a request; it is submitted by the next `io_uring_enter`.
    ///
    /// # Safety
    ///
    /// Any memory the request refers to must stay valid, and must not be
    /// accessed in a way that conflicts with the kernel's use of it, until
    /// the request's final completion has been reaped.
    unsafe fn push(&mut self, sqe: squeue::Entry) -> io::Result<()>;
}

/// `true` if a completion with this `user_data` belongs to a peer
/// connection or the peer listener.
pub fn owns(user_data: u64) -> bool {
    (OP_PEER_ACCEPT..=OP_PEER_CANCEL).contains(&(user_data >> 32))
}

/// The number of the connection with this generation in this slot.
fn number(generation: u16, slot: u16) -> u64 {
    (u64::from(generation) << 32) | u64::from(slot)
}

/// The slot a connection number names.
fn slot_of(number: u64) -> usize {
    (number & 0xffff) as usize
}

fn user_data(op: u64, number: u64) -> u64 {
    (op << 32) | ((number >> 32) << 16) | (number & 0xffff)
}

/// The connection number in the `user_data` of a completion.
fn number_in(user_data: u64) -> u64 {
    ((user_data & 0xffff_0000) << 16) | (user_data & 0xffff)
}

/// Another node, as this thread reaches it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Remote {
    /// The node's id.
    pub node: u64,
    /// Where the same thread of that node listens.
    pub addr: SocketAddr,
}

/// The other nodes of `settings` as thread `thread` reaches them: every
/// peer but this node, at its peer port plus `thread`.
///
/// Host names are resolved here with the resolver of the operating system,
/// which may block: not for a thread that serves a shard, which asks
/// [`Names`](crate::cluster::names::Names) and uses [`remote`].
pub fn remotes(settings: &Settings, thread: usize) -> io::Result<Vec<Remote>> {
    let mut remotes = Vec::new();
    for peer in &settings.peers {
        if peer.id == settings.node_id {
            continue;
        }
        let ip = crate::cluster::names::resolve(&peer.host).map_err(|error| {
            let message = format!("the host of node {}: {error}", peer.id);
            io::Error::new(error.kind(), message)
        })?;
        remotes.push(remote(peer, ip, thread)?);
    }
    Ok(remotes)
}

/// The node `peer`, whose host has the address `ip`, as thread `thread`
/// reaches it: at its peer port plus `thread`.
pub fn remote(peer: &Peer, ip: IpAddr, thread: usize) -> io::Result<Remote> {
    let port = thread_port(peer.port, thread)?;
    Ok(Remote {
        node: peer.id,
        addr: SocketAddr::new(ip, port),
    })
}

/// The peer port of a thread of a node whose peer ports begin at `base`.
fn thread_port(base: u16, thread: usize) -> io::Result<u16> {
    u16::try_from(thread)
        .ok()
        .and_then(|thread| base.checked_add(thread))
        .ok_or_else(|| {
            let message = format!("thread {thread} has no peer port: the ports begin at {base}");
            io::Error::new(io::ErrorKind::InvalidInput, message)
        })
}

/// Why a thread cannot listen for the other nodes.
#[derive(Debug)]
pub struct ListenError {
    /// The thread.
    pub thread: usize,
    /// The address it was to listen on; the port is 0 if the thread has
    /// none.
    pub addr: SocketAddr,
    /// What went wrong.
    pub error: io::Error,
}

impl std::fmt::Display for ListenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "thread {} cannot listen for the other nodes on {}: {}",
            self.thread, self.addr, self.error
        )
    }
}

impl std::error::Error for ListenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

/// The listener of thread `thread` of a node whose peer ports begin at
/// `base`: on `base + thread`, and on that port alone. Unlike the client
/// port, a peer port belongs to one thread, so a port that is taken is an
/// error ([`ListenError`]), whoever holds it.
pub fn listen(ip: IpAddr, base: u16, thread: usize) -> Result<TcpListener, ListenError> {
    let fail = |port, error| ListenError {
        thread,
        addr: SocketAddr::new(ip, port),
        error,
    };
    let port = thread_port(base, thread).map_err(|error| fail(0, error))?;
    let addr = SocketAddr::new(ip, port);
    let open = || {
        let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
        // A restarted server can bind while connections of its previous
        // run linger.
        socket.set_reuse_address(true)?;
        socket.bind(&addr.into())?;
        socket.listen(LISTEN_BACKLOG)?;
        Ok(socket.into())
    };
    open().map_err(|error| fail(port, error))
}

/// How the peer connections of a thread behave.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// The id of this node.
    pub node: u64,
    /// The other nodes.
    pub remotes: Vec<Remote>,
    /// The buffer group of the provided buffer ring that receives use: the
    /// ring that is passed to [`Peers::complete`].
    pub recv_group: u16,
    /// A connection with this many bytes or more of output that the kernel
    /// has not taken gets no more: what is routed to it is dropped. The
    /// output of a connection is never longer than this, or than a single
    /// batch handed to [`Peers::send`] if that is longer.
    pub max_unsent: usize,
    /// Connections that are accepted while this many are open are closed
    /// at once.
    pub max_connections: usize,
    /// A node with a lower id, which makes the connection to this one, is
    /// dialled from here after this many ticks without a connection to
    /// it, and again after as many; 0 for never. See *Nodes that come and
    /// go* in the [module](self) documentation.
    pub fallback_ticks: u32,
    /// A connection that failed is dialled again after this many ticks,
    pub redial_ticks: u32,
    /// and after twice as many with every failure in a row, up to this.
    pub max_redial_ticks: u32,
    /// A dialled connection that is not made after this many ticks is
    /// given up.
    pub connect_ticks: u32,
    /// A connection on which no handshake has arrived after this many
    /// ticks is closed.
    pub handshake_ticks: u32,
    /// A connection whose other end does not answer for this long is taken
    /// for dead: the time TCP waits for sent bytes to be acknowledged, and
    /// probes a silent connection in. `None` leaves it to the defaults of
    /// the operating system, which are many minutes.
    pub dead_after: Option<Duration>,
}

impl Config {
    /// The settings of node `node` with these other nodes: at most 8 MiB
    /// of output per connection, a redial after 1 tick and at most every
    /// 16, 20 ticks for a connection to be made and 20 for its handshake,
    /// a node with a lower id dialled after 50 ticks without a connection
    /// to it, and a silent connection given up after 10 seconds.
    pub fn new(node: u64, remotes: Vec<Remote>, recv_group: u16) -> Self {
        let max_connections = 4 * remotes.len() + 8;
        Self {
            node,
            remotes,
            recv_group,
            max_unsent: 8 << 20,
            max_connections,
            fallback_ticks: 50,
            redial_ticks: 1,
            max_redial_ticks: 16,
            connect_ticks: 20,
            handshake_ticks: 20,
            dead_after: Some(Duration::from_secs(10)),
        }
    }
}

/// Why a connection was closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Why {
    /// The other node closed it.
    Ended,
    /// A request on its socket failed with this error number, or the
    /// connection could not be made.
    Io(i32),
    /// What arrived was not a handshake or a frame, or the handshake was
    /// not accepted.
    Link(LinkError),
    /// The node's handshake was accepted on a newer connection.
    Replaced,
    /// It was not made, or no handshake arrived on it, in time.
    Silent,
    /// The node at its other end is no longer one to connect to: it was
    /// removed from the group, and has been sent the members.
    Removed,
}

/// Something that happened to a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    /// The handshake of `node` was accepted on a connection.
    Up {
        /// The connection.
        connection: u64,
        /// The node at its other end.
        node: u64,
    },
    /// A connection was closed.
    Down {
        /// The connection.
        connection: u64,
        /// The node at its other end: the one that was dialled, or the one
        /// whose handshake was accepted.
        node: Option<u64>,
        /// A handshake had been accepted on it.
        matched: bool,
        /// Why it was closed.
        why: Why,
    },
    /// Frames for a connection were dropped: its output is full.
    Dropped {
        /// The connection.
        connection: u64,
        /// The node at its other end.
        node: Option<u64>,
        /// The number of frames.
        frames: u64,
        /// One of them held entries of the log.
        entries: bool,
    },
}

impl Event {
    /// The difference in setup that closed a connection, with the value of
    /// this node and that of the other, if that is what the event is.
    pub fn mismatch(&self) -> Option<Mismatch> {
        match self {
            Self::Down {
                why: Why::Link(LinkError::Mismatch(mismatch)),
                ..
            } => Some(*mismatch),
            _ => None,
        }
    }
}

/// What the transport of a thread counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Connections accepted.
    pub accepted: u64,
    /// Connections closed right after they were accepted because
    /// [`Config::max_connections`] were open.
    pub turned_away: u64,
    /// Connections dialled.
    pub dialled: u64,
    /// Handshakes accepted.
    pub matched: u64,
    /// Connections closed because the other node is set up differently.
    pub mismatched: u64,
    /// Connections closed, for any reason.
    pub closed: u64,
    /// Frames dropped because the output of their connection was full.
    pub frames_dropped: u64,
    /// The bytes of those frames.
    pub bytes_dropped: u64,
    /// Batches for a connection that was closed meanwhile.
    pub stale_sends: u64,
    /// Completions of requests of a connection that was closed before they
    /// arrived.
    pub late_completions: u64,
    /// Receives queued again after the buffer ring had run out.
    pub out_of_buffers: u64,
    /// Bytes the kernel took for sending.
    pub bytes_sent: u64,
    /// Bytes received.
    pub bytes_received: u64,
}

struct Conn {
    number: u64,
    socket: Socket,
    /// The node this connection was dialled to; `None` if it was accepted.
    dialled: Option<u64>,
    /// The node whose handshake was accepted.
    node: Option<u64>,
    /// The address of a connect in flight, which the kernel reads.
    addr: Option<Box<SockAddr>>,
    connecting: bool,
    recv_armed: bool,
    send_in_flight: bool,
    /// Bytes to send that are not part of the buffer in flight.
    out: Vec<u8>,
    /// The buffer of the send in flight, or of the last one; `sent` bytes
    /// of it are with the kernel.
    sending: Vec<u8>,
    sent: usize,
    /// Bytes received, counted up to the length of a handshake.
    received: usize,
    /// Ticks since the connection was begun, or made; not counted once the
    /// handshake is accepted.
    ticks: u32,
    /// The connection is closed when its output has left, and after this
    /// many more ticks if it has not; see [`Peers::close_when_sent`].
    closing: Option<u32>,
}

impl Conn {
    fn new(number: u64, socket: Socket, dialled: Option<u64>) -> Self {
        Self {
            number,
            socket,
            dialled,
            node: None,
            addr: None,
            connecting: false,
            recv_armed: false,
            send_in_flight: false,
            out: Vec::new(),
            sending: Vec::new(),
            sent: 0,
            received: 0,
            ticks: 0,
            closing: None,
        }
    }

    fn unsent(&self) -> usize {
        self.out.len() + self.sending.len() - self.sent
    }

    /// A request of this connection is in the kernel.
    fn busy(&self) -> bool {
        self.connecting || self.recv_armed || self.send_in_flight
    }

    /// Gives up the memory a request in the kernel may still read, without
    /// freeing it.
    fn leak_in_flight(&mut self) {
        if self.send_in_flight {
            mem::forget(mem::take(&mut self.sending));
        }
        if self.connecting {
            mem::forget(self.addr.take());
        }
    }
}

#[derive(Default)]
struct Slot {
    /// The generation of the connection in the slot, or of the last one.
    generation: u16,
    conn: Option<Conn>,
}

/// A node this thread knows of.
struct Dial {
    remote: Remote,
    /// This node makes the connection.
    dials: bool,
    /// The connection that was dialled and is not closed.
    connection: Option<u64>,
    /// Ticks until the next attempt.
    wait: u32,
    /// What `wait` is set to when the next attempt fails.
    backoff: u32,
    /// Ticks without a connection to the node, for one that this node
    /// does not dial at once.
    quiet: u32,
}

/// The peer connections of one thread; see the [module](self).
pub struct Peers {
    config: Config,
    listener: TcpListener,
    accept_armed: bool,
    slots: Vec<Slot>,
    free: Vec<u16>,
    live: usize,
    /// Closed connections with requests in the kernel.
    draining: Vec<Conn>,
    dials: Vec<Dial>,
    events: Vec<Event>,
    stats: Stats,
    /// Nothing is received; see [`hold`](Self::hold).
    held: bool,
}

fn find(slots: &mut [Slot], number: u64) -> Option<&mut Conn> {
    slots
        .get_mut(slot_of(number))?
        .conn
        .as_mut()
        .filter(|conn| conn.number == number)
}

impl Peers {
    /// The transport of a thread that accepts the other nodes on
    /// `listener` (see [`listen`]). Nothing is queued before
    /// [`start`](Self::start).
    pub fn new(config: Config, listener: TcpListener) -> Self {
        assert!(config.max_unsent > 0, "a connection needs room for output");
        assert!(config.redial_ticks > 0 && config.max_redial_ticks >= config.redial_ticks);
        let dials = config
            .remotes
            .iter()
            .map(|remote| {
                assert_ne!(remote.node, config.node, "a node is not its own peer");
                Dial {
                    remote: *remote,
                    dials: config.node < remote.node,
                    connection: None,
                    wait: 0,
                    backoff: config.redial_ticks,
                    quiet: 0,
                }
            })
            .collect();
        Self {
            config,
            listener,
            accept_armed: false,
            slots: Vec::new(),
            free: Vec::new(),
            live: 0,
            draining: Vec::new(),
            dials,
            events: Vec::new(),
            stats: Stats::default(),
            held: false,
        }
    }

    /// Begins to accept connections and dials the nodes this node dials.
    pub fn start(&mut self, queue: &mut impl Submit) -> io::Result<()> {
        self.arm_accept(queue)?;
        for at in 0..self.dials.len() {
            if self.dials[at].dials {
                self.dial(queue, at)?;
            }
        }
        Ok(())
    }

    /// Connects to `remote` from now on: a node that became a member of
    /// the group, or one that may have. Dialled at the next tick if this
    /// node makes the connection. A node that is known already keeps its
    /// connection, and is dialled at the address given here from now on:
    /// at another address than before without the wait that the failures
    /// at the old one had grown to.
    pub fn add_remote(&mut self, remote: Remote) {
        assert_ne!(remote.node, self.config.node, "a node is not its own peer");
        let known = self
            .dials
            .iter_mut()
            .find(|dial| dial.remote.node == remote.node);
        if let Some(dial) = known {
            if dial.remote != remote {
                dial.backoff = self.config.redial_ticks;
                dial.wait = dial.wait.min(dial.backoff);
            }
            dial.remote = remote;
            // What `remotes` says is where the node is dialled.
            for known in &mut self.config.remotes {
                if known.node == remote.node {
                    *known = remote;
                }
            }
            return;
        }
        self.config.remotes.push(remote);
        self.config.max_connections += 4;
        self.dials.push(Dial {
            remote,
            dials: self.config.node < remote.node,
            connection: None,
            wait: 0,
            backoff: self.config.redial_ticks,
            quiet: 0,
        });
    }

    /// No longer dials `node`: it was removed from the group. A connection
    /// that was being made to it is given up. One on which its handshake
    /// was accepted stays until the owner closes it
    /// ([`close_when_sent`](Self::close_when_sent)), so that the node is
    /// told first.
    pub fn remove_remote(&mut self, links: &mut Links, node: u64) {
        let Some(at) = self.dials.iter().position(|dial| dial.remote.node == node) else {
            return;
        };
        let unmatched = self.dials[at].connection.filter(|connection| {
            find(&mut self.slots, *connection).is_some_and(|conn| conn.node.is_none())
        });
        if let Some(connection) = unmatched {
            self.close(links, connection, Why::Removed);
        }
        self.dials.remove(at);
        self.config.remotes.retain(|remote| remote.node != node);
        self.config.max_connections = self.config.max_connections.saturating_sub(4);
    }

    /// The nodes this transport connects to.
    pub fn remotes(&self) -> &[Remote] {
        &self.config.remotes
    }

    /// Closes `connection` once the bytes handed to [`send`](Self::send)
    /// for it have left, or at once if none are waiting; and after
    /// [`Config::handshake_ticks`] at the latest, if the other end does
    /// not take them. For a connection to a node that was removed from
    /// the group, behind the members it is sent.
    pub fn close_when_sent(&mut self, links: &mut Links, connection: u64) {
        let ticks = self.config.handshake_ticks;
        let Some(conn) = find(&mut self.slots, connection) else {
            return;
        };
        if conn.unsent() > 0 || conn.send_in_flight {
            conn.closing = Some(ticks);
            return;
        }
        self.close(links, connection, Why::Removed);
    }

    /// Handles a completion of the thread's ring if it is one of this
    /// transport's; returns `false`, and does nothing, if it is not.
    ///
    /// Bytes that arrived are handed to `links`, and through it the frames
    /// that are complete to `shard`.
    ///
    /// # Safety
    ///
    /// The completion was reaped from the ring that `queue` queues on, and
    /// is handed in once. `bufs` is the buffer ring registered with that
    /// ring as group [`Config::recv_group`].
    pub unsafe fn complete<T>(
        &mut self,
        queue: &mut impl Submit,
        bufs: &mut BufRing,
        links: &mut Links,
        shard: &mut Shard<T>,
        (user_data, result, flags): (u64, i32, u32),
    ) -> io::Result<bool> {
        let connection = number_in(user_data);
        match user_data >> 32 {
            OP_PEER_ACCEPT => self.on_accept(queue, links, result, flags)?,
            OP_PEER_RECV => {
                // SAFETY: the caller's contract is that of `on_recv`.
                unsafe { self.on_recv(queue, bufs, links, shard, connection, result, flags)? }
            }
            OP_PEER_SEND => self.on_send(queue, links, connection, result)?,
            OP_PEER_CONNECT => self.on_connect(queue, links, connection, result)?,
            // The receive it was for says how it ended, with a completion
            // of its own.
            OP_PEER_CANCEL => {}
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// The tick interval has passed: connections that are due are dialled
    /// again, and those that took too long are given up.
    pub fn tick(&mut self, queue: &mut impl Submit, links: &mut Links) -> io::Result<()> {
        if !self.accept_armed {
            self.arm_accept(queue)?;
        }
        let mut overdue = Vec::new();
        let mut unsent = Vec::new();
        for conn in self.slots.iter_mut().filter_map(|slot| slot.conn.as_mut()) {
            if let Some(left) = &mut conn.closing {
                *left = left.saturating_sub(1);
                if *left == 0 {
                    unsent.push(conn.number);
                }
            }
            if conn.node.is_some() {
                continue;
            }
            conn.ticks += 1;
            let limit = if conn.connecting {
                self.config.connect_ticks
            } else {
                self.config.handshake_ticks
            };
            if conn.ticks > limit {
                overdue.push(conn.number);
            }
        }
        for connection in overdue {
            self.close(links, connection, Why::Silent);
        }
        for connection in unsent {
            self.close(links, connection, Why::Removed);
        }
        for at in 0..self.dials.len() {
            let connected = self.connected(self.dials[at].remote.node);
            let dial = &mut self.dials[at];
            if connected {
                dial.quiet = 0;
            }
            // A connection is being made, or there is one: also one that
            // the other node made, where that is not its part.
            if dial.connection.is_some() || connected {
                continue;
            }
            if dial.dials {
                dial.wait = dial.wait.saturating_sub(1);
                if dial.wait == 0 {
                    self.dial(queue, at)?;
                }
                continue;
            }
            // The other node makes the connection, and has not for long:
            // it may no longer know of this one.
            dial.quiet += 1;
            if self.config.fallback_ticks != 0 && dial.quiet >= self.config.fallback_ticks {
                dial.quiet = 0;
                self.dial(queue, at)?;
            }
        }
        Ok(())
    }

    /// Takes the bytes to send, by connection, as
    /// [`Links::route`](shardcoredb_replication::shard::Links::route) left
    /// them in the output's `sends`, and begins to send them.
    ///
    /// A batch for a connection that is closed is dropped. So is a batch
    /// that would take the output of its connection past
    /// [`Config::max_unsent`], unless that output is empty.
    pub fn send(
        &mut self,
        queue: &mut impl Submit,
        sends: &mut Vec<(u64, Vec<u8>)>,
    ) -> io::Result<()> {
        for (connection, bytes) in sends.drain(..) {
            let Some(conn) = find(&mut self.slots, connection) else {
                self.stats.stale_sends += 1;
                continue;
            };
            let unsent = conn.unsent();
            if unsent > 0 && unsent + bytes.len() > self.config.max_unsent {
                let frames = frames_in(&bytes);
                self.stats.frames_dropped += frames;
                self.stats.bytes_dropped += bytes.len() as u64;
                self.events.push(Event::Dropped {
                    connection,
                    node: conn.node.or(conn.dialled),
                    frames,
                    entries: holds_entries(&bytes),
                });
                continue;
            }
            if conn.out.is_empty() && conn.out.capacity() < bytes.len() {
                conn.out = bytes;
            } else {
                conn.out.extend_from_slice(&bytes);
            }
            self.flush(queue, connection)?;
        }
        Ok(())
    }

    /// With `held`, stops receiving on every connection, and without it
    /// receives again. While receives are held, what the other nodes send
    /// stays in the kernel, up to what its buffers take, and nothing of it
    /// reaches the links or the shard; connections are still accepted,
    /// dialled and sent on. For an owner that has more of what arrived to
    /// work off than it wants to keep in memory, and for no longer than
    /// that takes: a node that is not heard for long counts as gone.
    ///
    /// A receive that is in the kernel is ended by a request of its own,
    /// so bytes that had arrived before that request was submitted are
    /// still handed in.
    pub fn hold(&mut self, queue: &mut impl Submit, held: bool) -> io::Result<()> {
        if self.held == held {
            return Ok(());
        }
        self.held = held;
        let numbers: Vec<u64> = self
            .conns()
            .filter(|conn| !conn.connecting && conn.recv_armed == held)
            .map(|conn| conn.number)
            .collect();
        for connection in numbers {
            if !held {
                self.arm_recv(queue, connection)?;
                continue;
            }
            let sqe = opcode::AsyncCancel::new(user_data(OP_PEER_RECV, connection))
                .build()
                .user_data(user_data(OP_PEER_CANCEL, connection));
            // SAFETY: the request carries no pointers.
            unsafe { queue.push(sqe)? };
        }
        Ok(())
    }

    /// `true` while receives are held; see [`hold`](Self::hold).
    pub fn held(&self) -> bool {
        self.held
    }

    /// What happened to connections since the last call, in order.
    pub fn events(&mut self) -> impl Iterator<Item = Event> + '_ {
        self.events.drain(..)
    }

    /// `true` if the handshake of any node was accepted on this thread
    /// since it started.
    pub fn ever_matched(&self) -> bool {
        self.stats.matched > 0
    }

    /// `true` if a connection to `node` is open and its handshake was
    /// accepted.
    pub fn connected(&self, node: u64) -> bool {
        self.conns().any(|conn| conn.node == Some(node))
    }

    /// Bytes for `node` that the kernel has not taken.
    pub fn unsent(&self, node: u64) -> usize {
        self.conns()
            .filter(|conn| conn.node == Some(node))
            .map(Conn::unsent)
            .sum()
    }

    /// Number of connections that are open or being made.
    pub fn connections(&self) -> usize {
        self.live
    }

    /// Number of closed connections that still have a request in the
    /// kernel.
    pub fn draining(&self) -> usize {
        self.draining.len()
    }

    /// What was counted so far.
    pub fn stats(&self) -> Stats {
        self.stats
    }

    /// The address of the listener.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    fn conns(&self) -> impl Iterator<Item = &Conn> {
        self.slots.iter().filter_map(|slot| slot.conn.as_ref())
    }

    fn arm_accept(&mut self, queue: &mut impl Submit) -> io::Result<()> {
        let fd = types::Fd(self.listener.as_raw_fd());
        let sqe = opcode::AcceptMulti::new(fd)
            .build()
            .user_data(OP_PEER_ACCEPT << 32);
        self.accept_armed = true;
        // SAFETY: the request carries no pointers (the address of the
        // other end is not asked for).
        unsafe { queue.push(sqe) }
    }

    fn on_accept(
        &mut self,
        queue: &mut impl Submit,
        links: &mut Links,
        result: i32,
        flags: u32,
    ) -> io::Result<()> {
        if !cqueue::more(flags) {
            self.accept_armed = false;
        }
        if result >= 0 {
            // SAFETY: `result` is a file descriptor the kernel has just
            // created for this accept; nothing else owns it.
            let socket = unsafe { Socket::from_raw_fd(result) };
            self.stats.accepted += 1;
            let room = self.live < self.config.max_connections;
            match room.then(|| self.insert(socket, None)).flatten() {
                Some(connection) => {
                    links.open(connection, None);
                    self.arm_recv(queue, connection)?;
                }
                // Dropping the socket closes it.
                None => self.stats.turned_away += 1,
            }
            if !self.accept_armed {
                self.arm_accept(queue)?;
            }
        }
        // After an error (no descriptors, no memory) accepting again right
        // away would fail the same way: the next tick does it.
        Ok(())
    }

    /// Makes a connection to the node at `at` of `dials`.
    fn dial(&mut self, queue: &mut impl Submit, at: usize) -> io::Result<()> {
        let remote = self.dials[at].remote;
        self.stats.dialled += 1;
        let socket = Socket::new(
            Domain::for_address(remote.addr),
            Type::STREAM,
            Some(Protocol::TCP),
        );
        let connection = socket
            .ok()
            .and_then(|socket| self.insert(socket, Some(remote.node)));
        let Some(connection) = connection else {
            // No descriptor, or no slot: as if the connection had failed.
            self.dial_failed(at);
            return Ok(());
        };
        self.dials[at].connection = Some(connection);
        let conn = find(&mut self.slots, connection).expect("just inserted");
        let addr = Box::new(SockAddr::from(remote.addr));
        let fd = types::Fd(conn.socket.as_raw_fd());
        let sqe = opcode::Connect::new(fd, addr.as_ptr().cast(), addr.len())
            .build()
            .user_data(user_data(OP_PEER_CONNECT, connection));
        conn.addr = Some(addr);
        conn.connecting = true;
        // SAFETY: the request points to the address, which is on the heap
        // and owned by the connection. While `connecting` is set it is not
        // dropped: `on_connect` frees it when the completion has arrived, a
        // closed connection is kept in `draining` until then, and `Drop`
        // leaks the address of a connect still in flight.
        unsafe { queue.push(sqe) }
    }

    /// Sets the wait before the node at `at` of `dials` is dialled again.
    fn dial_failed(&mut self, at: usize) {
        let dial = &mut self.dials[at];
        dial.connection = None;
        dial.wait = dial.backoff;
        dial.backoff = (dial.backoff.saturating_mul(2)).min(self.config.max_redial_ticks);
    }

    fn on_connect(
        &mut self,
        queue: &mut impl Submit,
        links: &mut Links,
        connection: u64,
        result: i32,
    ) -> io::Result<()> {
        let Some(conn) = find(&mut self.slots, connection) else {
            self.late(connection, OP_PEER_CONNECT, false);
            return Ok(());
        };
        conn.connecting = false;
        conn.addr = None;
        if result < 0 {
            self.close(links, connection, Why::Io(-result));
            return Ok(());
        }
        conn.ticks = 0;
        let node = conn.dialled.expect("a dialled connection");
        links.open(connection, Some(node));
        self.arm_recv(queue, connection)
    }

    /// Begins to receive on a connection, unless receives are held: then
    /// [`hold`](Self::hold) does it when they no longer are.
    fn arm_recv(&mut self, queue: &mut impl Submit, connection: u64) -> io::Result<()> {
        if self.held {
            return Ok(());
        }
        let conn = find(&mut self.slots, connection).expect("an open connection");
        let fd = types::Fd(conn.socket.as_raw_fd());
        let sqe = opcode::RecvMulti::new(fd, self.config.recv_group)
            .build()
            .user_data(user_data(OP_PEER_RECV, connection));
        conn.recv_armed = true;
        // SAFETY: the request carries no pointers of its own. The kernel
        // writes what it receives into buffers of the registered ring, and
        // only into buffers that are published in it; the caller of
        // `complete` keeps that ring alive, and a buffer is read here only
        // after a completion has handed it over (see `on_recv`).
        unsafe { queue.push(sqe) }
    }

    /// # Safety
    ///
    /// As [`complete`](Self::complete): the completion comes from the ring
    /// in which `bufs` is registered as the group of the receives.
    #[allow(clippy::too_many_arguments)]
    unsafe fn on_recv<T>(
        &mut self,
        queue: &mut impl Submit,
        bufs: &mut BufRing,
        links: &mut Links,
        shard: &mut Shard<T>,
        connection: u64,
        result: i32,
        flags: u32,
    ) -> io::Result<()> {
        let more = cqueue::more(flags);
        let len = result.max(0) as usize;
        // A completion that names a buffer has taken it out of the ring,
        // whatever its result and whoever it was for.
        let buffer = cqueue::buffer_select(flags);
        let Some(conn) = find(&mut self.slots, connection) else {
            if let Some(bid) = buffer {
                // SAFETY: this completion selected buffer `bid` from the
                // ring and is redeemed once, here.
                unsafe { bufs.take(bid, len) };
                bufs.recycle(bid);
            }
            self.late(connection, OP_PEER_RECV, more);
            return Ok(());
        };
        if !more {
            conn.recv_armed = false;
        }
        let mut failed = None;
        if let Some(bid) = buffer {
            // SAFETY: this completion selected buffer `bid` from the ring
            // and is redeemed once, here.
            let data = unsafe { bufs.take(bid, len) };
            if !data.is_empty() {
                self.stats.bytes_received += len as u64;
                conn.received = (conn.received + len).min(HELLO_LEN);
                // Copies the bytes into the link: nothing refers to the
                // buffer when this returns.
                if let Err(error) = links.received(connection, data, shard) {
                    failed = Some(Why::Link(error));
                }
            }
            bufs.recycle(bid);
        }
        let why = match result {
            _ if failed.is_some() => failed,
            1.. if buffer.is_some() => None,
            // Bytes without a buffer cannot happen with buffer selection.
            1.. => Some(Why::Io(libc::EINVAL)),
            0 => Some(Why::Ended),
            _ => match -result {
                // Every buffer was in use when bytes arrived. They have all
                // been recycled by the time the receive that is queued
                // below is submitted.
                libc::ENOBUFS => {
                    self.stats.out_of_buffers += 1;
                    None
                }
                // Ended by `hold`. If receives are no longer held by the
                // time this arrives, the receive is queued again below.
                libc::EINTR | libc::EAGAIN | libc::ECANCELED => None,
                errno => Some(Why::Io(errno)),
            },
        };
        if let Some(why) = why {
            self.close(links, connection, why);
            return Ok(());
        }
        let armed = conn.recv_armed;
        // The link takes the handshake out of the first bytes; once they
        // are all there and it has not failed, the handshake is accepted.
        if conn.node.is_none()
            && conn.received == HELLO_LEN
            && let Some(node) = links.peer(connection)
        {
            conn.node = Some(node);
            self.matched(links, connection, node);
        }
        if !armed {
            self.arm_recv(queue, connection)?;
        }
        Ok(())
    }

    /// The handshake of `node` was accepted on `connection`.
    fn matched(&mut self, links: &mut Links, connection: u64, node: u64) {
        self.stats.matched += 1;
        self.events.push(Event::Up { connection, node });
        if let Some(dial) = self.dials.iter_mut().find(|dial| dial.remote.node == node) {
            dial.backoff = self.config.redial_ticks;
        }
        // The node has made a new connection because the old one is of no
        // use to it, even if nothing here says so yet.
        let older: Vec<u64> = self
            .conns()
            .filter(|conn| conn.node == Some(node) && conn.number != connection)
            .map(|conn| conn.number)
            .collect();
        for older in older {
            self.close(links, older, Why::Replaced);
        }
    }

    /// Sends the next bytes of a connection if none are being sent.
    fn flush(&mut self, queue: &mut impl Submit, connection: u64) -> io::Result<()> {
        let Some(conn) = find(&mut self.slots, connection) else {
            return Ok(());
        };
        if conn.send_in_flight {
            return Ok(());
        }
        if conn.sent == conn.sending.len() {
            // Everything was sent: the output becomes the next buffer to
            // send, and the old buffer takes the output from here on.
            conn.sending.clear();
            conn.sent = 0;
            if conn.sending.capacity() > MAX_IDLE_CAPACITY {
                conn.sending = Vec::new();
            }
            mem::swap(&mut conn.sending, &mut conn.out);
        }
        let rest = &conn.sending[conn.sent..];
        if rest.is_empty() {
            return Ok(());
        }
        let fd = types::Fd(conn.socket.as_raw_fd());
        let len = u32::try_from(rest.len()).unwrap_or(u32::MAX);
        let sqe = opcode::Send::new(fd, rest.as_ptr(), len)
            .build()
            .user_data(user_data(OP_PEER_SEND, connection));
        conn.send_in_flight = true;
        // SAFETY: the request points into `conn.sending`. While
        // `send_in_flight` is set, `sending` is neither modified nor
        // dropped: this function returns early above, `send` appends to
        // `out` only, `on_send` clears the flag once the completion has
        // arrived, a closed connection is kept in `draining` until then,
        // and `Drop` leaks the buffer of a send still in flight. Moving the
        // `Conn` does not move the heap buffer.
        unsafe { queue.push(sqe) }
    }

    fn on_send(
        &mut self,
        queue: &mut impl Submit,
        links: &mut Links,
        connection: u64,
        result: i32,
    ) -> io::Result<()> {
        let Some(conn) = find(&mut self.slots, connection) else {
            self.late(connection, OP_PEER_SEND, false);
            return Ok(());
        };
        conn.send_in_flight = false;
        match result {
            1.. => {
                conn.sent += result as usize;
                self.stats.bytes_sent += result as u64;
            }
            // Sent again below.
            _ if matches!(-result, libc::EINTR | libc::EAGAIN) => {}
            _ => {
                let errno = if result == 0 { libc::EPIPE } else { -result };
                self.close(links, connection, Why::Io(errno));
                return Ok(());
            }
        }
        self.flush(queue, connection)?;
        // See `close_when_sent`.
        let sent = find(&mut self.slots, connection)
            .is_some_and(|conn| conn.closing.is_some() && !conn.send_in_flight);
        if sent {
            self.close(links, connection, Why::Removed);
        }
        Ok(())
    }

    /// Puts a connection into a free slot; `None` if the table is full.
    fn insert(&mut self, socket: Socket, dialled: Option<u64>) -> Option<u64> {
        let slot = match self.free.pop() {
            Some(slot) => slot,
            None if self.slots.len() < MAX_SLOTS => {
                self.slots.push(Slot::default());
                (self.slots.len() - 1) as u16
            }
            None => return None,
        };
        // The other end may be on the same machine or far away; either way
        // a frame is sent as one piece and there is nothing to wait for.
        let _ = socket.set_tcp_nodelay(true);
        if let Some(dead_after) = self.config.dead_after {
            let probe = (dead_after / 4).max(Duration::from_secs(1));
            let keepalive = TcpKeepalive::new()
                .with_time(dead_after / 2)
                .with_interval(probe);
            let _ = socket.set_tcp_keepalive(&keepalive);
            let _ = socket.set_tcp_user_timeout(Some(dead_after));
        }
        let entry = &mut self.slots[usize::from(slot)];
        // A closed connection that had this slot and still has requests in
        // the kernel keeps its number to itself.
        let number = loop {
            entry.generation = entry.generation.wrapping_add(1);
            let number = number(entry.generation, slot);
            if !self.draining.iter().any(|conn| conn.number == number) {
                break number;
            }
        };
        entry.conn = Some(Conn::new(number, socket, dialled));
        self.live += 1;
        Some(number)
    }

    /// Closes a connection and frees its slot. Requests of it that are in
    /// the kernel are made to complete; until they have, the connection is
    /// kept in `draining`.
    fn close(&mut self, links: &mut Links, connection: u64, why: Why) {
        let Some(slot) = self.slots.get_mut(slot_of(connection)) else {
            return;
        };
        if slot.conn.as_ref().map(|conn| conn.number) != Some(connection) {
            return;
        }
        let conn = slot.conn.take().expect("checked above");
        self.free.push(slot_of(connection) as u16);
        self.live -= 1;
        links.close(connection);
        self.stats.closed += 1;
        if matches!(why, Why::Link(LinkError::Mismatch(_))) {
            self.stats.mismatched += 1;
        }
        let dial = self
            .dials
            .iter()
            .position(|dial| dial.connection == Some(connection));
        if let Some(at) = dial {
            self.dial_failed(at);
        }
        self.events.push(Event::Down {
            connection,
            node: conn.node.or(conn.dialled),
            matched: conn.node.is_some(),
            why,
        });
        // Ends the receive and the send, and a connect that is not made.
        // Also without any of them: dropping the connection closes the
        // descriptor, but the kernel can hold the socket for longer, by a
        // request that has completed, and the other end would not be told.
        // What was sent before still arrives.
        let _ = conn.socket.shutdown(Shutdown::Both);
        if conn.busy() {
            self.draining.push(conn);
        }
    }

    /// A completion arrived for a connection that is closed.
    fn late(&mut self, connection: u64, op: u64, more: bool) {
        self.stats.late_completions += 1;
        let Some(at) = self
            .draining
            .iter()
            .position(|conn| conn.number == connection)
        else {
            return;
        };
        let conn = &mut self.draining[at];
        match op {
            OP_PEER_RECV if !more => conn.recv_armed = false,
            OP_PEER_SEND => conn.send_in_flight = false,
            OP_PEER_CONNECT => {
                conn.connecting = false;
                conn.addr = None;
            }
            _ => {}
        }
        if !conn.busy() {
            // No request refers to it any more: the socket is closed and
            // the buffers are freed.
            self.draining.swap_remove(at);
        }
    }
}

impl Drop for Peers {
    fn drop(&mut self) {
        // The kernel may still read the buffer of a send or the address of
        // a connect that is in flight: tearing down the ring cancels
        // requests asynchronously. Leak them rather than free memory the
        // kernel can still touch.
        let live = self.slots.iter_mut().filter_map(|slot| slot.conn.as_mut());
        for conn in live.chain(self.draining.iter_mut()) {
            conn.leak_in_flight();
        }
    }
}

/// The number of frames in bytes that are whole frames, one after another.
fn frames_in(mut bytes: &[u8]) -> u64 {
    let mut frames = 0;
    while let Some((length, rest)) = bytes.split_first_chunk::<4>() {
        let length = u32::from_le_bytes(*length) as usize;
        bytes = rest.get(length..).unwrap_or_default();
        frames += 1;
    }
    frames
}

#[cfg(test)]
mod tests;
