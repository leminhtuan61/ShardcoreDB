//! The transport on real rings and loopback sockets.
//!
//! Every thread of every node of a test lives in the test's own thread:
//! each has its ring, its buffer ring, its transport, its links and its
//! shard, and the test drives them one after another. Where the other end
//! has to misbehave it is a plain socket that the test reads and writes.

use std::io::{ErrorKind, Read, Write};
use std::net::{Ipv4Addr, TcpStream};
use std::path::PathBuf;
use std::rc::Rc;
use std::thread;
use std::time::Instant;

use io_uring::IoUring;
use shardcoredb_replication::founding::{Record, Says};
use shardcoredb_replication::group::silent;
use shardcoredb_replication::node::{NodeConfig, NodeView, ShardStatus};
use shardcoredb_replication::peer::{Event as Wire, FrameKind, Hello, Inbound, encode_frame};
use shardcoredb_replication::shard::{Do, Output, Refusal, ShardConfig};

use super::*;
use crate::cluster::{Peer, WalSync};

const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
/// The buffer group of the tests: not the one the event loop uses, so a
/// transport that ignored its setting would receive nothing.
const GROUP: u16 = 3;
const CLUSTER: u64 = 9;
/// A shard no node of a test has: a frame for it is counted by the shard
/// that receives it and does nothing else.
const NO_SHARD: u32 = 99;

struct Ring(IoUring);

impl Ring {
    /// A ring set up as the event loop sets up its own.
    fn new() -> Self {
        let build = |defer: bool| {
            let mut builder = IoUring::builder();
            builder.setup_single_issuer();
            if defer {
                builder.setup_defer_taskrun();
            } else {
                builder.setup_coop_taskrun();
            }
            builder.setup_taskrun_flag().setup_cqsize(1024).build(128)
        };
        Self(build(true).or_else(|_| build(false)).expect("an io_uring"))
    }

    /// Submits what is queued and takes the completions that are there.
    fn reap(&mut self) -> Vec<(u64, i32, u32)> {
        match self.0.submit_and_wait(0) {
            Ok(_) => {}
            Err(error)
                if matches!(
                    error.raw_os_error(),
                    Some(libc::EINTR | libc::EBUSY | libc::ETIME)
                ) => {}
            Err(error) => panic!("io_uring_enter: {error}"),
        }
        self.0
            .completion()
            .map(|cqe| (cqe.user_data(), cqe.result(), cqe.flags()))
            .collect()
    }
}

impl Submit for Ring {
    unsafe fn push(&mut self, sqe: squeue::Entry) -> io::Result<()> {
        loop {
            // SAFETY: guaranteed by the caller.
            if unsafe { self.0.submission().push(&sqe) }.is_ok() {
                return Ok(());
            }
            self.0.submit()?;
        }
    }
}

fn shard_config(node: u64, voters: &[u64], threads: u32, thread: u32) -> ShardConfig {
    let mut settings = NodeConfig::new(node, voters, threads);
    settings.election_seed = Some(node * 7 + u64::from(thread));
    ShardConfig {
        cluster: CLUSTER,
        shard_layout: 0x1a,
        snapshot_format: 2,
        ..ShardConfig::new(settings, thread)
    }
}

/// One thread of one node.
struct Side {
    view: Rc<NodeView>,
    ring: Ring,
    bufs: &'static mut BufRing,
    peers: Peers,
    links: Links,
    shard: Shard<u32>,
    now_ms: u64,
    steps: u64,
    /// The ids of the requests executed, in order.
    store: Vec<u64>,
    acked: Vec<u32>,
    refused: Vec<(u32, Refusal)>,
    events: Vec<Event>,
}

impl Side {
    fn new(
        config: ShardConfig,
        view: Rc<NodeView>,
        listener: TcpListener,
        transport: Config,
        (buffers, buf_len): (u16, usize),
    ) -> Self {
        let ring = Ring::new();
        // Leaked, as the event loop leaks its own: the kernel may write to
        // the buffers for as long as the ring exists.
        let bufs: &'static mut BufRing =
            Box::leak(Box::new(BufRing::new(buffers, buf_len).unwrap()));
        // SAFETY: the ring memory is `entries` descriptors long and is
        // never freed.
        unsafe {
            ring.0
                .submitter()
                .register_buf_ring_with_flags(bufs.ring_addr() as u64, bufs.entries(), GROUP, 0)
                .unwrap();
        }
        let links = Links::new(config.hello(), config.node.id);
        let (mut shard, start) = Shard::open(config, None, &[], &silent()).unwrap();
        shard.wal_synced(start.segment, start.end);
        let mut side = Self {
            view,
            ring,
            bufs,
            peers: Peers::new(transport, listener),
            links,
            shard,
            now_ms: 0,
            steps: 0,
            store: Vec::new(),
            acked: Vec::new(),
            refused: Vec::new(),
            events: Vec::new(),
        };
        side.peers.start(&mut side.ring).unwrap();
        side
    }

    /// A node of its own with one thread, node 1 unless `node` says
    /// otherwise, that knows the node of `fake`.
    fn alone(node: u64, fake: &Fake, tune: impl FnOnce(&mut Config)) -> Self {
        let voters = [node, fake.hello.node];
        let config = shard_config(node, &voters, 1, 0);
        let listener = listen(LOCAL, 0, 0).unwrap();
        let mut transport = Config::new(node, vec![fake.remote()], GROUP);
        tune(&mut transport);
        let view = Rc::new(NodeView::new(1));
        Side::new(config, view, listener, transport, (16, 4096))
    }

    /// Handles the completions that are there; returns how many.
    fn poll(&mut self) -> usize {
        let completions = self.ring.reap();
        for completion in &completions {
            // SAFETY: the completion was just reaped from the ring in
            // which `bufs` is registered as `GROUP`.
            let own = unsafe {
                self.peers.complete(
                    &mut self.ring,
                    self.bufs,
                    &mut self.links,
                    &mut self.shard,
                    *completion,
                )
            };
            assert!(own.unwrap(), "every completion is the transport's");
        }
        completions.len()
    }

    fn tick(&mut self) {
        self.shard.tick(&self.view);
        self.peers.tick(&mut self.ring, &mut self.links).unwrap();
    }

    /// Ends an iteration: does what the shard asks for and sends its
    /// frames.
    fn finish(&mut self) {
        self.now_ms += 1;
        let mut out = Output::new();
        self.shard.finish(self.now_ms, &mut out).unwrap();
        if out.sync {
            self.shard.wal_synced(out.wal_segment, out.wal_end());
        } else if !out.wal.is_empty() {
            self.shard.wal_written(out.wal_segment, out.wal_end());
        }
        for step in &out.steps {
            match step {
                Do::Write {
                    entry,
                    bytes,
                    ticket,
                    ..
                } => {
                    let request = out.bytes(*entry, bytes);
                    let id = request.first_chunk::<8>().expect("a request of a test");
                    self.store.push(u64::from_le_bytes(*id));
                    self.acked.extend(ticket);
                }
                Do::Read(_) | Do::Applied { .. } | Do::Snapshot(_) => {}
            }
        }
        self.refused.append(&mut out.rejected);
        self.links.route(&mut out, &self.shard);
        self.peers.send(&mut self.ring, &mut out.sends).unwrap();
        let from = self.events.len();
        self.events.extend(self.peers.events());
        for event in &self.events[from..] {
            if let Event::Down {
                node: Some(node), ..
            } = event
            {
                self.shard.peer_lost(*node);
            }
        }
    }

    /// One iteration, with a tick in every second one. Sleeps a moment if
    /// nothing completed.
    fn step(&mut self) {
        let busy = self.poll();
        if self.steps % 2 == 0 {
            self.tick();
        }
        self.steps += 1;
        self.finish();
        if busy == 0 {
            thread::sleep(Duration::from_micros(100));
        }
    }

    fn until(&mut self, what: &str, mut done: impl FnMut(&mut Self) -> bool) {
        for _ in 0..50_000 {
            if done(self) {
                return;
            }
            self.step();
        }
        panic!(
            "never: {what}; events {:?}, stats {:?}",
            self.events,
            self.peers.stats()
        );
    }

    /// Hands frames for `node` to the links and the transport, as the
    /// output of an iteration would.
    fn send_frames(&mut self, node: u64, frames: Vec<u8>) {
        let mut out = Output::<u32>::new();
        out.frames.push((node, frames));
        self.links.route(&mut out, &self.shard);
        self.peers.send(&mut self.ring, &mut out.sends).unwrap();
    }

    fn ups(&self) -> Vec<u64> {
        let up = |event: &Event| match event {
            Event::Up { connection, .. } => Some(*connection),
            _ => None,
        };
        self.events.iter().filter_map(up).collect()
    }

    fn downs(&self) -> Vec<Why> {
        let down = |event: &Event| match event {
            Event::Down { why, .. } => Some(*why),
            _ => None,
        };
        self.events.iter().filter_map(down).collect()
    }

    /// The connections that are open or being made.
    fn numbers(&self) -> Vec<u64> {
        self.peers.conns().map(|conn| conn.number).collect()
    }
}

/// Listeners for the threads of a node on ports in a row; returns the
/// first port with them.
fn reserve(threads: u32) -> (u16, Vec<TcpListener>) {
    for _ in 0..100 {
        let first = listen(LOCAL, 0, 0).unwrap();
        let base = first.local_addr().unwrap().port();
        let rest: Result<Vec<_>, _> = (1..threads as usize)
            .map(|thread| listen(LOCAL, base, thread))
            .collect();
        if let Ok(rest) = rest {
            return (base, std::iter::once(first).chain(rest).collect());
        }
    }
    panic!("no free ports in a row");
}

type Tune = dyn Fn(u64, &mut ShardConfig, &mut Config);

/// Nodes 1 to `threads.len()`, node `i + 1` with `threads[i]` threads.
struct Cluster {
    nodes: Vec<Vec<Side>>,
    round: u64,
    next_id: u64,
}

impl Cluster {
    fn new(threads: &[u32], buffers: (u16, usize), tune: &Tune) -> Self {
        let voters: Vec<u64> = (1..=threads.len() as u64).collect();
        let reserved: Vec<_> = threads.iter().map(|threads| reserve(*threads)).collect();
        let bases: Vec<u16> = reserved.iter().map(|(base, _)| *base).collect();
        let mut nodes = Vec::new();
        for (index, (_, listeners)) in reserved.into_iter().enumerate() {
            let node = voters[index];
            let view = Rc::new(NodeView::new(threads[index]));
            let mut sides = Vec::new();
            for (thread, listener) in listeners.into_iter().enumerate() {
                let remotes = voters
                    .iter()
                    .filter(|other| **other != node)
                    .map(|other| Remote {
                        node: *other,
                        addr: SocketAddr::new(LOCAL, bases[*other as usize - 1] + thread as u16),
                    })
                    .collect();
                let mut config = shard_config(node, &voters, threads[index], thread as u32);
                let mut transport = Config::new(node, remotes, GROUP);
                tune(node, &mut config, &mut transport);
                sides.push(Side::new(
                    config,
                    view.clone(),
                    listener,
                    transport,
                    buffers,
                ));
            }
            nodes.push(sides);
        }
        Self {
            nodes,
            round: 0,
            next_id: 1,
        }
    }

    fn same(nodes: usize, threads: u32) -> Self {
        Self::new(&vec![threads; nodes], (16, 4096), &|_, _, _| {})
    }

    fn sides(&mut self) -> impl Iterator<Item = &mut Side> {
        self.nodes.iter_mut().flatten()
    }

    fn round(&mut self) {
        let tick = self.round % 2 == 0;
        self.round += 1;
        let mut busy = 0;
        for side in self.sides() {
            busy += side.poll();
            if tick {
                side.tick();
            }
            side.finish();
        }
        if busy == 0 {
            thread::sleep(Duration::from_micros(100));
        }
    }

    fn until(&mut self, what: &str, mut done: impl FnMut(&mut Self) -> bool) {
        for _ in 0..100_000 {
            if done(self) {
                return;
            }
            self.round();
        }
        let states: Vec<_> = self
            .sides()
            .map(|side| (side.shard.status(), side.store.len(), side.peers.stats()))
            .collect();
        panic!("never: {what}; {states:#?}");
    }

    /// The node that serves `shard`, as an index.
    fn serving(&self, shard: usize) -> Option<usize> {
        self.nodes
            .iter()
            .position(|sides| sides[shard].shard.status() == ShardStatus::Serving)
    }

    /// Hands a request of `len` bytes to the node that serves `shard`, if
    /// there is one; returns the node and the request's id, which is also
    /// its ticket.
    fn write(&mut self, shard: usize, len: usize) -> Option<(usize, u64)> {
        let node = self.serving(shard)?;
        let id = self.next_id;
        self.next_id += 1;
        let mut request = vec![0xa5; len.max(8)];
        request[..8].copy_from_slice(&id.to_le_bytes());
        self.nodes[node][shard].shard.write(id as u32, &request);
        Some((node, id))
    }

    /// Writes to `shard` until a request is acknowledged; returns its id.
    fn commit(&mut self, shard: usize, len: usize) -> u64 {
        loop {
            let mut wrote = None;
            self.until("a node serves the shard", |cluster| {
                wrote = cluster.write(shard, len);
                wrote.is_some()
            });
            let (node, id) = wrote.unwrap();
            let ticket = id as u32;
            let mut acked = false;
            self.until("the write is answered", |cluster| {
                let side = &cluster.nodes[node][shard];
                acked = side.acked.contains(&ticket);
                acked || side.refused.iter().any(|(refused, _)| *refused == ticket)
            });
            if acked {
                return id;
            }
        }
    }

    /// Runs until every node has executed exactly `ids`, in that order,
    /// leaving out requests that were refused and executed all the same.
    fn converge(&mut self, shard: usize, ids: &[u64]) {
        self.until("every node has executed every write", |cluster| {
            cluster.nodes.iter().all(|sides| {
                let executed = sides[shard].store.iter().filter(|id| ids.contains(id));
                executed.eq(ids.iter())
            })
        });
        let first = self.nodes[0][shard].store.clone();
        self.until("the stores are the same", |cluster| {
            cluster
                .nodes
                .iter()
                .all(|sides| sides[shard].store == first)
        });
    }
}

/// Every shard elects a leader and commits writes, and the nodes are
/// connected the way they should be: once per pair and thread, made by the
/// lower id.
fn elect_and_commit(nodes: usize, threads: u32) {
    let mut cluster = Cluster::same(nodes, threads);
    for shard in 0..threads as usize {
        let ids: Vec<u64> = (0..20)
            .map(|at| cluster.commit(shard, 64 + at * 997))
            .collect();
        cluster.converge(shard, &ids);
    }
    for (index, sides) in cluster.nodes.iter().enumerate() {
        for side in sides {
            let stats = side.peers.stats();
            let context = format!("node {}: {stats:?}, {:?}", index + 1, side.events);
            assert_eq!(side.peers.connections(), nodes - 1, "{context}");
            assert_eq!(stats.dialled as usize, nodes - 1 - index, "{context}");
            assert_eq!(stats.accepted as usize, index, "{context}");
            assert_eq!(stats.matched as usize, nodes - 1, "{context}");
            assert_eq!(stats.closed, 0, "{context}");
            assert_eq!(stats.frames_dropped, 0, "{context}");
            assert_eq!(side.peers.draining(), 0, "{context}");
            assert!(side.peers.ever_matched() || nodes == 1);
            for other in (1..=nodes as u64).filter(|other| *other != index as u64 + 1) {
                assert!(side.peers.connected(other), "{context}");
            }
        }
    }
}

#[test]
fn one_node_commits_without_peers() {
    for threads in 1..=4 {
        elect_and_commit(1, threads);
    }
}

#[test]
fn two_nodes_elect_and_commit() {
    for threads in 1..=4 {
        elect_and_commit(2, threads);
    }
}

#[test]
fn three_nodes_elect_and_commit() {
    for threads in 1..=4 {
        elect_and_commit(3, threads);
    }
}

/// With a single receive buffer of half a kilobyte every larger message
/// arrives in pieces, and the ring runs out with every piece.
#[test]
fn a_buffer_ring_that_keeps_running_out_delivers_everything() {
    // The ticks of the test are iterations, and a message of a hundred
    // kilobytes takes hundreds of them in pieces of this size: an election
    // timeout to match, or the leader counts the other node as out of
    // reach for as long as a message is under way.
    let patient = |_: u64, shard: &mut ShardConfig, _: &mut Config| {
        shard.node.election_ticks = 1_000;
    };
    let mut cluster = Cluster::new(&[1, 1], (1, 512), &patient);
    let ids: Vec<u64> = (0..12)
        .map(|at| cluster.commit(0, 100 + at * 9_000))
        .collect();
    cluster.converge(0, &ids);
    for side in cluster.sides() {
        let stats = side.peers.stats();
        assert!(stats.out_of_buffers > 0, "{stats:?}");
        assert_eq!(stats.closed, 0, "{stats:?}");
    }
}

/// The other end of a connection as a plain socket: node 2 unless said
/// otherwise, with one thread.
struct Fake {
    listener: TcpListener,
    hello: Hello,
}

impl Fake {
    fn new() -> Self {
        Self::node(2, 1)
    }

    /// `node` with the setup of the tests, seen from a node `peer`.
    fn node(node: u64, peer: u64) -> Self {
        let listener = listen(LOCAL, 0, 0).unwrap();
        listener.set_nonblocking(true).unwrap();
        Self {
            listener,
            hello: shard_config(node, &[node, peer], 1, 0).hello(),
        }
    }

    fn remote(&self) -> Remote {
        Remote {
            node: self.hello.node,
            addr: self.listener.local_addr().unwrap(),
        }
    }

    /// The next connection `side` makes.
    fn accept(&self, side: &mut Side) -> TcpStream {
        let mut stream = None;
        side.until("the connection is made", |_| {
            stream = self.listener.accept().ok();
            stream.is_some()
        });
        let (stream, _) = stream.unwrap();
        stream.set_nonblocking(true).unwrap();
        stream
    }

    /// A connection to the listener of `side`.
    fn connect(side: &Side) -> TcpStream {
        let stream = TcpStream::connect(side.peers.local_addr().unwrap()).unwrap();
        stream.set_nonblocking(true).unwrap();
        stream
    }

    fn hello_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.hello.encode(&mut bytes);
        let mut said = [7u64.to_le_bytes(), 0u64.to_le_bytes()].concat();
        Says::of(Record::unmarked()).encode(&mut said);
        encode_frame(&mut bytes, FrameKind::Founding, 0, &said).unwrap();
        bytes
    }
}

/// Writes all of `bytes`, driving `side` while the socket is full.
fn write_all(mut stream: &TcpStream, side: &mut Side, mut bytes: &[u8]) {
    while !bytes.is_empty() {
        match stream.write(bytes) {
            Ok(written) => bytes = &bytes[written..],
            Err(error) if error.kind() == ErrorKind::WouldBlock => side.step(),
            Err(error) => panic!("write: {error}"),
        }
    }
}

/// Reads what is there into `inbound`; `false` at the end of the stream.
fn read_some(mut stream: &TcpStream, inbound: &mut Inbound) -> bool {
    let mut buffer = [0; 64 * 1024];
    loop {
        match stream.read(&mut buffer) {
            Ok(0) => return false,
            Ok(read) => inbound.push(&buffer[..read]),
            Err(error) if error.kind() == ErrorKind::WouldBlock => return true,
            Err(error) if error.kind() == ErrorKind::ConnectionReset => return false,
            Err(error) => panic!("read: {error}"),
        }
    }
}

/// Reads the handshake of `side`, which is node 1 of the tests' cluster.
fn expect_hello(stream: &TcpStream, side: &mut Side) {
    let mut inbound = Inbound::new();
    side.until("the handshake arrives", |_| {
        read_some(stream, &mut inbound);
        inbound.buffered() >= HELLO_LEN
    });
    match inbound.next_event().unwrap() {
        Some(Wire::Hello(hello)) => assert_eq!((hello.node, hello.cluster), (1, CLUSTER)),
        other => panic!("{other:?}"),
    }
}

/// A frame for a shard nobody has, with a payload that begins with `id`.
fn frame(id: u64, len: usize) -> Vec<u8> {
    let mut payload = vec![0x5a; len.max(8)];
    payload[..8].copy_from_slice(&id.to_le_bytes());
    let mut bytes = Vec::new();
    encode_frame(&mut bytes, FrameKind::Message, NO_SHARD, &payload).unwrap();
    bytes
}

/// A connection that ends in the middle of a frame leaves nothing of that
/// frame behind, and the connection that replaces it starts from a
/// handshake.
#[test]
fn a_connection_cut_in_the_middle_of_a_frame_is_made_again() {
    let fake = Fake::new();
    let mut side = Side::alone(1, &fake, |_| {});

    let first = fake.accept(&mut side);
    let mut bytes = fake.hello_bytes();
    bytes.extend_from_slice(&frame(1, 3000));
    let whole = frame(2, 100_000);
    bytes.extend_from_slice(&whole[..whole.len() / 2]);
    write_all(&first, &mut side, &bytes);
    side.until("the first frame arrives", |side| {
        side.shard.stats().frames_refused == 1
    });
    assert!(side.peers.connected(2));
    expect_hello(&first, &mut side);
    drop(first);
    side.until("the connection is closed", |side| !side.downs().is_empty());
    // The stream ends, or is reset if the shard's own messages were on
    // their way to the socket that is gone.
    let reset = Why::Io(libc::ECONNRESET);
    assert!(side.downs() == [Why::Ended] || side.downs() == [reset]);
    assert!(!side.peers.connected(2));

    let second = fake.accept(&mut side);
    let mut bytes = fake.hello_bytes();
    bytes.extend_from_slice(&whole);
    bytes.extend_from_slice(&frame(3, 10));
    write_all(&second, &mut side, &bytes);
    side.until("both frames arrive", |side| {
        side.shard.stats().frames_refused == 3
    });
    // Nothing else comes out of the half that arrived before.
    for _ in 0..50 {
        side.step();
    }
    assert_eq!(side.shard.stats().frames_refused, 3);
    assert_eq!(side.downs().len(), 1);
    let ups = side.ups();
    assert_eq!(ups.len(), 2);
    assert_eq!(slot_of(ups[0]), slot_of(ups[1]), "the slot is used again");
    assert_ne!(ups[0], ups[1]);
    assert_eq!(side.links.len(), 1);

    // The new connection began with this node's handshake.
    expect_hello(&second, &mut side);
}

/// While receives are held nothing that the other node sends reaches the
/// shard, and nothing of it is lost: it is all there when they are no
/// longer held. A hold that is taken back at once, with the request that
/// ends the receive still on its way, leaves the connection receiving.
#[test]
fn held_receives_leave_what_arrives_in_the_kernel() {
    let fake = Fake::new();
    let mut side = Side::alone(1, &fake, |_| {});
    let stream = fake.accept(&mut side);
    let mut bytes = fake.hello_bytes();
    bytes.extend_from_slice(&frame(1, 3000));
    write_all(&stream, &mut side, &bytes);
    side.until("the first frame arrives", |side| {
        side.shard.stats().frames_refused == 1
    });

    side.peers.hold(&mut side.ring, true).unwrap();
    assert!(side.peers.held());
    // The receive ends before anything more is written.
    for _ in 0..20 {
        side.step();
    }
    let received = side.peers.stats().bytes_received;
    let mut bytes = Vec::new();
    for id in 2..12 {
        bytes.extend_from_slice(&frame(id, 20_000));
    }
    write_all(&stream, &mut side, &bytes);
    for _ in 0..200 {
        side.step();
    }
    assert_eq!(side.shard.stats().frames_refused, 1);
    assert_eq!(side.peers.stats().bytes_received, received);
    assert!(side.peers.connected(2), "{:?}", side.events);

    side.peers.hold(&mut side.ring, false).unwrap();
    side.until("the frames that waited arrive", |side| {
        side.shard.stats().frames_refused == 11
    });

    // Held and let go in one iteration, several times over.
    for round in 0..5u64 {
        side.peers.hold(&mut side.ring, true).unwrap();
        side.peers.hold(&mut side.ring, false).unwrap();
        write_all(&stream, &mut side, &frame(100 + round, 5000));
        side.until("a frame arrives after a hold that was taken back", |side| {
            side.shard.stats().frames_refused == 12 + round
        });
    }
    assert!(side.downs().is_empty(), "{:?}", side.events);
    assert_eq!(side.peers.stats().closed, 0);
}

/// A node that takes nothing off its connection costs the sender a bounded
/// amount of memory: frames beyond it are dropped, whole, and counted.
#[test]
fn a_peer_that_does_not_read_is_sent_a_bounded_amount() {
    const BOUND: usize = 256 * 1024;
    const FRAME: usize = 60_000;
    const FRAMES: u64 = 600;
    let fake = Fake::new();
    let mut side = Side::alone(1, &fake, |config| config.max_unsent = BOUND);
    let stream = fake.accept(&mut side);
    write_all(&stream, &mut side, &fake.hello_bytes());
    side.until("the handshake is accepted", |side| side.peers.connected(2));

    // 36 MiB, far more than the sockets hold.
    let mut dropped = Vec::new();
    for id in 0..FRAMES {
        let before = side.peers.stats().frames_dropped;
        side.send_frames(2, frame(id, FRAME));
        if side.peers.stats().frames_dropped > before {
            dropped.push(id);
        }
        side.poll();
        assert!(side.peers.unsent(2) <= BOUND, "{}", side.peers.unsent(2));
        let conn = side.peers.conns().next().unwrap();
        let held = conn.out.capacity() + conn.sending.capacity();
        assert!(held <= 2 * BOUND + 2 * FRAME, "{held} bytes are held");
    }
    let stats = side.peers.stats();
    assert!(!dropped.is_empty() && (dropped.len() as u64) < FRAMES);
    assert_eq!(stats.frames_dropped, dropped.len() as u64);
    assert!(stats.bytes_dropped >= stats.frames_dropped * FRAME as u64);
    let reported: u64 = side
        .peers
        .events()
        .map(|event| match event {
            Event::Dropped {
                node: Some(2),
                frames,
                entries: false,
                ..
            } => frames,
            other => panic!("{other:?}"),
        })
        .sum();
    assert_eq!(reported, stats.frames_dropped);
    // A message with an entry, as the protocol writes it, is dropped too,
    // and said to be one.
    let append = [0x08, 0x03, 0x3a, 0x04, 0x10, 0x01, 0x18, 0x01];
    let mut bytes = Vec::new();
    encode_frame(&mut bytes, FrameKind::Message, 0, &append).unwrap();
    bytes.extend_from_slice(&frame(FRAMES, FRAME));
    side.send_frames(2, bytes);
    let event = side.peers.events().next();
    let entries = matches!(event, Some(Event::Dropped { entries: true, .. }));
    assert!(entries, "{event:?}");
    let stats = side.peers.stats();
    assert_eq!(stats.closed, 0);

    // What was not dropped arrives, whole and in order, once the node
    // reads.
    let expected: Vec<u64> = (0..FRAMES).filter(|id| !dropped.contains(id)).collect();
    let mut inbound = Inbound::new();
    let mut arrived = Vec::new();
    side.until("the frames arrive", |_| {
        read_some(&stream, &mut inbound);
        loop {
            match inbound.next_event().unwrap() {
                Some(Wire::Hello(hello)) => assert_eq!(hello.node, 1),
                // The mark and the members, which a node says after its
                // hello.
                Some(Wire::Frame(frame))
                    if matches!(frame.kind, FrameKind::Founding | FrameKind::Members) => {}
                Some(Wire::Frame(frame)) => {
                    assert_eq!(frame.payload.len(), FRAME);
                    let id = frame.payload.first_chunk::<8>().unwrap();
                    arrived.push(u64::from_le_bytes(*id));
                }
                None => break,
            }
        }
        arrived.len() >= expected.len()
    });
    assert_eq!(arrived, expected);
    assert_eq!(side.peers.unsent(2), 0);
}

/// Two nodes that are set up differently refuse each other, and each says
/// what it has and what the other has.
#[test]
fn a_node_that_is_set_up_differently_is_refused_with_both_values() {
    type Case = (&'static [u32], fn(&mut ShardConfig), Mismatch, Mismatch);
    let cases: [Case; 4] = [
        (
            &[1, 1],
            |config| config.cluster = 10,
            Mismatch::Cluster {
                ours: 9,
                theirs: 10,
            },
            Mismatch::Cluster {
                ours: 10,
                theirs: 9,
            },
        ),
        (
            &[1, 2],
            |_| {},
            Mismatch::Threads { ours: 1, theirs: 2 },
            Mismatch::Threads { ours: 2, theirs: 1 },
        ),
        (
            &[2, 2],
            |config| config.shard_layout = 0x2b,
            Mismatch::ShardLayout {
                ours: 0x1a,
                theirs: 0x2b,
            },
            Mismatch::ShardLayout {
                ours: 0x2b,
                theirs: 0x1a,
            },
        ),
        (
            &[1, 1],
            |config| config.snapshot_format = 3,
            Mismatch::SnapshotFormat { ours: 2, theirs: 3 },
            Mismatch::SnapshotFormat { ours: 3, theirs: 2 },
        ),
    ];
    for (threads, change, first, second) in cases {
        let tune = move |node: u64, config: &mut ShardConfig, _: &mut Config| {
            if node == 2 {
                change(config);
            }
        };
        let mut cluster = Cluster::new(threads, (16, 4096), &tune);
        let seen = |side: &Side, mismatch: Mismatch| {
            let found = |event: &Event| event.mismatch() == Some(mismatch);
            side.events.iter().any(found)
        };
        cluster.until("both nodes say what differs", |cluster| {
            seen(&cluster.nodes[0][0], first) && seen(&cluster.nodes[1][0], second)
        });
        // The node that dials goes on trying, ever less often.
        for _ in 0..400 {
            cluster.round();
        }
        for (side, ours) in [
            (&cluster.nodes[0][0], first),
            (&cluster.nodes[1][0], second),
        ] {
            let stats = side.peers.stats();
            assert!(!side.peers.ever_matched(), "{stats:?}");
            assert_eq!(stats.matched, 0);
            assert!(stats.mismatched >= 1, "{stats:?}");
            assert_eq!(side.shard.status(), ShardStatus::NoLeader);
            let other = side
                .events
                .iter()
                .filter_map(Event::mismatch)
                .find(|mismatch| *mismatch != ours);
            assert_eq!(other, None);
            assert!(side.ups().is_empty());
        }
        // 200 ticks: about 4 attempts until the wait is 16 ticks, then
        // one every 16.
        let dialled = cluster.nodes[0][0].peers.stats().dialled;
        assert!((8..=24).contains(&dialled), "{dialled} attempts");
        // The other node leaves the connection to the first, and asks
        // itself when it has had none for 50 ticks.
        let asked = cluster.nodes[1][0].peers.stats().dialled;
        assert!((2..=4).contains(&asked), "{asked} attempts");
    }
}

/// A peer port that is taken is an error that names it, whoever holds it.
#[test]
fn a_peer_port_that_is_taken_is_an_error() {
    let (base, listeners) = reserve(3);
    for thread in 0..3 {
        let error = listen(LOCAL, base, thread).unwrap_err();
        assert_eq!(error.thread, thread);
        assert_eq!(error.addr, SocketAddr::new(LOCAL, base + thread as u16));
        assert_eq!(error.error.kind(), ErrorKind::AddrInUse);
        let message = error.to_string();
        assert!(
            message.contains(&format!("127.0.0.1:{}", base + thread as u16)),
            "{message}"
        );
        assert!(message.contains(&format!("thread {thread} ")), "{message}");
    }
    // A second node whose range begins inside the first one's gets its
    // first thread and not its second.
    drop(listeners);
    let held = listen(LOCAL, base, 2).unwrap();
    let ours = listen(LOCAL, base, 1).unwrap();
    let error = listen(LOCAL, base + 1, 1).unwrap_err();
    assert_eq!(error.addr, held.local_addr().unwrap());
    drop(ours);

    // A thread whose port would be past the last one.
    let error = listen(LOCAL, 65_535, 1).unwrap_err();
    assert_eq!(error.error.kind(), ErrorKind::InvalidInput);
    let error = listen(LOCAL, 1, 70_000).unwrap_err();
    assert_eq!(error.error.kind(), ErrorKind::InvalidInput);
}

/// The other nodes of the settings, each at its port for the thread.
#[test]
fn the_other_nodes_are_reached_at_their_port_for_the_thread() {
    let peer = |id, host: &str, port| Peer {
        id,
        host: host.to_string(),
        port,
    };
    let mut settings = Settings {
        cluster_id: CLUSTER,
        node_id: 2,
        peers: vec![
            peer(1, "127.0.0.1", 7000),
            peer(2, "127.0.0.1", 7100),
            peer(3, "::1", 65_534),
        ],
        peer_listen: None,
        data_dir: PathBuf::new(),
        cluster_state: Default::default(),
        wal_sync: WalSync::Always,
        tick: Settings::DEFAULT_TICK,
        election_ticks: Settings::DEFAULT_ELECTION_TICKS,
        heartbeat_ticks: Settings::DEFAULT_HEARTBEAT_TICKS,
        snapshot_bytes: None,
    };
    let found = remotes(&settings, 1).unwrap();
    let expected = [
        (1, "127.0.0.1:7001".parse().unwrap()),
        (3, "[::1]:65535".parse().unwrap()),
    ];
    assert_eq!(
        found,
        expected.map(|(node, addr)| Remote { node, addr }).to_vec()
    );
    let error = remotes(&settings, 2).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    settings.peers[2] = peer(3, "", 7200);
    assert!(remotes(&settings, 0).is_err());
}

/// A node that is not there is dialled again and again, ever less often,
/// and reached when it is.
#[test]
fn a_node_that_is_not_listening_is_dialled_until_it_is() {
    let fake = Fake::new();
    let addr = fake.listener.local_addr().unwrap();
    let hello = fake.hello;
    let mut side = Side::alone(1, &fake, |_| {});
    drop(fake);
    // 100 ticks.
    for _ in 0..200 {
        side.step();
    }
    let stats = side.peers.stats();
    assert!((5..=14).contains(&stats.dialled), "{stats:?}");
    assert_eq!(stats.matched, 0);
    assert!(!side.peers.ever_matched());
    let refused = Why::Io(libc::ECONNREFUSED);
    assert!(side.downs().iter().all(|why| *why == refused));
    assert_eq!(side.peers.draining(), 0);
    assert!(side.peers.connections() <= 1);

    let listener = listen(LOCAL, addr.port(), 0).unwrap();
    listener.set_nonblocking(true).unwrap();
    let fake = Fake { listener, hello };
    let stream = fake.accept(&mut side);
    write_all(&stream, &mut side, &fake.hello_bytes());
    side.until("the handshake is accepted", |side| side.peers.connected(2));
    assert!(side.peers.ever_matched());
    // The next failure is followed by a redial after one tick again.
    let before = side.peers.stats().dialled;
    drop(stream);
    side.until("the connection is closed", |side| !side.peers.connected(2));
    for _ in 0..4 {
        side.step();
    }
    assert_eq!(side.peers.stats().dialled, before + 1);
}

/// A connection that the other machine does not answer is given up after
/// its ticks, and its connect leaves the kernel.
#[test]
fn a_connection_that_is_not_made_in_time_is_given_up() {
    // A listener that accepts nothing and whose queue is full drops what
    // else is sent to it.
    let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
    socket.bind(&SocketAddr::new(LOCAL, 0).into()).unwrap();
    socket.listen(0).unwrap();
    let addr = socket.local_addr().unwrap();
    let waiting: Vec<Socket> = (0..4)
        .map(|_| {
            let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
            socket.set_nonblocking(true).unwrap();
            let _ = socket.connect(&addr);
            socket
        })
        .collect();
    thread::sleep(Duration::from_millis(50));
    let fake = Fake {
        listener: socket.into(),
        hello: Fake::new().hello,
    };
    let mut side = Side::alone(1, &fake, |config| {
        config.connect_ticks = 3;
        // Only a connect is given up in this test.
        config.handshake_ticks = u32::MAX;
        config.max_redial_ticks = 1_000;
    });
    side.until("the first attempts are given up", |side| {
        side.downs().len() == 3
    });
    assert_eq!(side.downs(), [Why::Silent; 3]);
    assert!(side.ups().is_empty());
    assert!(side.links.is_empty());
    side.until("the connects have left the kernel", |side| {
        side.peers.draining() == 0
    });
    assert_eq!(side.peers.stats().late_completions, 3);
    drop(waiting);
}

/// A slot is used again while requests of the connection that had it are
/// still in the kernel. Their completions are not taken for the new
/// connection, and the old one is released when the last has arrived.
#[test]
fn a_late_completion_is_not_taken_for_the_connection_that_has_the_slot_now() {
    let fake = Fake::new();
    let mut side = Side::alone(1, &fake, |config| config.handshake_ticks = 2);
    // The node accepts and says nothing.
    let silent = fake.accept(&mut side);
    side.until("the connection is made", |side| side.links.len() == 1);
    let old = side.numbers()[0];
    // No completion is reaped from here on: the handshake is overdue, the
    // connection is closed with its receive in the kernel, and the node is
    // dialled again in the same slot.
    while side.peers.draining() == 0 {
        side.tick();
    }
    side.finish();
    assert_eq!(side.downs(), [Why::Silent]);
    let new = side.numbers()[0];
    assert_eq!(slot_of(new), slot_of(old));
    assert_eq!(new >> 32, (old >> 32) + 1, "the next generation");
    assert_eq!(side.peers.stats().late_completions, 0);

    // Now the end of the old receive arrives, and the new connection is
    // made.
    let stream = fake.accept(&mut side);
    side.until("the old connection is released", |side| {
        side.peers.draining() == 0
    });
    assert!(side.peers.stats().late_completions >= 1);
    assert_eq!(side.numbers(), [new]);
    let mut bytes = fake.hello_bytes();
    bytes.extend_from_slice(&frame(1, 20_000));
    write_all(&stream, &mut side, &bytes);
    side.until("the frame arrives", |side| {
        side.shard.stats().frames_refused == 1
    });
    assert_eq!(side.ups(), [new]);
    assert_eq!(side.downs().len(), 1);
    drop(silent);

    // The same on the side that accepts: a connection is refused and the
    // next one is accepted into its slot in one batch of completions.
    let fake = Fake::node(1, 2);
    let mut side = Side::alone(2, &fake, |_| {});
    let bad = Fake::connect(&side);
    side.until("the connection is accepted", |side| side.links.len() == 1);
    let old = side.numbers()[0];
    (&bad).write_all(&[0x55; HELLO_LEN]).unwrap();
    let good = Fake::connect(&side);
    side.until("the second connection is accepted", |side| {
        side.peers.stats().accepted == 2 && side.peers.stats().closed == 1
    });
    side.until("the old connection is released", |side| {
        side.peers.draining() == 0
    });
    let new = side.numbers()[0];
    assert_eq!(side.numbers().len(), 1);
    if slot_of(new) == slot_of(old) {
        assert_ne!(new, old);
        assert!(side.peers.stats().late_completions >= 1);
    }
    let mut bytes = fake.hello_bytes();
    bytes.extend_from_slice(&frame(1, 20_000));
    write_all(&good, &mut side, &bytes);
    side.until("the frame arrives", |side| {
        side.shard.stats().frames_refused == 1
    });
    assert_eq!(side.ups(), [new]);
    assert!(matches!(
        side.downs()[..],
        [Why::Link(LinkError::Inbound(_))]
    ));
}

/// A connection that is accepted while the table is full is closed, and a
/// newer connection of a node replaces its older one.
#[test]
fn connections_beyond_the_limit_are_turned_away_and_older_ones_replaced() {
    let fake = Fake::node(1, 2);
    let mut side = Side::alone(2, &fake, |config| config.max_connections = 2);
    let first = Fake::connect(&side);
    let second = Fake::connect(&side);
    side.until("two are accepted", |side| side.peers.connections() == 2);
    let third = Fake::connect(&side);
    side.until("the third is turned away", |side| {
        side.peers.stats().turned_away == 1
    });
    let mut inbound = Inbound::new();
    side.until("the third sees the end", |_| {
        !read_some(&third, &mut inbound)
    });
    assert_eq!(side.peers.connections(), 2);

    write_all(&first, &mut side, &fake.hello_bytes());
    side.until("the first is up", |side| side.ups().len() == 1);
    write_all(&second, &mut side, &fake.hello_bytes());
    side.until("the second is up", |side| side.ups().len() == 2);
    assert_eq!(side.downs(), [Why::Replaced]);
    assert_eq!(side.peers.connections(), 1);
    assert_eq!(side.numbers(), [side.ups()[1]]);
    // Frames for the node leave on the connection that is left.
    side.send_frames(1, frame(7, 100));
    let mut inbound = Inbound::new();
    side.until("the frame arrives", |_| {
        read_some(&second, &mut inbound);
        inbound.buffered() > HELLO_LEN
    });
    side.until("the first sees the end", |_| {
        !read_some(&first, &mut Inbound::new())
    });
}

/// Dropping the transport while the kernel holds a send of it gives up the
/// buffer instead of freeing it.
#[test]
fn a_send_in_flight_outlives_the_transport() {
    let fake = Fake::new();
    let mut side = Side::alone(1, &fake, |_| {});
    let stream = fake.accept(&mut side);
    write_all(&stream, &mut side, &fake.hello_bytes());
    side.until("the handshake is accepted", |side| side.peers.connected(2));
    // More than the sockets hold: the send waits in the kernel.
    let mut sent = 0;
    side.until("a send waits", |side| {
        side.send_frames(2, frame(sent, 1 << 20));
        sent += 1;
        side.poll();
        let conn = side.peers.conns().next().unwrap();
        conn.send_in_flight && conn.out.len() > 1 << 20
    });
    let conn = side.peers.slots[0].conn.as_mut().unwrap();
    let (address, len) = (conn.sending.as_ptr(), conn.sending.len());
    conn.leak_in_flight();
    assert!(conn.sending.is_empty() && conn.sending.capacity() == 0);
    // The bytes are where they were for the kernel to read.
    // SAFETY: the buffer was leaked just now, so it is allocated, and it
    // was initialised when it was filled.
    let leaked = unsafe { std::slice::from_raw_parts(address, len) };
    assert_eq!(&leaked[..4], &frame(0, 1 << 20)[..4]);
    let Side { peers, ring, .. } = side;
    drop(peers);
    drop(ring);
    drop(stream);
}

/// A tiny generator, so that a run can be repeated from its seed.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }
}

fn env_number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().expect("a number"))
}

/// Three nodes with two threads each write while connections are cut at
/// random, on either end, with whatever is in them. In the end every node
/// has executed the same requests, every acknowledged one among them, and
/// nothing is left over.
///
/// `SHARDCOREDB_PEER_SOAK_SECONDS` sets the duration (default 5) and
/// `SHARDCOREDB_PEER_SOAK_SEED` the seed.
#[test]
fn soak_under_random_connection_kills() {
    const SHARDS: usize = 2;
    const LARGE_WRITES: u64 = 150;
    let seconds = env_number("SHARDCOREDB_PEER_SOAK_SECONDS", 5);
    let seed = env_number("SHARDCOREDB_PEER_SOAK_SEED", 0x5eed_cafe);
    let mut random = Random(seed | 1);
    let tune = |_: u64, _: &mut ShardConfig, transport: &mut Config| {
        transport.max_unsent = 512 * 1024;
    };
    // Few and small receive buffers, so that a message takes several
    // completions and a buffer that was not given back would soon be
    // missed.
    let mut cluster = Cluster::new(&[SHARDS as u32; 3], (8, 4096), &tune);

    let mut written: Vec<Vec<(usize, u64)>> = vec![Vec::new(); SHARDS];
    let mut large = [0; SHARDS];
    let (mut kills, mut kills_with_output) = (0u64, 0u64);
    let mut most_unsent = 0;
    let begun = Instant::now();
    while begun.elapsed() < Duration::from_secs(seconds) {
        cluster.round();
        thread::sleep(Duration::from_micros(200));
        for (shard, written) in written.iter_mut().enumerate() {
            if random.below(8) != 0 {
                continue;
            }
            let len = if large[shard] < LARGE_WRITES && random.below(16) == 0 {
                large[shard] += 1;
                16_000 + random.below(80_000) as usize
            } else {
                8 + random.below(400) as usize
            };
            written.extend(cluster.write(shard, len));
        }
        if random.below(120) == 0 {
            let sides: Vec<&mut Side> = cluster.sides().collect();
            let side = &sides[random.below(sides.len() as u64) as usize];
            let conns: Vec<&Conn> = side.peers.conns().collect();
            if !conns.is_empty() {
                let conn = conns[random.below(conns.len() as u64) as usize];
                kills += 1;
                kills_with_output += u64::from(conn.unsent() > 0);
                // It may be gone already: the other end was cut a moment
                // ago and the completion that says so is not reaped.
                let _ = conn.socket.shutdown(Shutdown::Both);
            }
        }
        for side in cluster.sides() {
            let unsent: usize = side.peers.conns().map(Conn::unsent).max().unwrap_or(0);
            most_unsent = most_unsent.max(unsent);
        }
    }

    // Quiet again: one more write per shard goes through, and everything
    // settles.
    let mut total = 0;
    for (shard, written) in written.iter().enumerate() {
        let last = cluster.commit(shard, 64);
        let mut acked = Vec::new();
        for (node, id) in written {
            if cluster.nodes[*node][shard].acked.contains(&(*id as u32)) {
                acked.push(*id);
            }
        }
        acked.push(last);
        cluster.converge(shard, &acked);
        let store = &cluster.nodes[0][shard].store;
        let mut ids = store.clone();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), store.len(), "a request was executed twice");
        total += acked.len();
    }
    cluster.until(
        "the nodes are connected and nothing is left over",
        |cluster| {
            cluster.sides().all(|side| {
                side.peers.connections() == 2
                    && side.peers.draining() == 0
                    && side.links.len() == 2
                    && side.peers.connected(1) as usize
                        + side.peers.connected(2) as usize
                        + side.peers.connected(3) as usize
                        == 2
            })
        },
    );
    let mut sum = Stats::default();
    for side in cluster.sides() {
        let stats = side.peers.stats();
        sum.late_completions += stats.late_completions;
        sum.closed += stats.closed;
        sum.dialled += stats.dialled;
        sum.frames_dropped += stats.frames_dropped;
        sum.out_of_buffers += stats.out_of_buffers;
        sum.bytes_received += stats.bytes_received;
    }
    // A batch is not refused while the output is empty, so the output can
    // be one batch longer than the bound: here a message of 1 MiB at most.
    assert!(most_unsent <= 512 * 1024 + (2 << 20), "{most_unsent}");
    assert!(kills == 0 || sum.closed >= kills, "{kills} kills, {sum:?}");
    assert!(seconds < 5 || kills > 0);
    println!(
        "peer soak: {seconds} s, seed {seed:#x}, {} rounds, {total} acknowledged writes, \
         {kills} connections cut ({kills_with_output} with unsent output), {} closed, {} \
         dialled, {} late completions, {} frames dropped, {} receives out of buffers, {} MiB \
         received, most unsent output {most_unsent} bytes",
        cluster.round,
        sum.closed,
        sum.dialled,
        sum.late_completions,
        sum.frames_dropped,
        sum.out_of_buffers,
        sum.bytes_received >> 20,
    );
}

/// The node with the higher id leaves the connection to the other, and
/// makes it itself when the other has not for long: a node that was
/// removed while it was away is dialled by nobody, and has to ask.
#[test]
fn a_node_that_nobody_connects_to_connects_itself() {
    let fake = Fake::node(1, 2);
    let mut side = Side::alone(2, &fake, |config| config.fallback_ticks = 20);
    // 10 ticks.
    for _ in 0..20 {
        side.step();
    }
    assert_eq!(side.peers.stats().dialled, 0);
    assert!(fake.listener.accept().is_err());

    let stream = fake.accept(&mut side);
    assert_eq!(side.peers.stats().dialled, 1);
    write_all(&stream, &mut side, &fake.hello_bytes());
    side.until("the handshake is accepted", |side| side.peers.connected(1));
    // Connected, it has nothing to ask.
    for _ in 0..100 {
        side.step();
    }
    assert_eq!(side.peers.stats().dialled, 1);

    // And it never does where it is told not to.
    let fake = Fake::node(1, 2);
    let mut side = Side::alone(2, &fake, |config| config.fallback_ticks = 0);
    for _ in 0..200 {
        side.step();
    }
    assert_eq!(side.peers.stats().dialled, 0);
}

/// A node that is added is dialled from then on, and one that is removed
/// no longer.
#[test]
fn nodes_are_added_and_removed_while_the_transport_runs() {
    let fake = Fake::new();
    let mut side = Side::alone(1, &fake, |_| {});
    let stream = fake.accept(&mut side);
    write_all(&stream, &mut side, &fake.hello_bytes());
    side.until("the handshake is accepted", |side| side.peers.connected(2));
    assert_eq!(side.peers.remotes(), [fake.remote()]);

    let third = Fake::node(3, 1);
    side.peers.add_remote(third.remote());
    // Said twice, it is one node.
    side.peers.add_remote(third.remote());
    assert_eq!(side.peers.remotes(), [fake.remote(), third.remote()]);
    let before = side.peers.stats().dialled;
    let dialled = third.accept(&mut side);
    assert_eq!(side.peers.stats().dialled, before + 1);

    // Removed before its handshake arrived: the connection is given up,
    // and no other is made.
    side.peers.remove_remote(&mut side.links, 3);
    assert_eq!(side.peers.remotes(), [fake.remote()]);
    side.until("the connection is given up", |side| {
        side.downs().contains(&Why::Removed)
    });
    for _ in 0..100 {
        side.step();
    }
    assert!(third.listener.accept().is_err());
    assert_eq!(side.peers.stats().dialled, before + 1);
    drop(dialled);
    // The other node is where it was.
    assert!(side.peers.connected(2));
    // A node that is not known is not removed.
    side.peers.remove_remote(&mut side.links, 9);
    assert_eq!(side.peers.remotes(), [fake.remote()]);
}

/// A connection that is to be closed behind what it was sent delivers
/// that first.
#[test]
fn a_connection_is_closed_once_what_it_was_sent_has_left() {
    const FRAME: usize = 200_000;
    let fake = Fake::new();
    let mut side = Side::alone(1, &fake, |_| {});
    let stream = fake.accept(&mut side);
    write_all(&stream, &mut side, &fake.hello_bytes());
    side.until("the handshake is accepted", |side| side.peers.connected(2));
    let connection = *side.ups().last().unwrap();

    side.send_frames(2, frame(7, FRAME));
    side.peers.close_when_sent(&mut side.links, connection);
    assert!(side.peers.connected(2), "the frame has not left yet");

    let mut inbound = Inbound::new();
    let mut arrived = Vec::new();
    let mut open = true;
    side.until("the connection is closed behind the frame", |_| {
        open = open && read_some(&stream, &mut inbound);
        loop {
            match inbound.next_event().unwrap() {
                Some(Wire::Hello(hello)) => assert_eq!(hello.node, 1),
                Some(Wire::Frame(frame))
                    if matches!(frame.kind, FrameKind::Founding | FrameKind::Members) => {}
                Some(Wire::Frame(frame)) => {
                    assert_eq!(frame.payload.len(), FRAME);
                    let id = frame.payload.first_chunk::<8>().unwrap();
                    arrived.push(u64::from_le_bytes(*id));
                }
                None => break,
            }
        }
        !open
    });
    assert_eq!(arrived, [7]);
    assert!(side.downs().contains(&Why::Removed), "{:?}", side.downs());

    // With nothing to send, it is closed at once.
    let stream = fake.accept(&mut side);
    write_all(&stream, &mut side, &fake.hello_bytes());
    side.until("the handshake is accepted", |side| side.peers.connected(2));
    let connection = *side.ups().last().unwrap();
    side.until("its own handshake has left", |side| {
        side.peers.conns().all(|conn| conn.unsent() == 0)
    });
    let before = side.downs().len();
    side.peers.close_when_sent(&mut side.links, connection);
    side.step();
    assert_eq!(side.downs()[before..], [Why::Removed]);
}

/// The other end is told that a connection is closed, behind what it was
/// sent, also if something else still holds the socket. The kernel can: a
/// request that has completed may keep it for as long as the ring has
/// nothing more to do. Receives are held here, so that no request is left
/// that closing would have to end.
#[test]
fn the_other_end_is_told_of_a_close_while_the_socket_is_still_held() {
    const FRAME: usize = 50_000;
    let fake = Fake::new();
    let mut side = Side::alone(1, &fake, |_| {});
    let stream = fake.accept(&mut side);
    write_all(&stream, &mut side, &fake.hello_bytes());
    side.until("the handshake is accepted", |side| side.peers.connected(2));
    let connection = *side.ups().last().unwrap();
    side.peers.hold(&mut side.ring, true).unwrap();
    side.send_frames(2, frame(7, FRAME));
    side.until("no request is left in the kernel", |side| {
        side.peers.conns().all(|conn| !conn.busy())
    });
    let conn = side.peers.conns().next().unwrap();
    let held = conn.socket.try_clone().unwrap();
    side.peers.close_when_sent(&mut side.links, connection);
    assert_eq!(side.peers.draining(), 0);
    side.step();
    assert_eq!(side.downs(), [Why::Removed]);

    let mut inbound = Inbound::new();
    side.until("the end of the stream arrives", |_| {
        !read_some(&stream, &mut inbound)
    });
    let mut arrived = Vec::new();
    while let Some(wire) = inbound.next_event().unwrap() {
        if let Wire::Frame(frame) = wire
            && frame.kind == FrameKind::Message
        {
            arrived.push(frame.payload.len());
        }
    }
    assert_eq!(arrived, [FRAME]);
    drop(held);
}

/// A node that is known is dialled where it was last said to be, and
/// that is what `remotes` says: the owner compares with it to decide
/// which of two addresses of a node comes next.
#[test]
fn remotes_names_the_address_a_known_node_is_dialled_at() {
    let fake = Fake::new();
    let mut side = Side::alone(1, &fake, |_| {});
    assert_eq!(side.peers.remotes(), [fake.remote()]);
    // Node 2 at another address: its entry in --peers.
    let moved = Fake::node(2, 1);
    assert_ne!(moved.remote(), fake.remote());
    side.peers.add_remote(moved.remote());
    assert_eq!(side.peers.remotes(), [moved.remote()]);
    // And back, as the owner does while neither answers.
    side.peers.add_remote(fake.remote());
    assert_eq!(side.peers.remotes(), [fake.remote()]);
}
