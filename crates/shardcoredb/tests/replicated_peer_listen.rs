//! Three replicated nodes that are not reached where they listen: real
//! server processes on one host, each started with `--peer-listen`, and
//! between them forwarders at the ports `--peers` names.
//!
//! Every node is given the same `--peers`. What it names for a node is a
//! port of this test, which passes a connection on to where the node
//! listens, as a proxy or the port mapping of a container would. So a
//! node that listened where `--peers` names it could not start (the port
//! is taken), and one that connected to another node at any other address
//! than that of `--peers` would bypass the forwarders, which count what
//! goes through them.
#![cfg(all(target_os = "linux", feature = "replication"))]

mod common;

use std::io::{self, BufRead, BufReader, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{Server, TempDir, first_start_args, try_info_text};
use common::script::request;

const THREADS: usize = 2;
const NODES: usize = 3;
/// Length of a tick in the tests, in milliseconds.
const TICK_MS: &str = "20";
/// How long anything that depends on an election may take.
const SETTLE: Duration = Duration::from_secs(60);

/// Ticks without a leader after which a node asks for votes: a second, so
/// that a leader that misses ticks on a busy machine keeps its place.
/// `SHARDCOREDB_TEST_ELECTION_TICKS` says another number.
fn election_ticks() -> String {
    std::env::var("SHARDCOREDB_TEST_ELECTION_TICKS").unwrap_or_else(|_| "50".to_owned())
}
/// Ports between the peer port ranges of two nodes.
const PORT_STRIDE: u16 = 4;

/// The first of `count` consecutive ports that are free now, below the
/// range from which the kernel gives a port to whoever asks for any; each
/// call gets a range of its own.
fn free_ports(count: u16) -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    const RANGES: u16 = 4096;
    loop {
        let slot = NEXT.fetch_add(1, Ordering::Relaxed);
        // Another test binary that runs at the same time begins elsewhere.
        let range = (std::process::id() as u16)
            .wrapping_mul(61)
            .wrapping_add(slot)
            % RANGES;
        let port = 10_000 + range * count;
        let all: Vec<_> = (port..port + count)
            .map(|port| TcpListener::bind(("127.0.0.1", port)))
            .collect();
        if all.iter().all(Result::is_ok) {
            return port;
        }
    }
}

/// What stands at the ports a node is reached at: every connection is
/// passed on to the port the node listens on, which can change.
struct Forwarder {
    /// The first port of the node's range in `--peers`.
    announced: u16,
    /// The first port the node listens on.
    listens: Arc<AtomicU16>,
    /// Connections passed on.
    passed: Arc<AtomicUsize>,
}

impl Forwarder {
    fn new() -> Self {
        let forwarder = Self {
            announced: free_ports(PORT_STRIDE),
            listens: Arc::new(AtomicU16::new(0)),
            passed: Arc::default(),
        };
        for thread in 0..THREADS as u16 {
            let listener = TcpListener::bind(("127.0.0.1", forwarder.announced + thread)).unwrap();
            let (listens, passed) = (forwarder.listens.clone(), forwarder.passed.clone());
            // Until the test process ends.
            thread::spawn(move || {
                for from in listener.incoming().flatten() {
                    let port = listens.load(Ordering::Relaxed) + thread;
                    let Ok(to) = TcpStream::connect(("127.0.0.1", port)) else {
                        continue;
                    };
                    passed.fetch_add(1, Ordering::Relaxed);
                    pass(&from, &to);
                    pass(&to, &from);
                }
            });
        }
        forwarder
    }
}

/// Copies what arrives on `from` to `to` until either ends, then ends
/// both.
fn pass(from: &TcpStream, to: &TcpStream) {
    let (Ok(mut from), Ok(mut to)) = (from.try_clone(), to.try_clone()) else {
        return;
    };
    thread::spawn(move || {
        let _ = io::copy(&mut from, &mut to);
        let _ = from.shutdown(Shutdown::Both);
        let _ = to.shutdown(Shutdown::Both);
    });
}

struct Cluster {
    dirs: Vec<TempDir>,
    forwarders: Vec<Forwarder>,
    nodes: Vec<Option<Server>>,
}

impl Cluster {
    fn new() -> Self {
        Self {
            dirs: (0..NODES).map(|_| TempDir::new("peer-listen")).collect(),
            forwarders: (0..NODES).map(|_| Forwarder::new()).collect(),
            nodes: (0..NODES).map(|_| None).collect(),
        }
    }

    fn data(&self, node: u64) -> PathBuf {
        self.dirs[node as usize - 1].path().join("data")
    }

    fn log(&self, node: u64) -> PathBuf {
        self.dirs[node as usize - 1].path().join("server.log")
    }

    fn logged(&self, node: u64) -> String {
        std::fs::read_to_string(self.log(node)).unwrap_or_default()
    }

    /// The same on every node: where the forwarders stand.
    fn peers(&self) -> String {
        let peers: Vec<String> = (self.forwarders.iter().enumerate())
            .map(|(at, forwarder)| format!("{}=127.0.0.1:{}", at + 1, forwarder.announced))
            .collect();
        peers.join(",")
    }

    /// Starts `node`, which listens on ports that it did not have before
    /// and that nobody else is told. `false`: io_uring is not available.
    fn start(&mut self, node: u64) -> bool {
        let at = node as usize - 1;
        let listens = free_ports(PORT_STRIDE);
        self.forwarders[at]
            .listens
            .store(listens, Ordering::Relaxed);
        let (peers, id) = (self.peers(), node.to_string());
        let (data, threads) = (self.data(node), THREADS.to_string());
        let listen = format!("127.0.0.1:{listens}");
        let election = election_ticks();
        let mut args = vec![
            "--peers",
            &peers,
            "--peer-listen",
            &listen,
            "--node-id",
            &id,
        ];
        args.extend(["--data-dir", data.to_str().unwrap(), "--cluster-id", "7"]);
        args.extend(["--threads", &threads, "--raft-tick-ms", TICK_MS]);
        args.extend(["--raft-election-ticks", &election]);
        args.extend(first_start_args(&data));
        let server = Server::start_logging_with(&args, &[], &self.log(node))
            .unwrap_or_else(|status| panic!("node {node}: {status}: {}", self.logged(node)));
        let Some(server) = server else {
            return false;
        };
        self.nodes[at] = Some(server);
        let said = format!("--peer-listen: the node listens for the other nodes on {listen} ");
        assert!(self.logged(node).contains(&said), "{}", self.logged(node));
        true
    }

    fn kill(&mut self, node: u64) {
        let server = self.nodes[node as usize - 1].take();
        server.expect("a running node").stop(libc::SIGKILL);
    }

    fn addr(&self, node: u64) -> SocketAddr {
        self.nodes[node as usize - 1].as_ref().unwrap().addr
    }

    /// The `# Replication` section of `INFO` on `node`, if it runs.
    fn info(&self, node: u64) -> Option<String> {
        let server = self.nodes[node as usize - 1].as_ref()?;
        let mut stream = TcpStream::connect(server.addr).ok()?;
        let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
        // A node that ends while it is asked says nothing.
        try_info_text(&mut stream, "replication").ok()
    }

    /// The node that serves every shard. Waits for there to be one.
    #[track_caller]
    fn leader(&self) -> u64 {
        let served = format!("shards_served:{THREADS}");
        let deadline = Instant::now() + SETTLE;
        loop {
            for node in 1..=NODES as u64 {
                let text = self.info(node).unwrap_or_default();
                let says = |line: &str| text.lines().any(|said| said == line);
                if says("ready:1") && says(&served) {
                    return node;
                }
            }
            assert!(Instant::now() < deadline, "no node leads every shard");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Waits until every shard of `node` is connected to `others` other
    /// nodes and has executed what `leader` has committed.
    #[track_caller]
    fn joined(&self, node: u64, leader: u64, others: usize) {
        let field = |node: u64, shard: usize, field: &str| -> Option<u64> {
            let text = self.info(node)?;
            let line =
                (text.lines()).find_map(|line| line.strip_prefix(&format!("shard_{shard}:")))?;
            let value = line
                .split(',')
                .find_map(|part| part.strip_prefix(field)?.strip_prefix('='))?;
            value.parse().ok()
        };
        let deadline = Instant::now() + SETTLE;
        for shard in 0..THREADS {
            loop {
                let commit = field(leader, shard, "commit").unwrap_or(0);
                let applied = field(node, shard, "applied").unwrap_or(0);
                let connected = field(node, shard, "peers_connected");
                if commit > 0 && applied >= commit && connected == Some(others as u64) {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "shard {shard} of node {node}: applied {applied} of {commit}, connected to \
                     {connected:?} of {others}"
                );
                thread::sleep(Duration::from_millis(20));
            }
        }
    }

    /// One command on `node`, answered with one line.
    #[track_caller]
    fn call(&self, node: u64, args: &[&str]) -> String {
        let mut stream = TcpStream::connect(self.addr(node)).expect("connect to the node");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let args: Vec<&[u8]> = args.iter().map(|arg| arg.as_bytes()).collect();
        stream.write_all(&request(&args)).unwrap();
        let mut reader = BufReader::new(stream);
        let mut reply = String::new();
        reader.read_line(&mut reply).unwrap();
        if reply.starts_with('$') {
            reply.clear();
            reader.read_line(&mut reply).unwrap();
        }
        reply.trim_end().to_owned()
    }

    /// The reply to a command of the node that leads. A node that says it
    /// does not lead, which a leader on a busy machine can come to, is
    /// not the one: the command is sent again to the node that leads then.
    #[track_caller]
    fn served(&self, args: &[&str]) -> String {
        let deadline = Instant::now() + SETTLE;
        loop {
            let reply = self.call(self.leader(), args);
            if !reply.starts_with("-READONLY") && !reply.starts_with("-TRYAGAIN") {
                return reply;
            }
            assert!(Instant::now() < deadline, "{args:?}: {reply}");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Connections that the forwarders have passed on to `node`.
    fn passed(&self, node: u64) -> usize {
        self.forwarders[node as usize - 1]
            .passed
            .load(Ordering::Relaxed)
    }
}

#[test]
fn nodes_that_listen_elsewhere_are_reached_where_peers_names_them() {
    let mut cluster = Cluster::new();
    if !(1..=NODES as u64).all(|node| cluster.start(node)) {
        return;
    }
    let first = cluster.leader();
    for node in 1..=NODES as u64 {
        cluster.joined(node, first, NODES - 1);
    }
    // A connection between two nodes is made by the one with the lower
    // id, to where --peers names the other: through a forwarder, per
    // thread.
    assert!(cluster.passed(2) >= THREADS, "{}", cluster.passed(2));
    assert!(cluster.passed(3) >= 2 * THREADS, "{}", cluster.passed(3));

    for i in 0..50 {
        let reply = cluster.served(&["SET", &format!("key:{i}"), &format!("value:{i}")]);
        assert_eq!(reply, "+OK", "SET key:{i}");
    }

    // The node that leads goes; one of the others leads and has every
    // write.
    let first = cluster.leader();
    cluster.kill(first);
    for i in 0..50 {
        let reply = cluster.served(&["GET", &format!("key:{i}")]);
        assert_eq!(reply, format!("value:{i}"), "GET key:{i}");
    }
    assert_eq!(cluster.served(&["SET", "later", "x"]), "+OK");

    // It comes back and listens on other ports than before: where it
    // listens is its own business, and may change between starts. It is
    // reached where --peers has named it all along.
    let before = cluster.passed(first);
    assert!(cluster.start(first));
    let leader = cluster.leader();
    for node in 1..=NODES as u64 {
        cluster.joined(node, leader, NODES - 1);
    }
    if first != 1 {
        assert!(cluster.passed(first) > before, "nobody reached the node");
    }
    assert_eq!(cluster.served(&["GET", "later"]), "x");
}
