//! Three replicated nodes: real server processes on one host that name
//! each other in `--peers` and talk over their peer ports.
//!
//! What these tests are about is what a client sees of a cluster:
//!
//! * what was written on the leader is there on the node that leads after
//!   the leader was killed, and a node that was down gets what it missed
//!   from the logs of the others;
//! * a node that does not lead says which node does (`-READONLY`), and a
//!   node that knows no leader says to try again (`-TRYAGAIN`), for a
//!   command on several shards as a whole;
//! * `HELLO` and `INFO` say what the node is;
//! * a node that is set up differently (another number of threads, another
//!   cluster id) is refused by the others, which say why, and stops;
//! * keys expire on every node by the time of the log, also on a cluster
//!   that gets no commands, and a node that takes over holds the same;
//! * a full leader refuses writes with `-OOM`, and what it acknowledged is
//!   on the node that leads after it, which is as full.
//!
//! The ticks are shortened so that elections take fractions of a second.
#![cfg(all(target_os = "linux", feature = "replication"))]

mod common;

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::atomic::{AtomicI64, AtomicU16, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{Server, TempDir, first_start_args, info_text};
use common::script::request;
use shardcoredb::dispatch::shard_of;

const THREADS: usize = 2;
/// Length of a tick in the tests, in milliseconds.
const TICK_MS: &str = "20";
/// How long anything that depends on an election may take.
const SETTLE: Duration = Duration::from_secs(30);
/// Ports between the peer port ranges of two nodes: room for a node that
/// is started with more threads than the others.
const PORT_STRIDE: u16 = 4;

/// A reply, as far as these tests look at replies.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<String>),
    Array(usize),
}

struct Client {
    stream: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Client {
    fn new(addr: SocketAddr) -> io::Result<Self> {
        let stream = TcpStream::connect(addr)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;
        stream.set_nodelay(true)?;
        let reader = BufReader::new(stream.try_clone()?);
        Ok(Self { stream, reader })
    }

    fn reply(&mut self) -> io::Result<Reply> {
        let mut line = String::new();
        self.reader.read_line(&mut line)?;
        if !line.ends_with("\r\n") {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        line.truncate(line.len() - 2);
        let rest = line.get(1..).unwrap_or_default().to_owned();
        Ok(match line.as_bytes().first() {
            Some(b'+') => Reply::Simple(rest),
            Some(b'-') => Reply::Error(rest),
            Some(b':') => Reply::Integer(rest.parse().expect("an integer")),
            Some(b'*') => Reply::Array(rest.parse().expect("a length")),
            Some(b'$') if rest == "-1" => Reply::Bulk(None),
            Some(b'$') => {
                let mut value = vec![0; rest.parse::<usize>().expect("a length") + 2];
                self.reader.read_exact(&mut value)?;
                value.truncate(value.len() - 2);
                Reply::Bulk(Some(String::from_utf8(value).expect("text")))
            }
            _ => panic!("unexpected reply {line:?}"),
        })
    }

    /// The reply to a command, or the error that ended the connection.
    fn try_call(&mut self, args: &[&str]) -> io::Result<Reply> {
        let args: Vec<&[u8]> = args.iter().map(|arg| arg.as_bytes()).collect();
        self.stream.write_all(&request(&args))?;
        self.reply()
    }

    #[track_caller]
    fn call(&mut self, args: &[&str]) -> Reply {
        self.try_call(args).expect("a reply")
    }

    /// The fields of the reply to `HELLO`, which are text or integers, as
    /// text.
    #[track_caller]
    fn hello(&mut self) -> Vec<(String, String)> {
        let Reply::Array(len) = self.call(&["HELLO"]) else {
            panic!("HELLO is answered with a map");
        };
        let mut fields = Vec::new();
        for _ in 0..len / 2 {
            let Reply::Bulk(Some(name)) = self.reply().unwrap() else {
                panic!("a field has a name");
            };
            let value = match self.reply().unwrap() {
                Reply::Bulk(Some(text)) => text,
                Reply::Integer(n) => n.to_string(),
                Reply::Array(0) => String::new(),
                other => panic!("{name}: {other:?}"),
            };
            fields.push((name, value));
        }
        fields
    }
}

fn ok() -> Reply {
    Reply::Simple("OK".to_owned())
}

/// Keys that between them are in every shard of a server with [`THREADS`]
/// threads, as `MSET` takes them.
fn probe() -> Vec<String> {
    let mut args = vec!["MSET".to_owned()];
    for i in 0..16 {
        args.push(format!("probe:{i}"));
        args.push("x".to_owned());
    }
    args
}

/// The first of `count` consecutive ports that are free now. They are
/// taken below the range from which the kernel gives a port to whoever
/// asks for any (the servers of the tests that run at the same time, and
/// every connection they make), so that none of those takes one between
/// here and the start of the node; each call gets a range of its own.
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

/// The nodes of a cluster, which are numbered from 1.
struct Cluster {
    dirs: Vec<TempDir>,
    ports: Vec<u16>,
    nodes: Vec<Option<Server>>,
    /// A node whose data directory is not a node's yet is told that the
    /// cluster is new, as at the first start of one.
    tell_new: bool,
}

impl Cluster {
    /// Chooses the ports and directories of `nodes` nodes and starts none.
    fn new(name: &str, nodes: usize) -> Self {
        Self {
            dirs: (0..nodes).map(|_| TempDir::new(name)).collect(),
            ports: (0..nodes).map(|_| free_ports(PORT_STRIDE)).collect(),
            nodes: (0..nodes).map(|_| None).collect(),
            tell_new: true,
        }
    }

    /// The data directory of `node`.
    fn data(&self, node: u64) -> PathBuf {
        self.dirs[node as usize - 1].path().join("data")
    }

    fn peers(&self) -> String {
        let peers: Vec<String> = (self.ports.iter().enumerate())
            .map(|(at, port)| format!("{}=127.0.0.1:{port}", at + 1))
            .collect();
        peers.join(",")
    }

    fn log(&self, node: u64) -> PathBuf {
        self.dirs[node as usize - 1].path().join("server.log")
    }

    /// What node `node` has written to its error output since it was last
    /// started.
    fn logged(&self, node: u64) -> String {
        std::fs::read_to_string(self.log(node)).unwrap_or_default()
    }

    /// Starts node `node` with the options of the cluster, then `more`,
    /// which can say an option again. `false`: io_uring is not available.
    fn start_with(&mut self, node: u64, more: &[&str]) -> bool {
        self.try_start_with(node, more).unwrap_or_else(|status| {
            let said = self.logged(node);
            panic!("node {node} failed to start: {status}: {said}")
        })
    }

    /// As [`start_with`](Self::start_with); `Err` with how it ended if the
    /// node ends before it has said where it listens.
    fn try_start_with(&mut self, node: u64, more: &[&str]) -> Result<bool, ExitStatus> {
        let at = node as usize - 1;
        let (peers, id) = (self.peers(), node.to_string());
        let data = self.data(node);
        let threads = THREADS.to_string();
        let option = |name: &str, value: &'_ str| -> Vec<String> {
            if more.contains(&name) {
                Vec::new()
            } else {
                vec![name.to_owned(), value.to_owned()]
            }
        };
        let mut args = vec!["--peers".to_owned(), peers];
        args.extend(["--node-id".to_owned(), id]);
        args.extend(["--data-dir".to_owned(), data.to_str().unwrap().to_owned()]);
        args.extend(option("--cluster-id", "7"));
        args.extend(option("--threads", &threads));
        args.extend(option("--raft-tick-ms", TICK_MS));
        if self.tell_new && !more.contains(&"--cluster-state") {
            args.extend(first_start_args(&data).iter().map(|arg| (*arg).to_owned()));
        }
        args.extend(more.iter().map(|arg| (*arg).to_owned()));
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let Some(server) = Server::start_logging_with(&args, &[], &self.log(node))? else {
            return Ok(false);
        };
        self.nodes[at] = Some(server);
        Ok(true)
    }

    /// Waits for `node` to end by itself, and returns how it did.
    fn exited(&mut self, node: u64) -> ExitStatus {
        let server = self.nodes[node as usize - 1]
            .take()
            .expect("a running node");
        server.exited()
    }

    fn signal(&self, node: u64, signal: i32) {
        let server = self.nodes[node as usize - 1].as_ref();
        server.expect("a running node").signal(signal);
    }

    /// Waits until `node` has executed what `leader` has committed, in
    /// every shard.
    #[track_caller]
    fn caught_up(&self, node: u64, leader: u64) {
        for shard in 0..THREADS {
            eventually("the node does not catch up", || {
                let commit = self.shard(leader, shard, "commit");
                commit > 0 && self.shard(node, shard, "applied") >= commit
            });
        }
    }

    fn start(&mut self, node: u64) -> bool {
        self.start_with(node, &[])
    }

    /// Starts every node. `None`: io_uring is not available.
    fn started(name: &str, nodes: u64) -> Option<Self> {
        let mut cluster = Self::new(name, nodes as usize);
        (1..=nodes)
            .all(|node| cluster.start(node))
            .then_some(cluster)
    }

    fn kill(&mut self, node: u64) {
        let server = self.nodes[node as usize - 1]
            .take()
            .expect("a running node");
        server.stop(libc::SIGKILL);
    }

    fn running(&self) -> impl Iterator<Item = u64> + '_ {
        (1..=self.nodes.len() as u64).filter(|node| self.nodes[*node as usize - 1].is_some())
    }

    fn addr(&self, node: u64) -> SocketAddr {
        self.nodes[node as usize - 1]
            .as_ref()
            .expect("a running node")
            .addr
    }

    #[track_caller]
    fn client(&self, node: u64) -> Client {
        Client::new(self.addr(node)).expect("connect to the node")
    }

    /// The node that serves every shard, by what the nodes say of
    /// themselves (`ready` and `shards_served` of `INFO replication`).
    /// Waits for there to be one.
    #[track_caller]
    fn leader(&self) -> u64 {
        let served = THREADS.to_string();
        let deadline = Instant::now() + SETTLE;
        loop {
            for node in self.running() {
                let Ok(mut stream) = TcpStream::connect(self.addr(node)) else {
                    continue;
                };
                let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
                let text = info_text(&mut stream, "replication");
                let says = |name: &str| {
                    text.lines()
                        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
                };
                if says("ready") == Some("1") && says("shards_served") == Some(served.as_str()) {
                    return node;
                }
            }
            assert!(Instant::now() < deadline, "no node leads every shard");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// One line of the `# Replication` section of `INFO` on `node`.
    #[track_caller]
    fn info(&self, node: u64, name: &str) -> String {
        let mut stream = self.nodes[node as usize - 1].as_ref().unwrap().connect();
        let text = info_text(&mut stream, "replication");
        text.lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
            .unwrap_or_else(|| panic!("no {name} in {text:?}"))
            .to_owned()
    }

    /// The value of `field` in the line of `shard` in `INFO` on `node`.
    #[track_caller]
    fn shard(&self, node: u64, shard: usize, field: &str) -> u64 {
        let line = self.info(node, &format!("shard_{shard}"));
        line.split(',')
            .find_map(|part| part.strip_prefix(field)?.strip_prefix('='))
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(|| panic!("no {field} in {line:?}"))
    }
}

/// Waits for `done` to hold.
#[track_caller]
fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + SETTLE;
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        thread::sleep(Duration::from_millis(20));
    }
}

/// Writes the keys `name:from..to` on `node`, each acknowledged, and adds
/// one to a counter for each.
#[track_caller]
fn write(cluster: &Cluster, node: u64, name: &str, keys: std::ops::Range<usize>) {
    let mut c = cluster.client(node);
    for i in keys {
        let (key, value) = (format!("{name}:{i}"), format!("value:{name}:{i}"));
        assert_eq!(c.call(&["SET", &key, &value]), ok(), "SET {key}");
        assert!(matches!(c.call(&["INCR", "counter"]), Reply::Integer(_)));
    }
}

/// Checks on `node` that the keys `name:0..count` hold what [`write`]
/// wrote.
#[track_caller]
fn check(cluster: &Cluster, node: u64, name: &str, count: usize) {
    let mut c = cluster.client(node);
    for i in 0..count {
        let key = format!("{name}:{i}");
        let expected = Reply::Bulk(Some(format!("value:{name}:{i}")));
        assert_eq!(c.call(&["GET", &key]), expected, "GET {key} on node {node}");
    }
}

#[test]
fn writes_survive_the_leader_and_a_restarted_node_catches_up() {
    let Some(mut cluster) = Cluster::started("failover", 3) else {
        return;
    };
    let first = cluster.leader();
    write(&cluster, first, "a", 0..150);
    check(&cluster, first, "a", 150);

    // The leader goes; one of the other two leads and has every write.
    cluster.kill(first);
    let second = cluster.leader();
    assert_ne!(second, first);
    check(&cluster, second, "a", 150);
    let mut c = cluster.client(second);
    assert_eq!(
        c.call(&["GET", "counter"]),
        Reply::Bulk(Some("150".to_owned()))
    );
    write(&cluster, second, "b", 0..150);

    // The third node goes as well: the leader is alone, and a write is
    // not acknowledged, for it could be lost.
    let third = (1..=3)
        .find(|node| *node != first && *node != second)
        .unwrap();
    cluster.kill(third);
    eventually("a node without a majority goes on serving", || {
        // A write it took before it noticed is never answered.
        let reply = Client::new(cluster.addr(second)).and_then(|mut c| c.try_call(&["GET", "a:1"]));
        matches!(reply, Ok(Reply::Error(error)) if error.starts_with("TRYAGAIN"))
    });

    // The first node comes back with the log it had when it was killed.
    // The two commit nothing before it holds what the leader holds, so a
    // write that is acknowledged now shows that it has caught up.
    assert!(cluster.start(first));
    let leader = cluster.leader();
    write(&cluster, leader, "c", 0..150);
    for shard in 0..THREADS {
        eventually("the restarted node does not catch up", || {
            let commit = cluster.shard(leader, shard, "commit");
            commit > 0 && cluster.shard(first, shard, "applied") >= commit
        });
    }

    // Now the node that was never down goes, and the third comes back
    // without the second and the third round of writes. Whichever of the
    // two leads, the restarted first node is where the writes come from.
    cluster.kill(second);
    assert!(cluster.start(third));
    let last = cluster.leader();
    for name in ["a", "b", "c"] {
        check(&cluster, last, name, 150);
    }
    let mut c = cluster.client(last);
    assert_eq!(
        c.call(&["GET", "counter"]),
        Reply::Bulk(Some("450".to_owned()))
    );
}

#[test]
fn a_node_that_does_not_lead_names_the_leader() {
    let Some(cluster) = Cluster::started("readonly", 3) else {
        return;
    };
    let leader = cluster.leader();
    write(&cluster, leader, "k", 0..20);
    let probe = probe();
    let probe: Vec<&str> = probe.iter().map(String::as_str).collect();
    let refusal = format!("READONLY Node {leader} leads the shard of the key");

    for node in (1..=3).filter(|node| *node != leader) {
        // The node hears of the leader of every shard within a heartbeat.
        eventually("a follower does not learn who leads", || {
            (0..THREADS).all(|shard| cluster.shard(node, shard, "leader") == leader)
        });
        let mut c = cluster.client(node);
        // Reads and writes, of one key and of keys in several shards: the
        // last as a whole, with nothing done for any of the keys.
        let refused: [&[&str]; 6] = [
            // A read of every shard.
            &["DBSIZE"],
            &["GET", "k:1"],
            &["SET", "k:1", "other"],
            &["MGET", "k:1", "k:2", "k:3", "k:4", "k:5", "k:6"],
            &["DEL", "k:1", "k:2", "k:3", "k:4", "k:5", "k:6"],
            &probe,
        ];
        for command in refused {
            match c.call(command) {
                Reply::Error(error) => assert!(error.starts_with(&refusal), "{command:?}: {error}"),
                other => panic!("{command:?} on a follower: {other:?}"),
            }
        }
        // What reads no store is answered by every node, and so is what
        // describes the node: it holds the keys the leader has written.
        assert_eq!(c.call(&["PING"]), Reply::Simple("PONG".to_owned()));
        assert!(matches!(c.call(&["DEBUG", "KEYS"]), Reply::Integer(_)));
        eventually("a follower does not report the keys it holds", || {
            keys(&mut c) == keys(&mut cluster.client(leader))
        });

        let hello = c.hello();
        let field = |name: &str| {
            let found = hello.iter().find(|(field, _)| field == name);
            found
                .unwrap_or_else(|| panic!("no {name} in {hello:?}"))
                .1
                .clone()
        };
        assert_eq!(field("role"), "replica");
        assert_eq!(field("node_id"), node.to_string());
        assert_eq!(field("leader_node_id"), leader.to_string());
        assert_eq!(cluster.info(node, "role"), "slave");
        assert_eq!(cluster.info(node, "leader_node_id"), leader.to_string());
        assert_eq!(cluster.info(node, "shards_served"), "0");
    }

    let mut c = cluster.client(leader);
    let hello = c.hello();
    assert!(
        hello.contains(&("role".to_owned(), "master".to_owned())),
        "{hello:?}"
    );
    assert!(hello.contains(&("leader_node_id".to_owned(), leader.to_string())));
    check(&cluster, leader, "k", 20);
    assert_eq!(cluster.info(leader, "role"), "master");
    assert_eq!(cluster.info(leader, "node_id"), leader.to_string());
    assert_eq!(cluster.info(leader, "cluster_nodes"), "3");
    assert_eq!(cluster.info(leader, "shards_led"), THREADS.to_string());
    assert_eq!(cluster.info(leader, "shards_served"), THREADS.to_string());
    assert_eq!(cluster.info(leader, "raft_frames_refused"), "0");
    for shard in 0..THREADS {
        eventually("the leader does not report its shards", || {
            let line = cluster.info(leader, &format!("shard_{shard}"));
            line.starts_with(&format!("role=leader,serving=1,leader={leader},"))
                && cluster.shard(leader, shard, "peers_connected") == 2
                && cluster.shard(leader, shard, "applied") > 0
                && cluster.shard(leader, shard, "applied") == cluster.shard(leader, shard, "commit")
        });
        // Every node has applied what the leader has.
        for node in 1..=3 {
            eventually("a follower does not apply what is committed", || {
                cluster.shard(node, shard, "applied") >= cluster.shard(leader, shard, "applied")
                    && cluster.shard(node, shard, "term") == cluster.shard(leader, shard, "term")
            });
        }
    }
    // Only the section that was asked for, and it is part of all of them.
    let mut stream = cluster.nodes[leader as usize - 1]
        .as_ref()
        .unwrap()
        .connect();
    assert!(info_text(&mut stream, "replication").starts_with("# Replication\r\n"));
    let all = info_text(&mut stream, "");
    assert!(all.contains("# Server\r\n") && all.contains("# Replication\r\n"));
    assert!(!info_text(&mut stream, "server").contains("# Replication"));
}

#[test]
fn a_node_that_knows_no_leader_says_to_try_again() {
    let mut cluster = Cluster::new("tryagain", 3);
    // One node of three: it can elect nobody.
    if !cluster.start(2) {
        return;
    }
    let probe = probe();
    let probe: Vec<&str> = probe.iter().map(String::as_str).collect();
    let mut c = cluster.client(2);
    let refused: [&[&str]; 4] = [
        &["GET", "k"],
        &["SET", "k", "v"],
        &["EXISTS", "k:1", "k:2", "k:3", "k:4", "k:5", "k:6"],
        &probe,
    ];
    for _ in 0..3 {
        for command in refused {
            match c.call(command) {
                Reply::Error(error) => assert!(error.starts_with("TRYAGAIN "), "{error}"),
                other => panic!("{command:?} without a leader: {other:?}"),
            }
        }
        thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(cluster.info(2, "role"), "slave");
    assert_eq!(cluster.info(2, "leader_node_id"), "0");
    assert_eq!(cluster.shard(2, 0, "peers_connected"), 0);

    // With a second node there is a majority, and one of the two leads.
    assert!(cluster.start(3));
    let leader = cluster.leader();
    assert_eq!(cluster.client(leader).call(&["SET", "k", "v"]), ok());
    eventually("the nodes do not report their connection", || {
        (0..THREADS).all(|shard| cluster.shard(leader, shard, "peers_connected") == 1)
    });
}

/// Starts two nodes of a cluster of three, waits for one of them to lead,
/// and starts the third with `option value` in the place of what the
/// others have: it must stop, saying `says`, which names its value and
/// that of the others; a node it met must say `others_say`, which names
/// the same two the other way round; and the others must go on serving.
fn refused(name: &str, third: u64, option: &str, value: &str, says: &str, others_say: &str) {
    let mut cluster = Cluster::new(name, 3);
    let others: Vec<u64> = (1..=3).filter(|node| *node != third).collect();
    if !others.iter().all(|node| cluster.start(*node)) {
        return;
    }
    let leader = cluster.leader();
    write(&cluster, leader, "k", 0..10);

    assert!(cluster.start_with(third, &[option, value]));
    let server = cluster.nodes[third as usize - 1].take().unwrap();
    eventually("the node that is set up differently keeps running", || {
        cluster
            .logged(third)
            .contains("this node cannot join its cluster")
    });
    // It has ended by itself; the signal finds nothing to end.
    let status = server.stop(libc::SIGTERM);
    assert_eq!(status.code(), Some(1), "{status}");
    let said = cluster.logged(third);
    let reason = said
        .lines()
        .find(|line| line.contains("this node cannot join its cluster"))
        .unwrap();
    assert!(reason.contains(says), "{reason}");
    assert!(reason.contains("event loop failed"), "{reason}");

    // The node stops at the first handshake it cannot accept, so it may
    // never have met the second of the others.
    eventually("no node says why it refused the other", || {
        others.iter().any(|node| {
            cluster.logged(*node).lines().any(|line| {
                line.contains("refused a connection with another node of --peers")
                    && line.contains(others_say)
            })
        })
    });
    // The two that agree are a majority, and still are a cluster.
    let leader = cluster.leader();
    check(&cluster, leader, "k", 10);
    write(&cluster, leader, "after", 0..10);
}

#[test]
fn a_node_with_another_number_of_threads_is_refused() {
    // The highest id: the others make the connections to it.
    refused(
        "threads",
        3,
        "--threads",
        "3",
        "the peer runs 2 threads, this server runs 3",
        "the peer runs 3 threads, this server runs 2",
    );
}

#[test]
fn a_node_of_another_cluster_is_refused() {
    // The lowest id: it makes the connections to the others.
    refused(
        "cluster-id",
        1,
        "--cluster-id",
        "8",
        "the peer belongs to cluster 7, this server to cluster 8",
        "the peer belongs to cluster 8, this server to cluster 7",
    );
}

/// The number of keys the node of `client` holds. Every node answers
/// `INFO` from what its shards hold, whether it leads them or not.
#[track_caller]
fn keys(client: &mut Client) -> i64 {
    let text = info_text(&mut client.stream, "keyspace");
    let keys = |line: &str| {
        line.strip_prefix("db0:keys=")?
            .split(',')
            .next()?
            .parse()
            .ok()
    };
    // A node without keys has no line.
    text.lines().find_map(keys).unwrap_or(0)
}

/// A connection to every node of a cluster of three, the first node first.
fn clients(cluster: &Cluster) -> Vec<Client> {
    (1..=3).map(|node| cluster.client(node)).collect()
}

#[test]
fn keys_expire_on_every_node_by_the_time_of_the_log() {
    const LIFE_MS: &str = "5000";
    let Some(mut cluster) = Cluster::started("expiry", 3) else {
        return;
    };
    let leader = cluster.leader();
    let mut nodes = clients(&cluster);
    let before = keys(&mut nodes[leader as usize - 1]);

    let mut c = cluster.client(leader);
    for i in 0..40 {
        let key = format!("short:{i}");
        assert_eq!(c.call(&["SET", &key, "v", "PX", LIFE_MS]), ok());
    }
    for i in 0..10 {
        let key = format!("later:{i}");
        assert_eq!(c.call(&["SET", &key, "v"]), ok());
        assert_eq!(c.call(&["PEXPIRE", &key, LIFE_MS]), Reply::Integer(1));
    }
    for i in 0..10 {
        let key = format!("long:{i}");
        assert_eq!(c.call(&["SET", &key, "v", "EX", "600"]), ok());
        assert_eq!(c.call(&["SET", &format!("stay:{i}"), "v"]), ok());
    }
    drop(c);
    eventually("every node holds the keys", || {
        nodes.iter_mut().all(|node| keys(node) == before + 70)
    });

    // No command comes any more. The followers remove nothing by their
    // own clocks: the leader moves the time of the log, and with it the
    // keys go on every node.
    eventually("the keys expire on every node", || {
        nodes.iter_mut().all(|node| keys(node) == before + 20)
    });

    cluster.kill(leader);
    let next = cluster.leader();
    assert_ne!(next, leader);
    let mut c = cluster.client(next);
    assert_eq!(keys(&mut c), before + 20);
    for i in 0..10 {
        assert_eq!(c.call(&["GET", &format!("short:{i}")]), Reply::Bulk(None));
        assert_eq!(c.call(&["GET", &format!("later:{i}")]), Reply::Bulk(None));
        let stay = format!("stay:{i}");
        assert_eq!(c.call(&["TTL", &stay]), Reply::Integer(-1));
        let Reply::Integer(left) = c.call(&["TTL", &format!("long:{i}")]) else {
            panic!("TTL is answered with an integer");
        };
        assert!((500..=600).contains(&left), "{left} seconds are left");
    }
}

#[test]
fn a_full_leader_refuses_writes_and_the_next_leader_holds_what_was_acknowledged() {
    const BATCH: usize = 50;
    const LIMIT: &[&str] = &["--max-memory", "16777216"];
    let mut cluster = Cluster::new("full", 3);
    if !(1..=3).all(|node| cluster.start_with(node, LIMIT)) {
        return;
    }
    let value = |i: usize| char::from(b'a' + (i % 26) as u8).to_string().repeat(4000);

    // Writes in batches until `node` has refused 100 of them: the keys it
    // acknowledged.
    let fill = |cluster: &Cluster, node: u64, name: &str| -> Vec<usize> {
        let mut c = cluster.client(node);
        let (mut stored, mut refused) = (Vec::new(), 0);
        let mut next = 0;
        while refused < 100 {
            assert!(next < 20_000, "node {node} never gets full");
            let mut batch = Vec::new();
            for i in next..next + BATCH {
                let (key, value) = (format!("{name}:{i}"), value(i));
                batch.extend(request(&[b"SET", key.as_bytes(), value.as_bytes()]));
            }
            c.stream.write_all(&batch).unwrap();
            for i in next..next + BATCH {
                match c.reply().expect("a reply") {
                    Reply::Simple(_) => stored.push(i),
                    Reply::Error(error) => {
                        assert!(error.starts_with("OOM "), "{error}");
                        refused += 1;
                    }
                    other => panic!("SET is answered with {other:?}"),
                }
            }
            next += BATCH;
        }
        stored
    };

    let leader = cluster.leader();
    let mut stored = fill(&cluster, leader, "first");
    assert!(stored.len() > 1000, "{} writes fit", stored.len());
    // Room for the write that finds the next leader.
    let mut c = cluster.client(leader);
    for i in stored.split_off(stored.len() - 50) {
        assert_eq!(c.call(&["DEL", &format!("first:{i}")]), Reply::Integer(1));
    }
    let held = keys(&mut c);
    let mut nodes = clients(&cluster);
    eventually("every node holds what the leader holds", || {
        nodes.iter_mut().all(|node| keys(node) == held)
    });

    cluster.kill(leader);
    let next = cluster.leader();
    assert_ne!(next, leader);
    let mut c = cluster.client(next);
    assert_eq!(keys(&mut c), held);
    for &i in &stored {
        let key = format!("first:{i}");
        assert_eq!(c.call(&["GET", &key]), Reply::Bulk(Some(value(i))), "{key}");
    }
    // The node that leads now is as full, and says so.
    let more = fill(&cluster, next, "second");
    assert!(more.len() < stored.len(), "{} more writes fit", more.len());
    for &i in &more {
        let key = format!("second:{i}");
        assert_eq!(c.call(&["GET", &key]), Reply::Bulk(Some(value(i))), "{key}");
    }
    assert_eq!(
        c.call(&["DEL", &format!("first:{}", stored[0])]),
        Reply::Integer(1)
    );
}

/// On the node that leads, `DBSIZE`, `INFO` and `DEBUG KEYS`, which name no
/// key, and `EXISTS` and `MGET` on keys of every shard are answered with
/// the writes sent before them in the same pipeline.
#[test]
fn a_command_on_the_whole_server_sees_the_writes_before_it_in_its_pipeline() {
    const KEYS: usize = 100;
    let Some(cluster) = Cluster::started("server-wide", 3) else {
        return;
    };
    let leader = cluster.leader();
    let mut c = cluster.client(leader);
    let Reply::Integer(core) = c.call(&["DEBUG", "CORE"]) else {
        panic!("DEBUG CORE is answered with an integer");
    };
    let mut total = keys(&mut c);
    let Reply::Integer(mut own) = c.call(&["DEBUG", "KEYS"]) else {
        panic!("DEBUG KEYS is answered with an integer");
    };
    for round in 0..10 {
        let keys: Vec<String> = (0..KEYS).map(|i| format!("r{round}:{i}")).collect();
        let named = |name: &'static str| -> Vec<&[u8]> {
            let keys = keys.iter().map(|key| key.as_bytes());
            std::iter::once(name.as_bytes()).chain(keys).collect()
        };
        let mut pipeline = Vec::new();
        for key in &keys {
            pipeline.extend(request(&[b"SET", key.as_bytes(), b"v"]));
        }
        pipeline.extend(request(&[b"DBSIZE"]));
        pipeline.extend(request(&[b"INFO", b"keyspace"]));
        pipeline.extend(request(&[b"DEBUG", b"KEYS"]));
        pipeline.extend(request(&named("EXISTS")));
        pipeline.extend(request(&named("MGET")));
        c.stream.write_all(&pipeline).unwrap();
        total += KEYS as i64;
        let here = |key: &&String| shard_of(key.as_bytes(), THREADS) == core as usize;
        own += keys.iter().filter(here).count() as i64;

        for _ in &keys {
            assert_eq!(c.reply().unwrap(), ok());
        }
        assert_eq!(c.reply().unwrap(), Reply::Integer(total), "DBSIZE");
        let Reply::Bulk(Some(keyspace)) = c.reply().unwrap() else {
            panic!("INFO is answered with text");
        };
        let line = format!("db0:keys={total},");
        assert!(keyspace.contains(&line), "INFO keyspace: {keyspace}");
        assert_eq!(c.reply().unwrap(), Reply::Integer(own), "DEBUG KEYS");
        assert_eq!(c.reply().unwrap(), Reply::Integer(KEYS as i64), "EXISTS");
        assert_eq!(c.reply().unwrap(), Reply::Array(KEYS), "MGET");
        for _ in &keys {
            assert_eq!(c.reply().unwrap(), Reply::Bulk(Some("v".to_owned())));
        }
    }
}

/// Counts a thread out when it ends, however it ends.
struct Done<'a>(&'a AtomicUsize);

impl Drop for Done<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// `DBSIZE` is a read like `GET`. While clients add keys that are new,
/// every count is one the server could have had between the moment the
/// command was sent and the moment it was answered: no less than the
/// writes acknowledged before it was sent and those before it on its own
/// connection, no more than the writes sent before it was answered, and
/// never less than the count before.
#[test]
fn dbsize_under_concurrent_writers_is_a_count_the_server_had() {
    const WRITERS: usize = 4;
    const PER_WRITER: usize = 250;
    let Some(cluster) = Cluster::started("dbsize", 3) else {
        return;
    };
    let leader = cluster.leader();
    let mut c = cluster.client(leader);
    let Reply::Integer(before) = c.call(&["DBSIZE"]) else {
        panic!("DBSIZE is answered with an integer");
    };
    let (sent, acknowledged) = (AtomicI64::new(0), AtomicI64::new(0));
    let running = AtomicUsize::new(WRITERS);
    thread::scope(|scope| {
        for writer in 0..WRITERS {
            let mut c = cluster.client(leader);
            let (sent, acknowledged) = (&sent, &acknowledged);
            // Also when the writer fails: the loop below ends then, too.
            let done = Done(&running);
            scope.spawn(move || {
                let _done = done;
                for i in 0..PER_WRITER {
                    sent.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(c.call(&["SET", &format!("w{writer}:{i}"), "v"]), ok());
                    acknowledged.fetch_add(1, Ordering::SeqCst);
                }
            });
        }
        let (mut last, mut own) = (0, 0);
        while running.load(Ordering::SeqCst) > 0 {
            // By itself, then behind a write of its own in one pipeline.
            for pipelined in [false, true] {
                let low = acknowledged.load(Ordering::SeqCst) + own + i64::from(pipelined);
                let mut requests = Vec::new();
                if pipelined {
                    let key = format!("reader:{own}");
                    requests.extend(request(&[b"SET", key.as_bytes(), b"v"]));
                }
                requests.extend(request(&[b"DBSIZE"]));
                c.stream.write_all(&requests).unwrap();
                if pipelined {
                    assert_eq!(c.reply().unwrap(), ok());
                    own += 1;
                }
                let Reply::Integer(keys) = c.reply().unwrap() else {
                    panic!("DBSIZE is answered with an integer");
                };
                let keys = keys - before;
                let high = sent.load(Ordering::SeqCst) + own;
                assert!(
                    low <= keys && keys <= high,
                    "{keys} keys, with {low} acknowledged before and {high} sent after"
                );
                assert!(keys >= last, "{keys} keys after {last}");
                last = keys;
            }
        }
        let all = (WRITERS * PER_WRITER) as i64 + own;
        assert_eq!(c.call(&["DBSIZE"]), Reply::Integer(before + all));
    });
}

/// The names of the entries of `dir`, sorted.
fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// What a node says when it stops because its log has lost entries, and
/// what it must not have done: fail inside the consensus library.
#[track_caller]
fn stopped_for_lost_entries(cluster: &Cluster, node: u64, status: ExitStatus) {
    let said = cluster.logged(node);
    assert_eq!(status.code(), Some(1), "{said}");
    for part in [
        "this member has lost entries that it had acknowledged",
        "The server stops without having voted or answered another node",
        "cannot rejoin its cluster",
    ] {
        assert!(said.contains(part), "'{part}' is not in: {said}");
    }
    for part in ["panicked", "to_commit", "out of range"] {
        assert!(!said.contains(part), "'{part}' is in: {said}");
    }
}

#[test]
fn a_node_whose_data_directory_was_emptied_is_not_started() {
    let Some(mut cluster) = Cluster::started("emptied", 3) else {
        return;
    };
    let leader = cluster.leader();
    write(&cluster, leader, "a", 0..40);
    let lost = (1..=3).find(|node| *node != leader).unwrap();
    cluster.caught_up(lost, leader);
    cluster.kill(lost);

    // The node is started again as it always is, on a directory that is
    // gone, and on one that is there and empty.
    cluster.tell_new = false;
    let data = cluster.data(lost);
    std::fs::remove_dir_all(&data).unwrap();
    for (empty, found) in [(false, "does not exist"), (true, "is empty")] {
        if empty {
            std::fs::create_dir(&data).unwrap();
        }
        let status = cluster
            .try_start_with(lost, &[])
            .expect_err("the node started");
        let said = cluster.logged(lost);
        assert_eq!(status.code(), Some(1), "{said}");
        for part in [
            found,
            "--cluster-state new",
            "rejoining a node that lost its data is not supported",
        ] {
            assert!(said.contains(part), "'{part}' is not in: {said}");
        }
        // It has not made the directory its own.
        if empty {
            assert_eq!(names(&data), ["LOCK"]);
        } else {
            assert!(!data.exists());
        }
    }

    // The other two have every write, and go on.
    let leader = cluster.leader();
    check(&cluster, leader, "a", 40);
    write(&cluster, leader, "b", 0..40);
}

#[test]
fn a_node_that_comes_back_without_its_log_stops_and_the_others_go_on() {
    let Some(mut cluster) = Cluster::started("lost-log", 3) else {
        return;
    };
    let leader = cluster.leader();
    write(&cluster, leader, "a", 0..40);
    let lost = (1..=3).find(|node| *node != leader).unwrap();
    cluster.caught_up(lost, leader);
    cluster.kill(lost);

    // The directory is emptied, and the node is told that its cluster is
    // new, which it is not: the leader counts on the entries the node had
    // acknowledged. Each time it is started it stops when it hears of
    // them, with a message and not with a failure of the library.
    for _ in 0..2 {
        std::fs::remove_dir_all(cluster.data(lost)).unwrap();
        let status = match cluster.try_start_with(lost, &["--cluster-state", "new"]) {
            Ok(true) => cluster.exited(lost),
            Ok(false) => return,
            Err(status) => status,
        };
        stopped_for_lost_entries(&cluster, lost, status);
    }

    // The other two are not disturbed for longer than an election takes.
    let leader = cluster.leader();
    check(&cluster, leader, "a", 40);
    write(&cluster, leader, "b", 0..40);
}

#[test]
fn a_node_started_on_an_older_copy_of_its_data_directory_stops() {
    // Log files of a size that is copied quickly.
    const SMALL: [&str; 2] = ["--raft-snapshot-bytes", "4194304"];
    let mut cluster = Cluster::new("older-copy", 3);
    if !(1..=3).all(|node| cluster.start_with(node, &SMALL)) {
        return;
    }
    let leader = cluster.leader();
    write(&cluster, leader, "a", 0..40);
    let lost = (1..=3).find(|node| *node != leader).unwrap();
    cluster.caught_up(lost, leader);

    // A copy of the directory of a node that is stopped, as a backup
    // holds it.
    cluster.kill(lost);
    let copy = cluster.dirs[lost as usize - 1].path().join("copy");
    copy_dir(&cluster.data(lost), &copy);
    assert!(cluster.start_with(lost, &SMALL));
    let leader = cluster.leader();
    write(&cluster, leader, "b", 0..40);
    cluster.caught_up(lost, leader);
    cluster.kill(lost);

    // The copy is put back. Nothing at the start tells it from the
    // directory the node had; the leader does.
    std::fs::remove_dir_all(cluster.data(lost)).unwrap();
    std::fs::rename(&copy, cluster.data(lost)).unwrap();
    let status = match cluster.try_start_with(lost, &SMALL) {
        Ok(true) => cluster.exited(lost),
        Ok(false) => return,
        Err(status) => status,
    };
    stopped_for_lost_entries(&cluster, lost, status);

    let leader = cluster.leader();
    for name in ["a", "b"] {
        check(&cluster, leader, name, 40);
    }
    write(&cluster, leader, "c", 0..40);
}

#[test]
fn a_write_on_a_leader_that_lost_the_other_nodes_is_not_left_waiting() {
    let Some(cluster) = Cluster::started("cut-off", 3) else {
        return;
    };
    let leader = cluster.leader();
    write(&cluster, leader, "a", 0..20);
    let others: Vec<u64> = (1..=3).filter(|node| *node != leader).collect();
    let mut writer = cluster.client(leader);
    let mut reader = cluster.client(leader);

    // The other two stand still: nothing of theirs reaches the leader, and
    // the leader cannot know that. It takes the write and the read.
    for node in &others {
        cluster.signal(*node, libc::SIGSTOP);
    }
    let began = Instant::now();
    let set = request(&[b"SET".as_slice(), b"cut:1", b"x"]);
    writer.stream.write_all(&set).unwrap();
    let get = request(&[b"GET".as_slice(), b"a:1"]);
    reader.stream.write_all(&get).unwrap();

    // The read did not happen, and says so.
    match reader.reply() {
        Ok(Reply::Error(error)) if error.starts_with("TRYAGAIN") => {}
        other => panic!("the read: {other:?} after {:?}", began.elapsed()),
    }
    // The write is in the log of the leader and may still be committed:
    // it is not answered, with an error or otherwise, and the connection
    // is closed. Within a few election timeouts, not when the others are
    // back: they are not.
    match writer.reply() {
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
            ) => {}
        other => panic!("the write: {other:?} after {:?}", began.elapsed()),
    }
    // A write that arrives now is known not to be in the log.
    let mut c = cluster.client(leader);
    match c.call(&["SET", "cut:2", "x"]) {
        Reply::Error(error) if error.starts_with("TRYAGAIN") => {}
        other => panic!("a later write: {other:?}"),
    }

    // The others go on. Whether the write is there is for them to say;
    // either answer is in order.
    for node in &others {
        cluster.signal(*node, libc::SIGCONT);
    }
    let leader = cluster.leader();
    let mut c = cluster.client(leader);
    let value = c.call(&["GET", "cut:1"]);
    assert!(
        value == Reply::Bulk(None) || value == Reply::Bulk(Some("x".to_owned())),
        "{value:?}"
    );
    assert_eq!(c.call(&["GET", "cut:2"]), Reply::Bulk(None));
    write(&cluster, leader, "b", 0..20);
}

#[test]
fn a_node_with_another_memory_limit_joins_with_a_warning() {
    let mut cluster = Cluster::new("memory-differs", 3);
    let limit = ["--max-memory", "67108864"];
    if !(cluster.start(1) && cluster.start(2) && cluster.start_with(3, &limit)) {
        return;
    }
    let leader = cluster.leader();
    write(&cluster, leader, "a", 0..20);
    cluster.caught_up(3, leader);

    // Each of the other nodes names both limits, and node 3 names each of
    // them, once and not once per thread.
    let theirs = "node 3 runs with --max-memory 67108864, this node with --max-memory 0 \
                  (no limit)";
    for node in [1, 2] {
        eventually("no warning about the limit of node 3", || {
            cluster.logged(node).contains(theirs)
        });
        assert_eq!(cluster.info(node, "max_memory"), "0");
        assert_eq!(cluster.info(node, "node_3_max_memory"), "67108864");
        assert_eq!(cluster.info(node, "max_memory_mismatches"), "1");
    }
    for node in [1, 2] {
        let ours = format!(
            "node {node} runs with --max-memory 0 (no limit), this node with --max-memory \
             67108864"
        );
        eventually("no warning on node 3", || cluster.logged(3).contains(&ours));
        assert_eq!(cluster.info(3, &format!("node_{node}_max_memory")), "0");
    }
    assert_eq!(cluster.info(3, "max_memory"), "67108864");
    assert_eq!(cluster.info(3, "max_memory_mismatches"), "2");
    // Every thread of every node is connected by now.
    for node in 1..=3 {
        eventually("a thread is not connected", || {
            (0..THREADS).all(|shard| cluster.shard(node, shard, "peers_connected") == 2)
        });
    }
    for node in [1, 2] {
        assert_eq!(cluster.logged(node).matches(theirs).count(), 1);
    }
    assert_eq!(
        cluster
            .logged(3)
            .matches("Give every node the same")
            .count(),
        2
    );
}
