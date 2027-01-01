//! Clusters whose members change: real server processes on one host, to
//! which nodes are added, in which they are promoted, and from which they
//! are removed.
//!
//! The server has no command for a change of its members yet. The tests
//! ask for one through a file in the data directory of the node that
//! leads, which the server reads when its environment says so
//! (`SHARDCOREDB_TEST_MEMBER_CHANGES`); from there on everything is what a
//! command will set off: the change is an entry of the log of the first
//! shard, the other shards follow it, every node records the members in
//! its `node.meta` and connects to the nodes they name.
//!
//! What these tests are about:
//!
//! * a node that is started with `--cluster-state join` holds nothing and
//!   waits; added, it is sent what the cluster holds, as a snapshot where
//!   the logs have been cut short; promoted, it votes, and in the end it
//!   is the node that leads and has every write;
//! * every node can be stopped and started after a change, with the
//!   `--peers` it was first given, and is a node of the cluster as it is
//!   now;
//! * a node that is removed stops and says why, whether it was running
//!   when it was removed or comes back later, and is not started again;
//! * a node that was alone in its cluster gets a second node;
//! * a member that is named by a host name is looked up apart from the
//!   threads that serve, which go on while the resolver takes its time;
//! * what `--cluster-state join` is not for is refused;
//! * a node that holds data keeps it, and goes on, when a node that is set
//!   up differently reaches it, also as the first node it ever hears from;
//! * a removed node goes on until a node that stays has the removal, and
//!   can be stopped and started on the way: with the connection cut right
//!   after the removal was committed, and between two of its shards;
//! * a member whose name is not found does not keep a node from starting,
//!   and a member that is not reached is tried at both of its addresses
//!   in turns.
//!
//! The ticks are shortened to 20 ms, and a node asks for votes after 50 of
//! them without a leader, so that an election takes a second or two and a
//! leader that misses ticks on a busy machine keeps its place.
#![cfg(all(target_os = "linux", feature = "replication"))]

mod common;

use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{Server, TempDir, try_info_text};
use common::script::request;

const THREADS: usize = 2;
/// Length of a tick in the tests, in milliseconds.
const TICK_MS: &str = "20";
/// How long anything that depends on an election may take.
const SETTLE: Duration = Duration::from_secs(60);
/// Ports between the peer port ranges of two nodes.
const PORT_STRIDE: u16 = 4;
/// A shard snapshots, and cuts its log short, after this much of log.
const SNAPSHOT_BYTES: &str = "16384";
/// Ticks without a leader after which a node asks for votes: a second, so
/// that a leader that misses ticks on a busy machine keeps its place.
/// `SHARDCOREDB_TEST_ELECTION_TICKS` says another number.
fn election_ticks() -> String {
    std::env::var("SHARDCOREDB_TEST_ELECTION_TICKS").unwrap_or_else(|_| "50".to_owned())
}

/// See the module documentation.
const CHANGES: (&str, &str) = ("SHARDCOREDB_TEST_MEMBER_CHANGES", "1");

/// A reply, as far as these tests look at replies.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<String>),
}

struct Client {
    stream: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Client {
    fn new(addr: SocketAddr) -> io::Result<Self> {
        let stream = TcpStream::connect(addr)?;
        stream.set_read_timeout(Some(Duration::from_secs(10)))?;
        stream.set_write_timeout(Some(Duration::from_secs(10)))?;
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
}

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

/// Waits for `done` to hold.
#[track_caller]
fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + SETTLE;
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        thread::sleep(Duration::from_millis(20));
    }
}

/// How a node is started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Start {
    /// As a node of a cluster that is new,
    New,
    /// as one that is to be added to a cluster,
    Join,
    /// on the data directory it had.
    Again,
}

/// What stands at the ports a node is reached at: every connection is
/// passed on to the ports the node listens on, each piece of it a while
/// later, until the wire is cut. A wire that is cut ends the connections
/// it carries, with what was on its way, and takes no new ones.
struct Wire {
    /// The first port of the node's range for the other nodes.
    announced: u16,
    cut: Arc<AtomicBool>,
    carried: Arc<Mutex<Vec<TcpStream>>>,
}

impl Wire {
    /// A wire to the node that listens from port `listens` on, which holds
    /// every piece back for `delay`.
    fn new(listens: u16, delay: Duration) -> Self {
        let wire = Self {
            announced: free_ports(PORT_STRIDE),
            cut: Arc::default(),
            carried: Arc::default(),
        };
        for thread in 0..THREADS as u16 {
            let listener = TcpListener::bind(("127.0.0.1", wire.announced + thread)).unwrap();
            let (cut, carried) = (wire.cut.clone(), wire.carried.clone());
            // Until the test process ends.
            thread::spawn(move || {
                for from in listener.incoming().flatten() {
                    if cut.load(Ordering::SeqCst) {
                        continue;
                    }
                    let Ok(to) = TcpStream::connect(("127.0.0.1", listens + thread)) else {
                        continue;
                    };
                    let mut held = carried.lock().unwrap();
                    held.extend([from.try_clone().unwrap(), to.try_clone().unwrap()]);
                    drop(held);
                    Self::pass(&from, &to, delay, cut.clone());
                    Self::pass(&to, &from, delay, cut.clone());
                }
            });
        }
        wire
    }

    /// Copies what arrives on `from` to `to`, `delay` later, until either
    /// ends or the wire is cut; then ends both.
    fn pass(from: &TcpStream, to: &TcpStream, delay: Duration, cut: Arc<AtomicBool>) {
        let (mut from, mut to) = (from.try_clone().unwrap(), to.try_clone().unwrap());
        let (sender, pieces) = mpsc::channel::<(Instant, Vec<u8>)>();
        let ends = (from.try_clone().unwrap(), to.try_clone().unwrap());
        thread::spawn(move || {
            let mut piece = [0; 16 * 1024];
            while let Ok(len @ 1..) = from.read(&mut piece) {
                if sender
                    .send((Instant::now() + delay, piece[..len].to_vec()))
                    .is_err()
                {
                    break;
                }
            }
        });
        thread::spawn(move || {
            for (due, piece) in pieces {
                thread::sleep(due.saturating_duration_since(Instant::now()));
                if cut.load(Ordering::SeqCst) || to.write_all(&piece).is_err() {
                    break;
                }
            }
            let _ = ends.0.shutdown(Shutdown::Both);
            let _ = ends.1.shutdown(Shutdown::Both);
        });
    }

    /// Ends the connections, with what is on its way, and takes no more.
    fn cut(&self) {
        self.cut.store(true, Ordering::SeqCst);
        for stream in self.carried.lock().unwrap().drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    fn mend(&self) {
        self.cut.store(false, Ordering::SeqCst);
    }
}

/// Nodes on one host, numbered from 1, some of which are a cluster.
struct Cluster {
    dirs: Vec<TempDir>,
    ports: Vec<u16>,
    nodes: Vec<Option<Server>>,
    /// The place at which the next node that is started ends itself
    /// (`SHARDCOREDB_KILL_AT`), if it is to.
    kill_at: Option<&'static str>,
    /// Every lookup of a host name takes the nodes that are started this
    /// many milliseconds longer (`SHARDCOREDB_TEST_SLOW_LOOKUP_MS`), if
    /// any.
    slow_lookup: Option<&'static str>,
    /// The nodes are named by host names, `node-<id>.test`, whose
    /// addresses are in a file that the nodes look them up in
    /// (`SHARDCOREDB_TEST_HOSTS`) and that the test changes: the address
    /// of each node as the file has it now.
    hosts: Option<Vec<String>>,
    /// The next node that is started does not find the others: it looks
    /// their names up in a file of its own, in which they point to where
    /// nothing listens.
    lost: bool,
}

impl Cluster {
    /// Chooses the ports and directories of `nodes` nodes and starts none.
    fn new(name: &str, nodes: usize) -> Self {
        Self {
            dirs: (0..nodes).map(|_| TempDir::new(name)).collect(),
            ports: (0..nodes).map(|_| free_ports(PORT_STRIDE)).collect(),
            nodes: (0..nodes).map(|_| None).collect(),
            kill_at: None,
            slow_lookup: None,
            hosts: None,
            lost: false,
        }
    }

    /// As [`new`](Self::new), with nodes that are named by host names
    /// which all point to this host.
    fn named(name: &str, nodes: usize) -> Self {
        let mut cluster = Self::new(name, nodes);
        cluster.hosts = Some(vec!["127.0.0.1".to_owned(); nodes]);
        cluster.write_hosts();
        cluster
    }

    fn hosts_file(&self) -> PathBuf {
        self.dirs[0].path().join("hosts")
    }

    /// Writes the file of the names, at once as a whole.
    fn write_hosts(&self) {
        let hosts = self.hosts.as_ref().expect("nodes with names");
        let lines: Vec<String> = (hosts.iter().enumerate())
            .map(|(at, ip)| format!("node-{}.test {ip}\n", at + 1))
            .collect();
        let next = self.hosts_file().with_extension("next");
        fs::write(&next, lines.concat()).unwrap();
        fs::rename(&next, self.hosts_file()).unwrap();
    }

    /// A file of the names for `node` alone, in which every other node
    /// is where nothing listens.
    fn hosts_without_the_others(&self, node: u64) -> PathBuf {
        let hosts = self.hosts.as_ref().expect("nodes with names");
        let lines: Vec<String> = (hosts.iter().enumerate())
            .map(|(at, ip)| match at as u64 + 1 == node {
                true => format!("node-{}.test {ip}\n", at + 1),
                false => format!("node-{}.test 127.0.0.250\n", at + 1),
            })
            .collect();
        let path = self.dirs[node as usize - 1].path().join("hosts");
        fs::write(&path, lines.concat()).unwrap();
        path
    }

    /// The name of `node` has the address `ip` from now on.
    fn point(&mut self, node: u64, ip: &str) {
        self.hosts.as_mut().expect("nodes with names")[node as usize - 1] = ip.to_owned();
        self.write_hosts();
    }

    /// The data directory of `node`.
    fn data(&self, node: u64) -> PathBuf {
        self.dirs[node as usize - 1].path().join("data")
    }

    /// The address of `node` for the other nodes.
    fn address(&self, node: u64) -> String {
        let port = self.ports[node as usize - 1];
        match self.hosts {
            Some(_) => format!("node-{node}.test:{port}"),
            None => format!("127.0.0.1:{port}"),
        }
    }

    /// `nodes` as `--peers` names them.
    fn peers(&self, nodes: &[u64]) -> String {
        let peers: Vec<String> = (nodes.iter())
            .map(|node| format!("{node}={}", self.address(*node)))
            .collect();
        peers.join(",")
    }

    fn log(&self, node: u64) -> PathBuf {
        self.dirs[node as usize - 1].path().join("server.log")
    }

    /// What node `node` has written to its error output since it was last
    /// started.
    fn logged(&self, node: u64) -> String {
        fs::read_to_string(self.log(node)).unwrap_or_default()
    }

    /// Starts `node` with `peers` as its `--peers`. `Ok(false)`: io_uring
    /// is not available. `Err` with how it ended if the node ends before
    /// it has said where it listens.
    fn try_start(&mut self, node: u64, peers: &[u64], how: Start) -> Result<bool, ExitStatus> {
        let peers = self.peers(peers);
        self.try_start_with(node, &peers, &[], how)
    }

    /// As [`try_start`](Self::try_start), with `peers` as the value of
    /// `--peers` and the options `more` behind the others.
    fn try_start_with(
        &mut self,
        node: u64,
        peers: &str,
        more: &[&str],
        how: Start,
    ) -> Result<bool, ExitStatus> {
        let id = node.to_string();
        let data = self.data(node);
        let threads = THREADS.to_string();
        let mut args = vec!["--peers", peers, "--node-id", &id];
        args.extend(["--data-dir", data.to_str().unwrap()]);
        args.extend(["--cluster-id", "7", "--threads", &threads]);
        let election = election_ticks();
        args.extend([
            "--raft-tick-ms",
            TICK_MS,
            "--raft-election-ticks",
            &election,
        ]);
        args.extend(["--raft-snapshot-bytes", SNAPSHOT_BYTES]);
        match how {
            Start::New => args.extend(["--cluster-state", "new"]),
            Start::Join => args.extend(["--cluster-state", "join"]),
            Start::Again => {}
        }
        args.extend(more);
        let mut envs = vec![CHANGES];
        if let Some(place) = self.kill_at.take() {
            envs.push(("SHARDCOREDB_KILL_AT", place));
        }
        if let Some(millis) = self.slow_lookup {
            envs.push(("SHARDCOREDB_TEST_SLOW_LOOKUP_MS", millis));
        }
        let hosts = match std::mem::take(&mut self.lost) {
            true => self.hosts_without_the_others(node),
            false => self.hosts_file(),
        };
        if self.hosts.is_some() {
            envs.push(("SHARDCOREDB_TEST_HOSTS", hosts.to_str().unwrap()));
        }
        let Some(server) = Server::start_logging_with(&args, &envs, &self.log(node))? else {
            return Ok(false);
        };
        self.nodes[node as usize - 1] = Some(server);
        Ok(true)
    }

    /// As [`try_start`](Self::try_start), for a node that is to start.
    #[track_caller]
    fn start(&mut self, node: u64, peers: &[u64], how: Start) -> bool {
        self.try_start(node, peers, how).unwrap_or_else(|status| {
            let said = self.logged(node);
            panic!("node {node} failed to start: {status}: {said}")
        })
    }

    /// Starts the nodes `1..=nodes` as a new cluster. `None`: io_uring is
    /// not available.
    fn started(name: &str, nodes: u64, room: usize) -> Option<Self> {
        let mut cluster = Self::new(name, room);
        let all: Vec<u64> = (1..=nodes).collect();
        (all.iter())
            .all(|node| cluster.start(*node, &all, Start::New))
            .then_some(cluster)
    }

    fn kill(&mut self, node: u64) {
        let server = self.nodes[node as usize - 1]
            .take()
            .expect("a running node");
        server.stop(libc::SIGKILL);
    }

    /// Waits for `node` to end by itself, and returns how it did.
    fn exited(&mut self, node: u64) -> ExitStatus {
        let server = self.nodes[node as usize - 1]
            .take()
            .expect("a running node");
        server.exited()
    }

    fn running(&self) -> Vec<u64> {
        (1..=self.nodes.len() as u64)
            .filter(|node| self.nodes[*node as usize - 1].is_some())
            .collect()
    }

    /// The `# Replication` section of `INFO` on `node`, if it answers.
    fn info_of(&self, node: u64) -> Option<String> {
        let server = self.nodes[node as usize - 1].as_ref()?;
        let mut stream = TcpStream::connect(server.addr).ok()?;
        let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
        // A node that ends while it is asked says nothing.
        try_info_text(&mut stream, "replication").ok()
    }

    /// One line of that section.
    #[track_caller]
    fn info(&self, node: u64, name: &str) -> String {
        let text = self.info_of(node).expect("a node that answers");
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

    /// The node that serves every shard, by what the nodes say of
    /// themselves. Waits for there to be one.
    #[track_caller]
    fn leader(&self) -> u64 {
        let served = THREADS.to_string();
        let deadline = Instant::now() + SETTLE;
        loop {
            for node in self.running() {
                let Some(text) = self.info_of(node) else {
                    continue;
                };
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

    /// Has the cluster change its members as `change` says, which makes
    /// them those of epoch `epoch`, and waits until every shard of every
    /// node in `nodes` has them.
    #[track_caller]
    fn change(&self, change: &str, epoch: u64, nodes: &[u64]) {
        let deadline = Instant::now() + SETTLE;
        'asked: loop {
            assert!(Instant::now() < deadline, "'{change}' is not taken");
            let leader = self.leader();
            let file = self.data(leader).join("member-change");
            let refused = self.data(leader).join("member-change.refused");
            // Whole when the server sees it.
            let written = self.data(leader).join("member-change.new");
            fs::write(&written, change).unwrap();
            fs::rename(&written, &file).unwrap();
            let taken = Instant::now() + Duration::from_secs(5);
            while file.exists() {
                if let Ok(reason) = fs::read_to_string(&refused) {
                    panic!("'{change}' is refused by node {leader}: {reason}");
                }
                if Instant::now() > taken {
                    // The node does not lead the first shard any more.
                    let _ = fs::remove_file(&file);
                    continue 'asked;
                }
                thread::sleep(Duration::from_millis(20));
            }
            if let Ok(reason) = fs::read_to_string(&refused) {
                panic!("'{change}' is refused by node {leader}: {reason}");
            }
            break;
        }
        for node in nodes {
            for shard in 0..THREADS {
                eventually(
                    &format!("shard {shard} of node {node} does not get to epoch {epoch}"),
                    || {
                        self.info_of(*node).is_some()
                            && self.shard(*node, shard, "members_epoch") == epoch
                    },
                );
            }
        }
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

    /// Writes the keys `name:0..count` on the node that leads, each
    /// acknowledged; a write that a change of leader interrupts is made
    /// again.
    #[track_caller]
    fn write(&self, name: &str, count: usize) {
        let deadline = Instant::now() + SETTLE;
        let mut at = 0;
        while at < count {
            assert!(Instant::now() < deadline, "the writes are not taken");
            let leader = self.leader();
            let Ok(mut client) =
                Client::new(self.nodes[leader as usize - 1].as_ref().unwrap().addr)
            else {
                continue;
            };
            while at < count {
                let (key, value) = (format!("{name}:{at}"), format!("value:{name}:{at}"));
                match client.try_call(&["SET", &key, &value]) {
                    Ok(Reply::Simple(_)) => at += 1,
                    Ok(Reply::Error(_)) | Err(_) => break,
                    Ok(other) => panic!("SET {key}: {other:?}"),
                }
            }
        }
    }

    /// Checks on `node`, which leads, that the keys `name:0..count` hold
    /// what [`write`](Self::write) wrote. If the node says that it does
    /// not lead, which a leader on a busy machine can come to, the node
    /// that leads then is asked.
    #[track_caller]
    fn check(&self, mut node: u64, name: &str, count: usize) {
        let deadline = Instant::now() + SETTLE;
        let connect = |node: u64| {
            let addr = self.nodes[node as usize - 1].as_ref().unwrap().addr;
            Client::new(addr).expect("connect to the node")
        };
        let mut client = connect(node);
        let mut at = 0;
        while at < count {
            let key = format!("{name}:{at}");
            let expected = Reply::Bulk(Some(format!("value:{name}:{at}")));
            match client.try_call(&["GET", &key]).expect("a reply") {
                Reply::Error(error) => {
                    assert!(
                        Instant::now() < deadline,
                        "GET {key} on node {node}: {error}"
                    );
                    thread::sleep(Duration::from_millis(20));
                    node = self.leader();
                    client = connect(node);
                }
                reply => {
                    assert_eq!(reply, expected, "GET {key} on node {node}");
                    at += 1;
                }
            }
        }
    }

    /// The members of the cluster as `node` says them: how many vote, how
    /// many do not, and the epoch.
    #[track_caller]
    fn members(&self, node: u64) -> (String, String, String) {
        (
            self.info(node, "cluster_nodes"),
            self.info(node, "cluster_learners"),
            self.info(node, "members_epoch"),
        )
    }

    /// Waits for `node`, which was removed from the cluster and whose
    /// members are then `members`, to stop by itself, and checks what it
    /// says.
    #[track_caller]
    fn stopped_as_removed(&mut self, node: u64, members: &str) {
        let status = self.exited(node);
        let said = self.logged(node);
        assert!(!status.success(), "{status}: {said}");
        let message = format!(
            "node {node} is no longer a member of cluster 7: it was removed (members: \
             {members}). The server stops; its data directory is of no further use"
        );
        assert!(said.contains(&message), "{said}");
        // It went on until every one of its shards had removed it.
        let stops = said.find(&message).unwrap();
        for shard in 0..THREADS {
            let left = format!("shard {shard}: this node was removed from the shard's group");
            assert!(
                said.find(&left).is_some_and(|at| at < stops),
                "{left}: {said}"
            );
        }
    }
}

fn counts(voters: u64, learners: u64, epoch: u64) -> (String, String, String) {
    (voters.to_string(), learners.to_string(), epoch.to_string())
}

/// A value that makes the logs long enough to be cut short.
const WRITES: usize = 2000;

#[test]
fn a_node_is_added_promoted_and_the_others_are_removed() {
    let Some(mut cluster) = Cluster::started("members", 3, 4) else {
        return;
    };
    let first = [1, 2, 3];
    cluster.write("a", WRITES);
    let leader = cluster.leader();
    for node in first {
        cluster.caught_up(node, leader);
        assert_eq!(cluster.members(node), counts(3, 0, 0));
    }
    // The logs have been cut short on every node: whichever leads, what
    // a new node needs of a shard it cannot get from the log.
    for node in first {
        eventually("a node does not cut its logs short", || {
            cluster
                .info(node, "raft_compactions")
                .parse::<u64>()
                .unwrap()
                >= 1
        });
    }

    // A fourth node: it knows of the cluster by --peers, and is nothing
    // in it.
    assert!(cluster.start(4, &[1, 2, 3, 4], Start::Join));
    assert!(cluster.logged(4).contains("node 4 joins cluster 7"));
    assert_eq!(cluster.members(4), counts(0, 0, 0));
    assert_eq!(cluster.info(4, "ready"), "0");

    // Added, it does not vote, and is sent what the cluster holds.
    let add = format!("add 4 {}", cluster.address(4));
    cluster.change(&add, 1, &[1, 2, 3, 4]);
    let leader = cluster.leader();
    cluster.caught_up(4, leader);
    for node in [1, 2, 3, 4] {
        assert_eq!(cluster.members(node), counts(3, 1, 1), "node {node}");
    }
    // A learner that knows its leader and has what the leader has is
    // ready, and leads nothing.
    eventually("the learner is not ready", || {
        cluster.info(4, "ready") == "1"
    });
    assert_eq!(cluster.info(4, "shards_led"), "0");
    // The figure is that of the last tick.
    eventually("the new node was sent no snapshot", || {
        let sent = |node: &u64| {
            cluster
                .info(*node, "raft_snapshots_sent")
                .parse::<u64>()
                .unwrap()
        };
        first.iter().map(sent).sum::<u64>() >= 1
    });
    cluster.write("b", 100);

    // Promoted, it votes.
    cluster.change("promote 4", 2, &[1, 2, 3, 4]);
    for node in [1, 2, 3, 4] {
        eventually("the node is not told that there are four voters", || {
            cluster.members(node) == counts(4, 0, 2)
        });
    }

    // Every node is stopped and started, with the --peers it was first
    // given: the three know of the fourth by their data directories.
    for node in [1, 2, 3, 4] {
        cluster.kill(node);
    }
    for node in first {
        assert!(cluster.start(node, &first, Start::Again));
        let said = cluster.logged(node);
        assert!(
            said.contains("and the members of the cluster are"),
            "{said}"
        );
        assert!(
            said.contains("(2 changes since the cluster began)"),
            "{said}"
        );
    }
    assert!(cluster.start(4, &[1, 2, 3, 4], Start::Again));
    let said = cluster.logged(4);
    assert!(
        !said.contains("and the members of the cluster are"),
        "{said}"
    );
    let leader = cluster.leader();
    for node in [1, 2, 3, 4] {
        cluster.caught_up(node, leader);
        eventually("a node does not know the members after its start", || {
            cluster.members(node) == counts(4, 0, 2)
        });
    }
    cluster.write("c", 100);

    // The first three are removed, one after the other, whichever of
    // them leads: each stops, and what was written is on the fourth.
    cluster.change("remove 3", 3, &[1, 2, 4]);
    cluster.stopped_as_removed(3, "1, 2, 4");
    // It is not started again,
    let again = cluster.try_start(3, &first, Start::Again);
    assert!(again.is_err(), "a removed node started");
    let said = cluster.logged(3);
    assert!(
        said.contains("node 3 is no longer a member of cluster 7"),
        "{said}"
    );
    // and the others go on without it.
    cluster.write("d", 100);
    cluster.change("remove 2", 4, &[1, 4]);
    cluster.stopped_as_removed(2, "1, 4");
    cluster.write("e", 100);
    cluster.change("remove 1", 5, &[4]);
    cluster.stopped_as_removed(1, "4");

    assert_eq!(cluster.leader(), 4);
    assert_eq!(cluster.members(4), counts(1, 0, 5));
    cluster.check(4, "a", WRITES);
    for name in ["b", "c", "d", "e"] {
        cluster.check(4, name, 100);
    }
    cluster.write("f", 100);

    // Alone, it starts again as the cluster it is.
    cluster.kill(4);
    assert!(cluster.start(4, &[1, 2, 3, 4], Start::Again));
    assert_eq!(cluster.leader(), 4);
    assert_eq!(cluster.members(4), counts(1, 0, 5));
    cluster.check(4, "a", WRITES);
    cluster.check(4, "f", 100);
}

#[test]
fn a_node_that_was_down_when_it_was_removed_is_told_when_it_is_back() {
    let Some(mut cluster) = Cluster::started("members-down", 3, 3) else {
        return;
    };
    let all = [1, 2, 3];
    cluster.write("a", 50);
    let leader = cluster.leader();
    // A node that does not lead goes down, and is removed while it is.
    let down = if leader == 3 { 2 } else { 3 };
    let left: Vec<u64> = all.into_iter().filter(|node| *node != down).collect();
    cluster.caught_up(down, leader);
    cluster.kill(down);
    cluster.change(&format!("remove {down}"), 1, &left);
    cluster.write("b", 50);

    // Its data directory says that it is a member. Nobody connects to it
    // any more; it asks, and is told.
    assert!(cluster.start(down, &all, Start::Again));
    let members: Vec<String> = left.iter().map(u64::to_string).collect();
    cluster.stopped_as_removed(down, &members.join(", "));
    let again = cluster.try_start(down, &all, Start::Again);
    assert!(again.is_err(), "a removed node started");

    // Its id is used up: a node that joins under it, on a directory of
    // its own, is told the same.
    fs::remove_dir_all(cluster.data(down)).unwrap();
    assert!(cluster.start(down, &all, Start::Join));
    cluster.stopped_as_removed(down, &members.join(", "));

    let leader = cluster.leader();
    assert_eq!(cluster.members(leader), counts(2, 0, 1));
    cluster.check(leader, "a", 50);
    cluster.check(leader, "b", 50);
}

#[test]
fn a_node_that_was_alone_gets_a_second_node() {
    let Some(mut cluster) = Cluster::started("members-alone", 1, 2) else {
        return;
    };
    cluster.write("a", 100);
    assert_eq!(cluster.members(1), counts(1, 0, 0));

    assert!(cluster.start(2, &[1, 2], Start::Join));
    let add = format!("add 2 {}", cluster.address(2));
    cluster.change(&add, 1, &[1, 2]);
    cluster.caught_up(2, 1);
    cluster.change("promote 2", 2, &[1, 2]);
    cluster.write("b", 100);

    // Two voters: neither goes on alone, and both together do after a
    // start of each.
    cluster.kill(1);
    cluster.kill(2);
    assert!(cluster.start(1, &[1], Start::Again));
    assert!(cluster.start(2, &[1, 2], Start::Again));
    let leader = cluster.leader();
    assert_eq!(cluster.members(leader), counts(2, 0, 2));
    cluster.check(leader, "a", 100);
    cluster.check(leader, "b", 100);
}

/// A member can be named by a host name, and the resolver can take long
/// to say where that is. The threads of the shards do not wait for it:
/// the clients are answered and the leader keeps its place meanwhile, and
/// the node is connected to when the answer is there.
#[test]
fn a_slow_lookup_of_a_new_member_does_not_hold_up_the_shards() {
    use std::net::ToSocketAddrs;
    /// How much longer the lookup takes: more than the second without a
    /// leader after which a node asks for votes.
    const SLOW: Duration = Duration::from_millis(3000);
    // Where `localhost` is on this machine, which is where the node that
    // is added has to listen.
    let Some(local) = ("localhost", 0)
        .to_socket_addrs()
        .ok()
        .and_then(|mut all| all.next())
    else {
        eprintln!("skipped: this machine does not know localhost");
        return;
    };
    let mut cluster = Cluster::new("members-lookup", 4);
    cluster.slow_lookup = Some("3000");
    let all = [1, 2, 3];
    if !all
        .iter()
        .all(|node| cluster.start(*node, &all, Start::New))
    {
        return;
    }
    cluster.write("a", 100);
    let leader = cluster.leader();
    let terms: Vec<u64> = (0..THREADS)
        .map(|shard| cluster.shard(leader, shard, "term"))
        .collect();

    let port = cluster.ports[3];
    let listens = std::net::SocketAddr::new(local.ip(), port).to_string();
    let peers = cluster.peers(&[1, 2, 3, 4]);
    assert!(
        cluster
            .try_start_with(4, &peers, &["--peer-listen", &listens], Start::Join)
            .expect("the node starts")
    );
    let begun = Instant::now();
    cluster.change(&format!("add 4 localhost:{port}"), 1, &all);
    // The members have the node long before its name is looked up.
    let changed = begun.elapsed();
    assert!(changed < SLOW, "the change took {changed:?}");

    // While the name is looked up, and until the node is there, every
    // node answers at once and the leader takes writes. The node itself
    // may be there before the answer: it knows the others from its
    // `--peers`, and connects to them when it has not heard from them.
    let mut clients: Vec<Client> = (all.iter())
        .map(|node| Client::new(cluster.nodes[*node as usize - 1].as_ref().unwrap().addr).unwrap())
        .collect();
    let mut slowest = Duration::ZERO;
    let mut written = 0;
    let ready =
        |cluster: &Cluster| (cluster.info_of(4)).is_some_and(|_| cluster.info(4, "ready") == "1");
    while !ready(&cluster) || begun.elapsed() < SLOW + Duration::from_millis(500) {
        assert!(
            begun.elapsed() < SETTLE,
            "node 4 is not added: {}",
            cluster.logged(leader)
        );
        for (at, client) in clients.iter_mut().enumerate() {
            let asked = Instant::now();
            if at as u64 + 1 == leader {
                let key = format!("b:{written}");
                let reply = client.try_call(&["SET", &key, &format!("value:{key}")]);
                assert_eq!(reply.expect("a reply"), Reply::Simple("OK".to_owned()));
                written += 1;
            } else {
                let reply = client.try_call(&["PING"]).expect("a reply");
                assert_eq!(reply, Reply::Simple("PONG".to_owned()));
            }
            slowest = slowest.max(asked.elapsed());
        }
        thread::sleep(Duration::from_millis(10));
    }

    // The lookup was slow,
    let said = cluster.logged(leader);
    assert!(
        said.contains("the lookup of 'localhost' takes 3000 ms longer"),
        "{said}"
    );
    // and no thread waited for it: one that had would have answered
    // that much later, and would have lost its followers.
    assert!(slowest < SLOW / 3, "a reply took {slowest:?}");
    assert!(written > 0);
    assert_eq!(cluster.leader(), leader);
    for (shard, term) in terms.iter().enumerate() {
        assert_eq!(cluster.shard(leader, shard, "term"), *term, "shard {shard}");
    }
    cluster.caught_up(4, leader);
    assert_eq!(cluster.members(4), counts(3, 1, 1));
}

/// Where a member is reached is what the members say of it. `--peers` at
/// a later start may name another address, which is tried while the
/// member is not reached at the first.
#[test]
fn peers_names_another_address_for_a_member_that_is_not_reached() {
    let Some(mut cluster) = Cluster::started("members-moved", 3, 3) else {
        return;
    };
    cluster.write("a", 50);
    let leader = cluster.leader();
    cluster.caught_up(1, leader);
    cluster.caught_up(2, leader);

    // Nodes 1 and 2 come back and listen on other ports than those the
    // members have for them, where nothing listens any more. Each is told
    // where the other is now; node 3 is where it was.
    cluster.kill(1);
    cluster.kill(2);
    let moved = [free_ports(PORT_STRIDE), free_ports(PORT_STRIDE)];
    let listen = moved.map(|port| format!("127.0.0.1:{port}"));
    let peers = format!("1={},2={},3={}", listen[0], listen[1], cluster.address(3));
    for node in [1, 2] {
        let more = ["--peer-listen", listen[node as usize - 1].as_str()];
        let started = cluster.try_start_with(node, &peers, &more, Start::Again);
        assert_eq!(started, Ok(true), "{}", cluster.logged(node));
    }
    let said = format!(
        "node 2 is not reached at {}, where the members of the cluster have it; trying {} of \
         --peers as well",
        cluster.address(2),
        listen[1]
    );
    eventually("node 1 does not try the address of --peers", || {
        cluster.logged(1).contains(&said)
    });
    for node in [1, 2, 3] {
        for shard in 0..THREADS {
            eventually("the nodes are not all connected", || {
                cluster.shard(node, shard, "peers_connected") == 2
            });
        }
    }
    // The members are what they were: --peers changed nothing in them.
    let leader = cluster.leader();
    assert_eq!(cluster.members(leader), counts(3, 0, 0));
    cluster.check(leader, "a", 50);
    cluster.write("b", 50);
}

/// What a node that was alone does when the first node it ever hears
/// from is set up differently, with another cluster id or another number
/// of threads: it holds acknowledged writes, so it is not the node that
/// is wrong. It refuses the other node, goes on serving, and its data
/// directory stays. `restarted`: the node has been started again since
/// its first start, and has led before.
fn a_node_with_data_meets_a_node_that_differs(name: &str, other: [&str; 2], restarted: bool) {
    let Some(mut cluster) = Cluster::started(name, 1, 2) else {
        return;
    };
    cluster.write("a", 100);
    if restarted {
        cluster.kill(1);
        assert!(cluster.start(1, &[1], Start::Again));
        assert_eq!(cluster.leader(), 1);
    }
    let add = format!("add 2 {}", cluster.address(2));
    cluster.change(&add, 1, &[1]);
    cluster.write("b", 100);

    let peers = cluster.peers(&[1, 2]);
    let meet = |cluster: &mut Cluster| {
        let started = cluster.try_start_with(2, &peers, &other, Start::Join);
        if started == Ok(true) {
            let status = cluster.exited(2);
            assert!(!status.success(), "{status}");
        }
        // The node that joins is the one that is wrong, and leaves nothing.
        let said = cluster.logged(2);
        assert!(said.contains("this node cannot join its cluster"), "{said}");
        assert!(!cluster.data(2).exists(), "the directory is left behind");
    };
    meet(&mut cluster);

    // The node with the data has refused it, and is there. It may not have
    // heard from the other at all: a node that listens and is then held up
    // for longer than a handshake may take finds a connection that node 1
    // has given up, reads the handshake in it, and is gone before node 1
    // dials again. Then it is started once more.
    let deadline = Instant::now() + SETTLE;
    let refused = |cluster: &Cluster| {
        (0..100).any(|_| {
            thread::sleep(Duration::from_millis(20));
            let said = cluster.logged(1);
            said.contains("This node goes on without that node")
        })
    };
    while !refused(&cluster) {
        assert!(
            Instant::now() < deadline,
            "node 1 does not say that it refused the other"
        );
        meet(&mut cluster);
    }
    thread::sleep(Duration::from_secs(1));
    let said = cluster.logged(1);
    assert!(cluster.info_of(1).is_some(), "node 1 is gone: {said}");
    assert!(!said.contains("cannot join its cluster"), "{said}");
    assert!(
        !said.contains("what the start wrote there is removed"),
        "{said}"
    );
    for file in ["node.meta", "shard-0", "shard-1"] {
        assert!(cluster.data(1).join(file).exists(), "{file} is gone");
    }
    assert_eq!(cluster.leader(), 1);
    cluster.check(1, "a", 100);
    cluster.check(1, "b", 100);
    cluster.write("c", 100);

    // The learner that never came is given up, and the node is as it was;
    // started again, it has everything.
    cluster.change("remove 2", 2, &[1]);
    cluster.kill(1);
    assert!(cluster.start(1, &[1], Start::Again));
    assert_eq!(cluster.leader(), 1);
    for name in ["a", "b", "c"] {
        cluster.check(1, name, 100);
    }
}

#[test]
fn a_node_that_was_alone_keeps_its_data_when_its_first_peer_is_of_another_cluster() {
    a_node_with_data_meets_a_node_that_differs("members-alone-id", ["--cluster-id", "8"], false);
}

#[test]
fn a_node_that_was_alone_keeps_its_data_when_its_first_peer_has_other_threads() {
    a_node_with_data_meets_a_node_that_differs("members-alone-threads", ["--threads", "3"], false);
}

#[test]
fn a_node_that_led_before_goes_on_when_its_first_peer_is_of_another_cluster() {
    a_node_with_data_meets_a_node_that_differs("members-led-id", ["--cluster-id", "8"], true);
}

#[test]
fn a_node_that_led_before_goes_on_when_its_first_peer_has_other_threads() {
    a_node_with_data_meets_a_node_that_differs("members-led-threads", ["--threads", "3"], true);
}

/// The members are in the data directory, and no option changes them. A
/// member whose name is not found, by a mistake when it was added or
/// because the host is gone, must not keep the node from starting: it
/// says which member it does not find, starts, and looks again as the
/// node that runs does. Only a first start is refused for a name.
#[test]
fn a_node_starts_with_a_member_whose_name_is_not_found() {
    let Some(mut cluster) = Cluster::started("members-no-name", 1, 1) else {
        return;
    };
    cluster.write("a", 50);
    cluster.change("add 2 no-such-host.invalid:7000", 1, &[1]);
    cluster.write("b", 50);
    eventually("the node does not say that it looks for the member", || {
        let said = cluster.logged(1);
        said.contains("cannot find node 2 at no-such-host.invalid:7000")
            && said.contains("It is looked for again")
    });

    cluster.kill(1);
    let again = cluster.try_start(1, &[1], Start::Again);
    assert_eq!(again, Ok(true), "{}", cluster.logged(1));
    let said = cluster.logged(1);
    assert!(
        said.contains("cannot find node 2 at no-such-host.invalid:7000")
            && said.contains("The node starts without a connection to it and looks for it again"),
        "{said}"
    );
    assert_eq!(cluster.leader(), 1);
    cluster.check(1, "a", 50);
    cluster.check(1, "b", 50);
    // And the member that is not there can be removed.
    cluster.change("remove 2", 2, &[1]);
    cluster.write("c", 50);
}

/// A member that is not reached where the members have it is tried where
/// `--peers` has it, and where the members have it again, in turns: the
/// entry of `--peers` may be the one that is out of date.
#[test]
fn both_addresses_of_a_member_that_is_not_reached_are_tried_in_turns() {
    let Some(mut cluster) = Cluster::started("members-turns", 2, 2) else {
        return;
    };
    cluster.write("a", 10);
    cluster.kill(1);
    cluster.kill(2);

    // Node 2 stays down. At the port of its first thread where the
    // members have it, and at the one `--peers` of node 1 names now, the
    // test notes who knocks.
    let other = free_ports(PORT_STRIDE);
    let knocks: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    for (port, place) in [(cluster.ports[1], "members"), (other, "peers")] {
        // The kernel lets go of what a killed server listened on a moment
        // after the process is gone: its ring is taken down behind it.
        let deadline = Instant::now() + SETTLE;
        let listener = loop {
            match TcpListener::bind(("127.0.0.1", port)) {
                Ok(listener) => break listener,
                Err(error) => assert!(Instant::now() < deadline, "port {port}: {error}"),
            }
            thread::sleep(Duration::from_millis(20));
        };
        let knocks = knocks.clone();
        thread::spawn(move || {
            for knock in listener.incoming().flatten() {
                let mut knocks = knocks.lock().unwrap();
                if knocks.last() != Some(&place) {
                    knocks.push(place);
                }
                drop(knock);
            }
        });
    }
    let peers = format!("1={},2=127.0.0.1:{other}", cluster.address(1));
    let started = cluster.try_start_with(1, &peers, &[], Start::Again);
    assert_eq!(started, Ok(true), "{}", cluster.logged(1));
    eventually("the two addresses are not tried in turns", || {
        knocks.lock().unwrap().len() >= 6
    });
    let knocks = knocks.lock().unwrap();
    assert_eq!(
        knocks[..6],
        ["members", "peers", "members", "peers", "members", "peers"]
    );
}

impl Cluster {
    /// Waits until every thread of every node in `nodes` is connected to
    /// `others` other nodes, and returns how long that took.
    #[track_caller]
    fn connected(&self, nodes: &[u64], others: u64) -> Duration {
        let begun = Instant::now();
        for &node in nodes {
            for shard in 0..THREADS {
                eventually("the nodes are not all connected", || {
                    self.shard(node, shard, "peers_connected") == others
                });
            }
        }
        begun.elapsed()
    }

    /// Starts `node` again on its data directory, listening for the
    /// other nodes at the address `ip` and the ports it had.
    #[track_caller]
    fn start_at(&mut self, node: u64, ip: &str, peers: &[u64]) {
        let listen = format!("{ip}:{}", self.ports[node as usize - 1]);
        let more = ["--peer-listen", listen.as_str()];
        let peers = self.peers(peers);
        let started = self.try_start_with(node, &peers, &more, Start::Again);
        assert_eq!(started, Ok(true), "{}", self.logged(node));
    }
}

/// A node that is started again in a container or a pod keeps its name
/// and has another address. The nodes that went on running look the name
/// up again while they are not connected to it, and dial the node where
/// it is now: nobody restarts them and nobody tells them.
#[test]
fn a_node_that_moved_behind_its_name_is_found_without_a_restart_of_the_others() {
    let mut cluster = Cluster::named("members-name-moved", 3);
    let all = [1, 2, 3];
    if !all
        .iter()
        .all(|node| cluster.start(*node, &all, Start::New))
    {
        return;
    }
    cluster.write("a", 50);
    cluster.connected(&all, 2);

    // The node comes back somewhere else. It does not find the others
    // itself (it would connect to them from where it is, and they would
    // not have to look): they find it. Nothing listens at the old
    // address.
    cluster.kill(3);
    cluster.point(3, "127.0.0.2");
    cluster.lost = true;
    cluster.start_at(3, "127.0.0.2", &all);
    let took = cluster.connected(&all, 2);
    println!("node 3 was found at its new address after {took:?}");
    let port = cluster.ports[2];
    for node in [1, 2] {
        for shard in 0..THREADS as u16 {
            let (new, old) = (port + shard, port + shard);
            let said = format!(
                "shard {shard}: node 3 is dialled at 127.0.0.2:{new} from now on, where \
                 node-3.test:{port} points now; it was dialled at 127.0.0.1:{old}"
            );
            let logged = cluster.logged(node);
            assert!(logged.contains(&said), "node {node}: {logged}");
        }
    }
    // The connections to the new address carry the groups: node 3 and
    // one of the others are a majority.
    cluster.kill(2);
    cluster.write("b", 50);
    let leader = cluster.leader();
    cluster.check(leader, "a", 50);
    cluster.check(leader, "b", 50);
    assert!(cluster.start(2, &all, Start::Again));
    cluster.connected(&all, 2);

    // The node with the lowest id dials the others itself when it comes
    // back, wherever it is then.
    cluster.kill(1);
    cluster.point(1, "127.0.0.3");
    cluster.start_at(1, "127.0.0.3", &all);
    cluster.connected(&all, 2);
    cluster.write("c", 50);
}

/// Every node of a cluster is started again at another address at the
/// same time, behind the names they had, and the names follow a little
/// later: each node starts with the old address of every other node,
/// where nothing is any more, and none of them can reach another. When
/// the names point to where the nodes are, the cluster finds itself: no
/// option names an address, and nobody restarts a node a second time.
#[test]
fn a_cluster_whose_nodes_all_moved_behind_their_names_finds_itself() {
    let mut cluster = Cluster::named("members-all-moved", 3);
    let all = [1, 2, 3];
    if !all
        .iter()
        .all(|node| cluster.start(*node, &all, Start::New))
    {
        return;
    }
    cluster.write("a", 50);
    let leader = cluster.leader();
    for node in all {
        cluster.caught_up(node, leader);
    }
    for node in all {
        cluster.kill(node);
    }
    for node in all {
        cluster.start_at(node, &format!("127.0.1.{node}"), &all);
    }
    // Nobody reaches anybody.
    thread::sleep(Duration::from_secs(2));
    for node in all {
        for shard in 0..THREADS {
            assert_eq!(cluster.shard(node, shard, "peers_connected"), 0);
        }
    }
    for node in all {
        cluster.point(node, &format!("127.0.1.{node}"));
    }
    let took = cluster.connected(&all, 2);
    println!("the cluster found itself {took:?} after the names pointed to its nodes");
    let leader = cluster.leader();
    cluster.check(leader, "a", 50);
    cluster.write("b", 50);
    assert_eq!(cluster.members(leader), counts(3, 0, 0));
}

/// Two nodes, each reached through a wire that holds everything back for
/// a while, so that the test can cut the wires after the node that leads
/// has committed its own removal in the first shard and before the node
/// that stays has heard that it is committed. The node that stays counts
/// two voters still and can do nothing without the other.
///
/// The removed node does not end after a time: it goes on, and says what
/// it waits for. With `stopped`, it is killed in that state and started
/// again, on a shard whose snapshot says that the node was removed. Once
/// the wires are mended the node that stays makes the removal with the
/// help of the one that goes, every shard follows, and the removed node
/// ends.
fn a_removed_leader_is_cut_off_after_the_commit(name: &str, stopped: bool) {
    const DELAY: Duration = Duration::from_millis(300);
    // Three seconds without a leader before a node asks for votes: the
    // wires make an answer take more than half a second.
    let slow = ["--raft-election-ticks", "150", "--raft-snapshot-bytes", "1"];
    let mut cluster = Cluster::new(name, 2);
    let wires = [
        Wire::new(cluster.ports[0], DELAY),
        Wire::new(cluster.ports[1], DELAY),
    ];
    let peers = format!(
        "1=127.0.0.1:{},2=127.0.0.1:{}",
        wires[0].announced, wires[1].announced
    );
    let start = |cluster: &mut Cluster, node: u64, how: Start| {
        let listens = cluster.address(node);
        let more = [&slow[..], &["--peer-listen", &listens]].concat();
        cluster.try_start_with(node, &peers, &more, how)
    };
    for node in [1, 2] {
        match start(&mut cluster, node, Start::New) {
            Ok(true) => {}
            Ok(false) => return,
            Err(status) => panic!("{status}: {}", cluster.logged(node)),
        }
    }
    // Few: every one waits for the wires.
    cluster.write("a", 10);
    let leader = cluster.leader();
    let stays = 3 - leader;
    cluster.caught_up(stays, leader);

    // The removal, and the cut the moment the node that leads has applied
    // it in the first shard: what tells the other node is on the wire.
    let file = cluster.data(leader).join("member-change");
    fs::write(file.with_extension("new"), format!("remove {leader}")).unwrap();
    fs::rename(file.with_extension("new"), &file).unwrap();
    let deadline = Instant::now() + SETTLE;
    while cluster.shard(leader, 0, "members_epoch") == 0 {
        assert!(Instant::now() < deadline, "the removal is not made");
        thread::sleep(Duration::from_millis(2));
    }
    wires.iter().for_each(Wire::cut);
    assert_eq!(
        cluster.shard(stays, 0, "members_epoch"),
        0,
        "the node that stays heard of the commit before the cut"
    );

    // Well past the time after which it used to end.
    thread::sleep(Duration::from_secs(8));
    let said = cluster.logged(leader);
    assert!(
        cluster.info_of(leader).is_some(),
        "the removed node ended: {said}"
    );
    assert!(
        said.contains("no node that stays has said that it has the removal"),
        "{said}"
    );
    assert_eq!(cluster.shard(stays, 0, "members_epoch"), 0);
    assert_eq!(cluster.info(stays, "ready"), "0");

    if stopped {
        let applied = cluster.shard(leader, 0, "applied");
        cluster.kill(leader);
        let again = start(&mut cluster, leader, Start::Again);
        assert_eq!(again, Ok(true), "{}", cluster.logged(leader));
        // The snapshot it starts from is behind the removal.
        let from = format!("from the snapshot at log entry {applied}\n");
        let said = cluster.logged(leader);
        assert!(
            said.contains("shard 0: loaded") && said.contains(&from),
            "{said}"
        );
        // Its first shard stands back and the second is a member.
        thread::sleep(Duration::from_secs(2));
        let said = cluster.logged(leader);
        assert!(cluster.info_of(leader).is_some(), "it ended: {said}");
        assert_eq!(cluster.shard(leader, 0, "members_epoch"), 1, "{said}");
        assert_eq!(cluster.shard(leader, 1, "members_epoch"), 0, "{said}");
    }

    wires.iter().for_each(Wire::mend);
    cluster.stopped_as_removed(leader, &stays.to_string());
    assert_eq!(cluster.leader(), stays);
    assert_eq!(cluster.members(stays), counts(1, 0, 1));
    cluster.check(stays, "a", 10);
    cluster.write("b", 50);
}

#[test]
fn a_removed_leader_waits_for_the_node_that_stays_to_have_the_removal() {
    a_removed_leader_is_cut_off_after_the_commit("members-cut", false);
}

#[test]
fn a_removed_leader_that_is_stopped_while_it_waits_starts_again_and_ends() {
    a_removed_leader_is_cut_off_after_the_commit("members-cut-stopped", true);
}

/// `node.meta` is written anew under another name and put in place: a
/// node that dies in between has the file it had, and brings it forward
/// from its log at the next start.
#[test]
fn a_node_that_dies_while_it_records_the_members_records_them_at_its_next_start() {
    use std::os::unix::process::ExitStatusExt;

    let mut cluster = Cluster::new("members-crash", 2);
    cluster.kill_at = Some("meta-rename");
    if !cluster.start(1, &[1], Start::New) {
        return;
    }
    assert!(cluster.start(2, &[1, 2], Start::Join));
    let meta = cluster.data(1).join("node.meta");
    assert_eq!(cluster.leader(), 1);
    cluster.write("a", 20);
    // The file follows the logs to their first records, and then only the
    // members change.
    eventually("node.meta does not follow the logs", || {
        fs::read_to_string(&meta).is_ok_and(|text| text.contains("\nlogs 1 1\n"))
    });
    let before = fs::read_to_string(&meta).unwrap();
    assert!(before.contains("\nmembers-epoch 0\n"), "{before}");

    let add = format!("add 2 {}", cluster.address(2));
    fs::write(cluster.data(1).join("member-change"), &add).unwrap();
    let status = cluster.exited(1);
    assert_eq!(
        status.signal(),
        Some(libc::SIGKILL),
        "{}",
        cluster.logged(1)
    );
    assert_eq!(fs::read_to_string(&meta).unwrap(), before);
    assert!(cluster.data(1).join("node.meta.tmp").exists());

    // The change is in the log of the first shard: the node has the
    // members of today once it has executed it, and writes them down.
    assert!(cluster.start(1, &[1], Start::Again));
    for node in [1, 2] {
        for shard in 0..THREADS {
            eventually("a shard does not get to the members", || {
                cluster.shard(node, shard, "members_epoch") == 1
            });
        }
    }
    let member = format!("\nmember 2 {} learner\n", cluster.address(2));
    eventually("node.meta is not brought forward", || {
        let now = fs::read_to_string(&meta).unwrap_or_default();
        now.contains("\nmembers-epoch 1\n") && now.contains(&member)
    });
    let now = fs::read_to_string(&meta).unwrap();
    assert!(now.contains("\npeers 1\n"), "the first members stay: {now}");
    assert_eq!(cluster.leader(), 1);
    cluster.caught_up(2, 1);
    cluster.check(1, "a", 20);
}

/// A node that joins with other settings than the cluster's is refused by
/// the members before it has taken anything from them, stops, and leaves
/// nothing behind. One that waits to be added keeps its directory.
#[test]
fn a_joiner_that_is_set_up_differently_stops_and_leaves_nothing() {
    let Some(mut cluster) = Cluster::started("members-mismatch", 2, 3) else {
        return;
    };
    cluster.write("a", 20);
    let peers = cluster.peers(&[1, 2, 3]);
    let other = ["--cluster-id", "8"];
    let started = cluster.try_start_with(3, &peers, &other, Start::Join);
    if started == Ok(true) {
        // It asks the members, which nobody else does for it.
        let status = cluster.exited(3);
        assert!(!status.success(), "{status}");
    }
    let said = cluster.logged(3);
    assert!(said.contains("this node cannot join its cluster"), "{said}");
    assert!(
        said.contains("what the start wrote there is removed"),
        "{said}"
    );
    assert!(!cluster.data(3).exists(), "the directory is left behind");

    // With the settings of the cluster it waits, however long, and its
    // directory is its own.
    assert!(cluster.start(3, &[1, 2, 3], Start::Join));
    for shard in 0..THREADS {
        eventually("the node that joins reaches no member", || {
            cluster.shard(3, shard, "peers_connected") == 2
        });
    }
    thread::sleep(Duration::from_secs(2));
    assert_eq!(cluster.members(3), counts(0, 0, 0));
    assert!(cluster.data(3).join("node.meta").exists());
    assert!(
        !cluster.logged(3).contains("cannot join"),
        "{}",
        cluster.logged(3)
    );

    let add = format!("add 3 {}", cluster.address(3));
    cluster.change(&add, 1, &[1, 2, 3]);
    let leader = cluster.leader();
    cluster.caught_up(3, leader);
    cluster.check(leader, "a", 20);
}

#[test]
fn what_joining_is_not_for_is_refused() {
    let Some(mut cluster) = Cluster::started("members-refused", 1, 3) else {
        return;
    };
    cluster.write("a", 10);

    // A change that does not fit the members is refused where it is
    // asked for, and changes nothing.
    let file = cluster.data(1).join("member-change");
    let refused = cluster.data(1).join("member-change.refused");
    fs::write(&file, "promote 2").unwrap();
    // The answer is written first, and the request taken away behind it.
    eventually("the change is not answered", || {
        refused.exists() && !file.exists()
    });
    assert_eq!(cluster.members(1), counts(1, 0, 0));

    // A node joins on a data directory that holds nothing: not on that of
    // a node,
    cluster.kill(1);
    let status = cluster.try_start(1, &[1, 2], Start::Join).unwrap_err();
    assert_eq!(status.code(), Some(1));
    let said = cluster.logged(1);
    assert!(said.contains("--cluster-state join"), "{said}");
    assert!(said.contains("node.meta"), "{said}");
    // and not on one that holds something else.
    fs::create_dir_all(cluster.data(2)).unwrap();
    fs::write(cluster.data(2).join("notes"), "x").unwrap();
    let status = cluster.try_start(2, &[1, 2], Start::Join).unwrap_err();
    assert_eq!(status.code(), Some(1));
    let said = cluster.logged(2);
    assert!(said.contains("notes"), "{said}");
    let mut names: Vec<String> = fs::read_dir(cluster.data(2))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["LOCK", "notes"], "a refused start writes nothing");
    // It names a node of the cluster beside itself.
    let status = cluster.try_start(3, &[3], Start::Join).unwrap_err();
    assert_eq!(status.code(), Some(2));
    assert!(!cluster.data(3).exists(), "a refused start writes nothing");
    // And a node that is not told to join does not start on nothing.
    let status = cluster.try_start(3, &[1, 3], Start::Again).unwrap_err();
    assert_eq!(status.code(), Some(1));
    let said = cluster.logged(3);
    assert!(said.contains("--cluster-state join"), "{said}");

    // The node whose directory it is starts on it as before.
    assert!(cluster.start(1, &[1], Start::Again));
    assert_eq!(cluster.leader(), 1);
    cluster.check(1, "a", 10);
}
