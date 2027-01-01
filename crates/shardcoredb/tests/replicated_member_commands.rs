//! The `MEMBER` commands on clusters of real server processes on one
//! host: nodes are added, promoted and removed by the commands an operator
//! has, and what the commands promise is looked at from outside.
//!
//! What these tests are about:
//!
//! * the replies and refusals of the commands, on the node that leads and
//!   on the others, and that a command sent again is answered as it was;
//! * `+OK` means that every shard of the node that leads has the change;
//! * a node that joins answers before it is added, says when it is ready,
//!   and serves no key;
//! * the server ended at each place of a change
//!   (`SHARDCOREDB_KILL_AT`: `member-propose`, `member-applied`,
//!   `member-follow`, `meta-write`, `meta-rename`), on the node that leads
//!   and on every node: afterwards the change is made on all nodes once,
//!   and the same command sent again answers `+OK`;
//! * a learner ended at each place of taking in a snapshot
//!   (`install-*`), then promoted;
//! * a node that joins and has a long log and no members yet: it takes no
//!   snapshot before it has them;
//! * a node that was down during two changes, which it gets from the log
//!   or from a snapshot;
//! * a node that is removed stays until every one of its shards has
//!   removed it, and then ends by itself.
//!
//! The ticks are shortened to 20 ms, and a node asks for votes after 50 of
//! them without a leader, so that an election takes a second or two and a
//! leader that misses ticks on a busy machine keeps its place.
#![cfg(all(target_os = "linux", feature = "replication"))]

mod common;

use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{Server, TempDir, try_info_text};
use common::script::request;

const THREADS: usize = 2;
/// Length of a tick in the tests, in milliseconds.
const TICK_MS: u64 = 20;
/// Ticks without a leader after which a node asks for votes: a second.
const ELECTION_TICKS: u64 = 50;
/// How long anything that depends on an election may take.
const SETTLE: Duration = Duration::from_secs(90);
/// Ports between the peer port ranges of two nodes.
const PORT_STRIDE: u16 = 4;
/// A shard snapshots, and cuts its log short, after this much of log.
const SNAPSHOT_BYTES: &str = "16384";
/// Writes that make the logs long enough to be cut short.
const WRITES: usize = 2000;

/// A reply, as far as these tests look at replies.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<String>),
    Array(Vec<String>),
}

fn ok() -> Reply {
    Reply::Simple("OK".to_owned())
}

struct Client {
    stream: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Client {
    fn new(addr: SocketAddr) -> io::Result<Self> {
        let stream = TcpStream::connect(addr)?;
        // A command that changes the members waits for the change.
        stream.set_read_timeout(Some(Duration::from_secs(30)))?;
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
            Some(b'*') => {
                let mut lines = Vec::new();
                for _ in 0..rest.parse::<usize>().expect("a length") {
                    match self.reply()? {
                        Reply::Bulk(Some(line)) => lines.push(line),
                        other => panic!("unexpected element {other:?}"),
                    }
                }
                Reply::Array(lines)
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
            .wrapping_mul(53)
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

/// `true` for a refusal that says that nothing was done and that the
/// command is to be sent again, here or to another node.
fn passes(error: &str) -> bool {
    error.starts_with("READONLY ") || error.starts_with("TRYAGAIN ")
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

/// One member in the reply of `MEMBER LIST`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Listed {
    id: u64,
    addr: String,
    role: String,
    /// In how many shards of the node that was asked it has that role.
    shards: String,
    connected: bool,
    behind: Option<u64>,
}

/// The reply of `MEMBER LIST`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct List {
    epoch: u64,
    highest_id: u64,
    leader: u64,
    members: Vec<Listed>,
}

impl List {
    fn parse(lines: &[String]) -> Self {
        let field = |line: &str, name: &str| -> Option<String> {
            line.split(' ')
                .find_map(|part| part.strip_prefix(name)?.strip_prefix('='))
                .map(str::to_owned)
        };
        let number = |line: &str, name: &str| -> u64 {
            let value = field(line, name).unwrap_or_else(|| panic!("no {name} in {line:?}"));
            value.parse().unwrap()
        };
        let head = lines.first().expect("a first line");
        let member = |line: &String| Listed {
            id: number(line, "id"),
            addr: field(line, "addr").unwrap(),
            role: field(line, "role").unwrap(),
            shards: field(line, "shards").unwrap(),
            connected: number(line, "connected") == 1,
            behind: field(line, "behind").map(|behind| behind.parse().unwrap()),
        };
        Self {
            epoch: number(head, "epoch"),
            highest_id: number(head, "highest_id"),
            leader: number(head, "leader"),
            members: lines[1..].iter().map(member).collect(),
        }
    }

    fn get(&self, id: u64) -> Option<&Listed> {
        self.members.iter().find(|member| member.id == id)
    }

    /// The ids of the members with `role` in every shard of the node.
    fn with_role(&self, role: &str) -> Vec<u64> {
        let all = format!("{THREADS}/{THREADS}");
        let has = |member: &&Listed| member.role == role && member.shards == all;
        self.members
            .iter()
            .filter(has)
            .map(|member| member.id)
            .collect()
    }
}

/// Nodes on one host, numbered from 1, some of which are a cluster.
struct Cluster {
    dirs: Vec<TempDir>,
    ports: Vec<u16>,
    nodes: Vec<Option<Server>>,
    /// The place at which the nodes that are started end themselves
    /// (`SHARDCOREDB_KILL_AT`), if they are to.
    kill_at: Option<&'static str>,
    /// `--raft-snapshot-bytes` of the nodes that are started.
    snapshot_bytes: &'static str,
    /// How many nodes the cluster begins with: those from 1 on.
    founders: u64,
}

impl Cluster {
    /// Chooses the ports and directories of `nodes` nodes and starts none.
    fn new(name: &str, nodes: usize) -> Self {
        Self {
            dirs: (0..nodes).map(|_| TempDir::new(name)).collect(),
            ports: (0..nodes).map(|_| free_ports(PORT_STRIDE)).collect(),
            nodes: (0..nodes).map(|_| None).collect(),
            kill_at: None,
            snapshot_bytes: SNAPSHOT_BYTES,
            founders: 3,
        }
    }

    /// The data directory of `node`.
    fn data(&self, node: u64) -> PathBuf {
        self.dirs[node as usize - 1].path().join("data")
    }

    /// The address of `node` for the other nodes.
    fn address(&self, node: u64) -> String {
        format!("127.0.0.1:{}", self.ports[node as usize - 1])
    }

    /// What `--peers` names for `node`: the nodes the cluster began
    /// with, and the node itself. Later members it learns from the
    /// cluster.
    fn peers(&self, node: u64) -> String {
        let mut nodes: Vec<u64> = (1..=self.founders).collect();
        if node > self.founders {
            nodes.push(node);
        }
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

    /// Starts `node`. `Ok(false)`: io_uring is not available. `Err` with
    /// how it ended if the node ends before it has said where it listens.
    fn try_start(&mut self, node: u64, how: Start) -> Result<bool, ExitStatus> {
        let id = node.to_string();
        let data = self.data(node);
        let peers = self.peers(node);
        let threads = THREADS.to_string();
        let (tick, election) = (TICK_MS.to_string(), ELECTION_TICKS.to_string());
        let mut args = vec!["--peers", &peers, "--node-id", &id];
        args.extend(["--data-dir", data.to_str().unwrap()]);
        args.extend(["--cluster-id", "7", "--threads", &threads]);
        args.extend(["--raft-tick-ms", &tick, "--raft-election-ticks", &election]);
        args.extend(["--raft-snapshot-bytes", self.snapshot_bytes]);
        match how {
            Start::New => args.extend(["--cluster-state", "new"]),
            Start::Join => args.extend(["--cluster-state", "join"]),
            Start::Again => {}
        }
        let mut envs = Vec::new();
        if let Some(place) = self.kill_at {
            envs.push(("SHARDCOREDB_KILL_AT", place));
        }
        // The peer ports of a node that has just ended can still be in
        // use: the start waits for them itself.
        let Some(server) = Server::start_logging_with(&args, &envs, &self.log(node))? else {
            return Ok(false);
        };
        self.nodes[node as usize - 1] = Some(server);
        Ok(true)
    }

    #[track_caller]
    fn start(&mut self, node: u64, how: Start) -> bool {
        self.try_start(node, how).unwrap_or_else(|status| {
            let said = self.logged(node);
            panic!("node {node} failed to start: {status}: {said}")
        })
    }

    /// Starts the nodes 1, 2 and 3 as a new cluster, with room for `room`
    /// nodes. `None`: io_uring is not available.
    fn started(name: &str, room: usize) -> Option<Self> {
        let mut cluster = Self::new(name, room);
        [1, 2, 3]
            .iter()
            .all(|node| cluster.start(*node, Start::New))
            .then_some(cluster)
    }

    fn kill(&mut self, node: u64) {
        let server = self.nodes[node as usize - 1]
            .take()
            .expect("a running node");
        server.stop(libc::SIGKILL);
    }

    /// Starts `node`, which ends by itself, perhaps before it has said
    /// that it is up. Returns how it did.
    fn start_and_end(&mut self, node: u64, how: Start) -> ExitStatus {
        match self.try_start(node, how) {
            Ok(_) => self.exited(node),
            Err(status) => status,
        }
    }

    /// Waits for `node` to end by itself, and returns how it did.
    fn exited(&mut self, node: u64) -> ExitStatus {
        let server = self.nodes[node as usize - 1]
            .take()
            .expect("a running node");
        server.exited()
    }

    /// `true` if `node` was started and has ended by itself since.
    fn gone(&mut self, node: u64) -> bool {
        self.nodes[node as usize - 1]
            .as_mut()
            .is_some_and(Server::gone)
    }

    fn running(&self) -> Vec<u64> {
        (1..=self.nodes.len() as u64)
            .filter(|node| self.nodes[*node as usize - 1].is_some())
            .collect()
    }

    fn addr(&self, node: u64) -> SocketAddr {
        self.nodes[node as usize - 1]
            .as_ref()
            .expect("a running node")
            .addr
    }

    /// The reply of `node` to a command on a connection of its own, or
    /// the error that ended the connection.
    fn try_call(&self, node: u64, args: &[&str]) -> io::Result<Reply> {
        Client::new(self.addr(node))?.try_call(args)
    }

    #[track_caller]
    fn call(&self, node: u64, args: &[&str]) -> Reply {
        self.try_call(node, args)
            .unwrap_or_else(|error| panic!("{args:?} on node {node}: {error}"))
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
    /// themselves, if there is one within `wait`.
    fn leader_within(&self, wait: Duration) -> Option<u64> {
        let served = THREADS.to_string();
        let deadline = Instant::now() + wait;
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
                    return Some(node);
                }
            }
            if Instant::now() >= deadline {
                return None;
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// The same, for a cluster that is to have one.
    #[track_caller]
    fn leader(&self) -> u64 {
        self.leader_within(SETTLE).unwrap_or_else(|| {
            let mut said = String::new();
            for node in self.running() {
                let info = self.info_of(node).unwrap_or_default();
                let log = self.logged(node);
                said.push_str(&format!("\nnode {node}:\n{info}\n{log}\n"));
            }
            panic!("no node leads every shard{said}")
        })
    }

    /// `MEMBER LIST` on `node`.
    #[track_caller]
    fn list(&self, node: u64) -> List {
        match self.call(node, &["MEMBER", "LIST"]) {
            Reply::Array(lines) => List::parse(&lines),
            other => panic!("MEMBER LIST on node {node}: {other:?}"),
        }
    }

    /// Sends a command that changes the members to the node that leads,
    /// and again while it is told to (`-READONLY`, `-TRYAGAIN`) or is not
    /// answered. Returns the reply that is neither.
    #[track_caller]
    fn member(&self, args: &[&str]) -> Reply {
        let deadline = Instant::now() + SETTLE;
        loop {
            assert!(Instant::now() < deadline, "{args:?} is not answered");
            let leader = self.leader();
            match self.try_call(leader, args) {
                Ok(Reply::Error(error)) if passes(&error) => {}
                Ok(reply) => return reply,
                Err(_) => {}
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// Waits until every node of `nodes` lists the same members, each in
    /// every one of its shards, under `epoch`, with these voters and
    /// learners.
    #[track_caller]
    fn agree(&self, nodes: &[u64], epoch: u64, voters: &[u64], learners: &[u64]) {
        let deadline = Instant::now() + SETTLE;
        loop {
            let lists: Vec<Option<List>> = nodes
                .iter()
                .map(|node| match self.try_call(*node, &["MEMBER", "LIST"]) {
                    Ok(Reply::Array(lines)) => Some(List::parse(&lines)),
                    _ => None,
                })
                .collect();
            let as_expected = |list: &Option<List>| {
                list.as_ref().is_some_and(|list| {
                    list.epoch == epoch
                        && list.with_role("voter") == voters
                        && list.with_role("learner") == learners
                        && list.members.len() == voters.len() + learners.len()
                })
            };
            if lists.iter().all(as_expected) {
                return;
            }
            if Instant::now() >= deadline {
                let logs: Vec<String> = nodes
                    .iter()
                    .map(|node| format!("node {node}:\n{}", self.logged(*node)))
                    .collect();
                panic!(
                    "nodes {nodes:?} do not agree on epoch {epoch}, voters {voters:?}, \
                     learners {learners:?}: {lists:?}\n{}",
                    logs.join("\n")
                );
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// Checks that a command that changes the members is refused with
    /// `expected`, by the node that leads.
    #[track_caller]
    fn refused(&self, args: &[&str], expected: &str) {
        match self.member(args) {
            Reply::Error(error) => assert_eq!(error, format!("ERR {expected}"), "{args:?}"),
            other => panic!("{args:?}: {other:?}"),
        }
    }

    /// Waits until the node that leads lists `node` as a learner in
    /// every shard that it is connected to.
    #[track_caller]
    fn learning(&self, node: u64) {
        eventually("the node is not a learner the leader reaches", || {
            let Some(leader) = self.leader_within(Duration::ZERO) else {
                return false;
            };
            let Ok(Reply::Array(lines)) = self.try_call(leader, &["MEMBER", "LIST"]) else {
                return false;
            };
            let list = List::parse(&lines);
            list.with_role("learner") == [node]
                && list.get(node).is_some_and(|member| member.connected)
        });
    }

    /// Promotes the learner `node`, asking again while it is not caught
    /// up.
    #[track_caller]
    fn promote(&self, node: u64) {
        let id = node.to_string();
        let deadline = Instant::now() + SETTLE;
        loop {
            match self.member(&["MEMBER", "PROMOTE", &id]) {
                Reply::Simple(_) => return,
                Reply::Error(error) if error.contains("is not caught up") => {
                    assert!(Instant::now() < deadline, "{error}");
                    thread::sleep(Duration::from_millis(50));
                }
                other => panic!("MEMBER PROMOTE {node}: {other:?}"),
            }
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
            let Ok(mut client) = Client::new(self.addr(leader)) else {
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

    /// Checks on the node that leads that the keys `name:0..count` hold
    /// what [`write`](Self::write) wrote.
    #[track_caller]
    fn check(&self, name: &str, count: usize) {
        let deadline = Instant::now() + SETTLE;
        let mut client = Client::new(self.addr(self.leader())).expect("connect");
        let mut at = 0;
        while at < count {
            let key = format!("{name}:{at}");
            let expected = Reply::Bulk(Some(format!("value:{name}:{at}")));
            match client.try_call(&["GET", &key]) {
                Ok(Reply::Error(_)) | Err(_) => {
                    assert!(Instant::now() < deadline, "GET {key} is not answered");
                    thread::sleep(Duration::from_millis(20));
                    client = Client::new(self.addr(self.leader())).expect("connect");
                }
                Ok(reply) => {
                    assert_eq!(reply, expected, "GET {key}");
                    at += 1;
                }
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

    /// Waits until every node that runs has cut its logs short.
    #[track_caller]
    fn logs_cut(&self) {
        for node in self.running() {
            eventually("a node does not cut its logs short", || {
                let cut = self.info(node, "raft_compactions");
                cut.parse::<u64>().unwrap() >= THREADS as u64
            });
        }
    }

    /// The message with which `node` ends when it finds that it was
    /// removed.
    fn removed_message(node: u64) -> String {
        format!("node {node} is no longer a member of cluster 7: it was removed")
    }

    /// Waits for `node`, which was removed from the cluster, to stop by
    /// itself, and checks what it says.
    #[track_caller]
    fn stopped_as_removed(&mut self, node: u64) {
        let status = self.exited(node);
        let said = self.logged(node);
        assert!(!status.success(), "{status}: {said}");
        assert!(said.contains(&Self::removed_message(node)), "{said}");
        assert!(
            said.contains("The server stops; its data directory is of no further use"),
            "{said}"
        );
    }
}

/// The commands and their replies, where nothing goes wrong: a node is
/// added, promoted, and the nodes the cluster began with are removed,
/// the one that leads among them.
#[test]
fn a_cluster_is_moved_to_other_nodes_by_the_commands() {
    let Some(mut cluster) = Cluster::started("commands", 6) else {
        return;
    };
    cluster.write("a", WRITES);
    cluster.logs_cut();
    let leader = cluster.leader();
    let follower = if leader == 1 { 2 } else { 1 };

    // What every node says before anything has changed.
    cluster.agree(&[1, 2, 3], 0, &[1, 2, 3], &[]);
    let list = cluster.list(leader);
    assert_eq!((list.highest_id, list.leader), (3, leader));
    for node in [1, 2, 3] {
        let member = list.get(node).unwrap();
        assert_eq!(member.addr, cluster.address(node));
        assert!(member.connected && member.behind.is_some(), "{list:?}");
    }
    // Only the node that leads knows how far the others are.
    let list = cluster.list(follower);
    assert_eq!(list.leader, leader);
    assert!(list.members.iter().all(|member| member.behind.is_none()));
    for (name, value) in [
        ("cluster_nodes", "3"),
        ("cluster_voters", "3"),
        ("cluster_learners", "0"),
        ("members_epoch", "0"),
        ("members_diverged", "0"),
    ] {
        assert_eq!(cluster.info(follower, name), value, "{name}");
    }
    let line = cluster.info(leader, "member_2");
    let expected = format!("addr={},role=voter,shards=2/2,", cluster.address(2));
    assert!(line.starts_with(&expected), "{line}");

    // A node that does not lead names the one that does, and does nothing.
    let add4 = ["MEMBER", "ADD", "4", &cluster.address(4)];
    let expected = format!("READONLY Node {leader} leads the cluster; nothing was done");
    for args in [
        &add4[..],
        &["MEMBER", "REMOVE", "3"],
        &["MEMBER", "REMOVE", "9"],
    ] {
        match cluster.call(follower, args) {
            Reply::Error(error) => assert!(error.starts_with(&expected), "{error}"),
            other => panic!("{args:?}: {other:?}"),
        }
    }

    // A node that joins answers before it is added, serves no key, and
    // is not ready.
    assert!(cluster.start(4, Start::Join));
    assert_eq!(cluster.call(4, &["PING"]), Reply::Simple("PONG".to_owned()));
    assert_eq!(cluster.info(4, "ready"), "0");
    let list = cluster.list(4);
    assert_eq!((list.epoch, list.highest_id, list.members.len()), (0, 0, 0));
    for args in [&["GET", "a:0"][..], &["SET", "x", "1"], &add4] {
        match cluster.call(4, args) {
            Reply::Error(error) => assert!(passes(&error), "{args:?}: {error}"),
            other => panic!("{args:?} on a node that joins: {other:?}"),
        }
    }

    // Added, it is a learner in every shard of every node, and ready
    // when it has what the cluster holds.
    assert_eq!(cluster.member(&add4), ok());
    cluster.agree(&[1, 2, 3], 1, &[1, 2, 3], &[4]);
    assert_eq!(cluster.member(&add4), ok());
    eventually("the node that joined is not ready", || {
        cluster.info(4, "ready") == "1"
    });
    cluster.agree(&[1, 2, 3, 4], 1, &[1, 2, 3], &[4]);
    cluster.learning(4);
    for (name, value) in [("cluster_voters", "3"), ("cluster_learners", "1")] {
        assert_eq!(cluster.info(4, name), value, "{name}");
    }
    let line = cluster.info(4, "member_4");
    assert!(
        line.contains("role=learner,shards=2/2,connected=1"),
        "{line}"
    );
    // It was sent what the logs no longer hold. The count is that of the
    // node's last tick.
    eventually("the new node was sent no snapshot", || {
        cluster.info(4, "raft_loads_done").parse::<u64>().unwrap() >= 1
    });
    // A learner leads nothing and serves no key.
    match cluster.call(4, &["GET", "a:0"]) {
        Reply::Error(error) => assert!(error.starts_with("READONLY Node "), "{error}"),
        other => panic!("a learner answered {other:?}"),
    }

    // What the members refuse.
    cluster.refused(
        &["MEMBER", "ADD", "5", &cluster.address(5)],
        "there is a learner already (node 4): promote or remove it first",
    );
    cluster.refused(
        &["MEMBER", "ADD", "4", &cluster.address(5)],
        "node 4 is a member at another address",
    );
    cluster.refused(
        &["MEMBER", "ADD", "2", &cluster.address(5)],
        "node 2 is a member at another address",
    );
    cluster.refused(
        &["MEMBER", "ADD", "5", &cluster.address(2)],
        "the address is that of node 2",
    );
    cluster.refused(&["MEMBER", "PROMOTE", "5"], "node 5 is not a learner");
    cluster.refused(&["MEMBER", "REMOVE", "9"], "node 9 is not a member");
    assert_eq!(cluster.member(&["MEMBER", "PROMOTE", "2"]), ok());
    cluster.agree(&[1, 2, 3, 4], 1, &[1, 2, 3], &[4]);

    // Promoted, it votes.
    cluster.write("b", 100);
    cluster.promote(4);
    cluster.agree(&[1, 2, 3, 4], 2, &[1, 2, 3, 4], &[]);
    assert_eq!(cluster.member(&["MEMBER", "PROMOTE", "4"]), ok());
    assert_eq!(cluster.info(4, "cluster_voters"), "4");

    // The node that leads does not remove itself: it hands leadership
    // over and says so, and the node that leads then removes it.
    let leader = cluster.leader();
    let id = leader.to_string();
    let handing = format!("TRYAGAIN node {leader} is handing leadership to node ");
    let mut handed = false;
    let deadline = Instant::now() + SETTLE;
    loop {
        assert!(Instant::now() < deadline, "node {leader} is not removed");
        let Some(asked) = cluster.leader_within(Duration::from_secs(1)) else {
            continue;
        };
        match cluster.try_call(asked, &["MEMBER", "REMOVE", &id]) {
            Ok(Reply::Simple(_)) => {
                assert_ne!(asked, leader, "the node that led removed itself");
                break;
            }
            Ok(Reply::Error(error)) if error.starts_with(&handing) => {
                assert_eq!(asked, leader, "{error}");
                assert!(error.ends_with("; send the command there"), "{error}");
                handed = true;
            }
            Ok(Reply::Error(error)) => assert!(passes(&error), "{error}"),
            Ok(other) => panic!("MEMBER REMOVE {leader}: {other:?}"),
            Err(_) => {}
        }
        thread::sleep(Duration::from_millis(50));
    }
    assert!(handed, "the node that led was removed without a hand-over");
    cluster.stopped_as_removed(leader);
    let left: Vec<u64> = (1..=4).filter(|node| *node != leader).collect();
    cluster.agree(&left, 3, &left, &[]);
    assert_eq!(cluster.member(&["MEMBER", "REMOVE", &id]), ok());
    // Its id is not used again, and it is not started again.
    cluster.refused(
        &["MEMBER", "ADD", &id, &cluster.address(leader)],
        &format!(
            "node id {leader} is not above the highest id this cluster has had (4); ids are \
             never reused. The lowest free id is 5"
        ),
    );
    assert!(cluster.try_start(leader, Start::Again).is_err());
    let said = cluster.logged(leader);
    assert!(said.contains(&Cluster::removed_message(leader)), "{said}");

    // The other two of the first three follow; the fourth node has
    // everything.
    cluster.write("c", 100);
    let mut left = left;
    while left.len() > 1 {
        let node = left.remove(0);
        let id = node.to_string();
        assert_eq!(cluster.member(&["MEMBER", "REMOVE", &id]), ok(), "{node}");
        cluster.stopped_as_removed(node);
        cluster.agree(&left, 6 - left.len() as u64, &left, &[]);
        cluster.write(&format!("d{node}"), 20);
    }
    assert_eq!(left, [4]);
    assert_eq!(cluster.leader(), 4);
    cluster.refused(
        &["MEMBER", "REMOVE", "4"],
        "node 4 is the only member that votes",
    );
    cluster.check("a", WRITES);
    cluster.check("b", 100);
    cluster.check("c", 100);
    assert_eq!(cluster.info(4, "cluster_voters"), "1");
    assert_eq!(cluster.info(4, "members_epoch"), "5");
}

/// A node that was added under a host name that does not exist is a
/// learner nobody reaches. The cluster goes on, a node of it starts again
/// with that member, and the mistake is repaired by removing the node and
/// adding it under a new id.
#[test]
fn a_node_added_under_a_name_that_does_not_exist_is_removed_and_added_again() {
    let Some(mut cluster) = Cluster::started("name", 5) else {
        return;
    };
    cluster.write("a", 50);
    let wrong = ["MEMBER", "ADD", "4", "no-such-node.invalid:7000"];
    assert_eq!(cluster.member(&wrong), ok());
    cluster.agree(&[1, 2, 3], 1, &[1, 2, 3], &[4]);
    let list = cluster.list(cluster.leader());
    let listed = list.get(4).unwrap();
    assert_eq!(listed.addr, "no-such-node.invalid:7000");
    assert!(!listed.connected, "{list:?}");

    // The same command again is the same answer; the node is neither
    // promoted nor joined by another learner; the cluster serves.
    assert_eq!(cluster.member(&wrong), ok());
    cluster.refused(
        &["MEMBER", "ADD", "5", &cluster.address(5)],
        "there is a learner already (node 4): promote or remove it first",
    );
    match cluster.member(&["MEMBER", "PROMOTE", "4"]) {
        Reply::Error(error) => assert!(
            error.starts_with("ERR node 4 is not caught up: shard 0 has not heard from it"),
            "{error}"
        ),
        other => panic!("a learner that nobody reaches was promoted: {other:?}"),
    }
    cluster.write("b", 50);

    // A node that is started again has the member whose name is not
    // found, and starts.
    let leader = cluster.leader();
    let again = if leader == 3 { 2 } else { 3 };
    cluster.kill(again);
    assert!(cluster.start(again, Start::Again));
    cluster.agree(&[1, 2, 3], 1, &[1, 2, 3], &[4]);
    let leader = cluster.leader();
    cluster.caught_up(again, leader);

    // Repaired: the id is spent, the node comes under the next one.
    assert_eq!(cluster.member(&["MEMBER", "REMOVE", "4"]), ok());
    cluster.refused(
        &["MEMBER", "ADD", "4", &cluster.address(4)],
        "node id 4 is not above the highest id this cluster has had (4); ids are never reused. \
         The lowest free id is 5",
    );
    assert_eq!(
        cluster.member(&["MEMBER", "ADD", "5", &cluster.address(5)]),
        ok()
    );
    assert!(cluster.start(5, Start::Join));
    cluster.learning(5);
    cluster.promote(5);
    cluster.agree(&[1, 2, 3, 5], 4, &[1, 2, 3, 5], &[]);
    let leader = cluster.leader();
    cluster.caught_up(5, leader);
    for name in ["a", "b"] {
        cluster.check(name, 50);
    }
    cluster.write("c", 50);
}

/// An id far above the highest the cluster has had is not taken, the
/// last id there is least of all: ids only go up, and a mistake would
/// spend every id below it. Nor are ports that do not exist or that a
/// member on the same host has. Nodes are added as before afterwards.
#[test]
fn an_id_or_ports_that_would_cost_the_cluster_are_refused() {
    let Some(mut cluster) = Cluster::started("ids", 4) else {
        return;
    };
    cluster.write("a", 20);
    let address = cluster.address(4);
    for id in ["18446744073709551615", "1004"] {
        cluster.refused(
            &["MEMBER", "ADD", id, &address],
            &format!(
                "node id {id} is more than 1000 above the highest id this cluster has had (3); \
                 the lowest free id is 4"
            ),
        );
    }
    // The second thread of node 1 listens where the first of this one
    // would.
    let first = cluster.address(1);
    let port: u16 = first.rsplit(':').next().unwrap().parse().unwrap();
    let taken = format!("127.0.0.1:{}", port + 1);
    cluster.refused(
        &["MEMBER", "ADD", "4", &taken],
        &format!(
            "node 4 at {taken} would take the ports {} to {}, and node 1 at {first} has {port} \
             to {}",
            port + 1,
            port + 2,
            port + 1
        ),
    );
    cluster.refused(
        &["MEMBER", "ADD", "4", "127.0.0.1:65535"],
        "node 4 at 127.0.0.1:65535 needs the ports 65535 to 65536 with 2 threads, and the \
         highest port is 65535",
    );
    // Nothing was spent.
    cluster.agree(&[1, 2, 3], 0, &[1, 2, 3], &[]);
    assert_eq!(cluster.list(cluster.leader()).highest_id, 3);
    assert_eq!(cluster.member(&["MEMBER", "ADD", "4", &address]), ok());
    assert!(cluster.start(4, Start::Join));
    cluster.learning(4);
    cluster.promote(4);
    cluster.agree(&[1, 2, 3, 4], 2, &[1, 2, 3, 4], &[]);
    cluster.check("a", 20);
}

/// A client that has its `+OK` and asks at once is told of the change by
/// `MEMBER LIST` and `INFO`, whichever thread of the node it asks and
/// whichever thread the command was sent to.
#[test]
fn what_a_node_says_after_ok_has_the_change() {
    let Some(mut cluster) = Cluster::started("said", 4) else {
        return;
    };
    cluster.write("a", 20);
    let leader = cluster.leader();
    // A connection to every thread of the node that leads.
    let mut clients: Vec<Option<Client>> = (0..THREADS).map(|_| None).collect();
    eventually("no connection to every thread of the node", || {
        let mut client = Client::new(cluster.addr(leader)).unwrap();
        let Ok(Reply::Integer(core)) = client.try_call(&["DEBUG", "CORE"]) else {
            panic!("DEBUG CORE is answered with an integer");
        };
        clients[core as usize].get_or_insert(client);
        clients.iter().all(Option::is_some)
    });
    let mut clients: Vec<Client> = clients.into_iter().flatten().collect();
    let mut both = request(&[&b"MEMBER"[..], b"LIST"]);
    both.extend(request(&[&b"INFO"[..], b"replication"]));
    // Sends `args` on the connection of thread `through` until it is
    // taken, and returns what every thread says right after the `+OK`.
    let mut said = |through: usize, args: &[&str]| -> Vec<(List, String)> {
        let deadline = Instant::now() + SETTLE;
        loop {
            match clients[through].try_call(args) {
                Ok(Reply::Simple(_)) => break,
                Ok(Reply::Error(error)) if error.contains("is not caught up") => {
                    assert!(Instant::now() < deadline, "{error}");
                    thread::sleep(Duration::from_millis(50));
                }
                other => panic!("{args:?}: {other:?}"),
            }
        }
        // Asked of every thread before any of the answers is read.
        for client in &mut clients {
            client.stream.write_all(&both).unwrap();
        }
        let answers = |client: &mut Client| match (client.reply(), client.reply()) {
            (Ok(Reply::Array(lines)), Ok(Reply::Bulk(Some(info)))) => (List::parse(&lines), info),
            other => panic!("{other:?}"),
        };
        clients.iter_mut().map(answers).collect()
    };
    let has = |info: &str, line: &str| info.lines().any(|found| found == line);
    let epochs = |info: &str, epoch: u64| {
        let of_shard = format!(",members_epoch={epoch}");
        has(info, &format!("members_epoch:{epoch}"))
            && info
                .lines()
                .filter(|line| line.ends_with(&of_shard))
                .count()
                == THREADS
    };

    let address = cluster.address(4);
    for (thread, (list, info)) in said(1, &["MEMBER", "ADD", "4", &address])
        .iter()
        .enumerate()
    {
        assert_eq!(
            (list.epoch, list.with_role("learner")),
            (1, vec![4]),
            "thread {thread}"
        );
        assert!(
            epochs(info, 1) && has(info, "cluster_learners:1"),
            "thread {thread}: {info}"
        );
        assert!(info.contains("\r\nmember_4:"), "thread {thread}: {info}");
    }
    assert!(cluster.start(4, Start::Join));
    cluster.learning(4);
    for (thread, (list, info)) in said(0, &["MEMBER", "PROMOTE", "4"]).iter().enumerate() {
        assert_eq!(
            (list.epoch, list.with_role("voter")),
            (2, vec![1, 2, 3, 4]),
            "thread {thread}"
        );
        assert!(epochs(info, 2), "thread {thread}: {info}");
        assert!(
            has(info, "cluster_voters:4") && has(info, "cluster_learners:0"),
            "thread {thread}: {info}"
        );
    }
    let gone = (1..=3).find(|node| *node != leader).unwrap();
    let rest: Vec<u64> = (1..=4).filter(|node| *node != gone).collect();
    let id = gone.to_string();
    for (thread, (list, info)) in said(1, &["MEMBER", "REMOVE", &id]).iter().enumerate() {
        assert_eq!(
            (list.epoch, list.with_role("voter")),
            (3, rest.clone()),
            "thread {thread}"
        );
        assert_eq!(list.get(gone), None, "thread {thread}");
        assert!(
            epochs(info, 3) && has(info, "cluster_voters:3"),
            "thread {thread}: {info}"
        );
        assert!(
            !info.contains(&format!("\r\nmember_{gone}:")),
            "thread {thread}: {info}"
        );
    }
    cluster.stopped_as_removed(gone);
    cluster.check("a", 20);
}

/// Commands on keys and on the members in one write are answered in the
/// order they came in, the replies behind a change that waits after it,
/// and a read of a key sees the write before it.
#[test]
fn commands_in_one_write_are_answered_in_their_order() {
    let Some(cluster) = Cluster::started("pipeline", 4) else {
        return;
    };
    cluster.write("a", 20);
    let leader = cluster.leader();
    let four = cluster.address(4);
    let commands: [&[&str]; 9] = [
        &["SET", "p:1", "one"],
        &["MEMBER", "ADD", "4", &four],
        &["GET", "p:1"],
        &["MEMBER", "LIST"],
        &["SET", "p:2", "two"],
        &["MEMBER", "PROMOTE", "9"],
        &["MEMBER", "NOPE"],
        &["GET", "p:2"],
        &["MEMBER", "ADD", "4", &four],
    ];
    let mut bytes = Vec::new();
    for command in commands {
        let args: Vec<&[u8]> = command.iter().map(|arg| arg.as_bytes()).collect();
        bytes.extend_from_slice(&request(&args));
    }
    let mut client = Client::new(cluster.addr(leader)).unwrap();
    client.stream.write_all(&bytes).unwrap();
    let mut replies = Vec::new();
    for command in commands {
        replies.push(
            client
                .reply()
                .unwrap_or_else(|error| panic!("{command:?}: {error}")),
        );
    }
    let value = |text: &str| Reply::Bulk(Some(text.to_owned()));
    assert_eq!(replies[0], ok());
    assert_eq!(replies[1], ok());
    assert_eq!(replies[2], value("one"));
    // A list is what the node has when the command is read, which can
    // be before the change in front of it is made.
    match &replies[3] {
        Reply::Array(lines) => assert!(List::parse(lines).epoch <= 1),
        other => panic!("{other:?}"),
    }
    assert_eq!(replies[4], ok());
    assert_eq!(
        replies[5],
        Reply::Error("ERR node 9 is not a learner".to_owned())
    );
    assert!(matches!(&replies[6], Reply::Error(error) if error.starts_with("ERR ")));
    assert_eq!(replies[7], value("two"));
    // The second command for the same node finds the change made, or
    // still being made.
    match &replies[8] {
        Reply::Simple(_) => {}
        Reply::Error(error) => assert!(
            error.starts_with("TRYAGAIN a change of the members is in progress"),
            "{error}"
        ),
        other => panic!("{other:?}"),
    }
    let list = cluster.list(leader);
    assert_eq!((list.epoch, list.with_role("learner")), (1, vec![4]));
}

/// A voter has just ended: what the leader knew of it a moment ago says
/// that it answers. A removal of the other voter would be confirmed by
/// the node that leaves, and would leave the leader with a dead node. It
/// is decided by answers that are newer than the command, and refused.
#[test]
fn a_removal_is_refused_when_a_voter_has_just_ended() {
    let Some(mut cluster) = Cluster::started("fresh", 3) else {
        return;
    };
    cluster.write("a", 20);
    let leader = cluster.leader();
    let ended = if leader == 3 { 2 } else { 3 };
    let other = (1..=3).find(|node| *node != leader && *node != ended);
    let other = other.unwrap();
    cluster.caught_up(ended, leader);
    cluster.caught_up(other, leader);

    cluster.kill(ended);
    let id = other.to_string();
    let began = Instant::now();
    let reply = cluster.try_call(leader, &["MEMBER", "REMOVE", &id]);
    let took = began.elapsed();
    let stop = format!(
        "ERR removing node {other} would leave 2 voters of which 1 answers: the cluster would \
         stop"
    );
    assert_eq!(reply.ok(), Some(Reply::Error(stop)));
    // Not before the members had an election timeout to answer in.
    let timeout = Duration::from_millis(ELECTION_TICKS * TICK_MS);
    assert!(took >= timeout / 2, "refused after {took:?}");
    // Nothing was done: the three are the members, and the cluster serves.
    assert_eq!(cluster.leader(), leader);
    let list = cluster.list(leader);
    assert_eq!((list.epoch, list.with_role("voter")), (0, vec![1, 2, 3]));
    cluster.write("b", 20);
    // Nor does the leader leave: the node it would hand its shards to
    // would be alone with a node that has ended.
    let own = leader.to_string();
    let reply = cluster.try_call(leader, &["MEMBER", "REMOVE", &own]);
    let stop = format!(
        "ERR removing node {leader} would leave 2 voters of which 1 answers: the cluster would \
         stop"
    );
    assert_eq!(reply.ok(), Some(Reply::Error(stop)));
    assert_eq!(cluster.leader(), leader);
    // With the node back, a removal is answered as soon as the two that
    // stay have answered.
    assert!(cluster.start(ended, Start::Again));
    cluster.caught_up(ended, leader);
    let gone = (1..=3).find(|node| *node != leader).unwrap();
    let began = Instant::now();
    assert_eq!(
        cluster.member(&["MEMBER", "REMOVE", &gone.to_string()]),
        ok()
    );
    assert!(began.elapsed() < 5 * timeout, "{:?}", began.elapsed());
    cluster.stopped_as_removed(gone);
    for name in ["a", "b"] {
        cluster.check(name, 20);
    }
}

/// A learner that the leader does not reach is not promoted, and a
/// removal that would leave voters of which no majority answers is
/// refused; the node that does not answer can be removed.
#[test]
fn what_the_cluster_cannot_afford_is_refused() {
    let Some(mut cluster) = Cluster::started("afford", 5) else {
        return;
    };
    cluster.write("a", 50);
    let leader = cluster.leader();

    // Added and never started: nothing is heard from it.
    let add = ["MEMBER", "ADD", "4", &cluster.address(4)];
    assert_eq!(cluster.member(&add), ok());
    for _ in 0..2 {
        match cluster.member(&["MEMBER", "PROMOTE", "4"]) {
            Reply::Error(error) => assert!(
                error.starts_with("ERR node 4 is not caught up: shard 0 has not heard from it"),
                "{error}"
            ),
            other => panic!("a learner that does not run was promoted: {other:?}"),
        }
    }
    let list = cluster.list(cluster.leader());
    assert!(!list.get(4).unwrap().connected, "{list:?}");
    assert_eq!(cluster.member(&["MEMBER", "REMOVE", "4"]), ok());
    cluster.agree(&[1, 2, 3], 2, &[1, 2, 3], &[]);

    // One of the three is down for longer than an election timeout.
    let down = if leader == 3 { 2 } else { 3 };
    let other = (1..=3).find(|node| *node != leader && *node != down);
    let other = other.unwrap();
    cluster.kill(down);
    thread::sleep(Duration::from_millis(3 * ELECTION_TICKS * TICK_MS));
    let would_stop = |node: u64| {
        format!(
            "ERR removing node {node} would leave 2 voters of which 1 answers: the cluster \
             would stop"
        )
    };
    for node in [other, cluster.leader()] {
        let id = node.to_string();
        assert_eq!(
            cluster.member(&["MEMBER", "REMOVE", &id]),
            Reply::Error(would_stop(node)),
            "node {node}"
        );
    }
    cluster.write("b", 50);
    // The node that is down can go: both that are left answer.
    let id = down.to_string();
    assert_eq!(cluster.member(&["MEMBER", "REMOVE", &id]), ok());
    let left: Vec<u64> = (1..=3).filter(|node| *node != down).collect();
    cluster.agree(&left, 3, &left, &[]);
    cluster.write("c", 50);

    // It comes back, is told, and ends. Under its old id it is not
    // taken back, with the directory it had or with an empty one.
    assert!(cluster.start(down, Start::Again));
    cluster.stopped_as_removed(down);
    fs::remove_dir_all(cluster.data(down)).unwrap();
    if cluster.try_start(down, Start::Join) == Ok(true) {
        cluster.stopped_as_removed(down);
    } else {
        let said = cluster.logged(down);
        assert!(said.contains(&Cluster::removed_message(down)), "{said}");
    }
    match cluster.member(&["MEMBER", "ADD", &id, &cluster.address(down)]) {
        Reply::Error(error) => assert!(
            error.contains("is not above the highest id this cluster has had"),
            "{error}"
        ),
        other => panic!("an id was used again: {other:?}"),
    }
    cluster.agree(&left, 3, &left, &[]);

    // Under a new id, on the same machine and address, it is a member
    // again: remove, add, start, promote.
    let add = ["MEMBER", "ADD", "5", &cluster.address(5)];
    assert_eq!(cluster.member(&add), ok());
    assert!(cluster.start(5, Start::Join));
    cluster.learning(5);
    cluster.promote(5);
    let now = [left[0], left[1], 5];
    cluster.agree(&now, 5, &now, &[]);
    for name in ["a", "b", "c"] {
        cluster.check(name, 50);
    }
}

/// Starts the nodes of `nodes` again that have ended, without a place to
/// end at, and adds them to `ended`. Each was ended by a signal.
#[track_caller]
fn revive(cluster: &mut Cluster, nodes: &[u64], ended: &mut Vec<u64>) {
    for node in nodes {
        if !cluster.gone(*node) {
            continue;
        }
        let status = cluster.exited(*node);
        let said = cluster.logged(*node);
        assert_eq!(status.signal(), Some(libc::SIGKILL), "node {node}: {said}");
        ended.push(*node);
        assert!(cluster.start(*node, Start::Again));
    }
}

/// Sends `args` until it is answered `+OK`, to whichever node leads. A
/// node of `nodes` that has ended on the way is started again, without a
/// place to end at. Returns the nodes that ended, by a signal each. With
/// `all`, every node of `nodes` is waited for to end: at a place that a
/// node gets to after the change, the reply can be there first.
#[track_caller]
fn made(cluster: &mut Cluster, args: &[&str], nodes: &[u64], all: bool) -> Vec<u64> {
    let mut ended = Vec::new();
    cluster.kill_at = None;
    let deadline = Instant::now() + SETTLE;
    loop {
        assert!(Instant::now() < deadline, "{args:?} is not made");
        revive(cluster, nodes, &mut ended);
        let Some(leader) = cluster.leader_within(Duration::from_millis(500)) else {
            continue;
        };
        match cluster.try_call(leader, args) {
            Ok(Reply::Simple(_)) => {
                while all && ended.len() < nodes.len() {
                    assert!(Instant::now() < deadline, "only {ended:?} ended");
                    revive(cluster, nodes, &mut ended);
                    thread::sleep(Duration::from_millis(20));
                }
                return ended;
            }
            // A learner is asked for again until it has caught up.
            Ok(Reply::Error(error)) if error.contains("is not caught up") => {}
            Ok(Reply::Error(error)) => assert!(passes(&error), "{args:?}: {error}"),
            Ok(other) => panic!("{args:?}: {other:?}"),
            // The node that was asked has ended, or stopped leading.
            Err(_) => {}
        }
        thread::sleep(Duration::from_millis(50));
    }
}

/// Stops the nodes `nodes` and starts them again, to end at `place`.
fn armed(cluster: &mut Cluster, nodes: &[u64], place: &'static str) {
    for node in nodes {
        cluster.kill(*node);
    }
    cluster.kill_at = Some(place);
    for node in nodes {
        assert!(cluster.start(*node, Start::Again));
    }
    cluster.kill_at = None;
    cluster.leader();
}

/// Every node that can lead ends at `place` when it gets there, during an
/// addition, a promotion and a removal. `all`: every node gets there, not
/// only the one that leads. Whatever ends, the change is made on every
/// node, once, and the command sent again answers `+OK`.
fn killed_at(place: &'static str, all: bool) {
    let Some(mut cluster) = Cluster::started(place, 4) else {
        return;
    };
    cluster.write("a", 100);
    // A node writes `node.meta` when it has caught up as well, and is not
    // to end there.
    eventually("the founding is not finished", || {
        [1, 2, 3].iter().all(|node| {
            cluster.info(*node, "ready") == "1" && cluster.info(*node, "shards_catching_up") == "0"
        })
    });
    armed(&mut cluster, &[1, 2, 3], place);
    let count = |ended: &[u64], what: &str| {
        if all {
            assert_eq!(ended.len(), 3, "{what}: every node ends at {place}");
        } else {
            assert!(!ended.is_empty(), "{what}: no node ended at {place}");
        }
    };

    let add = ["MEMBER", "ADD", "4", &cluster.address(4)];
    let ended = made(&mut cluster, &add, &[1, 2, 3], all);
    count(&ended, "ADD");
    cluster.agree(&[1, 2, 3], 1, &[1, 2, 3], &[4]);
    assert_eq!(cluster.member(&add), ok());
    assert!(cluster.start(4, Start::Join));
    cluster.learning(4);
    cluster.write("b", 100);

    armed(&mut cluster, &[1, 2, 3], place);
    cluster.learning(4);
    let promote = ["MEMBER", "PROMOTE", "4"];
    let ended = made(&mut cluster, &promote, &[1, 2, 3], all);
    count(&ended, "PROMOTE");
    cluster.agree(&[1, 2, 3, 4], 2, &[1, 2, 3, 4], &[]);
    assert_eq!(cluster.member(&promote), ok());

    // The fourth node goes again, with every node to end at the place.
    armed(&mut cluster, &[1, 2, 3], place);
    let remove = ["MEMBER", "REMOVE", "4"];
    let ended = made(&mut cluster, &remove, &[1, 2, 3], all);
    count(&ended, "REMOVE");
    cluster.agree(&[1, 2, 3], 3, &[1, 2, 3], &[]);
    assert_eq!(cluster.member(&remove), ok());
    cluster.stopped_as_removed(4);
    for name in ["a", "b"] {
        cluster.check(name, 100);
    }
    cluster.write("c", 100);
    cluster.check("c", 100);
}

#[test]
fn the_leader_ends_before_it_proposes_a_change() {
    killed_at("member-propose", false);
}

#[test]
fn the_leader_ends_when_the_first_shard_has_applied_a_change() {
    killed_at("member-applied", false);
}

#[test]
fn the_leader_ends_before_another_shard_follows_the_first() {
    killed_at("member-follow", false);
}

#[test]
fn every_node_ends_before_it_writes_the_members_down() {
    killed_at("meta-write", true);
}

#[test]
fn every_node_ends_before_it_puts_the_members_in_place() {
    killed_at("meta-rename", true);
}

/// A learner that ends at each place of taking in a snapshot is started
/// again, catches up and is promoted.
#[test]
fn a_learner_that_ends_while_it_takes_a_snapshot_in_is_promoted_after_its_next_start() {
    let places = [
        "install-chunk",
        "install-sync",
        "install-rename",
        "install-syncdir",
    ];
    let Some(mut cluster) = Cluster::started("install", 3 + places.len()) else {
        return;
    };
    cluster.write("a", WRITES);
    cluster.logs_cut();
    let mut epoch = 0;
    for (at, place) in places.into_iter().enumerate() {
        let node = 4 + at as u64;
        let id = node.to_string();
        assert_eq!(
            cluster.member(&["MEMBER", "ADD", &id, &cluster.address(node)]),
            ok(),
            "{place}"
        );
        cluster.kill_at = Some(place);
        let status = match cluster.try_start(node, Start::Join) {
            Ok(started) => {
                assert!(started, "{place}");
                cluster.exited(node)
            }
            // It got there before it had said where it listens.
            Err(status) => status,
        };
        cluster.kill_at = None;
        let said = cluster.logged(node);
        assert_eq!(status.signal(), Some(libc::SIGKILL), "{place}: {said}");

        assert!(cluster.start(node, Start::Again), "{place}");
        cluster.learning(node);
        cluster.promote(node);
        epoch += 2;
        cluster.agree(&[1, 2, 3, node], epoch, &[1, 2, 3, node], &[]);
        let leader = cluster.leader();
        cluster.caught_up(node, leader);
        cluster.write(&format!("b{node}"), 20);

        // It goes again, so that the next one is the only learner.
        assert_eq!(cluster.member(&["MEMBER", "REMOVE", &id]), ok(), "{place}");
        epoch += 1;
        cluster.agree(&[1, 2, 3], epoch, &[1, 2, 3], &[]);
        cluster.stopped_as_removed(node);
    }
    cluster.check("a", WRITES);
}

/// A node that joins gets a log that is many times as long as a snapshot
/// needs before the entry that adds it, and takes a while to execute it.
/// Until it gets there it has no members. It is not due for a snapshot
/// then, and answers `SAVE` with an error. Once it is there it snapshots
/// by itself and cuts its log.
#[test]
fn a_node_that_joins_takes_no_snapshot_before_it_has_members() {
    const BATCHES: usize = 400;
    let mut cluster = Cluster::new("joins-long", 4);
    // The others keep the log: the node gets entries, not a snapshot.
    cluster.snapshot_bytes = "1073741824";
    if ![1, 2, 3]
        .iter()
        .all(|node| cluster.start(*node, Start::New))
    {
        return;
    }
    // Many small writes: a log that takes longer to execute than to send.
    let value = "v".repeat(64);
    let mut batch = Vec::new();
    for at in 0..500 {
        let key = format!("small:{at}");
        batch.extend(request(&[b"SET", key.as_bytes(), value.as_bytes()]));
    }
    let mut client = Client::new(cluster.addr(cluster.leader())).unwrap();
    for _ in 0..BATCHES {
        client.stream.write_all(&batch).unwrap();
        for _ in 0..500 {
            assert_eq!(client.reply().unwrap(), ok());
        }
    }
    cluster.write("a", 40);
    let add = ["MEMBER", "ADD", "4", &cluster.address(4)];
    assert_eq!(cluster.member(&add), ok());

    cluster.snapshot_bytes = "1048576";
    assert!(cluster.start(4, Start::Join));
    // `SAVE` is answered with `OK` while the node holds nothing.
    let refused = "ERR the snapshot could not be written; see the server's error output";
    let mut client = Client::new(cluster.addr(4)).unwrap();
    let deadline = Instant::now() + SETTLE;
    while client.try_call(&["SAVE"]).unwrap() != Reply::Error(refused.to_owned()) {
        assert!(Instant::now() < deadline, "the node is sent nothing");
        let list = cluster.list(4);
        assert!(
            list.members.is_empty(),
            "the node has members already; the test needs a longer log: {list:?}"
        );
    }
    let said = cluster.logged(4);
    assert!(said.contains("no snapshot on request"), "{said}");

    cluster.agree(&[1, 2, 3, 4], 1, &[1, 2, 3], &[4]);
    eventually("the node does not cut its logs short", || {
        let cut = cluster.info(4, "raft_compactions");
        cut.parse::<u64>().unwrap() >= THREADS as u64
    });
    assert_eq!(cluster.info(4, "raft_loads_done"), "0");
    eventually("the node does not save", || {
        cluster.call(4, &["SAVE"]) == ok()
    });
    let said = cluster.logged(4);
    assert!(!said.contains("cannot write a snapshot"), "{said}");
    cluster.check("a", 40);
}

/// A node that was down during two changes gets them from the log; one
/// whose logs the others have cut short meanwhile, from a snapshot whose
/// members are two changes on. It was started with the `--peers` of
/// before the changes.
#[test]
fn a_node_that_was_down_during_two_changes_has_the_members_of_today() {
    let Some(mut cluster) = Cluster::started("behind", 5) else {
        return;
    };
    cluster.write("a", 50);
    let leader = cluster.leader();
    let down = if leader == 3 { 2 } else { 3 };
    let up: Vec<u64> = (1..=3).filter(|node| *node != down).collect();
    cluster.caught_up(down, leader);

    // From the log.
    cluster.kill(down);
    let add = ["MEMBER", "ADD", "4", &cluster.address(4)];
    assert_eq!(cluster.member(&add), ok());
    assert!(cluster.start(4, Start::Join));
    cluster.learning(4);
    cluster.promote(4);
    assert!(cluster.start(down, Start::Again));
    cluster.agree(&[1, 2, 3, 4], 2, &[1, 2, 3, 4], &[]);
    let loads = |cluster: &Cluster| {
        cluster
            .info(down, "raft_loads_done")
            .parse::<u64>()
            .unwrap()
    };
    assert_eq!(loads(&cluster), 0, "the node was sent a snapshot");
    let leader = cluster.leader();
    cluster.caught_up(down, leader);

    // From a snapshot: two more changes, and enough writes for the
    // others to cut their logs short behind them.
    cluster.kill(down);
    thread::sleep(Duration::from_millis(3 * ELECTION_TICKS * TICK_MS));
    assert_eq!(cluster.member(&["MEMBER", "REMOVE", "4"]), ok());
    cluster.stopped_as_removed(4);
    let add = ["MEMBER", "ADD", "5", &cluster.address(5)];
    assert_eq!(cluster.member(&add), ok());
    cluster.write("b", WRITES);
    cluster.logs_cut();
    for node in &up {
        for shard in 0..THREADS {
            eventually("a node keeps the changes in its log", || {
                cluster.shard(*node, shard, "applied") > 0
                    && cluster
                        .info(*node, "raft_compactions")
                        .parse::<u64>()
                        .unwrap()
                        >= 2 * THREADS as u64
            });
        }
    }
    assert!(cluster.start(down, Start::Again));
    cluster.agree(&[1, 2, 3], 4, &[1, 2, 3], &[5]);
    if loads(&cluster) == 0 {
        for node in cluster.running() {
            eprintln!(
                "node {node}:\n{}",
                cluster.info_of(node).unwrap_or_default()
            );
        }
    }
    eventually("the node is sent no snapshot", || loads(&cluster) >= 1);
    let said = cluster.logged(down);
    assert!(!said.contains("cannot"), "{said}");
    cluster.check("a", 50);
    cluster.check("b", WRITES);
}

/// The node that leads ends when the first shard has removed a node and
/// the second has not. The first shard is left with two voters of which
/// one runs; the second still has the node that is removed, which goes on
/// voting there. When the node that led is back, the removal is finished
/// in both shards, and only then has the removed node ended.
#[test]
fn a_removal_that_the_leader_ends_in_is_finished_when_the_leader_is_back() {
    let mut cluster = Cluster::new("stays", 3);
    cluster.kill_at = Some("member-follow");
    for node in [1, 2, 3] {
        if !cluster.start(node, Start::New) {
            return;
        }
    }
    cluster.kill_at = None;
    cluster.write("a", 50);
    // Only the node that leads is to end there: the others are started
    // again without the place, one after the other.
    let mut armed = vec![1, 2, 3];
    let leader = loop {
        let leader = cluster.leader();
        if !armed.contains(&leader) {
            // The lead has moved to a node that was started again.
            cluster.kill(leader);
            cluster.kill_at = Some("member-follow");
            assert!(cluster.start(leader, Start::Again));
            cluster.kill_at = None;
            armed.push(leader);
            continue;
        }
        armed.retain(|node| *node != leader);
        if armed.is_empty() {
            break leader;
        }
        for node in std::mem::replace(&mut armed, vec![leader]) {
            cluster.kill(node);
            assert!(cluster.start(node, Start::Again));
            cluster.caught_up(node, cluster.leader());
        }
    };
    let removed = if leader == 3 { 2 } else { 3 };
    let left = (1..=3).find(|node| *node != leader && *node != removed);
    let left = left.unwrap();
    cluster.caught_up(removed, leader);
    cluster.caught_up(left, leader);

    // No reply: the node that was asked has ended.
    let id = removed.to_string();
    let reply = cluster.try_call(leader, &["MEMBER", "REMOVE", &id]);
    assert!(reply.is_err(), "{reply:?}");
    let status = cluster.exited(leader);
    assert_eq!(status.signal(), Some(libc::SIGKILL));

    // The first shard has two voters now, of which one runs: it stands
    // still until the other is back. The second shard has three, of
    // which two run, the removed node among them. It goes on if the node
    // that leads it knows that the first shard removed the node, which
    // the node that is left may not know yet: then the change waits for
    // the node that led.
    let deadline = Instant::now() + Duration::from_secs(5);
    let followed = |cluster: &Cluster| {
        cluster.info_of(left).is_some() && cluster.shard(left, 1, "members_epoch") == 1
    };
    while !followed(&cluster) && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(20));
    }
    let alone = followed(&cluster);

    // With the node that led back, the two are the cluster, and the node
    // that was removed ends: every shard has removed it.
    assert!(cluster.start(leader, Start::Again));
    let now = [leader.min(left), leader.max(left)];
    cluster.agree(&now, 1, &now, &[]);
    cluster.stopped_as_removed(removed);
    eprintln!("the second shard followed without the node that led: {alone}");
    assert_eq!(cluster.member(&["MEMBER", "REMOVE", &id]), ok());
    cluster.check("a", 50);
    cluster.write("b", 50);
}

/// What a machine does that has lost its disk and is started under the
/// id it had, on an empty data directory.
mod lost_disk {
    use super::*;

    /// Longer than several elections take.
    const NO_ELECTION: Duration = Duration::from_millis(8 * ELECTION_TICKS * TICK_MS);

    /// Waits up to `wait` for `node` to end by itself. `true` if it did;
    /// the node is then no longer counted as running.
    fn ended_within(cluster: &mut Cluster, node: u64, wait: Duration) -> bool {
        let deadline = Instant::now() + wait;
        loop {
            if cluster.gone(node) {
                cluster.exited(node);
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// The line of `node.meta` on `node` that names the shards that have
    /// not caught up; `None` if all have.
    fn catching_up(cluster: &Cluster, node: u64) -> Option<String> {
        let meta = fs::read_to_string(cluster.data(node).join("node.meta")).ok()?;
        let line = meta.lines().find(|line| line.starts_with("catching-up "));
        line.map(str::to_owned)
    }

    /// Waits until every shard of `node` has caught up, and `node.meta`
    /// says so.
    #[track_caller]
    fn counts_again(cluster: &Cluster, node: u64) {
        // Not every shard has to have said so in this run of the node. None
        // has anything to catch up with before the node is told of the
        // cluster.
        eventually("the node does not catch up with its leaders", || {
            let said = cluster.logged(node);
            let says = |shard| said.contains(&format!("shard {shard} has caught up"));
            (0..THREADS).any(says) && cluster.info(node, "shards_catching_up") == "0"
        });
        eventually("node.meta names shards that have caught up", || {
            catching_up(cluster, node).is_none()
        });
    }

    const LOST: &str = "this member has lost entries that it had acknowledged";

    /// A leader and a node acknowledge writes that the third node, which
    /// is down, does not get. All end, the node that acknowledged loses
    /// its disk, and it is started on an empty directory beside the node
    /// that is behind. Returns the cluster and the nodes: the one that
    /// led, the one that is behind and the one that is empty.
    fn behind_and_empty(name: &str, how: Start) -> Option<(Cluster, u64, u64, u64)> {
        let mut cluster = Cluster::started(name, 3)?;
        cluster.write("a", 40);
        let leader = cluster.leader();
        let others: Vec<u64> = (1..=3).filter(|node| *node != leader).collect();
        let (behind, lost) = (others[0], others[1]);
        cluster.caught_up(behind, leader);
        cluster.caught_up(lost, leader);
        cluster.kill(behind);
        cluster.write("w", 40);
        assert_eq!(cluster.leader(), leader, "the leader changed; run again");
        cluster.caught_up(lost, leader);
        cluster.kill(lost);
        cluster.kill(leader);
        fs::remove_dir_all(cluster.data(lost)).unwrap();
        assert!(cluster.start(behind, Start::Again));
        assert!(cluster.start(lost, how));
        Some((cluster, leader, behind, lost))
    }

    /// Started as one of the nodes of a new cluster, the empty node gives
    /// the node that is behind no vote, so that nobody leads without the
    /// writes that were acknowledged. It is brought up to date when the
    /// node that led is back, and votes from then on.
    #[test]
    fn started_as_new_it_gives_no_vote_until_it_has_caught_up() {
        let Some((mut cluster, leader, behind, lost)) = behind_and_empty("lost-new", Start::New)
        else {
            return;
        };
        // The node that is behind says that the cluster is founded.
        eventually("the node does not hear of its cluster", || {
            catching_up(&cluster, lost).as_deref() == Some("catching-up back 0 1")
        });
        eventually("the node does not say that it lost its directory", || {
            cluster.logged(lost).contains("its data directory was lost")
        });
        assert_eq!(cluster.leader_within(NO_ELECTION), None);
        assert!(!cluster.gone(lost) && !cluster.gone(behind));
        for shard in 0..THREADS {
            assert_eq!(cluster.shard(lost, shard, "commit"), 0);
            let line = cluster.info(lost, &format!("shard_{shard}"));
            assert!(line.contains(",catching_up=back,"), "{line}");
        }
        // Why there is no leader is said where an operator looks.
        assert_eq!(cluster.info(lost, "shards_catching_up"), "2");
        assert_eq!(cluster.info(lost, "ready"), "0");
        assert_eq!(cluster.info(behind, "shards_catching_up"), "0");

        // With the node that led there is a majority that holds the log.
        assert!(cluster.start(leader, Start::Again));
        cluster.check("a", 40);
        cluster.check("w", 40);
        let leads = cluster.leader();
        cluster.caught_up(lost, leads);
        counts_again(&cluster, lost);
        eventually("the node is not ready", || {
            cluster.info(lost, "shards_catching_up") == "0" && cluster.info(lost, "ready") == "1"
        });

        // It counts: with one of the others down, the cluster goes on.
        let down = if leads == lost { behind } else { leads };
        cluster.kill(down);
        cluster.check("w", 40);
        cluster.write("z", 10);
        cluster.check("z", 10);
    }

    /// Started as a node that joins, the empty node is told by the node
    /// that is behind that it is a voter already, and ends.
    #[test]
    fn started_to_join_it_ends_when_a_member_has_it_as_a_voter() {
        let Some((mut cluster, leader, _, lost)) = behind_and_empty("lost-join", Start::Join)
        else {
            return;
        };
        assert_eq!(cluster.leader_within(NO_ELECTION), None);
        assert!(ended_within(&mut cluster, lost, Duration::from_secs(20)));
        let said = cluster.logged(lost);
        assert!(
            said.contains("has this node as a voter") && said.contains(LOST),
            "{said}"
        );
        assert!(cluster.start(leader, Start::Again));
        cluster.check("a", 40);
        cluster.check("w", 40);
    }

    /// The node is sent the log again by a leader that never counted on
    /// it, and is ended with a part of it. Started again, it has not
    /// caught up, and gives no vote to a node that holds everything.
    #[test]
    fn stopped_with_a_part_of_the_log_it_gives_no_vote_after_its_next_start() {
        let mut cluster = Cluster::new("lost-part", 3);
        // The log is not cut short: the node gets entries, not a snapshot.
        cluster.snapshot_bytes = "1073741824";
        if ![1, 2, 3]
            .iter()
            .all(|node| cluster.start(*node, Start::New))
        {
            return;
        }
        let leader = cluster.leader();
        let lost = (1..=3).find(|node| *node != leader).unwrap();
        let third = (1..=3)
            .find(|node| *node != leader && *node != lost)
            .unwrap();
        // Enough that it takes a while to send.
        let value = "v".repeat(256 << 10);
        let mut client = Client::new(cluster.addr(leader)).unwrap();
        for at in 0..240 {
            let key = format!("big:{at}");
            assert_eq!(client.try_call(&["SET", &key, &value]).unwrap(), ok());
        }
        cluster.write("w", 40);
        assert_eq!(cluster.leader(), leader, "the leader changed; run again");
        cluster.caught_up(lost, leader);
        cluster.caught_up(third, leader);
        let all: Vec<u64> = (0..THREADS)
            .map(|shard| cluster.shard(leader, shard, "commit"))
            .collect();

        // The disk is lost, and another node leads: one that has no
        // answer of the node in its term.
        cluster.kill(lost);
        fs::remove_dir_all(cluster.data(lost)).unwrap();
        cluster.kill(leader);
        assert!(cluster.start(leader, Start::Again));
        cluster.leader();
        assert!(cluster.start(lost, Start::New));
        let some = |cluster: &Cluster| {
            cluster.info_of(lost).is_some()
                && (0..THREADS).any(|shard| cluster.shard(lost, shard, "commit") >= 8)
        };
        let deadline = Instant::now() + SETTLE;
        while !some(&cluster) {
            assert!(Instant::now() < deadline, "the node is sent nothing");
        }
        cluster.kill(lost);
        cluster.kill(leader);
        cluster.kill(third);

        // With one node that holds everything, and no other.
        assert!(cluster.start(lost, Start::Again));
        let held: Vec<u64> = (0..THREADS)
            .map(|shard| cluster.shard(lost, shard, "commit"))
            .collect();
        let part = (0..THREADS).any(|shard| held[shard] > 0 && held[shard] < all[shard]);
        assert!(
            part,
            "the node was not stopped in the middle: it holds {held:?} of {all:?}; the test \
             needs a longer log"
        );
        let line = catching_up(&cluster, lost).expect("shards that have not caught up");
        assert!(line.starts_with("catching-up back "), "{line}");
        assert!(cluster.start(third, Start::Again));
        assert_eq!(cluster.leader_within(NO_ELECTION), None);
        assert!(!cluster.gone(lost) && !cluster.gone(third));

        // The third node makes a majority that holds the log.
        assert!(cluster.start(leader, Start::Again));
        cluster.check("w", 40);
        let leads = cluster.leader();
        cluster.caught_up(lost, leads);
        counts_again(&cluster, lost);
        let down = if leads == lost { third } else { leads };
        cluster.kill(down);
        cluster.check("w", 40);
    }

    /// A voter that nobody removed loses its disk while the others run,
    /// and is started under its id as a node that joins. `elect`: the
    /// node that led is ended and started again first, so that no leader
    /// counts on the log of the node that is lost. Either way it is told
    /// that it is a voter, and ends.
    fn joins_a_cluster_that_runs(elect: bool) {
        let Some(mut cluster) = Cluster::started("lost-runs", 3) else {
            return;
        };
        cluster.write("a", 40);
        let leader = cluster.leader();
        let lost = (1..=3).find(|node| *node != leader).unwrap();
        cluster.caught_up(lost, leader);
        cluster.kill(lost);
        fs::remove_dir_all(cluster.data(lost)).unwrap();
        if elect {
            cluster.kill(leader);
            assert!(cluster.start(leader, Start::Again));
            cluster.leader();
        }
        cluster.write("b", 40);

        assert!(cluster.start(lost, Start::Join));
        assert!(ended_within(&mut cluster, lost, Duration::from_secs(20)));
        let said = cluster.logged(lost);
        // Who is first: the members that it is told, or a leader that
        // counted on its log.
        let told = said.contains("has this node as a voter");
        assert!(told || said.contains("counts on this member"), "{said}");
        assert!(said.contains(LOST), "{said}");
        // It is the voter it was to the others, and holds nothing.
        let list = cluster.list(cluster.leader());
        assert_eq!(list.with_role("voter"), [1, 2, 3]);
        cluster.check("a", 40);
        cluster.check("b", 40);
    }

    #[test]
    fn started_to_join_it_ends_beside_the_leader_it_had() {
        joins_a_cluster_that_runs(false);
    }

    #[test]
    fn started_to_join_it_ends_beside_a_leader_that_never_counted_on_it() {
        joins_a_cluster_that_runs(true);
    }

    /// The id of a node that lost its disk is removed, and the machine is
    /// started under that id the moment the command is answered, when a
    /// member may not have applied the removal yet. It ends, however
    /// often it is started.
    #[test]
    fn started_right_after_its_removal_it_ends() {
        let Some(mut cluster) = Cluster::started("lost-removed", 3) else {
            return;
        };
        cluster.write("a", 40);
        let leader = cluster.leader();
        let lost = (1..=3).find(|node| *node != leader).unwrap();
        cluster.caught_up(lost, leader);
        cluster.kill(lost);
        fs::remove_dir_all(cluster.data(lost)).unwrap();
        let id = lost.to_string();
        assert_eq!(cluster.member(&["MEMBER", "REMOVE", &id]), ok());
        for how in [Start::Join, Start::Again, Start::Join] {
            if cluster.try_start(lost, how) != Ok(true) {
                // Refused at the start.
                continue;
            }
            assert!(
                ended_within(&mut cluster, lost, Duration::from_secs(30)),
                "{how:?}: {}",
                cluster.logged(lost)
            );
            let said = cluster.logged(lost);
            let removed = said.contains("is no longer a member");
            assert!(removed || said.contains(LOST), "{how:?}: {said}");
        }
        let others: Vec<u64> = (1..=3).filter(|node| *node != lost).collect();
        assert_eq!(cluster.list(cluster.leader()).with_role("voter"), others);
        cluster.check("a", 40);
        cluster.write("b", 10);
        cluster.check("b", 10);
    }

    /// A learner has no vote to forget. With the leader it had, it is
    /// stopped by that leader's heartbeat; after an election it is sent
    /// the log again and can be promoted.
    fn a_learner_comes_back_empty(elect: bool) {
        let Some(mut cluster) = Cluster::started("lost-learner", 4) else {
            return;
        };
        cluster.write("a", 40);
        let add = ["MEMBER", "ADD", "4", &cluster.address(4)];
        assert_eq!(cluster.member(&add), ok());
        assert!(cluster.start(4, Start::Join));
        cluster.learning(4);
        let leader = cluster.leader();
        cluster.caught_up(4, leader);
        cluster.kill(4);
        fs::remove_dir_all(cluster.data(4)).unwrap();
        if elect {
            cluster.kill(leader);
            cluster.leader();
            assert!(cluster.start(leader, Start::Again));
        }
        cluster.write("b", 40);
        assert!(cluster.start(4, Start::Join));
        if !elect {
            assert!(ended_within(&mut cluster, 4, Duration::from_secs(20)));
            let said = cluster.logged(4);
            assert!(said.contains(LOST), "{said}");
        } else {
            cluster.caught_up(4, cluster.leader());
            counts_again(&cluster, 4);
            cluster.promote(4);
            let list = cluster.list(cluster.leader());
            assert_eq!(list.with_role("voter"), [1, 2, 3, 4]);
        }
        cluster.check("a", 40);
        cluster.check("b", 40);
    }

    #[test]
    fn a_learner_that_comes_back_empty_is_stopped_by_the_leader_it_had() {
        a_learner_comes_back_empty(false);
    }

    #[test]
    fn a_learner_that_comes_back_empty_after_an_election_is_taken_in() {
        a_learner_comes_back_empty(true);
    }

    /// The value of a line of `node.meta` on `node`.
    fn meta(cluster: &Cluster, node: u64, name: &str) -> Option<String> {
        let meta = fs::read_to_string(cluster.data(node).join("node.meta")).ok()?;
        meta.lines()
            .find_map(|line| Some(line.strip_prefix(name)?.strip_prefix(' ')?.to_owned()))
    }

    /// The mark of the cluster that `node` is of, once it is founded.
    fn mark(cluster: &Cluster, node: u64) -> Option<String> {
        let founding = meta(cluster, node, "founding")?;
        let mark = founding.strip_prefix("founded ")?.split(' ').nth(1)?;
        Some(mark.to_owned())
    }

    /// A new cluster is founded by all of its first nodes together. Two of
    /// three do nothing without the third, and say that they wait for it.
    /// With it they begin, each a member that counts from the start.
    #[test]
    fn a_cluster_begins_when_all_of_its_first_nodes_are_there() {
        let mut cluster = Cluster::new("found-late", 3);
        if !(cluster.start(1, Start::New) && cluster.start(2, Start::New)) {
            return;
        }
        for node in [1, 2] {
            eventually("the nodes do not wait for the third only", || {
                cluster.info(node, "founding_waits_for") == "3"
            });
            assert_eq!(cluster.info(node, "founded"), "0");
        }
        assert_eq!(cluster.leader_within(NO_ELECTION), None);
        for node in [1, 2] {
            assert_eq!(cluster.info(node, "ready"), "0");
            assert_eq!(cluster.shard(node, 0, "term"), 0);
            eventually("the node does not say what it waits for", || {
                cluster.logged(node).contains("this node waits for 3.")
            });
        }
        // One of them may end meanwhile, and come back as it likes.
        cluster.kill(2);
        assert!(cluster.start(2, Start::New));

        let began = Instant::now();
        assert!(cluster.start(3, Start::New));
        let leader = cluster.leader();
        eprintln!(
            "three nodes of a new cluster have a leader of every shard after {:?}",
            began.elapsed()
        );
        cluster.write("a", 40);
        let marks: Vec<_> = (1..=3).map(|node| mark(&cluster, node)).collect();
        assert!(marks[0].is_some() && marks.iter().all(|mark| *mark == marks[0]));
        for node in 1..=3 {
            assert_eq!(catching_up(&cluster, node), None);
            assert_eq!(cluster.info(node, "founded"), "1");
            assert_eq!(cluster.info(node, "founding_waits_for"), "");
        }
        cluster.caught_up(if leader == 3 { 2 } else { 3 }, leader);
        cluster.kill(leader);
        cluster.check("a", 40);
        cluster.write("b", 10);
        cluster.check("b", 10);
    }

    /// A founder ends before or between the file operations of either
    /// step of the founding. The others wait for it, or begin without it if
    /// that was the last thing they needed; when it is back, it is a
    /// founder like the others, in every case.
    #[test]
    fn a_founder_that_ends_in_the_middle_of_the_founding_goes_on_with_it() {
        for place in [
            "founding-write",
            "founding-rename",
            "founding-write:2",
            "founding-rename:2",
        ] {
            let mut cluster = Cluster::new("found-ended", 3);
            if !(cluster.start(1, Start::New) && cluster.start(2, Start::New)) {
                return;
            }
            cluster.kill_at = Some(place);
            let status = cluster.start_and_end(3, Start::New);
            let said = cluster.logged(3);
            assert_eq!(status.signal(), Some(libc::SIGKILL), "{place}: {said}");
            assert_eq!(mark(&cluster, 3), None, "{place}");

            cluster.kill_at = None;
            assert!(cluster.start(3, Start::Again), "{place}");
            cluster.leader();
            cluster.write("a", 40);
            for node in 1..=3 {
                assert!(mark(&cluster, node).is_some(), "{place}");
                assert_eq!(mark(&cluster, node), mark(&cluster, 1), "{place}");
                assert_eq!(catching_up(&cluster, node), None, "{place}");
            }
        }
    }

    /// A node ends where `node.meta` is to say that the logs were made, and
    /// where it is to say that they have their first records. Started
    /// again it finds no less than the file says, and goes on.
    #[test]
    fn ended_before_node_meta_says_how_far_the_logs_are_it_goes_on() {
        for place in ["logs-write", "logs-rename", "logs-write:2", "logs-rename:2"] {
            let mut cluster = Cluster::new("logs-ended", 3);
            if !(cluster.start(1, Start::New) && cluster.start(2, Start::New)) {
                return;
            }
            cluster.kill_at = Some(place);
            let status = cluster.start_and_end(3, Start::New);
            let said = cluster.logged(3);
            assert_eq!(status.signal(), Some(libc::SIGKILL), "{place}: {said}");
            let logs = |cluster: &Cluster| {
                let text = fs::read_to_string(cluster.data(3).join("node.meta")).unwrap();
                let line = text.lines().find(|line| line.starts_with("logs "));
                line.map(str::to_owned)
            };
            let before = place.ends_with(":2").then_some("logs 0 0");
            assert_eq!(logs(&cluster).as_deref(), before, "{place}");

            cluster.kill_at = None;
            assert!(cluster.start(3, Start::Again), "{place}");
            cluster.leader();
            cluster.write("a", 40);
            eventually("node.meta does not follow the logs", || {
                logs(&cluster).as_deref() == Some("logs 1 1")
            });
            cluster.check("a", 40);
        }
    }

    /// Before the cluster is founded, a node that loses its directory is
    /// as new as it was: it is founded with the number it has then.
    #[test]
    fn a_founder_that_loses_its_disk_before_the_founding_is_a_founder() {
        let mut cluster = Cluster::new("found-lost", 3);
        if !(cluster.start(1, Start::New) && cluster.start(2, Start::New)) {
            return;
        }
        eventually("the nodes do not hear of each other", || {
            cluster.info(2, "founding_waits_for") == "3"
        });
        cluster.kill(1);
        fs::remove_dir_all(cluster.data(1)).unwrap();
        assert!(cluster.start(1, Start::New));
        assert!(cluster.start(3, Start::New));
        cluster.leader();
        cluster.write("a", 40);
        for node in 1..=3 {
            assert_eq!(catching_up(&cluster, node), None);
        }
    }

    /// Nodes that were started with other first nodes found nothing
    /// together, and say why.
    #[test]
    fn nodes_with_other_first_nodes_found_nothing_together() {
        let mut cluster = Cluster::new("found-differ", 3);
        if !(cluster.start(1, Start::New) && cluster.start(2, Start::New)) {
            return;
        }
        cluster.founders = 1;
        assert!(cluster.start(3, Start::New));
        eventually("the node does not say that the third differs", || {
            cluster.logged(1).contains(
                "node 3 was started to found cluster 7 with the nodes 1, 3, and this node with \
                 the nodes 1, 2, 3",
            )
        });
        assert_eq!(cluster.leader_within(NO_ELECTION), None);
        for node in 1..=3 {
            assert_eq!(cluster.info(node, "founded"), "0");
        }
    }

    /// Waits for `node` to end because its `--peers` are not the first
    /// nodes of the cluster, and returns what it said.
    #[track_caller]
    fn ends_over_its_peers(cluster: &mut Cluster, node: u64, peers: &str) {
        assert!(
            ended_within(cluster, node, Duration::from_secs(40)),
            "node {node} goes on: {}",
            cluster.logged(node)
        );
        let said = cluster.logged(node);
        let lists = format!(
            "was founded by the nodes [1, 2, 3], and this node was started to found one with \
             the nodes {peers}"
        );
        assert!(said.contains(&lists), "{said}");
        assert!(said.contains("If --peers was wrong"), "{said}");
    }

    /// A node that comes back empty with other first nodes than those of
    /// the cluster does not go by them, and ends. Started as the message
    /// says, it is a member again.
    #[test]
    fn a_node_that_comes_back_with_other_first_nodes_ends() {
        let Some(mut cluster) = Cluster::started("lost-peers", 3) else {
            return;
        };
        cluster.write("a", 40);
        cluster.leader();
        cluster.kill(3);
        fs::remove_dir_all(cluster.data(3)).unwrap();
        // A leader that never counted on the node.
        for node in [1, 2] {
            cluster.kill(node);
        }
        for node in [1, 2] {
            assert!(cluster.start(node, Start::Again));
        }
        cluster.leader();
        cluster.founders = 1;
        match cluster.try_start(3, Start::New) {
            Ok(_) => ends_over_its_peers(&mut cluster, 3, "[1, 3]"),
            Err(status) => panic!("{status}: {}", cluster.logged(3)),
        }

        cluster.founders = 3;
        fs::remove_dir_all(cluster.data(3)).unwrap();
        assert!(cluster.start(3, Start::New));
        counts_again(&cluster, 3);
        cluster.check("a", 40);
    }

    /// Writes `node.meta` of `node` as a server did that knew of no
    /// founding.
    fn without_a_mark(cluster: &Cluster, node: u64) {
        let path = cluster.data(node).join("node.meta");
        let text = fs::read_to_string(&path).unwrap();
        let later = ["founding ", "founders ", "founder ", "logs ", "checksum "];
        let mut old = String::from("shardcoredb-node-meta 2\n");
        for line in text.lines().skip(1) {
            if !later.iter().any(|name| line.starts_with(name)) {
                old.push_str(line);
                old.push('\n');
            }
        }
        let checksum = xxhash_rust::xxh3::xxh3_64(old.as_bytes());
        old.push_str(&format!("checksum {checksum:016x}\n"));
        fs::write(path, old).unwrap();
    }

    /// In a cluster without a mark, a node that joined cannot say with
    /// which nodes the cluster began. A node that comes back empty and is
    /// told of the cluster by that one goes by no list: it takes the
    /// members from the cluster. If its own list was wrong, it ends when
    /// it meets a node that knows better.
    #[test]
    fn a_node_that_is_told_by_one_that_joined_goes_by_no_list() {
        for right in [true, false] {
            let Some(mut cluster) = Cluster::started("lost-unsure", 4) else {
                return;
            };
            cluster.leader();
            for node in 1..=3 {
                cluster.kill(node);
                without_a_mark(&cluster, node);
            }
            for node in 1..=3 {
                assert!(cluster.start(node, Start::Again));
            }
            cluster.leader();
            assert!(cluster.start(4, Start::Join));
            let add = ["MEMBER", "ADD", "4", &cluster.address(4)];
            assert_eq!(cluster.member(&add), ok());
            cluster.promote(4);
            cluster.agree(&[1, 2, 3, 4], 2, &[1, 2, 3, 4], &[]);
            cluster.write("a", 40);
            let leader = cluster.leader();
            cluster.caught_up(4, leader);
            for node in 1..=4 {
                cluster.kill(node);
            }
            fs::remove_dir_all(cluster.data(3)).unwrap();

            assert!(cluster.start(4, Start::Again));
            cluster.founders = if right { 3 } else { 1 };
            assert!(cluster.start(3, Start::New));
            eventually("the node is not told of the cluster", || {
                catching_up(&cluster, 3).as_deref() == Some("catching-up back 0 1")
            });
            eventually("the node does not say that it goes by no list", || {
                cluster
                    .logged(3)
                    .contains("this node does not go by --peers")
            });
            assert_eq!(meta(&cluster, 3, "peers").as_deref(), Some("0"));
            eventually("INFO names members that nobody has named", || {
                cluster.info(3, "cluster_nodes") == "0"
            });
            assert_eq!(cluster.info(3, "ready"), "0");
            assert_eq!(cluster.leader_within(NO_ELECTION), None);

            cluster.founders = 3;
            if !right {
                assert!(cluster.start(1, Start::Again));
                ends_over_its_peers(&mut cluster, 3, "[1, 3]");
                continue;
            }
            for node in [1, 2] {
                assert!(cluster.start(node, Start::Again));
            }
            let leader = cluster.leader();
            cluster.caught_up(3, leader);
            counts_again(&cluster, 3);
            cluster.agree(&[1, 2, 3, 4], 2, &[1, 2, 3, 4], &[]);
            cluster.check("a", 40);
        }
    }

    /// A node that came back empty ends between a shard catching up and
    /// `node.meta` saying so, before the file is written and before it is
    /// put in place. The file names both shards still; started again, the
    /// node says that it is not ready, catches up again, and counts.
    #[test]
    fn ended_before_node_meta_says_that_it_has_caught_up_it_catches_up_again() {
        for place in ["meta-write", "meta-rename"] {
            let Some(mut cluster) = Cluster::started("found-again", 3) else {
                return;
            };
            cluster.write("a", 40);
            let first = cluster.leader();
            let lost = (1..=3).find(|node| *node != first).unwrap();
            cluster.caught_up(lost, first);
            cluster.kill(lost);
            fs::remove_dir_all(cluster.data(lost)).unwrap();
            // A leader that never counted on the node sends it the log.
            cluster.kill(first);
            assert!(cluster.start(first, Start::Again));
            let leader = cluster.leader();

            cluster.kill_at = Some(place);
            let status = cluster.start_and_end(lost, Start::New);
            let said = cluster.logged(lost);
            assert_eq!(status.signal(), Some(libc::SIGKILL), "{place}: {said}");
            assert_eq!(
                catching_up(&cluster, lost).as_deref(),
                Some("catching-up back 0 1"),
                "{place}"
            );

            cluster.kill_at = None;
            assert!(cluster.start(lost, Start::Again), "{place}");
            cluster.caught_up(lost, leader);
            counts_again(&cluster, lost);
            eventually("the node is not ready", || {
                cluster.info(lost, "shards_catching_up") == "0"
                    && cluster.info(lost, "ready") == "1"
            });
            cluster.kill(leader);
            cluster.check("a", 40);
            cluster.write("b", 10);
            cluster.check("b", 10);
        }
    }

    /// A cluster that began with one node and grew to three. The first
    /// node loses its disk and is started by the command it was first
    /// started with. Nobody is there to ask but itself, so it founds
    /// another cluster. As soon as the two meet it ends with a message;
    /// the cluster goes on, and takes nothing from it.
    #[test]
    fn the_only_founder_of_a_grown_cluster_that_comes_back_empty_ends() {
        let mut cluster = Cluster::new("found-alone", 3);
        cluster.founders = 1;
        if !cluster.start(1, Start::New) {
            return;
        }
        for node in 2..=3u64 {
            let id = node.to_string();
            assert!(cluster.start(node, Start::Join));
            let add = ["MEMBER", "ADD", &id, &cluster.address(node)];
            assert_eq!(cluster.member(&add), ok());
            cluster.promote(node);
        }
        cluster.agree(&[1, 2, 3], 4, &[1, 2, 3], &[]);
        cluster.write("a", 40);
        let first = mark(&cluster, 1);
        assert!(first.is_some() && first == mark(&cluster, 2) && first == mark(&cluster, 3));
        cluster.kill(1);
        fs::remove_dir_all(cluster.data(1)).unwrap();
        cluster.leader();
        cluster.write("b", 40);

        // The command it is started with every day does not take the empty
        // directory: nobody has said that the cluster is new.
        assert!(!cluster.start_and_end(1, Start::Again).success());
        let said = cluster.logged(1);
        assert!(said.contains("does not exist"), "{said}");
        assert!(said.contains("if nodes were added since"), "{said}");
        assert!(
            said.contains("Do not start it with --cluster-state new"),
            "{said}"
        );

        assert!(cluster.start(1, Start::New));
        let addr = cluster.addr(1);
        let mut answered = 0;
        let deadline = Instant::now() + Duration::from_secs(40);
        while !cluster.gone(1) {
            assert!(
                Instant::now() < deadline,
                "node 1 goes on: {}",
                cluster.logged(1)
            );
            let set = |client: &mut Client| client.try_call(&["SET", "other:cluster", "x"]);
            let reply = Client::new(addr).and_then(|mut client| set(&mut client));
            answered += usize::from(reply.ok() == Some(ok()));
            thread::sleep(Duration::from_millis(20));
        }
        assert!(!cluster.exited(1).success());
        let said = cluster.logged(1);
        assert!(said.contains("and counts this node as a member"), "{said}");
        assert_ne!(mark(&cluster, 1), first);
        eprintln!("the other cluster answered {answered} writes before it ended");

        // Nothing of it is in the cluster, which goes on.
        cluster.check("a", 40);
        cluster.check("b", 40);
        let leader = cluster.leader();
        let get = cluster.call(leader, &["GET", "other:cluster"]);
        assert_eq!(get, Reply::Bulk(None));
        assert_eq!(mark(&cluster, leader), first);
        cluster.write("c", 10);
    }

    /// A cluster that began with node 1 and has grown to three, with a few
    /// writes on all of them. Node 1 is down, and has been out of reach
    /// for two elections. `None`: io_uring is not available.
    fn grown(name: &str) -> Option<Cluster> {
        let mut cluster = Cluster::new(name, 3);
        cluster.founders = 1;
        // One file per log, and no snapshot.
        cluster.snapshot_bytes = "67108864";
        if !cluster.start(1, Start::New) {
            return None;
        }
        for node in 2..=3u64 {
            let id = node.to_string();
            assert!(cluster.start(node, Start::Join));
            let add = ["MEMBER", "ADD", &id, &cluster.address(node)];
            assert_eq!(cluster.member(&add), ok());
            cluster.promote(node);
        }
        cluster.agree(&[1, 2, 3], 4, &[1, 2, 3], &[]);
        cluster.write("a", 20);
        let leader = cluster.leader();
        cluster.caught_up(1, leader);
        cluster.kill(1);
        for round in ["b", "c"] {
            cluster.write(round, 10);
            for node in [2, 3] {
                cluster.kill(node);
                assert!(cluster.start(node, Start::Again));
            }
        }
        cluster.write("d", 10);
        Some(cluster)
    }

    /// What a start of `node` says that is refused. Nothing of its data
    /// directory has changed by it.
    fn refused(cluster: &mut Cluster, node: u64) -> String {
        let list = |cluster: &Cluster| {
            let mut names = Vec::new();
            let mut left = vec![cluster.data(node)];
            while let Some(dir) = left.pop() {
                for entry in fs::read_dir(dir).unwrap() {
                    let path = entry.unwrap().path();
                    match path.is_dir() {
                        true => left.push(path.clone()),
                        false if path.ends_with("LOCK") => {}
                        false => names.push((path.clone(), fs::read(&path).unwrap())),
                    }
                    if path.is_dir() {
                        names.push((path, Vec::new()));
                    }
                }
            }
            names.sort();
            names
        };
        let before = list(cluster);
        assert!(!cluster.start_and_end(node, Start::Again).success());
        assert!(list(cluster) == before, "the start changed the directory");
        cluster.logged(node)
    }

    /// The first node of a cluster that has grown keeps `node.meta` and
    /// loses the directories of its shards. Opened as shards that never
    /// ran, they would have elected a leader by themselves, and the node
    /// would have answered writes that the cluster does not have. It does
    /// not start, and the cluster goes on.
    #[test]
    fn a_node_that_lost_the_directories_of_its_shards_is_refused() {
        let Some(mut cluster) = grown("shards-gone") else {
            return;
        };
        let shard =
            |cluster: &Cluster, shard: usize| cluster.data(1).join(format!("shard-{shard}"));
        let aside = cluster.data(1).with_file_name("aside");
        fs::rename(shard(&cluster, 1), &aside).unwrap();
        let said = refused(&mut cluster, 1);
        let one = "has lost what it held of its shards: the directory shard-1 is not there. No";
        assert!(said.contains(one), "{said}");
        assert!(said.contains("--cluster-state join"), "{said}");

        // In the place of the other: neither is taken.
        let first = shard(&cluster, 0);
        fs::rename(&first, shard(&cluster, 1)).unwrap();
        fs::rename(&aside, &first).unwrap();
        let said = refused(&mut cluster, 1);
        for part in [
            "shard-0 holds a log of shard 1 of 2 of node 1 in cluster 7; ",
            "shard-1 holds a log of shard 0 of 2 of node 1 in cluster 7. ",
        ] {
            assert!(said.contains(part), "{said}");
        }

        for gone in 0..THREADS {
            fs::remove_dir_all(shard(&cluster, gone)).unwrap();
        }
        let said = refused(&mut cluster, 1);
        let both = "the directory shard-0 is not there; the directory shard-1 is not there. ";
        assert!(said.contains(both), "{said}");
        cluster.check("a", 20);
        cluster.check("d", 10);
    }

    /// Directories that were put back as they were: the node goes on.
    #[test]
    fn a_node_whose_directories_are_put_back_goes_on() {
        let Some(mut cluster) = grown("shards-back") else {
            return;
        };
        let (from, to) = (cluster.data(1).join("shard-1"), cluster.data(1).join("x"));
        fs::rename(&from, &to).unwrap();
        refused(&mut cluster, 1);
        fs::rename(&to, &from).unwrap();
        assert!(cluster.start(1, Start::Again));
        let leader = cluster.leader();
        cluster.caught_up(1, leader);
        cluster.check("d", 10);
    }

    /// One file of a shard is gone, of those that a shard that has written
    /// snapshots cannot do without: the snapshot that its log goes on from,
    /// or the newest file of the log. With the file put back the node goes
    /// on.
    #[test]
    fn a_node_that_lost_a_file_its_shard_needs_is_refused() {
        let Some(mut cluster) = Cluster::started("file-gone", 3) else {
            return;
        };
        for round in 0.. {
            assert!(round < 200, "no log was cut short");
            cluster.write(&format!("w{round}"), 50);
            let cut = |node| cluster.info(node, "raft_compactions").parse::<u64>();
            if (1..=3).all(|node| cut(node).unwrap() >= 2 * THREADS as u64) {
                break;
            }
        }
        cluster.logs_cut();
        let lost = (1..=3).find(|node| *node != cluster.leader()).unwrap();
        // The file says what is synced a moment later.
        thread::sleep(Duration::from_millis(1000));
        cluster.kill(lost);
        let aside = cluster.data(lost).with_file_name("aside");
        for (kind, said) in [
            (
                "snap-",
                &["the log follows a snapshot at", "the log begins at"][..],
            ),
            (
                "wal-",
                &["shard-0 holds no log file", "log file in shard-0"],
            ),
        ] {
            fs::create_dir(&aside).unwrap();
            let shard = cluster.data(lost).join("shard-0");
            let mut files: Vec<_> = fs::read_dir(&shard)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .filter(|name| name.starts_with(kind))
                .collect();
            files.sort();
            // Of the snapshots all, of the log the newest.
            let gone = match kind {
                "wal-" => files.split_off(files.len() - 1),
                _ => files,
            };
            assert!(!gone.is_empty(), "no {kind} file");
            for name in &gone {
                fs::rename(shard.join(name), aside.join(name)).unwrap();
            }
            let message = refused(&mut cluster, lost);
            assert!(said.iter().any(|part| message.contains(part)), "{message}");
            for name in &gone {
                fs::rename(aside.join(name), shard.join(name)).unwrap();
            }
            fs::remove_dir(&aside).unwrap();
        }
        assert!(cluster.start(lost, Start::Again));
        let leader = cluster.leader();
        cluster.caught_up(lost, leader);
        cluster.check("w0", 50);
    }

    /// The logs of that node are cut back behind their first record, which
    /// looks like the end of a write that a crash interrupted: the start
    /// takes them. Alone, the node goes by the members the cluster began
    /// with, leads, and answers writes. As soon as it hears from the
    /// cluster it ends, and is counted for nothing that it does not hold.
    #[test]
    fn a_node_that_has_committed_another_log_than_its_cluster_ends() {
        let Some(mut cluster) = grown("another-log") else {
            return;
        };
        cluster.kill(2);
        cluster.kill(3);
        for shard in 0..THREADS {
            let dir = cluster.data(1).join(format!("shard-{shard}"));
            let files: Vec<PathBuf> = fs::read_dir(dir)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect();
            let [log] = &files[..] else {
                panic!("one file is expected: {files:?}");
            };
            // The header of the file, and the first record: its length is
            // in its first four bytes, behind sixteen of its own.
            let bytes = fs::read(log).unwrap();
            let length = u32::from_le_bytes(bytes[64..68].try_into().unwrap());
            fs::write(log, &bytes[..64 + 16 + length as usize]).unwrap();
        }
        assert!(cluster.start(1, Start::Again));
        cluster.write("lost", 40);
        for node in [2, 3] {
            assert!(cluster.start(node, Start::Again));
        }
        assert!(
            ended_within(&mut cluster, 1, Duration::from_secs(20)),
            "node 1 goes on: {}",
            cluster.logged(1)
        );
        let said = cluster.logged(1);
        assert!(said.contains("and has another entry"), "{said}");
        assert!(said.contains("Keep this data directory"), "{said}");
        assert!(!said.contains("Replace it"), "{said}");
        // The cluster has every write of its own, and none of the others.
        for (prefix, count) in [("a", 20), ("b", 10), ("c", 10), ("d", 10)] {
            cluster.check(prefix, count);
        }
        assert!(!cluster.gone(2) && !cluster.gone(3));
        let leader = cluster.leader();
        let keys = cluster.call(leader, &["DBSIZE"]);
        assert_eq!(keys, Reply::Integer(50));
    }
}
