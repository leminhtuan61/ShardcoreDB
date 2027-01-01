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
//! The ticks are shortened to 20 ms, and a node asks for votes after 50 of
//! them without a leader, so that an election takes a second or two and a
//! leader that the machine holds up for a few hundred milliseconds stays
//! the leader.
//!
//! # What the tests take for granted, and what they do not
//!
//! A cluster promises nothing about who leads from one moment to the next:
//! on a busy machine a leader can miss its ticks, and then a command is
//! answered `-TRYAGAIN` or `-READONLY` (nothing was done), or, for a write
//! that is in the log of a leader that has lost contact, the connection is
//! closed without a reply (the write may or may not be done). So:
//!
//! * a command that was refused is sent again to whoever leads then
//!   ([`Leader`]);
//! * a write without a reply is settled before the test goes on: one that
//!   gives the same store when it is done twice is sent again, and one that
//!   does not (`INCR`) is read back behind a later write to the same shard,
//!   which decides whether it was done ([`Leader::settle`]);
//! * a test about what a cluster says while nothing changes is run again
//!   when an election happened in the middle of it ([`steady`]).
//!
//! What a test checks of the writes that were acknowledged is not touched
//! by any of this: an acknowledged write is read back with its value, from
//! whoever leads, and a value that is not the one written fails the test.
#![cfg(all(target_os = "linux", feature = "replication"))]

mod common;

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::atomic::{AtomicI64, AtomicU16, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{Server, TempDir, first_start_args, info_text, try_info_text};
use common::script::request;
use shardcoredb::dispatch::shard_of;

const THREADS: usize = 2;
/// Length of a tick in the tests, in milliseconds.
const TICK_MS: &str = "20";
/// Ticks without a leader after which a node asks for votes: a second.
/// `SHARDCOREDB_TEST_ELECTION_TICKS` says another number; with a few
/// ticks, leaders lose their places all the time on a busy machine, which
/// is a way to run the tests through everything a cluster may answer.
fn election_ticks() -> String {
    std::env::var("SHARDCOREDB_TEST_ELECTION_TICKS").unwrap_or_else(|_| "50".to_owned())
}
/// Bytes of log after which a shard snapshots, and the size its log file
/// is given at once: more than any test writes to a shard, and a quarter
/// of the default, of which three nodes with two shards each take 384 MiB
/// of the disk.
const SNAPSHOT_BYTES: &str = "16777216";
/// How long anything that depends on an election may take.
const SETTLE: Duration = Duration::from_secs(60);
/// How long a client waits for a reply.
const REPLY_TIMEOUT: Duration = Duration::from_secs(30);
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

impl Reply {
    /// The command was not run, and running it again is all there is to
    /// do: its shard had no leader for a moment, or another node leads it
    /// now.
    fn refused(&self) -> bool {
        matches!(self, Reply::Error(error)
            if error.starts_with("TRYAGAIN") || error.starts_with("READONLY"))
    }
}

struct Client {
    stream: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Client {
    fn new(addr: SocketAddr) -> io::Result<Self> {
        let stream = TcpStream::connect(addr)?;
        stream.set_read_timeout(Some(REPLY_TIMEOUT))?;
        stream.set_write_timeout(Some(REPLY_TIMEOUT))?;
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
    /// Before the directories: a node is ended before its data directory
    /// is removed. A node whose directory goes while it runs stops with
    /// an error as soon as it writes there.
    nodes: Vec<Option<Server>>,
    dirs: Vec<TempDir>,
    ports: Vec<u16>,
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
        args.extend(option("--raft-election-ticks", &election_ticks()));
        args.extend(option("--raft-snapshot-bytes", SNAPSHOT_BYTES));
        if self.tell_new && !more.contains(&"--cluster-state") {
            args.extend(first_start_args(&data).iter().map(|arg| (*arg).to_owned()));
        }
        args.extend(more.iter().map(|arg| (*arg).to_owned()));
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        // The peer ports of a node that has just ended can still be in
        // use: the start waits for them itself.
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

    /// Makes `node` stand still (`SIGSTOP`); it does when this returns.
    #[track_caller]
    fn stand_still(&self, node: u64) {
        let server = self.nodes[node as usize - 1].as_ref();
        server.expect("a running node").stand_still();
    }

    /// Waits until `node` has executed what the node that leads has
    /// committed, in every shard.
    #[track_caller]
    fn caught_up(&self, node: u64) {
        for shard in 0..THREADS {
            eventually("the node does not catch up", || {
                let Some(leader) = self.serving() else {
                    return false;
                };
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

    /// The node that serves every shard now, by what the nodes say of
    /// themselves (`ready` and `shards_served` of `INFO replication`), if
    /// there is one.
    fn serving(&self) -> Option<u64> {
        let served = THREADS.to_string();
        self.running().find(|node| {
            let Ok(mut client) = Client::new(self.addr(*node)) else {
                return false;
            };
            let Ok(Reply::Bulk(Some(text))) = client.try_call(&["INFO", "replication"]) else {
                return false;
            };
            let says = |name: &str| {
                text.lines()
                    .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
            };
            says("ready") == Some("1") && says("shards_served") == Some(served.as_str())
        })
    }

    /// The node that serves every shard. Waits for there to be one.
    #[track_caller]
    fn leader(&self) -> u64 {
        let deadline = Instant::now() + SETTLE;
        loop {
            if let Some(node) = self.serving() {
                return node;
            }
            assert!(Instant::now() < deadline, "no node leads every shard");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// The terms of the shards on the nodes that run. No election has
    /// happened between two moments at which they are the same.
    #[track_caller]
    fn terms(&self) -> Vec<(u64, usize, u64)> {
        let mut terms = Vec::new();
        for node in self.running() {
            for shard in 0..THREADS {
                terms.push((node, shard, self.shard(node, shard, "term")));
            }
        }
        terms
    }

    /// What node `node` wrote last, for the message of a test that fails.
    fn last_words(&self, node: u64) -> String {
        let said = self.logged(node);
        let lines: Vec<&str> = said.lines().collect();
        lines[lines.len().saturating_sub(25)..].join("\n")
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

/// Commands that were refused and sent again, and commands that got no
/// reply, in all tests of this run: what the machine did to the leaders.
static REFUSED: AtomicUsize = AtomicUsize::new(0);
static UNANSWERED: AtomicUsize = AtomicUsize::new(0);

impl Drop for Cluster {
    /// A test that fails says what its nodes wrote last, and so does one
    /// with a node that ended by itself.
    fn drop(&mut self) {
        let (refused, unanswered) = (
            REFUSED.load(Ordering::Relaxed),
            UNANSWERED.load(Ordering::Relaxed),
        );
        if refused + unanswered > 0 {
            eprintln!(
                "so far in this run {refused} commands were refused by a node that had led \
                 and were sent again, and {unanswered} got no reply"
            );
        }
        let ended = (1..=self.nodes.len() as u64).any(|node| {
            self.nodes[node as usize - 1]
                .as_mut()
                .is_some_and(Server::gone)
        });
        if !ended && !thread::panicking() {
            return;
        }
        for node in 1..=self.nodes.len() as u64 {
            let state = match self.nodes[node as usize - 1].as_mut().map(Server::gone) {
                None => "is down".to_owned(),
                Some(true) => "ended by itself".to_owned(),
                Some(false) => format!("runs and says:\n{}", self.says(node)),
            };
            eprintln!(
                "--- node {node} wrote last:\n{}\n--- node {node} {state}",
                self.last_words(node)
            );
        }
    }
}

impl Cluster {
    /// What `node`, which runs, says of itself (`INFO replication`), for
    /// the message of a test that fails. A node that stands still does
    /// not answer, and is not waited for long.
    fn says(&self, node: u64) -> String {
        let said = TcpStream::connect(self.addr(node)).and_then(|mut stream| {
            stream.set_read_timeout(Some(Duration::from_secs(2)))?;
            try_info_text(&mut stream, "replication")
        });
        said.unwrap_or_else(|error| format!("nothing ({error})"))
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

/// Runs `test`, which is about what a cluster says while nothing changes
/// in it, and runs it again from the start if it failed and an election
/// happened meanwhile (the terms of the shards are not what they were): on
/// a busy machine a leader can miss its ticks. A test that fails with the
/// terms as they were has failed.
#[track_caller]
fn steady(cluster: &Cluster, test: impl Fn(&Cluster)) {
    for attempt in 1.. {
        cluster.leader();
        let before = cluster.terms();
        let Err(failure) = catch_unwind(AssertUnwindSafe(|| test(cluster))) else {
            return;
        };
        // A leader that has stepped down is a leader again, or another
        // node is, in a later term.
        cluster.leader();
        if attempt == 8 || cluster.terms() == before {
            resume_unwind(failure);
        }
        eprintln!("an election happened during attempt {attempt}; the test is run again");
    }
}

/// A key of shard `shard` that no test writes otherwise.
fn settle_key(shard: usize) -> String {
    (0..)
        .map(|i| format!("settle:{i}"))
        .find(|key| shard_of(key.as_bytes(), THREADS) == shard)
        .expect("a key of every shard")
}

/// What became of a command that was sent once.
enum Sent {
    /// It was run, and this is its reply.
    Reply(Reply),
    /// It was not run (`-TRYAGAIN`, `-READONLY`).
    Refused,
    /// The connection ended without a reply: it was run or it was not.
    Unknown,
}

/// A connection to the node that leads, which is looked for again
/// whenever a command is not taken there.
struct Leader<'a> {
    cluster: &'a Cluster,
    node: u64,
    client: Client,
}

impl<'a> Leader<'a> {
    #[track_caller]
    fn of(cluster: &'a Cluster) -> Self {
        let deadline = Instant::now() + SETTLE;
        loop {
            let node = cluster.leader();
            if let Ok(client) = Client::new(cluster.addr(node)) {
                return Self {
                    cluster,
                    node,
                    client,
                };
            }
            assert!(Instant::now() < deadline, "the leader does not answer");
        }
    }

    /// Goes to the node that leads now.
    #[track_caller]
    fn find(&mut self) {
        *self = Self::of(self.cluster);
    }

    /// Sends a command once. After anything but a reply, the connection
    /// is one to the node that leads then.
    #[track_caller]
    fn once(&mut self, args: &[&str]) -> Sent {
        match self.client.try_call(args) {
            Ok(reply) if reply.refused() => {
                REFUSED.fetch_add(1, Ordering::Relaxed);
                thread::sleep(Duration::from_millis(20));
                self.find();
                Sent::Refused
            }
            Ok(reply) => Sent::Reply(reply),
            Err(_) => {
                UNANSWERED.fetch_add(1, Ordering::Relaxed);
                self.find();
                Sent::Unknown
            }
        }
    }

    /// The reply to a command that gives the same store when it is run
    /// twice (a read, `SET`, `DEL`): it is sent until it is answered. The
    /// second value is `true` if an earlier sending of it may have been
    /// run, so that the reply is that of running it again.
    #[track_caller]
    fn repeated(&mut self, args: &[&str]) -> (Reply, bool) {
        let deadline = Instant::now() + SETTLE;
        let mut again = false;
        loop {
            match self.once(args) {
                Sent::Reply(reply) => return (reply, again),
                Sent::Refused => {}
                Sent::Unknown => again = true,
            }
            assert!(Instant::now() < deadline, "{:?} is not served", args[0]);
        }
    }

    /// See [`repeated`](Self::repeated).
    #[track_caller]
    fn call(&mut self, args: &[&str]) -> Reply {
        self.repeated(args).0
    }

    /// Decides the writes to `shard` that were sent and not answered: an
    /// acknowledged write to the shard. The log of the shard holds every
    /// write before it that was done, and none of the others will ever be
    /// done, so a read that follows tells which is which.
    #[track_caller]
    fn settle(&mut self, shard: usize) {
        assert_eq!(self.call(&["SET", &settle_key(shard), "x"]), ok());
    }

    /// [`settle`](Self::settle) for every shard.
    #[track_caller]
    fn settle_all(&mut self) {
        for shard in 0..THREADS {
            self.settle(shard);
        }
    }

    /// Adds one to the number under `key`, which is `before` and which
    /// nobody else changes, exactly once.
    #[track_caller]
    fn incr(&mut self, key: &str, before: i64) -> i64 {
        let deadline = Instant::now() + SETTLE;
        loop {
            match self.once(&["INCR", key]) {
                Sent::Reply(reply) => {
                    assert_eq!(reply, Reply::Integer(before + 1), "INCR {key}");
                    return before + 1;
                }
                Sent::Refused => {}
                Sent::Unknown => {
                    self.settle(shard_of(key.as_bytes(), THREADS));
                    let now = self.call(&["GET", key]);
                    if now == Reply::Bulk(Some((before + 1).to_string())) {
                        return before + 1;
                    }
                    let unchanged = match before {
                        0 => now == Reply::Bulk(None) || now == Reply::Bulk(Some("0".to_owned())),
                        _ => now == Reply::Bulk(Some(before.to_string())),
                    };
                    assert!(unchanged, "{key} was {before} and is {now:?}");
                }
            }
            assert!(Instant::now() < deadline, "INCR {key} is not served");
        }
    }

    /// The number under `key`, or 0.
    #[track_caller]
    fn number(&mut self, key: &str) -> i64 {
        match self.call(&["GET", key]) {
            Reply::Bulk(None) => 0,
            Reply::Bulk(Some(number)) => number.parse().expect("a number"),
            other => panic!("GET {key}: {other:?}"),
        }
    }

    /// Removes `key`, which is there.
    #[track_caller]
    fn del(&mut self, key: &str) {
        let (reply, again) = self.repeated(&["DEL", key]);
        // An earlier sending without a reply may have removed it.
        let removed = reply == Reply::Integer(1) || (again && reply == Reply::Integer(0));
        assert!(removed, "DEL {key}: {reply:?}");
    }
}

/// Writes the keys `name:from..to` on the node that leads, each
/// acknowledged, and adds one to a counter for each, exactly once.
#[track_caller]
fn write(cluster: &Cluster, name: &str, keys: std::ops::Range<usize>) {
    let mut leader = Leader::of(cluster);
    let mut counter = leader.number("counter");
    for i in keys {
        let (key, value) = (format!("{name}:{i}"), format!("value:{name}:{i}"));
        assert_eq!(leader.call(&["SET", &key, &value]), ok(), "SET {key}");
        counter = leader.incr("counter", counter);
    }
}

/// Checks on the node that leads that the keys `name:0..count` hold what
/// [`write`] wrote.
#[track_caller]
fn check(cluster: &Cluster, name: &str, count: usize) {
    let mut leader = Leader::of(cluster);
    for i in 0..count {
        let key = format!("{name}:{i}");
        let expected = Reply::Bulk(Some(format!("value:{name}:{i}")));
        assert_eq!(leader.call(&["GET", &key]), expected, "GET {key}");
    }
}

#[test]
fn writes_survive_the_leader_and_a_restarted_node_catches_up() {
    let Some(mut cluster) = Cluster::started("failover", 3) else {
        return;
    };
    write(&cluster, "a", 0..150);
    check(&cluster, "a", 150);

    // The leader goes; one of the other two leads and has every write.
    let first = cluster.leader();
    cluster.kill(first);
    check(&cluster, "a", 150);
    assert_eq!(Leader::of(&cluster).number("counter"), 150);
    write(&cluster, "b", 0..150);

    // Another node goes as well: the one that is left is alone, and a
    // write is not acknowledged, for it could be lost.
    let second = cluster.leader();
    assert_ne!(second, first);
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
    write(&cluster, "c", 0..150);
    cluster.caught_up(first);

    // Now the node that was never down goes, and the third comes back
    // without the second and the third round of writes. Whichever of the
    // two leads, the restarted first node is where the writes come from.
    cluster.kill(second);
    assert!(cluster.start(third));
    for name in ["a", "b", "c"] {
        check(&cluster, name, 150);
    }
    assert_eq!(Leader::of(&cluster).number("counter"), 450);
}

/// A node stands still until the leader sends it nothing more, because as
/// much is on its way to it as may be, and is killed then, so that all of
/// it is lost. It is sent everything again when it is back, and not when
/// the leader takes what it sent for lost, ten election timeouts later.
#[test]
fn what_was_on_its_way_to_a_killed_node_is_sent_again_when_it_is_back() {
    const ELECTION_TICKS: u32 = 200;
    let tick: u32 = TICK_MS.parse().unwrap();
    let election = Duration::from_millis(u64::from(ELECTION_TICKS * tick));
    let more = ["--raft-election-ticks", &ELECTION_TICKS.to_string()];
    let mut cluster = Cluster::new("under-way", 3);
    if !(1..=3).all(|node| cluster.start_with(node, &more)) {
        return;
    }
    let leader = cluster.leader();
    let node = leader % 3 + 1;
    cluster.caught_up(node);
    cluster.stand_still(node);
    // All in one shard, and more than the 6 MiB that may be on their way.
    let value = "v".repeat(512 * 1024);
    let mut client = Leader::of(&cluster);
    for _ in 0..20 {
        assert_eq!(client.call(&["SET", &settle_key(0), &value]), ok());
    }
    cluster.kill(node);
    assert!(cluster.start_with(node, &more));
    let back = Instant::now();
    cluster.caught_up(node);
    let took = back.elapsed();
    assert!(
        took < 5 * election,
        "the node had everything after {took:?}"
    );
}

#[test]
fn a_node_that_does_not_lead_names_the_leader() {
    let Some(cluster) = Cluster::started("readonly", 3) else {
        return;
    };
    steady(&cluster, what_the_nodes_say_of_the_leader);
}

/// What every node of three says while one of them leads; see
/// [`a_node_that_does_not_lead_names_the_leader`].
fn what_the_nodes_say_of_the_leader(cluster: &Cluster) {
    write(cluster, "k", 0..20);
    let leader = cluster.leader();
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
    check(cluster, "k", 20);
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
    // One node of three, of a cluster that is not founded: it can elect
    // nobody.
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

    // With all of them the cluster is founded, and one of them leads.
    assert!(cluster.start(3) && cluster.start(1));
    assert_eq!(Leader::of(&cluster).call(&["SET", "k", "v"]), ok());
    eventually("the nodes do not report their connection", || {
        (1..=3).all(|node| {
            (0..THREADS).all(|shard| cluster.shard(node, shard, "peers_connected") == 2)
        })
    });
}

/// Starts two nodes of a cluster of three, waits until they wait for the
/// third to found the cluster, and starts that one with `option value` in the place of what the
/// others have: it must stop, saying `says`, which names its value and
/// that of the others; a node it met must say `others_say`, which names
/// the same two the other way round; and the others must go on waiting.
///
/// The third node is started for the first time, so it has written a data
/// directory by the time another node refuses it. It has taken no part in
/// the cluster, and leaves the directory as it found it: not there, or,
/// with `empty`, there and empty. Started with the settings of the others
/// it then founds the cluster with them, like a node that was never
/// started.
fn refused(
    name: &str,
    third: u64,
    (option, value): (&str, &str),
    says: &str,
    others_say: &str,
    empty: bool,
) {
    let mut cluster = Cluster::new(name, 3);
    let others: Vec<u64> = (1..=3).filter(|node| *node != third).collect();
    if !others.iter().all(|node| cluster.start(*node)) {
        return;
    }
    eventually("the two do not wait for the third", || {
        others
            .iter()
            .all(|node| cluster.info(*node, "founding_waits_for") == third.to_string())
    });

    let data = cluster.data(third);
    if empty {
        std::fs::create_dir(&data).unwrap();
    }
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
    // What it wrote is gone, and it says so.
    assert!(
        said.contains("what the start wrote there is removed"),
        "{said}"
    );
    if empty {
        assert_eq!(names(&data), ["LOCK"], "{said}");
    } else {
        assert!(!data.exists(), "{:?}: {said}", names(&data));
    }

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
    // The two that agree go on.
    for node in &others {
        assert_eq!(cluster.info(*node, "founding_waits_for"), third.to_string());
    }

    // With the settings of the others, the node starts as for the first
    // time, and the cluster begins.
    assert!(cluster.start(third));
    write(&cluster, "k", 0..10);
    cluster.caught_up(third);
    let held = keys(&mut cluster.client(cluster.leader()));
    eventually("the node that joined does not hold the keys", || {
        keys(&mut cluster.client(third)) == held
    });
    write(&cluster, "joined", 0..10);
    check(&cluster, "joined", 10);
}

#[test]
fn a_node_with_another_number_of_threads_is_refused() {
    // The highest id: the others make the connections to it.
    refused(
        "threads",
        3,
        ("--threads", "3"),
        "the peer runs 2 threads, this server runs 3",
        "the peer runs 3 threads, this server runs 2",
        false,
    );
}

#[test]
fn a_node_of_another_cluster_is_refused() {
    // The lowest id: it makes the connections to the others.
    refused(
        "cluster-id",
        1,
        ("--cluster-id", "8"),
        "the peer belongs to cluster 7, this server to cluster 8",
        "the peer belongs to cluster 8, this server to cluster 7",
        true,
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
    const LIFE: Duration = Duration::from_secs(6);
    let life_ms = LIFE.as_millis().to_string();
    let Some(mut cluster) = Cluster::started("expiry", 3) else {
        return;
    };
    let mut nodes = clients(&cluster);
    let mut before = keys(&mut nodes[cluster.leader() as usize - 1]);

    // Keys with a time to live and keys without are written, and every
    // node is seen to hold them all while the first of them has time left.
    // When the machine is too busy for that, the round is of no use (the
    // keys were not seen before they went) and another one is written.
    let mut round = 0;
    loop {
        let began = Instant::now();
        let mut leader = Leader::of(&cluster);
        for i in 0..40 {
            let key = format!("short{round}:{i}");
            assert_eq!(leader.call(&["SET", &key, "v", "PX", &life_ms]), ok());
        }
        for i in 0..10 {
            let key = format!("later{round}:{i}");
            assert_eq!(leader.call(&["SET", &key, "v"]), ok());
            assert_eq!(leader.call(&["PEXPIRE", &key, &life_ms]), Reply::Integer(1));
        }
        for i in 0..10 {
            let key = format!("long{round}:{i}");
            assert_eq!(leader.call(&["SET", &key, "v", "EX", "600"]), ok());
            assert_eq!(
                leader.call(&["SET", &format!("stay{round}:{i}"), "v"]),
                ok()
            );
        }
        let mut seen = false;
        while !seen && began.elapsed() < LIFE - Duration::from_millis(500) {
            seen = nodes.iter_mut().all(|node| keys(node) == before + 70);
            thread::sleep(Duration::from_millis(10));
        }

        // No command comes any more. The followers remove nothing by their
        // own clocks: the leader moves the time of the log, and with it the
        // keys go on every node.
        eventually("the keys expire on every node", || {
            nodes.iter_mut().all(|node| keys(node) == before + 20)
        });
        before += 20;
        if seen {
            break;
        }
        round += 1;
        assert!(
            round < 5,
            "no node was seen to hold the keys before they went"
        );
    }

    let leader = cluster.leader();
    cluster.kill(leader);
    let mut next = Leader::of(&cluster);
    assert_ne!(next.node, leader);
    assert_eq!(keys(&mut next.client), before);
    for i in 0..10 {
        let get =
            |next: &mut Leader, name: &str| next.call(&["GET", &format!("{name}{round}:{i}")]);
        assert_eq!(get(&mut next, "short"), Reply::Bulk(None));
        assert_eq!(get(&mut next, "later"), Reply::Bulk(None));
        let stay = format!("stay{round}:{i}");
        assert_eq!(next.call(&["TTL", &stay]), Reply::Integer(-1));
        let Reply::Integer(left) = next.call(&["TTL", &format!("long{round}:{i}")]) else {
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

    // Writes in batches until the node that leads has refused 100 of them
    // for want of memory: the keys that were acknowledged. A write that
    // was told to try again was not done; one whose connection ended
    // without a reply is not counted as acknowledged, whatever became of
    // it.
    let fill = |cluster: &Cluster, name: &str| -> Vec<usize> {
        let mut leader = Leader::of(cluster);
        let (mut stored, mut refused) = (Vec::new(), 0);
        let mut next = 0;
        while refused < 100 {
            assert!(next < 40_000, "the leader never gets full");
            let mut batch = Vec::new();
            for i in next..next + BATCH {
                let (key, value) = (format!("{name}:{i}"), value(i));
                batch.extend(request(&[b"SET", key.as_bytes(), value.as_bytes()]));
            }
            let mut answered = leader.client.stream.write_all(&batch).is_ok();
            let mut moved = !answered;
            for i in next..next + BATCH {
                if !answered {
                    break;
                }
                match leader.client.reply() {
                    Ok(Reply::Simple(_)) => stored.push(i),
                    Ok(reply) if reply.refused() => moved = true,
                    Ok(Reply::Error(error)) => {
                        assert!(error.starts_with("OOM "), "{error}");
                        refused += 1;
                    }
                    Ok(other) => panic!("SET is answered with {other:?}"),
                    Err(_) => (answered, moved) = (false, true),
                }
            }
            if moved {
                leader.find();
            }
            next += BATCH;
        }
        stored
    };
    // Every write that was sent is decided, and every node holds what
    // the leader holds: the number of keys.
    let settled = |cluster: &Cluster| -> i64 {
        Leader::of(cluster).settle_all();
        let mut nodes: Vec<Client> = (cluster.running().map(|node| cluster.client(node))).collect();
        let mut held = 0;
        eventually("every node holds what the leader holds", || {
            held = keys(&mut cluster.client(cluster.leader()));
            nodes.iter_mut().all(|node| keys(node) == held)
        });
        held
    };

    let mut stored = fill(&cluster, "first");
    assert!(stored.len() > 1000, "{} writes fit", stored.len());
    // Room for the write that finds the next leader.
    let mut leader = Leader::of(&cluster);
    for i in stored.split_off(stored.len() - 50) {
        leader.del(&format!("first:{i}"));
    }
    drop(leader);
    let held = settled(&cluster);

    let leader = cluster.leader();
    cluster.kill(leader);
    let mut next = Leader::of(&cluster);
    assert_ne!(next.node, leader);
    assert_eq!(keys(&mut next.client), held);
    for &i in &stored {
        let key = format!("first:{i}");
        assert!(
            next.call(&["GET", &key]) == Reply::Bulk(Some(value(i))),
            "{key} is not what was acknowledged"
        );
    }
    // The node that leads now is as full, and says so.
    let more = fill(&cluster, "second");
    assert!(more.len() < stored.len(), "{} more writes fit", more.len());
    for &i in &more {
        let key = format!("second:{i}");
        assert!(
            next.call(&["GET", &key]) == Reply::Bulk(Some(value(i))),
            "{key} is not what was acknowledged"
        );
    }
    next.del(&format!("first:{}", stored[0]));
}

/// The reply to a command of a test that needs one connection to one
/// leader from its first command to its last: `None` if the command was
/// refused or the connection ended, which makes what the test has done so
/// far of no use.
fn unmoved(reply: io::Result<Reply>) -> Option<Reply> {
    reply.ok().filter(|reply| !reply.refused())
}

/// On the node that leads, `DBSIZE`, `INFO` and `DEBUG KEYS`, which name no
/// key, and `EXISTS` and `MGET` on keys of every shard are answered with
/// the writes sent before them in the same pipeline.
#[test]
fn a_command_on_the_whole_server_sees_the_writes_before_it_in_its_pipeline() {
    const KEYS: usize = 100;
    const ROUNDS: usize = 10;
    let Some(cluster) = Cluster::started("server-wide", 3) else {
        return;
    };
    // A round is one pipeline on one connection, with the counts taken on
    // that connection before it. If the node stops leading in the middle,
    // the round says nothing and is begun again with keys of its own,
    // once the writes it had sent are decided.
    let round = |attempt: usize| -> Option<()> {
        let mut leader = Leader::of(&cluster);
        leader.settle_all();
        let c = &mut leader.client;
        let Reply::Integer(core) = unmoved(c.try_call(&["DEBUG", "CORE"]))? else {
            panic!("DEBUG CORE is answered with an integer");
        };
        let Reply::Integer(mut total) = unmoved(c.try_call(&["DBSIZE"]))? else {
            panic!("DBSIZE is answered with an integer");
        };
        let Reply::Integer(mut own) = unmoved(c.try_call(&["DEBUG", "KEYS"]))? else {
            panic!("DEBUG KEYS is answered with an integer");
        };
        let keys: Vec<String> = (0..KEYS).map(|i| format!("r{attempt}:{i}")).collect();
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
        c.stream.write_all(&pipeline).ok()?;
        total += KEYS as i64;
        let here = |key: &&String| shard_of(key.as_bytes(), THREADS) == core as usize;
        own += keys.iter().filter(here).count() as i64;

        // Every reply first: a node that stops leading in the middle
        // refuses from there on.
        let mut replies = Vec::new();
        for _ in 0..KEYS + 5 {
            replies.push(unmoved(c.reply())?);
        }
        for _ in &keys {
            replies.push(unmoved(c.reply())?);
        }
        let mut replies = replies.into_iter();
        let mut reply = || replies.next().expect("a reply");
        for _ in &keys {
            assert_eq!(reply(), ok());
        }
        assert_eq!(reply(), Reply::Integer(total), "DBSIZE");
        let Reply::Bulk(Some(keyspace)) = reply() else {
            panic!("INFO is answered with text");
        };
        let line = format!("db0:keys={total},");
        assert!(keyspace.contains(&line), "INFO keyspace: {keyspace}");
        assert_eq!(reply(), Reply::Integer(own), "DEBUG KEYS");
        assert_eq!(reply(), Reply::Integer(KEYS as i64), "EXISTS");
        assert_eq!(reply(), Reply::Array(KEYS), "MGET");
        for _ in &keys {
            assert_eq!(reply(), Reply::Bulk(Some("v".to_owned())));
        }
        Some(())
    };
    let (mut done, mut attempt) = (0, 0);
    while done < ROUNDS {
        assert!(
            attempt < 6 * ROUNDS,
            "the node that leads changes all the time"
        );
        done += usize::from(round(attempt).is_some());
        attempt += 1;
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
    let mut leader = Leader::of(&cluster);
    let Reply::Integer(before) = leader.call(&["DBSIZE"]) else {
        panic!("DBSIZE is answered with an integer");
    };
    let (sent, acknowledged) = (AtomicI64::new(0), AtomicI64::new(0));
    let running = AtomicUsize::new(WRITERS);
    thread::scope(|scope| {
        for writer in 0..WRITERS {
            let cluster = &cluster;
            let (sent, acknowledged) = (&sent, &acknowledged);
            // Also when the writer fails: the loop below ends then, too.
            let done = Done(&running);
            scope.spawn(move || {
                let _done = done;
                let mut leader = Leader::of(cluster);
                for i in 0..PER_WRITER {
                    // A key of its own, so a write that is sent again
                    // after it got no reply adds no second key.
                    sent.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(leader.call(&["SET", &format!("w{writer}:{i}"), "v"]), ok());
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
                let key = format!("reader:{own}");
                if pipelined {
                    requests.extend(request(&[b"SET", key.as_bytes(), b"v"]));
                }
                requests.extend(request(&[b"DBSIZE"]));
                let c = &mut leader.client;
                let mut replies = c.stream.write_all(&requests).ok().and_then(|()| {
                    let set = if pipelined {
                        Some(unmoved(c.reply())?)
                    } else {
                        None
                    };
                    Some((set, unmoved(c.reply())?))
                });
                if pipelined {
                    // The write is done by the time the next count is
                    // asked for, whatever became of this sending of it.
                    if replies.is_none() {
                        assert_eq!(leader.call(&["SET", &key, "v"]), ok());
                    }
                    own += 1;
                }
                // A count that was refused, or whose connection ended, is
                // no count.
                let Some((set, count)) = replies.take() else {
                    leader.find();
                    continue;
                };
                assert!(set.as_ref().is_none_or(|set| *set == ok()), "{set:?}");
                let Reply::Integer(keys) = count else {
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
        assert_eq!(leader.call(&["DBSIZE"]), Reply::Integer(before + all));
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

/// Has node `lost`, which holds everything the leader has committed, come
/// back with less of its log than it had acknowledged: it is ended, `lose`
/// changes its data directory, and it is started with `more`. It must stop
/// by itself and say why.
///
/// Only a leader that was the leader while the node acknowledged its
/// entries knows how far the log of the node went. If another election
/// happens before the node hears from that leader (on a busy machine a
/// leader can miss its ticks), the node is taken for one that is merely
/// behind and is given the log again, which is what the server does and
/// says it does. Then the node holds everything once more, and is made to
/// lose it again.
fn comes_back_having_lost_entries(
    cluster: &mut Cluster,
    lost: u64,
    more: &[&str],
    lose: impl Fn(&Cluster),
) {
    for attempt in 1.. {
        if cluster.running().any(|node| node == lost) {
            cluster.caught_up(lost);
            cluster.kill(lost);
        }
        lose(cluster);
        cluster.leader();
        let before = cluster.terms();
        let status = match cluster.try_start_with(lost, more) {
            Ok(started) => {
                assert!(started, "io_uring was there for the other nodes");
                cluster.stopped_or_taken_back(lost, &before)
            }
            Err(status) => Some(status),
        };
        if let Some(status) = status {
            stopped_for_lost_entries(cluster, lost, status);
            return;
        }
        assert!(attempt < 5, "an election in each of {attempt} attempts");
        eprintln!("an election happened before node {lost} heard from the leader it had");
    }
}

impl Cluster {
    /// Waits for `node` to end by itself, and returns how it did; or, if
    /// the terms of the other nodes are no longer `before` and the node
    /// is a member like any other again (`ready`), returns `None`.
    #[track_caller]
    fn stopped_or_taken_back(
        &mut self,
        node: u64,
        before: &[(u64, usize, u64)],
    ) -> Option<ExitStatus> {
        let at = node as usize - 1;
        let deadline = Instant::now() + SETTLE;
        loop {
            if self.nodes[at].as_mut().expect("a running node").gone() {
                return Some(self.exited(node));
            }
            let server = self.nodes[at].take().expect("a running node");
            let elected = self.terms() != before;
            let ready = elected && server.ready();
            self.nodes[at] = Some(server);
            if ready {
                return None;
            }
            assert!(
                Instant::now() < deadline,
                "node {node} keeps running and no election has happened: {}",
                self.last_words(node)
            );
            thread::sleep(Duration::from_millis(20));
        }
    }
}

#[test]
fn a_node_whose_data_directory_was_emptied_is_not_started() {
    let Some(mut cluster) = Cluster::started("emptied", 3) else {
        return;
    };
    write(&cluster, "a", 0..40);
    let leader = cluster.leader();
    let lost = (1..=3).find(|node| *node != leader).unwrap();
    cluster.caught_up(lost);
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
            "it cannot rejoin under its id",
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
    check(&cluster, "a", 40);
    write(&cluster, "b", 0..40);
}

#[test]
fn a_node_that_comes_back_without_its_log_stops_and_the_others_go_on() {
    let Some(mut cluster) = Cluster::started("lost-log", 3) else {
        return;
    };
    write(&cluster, "a", 0..40);
    let leader = cluster.leader();
    let lost = (1..=3).find(|node| *node != leader).unwrap();

    // The directory is emptied, and the node is told that its cluster is
    // new, which it is not: the leader counts on the entries the node had
    // acknowledged. Each time it is started it stops when it hears of
    // them, with a message and not with a failure of the library.
    for _ in 0..2 {
        comes_back_having_lost_entries(
            &mut cluster,
            lost,
            &["--cluster-state", "new"],
            |cluster| {
                std::fs::remove_dir_all(cluster.data(lost)).unwrap();
            },
        );
    }

    // The other two are not disturbed for longer than an election takes.
    check(&cluster, "a", 40);
    write(&cluster, "b", 0..40);
}

#[test]
fn a_node_started_on_an_older_copy_of_its_data_directory_stops() {
    // Log files of a size that is copied quickly.
    const SMALL: [&str; 2] = ["--raft-snapshot-bytes", "4194304"];
    let mut cluster = Cluster::new("older-copy", 3);
    if !(1..=3).all(|node| cluster.start_with(node, &SMALL)) {
        return;
    }
    write(&cluster, "a", 0..40);
    let leader = cluster.leader();
    let lost = (1..=3).find(|node| *node != leader).unwrap();
    cluster.caught_up(lost);

    // A copy of the directory of a node that is stopped, as a backup
    // holds it.
    cluster.kill(lost);
    let copy = cluster.dirs[lost as usize - 1].path().join("copy");
    copy_dir(&cluster.data(lost), &copy);
    assert!(cluster.start_with(lost, &SMALL));
    write(&cluster, "b", 0..40);

    // The copy is put back. Nothing at the start tells it from the
    // directory the node had; the leader does.
    comes_back_having_lost_entries(&mut cluster, lost, &SMALL, |cluster| {
        std::fs::remove_dir_all(cluster.data(lost)).unwrap();
        copy_dir(&copy, &cluster.data(lost));
    });

    for name in ["a", "b"] {
        check(&cluster, name, 40);
    }
    write(&cluster, "c", 0..40);
}

#[test]
fn a_write_on_a_leader_that_lost_the_other_nodes_is_not_left_waiting() {
    let Some(cluster) = Cluster::started("cut-off", 3) else {
        return;
    };
    write(&cluster, "a", 0..20);
    let closed = |error: &io::Error| {
        matches!(
            error.kind(),
            io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
        )
    };
    let refused = |reply: &io::Result<Reply>| reply.as_ref().is_ok_and(Reply::refused);

    // A write that the leader has in its log when it loses the others has
    // no reply, and one that it has not is refused. Which of the two a
    // write is depends on whether the node still led when the write came,
    // so it is tried until one was in the log.
    let mut in_the_log = None;
    for attempt in 0..5 {
        let leader = cluster.leader();
        let others: Vec<u64> = (1..=3).filter(|node| *node != leader).collect();
        let mut writer = cluster.client(leader);
        let mut reader = cluster.client(leader);
        let (key, later) = (format!("cut:{attempt}"), format!("later:{attempt}"));

        // The other two stand still: nothing of theirs reaches the leader,
        // and the leader cannot know that. It takes the write and the
        // read.
        for node in &others {
            cluster.stand_still(*node);
        }
        let began = Instant::now();
        let set = request(&[b"SET".as_slice(), key.as_bytes(), b"x"]);
        writer.stream.write_all(&set).unwrap();
        let get = request(&[b"GET".as_slice(), b"a:1"]);
        reader.stream.write_all(&get).unwrap();

        // The read did not happen, and says so. Within a few election
        // timeouts, not when the others are back: they are not.
        let read = reader.reply();
        assert!(
            refused(&read),
            "the read: {read:?} after {:?}",
            began.elapsed()
        );
        // The write is in the log of the leader and may still be
        // committed: it is not answered, with an error or otherwise, and
        // the connection is closed. If the node had stopped leading
        // before the write came, it was refused like the read.
        let written = writer.reply();
        match &written {
            Err(error) if closed(error) => in_the_log = Some(key.clone()),
            reply if refused(reply) => {}
            other => panic!("the write: {other:?} after {:?}", began.elapsed()),
        }
        // A write that arrives now is known not to be in the log.
        let reply = cluster.client(leader).try_call(&["SET", &later, "x"]);
        assert!(refused(&reply), "a later write: {reply:?}");

        // The others go on. Whether the write without a reply is there is
        // for them to say; either answer is in order. The writes that
        // were refused are not.
        for node in &others {
            cluster.signal(*node, libc::SIGCONT);
        }
        let mut leader = Leader::of(&cluster);
        leader.settle_all();
        let value = leader.call(&["GET", &key]);
        if written.is_err() {
            assert!(
                value == Reply::Bulk(None) || value == Reply::Bulk(Some("x".to_owned())),
                "{value:?}"
            );
        } else {
            assert_eq!(value, Reply::Bulk(None), "a write that was refused");
        }
        assert_eq!(leader.call(&["GET", &later]), Reply::Bulk(None));
        if in_the_log.is_some() {
            break;
        }
    }
    assert!(
        in_the_log.is_some(),
        "no write reached the log of a leader that then lost the other nodes"
    );
    write(&cluster, "b", 0..20);
}

/// How long the tests of nodes that stand still stop them: more than two
/// election timeouts of [`STILL_ELECTION_TICKS`], after which a leader
/// that had counted the time as time without an answer would have given
/// up its place.
const STILL: Duration = Duration::from_secs(5);
/// The election timeout of those tests, in ticks: two seconds, so that a
/// machine that is merely busy does not cost a leader its place.
const STILL_ELECTION_TICKS: &str = "100";

/// Stops `nodes` for [`STILL`], lets them go on, and checks that the
/// cluster is as it was: `leader` serves every shard at once, no shard on
/// any node is in another term, and no node has given up leading.
#[track_caller]
fn stand_still_and_go_on(cluster: &Cluster, nodes: &[u64], leader: u64) {
    let stepped_down = |cluster: &Cluster| -> usize {
        (1..=3)
            .map(|node| cluster.logged(node).matches("stepped down").count())
            .sum()
    };
    let before = (cluster.terms(), stepped_down(cluster));
    for node in nodes {
        cluster.stand_still(*node);
    }
    thread::sleep(STILL);
    for node in nodes {
        cluster.signal(*node, libc::SIGCONT);
    }
    // Long enough for every thread to have gone through its loop, and far
    // too short for an election.
    thread::sleep(Duration::from_millis(300));
    assert_eq!(
        cluster.serving(),
        Some(leader),
        "the leader does not serve: {}",
        cluster.last_words(leader)
    );
    // And it stays so for longer than an election timeout.
    thread::sleep(Duration::from_secs(3));
    assert_eq!(
        cluster.serving(),
        Some(leader),
        "{}",
        cluster.last_words(leader)
    );
    let after = (cluster.terms(), stepped_down(cluster));
    assert_eq!(after, before, "an election happened, or a leader gave up");
}

/// A leader whose process was stopped for longer than two election
/// timeouts, while the other nodes went on and none of them asked to be
/// elected, is the leader when it goes on: what the others answered
/// before it was stopped lies in its sockets, and the time it was away is
/// not time in which they were silent. The other two are given an election
/// timeout far longer than the test, so that it is certain that nobody
/// took the leader's place.
#[test]
fn a_leader_that_stood_still_stays_the_leader_if_nobody_else_was_elected() {
    let mut cluster = Cluster::new("leader-still", 3);
    if !cluster.start_with(1, &["--raft-election-ticks", STILL_ELECTION_TICKS]) {
        return;
    }
    for node in 2..=3 {
        assert!(cluster.start_with(node, &["--raft-election-ticks", "6000"]));
    }
    assert_eq!(cluster.leader(), 1, "the node that asks first leads");
    write(&cluster, "a", 0..20);
    for _ in 0..2 {
        stand_still_and_go_on(&cluster, &[1], 1);
    }
    check(&cluster, "a", 20);
    write(&cluster, "b", 0..20);
}

/// Three nodes that stood still together (a machine that was suspended,
/// a container that was paused) go on with the leader they had: the
/// leader does not give up its place for the answers it could not have
/// got, and the others read its heartbeats before they ask for votes.
#[test]
fn nodes_that_stood_still_together_go_on_with_their_leader() {
    let mut cluster = Cluster::new("all-still", 3);
    for node in 1..=3 {
        if !cluster.start_with(node, &["--raft-election-ticks", STILL_ELECTION_TICKS]) {
            return;
        }
    }
    write(&cluster, "a", 0..20);
    for _ in 0..2 {
        let leader = cluster.leader();
        stand_still_and_go_on(&cluster, &[1, 2, 3], leader);
    }
    check(&cluster, "a", 20);
    write(&cluster, "b", 0..20);
}

#[test]
fn a_node_with_another_memory_limit_joins_with_a_warning() {
    let mut cluster = Cluster::new("memory-differs", 3);
    let limit = ["--max-memory", "67108864"];
    if !(cluster.start(1) && cluster.start(2) && cluster.start_with(3, &limit)) {
        return;
    }
    write(&cluster, "a", 0..20);
    cluster.caught_up(3);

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
