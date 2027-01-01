//! Snapshots that travel between replicated nodes: real server processes
//! on one host.
//!
//! A node that was down while the others wrote more than their logs keep
//! cannot be caught up from a log. The leader sends it the snapshot file
//! of each shard, and the node replaces its stores by them. What these
//! tests are about:
//!
//! * such a node ends up with every write, shown by making it the only
//!   node that has the newest ones, so that everything read afterwards is
//!   what it was sent or what another node was given by it;
//! * the same when the node that receives is killed while the snapshot
//!   arrives, before its file is synced, before it is renamed, between
//!   the rename and the sync of the directory, and when the snapshot is
//!   kept and the log is about to get its mark;
//! * the same when the node that sends is killed in the middle;
//! * the same with snapshots of tens of megabytes, which take many
//!   iterations to send and to load, when the test kills the node that
//!   receives or the one that sends at a moment when a snapshot is on its
//!   way (`SIGKILL` from outside, at no chosen place);
//! * a snapshot that arrives while the node is writing a snapshot of its
//!   own;
//! * two nodes of five that are sent their snapshots at the same time;
//! * a disk that takes nothing of a snapshot that arrives, for longer than
//!   an election timeout: the node goes on answering its clients and the
//!   leader, and takes in a bounded part of the snapshot. The same when
//!   the snapshot is broken off and sent again, when a newer one replaces
//!   it and when the node ends in the middle, and a disk that is full;
//! * a transfer of hundreds of megabytes (not run by default; see
//!   [`a_snapshot_of_hundreds_of_megabytes_is_sent_and_loaded`]).
//!
//! A node ends itself at a chosen place when it is started with
//! `SHARDCOREDB_KILL_AT`, and stands still there with
//! `SHARDCOREDB_STOP_AT` (see the server's module `killpoint`). The ticks
//! are shortened to 20 ms, with an election timeout of 50 of them, so that
//! elections take a second or two, and in the tests with little data the
//! logs are cut every 256 KiB.
//!
//! Whether a node is ready is asked of the node (`ready` in `INFO
//! replication`), and the node that leads is found the same way; no test
//! finds out by sending writes until one is taken. A command that is told
//! to try again or sent elsewhere in the middle of a test, because a
//! leader missed its ticks on a busy machine, is sent again to whoever
//! leads then: nothing was done for it.
#![cfg(all(target_os = "linux", feature = "replication"))]

mod common;

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{Server, TempDir};
use common::script::request;

const THREADS: usize = 2;
/// Length of a tick, in milliseconds.
const TICK_MS: &str = "20";
/// Ticks without a leader after which a node asks for votes, and without
/// a majority after which a leader gives up its place: a second. With
/// less, a node that loads a snapshot on a busy machine does not answer
/// the leader in time, the leader steps down, and the snapshot is begun
/// again in the next term, for as long as the machine stays busy.
/// `SHARDCOREDB_TEST_ELECTION_TICKS` says another number, to run the tests
/// through just that.
fn election_ticks() -> String {
    std::env::var("SHARDCOREDB_TEST_ELECTION_TICKS").unwrap_or_else(|_| "50".to_owned())
}
/// Bytes of log after which a shard snapshots: the least there is. A
/// shard keeps as many bytes of the log before its snapshot in memory.
const SNAPSHOT_BYTES: u64 = 262_144;
/// Length of a value of the writes that make a store large. Not longer:
/// a step of a shard's own snapshot serializes a whole segment of the
/// index, up to 3584 keys, so with long values a single iteration of a
/// node that snapshots copies tens of megabytes, and on a busy machine
/// such iterations outlast the election timeout of these tests.
const LARGE_VALUE_LEN: usize = 4 * 1024;
/// Commands in one write to a connection.
const PIPELINE: usize = 16;
/// How long anything that depends on an election or a transfer may take.
const SETTLE: Duration = Duration::from_secs(60);
/// Ports between the peer port ranges of two nodes.
const PORT_STRIDE: u16 = 4;
/// Length of a value of the writes that fill the logs.
const VALUE_LEN: usize = 1024;
/// A node counts as too far behind for the log when the log of the leader
/// begins this many entries behind what the node has: more entries than
/// the leader keeps in memory, since each is longer than 1 KiB.
const BEHIND: u64 = 300;

/// A reply, as far as these tests look at replies.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<String>),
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
        stream.set_read_timeout(Some(Duration::from_secs(30)))?;
        stream.set_write_timeout(Some(Duration::from_secs(30)))?;
        stream.set_nodelay(true)?;
        let reader = BufReader::new(stream.try_clone()?);
        Ok(Self { stream, reader })
    }

    fn send(&mut self, args: &[&str]) -> io::Result<()> {
        let args: Vec<&[u8]> = args.iter().map(|arg| arg.as_bytes()).collect();
        self.stream.write_all(&request(&args))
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

    fn try_call(&mut self, args: &[&str]) -> io::Result<Reply> {
        self.send(args)?;
        self.reply()
    }

    /// The text of a section of `INFO`.
    fn info(&mut self, section: &str) -> io::Result<String> {
        match self.try_call(&["INFO", section])? {
            Reply::Bulk(Some(text)) => Ok(text),
            reply => panic!("INFO {section}: {reply:?}"),
        }
    }
}

/// The value of the line `name` in the text of an `INFO` section.
fn line<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    text.lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
}

/// The value of `field` in a line of the form `a=1,b=2`.
fn field(line: &str, field: &str) -> Option<u64> {
    line.split(',')
        .find_map(|part| part.strip_prefix(field)?.strip_prefix('='))
        .and_then(|value| value.parse().ok())
}

fn ok() -> Reply {
    Reply::Simple("OK".to_owned())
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
    /// an error when it next makes a file there, which is what it does
    /// behind every snapshot.
    nodes: Vec<Option<Server>>,
    dirs: Vec<TempDir>,
    ports: Vec<u16>,
    /// The nodes that stand still (`SIGSTOP`): they are not asked
    /// anything.
    still: Vec<bool>,
    /// Bytes of log after which a shard snapshots.
    snapshot_bytes: u64,
}

impl Cluster {
    /// `nodes` nodes whose shards snapshot after `snapshot_bytes` of log.
    fn of(name: &str, nodes: usize, snapshot_bytes: u64) -> Self {
        Self {
            dirs: (0..nodes).map(|_| TempDir::new(name)).collect(),
            ports: (0..nodes).map(|_| free_ports(PORT_STRIDE)).collect(),
            nodes: (0..nodes).map(|_| None).collect(),
            still: vec![false; nodes],
            snapshot_bytes,
        }
    }

    fn all(&self) -> std::ops::RangeInclusive<u64> {
        1..=self.nodes.len() as u64
    }

    fn data(&self, node: u64) -> PathBuf {
        self.dirs[node as usize - 1].path().join("data")
    }

    fn log(&self, node: u64) -> PathBuf {
        self.dirs[node as usize - 1].path().join("server.log")
    }

    /// What node `node` has written to its error output since it was last
    /// started.
    fn logged(&self, node: u64) -> String {
        std::fs::read_to_string(self.log(node)).unwrap_or_default()
    }

    /// Starts node `node` with `envs` in its environment. `false`:
    /// io_uring is not available.
    fn start(&mut self, node: u64, envs: &[(&str, &str)]) -> bool {
        let peers: Vec<String> = (self.ports.iter().enumerate())
            .map(|(at, port)| format!("{}=127.0.0.1:{port}", at + 1))
            .collect();
        let (peers, id) = (peers.join(","), node.to_string());
        let data = self.data(node);
        let threads = THREADS.to_string();
        let snapshot_bytes = self.snapshot_bytes.to_string();
        let election_ticks = election_ticks();
        let args = [
            "--peers",
            &peers,
            "--node-id",
            &id,
            "--data-dir",
            data.to_str().unwrap(),
            "--cluster-id",
            "7",
            "--threads",
            &threads,
            "--raft-tick-ms",
            TICK_MS,
            "--raft-election-ticks",
            &election_ticks,
            "--raft-snapshot-bytes",
            &snapshot_bytes,
        ];
        let mut args = args.to_vec();
        args.extend(common::process::first_start_args(&data));
        // The peer ports of a node that has just ended can still be in
        // use: the start waits for them itself.
        match Server::start_logging_with(&args, envs, &self.log(node)) {
            Ok(Some(server)) => self.nodes[node as usize - 1] = Some(server),
            Ok(None) => return false,
            // A node that is told to end itself can get there before all
            // its threads have started.
            Err(status) if status.signal() == Some(libc::SIGKILL) => {
                assert!(!envs.is_empty(), "node {node} was killed");
            }
            Err(status) => {
                let said = self.logged(node);
                panic!("node {node} failed to start: {status}: {said}");
            }
        }
        true
    }

    fn kill(&mut self, node: u64) {
        let server = self.nodes[node as usize - 1]
            .take()
            .expect("a running node");
        server.stop(libc::SIGKILL);
    }

    /// Makes node `node` stand still (`SIGSTOP`), or go on (`SIGCONT`).
    fn stand_still(&mut self, node: u64, still: bool) {
        let server = self.nodes[node as usize - 1]
            .as_ref()
            .expect("a running node");
        if still {
            server.stand_still();
        } else {
            server.signal(libc::SIGCONT);
        }
        self.still[node as usize - 1] = still;
    }

    /// Waits for node `node` to end itself as if it had been killed.
    #[track_caller]
    fn killed_itself(&mut self, node: u64) {
        if let Some(server) = self.nodes[node as usize - 1].take() {
            assert_eq!(server.exited().signal(), Some(libc::SIGKILL));
        }
    }

    /// `true` if `node` is up and answers.
    fn running(&self, node: u64) -> bool {
        self.nodes[node as usize - 1].is_some() && !self.still[node as usize - 1]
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

    /// The `# Replication` section of `INFO` on `node`, if the node
    /// answers.
    fn replication(&self, node: u64) -> Option<String> {
        let mut client = Client::new(self.addr(node)).ok()?;
        client.info("replication").ok()
    }

    /// `true` if `node` says that every shard of it is ready.
    fn ready(&self, node: u64) -> bool {
        let said = self.replication(node);
        said.is_some_and(|text| line(&text, "ready") == Some("1"))
    }

    /// Waits until `node` says that it is ready.
    #[track_caller]
    fn wait_ready(&self, node: u64) {
        eventually(&format!("node {node} is not ready"), || self.ready(node));
    }

    /// The node that serves every shard, by what the nodes say of
    /// themselves. Waits for there to be one.
    #[track_caller]
    fn leader(&self) -> u64 {
        let serves = |node: &u64| {
            self.running(*node)
                && self.replication(*node).is_some_and(|text| {
                    line(&text, "ready") == Some("1")
                        && line(&text, "shards_served") == Some(&THREADS.to_string())
                })
        };
        let mut leader = None;
        eventually("no node leads every shard", || {
            leader = self.all().find(serves);
            leader.is_some()
        });
        leader.expect("just found")
    }

    /// One line of the `# Replication` section of `INFO` on `node`.
    #[track_caller]
    fn info(&self, node: u64, name: &str) -> String {
        let text = self.replication(node).expect("INFO replication");
        line(&text, name)
            .unwrap_or_else(|| panic!("no {name} in {text:?}"))
            .to_owned()
    }

    /// A number of that section.
    #[track_caller]
    fn count(&self, node: u64, name: &str) -> u64 {
        self.info(node, name).parse().expect("a number")
    }

    /// The value of `field` in the line of `shard`.
    #[track_caller]
    fn shard(&self, node: u64, shard: usize, name: &str) -> u64 {
        let line = self.info(node, &format!("shard_{shard}"));
        field(&line, name).unwrap_or_else(|| panic!("no {name} in {line:?}"))
    }

    /// Number of keys that `node` holds, whether it serves them or not.
    #[track_caller]
    fn keys(&self, node: u64) -> u64 {
        let text = self.client(node).info("keyspace").expect("INFO keyspace");
        line(&text, "db0").map_or(0, |line| field(line, "keys").expect("keys"))
    }

    /// The index of the first entry that the files of the log of `shard`
    /// on `node` can hold.
    fn log_begins(&self, node: u64, shard: usize) -> u64 {
        let dir = self.data(node).join(format!("shard-{shard}"));
        let first = |name: String| {
            let index = name.strip_prefix("wal-")?.strip_suffix(".log")?;
            u64::from_str_radix(index, 16).ok()
        };
        std::fs::read_dir(dir)
            .expect("the directory of the shard")
            .filter_map(|entry| first(entry.ok()?.file_name().into_string().ok()?))
            .min()
            .expect("a file of the log")
    }

    /// The lengths of the files in the directories of the shards of
    /// `node` that hold a snapshot which has not arrived in full.
    fn arriving(&self, node: u64) -> Vec<u64> {
        let mut lengths = Vec::new();
        for shard in 0..THREADS {
            let dir = self.data(node).join(format!("shard-{shard}"));
            for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
                let name = entry.file_name().into_string().unwrap_or_default();
                if name.starts_with("snap-") && name.ends_with(".tmp") {
                    lengths.push(entry.metadata().map_or(0, |file| file.len()));
                }
            }
        }
        lengths
    }

    /// Waits until `node` has applied what `leader` says it has
    /// committed, in every shard. A node publishes these figures at its
    /// ticks, so the leader can have committed and acknowledged a write
    /// that its figure does not count yet: this is a wait for the node to
    /// be about there, not a proof that it holds the last write.
    #[track_caller]
    fn follows(&self, node: u64, leader: u64) {
        for shard in 0..THREADS {
            eventually(&format!("node {node} does not catch up"), || {
                let commit = self.shard(leader, shard, "commit");
                commit > 0 && self.shard(node, shard, "applied") >= commit
            });
        }
    }
}

impl Drop for Cluster {
    /// A test that fails says what its nodes wrote last, and so does one
    /// with a node that ended by itself.
    fn drop(&mut self) {
        if !thread::panicking() {
            // The nodes are ended one after the other, as they would be
            // when the cluster goes: one that has ended by itself by the
            // time it is its turn is the one whose words are wanted.
            let mut ended = false;
            for node in self.all() {
                let at = node as usize - 1;
                ended = self.nodes[at].as_mut().is_some_and(Server::gone);
                if ended {
                    break;
                }
                if self.nodes[at].is_some() {
                    self.kill(node);
                }
            }
            if !ended {
                return;
            }
        }
        for node in self.all() {
            let said = self.logged(node);
            let lines: Vec<&str> = said.lines().collect();
            let last = lines[lines.len().saturating_sub(25)..].join("\n");
            eprintln!("--- node {node} wrote last:\n{last}");
            // What the node says of itself, if it is there to say it.
            let at = node as usize - 1;
            let ended = self.nodes[at].as_mut().map(Server::gone);
            let state = match ended {
                None => "is down".to_owned(),
                Some(true) => "ended by itself".to_owned(),
                Some(false) if self.still[at] => "stands still".to_owned(),
                Some(false) => match self.replication(node) {
                    Some(text) => format!("says:\n{text}"),
                    None => "does not answer".to_owned(),
                },
            };
            eprintln!("--- node {node} {state}");
        }
    }
}

/// Sets a flag when it goes, however it goes.
struct Done<'a>(&'a AtomicBool);

impl Drop for Done<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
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

fn value(name: &str, i: usize, len: usize) -> String {
    let mut value = format!("value:{name}:{i}:");
    while value.len() < len {
        value.push((b'a' + (value.len() % 26) as u8) as char);
    }
    value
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
        let node = cluster.leader();
        Self {
            cluster,
            node,
            client: cluster.client(node),
        }
    }

    /// Goes to the node that leads now.
    #[track_caller]
    fn find(&mut self) {
        let deadline = Instant::now() + SETTLE;
        loop {
            self.node = self.cluster.leader();
            if let Ok(client) = Client::new(self.cluster.addr(self.node)) {
                self.client = client;
                return;
            }
            assert!(Instant::now() < deadline, "the leader does not answer");
        }
    }

    /// The replies to `commands`, which are sent in one piece. A command
    /// that was not run because its shard had no leader for a moment or
    /// is led elsewhere is sent again, by itself, until it is run: on a
    /// machine that is busy a leader can miss its ticks.
    #[track_caller]
    fn all(&mut self, commands: &[Vec<String>]) -> Vec<Reply> {
        let pipeline: Vec<u8> = commands
            .iter()
            .flat_map(|command| {
                let args: Vec<&[u8]> = command.iter().map(|arg| arg.as_bytes()).collect();
                request(&args)
            })
            .collect();
        let mut replies = Vec::with_capacity(commands.len());
        if self.client.stream.write_all(&pipeline).is_ok() {
            for _ in commands {
                match self.client.reply() {
                    Ok(reply) => replies.push(reply),
                    Err(_) => break,
                }
            }
        }
        let deadline = Instant::now() + SETTLE;
        for (at, command) in commands.iter().enumerate() {
            // A reply that never came: the write may or may not have been
            // done, and doing it again gives the same store.
            while replies.get(at).is_none_or(Reply::refused) {
                assert!(Instant::now() < deadline, "{:?} is not served", command[0]);
                thread::sleep(Duration::from_millis(20));
                self.find();
                let command: Vec<&str> = command.iter().map(String::as_str).collect();
                if let Ok(reply) = self.client.try_call(&command) {
                    match replies.get_mut(at) {
                        Some(place) => *place = reply,
                        None => replies.push(reply),
                    }
                }
            }
        }
        replies
    }

    #[track_caller]
    fn call(&mut self, args: &[&str]) -> Reply {
        let command = args.iter().map(|arg| (*arg).to_owned()).collect();
        self.all(&[command]).remove(0)
    }
}

/// Writes the keys `name:from..to` on the node that leads, each
/// acknowledged before the next is sent, so that each is an entry of its
/// own.
#[track_caller]
fn write(cluster: &Cluster, name: &str, keys: std::ops::Range<usize>, len: usize) {
    let mut leader = Leader::of(cluster);
    for i in keys {
        let (key, value) = (format!("{name}:{i}"), value(name, i, len));
        assert_eq!(leader.call(&["SET", &key, &value]), ok(), "SET {key}");
    }
}

/// Writes the keys `name:from..to` on the node that leads, several in
/// one piece. Every one is acknowledged when this returns.
#[track_caller]
fn fill(cluster: &Cluster, name: &str, keys: std::ops::Range<usize>, len: usize) {
    let mut leader = Leader::of(cluster);
    let keys: Vec<usize> = keys.collect();
    for part in keys.chunks(PIPELINE) {
        let commands: Vec<Vec<String>> = part
            .iter()
            .map(|i| {
                vec![
                    "SET".to_owned(),
                    format!("{name}:{i}"),
                    value(name, *i, len),
                ]
            })
            .collect();
        for (reply, i) in leader.all(&commands).into_iter().zip(part) {
            assert_eq!(reply, ok(), "SET {name}:{i}");
        }
    }
}

/// Checks on the node that leads that the keys `name:0..count` hold what
/// [`write`] or [`fill`] wrote.
#[track_caller]
fn check(cluster: &Cluster, name: &str, count: usize, len: usize) {
    let mut leader = Leader::of(cluster);
    let keys: Vec<usize> = (0..count).collect();
    for part in keys.chunks(PIPELINE) {
        let commands: Vec<Vec<String>> = part
            .iter()
            .map(|i| vec!["GET".to_owned(), format!("{name}:{i}")])
            .collect();
        for (reply, i) in leader.all(&commands).into_iter().zip(part) {
            let expected = Reply::Bulk(Some(value(name, *i, len)));
            // Not `assert_eq`: a value can be long.
            assert!(reply == expected, "GET {name}:{i} is not what was written");
        }
    }
}

/// Who ends in the middle, and where.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kill {
    Nobody,
    /// The node that is sent the snapshots ends itself at this place.
    Receiver(&'static str),
    /// The node that sends them ends itself at this place.
    Sender(&'static str),
    /// The test kills the node that is sent the snapshots when one is on
    /// its way.
    ReceiverAnywhere,
    /// The test kills the node that sends them when one is on its way.
    SenderAnywhere,
}

/// How much is written while a node is away.
#[derive(Clone, Copy)]
enum Missed {
    /// Writes of [`VALUE_LEN`] bytes, an entry each, until the logs of
    /// the others begin far behind what the node has.
    Little,
    /// This many megabytes, in values of [`LARGE_VALUE_LEN`] bytes.
    Megabytes(usize),
}

impl Missed {
    /// Bytes of log after which a shard snapshots, so that what is
    /// missed is several times as much per shard and the logs of the
    /// others, in files and in memory, do not reach back to the node.
    fn snapshot_bytes(self) -> u64 {
        match self {
            Missed::Little => SNAPSHOT_BYTES,
            Missed::Megabytes(megabytes) => ((megabytes as u64) << 20) / 8,
        }
    }
}

/// Has the nodes that are up write what `missed` says while a node is
/// away that had the log up to `had` in its shards. Returns the name of
/// the keys, how many there are and how long their values.
#[track_caller]
fn write_past(cluster: &Cluster, had: &[u64], missed: Missed) -> (&'static str, usize, usize) {
    let leader = cluster.leader();
    let far = |cluster: &Cluster, behind: u64| {
        (0..THREADS).all(|shard| cluster.log_begins(leader, shard) > had[shard] + behind)
    };
    match missed {
        Missed::Little => {
            let mut written = 0;
            while !far(cluster, BEHIND) {
                assert!(written < 20_000, "the leader does not cut its log");
                write(cluster, "b", written..written + 200, VALUE_LEN);
                written += 200;
            }
            ("b", written, VALUE_LEN)
        }
        Missed::Megabytes(megabytes) => {
            let count = (megabytes << 20) / LARGE_VALUE_LEN;
            fill(cluster, "b", 0..count, LARGE_VALUE_LEN);
            eventually("the leader does not cut its log", || far(cluster, 0));
            ("b", count, LARGE_VALUE_LEN)
        }
    }
}

/// One node misses more writes than the logs of the others keep, comes
/// back, and is then the only node that has the newest writes: whoever
/// reads them all reads them from what it was sent.
fn caught_up_by_a_snapshot(name: &str, kill: Kill, missed: Missed) {
    let mut cluster = Cluster::of(name, 3, missed.snapshot_bytes());
    // A place where a node that sends ends itself is reached by no other
    // node, so every node can be started with it.
    let sender_env: &[(&str, &str)] = match kill {
        Kill::Sender(place) => &[("SHARDCOREDB_KILL_AT", place)],
        _ => &[],
    };
    if !cluster.all().all(|node| cluster.start(node, sender_env)) {
        return;
    }
    let leader = cluster.leader();
    let others: Vec<u64> = cluster.all().filter(|node| *node != leader).collect();
    let behind = others[1];
    write(&cluster, "a", 0..40, 16);
    cluster.follows(behind, leader);
    let had: Vec<u64> = (0..THREADS)
        .map(|shard| cluster.shard(behind, shard, "applied"))
        .collect();

    // One node is gone while the other two write until their logs begin
    // far behind what it has.
    cluster.kill(behind);
    let began = Instant::now();
    let (keys, written, len) = write_past(&cluster, &had, missed);
    let wrote = began.elapsed();
    let leader = cluster.leader();
    let stays = cluster
        .all()
        .find(|node| *node != leader && *node != behind);
    let stays = stays.expect("three nodes");
    assert!(cluster.count(leader, "raft_compactions") >= THREADS as u64);
    cluster.follows(stays, leader);
    // How far the logs go that the node which is behind has to take.
    let wrote_to: Vec<u64> = (0..THREADS)
        .map(|shard| cluster.shard(leader, shard, "commit"))
        .collect();

    // The node that has everything goes; the one that is behind comes
    // back and can only be helped by a snapshot of the leader.
    cluster.kill(stays);
    let receiver_env: &[(&str, &str)] = match kill {
        Kill::Receiver(place) => &[("SHARDCOREDB_KILL_AT", place)],
        _ => &[],
    };
    let began = Instant::now();
    assert!(cluster.start(behind, receiver_env));
    let mut from_file = 0;
    // What a snapshot left in the directories of the node that was
    // killed while it arrived.
    let mut partial = Vec::new();
    match kill {
        Kill::Nobody => {}
        Kill::Receiver(_) => {
            cluster.killed_itself(behind);
            assert!(cluster.start(behind, &[]));
        }
        Kill::Sender(_) => {
            cluster.killed_itself(leader);
            assert!(cluster.start(leader, &[]));
        }
        Kill::ReceiverAnywhere => {
            eventually("no snapshot arrives", || {
                cluster.arriving(behind).iter().any(|len| *len > 0)
            });
            cluster.kill(behind);
            partial = cluster.arriving(behind);
            assert!(cluster.start(behind, &[]));
        }
        Kill::SenderAnywhere => {
            eventually("no snapshot is sent", || {
                (0..THREADS).any(|shard| cluster.shard(leader, shard, "sending") > 0)
                    && cluster.arriving(behind).iter().any(|len| *len > 0)
            });
            cluster.kill(leader);
            partial = cluster.arriving(behind);
            assert!(cluster.start(leader, &[]));
        }
    }
    if matches!(kill, Kill::Receiver(_) | Kill::ReceiverAnywhere) {
        // A snapshot that was kept before the node went down is what
        // it starts from.
        from_file = cluster
            .logged(behind)
            .matches("keys from the snapshot at log entry")
            .count() as u64;
    }
    // Only a node that has the writes can lead: the one that had them all
    // along, or the other one once it has taken what it missed. On a busy
    // machine the first can miss its ticks and lose its place to the
    // second by now; a node that leads without the writes fails here.
    let leads = cluster.leader();
    if leads != leader {
        assert_eq!(leads, behind, "a node that is down leads");
        eprintln!("{name}: node {behind}, which was behind, leads once it has caught up");
        // The figure is that of the node's last tick, so it is given
        // the time to get there; without the writes it never does.
        for (shard, wrote_to) in wrote_to.iter().enumerate() {
            let what = format!(
                "node {behind} leads shard {shard} and has not applied its log up to \
                 {wrote_to}, where the writes it missed end"
            );
            eventually(&what, || {
                cluster.shard(behind, shard, "applied") >= *wrote_to
            });
        }
    }
    cluster.wait_ready(behind);
    write(&cluster, "c", 0..40, 16);
    cluster.follows(behind, leader);
    let caught_up = began.elapsed();
    let loaded = cluster.count(behind, "raft_loads_done");
    match kill {
        // The node was killed at no chosen place: a shard whose snapshot
        // had arrived starts from it, the others are sent theirs again.
        Kill::ReceiverAnywhere => {
            assert_eq!(
                loaded + from_file,
                THREADS as u64,
                "{}",
                cluster.logged(behind)
            );
            assert!(
                !partial.is_empty(),
                "the node was killed with no snapshot arriving"
            );
        }
        // The node that sent was killed, and the one that receives saw
        // its connection end: it began a snapshot again if the whole of
        // it had not arrived by then, and never loaded one twice.
        Kill::SenderAnywhere => {
            assert_eq!(loaded, THREADS as u64, "{}", cluster.logged(behind));
            let begun = cluster.count(behind, "raft_loads_begun");
            assert!(begun >= loaded, "{begun} snapshots begun, {loaded} loaded");
        }
        _ => assert_eq!(
            loaded + from_file,
            THREADS as u64,
            "every shard is replaced by a snapshot once: {}",
            cluster.logged(behind)
        ),
    }
    eventually("the leader does not count the snapshots it sent", || {
        cluster.count(leader, "raft_snapshots_sent") >= loaded.min(1)
    });
    assert_eq!(cluster.arriving(behind), [0u64; 0], "a partial file stays");
    let persistence = cluster.client(leader).info("persistence").expect("INFO");
    let figure = |name: &str| line(&persistence, name).unwrap_or("?").to_owned();

    // The leader goes, and the node that stayed comes back without the
    // last writes: only the node that was behind can lead now, and all
    // there is to read is what it was sent and what it took since.
    cluster.kill(leader);
    assert!(cluster.start(stays, &[]));
    // The node that stayed has to be given them by the node that was
    // behind before it can lead itself, which it may on a busy machine.
    cluster.leader();
    check(&cluster, "a", 40, 16);
    check(&cluster, keys, written, len);
    check(&cluster, "c", 40, 16);
    write(&cluster, "d", 0..40, 16);
    check(&cluster, "d", 40, 16);
    println!(
        "{name}: {written} writes of {len} bytes ({} MiB) in {wrote:.1?} while the node was \
         down; {loaded} shards loaded from a snapshot that arrived, {from_file} from one that \
         was kept before the node went down, {} partial files left by a kill; back and caught \
         up after {caught_up:.1?}. On the node that sent, the longest iteration while a \
         snapshot was written or sent took {} us, of which the thread ran {} us; the most \
         that such an iteration ran was {} us",
        (written * len) >> 20,
        partial.len(),
        figure("snapshot_longest_iteration_usec"),
        figure("snapshot_longest_iteration_cpu_usec"),
        figure("snapshot_longest_work_usec"),
    );
}

#[test]
fn a_node_that_is_too_far_behind_for_the_log_is_sent_a_snapshot() {
    caught_up_by_a_snapshot("transfer", Kill::Nobody, Missed::Little);
}

#[test]
fn a_node_killed_while_a_snapshot_arrives_is_sent_it_again() {
    let kill = Kill::Receiver("install-chunk:2");
    caught_up_by_a_snapshot("transfer-chunk", kill, Missed::Little);
}

#[test]
fn a_node_killed_before_a_snapshot_that_arrived_is_synced_is_sent_it_again() {
    let kill = Kill::Receiver("install-sync");
    caught_up_by_a_snapshot("transfer-sync", kill, Missed::Little);
}

#[test]
fn a_node_killed_before_a_snapshot_that_arrived_is_renamed_is_sent_it_again() {
    let kill = Kill::Receiver("install-rename");
    caught_up_by_a_snapshot("transfer-rename", kill, Missed::Little);
}

#[test]
fn a_node_killed_between_the_rename_and_the_sync_of_the_directory_starts_from_the_snapshot() {
    let kill = Kill::Receiver("install-syncdir");
    caught_up_by_a_snapshot("transfer-syncdir", kill, Missed::Little);
}

#[test]
fn a_node_killed_before_its_log_has_the_mark_of_a_snapshot_starts_from_the_snapshot() {
    let kill = Kill::Receiver("log-cut-create");
    caught_up_by_a_snapshot("transfer-mark", kill, Missed::Little);
}

#[test]
fn a_leader_killed_while_it_sends_a_snapshot_sends_it_again() {
    let kill = Kill::Sender("send-chunk:2");
    caught_up_by_a_snapshot("transfer-sender", kill, Missed::Little);
}

/// Megabytes that a node misses in the tests with snapshots of many
/// pieces: about half of it per shard.
const MANY_PIECES_MB: usize = 48;

#[test]
fn a_snapshot_of_many_pieces_is_sent_and_loaded() {
    let missed = Missed::Megabytes(MANY_PIECES_MB);
    caught_up_by_a_snapshot("transfer-pieces", Kill::Nobody, missed);
}

#[test]
fn a_node_killed_anywhere_while_a_snapshot_arrives_starts_and_is_sent_it_again() {
    let missed = Missed::Megabytes(MANY_PIECES_MB);
    caught_up_by_a_snapshot("transfer-kill-receiver", Kill::ReceiverAnywhere, missed);
}

#[test]
fn a_leader_killed_anywhere_while_it_sends_a_snapshot_sends_it_again() {
    let missed = Missed::Megabytes(MANY_PIECES_MB);
    caught_up_by_a_snapshot("transfer-kill-sender", Kill::SenderAnywhere, missed);
}

/// The megabytes are those of `SHARDCOREDB_TEST_TRANSFER_MB` (256 if it
/// is not set), about half of it in the snapshot of each shard. Not run
/// by default: three nodes on one machine write and hold that much each.
///
/// ```text
/// cargo test -p shardcoredb --features replication --test replicated_transfer \
///     -- --ignored --nocapture hundreds_of_megabytes
/// ```
#[test]
#[ignore = "writes and holds hundreds of megabytes on each of three nodes"]
fn a_snapshot_of_hundreds_of_megabytes_is_sent_and_loaded() {
    let megabytes = std::env::var("SHARDCOREDB_TEST_TRANSFER_MB")
        .ok()
        .and_then(|megabytes| megabytes.parse().ok())
        .unwrap_or(256);
    let missed = Missed::Megabytes(megabytes);
    caught_up_by_a_snapshot("transfer-large", Kill::Nobody, missed);
}

/// Two of five nodes are away while the other three write more than
/// their logs keep, and come back together: the leader sends each shard's
/// snapshot to both at the same time.
#[test]
fn two_nodes_are_sent_their_snapshots_at_the_same_time() {
    let missed = Missed::Megabytes(MANY_PIECES_MB);
    let mut cluster = Cluster::of("transfer-two", 5, missed.snapshot_bytes());
    if !cluster.all().all(|node| cluster.start(node, &[])) {
        return;
    }
    let leader = cluster.leader();
    let others: Vec<u64> = cluster.all().filter(|node| *node != leader).collect();
    let behind = [others[2], others[3]];
    write(&cluster, "a", 0..40, 16);
    // Whether the two are sent their snapshots at the same time is a
    // matter of when each of them is back, so it is tried again when
    // they were not.
    let mut rounds = 0;
    let (keys, written, len) = loop {
        let leader = cluster.leader();
        for node in behind {
            cluster.follows(node, leader);
        }
        let had: Vec<u64> = (0..THREADS)
            .map(|shard| behind.map(|node| cluster.shard(node, shard, "applied")))
            .map(|applied| applied[0].max(applied[1]))
            .collect();
        for node in behind {
            cluster.kill(node);
        }
        let wrote = write_past(&cluster, &had, missed);
        rounds += 1;

        // Both come back. Something asks the nodes that stayed all the
        // while how many nodes each shard is sending a snapshot to: on a
        // busy machine another of them can lead by then.
        let most = std::sync::atomic::AtomicU64::new(0);
        let done = AtomicBool::new(false);
        // The nodes that stayed stand still until both are back, so that
        // neither has its snapshots before the other is there.
        let stayed: Vec<u64> = (cluster.all().filter(|node| !behind.contains(node))).collect();
        for node in &stayed {
            cluster.stand_still(*node, true);
        }
        for node in behind {
            assert!(cluster.start(node, &[]));
        }
        for node in &stayed {
            cluster.stand_still(*node, false);
        }
        thread::scope(|scope| {
            // Also when a wait below gives up: the scope ends only when
            // the thread that asks has ended, and a test that fails must
            // end.
            let _done = Done(&done);
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    for node in cluster.all().filter(|node| !behind.contains(node)) {
                        let Some(text) = cluster.replication(node) else {
                            continue;
                        };
                        for shard in 0..THREADS {
                            let sending = line(&text, &format!("shard_{shard}"))
                                .and_then(|line| field(line, "sending"));
                            most.fetch_max(sending.unwrap_or(0), Ordering::Relaxed);
                        }
                    }
                    thread::sleep(Duration::from_millis(2));
                }
            });
            for node in behind {
                cluster.wait_ready(node);
                eventually("a node is not sent its snapshots", || {
                    cluster.count(node, "raft_loads_done") == THREADS as u64
                });
            }
        });
        if most.load(Ordering::Relaxed) == 2 {
            break wrote;
        }
        assert!(
            rounds < 5,
            "in {rounds} rounds no shard was sending to both nodes at once"
        );
    };
    write(&cluster, "c", 0..40, 16);
    // Every node holds every key, the two that came back included. The
    // count is that of whoever leads now, which on a busy machine can be
    // another node than the one that led a moment ago: that one may have
    // stopped leading because it stood still, and is then behind until
    // it has caught up. A leader that has lost a key never gets to the
    // count.
    let (mut leader, mut expected) = (0, 0);
    eventually(
        "the leader does not hold every key that was written",
        || {
            leader = cluster.leader();
            expected = cluster.keys(leader);
            expected >= (written + 80) as u64
        },
    );
    // A node gets there a moment after the leader has acknowledged the
    // last write: an acknowledgement takes three of the five nodes. What
    // the leader says it has committed is no measure of that moment, see
    // `follows`, so the count itself is waited for; a node that has lost
    // a key never gets to it.
    let mut failed = 0;
    for node in behind {
        cluster.follows(node, leader);
        eventually(&format!("node {node} does not hold every key"), || {
            cluster.keys(node) == expected
        });
        failed += cluster.count(node, "raft_loads_failed");
    }

    // With the two nodes that came back and one more, what there is to
    // read was either sent to the two or is on the one.
    let stayed: Vec<u64> = (cluster.all())
        .filter(|node| *node != leader && !behind.contains(node))
        .collect();
    cluster.kill(leader);
    cluster.kill(stayed[0]);
    check(&cluster, "a", 40, 16);
    check(&cluster, keys, written, len);
    check(&cluster, "c", 40, 16);
    println!(
        "transfer-two: {written} writes of {len} bytes while two nodes were down; both were \
         sent the snapshots of {THREADS} shards, both at a time, in round {rounds}; {failed} \
         snapshots that had begun to arrive were given up and sent again"
    );
}

/// A node begins a snapshot of its own and stands still (`SIGSTOP`) while
/// the others write more than their logs keep. When it goes on, it is
/// still writing its snapshot, and the snapshot of the leader arrives: the
/// node gives up its own and takes the one that was sent.
#[test]
fn a_snapshot_that_arrives_while_the_node_writes_one_of_its_own_replaces_it() {
    let missed = Missed::Megabytes(MANY_PIECES_MB);
    let mut cluster = Cluster::of("transfer-own", 3, missed.snapshot_bytes());
    if !cluster.all().all(|node| cluster.start(node, &[])) {
        return;
    }
    // A store that takes a while to write.
    let stored = (MANY_PIECES_MB << 20) / LARGE_VALUE_LEN;
    fill(&cluster, "a", 0..stored, LARGE_VALUE_LEN);
    let gave_up = "the store is replaced by a snapshot of another node";
    let mut rounds = 0;
    let mut keys = Vec::new();
    let (leader, behind) = loop {
        let leader = cluster.leader();
        let behind = cluster.all().find(|node| *node != leader).expect("a node");
        // Something that the last snapshot of the node does not hold, so
        // that it has a snapshot to take.
        let name: &'static str = ["b0", "b1", "b2", "b3", "b4", "b5"][rounds];
        write(&cluster, name, 0..40, 16);
        cluster.follows(behind, leader);
        let had: Vec<u64> = (0..THREADS)
            .map(|shard| cluster.shard(behind, shard, "applied"))
            .collect();
        let began = cluster.client(behind).try_call(&["BGSAVE"]);
        cluster.stand_still(behind, true);
        assert_eq!(
            began.expect("a reply"),
            Reply::Simple("Background saving started".to_owned())
        );
        // What the others write meanwhile is under the keys of the round
        // before, so that the stores do not grow with every round.
        fill(&cluster, "a", 0..stored, LARGE_VALUE_LEN);
        let leader = cluster.leader();
        eventually("the leader does not cut its log", || {
            (0..THREADS).all(|shard| cluster.log_begins(leader, shard) > had[shard])
        });
        cluster.stand_still(behind, false);
        keys.push(name);
        rounds += 1;
        // The node may have asked for votes when it found how long it had
        // heard nothing; whoever leads then sends it the snapshots.
        let leader = cluster.leader();
        cluster.wait_ready(behind);
        cluster.follows(behind, leader);
        if cluster.logged(behind).contains(gave_up) {
            break (leader, behind);
        }
        assert!(
            rounds < 6,
            "in {rounds} rounds no snapshot arrived while the node wrote its own: {}",
            cluster.logged(behind)
        );
    };
    assert!(cluster.count(behind, "raft_loads_done") >= 1);

    // The node that was sent the snapshots is made the one that everything
    // is read from.
    let stays = cluster
        .all()
        .find(|node| *node != leader && *node != behind);
    let stays = stays.expect("three nodes");
    cluster.kill(stays);
    write(&cluster, "c", 0..40, 16);
    cluster.follows(behind, leader);
    cluster.kill(leader);
    assert!(cluster.start(stays, &[]));
    cluster.leader();
    check(&cluster, "a", stored, LARGE_VALUE_LEN);
    for name in keys {
        check(&cluster, name, 40, 16);
    }
    check(&cluster, "c", 40, 16);
    // The node snapshots again on its own.
    cluster.wait_ready(behind);
    let saved = cluster.client(behind).try_call(&["SAVE"]).expect("a reply");
    assert_eq!(saved, ok());
    println!(
        "transfer-own: a snapshot arrived while the node wrote one of its own, in round \
         {rounds}; the node gave its own up {} times",
        cluster.logged(behind).matches(gave_up).count()
    );
}

/// A disk that takes nothing, for the file of a snapshot that is about to
/// arrive: a pipe where the node creates that file. A write into it waits
/// once the pipe is full, until somebody reads from it or nobody can any
/// more. The pipe is far shorter than a piece of a snapshot, so that the
/// first piece does not fit and one that has filled it waits.
struct Jam {
    pipe: std::fs::File,
    /// What the pipe takes, in bytes: two pages.
    room: libc::c_int,
    path: PathBuf,
}

impl Jam {
    fn at(path: PathBuf) -> Self {
        let name = std::ffi::CString::new(path.to_str().expect("text")).expect("no zero byte");
        // SAFETY: `name` is a string that ends with a zero byte and lives
        // through the call.
        let made = unsafe { libc::mkfifo(name.as_ptr(), 0o600) };
        assert_eq!(made, 0, "mkfifo: {}", io::Error::last_os_error());
        let pipe = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&path)
            .expect("open the pipe");
        // SAFETY: the descriptor is open; no pointers.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let two = libc::c_int::try_from(2 * page).expect("the length of two pages");
        // SAFETY: as above.
        let room = unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_SETPIPE_SZ, two) };
        assert!(room > 0, "F_SETPIPE_SZ: {}", io::Error::last_os_error());
        Self { pipe, room, path }
    }

    /// `true` if a write into the pipe waits. What was written before the
    /// first piece can have a page for itself.
    fn full(&self) -> bool {
        let mut bytes: libc::c_int = 0;
        // SAFETY: the descriptor is open, and the kernel writes one
        // `c_int` to where the pointer leads.
        let asked = unsafe { libc::ioctl(self.pipe.as_raw_fd(), libc::FIONREAD, &mut bytes) };
        assert_eq!(asked, 0, "FIONREAD: {}", io::Error::last_os_error());
        bytes >= self.room / 2
    }

    /// Takes everything that is written, until the node closes the file.
    fn drain(self) {
        // SAFETY: the descriptor is open; no pointers.
        let set = unsafe { libc::fcntl(self.pipe.as_raw_fd(), libc::F_SETFL, 0) };
        assert_eq!(set, 0, "F_SETFL: {}", io::Error::last_os_error());
        let mut pipe = self.pipe;
        io::copy(&mut pipe, &mut io::sink()).expect("read the pipe");
    }
}

/// A node that was down while the others wrote more than their logs keep
/// and is back, at the moment before the leader sends it the snapshot of
/// each shard.
struct Behind {
    cluster: Cluster,
    leader: u64,
    stays: u64,
    node: u64,
    /// The name of the keys it missed, their number and the length of
    /// their values.
    missed: (&'static str, usize, usize),
}

/// What becomes of the node that sends the snapshots.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Sender {
    /// It stays. The third node is down, so that it needs the one that is
    /// behind to keep its place.
    Stays,
    /// It stands still after [`BROKEN_OFF`] pieces and is killed when one
    /// of them waits for the disk. The third node is down.
    Ends,
    /// The same, and the third node, which has a newer snapshot of each
    /// shard, leads after it.
    IsReplaced,
}

/// What the node misses in the tests in which the one that sends ends:
/// about 5 MiB per shard, which is 80 pieces.
const BROKEN_OFF_MB: usize = 10;

/// Pieces that are sent before that: fewer than either snapshot has, so
/// that neither has arrived in full, and less than the node keeps in
/// memory, so that it goes on reading and sees that the other is gone.
const BROKEN_OFF: usize = 56;

impl Behind {
    /// `prepare` is called with the path of each file that the node will
    /// create for a snapshot that arrives, while the leader stands still.
    /// `None`: io_uring is not available.
    fn new(
        name: &str,
        missed: Missed,
        sender: Sender,
        mut prepare: impl FnMut(PathBuf),
    ) -> Option<Self> {
        let mut cluster = Cluster::of(name, 3, missed.snapshot_bytes());
        // A place that only a node that sends a snapshot gets to.
        let place = format!("send-chunk:{}", BROKEN_OFF + 1);
        let ends: &[(&str, &str)] = match sender {
            Sender::Stays => &[],
            Sender::Ends | Sender::IsReplaced => &[("SHARDCOREDB_STOP_AT", &place)],
        };
        if !cluster.all().all(|node| cluster.start(node, ends)) {
            return None;
        }
        let leader = cluster.leader();
        let node = cluster.all().find(|node| *node != leader)?;
        write(&cluster, "a", 0..40, 16);
        cluster.follows(node, leader);
        let had: Vec<u64> = (0..THREADS)
            .map(|shard| cluster.shard(node, shard, "applied"))
            .collect();
        cluster.kill(node);
        let missed = write_past(&cluster, &had, missed);
        let (mut leader, mut stays) = cluster.leader_and_other(node);
        if sender == Sender::IsReplaced {
            // The third node is not to end itself, and not to lead yet.
            let mut lasting = None;
            while lasting != Some(stays) {
                if let Some(other) = lasting {
                    cluster.kill(other);
                    assert!(cluster.start(other, ends));
                }
                cluster.kill(stays);
                assert!(cluster.start(stays, &[]));
                lasting = Some(stays);
                (leader, stays) = cluster.leader_and_other(node);
            }
        }
        cluster.follows(stays, leader);
        // Once this is answered no snapshot is being written, and none
        // will be while little is: the files that the leader has are
        // those that it sends.
        cluster.save(leader);
        if sender == Sender::IsReplaced {
            write(&cluster, "n", 0..40, 16);
            assert_eq!(cluster.leader(), leader, "another node leads");
            cluster.follows(stays, leader);
            cluster.save(stays);
        } else {
            cluster.kill(stays);
        }
        cluster.stand_still(leader, true);
        assert!(cluster.start(node, &[]));
        for shard in 0..THREADS {
            let name = cluster.snapshot(leader, shard);
            let dir = cluster.data(node).join(format!("shard-{shard}"));
            prepare(dir.join(format!("{name}.tmp")));
        }
        cluster.stand_still(leader, false);
        Some(Self {
            cluster,
            leader,
            stays,
            node,
            missed,
        })
    }

    /// The same with a disk that takes nothing of either snapshot, at the
    /// moment when a write of each waits for it, or of at least one if the
    /// node that sends them is killed before it is through. The pipes of
    /// snapshots that have not begun to arrive by then are taken away: they
    /// would be in the place of the files of later ones.
    fn jammed(name: &str, missed: Missed, sender: Sender) -> Option<(Self, Vec<Jam>)> {
        let mut jams = Vec::new();
        let mut behind = Self::new(name, missed, sender, |path| jams.push(Jam::at(path)))?;
        if sender == Sender::Stays {
            eventually("no snapshot arrives", || jams.iter().all(Jam::full));
        } else {
            // It is there as long as nothing waits for the disk. If it went
            // before, the node could give the snapshots up with nothing of
            // them written.
            eventually("no snapshot arrives", || jams.iter().any(Jam::full));
            behind.cluster.kill(behind.leader);
            jams.retain(|jam| {
                // Unless the node has just begun and given up the snapshot,
                // and removed the file itself.
                let waits = jam.full();
                if !waits && let Err(error) = std::fs::remove_file(&jam.path) {
                    assert_eq!(error.kind(), io::ErrorKind::NotFound, "{error}");
                }
                waits
            });
        }
        Some((behind, jams))
    }

    /// The disk is free again. The node is sent every snapshot and holds
    /// what it missed: in the end it is the only one that has all of it
    /// and everything is read from what it was sent. `more` are keys
    /// that were written since, as in `missed`.
    #[track_caller]
    fn catches_up(mut self, more: &[(&str, usize, usize)]) {
        let node = self.node;
        self.cluster.wait_ready(node);
        eventually("the node is not sent its snapshots", || {
            self.cluster.count(node, "raft_loads_done") >= THREADS as u64
        });
        assert_eq!(self.cluster.arriving(node), [0u64; 0], "a partial file");
        for shard in 0..THREADS {
            // There is one, and it is whole: it is read at the next start.
            self.cluster.snapshot(node, shard);
        }
        write(&self.cluster, "c", 0..40, 16);
        let leader = self.cluster.leader();
        self.cluster.follows(node, leader);
        // The node starts again from its own files, with one that was down
        // when the last writes were made: only the node that was sent the
        // snapshots can lead, and everything is read from it.
        let mut down = 0;
        for other in self.cluster.all().filter(|other| *other != node) {
            match self.cluster.running(other) {
                true => self.cluster.kill(other),
                false => down = other,
            }
        }
        self.cluster.kill(node);
        assert!(self.cluster.start(node, &[]));
        assert!(self.cluster.start(down, &[]));
        self.cluster.leader();
        check(&self.cluster, "a", 40, 16);
        let (name, count, len) = self.missed;
        check(&self.cluster, name, count, len);
        for (name, count, len) in more {
            check(&self.cluster, name, *count, *len);
        }
        check(&self.cluster, "c", 40, 16);
    }
}

impl Cluster {
    /// The node that leads, and the one that is neither that nor `node`.
    #[track_caller]
    fn leader_and_other(&self, node: u64) -> (u64, u64) {
        let leader = self.leader();
        let other = |other: &u64| *other != leader && *other != node;
        (leader, self.all().find(other).expect("three nodes"))
    }

    /// Has every shard of `node` write a snapshot, if its last one does
    /// not hold everything.
    #[track_caller]
    fn save(&self, node: u64) {
        let saved = self.client(node).try_call(&["SAVE"]).expect("a reply");
        assert_eq!(saved, ok(), "SAVE on node {node}");
    }

    /// The name of the snapshot file of `shard` on `node`. Waits for the
    /// one before it to be removed.
    #[track_caller]
    fn snapshot(&self, node: u64, shard: usize) -> String {
        let dir = self.data(node).join(format!("shard-{shard}"));
        let mut names = Vec::new();
        eventually("the shard does not have one snapshot", || {
            let entries = std::fs::read_dir(&dir).expect("the directory of the shard");
            names = entries
                .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
                .filter(|name| name.starts_with("snap-") && name.ends_with(".scdb"))
                .collect();
            names.len() == 1
        });
        names.remove(0)
    }

    /// The terms of the shards on `node`.
    #[track_caller]
    fn terms(&self, node: u64) -> Vec<u64> {
        (0..THREADS)
            .map(|shard| self.shard(node, shard, "term"))
            .collect()
    }
}

/// How long the disk takes nothing in the tests below: several election
/// timeouts.
const JAMMED: Duration = Duration::from_secs(4);

/// The writes of a snapshot that arrives wait for the disk, for longer
/// than an election timeout. The node goes on meanwhile: it answers its
/// clients, and it answers the leader, which needs it for a majority and
/// keeps its place.
#[test]
fn a_disk_that_takes_nothing_of_a_snapshot_does_not_hold_up_a_heartbeat() {
    let Some((behind, jams)) = Behind::jammed("transfer-jam", Missed::Little, Sender::Stays) else {
        return;
    };
    let (cluster, node, leader) = (&behind.cluster, behind.node, behind.leader);
    let terms = cluster.terms(leader);
    let began = Instant::now();
    let (mut asked, mut slowest) = (0, Duration::ZERO);
    while began.elapsed() < JAMMED {
        let asks = Instant::now();
        assert_eq!(cluster.count(node, "raft_loads_done"), 0);
        // `INFO keyspace` is answered by every thread.
        cluster.keys(node);
        slowest = slowest.max(asks.elapsed());
        asked += 1;
        thread::sleep(Duration::from_millis(20));
    }
    assert!(jams.iter().all(Jam::full), "the disk took something");
    assert_eq!(cluster.terms(leader), terms, "there was an election");
    assert_eq!(cluster.leader(), leader);
    // What the pipe was given cannot be synced, so the snapshots count
    // as failed and are sent once more, into files.
    thread::scope(|scope| {
        for jam in jams {
            scope.spawn(|| jam.drain());
        }
    });
    behind.catches_up(&[]);
    println!(
        "transfer-jam: {asked} times asked in {JAMMED:?}, the slowest answer took {slowest:.1?}"
    );
}

/// The same with snapshots that are longer than what may wait for the
/// disk: the node takes in a part of them and no more, which slows down
/// the node that sends, and the leader keeps its place.
#[test]
fn a_node_whose_disk_takes_nothing_takes_in_a_bounded_part_of_a_snapshot() {
    let missed = Missed::Megabytes(MANY_PIECES_MB);
    let Some((behind, jams)) = Behind::jammed("transfer-bound", missed, Sender::Stays) else {
        return;
    };
    let (cluster, node, leader) = (&behind.cluster, behind.node, behind.leader);
    let terms = cluster.terms(leader);
    thread::sleep(JAMMED / 2);
    let keys = cluster.keys(node);
    thread::sleep(JAMMED / 2);
    assert_eq!(cluster.keys(node), keys, "the node takes in more");
    let took = keys as usize * LARGE_VALUE_LEN;
    // Of 24 MiB per shard. 4 MiB may wait for the disk, and what was on
    // its way when the node stopped receiving comes on top.
    assert!(took < THREADS * (12 << 20), "the node took in {took} bytes");
    assert_eq!(cluster.terms(leader), terms, "there was an election");
    assert_eq!(cluster.leader(), leader);
    drop(jams);
    behind.catches_up(&[]);
    println!("transfer-bound: {} KiB taken in", took >> 10);
}

/// The leader goes in the middle of a snapshot while the disk of the node
/// takes nothing, and sends the same snapshot again when it is back: into
/// a file of the same name, which the node creates after it has removed
/// the first one.
#[test]
fn a_snapshot_broken_off_while_the_disk_takes_nothing_is_sent_again() {
    let missed = Missed::Megabytes(BROKEN_OFF_MB);
    let jammed = Behind::jammed("transfer-broken", missed, Sender::Ends);
    let Some((mut behind, jams)) = jammed else {
        return;
    };
    let (leader, node) = (behind.leader, behind.node);
    let names = [0, 1].map(|shard| behind.cluster.snapshot(leader, shard));
    eventually("the node does not give up the snapshot", || {
        let failed = behind.cluster.count(node, "raft_loads_failed");
        failed > 0 && failed == behind.cluster.count(node, "raft_loads_begun")
    });
    let begun = behind.cluster.count(node, "raft_loads_begun");
    assert!(behind.cluster.start(leader, &[]));
    eventually("the snapshots are not sent again", || {
        behind.cluster.count(node, "raft_loads_begun") >= begun + THREADS as u64
    });
    assert!(jams.iter().any(|jam| jam.full() && jam.path.exists()));
    drop(jams);
    behind.cluster.wait_ready(node);
    assert_eq!(
        names,
        [0, 1].map(|shard| behind.cluster.snapshot(node, shard)),
        "other snapshots than the first time"
    );
    behind.catches_up(&[]);
}

/// The leader goes in the middle of a snapshot while the disk of the node
/// takes nothing, and the node that leads next sends newer snapshots:
/// those are what the node keeps.
#[test]
fn a_newer_snapshot_replaces_one_whose_writes_wait_for_the_disk() {
    let missed = Missed::Megabytes(BROKEN_OFF_MB);
    let jammed = Behind::jammed("transfer-newer", missed, Sender::IsReplaced);
    let Some((behind, jams)) = jammed else {
        return;
    };
    let (leader, stays, node) = (behind.leader, behind.stays, behind.node);
    let older = [0, 1].map(|shard| behind.cluster.snapshot(leader, shard));
    let newer = [0, 1].map(|shard| behind.cluster.snapshot(stays, shard));
    for shard in 0..THREADS {
        assert_ne!(older[shard], newer[shard]);
    }
    eventually("the newer snapshots are not sent", || {
        let text = behind.cluster.replication(node).unwrap_or_default();
        let count = |name: &str| line(&text, name).and_then(|n| n.parse::<u64>().ok());
        let failed = count("raft_loads_failed").unwrap_or(0);
        failed > 0 && count("raft_loads_begun") >= Some(failed + THREADS as u64)
    });
    assert!(jams.iter().any(|jam| jam.full() && jam.path.exists()));
    drop(jams);
    behind.cluster.wait_ready(node);
    assert_eq!(
        newer,
        [0, 1].map(|shard| behind.cluster.snapshot(node, shard)),
        "the node keeps another snapshot"
    );
    behind.catches_up(&[("n", 40, 16)]);
}

/// The node ends while its disk takes nothing, told to or killed: it
/// starts from what it had and is sent the snapshots again.
fn ends_while_the_disk_takes_nothing(name: &str, signal: i32) {
    let Some((mut behind, jams)) = Behind::jammed(name, Missed::Little, Sender::Stays) else {
        return;
    };
    let node = behind.node;
    let server = behind.cluster.nodes[node as usize - 1].take();
    let status = server.expect("a running node").stop(signal);
    match signal {
        libc::SIGKILL => assert_eq!(status.signal(), Some(signal)),
        _ => assert!(status.success(), "{status}"),
    }
    assert!(jams.iter().all(|jam| jam.path.exists()), "no partial file");
    drop(jams);
    assert!(behind.cluster.start(node, &[]));
    behind.catches_up(&[]);
}

#[test]
fn a_node_killed_while_the_disk_takes_nothing_is_sent_the_snapshot_again() {
    ends_while_the_disk_takes_nothing("transfer-jam-kill", libc::SIGKILL);
}

#[test]
fn a_node_that_stops_while_the_disk_takes_nothing_is_sent_the_snapshot_again() {
    ends_while_the_disk_takes_nothing("transfer-jam-stop", libc::SIGTERM);
}

/// The file of a snapshot cannot be written: the disk is full. The node
/// says so, drops what it has of the snapshot and asks for another.
#[test]
fn a_snapshot_whose_file_cannot_be_written_is_asked_for_again() {
    let behind = Behind::new("transfer-full", Missed::Little, Sender::Stays, |path| {
        std::os::unix::fs::symlink("/dev/full", path).expect("link to the full device");
    });
    let Some(behind) = behind else {
        return;
    };
    let node = behind.node;
    eventually("no snapshot fails", || {
        behind.cluster.count(node, "raft_loads_failed") >= THREADS as u64
    });
    let said = behind.cluster.logged(node);
    let refused = said
        .matches("cannot be used: cannot write its file: No space left")
        .count();
    assert_eq!(refused, THREADS, "{said}");
    behind.catches_up(&[]);
}
