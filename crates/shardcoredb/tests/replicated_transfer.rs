//! Snapshots that travel between three replicated nodes: real server
//! processes on one host.
//!
//! A node that was down while the others wrote more than their logs keep
//! cannot be caught up from a log. The leader sends it the snapshot file
//! of each shard, and the node replaces its stores by them. What these
//! tests are about:
//!
//! * such a node ends up with every write, shown by making it the only
//!   node that has the newest ones and reading everything from it;
//! * the same when the node that receives is killed while the snapshot
//!   arrives, before its file is synced, before it is renamed, between
//!   the rename and the sync of the directory, and when the snapshot is
//!   kept and the log is about to get its mark;
//! * the same when the node that sends is killed in the middle.
//!
//! A node ends itself at such a place when it is started with
//! `SHARDCOREDB_KILL_AT` (see the server's module `killpoint`). The ticks
//! are shortened so that elections take fractions of a second, and the
//! logs are cut every 256 KiB.
#![cfg(all(target_os = "linux", feature = "replication"))]

mod common;

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{Server, TempDir, info_text};
use common::script::request;

const THREADS: usize = 2;
/// Length of a tick, in milliseconds.
const TICK_MS: &str = "20";
/// Bytes of log after which a shard snapshots: the least there is. A
/// shard keeps as many bytes of the log before its snapshot in memory.
const SNAPSHOT_BYTES: &str = "262144";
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

    fn try_call(&mut self, args: &[&str]) -> io::Result<Reply> {
        let args: Vec<&[u8]> = args.iter().map(|arg| arg.as_bytes()).collect();
        self.stream.write_all(&request(&args))?;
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

    #[track_caller]
    fn call(&mut self, args: &[&str]) -> Reply {
        self.try_call(args).expect("a reply")
    }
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

/// Three nodes, which are numbered from 1.
struct Cluster {
    dirs: Vec<TempDir>,
    ports: Vec<u16>,
    nodes: Vec<Option<Server>>,
}

impl Cluster {
    fn new(name: &str) -> Self {
        Self {
            dirs: (0..3).map(|_| TempDir::new(name)).collect(),
            ports: (0..3).map(|_| free_ports(PORT_STRIDE)).collect(),
            nodes: (0..3).map(|_| None).collect(),
        }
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
            "--raft-snapshot-bytes",
            SNAPSHOT_BYTES,
        ];
        let mut args = args.to_vec();
        args.extend(common::process::first_start_args(&data));
        let deadline = Instant::now() + SETTLE;
        loop {
            match Server::start_logging_with(&args, envs, &self.log(node)) {
                Ok(Some(server)) => self.nodes[node as usize - 1] = Some(server),
                Ok(None) => return false,
                // A node that is told to end itself can get there before
                // all its threads have started.
                Err(status) if status.signal() == Some(libc::SIGKILL) => {
                    assert!(!envs.is_empty(), "node {node} was killed");
                }
                // The peer ports of a node that was killed stay taken
                // until the kernel has let go of what its threads had
                // under way.
                Err(status) => {
                    let said = self.logged(node);
                    let taken = said.contains("cannot listen") && said.contains("in use");
                    assert!(taken, "node {node} failed to start: {status}: {said}");
                    assert!(Instant::now() < deadline, "node {node}: {said}");
                    thread::sleep(Duration::from_millis(50));
                    continue;
                }
            }
            return true;
        }
    }

    fn kill(&mut self, node: u64) {
        let server = self.nodes[node as usize - 1]
            .take()
            .expect("a running node");
        server.stop(libc::SIGKILL);
    }

    /// Waits for node `node` to end itself as if it had been killed.
    #[track_caller]
    fn killed_itself(&mut self, node: u64) {
        if let Some(server) = self.nodes[node as usize - 1].take() {
            assert_eq!(server.exited().signal(), Some(libc::SIGKILL));
        }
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

    /// The node that serves every shard: the one that takes a write with
    /// keys in all of them. Waits for there to be one.
    #[track_caller]
    fn leader(&self) -> u64 {
        let mut probe = vec!["MSET".to_owned()];
        for i in 0..16 {
            probe.extend([format!("probe:{i}"), "x".to_owned()]);
        }
        let probe: Vec<&str> = probe.iter().map(String::as_str).collect();
        let deadline = Instant::now() + SETTLE;
        loop {
            for node in 1..=3 {
                if self.nodes[node as usize - 1].is_none() {
                    continue;
                }
                let reply = Client::new(self.addr(node)).and_then(|mut c| c.try_call(&probe));
                if matches!(reply, Ok(Reply::Simple(_))) {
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

    /// A number of that section.
    #[track_caller]
    fn count(&self, node: u64, name: &str) -> u64 {
        self.info(node, name).parse().expect("a number")
    }

    /// The value of `field` in the line of `shard`.
    #[track_caller]
    fn shard(&self, node: u64, shard: usize, field: &str) -> u64 {
        let line = self.info(node, &format!("shard_{shard}"));
        line.split(',')
            .find_map(|part| part.strip_prefix(field)?.strip_prefix('='))
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(|| panic!("no {field} in {line:?}"))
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

/// The reply to a command on a key. A command that is refused because the
/// shard has no leader for a moment (nothing was done) is sent again: on a
/// machine that is busy a leader can miss its ticks.
#[track_caller]
fn served(c: &mut Client, args: &[&str]) -> Reply {
    let deadline = Instant::now() + SETTLE;
    loop {
        match c.call(args) {
            Reply::Error(error) if error.starts_with("TRYAGAIN") => {
                assert!(Instant::now() < deadline, "{args:?}: {error}");
                thread::sleep(Duration::from_millis(20));
            }
            reply => return reply,
        }
    }
}

/// Writes the keys `name:from..to` on `node`, each acknowledged before the
/// next is sent, so that each is an entry of its own.
#[track_caller]
fn write(cluster: &Cluster, node: u64, name: &str, keys: std::ops::Range<usize>, len: usize) {
    let mut c = cluster.client(node);
    for i in keys {
        let (key, value) = (format!("{name}:{i}"), value(name, i, len));
        assert_eq!(served(&mut c, &["SET", &key, &value]), ok(), "SET {key}");
    }
}

/// Checks on `node` that the keys `name:0..count` hold what [`write`]
/// wrote.
#[track_caller]
fn check(cluster: &Cluster, node: u64, name: &str, count: usize, len: usize) {
    let mut c = cluster.client(node);
    for i in 0..count {
        let key = format!("{name}:{i}");
        let expected = Reply::Bulk(Some(value(name, i, len)));
        assert_eq!(served(&mut c, &["GET", &key]), expected, "GET {key}");
    }
}

/// Who ends itself in the middle, and where.
#[derive(Clone, Copy)]
enum Kill {
    Nobody,
    /// The node that is sent the snapshots.
    Receiver(&'static str),
    /// The node that sends them.
    Sender(&'static str),
}

/// One node misses more writes than the logs of the others keep, comes
/// back, and is then the only node that has the newest writes: whoever
/// reads them all reads them from what it was sent.
fn caught_up_by_a_snapshot(name: &str, kill: Kill) {
    let mut cluster = Cluster::new(name);
    // A place where a node that sends ends itself is reached by no other
    // node, so every node can be started with it.
    let sender_env: &[(&str, &str)] = match kill {
        Kill::Sender(place) => &[("SHARDCOREDB_KILL_AT", place)],
        _ => &[],
    };
    if !(1..=3).all(|node| cluster.start(node, sender_env)) {
        return;
    }
    let leader = cluster.leader();
    let others: Vec<u64> = (1..=3).filter(|node| *node != leader).collect();
    let (stays, behind) = (others[0], others[1]);
    write(&cluster, leader, "a", 0..40, 16);
    let had: Vec<u64> = (0..THREADS)
        .map(|shard| {
            eventually("a node does not follow", || {
                cluster.shard(behind, shard, "applied") >= cluster.shard(leader, shard, "commit")
            });
            cluster.shard(behind, shard, "applied")
        })
        .collect();

    // One node is gone while the other two write until their logs begin
    // far behind what it has.
    cluster.kill(behind);
    let mut written = 0;
    let far = |cluster: &Cluster| {
        (0..THREADS).all(|shard| cluster.log_begins(leader, shard) > had[shard] + BEHIND)
    };
    while !far(&cluster) {
        assert!(written < 20_000, "the leader does not cut its log");
        write(&cluster, leader, "b", written..written + 200, VALUE_LEN);
        written += 200;
    }
    assert!(cluster.count(leader, "raft_compactions") >= THREADS as u64);

    // The node that has everything goes; the one that is behind comes
    // back and can only be helped by a snapshot of the leader.
    cluster.kill(stays);
    let receiver_env: &[(&str, &str)] = match kill {
        Kill::Receiver(place) => &[("SHARDCOREDB_KILL_AT", place)],
        _ => &[],
    };
    assert!(cluster.start(behind, receiver_env));
    let mut from_file = 0;
    match kill {
        Kill::Nobody => {}
        Kill::Receiver(_) => {
            cluster.killed_itself(behind);
            assert!(cluster.start(behind, &[]));
            // A snapshot that was kept before the node went down is what
            // it starts from.
            from_file = cluster
                .logged(behind)
                .matches("keys from the snapshot at log entry")
                .count() as u64;
        }
        Kill::Sender(_) => {
            cluster.killed_itself(leader);
            assert!(cluster.start(leader, &[]));
        }
    }
    assert_eq!(cluster.leader(), leader, "a node that is behind leads");
    write(&cluster, leader, "c", 0..40, 16);
    for shard in 0..THREADS {
        eventually("the node that was behind does not catch up", || {
            let commit = cluster.shard(leader, shard, "commit");
            commit > 0 && cluster.shard(behind, shard, "applied") >= commit
        });
    }
    let loaded = cluster.count(behind, "raft_loads_done");
    assert_eq!(
        loaded + from_file,
        THREADS as u64,
        "every shard is replaced by a snapshot once: {}",
        cluster.logged(behind)
    );
    eventually("the leader does not count the snapshots it sent", || {
        cluster.count(leader, "raft_snapshots_sent") >= loaded
    });

    // The leader goes, and the node that stayed comes back without the
    // last writes: only the node that was behind can lead now, and all
    // there is to read is what it was sent and what it took since.
    cluster.kill(leader);
    assert!(cluster.start(stays, &[]));
    assert_eq!(cluster.leader(), behind);
    check(&cluster, behind, "a", 40, 16);
    check(&cluster, behind, "b", written, VALUE_LEN);
    check(&cluster, behind, "c", 40, 16);
    write(&cluster, behind, "d", 0..40, 16);
    check(&cluster, behind, "d", 40, 16);
    println!(
        "{name}: {written} writes of {VALUE_LEN} bytes while the node was down; {loaded} shards \
         loaded from a snapshot that arrived, {from_file} from one that was kept before the \
         node went down"
    );
}

#[test]
fn a_node_that_is_too_far_behind_for_the_log_is_sent_a_snapshot() {
    caught_up_by_a_snapshot("transfer", Kill::Nobody);
}

#[test]
fn a_node_killed_while_a_snapshot_arrives_is_sent_it_again() {
    caught_up_by_a_snapshot("transfer-chunk", Kill::Receiver("install-chunk:2"));
}

#[test]
fn a_node_killed_before_a_snapshot_that_arrived_is_synced_is_sent_it_again() {
    caught_up_by_a_snapshot("transfer-sync", Kill::Receiver("install-sync"));
}

#[test]
fn a_node_killed_before_a_snapshot_that_arrived_is_renamed_is_sent_it_again() {
    caught_up_by_a_snapshot("transfer-rename", Kill::Receiver("install-rename"));
}

#[test]
fn a_node_killed_between_the_rename_and_the_sync_of_the_directory_starts_from_the_snapshot() {
    caught_up_by_a_snapshot("transfer-syncdir", Kill::Receiver("install-syncdir"));
}

#[test]
fn a_node_killed_before_its_log_has_the_mark_of_a_snapshot_starts_from_the_snapshot() {
    caught_up_by_a_snapshot("transfer-mark", Kill::Receiver("log-cut-create"));
}

#[test]
fn a_leader_killed_while_it_sends_a_snapshot_sends_it_again() {
    caught_up_by_a_snapshot("transfer-sender", Kill::Sender("send-chunk:2"));
}
