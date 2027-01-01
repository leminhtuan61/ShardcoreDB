//! A single replicated node: the real server started with `--peers` naming
//! it alone. Every shard is kept in a log in the data directory, a write is
//! acknowledged once its log entry is synced, and a restart rebuilds the
//! shards from the logs.
//!
//! What these tests are about is what such a server promises across a
//! restart, and how it ends when it cannot keep the promise:
//!
//! * a write that was acknowledged is there after the server was killed,
//!   under load, again and again;
//! * a log whose last record a crash cut short, at any byte, is the log
//!   without that record: the server starts and has every write but the
//!   one whose record was cut;
//! * a log that cannot be written stops the server, which says why;
//! * a data directory of a node with other settings is refused.
//!
//! The other suites run against a replicated node as well; see
//! `common::process`. Killing the process does not lose what the kernel
//! holds, so none of this shows that the log is synced when it has to be;
//! that is the part of the log writer's own tests.
#![cfg(all(target_os = "linux", feature = "replication"))]

mod common;

use std::collections::HashMap;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{IO_TIMEOUT, Server, TempDir, node_args, roundtrip};
use common::script::{Rng, request};
use shardcoredb::dispatch::shard_of;
use shardcoredb_replication::wal::Scanner;

/// A reply, as far as these tests look at replies.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
}

struct Client {
    stream: TcpStream,
    reader: BufReader<TcpStream>,
}

impl Client {
    fn new(stream: TcpStream) -> Self {
        let reader = BufReader::new(stream.try_clone().unwrap());
        Self { stream, reader }
    }

    fn line(&mut self) -> io::Result<String> {
        let mut line = String::new();
        self.reader.read_line(&mut line)?;
        if !line.ends_with("\r\n") {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        line.truncate(line.len() - 2);
        Ok(line)
    }

    /// The next reply, or the error that ended the connection.
    fn reply(&mut self) -> io::Result<Reply> {
        let line = self.line()?;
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
                Reply::Bulk(Some(value))
            }
            _ => panic!("unexpected reply {line:?}"),
        })
    }

    #[track_caller]
    fn call(&mut self, args: &[&[u8]]) -> Reply {
        self.stream.write_all(&request(args)).unwrap();
        self.reply().expect("a reply")
    }

    /// The value of `key` as text, or `None`.
    #[track_caller]
    fn get(&mut self, key: &str) -> Option<String> {
        match self.call(&[b"GET", key.as_bytes()]) {
            Reply::Bulk(value) => value.map(|value| String::from_utf8(value).unwrap()),
            other => panic!("GET {key}: {other:?}"),
        }
    }

    #[track_caller]
    fn integer(&mut self, args: &[&[u8]]) -> i64 {
        match self.call(args) {
            Reply::Integer(n) => n,
            other => panic!("{other:?}"),
        }
    }
}

fn threads_arg(threads: usize) -> [String; 2] {
    ["--threads".to_owned(), threads.to_string()]
}

/// Starts a replicated node with `threads` threads on `dir`.
fn start(dir: &Path, threads: usize) -> Option<Server> {
    start_syncing(dir, threads, "always")
}

/// Starts a replicated node with `threads` threads on `dir` and the given
/// `--wal-sync`.
fn start_syncing(dir: &Path, threads: usize, sync: &str) -> Option<Server> {
    let args = threads_arg(threads);
    Server::start_node(dir, &[&args[0], &args[1], "--wal-sync", sync])
}

/// How a server that was expected to end has ended.
struct Exit {
    code: Option<i32>,
    stderr: String,
}

/// Waits for `child` to exit and reads what it wrote to its error output.
fn wait(mut child: Child) -> Exit {
    let deadline = Instant::now() + 3 * IO_TIMEOUT;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the server keeps running");
        }
        thread::sleep(Duration::from_millis(5));
    };
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        pipe.read_to_string(&mut stderr).unwrap();
    }
    Exit {
        code: status.code(),
        stderr,
    }
}

/// Runs the server as a replicated node on `dir` with `more` options
/// until it exits.
fn run_node(dir: &Path, more: &[&str]) -> Exit {
    let child = Command::new(env!("CARGO_BIN_EXE_shardcoredb"))
        .args(["--port", "0"])
        .args(node_args(dir))
        .args(more)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start the server");
    wait(child)
}

#[test]
fn a_second_server_on_a_data_directory_does_not_start() {
    let dir = TempDir::new("locked");
    let Some(server) = start(dir.path(), 2) else {
        return;
    };
    let mut c = Client::new(server.connect());
    assert_eq!(
        c.call(&[b"SET", b"k", b"v"]),
        Reply::Simple("OK".to_owned())
    );
    // The file follows the logs to their first records.
    let meta = || fs::read_to_string(dir.path().join("node.meta")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while !meta().contains("\nlogs 1 1\n") {
        assert!(Instant::now() < deadline, "{}", meta());
        std::thread::sleep(Duration::from_millis(10));
    }
    let before = meta();

    // With the same settings, and with others: the lock comes before
    // anything of the directory is looked at.
    for threads in ["2", "3"] {
        let exit = run_node(dir.path(), &["--threads", threads]);
        assert_eq!(exit.code, Some(1), "{}", exit.stderr);
        let holder = format!("in use by another server (process {})", server.pid());
        for part in [holder.as_str(), "LOCK", "Two servers must never run on one"] {
            assert!(
                exit.stderr.contains(part),
                "'{part}' is not in: {}",
                exit.stderr
            );
        }
    }
    // The server that holds the directory is not disturbed.
    assert_eq!(c.get("k").as_deref(), Some("v"));
    assert_eq!(meta(), before);

    // The lock goes with the process, however it ends; the file stays.
    server.stop(libc::SIGKILL);
    assert!(dir.path().join("LOCK").is_file());
    let server = start(dir.path(), 2).unwrap();
    let mut c = Client::new(server.connect());
    assert_eq!(c.get("k").as_deref(), Some("v"));
}

#[test]
fn a_restart_restores_what_was_written() {
    let dir = TempDir::new("restart");
    let threads = 4;
    let Some(server) = start(dir.path(), threads) else {
        return;
    };
    let mut c = Client::new(server.connect());

    // Enough keys to reach every shard, written in every way there is.
    for i in 0..200 {
        let key = format!("key:{i}");
        let value = format!("value:{i}");
        assert_eq!(
            c.call(&[b"SET", key.as_bytes(), value.as_bytes()]),
            Reply::Simple("OK".to_owned())
        );
    }
    let pairs: Vec<Vec<u8>> = (0..40)
        .flat_map(|i| [format!("multi:{i}"), format!("many:{i}")])
        .map(String::into_bytes)
        .collect();
    let mut mset: Vec<&[u8]> = vec![b"MSET"];
    mset.extend(pairs.iter().map(Vec::as_slice));
    assert_eq!(c.call(&mset), Reply::Simple("OK".to_owned()));
    for i in 0..100 {
        let key = format!("counter:{}", i % 7);
        c.integer(&[b"INCRBY", key.as_bytes(), b"3"]);
    }
    let gone: Vec<Vec<u8>> = (0..200)
        .step_by(4)
        .map(|i| format!("key:{i}").into_bytes())
        .collect();
    let mut del: Vec<&[u8]> = vec![b"DEL"];
    del.extend(gone.iter().map(Vec::as_slice));
    assert_eq!(c.integer(&del), 50);
    // Deadlines: one far away, one that passes while the server is down,
    // one that is taken off again.
    const BRIEF: Duration = Duration::from_millis(300);
    // What the clocks of the test and of the server may differ by in the
    // time the key lives.
    const CLOCKS: Duration = Duration::from_millis(50);
    let set_at = Instant::now();
    c.call(&[b"SET", b"lasting", b"v", b"EX", b"1000"]);
    // The deadline of the key is this long after a moment between the
    // two times taken here.
    let brief_sent = Instant::now();
    c.call(&[b"SET", b"brief", b"v", b"PX", b"300"]);
    let brief_set = Instant::now();
    c.call(&[b"SET", b"freed", b"v", b"EX", b"1000"]);
    assert_eq!(c.integer(&[b"PERSIST", b"freed"]), 1);
    assert_eq!(c.integer(&[b"EXPIRE", b"key:1", b"500"]), 1);
    // The key with the short deadline is counted until it has run out
    // and the sweep has come by.
    let keys = 150 + 40 + 7 + 3;
    let counted = c.integer(&[b"DBSIZE"]);
    let ran_out = brief_sent.elapsed() + CLOCKS >= BRIEF;
    assert!(
        counted == keys || (ran_out && counted == keys - 1),
        "{counted}"
    );

    let check = |c: &mut Client| {
        for i in 0..200 {
            let expected = (i % 4 != 0).then(|| format!("value:{i}"));
            assert_eq!(c.get(&format!("key:{i}")), expected, "key:{i}");
        }
        for i in 0..40 {
            assert_eq!(
                c.get(&format!("multi:{i}")),
                Some(format!("many:{i}")),
                "multi:{i}"
            );
        }
        for i in 0..7 {
            let rounds = (0..100).filter(|n| n % 7 == i).count();
            assert_eq!(
                c.get(&format!("counter:{i}")),
                Some((rounds * 3).to_string())
            );
        }
        // The deadlines are the ones that were set, however long the
        // restarts took: what is left is what the clock has left of them.
        let passed = set_at.elapsed().as_secs() as i64 + 2;
        let ttl = c.integer(&[b"TTL", b"lasting"]);
        assert!((1000 - passed..=1000).contains(&ttl), "TTL lasting: {ttl}");
        let ttl = c.integer(&[b"TTL", b"key:1"]);
        assert!((500 - passed..=500).contains(&ttl), "TTL key:1: {ttl}");
        assert_eq!(c.integer(&[b"TTL", b"freed"]), -1);
        // The key with the short deadline is there for as long as it was
        // given and no longer. How long the reads above took is the
        // machine's business, so the read says which of the two it shows:
        // the key must be there if the read was answered before the
        // deadline can have passed, and gone if it was sent after the
        // deadline has passed for certain.
        let asked = brief_set.elapsed();
        let brief = c.get("brief").is_some();
        let answered = brief_sent.elapsed();
        if answered + CLOCKS < BRIEF {
            assert!(brief, "the key is gone {answered:?} after it was set");
        }
        if asked > BRIEF + CLOCKS {
            assert!(!brief, "the key is there {asked:?} after it was set");
        }
    };
    check(&mut c);
    drop(c);
    server.stop(libc::SIGTERM);
    // The deadline passes while the server is down.
    thread::sleep((BRIEF + 2 * CLOCKS).saturating_sub(brief_set.elapsed()));

    // Twice: executing the log again leaves the log as it was.
    for _ in 0..2 {
        let server = start(dir.path(), threads).unwrap();
        // A node that is alone has executed its log before it accepts a
        // connection, and says so.
        assert!(server.ready(), "a node that accepts connections is ready");
        let mut c = Client::new(server.connect());
        check(&mut c);
        assert_eq!(c.get("brief"), None);
        // The key whose time ran out while the server was down may still
        // be counted until the sweep has come by.
        let keys_now = c.integer(&[b"DBSIZE"]);
        assert!(keys_now == keys || keys_now == keys - 1, "{keys_now}");
        drop(c);
        server.stop(libc::SIGKILL);
    }

    // And the server goes on writing where the log ended.
    let server = start(dir.path(), threads).unwrap();
    let mut c = Client::new(server.connect());
    assert_eq!(c.integer(&[b"INCR", b"counter:0"]), 15 * 3 + 1);
    assert_eq!(
        c.call(&[b"SET", b"key:0", b"again"]),
        Reply::Simple("OK".to_owned())
    );
    drop(c);
    server.stop(libc::SIGKILL);
    let server = start(dir.path(), threads).unwrap();
    let mut c = Client::new(server.connect());
    assert_eq!(c.get("counter:0"), Some("46".to_owned()));
    assert_eq!(c.get("key:0"), Some("again".to_owned()));
}

/// One write of the load, as the model needs it.
#[derive(Debug, Clone)]
enum Op {
    Set(usize, String),
    Del(usize),
    Incr(usize),
    /// Two keys, usually of different shards, in one command.
    Mset(usize, usize, String),
}

impl Op {
    fn request(&self, key: &dyn Fn(usize) -> String) -> Vec<u8> {
        match self {
            Self::Set(k, value) => request(&[b"SET", key(*k).as_bytes(), value.as_bytes()]),
            Self::Del(k) => request(&[b"DEL", key(*k).as_bytes()]),
            Self::Incr(k) => request(&[b"INCR", key(*k).as_bytes()]),
            Self::Mset(a, b, value) => request(&[
                b"MSET",
                key(*a).as_bytes(),
                value.as_bytes(),
                key(*b).as_bytes(),
                value.as_bytes(),
            ]),
        }
    }

    /// What the write does to key `k`, whose value is `before`; `None` if
    /// it does not touch the key.
    fn effect(&self, k: usize, before: &Option<String>) -> Option<Option<String>> {
        match self {
            Self::Set(key, value) if *key == k => Some(Some(value.clone())),
            Self::Del(key) if *key == k => Some(None),
            Self::Incr(key) if *key == k => {
                let n: i64 = before.as_deref().map_or(0, |n| n.parse().unwrap());
                Some(Some((n + 1).to_string()))
            }
            Self::Mset(a, b, value) if *a == k || *b == k => Some(Some(value.clone())),
            _ => None,
        }
    }
}

/// Keys of one client of the load. The first few are counters.
const LOAD_KEYS: usize = 24;
const LOAD_COUNTERS: usize = 4;

/// The keys of one client as the server acknowledged them, and the writes
/// it sent after the last one that was acknowledged.
struct Load {
    id: usize,
    acknowledged: Vec<Option<String>>,
    unanswered: Vec<Op>,
    sequence: u64,
    rng: Rng,
}

impl Load {
    fn key(&self) -> impl Fn(usize) -> String + use<> {
        let id = self.id;
        move |k| format!("load:{id}:{k}")
    }

    fn next_op(&mut self) -> Op {
        self.sequence += 1;
        let value = format!("{}-{}", self.id, self.sequence);
        let plain = |rng: &mut Rng| rng.between(LOAD_COUNTERS, LOAD_KEYS - 1);
        match self.rng.below(10) {
            0..=4 => Op::Set(plain(&mut self.rng), value),
            5 => Op::Del(plain(&mut self.rng)),
            6 | 7 => Op::Incr(self.rng.below(LOAD_COUNTERS)),
            _ => Op::Mset(plain(&mut self.rng), plain(&mut self.rng), value),
        }
    }

    /// Sends pipelines of writes and reads their replies until the
    /// connection ends, which is when the server is killed.
    fn run(&mut self, stream: TcpStream, acknowledged: &AtomicU64) {
        let mut client = Client::new(stream);
        let key = self.key();
        loop {
            let ops: Vec<Op> = (0..self.rng.between(1, 16))
                .map(|_| self.next_op())
                .collect();
            let pipeline: Vec<u8> = ops.iter().flat_map(|op| op.request(&key)).collect();
            self.unanswered = ops;
            if client.stream.write_all(&pipeline).is_err() {
                return;
            }
            while !self.unanswered.is_empty() {
                match client.reply() {
                    Ok(Reply::Error(error)) => panic!("a write was refused: {error}"),
                    Ok(_) => {}
                    Err(_) => return,
                }
                let op = self.unanswered.remove(0);
                for (k, value) in self.acknowledged.iter_mut().enumerate() {
                    if let Some(after) = op.effect(k, value) {
                        *value = after;
                    }
                }
                acknowledged.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Compares the keys with what a restarted server holds: for each key
    /// the value that was acknowledged, or what one of the writes that
    /// were sent and not answered made of it. Those may have reached the
    /// log or not, each shard up to a point of its own. Then the model
    /// goes on from what the server holds.
    fn verify(&mut self, client: &mut Client) {
        let key = self.key();
        for k in 0..LOAD_KEYS {
            let mut possible = vec![self.acknowledged[k].clone()];
            for op in &self.unanswered {
                if let Some(after) = op.effect(k, possible.last().unwrap()) {
                    possible.push(after);
                }
            }
            let found = client.get(&key(k));
            assert!(
                possible.contains(&found),
                "{} is {found:?} after the restart; acknowledged: {:?}, then not answered: {:?}",
                key(k),
                self.acknowledged[k],
                &possible[1..],
            );
            self.acknowledged[k] = found;
        }
        self.unanswered.clear();
    }
}

#[test]
fn acknowledged_writes_survive_a_kill_under_load() {
    killed_under_load("kill", "always", 6);
}

/// Without a sync per write, what was answered is in the file all the
/// same when the process is killed: only the machine going down loses it,
/// which this test cannot do.
#[test]
fn acknowledged_writes_survive_a_kill_under_load_without_syncs() {
    killed_under_load("kill-never", "never", 4);
}

/// Writes from several connections, the server killed in the middle of
/// them and started again `rounds` times: every write that was answered
/// is there afterwards.
fn killed_under_load(name: &str, sync: &str, rounds: usize) {
    const CLIENTS: usize = 6;
    let dir = TempDir::new(name);
    let threads = 4;
    let mut loads: Vec<Load> = (0..CLIENTS)
        .map(|id| Load {
            id,
            acknowledged: vec![None; LOAD_KEYS],
            unanswered: Vec::new(),
            sequence: 0,
            rng: Rng::new(id as u64 + 1),
        })
        .collect();
    let acknowledged = Arc::new(AtomicU64::new(0));

    for round in 0..rounds {
        let Some(server) = start_syncing(dir.path(), threads, sync) else {
            return;
        };
        // What the last round left: everything acknowledged is there.
        let mut control = Client::new(server.connect());
        for load in &mut loads {
            load.verify(&mut control);
        }

        let before = acknowledged.load(Ordering::Relaxed);
        let clients: Vec<_> = loads
            .drain(..)
            .map(|mut load| {
                let stream = server.connect();
                let acknowledged = Arc::clone(&acknowledged);
                thread::spawn(move || {
                    load.run(stream, &acknowledged);
                    load
                })
            })
            .collect();
        // Killed in the middle of the writes, at another moment each time.
        let deadline = Instant::now() + 6 * IO_TIMEOUT;
        while acknowledged.load(Ordering::Relaxed) < before + 2_000 {
            assert!(Instant::now() < deadline, "the load does not get on");
            thread::sleep(Duration::from_millis(1));
        }
        thread::sleep(Duration::from_millis(7 * round as u64));
        server.stop(libc::SIGKILL);
        loads = clients
            .into_iter()
            .map(|client| client.join().unwrap())
            .collect();
    }

    let server = start_syncing(dir.path(), threads, sync).unwrap();
    let mut control = Client::new(server.connect());
    for load in &mut loads {
        load.verify(&mut control);
    }
    let total = acknowledged.load(Ordering::Relaxed);
    eprintln!("--wal-sync {sync}: {total} writes acknowledged over {rounds} kills");
    assert!(total >= 2_000 * rounds as u64);
}

/// The one log file of the only shard of a node with one thread.
fn log_file(dir: &Path) -> PathBuf {
    let shard = dir.join("shard-0");
    let mut logs: Vec<PathBuf> = fs::read_dir(&shard)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
        .collect();
    assert_eq!(logs.len(), 1, "one segment in {}", shard.display());
    logs.pop().unwrap()
}

/// Where the records of a log file begin, and where the last one ends.
fn record_bounds(log: &[u8]) -> Vec<usize> {
    let (_, mut scanner) = Scanner::new(log).expect("the header of the log");
    let mut bounds = Vec::new();
    while let Some(record) = scanner.next_record() {
        bounds.push(record.offset);
    }
    bounds.push(scanner.valid_len());
    bounds
}

/// A data directory like `from`, whose log holds the first `cut` bytes of
/// `log`, followed by `zeros` zero bytes.
fn with_log_cut(from: &Path, log: &[u8], cut: usize, zeros: usize, name: &str) -> TempDir {
    let dir = TempDir::new(name);
    fs::copy(from.join("node.meta"), dir.path().join("node.meta")).unwrap();
    let file = log_file(from);
    fs::create_dir(dir.path().join("shard-0")).unwrap();
    let mut bytes = log[..cut].to_vec();
    bytes.resize(cut + zeros, 0);
    fs::write(
        dir.path().join("shard-0").join(file.file_name().unwrap()),
        bytes,
    )
    .unwrap();
    dir
}

#[test]
fn a_log_cut_in_its_last_record_loses_only_that_write() {
    const WRITES: usize = 12;
    let dir = TempDir::new("cut");
    let Some(server) = start(dir.path(), 1) else {
        return;
    };
    let mut c = Client::new(server.connect());
    let value = |i: usize| format!("the-value-of-write-{i:04}");
    for i in 0..WRITES {
        // One at a time, each answered: a log entry of its own.
        let key = format!("cut:{i}");
        assert_eq!(
            c.call(&[b"SET", key.as_bytes(), value(i).as_bytes()]),
            Reply::Simple("OK".to_owned())
        );
    }
    drop(c);
    server.stop(libc::SIGKILL);

    let log = fs::read(log_file(dir.path())).unwrap();
    let bounds = record_bounds(&log);
    let end = *bounds.last().unwrap();
    // The record of the last write: the last one that holds its value.
    let last_value = value(WRITES - 1);
    let holds = |from: usize, to: usize| {
        log[from..to]
            .windows(last_value.len())
            .any(|window| window == last_value.as_bytes())
    };
    let at = (0..bounds.len() - 1)
        .rfind(|&at| holds(bounds[at], bounds[at + 1]))
        .expect("a record with the last write");
    let (record, record_end) = (bounds[at], bounds[at + 1]);
    assert!(
        !holds(0, record),
        "the last write is in one record, and no other write with it"
    );
    eprintln!(
        "the record of the last write: bytes {record} to {record_end} of {end}, {} records",
        bounds.len() - 1
    );

    // The server on a copy of the directory with the log cut at `cut`:
    // every write whose record is whole is there, and the server goes on.
    let check = |cut: usize, zeros: usize| {
        let whole = if cut >= record_end {
            WRITES
        } else {
            WRITES - 1
        };
        let copy = with_log_cut(dir.path(), &log, cut, zeros, "cut-copy");
        let context = format!("log cut at {cut} of {end} with {zeros} zero bytes behind");
        let server = start(copy.path(), 1).unwrap_or_else(|| panic!("{context}"));
        let mut c = Client::new(server.connect());
        for i in 0..WRITES {
            let expected = (i < whole).then(|| value(i));
            assert_eq!(c.get(&format!("cut:{i}")), expected, "cut:{i}; {context}");
        }
        assert_eq!(
            c.call(&[b"SET", b"after", b"the cut"]),
            Reply::Simple("OK".to_owned()),
            "{context}"
        );
        drop(c);
        server.stop(libc::SIGKILL);
        // What was written behind the cut reads back.
        if cut % 16 == 0 {
            let server = start(copy.path(), 1).unwrap_or_else(|| panic!("{context}"));
            let mut c = Client::new(server.connect());
            assert_eq!(c.get("after"), Some("the cut".to_owned()), "{context}");
            assert_eq!(c.get("cut:0"), Some(value(0)), "{context}");
        }
    };

    // Every byte of the record of the last write: what a crash in the
    // middle of that write leaves, with the unwritten space of the file
    // behind it or with the file ending there.
    for cut in record..record_end {
        check(cut, if cut % 2 == 0 { 4096 } else { 0 });
    }
    // The records behind it say nothing a restart needs: cut anywhere in
    // them, the last write is there.
    for cut in record_end..=end {
        check(cut, if cut % 2 == 0 { 0 } else { 512 });
    }
}

/// A record in the middle of the log, behind which the log goes on with
/// records that were written after it was synced, cannot be what a crash
/// left of a write: the server does not cut the log there, it refuses to
/// start, says where the damage is, and leaves the files as they are.
#[test]
fn a_log_damaged_where_it_was_synced_is_refused() {
    let dir = TempDir::new("damaged");
    let Some(server) = start(dir.path(), 1) else {
        return;
    };
    let mut c = Client::new(server.connect());
    for i in 0..30 {
        let key = format!("key:{i}");
        assert_eq!(
            c.call(&[b"SET", key.as_bytes(), b"value"]),
            Reply::Simple("OK".to_owned())
        );
    }
    drop(c);
    server.stop(libc::SIGKILL);

    let file = log_file(dir.path());
    let log = fs::read(&file).unwrap();
    let bounds = record_bounds(&log);
    assert!(bounds.len() > 20, "{} records", bounds.len() - 1);
    // A record in the middle; a byte of it, not of the place where it
    // begins.
    let record = bounds.len() / 2;
    let (from, to) = (bounds[record], bounds[record + 1]);
    let mut damaged = log.clone();
    damaged[(from + to) / 2] ^= 0x40;
    fs::write(&file, &damaged).unwrap();

    let exit = run_node(dir.path(), &["--threads", "1"]);
    assert_eq!(exit.code, Some(1), "{}", exit.stderr);
    for expected in [
        "cannot open shard 0 from its log".to_owned(),
        file.display().to_string(),
        format!("offset {from}"),
        "an operator has to look at the files".to_owned(),
    ] {
        assert!(
            exit.stderr.contains(&expected),
            "no '{expected}' in: {}",
            exit.stderr
        );
    }
    assert!(
        fs::read(&file).unwrap() == damaged,
        "a refused start leaves the log as it is"
    );

    // With the bytes as they were, the node starts and has everything.
    fs::write(&file, &log).unwrap();
    let server = start(dir.path(), 1).unwrap();
    let mut c = Client::new(server.connect());
    assert_eq!(c.integer(&[b"DBSIZE"]), 30);
}

#[test]
fn a_log_that_cannot_be_written_stops_the_server() {
    let dir = TempDir::new("failing-log");
    let mut command = Command::new(env!("CARGO_BIN_EXE_shardcoredb"));
    command
        .args(["--port", "0", "--threads", "2"])
        .args(node_args(dir.path()))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // The limit set below makes the kernel send this signal with every
    // write it refuses; an ignored signal stays ignored in the server.
    // SAFETY: `signal` is async-signal-safe, and nothing else runs between
    // the fork and the exec.
    unsafe {
        command.pre_exec(|| {
            libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
            Ok(())
        });
    }
    let mut child = command.spawn().expect("start the server");
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    if line.is_empty() {
        // No io_uring here; `Server::start` says whether that is a failure.
        let _ = child.wait();
        assert!(start(dir.path(), 2).is_none());
        return;
    }
    let addr = line.trim().rsplit(' ').next().unwrap();
    let connect = || {
        let stream = TcpStream::connect(addr).unwrap();
        stream.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
        stream
    };
    let mut c = connect();
    for i in 0..50 {
        let key = format!("kept:{i}").into_bytes();
        roundtrip(&mut c, &[b"SET", &key, b"value"], b"+OK\r\n");
    }

    // From now on no file of the server may grow or be written beyond
    // its first byte: every write of a log fails.
    let limit = libc::rlimit {
        rlim_cur: 1,
        rlim_max: 1,
    };
    // SAFETY: the limit is a valid value that outlives the call, and no
    // old value is asked for.
    let set = unsafe {
        libc::prlimit(
            child.id() as libc::pid_t,
            libc::RLIMIT_FSIZE,
            &limit,
            std::ptr::null_mut(),
        )
    };
    assert_eq!(set, 0, "limit the file size of the server");

    // A write is not answered: its connection ends with the server.
    for i in 0..4 {
        let key = format!("refused:{i}").into_bytes();
        let _ = c.write_all(&request(&[b"SET", &key, b"value"]));
    }
    let mut rest = Vec::new();
    let _ = c.read_to_end(&mut rest);
    assert_eq!(String::from_utf8_lossy(&rest), "", "nothing was answered");

    let exit = wait(child);
    assert_eq!(exit.code, Some(1), "{}", exit.stderr);
    assert!(
        exit.stderr.contains("the write-ahead log of shard")
            && exit.stderr.contains("cannot be written")
            && exit.stderr.contains("File too large"),
        "{}",
        exit.stderr
    );

    // Started again, without the limit: what was answered is there.
    let server = start(dir.path(), 2).unwrap();
    let mut c = Client::new(server.connect());
    for i in 0..50 {
        assert_eq!(c.get(&format!("kept:{i}")), Some("value".to_owned()));
    }
    for i in 0..4 {
        assert_eq!(c.get(&format!("refused:{i}")), None);
    }
}

#[test]
fn a_data_directory_of_other_settings_is_refused() {
    let dir = TempDir::new("mismatch");
    let Some(server) = start(dir.path(), 2) else {
        return;
    };
    let mut c = Client::new(server.connect());
    assert_eq!(
        c.call(&[b"SET", b"k", b"v"]),
        Reply::Simple("OK".to_owned())
    );
    drop(c);
    server.stop(libc::SIGTERM);
    let files = |dir: &Path| {
        let mut names = HashMap::new();
        for sub in ["", "shard-0", "shard-1"] {
            for entry in fs::read_dir(dir.join(sub)).unwrap() {
                let entry = entry.unwrap();
                let meta = entry.metadata().unwrap();
                // The lock file holds the process id of the last server that took it.
                if meta.is_file() && entry.file_name() != "LOCK" {
                    names.insert(entry.path(), fs::read(entry.path()).unwrap());
                }
            }
        }
        names
    };
    let before = files(dir.path());

    let exit = run_node(dir.path(), &["--threads", "3"]);
    assert_eq!(exit.code, Some(1), "{}", exit.stderr);
    assert!(
        exit.stderr
            .contains("--threads is 3 for this start and 2 in the file"),
        "{}",
        exit.stderr
    );
    // Later options win: another cluster, another node.
    let exit = run_node(dir.path(), &["--threads", "2", "--cluster-id", "2"]);
    assert_eq!(exit.code, Some(1), "{}", exit.stderr);
    assert!(
        exit.stderr
            .contains("--cluster-id is 2 for this start and 1 in the file"),
        "{}",
        exit.stderr
    );
    let other = [
        "--threads",
        "2",
        "--peers",
        "2=127.0.0.1:1",
        "--node-id",
        "2",
    ];
    let exit = run_node(dir.path(), &other);
    assert_eq!(exit.code, Some(1), "{}", exit.stderr);
    assert!(
        exit.stderr
            .contains("--node-id is 2 for this start and 1 in the file"),
        "{}",
        exit.stderr
    );
    assert!(
        files(dir.path()) == before,
        "a refused start changes nothing"
    );

    let server = start(dir.path(), 2).unwrap();
    let mut c = Client::new(server.connect());
    assert_eq!(c.get("k"), Some("v".to_owned()));
}

#[test]
fn what_a_single_node_does_not_do_yet_is_refused() {
    let dir = TempDir::new("refused");
    let data = dir.path().join("data");
    let run = |more: &[&str]| run_node(&data, more);

    let exit = run(&["--wal-sync", "interval:10"]);
    assert_eq!(exit.code, Some(1), "{}", exit.stderr);
    assert!(
        exit.stderr
            .contains("--wal-sync: 'interval' is not available yet"),
        "{}",
        exit.stderr
    );
    assert!(!data.exists(), "a refused start writes nothing");

    let Some(server) = start(&data, 2) else {
        return;
    };
    let mut c = Client::new(server.connect());
    assert_eq!(
        c.call(&[b"SET", b"k", b"v"]),
        Reply::Simple("OK".to_owned())
    );
    // A request that does not fit into a log entry.
    let long = vec![b'x'; 4 << 20];
    match c.call(&[b"SET", b"long", &long]) {
        Reply::Error(error) => {
            assert!(error.contains("too long to be replicated"), "{error}");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(c.get("k"), Some("v".to_owned()));
    assert_eq!(c.get("long"), None);
}

/// `DBSIZE`, `INFO` and `DEBUG KEYS` name no key and read the stores all
/// the same, and `EXISTS` and `MGET` read every shard: each is answered
/// with the writes that were sent before it in the same pipeline, which
/// wait for the log when it arrives.
#[test]
fn a_command_on_the_whole_server_sees_the_writes_before_it_in_its_pipeline() {
    const THREADS: usize = 4;
    const KEYS: usize = 200;
    let dir = TempDir::new("server-wide");
    let Some(server) = start(&dir.path().join("data"), THREADS) else {
        return;
    };
    let mut c = Client::new(server.connect());
    let core = c.integer(&[b"DEBUG", b"CORE"]) as usize;
    let (mut total, mut own) = (0, 0);
    for round in 0..20 {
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
        let here = |key: &&String| shard_of(key.as_bytes(), THREADS) == core;
        own += keys.iter().filter(here).count() as i64;

        for _ in &keys {
            assert_eq!(c.reply().unwrap(), Reply::Simple("OK".to_owned()));
        }
        assert_eq!(c.reply().unwrap(), Reply::Integer(total), "DBSIZE");
        let Reply::Bulk(Some(keyspace)) = c.reply().unwrap() else {
            panic!("INFO is answered with text");
        };
        let keyspace = String::from_utf8(keyspace).unwrap();
        let line = format!("db0:keys={total},");
        assert!(keyspace.contains(&line), "INFO keyspace: {keyspace}");
        assert_eq!(c.reply().unwrap(), Reply::Integer(own), "DEBUG KEYS");
        assert_eq!(c.reply().unwrap(), Reply::Integer(KEYS as i64), "EXISTS");
        assert_eq!(c.line().unwrap(), format!("*{KEYS}"), "MGET");
        for _ in &keys {
            assert_eq!(c.reply().unwrap(), Reply::Bulk(Some(b"v".to_vec())));
        }
    }
}
