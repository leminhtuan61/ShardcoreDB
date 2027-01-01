//! Integration tests of snapshots: `BGSAVE` and `SAVE` while clients write,
//! loading at startup with the same and with another number of threads, a
//! server killed while saving, and damaged files.
//!
//! Like `server.rs`, these start the real server binary; see
//! `common::process` for when they are skipped.
#![cfg(target_os = "linux")]

mod common;

use std::ffi::CString;
use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::process::{IO_TIMEOUT, Server, try_info_text};
use common::script::{Rng, request};
use shardcoredb::dispatch::shard_of;
use shardcoredb::snapshot::{MANIFEST_NAME, Manifest, shard_file_name};

/// A directory of its own for one test, removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let path = std::env::temp_dir().join(format!(
            "scdb-snapshot-test-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn arg(&self) -> &str {
        self.0.to_str().unwrap()
    }

    /// Names of the files in the directory, sorted.
    fn files(&self) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(&self.0)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    /// The files a complete snapshot of this generation and number of
    /// shards consists of, sorted.
    fn expected_files(generation: u64, shards: usize) -> Vec<String> {
        let mut names: Vec<String> = (0..shards)
            .map(|shard| shard_file_name(generation, shard))
            .collect();
        names.push(MANIFEST_NAME.to_owned());
        names.sort();
        names
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn start(threads: usize, dir: &TempDir) -> Option<Server> {
    Server::start(&[
        "--threads",
        &threads.to_string(),
        "--snapshot-dir",
        dir.arg(),
    ])
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<Reply>),
}

impl Reply {
    fn integer(&self) -> i64 {
        match self {
            Self::Integer(value) => *value,
            other => panic!("expected an integer, got {other:?}"),
        }
    }

    fn text(&self) -> String {
        match self {
            Self::Bulk(Some(bytes)) => String::from_utf8(bytes.clone()).unwrap(),
            other => panic!("expected a bulk string, got {other:?}"),
        }
    }

    fn array(&self) -> &[Reply] {
        match self {
            Self::Array(replies) => replies,
            other => panic!("expected an array, got {other:?}"),
        }
    }
}

/// How many times [`IO_TIMEOUT`] a client waits for the next bytes. Some
/// replies come only when the disk has taken a whole snapshot, 90 MB in some
/// tests, and that is up to the machine. A reply that never comes is found
/// all the same.
const PATIENCE: u32 = 6;

/// The server as somebody sees it who waits for it: says what it is doing
/// when that takes long.
#[derive(Clone, Copy)]
struct Watched {
    pid: u32,
    addr: SocketAddr,
}

impl Watched {
    fn new(server: &Server, stream: &TcpStream) -> Self {
        Self {
            pid: server.pid(),
            addr: stream.peer_addr().unwrap(),
        }
    }

    /// Reads from `stream`, whose time limit is [`IO_TIMEOUT`], for
    /// [`PATIENCE`] times as long, with a report each time it runs out.
    fn read(self, stream: &mut TcpStream, buf: &mut [u8]) -> std::io::Result<usize> {
        for waited in 1.. {
            match stream.read(buf) {
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    self.report(&format!("no reply for {:?}", waited * IO_TIMEOUT));
                    if waited == PATIENCE {
                        return Err(error);
                    }
                }
                result => return result,
            }
        }
        unreachable!("the last time is returned")
    }

    /// Fails with `what` once `deadline` has passed.
    #[track_caller]
    fn in_time(self, deadline: Instant, what: &str) {
        if Instant::now() >= deadline {
            self.report(what);
            panic!("{what}");
        }
    }

    /// Prints what tells a slow disk, a lack of processor time and a server
    /// that has stopped from each other: what each of its threads waits for
    /// (those that write its files are among them), what they get done in a
    /// second, and what the server says of its snapshot.
    fn report(self, what: &str) {
        let read = |path: String| fs::read_to_string(path).unwrap_or_else(|e| format!("({e})"));
        let line = |text: &str, name: &str| {
            let found = text.lines().find(|line| line.starts_with(name));
            let words = found.unwrap_or("(unknown)").split_whitespace();
            words.collect::<Vec<_>>().join(" ")
        };
        let process = format!("/proc/{}", self.pid);
        // What the server has handed to the page cache, and what of that and
        // of everybody else's is not on the disk yet.
        let written = || {
            let memory = read("/proc/meminfo".to_owned());
            format!(
                "{}; on the whole machine {}, {}",
                line(&read(format!("{process}/io")), "write_bytes"),
                line(&memory, "Dirty:"),
                line(&memory, "Writeback:")
            )
        };
        // Nanoseconds a thread has run, and has waited for a processor.
        let times = |task: &Path| {
            let text = read(format!("{}/schedstat", task.display()));
            let mut fields = text.split(' ').map(|field| field.parse().unwrap_or(0));
            [fields.next().unwrap_or(0), fields.next().unwrap_or(0u64)]
        };
        let tasks: Vec<PathBuf> = fs::read_dir(format!("{process}/task"))
            .map(|tasks| tasks.flatten().map(|task| task.path()).collect())
            .unwrap_or_default();

        let bytes = written();
        let threads: Vec<_> = tasks
            .iter()
            .map(|task| {
                let of = |name: &str| read(format!("{}/{name}", task.display()));
                let state = line(&of("status"), "State:");
                let name = of("comm").trim().to_owned();
                (format!("{name}: {state}, in {}", of("wchan")), times(task))
            })
            .collect();
        thread::sleep(Duration::from_secs(1));
        let mut report = format!("{what}. The server, process {}:\n", self.pid);
        for (task, (thread, before)) in tasks.iter().zip(threads) {
            let after = times(task);
            let [ran, waited] = [0, 1].map(|i| after[i].saturating_sub(before[i]) / 1_000_000);
            report += &format!(
                "  {thread}; in a second it ran {ran} ms and waited {waited} ms for a processor\n"
            );
        }
        report += &format!("  {bytes}\n  a second later {}\n", written());
        report += &format!("  load {}\n", read("/proc/loadavg".to_owned()).trim());
        let limit = Duration::from_secs(5);
        let said = TcpStream::connect_timeout(&self.addr, limit).and_then(|mut stream| {
            stream.set_read_timeout(Some(limit))?;
            stream.set_write_timeout(Some(limit))?;
            try_info_text(&mut stream, "persistence")
        });
        report += &match said {
            Ok(text) => text.replace("\r\n", "\n"),
            Err(error) => format!("  INFO on a new connection: {error}\n"),
        };
        eprintln!("{}", report.trim_end());
    }
}

/// A connection that reads replies one at a time.
struct Client {
    server: Watched,
    stream: TcpStream,
    buf: Vec<u8>,
    at: usize,
}

impl Client {
    fn new(server: &Server) -> Self {
        let stream = server.connect();
        // Whoever writes for that long waits for replies as well, and it is
        // the reader that reports.
        stream
            .set_write_timeout(Some(PATIENCE * IO_TIMEOUT))
            .unwrap();
        Self {
            server: Watched::new(server, &stream),
            stream,
            buf: Vec::new(),
            at: 0,
        }
    }

    fn fill(&mut self) {
        let mut chunk = [0u8; 64 * 1024];
        let read = self.server.read(&mut self.stream, &mut chunk);
        let read = read.expect("read a reply");
        assert!(read > 0, "the server closed the connection");
        self.buf.extend_from_slice(&chunk[..read]);
    }

    fn line(&mut self) -> String {
        loop {
            if let Some(end) = self.buf[self.at..].windows(2).position(|w| w == b"\r\n") {
                let line = String::from_utf8(self.buf[self.at..self.at + end].to_vec()).unwrap();
                self.at += end + 2;
                return line;
            }
            self.fill();
        }
    }

    fn reply(&mut self) -> Reply {
        let line = self.line();
        let (kind, rest) = line.split_at(1);
        let reply = match kind {
            "+" => Reply::Simple(rest.to_owned()),
            "-" => Reply::Error(rest.to_owned()),
            ":" => Reply::Integer(rest.parse().unwrap()),
            "$" if rest == "-1" => Reply::Bulk(None),
            "$" => {
                let len: usize = rest.parse().unwrap();
                while self.buf.len() < self.at + len + 2 {
                    self.fill();
                }
                let bytes = self.buf[self.at..self.at + len].to_vec();
                self.at += len + 2;
                Reply::Bulk(Some(bytes))
            }
            "*" => Reply::Array((0..rest.parse().unwrap()).map(|_| self.reply()).collect()),
            _ => panic!("unexpected reply {line:?}"),
        };
        if self.at == self.buf.len() {
            self.buf.clear();
            self.at = 0;
        }
        reply
    }

    fn command(&mut self, args: &[&[u8]]) -> Reply {
        self.stream.write_all(&request(args)).unwrap();
        self.reply()
    }

    /// Sends `requests` (`count` of them, encoded) as one pipeline and
    /// reads all replies. The requests are written by another thread, so
    /// that neither side can block the other.
    fn pipeline(&mut self, requests: Vec<u8>, count: usize) -> Vec<Reply> {
        let mut writer = self.stream.try_clone().unwrap();
        let writing = thread::spawn(move || writer.write_all(&requests).unwrap());
        let replies = (0..count).map(|_| self.reply()).collect();
        writing.join().unwrap();
        replies
    }

    /// One line of an `INFO` section, as `name:value`.
    fn info(&mut self, section: &str, name: &str) -> String {
        let text = self.command(&[b"INFO", section.as_bytes()]).text();
        text.split("\r\n")
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
            .unwrap_or_else(|| panic!("no {name} in INFO {section}: {text:?}"))
            .to_owned()
    }

    /// Waits until no snapshot is in progress and returns the generation of
    /// the current snapshot.
    fn wait_for_save(&mut self) -> u64 {
        let deadline = Instant::now() + 3 * IO_TIMEOUT;
        while self.info("persistence", "rdb_bgsave_in_progress") != "0" {
            self.server.in_time(deadline, "the snapshot does not end");
            thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(self.info("persistence", "rdb_last_bgsave_status"), "ok");
        self.info("persistence", "snapshot_generation")
            .parse()
            .unwrap()
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// What a client can see of a key: its value and whether it has a time
/// limit; `None` if it does not exist.
type Seen = Option<(Vec<u8>, bool)>;

/// Reads `keys` back: the value and whether the key has a time limit.
fn read_back(client: &mut Client, keys: &[Vec<u8>]) -> Vec<Seen> {
    let mut seen = Vec::with_capacity(keys.len());
    for chunk in keys.chunks(500) {
        let mut requests = Vec::new();
        for key in chunk {
            requests.extend(request(&[b"GET", key]));
            requests.extend(request(&[b"PTTL", key]));
        }
        let replies = client.pipeline(requests, 2 * chunk.len());
        for pair in replies.chunks(2) {
            let ttl = pair[1].integer();
            seen.push(match &pair[0] {
                Reply::Bulk(None) => {
                    assert_eq!(ttl, -2);
                    None
                }
                Reply::Bulk(Some(value)) => {
                    assert!(ttl == -1 || ttl > 0, "PTTL {ttl}");
                    Some((value.clone(), ttl > 0))
                }
                other => panic!("unexpected reply to GET: {other:?}"),
            });
        }
    }
    seen
}

/// The writes of one connection: a function of its number and the seed, so
/// that the test can replay them.
struct Writer {
    id: usize,
    keys: Vec<Vec<u8>>,
    ops: Vec<Op>,
}

#[derive(Clone, Copy)]
enum Op {
    /// `SET key <index of the op>`.
    Set(usize),
    /// The same with a deadline an hour away.
    SetLimited(usize),
    Del(usize),
    /// `PERSIST key`.
    Persist(usize),
}

impl Writer {
    fn new(id: usize, seed: u64, keys: usize, ops: usize) -> Self {
        let mut rng = Rng::new(seed << 8 | id as u64);
        Self {
            id,
            keys: (0..keys)
                .map(|key| format!("w{id}:{seed}:{key}").into_bytes())
                .collect(),
            ops: (0..ops)
                .map(|_| {
                    let key = rng.below(keys);
                    match rng.below(10) {
                        0..6 => Op::Set(key),
                        6..8 => Op::SetLimited(key),
                        8 => Op::Del(key),
                        _ => Op::Persist(key),
                    }
                })
                .collect(),
        }
    }

    fn encode(&self, index: usize, far_ms: u64, out: &mut Vec<u8>) {
        let value = index.to_string();
        match self.ops[index] {
            Op::Set(key) => out.extend(request(&[b"SET", &self.keys[key], value.as_bytes()])),
            Op::SetLimited(key) => out.extend(request(&[
                b"SET",
                &self.keys[key],
                value.as_bytes(),
                b"PXAT",
                far_ms.to_string().as_bytes(),
            ])),
            Op::Del(key) => out.extend(request(&[b"DEL", &self.keys[key]])),
            Op::Persist(key) => out.extend(request(&[b"PERSIST", &self.keys[key]])),
        }
    }

    /// Applies op `index` to `state` (one entry per key); returns the key.
    fn apply(&self, index: usize, state: &mut [Seen]) -> usize {
        let value = index.to_string().into_bytes();
        match self.ops[index] {
            Op::Set(key) => {
                state[key] = Some((value, false));
                key
            }
            Op::SetLimited(key) => {
                state[key] = Some((value, true));
                key
            }
            Op::Del(key) => {
                state[key] = None;
                key
            }
            Op::Persist(key) => {
                if let Some((_, limited)) = &mut state[key] {
                    *limited = false;
                }
                key
            }
        }
    }

    /// Sends all ops in pipelines of random size and checks that none
    /// fails. `progress` counts the ops that have been answered.
    fn run(&self, mut client: Client, far_ms: u64, progress: &AtomicUsize) {
        let mut rng = Rng::new(self.id as u64);
        let mut next = 0;
        while next < self.ops.len() {
            let count = rng.between(1, 60).min(self.ops.len() - next);
            let mut requests = Vec::new();
            for index in next..next + count {
                self.encode(index, far_ms, &mut requests);
            }
            for reply in client.pipeline(requests, count) {
                assert!(!matches!(reply, Reply::Error(_)), "{reply:?}");
            }
            progress.fetch_add(count, Ordering::Relaxed);
            next += count;
        }
    }

    /// Checks what a restarted server holds of this writer's keys (`seen`,
    /// one entry per key) against the writes: for every shard of the server
    /// that took the snapshot, the keys of that shard must be in the state
    /// they had after some prefix of the writes, the same prefix for all of
    /// them. Returns, per shard, the length of one such prefix.
    fn check(&self, seen: &[Seen], shards: usize, context: &str) -> Vec<usize> {
        let shard: Vec<usize> = self.keys.iter().map(|key| shard_of(key, shards)).collect();
        let mut state: Vec<Seen> = vec![None; self.keys.len()];
        // Per shard: how many of its keys differ from what was loaded.
        let mut differing = vec![0usize; shards];
        for (key, seen) in seen.iter().enumerate() {
            differing[shard[key]] += usize::from(seen.is_some());
        }
        let mut prefix: Vec<Option<usize>> = differing
            .iter()
            .map(|&differing| (differing == 0).then_some(0))
            .collect();
        for index in 0..self.ops.len() {
            let key = self.ops[index].key();
            let before = state[key] != seen[key];
            self.apply(index, &mut state);
            let after = state[key] != seen[key];
            let count = &mut differing[shard[key]];
            *count = *count + usize::from(after) - usize::from(before);
            if *count == 0 && prefix[shard[key]].is_none() {
                prefix[shard[key]] = Some(index + 1);
            }
        }
        prefix
            .into_iter()
            .enumerate()
            .map(|(shard, prefix)| {
                prefix.unwrap_or_else(|| {
                    panic!(
                        "{context}: the keys of writer {} in shard {shard} are in a state they \
                         never had together",
                        self.id
                    )
                })
            })
            .collect()
    }
}

impl Op {
    fn key(self) -> usize {
        match self {
            Self::Set(key) | Self::SetLimited(key) | Self::Del(key) | Self::Persist(key) => key,
        }
    }
}

/// Several connections write while one of them asks for a snapshot; the
/// server is then stopped and started again with `restart_threads` threads,
/// and what it holds is compared with what was written. With `filler`, the
/// store holds that many more keys, which nobody changes, so that the walk
/// of the snapshot takes a while and the writers change many keys before it
/// gets to them.
fn snapshot_while_writing(threads: usize, restart_threads: usize, seed: u64, filler: usize) {
    const WRITERS: usize = 4;
    const KEYS: usize = 250;
    const OPS: usize = 6_000;
    /// Keys of the connection that asks for the snapshot.
    const MARKS: usize = 300;

    let context = format!("{threads} threads, restarted with {restart_threads}, seed {seed}");
    let dir = TempDir::new("writes");
    let Some(server) = start(threads, &dir) else {
        return;
    };
    let far_ms = unix_ms() + 3_600_000;
    let started_s = unix_ms() / 1000;

    let writers: Vec<Writer> = (0..WRITERS)
        .map(|id| Writer::new(id, seed, KEYS, OPS))
        .collect();
    let mut control = Client::new(&server);
    assert_eq!(control.info("persistence", "snapshot_enabled"), "1");
    assert_eq!(control.info("persistence", "snapshot_generation"), "0");
    assert!(control.command(&[b"LASTSAVE"]).integer() >= started_s as i64 - 1);
    fill(&mut control, filler, "filler", 40);

    let progress = AtomicUsize::new(0);
    thread::scope(|scope| {
        for writer in &writers {
            let client = Client::new(&server);
            let progress = &progress;
            scope.spawn(move || writer.run(client, far_ms, progress));
        }

        // In the middle of that (once the writers have got somewhere, how
        // far depends on the seed), one connection writes its own keys,
        // asks for a snapshot, and goes on writing, all in one pipeline.
        // The snapshot must hold exactly what it wrote before `BGSAVE`.
        let enough = WRITERS * OPS * (1 + seed as usize % 4) / 10;
        while progress.load(Ordering::Relaxed) < enough {
            thread::sleep(Duration::from_micros(200));
        }
        let mark = |index: usize| format!("mark:{seed}:{index}").into_bytes();
        let mut requests = Vec::new();
        let mut count = 0;
        for index in 0..MARKS {
            requests.extend(request(&[b"SET", &mark(index), b"before"]));
            count += 1;
        }
        // Keys that run out of time before the server is restarted.
        for index in 0..50 {
            let key = format!("brief:{seed}:{index}").into_bytes();
            requests.extend(request(&[b"SET", &key, b"soon gone", b"PX", b"30"]));
            count += 1;
        }
        requests.extend(request(&[b"BGSAVE"]));
        requests.extend(request(&[b"BGSAVE"]));
        requests.extend(request(&[b"SAVE"]));
        for index in 0..MARKS {
            match index % 3 {
                0 => requests.extend(request(&[b"SET", &mark(index), b"after"])),
                1 => requests.extend(request(&[b"DEL", &mark(index)])),
                _ => requests.extend(request(&[b"EXPIRE", &mark(index), b"1000"])),
            }
            requests.extend(request(&[b"SET", &mark(MARKS + index), b"after"]));
        }
        let replies = control.pipeline(requests, count + 3 + 2 * MARKS);
        assert_eq!(
            replies[count],
            Reply::Simple("Background saving started".to_owned()),
            "{context}"
        );
        // A second snapshot cannot be started while one is being taken.
        let busy = Reply::Error("ERR Background save already in progress".to_owned());
        assert_eq!(
            replies[count + 1..count + 3],
            [busy.clone(), busy],
            "{context}"
        );
        assert!(
            replies
                .iter()
                .enumerate()
                .all(|(index, reply)| (count + 1..count + 3).contains(&index)
                    || !matches!(reply, Reply::Error(_))),
            "{context}"
        );
    });

    assert_eq!(control.wait_for_save(), 1, "{context}");
    assert!(control.command(&[b"LASTSAVE"]).integer() >= started_s as i64);
    assert_eq!(
        dir.files(),
        TempDir::expected_files(1, threads),
        "{context}"
    );
    let manifest = Manifest::read(&dir.0).unwrap().unwrap();
    assert_eq!((manifest.generation, manifest.shards()), (1, threads));
    if filler > 0 {
        // The writes after `BGSAVE` changed keys the walk had not reached
        // yet: they were copied one by one ahead of the change.
        let copied: u64 = control
            .info("persistence", "snapshot_copied_keys")
            .parse()
            .unwrap();
        assert!(copied > 0, "{context}: no key was copied ahead of a change");
    }
    drop(control);
    assert!(server.stop(libc::SIGTERM).success());

    // The keys with 30 ms to live are in the snapshot, since they were
    // live when it was taken; by now they have expired and are not loaded.
    thread::sleep(Duration::from_millis(40));
    let server = start(restart_threads, &dir).expect("io_uring was available a moment ago");
    let mut client = Client::new(&server);
    assert_values(&mut client, filler, "filler", &context);
    let mut expected_keys = filler;

    let marks: Vec<Vec<u8>> = (0..2 * MARKS)
        .map(|index| format!("mark:{seed}:{index}").into_bytes())
        .collect();
    for (index, seen) in read_back(&mut client, &marks).into_iter().enumerate() {
        let expected = (index < MARKS).then(|| (b"before".to_vec(), false));
        assert_eq!(seen, expected, "{context}: mark {index}");
        expected_keys += usize::from(seen.is_some());
    }
    let brief: Vec<Vec<u8>> = (0..50)
        .map(|index| format!("brief:{seed}:{index}").into_bytes())
        .collect();
    assert!(read_back(&mut client, &brief).iter().all(Option::is_none));

    let mut cut_somewhere = false;
    for writer in &writers {
        let seen = read_back(&mut client, &writer.keys);
        expected_keys += seen.iter().flatten().count();
        let prefixes = writer.check(&seen, threads, &context);
        cut_somewhere |= prefixes.iter().any(|&prefix| prefix > 0 && prefix < OPS);
    }
    // The snapshot was taken while the writers were at it, not before or
    // after. (Whether every writer was caught in the act is up to timing.)
    assert!(
        cut_somewhere,
        "{context}: no writer was writing during the snapshot"
    );

    // Nothing else was loaded: no expired key, no key twice.
    assert_eq!(
        client.command(&[b"DBSIZE"]).integer(),
        expected_keys as i64,
        "{context}"
    );
    assert_eq!(
        client.info("keyspace", "db0").split(',').next(),
        Some(format!("keys={expected_keys}").as_str())
    );
    assert_eq!(client.info("persistence", "snapshot_generation"), "1");

    // The restarted server can take the next snapshot, which replaces the
    // one it loaded, whatever the number of shards of that one was.
    assert_eq!(client.command(&[b"SAVE"]), Reply::Simple("OK".to_owned()));
    assert_eq!(client.info("persistence", "snapshot_generation"), "2");
    assert_eq!(
        dir.files(),
        TempDir::expected_files(2, restart_threads),
        "{context}"
    );
    let manifest = Manifest::read(&dir.0).unwrap().unwrap();
    assert_eq!(manifest.records(), expected_keys as u64, "{context}");
}

#[test]
fn snapshot_while_writing_with_1_thread() {
    snapshot_while_writing(1, 1, 1, 0);
}

#[test]
fn snapshot_while_writing_with_2_threads() {
    snapshot_while_writing(2, 2, 2, 0);
}

#[test]
fn snapshot_while_writing_with_4_threads() {
    snapshot_while_writing(4, 4, 3, 0);
}

#[test]
fn snapshot_while_writing_with_more_threads_than_cores() {
    let cores = thread::available_parallelism().map_or(1, usize::from);
    snapshot_while_writing(2 * cores + 1, 2 * cores + 1, 4, 0);
}

/// Dozens of shards, each writing a file of its own, loaded by as many
/// threads and by a handful; see [`common::many_threads`].
#[test]
fn snapshot_while_writing_with_many_threads() {
    for (index, threads) in common::many_threads().into_iter().enumerate() {
        snapshot_while_writing(threads, threads, 20 + index as u64, 0);
        snapshot_while_writing(threads, 3, 40 + index as u64, 0);
    }
}

/// The same with a store large enough that the snapshot is still walking
/// while the writers change keys all over it.
#[test]
fn snapshot_while_writing_to_a_large_store() {
    snapshot_while_writing(1, 2, 9, 150_000);
    snapshot_while_writing(2, 1, 10, 150_000);
}

#[test]
fn snapshot_is_loaded_by_a_server_with_fewer_threads() {
    snapshot_while_writing(4, 2, 5, 0);
    snapshot_while_writing(3, 1, 6, 0);
}

#[test]
fn snapshot_is_loaded_by_a_server_with_more_threads() {
    snapshot_while_writing(1, 4, 7, 0);
    snapshot_while_writing(2, 5, 8, 0);
}

/// Writes `keys` keys with values of `value_len` bytes that start with
/// `tag`, through one connection.
fn fill(client: &mut Client, keys: usize, tag: &str, value_len: usize) {
    let mut value = tag.as_bytes().to_vec();
    value.resize(value_len, b'.');
    for chunk in (0..keys).collect::<Vec<_>>().chunks(2_000) {
        let mut requests = Vec::new();
        for key in chunk {
            requests.extend(request(&[b"SET", format!("key:{key}").as_bytes(), &value]));
        }
        let replies = client.pipeline(requests, chunk.len());
        assert!(
            replies
                .iter()
                .all(|reply| *reply == Reply::Simple("OK".to_owned()))
        );
    }
}

/// Asserts that every one of `keys` keys has a value starting with `tag`,
/// and that the store holds nothing else.
fn assert_filled(client: &mut Client, keys: usize, tag: &str, context: &str) {
    assert_values(client, keys, tag, context);
    assert_eq!(
        client.command(&[b"DBSIZE"]).integer(),
        keys as i64,
        "{context}"
    );
}

/// Asserts that every one of `keys` keys has a value starting with `tag`.
fn assert_values(client: &mut Client, keys: usize, tag: &str, context: &str) {
    for chunk in (0..keys).collect::<Vec<_>>().chunks(2_000) {
        let mut requests = Vec::new();
        for key in chunk {
            requests.extend(request(&[b"GET", format!("key:{key}").as_bytes()]));
        }
        for (key, reply) in chunk.iter().zip(client.pipeline(requests, chunk.len())) {
            match reply {
                Reply::Bulk(Some(value)) if value.starts_with(tag.as_bytes()) => {}
                other => panic!(
                    "{context}: key:{key} is {:?}, expected a value starting with {tag:?}",
                    match other {
                        Reply::Bulk(Some(value)) =>
                            String::from_utf8_lossy(&value[..value.len().min(20)]).into_owned(),
                        other => format!("{other:?}"),
                    }
                ),
            }
        }
    }
}

/// A server that is killed while it writes a snapshot leaves the previous
/// snapshot in place, and the next start loads that one.
#[test]
fn killed_while_saving_the_previous_snapshot_still_loads() {
    const KEYS: usize = 150_000;
    const THREADS: usize = 2;
    let dir = TempDir::new("killed");

    for attempt in 0.. {
        let Some(server) = start(THREADS, &dir) else {
            return;
        };
        let mut client = Client::new(&server);
        if attempt == 0 {
            fill(&mut client, KEYS, "first", 200);
            assert_eq!(client.command(&[b"SAVE"]), Reply::Simple("OK".to_owned()));
        } else {
            // A retry: start from the snapshot of the first attempt.
            assert_filled(&mut client, KEYS, "first", "before the retry");
        }
        let generation = Manifest::read(&dir.0).unwrap().unwrap().generation;
        assert_eq!(dir.files(), TempDir::expected_files(generation, THREADS));

        // Everything changes, a second snapshot is started, and the server
        // is killed before it can be complete.
        fill(&mut client, KEYS, "second", 200);
        assert_eq!(
            client.command(&[b"BGSAVE"]),
            Reply::Simple("Background saving started".to_owned())
        );
        // `BGSAVE` is answered before the first file of the snapshot
        // exists: wait until the snapshot is under way (or already over).
        let deadline = Instant::now() + IO_TIMEOUT;
        while dir.files().len() <= THREADS + 1
            && Manifest::read(&dir.0).unwrap().unwrap().generation == generation
        {
            assert!(
                Instant::now() < deadline,
                "the second snapshot was not started"
            );
            thread::sleep(Duration::from_millis(1));
        }
        let status = server.stop(libc::SIGKILL);
        assert!(!status.success());

        let manifest = Manifest::read(&dir.0).unwrap().unwrap();
        if manifest.generation != generation {
            // The snapshot was complete before the signal arrived. That
            // takes a remarkably fast disk; try again a few times.
            assert!(attempt < 5, "the server was never caught while saving");
            // The complete second snapshot is what the next attempt starts
            // from; bring it back to the first state.
            let server = start(THREADS, &dir).unwrap();
            let mut client = Client::new(&server);
            assert_filled(&mut client, KEYS, "second", "a snapshot that was complete");
            fill(&mut client, KEYS, "first", 200);
            assert_eq!(client.command(&[b"SAVE"]), Reply::Simple("OK".to_owned()));
            assert!(server.stop(libc::SIGTERM).success());
            continue;
        }
        // The files of the snapshot that was cut off are still there, next
        // to the complete one.
        let left = dir.files();
        assert!(
            left.len() > THREADS + 1,
            "nothing was left of the second snapshot: {left:?}"
        );

        let server = start(THREADS, &dir).unwrap();
        let mut client = Client::new(&server);
        assert_filled(&mut client, KEYS, "first", "after the kill");
        // What the killed server left behind is gone.
        assert_eq!(dir.files(), TempDir::expected_files(generation, THREADS));
        // And saving works again.
        assert_eq!(client.command(&[b"SAVE"]), Reply::Simple("OK".to_owned()));
        assert_eq!(
            dir.files(),
            TempDir::expected_files(generation + 1, THREADS)
        );
        return;
    }
}

/// Writes that arrive right behind a `BGSAVE` and touch the whole keyspace
/// each copy one key ahead of the change, not a part of the index. This
/// burst can copy keys faster than the disk takes them; the copies may then
/// pile up to the backlog limit, and only then do the writes wait for the
/// disk: the memory stays bounded. None of the writes leaks
/// into the snapshot.
///
/// How long all of it takes is up to the disk. A single reply is not: while
/// the writes wait, the watcher is served, and the writer gets the replies
/// to what has been executed after every block the disk takes, not after
/// all of them. So the time limit of the clients is one for a server that
/// makes no progress.
#[test]
fn heavy_writes_during_a_snapshot_copy_one_key_each() {
    const KEYS: usize = 120_000;
    let dir = TempDir::new("pressure");
    let Some(server) = start(1, &dir) else {
        return;
    };
    let mut client = Client::new(&server);
    fill(&mut client, KEYS, "before", 300);
    assert_eq!(client.info("persistence", "snapshot_copied_keys"), "0");
    assert_eq!(
        client.info("persistence", "snapshot_backpressure_waits"),
        "0"
    );
    let memory_before: u64 = client.info("memory", "used_memory").parse().unwrap();

    // `BGSAVE` and, in the same pipeline, an overwrite of every key in an
    // order that jumps all over the index.
    let mut requests = request(&[b"BGSAVE"]);
    let mut value = b"after".to_vec();
    value.resize(300, b'.');
    for index in 0..KEYS {
        let key = (index * 7_919) % KEYS;
        requests.extend(request(&[b"SET", format!("key:{key}").as_bytes(), &value]));
    }
    // While that is under way, another connection watches the memory.
    let peak = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let mut watcher = Client::new(&server);
            let mut peak = 0u64;
            loop {
                let memory: u64 = watcher.info("memory", "used_memory").parse().unwrap();
                peak = peak.max(memory);
                if watcher.info("persistence", "rdb_bgsave_in_progress") == "0"
                    && watcher.info("persistence", "snapshot_generation") == "1"
                {
                    return peak;
                }
            }
        });
        let replies = client.pipeline(requests, KEYS + 1);
        assert_eq!(
            replies[0],
            Reply::Simple("Background saving started".to_owned())
        );
        assert!(
            replies[1..]
                .iter()
                .all(|reply| *reply == Reply::Simple("OK".to_owned()))
        );
        watcher.join().unwrap()
    });
    assert_eq!(client.wait_for_save(), 1);
    let copied: u64 = client
        .info("persistence", "snapshot_copied_keys")
        .parse()
        .unwrap();
    let waits: u64 = client
        .info("persistence", "snapshot_backpressure_waits")
        .parse()
        .unwrap();
    let holds = client.info("persistence", "snapshot_write_holds");
    // The writes were held back, if at all, before they were executed: the
    // thread never waited for the disk with replies in its hands.
    assert_eq!(waits, 0, "{holds} times held back");
    // Every key is either walked or copied, never both. The first writes
    // came right behind `BGSAVE`, so some keys were copied. How many is not
    // for the test to say: the walk of a busy thread goes on by the clock,
    // so the longer the writes take, the more keys it gets to first.
    assert!(
        copied > 0 && copied <= KEYS as u64,
        "{copied} keys copied ahead of a change"
    );
    // Some 40 MB of copies against a backlog limit of 8 MiB (the store is
    // some 40 MB, a 32nd of which is less than the minimum). Whether the
    // writes had to wait depends on how fast the disk took the rest.
    assert!(memory_before > 30 << 20, "{memory_before}");
    println!(
        "used_memory: {memory_before} before the snapshot, {peak} at most during it; {copied} \
         keys copied, {holds} times held back"
    );
    // The backlog limit, the engine's buffer and a spare one.
    assert!(
        peak < memory_before + (14 << 20),
        "memory went from {memory_before} to {peak} bytes during the snapshot"
    );
    assert_filled(&mut client, KEYS, "after", "after the overwrite");
    drop(client);
    assert!(server.stop(libc::SIGTERM).success());

    let server = start(1, &dir).unwrap();
    let mut client = Client::new(&server);
    assert_filled(&mut client, KEYS, "before", "loaded from the snapshot");
}

/// Puts something else in the place of the file that `shard` is going to
/// write snapshot 1 to.
fn in_place_of_the_file(dir: &TempDir, shard: usize, make: impl FnOnce(&Path)) -> PathBuf {
    let path = dir.0.join(format!("{}.tmp", shard_file_name(1, shard)));
    make(&path);
    path
}

/// Makes the files of snapshot 1 FIFOs, which nobody reads: a disk that
/// stands still.
fn fifos_in_place_of_the_files(dir: &TempDir, shards: usize) -> Vec<PathBuf> {
    (0..shards)
        .map(|shard| {
            in_place_of_the_file(dir, shard, |path| {
                let path = CString::new(path.to_str().unwrap()).unwrap();
                // SAFETY: `path` is a string that ends with a NUL byte.
                assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
            })
        })
        .collect()
}

/// Waits for the end of a snapshot that fails, and takes one that does not.
fn fails_and_works_again(client: &mut Client) {
    let deadline = Instant::now() + 3 * IO_TIMEOUT;
    while client.info("persistence", "rdb_bgsave_in_progress") != "0" {
        client.server.in_time(deadline, "the snapshot does not end");
        thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(client.info("persistence", "rdb_last_bgsave_status"), "err");
    assert_eq!(client.command(&[b"SAVE"]), Reply::Simple("OK".to_owned()));
    assert_eq!(client.info("persistence", "rdb_last_bgsave_status"), "ok");
}

/// Overwrites the store while the disk takes nothing of the snapshot: every
/// shard writes to a FIFO, and nobody reads it. The writes fill the backlog and
/// have to wait. Everything else goes on: what has been executed is
/// answered, and all other connections read. Only when that has been seen
/// does the disk move, a little, and then it fails: a server that keeps a
/// reply back until the disk has moved never gets there, however long its
/// clients wait. Then all the writes go on.
fn a_disk_that_stands_still(threads: usize) {
    const KEYS: usize = 100_000;
    // Small enough that the walk alone, which may get ahead of the writes,
    // cannot fill the backlog with one segment of the index.
    const VALUE: usize = 400;
    const WRITERS: usize = 150;
    let context = format!("{threads} threads");
    let dir = TempDir::new("still");
    let Some(server) = start(threads, &dir) else {
        return;
    };
    let mut client = Client::new(&server);
    let mut other = Client::new(&server);
    fill(&mut client, KEYS, "before", VALUE);
    let fifos = fifos_in_place_of_the_files(&dir, threads);

    let ok = Reply::Simple("OK".to_owned());
    let mut requests = request(&[b"BGSAVE"]);
    let mut value = b"after".to_vec();
    value.resize(VALUE, b'.');
    for key in 0..KEYS {
        requests.extend(request(&[b"SET", format!("key:{key}").as_bytes(), &value]));
    }
    let mut stream = client.stream.try_clone().unwrap();
    let writing = thread::spawn(move || stream.write_all(&requests).unwrap());
    assert_eq!(
        client.reply(),
        Reply::Simple("Background saving started".to_owned())
    );
    let mut answered = 0;
    // Once a write has to wait, it does for as long as the disk stands still.
    let deadline = Instant::now() + 3 * IO_TIMEOUT;
    while other.info("persistence", "snapshot_write_holds") == "0" {
        let what = format!("{context}: no write has to wait");
        other.server.in_time(deadline, &what);
        thread::sleep(Duration::from_millis(2));
    }
    if threads == 1 {
        // The writes executed until then are answered: at least those that
        // had to copy their key. How many there are depends on how far the
        // walk had got.
        let copied: usize = other
            .info("persistence", "snapshot_copied_keys")
            .parse()
            .unwrap();
        assert!(copied > 0, "the walk alone has filled the backlog");
        while answered < copied {
            assert_eq!(client.reply(), ok);
            answered += 1;
        }
    }

    // Many more connections, on all threads, that write to one shard, to
    // all of them at once, and read what they have written. The read in
    // front is answered; nothing behind the first write is.
    let mut writers: Vec<(Client, [String; 4])> = (0..WRITERS)
        .map(|writer| {
            let names = [0, 1, 2, 3].map(|key| format!("writer:{writer}:{key}"));
            (Client::new(&server), names)
        })
        .collect();
    for (client, names) in &mut writers {
        let [a, b, c, d] = names.each_ref().map(|name| name.as_bytes());
        let mut pipeline = request(&[b"GET", b"key:7"]);
        pipeline.extend(request(&[b"GET", a]));
        pipeline.extend(request(&[b"SET", a, b"1"]));
        pipeline.extend(request(&[b"GET", a]));
        pipeline.extend(request(&[b"MSET", a, b"2", b, b"3", c, b"4", d, b"5"]));
        pipeline.extend(request(&[b"INCRBY", a, b"40"]));
        pipeline.extend(request(&[b"GET", a]));
        pipeline.extend(request(&[b"DEL", a, b, c]));
        pipeline.extend(request(&[b"EXISTS", a, b, c, d]));
        client.stream.write_all(&pipeline).unwrap();
    }
    for (client, _) in &mut writers {
        assert_eq!(client.reply().text().len(), VALUE, "{context}");
        assert_eq!(client.reply(), Reply::Bulk(None), "{context}");
    }
    // Of a transaction only the `EXEC` can have to wait, and only if it has
    // something to write.
    let queued = Reply::Simple("QUEUED".to_owned());
    for command in [&[&b"MULTI"[..]][..], &[b"GET", b"key:7"], &[b"EXEC"]] {
        other.stream.write_all(&request(command)).unwrap();
    }
    assert_eq!(other.reply(), ok, "{context}");
    assert_eq!(other.reply(), queued, "{context}");
    assert_eq!(other.reply().array().len(), 1, "{context}");
    let mut transaction = Client::new(&server);
    assert_eq!(transaction.command(&[b"MULTI"]), ok, "{context}");
    for command in [
        &[&b"SET"[..], b"in:a", b"1"][..],
        &[b"MSET", b"in:b", b"2", b"in:c", b"3"],
        &[b"INCR", b"in:a"],
    ] {
        assert_eq!(transaction.command(command), queued, "{context}");
    }
    transaction.stream.write_all(&request(&[b"EXEC"])).unwrap();
    for key in 0..200 {
        let name = format!("key:{}", key * (KEYS / 200));
        assert_eq!(
            other.command(&[b"GET", name.as_bytes()]).text().len(),
            VALUE
        );
        assert_eq!(other.info("persistence", "rdb_bgsave_in_progress"), "1");
    }
    // None of the writes was executed: the store is as large as it was.
    assert_eq!(other.command(&[b"DBSIZE"]).integer(), KEYS as i64);
    let waiting = writers.iter_mut().map(|(client, _)| client);
    for client in waiting.chain([&mut transaction]) {
        client.stream.set_nonblocking(true).unwrap();
        let error = client.stream.read(&mut [0; 1]).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock, "{context}");
        client.stream.set_nonblocking(false).unwrap();
    }
    // No thread waits in place, however many connections have a write.
    let waits = other.info("persistence", "snapshot_backpressure_waits");
    assert_eq!(waits, "0", "{context}");

    // The disk takes a little and breaks.
    for fifo in fifos {
        let mut file = fs::File::open(fifo).unwrap();
        assert!(file.read(&mut [0; 4096]).unwrap() > 0, "{context}");
    }
    for (client, _) in &mut writers {
        let bulk = |text: &str| Reply::Bulk(Some(text.as_bytes().to_vec()));
        for expected in [
            ok.clone(),
            bulk("1"),
            ok.clone(),
            Reply::Integer(42),
            bulk("42"),
            Reply::Integer(3),
            Reply::Integer(1),
        ] {
            assert_eq!(client.reply(), expected, "{context}");
        }
    }
    assert_eq!(
        transaction.reply().array(),
        [ok.clone(), ok.clone(), Reply::Integer(2)],
        "{context}"
    );
    while answered < KEYS {
        assert_eq!(client.reply(), ok, "{context}");
        answered += 1;
    }
    writing.join().unwrap();
    assert_values(&mut client, KEYS, "after", &context);
    fails_and_works_again(&mut client);
}

#[test]
fn a_disk_that_stands_still_holds_back_no_reply() {
    a_disk_that_stands_still(1);
}

#[test]
fn a_disk_that_stands_still_holds_back_no_reply_of_other_threads() {
    a_disk_that_stands_still(3);
}

/// Connections that have sent many times what one of them may have handled
/// at once are stopped for that again and again, and in front of a write
/// while the disk stands still. When it moves, all of them go on where they
/// stopped, for whichever of the two reasons that was.
#[test]
fn a_disk_that_stands_still_stops_long_pipelines_where_they_are() {
    const CLIENTS: usize = 6;
    const ROUNDS: usize = 5_000;
    // Every key is written once, and together they are several times what
    // may wait for the disk.
    const KEYS: usize = CLIENTS * ROUNDS;
    const VALUE: usize = 1_500;
    for threads in [1, 3] {
        let context = format!("{threads} threads");
        let dir = TempDir::new("turns");
        let Some(server) = start(threads, &dir) else {
            return;
        };
        let mut client = Client::new(&server);
        fill(&mut client, KEYS, "before", VALUE);
        let fifos = fifos_in_place_of_the_files(&dir, threads);
        assert_eq!(
            client.command(&[b"BGSAVE"]),
            Reply::Simple("Background saving started".to_owned())
        );
        let value = vec![b'.'; VALUE];
        thread::scope(|scope| {
            for id in 0..CLIENTS {
                let mut stream = server.connect();
                stream
                    .set_write_timeout(Some(PATIENCE * IO_TIMEOUT))
                    .unwrap();
                let watched = Watched::new(&server, &stream);
                let mut writer = stream.try_clone().unwrap();
                let (value, context) = (&value, &context);
                let mut requests = Vec::new();
                let mut replies = Vec::new();
                for round in 0..ROUNDS {
                    let old = format!("key:{}", round * CLIENTS + id);
                    let counter = format!("counter:{id}");
                    requests.extend(request(&[b"EXISTS", old.as_bytes()]));
                    requests.extend(request(&[b"SET", old.as_bytes(), value]));
                    requests.extend(b"PING\r\nPING\r\n");
                    requests.extend(request(&[b"INCR", counter.as_bytes()]));
                    replies.extend(b":1\r\n+OK\r\n+PONG\r\n+PONG\r\n");
                    replies.extend(format!(":{}\r\n", round + 1).into_bytes());
                }
                scope.spawn(move || {
                    writer.write_all(&requests).unwrap();
                    writer.shutdown(std::net::Shutdown::Write).unwrap();
                });
                scope.spawn(move || {
                    let mut got = Vec::new();
                    let mut chunk = [0; 64 * 1024];
                    loop {
                        match watched.read(&mut stream, &mut chunk).unwrap() {
                            0 => break,
                            read => got.extend_from_slice(&chunk[..read]),
                        }
                    }
                    assert!(got == replies, "{context}: client {id}");
                });
            }
            let deadline = Instant::now() + 3 * IO_TIMEOUT;
            while client.info("persistence", "snapshot_write_holds") == "0" {
                let what = format!("{context}: no write has to wait");
                client.server.in_time(deadline, &what);
                thread::sleep(Duration::from_millis(2));
            }
            // The rest of their input arrives while they are stopped.
            thread::sleep(Duration::from_millis(200));
            for fifo in fifos {
                let mut file = fs::File::open(fifo).unwrap();
                assert!(file.read(&mut [0; 4096]).unwrap() > 0, "{context}");
            }
        });
        fails_and_works_again(&mut client);
    }
}

/// With large values the walk alone has more waiting for the disk than
/// writes may: one segment of the index is enough. Nobody has to wait for
/// that but the writes; reads of all shards go on, from connections on all
/// threads.
#[test]
fn a_disk_that_stands_still_holds_back_no_read_of_large_values() {
    const THREADS: usize = 3;
    const READERS: usize = 12;
    for value_len in [4_000, 8_000] {
        let keys = 90_000_000 / value_len;
        let context = format!("values of {value_len} bytes");
        let dir = TempDir::new("large");
        let Some(server) = start(THREADS, &dir) else {
            return;
        };
        let mut client = Client::new(&server);
        fill(&mut client, keys, "before", value_len);
        let fifos = fifos_in_place_of_the_files(&dir, THREADS);
        assert_eq!(
            client.command(&[b"BGSAVE"]),
            Reply::Simple("Background saving started".to_owned())
        );
        // No client does anything: the walk goes on as far as it can.
        thread::sleep(Duration::from_millis(300));
        let mut writer = Client::new(&server);
        writer
            .stream
            .write_all(&request(&[b"SET", b"key:0", b"after"]))
            .unwrap();
        for _ in 0..READERS {
            let mut reader = Client::new(&server);
            for key in (0..keys).step_by(keys / 60) {
                let name = format!("key:{key}");
                let value = reader.command(&[b"GET", name.as_bytes()]).text();
                assert!(value.len() == value_len || key == 0, "{context}");
            }
            assert_eq!(reader.command(&[b"DBSIZE"]).integer(), keys as i64);
            assert_eq!(reader.info("persistence", "rdb_bgsave_in_progress"), "1");
            let waits = reader.info("persistence", "snapshot_backpressure_waits");
            assert_eq!(waits, "0", "{context}");
        }
        for fifo in fifos {
            let mut file = fs::File::open(fifo).unwrap();
            assert!(file.read(&mut [0; 4096]).unwrap() > 0, "{context}");
        }
        assert_eq!(writer.reply(), Reply::Simple("OK".to_owned()), "{context}");
        fails_and_works_again(&mut client);
    }
}

/// A full disk ends the snapshot with an error; the clients notice nothing.
#[test]
fn a_full_disk_fails_the_snapshot_and_nothing_else() {
    const KEYS: usize = 40_000;
    let dir = TempDir::new("full");
    let Some(server) = start(2, &dir) else {
        return;
    };
    let mut client = Client::new(&server);
    fill(&mut client, KEYS, "before", 1_000);
    in_place_of_the_file(&dir, 0, |path| symlink("/dev/full", path).unwrap());
    assert_eq!(
        client.command(&[b"BGSAVE"]),
        Reply::Simple("Background saving started".to_owned())
    );
    fill(&mut client, KEYS, "after", 1_000);
    fails_and_works_again(&mut client);
    assert_filled(&mut client, KEYS, "after", "after the overwrite");
}

#[test]
fn commands_without_a_snapshot_directory() {
    let Some(server) = Server::start(&["--threads", "3"]) else {
        return;
    };
    let mut client = Client::new(&server);
    for command in [&b"BGSAVE"[..], b"SAVE", b"bgsave"] {
        assert_eq!(
            client.command(&[command]),
            Reply::Error(
                "ERR snapshots are disabled: the server was started without --snapshot-dir"
                    .to_owned()
            )
        );
    }
    assert_eq!(client.info("persistence", "snapshot_enabled"), "0");
    assert_eq!(client.info("persistence", "rdb_bgsave_in_progress"), "0");
    assert!(client.command(&[b"LASTSAVE"]).integer() > 1_700_000_000);

    // DBSIZE and INFO add up the shards.
    assert_eq!(client.command(&[b"DBSIZE"]).integer(), 0);
    assert_eq!(
        client.command(&[b"INFO", b"keyspace"]).text(),
        "# Keyspace\r\n"
    );
    fill(&mut client, 5_000, "v", 10);
    let mut requests = Vec::new();
    for key in 0..700 {
        requests.extend(request(&[
            b"EXPIRE",
            format!("key:{key}").as_bytes(),
            b"1000",
        ]));
    }
    client.pipeline(requests, 700);
    assert_eq!(client.command(&[b"DBSIZE"]).integer(), 5_000);
    assert_eq!(client.command(&[b"dbsize"]).integer(), 5_000);
    assert_eq!(
        client.info("keyspace", "db0"),
        "keys=5000,expires=700,avg_ttl=0"
    );
    assert_eq!(client.info("server", "shards"), "3");
    assert_eq!(
        client.info("server", "tcp_port"),
        server.addr.port().to_string()
    );
    let memory: u64 = client.info("memory", "used_memory").parse().unwrap();
    assert!(memory > 5_000 * 30, "{memory}");
    // In a pipeline with other commands, the replies stay in order.
    let mut requests = Vec::new();
    for _ in 0..50 {
        requests.extend(request(&[b"DBSIZE"]));
        requests.extend(request(&[b"PING"]));
        requests.extend(request(&[b"GET", b"key:7"]));
    }
    for triple in client.pipeline(requests, 150).chunks(3) {
        assert_eq!(triple[0], Reply::Integer(5_000));
        assert_eq!(triple[1], Reply::Simple("PONG".to_owned()));
        assert_eq!(triple[2].text(), "v.........");
    }

    for (command, name) in [
        (&[&b"DBSIZE"[..], b"x"][..], "dbsize"),
        (&[b"SAVE", b"x"], "save"),
        (&[b"LASTSAVE", b"x"], "lastsave"),
        (&[b"BGSAVE", b"SCHEDULE", b"x"], "bgsave"),
    ] {
        assert_eq!(
            client.command(command),
            Reply::Error(format!(
                "ERR wrong number of arguments for '{name}' command"
            ))
        );
    }
    assert_eq!(
        client.command(&[b"BGSAVE", b"NOW"]),
        Reply::Error("ERR syntax error".to_owned())
    );
}

/// Runs the server until it exits and returns its exit code and error
/// output. Panics if it keeps running.
fn start_and_fail(threads: usize, dir: &TempDir) -> (Option<i32>, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_shardcoredb"))
        .args(["--port", "0", "--threads", &threads.to_string()])
        .args(["--snapshot-dir", dir.arg()])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start the server");
    let deadline = Instant::now() + IO_TIMEOUT;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the server started with a snapshot it must refuse");
        }
        thread::sleep(Duration::from_millis(5));
    };
    let mut errors = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut errors)
        .unwrap();
    (status.code(), errors)
}

/// A snapshot that is damaged in any way keeps the server from starting,
/// with a message that says which file and what is wrong with it. Once the
/// file is repaired, the server starts and has all its keys.
#[test]
fn a_damaged_snapshot_is_a_startup_error() {
    const KEYS: usize = 3_000;
    const THREADS: usize = 2;
    let dir = TempDir::new("damaged");
    let Some(server) = start(THREADS, &dir) else {
        return;
    };
    let mut client = Client::new(&server);
    fill(&mut client, KEYS, "kept", 40);
    assert_eq!(client.command(&[b"SAVE"]), Reply::Simple("OK".to_owned()));
    drop(client);
    assert!(server.stop(libc::SIGTERM).success());

    let shard = dir.0.join(shard_file_name(1, 1));
    let manifest = dir.0.join(MANIFEST_NAME);
    let damage = |path: &Path, change: &dyn Fn(&mut Vec<u8>)| {
        let good = fs::read(path).unwrap();
        let mut bytes = good.clone();
        change(&mut bytes);
        fs::write(path, bytes).unwrap();
        good
    };
    type Change<'a> = &'a dyn Fn(&mut Vec<u8>);
    let cases: [(&str, &Path, Change<'_>, &str); 7] = [
        (
            "truncated shard file",
            &shard,
            &|b| b.truncate(b.len() / 2),
            "truncated",
        ),
        (
            "shard file without its end marker",
            &shard,
            &|b| b.truncate(b.len() - 32),
            "truncated",
        ),
        ("empty shard file", &shard, &|b| b.clear(), "truncated"),
        (
            "flipped byte in a shard file",
            &shard,
            &|b| {
                let middle = b.len() / 2;
                b[middle] ^= 0x40;
            },
            "checksum mismatch",
        ),
        (
            "shard file of another format version",
            &shard,
            &|b| b[8] = 9,
            "format version 9",
        ),
        (
            "flipped byte in the manifest",
            &manifest,
            &|b| {
                let last = b.len() - 12;
                b[last] ^= 1;
            },
            "checksum mismatch",
        ),
        (
            "manifest of another format version",
            &manifest,
            &|b| b[8] = 2,
            "format version 2",
        ),
    ];
    for (name, path, change, needle) in cases {
        // In both ways of loading: every thread its own file, and every
        // thread all files (another number of threads).
        for threads in [THREADS, 3] {
            let good = damage(path, change);
            let (code, errors) = start_and_fail(threads, &dir);
            fs::write(path, good).unwrap();
            assert_eq!(code, Some(1), "{name}: {errors}");
            assert!(
                errors.contains("cannot load the snapshot")
                    && errors.contains(path.to_str().unwrap())
                    && errors.contains(needle),
                "{name}, {threads} threads: unexpected message: {errors}"
            );
        }
    }
    // A shard file that is missing altogether.
    let good = fs::read(&shard).unwrap();
    fs::remove_file(&shard).unwrap();
    let (code, errors) = start_and_fail(THREADS, &dir);
    assert_eq!(code, Some(1), "{errors}");
    assert!(errors.contains("cannot open"), "{errors}");
    fs::write(&shard, good).unwrap();

    // None of the failed starts changed anything in the directory.
    assert_eq!(dir.files(), TempDir::expected_files(1, THREADS));
    let server = start(THREADS, &dir).unwrap();
    let mut client = Client::new(&server);
    assert_filled(&mut client, KEYS, "kept", "after the repair");
}
