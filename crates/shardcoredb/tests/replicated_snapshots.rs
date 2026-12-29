//! Snapshots of a single replicated node: the real server started with
//! `--peers` naming it alone, whose shards each write a snapshot of their
//! own and cut their log short behind it.
//!
//! What these tests are about:
//!
//! * the log files and the memory of a node stay bounded under a write load
//!   that is many times as long as a segment of the log;
//! * a server that is killed in the middle of a snapshot, between the rename
//!   of its file and the sync of the directory, or while the log is cut and
//!   its old files are removed, has every acknowledged write when it starts
//!   again, and goes on from there;
//! * a restart executes the log behind the last snapshot and no more;
//! * a snapshot under load does not keep the thread from its loop, also
//!   when the snapshot has more to write than the disk takes;
//! * `BGSAVE`, `SAVE` and `LASTSAVE`.
//!
//! The server ends itself at a chosen file operation when it is started with
//! `SHARDCOREDB_KILL_AT` (see the server's module `killpoint`): a signal from
//! outside does not hit the moment between two of them on purpose. As in the
//! other tests of a replicated node, killing the process does not lose what
//! the kernel holds, so none of this shows that a file is synced when it has
//! to be.
#![cfg(all(target_os = "linux", feature = "replication"))]

mod common;

use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{IO_TIMEOUT, Server, TempDir, info};
use common::script::{Rng, request};

/// A reply, as far as these tests look at replies.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
}

fn ok() -> Reply {
    Reply::Simple("OK".to_owned())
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

    /// The next reply, or the error that ended the connection.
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

    /// Sends `requests`, which are whole requests one after another, and
    /// reads as many replies; none may be an error.
    #[track_caller]
    fn pipeline(&mut self, requests: &[u8], count: usize) {
        self.stream.write_all(requests).unwrap();
        for _ in 0..count {
            if let Reply::Error(error) = self.reply().expect("a reply") {
                panic!("{error}");
            }
        }
    }

    /// One number of `INFO persistence`.
    #[track_caller]
    fn persistence(&mut self, name: &str) -> u64 {
        let value = info(&mut self.stream, "persistence", name);
        value
            .trim()
            .parse()
            .unwrap_or_else(|_| panic!("{name}: {value:?}"))
    }

    /// Waits until no snapshot of every shard is in progress.
    #[track_caller]
    fn wait_for_save(&mut self) {
        let deadline = Instant::now() + 6 * IO_TIMEOUT;
        while self.persistence("rdb_bgsave_in_progress") != 0 {
            assert!(Instant::now() < deadline, "the snapshot does not end");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

/// Starts a replicated node with `threads` threads on `dir`, with `more`
/// options and `envs` in its environment.
fn start(dir: &Path, threads: usize, more: &[&str], envs: &[(&str, &str)]) -> Option<Server> {
    let threads = threads.to_string();
    let mut args = vec!["--threads", &threads];
    args.extend_from_slice(more);
    Server::start_node_with(dir, &args, envs, None)
}

/// The files in the directory of shard `shard` whose names begin with
/// `prefix`, sorted by name, each with the bytes it occupies on the disk.
fn files(dir: &Path, shard: usize, prefix: &str) -> Vec<(String, u64)> {
    let mut found: Vec<(String, u64)> = fs::read_dir(dir.join(format!("shard-{shard}")))
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            // A file can go between the listing and the look at it.
            let blocks = entry.metadata().ok()?.blocks();
            name.starts_with(prefix).then_some((name, blocks * 512))
        })
        .collect();
    found.sort();
    found
}

/// The first log entry of the segment a log file is named for.
fn first_index(name: &str) -> u64 {
    let digits = name
        .strip_prefix("wal-")
        .and_then(|name| name.strip_suffix(".log"));
    u64::from_str_radix(digits.expect("the name of a log file"), 16).unwrap()
}

/// Keys of one connection that writes, as the server acknowledged them, and
/// the writes it sent after the last one that was acknowledged.
struct Writer {
    id: usize,
    acknowledged: Vec<Option<String>>,
    unanswered: Vec<(usize, Option<String>)>,
    sequence: u64,
    rng: Rng,
}

const WRITER_KEYS: usize = 40;

impl Writer {
    fn new(id: usize) -> Self {
        Self {
            id,
            acknowledged: vec![None; WRITER_KEYS],
            unanswered: Vec::new(),
            sequence: 0,
            rng: Rng::new(id as u64 + 1),
        }
    }

    fn key(&self, k: usize) -> String {
        format!("writer:{}:{k}", self.id)
    }

    /// Sends pipelines of writes and reads their replies until the
    /// connection ends, or `stop` is set and a pipeline is answered in
    /// full. A value is some 200 bytes, so that the log grows quickly.
    fn run(&mut self, stream: TcpStream, acknowledged: &AtomicU64, stop: &AtomicBool) {
        let mut client = Client::new(stream);
        while !stop.load(Ordering::Relaxed) {
            let mut pipeline = Vec::new();
            self.unanswered.clear();
            for _ in 0..self.rng.between(1, 16) {
                self.sequence += 1;
                let k = self.rng.below(WRITER_KEYS);
                let key = self.key(k);
                if self.rng.below(8) == 0 {
                    pipeline.extend(request(&[b"DEL", key.as_bytes()]));
                    self.unanswered.push((k, None));
                } else {
                    let value = format!("{}-{}-{}", self.id, self.sequence, "v".repeat(200));
                    pipeline.extend(request(&[b"SET", key.as_bytes(), value.as_bytes()]));
                    self.unanswered.push((k, Some(value)));
                }
            }
            if client.stream.write_all(&pipeline).is_err() {
                return;
            }
            while !self.unanswered.is_empty() {
                match client.reply() {
                    // Nothing was done: too much of the log waits to be
                    // executed.
                    Ok(Reply::Error(error)) if error.starts_with("TRYAGAIN") => {
                        self.unanswered.remove(0);
                    }
                    Ok(Reply::Error(error)) => panic!("a write was refused: {error}"),
                    Ok(_) => {
                        let (k, value) = self.unanswered.remove(0);
                        self.acknowledged[k] = value;
                        acknowledged.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(_) => return,
                }
            }
        }
    }

    /// Compares the keys with what a restarted server holds: for each key
    /// the value that was acknowledged, or what one of the writes that
    /// were sent and not answered made of it. Then the model goes on from
    /// what the server holds.
    fn verify(&mut self, client: &mut Client) {
        for k in 0..WRITER_KEYS {
            let mut possible = vec![self.acknowledged[k].clone()];
            let later = self.unanswered.iter().filter(|(key, _)| *key == k);
            possible.extend(later.map(|(_, value)| value.clone()));
            let found = client.get(&self.key(k));
            assert!(
                possible.contains(&found),
                "{} is {found:?} after the restart; acknowledged: {:?}, then not answered: {:?}",
                self.key(k),
                self.acknowledged[k],
                &possible[1..],
            );
            self.acknowledged[k] = found;
        }
        self.unanswered.clear();
    }
}

/// Writers on connections of their own, until they are stopped or the
/// server is gone.
struct Writers {
    threads: Vec<thread::JoinHandle<Writer>>,
    acknowledged: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
}

impl Writers {
    fn start(server: &Server, writers: Vec<Writer>) -> Self {
        let acknowledged = Arc::new(AtomicU64::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let threads = writers
            .into_iter()
            .map(|mut writer| {
                let stream = server.connect();
                let (acknowledged, stop) = (Arc::clone(&acknowledged), Arc::clone(&stop));
                thread::spawn(move || {
                    writer.run(stream, &acknowledged, &stop);
                    writer
                })
            })
            .collect();
        Self {
            threads,
            acknowledged,
            stop,
        }
    }

    fn acknowledged(&self) -> u64 {
        self.acknowledged.load(Ordering::Relaxed)
    }

    /// Waits until `count` writes were acknowledged since the start.
    #[track_caller]
    fn wait_for(&self, count: u64) {
        let deadline = Instant::now() + 6 * IO_TIMEOUT;
        while self.acknowledged() < count {
            assert!(Instant::now() < deadline, "the load does not get on");
            thread::sleep(Duration::from_millis(2));
        }
    }

    /// The writers, once their connections have ended or, with `stop`,
    /// their last pipelines are answered.
    fn join(self, stop: bool) -> Vec<Writer> {
        self.stop.store(stop, Ordering::Relaxed);
        self.threads
            .into_iter()
            .map(|writer| writer.join().unwrap())
            .collect()
    }
}

/// A segment of the log in the tests that cut it often.
const SMALL_SEGMENT: &str = "262144";

#[test]
fn a_long_write_load_keeps_the_log_files_and_the_memory_bounded() {
    let dir = TempDir::new("snap-bounded");
    let threads = 2;
    // Few receive buffers, so that what the connections hold of them does
    // not hide what the logs hold.
    let options = [
        "--raft-snapshot-bytes",
        SMALL_SEGMENT,
        "--recv-buffers",
        "64",
    ];
    let Some(server) = start(dir.path(), threads, &options, &[]) else {
        return;
    };
    let segment: u64 = SMALL_SEGMENT.parse().unwrap();
    let mut control = Client::new(server.connect());
    let writers = Writers::start(&server, (0..4).map(Writer::new).collect());

    // Some 250 bytes of log per write: 120 000 writes are 30 MiB of log,
    // about 60 segments for each of the two shards. The same few keys are
    // written again and again, so the store itself does not grow.
    const WRITES: u64 = 120_000;
    let mut first = vec![0; threads];
    let mut cuts = vec![0; threads];
    let mut most_log = 0;
    let mut early_memory = 0;
    for step in 1..=24 {
        writers.wait_for(step * WRITES / 24);
        for shard in 0..threads {
            let logs = files(dir.path(), shard, "wal-");
            let snapshots = files(dir.path(), shard, "snap-");
            // The segment written to, the one before it until its removal
            // is done, and never a third; one snapshot, the one being
            // written, and the one before it until that is removed.
            assert!((1..=2).contains(&logs.len()), "shard {shard}: {logs:?}");
            assert!(snapshots.len() <= 3, "shard {shard}: {snapshots:?}");
            let bytes: u64 = logs.iter().map(|(_, bytes)| bytes).sum();
            most_log = most_log.max(bytes);
            let newest = first_index(&logs.last().unwrap().0);
            cuts[shard] += usize::from(newest > first[shard]);
            first[shard] = newest;
        }
        if step == 6 {
            early_memory = server.resident_memory();
        }
    }
    let memory = server.resident_memory();
    let writers = writers.join(true);
    eprintln!(
        "{WRITES} writes: the log was cut at least {cuts:?} times, its files held at most \
         {most_log} bytes per shard, resident memory {early_memory} bytes after a quarter of \
         the writes and {memory} bytes at the end"
    );
    // Seen between two looks at the directory, so at least this many.
    assert!(cuts.iter().all(|&cuts| cuts >= 8), "{cuts:?}");
    // A segment is cut when a snapshot at its length is durable, which
    // takes a moment under load; never is it a multiple of what was asked.
    assert!(most_log <= 8 * segment, "{most_log} bytes of log files");
    // Three quarters of the load, 22 MiB of log, went by in between.
    assert!(
        memory < early_memory + (8 << 20),
        "resident memory grew from {early_memory} to {memory} bytes"
    );
    assert_eq!(control.persistence("snapshot_backpressure_waits"), 0);

    // And all of it is there after a restart, which executes a segment or
    // two and not the 30 MiB.
    drop(control);
    server.stop(libc::SIGKILL);
    let mut writers = writers;
    let server = start(dir.path(), threads, &options, &[]).unwrap();
    let mut control = Client::new(server.connect());
    for writer in &mut writers {
        writer.verify(&mut control);
    }
}

/// Starts a node that ends itself at `place` under a write load, starts it
/// again and checks that every acknowledged write is there; then lets it go
/// on, kills it from outside and checks once more.
fn killed_at(place: &str) {
    let dir = TempDir::new(&format!("snap-{place}"));
    let threads = 2;
    let options = ["--raft-snapshot-bytes", SMALL_SEGMENT];
    // The second time the place is reached: by then at least one shard has
    // a snapshot and a segment from before.
    let at = format!("{place}:2");
    let envs = [("SHARDCOREDB_KILL_AT", at.as_str())];
    let Some(server) = start(dir.path(), threads, &options, &envs) else {
        return;
    };
    let writers = Writers::start(&server, (0..4).map(Writer::new).collect());
    let status = server.exited();
    assert_eq!(status.signal(), Some(libc::SIGKILL), "{place}: {status}");
    let reached = writers.acknowledged();
    let mut writers = writers.join(false);
    assert!(reached > 0, "{place}: nothing was acknowledged before");

    for round in 0..2 {
        let server = start(dir.path(), threads, &options, &[]).unwrap();
        let mut control = Client::new(server.connect());
        for writer in &mut writers {
            writer.verify(&mut control);
        }
        if round == 1 {
            break;
        }
        // The node goes on from what the kill left: more writes, more
        // snapshots and cuts of the log, one of every shard at the end.
        let load = Writers::start(&server, writers);
        load.wait_for(6_000);
        writers = load.join(true);
        assert_eq!(control.call(&[b"SAVE"]), ok(), "{place}");
        assert_eq!(control.persistence("snapshot_backpressure_waits"), 0);
        drop(control);
        server.stop(libc::SIGKILL);
    }
    // No file of a snapshot that was not completed is left.
    for shard in 0..threads {
        let snapshots = files(dir.path(), shard, "snap-");
        assert!(
            snapshots.iter().all(|(name, _)| name.ends_with(".scdb")),
            "{place}: {snapshots:?}"
        );
    }
    eprintln!("{place}: {reached} writes acknowledged before the server ended there");
}

#[test]
fn a_kill_while_a_snapshot_is_written_loses_no_acknowledged_write() {
    killed_at("snapshot-write");
    killed_at("snapshot-sync");
    killed_at("snapshot-rename");
}

#[test]
fn a_kill_between_the_rename_of_a_snapshot_and_the_directory_sync_loses_no_acknowledged_write() {
    killed_at("snapshot-syncdir");
    // And once it is durable, while the files before it are removed.
    killed_at("snapshot-remove");
}

#[test]
fn a_kill_while_the_log_is_cut_loses_no_acknowledged_write() {
    for place in [
        "log-cut-create",
        "log-cut-fallocate",
        "log-cut-write",
        "log-cut-sync",
        "log-cut-syncdir",
    ] {
        killed_at(place);
    }
}

#[test]
fn a_kill_while_the_segments_before_a_snapshot_are_removed_loses_no_acknowledged_write() {
    killed_at("log-remove-remove");
    killed_at("log-remove-syncdir");
}

/// What a shard said at its start: the keys it loaded from its snapshot,
/// if it had one, and the log entries it executed.
fn started(log: &Path, shard: usize) -> (Option<u64>, u64) {
    let text = fs::read_to_string(log).unwrap();
    let prefix = format!("shardcoredb: shard {shard}: ");
    let line = text
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("no line of shard {shard} in {text:?}"));
    let number = |after: &str| -> u64 {
        let rest = &line[line.find(after).expect(after) + after.len()..];
        let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
        digits.parse().unwrap_or_else(|_| panic!("{line:?}"))
    };
    let loaded = line.starts_with("loaded ").then(|| number("loaded "));
    (loaded, number("executed "))
}

#[test]
fn a_restart_executes_the_log_behind_the_last_snapshot_and_no_more() {
    const KEYS: usize = 60_000;
    const LATER: usize = 300;
    // The same writes on two nodes; one of them is asked for a snapshot
    // before the last few.
    let run = |name: &str, save: bool| -> Option<(Duration, Option<u64>, u64)> {
        let dir = TempDir::new(name);
        let server = start(dir.path(), 1, &[], &[])?;
        let mut c = Client::new(server.connect());
        for chunk in 0..KEYS / 100 {
            let pipeline: Vec<u8> = (0..100)
                .flat_map(|i| {
                    let key = format!("key:{}", chunk * 100 + i);
                    request(&[b"SET", key.as_bytes(), b"a value of some length"])
                })
                .collect();
            c.pipeline(&pipeline, 100);
        }
        if save {
            assert_eq!(c.call(&[b"SAVE"]), ok());
        }
        for i in 0..LATER {
            let key = format!("later:{i}");
            assert_eq!(c.call(&[b"SET", key.as_bytes(), b"v"]), ok());
        }
        drop(c);
        server.stop(libc::SIGKILL);

        let log = dir.path().join("stderr");
        let begun = Instant::now();
        let server = Server::start_node_with(dir.path(), &["--threads", "1"], &[], Some(&log))?;
        let took = begun.elapsed();
        let mut c = Client::new(server.connect());
        assert_eq!(c.integer(&[b"DBSIZE"]), (KEYS + LATER) as i64);
        assert_eq!(c.get("key:0").as_deref(), Some("a value of some length"));
        assert_eq!(c.get(&format!("later:{}", LATER - 1)).as_deref(), Some("v"));
        let (loaded, executed) = started(&log, 0);
        Some((took, loaded, executed))
    };
    let Some((with, loaded, behind)) = run("snap-restart", true) else {
        return;
    };
    let (without, none, all) = run("snap-restart-log", false).unwrap();
    eprintln!(
        "restart after {KEYS} + {LATER} writes: {with:?} with a snapshot before the last \
         {LATER} ({behind} log entries executed), {without:?} without ({all} entries)"
    );
    // The snapshot holds the keys written before it, and the entries
    // executed are the writes behind it (and the one a leader begins with).
    assert_eq!(loaded, Some(KEYS as u64));
    assert!(
        (LATER as u64..=LATER as u64 + 4).contains(&behind),
        "{behind}"
    );
    // Without one, every write is executed: a pipeline of a hundred makes
    // an entry or a few.
    assert_eq!(none, None);
    assert!(all >= (KEYS / 100 + LATER) as u64, "{all}");
}

#[test]
fn a_snapshot_under_load_does_not_stop_the_thread() {
    let dir = TempDir::new("snap-load");
    // One thread: its loop is the one that writes the snapshot, serves
    // every client and would answer the other nodes.
    let Some(server) = start(dir.path(), 1, &[], &[]) else {
        return;
    };
    let mut control = Client::new(server.connect());
    const KEYS: usize = 60_000;
    for chunk in 0..KEYS / 100 {
        let pipeline: Vec<u8> = (0..100)
            .flat_map(|i| {
                let key = format!("key:{}", chunk * 100 + i);
                request(&[b"SET", key.as_bytes(), &[b'x'; 100]])
            })
            .collect();
        control.pipeline(&pipeline, 100);
    }

    // Writers that change those keys all over the store while the
    // snapshot walks through it.
    let stop = Arc::new(AtomicBool::new(false));
    let load: Vec<_> = (0..4)
        .map(|id| {
            let mut client = Client::new(server.connect());
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                let mut rng = Rng::new(id + 1);
                let mut writes = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let pipeline: Vec<u8> = (0..32)
                        .flat_map(|_| {
                            let key = format!("key:{}", rng.below(KEYS));
                            request(&[b"SET", key.as_bytes(), b"changed"])
                        })
                        .collect();
                    client.stream.write_all(&pipeline).unwrap();
                    for _ in 0..32 {
                        // Refused while too much of the log waits to be
                        // executed: nothing was done.
                        match client.reply().expect("a reply") {
                            Reply::Error(error) if error.starts_with("TRYAGAIN") => {}
                            Reply::Error(error) => panic!("{error}"),
                            _ => writes += 1,
                        }
                    }
                }
                writes
            })
        })
        .collect();
    thread::sleep(Duration::from_millis(100));

    let begun = Instant::now();
    assert_eq!(
        control.call(&[b"BGSAVE"]),
        Reply::Simple("Background saving started".to_owned())
    );
    // A second one is not begun while the first runs.
    match control.call(&[b"BGSAVE"]) {
        Reply::Error(error) => assert!(error.contains("already in progress"), "{error}"),
        other => panic!("{other:?}"),
    }
    control.wait_for_save();
    let took = begun.elapsed();
    stop.store(true, Ordering::Relaxed);
    let writes: u64 = load.into_iter().map(|load| load.join().unwrap()).sum();

    let longest = control.persistence("snapshot_longest_iteration_usec");
    let work = control.persistence("snapshot_longest_work_usec");
    let copied = control.persistence("snapshot_copied_keys");
    eprintln!(
        "a snapshot of {KEYS} keys under load took {took:?}; {copied} keys were copied ahead \
         of a change; the longest iteration of the thread in that time took {longest} \
         microseconds by the clock, and the most the thread ran in one was {work} microseconds"
    );
    assert_eq!(control.persistence("snapshot_last_keys"), KEYS as u64);
    // The load did reach keys the walk had not come to.
    assert!(writes > 0 && copied > 0, "{writes} writes, {copied} copied");
    // The thread never waited for the disk, and in no iteration did it
    // have work that came near the second after which the other nodes
    // would take the leader for gone (ten ticks of 100 ms): a heartbeat
    // is due every 100 ms.
    assert_eq!(control.persistence("snapshot_backpressure_waits"), 0);
    assert_bounded_work(longest, work);
}

/// What an iteration of a thread may take while its shard writes a
/// snapshot. The bound is on the time the thread ran in one iteration
/// (`work`), not on the time that passed by the clock (`longest`): on a
/// machine that is busy with other things a thread that has nothing left
/// to do waits for a processor all the same, and that is not the
/// server's doing.
#[track_caller]
fn assert_bounded_work(longest: u64, work: u64) {
    assert!(longest > 0 && work > 0, "{longest}, {work}");
    assert!(
        work < 500_000,
        "the thread ran for {work} microseconds in one iteration ({longest} by the clock)"
    );
}

#[test]
fn a_snapshot_with_more_to_write_than_the_disk_takes_holds_the_log_back_and_not_the_thread() {
    let dir = TempDir::new("snap-hold");
    // No snapshot but the one asked for.
    let options = ["--raft-snapshot-bytes", "1073741824"];
    let Some(server) = start(dir.path(), 1, &options, &[]) else {
        return;
    };
    let mut c = Client::new(server.connect());
    // Many small keys, so that the walk of the snapshot takes many
    // iterations, and among them a few with large values.
    const SMALL: usize = 30_000;
    const LARGE: usize = 160;
    for chunk in 0..SMALL / 100 {
        let pipeline: Vec<u8> = (0..100)
            .flat_map(|i| {
                let key = format!("small:{}", chunk * 100 + i);
                request(&[b"SET", key.as_bytes(), b"v"])
            })
            .collect();
        c.pipeline(&pipeline, 100);
    }
    let value = vec![b'L'; 128 << 10];
    for i in 0..LARGE {
        let key = format!("large:{i}");
        assert_eq!(c.call(&[b"SET", key.as_bytes(), &value]), ok());
    }

    // The snapshot begins, and in the same breath every large value is
    // replaced: each is copied for the snapshot first, 20 MiB within an
    // iteration or two, which no disk takes in that time.
    let mut pipeline = request(&[b"BGSAVE"]);
    for i in 0..LARGE {
        let key = format!("large:{i}");
        pipeline.extend(request(&[b"SET", key.as_bytes(), b"small now"]));
    }
    c.pipeline(&pipeline, 1 + LARGE);
    c.wait_for_save();

    let holds = c.persistence("snapshot_apply_holds");
    let longest = c.persistence("snapshot_longest_iteration_usec");
    let work = c.persistence("snapshot_longest_work_usec");
    eprintln!(
        "the log was held back {holds} times; longest iteration {longest} microseconds by the \
         clock, the most the thread ran in one {work} microseconds"
    );
    assert!(
        holds >= 1,
        "the backlog of the snapshot never held the log back"
    );
    assert_eq!(c.persistence("snapshot_backpressure_waits"), 0);
    assert_eq!(c.persistence("snapshot_last_keys"), (SMALL + LARGE) as u64);
    assert_bounded_work(longest, work);
    // The log went on behind the hold.
    assert_eq!(c.call(&[b"SET", b"after", b"v"]), ok());
    assert_eq!(c.get("large:0").as_deref(), Some("small now"));

    // The file is the store as it was when the snapshot began: a restart
    // loads the large values from it and executes the writes behind it.
    drop(c);
    server.stop(libc::SIGKILL);
    let log = dir.path().join("stderr");
    let args = ["--threads", "1", options[0], options[1]];
    let server = Server::start_node_with(dir.path(), &args, &[], Some(&log)).unwrap();
    let mut c = Client::new(server.connect());
    let (loaded, executed) = started(&log, 0);
    assert_eq!(loaded, Some((SMALL + LARGE) as u64));
    assert!(executed >= 1, "{executed}");
    assert!(fs::metadata(dir.path().join("shard-0")).is_ok());
    let snapshot = &files(dir.path(), 0, "snap-")[0];
    assert!(snapshot.1 > (LARGE as u64) * (128 << 10), "{snapshot:?}");
    for i in 0..LARGE {
        assert_eq!(c.get(&format!("large:{i}")).as_deref(), Some("small now"));
    }
    assert_eq!(c.get("after").as_deref(), Some("v"));
    assert_eq!(c.integer(&[b"DBSIZE"]), (SMALL + LARGE + 1) as i64);
}

#[test]
fn bgsave_save_and_lastsave() {
    let dir = TempDir::new("snap-save");
    let threads = 4;
    let Some(server) = start(dir.path(), threads, &[], &[]) else {
        return;
    };
    let mut c = Client::new(server.connect());
    // Before any snapshot: the time the server started.
    let started_s = c.integer(&[b"LASTSAVE"]);
    assert!(started_s > 0);
    // A shard that nothing was written to holds the entry its leader began
    // with, and its snapshot is a file without keys.
    assert_eq!(c.call(&[b"SAVE"]), ok());
    assert_eq!(c.persistence("snapshot_last_keys"), 0);
    for shard in 0..threads {
        assert_eq!(files(dir.path(), shard, "snap-").len(), 1);
    }

    thread::sleep(Duration::from_millis(1100));
    for i in 0..400 {
        let key = format!("key:{i}");
        let value = format!("value:{i}");
        assert_eq!(c.call(&[b"SET", key.as_bytes(), value.as_bytes()]), ok());
    }
    let set_at = Instant::now();
    assert_eq!(c.call(&[b"SET", b"lasting", b"v", b"EX", b"1000"]), ok());
    assert_eq!(c.integer(&[b"DEL", b"key:0", b"key:1"]), 2);
    let keys = 399;

    assert_eq!(c.call(&[b"SAVE"]), ok());
    // Every shard has its snapshot when `SAVE` is answered, and the oldest
    // of them was begun after the writes.
    let saved_s = c.integer(&[b"LASTSAVE"]);
    assert!(saved_s > started_s, "{saved_s} after {started_s}");
    assert_eq!(c.persistence("snapshot_last_keys"), keys);
    assert_eq!(c.persistence("rdb_last_save_time"), saved_s as u64);
    let status = info(&mut c.stream, "persistence", "rdb_last_bgsave_status");
    assert_eq!(status.trim(), "ok");
    let mut names = Vec::new();
    for shard in 0..threads {
        let snapshots = files(dir.path(), shard, "snap-");
        assert_eq!(snapshots.len(), 1, "shard {shard}: {snapshots:?}");
        assert!(snapshots[0].0.ends_with(".scdb"), "{snapshots:?}");
        names.push(snapshots[0].0.clone());
    }
    // The logs are cut behind the snapshots: soon each shard has one log
    // file, which begins behind the entries of the writes.
    let deadline = Instant::now() + 3 * IO_TIMEOUT;
    loop {
        let cut = (0..threads).all(|shard| {
            let logs = files(dir.path(), shard, "wal-");
            logs.len() == 1 && first_index(&logs[0].0) > 50
        });
        if cut {
            break;
        }
        assert!(Instant::now() < deadline, "the logs are not cut");
        thread::sleep(Duration::from_millis(10));
    }

    // Nothing was written since: the snapshots stand, and `SAVE` says so.
    assert_eq!(c.call(&[b"SAVE"]), ok());
    assert_eq!(
        c.call(&[b"BGSAVE"]),
        Reply::Simple("Background saving started".to_owned())
    );
    c.wait_for_save();
    for (shard, name) in names.iter().enumerate() {
        assert_eq!(files(dir.path(), shard, "snap-")[0].0, *name);
    }
    assert_eq!(c.persistence("snapshot_last_keys"), keys);

    // A key that runs out soon, and a snapshot that holds it: it is in
    // the file if the snapshot was written before its time was up, which
    // is so unless the machine held the server up for that long.
    const BRIEF: Duration = Duration::from_millis(300);
    // What the clocks of the test and of the server may differ by in the
    // time the key lives.
    const CLOCKS: Duration = Duration::from_millis(50);
    let brief_sent = Instant::now();
    assert_eq!(c.call(&[b"SET", b"brief", b"v", b"PX", b"300"]), ok());
    let brief_set = Instant::now();
    assert_eq!(c.call(&[b"SAVE"]), ok());
    let in_time = brief_sent.elapsed() + CLOCKS < BRIEF;
    let saved = c.persistence("snapshot_last_keys");
    assert!(
        saved == keys + 1 || (!in_time && saved == keys),
        "{saved} keys in the snapshots"
    );

    // A restart loads the shards from their snapshots, with the deadlines
    // the keys had, whatever the clock says by then.
    drop(c);
    server.stop(libc::SIGTERM);
    // The time of the key is up while the server is down.
    thread::sleep((BRIEF + 2 * CLOCKS).saturating_sub(brief_set.elapsed()));
    let log = dir.path().join("stderr");
    let args = ["--threads", "4"];
    let server = Server::start_node_with(dir.path(), &args, &[], Some(&log)).unwrap();
    let mut c = Client::new(server.connect());
    let loaded: u64 = (0..threads)
        .map(|shard| started(&log, shard).0.expect("a snapshot"))
        .sum();
    assert_eq!(loaded, saved);
    for i in 2..400 {
        assert_eq!(c.get(&format!("key:{i}")), Some(format!("value:{i}")));
    }
    assert_eq!(c.get("key:0"), None);
    let passed = set_at.elapsed().as_secs() as i64 + 2;
    let ttl = c.integer(&[b"TTL", b"lasting"]);
    assert!((1000 - passed..=1000).contains(&ttl), "TTL lasting: {ttl}");
    assert_eq!(c.get("brief"), None);
    // The time of the shard goes on from the time of its snapshot: the key
    // that has run out, which the snapshot still held, is removed.
    let deadline = Instant::now() + 3 * IO_TIMEOUT;
    while c.integer(&[b"DBSIZE"]) != keys as i64 {
        assert!(Instant::now() < deadline, "the key that ran out stays");
        thread::sleep(Duration::from_millis(20));
    }
}
