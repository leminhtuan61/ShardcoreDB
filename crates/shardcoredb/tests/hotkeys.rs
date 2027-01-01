//! Hot keys against the real server: a key that every connection reads is
//! copied to every thread, and reads are answered from the copies, yet a
//! write, a `DEL` or an expiry is seen by every connection once it is
//! acknowledged (or due), and copies never end up in a snapshot.
//!
//! Like `server.rs`, these start the real server binary; see
//! `common::process` for when they are skipped.
//!
//! A replicated server keeps no copies (`common::process` says how the
//! tests are run against one). What a client may rely on is the same
//! there, so the tests about that run as they are, with every read going
//! to the thread of the key; the tests about the copies themselves do not.
#![cfg(target_os = "linux")]

mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{Server, info, replicated};
use common::script::request;
use common::silence::Patient;

/// A connection that reads replies through a buffer.
struct Conn {
    stream: TcpStream,
    reader: BufReader<Patient>,
}

impl Conn {
    fn new(stream: TcpStream) -> Self {
        let reader = BufReader::new(Patient(stream.try_clone().unwrap()));
        Self { stream, reader }
    }

    fn send(&mut self, args: &[&[u8]]) {
        self.stream.write_all(&request(args)).unwrap();
    }

    fn line(&mut self) -> String {
        let mut line = String::new();
        self.reader.read_line(&mut line).unwrap();
        assert!(line.ends_with("\r\n"), "incomplete reply {line:?}");
        line.truncate(line.len() - 2);
        line
    }

    /// Reads one reply: a bulk string (`None` for null), an integer or a
    /// simple string, as text.
    fn reply(&mut self) -> Option<String> {
        let line = self.line();
        match line.as_bytes().first() {
            Some(b'$') if line == "$-1" => None,
            Some(b'$') => Some(self.line()),
            Some(b'+' | b':') => Some(line[1..].to_owned()),
            _ => panic!("unexpected reply {line:?}"),
        }
    }

    fn call(&mut self, args: &[&[u8]]) -> Option<String> {
        self.send(args);
        self.reply()
    }

    fn number(&mut self, args: &[&[u8]]) -> u64 {
        self.call(args).unwrap().parse().unwrap()
    }
}

/// One connection on every thread of a server with `threads` threads.
fn one_per_thread(server: &Server, threads: usize) -> Vec<Conn> {
    let mut by_core: Vec<Option<Conn>> = (0..threads).map(|_| None).collect();
    for _ in 0..2_000 {
        let mut conn = Conn::new(server.connect());
        let core = conn.number(&[b"DEBUG", b"CORE"]) as usize;
        by_core[core].get_or_insert(conn);
        if by_core.iter().all(Option::is_some) {
            break;
        }
    }
    by_core
        .into_iter()
        .map(|conn| conn.expect("a connection on every thread"))
        .collect()
}

fn stat(conn: &mut Conn, name: &str) -> u64 {
    info(&mut conn.stream, "stats", name).parse().unwrap()
}

/// Reads `key` from every connection, in pipelines, until every thread
/// but its owner has a copy of it (connection `i` is on thread `i`).
fn make_hot(conns: &mut [Conn], key: &[u8]) {
    let started = Instant::now();
    loop {
        for conn in conns.iter_mut() {
            let mut pipeline = Vec::new();
            for _ in 0..256 {
                pipeline.extend(request(&[b"GET", key]));
            }
            conn.stream.write_all(&pipeline).unwrap();
            for _ in 0..256 {
                conn.reply();
            }
        }
        let owner = conns[0].number(&[b"DEBUG", b"SHARD", key]) as usize;
        let copied = conns
            .iter_mut()
            .enumerate()
            .filter(|&(core, _)| core != owner)
            .all(|(_, conn)| conn.number(&[b"DEBUG", b"COPY", key]) == 1);
        // A replicated server makes no copies: the reads are all there is.
        if copied || replicated() {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "the key was not copied"
        );
    }
}

/// Every connection reads `key` and gets `expected`.
#[track_caller]
fn everyone_reads(conns: &mut [Conn], key: &[u8], expected: Option<&str>) {
    for (core, conn) in conns.iter_mut().enumerate() {
        assert_eq!(
            conn.call(&[b"GET", key]).as_deref(),
            expected,
            "thread {core}"
        );
    }
}

fn hot_key_is_read_from_copies(threads: usize) {
    if replicated() {
        return;
    }
    let Some(server) = Server::start(&["--threads", &threads.to_string()]) else {
        return;
    };
    let mut conns = one_per_thread(&server, threads);
    conns[0].call(&[b"SET", b"hot", b"v1"]);
    make_hot(&mut conns, b"hot");
    let hits = stat(&mut conns[0], "hotkeys_copy_hits");
    everyone_reads(&mut conns, b"hot", Some("v1"));
    assert!(stat(&mut conns[0], "hotkeys_copy_hits") >= hits + threads as u64 - 1);
    assert_eq!(stat(&mut conns[0], "hotkeys_copied"), 1);
    // Copies are not keys.
    assert_eq!(conns[0].number(&[b"DBSIZE"]), 1);
}

#[test]
fn a_hot_key_is_read_from_copies_with_2_threads() {
    hot_key_is_read_from_copies(2);
}

#[test]
fn a_hot_key_is_read_from_copies_with_4_threads() {
    hot_key_is_read_from_copies(4);
}

#[test]
fn no_copies_when_turned_off() {
    let Some(server) = Server::start(&["--threads", "2", "--hot-keys", "off"]) else {
        return;
    };
    let mut conns = one_per_thread(&server, 2);
    conns[0].call(&[b"SET", b"hot", b"v"]);
    for conn in &mut conns {
        let mut pipeline = Vec::new();
        for _ in 0..5_000 {
            pipeline.extend(request(&[b"GET", b"hot"]));
        }
        conn.stream.write_all(&pipeline).unwrap();
        for _ in 0..5_000 {
            assert_eq!(conn.reply().as_deref(), Some("v"));
        }
    }
    assert_eq!(stat(&mut conns[0], "hotkeys_copies"), 0);
    assert_eq!(stat(&mut conns[0], "hotkeys_copy_hits"), 0);
}

/// Readers on every thread read a hot key in pipelines while a writer
/// sets it to increasing numbers from connections on every thread. Once a
/// write is acknowledged, a read on any connection returns that number or
/// a later one, and no reader ever sees the number go down.
#[test]
fn a_read_after_an_acknowledged_write_sees_it_on_every_thread() {
    let threads = 4;
    let Some(server) = Server::start(&["--threads", &threads.to_string()]) else {
        return;
    };
    let mut writers = one_per_thread(&server, threads);
    writers[0].call(&[b"SET", b"counter", b"0"]);
    make_hot(&mut writers, b"counter");

    let stop = Arc::new(AtomicBool::new(false));
    let acknowledged = Arc::new(AtomicU64::new(0));
    let readers: Vec<_> = one_per_thread(&server, threads)
        .into_iter()
        .enumerate()
        .map(|(core, mut conn)| {
            let (stop, acknowledged) = (Arc::clone(&stop), Arc::clone(&acknowledged));
            thread::spawn(move || {
                let mut last = 0;
                let mut reads = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    // Taken before the pipeline is sent: every read in it
                    // starts after this write was acknowledged.
                    let floor = acknowledged.load(Ordering::SeqCst);
                    let mut pipeline = Vec::new();
                    for _ in 0..16 {
                        pipeline.extend(request(&[b"GET", b"counter"]));
                    }
                    conn.stream.write_all(&pipeline).unwrap();
                    for _ in 0..16 {
                        let value: u64 = conn.reply().unwrap().parse().unwrap();
                        assert!(value >= floor, "thread {core}: read {value} after {floor}");
                        assert!(value >= last, "thread {core}: read {value} after {last}");
                        last = value;
                        reads += 1;
                    }
                }
                reads
            })
        })
        .collect();

    for n in 1..=2_000u64 {
        let core = (n as usize * 7) % threads;
        let value = n.to_string();
        assert_eq!(
            writers[core]
                .call(&[b"SET", b"counter", value.as_bytes()])
                .as_deref(),
            Some("OK")
        );
        acknowledged.store(n, Ordering::SeqCst);
        // And straight away on another thread.
        let other = (core + 1 + n as usize % (threads - 1)) % threads;
        let read: u64 = writers[other]
            .call(&[b"GET", b"counter"])
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(
            read, n,
            "thread {other} right after the write on thread {core}"
        );
    }
    stop.store(true, Ordering::Relaxed);
    let reads: u64 = readers
        .into_iter()
        .map(|reader| reader.join().unwrap())
        .sum();
    let hits = stat(&mut writers[0], "hotkeys_copy_hits");
    let held = stat(&mut writers[0], "hotkeys_held_writes");
    eprintln!("{reads} reads, {hits} from copies, {held} writes held for copies");
    assert!(hits > 0 || replicated());
}

/// The copies of a hot key end with the key: deleted, expired, or given a
/// deadline that passes.
#[test]
fn del_and_expiry_of_a_hot_key_reach_every_thread() {
    let threads = 4;
    let Some(server) = Server::start(&["--threads", &threads.to_string()]) else {
        return;
    };
    let mut conns = one_per_thread(&server, threads);

    // DEL, from every thread in turn.
    for core in 0..threads {
        let key = format!("del:{core}").into_bytes();
        conns[0].call(&[b"SET", &key, b"v"]);
        make_hot(&mut conns, &key);
        assert_eq!(conns[core].call(&[b"DEL", &key]).as_deref(), Some("1"));
        everyone_reads(&mut conns, &key, None);
    }

    // A deadline set with the value, and one added later: once it has
    // passed, no thread returns the value.
    conns[1].call(&[b"SET", b"ttl", b"v", b"PX", b"2500"]);
    make_hot(&mut conns, b"ttl");
    everyone_reads(&mut conns, b"ttl", Some("v"));
    conns[2].call(&[b"SET", b"expire", b"w"]);
    make_hot(&mut conns, b"expire");
    assert_eq!(
        conns[3].call(&[b"PEXPIRE", b"expire", b"1500"]).as_deref(),
        Some("1")
    );
    everyone_reads(&mut conns, b"expire", Some("w"));
    thread::sleep(Duration::from_millis(2_600));
    everyone_reads(&mut conns, b"ttl", None);
    everyone_reads(&mut conns, b"expire", None);

    // PERSIST and a new value reach the copies as well.
    conns[0].call(&[b"SET", b"persist", b"x", b"EX", b"100"]);
    make_hot(&mut conns, b"persist");
    assert_eq!(
        conns[1].call(&[b"PERSIST", b"persist"]).as_deref(),
        Some("1")
    );
    conns[2].call(&[b"SET", b"persist", b"41"]);
    assert_eq!(conns[3].call(&[b"INCR", b"persist"]).as_deref(), Some("42"));
    everyone_reads(&mut conns, b"persist", Some("42"));
    for conn in &mut conns {
        assert_eq!(conn.call(&[b"TTL", b"persist"]).as_deref(), Some("-1"));
    }
}

/// A snapshot holds the keys of the shards only: a restart finds every key
/// once, with the value of the last acknowledged write, however many
/// threads had copies of it.
#[test]
fn copies_are_not_in_a_snapshot() {
    let threads = 4;
    let dir = std::env::temp_dir().join(format!("scdb-hotkeys-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let args = ["--threads", "4", "--snapshot-dir", dir.to_str().unwrap()];
    let Some(server) = Server::start(&args) else {
        return;
    };
    let mut conns = one_per_thread(&server, threads);
    for i in 0..100 {
        let key = format!("plain:{i}").into_bytes();
        conns[i % threads].call(&[b"SET", &key, b"p"]);
    }
    for i in 0..4 {
        let key = format!("hot:{i}").into_bytes();
        conns[0].call(&[b"SET", &key, b"before"]);
        make_hot(&mut conns, &key);
    }
    assert!(stat(&mut conns[0], "hotkeys_copies") >= threads as u64 - 1);
    // Written while copied, then saved.
    for (i, conn) in conns.iter_mut().enumerate() {
        let key = format!("hot:{i}").into_bytes();
        let value = format!("after:{i}").into_bytes();
        conn.call(&[b"SET", &key, &value]);
    }
    conns[1].call(&[b"DEL", b"hot:3"]);
    assert_eq!(conns[2].call(&[b"SAVE"]).as_deref(), Some("OK"));
    assert_eq!(conns[0].number(&[b"DBSIZE"]), 103);
    drop(conns);
    drop(server);

    let Some(server) = Server::start(&args) else {
        return;
    };
    let mut conns = one_per_thread(&server, threads);
    assert_eq!(conns[0].number(&[b"DBSIZE"]), 103);
    for i in 0..3 {
        let key = format!("hot:{i}").into_bytes();
        let value = format!("after:{i}");
        everyone_reads(&mut conns, &key, Some(&value));
    }
    everyone_reads(&mut conns, b"hot:3", None);
    assert_eq!(stat(&mut conns[0], "hotkeys_copies"), 0);
    drop(conns);
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}
