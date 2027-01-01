//! Integration tests of `--max-memory-policy`: a full server that evicts
//! goes on accepting writes within its limit, and what it may not evict
//! stays.
//!
//! Like `server.rs`, these start the real server binary; see
//! `common::process` for when they are skipped. The policy itself is tested
//! in `shardcoredb-storage`; here it is the way from the option to the
//! store, and what the server adds: several shards, commands that write
//! several keys, copies of hot keys, snapshots.
#![cfg(target_os = "linux")]

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use common::process::{Server, TempDir, info, info_text};
use common::script::{Rng, request};
use common::silence::Patient;

const MIB: usize = 1 << 20;
const OOM: &str = "-OOM the shard is out of memory";

/// A connection that reads replies one at a time.
struct Conn {
    stream: TcpStream,
    reader: BufReader<Patient>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    /// `+...`, `-...` or `:...`, whole.
    Line(String),
    Bulk(Option<Vec<u8>>),
}

impl Conn {
    fn new(server: &Server) -> Self {
        let stream = server.connect();
        let reader = BufReader::with_capacity(1 << 16, Patient(stream.try_clone().unwrap()));
        Self { stream, reader }
    }

    fn line(&mut self) -> String {
        let mut line = String::new();
        self.reader.read_line(&mut line).expect("read a reply");
        assert!(line.ends_with("\r\n"), "incomplete reply {line:?}");
        line.truncate(line.len() - 2);
        line
    }

    fn reply(&mut self) -> Reply {
        let line = self.line();
        let Some(len) = line.strip_prefix('$') else {
            return Reply::Line(line);
        };
        let Ok(len) = len.parse::<usize>() else {
            assert_eq!(len, "-1");
            return Reply::Bulk(None);
        };
        let mut value = vec![0; len + 2];
        self.reader.read_exact(&mut value).expect("read a value");
        value.truncate(len);
        Reply::Bulk(Some(value))
    }

    fn call(&mut self, args: &[&[u8]]) -> Reply {
        self.stream.write_all(&request(args)).unwrap();
        self.reply()
    }

    fn line_of(&mut self, args: &[&[u8]]) -> String {
        match self.call(args) {
            Reply::Line(line) => line,
            other => panic!("unexpected reply {other:?}"),
        }
    }

    fn number(&mut self, args: &[&[u8]]) -> i64 {
        let line = self.line_of(args);
        line.strip_prefix(':')
            .and_then(|number| number.parse().ok())
            .unwrap_or_else(|| panic!("unexpected reply {line:?}"))
    }

    fn get(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        match self.call(&[b"GET", key]) {
            Reply::Bulk(value) => value,
            other => panic!("unexpected reply {other:?}"),
        }
    }

    /// Sends the commands of a pipeline and returns their replies. Short
    /// enough for the buffers on the way, so nothing has to read meanwhile.
    fn pipeline(&mut self, commands: &[Vec<u8>]) -> Vec<Reply> {
        self.stream.write_all(&commands.concat()).unwrap();
        commands.iter().map(|_| self.reply()).collect()
    }

    /// The keys there are and the keys evicted, of one moment on each
    /// shard: between two commands the event loop may evict more.
    fn keys_and_evicted(&mut self) -> (usize, usize) {
        let text = info_text(&mut self.stream, "all");
        let number = |name: &str| {
            let (_, rest) = text.split_once(name)?;
            let end = rest.find(|c: char| !c.is_ascii_digit())?;
            rest[..end].parse().ok()
        };
        (
            number("\r\ndb0:keys=").unwrap_or(0),
            number("\r\nevicted_keys:").expect("a number of evicted keys"),
        )
    }

    fn figure(&mut self, section: &str, name: &str) -> usize {
        info(&mut self.stream, section, name)
            .parse()
            .unwrap_or_else(|_| panic!("{name} is not a number"))
    }
}

fn start(threads: usize, limit: usize, policy: &str, more: &[&str]) -> Option<Server> {
    let (threads, limit) = (threads.to_string(), limit.to_string());
    let mut args = vec!["--threads", &threads, "--max-memory", &limit];
    args.extend(["--max-memory-policy", policy]);
    args.extend(more);
    Server::start(&args)
}

/// The value of `key`, as every test here writes it: it says whose it is.
fn value_of(key: &str, len: usize) -> Vec<u8> {
    let mut value = format!("<{key}>").into_bytes();
    value.resize(len.max(value.len()), b'.');
    value
}

/// Writes keys `tag:0`, ... `tag:<count - 1>`, each with a value of `len`
/// bytes, with `options` behind each `SET`. None may be refused.
fn flood(conn: &mut Conn, tag: &str, count: usize, len: usize, options: &[&[u8]]) {
    let batch = (32 * 1024 / (len + 64)).clamp(1, 128);
    for from in (0..count).step_by(batch) {
        let commands: Vec<_> = (from..(from + batch).min(count))
            .map(|i| {
                let key = format!("{tag}:{i}");
                let value = value_of(&key, len);
                let mut args: Vec<&[u8]> = vec![b"SET", key.as_bytes(), &value];
                args.extend(options);
                request(&args)
            })
            .collect();
        for reply in conn.pipeline(&commands) {
            assert_eq!(reply, Reply::Line("+OK".to_owned()), "{tag}, from {from}");
        }
    }
}

/// The log holds no more segments than the limit allows; the threads can
/// each keep one more to use again.
fn assert_within(conn: &mut Conn, threads: usize, limit: usize) {
    let segments = conn.figure("memory", "log_segments");
    assert!(
        segments <= limit / MIB + threads,
        "{segments} segments under a limit of {limit} bytes"
    );
}

#[test]
fn a_full_server_goes_on_accepting_writes() {
    const THREADS: usize = 2;
    const LIMIT: usize = 24 * MIB;
    const CLIENTS: usize = 4;
    for len in [32, 1_000, 20_000] {
        let Some(server) = start(THREADS, LIMIT, "allkeys-clock", &[]) else {
            return;
        };
        // Four times the limit.
        let count = 4 * LIMIT / (len + 32) / CLIENTS;
        thread::scope(|scope| {
            for client in 0..CLIENTS {
                let server = &server;
                scope.spawn(move || {
                    let mut conn = Conn::new(server);
                    flood(&mut conn, &format!("c{client}"), count, len, &[]);
                });
            }
        });
        let mut conn = Conn::new(&server);
        assert_within(&mut conn, THREADS, LIMIT);
        assert_eq!(
            info(&mut conn.stream, "memory", "maxmemory_policy"),
            "allkeys-clock"
        );
        let (keys, evicted) = conn.keys_and_evicted();
        assert!(evicted > 0);
        assert_eq!(keys + evicted, CLIENTS * count, "{len}");
        // Most of the limit is in use, and what is there is right.
        assert!(keys * (len + 8) > LIMIT / 2, "{keys} keys of {len} bytes");
        // Whose they are depends on which client was done last.
        let step = count / 500 + 1;
        let mut found = 0;
        for client in 0..CLIENTS {
            for i in (0..count).step_by(step) {
                let key = format!("c{client}:{i}");
                if let Some(value) = conn.get(key.as_bytes()) {
                    assert_eq!(value, value_of(&key, len));
                    found += 1;
                }
            }
        }
        assert!(found * step > keys / 2, "{found} found of {keys} keys");
    }
}

#[test]
fn keys_in_use_survive_a_scan() {
    let Some(server) = start(2, 32 * MIB, "allkeys-clock", &[]) else {
        return;
    };
    let mut conn = Conn::new(&server);
    const HOT: usize = 5_000;
    flood(&mut conn, "hot", HOT, 500, &[]);
    let mut rng = Rng::new(0xe1);
    let (mut reads, mut lost) = (0, 0);
    // Five times the limit, a kilobyte each, once.
    for round in 0..1_600 {
        flood(&mut conn, &format!("cold{round}"), 100, 1_000, &[]);
        let keys: Vec<_> = (0..250).map(|_| rng.below(HOT)).collect();
        let commands: Vec<_> = keys
            .iter()
            .map(|i| request(&[b"GET", format!("hot:{i}").as_bytes()]))
            .collect();
        for (i, reply) in keys.iter().zip(conn.pipeline(&commands)) {
            reads += 1;
            let key = format!("hot:{i}");
            match reply {
                Reply::Bulk(Some(value)) => assert_eq!(value, value_of(&key, 500)),
                Reply::Bulk(None) => {
                    lost += 1;
                    let value = value_of(&key, 500);
                    assert_eq!(conn.line_of(&[b"SET", key.as_bytes(), &value]), "+OK");
                }
                other => panic!("unexpected reply {other:?}"),
            }
        }
    }
    assert!(conn.figure("stats", "evicted_keys") > 100_000);
    assert!(lost * 100 < reads, "{lost} of {reads} reads missed");
}

#[test]
fn volatile_clock_evicts_only_keys_with_a_time_to_live() {
    let Some(server) = start(1, 16 * MIB, "volatile-clock", &[]) else {
        return;
    };
    let mut conn = Conn::new(&server);
    const KEPT: usize = 6_000;
    flood(&mut conn, "kept", KEPT, 1_000, &[]);
    flood(&mut conn, "cache", 60_000, 1_000, &[b"EX", b"100000"]);
    assert_within(&mut conn, 1, 16 * MIB);
    assert!(conn.figure("stats", "evicted_keys") > 0);
    for i in 0..KEPT {
        let key = format!("kept:{i}");
        assert_eq!(conn.get(key.as_bytes()), Some(value_of(&key, 1_000)));
    }
    // Keys without one take the room of the others, until there are none.
    let value = vec![b'v'; 1_000];
    let mut stored = 0;
    let refused = loop {
        let key = format!("more:{stored}");
        match conn.line_of(&[b"SET", key.as_bytes(), &value]).as_str() {
            "+OK" => stored += 1,
            refused => break refused.to_owned(),
        }
        assert!(stored < 16_000, "the server never refused a write");
    };
    assert_eq!(refused, OOM);
    assert!(stored > 6_000, "{stored}");
    let lasting = conn.number(&[b"DBSIZE"]) as usize;
    assert!(lasting < KEPT + stored + 200, "{lasting} keys");
    for i in 0..stored {
        assert_eq!(conn.number(&[b"EXISTS", format!("more:{i}").as_bytes()]), 1);
    }
}

/// Commands that go on from what a key holds do not lose it to their own
/// search for room.
#[test]
fn counters_and_deadlines_survive_their_own_writes() {
    let Some(server) = start(1, 8 * MIB, "allkeys-clock", &[]) else {
        return;
    };
    let mut conn = Conn::new(&server);
    let filler = vec![b'f'; 3_000];
    assert_eq!(
        conn.line_of(&[b"SET", b"counter", b"0", b"EX", b"100000"]),
        "+OK"
    );
    // The number of digits changes 5 times and each time the item is
    // written anew; a time limit put on and taken off does the same.
    for n in 1..=20_000 {
        assert_eq!(conn.number(&[b"INCR", b"counter"]), n);
        let key = format!("t:{n}");
        let commands = [
            request(&[b"SET", format!("n:{n}").as_bytes(), &filler]),
            request(&[b"SET", key.as_bytes(), b"value"]),
            request(&[b"EXPIRE", key.as_bytes(), b"100000"]),
            request(&[b"SET", key.as_bytes(), b"another value", b"XX", b"KEEPTTL"]),
            request(&[b"PERSIST", key.as_bytes()]),
            request(&[b"GET", key.as_bytes()]),
        ];
        let ok = Reply::Line("+OK".to_owned());
        let one = Reply::Line(":1".to_owned());
        assert_eq!(
            conn.pipeline(&commands),
            [
                ok.clone(),
                ok.clone(),
                one.clone(),
                ok,
                one,
                Reply::Bulk(Some(b"another value".to_vec()))
            ],
            "{n}"
        );
    }
    assert!(conn.number(&[b"TTL", b"counter"]) > 90_000);
    assert!(conn.figure("stats", "evicted_keys") > 10_000);
}

#[test]
fn a_multi_key_write_keeps_its_own_keys_or_is_refused() {
    const THREADS: usize = 2;
    let Some(server) = start(THREADS, 16 * MIB, "allkeys-clock", &[]) else {
        return;
    };
    let mut conn = Conn::new(&server);
    flood(&mut conn, "old", 40_000, 1_000, &[]);

    // None of the pairs of a command is evicted for a later one, or it is
    // refused. Once it has been answered they are keys like others, and the
    // event loop may evict ahead: of a command that writes much of a shard
    // the first pairs, of a small one none.
    let pairs = |tag: &str, count: usize| -> Vec<(String, Vec<u8>)> {
        (0..count)
            .map(|i| {
                let key = format!("{tag}:{i}");
                let value = value_of(&key, 3_000);
                (key, value)
            })
            .collect()
    };
    let command = |name: &'static str, pairs: &[(String, Vec<u8>)]| {
        let mut args: Vec<&[u8]> = vec![name.as_bytes()];
        for (key, value) in pairs {
            args.extend([key.as_bytes(), value]);
        }
        request(&args)
    };
    let there = |conn: &mut Conn, pairs: &[(String, Vec<u8>)]| {
        let mut there = 0;
        for (key, value) in pairs {
            if let Some(found) = conn.get(key.as_bytes()) {
                assert!(found == *value, "{key} has another value");
                there += 1;
            }
        }
        there
    };
    // Half a MiB and 3 MiB for each of the shards, which hold 8 at most.
    // MSETNX wants all its keys on one shard.
    for round in 0..8 {
        for (name, tag, count, ok) in [
            ("MSET", "m", 300, "+OK"),
            ("MSET", "l", 2_000, "+OK"),
            ("MSETNX", "{one}", 150, ":1"),
            ("MSETNX", "{one}l", 1_000, ":1"),
        ] {
            let pairs = pairs(&format!("{tag}{round}"), count);
            assert_eq!(
                conn.pipeline(&[command(name, &pairs)]),
                [Reply::Line(ok.to_owned())],
                "{name} of {count}, round {round}"
            );
            let there = there(&mut conn, &pairs);
            let least = if count < 1_000 { count } else { count / 2 };
            assert!(there >= least, "{there} of {count}, round {round}");
        }
    }

    // More than a shard can hold: refused, and nothing was evicted for it
    // or written.
    let (keys, evicted) = conn.keys_and_evicted();
    for name in ["MSET", "MSETNX"] {
        let one = pairs("{big}", 4_000);
        let refused = conn.pipeline(&[command(name, &one)]);
        assert_eq!(refused, [Reply::Line(OOM.to_owned())], "{name}");
        assert_eq!(conn.number(&[b"EXISTS", b"{big}:0"]), 0);
    }
    // The event loop may have evicted ahead meanwhile: one segment's worth
    // per shard, not the megabytes that were asked for.
    let (left, now_evicted) = conn.keys_and_evicted();
    assert!(now_evicted - evicted <= 2_500, "{evicted}, {now_evicted}");
    assert_eq!(left + now_evicted, keys + evicted);
    // Both shards refuse their part.
    let both = pairs("both", 8_000);
    assert_eq!(
        conn.pipeline(&[command("MSET", &both)]),
        [Reply::Line(OOM.to_owned())]
    );
    assert_eq!(conn.line_of(&[b"SET", b"after", b"v"]), "+OK");
}

/// What a command of a transaction has written is there for those behind it,
/// also if the shard has to evict in the middle of the transaction. With one
/// thread the shard carries it out without being asked first.
#[test]
fn a_transaction_keeps_its_own_keys() {
    for (policy, options) in [
        ("allkeys-clock", &[][..]),
        ("volatile-clock", &[&b"EX"[..], b"100000"][..]),
    ] {
        let Some(server) = start(1, 8 * MIB, policy, &["--hot-keys", "off"]) else {
            return;
        };
        let mut conn = Conn::new(&server);
        let mut rng = Rng::new(1);
        let set = |rng: &mut Rng, key: &str, len: usize| {
            let mut args: Vec<&[u8]> = vec![b"SET", key.as_bytes()];
            let value = value_of(key, len.max(1 + rng.below(20_000)));
            args.push(&value);
            args.extend(options);
            request(&args)
        };
        let (mut carried_out, mut lost) = (0, 0);
        for round in 0..600 {
            let fill: Vec<_> = (0..20)
                .map(|_| {
                    let key = format!("k{}", rng.below(2_000));
                    set(&mut rng, &key, 0)
                })
                .collect();
            conn.pipeline(&fill);
            let (own, counter) = (format!("own{round}"), format!("counter{round}"));
            let mut commands = vec![request(&[b"MULTI"]), set(&mut rng, &own, 15_000)];
            commands.push(request(&[b"INCR", counter.as_bytes()]));
            for _ in 0..60 {
                let key = format!("k{}", rng.below(2_000));
                commands.push(set(&mut rng, &key, 0));
            }
            commands.push(request(&[b"EXISTS", own.as_bytes()]));
            commands.push(request(&[b"INCR", counter.as_bytes()]));
            conn.pipeline(&commands);
            let head = conn.pipeline(&[request(&[b"EXEC"])]);
            let Reply::Line(head) = &head[0] else {
                panic!("{head:?}")
            };
            if head.starts_with("-EXECABORT") {
                continue;
            }
            assert_eq!(head, "*64");
            let replies: Vec<Reply> = (0..64).map(|_| conn.reply()).collect();
            carried_out += 1;
            let line = |at: usize| match &replies[at] {
                Reply::Line(line) => line.as_str(),
                Reply::Bulk(_) => "a value",
            };
            assert!(
                (0..1).chain(2..62).all(|at| line(at) == "+OK"),
                "{replies:?}"
            );
            lost += usize::from((line(1), line(62), line(63)) != (":1", ":1", ":2"));
        }
        assert!(carried_out > 300, "{carried_out} with {policy}");
        assert_eq!(lost, 0, "of {carried_out} with {policy}");
    }
}

/// What is refused has cost no other key, and what was stored without a
/// policy is with one.
#[test]
fn a_refused_write_leaves_the_other_keys_alone() {
    for policy in ["noeviction", "allkeys-clock", "volatile-clock"] {
        let Some(server) = start(1, 16 * MIB, policy, &[]) else {
            return;
        };
        let mut conn = Conn::new(&server);
        // 12 MiB, written over by one command.
        let value = vec![b'v'; 4_000];
        let keys: Vec<_> = (0..3_000).map(|i| format!("k:{i:04}")).collect();
        for some in keys.chunks(8) {
            let commands: Vec<_> = some
                .iter()
                .map(|key| request(&[b"SET", key.as_bytes(), &value]))
                .collect();
            for reply in conn.pipeline(&commands) {
                assert_eq!(reply, Reply::Line("+OK".to_owned()), "{policy}");
            }
        }
        let mut args: Vec<&[u8]> = vec![b"MSET"];
        for key in &keys {
            args.extend([key.as_bytes(), &value]);
        }
        assert_eq!(conn.line_of(&args), "+OK", "{policy}");
        assert_eq!(conn.number(&[b"DBSIZE"]), 3_000, "{policy}");

        // A value for which there is no room next to what the cleaner and
        // the head need, in place of a small one.
        assert_eq!(conn.line_of(&[b"SET", b"big", b"small"]), "+OK");
        let (_, evicted) = conn.keys_and_evicted();
        let big = vec![b'b'; 14 * MIB + 1];
        for _ in 0..3 {
            assert_eq!(conn.line_of(&[b"SET", b"big", &big]), OOM, "{policy}");
        }
        assert_eq!(conn.get(b"big"), Some(b"small".to_vec()), "{policy}");
        // The event loop may evict a segment's worth ahead.
        let (left, now_evicted) = conn.keys_and_evicted();
        assert!(now_evicted - evicted <= 600, "{evicted}, {now_evicted}");
        assert_eq!(left + now_evicted, 3_001, "{policy}");
    }
}

/// A key with copies on the other threads is not evicted, though the reads
/// the copies answer never reach its owner: a copy would outlive it.
#[test]
fn a_key_with_copies_is_not_evicted() {
    const THREADS: usize = 4;
    let Some(server) = start(THREADS, 32 * MIB, "allkeys-clock", &["--hot-keys", "on"]) else {
        return;
    };
    let mut conns: Vec<Option<Conn>> = (0..THREADS).map(|_| None).collect();
    for _ in 0..2_000 {
        let mut conn = Conn::new(&server);
        let core = conn.number(&[b"DEBUG", b"CORE"]) as usize;
        conns[core].get_or_insert(conn);
        if conns.iter().all(Option::is_some) {
            break;
        }
    }
    let mut conns: Vec<Conn> = conns.into_iter().map(Option::unwrap).collect();
    let key = b"hot";
    assert_eq!(conns[0].line_of(&[b"SET", key, b"value"]), "+OK");
    let owner = conns[0].number(&[b"DEBUG", b"SHARD", key]) as usize;
    let reads: Vec<_> = (0..256).map(|_| request(&[b"GET", key])).collect();
    let everyone_reads = |conns: &mut [Conn]| {
        for conn in conns {
            for reply in conn.pipeline(&reads) {
                assert_eq!(reply, Reply::Bulk(Some(b"value".to_vec())));
            }
        }
    };
    let copies = |conns: &mut [Conn]| {
        conns
            .iter_mut()
            .map(|conn| conn.number(&[b"DEBUG", b"COPY", key]))
            .sum::<i64>()
    };
    let started = Instant::now();
    while copies(&mut conns) < THREADS as i64 - 1 {
        everyone_reads(&mut conns);
        assert!(started.elapsed() < Duration::from_secs(20), "not copied");
    }
    // From here on only the copies are read, while ten times the limit
    // goes through the shards.
    let other = (owner + 1) % THREADS;
    let evicted = conns[owner].figure("stats", "evicted_keys");
    let mut kept = 0;
    for round in 0..320 {
        flood(&mut conns[other], &format!("f{round}"), 1_000, 1_000, &[]);
        let copied = conns[other].number(&[b"DEBUG", b"COPY", key]) == 1;
        let value = conns[other].get(key);
        // While there are copies the owner has the key as well. (The owner
        // gives them up in time, for want of reads of its own.)
        if copied {
            kept += 1;
            assert_eq!(value.as_deref(), Some(&b"value"[..]), "round {round}");
        }
    }
    assert!(kept > 0);
    assert!(conns[owner].figure("stats", "evicted_keys") > evicted + 100_000);
    // Nobody reads a value that is not there: a write is seen by all, and
    // so is its end.
    let there = conns[owner].number(&[b"EXISTS", key]);
    assert_eq!(conns[owner].number(&[b"DEL", key]), there);
    for conn in &mut conns {
        assert_eq!(conn.get(key), None);
    }
}

fn wait_for_snapshot(conn: &mut Conn) {
    let started = Instant::now();
    while conn.figure("persistence", "rdb_bgsave_in_progress") != 0 {
        assert!(started.elapsed() < Duration::from_secs(60), "never saved");
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        info(&mut conn.stream, "persistence", "rdb_last_bgsave_status"),
        "ok"
    );
}

#[test]
fn a_snapshot_taken_while_keys_are_evicted_loads_again() {
    const LIMIT: usize = 32 * MIB;
    let dir = TempDir::new("eviction-snapshot");
    let path = dir.path().to_str().unwrap();
    let snapshots = ["--snapshot-dir", path];
    let Some(server) = start(2, LIMIT, "allkeys-clock", &snapshots) else {
        return;
    };
    let mut conn = Conn::new(&server);
    flood(&mut conn, "before", 60_000, 1_000, &[]);
    // What the snapshot must hold: the keys there are at this moment, once
    // the event loop has done with evicting ahead.
    let mut evicted = conn.figure("stats", "evicted_keys");
    loop {
        thread::sleep(Duration::from_millis(50));
        let now = conn.figure("stats", "evicted_keys");
        if now == evicted {
            break;
        }
        evicted = now;
    }
    let mut here = Vec::new();
    for from in (0..60_000).step_by(1_000) {
        let commands: Vec<_> = (from..from + 1_000)
            .map(|i| request(&[b"EXISTS", format!("before:{i}").as_bytes()]))
            .collect();
        let replies = conn.pipeline(&commands);
        let found = replies.iter().enumerate();
        here.extend(
            found
                .filter(|(_, reply)| **reply == Reply::Line(":1".to_owned()))
                .map(|(i, _)| from + i),
        );
    }
    let keys = conn.number(&[b"DBSIZE"]);
    assert_eq!(keys as usize, here.len());
    let saving = conn.line_of(&[b"BGSAVE"]);
    assert_eq!(saving, "+Background saving started");
    // All of them are evicted while it is written, or soon after.
    flood(&mut conn, "after", 60_000, 1_000, &[]);
    wait_for_snapshot(&mut conn);
    assert!(conn.figure("stats", "evicted_keys") > evicted + 30_000);
    let saved = conn.figure("persistence", "snapshot_last_keys");
    assert!(
        saved.abs_diff(here.len()) <= 4_000,
        "{saved} keys saved, {} were there",
        here.len()
    );
    assert_eq!(server.stop(libc::SIGTERM).code(), Some(0));

    // Into the same memory, and with the threads doubled.
    for threads in [2, 4] {
        let Some(server) = start(threads, LIMIT, "allkeys-clock", &snapshots) else {
            return;
        };
        let mut conn = Conn::new(&server);
        let (loaded, evicted) = conn.keys_and_evicted();
        assert_eq!(loaded + evicted, saved, "{threads} threads");
        assert_within(&mut conn, threads, LIMIT);
        let mut found = 0;
        for i in &here {
            let key = format!("before:{i}");
            if let Some(value) = conn.get(key.as_bytes()) {
                assert_eq!(value, value_of(&key, 1_000));
                found += 1;
            }
        }
        // It holds keys of that moment, and nothing else but what had been
        // written in the few iterations until each shard began.
        assert!(found + 4_000 >= loaded, "{found} of {loaded}");
        flood(&mut conn, "again", 20_000, 1_000, &[]);
        assert_eq!(server.stop(libc::SIGTERM).code(), Some(0));
    }

    // Into half of it: the server that evicts keeps what fits, the one that
    // does not refuses to start with a part of it.
    let half = LIMIT / 2;
    let Some(server) = start(2, half, "allkeys-clock", &snapshots) else {
        return;
    };
    let mut conn = Conn::new(&server);
    let (loaded, evicted) = conn.keys_and_evicted();
    assert!(loaded > 8_000 && loaded < saved, "{loaded} of {saved}");
    assert_eq!(loaded + evicted, saved);
    assert_within(&mut conn, 2, half);
    assert_eq!(server.stop(libc::SIGTERM).code(), Some(0));
    let half = half.to_string();
    let output = Command::new(env!("CARGO_BIN_EXE_shardcoredb"))
        .args(["--port", "0", "--threads", "2", "--max-memory", &half])
        .args(snapshots)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let message = String::from_utf8_lossy(&output.stderr);
    assert!(message.contains("cannot load the snapshot"), "{message}");
}

/// How long the threads of the server have run or waited for a processor.
/// A thread that never sleeps gets on by a second per second, however busy
/// the machine is.
fn awake(server: &Server) -> Duration {
    let tasks = std::fs::read_dir(format!("/proc/{}/task", server.pid())).unwrap();
    let nanos = tasks.map(|task| {
        let times = std::fs::read_to_string(task.unwrap().path().join("schedstat")).unwrap();
        let times = times.split_whitespace().take(2);
        times.map(|time| time.parse::<u64>().unwrap()).sum::<u64>()
    });
    Duration::from_nanos(nanos.sum())
}

/// The event loop does not sleep while the cleaner has something to do. Here
/// the cleaner finds the last key with a time to live by itself, before the
/// sweep, which has many keys to look at, and has nothing to look for after
/// it.
#[test]
fn a_server_sleeps_when_the_last_deadline_has_passed() {
    let Some(server) = start(1, 256 * MIB, "allkeys-clock", &[]) else {
        return;
    };
    let mut conn = Conn::new(&server);
    flood(&mut conn, "before", 200_000, 20, &[]);
    flood(&mut conn, "short", 1_000, 3_000, &[b"PX", b"12000"]);
    flood(&mut conn, "after", 50_000, 20, &[]);
    // One is left, in a segment of its own.
    let others = (0..1_000).filter(|&i| i != 500);
    let dels: Vec<_> = others
        .map(|i| request(&[b"DEL", format!("short:{i}").as_bytes()]))
        .collect();
    conn.pipeline(&dels);
    let begun = Instant::now();
    while conn.number(&[b"DBSIZE"]) > 250_000 {
        assert!(begun.elapsed().as_secs() < 60, "a key stays");
        thread::sleep(Duration::from_millis(100));
    }
    let begun = Instant::now();
    loop {
        let before = awake(&server);
        thread::sleep(Duration::from_secs(1));
        let awake = awake(&server) - before;
        if awake < Duration::from_millis(300) {
            break;
        }
        assert!(
            begun.elapsed().as_secs() < 30,
            "awake for {awake:?} of a second with nothing to do"
        );
    }
}

/// `noeviction`, given or not, is the server there was: it refuses.
#[test]
fn noeviction_is_the_default_and_refuses() {
    let limit = (8 * MIB).to_string();
    for more in [&[][..], &["--max-memory-policy", "noeviction"]] {
        let mut args = vec!["--threads", "1", "--max-memory", &limit];
        args.extend(more);
        let Some(server) = Server::start(&args) else {
            return;
        };
        let mut conn = Conn::new(&server);
        let value = vec![b'v'; 1_000];
        let mut stored = 0;
        while conn.line_of(&[b"SET", format!("k:{stored}").as_bytes(), &value]) == "+OK" {
            stored += 1;
            assert!(stored < 10_000);
        }
        assert_eq!(conn.line_of(&[b"SET", b"other", &value]), OOM);
        assert_eq!(conn.number(&[b"DBSIZE"]), stored);
        let memory = info_text(&mut conn.stream, "memory");
        assert!(memory.contains("maxmemory_policy:noeviction\r\n"));
        assert_eq!(conn.figure("stats", "evicted_keys"), 0);
        assert_eq!(conn.figure("stats", "evicted_used_keys"), 0);
    }
}

#[test]
fn options_that_do_not_go_together_are_refused_at_startup() {
    let refused = |args: &[&str], parts: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_shardcoredb"))
            .args(["--port", "0"])
            .args(args)
            .output()
            .unwrap();
        let message = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{args:?}");
        for part in parts {
            assert!(message.contains(part), "no {part:?} in {message}");
        }
    };
    let policy = ["--max-memory-policy", "allkeys-clock"];
    refused(&policy, &["--max-memory-policy", "set --max-memory"]);
    refused(
        &[&policy[..], &["--threads", "2", "--max-memory", "16777215"]].concat(),
        &["8 MiB (8388608 bytes) per thread"],
    );
    refused(
        &["--max-memory-policy", "allkeys-lru"],
        &["'allkeys-lru' is a policy of Redis", "'allkeys-clock'"],
    );
    refused(
        &["--max-memory-policy", "volatile-ttl"],
        &["'volatile-ttl' is a policy of Redis", "'volatile-clock'"],
    );
    refused(
        &["--max-memory-policy", "lru"],
        &["noeviction", "allkeys-clock", "volatile-clock"],
    );
    refused(&["--max-memory-policy"], &["needs a value"]);

    // With --peers, and before anything is written.
    #[cfg(feature = "replication")]
    for policy in ["allkeys-clock", "volatile-clock"] {
        let dir = TempDir::new("eviction-peers");
        let data = dir.path().join("data");
        let mut args = common::process::node_args(&data);
        args.extend(
            ["--threads", "1", "--max-memory", "67108864"]
                .into_iter()
                .chain(["--max-memory-policy", policy])
                .map(str::to_owned),
        );
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        refused(&args, &["a server with --peers evicts nothing"]);
        assert!(!data.exists(), "a data directory was made");
    }
}
