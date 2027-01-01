//! Integration tests of the memory limit (`--max-memory`): writes are
//! refused when the shard is full, and only then.
//!
//! Like `server.rs`, these start the real server binary; see
//! `common::process` for when they are skipped.
#![cfg(target_os = "linux")]

mod common;

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

use common::process::{IO_TIMEOUT, Server, TempDir, expect, info, replicated, roundtrip};
use common::script::{Rng, bulk, request};

const MIB: usize = 1 << 20;

fn count(stream: &mut TcpStream, section: &str, name: &str) -> usize {
    info(stream, section, name)
        .parse()
        .unwrap_or_else(|_| panic!("{name} is not a number"))
}

/// Sends `requests` and returns the first line of each of the `replies`
/// replies, none of which may be a bulk string.
fn exchange(stream: &mut TcpStream, requests: &[u8], replies: usize) -> Vec<String> {
    stream.write_all(requests).unwrap();
    let mut reader = BufReader::new(&mut *stream);
    let lines = (0..replies)
        .map(|_| {
            let mut line = String::new();
            reader.read_line(&mut line).expect("read a reply");
            line.trim_end().to_owned()
        })
        .collect();
    assert!(reader.buffer().is_empty());
    lines
}

/// Stores keys `tag:0`, `tag:1`, ... with values of `len` bytes until the
/// server refuses one. Returns how many were stored.
fn fill(stream: &mut TcpStream, tag: &str, len: usize) -> usize {
    let value = vec![b'v'; len];
    let mut stored = 0;
    loop {
        // A pipeline at a time. Once a write is refused, the ones behind it
        // in the pipeline can still fit if they are smaller, but these are
        // all of one size.
        let batch = if len > 4096 { 4 } else { 64 };
        let mut requests = Vec::new();
        for i in stored..stored + batch {
            requests.extend(request(&[
                b"SET",
                format!("{tag}:{i:06}").as_bytes(),
                &value,
            ]));
        }
        let replies = exchange(stream, &requests, batch);
        let accepted = replies.iter().take_while(|reply| *reply == "+OK").count();
        stored += accepted;
        if accepted < batch {
            for reply in &replies[accepted..] {
                assert!(
                    reply.starts_with("-OOM "),
                    "unexpected reply to a SET on a full server: {reply:?}"
                );
            }
            return stored;
        }
        assert!(stored < 1_000_000, "the server never refused a write");
    }
}

/// Bursts of overwrites that arrive in one pipeline per connection produce
/// garbage far faster than the cleaner's steps between requests collect
/// it, so the log reaches the limit while nearly all of it is garbage. The
/// writes must then make the cleaner reclaim it, and none may be refused.
#[test]
fn bursts_of_overwrites_find_room_in_the_garbage() {
    const CONNECTIONS: usize = 4;
    const KEYS: usize = 2_000;
    const COMMANDS: usize = 150_000;
    const LIMIT: usize = 16 * MIB;
    let limit = LIMIT.to_string();
    // One thread: every command is executed by the thread that read it, a
    // whole receive ring of them per iteration of the event loop.
    let Some(server) = Server::start(&["--threads", "1", "--max-memory", &limit]) else {
        return;
    };

    // About 2 MiB of values at any time, an eighth of the limit, written
    // seventy-five times over: ten times the limit.
    let clients: Vec<_> = (0..CONNECTIONS)
        .map(|id| {
            let mut c = server.connect();
            thread::spawn(move || {
                let mut rng = Rng::new(0xb0257 + id as u64);
                let mut last = HashMap::new();
                let mut requests = Vec::new();
                for _ in 0..COMMANDS {
                    let key = format!("burst:{id}:{}", rng.below(KEYS)).into_bytes();
                    let len = rng.between(100, 400);
                    let value = vec![b'a' + (len % 26) as u8; len];
                    requests.extend(request(&[b"SET", &key, &value]));
                    last.insert(key, value);
                }
                assert!(requests.len() > 2 * LIMIT);
                let mut writer = c.try_clone().unwrap();
                let writing = thread::spawn(move || writer.write_all(&requests).unwrap());
                expect(&mut c, &b"+OK\r\n".repeat(COMMANDS));
                writing.join().unwrap();
                // What the keys hold is what was written last.
                for (key, value) in &last {
                    roundtrip(&mut c, &[b"GET", key], &bulk(value));
                }
            })
        })
        .collect();
    let mut failed = false;
    for client in clients {
        failed |= client.join().is_err();
    }
    assert!(!failed, "a write was refused or lost (see above)");

    // The log did fill up, and the cleaner made the room.
    let mut c = server.connect();
    assert!(count(&mut c, "stats", "log_cleaner_segments") > 0);
    assert!(count(&mut c, "memory", "log_segments") <= LIMIT / MIB + 1);
    assert_eq!(count(&mut c, "memory", "maxmemory"), LIMIT);
}

/// A server that holds as much as it may answers writes with `-OOM` and
/// goes on serving everything else; deleting keys makes room, at once, also
/// when what was deleted is scattered over full segments.
#[test]
fn a_full_server_refuses_writes_until_keys_are_deleted() {
    const LIMIT: usize = 8 * MIB;
    const VALUE: usize = 1_000;
    let limit = LIMIT.to_string();
    let Some(server) = Server::start(&["--threads", "1", "--max-memory", &limit]) else {
        return;
    };
    let mut c = server.connect();

    let stored = fill(&mut c, "full", VALUE);
    // An item is its value, its key and 8 bytes of header. One segment of
    // the limit is kept for the cleaner, and the last segment written to
    // need not be full.
    let item = 8 + "full:000000".len() + VALUE;
    assert!(
        stored * item > LIMIT - 2 * MIB && stored * item <= LIMIT - MIB,
        "{stored} items of {item} bytes under a limit of {LIMIT}"
    );
    assert_eq!(count(&mut c, "memory", "maxmemory"), LIMIT);
    assert!(count(&mut c, "memory", "log_segments") <= LIMIT / MIB);
    assert!(count(&mut c, "memory", "log_live_bytes") == stored * item);

    // Everything that needs no new room still works.
    let value = vec![b'v'; VALUE];
    roundtrip(&mut c, &[b"GET", b"full:000000"], &bulk(&value));
    roundtrip(
        &mut c,
        &[b"SET", b"full:000001", &vec![b'w'; VALUE]],
        b"+OK\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"full:000001"], &bulk(&vec![b'w'; VALUE]));
    roundtrip(&mut c, &[b"EXISTS", b"full:000002"], b":1\r\n");
    roundtrip(&mut c, &[b"DBSIZE"], format!(":{stored}\r\n").as_bytes());
    // And what does need room is refused without doing harm: a new key, a
    // longer value, a counter, a time limit (which adds a field).
    let refused = exchange(
        &mut c,
        &[
            request(&[b"SET", b"other", &value]),
            request(&[b"SET", b"full:000003", &vec![b'x'; 2 * VALUE]]),
            request(&[b"INCR", b"counter"]),
            request(&[b"PEXPIRE", b"full:000004", b"100000"]),
        ]
        .concat(),
        4,
    );
    for reply in &refused {
        assert!(reply.starts_with("-OOM "), "{refused:?}");
    }
    roundtrip(&mut c, &[b"GET", b"full:000003"], &bulk(&value));
    roundtrip(&mut c, &[b"TTL", b"full:000004"], b":-1\r\n");
    roundtrip(&mut c, &[b"DBSIZE"], format!(":{stored}\r\n").as_bytes());

    // Every other key goes: half of every segment is dead, none is empty.
    let mut requests = Vec::new();
    for i in (0..stored).step_by(2) {
        requests.extend(request(&[b"DEL", format!("full:{i:06}").as_bytes()]));
    }
    let deleted = stored.div_ceil(2);
    let replies = exchange(&mut c, &requests, deleted);
    assert!(replies.iter().all(|reply| reply == ":1"));

    // The room is there for the very next write: it does not have to wait
    // for the cleaner to come by.
    let again = fill(&mut c, "again", VALUE);
    assert!(
        again >= deleted * 3 / 4 && again <= deleted + 2 * MIB / item,
        "{again} keys fit after {deleted} were deleted"
    );
    assert!(count(&mut c, "stats", "log_cleaner_segments") > 0);
    assert!(count(&mut c, "memory", "log_segments") <= LIMIT / MIB + 1);
    for i in [1, 3, stored - 1 - (stored % 2)] {
        let expected = if i == 1 {
            vec![b'w'; VALUE]
        } else {
            value.clone()
        };
        roundtrip(
            &mut c,
            &[b"GET", format!("full:{i:06}").as_bytes()],
            &bulk(&expected),
        );
    }
    roundtrip(&mut c, &[b"GET", b"full:000000"], b"$-1\r\n");
    roundtrip(&mut c, &[b"GET", b"again:000000"], &bulk(&value));
}

/// The garbage a full server keeps: a segment is only cleaned when at least
/// one item's worth (the largest the log stores, 4096 bytes) of it is dead
/// or unused, so writes are refused while every segment holds less than
/// that. One more deleted key in one segment, and they are not.
#[test]
fn less_than_4096_bytes_of_garbage_per_segment_is_kept() {
    const LIMIT: usize = 8 * MIB;
    const VALUE: usize = 1_000;
    let limit = LIMIT.to_string();
    let Some(server) = Server::start(&["--threads", "1", "--max-memory", &limit]) else {
        return;
    };
    let mut c = server.connect();

    // One shard, so the keys go into the log in the order they are
    // written: key i is in segment i / per_segment.
    let stored = fill(&mut c, "gc", VALUE);
    let item = 8 + "gc:000000".len() + VALUE;
    let per_segment = MIB / item;
    let tail = MIB - per_segment * item;
    let segments = stored / per_segment;
    assert_eq!(
        stored,
        segments * per_segment,
        "{stored} items of {item} bytes"
    );
    assert_eq!(segments, LIMIT / MIB - 1);

    // Three keys of every segment go: 3 * 1017 + 49 bytes of every
    // segment are then not live, less than 4096.
    let mut requests = Vec::new();
    for segment in 0..segments {
        for i in 0..3 {
            let key = format!("gc:{:06}", segment * per_segment + i);
            requests.extend(request(&[b"DEL", key.as_bytes()]));
        }
    }
    let replies = exchange(&mut c, &requests, 3 * segments);
    assert!(replies.iter().all(|reply| reply == ":1"));
    let new = request(&[b"SET", b"new", &vec![b'n'; VALUE]]);
    let reply = exchange(&mut c, &new, 1);
    assert!(reply[0].starts_with("-OOM "), "{reply:?}");
    assert_eq!(
        count(&mut c, "memory", "log_dead_bytes"),
        segments * (3 * item + tail)
    );
    assert_eq!(
        count(&mut c, "memory", "log_live_bytes"),
        (stored - 3 * segments) * item
    );
    assert_eq!(count(&mut c, "stats", "log_cleaner_segments"), 0);

    // A fourth key of the first segment: 4117 bytes there.
    roundtrip(&mut c, &[b"DEL", b"gc:000003"], b":1\r\n");
    roundtrip(&mut c, &[b"SET", b"new", &vec![b'n'; VALUE]], b"+OK\r\n");
    assert_eq!(count(&mut c, "stats", "log_cleaner_segments"), 1);
}

/// Values too large for the log have memory of their own, which counts
/// towards the limit like the log does.
#[test]
fn large_values_count_towards_the_limit() {
    const LIMIT: usize = 8 * MIB;
    const VALUE: usize = 100_000;
    let limit = LIMIT.to_string();
    let Some(server) = Server::start(&["--threads", "1", "--max-memory", &limit]) else {
        return;
    };
    let mut c = server.connect();
    let stored = fill(&mut c, "large", VALUE);
    assert!(
        stored * VALUE > LIMIT - 2 * MIB && stored * VALUE <= LIMIT - MIB,
        "{stored} values of {VALUE} bytes under a limit of {LIMIT}"
    );
    // Nothing of it is in the log.
    assert_eq!(count(&mut c, "memory", "log_live_bytes"), 0);
    assert!(count(&mut c, "memory", "used_memory") >= stored * VALUE);
    // A small write needs a segment, and there is no room for one either.
    let mut reply = [0; 5];
    c.write_all(&request(&[b"SET", b"small", b"value"]))
        .unwrap();
    c.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"-OOM ");
    let mut rest = String::new();
    BufReader::new(&mut c).read_line(&mut rest).unwrap();

    // Deleting large values makes room for it.
    for i in 0..12 {
        roundtrip(
            &mut c,
            &[b"DEL", format!("large:{i:06}").as_bytes()],
            b":1\r\n",
        );
    }
    roundtrip(&mut c, &[b"SET", b"small", b"value"], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"small"], b"$5\r\nvalue\r\n");
}

#[test]
fn a_limit_below_the_minimum_is_a_startup_error() {
    // 4 MiB per thread is the least a shard can work with.
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_shardcoredb"))
        .args(["--port", "0", "--threads", "2", "--max-memory", "8388607"])
        .output()
        .unwrap();
    let message = String::from_utf8_lossy(&output.stderr);
    // Where io_uring is unavailable the server may not get as far as
    // checking its configuration; either way it does not start.
    assert!(!output.status.success(), "{message}");
    assert!(
        message.contains("memory limit") || message.contains("io_uring"),
        "{message}"
    );
}

/// A full server starts with its own snapshot, whatever the policy, and no
/// key goes for that. The values are written so that they fill every segment
/// to the last byte, which they do not in the order of a snapshot. It is as
/// full as before then: writes are refused, or evict, until there is room.
#[test]
fn a_full_server_starts_with_its_own_snapshot() {
    if replicated() {
        return;
    }
    const LIMIT: usize = 16 * MIB;
    // With their keys of eight bytes and a header of eight, 4096 bytes.
    let values = [vec![b'a'; 4_000 - 16], vec![b'b'; 96 - 16]];
    for policy in ["noeviction", "allkeys-clock"] {
        let dir = TempDir::new("memory-limit-restart");
        let start = |threads: &str, limit: usize| {
            let limit = limit.to_string();
            let mut args = vec!["--threads", threads, "--max-memory", &limit];
            args.extend(["--max-memory-policy", policy]);
            args.extend(["--snapshot-dir", dir.path().to_str().unwrap()]);
            Server::start(&args)
        };
        let Some(server) = start("1", LIMIT) else {
            return;
        };
        let mut c = server.connect();
        let set = |i: usize| request(&[b"SET", format!("p:{i:06}").as_bytes(), &values[i % 2]]);
        // More than fits, and a hash next to it.
        let mut requests = request(&[b"HSET", b"hash", b"field", &values[0]]);
        let count_of = 2 * (LIMIT + LIMIT / 4) / 4_096;
        requests.extend((0..count_of).flat_map(set));
        let replies = exchange(&mut c, &requests, 1 + count_of);
        let refused = replies.iter().any(|reply| reply.starts_with("-OOM "));
        assert_eq!(refused, policy == "noeviction");

        let replies = exchange(&mut c, &request(&[b"BGSAVE"]), 1);
        assert!(replies[0].starts_with('+'), "{replies:?}");
        let deadline = Instant::now() + 3 * IO_TIMEOUT;
        while info(&mut c, "persistence", "rdb_bgsave_in_progress") != "0" {
            assert!(Instant::now() < deadline, "the snapshot does not end");
            thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(info(&mut c, "persistence", "rdb_last_bgsave_status"), "ok");
        // Not `DBSIZE`: a server that evicts goes on with that on its own.
        let keys = count(&mut c, "persistence", "snapshot_last_keys");
        drop((c, server));

        let server = start("1", LIMIT).expect("the server starts again");
        let mut c = server.connect();
        // Every command is an occasion for what the server does on its own.
        for _ in 0..20 {
            let found = exchange(&mut c, &request(&[b"DBSIZE"]), 1);
            assert_eq!(found, [format!(":{keys}")], "{policy}");
            thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(count(&mut c, "stats", "evicted_keys"), 0);
        // Two segments above the limit at most, and the spare one.
        assert!(count(&mut c, "memory", "log_segments") <= LIMIT / MIB + 3);
        let hash = [request(&[b"HGET", b"hash", b"field"]), bulk(&values[0])];
        c.write_all(&hash[0]).unwrap();
        expect(&mut c, &hash[1]);

        // As much again as a segment takes, so that room has to be found.
        let more: Vec<u8> = (count_of..count_of + 1_000).flat_map(set).collect();
        let replies = exchange(&mut c, &more, 1_000);
        let stored = replies.iter().filter(|reply| *reply == "+OK").count();
        if policy == "allkeys-clock" {
            assert_eq!(stored, 1_000);
        } else {
            assert!(stored < 1_000, "nothing was refused");
            let old: Vec<u8> = (0..count_of / 2)
                .flat_map(|i| request(&[b"DEL", format!("p:{i:06}").as_bytes()]))
                .collect();
            exchange(&mut c, &old, count_of / 2);
            assert_eq!(exchange(&mut c, &set(0), 1), ["+OK"]);
        }
        assert!(count(&mut c, "memory", "log_segments") <= LIMIT / MIB + 1);
        drop((c, server));

        // Under a smaller limit, or with more threads that share it, it does
        // not fit: then it says what helps, before the advice to do without.
        if policy == "noeviction" {
            let output = std::process::Command::new(env!("CARGO_BIN_EXE_shardcoredb"))
                .args(["--port", "0", "--threads", "2", "--max-memory"])
                .args([(LIMIT / 2).to_string().as_str(), "--snapshot-dir"])
                .arg(dir.path())
                .output()
                .unwrap();
            let message = String::from_utf8_lossy(&output.stderr);
            assert!(!output.status.success(), "{message}");
            let find = |text| {
                message
                    .find(text)
                    .unwrap_or_else(|| panic!("no {text:?} in {message}"))
            };
            assert!(find("out of memory") < find("higher --max-memory"));
            assert!(find("fewer --threads") < find("move the snapshot files away"));
        }
    }
}

/// The memory limit on a single replicated node. There a write is refused
/// before it is put into the shard's log, by an estimate of what the shard
/// is sure to have room for, and what is in the log is stored whatever the
/// limit says: a restart executes the log again and must end up with the
/// same keys.
#[cfg(feature = "replication")]
mod replicated_node {
    use std::fs;
    use std::path::Path;

    use super::*;

    const LIMIT: usize = 8 * MIB;

    fn start(dir: &Path, limit: usize) -> Option<Server> {
        let limit = limit.to_string();
        Server::start_node(dir, &["--threads", "1", "--max-memory", &limit])
    }

    /// What the one log file of the node's only shard holds.
    fn log_bytes(dir: &Path) -> Vec<u8> {
        let shard = dir.join("shard-0");
        let mut logs: Vec<_> = fs::read_dir(&shard)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
            .collect();
        assert_eq!(logs.len(), 1, "one segment in {}", shard.display());
        fs::read(logs.pop().unwrap()).unwrap()
    }

    /// Stores keys `tag:0`, `tag:1`, ... with values of `len` bytes, a
    /// pipeline at a time, until a whole pipeline is refused. Returns the
    /// keys that were stored. (A write behind a refused one in a pipeline
    /// can still be taken: the ones before it are promised a little more
    /// room than they take.)
    fn fill(stream: &mut TcpStream, tag: &str, len: usize) -> Vec<String> {
        let value = vec![b'v'; len];
        let mut stored = Vec::new();
        for batch in 0..100_000 {
            let keys: Vec<String> = (0..16)
                .map(|i| format!("{tag}:{:06}", batch * 16 + i))
                .collect();
            let requests: Vec<u8> = keys
                .iter()
                .flat_map(|key| request(&[b"SET", key.as_bytes(), &value]))
                .collect();
            let replies = exchange(stream, &requests, keys.len());
            let before = stored.len();
            for (key, reply) in keys.into_iter().zip(&replies) {
                if reply == "+OK" {
                    stored.push(key);
                } else {
                    assert!(reply.starts_with("-OOM "), "{reply:?}");
                }
            }
            if stored.len() == before {
                return stored;
            }
        }
        panic!("the server never refused a write");
    }

    #[test]
    fn a_full_node_refuses_writes_before_anything_is_logged() {
        let dir = TempDir::new("oom-log");
        let Some(server) = start(dir.path(), LIMIT) else {
            return;
        };
        let mut c = server.connect();
        let stored = fill(&mut c, "full", 1000);
        // Three segments of the limit are not counted on: the cleaner's
        // and the two the log of the store is writing to.
        let item = 8 + "full:000000".len() + 1000;
        assert!(
            stored.len() * item > LIMIT - 4 * MIB && stored.len() * item <= LIMIT - 3 * MIB,
            "{} items of {item} bytes under a limit of {LIMIT}",
            stored.len()
        );
        // And then with the smallest items, until nothing fits.
        let small = fill(&mut c, "s", 0);
        let keys = stored.len() + small.len();
        assert_eq!(count(&mut c, "memory", "maxmemory"), LIMIT);
        assert!(count(&mut c, "memory", "log_segments") <= LIMIT / MIB);

        // Whatever needs room is refused, and the log file stays as it is.
        let logged = log_bytes(dir.path());
        let value = vec![b'v'; 1000];
        let mut requests = Vec::new();
        for i in 0..200 {
            requests.extend(request(&[b"SET", format!("more:{i}").as_bytes(), &value]));
        }
        requests.extend(request(&[b"INCR", b"counter"]));
        requests.extend(request(&[b"PEXPIRE", stored[4].as_bytes(), b"100000"]));
        requests.extend(request(&[b"MSET", b"a", &value, b"b", &value]));
        requests.extend(request(&[b"SETEX", b"a", b"100", &value]));
        let refused = exchange(&mut c, &requests, 204);
        for reply in &refused {
            assert!(reply.starts_with("-OOM "), "{refused:?}");
        }
        roundtrip(&mut c, &[b"DBSIZE"], format!(":{keys}\r\n").as_bytes());
        assert!(
            log_bytes(dir.path()) == logged,
            "a refused write is in the log"
        );

        // Everything that needs no room still works, and a deleted key is
        // room for the next write.
        roundtrip(&mut c, &[b"GET", stored[0].as_bytes()], &bulk(&value));
        roundtrip(&mut c, &[b"TTL", stored[4].as_bytes()], b":-1\r\n");
        roundtrip(
            &mut c,
            &[b"DEL", stored[0].as_bytes(), stored[1].as_bytes()],
            b":2\r\n",
        );
        roundtrip(&mut c, &[b"SET", b"other", &value], b"+OK\r\n");
        roundtrip(&mut c, &[b"GET", b"other"], &bulk(&value));
        assert!(count(&mut c, "memory", "log_segments") <= LIMIT / MIB);
    }

    /// The keys of `expected`, and no others, with their values.
    fn verify(server: &Server, expected: &HashMap<Vec<u8>, Vec<u8>>) {
        let mut c = server.connect();
        for (key, value) in expected {
            roundtrip(&mut c, &[b"GET", key], &bulk(value));
        }
        roundtrip(
            &mut c,
            &[b"DBSIZE"],
            format!(":{}\r\n", expected.len()).as_bytes(),
        );
    }

    #[test]
    fn no_acknowledged_write_is_lost_at_the_limit_or_by_a_restart_there() {
        const CONNECTIONS: usize = 4;
        let dir = TempDir::new("oom-restart");
        let Some(server) = start(dir.path(), LIMIT) else {
            return;
        };
        // Overwrites and deletions of four times what fits, in pipelines,
        // until each connection has been refused often: the shard is at
        // its limit, with garbage all over its log.
        let clients: Vec<_> = (0..CONNECTIONS)
            .map(|id| {
                let mut c = server.connect();
                thread::spawn(move || {
                    let mut rng = Rng::new(0x00a11 + id as u64);
                    let mut held = HashMap::new();
                    let mut refused = 0;
                    while refused < 300 {
                        let mut requests = Vec::new();
                        let mut sent = Vec::new();
                        for _ in 0..rng.between(1, 32) {
                            let key = format!("c{id}:{}", rng.below(3000)).into_bytes();
                            if rng.below(5) == 0 {
                                requests.extend(request(&[b"DEL", &key]));
                                sent.push((key, None));
                            } else {
                                let len = rng.between(300, 3000);
                                let value = vec![b'a' + (len % 26) as u8; len];
                                requests.extend(request(&[b"SET", &key, &value]));
                                sent.push((key, Some(value)));
                            }
                        }
                        let replies = exchange(&mut c, &requests, sent.len());
                        for ((key, value), reply) in sent.into_iter().zip(replies) {
                            match value {
                                Some(value) if reply == "+OK" => {
                                    held.insert(key, value);
                                }
                                Some(_) => {
                                    assert!(reply.starts_with("-OOM "), "{reply:?}");
                                    refused += 1;
                                }
                                None => {
                                    assert!(reply == ":0" || reply == ":1", "{reply:?}");
                                    held.remove(&key);
                                }
                            }
                        }
                    }
                    held
                })
            })
            .collect();
        let mut expected = HashMap::new();
        for client in clients {
            expected.extend(client.join().expect("a client failed (see above)"));
        }
        assert!(expected.len() > 1000, "{} keys", expected.len());
        verify(&server, &expected);
        // The writes that were taken had room: the limit holds.
        let mut c = server.connect();
        assert!(count(&mut c, "memory", "log_segments") <= LIMIT / MIB);
        assert!(count(&mut c, "stats", "log_cleaner_segments") > 0);
        drop(c);

        // The log is executed again, on an empty store, without the
        // deletions and the cleaning having happened in between as they
        // did: every key is there.
        server.stop(libc::SIGKILL);
        let server = start(dir.path(), LIMIT).unwrap();
        verify(&server, &expected);
        // And on a node with half the room: what is in the log is stored
        // beyond the limit, and then nothing more is taken until keys go.
        server.stop(libc::SIGTERM);
        let server = start(dir.path(), LIMIT / 2).unwrap();
        verify(&server, &expected);
        let mut c = server.connect();
        let reply = exchange(&mut c, &request(&[b"SET", b"new", b"value"]), 1);
        assert!(reply[0].starts_with("-OOM "), "{reply:?}");
        let key = expected.keys().next().unwrap();
        roundtrip(&mut c, &[b"DEL", key], b":1\r\n");
    }

    /// Nothing is written to the shard and nothing reads its keys: the
    /// leader moves the shard's time by itself, and the keys go.
    #[test]
    fn an_idle_shard_still_expires_its_keys() {
        let dir = TempDir::new("idle-expiry");
        let Some(server) = start(dir.path(), LIMIT) else {
            return;
        };
        let mut c = server.connect();
        let mut requests = request(&[b"SET", b"forever", b"v"]);
        for i in 0..50 {
            requests.extend(request(&[
                b"SET",
                format!("brief:{i}").as_bytes(),
                b"v",
                b"PX",
                b"300",
            ]));
        }
        assert!(
            exchange(&mut c, &requests, 51)
                .iter()
                .all(|reply| reply == "+OK")
        );
        roundtrip(&mut c, &[b"DBSIZE"], b":51\r\n");
        // `DBSIZE` counts what the shards hold, expired or not, and asks
        // for no key.
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let held = exchange(&mut c, &request(&[b"DBSIZE"]), 1);
            if held[0] == ":1" {
                break;
            }
            assert!(Instant::now() < deadline, "the keys stay: DBSIZE {held:?}");
            thread::sleep(Duration::from_millis(50));
        }
        roundtrip(&mut c, &[b"GET", b"forever"], b"$1\r\nv\r\n");

        // After a restart the log says when the keys were set and how far
        // the time got: they are gone again.
        server.stop(libc::SIGTERM);
        let server = start(dir.path(), LIMIT).unwrap();
        let mut c = server.connect();
        let deadline = Instant::now() + Duration::from_secs(20);
        while exchange(&mut c, &request(&[b"DBSIZE"]), 1)[0] != ":1" {
            assert!(Instant::now() < deadline, "the keys are back");
            thread::sleep(Duration::from_millis(50));
        }
        roundtrip(&mut c, &[b"GET", b"brief:7"], b"$-1\r\n");
    }
}
