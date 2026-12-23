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

use common::process::{Server, expect, info, roundtrip};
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
