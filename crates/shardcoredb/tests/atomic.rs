//! Multi-key commands on keys of several shards, seen by other clients of
//! the real server: every reply shows such a command done completely or not
//! at all.
//!
//! The clients share a set of keys that is spread over every shard. Some
//! write one value to all of them with one `MSET`, or remove all of them
//! with one `DEL`; the others read them with one `MGET` or count them with
//! one `EXISTS`. No reply may mix two writes. With `MSETNX`, of the clients
//! that compete for the same new keys exactly one wins.
//!
//! All of this is what a server started with `--multi-key atomic` does. One
//! started with `--multi-key split` splits such commands as before, and the
//! last test holds it to that.
//!
//! Like `server.rs`, these start the real server binary; see
//! `common::process` for when they are skipped. The model of the ordering,
//! under chosen interleavings, is in `ordering.rs`.
#![cfg(target_os = "linux")]

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

use common::process::Server;
use common::script::request;
use common::silence::Patient;

const THREADS: usize = 4;
/// Commands per writing client.
const WRITES: usize = 3000;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Vec<Option<Vec<u8>>>),
}

struct Client {
    stream: BufReader<Patient>,
}

impl Client {
    fn new(server: &Server) -> Self {
        Self {
            stream: BufReader::new(Patient(server.connect())),
        }
    }

    fn send(&mut self, args: &[&[u8]]) {
        self.stream.get_mut().write_all(&request(args)).unwrap();
    }

    fn line(&mut self) -> String {
        let mut line = String::new();
        self.stream.read_line(&mut line).unwrap();
        assert!(
            line.ends_with("\r\n"),
            "the connection was closed: {line:?}"
        );
        line.truncate(line.len() - 2);
        line
    }

    fn bulk(&mut self, head: &str) -> Option<Vec<u8>> {
        let len: i64 = head[1..].parse().unwrap();
        (len >= 0).then(|| {
            let mut value = vec![0; len as usize + 2];
            self.stream.read_exact(&mut value).unwrap();
            value.truncate(len as usize);
            value
        })
    }

    fn reply(&mut self) -> Reply {
        let head = self.line();
        match head.as_bytes()[0] {
            b'+' => Reply::Simple(head[1..].to_owned()),
            b'-' => Reply::Error(head[1..].to_owned()),
            b':' => Reply::Integer(head[1..].parse().unwrap()),
            b'$' => Reply::Bulk(self.bulk(&head)),
            b'*' => {
                let len: usize = head[1..].parse().unwrap();
                let elements = (0..len)
                    .map(|_| {
                        let head = self.line();
                        self.bulk(&head)
                    })
                    .collect();
                Reply::Array(elements)
            }
            other => panic!("unexpected reply type {:?}", other as char),
        }
    }

    fn call(&mut self, args: &[&[u8]]) -> Reply {
        self.send(args);
        self.reply()
    }

    fn integer(&mut self, args: &[&[u8]]) -> i64 {
        match self.call(args) {
            Reply::Integer(n) => n,
            other => panic!("{:?}: {other:?}", String::from_utf8_lossy(args[0])),
        }
    }
}

/// `per_shard` keys of every shard, named after `tag`.
fn spread_keys(client: &mut Client, tag: &str, per_shard: usize) -> Vec<Vec<u8>> {
    let mut found = [0; THREADS];
    let mut keys = Vec::new();
    for i in 0.. {
        let key = format!("{tag}:{i}").into_bytes();
        let shard = client.integer(&[b"DEBUG", b"SHARD", &key]) as usize;
        if found[shard] < per_shard {
            found[shard] += 1;
            keys.push(key);
        }
        if found.iter().all(|&n| n == per_shard) {
            break;
        }
    }
    keys
}

fn with_name<'a>(name: &'a [u8], keys: &'a [Vec<u8>]) -> Vec<&'a [u8]> {
    let mut args = vec![name];
    args.extend(keys.iter().map(|key| &key[..]));
    args
}

fn pairs<'a>(name: &'a [u8], keys: &'a [Vec<u8>], value: &'a [u8]) -> Vec<&'a [u8]> {
    let mut args = vec![name];
    for key in keys {
        args.push(key);
        args.push(value);
    }
    args
}

/// Fails unless the elements are all the same value, or all missing.
#[track_caller]
fn assert_whole(reply: &Reply, keys: usize) {
    let Reply::Array(elements) = reply else {
        panic!("not an array: {reply:?}");
    };
    assert_eq!(elements.len(), keys);
    assert!(
        elements.iter().all(|element| element == &elements[0]),
        "an MGET saw parts of two commands: {:?}",
        elements
            .iter()
            .map(|element| element.as_deref().map(String::from_utf8_lossy))
            .collect::<Vec<_>>()
    );
}

#[test]
fn an_mget_never_sees_half_of_an_mset() {
    let Some(server) = Server::start(&["--threads", "4", "--multi-key", "atomic"]) else {
        return;
    };
    let server = Arc::new(server);
    let keys = Arc::new(spread_keys(&mut Client::new(&server), "whole", 2));
    let done = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..4)
        .map(|writer| {
            let (server, keys) = (Arc::clone(&server), Arc::clone(&keys));
            thread::spawn(move || {
                let mut client = Client::new(&server);
                for i in 0..WRITES {
                    let value = format!("{writer}:{i}").into_bytes();
                    let reply = client.call(&pairs(b"MSET", &keys, &value));
                    assert_eq!(reply, Reply::Simple("OK".to_owned()));
                }
            })
        })
        .collect();
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (server, keys, done) = (Arc::clone(&server), Arc::clone(&keys), Arc::clone(&done));
            thread::spawn(move || {
                let mut client = Client::new(&server);
                let mut reads = 0u64;
                while !done.load(Ordering::Relaxed) {
                    assert_whole(&client.call(&with_name(b"MGET", &keys)), keys.len());
                    reads += 1;
                }
                reads
            })
        })
        .collect();
    for writer in writers {
        writer.join().unwrap();
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        assert!(reader.join().unwrap() > 0);
    }
}

#[test]
fn del_and_exists_count_all_keys_or_none() {
    let Some(server) = Server::start(&["--threads", "4", "--multi-key", "atomic"]) else {
        return;
    };
    let server = Arc::new(server);
    let keys = Arc::new(spread_keys(&mut Client::new(&server), "count", 2));
    let all = keys.len() as i64;
    let done = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..4)
        .map(|writer| {
            let (server, keys) = (Arc::clone(&server), Arc::clone(&keys));
            thread::spawn(move || {
                let mut client = Client::new(&server);
                for i in 0..WRITES {
                    if (i + writer) % 2 == 0 {
                        let reply = client.call(&pairs(b"MSET", &keys, b"v"));
                        assert_eq!(reply, Reply::Simple("OK".to_owned()));
                    } else {
                        let removed = client.integer(&with_name(b"DEL", &keys));
                        assert!(
                            removed == 0 || removed == all,
                            "a DEL removed {removed} of {all} keys that are only written together"
                        );
                    }
                }
            })
        })
        .collect();
    let readers: Vec<_> = (0..4)
        .map(|reader| {
            let (server, keys, done) = (Arc::clone(&server), Arc::clone(&keys), Arc::clone(&done));
            thread::spawn(move || {
                let mut client = Client::new(&server);
                while !done.load(Ordering::Relaxed) {
                    if reader % 2 == 0 {
                        let found = client.integer(&with_name(b"EXISTS", &keys));
                        assert!(
                            found == 0 || found == all,
                            "an EXISTS found {found} of {all} keys that are only written together"
                        );
                    } else {
                        assert_whole(&client.call(&with_name(b"MGET", &keys)), keys.len());
                    }
                }
            })
        })
        .collect();
    for writer in writers {
        writer.join().unwrap();
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().unwrap();
    }
}

#[test]
fn exactly_one_of_the_clients_competing_with_msetnx_wins() {
    const CLIENTS: usize = 6;
    const ROUNDS: usize = 400;
    let Some(server) = Server::start(&["--threads", "4", "--multi-key", "atomic"]) else {
        return;
    };
    let server = Arc::new(server);
    let rounds: Arc<Vec<Vec<Vec<u8>>>> = Arc::new({
        let mut client = Client::new(&server);
        (0..ROUNDS)
            .map(|round| spread_keys(&mut client, &format!("nx:{round}"), 1))
            .collect()
    });
    let barrier = Arc::new(Barrier::new(CLIENTS));
    let clients: Vec<_> = (0..CLIENTS)
        .map(|id| {
            let (server, rounds, barrier) = (
                Arc::clone(&server),
                Arc::clone(&rounds),
                Arc::clone(&barrier),
            );
            thread::spawn(move || {
                let mut client = Client::new(&server);
                let value = id.to_string().into_bytes();
                let mut won = Vec::new();
                for keys in rounds.iter() {
                    barrier.wait();
                    // Each client names the keys in an order of its own.
                    let mut keys = keys.clone();
                    let by = id % keys.len();
                    keys.rotate_left(by);
                    match client.call(&pairs(b"MSETNX", &keys, &value)) {
                        Reply::Integer(stored @ (0 | 1)) => won.push(stored == 1),
                        other => panic!("MSETNX on keys of several shards: {other:?}"),
                    }
                }
                won
            })
        })
        .collect();
    let won: Vec<Vec<bool>> = clients
        .into_iter()
        .map(|client| client.join().unwrap())
        .collect();
    let mut client = Client::new(&server);
    for (round, keys) in rounds.iter().enumerate() {
        let winners: Vec<usize> = (0..CLIENTS).filter(|&id| won[id][round]).collect();
        assert_eq!(
            winners.len(),
            1,
            "round {round}: the winners are {winners:?}"
        );
        let value = winners[0].to_string().into_bytes();
        let stored = client.call(&with_name(b"MGET", keys));
        assert_eq!(
            stored,
            Reply::Array(vec![Some(value); keys.len()]),
            "round {round}"
        );
    }
}

/// One connection sends an `MSET` on keys of several shards and, without
/// waiting for its reply, commands on one of those keys and on another
/// key: they take effect in the order sent.
#[test]
fn a_pipeline_keeps_its_order_around_an_mset_across_shards() {
    let Some(server) = Server::start(&["--threads", "4", "--multi-key", "atomic"]) else {
        return;
    };
    let mut client = Client::new(&server);
    let keys = spread_keys(&mut client, "pipe", 2);
    let other = b"pipe:elsewhere".to_vec();
    for round in 0..500 {
        let first = format!("a{round}").into_bytes();
        let second = format!("b{round}").into_bytes();
        let key = &keys[round % keys.len()];
        client.send(&[b"SET", key, b"before"]);
        client.send(&pairs(b"MSET", &keys, &first));
        client.send(&[b"GET", key]);
        client.send(&[b"SET", &other, &first]);
        client.send(&[b"SET", key, &second]);
        client.send(&with_name(b"MGET", &keys));
        client.send(&[b"DEL", key]);
        client.send(&with_name(b"EXISTS", &keys));
        client.send(&[b"GET", &other]);

        let ok = Reply::Simple("OK".to_owned());
        assert_eq!(client.reply(), ok);
        assert_eq!(client.reply(), ok);
        assert_eq!(client.reply(), Reply::Bulk(Some(first.clone())));
        assert_eq!(client.reply(), ok);
        assert_eq!(client.reply(), ok);
        let expected = keys
            .iter()
            .map(|k| {
                Some(if k == key {
                    second.clone()
                } else {
                    first.clone()
                })
            })
            .collect();
        assert_eq!(client.reply(), Reply::Array(expected), "round {round}");
        assert_eq!(client.reply(), Reply::Integer(1));
        assert_eq!(client.reply(), Reply::Integer(keys.len() as i64 - 1));
        assert_eq!(client.reply(), Reply::Bulk(Some(first)));
    }
}

/// `DBSIZE` counts the commands its connection sent before it and none of
/// those after it, and every command that has been answered to any client,
/// while others write and read keys that exist all the time.
#[test]
fn dbsize_counts_whole_commands_in_the_order_of_the_pipeline() {
    let Some(server) = Server::start(&["--threads", "4", "--multi-key", "atomic"]) else {
        return;
    };
    let server = Arc::new(server);
    let mut client = Client::new(&server);
    let shared = Arc::new(spread_keys(&mut client, "shared", 2));
    let own = spread_keys(&mut client, "own", 2);
    let ok = Reply::Simple("OK".to_owned());
    assert_eq!(client.call(&pairs(b"MSET", &shared, b"0")), ok);
    let done = Arc::new(AtomicBool::new(false));
    let others: Vec<_> = (0..4)
        .map(|_| {
            let (server, keys, done) =
                (Arc::clone(&server), Arc::clone(&shared), Arc::clone(&done));
            thread::spawn(move || {
                let mut client = Client::new(&server);
                while !done.load(Ordering::Relaxed) {
                    client.send(&pairs(b"MSET", &keys, b"v"));
                    client.send(&with_name(b"MGET", &keys));
                    client.reply();
                    client.reply();
                }
            })
        })
        .collect();
    let base = shared.len() as i64;
    let all = own.len() as i64;
    let mut witnesses: Vec<Client> = (0..4).map(|_| Client::new(&server)).collect();
    for round in 0..500 {
        client.send(&pairs(b"MSET", &own, b"v"));
        client.send(&[b"DBSIZE"]);
        client.send(&with_name(b"DEL", &own));
        client.send(&[b"DBSIZE"]);
        client.send(&[b"SET", &own[round % own.len()], b"v"]);
        client.send(&[b"DBSIZE"]);
        client.send(&pairs(b"MSET", &own, b"v"));
        let counts: Vec<Reply> = (0..7).map(|_| client.reply()).collect();
        assert_eq!(counts[1], Reply::Integer(base + all), "round {round}");
        assert_eq!(counts[2], Reply::Integer(all), "round {round}");
        assert_eq!(counts[3], Reply::Integer(base), "round {round}");
        assert_eq!(counts[5], Reply::Integer(base + 1), "round {round}");
        // The last command has been answered: any other client counts it.
        let witness = &mut witnesses[round % 4];
        assert_eq!(witness.integer(&[b"DBSIZE"]), base + all, "round {round}");
        assert_eq!(client.integer(&with_name(b"DEL", &own)), all);
        let witness = &mut witnesses[(round + 1) % 4];
        assert_eq!(witness.integer(&[b"DBSIZE"]), base, "round {round}");
    }
    done.store(true, Ordering::Relaxed);
    for other in others {
        other.join().unwrap();
    }
}

/// Clients that go away with commands under way, or are closed because
/// they do not read their replies, leave no key held: the keys they named
/// can be written and read afterwards.
#[test]
fn clients_that_are_lost_leave_no_key_held() {
    let args = [
        "--threads",
        "4",
        "--multi-key",
        "atomic",
        "--output-buffer-limit",
        "0",
        "--output-buffer-hard-limit",
        "262144",
    ];
    let Some(server) = Server::start(&args) else {
        return;
    };
    let mut client = Client::new(&server);
    let keys = spread_keys(&mut client, "lost", 2);
    let ok = Reply::Simple("OK".to_owned());
    for round in 0..200 {
        let mut lost = Client::new(&server);
        for _ in 0..8 {
            lost.send(&pairs(b"MSET", &keys, format!("{round}").as_bytes()));
            lost.send(&with_name(b"MGET", &keys));
            lost.send(&[b"GET", &keys[round % keys.len()]]);
        }
        drop(lost);
    }
    // Replies of 128 KiB each, which nobody reads. (Of keys of their own:
    // the server may still be at the commands of the clients above.)
    let large = spread_keys(&mut client, "large", 2);
    let value = vec![b'x'; 16 * 1024];
    assert_eq!(client.call(&pairs(b"MSET", &large, &value)), ok);
    let mut idle: Vec<Client> = (0..4).map(|_| Client::new(&server)).collect();
    for client in &mut idle {
        for _ in 0..200 {
            let mget = request(&with_name(b"MGET", &large));
            if client.stream.get_mut().write_all(&mget).is_err() {
                break;
            }
        }
    }
    let mut control = server.connect();
    // The commands of the lost clients name the same keys, so they run one
    // after another, which takes as long as the machine is busy. What must
    // not happen is that it gets no further.
    let mut wait_for = |section: &str, field: &str, value: u64| {
        let (mut nearest, mut since) = (u64::MAX, std::time::Instant::now());
        loop {
            let now = common::process::info(&mut control, section, field);
            let left = now.parse::<u64>().unwrap().abs_diff(value);
            if left == 0 {
                return;
            }
            if left < nearest {
                (nearest, since) = (left, std::time::Instant::now());
            }
            assert!(
                since.elapsed().as_secs() < 30,
                "{field} is {now} and comes no nearer to {value}"
            );
            thread::sleep(std::time::Duration::from_millis(10));
        }
    };
    wait_for("stats", "client_output_buffer_limit_disconnections", 4);
    // A lost connection is counted until the last result for it is in:
    // what is left are the two of this test.
    wait_for("clients", "connected_clients", 2);
    for round in 0..50 {
        let value = format!("after {round}").into_bytes();
        assert_eq!(client.call(&pairs(b"MSET", &keys, &value)), ok);
        assert_eq!(
            client.call(&with_name(b"MGET", &keys)),
            Reply::Array(vec![Some(value.clone()); keys.len()])
        );
        assert_eq!(client.call(&pairs(b"MSET", &large, &value)), ok);
    }
}

/// A server that splits commands on keys of several shards says so, takes
/// them as it did before there was a choice, and refuses `MSETNX` on such
/// keys without storing anything.
#[test]
fn a_server_that_splits_says_so_and_refuses_msetnx_across_shards() {
    let Some(server) = Server::start(&["--threads", "4", "--multi-key", "split"]) else {
        return;
    };
    let mut client = Client::new(&server);
    let mode = common::process::info(&mut server.connect(), "server", "multi_key");
    assert_eq!(mode, "split");
    let keys = spread_keys(&mut client, "split", 1);
    match client.call(&pairs(b"MSETNX", &keys, b"v")) {
        Reply::Error(error) => assert!(error.starts_with("CROSSSLOT "), "{error}"),
        other => panic!("MSETNX on keys of several shards: {other:?}"),
    }
    assert_eq!(client.integer(&with_name(b"EXISTS", &keys)), 0);
    assert_eq!(
        client.call(&pairs(b"MSET", &keys, b"v")),
        Reply::Simple("OK".to_owned())
    );
    assert_eq!(
        client.call(&with_name(b"MGET", &keys)),
        Reply::Array(vec![Some(b"v".to_vec()); keys.len()])
    );
    assert_eq!(client.integer(&with_name(b"DEL", &keys)), keys.len() as i64);

    let Some(server) = Server::start(&["--threads", "4", "--multi-key", "atomic"]) else {
        return;
    };
    let mode = common::process::info(&mut server.connect(), "server", "multi_key");
    assert_eq!(mode, "atomic");
}
