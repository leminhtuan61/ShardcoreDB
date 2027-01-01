//! Transactions on the real server, seen by other clients: each is carried
//! out whole or not at all, wherever its keys are.
//!
//! What a transaction answers, command by command, is compared with Redis by
//! `examples/redis_diff.rs`; the order in which transactions and other
//! commands take effect is checked under chosen interleavings in
//! `ordering.rs`. Like `server.rs`, these start the real server binary; see
//! `common::process` for when they are skipped.
#![cfg(target_os = "linux")]

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::Server;
use common::script::{Rng, request};
use common::silence::Patient;

const THREADS: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Reply>>),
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

    fn reply(&mut self) -> Reply {
        let mut head = String::new();
        self.stream.read_line(&mut head).unwrap();
        assert!(
            head.ends_with("\r\n"),
            "the connection was closed: {head:?}"
        );
        let rest = &head[1..head.len() - 2];
        match head.as_bytes()[0] {
            b'+' => Reply::Simple(rest.to_owned()),
            b'-' => Reply::Error(rest.to_owned()),
            b':' => Reply::Integer(rest.parse().unwrap()),
            b'$' => {
                let len: i64 = rest.parse().unwrap();
                Reply::Bulk((len >= 0).then(|| {
                    let mut value = vec![0; len as usize + 2];
                    self.stream.read_exact(&mut value).unwrap();
                    value.truncate(len as usize);
                    value
                }))
            }
            b'*' => {
                let len: i64 = rest.parse().unwrap();
                Reply::Array((len >= 0).then(|| (0..len).map(|_| self.reply()).collect()))
            }
            other => panic!("unexpected reply type {:?}", other as char),
        }
    }

    fn call(&mut self, args: &[&[u8]]) -> Reply {
        self.stream.get_mut().write_all(&request(args)).unwrap();
        self.reply()
    }

    fn integer(&mut self, args: &[&[u8]]) -> i64 {
        match self.call(args) {
            Reply::Integer(n) => n,
            other => panic!("{:?}: {other:?}", String::from_utf8_lossy(args[0])),
        }
    }

    /// Sends the commands as one transaction, in one write, and returns the
    /// reply to `EXEC`.
    fn transaction(&mut self, commands: &[Vec<&[u8]>]) -> Reply {
        let requests = framed(commands);
        self.stream.get_mut().write_all(&requests).unwrap();
        assert_eq!(self.reply(), Reply::Simple("OK".into()));
        for command in commands {
            assert_eq!(
                self.reply(),
                Reply::Simple("QUEUED".into()),
                "{:?}",
                String::from_utf8_lossy(command[0])
            );
        }
        self.reply()
    }
}

/// `MULTI`, the commands, `EXEC`.
fn framed(commands: &[Vec<&[u8]>]) -> Vec<u8> {
    let mut requests = request(&[b"MULTI"]);
    for command in commands {
        requests.extend(request(command));
    }
    requests.extend(request(&[b"EXEC"]));
    requests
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

fn sum(replies: &[Reply]) -> i64 {
    replies
        .iter()
        .map(|reply| match reply {
            Reply::Bulk(Some(value)) => std::str::from_utf8(value).unwrap().parse::<i64>().unwrap(),
            other => panic!("not a balance: {other:?}"),
        })
        .sum()
}

/// Money is moved between accounts on all shards, while others add up all
/// of them: none is ever missing or there twice.
#[test]
fn transfers_between_accounts_keep_the_sum() {
    const START: i64 = 1000;
    let Some(server) = Server::start(&["--threads", "4", "--multi-key", "atomic"]) else {
        return;
    };
    let server = Arc::new(server);
    let accounts = Arc::new(spread_keys(&mut Client::new(&server), "account", 2));
    let mut client = Client::new(&server);
    let start = START.to_string().into_bytes();
    for account in accounts.iter() {
        assert_eq!(
            client.call(&[b"SET", account, &start]),
            Reply::Simple("OK".into())
        );
    }
    let total = START * accounts.len() as i64;
    let done = Arc::new(AtomicBool::new(false));
    let movers: Vec<_> = (0..4)
        .map(|seed| {
            let (server, accounts) = (Arc::clone(&server), Arc::clone(&accounts));
            thread::spawn(move || {
                let mut client = Client::new(&server);
                let mut rng = Rng::new(seed);
                for _ in 0..2000 {
                    let from = rng.below(accounts.len());
                    let to = (from + 1 + rng.below(accounts.len() - 1)) % accounts.len();
                    let amount = rng.below(50).to_string().into_bytes();
                    let reply = client.transaction(&[
                        vec![b"DECRBY", &accounts[from], &amount],
                        vec![b"INCRBY", &accounts[to], &amount],
                    ]);
                    assert!(
                        matches!(&reply, Reply::Array(Some(each)) if each.len() == 2),
                        "{reply:?}"
                    );
                }
            })
        })
        .collect();
    let readers: Vec<_> = (0..4)
        .map(|reader| {
            let (server, accounts, done) = (
                Arc::clone(&server),
                Arc::clone(&accounts),
                Arc::clone(&done),
            );
            thread::spawn(move || {
                let mut client = Client::new(&server);
                let mut reads = 0;
                while !done.load(Ordering::Relaxed) {
                    // With one command, and with one per account.
                    let reply = if reader % 2 == 0 {
                        client.call(&with_name(b"MGET", &accounts))
                    } else {
                        let gets: Vec<Vec<&[u8]>> =
                            accounts.iter().map(|key| vec![&b"GET"[..], key]).collect();
                        client.transaction(&gets)
                    };
                    let Reply::Array(Some(balances)) = reply else {
                        panic!("{reply:?}");
                    };
                    assert_eq!(sum(&balances), total);
                    reads += 1;
                }
                reads
            })
        })
        .collect();
    for mover in movers {
        mover.join().unwrap();
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        assert!(reader.join().unwrap() > 0);
    }
}

fn number(reply: &Reply) -> i64 {
    sum(std::slice::from_ref(reply))
}

/// The same with `WATCH`: the client reads two balances, computes the new
/// ones, and stores them in a transaction that is carried out only if nobody
/// has changed either of them since. With few accounts for four clients that
/// fails often, and is tried again.
#[test]
fn transfers_that_watch_the_accounts_keep_the_sum() {
    const START: i64 = 1000;
    let Some(server) = Server::start(&["--threads", "4", "--multi-key", "atomic"]) else {
        return;
    };
    let server = Arc::new(server);
    let accounts = Arc::new(spread_keys(&mut Client::new(&server), "account", 1));
    let mut client = Client::new(&server);
    let start = START.to_string().into_bytes();
    for account in accounts.iter() {
        client.call(&[b"SET", account, &start]);
    }
    let total = START * accounts.len() as i64;
    let done = Arc::new(AtomicBool::new(false));
    let movers: Vec<_> = (0..4)
        .map(|seed| {
            let (server, accounts) = (Arc::clone(&server), Arc::clone(&accounts));
            thread::spawn(move || {
                let mut client = Client::new(&server);
                let mut rng = Rng::new(seed);
                let (mut moved, mut retries) = (vec![0; accounts.len()], 0);
                for _ in 0..1000 {
                    let from = rng.below(accounts.len());
                    let to = (from + 1 + rng.below(accounts.len() - 1)) % accounts.len();
                    let amount = 1 + rng.below(50) as i64;
                    let (a, b) = (&accounts[from], &accounts[to]);
                    loop {
                        assert_eq!(client.call(&[b"WATCH", a, b]), Reply::Simple("OK".into()));
                        // Two reads, between which others write.
                        let before = number(&client.call(&[b"GET", a]));
                        let other = number(&client.call(&[b"GET", b]));
                        let reply = client.transaction(&[
                            vec![b"SET", a, (before - amount).to_string().as_bytes()],
                            vec![b"SET", b, (other + amount).to_string().as_bytes()],
                        ]);
                        match reply {
                            Reply::Array(None) => retries += 1,
                            Reply::Array(Some(each)) if each.len() == 2 => break,
                            other => panic!("{other:?}"),
                        }
                    }
                    moved[from] -= amount;
                    moved[to] += amount;
                }
                (moved, retries)
            })
        })
        .collect();
    let reader = {
        let (server, accounts, done) = (
            Arc::clone(&server),
            Arc::clone(&accounts),
            Arc::clone(&done),
        );
        thread::spawn(move || {
            let mut client = Client::new(&server);
            while !done.load(Ordering::Relaxed) {
                let Reply::Array(Some(balances)) = client.call(&with_name(b"MGET", &accounts))
                else {
                    panic!("not an array");
                };
                assert_eq!(sum(&balances), total);
            }
        })
    };
    let mut expected = vec![START; accounts.len()];
    let mut retries = 0;
    for mover in movers {
        let (moved, tried) = mover.join().unwrap();
        for (balance, moved) in expected.iter_mut().zip(moved) {
            *balance += moved;
        }
        retries += tried;
    }
    done.store(true, Ordering::Relaxed);
    reader.join().unwrap();
    // No transfer was lost under another one.
    for (account, expected) in accounts.iter().zip(expected) {
        assert_eq!(number(&client.call(&[b"GET", account])), expected);
    }
    assert!(retries > 0, "no transaction met a change");
    let mut control = server.connect();
    assert_eq!(
        common::process::info(&mut control, "clients", "total_watched_keys"),
        "0"
    );
}

/// Connections that are lost after a `WATCH`, in the middle of it, in a
/// transaction or right after its `EXEC` leave no key watched, and one that
/// is there keeps its own.
#[test]
fn a_lost_connection_watches_nothing() {
    let Some(server) = Server::start(&["--threads", "4", "--multi-key", "atomic"]) else {
        return;
    };
    let mut client = Client::new(&server);
    let keys = spread_keys(&mut client, "watched", 3);
    assert_eq!(
        client.call(&[b"WATCH", &keys[0], &keys[1]]),
        Reply::Simple("OK".into())
    );
    let mut requests = request(&with_name(b"WATCH", &keys));
    let first = requests.len();
    requests.extend(framed(&[
        vec![b"GET", &keys[0]],
        vec![b"SET", &keys[2], b"x"],
    ]));
    requests.extend(request(&with_name(b"WATCH", &keys[3..])));
    for round in 0..300 {
        let mut lost = server.connect();
        let sent = 1 + round * 37 % requests.len();
        lost.write_all(&requests[..sent]).unwrap();
        if round % 2 == 0 && sent >= first {
            // The server has read some of it, and has sent replies.
            let _ = lost.read(&mut [0; 4]);
        }
        drop(lost);
    }
    let begun = Instant::now();
    let mut control = server.connect();
    let clients = |control: &mut TcpStream, name| {
        common::process::info(control, "clients", name)
            .parse::<u64>()
            .unwrap()
    };
    while clients(&mut control, "connected_clients") != 2
        || clients(&mut control, "total_watched_keys") != 2
    {
        assert!(
            begun.elapsed() < Duration::from_secs(30),
            "{}",
            common::process::info_text(&mut control, "clients")
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        client.transaction(&[vec![b"PING"]]),
        Reply::Array(Some(vec![Reply::Simple("PONG".into())]))
    );
    assert_eq!(clients(&mut control, "total_watched_keys"), 0);
}

/// A connection that is lost before its `EXEC` has done nothing, and one
/// that is lost after it everything or, if the request did not arrive,
/// nothing. Neither leaves a key held.
#[test]
fn a_lost_connection_leaves_a_transaction_whole() {
    let Some(server) = Server::start(&["--threads", "4", "--multi-key", "atomic"]) else {
        return;
    };
    let mut client = Client::new(&server);
    let keys = spread_keys(&mut client, "lost", 2);
    let all = with_name(b"MGET", &keys);
    let mut seen = 0;
    for round in 0..300 {
        let value = round.to_string().into_bytes();
        let sets: Vec<Vec<&[u8]>> = keys
            .iter()
            .map(|key| vec![&b"SET"[..], key, &value])
            .collect();
        let requests = framed(&sets);
        let exec = request(&[b"EXEC"]).len();
        // Every third one is cut off in the middle, before `EXEC`.
        let cut = if round % 3 == 0 {
            requests.len() - exec - round % 40
        } else {
            requests.len()
        };
        let mut lost = server.connect();
        lost.write_all(&requests[..cut]).unwrap();
        drop(lost);
        let Reply::Array(Some(values)) = client.call(&all) else {
            panic!("not an array");
        };
        assert!(values.iter().all(|one| one == &values[0]), "{values:?}");
        if round % 3 == 0 {
            assert_ne!(values[0], Reply::Bulk(Some(value)));
        } else {
            seen += usize::from(values[0] == Reply::Bulk(Some(value)));
        }
    }
    // Most are carried out before the next command of the other client;
    // the last ones are by the time the server has let go of them.
    let begun = Instant::now();
    let mut control = server.connect();
    while common::process::info(&mut control, "clients", "connected_clients") != "2" {
        assert!(begun.elapsed() < Duration::from_secs(30));
        thread::sleep(Duration::from_millis(10));
    }
    let Reply::Array(Some(values)) = client.call(&all) else {
        panic!("not an array");
    };
    assert!(
        seen > 0 || values[0] != Reply::Bulk(None),
        "none was carried out"
    );
    for key in &keys {
        assert_eq!(
            client.call(&[b"SET", key, b"x"]),
            Reply::Simple("OK".into())
        );
    }
}

/// The turn of a connection is over after 4096 commands. Whichever command of
/// a transaction is the last in it, also an `EXEC` that waits for other
/// shards, the rest is taken up in the next one.
#[test]
fn a_transaction_goes_on_after_the_end_of_a_turn() {
    const TURN_COMMANDS: usize = 4096;
    // No limit on the output: only the turns stop the connection.
    let args = [
        "--threads",
        "4",
        "--multi-key",
        "atomic",
        "--output-buffer-limit",
        "0",
    ];
    let Some(server) = Server::start(&args) else {
        return;
    };
    let mut client = Client::new(&server);
    let keys = spread_keys(&mut client, "turn", 1);
    let ok = Reply::Simple("OK".into());
    for before in TURN_COMMANDS - 10..TURN_COMMANDS + 2 {
        let value = before.to_string().into_bytes();
        let sets: Vec<Vec<&[u8]>> = keys
            .iter()
            .map(|key| vec![&b"SET"[..], key, &value])
            .collect();
        let mut requests = request(&[b"PING"]).repeat(before);
        requests.extend(framed(&sets));
        requests.extend(request(&with_name(b"MGET", &keys)));
        // All of it is there when the server goes on.
        server.stand_still();
        client.stream.get_mut().write_all(&requests).unwrap();
        server.signal(libc::SIGCONT);
        for _ in 0..before {
            assert_eq!(client.reply(), Reply::Simple("PONG".into()));
        }
        assert_eq!(client.reply(), ok);
        for _ in &keys {
            assert_eq!(client.reply(), Reply::Simple("QUEUED".into()));
        }
        assert_eq!(
            client.reply(),
            Reply::Array(Some(vec![ok.clone(); keys.len()]))
        );
        let values = vec![Reply::Bulk(Some(value.clone())); keys.len()];
        assert_eq!(client.reply(), Reply::Array(Some(values)), "{before}");
    }
}

/// The largest transaction there can be, in pieces as the socket delivers
/// it, with a limit on the output that its replies exceed by far.
#[test]
fn a_transaction_of_sixteen_thousand_commands() {
    const COMMANDS: usize = 16 * 1024;
    let args = [
        "--threads",
        "4",
        "--multi-key",
        "atomic",
        "--output-buffer-limit",
        "4096",
    ];
    let Some(server) = Server::start(&args) else {
        return;
    };
    let mut client = Client::new(&server);
    let keys: Vec<Vec<u8>> = (0..COMMANDS)
        .map(|i| format!("k{i}").into_bytes())
        .collect();
    let sets: Vec<Vec<&[u8]>> = keys.iter().map(|key| vec![&b"SET"[..], key, key]).collect();
    let requests = framed(&sets);
    let mut writer = client.stream.get_ref().try_clone().unwrap();
    let writing = thread::spawn(move || writer.write_all(&requests).unwrap());
    assert_eq!(client.reply(), Reply::Simple("OK".into()));
    for _ in 0..COMMANDS {
        assert_eq!(client.reply(), Reply::Simple("QUEUED".into()));
    }
    writing.join().unwrap();
    assert_eq!(
        client.reply(),
        Reply::Array(Some(vec![Reply::Simple("OK".into()); COMMANDS]))
    );
    assert_eq!(client.integer(&[b"DBSIZE"]), COMMANDS as i64);
    let last = &keys[COMMANDS - 1];
    assert_eq!(
        client.call(&[b"GET", last]),
        Reply::Bulk(Some(last.clone()))
    );
}
