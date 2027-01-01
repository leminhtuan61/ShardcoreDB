//! Collections against the real server: read and written over every thread, in
//! snapshots taken while they change and loaded by another
//! number of threads, under a memory limit, and next to the limits on
//! replies.
//!
//! Like `server.rs`, these start the real server binary; see
//! `common::process` for when they are skipped. A replicated server refuses
//! these commands: the last test is about that, and the others do not run
//! against one.
#![cfg(target_os = "linux")]

mod common;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{IO_TIMEOUT, Server, TempDir, info, replicated};
use common::script::{Rng, request};
use common::silence::Patient;

const WRONG_TYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Vec<u8>),
    Null,
    Array(Vec<Reply>),
}

impl Reply {
    fn bytes(self) -> Vec<u8> {
        match self {
            Self::Bulk(bytes) => bytes,
            other => panic!("not a bulk string: {other:?}"),
        }
    }

    /// The reply to `HGETALL` as a map. No field may come twice.
    fn pairs(self) -> BTreeMap<Vec<u8>, Vec<u8>> {
        let Self::Array(elements) = self else {
            panic!("not an array: {self:?}");
        };
        let count = elements.len();
        let mut elements = elements.into_iter().map(Self::bytes);
        let mut pairs = BTreeMap::new();
        while let Some(field) = elements.next() {
            pairs.insert(field, elements.next().expect("a value for each field"));
        }
        assert_eq!(2 * pairs.len(), count, "a field was listed twice");
        pairs
    }

    /// The reply to `SMEMBERS` as a set. No member may come twice.
    fn members(self) -> BTreeSet<Vec<u8>> {
        let Self::Array(elements) = self else {
            panic!("not an array: {self:?}");
        };
        let count = elements.len();
        let members: BTreeSet<Vec<u8>> = elements.into_iter().map(Self::bytes).collect();
        assert_eq!(members.len(), count, "a member was listed twice");
        members
    }
}

struct Client {
    stream: TcpStream,
    reader: BufReader<Patient>,
}

impl Client {
    fn new(server: &Server) -> Self {
        let stream = server.connect();
        let reader = BufReader::new(Patient(stream.try_clone().unwrap()));
        Self { stream, reader }
    }

    fn send(&mut self, args: &[&[u8]]) {
        self.stream.write_all(&request(args)).unwrap();
    }

    fn reply(&mut self) -> Reply {
        let mut line = String::new();
        self.reader.read_line(&mut line).expect("read a reply");
        let line = line.strip_suffix("\r\n").expect("a whole line");
        let (kind, rest) = line.split_at(1);
        match kind {
            "+" => Reply::Simple(rest.to_owned()),
            "-" => Reply::Error(rest.to_owned()),
            ":" => Reply::Integer(rest.parse().unwrap()),
            "$" if rest == "-1" => Reply::Null,
            "$" => {
                let mut bytes = vec![0; rest.parse::<usize>().unwrap() + 2];
                self.reader.read_exact(&mut bytes).expect("read a value");
                bytes.truncate(bytes.len() - 2);
                Reply::Bulk(bytes)
            }
            "*" if rest == "-1" => Reply::Null,
            "*" => Reply::Array((0..rest.parse().unwrap()).map(|_| self.reply()).collect()),
            _ => panic!("unexpected reply {line:?}"),
        }
    }

    fn call(&mut self, args: &[&[u8]]) -> Reply {
        self.send(args);
        self.reply()
    }

    /// A command given as words.
    fn say(&mut self, command: &str) -> Reply {
        let args: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        self.call(&args)
    }

    fn info(&mut self, section: &str, name: &str) -> String {
        info(&mut self.stream, section, name)
    }

    fn wait_for_save(&mut self) {
        let deadline = Instant::now() + 3 * IO_TIMEOUT;
        while self.info("persistence", "rdb_bgsave_in_progress") != "0" {
            assert!(Instant::now() < deadline, "the snapshot does not end");
            thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(self.info("persistence", "rdb_last_bgsave_status"), "ok");
    }
}

fn error(text: &str) -> Reply {
    Reply::Error(text.to_owned())
}

/// Random commands on hashes over several connections and threads against a
/// model, a pipeline at a time.
#[test]
fn hashes_are_shared_by_all_threads() {
    if replicated() {
        return;
    }
    const KEYS: usize = 24;
    let Some(server) = Server::start(&["--threads", "4"]) else {
        return;
    };
    let mut clients: Vec<Client> = (0..8).map(|_| Client::new(&server)).collect();
    let mut rng = Rng::new(0x5eed);
    let mut model: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = vec![BTreeMap::new(); KEYS];
    let value = |rng: &mut Rng| match rng.below(4) {
        0 => rng.below(1_000_000).to_string().into_bytes(),
        1..=2 => vec![b'v'; rng.below(60)],
        _ => vec![b'w'; rng.below(3_000)],
    };
    for round in 0..600 {
        let client = &mut clients[round % 8];
        let mut requests = Vec::new();
        let mut expected = Vec::new();
        for _ in 0..rng.between(1, 30) {
            let at = rng.below(KEYS);
            let key = format!("hash:{at}");
            let hash = &mut model[at];
            let field = format!("field:{}", rng.below(400)).into_bytes();
            let mut args: Vec<Vec<u8>> = Vec::new();
            match rng.below(10) {
                0..=3 => {
                    args.extend([b"HSET".to_vec(), key.into_bytes()]);
                    let mut added = 0;
                    for _ in 0..rng.between(1, 12) {
                        let field = format!("field:{}", rng.below(400)).into_bytes();
                        let value = value(&mut rng);
                        added += i64::from(hash.insert(field.clone(), value.clone()).is_none());
                        args.extend([field, value]);
                    }
                    expected.push(Reply::Integer(added));
                }
                4 => {
                    args.extend([b"HDEL".to_vec(), key.into_bytes()]);
                    let mut removed = 0;
                    for _ in 0..rng.between(1, 40) {
                        let field = format!("field:{}", rng.below(400)).into_bytes();
                        removed += i64::from(hash.remove(&field).is_some());
                        args.push(field);
                    }
                    expected.push(Reply::Integer(removed));
                }
                5 if rng.below(8) == 0 => {
                    args.extend([b"DEL".to_vec(), key.into_bytes()]);
                    expected.push(Reply::Integer(i64::from(!hash.is_empty())));
                    hash.clear();
                }
                5..=6 => {
                    args.extend([b"HLEN".to_vec(), key.into_bytes()]);
                    expected.push(Reply::Integer(hash.len() as i64));
                }
                _ => {
                    expected.push(
                        hash.get(&field)
                            .map_or(Reply::Null, |v| Reply::Bulk(v.clone())),
                    );
                    args.extend([b"HGET".to_vec(), key.into_bytes(), field]);
                }
            }
            let args: Vec<&[u8]> = args.iter().map(Vec::as_slice).collect();
            requests.extend(request(&args));
        }
        client.stream.write_all(&requests).unwrap();
        for (at, expected) in expected.into_iter().enumerate() {
            assert_eq!(client.reply(), expected, "round {round}, command {at}");
        }
    }
    let client = &mut clients[0];
    for (at, hash) in model.iter().enumerate() {
        let read = client.say(&format!("HGETALL hash:{at}")).pairs();
        assert_eq!(read, *hash, "hash:{at}");
    }
    let live = model.iter().filter(|hash| !hash.is_empty()).count();
    assert_eq!(client.say("DBSIZE"), Reply::Integer(live as i64));
}

/// Random commands on sets over several connections and threads against a
/// model, under a memory limit that a full server would meet and with
/// snapshots in between. What was there at the end is there after a restart
/// with another number of threads.
#[test]
fn sets_are_shared_by_all_threads_and_survive_a_restart() {
    if replicated() {
        return;
    }
    const KEYS: usize = 20;
    let dir = TempDir::new("sets");
    let path = dir.path().to_str().unwrap().to_owned();
    let start = |threads: &str| {
        let limit = [
            "--max-memory",
            "100000000",
            "--max-memory-policy",
            "allkeys-clock",
        ];
        Server::start(&[&["--threads", threads, "--snapshot-dir", &path], &limit[..]].concat())
    };
    let Some(server) = start("4") else {
        return;
    };
    let mut clients: Vec<Client> = (0..8).map(|_| Client::new(&server)).collect();
    let mut rng = Rng::new(0x5e75);
    let mut model: Vec<BTreeSet<Vec<u8>>> = vec![BTreeSet::new(); KEYS];
    let member = |rng: &mut Rng| match rng.below(8) {
        // A number, a name, and one that takes a chunk of its own.
        0..4 => rng.below(900).to_string().into_bytes(),
        4..7 => format!("member:{}", rng.below(900)).into_bytes(),
        _ => vec![b'm'; 2_000 + rng.below(20)],
    };
    for round in 0..500 {
        let client = &mut clients[round % 8];
        if round % 100 == 50 {
            client.wait_for_save();
            assert!(matches!(client.say("BGSAVE"), Reply::Simple(_)));
        }
        let mut requests = Vec::new();
        let mut expected = Vec::new();
        for _ in 0..rng.between(1, 20) {
            let at = rng.below(KEYS);
            let key = format!("set:{at}").into_bytes();
            let set = &mut model[at];
            // A few keys stay small.
            let members: Vec<Vec<u8>> = (0..rng.between(1, if at < 5 { 2 } else { 40 }))
                .map(|_| member(&mut rng))
                .collect();
            let (name, count) = match rng.below(10) {
                0..5 if at >= 5 || set.len() < 20 => {
                    let added = members.iter().filter(|&m| set.insert(m.clone())).count();
                    (&b"SADD"[..], added)
                }
                0..7 => (
                    "SREM".as_bytes(),
                    members.iter().filter(|m| set.remove(*m)).count(),
                ),
                7 => {
                    requests.extend(request(&[b"SCARD", &key]));
                    expected.push(Reply::Integer(set.len() as i64));
                    continue;
                }
                _ => {
                    requests.extend(request(&[b"SISMEMBER", &key, &members[0]]));
                    expected.push(Reply::Integer(i64::from(set.contains(&members[0]))));
                    continue;
                }
            };
            let mut args: Vec<&[u8]> = vec![name, &key];
            args.extend(members.iter().map(Vec::as_slice));
            requests.extend(request(&args));
            expected.push(Reply::Integer(count as i64));
        }
        client.stream.write_all(&requests).unwrap();
        for (at, expected) in expected.into_iter().enumerate() {
            assert_eq!(client.reply(), expected, "round {round}, command {at}");
        }
    }
    let check = |client: &mut Client, context: &str| {
        for (at, set) in model.iter().enumerate() {
            let read = client.say(&format!("SMEMBERS set:{at}")).members();
            assert_eq!(read, *set, "{context}: set:{at}");
            let name = if set.is_empty() { "none" } else { "set" };
            let of = client.say(&format!("TYPE set:{at}"));
            assert_eq!(of, Reply::Simple(name.to_owned()));
        }
        let live = model.iter().filter(|set| !set.is_empty()).count();
        assert_eq!(
            client.say("DBSIZE"),
            Reply::Integer(live as i64),
            "{context}"
        );
    };
    let mut client = clients.swap_remove(0);
    check(&mut client, "at the end");
    client.wait_for_save();
    assert_eq!(client.say("SAVE"), Reply::Simple("OK".to_owned()));
    drop((client, clients));
    assert!(server.stop(libc::SIGTERM).success());
    let server = start("3").unwrap();
    check(&mut Client::new(&server), "after a restart");
}

/// The same with lists, which are queues here as often as stacks.
#[test]
fn lists_are_shared_by_all_threads_and_survive_a_restart() {
    if replicated() {
        return;
    }
    const KEYS: usize = 12;
    let dir = TempDir::new("lists");
    let path = dir.path().to_str().unwrap().to_owned();
    let start = |threads: &str| {
        let limit = [
            "--max-memory",
            "100000000",
            "--max-memory-policy",
            "allkeys-clock",
        ];
        Server::start(&[&["--threads", threads, "--snapshot-dir", &path], &limit[..]].concat())
    };
    let Some(server) = start("4") else {
        return;
    };
    let bulks =
        |elements: Vec<Vec<u8>>| Reply::Array(elements.into_iter().map(Reply::Bulk).collect());
    let mut clients: Vec<Client> = (0..8).map(|_| Client::new(&server)).collect();
    let mut rng = Rng::new(0x1157);
    let mut model: Vec<VecDeque<Vec<u8>>> = vec![VecDeque::new(); KEYS];
    let element = |rng: &mut Rng| match rng.below(20) {
        // A number, a name, and one that takes a chunk of its own.
        0..8 => rng.below(900).to_string().into_bytes(),
        8..19 => vec![b'e'; rng.below(120)],
        _ => vec![b'e'; 2_000 + rng.below(20)],
    };
    for round in 0..500 {
        let client = &mut clients[round % 8];
        if round % 100 == 50 {
            client.wait_for_save();
            assert!(matches!(client.say("BGSAVE"), Reply::Simple(_)));
        }
        let mut requests = Vec::new();
        let mut expected = Vec::new();
        for _ in 0..rng.between(1, 20) {
            let at = rng.below(KEYS);
            let key = format!("list:{at}").into_bytes();
            let list = &mut model[at];
            let front = rng.below(2) == 0;
            // A few keys stay small.
            let most = if at < 4 { 3 } else { 60 };
            match rng.below(10) {
                0..4 if at >= 4 || list.len() < 20 => {
                    let elements: Vec<_> = (0..rng.between(1, most))
                        .map(|_| element(&mut rng))
                        .collect();
                    let mut args: Vec<&[u8]> = vec![if front { b"LPUSH" } else { b"RPUSH" }, &key];
                    args.extend(elements.iter().map(Vec::as_slice));
                    requests.extend(request(&args));
                    for element in elements {
                        match front {
                            true => list.push_front(element),
                            false => list.push_back(element),
                        }
                    }
                    expected.push(Reply::Integer(list.len() as i64));
                }
                0..7 => {
                    let count = rng.between(1, most);
                    let digits = count.to_string();
                    let name: &[u8] = if front { b"LPOP" } else { b"RPOP" };
                    requests.extend(request(&[name, &key, digits.as_bytes()]));
                    let popped: Vec<_> = (0..count)
                        .map_while(|_| match front {
                            true => list.pop_front(),
                            false => list.pop_back(),
                        })
                        .collect();
                    expected.push(match popped.is_empty() {
                        true => Reply::Null,
                        false => bulks(popped),
                    });
                }
                7 => {
                    requests.extend(request(&[b"LLEN", &key]));
                    expected.push(Reply::Integer(list.len() as i64));
                }
                8 => {
                    let index = rng.below(list.len() + 2);
                    requests.extend(request(&[b"LINDEX", &key, index.to_string().as_bytes()]));
                    let element = list.get(index).cloned();
                    expected.push(element.map_or(Reply::Null, Reply::Bulk));
                }
                _ => {
                    let (from, to) = (rng.below(list.len() + 2), rng.below(list.len() + 2));
                    let range = [from, to].map(|index| index.to_string());
                    requests.extend(request(&[
                        b"LRANGE",
                        &key,
                        range[0].as_bytes(),
                        range[1].as_bytes(),
                    ]));
                    let elements = list.iter().take(to + 1).skip(from).cloned();
                    expected.push(bulks(elements.collect()));
                }
            }
        }
        client.stream.write_all(&requests).unwrap();
        for (at, expected) in expected.into_iter().enumerate() {
            assert_eq!(client.reply(), expected, "round {round}, command {at}");
        }
    }
    let check = |client: &mut Client, context: &str| {
        for (at, list) in model.iter().enumerate() {
            let read = client.say(&format!("LRANGE list:{at} 0 -1"));
            let expected = bulks(list.iter().cloned().collect());
            assert_eq!(read, expected, "{context}: list:{at}");
            let name = if list.is_empty() { "none" } else { "list" };
            let of = client.say(&format!("TYPE list:{at}"));
            assert_eq!(of, Reply::Simple(name.to_owned()));
        }
        let live = model.iter().filter(|list| !list.is_empty()).count();
        let size = client.say("DBSIZE");
        assert_eq!(size, Reply::Integer(live as i64), "{context}");
    };
    let mut client = clients.swap_remove(0);
    check(&mut client, "at the end");
    client.wait_for_save();
    assert_eq!(client.say("SAVE"), Reply::Simple("OK".to_owned()));
    drop((client, clients));
    assert!(server.stop(libc::SIGTERM).success());
    let server = start("3").unwrap();
    check(&mut Client::new(&server), "after a restart");
}

/// The same with sorted sets: what a range returns is in order, whatever
/// scores have changed.
#[test]
fn sorted_sets_are_shared_by_all_threads_and_survive_a_restart() {
    if replicated() {
        return;
    }
    const KEYS: usize = 12;
    let dir = TempDir::new("sorted-sets");
    let path = dir.path().to_str().unwrap().to_owned();
    let start = |threads: &str| {
        let limit = [
            "--max-memory",
            "100000000",
            "--max-memory-policy",
            "allkeys-clock",
        ];
        Server::start(&[&["--threads", threads, "--snapshot-dir", &path], &limit[..]].concat())
    };
    let Some(server) = start("4") else {
        return;
    };
    /// The members in order with their scores, which count quarters.
    fn ordered(set: &BTreeMap<Vec<u8>, i64>) -> Vec<(i64, &Vec<u8>)> {
        let mut all: Vec<_> = set.iter().map(|(member, score)| (*score, member)).collect();
        all.sort_unstable();
        all
    }
    let text = |quarters: i64| (quarters as f64 / 4.0).to_string().into_bytes();
    let with_scores = |entries: &[(i64, &Vec<u8>)]| {
        let pairs = entries.iter();
        let pairs = pairs.flat_map(|(score, member)| [member.to_vec(), text(*score)]);
        Reply::Array(pairs.map(Reply::Bulk).collect())
    };
    let mut clients: Vec<Client> = (0..8).map(|_| Client::new(&server)).collect();
    let mut rng = Rng::new(0x5057);
    let mut model: Vec<BTreeMap<Vec<u8>, i64>> = vec![BTreeMap::new(); KEYS];
    for round in 0..500 {
        let client = &mut clients[round % 8];
        if round % 100 == 50 {
            client.wait_for_save();
            assert!(matches!(client.say("BGSAVE"), Reply::Simple(_)));
        }
        let mut requests = Vec::new();
        let mut expected = Vec::new();
        for _ in 0..rng.between(1, 20) {
            let at = rng.below(KEYS);
            let key = format!("sorted:{at}").into_bytes();
            let set = &mut model[at];
            // A few keys stay small.
            let members = if at < 4 { 20 } else { 900 };
            let member = |rng: &mut Rng| match rng.below(members) {
                long if long % 90 == 7 => vec![b'm'; 1_000 + long],
                other => format!("member:{other}").into_bytes(),
            };
            let score = |rng: &mut Rng| rng.below(2_000) as i64 - 1_000;
            match rng.below(10) {
                0..4 => {
                    let mut args = vec![b"ZADD".to_vec(), key.clone(), b"CH".to_vec()];
                    let mut changed = 0;
                    for _ in 0..rng.between(1, if at < 4 { 3 } else { 60 }) {
                        let (member, score) = (member(&mut rng), score(&mut rng));
                        args.extend([text(score), member.clone()]);
                        changed += i64::from(set.insert(member, score) != Some(score));
                    }
                    let args: Vec<&[u8]> = args.iter().map(Vec::as_slice).collect();
                    requests.extend(request(&args));
                    expected.push(Reply::Integer(changed));
                }
                4 => {
                    let (member, by) = (member(&mut rng), score(&mut rng));
                    requests.extend(request(&[b"ZINCRBY", &key, &text(by), &member]));
                    let score = set.entry(member).or_default();
                    *score += by;
                    expected.push(Reply::Bulk(text(*score)));
                }
                5 | 6 => {
                    let names: Vec<_> = (0..rng.between(1, 40)).map(|_| member(&mut rng)).collect();
                    let mut args: Vec<&[u8]> = vec![b"ZREM", &key];
                    args.extend(names.iter().map(Vec::as_slice));
                    requests.extend(request(&args));
                    let removed = names.iter().filter(|name| set.remove(*name).is_some());
                    expected.push(Reply::Integer(removed.count() as i64));
                }
                7 => {
                    let member = member(&mut rng);
                    requests.extend(request(&[b"ZRANK", &key, &member]));
                    let rank = ordered(set).iter().position(|(_, one)| **one == member);
                    expected.push(rank.map_or(Reply::Null, |rank| Reply::Integer(rank as i64)));
                }
                8 => {
                    let (low, high) = (score(&mut rng), score(&mut rng));
                    let ends = [text(low), text(high)];
                    requests.extend(request(&[
                        b"ZRANGE",
                        &key,
                        &ends[0],
                        &ends[1],
                        b"BYSCORE",
                        b"WITHSCORES",
                    ]));
                    let mut found = ordered(set);
                    found.retain(|(score, _)| (low..=high).contains(score));
                    expected.push(with_scores(&found));
                }
                _ => {
                    let (from, to) = (rng.below(set.len() + 2), rng.below(set.len() + 2));
                    let range = [from, to].map(|index| index.to_string().into_bytes());
                    requests.extend(request(&[
                        b"ZRANGE",
                        &key,
                        &range[0],
                        &range[1],
                        b"WITHSCORES",
                        b"REV",
                    ]));
                    let all = ordered(set).into_iter().rev();
                    let found: Vec<_> = all.take(to + 1).skip(from).collect();
                    expected.push(with_scores(&found));
                }
            }
        }
        client.stream.write_all(&requests).unwrap();
        for (at, expected) in expected.into_iter().enumerate() {
            assert_eq!(client.reply(), expected, "round {round}, command {at}");
        }
    }
    let check = |client: &mut Client, context: &str| {
        for (at, set) in model.iter().enumerate() {
            let read = client.say(&format!("ZRANGE sorted:{at} 0 -1 WITHSCORES"));
            assert_eq!(read, with_scores(&ordered(set)), "{context}: sorted:{at}");
            let name = if set.is_empty() { "none" } else { "zset" };
            let of = client.say(&format!("TYPE sorted:{at}"));
            assert_eq!(of, Reply::Simple(name.to_owned()));
        }
        let live = model.iter().filter(|set| !set.is_empty()).count();
        let size = client.say("DBSIZE");
        assert_eq!(size, Reply::Integer(live as i64), "{context}");
    };
    let mut client = clients.swap_remove(0);
    check(&mut client, "at the end");
    client.wait_for_save();
    assert_eq!(client.say("SAVE"), Reply::Simple("OK".to_owned()));
    drop((client, clients));
    assert!(server.stop(libc::SIGTERM).success());
    let server = start("3").unwrap();
    check(&mut Client::new(&server), "after a restart");
}

/// A key that every thread has a copy of (see `hotkeys.rs`) and that then
/// becomes a hash: no connection reads the string any more.
#[test]
fn a_much_read_string_becomes_a_hash() {
    if replicated() {
        return;
    }
    let Some(server) = Server::start(&["--threads", "4", "--hot-keys", "on"]) else {
        return;
    };
    let mut clients: Vec<Client> = (0..16).map(|_| Client::new(&server)).collect();
    for round in 0..20 {
        let value = format!("string-{round}").into_bytes();
        assert_eq!(
            clients[round % 16].call(&[b"SET", b"key", &value]),
            Reply::Simple("OK".to_owned())
        );
        for _ in 0..100 {
            for client in &mut clients {
                client
                    .stream
                    .write_all(&request(&[b"GET", b"key"]).repeat(8))
                    .unwrap();
            }
            for client in &mut clients {
                for _ in 0..8 {
                    assert_eq!(client.reply(), Reply::Bulk(value.clone()));
                }
            }
        }
        let writer = &mut clients[(round + 5) % 16];
        assert_eq!(writer.say("HSET key f v"), error(WRONG_TYPE));
        assert_eq!(writer.say("DEL key"), Reply::Integer(1));
        assert_eq!(writer.say("HSET key f v"), Reply::Integer(1));
        for _ in 0..20 {
            for client in &mut clients {
                assert_eq!(client.say("GET key"), error(WRONG_TYPE));
                assert_eq!(client.say("MGET key"), Reply::Array(vec![Reply::Null]));
                assert_eq!(client.say("HGET key f"), Reply::Bulk(b"v".to_vec()));
            }
        }
    }
}

/// How many fields the hash number `at` of the snapshot test comes to have:
/// from one that stays in the packed form to one of many chunks.
fn fields_of(at: usize) -> u64 {
    [3, 40, 90, 700, 5_000][at % 5]
}

/// Write number `n` of the snapshot test to a hash: every one sets the
/// fields `first` and `last` to `n`, and one of the others in turn.
fn numbered_write(key: &[u8], fields: u64, n: u64) -> Vec<u8> {
    let number = n.to_string().into_bytes();
    let field = format!("f{}", n % fields).into_bytes();
    request(&[
        b"HSET", key, b"first", &number, &field, &number, b"last", &number,
    ])
}

/// Checks that `hash` is what the writes `0..=n` leave, for some `n`, and
/// returns that.
fn check_numbered(hash: &BTreeMap<Vec<u8>, Vec<u8>>, fields: u64, context: &str) -> u64 {
    let number = |field: &str| -> u64 {
        let value = hash
            .get(field.as_bytes())
            .unwrap_or_else(|| panic!("{context}: no {field}"));
        std::str::from_utf8(value).unwrap().parse().unwrap()
    };
    let n = number("last");
    assert_eq!(number("first"), n, "{context}: one HSET was seen in part");
    assert_eq!(hash.len() as u64, 2 + fields.min(n + 1), "{context}");
    for at in 0..fields.min(n + 1) {
        // The last write up to `n` to this field.
        assert_eq!(
            number(&format!("f{at}")),
            n - (n - at) % fields,
            "{context}: f{at} at {n}"
        );
    }
    n
}

/// Snapshots taken while every hash is written to hold each hash as it was
/// at one moment, not before the snapshot was asked for; and a server with
/// any number of threads loads them.
fn snapshot_of_hashes(threads: usize, restart_threads: usize) {
    const KEYS: usize = 30;
    let dir = TempDir::new("hashes");
    let path = dir.path().to_str().unwrap().to_owned();
    let start = |threads: usize| {
        Server::start(&["--threads", &threads.to_string(), "--snapshot-dir", &path])
    };
    let Some(server) = start(threads) else {
        return;
    };
    let key = |at: usize| format!("numbered:{at}").into_bytes();
    let mut client = Client::new(&server);
    // Strings next to them, some of which expire, and hashes with a
    // deadline.
    for at in 0..500 {
        client.say(&format!("SET string:{at} {at}"));
        client.say(&format!("HSET limited:{at} f {at} g {at}"));
        assert_eq!(
            client.say(&format!("EXPIRE limited:{at} 5000")),
            Reply::Integer(1)
        );
        client.say(&format!("HSET gone:{at} f {at}"));
    }
    let far = b"999".repeat(200);
    for n in 0..3_000u32 {
        // It runs out as well, and its parts are in the file all the same.
        client.send(&[b"HSET", b"gone:large", &n.to_le_bytes(), &far]);
    }
    for _ in 0..3_000 {
        assert_eq!(client.reply(), Reply::Integer(1));
    }

    let stop = AtomicBool::new(false);
    let acknowledged: Vec<u64> = thread::scope(|scope| {
        let writers: Vec<_> = (0..KEYS)
            .map(|at| {
                let mut writer = Client::new(&server);
                let (stop, key) = (&stop, key(at));
                scope.spawn(move || {
                    let fields = fields_of(at);
                    let mut n = 0;
                    while !stop.load(Ordering::Relaxed) || n < fields {
                        let batch: Vec<u8> = (n..n + 20)
                            .flat_map(|n| numbered_write(&key, fields, n))
                            .collect();
                        writer.stream.write_all(&batch).unwrap();
                        for _ in 0..20 {
                            let Reply::Integer(_) = writer.reply() else {
                                panic!("a write failed");
                            };
                        }
                        n += 20;
                    }
                    n - 1
                })
            })
            .collect();
        thread::sleep(Duration::from_millis(300));
        for _ in 0..3 {
            assert!(matches!(client.say("BGSAVE"), Reply::Simple(_)));
            client.wait_for_save();
        }
        // What the last snapshot must hold at the least.
        let mut least = Vec::new();
        for at in 0..KEYS {
            let hash = client.call(&[b"HGETALL", &key(at)]).pairs();
            least.push(check_numbered(&hash, fields_of(at), "while writing"));
        }
        // These are in the last file and have run out when it is loaded.
        for name in (0..500)
            .map(|at| at.to_string())
            .chain(["large".to_owned()])
        {
            let limited = client.say(&format!("PEXPIRE gone:{name} 3000"));
            assert_eq!(limited, Reply::Integer(1));
        }
        assert!(matches!(client.say("BGSAVE"), Reply::Simple(_)));
        client.wait_for_save();
        stop.store(true, Ordering::Relaxed);
        let last: Vec<u64> = writers
            .into_iter()
            .map(|writer| writer.join().unwrap())
            .collect();
        for (at, &last) in last.iter().enumerate() {
            let hash = client.call(&[b"HGETALL", &key(at)]).pairs();
            assert_eq!(check_numbered(&hash, fields_of(at), "at the end"), last);
        }
        least
    });
    drop(client);
    assert!(server.stop(libc::SIGKILL).code().is_none());

    thread::sleep(Duration::from_millis(3_100));
    let server = start(restart_threads).expect("io_uring was there before");
    let mut client = Client::new(&server);
    for (at, &least) in acknowledged.iter().enumerate() {
        let hash = client.call(&[b"HGETALL", &key(at)]).pairs();
        let n = check_numbered(&hash, fields_of(at), "loaded");
        assert!(n >= least, "a write from before the snapshot is missing");
        let size = Reply::Integer(hash.len() as i64);
        assert_eq!(client.call(&[b"HLEN", &key(at)]), size);
    }
    for at in 0..500 {
        let value = Reply::Bulk(at.to_string().into_bytes());
        assert_eq!(client.say(&format!("GET string:{at}")), value);
        assert_eq!(client.say(&format!("HGET limited:{at} g")), value);
        let Reply::Integer(ttl) = client.say(&format!("TTL limited:{at}")) else {
            panic!("no time to live");
        };
        assert!((4_000..=5_000).contains(&ttl), "{ttl}");
        assert_eq!(
            client.say(&format!("TYPE gone:{at}")),
            Reply::Simple("none".to_owned())
        );
    }
    assert_eq!(client.say("HLEN gone:large"), Reply::Integer(0));
    assert_eq!(client.say("DBSIZE"), Reply::Integer((KEYS + 1_000) as i64));

    // A snapshot counts keys, however many records a hash takes, and is
    // loaded like the first.
    assert_eq!(client.say("SAVE"), Reply::Simple("OK".to_owned()));
    assert_eq!(
        client.info("persistence", "snapshot_last_keys"),
        (KEYS + 1_000).to_string()
    );
    drop(client);
    assert!(server.stop(libc::SIGTERM).success());
    let server = start(threads).unwrap();
    let mut client = Client::new(&server);
    for (at, &least) in acknowledged.iter().enumerate() {
        let hash = client.call(&[b"HGETALL", &key(at)]).pairs();
        assert!(check_numbered(&hash, fields_of(at), "loaded again") >= least);
    }
}

#[test]
fn snapshots_of_hashes_are_loaded_by_as_many_threads() {
    if !replicated() {
        snapshot_of_hashes(2, 2);
    }
}

#[test]
fn snapshots_of_hashes_are_loaded_by_fewer_and_by_more_threads() {
    if !replicated() {
        snapshot_of_hashes(4, 1);
        snapshot_of_hashes(1, 3);
    }
}

/// Under a memory limit: a hash is refused more when nothing is left, one
/// command stores all of its fields or none, and what a removed hash took
/// is there for the next one, many times over.
#[test]
fn hashes_under_a_memory_limit() {
    if replicated() {
        return;
    }
    const LIMIT: usize = 8 << 20;
    let limit = LIMIT.to_string();
    let Some(server) = Server::start(&["--threads", "1", "--max-memory", &limit]) else {
        return;
    };
    let mut client = Client::new(&server);
    let value = vec![b'v'; 200];
    let mut stored: i64 = 0;
    for round in 0..6 {
        // Until it is full.
        let full = loop {
            let names: Vec<String> = (stored..stored + 50)
                .map(|n| format!("field:{n}"))
                .collect();
            let mut args: Vec<&[u8]> = vec![b"HSET", b"large"];
            for name in &names {
                args.extend([name.as_bytes(), &value]);
            }
            match client.call(&args) {
                Reply::Integer(50) => stored += 50,
                Reply::Error(error) => {
                    assert!(error.starts_with("OOM "), "{error}");
                    break stored;
                }
                other => panic!("unexpected reply {other:?}"),
            }
        };
        assert!(
            full as usize * 200 > LIMIT / 2,
            "round {round}: full with {full} fields"
        );
        // None of the fields of the refused command is there.
        assert_eq!(client.say("HLEN large"), Reply::Integer(full));
        assert_eq!(client.say(&format!("HGET large field:{full}")), Reply::Null);
        // Removing always works, and makes room.
        match round % 3 {
            0 => assert_eq!(client.say("DEL large"), Reply::Integer(1)),
            1 => assert_eq!(
                client.say("SET large small"),
                Reply::Simple("OK".to_owned())
            ),
            _ => {
                for n in 0..full {
                    client.send(&[b"HDEL", b"large", format!("field:{n}").as_bytes()]);
                }
                for _ in 0..full {
                    assert_eq!(client.reply(), Reply::Integer(1));
                }
            }
        }
        client.say("DEL large");
        assert_eq!(client.say("DBSIZE"), Reply::Integer(0));
        stored = 0;
    }
}

/// A server starts again with its own snapshot and the same limit, also if
/// one hash takes up most of it; and with a policy no string is evicted for
/// it.
#[test]
fn a_hash_that_fills_a_shard_is_there_after_a_restart() {
    const LIMIT: usize = 8 << 20;
    // A fifth of the limit, next to a hash of half of it.
    const STRINGS: i64 = 15_000;
    if replicated() {
        return;
    }
    for policy in ["noeviction", "allkeys-clock"] {
        let dir = TempDir::new("collections-full");
        let limit = LIMIT.to_string();
        let args = [
            "--threads",
            "1",
            "--max-memory",
            &limit,
            "--max-memory-policy",
            policy,
            "--snapshot-dir",
            dir.path().to_str().unwrap(),
        ];
        let Some(server) = Server::start(&args) else {
            return;
        };
        let mut client = Client::new(&server);
        let live = |client: &mut Client| -> usize {
            client.info("memory", "log_live_bytes").parse().unwrap()
        };
        // The hash comes first: changes of it leave garbage, and a server that
        // evicts would let strings go for that.
        let mut fields = 0;
        while live(&mut client) < LIMIT / 2 {
            for _ in 0..50 {
                let names: Vec<String> = (fields..fields + 20)
                    .map(|i| format!("field:{i:08}"))
                    .collect();
                let mut args: Vec<&[u8]> = vec![b"HSET", b"large"];
                for name in &names {
                    args.extend([name.as_bytes(), b"value of 16 byte"]);
                }
                client.send(&args);
                fields += 20;
            }
            for _ in 0..50 {
                assert_eq!(client.reply(), Reply::Integer(20));
            }
        }
        // A number of them, and not until so much is live: a server that evicts
        // does so ahead of need and by segments, of which there are only eight.
        // Whether it takes all of these first depends on when it gets to clean;
        // once it evicts, it may never hold as much again, whatever is written.
        for from in (0..STRINGS).step_by(1_000) {
            for i in from..from + 1_000 {
                client.send(&[b"SET", format!("s:{i}").as_bytes(), &[b's'; 100]]);
            }
            for _ in 0..1_000 {
                assert_eq!(client.reply(), Reply::Simple("OK".to_owned()));
            }
        }
        if policy == "noeviction" {
            assert!(live(&mut client) > LIMIT / 10 * 7);
        }
        assert!(matches!(client.say("BGSAVE"), Reply::Simple(_)));
        client.wait_for_save();
        // Not `DBSIZE`: a server that evicts goes on with that on its own.
        let saved = client.info("persistence", "snapshot_last_keys");
        let saved: i64 = saved.parse().unwrap();
        match policy {
            "noeviction" => assert_eq!(saved, 1 + STRINGS),
            _ => assert!(saved > 1, "no string next to the hash"),
        }
        drop((client, server));

        let server = Server::start(&args).expect("the server starts again");
        let mut client = Client::new(&server);
        assert_eq!(client.say("HLEN large"), Reply::Integer(fields), "{policy}");
        assert_eq!(client.say("DBSIZE"), Reply::Integer(saved), "{policy}");
        assert_eq!(client.info("stats", "evicted_keys"), "0", "{policy}");
        let last = format!("HGET large field:{:08}", fields - 1);
        let value = Reply::Bulk(b"value of 16 byte".to_vec());
        assert_eq!(client.say(&last), value, "{policy}");
    }
}

/// A full server that evicts any key: hashes, packed and split, stay whole
/// and can be changed while four times the limit in strings goes through.
/// When they have taken all there is, a write is refused, and a removed hash
/// makes room again. What is there is there after a restart too.
#[test]
fn hashes_stay_when_strings_are_evicted() {
    const THREADS: &str = "2";
    const LIMIT: usize = 24 << 20;
    const STRINGS: usize = 4 * LIMIT / 1_000;
    if replicated() {
        return;
    }
    let dir = TempDir::new("collections-evict");
    let path = dir.path().to_str().unwrap().to_owned();
    for policy in ["allkeys-clock", "volatile-clock"] {
        let limit = LIMIT.to_string();
        let mut args = vec!["--threads", THREADS, "--max-memory", &limit];
        args.extend(["--max-memory-policy", policy, "--snapshot-dir", &path]);
        let Some(server) = Server::start(&args) else {
            return;
        };
        let mut client = Client::new(&server);
        // Keys `h0` to `h199`, of 3 to 3,000 fields, some with a time to live.
        let size = |hash: usize| [3, 40, 300, 3_000][if hash < 4 { 3 } else { hash % 3 }];
        let mut expected: Vec<BTreeMap<Vec<u8>, Vec<u8>>> = Vec::new();
        for hash in 0..200 {
            let key = format!("h{hash}");
            client.call(&[b"DEL", key.as_bytes()]);
            let fields: BTreeMap<_, _> = (0..size(hash))
                .map(|n| (format!("field:{n}").into_bytes(), vec![b'v'; 1 + n % 60]))
                .collect();
            let mut args: Vec<&[u8]> = vec![b"HSET", key.as_bytes()];
            for (field, value) in &fields {
                args.extend([&field[..], &value[..]]);
            }
            assert_eq!(client.call(&args), Reply::Integer(fields.len() as i64));
            if hash % 2 == 0 {
                let reply = client.say(&format!("EXPIRE {key} 100000"));
                assert_eq!(reply, Reply::Integer(1));
            }
            expected.push(fields);
        }
        // Strings, and changes of the hashes in between.
        let value = vec![b's'; 1_000];
        for from in (0..STRINGS).step_by(20) {
            for n in from..from + 20 {
                let key = format!("string:{policy}:{n}");
                client.send(&[b"SET", key.as_bytes(), &value, b"EX", b"100000"]);
            }
            let hash = from / 20 % expected.len();
            let (key, field) = (format!("h{hash}"), format!("new:{}", from % 7));
            let changed = vec![b'n'; from / 20 % 90];
            client.send(&[b"HSET", key.as_bytes(), field.as_bytes(), &changed]);
            for _ in 0..20 {
                assert_eq!(client.reply(), Reply::Simple("OK".to_owned()), "{policy}");
            }
            let old = expected[hash].insert(field.into_bytes(), changed);
            assert_eq!(client.reply(), Reply::Integer(i64::from(old.is_none())));
        }
        let evicted: usize = client.info("stats", "evicted_keys").parse().unwrap();
        assert!(evicted > STRINGS / 2, "{evicted} of {STRINGS} strings");
        for (hash, fields) in expected.iter().enumerate() {
            let found = client.say(&format!("HGETALL h{hash}")).pairs();
            assert_eq!(&found, fields, "{policy}, h{hash}");
        }

        // A snapshot of the full server loads into one with the same limit.
        client.say("BGSAVE");
        client.wait_for_save();
        assert!(server.stop(libc::SIGTERM).success());
        let server = Server::start(&args).unwrap();
        let mut client = Client::new(&server);
        for (hash, fields) in expected.iter().enumerate() {
            let found = client.say(&format!("HGETALL h{hash}")).pairs();
            assert_eq!(&found, fields, "{policy}, h{hash} after a restart");
        }

        // One more hash, until nothing but hashes is left on its shard.
        let oom = error("OOM the shard is out of memory");
        let mut stored = 0;
        loop {
            let field = format!("field:{stored}");
            let reply = client.call(&[b"HSET", b"{full}hash", field.as_bytes(), &value]);
            if reply == oom {
                break;
            }
            assert_eq!(reply, Reply::Integer(1));
            stored += 1;
            assert!(stored < LIMIT / 1_000, "never refused");
        }
        assert!(
            stored > LIMIT / 2 / 2 / 1_000,
            "refused after {stored} fields"
        );
        let large = vec![b'l'; 4_000_000];
        assert_eq!(client.call(&[b"SET", b"{full}string", &large]), oom);
        let fields = Reply::Integer(stored as i64);
        assert_eq!(client.say("HLEN {full}hash"), fields);
        assert_eq!(client.say("DEL {full}hash"), Reply::Integer(1));
        let ok = Reply::Simple("OK".to_owned());
        assert_eq!(client.call(&[b"SET", b"{full}string", &large]), ok);
        for (hash, fields) in expected.iter().enumerate() {
            let found = client.say(&format!("HLEN h{hash}"));
            assert_eq!(found, Reply::Integer(fields.len() as i64), "{policy}");
        }
    }
}

/// A list of a hash that is longer than what a client may leave unread is
/// an error, and the connection goes on; the single fields can be read.
#[test]
fn a_reply_that_could_not_be_delivered_is_an_error() {
    if replicated() {
        return;
    }
    let Some(server) = Server::start(&[
        "--threads",
        "2",
        "--output-buffer-limit",
        "10000",
        "--output-buffer-hard-limit",
        "100000",
    ]) else {
        return;
    };
    // One of them is on the thread that does not own the key.
    let mut clients: Vec<Client> = (0..8).map(|_| Client::new(&server)).collect();
    let value = vec![b'v'; 1_000];
    for n in 0..150 {
        let field = format!("f{n}");
        let reply = clients[n % 8].call(&[b"HSET", b"h", field.as_bytes(), &value]);
        assert_eq!(reply, Reply::Integer(1));
    }
    for client in &mut clients {
        for command in ["HGETALL h", "HVALS h"] {
            let Reply::Error(text) = client.say(command) else {
                panic!("a reply that is too long was sent");
            };
            assert!(text.contains("100000 bytes"), "{text}");
        }
        let Reply::Array(names) = client.say("HKEYS h") else {
            panic!("not a list");
        };
        assert_eq!(names.len(), 150);
        assert_eq!(client.say("HGET h f149"), Reply::Bulk(value.clone()));
    }
}

/// A replicated server refuses the commands and stays what it was.
#[cfg(feature = "replication")]
#[test]
fn a_replicated_server_refuses_collections() {
    let dir = TempDir::new("refuses-collections");
    let Some(server) = Server::start_node(dir.path(), &["--threads", "2"]) else {
        return;
    };
    let mut client = Client::new(&server);
    let deadline = Instant::now() + IO_TIMEOUT;
    while client.say("SET key value") != Reply::Simple("OK".to_owned())
        || client.say("SET other value") != Reply::Simple("OK".to_owned())
    {
        assert!(Instant::now() < deadline, "the node does not serve");
        thread::sleep(Duration::from_millis(10));
    }
    for command in [
        "TYPE key",
        "HSET key f v",
        "HSET new f v",
        "HSETNX new f v",
        "HGET key f",
        "HMGET key f",
        "HGETALL key",
        "HDEL key f",
        "HEXISTS key f",
        "HLEN key",
        "HKEYS key",
        "HVALS key",
        "HSTRLEN key f",
        "HINCRBY new f 1",
        "SADD new m",
        "SREM key m",
        "SISMEMBER key m",
        "SCARD key",
        "SMEMBERS key",
        "LPUSH new e",
        "RPUSH new e",
        "LPOP key",
        "RPOP key 2",
        "LRANGE key 0 -1",
        "LLEN key",
        "LINDEX key 0",
        "ZADD new 1 m",
        "ZINCRBY new 1 m",
        "ZREM key m",
        "ZSCORE key m",
        "ZRANK key m",
        "ZCARD key",
        "ZRANGE key 0 -1",
    ] {
        let name = command.split(' ').next().unwrap().to_lowercase();
        assert_eq!(
            client.say(command),
            error(&format!(
                "ERR '{name}' is not supported on a server started with --peers"
            ))
        );
    }
    assert_eq!(client.say("GET key"), Reply::Bulk(b"value".to_vec()));
    assert_eq!(client.say("EXISTS new"), Reply::Integer(0));
    assert_eq!(client.say("DBSIZE"), Reply::Integer(2));
}
