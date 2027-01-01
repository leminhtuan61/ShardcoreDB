//! Integration tests of the multi-threaded server: reply ordering across
//! shards, replies held back for the rest of their pipeline, and stopping
//! or losing clients while requests are in flight between threads.
//!
//! Like `server.rs`, these start the real server binary; see
//! `common::process` for when they are skipped.
#![cfg(target_os = "linux")]

mod common;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use common::many_threads;
use common::process::{
    IO_TIMEOUT, Server, drain_until_closed, expect, info, read_exact, roundtrip, run_script,
};
use common::script::{Rng, Script, bulk, request};

/// Concurrent connections per seed.
const CONNECTIONS: u64 = 6;
/// Commands per connection.
const STEPS: usize = 300;

/// Number of seeds per server configuration; `SHARDCOREDB_ORDERING_SEEDS`
/// overrides it.
fn seeds() -> u64 {
    std::env::var("SHARDCOREDB_ORDERING_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(25)
}

/// Starts a server with `args` and checks it against the model with random
/// pipelines from several concurrent connections, for a number of seeds.
fn check_ordering(name: &str, args: &[&str]) {
    check_ordering_seeds(name, args, 0..seeds());
}

/// [`check_ordering`] for the given seeds.
fn check_ordering_seeds(name: &str, args: &[&str], seeds: impl Iterator<Item = u64>) {
    let Some(server) = Server::start(args) else {
        return;
    };
    for seed in seeds {
        let clients: Vec<_> = (0..CONNECTIONS)
            .map(|conn| {
                let stream = server.connect();
                let context = format!("{name}, seed {seed}, connection {conn}");
                // No braces: they would make the whole name a hash tag and
                // put every key of the test on one shard.
                let tag = format!("[{name}]:{seed}:{conn}").replace(' ', "-");
                thread::Builder::new()
                    .name(context.clone())
                    .spawn(move || {
                        let mut rng = Rng::new(seed << 8 | conn);
                        // Keys of its own, so that the connection alone
                        // decides what its replies are.
                        let keys = rng.between(1, 12);
                        let script = Script::generate(&mut rng, &tag, keys, STEPS);
                        run_script(stream, &script, &mut rng, &context);
                    })
                    .unwrap()
            })
            .collect();
        let mut failed = false;
        for client in clients {
            failed |= client.join().is_err();
        }
        assert!(!failed, "{name}: seed {seed} failed (see above)");
    }
}

#[test]
fn ordering_with_1_thread() {
    check_ordering("1 thread", &["--threads", "1"]);
}

#[test]
fn ordering_with_2_threads() {
    check_ordering("2 threads", &["--threads", "2"]);
}

#[test]
fn ordering_with_4_threads() {
    check_ordering("4 threads", &["--threads", "4"]);
}

#[test]
fn ordering_with_the_default_number_of_threads() {
    check_ordering("default threads", &[]);
}

#[test]
fn ordering_with_more_threads_than_cores() {
    let cores = thread::available_parallelism().map_or(1, usize::from);
    let threads = (2 * cores + 1).to_string();
    check_ordering("more threads than cores", &["--threads", &threads]);
}

/// Far more threads than the machine has cores, and with them hundreds or
/// thousands of rings between threads; see [`many_threads`]. With so many
/// threads on few cores a seed takes several times as long, so this runs a
/// quarter of the seeds, divided between a server with pinned threads,
/// which share cores, and one without.
#[test]
fn ordering_with_many_threads() {
    let seeds = (seeds() / 4).max(2);
    for threads in many_threads() {
        let threads = threads.to_string();
        let name = format!("{threads} threads");
        let even = (0..seeds).step_by(2);
        check_ordering_seeds(&name, &["--threads", &threads], even);
        let name = format!("{threads} threads, not pinned");
        let odd = (1..seeds).step_by(2);
        check_ordering_seeds(&name, &["--threads", &threads, "--no-pin"], odd);
    }
}

/// A ring that holds one batch is full most of the time, so batches are
/// held back and grow.
#[test]
fn ordering_with_rings_of_one_batch() {
    check_ordering(
        "rings of one batch",
        &["--threads", "4", "--ring-capacity", "1"],
    );
}

/// Every request spans several receive buffers and the buffer ring keeps
/// running dry.
#[test]
fn ordering_with_tiny_receive_buffers() {
    check_ordering(
        "tiny receive buffers",
        &[
            "--threads",
            "3",
            "--recv-buffers",
            "4",
            "--recv-buffer-size",
            "64",
        ],
    );
}

#[test]
fn ordering_with_spinning_before_sleep() {
    check_ordering("spinning", &["--threads", "4", "--spin-us", "200"]);
}

/// Limits so small that a connection is paused after almost every request:
/// each of them cancels the receive, holds what was received and resumes
/// when the reply has been sent.
#[test]
fn ordering_with_an_output_buffer_limit_of_a_few_bytes() {
    check_ordering(
        "output limit of 64 bytes",
        &["--threads", "4", "--output-buffer-limit", "64"],
    );
    check_ordering("output limit of 1 byte", &["--output-buffer-limit", "1"]);
}

#[test]
fn ordering_with_a_small_output_buffer_limit() {
    check_ordering(
        "output limit of 4 KiB",
        &["--threads", "3", "--output-buffer-limit", "4096"],
    );
}

#[test]
fn ordering_without_output_buffer_limits() {
    check_ordering(
        "no output limits",
        &[
            "--threads",
            "4",
            "--output-buffer-limit",
            "0",
            "--output-buffer-hard-limit",
            "0",
        ],
    );
}

#[test]
fn ordering_without_pinning() {
    check_ordering("not pinned", &["--threads", "5", "--no-pin"]);
}

/// Sends a request that is answered with an integer; returns it.
fn integer(stream: &mut TcpStream, args: &[&[u8]]) -> usize {
    stream.write_all(&request(args)).unwrap();
    let mut reply = Vec::new();
    let mut byte = [0];
    while !reply.ends_with(b"\r\n") {
        read_exact(stream, &mut byte).unwrap();
        reply.push(byte[0]);
    }
    let text = std::str::from_utf8(&reply).unwrap();
    text.strip_prefix(':')
        .unwrap_or_else(|| panic!("not an integer: {text:?}"))
        .trim_end()
        .parse()
        .unwrap()
}

/// `per_shard` keys of every shard of a server with `threads` threads, as
/// the server itself assigns them: `keys[shard]`.
fn keys_by_shard(
    stream: &mut TcpStream,
    tag: &str,
    threads: usize,
    per_shard: usize,
) -> Vec<Vec<Vec<u8>>> {
    let mut keys = vec![Vec::new(); threads];
    for i in 0..100_000 {
        if keys
            .iter()
            .all(|keys: &Vec<Vec<u8>>| keys.len() == per_shard)
        {
            return keys;
        }
        let key = format!("{tag}:{i}").into_bytes();
        let shard = integer(stream, &[b"DEBUG", b"SHARD", &key]);
        if keys[shard].len() < per_shard {
            keys[shard].push(key);
        }
    }
    panic!("no keys for every one of {threads} shards");
}

/// A pipeline of small requests on `keys[shard]`, in an order that makes
/// the replies become ready in as many steps as possible: every request
/// goes to another shard than the one before it, the connection's own
/// included, with requests that need no shard in between. Returns the
/// requests and the replies they must get; `model` holds the values.
fn scattered_pipeline(
    rng: &mut Rng,
    keys: &[Vec<Vec<u8>>],
    model: &mut HashMap<Vec<u8>, Vec<u8>>,
    len: usize,
) -> (Vec<u8>, Vec<u8>) {
    let mut input = Vec::new();
    let mut output = Vec::new();
    let mut shard = rng.below(keys.len());
    for step in 0..len {
        shard = (shard + 1 + rng.below(keys.len().max(2) - 1)) % keys.len();
        let key = &keys[shard][rng.below(keys[shard].len())];
        match rng.below(8) {
            0 => {
                input.extend(request(&[b"PING"]));
                output.extend(b"+PONG\r\n");
            }
            1..=3 => {
                let value = format!("{step}:{}", rng.next()).into_bytes();
                input.extend(request(&[b"SET", key, &value]));
                output.extend(b"+OK\r\n");
                model.insert(key.clone(), value);
            }
            4 => {
                // One key of every shard: the reply is gathered from all.
                let all: Vec<&Vec<u8>> = keys.iter().map(|keys| &keys[0]).collect();
                let mut args: Vec<&[u8]> = vec![b"MGET"];
                args.extend(all.iter().map(|key| key.as_slice()));
                input.extend(request(&args));
                output.extend(format!("*{}\r\n", all.len()).as_bytes());
                for key in all {
                    match model.get(key) {
                        Some(value) => output.extend(bulk(value)),
                        None => output.extend(b"$-1\r\n"),
                    }
                }
            }
            _ => {
                input.extend(request(&[b"GET", key]));
                match model.get(key) {
                    Some(value) => output.extend(bulk(value)),
                    None => output.extend(b"$-1\r\n"),
                }
            }
        }
    }
    (input, output)
}

/// Pipelines whose requests go to every shard in turn, so that their
/// replies become ready in several steps and are held back for the rest:
/// every reply arrives, in request order, whether the pipeline comes in
/// one piece or in several with requests arriving while replies wait.
#[test]
fn pipelines_spread_over_all_shards_are_answered_in_order() {
    let mut configurations = vec![
        (2, &[][..]),
        (3, &[]),
        (4, &[]),
        // Batches that do not fit into their ring at once.
        (4, &["--ring-capacity", "1"]),
        // Requests split over many small reads.
        (3, &["--recv-buffers", "16", "--recv-buffer-size", "64"]),
    ];
    // A pipeline whose replies come back from dozens of threads.
    configurations.extend(many_threads().into_iter().map(|threads| (threads, &[][..])));
    for (threads, extra) in configurations {
        let threads_arg = threads.to_string();
        let mut args = vec!["--threads", threads_arg.as_str()];
        args.extend_from_slice(extra);
        let Some(server) = Server::start(&args) else {
            return;
        };
        let clients: Vec<_> = (0..4u64)
            .map(|id| {
                let mut stream = server.connect();
                thread::spawn(move || {
                    let mut rng = Rng::new(0x5ca7 + id);
                    let tag = format!("scatter:{threads}:{id}");
                    let keys = keys_by_shard(&mut stream, &tag, threads, 3);
                    let mut model = HashMap::new();
                    for round in 0..150 {
                        let len = rng.between(2, 48);
                        let (input, output) = scattered_pipeline(&mut rng, &keys, &mut model, len);
                        if round % 3 == 0 {
                            // In pieces, so that requests arrive while the
                            // replies to earlier ones are on their way.
                            for piece in input.chunks(rng.between(1, input.len())) {
                                stream.write_all(piece).unwrap();
                                thread::sleep(Duration::from_micros(rng.below(200) as u64));
                            }
                        } else {
                            stream.write_all(&input).unwrap();
                        }
                        expect(&mut stream, &output);
                    }
                })
            })
            .collect();
        for client in clients {
            client.join().unwrap();
        }
    }
}

/// A client that sends a pipeline spread over all shards and closes its
/// sending side at once still gets every reply before the server closes.
#[test]
fn a_half_closed_connection_gets_the_replies_of_a_scattered_pipeline() {
    let threads = 4;
    let Some(server) = Server::start(&["--threads", "4"]) else {
        return;
    };
    let mut setup = server.connect();
    let keys = keys_by_shard(&mut setup, "half-closed", threads, 3);
    let mut rng = Rng::new(11);
    let mut model = HashMap::new();
    for _ in 0..100 {
        let (input, output) = scattered_pipeline(&mut rng, &keys, &mut model, 40);
        let mut stream = server.connect();
        stream.write_all(&input).unwrap();
        stream.shutdown(Shutdown::Write).unwrap();
        let mut replies = Vec::new();
        stream.read_to_end(&mut replies).unwrap();
        assert_eq!(
            String::from_utf8_lossy(&replies),
            String::from_utf8_lossy(&output)
        );
    }
}

/// Clients that go away while a few small replies are held back for the
/// rest of their pipeline: every connection is released, and nobody else
/// is disturbed.
#[test]
fn clients_disconnect_while_replies_are_held_back() {
    let threads = 4;
    let Some(server) = Server::start(&["--threads", "4"]) else {
        return;
    };
    let baseline = server.open_fds();
    let mut survivor = server.connect();
    let keys = keys_by_shard(&mut survivor, "held", threads, 3);
    let with_survivor = server.open_fds();
    assert_eq!(with_survivor, baseline + 1);

    let mut rng = Rng::new(23);
    let mut model = HashMap::new();
    for round in 0..300 {
        let (input, _) = scattered_pipeline(&mut rng, &keys, &mut model, 32);
        let mut c = server.connect();
        c.write_all(&input).unwrap();
        match round % 4 {
            // Gone at once.
            0 => {}
            // Gone while other threads are working on the requests, or
            // while the first replies wait for the rest.
            1 => thread::sleep(Duration::from_micros(rng.below(400) as u64)),
            // Gone after the first byte of the replies.
            2 => {
                let mut some = [0; 1];
                c.read_exact(&mut some).unwrap();
            }
            // Half-closed, then gone without reading.
            _ => {
                c.shutdown(Shutdown::Write).unwrap();
                thread::sleep(Duration::from_micros(rng.below(400) as u64));
            }
        }
        drop(c);
    }
    server.wait_for_open_fds(with_survivor);

    // And the server still gets everything right. (What the abandoned
    // pipelines wrote is not checked: a connection that is reset may not
    // have had all of its requests read.)
    let script = Script::generate(&mut rng, "after-held", 12, 500);
    run_script(survivor, &script, &mut rng, "after the disconnects");
}

/// Replies wait for the rest of their pipeline only briefly: a reply that
/// is ready is sent although the reply to a later request of the same
/// pipeline, here a `SAVE` of a lot of data, takes much longer.
#[test]
fn ready_replies_do_not_wait_for_a_slow_one() {
    let dir = std::env::temp_dir().join(format!("scdb-multicore-test-slow-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let started = Server::start(&["--threads", "2", "--snapshot-dir", dir.to_str().unwrap()]);
    let Some(server) = started else {
        return;
    };
    let mut stream = server.connect();
    // The reply to a `SAVE` comes when the disk has taken all of it, however
    // slow the disk is. What is judged below is which reply comes first.
    stream.set_read_timeout(Some(6 * IO_TIMEOUT)).unwrap();
    // Enough for a snapshot to take a while, in items small enough for
    // the thread to get round to its connections while it writes them.
    let value = vec![b'v'; 1024];
    for batch in 0..96 {
        let mut pipeline = Vec::new();
        for i in 0..1024 {
            let key = format!("slow:{batch}:{i}").into_bytes();
            pipeline.extend(request(&[b"SET", &key, &value]));
        }
        stream.write_all(&pipeline).unwrap();
        expect(&mut stream, &b"+OK\r\n".repeat(1024));
    }

    let mut judged = 0;
    for _ in 0..5 {
        let mut pipeline = request(&[b"PING"]);
        pipeline.extend(request(&[b"SAVE"]));
        let sent = Instant::now();
        stream.write_all(&pipeline).unwrap();
        expect(&mut stream, b"+PONG\r\n");
        let pong = sent.elapsed();
        expect(&mut stream, b"+OK\r\n");
        let saved = sent.elapsed();
        // Replies are held back for a few milliseconds, or until the
        // thread next gets round to its connections. Only a snapshot that
        // takes much longer than that tells whether the first reply waited
        // for the second.
        if saved >= Duration::from_millis(60) {
            judged += 1;
            assert!(
                pong <= saved / 2,
                "the reply to PING took {pong:?}; the snapshot behind it took {saved:?}"
            );
        }
    }
    drop(stream);
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
    if judged == 0 {
        eprintln!("SKIPPED: snapshots are too fast here to tell whether a reply waited for one");
    }
}

/// `DEBUG CORE` and `DEBUG SHARD` agree with where requests are executed:
/// with one connection per thread, every key is local to exactly one of
/// them.
#[test]
fn debug_reports_threads_and_shards() {
    let threads = 4;
    let Some(server) = Server::start(&["--threads", "4"]) else {
        return;
    };

    // The kernel spreads connections over the threads; keep connecting
    // until each thread has one.
    let mut by_core: Vec<Option<TcpStream>> = (0..threads).map(|_| None).collect();
    for _ in 0..2_000 {
        let mut stream = server.connect();
        let core = integer(&mut stream, &[b"DEBUG", b"CORE"]);
        assert!(core < threads);
        by_core[core].get_or_insert(stream);
        if by_core.iter().all(Option::is_some) {
            break;
        }
    }
    let mut by_core: Vec<TcpStream> = by_core
        .into_iter()
        .map(|stream| stream.expect("a connection on every thread"))
        .collect();

    let mut used = vec![false; threads];
    for i in 0..64 {
        let key = format!("debug:{i}").into_bytes();
        let shard = integer(&mut by_core[i % threads], &[b"DEBUG", b"SHARD", &key]);
        assert!(shard < threads);
        used[shard] = true;
        // Every thread gives the same answer, and serves the key whether
        // it owns it or not.
        for stream in &mut by_core {
            assert_eq!(integer(stream, &[b"DEBUG", b"SHARD", &key]), shard);
        }
        roundtrip(&mut by_core[shard], &[b"SET", &key, b"local"], b"+OK\r\n");
        let other = (shard + 1 + i % (threads - 1)) % threads;
        roundtrip(&mut by_core[other], &[b"GET", &key], &bulk(b"local"));
    }
    assert!(
        used.iter().all(|&used| used),
        "64 keys did not reach every shard"
    );
}

/// Commands that involve every shard, on servers with few and with many
/// threads: `MGET`, `EXISTS` and `DEL` with a key of every shard are split
/// and gathered, and `DBSIZE` and `INFO` add up what every shard reports.
#[test]
fn multi_key_commands_and_totals_cover_every_shard() {
    const PER_SHARD: usize = 3;
    let mut counts = vec![2, 4];
    counts.extend(many_threads());
    for threads in counts {
        let Some(server) = Server::start(&["--threads", &threads.to_string()]) else {
            return;
        };
        let mut c = server.connect();
        assert_eq!(info(&mut c, "server", "shards"), threads.to_string());
        let keys = keys_by_shard(&mut c, &format!("total:{threads}"), threads, PER_SHARD);
        let all: Vec<&[u8]> = keys.iter().flatten().map(Vec::as_slice).collect();
        let total = threads * PER_SHARD;
        assert_eq!(all.len(), total);

        // One pipeline that stores every key, then the totals.
        let mut input = Vec::new();
        for key in &all {
            input.extend(request(&[b"SET", key, key]));
        }
        c.write_all(&input).unwrap();
        expect(&mut c, &b"+OK\r\n".repeat(total));
        assert_eq!(integer(&mut c, &[b"DBSIZE"]), total);
        assert_eq!(
            info(&mut c, "keyspace", "db0").split(',').next(),
            Some(format!("keys={total}").as_str())
        );
        // Every shard has opened a segment of its log for its keys.
        let segments: usize = info(&mut c, "memory", "log_segments").parse().unwrap();
        assert_eq!(segments, threads);
        // And every thread counts the keys of its own shard only.
        assert_eq!(integer(&mut c, &[b"DEBUG", b"KEYS"]), PER_SHARD);

        // One command with a key of every shard, several times over, in
        // an order that is not the shards'.
        let mut mixed = all.clone();
        mixed.reverse();
        mixed.rotate_left(threads / 2);
        let with = |name: &'static [u8]| {
            let mut args = vec![name];
            args.extend(mixed.iter().copied());
            args
        };
        let mut values = format!("*{total}\r\n").into_bytes();
        for key in &mixed {
            values.extend(bulk(key));
        }
        c.write_all(&request(&with(b"MGET"))).unwrap();
        expect(&mut c, &values);
        assert_eq!(integer(&mut c, &with(b"EXISTS")), total);
        assert_eq!(integer(&mut c, &with(b"DEL")), total);
        assert_eq!(integer(&mut c, &with(b"EXISTS")), 0);
        assert_eq!(integer(&mut c, &[b"DBSIZE"]), 0);
        assert_eq!(integer(&mut c, &[b"DEBUG", b"KEYS"]), 0);
    }
}

/// Reads one array of bulk strings (or nulls), the reply to an `MGET`.
fn read_values(stream: &mut TcpStream) -> Vec<Option<Vec<u8>>> {
    fn line(stream: &mut TcpStream) -> String {
        let mut line = Vec::new();
        let mut byte = [0];
        while !line.ends_with(b"\r\n") {
            read_exact(stream, &mut byte).unwrap();
            line.push(byte[0]);
        }
        line.truncate(line.len() - 2);
        String::from_utf8(line).unwrap()
    }
    let header = line(stream);
    let count: usize = header
        .strip_prefix('*')
        .unwrap_or_else(|| panic!("not an array: {header:?}"))
        .parse()
        .unwrap();
    (0..count)
        .map(|_| {
            let len: i64 = line(stream).strip_prefix('$').unwrap().parse().unwrap();
            let len = usize::try_from(len).ok()?;
            let mut value = vec![0; len + 2];
            read_exact(stream, &mut value).unwrap();
            value.truncate(len);
            Some(value)
        })
        .collect()
}

#[test]
fn mset_msetnx_and_hash_tags_cover_every_shard() {
    for threads in [2, 4] {
        let Some(server) = Server::start(&["--threads", &threads.to_string()]) else {
            return;
        };
        let mut c = server.connect();
        let keys = keys_by_shard(&mut c, &format!("mset:{threads}"), threads, 2);
        let mut all: Vec<&[u8]> = keys.iter().flatten().map(Vec::as_slice).collect();
        all.rotate_left(1);
        let total = all.len();

        // One MSET with a key of every shard, one of them twice: the later
        // value counts.
        let mut mset: Vec<&[u8]> = vec![b"MSET"];
        for key in &all {
            mset.extend([*key, *key]);
        }
        mset.extend([all[0], b"again"]);
        roundtrip(&mut c, &mset, b"+OK\r\n");
        assert_eq!(integer(&mut c, &[b"DBSIZE"]), total);
        let mut mget: Vec<&[u8]> = vec![b"MGET"];
        mget.extend(all.iter().copied());
        c.write_all(&request(&mget)).unwrap();
        let values = read_values(&mut c);
        assert_eq!(values[0].as_deref(), Some(&b"again"[..]));
        for (key, value) in all.iter().zip(&values).skip(1) {
            assert_eq!(value.as_deref(), Some(*key));
        }

        // MSETNX stores nothing if one of its keys exists, on whatever
        // shards they are; a server that splits multi-key commands needs
        // its keys on one shard.
        let splits = common::process::splits_multi_key();
        let mode = if splits {
            "split"
        } else {
            shardcoredb::dispatch::MultiKey::DEFAULT.name()
        };
        assert_eq!(info(&mut c, "server", "multi_key"), mode);
        if splits {
            let reply = request(&[b"MSETNX", &keys[0][0], b"x", &keys[1][0], b"y"]);
            c.write_all(&reply).unwrap();
            let mut error = [0; 11];
            c.read_exact(&mut error).unwrap();
            assert_eq!(&error, b"-CROSSSLOT ");
            let mut rest = Vec::new();
            let mut byte = [0];
            while !rest.ends_with(b"\r\n") {
                c.read_exact(&mut byte).unwrap();
                rest.push(byte[0]);
            }
        } else {
            roundtrip(
                &mut c,
                &[b"MSETNX", &keys[0][0], b"x", &keys[1][0], b"y"],
                b":0\r\n",
            );
        }
        roundtrip(
            &mut c,
            &[b"MSETNX", &keys[1][0], b"x", &keys[1][1], b"y"],
            b":0\r\n",
        );

        // Keys with the same hash tag are on the shard of the tag.
        let shard = integer(&mut c, &[b"DEBUG", b"SHARD", b"user:7"]);
        for key in [
            &b"{user:7}"[..],
            b"{user:7}:name",
            b"x{user:7}y",
            b"{user:7}{z}",
        ] {
            assert_eq!(integer(&mut c, &[b"DEBUG", b"SHARD", key]), shard);
        }
        roundtrip(
            &mut c,
            &[
                b"MSETNX",
                b"{user:7}:name",
                b"ann",
                b"{user:7}:mail",
                b"a@x",
            ],
            b":1\r\n",
        );
        roundtrip(
            &mut c,
            &[b"MSETNX", b"{user:7}:mail", b"b@x", b"{user:7}:age", b"9"],
            b":0\r\n",
        );
        roundtrip(
            &mut c,
            &[b"MGET", b"{user:7}:name", b"{user:7}:mail", b"{user:7}:age"],
            b"*3\r\n$3\r\nann\r\n$3\r\na@x\r\n$-1\r\n",
        );
        assert_eq!(
            integer(&mut c, &[b"DEL", b"{user:7}:name", b"{user:7}:mail"]),
            2
        );
    }
}

/// While several connections overwrite a set of keys with `MSET`, every
/// `MGET` of them sees, for each shard, the values of a single `MSET`: the
/// keys of one shard travel in one operation, which that shard executes as
/// a whole. Keys with one hash tag are on one shard, so an `MGET` of them
/// alone always sees a single `MSET`.
#[test]
fn a_multi_key_command_is_atomic_within_each_shard() {
    const WRITERS: usize = 3;
    const READERS: usize = 3;
    const ROUNDS: usize = 400;
    let threads = 4;
    let Some(server) = Server::start(&["--threads", &threads.to_string()]) else {
        return;
    };
    let mut c = server.connect();
    let spread = keys_by_shard(&mut c, "atomic", threads, 3);
    let tagged: Vec<Vec<u8>> = (0..8)
        .map(|i| format!("{{atomic}}:{i}").into_bytes())
        .collect();
    // The groups of keys an `MGET` must see in one piece.
    let groups: Vec<Vec<Vec<u8>>> = spread.into_iter().chain([tagged]).collect();

    let mut workers = Vec::new();
    for writer in 0..WRITERS {
        let mut stream = server.connect();
        let groups = groups.clone();
        workers.push(thread::spawn(move || {
            for round in 0..ROUNDS {
                let value = format!("w{writer}:{round}").into_bytes();
                // The spread keys in one MSET, the tagged ones in another.
                let mut input = Vec::new();
                let (tagged, spread) = groups.split_last().unwrap();
                for keys in [spread.concat(), tagged.clone()] {
                    let mut args: Vec<&[u8]> = vec![b"MSET"];
                    for key in &keys {
                        args.extend([key.as_slice(), &value]);
                    }
                    input.extend(request(&args));
                }
                stream.write_all(&input).unwrap();
                expect(&mut stream, b"+OK\r\n+OK\r\n");
            }
        }));
    }
    for _ in 0..READERS {
        let mut stream = server.connect();
        let groups = groups.clone();
        workers.push(thread::spawn(move || {
            let all: Vec<&[u8]> = groups.iter().flatten().map(Vec::as_slice).collect();
            let mut mget: Vec<&[u8]> = vec![b"MGET"];
            mget.extend(all.iter().copied());
            let mget = request(&mget);
            for _ in 0..ROUNDS {
                stream.write_all(&mget).unwrap();
                let values = read_values(&mut stream);
                let mut values = values.iter();
                for group in &groups {
                    let seen: Vec<_> = values.by_ref().take(group.len()).collect();
                    assert!(
                        seen.windows(2).all(|pair| pair[0] == pair[1]),
                        "one MGET saw the keys of one shard from different MSETs: {seen:?}"
                    );
                }
            }
        }));
    }
    for worker in workers {
        worker.join().unwrap();
    }
}

/// A pipeline of cross-shard work: multi-key reads of sizeable values, with
/// writes and deletes in between.
fn heavy_pipeline(tag: &str, rounds: usize) -> Vec<u8> {
    let big: Vec<Vec<u8>> = (0..16).map(|i| format!("big:{i}").into_bytes()).collect();
    let mut mget: Vec<&[u8]> = vec![b"MGET"];
    mget.extend(big.iter().map(Vec::as_slice));
    let mut pipeline = Vec::new();
    for round in 0..rounds {
        let key = format!("{tag}:{round}").into_bytes();
        pipeline.extend(request(&mget));
        pipeline.extend(request(&[b"SET", &key, b"x"]));
        pipeline.extend(request(&[b"GET", &big[round % big.len()]]));
        pipeline.extend(request(&[b"DEL", &key, b"missing:a", b"missing:b"]));
    }
    pipeline
}

/// Stores the values `heavy_pipeline` reads; 16 keys reach every shard of a
/// handful of threads.
fn store_big_values(stream: &mut TcpStream, size: usize) {
    for i in 0..16 {
        let key = format!("big:{i}").into_bytes();
        roundtrip(stream, &[b"SET", &key, &vec![b'v'; size]], b"+OK\r\n");
    }
}

#[test]
fn clients_disconnect_while_replies_are_pending_on_other_threads() {
    let Some(server) = Server::start(&["--threads", "4"]) else {
        return;
    };
    let baseline = server.open_fds();
    let mut survivor = server.connect();
    store_big_values(&mut survivor, 8 * 1024);
    let with_survivor = server.open_fds();
    assert_eq!(with_survivor, baseline + 1);

    for round in 0..200 {
        let mut c = server.connect();
        // Megabytes of replies, most of them gathered from other threads.
        c.write_all(&heavy_pipeline(&format!("gone:{round}"), 40))
            .unwrap();
        match round % 5 {
            // Gone at once, with the requests barely received.
            0 => {}
            // Gone while other threads are working on them.
            1 => thread::sleep(Duration::from_micros(300)),
            // Gone after some of the replies; unread ones make it a reset.
            2 => {
                let mut some = [0; 4096];
                c.read_exact(&mut some).unwrap();
            }
            // Half-closed, then gone without reading.
            3 => {
                c.shutdown(Shutdown::Write).unwrap();
                thread::sleep(Duration::from_micros(300));
            }
            // In the middle of a request that follows the pipeline.
            _ => c.write_all(b"*2\r\n$4\r\nMGET\r\n$5\r\nbi").unwrap(),
        }
        drop(c);
    }

    // Every connection was released, on whichever thread it lived, although
    // results for it were still on their way when it went.
    server.wait_for_open_fds(with_survivor);

    // And the server still gets everything right.
    let mut rng = Rng::new(7);
    let script = Script::generate(&mut rng, "after-disconnects", 12, 500);
    run_script(survivor, &script, &mut rng, "after the disconnects");
}

#[test]
fn stops_on_sigterm_while_idle() {
    let Some(server) = Server::start(&["--threads", "4"]) else {
        return;
    };
    let mut busy = server.connect();
    roundtrip(&mut busy, &[b"SET", b"k", b"v"], b"+OK\r\n");
    let idle = server.connect();
    // Every thread is asleep in the kernel by now.
    thread::sleep(Duration::from_millis(100));

    let status = server.stop(libc::SIGTERM);
    assert!(status.success(), "exit status after SIGTERM: {status}");
    drain_until_closed(busy);
    drain_until_closed(idle);
}

#[test]
fn stops_on_sigint_with_requests_in_flight_between_threads() {
    let Some(server) = Server::start(&["--threads", "4", "--ring-capacity", "2"]) else {
        return;
    };
    let mut setup = server.connect();
    store_big_values(&mut setup, 2 * 1024);

    // Connections that keep every thread busy with work for the others:
    // about 40 MB of replies each, gathered from all shards. Half of them
    // never read, so those are paused with replies waiting in the server.
    let clients: Vec<_> = (0..8)
        .map(|id| {
            let mut stream = server.connect();
            thread::spawn(move || {
                let reader = (id % 2 == 0).then(|| {
                    let stream = stream.try_clone().unwrap();
                    thread::spawn(move || drain_until_closed(stream))
                });
                let pipeline = heavy_pipeline(&format!("busy:{id}"), 1200);
                // Fails if the server goes away first, which is the point.
                let _ = stream.write_all(&pipeline);
                if let Some(reader) = reader {
                    reader.join().unwrap();
                }
                stream
            })
        })
        .collect();
    // Let the work get under way, then stop the server in the middle of it.
    thread::sleep(Duration::from_millis(20));
    expect_alive(&mut setup);

    let status = server.stop(libc::SIGINT);
    assert!(status.success(), "exit status after SIGINT: {status}");
    for client in clients {
        drain_until_closed(client.join().unwrap());
    }
    drain_until_closed(setup);
}

fn expect_alive(stream: &mut TcpStream) {
    stream.write_all(&request(&[b"PING"])).unwrap();
    expect(stream, b"+PONG\r\n");
}
