//! Integration tests of the multi-threaded server: reply ordering across
//! shards, and stopping or losing clients while requests are in flight
//! between threads.
//!
//! Like `server.rs`, these start the real server binary; see
//! `common::process` for when they are skipped.
#![cfg(target_os = "linux")]

mod common;

use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::thread;
use std::time::Duration;

use common::process::{Server, drain_until_closed, expect, roundtrip, run_script};
use common::script::{Rng, Script, bulk, request};

/// Concurrent connections per seed.
const CONNECTIONS: u64 = 6;
/// Commands per connection.
const STEPS: usize = 300;

/// Number of seeds per server configuration; `OVERKILLDB_ORDERING_SEEDS`
/// overrides it.
fn seeds() -> u64 {
    std::env::var("OVERKILLDB_ORDERING_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(25)
}

/// Starts a server with `args` and checks it against the model with random
/// pipelines from several concurrent connections, for a number of seeds.
fn check_ordering(name: &str, args: &[&str]) {
    let Some(server) = Server::start(args) else {
        return;
    };
    for seed in 0..seeds() {
        let clients: Vec<_> = (0..CONNECTIONS)
            .map(|conn| {
                let stream = server.connect();
                let context = format!("{name}, seed {seed}, connection {conn}");
                let tag = format!("{{{name}}}:{seed}:{conn}").replace(' ', "-");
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

/// `DEBUG CORE` and `DEBUG SHARD` agree with where requests are executed:
/// with one connection per thread, every key is local to exactly one of
/// them.
#[test]
fn debug_reports_threads_and_shards() {
    let threads = 4;
    let Some(server) = Server::start(&["--threads", "4"]) else {
        return;
    };

    fn integer(stream: &mut TcpStream, args: &[&[u8]]) -> usize {
        stream.write_all(&request(args)).unwrap();
        let mut reply = Vec::new();
        let mut byte = [0];
        while !reply.ends_with(b"\r\n") {
            stream.read_exact(&mut byte).unwrap();
            reply.push(byte[0]);
        }
        let text = std::str::from_utf8(&reply).unwrap();
        text.strip_prefix(':')
            .unwrap_or_else(|| panic!("not an integer: {text:?}"))
            .trim_end()
            .parse()
            .unwrap()
    }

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
