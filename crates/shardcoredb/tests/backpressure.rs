//! Integration tests of the output buffer limits: what the server does with
//! clients that send requests and do not read the replies.
//!
//! Like `server.rs`, these start the real server binary; see
//! `common::process` for when they are skipped.
#![cfg(target_os = "linux")]

mod common;

use std::io::Write;
use std::net::{Shutdown, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{
    IO_TIMEOUT, Server, drain_until_closed, expect, expect_eof, info, replicated, roundtrip,
    run_script, splits_multi_key,
};
use common::script::{Rng, Script, bulk, request};

const MIB: u64 = 1024 * 1024;
/// For the tests that watch the server's memory: 1 MiB of receive buffers
/// per thread instead of 16 MiB. The buffers only become resident memory
/// when they are first used, which would otherwise hide what the
/// connections hold.
const SMALL_RING: [&str; 2] = ["--recv-buffers", "64"];
/// Keys with sizeable values; 16 keys reach every shard of four threads.
const BIG_KEYS: usize = 16;
const BIG_VALUE: usize = 8 * 1024;

fn big_key(i: usize) -> Vec<u8> {
    format!("big:{i}").into_bytes()
}

fn big_value(i: usize) -> Vec<u8> {
    vec![b'a' + i as u8; BIG_VALUE]
}

fn store_big_values(stream: &mut TcpStream) {
    for i in 0..BIG_KEYS {
        roundtrip(stream, &[b"SET", &big_key(i), &big_value(i)], b"+OK\r\n");
    }
}

/// One round of cross-shard work with about 140 KiB of replies, and those
/// replies. The replies of a round depend on its number, so a reply that is
/// missing, repeated or out of place does not go unnoticed.
fn round(tag: &str, round: usize) -> (Vec<u8>, Vec<u8>) {
    let keys: Vec<Vec<u8>> = (0..BIG_KEYS).map(big_key).collect();
    let mut mget: Vec<&[u8]> = vec![b"MGET"];
    mget.extend(keys.iter().map(Vec::as_slice));
    let key = format!("{tag}:{round}").into_bytes();
    let counter = format!("{tag}:counter").into_bytes();
    let value = format!("value-{round}").into_bytes();
    let big = round % BIG_KEYS;

    let mut requests = Vec::new();
    let mut replies = Vec::new();
    requests.extend(request(&mget));
    replies.extend(format!("*{BIG_KEYS}\r\n").into_bytes());
    for i in 0..BIG_KEYS {
        replies.extend(bulk(&big_value(i)));
    }
    requests.extend(request(&[b"SET", &key, &value]));
    replies.extend(b"+OK\r\n");
    requests.extend(request(&[b"GET", &key]));
    replies.extend(bulk(&value));
    requests.extend(request(&[b"GET", &keys[big]]));
    replies.extend(bulk(&big_value(big)));
    requests.extend(request(&[b"DEL", &key, b"missing:a", b"missing:b"]));
    replies.extend(b":1\r\n");
    requests.extend(request(&[b"INCR", &counter]));
    replies.extend(format!(":{}\r\n", round + 1).into_bytes());
    (requests, replies)
}

fn pipeline(tag: &str, rounds: usize) -> Vec<u8> {
    (0..rounds).flat_map(|r| round(tag, r).0).collect()
}

/// What the emptied batches of 4 threads may come to beyond what they are
/// when commands across shards are split. With `--multi-key atomic` a thread
/// sends a shard two messages for such a command and not one, so there can
/// be one batch more under way for each of the 12 ordered pairs of threads.
/// A batch keeps the size of the most it has carried, half a megabyte at
/// most here. Measured: 20 to 25 MiB are left after clients that read large
/// replies one after another, and 15 to 18 MiB with `split`.
fn more_batches() -> u64 {
    if splits_multi_key() { 0 } else { 12 * MIB / 2 }
}

fn used_memory(stream: &mut TcpStream) -> u64 {
    info(stream, "memory", "used_memory").parse().unwrap()
}

fn count(stream: &mut TcpStream, section: &str, name: &str) -> u64 {
    info(stream, section, name).parse().unwrap()
}

/// Waits until a figure of `INFO` has the expected value.
#[track_caller]
fn wait_for(stream: &mut TcpStream, section: &str, name: &str, expected: u64) {
    wait_up_to(IO_TIMEOUT, stream, section, name, expected);
}

#[track_caller]
fn wait_up_to(limit: Duration, stream: &mut TcpStream, section: &str, name: &str, expected: u64) {
    let deadline = Instant::now() + limit;
    loop {
        let found = count(stream, section, name);
        if found == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{name} is {found}, expected {expected}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn clients_that_never_read_are_paused_and_later_get_every_reply_in_order() {
    const SLOW_CLIENTS: usize = 3;
    // About 85 MiB of replies per client.
    const ROUNDS: usize = 600;
    // What the server's memory outside the store may grow by while the
    // clients do not read. Without a limit it would hold all the replies:
    // over 250 MiB. With the default limit of 1 MiB, each paused
    // connection holds its pending output (the limit, exceeded by at most
    // the replies of one request and the results that were on their way)
    // and the requests received and not parsed (less than 1 MiB here), in
    // buffers that may have up to twice that capacity; the rest is memory
    // of the allocator that is free but not returned to the system.
    const BUFFER_BOUND: u64 = 32 * MIB;
    // What the store may grow by: the keys of the bystanders below and of
    // the few rounds the paused clients got through. (It grows by whole
    // log segments per shard.)
    const STORE_BOUND: u64 = 32 * MIB;

    let Some(server) = Server::start(&[&["--threads", "4"], &SMALL_RING[..]].concat()) else {
        return;
    };
    let mut control = server.connect();
    store_big_values(&mut control);
    assert_eq!(count(&mut control, "clients", "connected_clients"), 1);
    assert_eq!(
        count(&mut control, "clients", "clients_paused_for_output"),
        0
    );
    let memory_before = server.resident_memory();
    let used_before = used_memory(&mut control);

    let mut slow: Vec<TcpStream> = (0..SLOW_CLIENTS)
        .map(|id| {
            let mut stream = server.connect();
            stream
                .write_all(&pipeline(&format!("slow:{id}"), ROUNDS))
                .unwrap();
            stream
        })
        .collect();
    wait_for(
        &mut control,
        "clients",
        "clients_paused_for_output",
        SLOW_CLIENTS as u64,
    );

    let grown = server.resident_memory().saturating_sub(memory_before);
    eprintln!("paused clients: resident memory grew by {grown} bytes");
    assert!(
        grown <= BUFFER_BOUND,
        "the server's memory grew by {grown} bytes"
    );

    // The server stays within its bound for as long as the clients stay
    // away, and serves everybody else.
    let mut peak = 0;
    for seed in 0..5 {
        let mut rng = Rng::new(seed);
        let script = Script::generate(&mut rng, &format!("bystander:{seed}"), 12, 300);
        run_script(
            server.connect(),
            &script,
            &mut rng,
            "next to paused clients",
        );
        peak = peak.max(server.resident_memory());
        thread::sleep(Duration::from_millis(50));
    }
    let used = used_memory(&mut control).saturating_sub(used_before);
    assert!(used <= STORE_BOUND, "the store grew by {used} bytes");
    let grown = peak.saturating_sub(memory_before);
    eprintln!("paused clients: resident memory grew by {grown} bytes, the store by {used}");
    assert!(
        grown <= BUFFER_BOUND + used,
        "the server's memory grew by {grown} bytes, {used} of them in the store"
    );
    assert_eq!(
        count(&mut control, "clients", "clients_paused_for_output"),
        SLOW_CLIENTS as u64
    );
    assert_eq!(
        count(&mut control, "clients", "connected_clients"),
        SLOW_CLIENTS as u64 + 1
    );

    // When the clients read at last, nothing is missing or out of order.
    for (id, stream) in slow.iter_mut().enumerate() {
        for r in 0..ROUNDS {
            expect(stream, &round(&format!("slow:{id}"), r).1);
        }
        roundtrip(stream, &[b"PING", b"end"], b"$3\r\nend\r\n");
    }
    wait_for(&mut control, "clients", "clients_paused_for_output", 0);
    assert_eq!(
        count(
            &mut control,
            "stats",
            "client_output_buffer_limit_disconnections"
        ),
        0
    );
    // What is left then is the emptied batches that carried the replies
    // between the threads, of which each thread keeps a bounded amount
    // for reuse, and again memory of the allocator.
    let grown = server.resident_memory().saturating_sub(memory_before);
    eprintln!("paused clients: resident memory grew by {grown} bytes when all was read");
    assert!(
        grown <= BUFFER_BOUND + used,
        "the server's memory grew by {grown} bytes when all was read, {used} of them in the store"
    );
}

/// Replies that cross threads travel in batches, and a thread keeps
/// emptied batches for reuse. What it holds of them is bounded in bytes,
/// not only in number, and those it is handed beyond the ones it hands
/// over go back to their thread: clients that read large replies do not
/// leave the batches behind that carried them, each with room for the
/// most it has carried at once.
#[test]
fn a_thread_keeps_a_bounded_amount_of_the_batches_that_carried_replies() {
    const CLIENTS: usize = 16;
    // About 42 MiB of replies per client.
    const ROUNDS: usize = 300;
    // What may be left when the clients are gone. A thread may hold 16 MiB
    // of emptied batches, but it does not come to that here: the thread
    // of a connection is handed the batches with its replies and hands
    // them back, so the same few go round. With them there are the
    // receive buffers that were used (1 MiB per thread), the open batch
    // for each other thread, and memory of the allocator that is free but
    // not returned to the system. Measured: 14 to 19 MiB in all, on a
    // replicated node and on one that is not. A replicated node hands a
    // connection the replies that one turn of the log releases in one
    // batch per thread, up to half a megabyte each here; when a thread
    // kept every batch it was handed, it grew by 30 to 52 MiB with their
    // number as the only bound (64 per thread) and by 30 to 41 MiB with
    // the bound of 16 MiB as well.
    const LEFT: u64 = 24 * MIB;

    let Some(server) = Server::start(&[&["--threads", "4"], &SMALL_RING[..]].concat()) else {
        return;
    };
    let mut control = server.connect();
    store_big_values(&mut control);
    let memory_before = server.resident_memory();

    // One after another, so that each of them has the server to itself;
    // which threads they are on is up to the kernel.
    for id in 0..CLIENTS {
        let tag = format!("reader:{id}");
        let mut stream = server.connect();
        stream.write_all(&pipeline(&tag, ROUNDS)).unwrap();
        for r in 0..ROUNDS {
            expect(&mut stream, &round(&tag, r).1);
        }
        roundtrip(&mut stream, &[b"PING", b"end"], b"$3\r\nend\r\n");
    }
    wait_for(&mut control, "clients", "connected_clients", 1);
    let grown = server.resident_memory().saturating_sub(memory_before);
    eprintln!("batches kept: resident memory grew by {grown} bytes");
    let bound = LEFT + more_batches();
    assert!(
        grown <= bound,
        "the server's memory grew by {grown} bytes, {bound} are allowed"
    );
}

#[test]
fn a_client_that_does_not_read_is_stopped_by_tcp_flow_control() {
    // 64 MiB of requests, each answered with a reply of its own size: far
    // more than socket buffers hold.
    const REQUESTS: usize = 16 * 1024;
    const PAYLOAD: usize = 4 * 1024;
    // The pending output (1 MiB) and what had been received when the
    // server stopped reading, which is at most what its socket buffer
    // holds.
    const MEMORY_BOUND: u64 = 16 * MIB;
    let payload = |n: usize| {
        let mut payload = format!("{n:08}").into_bytes();
        payload.resize(PAYLOAD, b'p');
        payload
    };

    let Some(server) = Server::start(&[&["--threads", "2"], &SMALL_RING[..]].concat()) else {
        return;
    };
    let mut control = server.connect();
    let memory_before = server.resident_memory();

    let mut stream = server.connect();
    let mut writer = stream.try_clone().unwrap();
    // Longer than the client is kept waiting below.
    writer.set_write_timeout(None).unwrap();
    let written = Arc::new(AtomicBool::new(false));
    let writing = {
        let written = Arc::clone(&written);
        thread::spawn(move || {
            for n in 0..REQUESTS {
                writer.write_all(&request(&[b"PING", &payload(n)])).unwrap();
            }
            written.store(true, Ordering::SeqCst);
        })
    };

    wait_for(&mut control, "clients", "clients_paused_for_output", 1);
    thread::sleep(Duration::from_secs(1));
    // The server has stopped reading, so the client cannot get rid of its
    // requests, and the server holds neither them nor their replies.
    assert!(
        !written.load(Ordering::SeqCst),
        "all requests were accepted from a client that reads nothing"
    );
    let grown = server.resident_memory().saturating_sub(memory_before);
    eprintln!("flow control: resident memory grew by {grown} bytes");
    assert!(
        grown <= MEMORY_BOUND,
        "the server's memory grew by {grown} bytes"
    );
    roundtrip(&mut control, &[b"PING"], b"+PONG\r\n");

    for n in 0..REQUESTS {
        expect(&mut stream, &bulk(&payload(n)));
    }
    writing.join().unwrap();
    roundtrip(&mut stream, &[b"PING", b"end"], b"$3\r\nend\r\n");
    wait_for(&mut control, "clients", "clients_paused_for_output", 0);
    let grown = server.resident_memory().saturating_sub(memory_before);
    assert!(
        grown <= MEMORY_BOUND,
        "the server's memory grew by {grown} bytes"
    );
}

#[test]
fn a_half_closed_client_that_reads_late_gets_every_reply() {
    // A limit of a few bytes: the connection is paused most of the time,
    // also when the end of the client's stream arrives.
    let Some(server) = Server::start(&["--threads", "4", "--output-buffer-limit", "256"]) else {
        return;
    };
    let baseline = server.open_fds();
    for seed in 0..20 {
        let mut rng = Rng::new(seed);
        let script = Script::generate(&mut rng, &format!("half:{seed}"), 12, 400);
        let mut stream = server.connect();
        stream.write_all(&script.input()).unwrap();
        stream.shutdown(Shutdown::Write).unwrap();
        if seed % 2 == 0 {
            thread::sleep(Duration::from_millis(20));
        }
        expect(&mut stream, &script.output());
        expect_eof(&mut stream);
    }
    server.wait_for_open_fds(baseline);
}

#[test]
fn clients_that_vanish_while_paused_are_released() {
    let Some(server) = Server::start(&[&["--threads", "4"], &SMALL_RING[..]].concat()) else {
        return;
    };
    let mut control = server.connect();
    store_big_values(&mut control);
    let baseline = server.open_fds();
    let memory_before = server.resident_memory();

    for wave in 0..5 {
        let clients: Vec<TcpStream> = (0..8)
            .map(|id| {
                let mut stream = server.connect();
                // About 14 MiB of replies each.
                stream
                    .write_all(&pipeline(&format!("vanish:{wave}:{id}"), 100))
                    .unwrap();
                stream
            })
            .collect();
        wait_for(&mut control, "clients", "clients_paused_for_output", 8);
        // Unread replies make the close a reset.
        drop(clients);
        wait_for(&mut control, "clients", "clients_paused_for_output", 0);
        wait_for(&mut control, "clients", "connected_clients", 1);
    }
    server.wait_for_open_fds(baseline);
    // 40 connections with about 560 MiB of replies between them have come
    // and gone.
    let grown = server.resident_memory().saturating_sub(memory_before);
    eprintln!("vanished clients: resident memory grew by {grown} bytes");
    // Nothing is left of them, so this is memory of the allocator that
    // is free and not returned to the system: what the eight connections
    // of a wave held together, at most. Each held its pending output (the
    // soft limit of 1 MiB, exceeded by the replies of one round at most)
    // in two buffers, the replies that are ready and the ones being
    // sent, and a buffer may have twice the capacity of what is in it.
    // The same on a replicated node, where a new connection is charged
    // for the replies it waits for like any other.
    let held = MIB + round("vanish:0:0", 0).1.len() as u64;
    let bound = 8 * 2 * 2 * held + more_batches();
    assert!(
        grown <= bound,
        "the server's memory grew by {grown} bytes, {bound} are allowed"
    );

    let mut rng = Rng::new(11);
    let script = Script::generate(&mut rng, "after-vanishing", 12, 500);
    run_script(control, &script, &mut rng, "after the clients vanished");
}

#[test]
fn the_hard_limit_closes_a_client_that_does_not_read() {
    const WAVES: usize = 4;
    const CLIENTS: usize = 3;
    const HARD_LIMIT: u64 = 4 * MIB;
    // About 85 MiB of replies per client.
    const ROUNDS: usize = 600;
    // What the server's memory may have grown by in the end. Nothing is
    // left of the connections, so this is memory of the allocator that is
    // free but not returned to the system. All the replies together come
    // to about 1 GiB.
    const MEMORY_BOUND: u64 = 128 * MIB;

    let log = std::env::temp_dir().join(format!("scdb-hard-limit-{}.log", std::process::id()));
    // No pausing: the server takes every request, so the replies pile up
    // until the hard limit is reached, and results keep arriving from
    // other threads after the connection has been given up.
    let hard_limit = HARD_LIMIT.to_string();
    let args = [
        &["--threads", "4", "--output-buffer-limit", "0"],
        &["--output-buffer-hard-limit", &hard_limit][..],
        &SMALL_RING[..],
    ]
    .concat();
    let Some(server) = Server::start_logging_to(&args, &log) else {
        return;
    };
    let mut control = server.connect();
    store_big_values(&mut control);
    let baseline = server.open_fds();
    let memory_before = server.resident_memory();

    let most = ROUNDS * round("over:0:0", 0).1.len();
    for wave in 0..WAVES {
        let clients: Vec<_> = (0..CLIENTS)
            .map(|id| {
                let mut stream = server.connect();
                thread::spawn(move || {
                    // Fails if the server closes the connection first.
                    let _ = stream.write_all(&pipeline(&format!("over:{wave}:{id}"), ROUNDS));
                    stream
                })
            })
            .collect();
        let clients: Vec<TcpStream> = clients
            .into_iter()
            .map(|client| client.join().unwrap())
            .collect();
        wait_for(
            &mut control,
            "stats",
            "client_output_buffer_limit_disconnections",
            ((wave + 1) * CLIENTS) as u64,
        );
        // The clients get the beginning of their replies at most, and then
        // the end of the stream or a reset.
        for stream in clients {
            let read = drain_until_closed(stream);
            assert!(read < most, "all {read} bytes of replies were delivered");
        }
    }

    // Everything the connections held is released: their sockets, their
    // replies, and the results that were still on their way to them.
    server.wait_for_open_fds(baseline);
    wait_for(&mut control, "clients", "connected_clients", 1);
    // The server is as good as new.
    for seed in 0..3 {
        let mut rng = Rng::new(seed);
        let script = Script::generate(&mut rng, &format!("after-overflow:{seed}"), 4, 400);
        run_script(server.connect(), &script, &mut rng, "after the overflows");
    }
    let grown = server.resident_memory().saturating_sub(memory_before);
    eprintln!("hard limit: resident memory grew by {grown} bytes");
    assert!(
        grown <= MEMORY_BOUND,
        "the server's memory grew by {grown} bytes"
    );
    assert_eq!(
        count(&mut control, "clients", "clients_paused_for_output"),
        0
    );

    // One line in the log for each connection that was closed.
    let logged = std::fs::read_to_string(&log).unwrap();
    let _ = std::fs::remove_file(&log);
    assert!(
        logged.contains("shardcoredb: closing the connection from 127.0.0.1:"),
        "{logged}"
    );
    let held = held_when_closed(&logged);
    assert_eq!(held.len(), WAVES * CLIENTS, "{logged}");
    // The limit is looked at after every reply and after every result of
    // another thread, so a connection holds the limit and one reply more
    // at most, however many results one iteration brings; the longest
    // reply here is the one to the `MGET`.
    let longest = (format!("*{BIG_KEYS}\r\n").len() + BIG_KEYS * bulk(&big_value(0)).len()) as u64;
    for held in held {
        assert!(
            held > HARD_LIMIT && held <= HARD_LIMIT + longest,
            "a connection held {held} bytes"
        );
    }
}

/// What each connection held when it was given up for the hard limit, in
/// bytes: the server logs a line for each that says so.
fn held_when_closed(logged: &str) -> Vec<u64> {
    let held: Vec<u64> = logged
        .lines()
        .filter(|line| line.contains("--output-buffer-hard-limit"))
        .map(|line| {
            line.split(": ")
                .nth(2)
                .and_then(|rest| rest.split(' ').next())
                .and_then(|bytes| bytes.parse().ok())
                .unwrap_or_else(|| panic!("no number of bytes in {line}"))
        })
        .collect();
    eprintln!("hard limit: connections were closed holding {held:?} bytes");
    held
}

/// Requests that have all arrived before the server looks at the first of
/// them, more than a megabyte in dozens of receive buffers: the hard limit
/// is reached within the first buffer, and none of the others may add a
/// reply. With one thread every reply is made on the spot; with four,
/// three in four are results of other threads, which come back together.
#[test]
fn the_hard_limit_holds_for_requests_that_arrived_together() {
    const HARD_LIMIT: u64 = 4 * MIB;
    const KEYS: usize = 16;
    const VALUE: usize = 256 * 1024;
    // About 10 GiB of replies, had they been made. A replicated node makes
    // them all, also those of a connection it has given up, so it is sent
    // a tenth, which still fills several receive buffers.
    let requests = if replicated() { 4_000 } else { 40_000 };

    for threads in ["1", "4"] {
        let log = std::env::temp_dir().join(format!(
            "scdb-hard-limit-together-{threads}-{}.log",
            std::process::id()
        ));
        let hard_limit = HARD_LIMIT.to_string();
        let args = [
            "--threads",
            threads,
            "--output-buffer-limit",
            "0",
            "--output-buffer-hard-limit",
            &hard_limit,
        ];
        let Some(server) = Server::start_logging_to(&args, &log) else {
            return;
        };
        let mut control = server.connect();
        let key = |i: usize| format!("large:{i}").into_bytes();
        for i in 0..KEYS {
            let value = vec![b'a' + i as u8; VALUE];
            roundtrip(&mut control, &[b"SET", &key(i), &value], b"+OK\r\n");
        }
        let pipeline: Vec<u8> = (0..requests)
            .flat_map(|i| request(&[b"GET", &key(i % KEYS)]))
            .collect();

        let mut stream = server.connect();
        // The connection is accepted before the server stands still.
        roundtrip(&mut stream, &[b"GET", b"missing"], b"$-1\r\n");
        server.stand_still();
        let client = thread::spawn(move || {
            // Fails if the server closes the connection first.
            let _ = stream.write_all(&pipeline);
            stream
        });
        // As much as the socket buffers take is waiting for the server.
        thread::sleep(Duration::from_millis(300));
        server.signal(libc::SIGCONT);
        // A replicated node makes a gigabyte of replies before it gets to
        // anything else, which takes as long as it is given processors.
        let limit = 6 * IO_TIMEOUT;
        control.set_read_timeout(Some(limit)).unwrap();
        wait_up_to(
            limit,
            &mut control,
            "stats",
            "client_output_buffer_limit_disconnections",
            1,
        );
        let read = drain_until_closed(client.join().unwrap());
        assert!(read < requests * VALUE, "all the replies were delivered");
        wait_for(&mut control, "clients", "connected_clients", 1);
        roundtrip(&mut control, &[b"GET", b"missing"], b"$-1\r\n");

        let logged = std::fs::read_to_string(&log).unwrap();
        let _ = std::fs::remove_file(&log);
        let held = held_when_closed(&logged);
        assert_eq!(held.len(), 1, "{logged}");
        let longest = bulk(&vec![0; VALUE]).len() as u64;
        assert!(
            held[0] > HARD_LIMIT && held[0] <= HARD_LIMIT + longest,
            "with {threads} threads the connection held {} bytes",
            held[0]
        );
    }
}

#[test]
fn a_reply_larger_than_the_hard_limit_closes_the_connection() {
    // Paused at 16 KiB, closed above 64 KiB.
    let args = [
        "--threads",
        "4",
        "--output-buffer-limit",
        "16384",
        "--output-buffer-hard-limit",
        "65536",
    ];
    let Some(server) = Server::start(&args) else {
        return;
    };
    let mut control = server.connect();
    store_big_values(&mut control);
    let baseline = server.open_fds();

    // Replies below the hard limit are delivered however many are asked
    // for at once: the connection is paused in time, not closed. These
    // are the first requests of the connection, 4 MiB of replies, so the
    // server has not seen yet how long a reply to it is; on a replicated
    // node none of them is answered before the log has been asked.
    let mut reader = server.connect();
    let rounds = 500;
    reader
        .write_all(&request(&[b"GET", &big_key(3)]).repeat(rounds))
        .unwrap();
    thread::sleep(Duration::from_millis(50));
    let reply = bulk(&big_value(3));
    for _ in 0..rounds {
        expect(&mut reader, &reply);
    }

    // One reply of 128 KiB is more than the connection may hold, even for
    // a client that reads.
    let keys: Vec<Vec<u8>> = (0..BIG_KEYS).map(big_key).collect();
    let mut mget: Vec<&[u8]> = vec![b"MGET"];
    mget.extend(keys.iter().map(Vec::as_slice));
    reader.write_all(&request(&mget)).unwrap();
    let read = drain_until_closed(reader);
    assert!(read < BIG_KEYS * BIG_VALUE, "{read} bytes were delivered");

    wait_for(
        &mut control,
        "stats",
        "client_output_buffer_limit_disconnections",
        1,
    );
    server.wait_for_open_fds(baseline);
    roundtrip(&mut control, &[b"GET", &big_key(0)], &bulk(&big_value(0)));
}

/// A request of a few kilobytes whose reply would be 400 MiB, far beyond the
/// hard limit: the server stops at the limit, and does not find out when it
/// has the whole reply. What it has is bounded by a number of limits.
#[test]
fn one_request_makes_no_more_replies_than_a_few_limits() {
    const THREADS: usize = 4;
    const HARD_LIMIT: u64 = 8 * MIB;
    const VALUE: usize = 1024 * 1024;
    const COUNT: usize = 400;

    let hard_limit = HARD_LIMIT.to_string();
    let threads = THREADS.to_string();
    let args = [
        &["--threads", &threads, "--output-buffer-hard-limit"],
        &[&*hard_limit][..],
        &SMALL_RING[..],
    ]
    .concat();
    let keys: Vec<Vec<u8>> = (0..BIG_KEYS).map(big_key).collect();
    for transaction in [false, true] {
        // A replicated node refuses transactions.
        if transaction && replicated() {
            continue;
        }
        for keys in [&keys[..1], &keys[..]] {
            if transaction && keys.len() > 1 && splits_multi_key() {
                continue;
            }
            let Some(server) = Server::start(&args) else {
                return;
            };
            let mut control = server.connect();
            for key in keys {
                roundtrip(&mut control, &[b"SET", key, &vec![b'v'; VALUE]], b"+OK\r\n");
            }
            let before = server.resident_memory();
            let named = keys.iter().cycle().take(COUNT).map(Vec::as_slice);
            let requests = if transaction {
                let gets = named.flat_map(|key| request(&[b"GET", key]));
                let mut requests = request(&[b"MULTI"]);
                requests.extend(gets);
                // Behind all of them, and carried out.
                requests.extend(request(&[b"SET", &keys[0], b"end"]));
                requests.extend(request(&[b"EXEC"]));
                requests
            } else {
                let mut mget: Vec<&[u8]> = vec![b"MGET"];
                mget.extend(named);
                request(&mget)
            };
            let mut stream = server.connect();
            stream.write_all(&requests).unwrap();
            let read = drain_until_closed(stream);
            assert!(read < VALUE, "{read} bytes were delivered");
            let figure = "client_output_buffer_limit_disconnections";
            wait_for(&mut control, "stats", figure, 1);
            if transaction {
                roundtrip(&mut control, &[b"GET", &keys[0]], b"$3\r\nend\r\n");
            }

            // Each shard with keys keeps the limit and one reply. For one
            // shard there are two copies more, in the queue of the
            // transaction and in that of the connection, for several the
            // thread of the connection keeps one limit. A buffer that
            // grows is there twice for a moment.
            let shards = if keys.len() > 1 { THREADS } else { 1 };
            let bound = 2 * (shards as u64 + 2) * (HARD_LIMIT + VALUE as u64);
            let grown = server.peak_memory().saturating_sub(before);
            eprintln!(
                "{COUNT} values of 1 MiB, {} keys, transaction: {transaction}: memory grew by \
                 {grown} bytes",
                keys.len()
            );
            assert!(grown <= bound, "{grown} bytes, and the bound is {bound}");
        }
    }
}

/// A connection that was paused goes on as soon as its client has read,
/// also on a replicated node, where its requests are then handed to the
/// shard at the end of an iteration: the shard has to look at them before
/// its thread sleeps, not at the next tick of the replication.
#[test]
fn a_paused_connection_goes_on_before_the_next_tick() {
    if !replicated() {
        return;
    }
    // A tick so long that requests which wait for one do not get done.
    const TICK: Duration = Duration::from_secs(5);
    let tick = TICK.as_millis().to_string();
    // Paused at two replies of 8 KiB.
    let args = [
        &["--threads", "4", "--output-buffer-limit", "16384"],
        &["--raft-tick-ms", &tick][..],
    ]
    .concat();
    let Some(server) = Server::start(&args) else {
        return;
    };
    let mut control = server.connect();
    store_big_values(&mut control);

    // Keys of every shard, so that some are of the thread the connection
    // is on, whichever that is: 200 requests, taken two at a time.
    let mut reader = server.connect();
    let rounds = 200;
    let requests: Vec<u8> = (0..rounds)
        .flat_map(|i| request(&[b"GET", &big_key(i % BIG_KEYS)]))
        .collect();
    let began = Instant::now();
    reader.write_all(&requests).unwrap();
    for i in 0..rounds {
        expect(&mut reader, &bulk(&big_value(i % BIG_KEYS)));
    }
    // If the requests of the connection's own shard waited for a tick
    // each time the connection goes on, that would be some 25 ticks.
    let took = began.elapsed();
    assert!(took < 2 * TICK, "{rounds} replies took {took:?}");
}

#[test]
fn the_hard_limit_must_not_be_below_the_soft_limit() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_shardcoredb"))
        .args(["--port", "0", "--output-buffer-limit", "4096"])
        .args(["--output-buffer-hard-limit", "1024"])
        .output()
        .unwrap();
    let message = String::from_utf8_lossy(&output.stderr);
    // Where io_uring is unavailable the server may not get as far as
    // checking its configuration; either way it does not start.
    assert!(!output.status.success(), "{message}");
    assert!(
        message.contains("output buffer hard limit") || message.contains("io_uring"),
        "{message}"
    );
}
