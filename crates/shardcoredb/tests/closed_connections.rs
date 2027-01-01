//! Integration tests of how the server ends a connection: the client learns
//! of it at once, whoever else still has the socket.
//!
//! Closing a descriptor ends a connection only if it is the last reference
//! to the socket. The kernel can have another one: a request of io_uring that
//! has completed and is not freed yet, and some kernels then free it only
//! when something else happens to the thread (`worker/looks.rs`). Here the
//! test holds the socket instead. For that the server runs inside the test
//! process.
#![cfg(target_os = "linux")]

mod common;

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::os::fd::{FromRawFd, OwnedFd};
use std::thread;
use std::time::{Duration, Instant};

use common::inside::{connect, hold, server_end, start, stop, with_server};
use common::process::{Server, expect_eof, info, read_to_end, replicated, roundtrip};
use common::script::{bulk, request};
use shardcoredb::server::Config;

/// A connection whose socket in the server is held until the guard is
/// dropped.
fn held(addr: SocketAddr) -> (TcpStream, OwnedFd) {
    let mut stream = connect(addr);
    roundtrip(&mut stream, &[b"PING"], b"+PONG\r\n");
    let socket = hold(server_end(&stream));
    // SAFETY: `hold` has made the descriptor for this.
    (stream, unsafe { OwnedFd::from_raw_fd(socket) })
}

/// The client has closed its sending side: it gets all the replies, and then
/// the end, whether its replies fit into the sockets or had to wait.
#[test]
fn a_client_that_sends_no_more_gets_its_replies_and_the_end() {
    with_server(Config::default(), |addr| {
        let mut control = connect(addr);
        let value = vec![b'v'; 1024 * 1024];
        expect_ok(&mut control, &[b"SET", b"key", &value]);
        for (reads, pause) in [(0, 0), (1, 0), (20, 0), (20, 200)] {
            let (mut stream, _held) = held(addr);
            let mut input = request(&[b"GET", b"key"]).repeat(reads);
            input.extend(request(&[b"PING", b"last"]));
            stream.write_all(&input).unwrap();
            stream.shutdown(Shutdown::Write).unwrap();
            thread::sleep(Duration::from_millis(pause));
            let output = read_to_end(&mut stream).unwrap();
            let expected = [bulk(&value).repeat(reads), bulk(b"last")].concat();
            assert!(
                output == expected,
                "{reads} reads: {} bytes of {}",
                output.len(),
                expected.len()
            );
        }
    });
}

fn expect_ok(stream: &mut TcpStream, args: &[&[u8]]) {
    roundtrip(stream, args, b"+OK\r\n");
}

#[test]
fn a_protocol_error_is_answered_and_the_connection_ends() {
    with_server(Config::default(), |addr| {
        let (mut stream, _held) = held(addr);
        stream.write_all(b"*1\r\n:1\r\n").unwrap();
        let mut kind = [0; 4];
        stream.read_exact(&mut kind).unwrap();
        assert_eq!(&kind, b"-ERR");
        let rest = read_to_end(&mut stream).unwrap();
        assert!(rest.ends_with(b"\r\n"), "{rest:?}");
    });
}

/// A client that does not read its replies is given up. What the sockets
/// have taken by then it can still read, and then the connection ends, with
/// a reset if the server had not read all of its input.
#[test]
fn a_client_over_the_hard_limit_gets_the_end() {
    let config = Config {
        output_buffer_limit: 0,
        output_buffer_hard_limit: 8 * 1024 * 1024,
        ..Config::default()
    };
    with_server(config, |addr| {
        let mut control = connect(addr);
        expect_ok(&mut control, &[b"SET", b"key", &vec![b'v'; 1024 * 1024]]);
        let (mut stream, _held) = held(addr);
        stream
            .write_all(&request(&[b"GET", b"key"]).repeat(64))
            .unwrap();
        wait_until(|| {
            let figure = "client_output_buffer_limit_disconnections";
            info(&mut control, "stats", figure) == "1"
        });
        match read_to_end(&mut stream) {
            Ok(output) => assert!(output.len() < 64 * 1024 * 1024),
            Err(error) => assert_eq!(error.kind(), ErrorKind::ConnectionReset),
        }
    });
}

/// The client has gone away before the server: there is nothing to end any
/// more, and the slot is free.
#[test]
fn a_connection_that_was_reset_is_released() {
    with_server(Config::default(), |addr| {
        let mut control = connect(addr);
        let mut helds = Vec::new();
        for _ in 0..10 {
            let (mut stream, held) = held(addr);
            // Closing with a reply unread resets the connection.
            stream.write_all(&request(&[b"PING"])).unwrap();
            let mut first = [0];
            stream.read_exact(&mut first).unwrap();
            drop(stream);
            helds.push(held);
        }
        wait_until(|| info(&mut control, "clients", "connected_clients") == "1");
        roundtrip(&mut control, &[b"PING"], b"+PONG\r\n");
    });
}

#[test]
fn a_server_that_stops_ends_its_connections() {
    let Some(server) = start(Config::default()) else {
        return;
    };
    let (mut stream, _held) = held(server.local_addr());
    stop(server);
    expect_eof(&mut stream);
}

/// A thread that has closed a connection returns from its wait twice and then
/// sleeps: it does not go on waking up by itself.
#[test]
fn a_server_whose_clients_have_gone_sleeps() {
    // The clock of a replicated shard ticks all the time.
    if replicated() {
        return;
    }
    let Some(server) = Server::start(&["--threads", "2"]) else {
        return;
    };
    for _ in 0..50 {
        roundtrip(&mut server.connect(), &[b"PING"], b"+PONG\r\n");
    }
    wait_until(|| {
        let before = switches(server.pid());
        thread::sleep(Duration::from_millis(500));
        // One that wakes up 20 times per second has 10.
        switches(server.pid()) == before
    });
}

/// How often the threads of a process have gone to sleep.
fn switches(pid: u32) -> u64 {
    let threads = std::fs::read_dir(format!("/proc/{pid}/task")).unwrap();
    threads
        .map(|thread| {
            let status = std::fs::read_to_string(thread.unwrap().path().join("status")).unwrap();
            status
                .lines()
                .find_map(|line| line.strip_prefix("voluntary_ctxt_switches:"))
                .expect("the kernel counts them")
                .trim()
                .parse::<u64>()
                .unwrap()
        })
        .sum()
}

#[track_caller]
fn wait_until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !condition() {
        assert!(Instant::now() < deadline, "it does not happen");
        thread::sleep(Duration::from_millis(5));
    }
}
