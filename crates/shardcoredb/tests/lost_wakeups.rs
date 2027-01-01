//! Integration tests of input that the kernel does not announce: some
//! kernels lose the wake-up of a multishot receive, and the server then has
//! to find what is in the socket by itself (`worker/looks.rs`).
//!
//! The fault itself cannot be had on demand. What it does to the server can:
//! a socket with `SO_RCVLOWAT` set wakes nobody before so many bytes are in
//! it, while a receive that looks takes what there is. For that the server
//! runs inside the test process, which finds its sockets among its own.
//!
//! One thing is different: the kernel loses a wake-up only while it delivers
//! other input, so the server looks at a socket after it has received
//! something from it, and only once. Here the input that is not announced
//! has to follow other input soon.
#![cfg(target_os = "linux")]

mod common;

use std::io::{Read, Write};
use std::mem::size_of;
use std::net::{SocketAddr, TcpStream};
use std::os::fd::RawFd;
use std::thread;
use std::time::{Duration, Instant};

use common::script::{Rng, request};
use shardcoredb::server::{Config, Server};

/// Longer than it takes to look at a socket twice.
const QUIET: Duration = Duration::from_millis(300);
/// A socket is not looked at sooner than that after input was received.
const NOT_BEFORE: Duration = Duration::from_millis(50);

/// Runs `test` with the address of a server of one thread. Does nothing
/// where the server cannot run, unless it has to.
fn with_server(config: Config, test: impl FnOnce(SocketAddr)) {
    let config = Config {
        addr: SocketAddr::from(([127, 0, 0, 1], 0)),
        threads: 1,
        pin: false,
        ..config
    };
    let server = match Server::start(&config) {
        Ok(server) => server,
        Err(error)
            if error.is_uring_unavailable()
                && std::env::var_os("SHARDCOREDB_REQUIRE_IO_URING").is_none() =>
        {
            eprintln!("skipped: {error}");
            return;
        }
        Err(error) => panic!("{error}"),
    };
    test(server.local_addr());
    server.shutdown_handle().shutdown();
    server.wait().unwrap();
}

fn connect(addr: SocketAddr) -> TcpStream {
    let stream = TcpStream::connect(addr).unwrap();
    stream.set_nodelay(true).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    stream
}

/// The server's end of a connection that has been used already.
fn server_end(client: &TcpStream) -> RawFd {
    let client = client.local_addr().unwrap();
    let all = std::fs::read_dir("/proc/self/fd").unwrap();
    all.filter_map(|entry| entry.unwrap().file_name().to_str()?.parse().ok())
        .find(|&fd| peer(fd) == Some(client))
        .expect("the server runs in this process")
}

fn peer(fd: RawFd) -> Option<SocketAddr> {
    // SAFETY: all zeros is a valid address, of no family.
    let mut addr: libc::sockaddr_in = unsafe { std::mem::zeroed() };
    let mut len = size_of::<libc::sockaddr_in>() as libc::socklen_t;
    // SAFETY: the kernel writes at most `len` bytes to `addr`.
    let result = unsafe { libc::getpeername(fd, (&raw mut addr).cast(), &mut len) };
    (result == 0 && addr.sin_family == libc::AF_INET as libc::sa_family_t).then(|| {
        let ip = u32::from_be(addr.sin_addr.s_addr).to_be_bytes();
        SocketAddr::from((ip, u16::from_be(addr.sin_port)))
    })
}

/// From here on fewer than `bytes` bytes in the socket wake nobody.
fn wake_from(fd: RawFd, bytes: libc::c_int) {
    // SAFETY: the option is an `int`, and its length is given.
    let result = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVLOWAT,
            (&raw const bytes).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
}

fn bulk(text: &str) -> String {
    format!("${}\r\n{text}\r\n", text.len())
}

/// Reads exactly what is expected.
fn expect(stream: &mut TcpStream, reply: &str) {
    let mut read = vec![0; reply.len()];
    if let Err(error) = stream.read_exact(&mut read) {
        panic!("no reply ({error}), expected {reply:?}");
    }
    assert_eq!(String::from_utf8_lossy(&read), reply);
}

/// The wake-ups that the server says were lost.
fn lost(addr: SocketAddr) -> u64 {
    let mut stream = connect(addr);
    stream.write_all(&request(&[b"INFO", b"stats"])).unwrap();
    let mut text = Vec::new();
    while !text.ends_with(b"\r\n\r\n") {
        let mut some = [0; 4096];
        match stream.read(&mut some).unwrap() {
            0 => break,
            count => text.extend_from_slice(&some[..count]),
        }
        if String::from_utf8_lossy(&text).contains("lost_socket_wakeups:")
            && text.ends_with(b"\r\n")
        {
            break;
        }
    }
    let text = String::from_utf8(text).unwrap();
    text.lines()
        .find_map(|line| line.strip_prefix("lost_socket_wakeups:"))
        .expect("INFO has the counter")
        .parse()
        .unwrap()
}

#[test]
fn input_that_was_not_announced_is_received() {
    with_server(Config::default(), |addr| {
        let mut stream = connect(addr);
        stream.write_all(&request(&[b"PING", b"before"])).unwrap();
        expect(&mut stream, &bulk("before"));
        // Nothing was lost: a connection that is merely quiet is left alone.
        thread::sleep(QUIET);
        assert_eq!(lost(addr), 0);
        wake_from(server_end(&stream), 1000);
        let announced = "x".repeat(1000);
        let mut round = 0;
        let mut late = 0;
        while round < 5 {
            let text = format!("round {round}");
            let began = Instant::now();
            stream
                .write_all(&request(&[b"PING", announced.as_bytes()]))
                .unwrap();
            expect(&mut stream, &bulk(&announced));
            stream
                .write_all(&request(&[b"PING", text.as_bytes()]))
                .unwrap();
            if began.elapsed() < NOT_BEFORE {
                round += 1;
            } else {
                // Too late on a busy machine: the socket may have been
                // looked at before. The next input brings this one along.
                late += 1;
                assert!(late < 1000, "the machine is too busy for this test");
                stream
                    .write_all(&request(&[b"PING", announced.as_bytes()]))
                    .unwrap();
                expect(&mut stream, &(bulk(&text) + &bulk(&announced)));
                continue;
            }
            expect(&mut stream, &bulk(&text));
            println!("{text}: {:?}", began.elapsed());
        }
        assert!(lost(addr) >= 5);
    });
}

/// Input that arrives while the receive is cancelled and made anew, in pieces
/// of all sizes, some of which wake the server and most of which do not:
/// every byte is received once, and in order.
#[test]
fn nothing_is_lost_or_repeated_when_the_receive_is_made_anew() {
    const CLIENTS: u64 = 16;
    const REQUESTS: usize = 400;
    with_server(Config::default(), |addr| {
        thread::scope(|scope| {
            for client in 0..CLIENTS {
                scope.spawn(move || {
                    let mut rng = Rng::new(client);
                    let mut stream = connect(addr);
                    stream.write_all(&request(&[b"PING", b"before"])).unwrap();
                    expect(&mut stream, &bulk("before"));
                    wake_from(server_end(&stream), 500);
                    let mut texts: Vec<_> = (0..REQUESTS)
                        .map(|n| format!("{client}:{n}:{}", ".".repeat(rng.below(60))))
                        .collect();
                    // Announced, and what is still in the socket with it.
                    texts.push("x".repeat(1000));
                    let input: Vec<u8> = texts
                        .iter()
                        .flat_map(|text| request(&[b"PING", text.as_bytes()]))
                        .collect();
                    let mut output = stream.try_clone().unwrap();
                    let writer = scope.spawn(move || {
                        let (mut left, last) = input.split_at(input.len() - 1000);
                        while !left.is_empty() {
                            let most = [20, 300, 1000][rng.below(3)];
                            let (now, later) = left.split_at(left.len().min(1 + rng.below(most)));
                            output.write_all(now).unwrap();
                            left = later;
                            // About as long as it takes until the socket is
                            // looked at: 50 to 100 ms after the last input.
                            if rng.below(4) == 0 {
                                thread::sleep(Duration::from_micros(rng.below(110_000) as u64));
                            }
                        }
                        output.write_all(last).unwrap();
                    });
                    for text in &texts {
                        expect(&mut stream, &bulk(text));
                    }
                    writer.join().unwrap();
                });
            }
        });
        let lost = lost(addr);
        println!("{lost} receives were made anew");
        assert!(lost > 0);
    });
}

/// What a connection has sent that is paused because its client does not
/// read stays in the socket, and nobody makes it receive before it may.
#[test]
fn a_paused_connection_is_left_alone() {
    const READS: usize = 2000;
    let config = Config {
        output_buffer_limit: 64 * 1024,
        ..Config::default()
    };
    with_server(config, |addr| {
        let value = "v".repeat(64 * 1024);
        let mut stream = connect(addr);
        stream
            .write_all(&request(&[b"SET", b"key", value.as_bytes()]))
            .unwrap();
        expect(&mut stream, "+OK\r\n");
        let input = request(&[b"GET", b"key"]).repeat(READS);
        let mut output = stream.try_clone().unwrap();
        thread::scope(|scope| {
            scope.spawn(move || {
                output.write_all(&input).unwrap();
                // In the socket of a connection that has been paused.
                thread::sleep(QUIET);
                output.write_all(&request(&[b"PING", b"last"])).unwrap();
            });
            thread::sleep(3 * QUIET);
            assert_eq!(lost(addr), 0);
            for _ in 0..READS {
                expect(&mut stream, &bulk(&value));
            }
            expect(&mut stream, &bulk("last"));
        });
        assert_eq!(lost(addr), 0);
    });
}
