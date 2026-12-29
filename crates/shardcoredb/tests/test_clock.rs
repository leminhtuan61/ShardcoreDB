//! The clock offset for tests: a replicated server that is started with
//! `SHARDCOREDB_TEST_CLOCK_OFFSET_FILE` naming a file adds the number of
//! milliseconds in that file to its wall clock, and follows the file while
//! it runs. The linearizability test moves the clocks of the nodes of a
//! cluster apart with it (`linearizability/README.md`); this test shows that
//! the offset arrives where the time of the keys is decided.
#![cfg(all(target_os = "linux", feature = "replication"))]

mod common;

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use common::process::{IO_TIMEOUT, TempDir, node_args, roundtrip};
use common::script::request;

/// A server that is killed when the test is over.
struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Sends one command and returns the first line of the reply.
fn first_line(stream: &mut TcpStream, args: &[&[u8]]) -> String {
    stream.write_all(&request(args)).unwrap();
    let mut line = Vec::new();
    let mut byte = [0];
    while !line.ends_with(b"\r\n") {
        stream.read_exact(&mut byte).expect("read a reply");
        line.push(byte[0]);
    }
    String::from_utf8_lossy(&line).trim_end().to_owned()
}

#[test]
fn the_clock_of_a_node_follows_the_offset_file() {
    let dir = TempDir::new("test-clock");
    let data = dir.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let offset = dir.path().join("clock-offset");
    fs::write(&offset, "0\n").unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_shardcoredb"))
        .args(["--port", "0", "--threads", "2"])
        .args(node_args(&data))
        .env("SHARDCOREDB_TEST_CLOCK_OFFSET_FILE", &offset)
        .stdout(Stdio::piped())
        .spawn()
        .expect("start the server");
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .expect("read the server's startup line");
    let node = Node(child);
    if line.is_empty() {
        if std::env::var_os("SHARDCOREDB_REQUIRE_IO_URING").is_some() {
            panic!("the server failed to start");
        }
        eprintln!("SKIPPED: the server did not start (io_uring unavailable?)");
        return;
    }
    let addr: SocketAddr = line
        .trim()
        .rsplit(' ')
        .next()
        .and_then(|addr| addr.parse().ok())
        .unwrap_or_else(|| panic!("unexpected startup line: {line:?}"));
    let mut stream = TcpStream::connect(addr).expect("connect to the server");
    stream.set_read_timeout(Some(IO_TIMEOUT)).unwrap();

    // A key with a minute to live is there, and stays for a while.
    roundtrip(
        &mut stream,
        &[b"SET", b"key", b"value", b"PX", b"60000"],
        b"+OK\r\n",
    );
    thread::sleep(Duration::from_millis(100));
    roundtrip(&mut stream, &[b"GET", b"key"], b"$5\r\nvalue\r\n");

    // The clock is stepped an hour ahead: the minute is over.
    fs::write(&offset, "3600000\n").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let reply = first_line(&mut stream, &[b"EXISTS", b"key"]);
        if reply == ":0" {
            break;
        }
        assert_eq!(reply, ":1");
        assert!(
            Instant::now() < deadline,
            "the key is still there 5 s after the clock was stepped"
        );
        thread::sleep(Duration::from_millis(10));
    }

    // Stepped back, the clock of the keys does not go back with it: a key
    // that was seen gone stays gone.
    fs::write(&offset, "0\n").unwrap();
    thread::sleep(Duration::from_millis(100));
    roundtrip(&mut stream, &[b"GET", b"key"], b"$-1\r\n");
    drop(node);
}
