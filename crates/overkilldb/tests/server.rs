//! Integration tests: start the real server binary and talk to it over TCP.
//!
//! The server needs io_uring, so these tests exist only on Linux. On Linux
//! hosts where io_uring is blocked (for example by a container seccomp
//! profile) they are skipped with a message, unless
//! `OVERKILLDB_REQUIRE_IO_URING` is set, in which case they fail; CI sets it
//! so that a silent skip cannot pass for a green run.
#![cfg(target_os = "linux")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// Exit status of the server when io_uring is unavailable (see `main.rs`).
const EXIT_URING_UNAVAILABLE: i32 = 3;
const IO_TIMEOUT: Duration = Duration::from_secs(20);

struct Server {
    child: Child,
    addr: SocketAddr,
}

impl Server {
    /// Starts the server on a free port. Returns `None` if the test should be
    /// skipped because io_uring is unavailable.
    fn start(extra_args: &[&str]) -> Option<Self> {
        let mut child = Command::new(env!("CARGO_BIN_EXE_overkilldb"))
            .args(["--port", "0"])
            .args(extra_args)
            .stdout(Stdio::piped())
            .spawn()
            .expect("start the server");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .expect("read the server's startup line");
        if line.is_empty() {
            let status = child.wait().unwrap();
            if status.code() == Some(EXIT_URING_UNAVAILABLE)
                && std::env::var_os("OVERKILLDB_REQUIRE_IO_URING").is_none()
            {
                eprintln!("SKIPPED: io_uring is not available in this environment");
                return None;
            }
            panic!("the server failed to start: {status}");
        }
        let addr = line
            .trim()
            .rsplit(' ')
            .next()
            .and_then(|addr| addr.parse().ok())
            .unwrap_or_else(|| panic!("unexpected startup line: {line:?}"));
        Some(Self { child, addr })
    }

    fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect(self.addr).expect("connect to the server");
        stream.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
    }

    /// Number of file descriptors the server process has open.
    fn open_fds(&self) -> usize {
        std::fs::read_dir(format!("/proc/{}/fd", self.child.id()))
            .expect("list the server's file descriptors")
            .count()
    }

    /// Waits until the server has no more than `expected` descriptors open,
    /// i.e. it has closed the connections opened since the count was taken.
    fn wait_for_open_fds(&self, expected: usize) {
        let deadline = Instant::now() + IO_TIMEOUT;
        loop {
            let open = self.open_fds();
            if open <= expected {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the server still has {open} descriptors open, expected {expected}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let exited = self.child.try_wait().expect("query the server process");
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(status) = exited
            && !thread::panicking()
        {
            panic!("the server exited during the test: {status}");
        }
    }
}

/// Encodes a request as a RESP array of bulk strings.
fn request(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn bulk(value: &[u8]) -> Vec<u8> {
    let mut out = format!("${}\r\n", value.len()).into_bytes();
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
    out
}

/// Reads exactly `expected.len()` bytes and compares them with `expected`.
#[track_caller]
fn expect(stream: &mut TcpStream, expected: &[u8]) {
    let mut actual = vec![0; expected.len()];
    if let Err(error) = stream.read_exact(&mut actual) {
        panic!(
            "reading a reply failed: {error}; expected {:?}",
            String::from_utf8_lossy(&expected[..expected.len().min(200)])
        );
    }
    if actual != expected {
        // Avoid dumping megabytes on a mismatch.
        let at = actual
            .iter()
            .zip(expected)
            .position(|(a, b)| a != b)
            .unwrap();
        let window = at.saturating_sub(40)..(at + 40).min(expected.len());
        panic!(
            "reply differs at byte {at}: got {:?}, expected {:?}",
            String::from_utf8_lossy(&actual[window.clone()]),
            String::from_utf8_lossy(&expected[window])
        );
    }
}

#[track_caller]
fn roundtrip(stream: &mut TcpStream, args: &[&[u8]], expected: &[u8]) {
    stream.write_all(&request(args)).unwrap();
    expect(stream, expected);
}

/// Asserts that the server closes the connection without sending more data.
#[track_caller]
fn expect_eof(stream: &mut TcpStream) {
    let mut rest = Vec::new();
    stream
        .read_to_end(&mut rest)
        .expect("read until end of stream");
    assert_eq!(
        String::from_utf8_lossy(&rest),
        "",
        "unexpected trailing data"
    );
}

/// A pipeline of `count` SET/GET/DEL/GET rounds on distinct keys, and the
/// replies it must produce.
fn pipeline(count: usize, tag: &str) -> (Vec<u8>, Vec<u8>) {
    let mut requests = Vec::new();
    let mut replies = Vec::new();
    for i in 0..count {
        let key = format!("{tag}:key:{i}").into_bytes();
        let value = format!("{tag}:value:{i}:{}", "x".repeat(i % 50)).into_bytes();
        requests.extend(request(&[b"SET", &key, &value]));
        replies.extend_from_slice(b"+OK\r\n");
        requests.extend(request(&[b"GET", &key]));
        replies.extend(bulk(&value));
        requests.extend(request(&[b"DEL", &key]));
        replies.extend_from_slice(b":1\r\n");
        requests.extend(request(&[b"GET", &key]));
        replies.extend_from_slice(b"$-1\r\n");
    }
    (requests, replies)
}

#[test]
fn ping_set_get_del() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
    roundtrip(&mut c, &[b"PING", b"hello"], b"$5\r\nhello\r\n");
    roundtrip(&mut c, &[b"GET", b"k"], b"$-1\r\n");
    roundtrip(&mut c, &[b"SET", b"k", b"v1"], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"k"], b"$2\r\nv1\r\n");
    roundtrip(&mut c, &[b"set", b"k", b"v2"], b"+OK\r\n");
    roundtrip(&mut c, &[b"get", b"k"], b"$2\r\nv2\r\n");
    roundtrip(&mut c, &[b"SET", b"empty", b""], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"empty"], b"$0\r\n\r\n");
    roundtrip(&mut c, &[b"SET", b"bin\r\n\0", b"\0\r\n\xff"], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"bin\r\n\0"], b"$4\r\n\0\r\n\xff\r\n");
    roundtrip(&mut c, &[b"DEL", b"k", b"empty", b"missing"], b":2\r\n");
    roundtrip(&mut c, &[b"DEL", b"k"], b":0\r\n");
    roundtrip(&mut c, &[b"GET", b"k"], b"$-1\r\n");
}

#[test]
fn data_is_shared_between_connections() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut a = server.connect();
    let mut b = server.connect();

    roundtrip(&mut a, &[b"SET", b"shared", b"from-a"], b"+OK\r\n");
    roundtrip(&mut b, &[b"GET", b"shared"], b"$6\r\nfrom-a\r\n");
    roundtrip(&mut b, &[b"DEL", b"shared"], b":1\r\n");
    roundtrip(&mut a, &[b"GET", b"shared"], b"$-1\r\n");
}

#[test]
fn errors_keep_the_connection_usable() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    roundtrip(
        &mut c,
        &[b"FLUSHALL", b"ASYNC"],
        b"-ERR unknown command 'FLUSHALL', with args beginning with: 'ASYNC' \r\n",
    );
    roundtrip(
        &mut c,
        &[b"GET"],
        b"-ERR wrong number of arguments for 'get' command\r\n",
    );
    roundtrip(
        &mut c,
        &[b"SET", b"k", b"v", b"KEEPTTL"],
        b"-ERR syntax error\r\n",
    );
    roundtrip(
        &mut c,
        &[b"SET", b"k", b"v", b"PX", b"0"],
        b"-ERR invalid expire time in 'set' command\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"k"], b"$-1\r\n");
    roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
}

#[test]
fn set_conditions_and_expiry() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    // NX and XX.
    roundtrip(&mut c, &[b"SET", b"k", b"1", b"XX"], b"$-1\r\n");
    roundtrip(&mut c, &[b"SET", b"k", b"1", b"NX"], b"+OK\r\n");
    roundtrip(&mut c, &[b"SET", b"k", b"2", b"NX"], b"$-1\r\n");
    roundtrip(&mut c, &[b"SET", b"k", b"3", b"XX"], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"k"], b"$1\r\n3\r\n");

    // SET NX PX as a lock with a time limit: the second owner is refused
    // until the first one's time is up.
    let started = Instant::now();
    roundtrip(
        &mut c,
        &[b"SET", b"lock", b"a", b"NX", b"PX", b"300"],
        b"+OK\r\n",
    );
    roundtrip(
        &mut c,
        &[b"SET", b"lock", b"b", b"NX", b"PX", b"300"],
        b"$-1\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"lock"], b"$1\r\na\r\n");
    assert!(
        started.elapsed() < Duration::from_millis(300),
        "the test machine is too slow for this test's timing"
    );
    thread::sleep(Duration::from_millis(320));
    roundtrip(&mut c, &[b"GET", b"lock"], b"$-1\r\n");
    roundtrip(
        &mut c,
        &[b"SET", b"lock", b"b", b"NX", b"PX", b"60000"],
        b"+OK\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"lock"], b"$1\r\nb\r\n");

    // Seconds, and absolute Unix times.
    roundtrip(&mut c, &[b"SET", b"ex", b"v", b"EX", b"100"], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"ex"], b"$1\r\nv\r\n");
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let future = (now_ms + 60_000).to_string();
    let past = (now_ms - 1_000).to_string();
    roundtrip(
        &mut c,
        &[b"SET", b"at", b"v", b"PXAT", future.as_bytes()],
        b"+OK\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"at"], b"$1\r\nv\r\n");
    roundtrip(
        &mut c,
        &[b"SET", b"at", b"v", b"PXAT", past.as_bytes()],
        b"+OK\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"at"], b"$-1\r\n");
    let past_s = (now_ms / 1000 - 1).to_string();
    roundtrip(
        &mut c,
        &[b"SET", b"ex", b"v", b"EXAT", past_s.as_bytes()],
        b"+OK\r\n",
    );
    roundtrip(&mut c, &[b"GET", b"ex"], b"$-1\r\n");

    // A plain SET removes the time limit.
    roundtrip(&mut c, &[b"SET", b"lock", b"c", b"PX", b"100"], b"+OK\r\n");
    roundtrip(&mut c, &[b"SET", b"lock", b"d"], b"+OK\r\n");
    thread::sleep(Duration::from_millis(120));
    roundtrip(&mut c, &[b"GET", b"lock"], b"$1\r\nd\r\n");
}

/// What clients send when they connect: none of it may fail, except asking
/// for RESP3, which must be refused the way clients expect.
#[test]
fn connection_handshake_commands() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    let version = env!("CARGO_PKG_VERSION");
    let hello = format!(
        "*14\r\n$6\r\nserver\r\n$10\r\noverkilldb\r\n$7\r\nversion\r\n${}\r\n{version}\r\n\
         $5\r\nproto\r\n:2\r\n$2\r\nid\r\n:0\r\n$4\r\nmode\r\n$10\r\nstandalone\r\n\
         $4\r\nrole\r\n$6\r\nmaster\r\n$7\r\nmodules\r\n*0\r\n",
        version.len()
    );
    roundtrip(&mut c, &[b"HELLO"], hello.as_bytes());
    roundtrip(&mut c, &[b"HELLO", b"2"], hello.as_bytes());
    roundtrip(
        &mut c,
        &[b"HELLO", b"2", b"SETNAME", b"test"],
        hello.as_bytes(),
    );
    roundtrip(
        &mut c,
        &[b"HELLO", b"3"],
        b"-NOPROTO sorry, this protocol version is not supported.\r\n",
    );

    roundtrip(&mut c, &[b"COMMAND"], b"*0\r\n");
    roundtrip(&mut c, &[b"COMMAND", b"DOCS"], b"*0\r\n");
    roundtrip(
        &mut c,
        &[b"CLIENT", b"SETINFO", b"LIB-NAME", b"test"],
        b"+OK\r\n",
    );
    roundtrip(
        &mut c,
        &[b"CLIENT", b"SETINFO", b"LIB-VER", b"1.0"],
        b"+OK\r\n",
    );
    roundtrip(&mut c, &[b"CLIENT", b"SETNAME", b"test"], b"+OK\r\n");

    // The connection is in a normal state afterwards.
    roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
}

#[test]
fn inline_commands() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    c.write_all(b"PING\r\nSET inline value\r\n\r\nGET inline\r\n")
        .unwrap();
    expect(&mut c, b"+PONG\r\n+OK\r\n$5\r\nvalue\r\n");
}

#[test]
fn pipelined_requests_are_answered_in_order() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    let (requests, replies) = pipeline(5_000, "pipe");
    // Write from another thread: the pipeline is larger than the socket
    // buffers, so the replies must be read while it is still being written.
    let mut writer = c.try_clone().unwrap();
    let writing = thread::spawn(move || writer.write_all(&requests).unwrap());
    expect(&mut c, &replies);
    writing.join().unwrap();
    roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
}

#[test]
fn request_split_across_reads() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    // One byte per segment, with pauses so the server sees separate reads.
    let (requests, replies) = pipeline(3, "split");
    for byte in &requests {
        c.write_all(&[*byte]).unwrap();
        thread::sleep(Duration::from_micros(300));
    }
    expect(&mut c, &replies);

    // Pauses at the awkward places: inside a length line, between CR and LF,
    // inside a payload.
    for part in [
        &b"*3\r"[..],
        b"\n$3\r\nSE",
        b"T\r\n$",
        b"1",
        b"0\r\nsplit:slow",
        b"\r",
        b"\n$5\r\nva",
        b"lue\r\n*2\r\n$3\r\nGET\r\n$10\r\nsplit:slo",
    ] {
        c.write_all(part).unwrap();
        thread::sleep(Duration::from_millis(20));
    }
    // Nothing but the SET can have been answered so far.
    expect(&mut c, b"+OK\r\n");
    c.write_all(b"w\r\n").unwrap();
    expect(&mut c, b"$5\r\nvalue\r\n");
}

/// With two 8-byte receive buffers every request spans several buffers and
/// the buffer ring keeps running dry, so this covers reassembly as well as
/// re-arming the receive after the kernel ran out of buffers.
#[test]
fn tiny_receive_buffers() {
    let Some(server) = Server::start(&["--recv-buffers", "2", "--recv-buffer-size", "8"]) else {
        return;
    };

    let clients: Vec<_> = (0..8)
        .map(|id| {
            let mut c = server.connect();
            thread::spawn(move || {
                let (requests, replies) = pipeline(300, &format!("tiny{id}"));
                let mut writer = c.try_clone().unwrap();
                let writing = thread::spawn(move || writer.write_all(&requests).unwrap());
                expect(&mut c, &replies);
                writing.join().unwrap();
            })
        })
        .collect();
    for client in clients {
        client.join().unwrap();
    }
}

#[test]
fn large_values() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut c = server.connect();

    let value: Vec<u8> = (0..4 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    roundtrip(&mut c, &[b"SET", b"big", &value], b"+OK\r\n");
    roundtrip(&mut c, &[b"GET", b"big"], &bulk(&value));

    // Ask for far more than the socket buffers hold before reading any of
    // it, so the server has to send its reply in several pieces.
    let rounds = 16;
    c.write_all(&request(&[b"GET", b"big"]).repeat(rounds))
        .unwrap();
    thread::sleep(Duration::from_millis(200));
    let reply = bulk(&value);
    for _ in 0..rounds {
        expect(&mut c, &reply);
    }
    roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
}

#[test]
fn many_concurrent_connections() {
    let Some(server) = Server::start(&[]) else {
        return;
    };

    let clients: Vec<_> = (0..64)
        .map(|id| {
            let mut c = server.connect();
            thread::spawn(move || {
                let key = format!("conn:{id}").into_bytes();
                for round in 0..200 {
                    let value = format!("{id}:{round}").into_bytes();
                    roundtrip(&mut c, &[b"SET", &key, &value], b"+OK\r\n");
                    roundtrip(&mut c, &[b"GET", &key], &bulk(&value));
                }
                roundtrip(&mut c, &[b"DEL", &key], b":1\r\n");
            })
        })
        .collect();
    for client in clients {
        client.join().unwrap();
    }
}

#[test]
fn protocol_error_is_reported_and_closes_the_connection() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let mut bystander = server.connect();
    let mut c = server.connect();

    // Requests before the invalid one are answered; those after it are not.
    c.write_all(b"*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n:1\r\n*1\r\n$4\r\nPING\r\n")
        .unwrap();
    expect(
        &mut c,
        b"+PONG\r\n-ERR Protocol error: expected '$', got ':'\r\n",
    );
    expect_eof(&mut c);

    roundtrip(&mut bystander, &[b"PING"], b"+PONG\r\n");
}

#[test]
fn half_closed_client_still_gets_its_replies() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let baseline = server.open_fds();
    let mut c = server.connect();

    let (requests, replies) = pipeline(200, "half");
    c.write_all(&requests).unwrap();
    c.shutdown(Shutdown::Write).unwrap();
    expect(&mut c, &replies);
    expect_eof(&mut c);
    server.wait_for_open_fds(baseline);
}

#[test]
fn client_disconnects() {
    let Some(server) = Server::start(&[]) else {
        return;
    };
    let baseline = server.open_fds();
    let mut survivor = server.connect();
    roundtrip(
        &mut survivor,
        &[b"SET", b"big", &vec![b'x'; 1024 * 1024]],
        b"+OK\r\n",
    );
    let with_survivor = server.open_fds();
    assert_eq!(with_survivor, baseline + 1);

    // Idle connection closed.
    drop(server.connect());

    // Closed in the middle of a request; the complete request before it is
    // still executed.
    let mut c = server.connect();
    c.write_all(
        b"*3\r\n$3\r\nSET\r\n$4\r\nleft\r\n$1\r\n1\r\n*3\r\n$3\r\nSET\r\n$5\r\nright\r\n$10\r\nabc",
    )
    .unwrap();
    drop(c);

    // Closed without reading the replies, while the server still has
    // megabytes queued for it. Unread input makes the close a reset.
    for _ in 0..4 {
        let mut c = server.connect();
        c.write_all(&request(&[b"GET", b"big"]).repeat(64)).unwrap();
        thread::sleep(Duration::from_millis(20));
        drop(c);
    }

    // Many short-lived connections, so connection slots are reused.
    for i in 0..300 {
        let mut c = server.connect();
        if i % 3 != 0 {
            roundtrip(&mut c, &[b"PING"], b"+PONG\r\n");
        }
        if i % 3 == 2 {
            c.write_all(b"*1\r\n$4\r\nPI").unwrap();
        }
    }

    // The server has closed every one of those sockets and still works.
    server.wait_for_open_fds(with_survivor);
    roundtrip(&mut survivor, &[b"GET", b"left"], b"$1\r\n1\r\n");
    roundtrip(&mut survivor, &[b"GET", b"right"], b"$-1\r\n");
    let mut newcomer = server.connect();
    roundtrip(&mut newcomer, &[b"PING"], b"+PONG\r\n");
}
