//! Starting the server binary and talking to it over TCP.
//!
//! The server needs io_uring. On Linux hosts where io_uring is blocked (for
//! example by a container seccomp profile) [`Server::start`] returns `None`
//! and the test is skipped with a message, unless
//! `OVERKILLDB_REQUIRE_IO_URING` is set, in which case it fails; CI sets it
//! so that a silent skip cannot pass for a green run.

use super::script::request;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// Exit status of the server when io_uring is unavailable (see `main.rs`).
const EXIT_URING_UNAVAILABLE: i32 = 3;
pub const IO_TIMEOUT: Duration = Duration::from_secs(20);

pub struct Server {
    child: Child,
    pub addr: SocketAddr,
    /// The test stops the server itself.
    exit_expected: bool,
}

impl Server {
    /// Starts the server on a free port. Returns `None` if the test should be
    /// skipped because io_uring is unavailable.
    pub fn start(extra_args: &[&str]) -> Option<Self> {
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
        Some(Self {
            child,
            addr,
            exit_expected: false,
        })
    }

    pub fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect(self.addr).expect("connect to the server");
        stream.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
        stream.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
    }

    /// Number of file descriptors the server process has open.
    pub fn open_fds(&self) -> usize {
        std::fs::read_dir(format!("/proc/{}/fd", self.child.id()))
            .expect("list the server's file descriptors")
            .count()
    }

    /// Sends `signal` to the server and waits for it to exit.
    pub fn stop(mut self, signal: i32) -> ExitStatus {
        self.exit_expected = true;
        // SAFETY: `kill` takes no pointers; the process is this test's own
        // child, which has not been waited for, so the id is still its own.
        let sent = unsafe { libc::kill(self.child.id() as i32, signal) };
        assert_eq!(sent, 0, "signal the server");
        let deadline = Instant::now() + IO_TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().expect("query the server process") {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "the server did not stop after signal {signal}"
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// Waits until the server has no more than `expected` descriptors open,
    /// i.e. it has closed the connections opened since the count was taken.
    pub fn wait_for_open_fds(&self, expected: usize) {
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
            && !self.exit_expected
            && !thread::panicking()
        {
            panic!("the server exited during the test: {status}");
        }
    }
}

/// Reads exactly `expected.len()` bytes and compares them with `expected`.
#[track_caller]
pub fn expect(stream: &mut TcpStream, expected: &[u8]) {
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
pub fn roundtrip(stream: &mut TcpStream, args: &[&[u8]], expected: &[u8]) {
    stream.write_all(&request(args)).unwrap();
    expect(stream, expected);
}

/// Asserts that the server closes the connection without sending more data.
#[track_caller]
pub fn expect_eof(stream: &mut TcpStream) {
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
