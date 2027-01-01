//! Starting the server binary and talking to it over TCP.
//!
//! The server needs io_uring. On Linux hosts where io_uring is blocked (for
//! example by a container seccomp profile) [`Server::start`] returns `None`
//! and the test is skipped with a message, unless
//! `SHARDCOREDB_REQUIRE_IO_URING` is set, in which case it fails; CI sets it
//! so that a silent skip cannot pass for a green run.
//!
//! # The same tests against a replicated node
//!
//! With `SHARDCOREDB_TEST_REPLICATED=1` in the environment (and the server
//! built with the feature `replication`), [`Server::start`] starts the
//! server as a single replicated node: with `--peers` naming it alone and a
//! data directory of its own, which is removed with the [`Server`]. A test
//! then runs against a server that keeps every shard in a log and answers
//! commands on keys through it. Tests that start the server with an option
//! a replicated server refuses (`--snapshot-dir`, `--hot-keys on`,
//! `--multi-key atomic`), or with
//! `--max-memory`, whose tests count what a server that stands alone
//! stores, get that server, as without the variable, and a test whose subject does not exist on a replicated node
//! asks [`replicated`] and returns. [`Server::start_node`] starts a
//! replicated node whatever the environment says, on a data directory the
//! test keeps.

use super::script::{Rng, Script, request};
use super::silence;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// Exit status of the server when io_uring is unavailable (see `main.rs`).
const EXIT_URING_UNAVAILABLE: i32 = 3;
pub const IO_TIMEOUT: Duration = Duration::from_secs(20);

/// `true` if the tests of this run are to start the server as a single
/// replicated node; see the [module](self).
pub fn replicated() -> bool {
    cfg!(feature = "replication")
        && std::env::var("SHARDCOREDB_TEST_REPLICATED").is_ok_and(|value| value == "1")
}

/// `true` if the server of this run splits commands on keys of several
/// shards instead of ordering them: a replicated node always does, and a
/// server that stands alone does if `SHARDCOREDB_TEST_MULTI_KEY=split` is in
/// the environment, with which [`Server::start`] starts it with
/// `--multi-key split`. A test that itself gives `--multi-key` gets what it
/// asks for.
pub fn splits_multi_key() -> bool {
    replicated() || std::env::var("SHARDCOREDB_TEST_MULTI_KEY").is_ok_and(|value| value == "split")
}

/// A directory of its own for one server or test, removed when dropped.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new(name: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let path = std::env::temp_dir().join(format!(
            "scdb-test-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create a directory for the test");
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The first of the ports on which the node of `data_dir` listens for
/// other nodes: with enough of them for its threads, below the range from
/// which the kernel gives a port to whoever asks for any.
fn peer_port(data_dir: &Path) -> u16 {
    static GIVEN: Mutex<BTreeMap<PathBuf, u16>> = Mutex::new(BTreeMap::new());
    const COUNT: u16 = 64;
    const RANGES: u16 = 340;
    let mut given = GIVEN.lock().unwrap_or_else(|held| held.into_inner());
    if let Some(port) = given.get(data_dir) {
        return *port;
    }
    // Another test binary that runs at the same time begins elsewhere.
    let begin = (std::process::id() as u16).wrapping_mul(53);
    let port = (given.len() as u16..)
        .map(|slot| 10_000 + begin.wrapping_add(slot) % RANGES * COUNT)
        .filter(|port| !given.values().any(|taken| taken == port))
        .find(|port| {
            let all: Vec<_> = (*port..port + COUNT)
                .map(|port| TcpListener::bind(("127.0.0.1", port)))
                .collect();
            all.iter().all(Result::is_ok)
        })
        .expect("free ports");
    given.insert(data_dir.to_owned(), port);
    port
}

/// The options that make the server a single replicated node with its data
/// in `data_dir`, and say that its cluster is new if the directory is not a
/// node's yet. It listens for other nodes although it is alone, so each
/// directory has ports of its own, the same at every start.
pub fn node_args(data_dir: &Path) -> Vec<String> {
    let peers = format!("1=127.0.0.1:{}", peer_port(data_dir));
    let mut args = vec![
        "--peers",
        &peers,
        "--node-id",
        "1",
        "--cluster-id",
        "1",
        "--data-dir",
        data_dir.to_str().expect("a path that is text"),
    ];
    args.extend(first_start_args(data_dir));
    args.into_iter().map(str::to_owned).collect()
}

/// What a node is told at its first start and at no other: that the cluster is new, if its data directory `data_dir` is
/// not a node's yet.
pub fn first_start_args(data_dir: &Path) -> &'static [&'static str] {
    if data_dir.join("node.meta").exists() {
        &[]
    } else {
        &["--cluster-state", "new"]
    }
}

pub struct Server {
    child: Child,
    pub addr: SocketAddr,
    /// The test stops the server itself.
    exit_expected: bool,
    /// The data directory of a server that [`Server::start`] made a
    /// replicated node; removed with the server.
    _data_dir: Option<TempDir>,
}

impl Server {
    /// Starts the server on a free port. Returns `None` if the test should be
    /// skipped because io_uring is unavailable.
    pub fn start(extra_args: &[&str]) -> Option<Self> {
        Self::spawn(extra_args, None)
    }

    /// Starts the server as a single replicated node with its data in
    /// `data_dir`, which stays when the server is gone. Returns `None` if
    /// the test should be skipped because io_uring is unavailable.
    pub fn start_node(data_dir: &Path, extra_args: &[&str]) -> Option<Self> {
        let node = node_args(data_dir);
        let mut args: Vec<&str> = node.iter().map(String::as_str).collect();
        args.extend_from_slice(extra_args);
        Self::spawn_with(&args, None, None, &[])
    }

    /// Like [`start_node`](Self::start_node), with the variables `envs` in
    /// the server's environment and, with `log`, its error output written
    /// to that file.
    pub fn start_node_with(
        data_dir: &Path,
        extra_args: &[&str],
        envs: &[(&str, &str)],
        log: Option<&Path>,
    ) -> Option<Self> {
        let node = node_args(data_dir);
        let mut args: Vec<&str> = node.iter().map(String::as_str).collect();
        args.extend_from_slice(extra_args);
        let log = log.map(|log| File::create(log).expect("create the log file"));
        Self::spawn_with(&args, log, None, envs)
    }

    /// Like [`start`](Self::start), with the server's error output written
    /// to the file `log` instead of this process's error output.
    pub fn start_logging_to(extra_args: &[&str], log: &Path) -> Option<Self> {
        let file = File::create(log).expect("create the log file");
        Self::try_start(extra_args, Some(file)).unwrap_or_else(|status| {
            // A server that does not start says why in that file.
            let said = std::fs::read_to_string(log).unwrap_or_default();
            panic!("the server failed to start: {status}: {said}")
        })
    }

    /// Like [`start_logging_to`](Self::start_logging_to) for a server whose
    /// options say all there is to say, with the variables `envs` in its
    /// environment. `Err` with how it ended if the server ends before it
    /// has said where it listens, which a test that has it end itself
    /// expects.
    pub fn start_logging_with(
        extra_args: &[&str],
        envs: &[(&str, &str)],
        log: &Path,
    ) -> Result<Option<Self>, ExitStatus> {
        let log = File::create(log).expect("create the log file");
        Self::try_spawn(extra_args, Some(log), None, envs)
    }

    fn spawn(extra_args: &[&str], log: Option<File>) -> Option<Self> {
        Self::try_start(extra_args, log)
            .unwrap_or_else(|status| panic!("the server failed to start: {status}"))
    }

    fn try_start(extra_args: &[&str], log: Option<File>) -> Result<Option<Self>, ExitStatus> {
        // What a replicated server refuses to be started with, and the
        // memory limit: see the module documentation.
        let alone = |args: &[&str]| {
            args.iter()
                .any(|arg| ["--snapshot-dir", "--max-memory", "--peers"].contains(arg))
                || args.windows(2).any(|pair| pair == ["--hot-keys", "on"])
                || args
                    .windows(2)
                    .any(|pair| pair == ["--multi-key", "atomic"])
        };
        if !replicated() || alone(extra_args) {
            // See `splits_multi_key`.
            if splits_multi_key() && !extra_args.contains(&"--multi-key") {
                let mut args = extra_args.to_vec();
                args.extend_from_slice(&["--multi-key", "split"]);
                return Self::try_spawn(&args, log, None, &[]);
            }
            return Self::try_spawn(extra_args, log, None, &[]);
        }
        let data_dir = TempDir::new("node");
        let node = node_args(data_dir.path());
        let mut args: Vec<&str> = node.iter().map(String::as_str).collect();
        args.extend_from_slice(extra_args);
        Self::try_spawn(&args, log, Some(data_dir), &[])
    }

    fn spawn_with(
        extra_args: &[&str],
        log: Option<File>,
        data_dir: Option<TempDir>,
        envs: &[(&str, &str)],
    ) -> Option<Self> {
        Self::try_spawn(extra_args, log, data_dir, envs)
            .unwrap_or_else(|status| panic!("the server failed to start: {status}"))
    }

    fn try_spawn(
        extra_args: &[&str],
        log: Option<File>,
        data_dir: Option<TempDir>,
        envs: &[(&str, &str)],
    ) -> Result<Option<Self>, ExitStatus> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_shardcoredb"));
        command
            .args(["--port", "0"])
            .args(extra_args)
            .envs(envs.iter().copied())
            .stdout(Stdio::piped());
        if let Some(log) = log {
            command.stderr(log);
        }
        let mut child = command.spawn().expect("start the server");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .expect("read the server's startup line");
        if line.is_empty() {
            let status = child.wait().unwrap();
            if status.code() == Some(EXIT_URING_UNAVAILABLE)
                && std::env::var_os("SHARDCOREDB_REQUIRE_IO_URING").is_none()
            {
                eprintln!("SKIPPED: io_uring is not available in this environment");
                return Ok(None);
            }
            return Err(status);
        }
        let addr = line
            .trim()
            .rsplit(' ')
            .next()
            .and_then(|addr| addr.parse().ok())
            .unwrap_or_else(|| panic!("unexpected startup line: {line:?}"));
        silence::started(addr, child.id());
        Ok(Some(Self {
            child,
            addr,
            exit_expected: false,
            _data_dir: data_dir,
        }))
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

    /// Number of sockets the server process has open: those it listens on
    /// and its connections.
    ///
    /// Unlike [`open_fds`](Self::open_fds) this is exact at any moment for
    /// a server whose connections are known. The process can have another
    /// descriptor open for an instant that has nothing to do with its
    /// clients, even after it has said where it listens: with eight
    /// threads, the thread that waits for signals, which starts last, was
    /// seen to open `/sys/devices/system/cpu/online` and close it again
    /// (the C library does, on the thread's first allocation).
    pub fn open_sockets(&self) -> usize {
        std::fs::read_dir(format!("/proc/{}/fd", self.child.id()))
            .expect("list the server's file descriptors")
            .filter(|entry| {
                // A descriptor closed since it was listed is not a socket
                // the server has.
                entry
                    .as_ref()
                    .ok()
                    .and_then(|entry| std::fs::read_link(entry.path()).ok())
                    .is_some_and(|target| target.to_string_lossy().starts_with("socket:"))
            })
            .count()
    }

    /// Resident memory of the server process, in bytes.
    pub fn resident_memory(&self) -> u64 {
        self.memory("VmRSS:")
    }

    /// The most memory that was resident since the server was started, in
    /// bytes.
    pub fn peak_memory(&self) -> u64 {
        self.memory("VmHWM:")
    }

    fn memory(&self, field: &str) -> u64 {
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.child.id()))
            .expect("read the server's process status");
        status
            .lines()
            .find_map(|line| line.strip_prefix(field))
            .and_then(|value| value.trim().strip_suffix("kB"))
            .and_then(|kib| kib.trim().parse::<u64>().ok())
            .expect("the field in the server's process status")
            * 1024
    }

    /// Sends `signal` to the server, which is expected to go on running
    /// or to stand still (`SIGSTOP`, `SIGCONT`).
    pub fn signal(&self, signal: i32) {
        // SAFETY: `kill` takes no pointers; the process is this test's own
        // child, which has not been waited for, so the id is still its own.
        let sent = unsafe { libc::kill(self.child.id() as i32, signal) };
        assert_eq!(sent, 0, "signal the server");
    }

    /// Makes the server stand still (`SIGSTOP`) and waits until it does.
    /// The signal only asks: the threads of a process stop one by one as
    /// each gets to see it, and on a busy machine a thread can go on for
    /// a moment and answer another node after the signal was sent.
    #[track_caller]
    pub fn stand_still(&self) {
        self.signal(libc::SIGSTOP);
        let tasks = format!("/proc/{}/task", self.child.id());
        // The state is the field behind the name, which is in brackets
        // and may hold blanks.
        let stopped = |stat: String| {
            let state = stat
                .rsplit(')')
                .next()
                .and_then(|rest| rest.trim().chars().next());
            matches!(state, Some('T' | 't'))
        };
        let deadline = Instant::now() + IO_TIMEOUT;
        loop {
            let threads = std::fs::read_dir(&tasks).expect("the threads of the server");
            let still = threads.flatten().all(|thread| {
                // A thread that has ended meanwhile runs no more.
                std::fs::read_to_string(thread.path().join("stat")).map_or(true, stopped)
            });
            if still {
                return;
            }
            assert!(Instant::now() < deadline, "the server does not stand still");
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// The process id of the server.
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    /// `true` if the server says that every shard of it is ready (`ready`
    /// in `INFO replication`): commands on keys are served, or answered
    /// with the node that serves them, and not told to try again because
    /// the server has just started. Only on a server started with
    /// `--peers`.
    pub fn ready(&self) -> bool {
        let Ok(mut stream) = TcpStream::connect(self.addr) else {
            return false;
        };
        stream.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
        // A server that ends while it is asked is not ready.
        try_info_text(&mut stream, "replication")
            .is_ok_and(|text| text.lines().any(|line| line == "ready:1"))
    }

    /// Waits until the server says that it is ready; see
    /// [`ready`](Self::ready).
    #[track_caller]
    pub fn wait_ready(&self) {
        let deadline = Instant::now() + 6 * IO_TIMEOUT;
        while !self.ready() {
            assert!(Instant::now() < deadline, "the server is not ready");
            thread::sleep(Duration::from_millis(10));
        }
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

    /// `true` when the server has ended by itself, which no test expects
    /// that still holds it.
    #[allow(dead_code)]
    pub fn gone(&mut self) -> bool {
        let exited = self.child.try_wait().expect("query the server process");
        exited.is_some() && !self.exit_expected
    }

    /// Waits for the server to end by itself, which the test expects.
    pub fn exited(mut self) -> ExitStatus {
        self.exit_expected = true;
        let deadline = Instant::now() + 3 * IO_TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().expect("query the server process") {
                return status;
            }
            assert!(Instant::now() < deadline, "the server keeps running");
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

    /// Waits until the server has exactly `expected` sockets open
    /// ([`open_sockets`](Self::open_sockets)): it has closed the
    /// connections that were made since the count was taken, and none of
    /// those that were there.
    #[track_caller]
    pub fn wait_for_open_sockets(&self, expected: usize) {
        let deadline = Instant::now() + IO_TIMEOUT;
        loop {
            let open = self.open_sockets();
            if open == expected {
                return;
            }
            assert!(
                open > expected && Instant::now() < deadline,
                "the server has {open} sockets open, expected {expected}"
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
        silence::ended(self.addr);
        if let Some(status) = exited
            && !self.exit_expected
            && !thread::panicking()
        {
            panic!("the server exited during the test: {status}");
        }
    }
}

/// Fills `buf` from `stream`. If it has to wait too long, the error says
/// whether the rest came late or never; see [`silence`].
pub fn read_exact(stream: &mut TcpStream, buf: &mut [u8]) -> std::io::Result<()> {
    let mut filled = 0;
    while filled < buf.len() {
        match silence::read(stream, &mut buf[filled..]) {
            Ok(0) => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => filled += read,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Reads exactly `expected.len()` bytes and compares them with `expected`.
#[track_caller]
pub fn expect(stream: &mut TcpStream, expected: &[u8]) {
    let mut actual = vec![0; expected.len()];
    if let Err(error) = read_exact(stream, &mut actual) {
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

/// Reads until the server ends the connection. If nothing comes for too
/// long, the error says whether it came late or never.
pub fn read_to_end(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut all = Vec::new();
    let mut some = vec![0; 64 * 1024];
    loop {
        match silence::read(stream, &mut some) {
            Ok(0) => return Ok(all),
            Ok(count) => all.extend_from_slice(&some[..count]),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
}

/// Asserts that the server closes the connection without sending more data.
#[track_caller]
pub fn expect_eof(stream: &mut TcpStream) {
    let rest = read_to_end(stream).expect("read until end of stream");
    assert_eq!(
        String::from_utf8_lossy(&rest),
        "",
        "unexpected trailing data"
    );
}

/// Runs one connection's script: writes the whole pipeline in chunks while
/// reading the replies, and compares them one by one with the model's.
///
/// A reply has to come within [`IO_TIMEOUT`] of its command being sent.
/// Sending a long command in pieces of a few bytes can itself take longer
/// than that on a busy machine, and the server is not to blame for it.
pub fn run_script(mut stream: TcpStream, script: &Script, rng: &mut Rng, context: &str) {
    let input = script.input();
    let mut chunks = Vec::new();
    let mut rest = input.as_slice();
    let max_chunk = [3, 50, 1_000, 100_000][rng.below(4)];
    while !rest.is_empty() {
        let (chunk, tail) = rest.split_at(rng.between(1, max_chunk).min(rest.len()));
        // Now and then a pause, so that the server sees separate reads.
        chunks.push((chunk.to_vec(), rng.below(20) == 0));
        rest = tail;
    }

    let mut writer = stream.try_clone().unwrap();
    let sent = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = sent.clone();
    let writing = thread::spawn(move || {
        for (chunk, pause) in chunks {
            writer.write_all(&chunk).unwrap();
            count.fetch_add(chunk.len(), Ordering::Relaxed);
            if pause {
                thread::sleep(Duration::from_micros(200));
            }
        }
    });

    let mut needed = 0;
    for (index, step) in script.steps.iter().enumerate() {
        needed += step.request.len();
        let mut reply = vec![0; step.reply.len()];
        let mut filled = 0;
        while filled < reply.len() {
            let before = sent.load(Ordering::Relaxed);
            let began = Instant::now();
            let error = match stream.read(&mut reply[filled..]) {
                Ok(0) => std::io::ErrorKind::UnexpectedEof.into(),
                Ok(read) => {
                    filled += read;
                    continue;
                }
                Err(error) => error,
            };
            let sending = before < needed && sent.load(Ordering::Relaxed) > before;
            if error.kind() == std::io::ErrorKind::Interrupted
                || error.kind() == std::io::ErrorKind::WouldBlock && sending
            {
                continue;
            }
            let error = if error.kind() == std::io::ErrorKind::WouldBlock {
                eprintln!("{context}: no reply to command {index}");
                silence::explain(&stream, began)
            } else {
                error.to_string()
            };
            panic!(
                "{context}: reading the reply to command {index} ({}) failed: {error}; \
                 {} bytes sent, {needed} up to this command",
                step.text,
                sent.load(Ordering::Relaxed)
            );
        }
        assert!(
            reply == step.reply,
            "{context}: wrong reply to command {index} ({}): got {:?}, expected {:?}",
            step.text,
            String::from_utf8_lossy(&reply[..reply.len().min(200)]),
            String::from_utf8_lossy(&step.reply[..step.reply.len().min(200)]),
        );
    }
    writing.join().unwrap();
    // Nothing more was sent than the script's replies.
    roundtrip(&mut stream, &[b"PING", b"end"], b"$3\r\nend\r\n");
}

/// The text of an `INFO` reply for `section` (all sections if empty).
#[track_caller]
pub fn info_text(stream: &mut TcpStream, section: &str) -> String {
    let began = Instant::now();
    try_info_text(stream, section).unwrap_or_else(|error| {
        if error.kind() == std::io::ErrorKind::WouldBlock {
            panic!("INFO {section}: {}", silence::explain(stream, began));
        }
        panic!("INFO {section}: {error}")
    })
}

/// [`info_text`] of a server that may be ending: the error if the
/// connection ends before the reply is there.
pub fn try_info_text(stream: &mut TcpStream, section: &str) -> std::io::Result<String> {
    let command: &[&[u8]] = if section.is_empty() {
        &[b"INFO"]
    } else {
        &[b"INFO", section.as_bytes()]
    };
    stream.write_all(&request(command))?;
    // A bulk string: "$<len>\r\n<text>\r\n".
    let mut reader = BufReader::new(&mut *stream);
    let mut header = String::new();
    reader.read_line(&mut header)?;
    if header.is_empty() {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    let len: usize = header
        .trim()
        .strip_prefix('$')
        .and_then(|len| len.parse().ok())
        .unwrap_or_else(|| panic!("unexpected reply to INFO: {header:?}"));
    let mut text = vec![0; len + 2];
    reader.read_exact(&mut text)?;
    assert!(reader.buffer().is_empty(), "data after the INFO reply");
    Ok(String::from_utf8(text).unwrap())
}

/// One line of an `INFO` section, as `name:value`: the value.
#[track_caller]
pub fn info(stream: &mut TcpStream, section: &str, name: &str) -> String {
    let text = info_text(stream, section);
    text.lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
        .unwrap_or_else(|| panic!("no {name} in INFO {section}: {text:?}"))
        .to_owned()
}

/// Reads and discards until the server closes the connection; returns the
/// number of bytes read.
pub fn drain_until_closed(mut stream: TcpStream) -> usize {
    let mut buf = vec![0; 64 * 1024];
    let mut total = 0;
    loop {
        match stream.read(&mut buf) {
            Ok(0) => return total,
            Ok(count) => total += count,
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => return total,
            Err(error) => panic!("the connection was not closed: {error}"),
        }
    }
}
