//! What a test finds out about a server that does not answer in time.
//!
//! A test that waits for a reply gives up after a while, and all that is
//! left then is that there was none. That can be a server that has
//! forgotten the connection, one that gets no processor time, or a machine
//! that stood still, the test included. [`explain`] looks at what tells
//! them from each other, and then goes on waiting: the most important
//! question is whether the reply comes late or never.
//!
//! It goes from looking to asking, in this order, because a question on a
//! new connection wakes the thread that gets it, and a thread that has
//! slept through a wake-up would then answer as if nothing had been wrong:
//!
//! 1. What the kernel says of the server's threads, of its rings and of the
//!    connection, and of the machine. The server notices nothing of it.
//! 2. Whether the reply comes by itself, for [`UNTOUCHED`].
//! 3. What the server says of itself: `DEBUG CONNECTIONS` and `INFO` on new
//!    connections, enough of them that every thread gets one.
//! 4. Whether the reply comes now, or at all, for [`AT_LAST`].
//!
//! How long a sleep of 10 ms takes is measured by every test all the time
//! ([`watch_the_machine`]), so that the report can say how it was *during*
//! the silence.

use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, Once};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use super::script::request;

/// How long the reply may still come by itself before the server is asked.
const UNTOUCHED: Duration = Duration::from_secs(20);
/// How long the reply may still come after the server was asked. A reply
/// that is not there then counts as one that never comes.
const AT_LAST: Duration = Duration::from_secs(100);
/// How long the server has to answer the questions.
const ANSWER: Duration = Duration::from_secs(5);
/// No more lines than this of any list.
const LINES: usize = 40;

/// The servers this process has started: their addresses and processes.
static SERVERS: Mutex<BTreeMap<SocketAddr, u32>> = Mutex::new(BTreeMap::new());

fn servers() -> impl DerefMut<Target = BTreeMap<SocketAddr, u32>> {
    SERVERS.lock().unwrap_or_else(|held| held.into_inner())
}

/// Process `pid` listens at `addr`.
pub fn started(addr: SocketAddr, pid: u32) {
    servers().insert(addr, pid);
    watch_the_machine();
}

/// The server at `addr` is gone.
pub fn ended(addr: SocketAddr) {
    servers().remove(&addr);
}

/// A connection whose reads explain themselves ([`explain`]) when they run
/// out of time; otherwise it is the stream it is made of.
#[derive(Debug)]
pub struct Patient(pub TcpStream);

impl Read for Patient {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        read(&mut self.0, buf)
    }
}

impl Deref for Patient {
    type Target = TcpStream;

    fn deref(&self) -> &TcpStream {
        &self.0
    }
}

impl DerefMut for Patient {
    fn deref_mut(&mut self) -> &mut TcpStream {
        &mut self.0
    }
}

/// Reads from `stream`. If its time limit runs out, the error says whether
/// something came late or never, and the rest is printed; see [`explain`].
pub fn read(stream: &mut TcpStream, buf: &mut [u8]) -> std::io::Result<usize> {
    let began = Instant::now();
    match stream.read(buf) {
        Err(error) if error.kind() == ErrorKind::WouldBlock => Err(std::io::Error::new(
            ErrorKind::WouldBlock,
            explain(stream, began),
        )),
        result => result,
    }
}

/// Finds out why nothing has come on `stream` since `began`, and waits
/// whether something still does. Prints what it finds; returns the answer
/// to the question whether it came late or never.
pub fn explain(stream: &TcpStream, began: Instant) -> String {
    explain_within(stream, began, UNTOUCHED, AT_LAST)
}

/// [`explain`] with other limits than [`UNTOUCHED`] and [`AT_LAST`].
pub fn explain_within(
    stream: &TcpStream,
    began: Instant,
    untouched: Duration,
    at_last: Duration,
) -> String {
    let (Ok(client), Ok(server)) = (stream.local_addr(), stream.peer_addr()) else {
        return "the connection is gone".to_owned();
    };
    let Some(pid) = servers().get(&server).copied() else {
        return format!("no reply for {:?}", began.elapsed());
    };
    let name = format!("connection {client} of the server {server}, process {pid}");
    let limit = stream.read_timeout().ok().flatten();
    let say = |what: &str, text: &str| {
        eprintln!(
            "{name}: {what}, {:.1} s after the wait began\n{}",
            began.elapsed().as_secs_f64(),
            text.trim_end()
        );
    };
    say("no reply", &looked_at(pid, Some((client, server)), began));
    let verdict = arrived(stream, began, untouched, "by itself").or_else(|| {
        say("still no reply", &looked_at(pid, None, began));
        say("the server was asked", &asked(pid, server, Some(client)));
        arrived(
            stream,
            began,
            at_last,
            "only after the server was asked on new connections",
        )
    });
    let _ = stream.set_read_timeout(limit);
    let verdict = verdict.unwrap_or_else(|| {
        say("never", &looked_at(pid, Some((client, server)), began));
        format!("NEVER: no reply for {:.1} s", began.elapsed().as_secs_f64())
    });
    say("the answer", &verdict);
    verdict
}

/// Waits up to `limit` for something to read, and says so if it comes. The
/// bytes stay where they are.
fn arrived(stream: &TcpStream, began: Instant, limit: Duration, how: &str) -> Option<String> {
    let deadline = Instant::now() + limit;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return None;
        }
        stream.set_read_timeout(Some(left)).ok()?;
        let came = match stream.peek(&mut [0]) {
            Ok(0) => "the end of the stream came".to_owned(),
            Ok(_) => "the reply came".to_owned(),
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == ErrorKind::WouldBlock => return None,
            Err(error) => format!("the connection failed ({error})"),
        };
        return Some(format!(
            "LATE: {came} after {:.1} s, {how}",
            began.elapsed().as_secs_f64()
        ));
    }
}

// What can be seen without asking the server.

fn text_of(path: impl AsRef<Path>) -> String {
    fs::read_to_string(path).unwrap_or_else(|error| format!("({error})"))
}

/// The line of `text` that starts with `name`, without runs of blanks.
fn line_of(text: &str, name: &str) -> String {
    let found = text.lines().find(|line| line.starts_with(name));
    let words = found.unwrap_or("(unknown)").split_whitespace();
    words.collect::<Vec<_>>().join(" ")
}

/// What the kernel says of the process `pid`, of its `connection` (the
/// addresses of the client and of the server), and of the machine, with what
/// happened in one second; and how the machine was since `began`.
pub fn looked_at(pid: u32, connection: Option<(SocketAddr, SocketAddr)>, began: Instant) -> String {
    let process = format!("/proc/{pid}");
    // Nanoseconds a thread has run, and has waited for a processor.
    let times = |task: &Path| {
        let text = text_of(task.join("schedstat"));
        let mut fields = text
            .split_whitespace()
            .map(|field| field.parse().unwrap_or(0));
        [fields.next().unwrap_or(0), fields.next().unwrap_or(0u64)]
    };
    // What has been handed to the page cache, and what of that and of what
    // everybody else wrote is not on the disk yet.
    let written = || {
        let memory = text_of("/proc/meminfo");
        format!(
            "{}; on the whole machine {}, {}",
            line_of(&text_of(format!("{process}/io")), "write_bytes"),
            line_of(&memory, "Dirty:"),
            line_of(&memory, "Writeback:")
        )
    };
    let tasks: Vec<PathBuf> = fs::read_dir(format!("{process}/task"))
        .map(|tasks| tasks.flatten().map(|task| task.path()).collect())
        .unwrap_or_default();

    let (bytes, processors) = (written(), processor_time());
    let before: Vec<_> = tasks
        .iter()
        .map(|task| {
            let state = line_of(&text_of(task.join("status")), "State:");
            let name = text_of(task.join("comm")).trim().to_owned();
            let wchan = text_of(task.join("wchan"));
            (format!("{name}: {state}, in {wchan}"), times(task))
        })
        .collect();
    let sleeps = Instant::now();
    let mut longest = Duration::ZERO;
    while sleeps.elapsed() < Duration::from_secs(1) {
        let one = Instant::now();
        thread::sleep(Duration::from_millis(10));
        longest = longest.max(one.elapsed());
    }

    let mut report = String::new();
    for (task, (thread, before)) in tasks.iter().zip(before) {
        let after = times(task);
        let [ran, waited] = [0, 1].map(|i| after[i].saturating_sub(before[i]) / 1_000_000);
        let _ = writeln!(
            report,
            "  {thread}; in a second it ran {ran} ms and waited {waited} ms for a processor; \
             in all it ran {} ms and waited {} ms",
            after[0] / 1_000_000,
            after[1] / 1_000_000,
        );
    }
    if let Some((client, server)) = connection {
        let _ = writeln!(
            report,
            "  the server's socket: {}\n  the client's socket: {}",
            queues(server.port(), client.port()),
            queues(client.port(), server.port())
        );
        for (fd, text) in rings(pid) {
            let _ = writeln!(report, "  the ring {fd}:");
            for line in text.lines().take(LINES) {
                let _ = writeln!(report, "    {line}");
            }
        }
    }
    let _ = writeln!(report, "  {bytes}\n  a second later {}", written());
    let _ = writeln!(
        report,
        "  since the wait began: {}\n  the longest sleep of 10 ms in the last second: {longest:?}",
        sleeps_since(began)
    );
    let spent: Vec<_> = processor_time()
        .iter()
        .zip(&processors)
        .map(|((name, after), (_, before))| format!("{name} {}", after.saturating_sub(*before)))
        .collect();
    let memory = text_of("/proc/meminfo");
    let _ = writeln!(
        report,
        "  load {}; {} processors; ticks in a second: {}\n  {}, {}, {}",
        text_of("/proc/loadavg").trim(),
        thread::available_parallelism().map_or(0, usize::from),
        spent.join(", "),
        line_of(&memory, "MemAvailable:"),
        line_of(&memory, "SwapTotal:"),
        line_of(&memory, "SwapFree:"),
    );
    for what in ["cpu", "memory", "io"] {
        if let Ok(text) = fs::read_to_string(format!("/proc/pressure/{what}")) {
            let _ = writeln!(report, "  pressure on {what}: {}", line_of(&text, "some"));
        }
    }
    let group = text_of(format!("{process}/cgroup"));
    let group = group.trim().strip_prefix("0::/").unwrap_or_default();
    let limit = Path::new("/sys/fs/cgroup").join(group);
    if let Ok(text) = fs::read_to_string(limit.join("cpu.stat")) {
        let _ = writeln!(
            report,
            "  limit of processor time {}: {}, {}, {}",
            text_of(limit.join("cpu.max")).trim(),
            line_of(&text, "nr_periods"),
            line_of(&text, "nr_throttled"),
            line_of(&text, "throttled_usec")
        );
    }
    report
}

/// The ticks all processors have spent on each thing. `steal` is what
/// another machine on the same host got.
fn processor_time() -> Vec<(&'static str, u64)> {
    let names = [
        "user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal",
    ];
    let text = text_of("/proc/stat");
    let fields = text.lines().next().unwrap_or_default().split_whitespace();
    let ticks = fields.skip(1).map(|field| field.parse().unwrap_or(0));
    names.into_iter().zip(ticks).collect()
}

/// The queues of the socket with these ports, as the kernel lists them.
fn queues(local: u16, remote: u16) -> String {
    let port = |address: &str| {
        let (_, port) = address.rsplit_once(':')?;
        u16::from_str_radix(port, 16).ok()
    };
    let of = |line: &str| {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if port(fields.get(1)?)? != local || port(fields.get(2)?)? != remote {
            return None;
        }
        let (unsent, unread) = fields.get(4)?.split_once(':')?;
        let bytes = |hex| u64::from_str_radix(hex, 16).ok();
        Some(format!(
            "{} bytes sent and not acknowledged, {} bytes received that the process has not \
             read, state {}",
            bytes(unsent)?,
            bytes(unread)?,
            fields.get(3)?
        ))
    };
    text_of("/proc/net/tcp")
        .lines()
        .find_map(of)
        .unwrap_or_else(|| "not found".to_owned())
}

/// What the kernel says of every io_uring of the process: how far its two
/// queues are used, and the requests that wait for something to happen.
fn rings(pid: u32) -> Vec<(String, String)> {
    let Ok(fds) = fs::read_dir(format!("/proc/{pid}/fd")) else {
        return Vec::new();
    };
    fds.flatten()
        .filter(|fd| {
            fs::read_link(fd.path()).is_ok_and(|to| to.to_string_lossy().contains("[io_uring]"))
        })
        .map(|fd| {
            let fd = fd.file_name().to_string_lossy().into_owned();
            let text = text_of(format!("/proc/{pid}/fdinfo/{fd}"));
            (fd, text)
        })
        .collect()
}

// How the machine was.

/// A sleep that took much longer than it was to.
struct Slow {
    ended: Instant,
    took: Duration,
    /// The same by the clock on the wall, which goes on in a machine that
    /// was suspended.
    by_the_wall: Duration,
}

/// A sleep of 10 ms is slow from here on.
const SLOW: Duration = Duration::from_millis(50);
/// The slow ones, and when the last sleep of all ended.
static SLEEPS: Mutex<(VecDeque<Slow>, Option<Instant>)> = Mutex::new((VecDeque::new(), None));

/// Starts a thread that sleeps for 10 ms again and again, and keeps which
/// of these sleeps took long. Once per process.
fn watch_the_machine() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        thread::spawn(|| {
            loop {
                let (began, wall) = (Instant::now(), SystemTime::now());
                thread::sleep(Duration::from_millis(10));
                let (ended, took) = (Instant::now(), began.elapsed());
                let by_the_wall = wall.elapsed().unwrap_or_default();
                let mut sleeps = SLEEPS.lock().unwrap_or_else(|held| held.into_inner());
                sleeps.1 = Some(ended);
                if took >= SLOW || by_the_wall >= SLOW {
                    if sleeps.0.len() == 100_000 {
                        sleeps.0.pop_front();
                    }
                    sleeps.0.push_back(Slow {
                        ended,
                        took,
                        by_the_wall,
                    });
                }
            }
        });
    });
}

/// How long the sleeps of 10 ms took since `began`.
fn sleeps_since(began: Instant) -> String {
    let sleeps = SLEEPS.lock().unwrap_or_else(|held| held.into_inner());
    let slow: Vec<&Slow> = sleeps.0.iter().filter(|slow| slow.ended > began).collect();
    let most = |of: fn(&Slow) -> Duration| slow.iter().map(|slow| of(slow)).max();
    let longest = most(|slow| slow.took).unwrap_or(SLOW);
    format!(
        "{} sleeps of 10 ms took {SLOW:?} or more, {:?} together, the longest {}{longest:?} \
         ({:?} by the clock on the wall); the last one ended {:?} ago",
        slow.len(),
        slow.iter().map(|slow| slow.took).sum::<Duration>(),
        if slow.is_empty() { "below " } else { "" },
        most(|slow| slow.by_the_wall).unwrap_or(SLOW),
        sleeps.1.map(|last| last.elapsed()).unwrap_or_default(),
    )
}

// What the server says.

/// What the server at `addr` says of itself: every thread of its
/// connections, `client` among them, and one of them all that `INFO` says.
pub fn asked(pid: u32, addr: SocketAddr, client: Option<SocketAddr>) -> String {
    let threads = rings(pid).len().max(1);
    let deadline = Instant::now() + ANSWER;
    let left = || {
        deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(1))
    };
    // The kernel spreads connections over the threads by chance.
    let questions: Vec<(TcpStream, SocketAddr)> = (0..(8 * threads).min(256))
        .filter_map(|_| {
            let mut stream = TcpStream::connect_timeout(&addr, left()).ok()?;
            stream.set_write_timeout(Some(ANSWER)).ok()?;
            let own = stream.local_addr().ok()?;
            let all = [
                request(&[b"DEBUG", b"CORE"]),
                request(&[b"DEBUG", b"CONNECTIONS"]),
                request(&[b"INFO"]),
            ];
            stream.write_all(&all.concat()).ok()?;
            Some((stream, own))
        })
        .collect();
    let own: Vec<String> = questions.iter().map(|(_, own)| own.to_string()).collect();
    let mut report = String::new();
    let mut by_thread = BTreeMap::new();
    let mut silent = [0; 3];
    let mut info = None;
    for (mut stream, _) in questions {
        let mut bytes = Vec::new();
        let mut answers = Vec::new();
        let mut piece = [0; 64 * 1024];
        while answers.len() < 3 {
            let _ = stream.set_read_timeout(Some(left()));
            match stream.read(&mut piece) {
                Ok(read @ 1..) => bytes.extend_from_slice(&piece[..read]),
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                _ => break,
            }
            answers = split(&bytes);
        }
        if let Some(missing) = silent.get_mut(answers.len()) {
            *missing += 1;
        }
        let mut answers = answers.into_iter();
        if let (Some(thread), connections) = (answers.next(), answers.next()) {
            let said = by_thread.entry(thread).or_insert(None);
            if said.is_none() {
                *said = connections;
            }
        }
        info = info.or(answers.next());
    }
    let _ = writeln!(
        report,
        "  {} connections to {threads} threads; no answer at all within {ANSWER:?} on {}, none to \
         DEBUG CONNECTIONS on {}, none to INFO on {}",
        own.len(),
        silent[0],
        silent[1],
        silent[2],
    );
    for (thread, connections) in by_thread {
        let _ = writeln!(report, "  thread {thread}:");
        let text = connections.unwrap_or_else(|| "(no answer)".to_owned());
        let lines = text.lines().filter(|line| {
            let peer = line
                .strip_prefix("peer=")
                .and_then(|peer| peer.split(' ').next());
            peer.is_none_or(|peer| !own.iter().any(|own| own == peer))
        });
        for line in lines.take(LINES) {
            let this = client.is_some_and(|client| line.starts_with(&format!("peer={client} ")));
            let mark = if this { "  <- this one" } else { "" };
            let _ = writeln!(report, "    {line}{mark}");
        }
    }
    for line in info.iter().flat_map(|info| info.lines()) {
        if !line.is_empty() {
            let _ = writeln!(report, "  {line}");
        }
    }
    report
}

/// The whole replies at the front of `bytes`: integers and bulk strings (an
/// error ends the list, as itself).
fn split(mut bytes: &[u8]) -> Vec<String> {
    let mut replies = Vec::new();
    while let Some(end) = bytes.windows(2).position(|end| end == b"\r\n") {
        let head = String::from_utf8_lossy(&bytes[..end]).into_owned();
        let rest = &bytes[end + 2..];
        let len = head.strip_prefix('$').and_then(|len| len.parse().ok());
        let Some(len) = len else {
            replies.push(head.trim_start_matches(':').to_owned());
            bytes = rest;
            continue;
        };
        let (Some(text), Some(after)) = (rest.get(..len), rest.get(len + 2..)) else {
            break;
        };
        replies.push(String::from_utf8_lossy(text).into_owned());
        bytes = after;
    }
    replies
}
