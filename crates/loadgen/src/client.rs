//! The connections, the threads that send on them, and the result.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, VecDeque};
use std::fmt::Write as _;
use std::io::{self, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::plan::{self, GROUPS, Group, Random, Reply, Shards, Slot};

pub const USAGE: &str = "\
usage: hotkey-load --addr HOST:PORT --rate N [options]
  --rate N          requests per second, all connections together
  --share N         percent of the requests that go to the hot key (0)
  --hot-key KEY     the hot key (hot:100000000000)
  --write-hot       write the hot key (SET) instead of reading it (GET)
  --seconds N       length of the measurement (15)
  --warmup N        seconds of the same load before it, not counted (2)
  --connections N   connections (150)
  --threads N       threads of this client (4)
  --keys N          number of the other keys (1000000)
  --key-prefix S    prefix of the other keys (key:)
  --key-min N       number of the first of them (100000000000)
  --value-bytes N   bytes of a value written (32)
  --ttl N           time limit of a value written, in seconds (3600)
  --server-comm S   name of the server's process, to read its CPU time
  --seed N          seed of times, keys and order of connections (1)";

pub struct Options {
    addr: String,
    rate: f64,
    share: f64,
    hot_key: String,
    write_hot: bool,
    seconds: f64,
    warmup: f64,
    connections: usize,
    threads: usize,
    keys: usize,
    key_prefix: String,
    key_min: u64,
    value_bytes: usize,
    ttl: u64,
    server_comm: Option<String>,
    seed: u64,
}

impl Options {
    pub fn parse(mut args: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut o = Options {
            addr: String::new(),
            rate: 0.0,
            share: 0.0,
            hot_key: "hot:100000000000".into(),
            write_hot: false,
            seconds: 15.0,
            warmup: 2.0,
            connections: 150,
            threads: 4,
            keys: 1_000_000,
            key_prefix: "key:".into(),
            key_min: 100_000_000_000,
            value_bytes: 32,
            ttl: 3600,
            server_comm: None,
            seed: 1,
        };
        while let Some(name) = args.next() {
            if name == "--write-hot" {
                o.write_hot = true;
                continue;
            }
            let value = args.next().ok_or(format!("{name} needs a value"))?;
            fn num<T: std::str::FromStr>(name: &str, value: &str) -> Result<T, String> {
                value
                    .parse()
                    .map_err(|_| format!("{name}: '{value}' is not a number"))
            }
            match name.as_str() {
                "--addr" => o.addr = value,
                "--rate" => o.rate = num(&name, &value)?,
                "--share" => o.share = num::<f64>(&name, &value)? / 100.0,
                "--hot-key" => o.hot_key = value,
                "--seconds" => o.seconds = num(&name, &value)?,
                "--warmup" => o.warmup = num(&name, &value)?,
                "--connections" => o.connections = num(&name, &value)?,
                "--threads" => o.threads = num(&name, &value)?,
                "--keys" => o.keys = num(&name, &value)?,
                "--key-prefix" => o.key_prefix = value,
                "--key-min" => o.key_min = num(&name, &value)?,
                "--value-bytes" => o.value_bytes = num(&name, &value)?,
                "--ttl" => o.ttl = num(&name, &value)?,
                "--server-comm" => o.server_comm = Some(value),
                "--seed" => o.seed = num(&name, &value)?,
                _ => return Err(format!("unknown option {name}")),
            }
        }
        if o.addr.is_empty() || o.rate <= 0.0 || o.keys == 0 || o.threads == 0 {
            return Err("--addr and --rate are needed, and --keys and --threads above 0".into());
        }
        if !(0.0..=1.0).contains(&o.share) || o.connections < o.threads {
            return Err("--share is 0 to 100, and no fewer --connections than --threads".into());
        }
        Ok(o)
    }

    fn key(&self, index: usize) -> String {
        format!("{}{}", self.key_prefix, self.key_min + index as u64)
    }
}

fn other(message: String) -> io::Error {
    io::Error::other(message)
}

fn connect(addr: &str) -> io::Result<TcpStream> {
    let stream = TcpStream::connect(addr)?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(Duration::from_secs(20)))?;
    Ok(stream)
}

/// Sends `request` and waits for `replies` replies, in order.
fn ask(stream: &mut TcpStream, request: &[u8], replies: usize) -> io::Result<Vec<Reply>> {
    stream.write_all(request)?;
    let (mut buf, mut out) = (Vec::new(), Vec::with_capacity(replies));
    let mut chunk = [0u8; 16384];
    let mut used = 0;
    while out.len() < replies {
        match plan::reply(&buf[used..]) {
            Some((reply, len)) => {
                out.push(reply);
                used += len;
            }
            None => {
                let n = stream.read(&mut chunk)?;
                if n == 0 {
                    return Err(other("the server closed the connection".into()));
                }
                buf.extend_from_slice(&chunk[..n]);
            }
        }
    }
    Ok(out)
}

/// The shard of every key, as the server itself names it (`DEBUG SHARD`), the
/// hot key's first. `None` if the server does not know the command.
fn shards_of_keys(o: &Options) -> io::Result<Option<(usize, Vec<u16>)>> {
    let mut stream = connect(&o.addr)?;
    let question = |key: &str| plan::command(&[b"DEBUG", b"SHARD", key.as_bytes()]);
    let Reply::Integer(hot) = ask(&mut stream, &question(&o.hot_key), 1)?[0] else {
        return Ok(None);
    };
    let mut shards = Vec::with_capacity(o.keys);
    while shards.len() < o.keys {
        let n = (o.keys - shards.len()).min(500);
        let batch: Vec<u8> = (shards.len()..shards.len() + n)
            .flat_map(|i| question(&o.key(i)))
            .collect();
        for reply in ask(&mut stream, &batch, n)? {
            match reply {
                Reply::Integer(shard) => shards.push(shard as u16),
                reply => return Err(other(format!("DEBUG SHARD answered {reply:?}"))),
            }
        }
    }
    Ok(Some((hot as usize, shards)))
}

/// Opens the connections of the plan. Which thread serves a connection is
/// what the server answers to `DEBUG CORE` on it. The kernel chooses the
/// thread, so connections are opened until every thread has as many as the
/// plan wants; those too many are closed again before the load starts.
/// Returns the connections in the order of `slots`, and how many were opened.
fn open(o: &Options, slots: &[Slot]) -> io::Result<(Vec<TcpStream>, usize)> {
    let mut waiting: BTreeMap<Option<usize>, Vec<usize>> = BTreeMap::new();
    for (i, slot) in slots.iter().enumerate() {
        waiting.entry(slot.thread).or_default().push(i);
    }
    let mut streams: Vec<Option<TcpStream>> = slots.iter().map(|_| None).collect();
    let (mut opened, mut missing) = (0, slots.len());
    while missing > 0 {
        if opened > 50 * slots.len() + 1000 {
            return Err(other(format!(
                "{opened} connections opened, and {missing} places are still without one on their thread"
            )));
        }
        let mut stream = connect(&o.addr)?;
        opened += 1;
        let thread = if slots[0].thread.is_none() {
            None
        } else {
            match ask(&mut stream, &plan::command(&[b"DEBUG", b"CORE"]), 1)?[0] {
                Reply::Integer(thread) => Some(thread as usize),
                reply => return Err(other(format!("DEBUG CORE answered {reply:?}"))),
            }
        };
        if let Some(slot) = waiting.get_mut(&thread).and_then(Vec::pop) {
            stream.set_nonblocking(true)?;
            streams[slot] = Some(stream);
            missing -= 1;
        }
    }
    Ok((streams.into_iter().flatten().collect(), opened))
}

/// Times of the run, in nanoseconds since `start`.
#[derive(Clone, Copy)]
struct Clock {
    start: Instant,
    /// Requests due from here on are counted.
    from: u64,
    /// No request is due from here on.
    end: u64,
}

impl Clock {
    fn now(&self) -> u64 {
        self.start.elapsed().as_nanos() as u64
    }
}

struct Connection {
    stream: TcpStream,
    slot: Slot,
    random: Random,
    /// When each request that has no reply yet was due.
    waiting: VecDeque<u64>,
    unsent: Vec<u8>,
    received: Vec<u8>,
}

/// What one thread of the client counted.
#[derive(Default)]
struct Counts {
    latency: [Vec<u64>; GROUPS.len()],
    /// From the moment a request was due to the moment it was sent.
    late: Vec<u64>,
    errors: u64,
    missing: u64,
    unanswered: u64,
}

/// The keys each group draws from, as numbers of the key set.
struct Keys {
    same_shard: Vec<u32>,
    other_shards: Vec<u32>,
}

fn request(o: &Options, keys: &Keys, hot: &[u8], c: &mut Connection) -> Vec<u8> {
    let index = match c.slot.group {
        Group::Hot => return hot.to_vec(),
        Group::Other => c.random.below(o.keys),
        Group::SameShard => keys.same_shard[c.random.below(keys.same_shard.len())] as usize,
        Group::OtherThread | Group::HotThread => {
            keys.other_shards[c.random.below(keys.other_shards.len())] as usize
        }
    };
    plan::command(&[b"GET", o.key(index).as_bytes()])
}

fn send(c: &mut Connection) -> io::Result<()> {
    while !c.unsent.is_empty() {
        match c.stream.write(&c.unsent) {
            Ok(n) => drop(c.unsent.drain(..n)),
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Reads what has arrived on `c` and counts the replies that are complete.
fn receive(c: &mut Connection, clock: Clock, counts: &mut Counts) -> io::Result<()> {
    let mut chunk = [0u8; 16384];
    match c.stream.read(&mut chunk) {
        Ok(0) => return Err(other("the server closed a connection".into())),
        Ok(n) => c.received.extend_from_slice(&chunk[..n]),
        Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) => {
            return Ok(());
        }
        Err(e) => return Err(e),
    }
    let now = clock.now();
    let mut used = 0;
    while let Some((reply, len)) = plan::reply(&c.received[used..]) {
        used += len;
        let due = c
            .waiting
            .pop_front()
            .ok_or_else(|| other("a reply that nothing was sent for".into()))?;
        if due >= clock.from {
            counts.latency[c.slot.group as usize].push(now - due);
            counts.errors += u64::from(matches!(reply, Reply::Error | Reply::Integer(_)));
            counts.missing += u64::from(reply == Reply::Missing);
        }
    }
    c.received.drain(..used);
    Ok(())
}

/// The connections of one thread, watched by the kernel (epoll).
struct Watch {
    epoll: OwnedFd,
    ready: [libc::epoll_event; 64],
}

impl Watch {
    fn new(connections: &[Connection]) -> io::Result<Self> {
        // SAFETY: the call takes a flag and returns a new descriptor or -1.
        let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let watch = Watch {
            // SAFETY: `fd` is open and nothing else owns it.
            epoll: unsafe { OwnedFd::from_raw_fd(fd) },
            ready: [libc::epoll_event { events: 0, u64: 0 }; 64],
        };
        for (i, c) in connections.iter().enumerate() {
            watch.set(libc::EPOLL_CTL_ADD, i, c, false)?;
        }
        Ok(watch)
    }

    /// Watches connection `i` for replies and, with `write`, for room to send.
    fn set(&self, what: libc::c_int, i: usize, c: &Connection, write: bool) -> io::Result<()> {
        let events = libc::EPOLLIN | if write { libc::EPOLLOUT } else { 0 };
        let mut event = libc::epoll_event {
            events: events as u32,
            u64: i as u64,
        };
        let (epoll, fd) = (self.epoll.as_raw_fd(), c.stream.as_raw_fd());
        // SAFETY: both descriptors are open, and the event outlives the call.
        match unsafe { libc::epoll_ctl(epoll, what, fd, &mut event) } {
            0 => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    }

    /// Waits for at most `timeout_ns`. Returns the connections that are ready
    /// as (number, can be read, can be written).
    fn wait(
        &mut self,
        timeout_ns: u64,
    ) -> io::Result<impl Iterator<Item = (usize, bool, bool)> + use<>> {
        let timeout = libc::timespec {
            tv_sec: (timeout_ns / 1_000_000_000) as libc::time_t,
            tv_nsec: (timeout_ns % 1_000_000_000) as _,
        };
        // SAFETY: `ready` has room for the number of events that is given, the
        // timeout outlives the call, and no signal mask is given.
        let n = unsafe {
            libc::epoll_pwait2(
                self.epoll.as_raw_fd(),
                self.ready.as_mut_ptr(),
                self.ready.len() as libc::c_int,
                &timeout,
                std::ptr::null(),
            )
        };
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.kind() != ErrorKind::Interrupted {
                return Err(e);
            }
        }
        let out = libc::EPOLLOUT as u32;
        Ok(self
            .ready
            .into_iter()
            .take(n.max(0) as usize)
            .map(move |e| (e.u64 as usize, e.events & !out != 0, e.events & out != 0)))
    }
}

/// Replies to requests that are due before the end are waited for this long.
const DRAIN_NS: u64 = 10_000_000_000;

fn load(
    o: &Options,
    keys: &Keys,
    mut connections: Vec<Connection>,
    clock: Clock,
) -> io::Result<Counts> {
    // The kernel may delay the end of a wait by this much to save wake-ups;
    // the default is 50 microseconds.
    // SAFETY: this option takes one number and changes this thread only.
    unsafe { libc::prctl(libc::PR_SET_TIMERSLACK, 1 as libc::c_ulong) };
    let hot = if o.write_hot {
        let (value, ttl) = ("x".repeat(o.value_bytes), o.ttl.to_string());
        plan::command(&[
            b"SET",
            o.hot_key.as_bytes(),
            value.as_bytes(),
            b"EX",
            ttl.as_bytes(),
        ])
    } else {
        plan::command(&[b"GET", o.hot_key.as_bytes()])
    };
    let mut counts = Counts::default();
    for c in &connections {
        let expected = (c.slot.rate * o.seconds * 1.1) as usize + 100;
        counts.latency[c.slot.group as usize].reserve(expected);
        counts.late.reserve(expected);
    }
    let mut watch = Watch::new(&connections)?;
    let mut due = BinaryHeap::new();
    for (i, c) in connections.iter_mut().enumerate() {
        due.push(Reverse((c.random.gap_ns(c.slot.rate), i)));
    }
    loop {
        // What is due goes out, but a thread that is behind also reads now
        // and then: its replies would otherwise look later than they are.
        for _ in 0..32 {
            let Some(&Reverse((at, i))) = due.peek() else {
                break;
            };
            let now = clock.now();
            if at >= clock.end {
                due.clear();
                break;
            }
            if at > now {
                break;
            }
            due.pop();
            let c = &mut connections[i];
            let bytes = request(o, keys, &hot, c);
            c.unsent.extend_from_slice(&bytes);
            c.waiting.push_back(at);
            send(c)?;
            if !c.unsent.is_empty() {
                watch.set(libc::EPOLL_CTL_MOD, i, c, true)?;
            }
            if at >= clock.from {
                counts.late.push(clock.now() - at);
            }
            due.push(Reverse((at + c.random.gap_ns(c.slot.rate), i)));
        }
        let now = clock.now();
        let until = match due.peek() {
            Some(&Reverse((at, _))) => at,
            None if connections.iter().all(|c| c.waiting.is_empty()) => break,
            None if now > clock.end + DRAIN_NS => break,
            None => now + 100_000_000,
        };
        for (i, read, write) in watch.wait(until.saturating_sub(now))? {
            let c = &mut connections[i];
            if write {
                send(c)?;
                if c.unsent.is_empty() {
                    watch.set(libc::EPOLL_CTL_MOD, i, c, false)?;
                }
            }
            if read {
                receive(c, clock, &mut counts)?;
            }
        }
    }
    // A request without a reply has waited at least until now.
    let now = clock.now();
    for c in &connections {
        for &at in c.waiting.iter().filter(|&&at| at >= clock.from) {
            counts.latency[c.slot.group as usize].push(now - at);
            counts.unanswered += 1;
        }
    }
    Ok(counts)
}

/// CPU time in clock ticks of the threads of the processes named `comm`, by
/// thread; `/proc` shows them if this process is in their PID namespace.
fn server_ticks(comm: &str) -> BTreeMap<u32, u64> {
    let mut out = BTreeMap::new();
    let entries = |path: String| std::fs::read_dir(path).into_iter().flatten().flatten();
    for process in entries("/proc".into()) {
        let dir = process.path();
        let name = std::fs::read_to_string(dir.join("comm")).unwrap_or_default();
        if name.trim_end() != comm {
            continue;
        }
        for task in entries(format!("{}/task", dir.display())) {
            if let (Ok(tid), Some(ticks)) = (
                task.file_name().to_string_lossy().parse(),
                ticks(&task.path().join("stat")),
            ) {
                out.insert(tid, ticks);
            }
        }
    }
    out
}

/// User and system time of a `stat` file of `/proc`.
fn ticks(stat: &std::path::Path) -> Option<u64> {
    let text = std::fs::read_to_string(stat).ok()?;
    let fields: Vec<&str> = text.rsplit_once(')')?.1.split_whitespace().collect();
    Some(fields.get(11)?.parse::<u64>().ok()? + fields.get(12)?.parse::<u64>().ok()?)
}

/// `/proc` counts CPU time in hundredths of a second.
const TICKS_PER_SECOND: f64 = 100.0;

pub fn run(o: &Options) -> io::Result<String> {
    let known = shards_of_keys(o)?;
    let mut keys = Keys {
        same_shard: Vec::new(),
        other_shards: Vec::new(),
    };
    let shards = known.map(|(hot, of_keys)| {
        for (i, &shard) in of_keys.iter().enumerate() {
            if usize::from(shard) == hot {
                keys.same_shard.push(i as u32);
            } else {
                keys.other_shards.push(i as u32);
            }
        }
        Shards {
            count: of_keys
                .iter()
                .copied()
                .max()
                .map_or(1, usize::from)
                .max(hot)
                + 1,
            hot,
            same_shard_keys: keys.same_shard.len() as f64 / o.keys as f64,
        }
    });
    let slots = plan::slots(o.connections, o.rate, o.share, shards);
    let (streams, opened) = open(o, &slots)?;

    // Which connection belongs to which thread of this client is random, so
    // that no thread here serves one group or one server thread only.
    let mut random = Random(o.seed);
    let mut connections: Vec<Connection> = streams
        .into_iter()
        .zip(&slots)
        .map(|(stream, &slot)| Connection {
            stream,
            slot,
            random: Random(random.next()),
            waiting: VecDeque::new(),
            unsent: Vec::new(),
            received: Vec::new(),
        })
        .collect();
    random.shuffle(&mut connections);
    let mut parts: Vec<Vec<Connection>> = (0..o.threads).map(|_| Vec::new()).collect();
    for (i, connection) in connections.into_iter().enumerate() {
        parts[i % o.threads].push(connection);
    }

    let clock = Clock {
        start: Instant::now(),
        from: (o.warmup * 1e9) as u64,
        end: ((o.warmup + o.seconds) * 1e9) as u64,
    };
    let busy = Arc::new(AtomicU64::new(0));
    let mut server = (BTreeMap::new(), BTreeMap::new());
    let counts = thread::scope(|scope| -> io::Result<Counts> {
        let threads: Vec<_> = parts
            .into_iter()
            .map(|part| {
                let (keys, busy) = (&keys, Arc::clone(&busy));
                scope.spawn(move || {
                    let counts = load(o, keys, part, clock);
                    let own = ticks("/proc/thread-self/stat".as_ref()).unwrap_or(0);
                    busy.fetch_add(own, Ordering::Relaxed);
                    counts
                })
            })
            .collect();
        if let Some(comm) = &o.server_comm {
            let pause = |until| {
                thread::sleep(Duration::from_nanos(until).saturating_sub(clock.start.elapsed()))
            };
            pause(clock.from);
            server.0 = server_ticks(comm);
            pause(clock.end);
            server.1 = server_ticks(comm);
        }
        let mut all = Counts::default();
        for thread in threads {
            let counts = thread
                .join()
                .map_err(|_| other("a thread of the client panicked".into()))??;
            for (all, mut part) in all.latency.iter_mut().zip(counts.latency) {
                all.append(&mut part);
            }
            all.late.extend(counts.late);
            all.errors += counts.errors;
            all.missing += counts.missing;
            all.unanswered += counts.unanswered;
        }
        Ok(all)
    })?;
    let client_cores =
        busy.load(Ordering::Relaxed) as f64 / TICKS_PER_SECOND / (o.warmup + o.seconds);
    Ok(report(
        o,
        &slots,
        shards,
        opened,
        counts,
        client_cores,
        &server,
    ))
}

fn report(
    o: &Options,
    slots: &[Slot],
    shards: Option<Shards>,
    opened: usize,
    mut counts: Counts,
    client_cores: f64,
    server: &(BTreeMap<u32, u64>, BTreeMap<u32, u64>),
) -> String {
    let mut out = String::from("{");
    let mut add = |text: std::fmt::Arguments| out.write_fmt(text).expect("writing to a string");
    add(format_args!(
        "\"rate_target\":{},\"share_pct\":{},\"hot_command\":\"{}\",\"seconds\":{},\"warmup\":{},\
         \"connections\":{},\"connections_opened\":{opened},\"client_threads\":{},\"keys\":{},\
         \"value_bytes\":{},\"seed\":{}",
        o.rate,
        (o.share * 1000.0).round() / 10.0,
        if o.write_hot { "SET" } else { "GET" },
        o.seconds,
        o.warmup,
        o.connections,
        o.threads,
        o.keys,
        o.value_bytes,
        o.seed
    ));
    match shards {
        Some(s) => add(format_args!(
            ",\"shards\":{},\"hot_shard\":{},\"same_shard_keys\":{:.4}",
            s.count, s.hot, s.same_shard_keys
        )),
        None => add(format_args!(",\"shards\":null")),
    }
    let answered: usize = counts.latency.iter().map(Vec::len).sum::<usize>();
    add(format_args!(
        ",\"requests\":{answered},\"rate_reached\":{:.1},\"errors\":{},\"missing\":{},\"unanswered\":{}",
        (answered as u64 - counts.unanswered) as f64 / o.seconds,
        counts.errors,
        counts.missing,
        counts.unanswered
    ));
    add(format_args!(
        ",\"client_cores\":{client_cores:.2},\"sent_late\":{{{}}}",
        plan::percentiles_json(&mut counts.late)
    ));
    let used: Vec<f64> = server
        .1
        .iter()
        .map(|(tid, end)| {
            let start = server.0.get(tid).copied().unwrap_or(*end);
            (end - start) as f64 / TICKS_PER_SECOND / o.seconds
        })
        .collect();
    if !used.is_empty() {
        add(format_args!(
            ",\"server_cores\":{:.2},\"busiest_server_thread\":{:.2}",
            used.iter().sum::<f64>(),
            used.iter().copied().fold(0.0, f64::max)
        ));
    }
    add(format_args!(",\"groups\":{{"));
    // The groups, and all keys but the hot one together, which is what a
    // server with two groups can be compared with.
    let mut others = Vec::new();
    let mut first = true;
    let mut group = |name: &str, connections: usize, samples: &mut Vec<u64>| {
        if connections > 0 {
            add(format_args!(
                "{}\"{name}\":{{\"connections\":{connections},\"requests\":{},{}}}",
                if first { "" } else { "," },
                samples.len(),
                plan::percentiles_json(samples)
            ));
            first = false;
        }
    };
    for (samples, kind) in counts.latency.iter_mut().zip(GROUPS) {
        let n = slots.iter().filter(|s| s.group == kind).count();
        if kind != Group::Hot {
            others.extend_from_slice(samples);
        }
        if kind != Group::Other {
            group(kind.name(), n, samples);
        }
    }
    let n = slots.iter().filter(|s| s.group != Group::Hot).count();
    group("other", n, &mut others);
    out.push_str("}}");
    out
}
