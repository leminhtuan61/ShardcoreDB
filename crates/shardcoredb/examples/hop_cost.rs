//! Measures what it costs a request to be executed on another thread than
//! the one that owns its connection.
//!
//! Every connection asks the server which thread it landed on (`DEBUG
//! CORE`) and which shard a set of candidate keys belongs to (`DEBUG
//! SHARD`). It then reads, over and over, only keys of its own thread's
//! shard (`--mode local`: no request leaves the thread) or only keys of
//! other shards (`--mode remote`: every request crosses to another thread
//! and its reply crosses back). Everything else is the same in both modes,
//! so the difference between the two runs is the cost of the hop.
//!
//! ```sh
//! shardcoredb --threads 2 &
//! cargo run --release -p shardcoredb --example hop_cost -- --mode local
//! cargo run --release -p shardcoredb --example hop_cost -- --mode remote
//! ```
//!
//! Each connection is a closed loop: it sends `--pipeline` `GET`s in one
//! write, waits for all their replies and starts over. The reported latency
//! is that of one such round trip. See `docker/dev/README.md` for a complete
//! recipe, including core pinning.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::ExitCode;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

const USAGE: &str = "\
Usage: hop_cost --mode <local|remote|any> [OPTIONS]

Options:
      --addr <HOST:PORT>    Server address [default: 127.0.0.1:6379]
      --mode <MODE>         local: keys owned by the connection's thread;
                            remote: keys owned by other threads; any: both
      --connections <N>     Concurrent connections, one client thread each [default: 8]
      --server-threads <N>  Spread the connections evenly over this many server
                            threads, by reconnecting until each has its share
                            (the kernel assigns connections at random)
      --pipeline <N>        Requests per round trip [default: 1]
      --seconds <N>         Measured time [default: 10]
      --warmup <N>          Time before measuring starts [default: 2]
      --keys <N>            Keys per connection [default: 64]
      --value-size <BYTES>  Size of the values read [default: 64]
      --think-us <MICROS>   Pause of every connection between two round trips,
                            for a load below what the server can take [default: 0]
      --server-pid <PID>    Also report the CPU time and the context switches of
                            every thread of this process during the measured
                            time, and the CPU time of the load generator (Linux)
";

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Local,
    Remote,
    Any,
}

#[derive(Clone)]
struct Options {
    addr: String,
    mode: Mode,
    connections: usize,
    server_threads: Option<usize>,
    pipeline: usize,
    seconds: u64,
    warmup: u64,
    keys: usize,
    value_size: usize,
    think: Duration,
    server_pid: Option<u32>,
}

fn parse_args() -> Result<Options, String> {
    let mut options = Options {
        addr: "127.0.0.1:6379".to_owned(),
        mode: Mode::Any,
        connections: 8,
        server_threads: None,
        pipeline: 1,
        seconds: 10,
        warmup: 2,
        keys: 64,
        value_size: 64,
        think: Duration::ZERO,
        server_pid: None,
    };
    let mut mode = None;
    let mut args = std::env::args().skip(1);
    while let Some(option) = args.next() {
        let mut value = || args.next().ok_or_else(|| format!("{option} needs a value"));
        let number = |text: String| {
            text.parse::<usize>()
                .ok()
                .filter(|&n| n > 0)
                .ok_or_else(|| format!("invalid value '{text}' for {option}"))
        };
        match option.as_str() {
            "--addr" => options.addr = value()?,
            "--mode" => {
                mode = Some(match value()?.as_str() {
                    "local" => Mode::Local,
                    "remote" => Mode::Remote,
                    "any" => Mode::Any,
                    other => return Err(format!("unknown mode '{other}'")),
                });
            }
            "--connections" => options.connections = number(value()?)?,
            "--server-threads" => options.server_threads = Some(number(value()?)?),
            "--pipeline" => options.pipeline = number(value()?)?,
            "--seconds" => options.seconds = number(value()?)? as u64,
            "--warmup" => options.warmup = number(value()?)? as u64,
            "--keys" => options.keys = number(value()?)?,
            "--value-size" => options.value_size = number(value()?)?,
            "--think-us" => {
                let text = value()?;
                let micros = text
                    .parse::<u64>()
                    .map_err(|_| format!("invalid value '{text}' for {option}"))?;
                options.think = Duration::from_micros(micros);
            }
            "--server-pid" => options.server_pid = Some(number(value()?)? as u32),
            other => return Err(format!("unknown option '{other}'")),
        }
    }
    options.mode = mode.ok_or("--mode is required")?;
    Ok(options)
}

fn command(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Sends one command and reads a one-line reply (`+OK`, `:12`, `-ERR ...`).
fn line_reply(stream: &mut BufReader<TcpStream>, args: &[&[u8]]) -> Result<String, String> {
    stream
        .get_mut()
        .write_all(&command(args))
        .map_err(|error| error.to_string())?;
    let mut line = String::new();
    stream
        .read_line(&mut line)
        .map_err(|error| error.to_string())?;
    Ok(line.trim_end().to_owned())
}

fn integer_reply(stream: &mut BufReader<TcpStream>, args: &[&[u8]]) -> Result<usize, String> {
    let line = line_reply(stream, args)?;
    line.strip_prefix(':')
        .and_then(|number| number.parse().ok())
        .ok_or_else(|| format!("unexpected reply to a DEBUG command: {line}"))
}

struct Prepared {
    stream: TcpStream,
    /// The server thread that owns the connection.
    core: usize,
    /// One `GET` request per key.
    requests: Vec<Vec<u8>>,
}

/// Connects and asks which server thread owns the connection.
fn connect(options: &Options) -> Result<(BufReader<TcpStream>, usize), String> {
    let stream = TcpStream::connect(&options.addr).map_err(|error| error.to_string())?;
    stream
        .set_nodelay(true)
        .map_err(|error| error.to_string())?;
    let mut stream = BufReader::new(stream);
    let core = integer_reply(&mut stream, &[b"DEBUG", b"CORE"])?;
    Ok((stream, core))
}

/// Opens the connections, spread evenly over the server's threads if asked.
fn connect_all(options: &Options) -> Result<Vec<(BufReader<TcpStream>, usize)>, String> {
    let mut connections = Vec::new();
    let Some(threads) = options.server_threads else {
        for _ in 0..options.connections {
            connections.push(connect(options)?);
        }
        return Ok(connections);
    };
    // Thread `t` gets one connection more than the others if the division
    // leaves a remainder.
    let mut wanted: Vec<usize> = (0..threads)
        .map(|t| options.connections / threads + usize::from(t < options.connections % threads))
        .collect();
    for _ in 0..10_000 {
        if connections.len() == options.connections {
            return Ok(connections);
        }
        let (stream, core) = connect(options)?;
        match wanted.get_mut(core) {
            Some(left) if *left > 0 => {
                *left -= 1;
                connections.push((stream, core));
            }
            Some(_) => {}
            None => return Err(format!("the server has more than {threads} threads")),
        }
    }
    Err(format!(
        "could not get a connection on every one of {threads} server threads"
    ))
}

/// Picks the keys a connection will read and stores them.
fn prepare(
    id: usize,
    mut stream: BufReader<TcpStream>,
    core: usize,
    options: &Options,
) -> Result<Prepared, String> {
    let value = vec![b'v'; options.value_size];
    let mut requests = Vec::new();
    for candidate in 0.. {
        if requests.len() == options.keys {
            break;
        }
        if candidate > 100_000 {
            return Err(format!(
                "no keys for this mode on connection {id} (thread {core}); \
                 'remote' needs a server with at least two threads"
            ));
        }
        let key = format!("hop:{id}:{candidate}").into_bytes();
        let shard = integer_reply(&mut stream, &[b"DEBUG", b"SHARD", &key])?;
        let wanted = match options.mode {
            Mode::Local => shard == core,
            Mode::Remote => shard != core,
            Mode::Any => true,
        };
        if wanted {
            let reply = line_reply(&mut stream, &[b"SET", &key, &value])?;
            if reply != "+OK" {
                return Err(format!("SET failed: {reply}"));
            }
            requests.push(command(&[b"GET", &key]));
        }
    }
    Ok(Prepared {
        stream: stream.into_inner(),
        core,
        requests,
    })
}

/// Runs the closed loop until `end`; returns the duration, in nanoseconds,
/// of every round trip that started at or after `measure_from`.
fn run(
    mut prepared: Prepared,
    options: &Options,
    measure_from: Instant,
    end: Instant,
) -> Result<Vec<u64>, String> {
    let reply_len = format!("${}\r\n", options.value_size).len() + options.value_size + 2;
    let mut replies = vec![0; reply_len * options.pipeline];
    let mut batch = Vec::new();
    let mut next = 0;
    let mut latencies = Vec::new();
    loop {
        batch.clear();
        for _ in 0..options.pipeline {
            batch.extend_from_slice(&prepared.requests[next]);
            next = (next + 1) % prepared.requests.len();
        }
        let started = Instant::now();
        if started >= end {
            return Ok(latencies);
        }
        prepared
            .stream
            .write_all(&batch)
            .and_then(|()| prepared.stream.read_exact(&mut replies))
            .map_err(|error| error.to_string())?;
        let elapsed = started.elapsed();
        if replies[0] != b'$' || replies[reply_len - 3] != b'v' {
            return Err("unexpected reply to GET".to_owned());
        }
        if started >= measure_from {
            latencies.push(elapsed.as_nanos() as u64);
        }
        if !options.think.is_zero() {
            thread::sleep(options.think);
        }
    }
}

/// What the kernel has charged one thread so far.
#[derive(Clone, Default)]
struct ThreadUsage {
    name: String,
    /// CPU time in user and in kernel mode, in clock ticks.
    user: u64,
    system: u64,
    /// Context switches: the thread blocked, or it was preempted.
    voluntary: u64,
    involuntary: u64,
}

/// Clock ticks per second in `/proc/<pid>/stat`: 100 on every Linux
/// architecture, whatever the kernel's own tick rate.
const TICKS_PER_SECOND: f64 = 100.0;

/// The usage of every thread of process `pid`, by thread id, read from
/// `/proc`. Empty where there is no `/proc` or no such process.
fn thread_usage(pid: &str) -> Vec<(u64, ThreadUsage)> {
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return Vec::new();
    };
    let mut threads = Vec::new();
    for task in tasks.flatten() {
        let dir = task.path();
        let Some(tid) = task.file_name().to_str().and_then(|tid| tid.parse().ok()) else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(dir.join("stat")) else {
            continue;
        };
        // "<tid> (<name>) <state> ...": the name may contain blanks, so the
        // fields are counted from the last parenthesis.
        let (Some(open), Some(close)) = (stat.find('('), stat.rfind(')')) else {
            continue;
        };
        let fields: Vec<&str> = stat[close + 1..].split_ascii_whitespace().collect();
        let ticks = |index: usize| fields.get(index).and_then(|field| field.parse().ok());
        // utime and stime are fields 14 and 15 of the line, 11 and 12 after
        // the name.
        let (Some(user), Some(system)) = (ticks(11), ticks(12)) else {
            continue;
        };
        let status = std::fs::read_to_string(dir.join("status")).unwrap_or_default();
        let switches = |label: &str| {
            status
                .lines()
                .find_map(|line| line.strip_prefix(label))
                .and_then(|count| count.trim().parse().ok())
                .unwrap_or(0)
        };
        threads.push((
            tid,
            ThreadUsage {
                name: stat[open + 1..close].to_owned(),
                user,
                system,
                voluntary: switches("voluntary_ctxt_switches:"),
                involuntary: switches("nonvoluntary_ctxt_switches:"),
            },
        ));
    }
    threads.sort_by(|a, b| (&a.1.name, a.0).cmp(&(&b.1.name, b.0)));
    threads
}

/// CPU time of this process so far, in user and in kernel mode, in clock
/// ticks. Unlike the sum over its threads this includes the threads that
/// have ended.
fn own_cpu_ticks() -> (u64, u64) {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let fields: Vec<&str> = stat
        .rfind(')')
        .map(|close| stat[close + 1..].split_ascii_whitespace().collect())
        .unwrap_or_default();
    let ticks = |index: usize| {
        fields
            .get(index)
            .and_then(|field| field.parse().ok())
            .unwrap_or(0)
    };
    (ticks(11), ticks(12))
}

/// Prints what the threads of a process used between two readings: one line
/// per thread, and the sum.
fn report_usage(
    label: &str,
    before: &[(u64, ThreadUsage)],
    after: &[(u64, ThreadUsage)],
    seconds: f64,
) {
    let mut total = ThreadUsage::default();
    for (tid, end) in after {
        let start = before
            .iter()
            .find(|(other, _)| other == tid)
            .map(|(_, usage)| usage.clone())
            .unwrap_or_default();
        let used = ThreadUsage {
            name: end.name.clone(),
            user: end.user.saturating_sub(start.user),
            system: end.system.saturating_sub(start.system),
            voluntary: end.voluntary.saturating_sub(start.voluntary),
            involuntary: end.involuntary.saturating_sub(start.involuntary),
        };
        total.user += used.user;
        total.system += used.system;
        total.voluntary += used.voluntary;
        total.involuntary += used.involuntary;
        if used.user + used.system + used.voluntary + used.involuntary > 0 {
            print_usage(&format!("{label}_thread={}", used.name), &used, seconds);
        }
    }
    print_usage(&format!("{label}_total"), &total, seconds);
}

fn print_usage(label: &str, used: &ThreadUsage, seconds: f64) {
    let cores = |ticks: u64| ticks as f64 / TICKS_PER_SECOND / seconds;
    println!(
        "{label} user_cores={:.3} system_cores={:.3} voluntary_switches/s={:.0} \
         involuntary_switches/s={:.0}",
        cores(used.user),
        cores(used.system),
        used.voluntary as f64 / seconds,
        used.involuntary as f64 / seconds,
    );
}

fn main() -> ExitCode {
    let options = match parse_args() {
        Ok(options) => options,
        Err(message) => {
            eprintln!("hop_cost: {message}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };

    // All connections are set up before any of them starts the loop.
    let prepared: Result<Vec<Prepared>, String> = connect_all(&options).and_then(|connections| {
        connections
            .into_iter()
            .enumerate()
            .map(|(id, (stream, core))| prepare(id, stream, core, &options))
            .collect()
    });
    let prepared = match prepared {
        Ok(prepared) => prepared,
        Err(message) => {
            eprintln!("hop_cost: {message}");
            return ExitCode::FAILURE;
        }
    };
    let barrier = Arc::new(Barrier::new(prepared.len()));
    let measure_from = Instant::now() + Duration::from_secs(options.warmup);
    let end = measure_from + Duration::from_secs(options.seconds);
    let clients: Vec<_> = prepared
        .into_iter()
        .map(|prepared| {
            let options = options.clone();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || -> Result<(usize, Vec<u64>), String> {
                barrier.wait();
                let core = prepared.core;
                Ok((core, run(prepared, &options, measure_from, end)?))
            })
        })
        .collect();

    // The usage of the server and of this process over the measured time.
    let server_pid = options.server_pid.map(|pid| pid.to_string());
    let usage = server_pid.as_deref().map(|pid| {
        let read = || (thread_usage(pid), own_cpu_ticks(), Instant::now());
        thread::sleep(measure_from.saturating_duration_since(Instant::now()));
        let before = read();
        thread::sleep(end.saturating_duration_since(Instant::now()));
        (before, read())
    });

    let mut latencies = Vec::new();
    let mut per_core: Vec<usize> = Vec::new();
    for client in clients {
        match client.join().expect("client thread") {
            Ok((core, mut measured)) => {
                if per_core.len() <= core {
                    per_core.resize(core + 1, 0);
                }
                per_core[core] += 1;
                latencies.append(&mut measured);
            }
            Err(message) => {
                eprintln!("hop_cost: {message}");
                return ExitCode::FAILURE;
            }
        }
    }
    if latencies.is_empty() {
        eprintln!("hop_cost: nothing was measured");
        return ExitCode::FAILURE;
    }
    latencies.sort_unstable();
    let percentile = |p: f64| {
        let index =
            ((latencies.len() as f64 * p / 100.0).ceil() as usize).clamp(1, latencies.len());
        latencies[index - 1] as f64 / 1_000.0
    };
    let mean = latencies.iter().sum::<u64>() as f64 / latencies.len() as f64 / 1_000.0;
    let mode = match options.mode {
        Mode::Local => "local",
        Mode::Remote => "remote",
        Mode::Any => "any",
    };
    println!(
        "mode={mode} connections={} pipeline={} connections_per_server_thread={per_core:?}",
        options.connections, options.pipeline
    );
    println!(
        "requests/s={:.0} round_trip_us: mean={mean:.1} p50={:.1} p90={:.1} p99={:.1} \
         p99.9={:.1} max={:.1}",
        (latencies.len() * options.pipeline) as f64 / options.seconds as f64,
        percentile(50.0),
        percentile(90.0),
        percentile(99.0),
        percentile(99.9),
        percentile(100.0),
    );
    if let Some(((server, client, from), (server_end, client_end, to))) = usage {
        let seconds = to.duration_since(from).as_secs_f64();
        if server_end.is_empty() {
            eprintln!("hop_cost: cannot read the usage of the server process from /proc");
        } else {
            report_usage("server", &server, &server_end, seconds);
        }
        println!(
            "load_generator_total user_cores={:.3} system_cores={:.3}",
            client_end.0.saturating_sub(client.0) as f64 / TICKS_PER_SECOND / seconds,
            client_end.1.saturating_sub(client.1) as f64 / TICKS_PER_SECOND / seconds,
        );
    }
    ExitCode::SUCCESS
}
