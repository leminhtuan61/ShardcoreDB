//! A cache workload against a running server: reads of keys drawn from a
//! Zipf distribution, each miss followed by a `SET` of the key, as an
//! application does that keeps a data set in a cache smaller than it. Prints
//! the hit ratio, the throughput and the latency.
//!
//! ```text
//! cache_load --addr 127.0.0.1:6379 --keys 10000000 --value-bytes 512 \
//!     --zipf 1.0 --connections 50 --pipeline 16 --warmup 60 --duration 60
//! ```
//!
//! Every connection has a thread of its own, which sends a pipeline, reads
//! all replies, and then sends the `SET`s of the misses as the next pipeline.
//! The latency of a command is the time from the write of its pipeline to the
//! arrival of its reply. The loop is closed: a server that stalls is sent
//! less, so the latencies are those of the load it was given, not of a fixed
//! rate. The keys and the order of the requests follow from `--seed`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

const USAGE: &str = "\
Usage: cache_load [OPTIONS]
      --addr <HOST:PORT>     Server [default: 127.0.0.1:6379]
      --keys <N>             Keys of the data set [default: 1000000]
      --value-bytes <N>      Bytes of a value [default: 512]
      --zipf <X>             Exponent of the distribution, above 0 [default: 1.0]
      --connections <N>      Connections, each with a thread [default: 50]
      --pipeline <N>         Reads sent at once [default: 16]
      --warmup <SECONDS>     Time before the measurement [default: 30]
      --duration <SECONDS>   Time measured [default: 30]
      --ttl <SECONDS>        Time to live of every key; 0: none [default: 0]
      --seed <N>             Seed of the requests [default: 1]
      --load                 Write every key once before the warm-up";

#[derive(Clone, Debug)]
struct Args {
    addr: String,
    keys: u64,
    value_bytes: usize,
    zipf: f64,
    connections: u64,
    pipeline: usize,
    warmup: f64,
    duration: f64,
    ttl: u64,
    seed: u64,
    load: bool,
}

fn parse() -> Result<Args, String> {
    fn number<T: std::str::FromStr>(name: &str, value: Option<String>) -> Result<T, String> {
        let value = value.ok_or(format!("{name} needs a value"))?;
        value
            .parse()
            .map_err(|_| format!("invalid value '{value}' for {name}"))
    }
    let mut args = Args {
        addr: "127.0.0.1:6379".to_owned(),
        keys: 1_000_000,
        value_bytes: 512,
        zipf: 1.0,
        connections: 50,
        pipeline: 16,
        warmup: 30.0,
        duration: 30.0,
        ttl: 0,
        seed: 1,
        load: false,
    };
    let mut given = std::env::args().skip(1);
    while let Some(name) = given.next() {
        match name.as_str() {
            "--addr" => args.addr = number(&name, given.next())?,
            "--keys" => args.keys = number(&name, given.next())?,
            "--value-bytes" => args.value_bytes = number(&name, given.next())?,
            "--zipf" => args.zipf = number(&name, given.next())?,
            "--connections" => args.connections = number(&name, given.next())?,
            "--pipeline" => args.pipeline = number(&name, given.next())?,
            "--warmup" => args.warmup = number(&name, given.next())?,
            "--duration" => args.duration = number(&name, given.next())?,
            "--ttl" => args.ttl = number(&name, given.next())?,
            "--seed" => args.seed = number(&name, given.next())?,
            "--load" => args.load = true,
            _ => return Err(format!("unknown option '{name}'\n\n{USAGE}")),
        }
    }
    let positive = args.keys > 0 && args.connections > 0 && args.pipeline > 0;
    let times = args.warmup >= 0.0 && args.duration > 0.0;
    if !(positive && times && args.zipf > 0.0 && args.zipf.is_finite()) {
        return Err(format!("a value is out of range\n\n{USAGE}"));
    }
    Ok(args)
}

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// In `[0, 1)`.
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Ranks 1 to `n` with a probability in proportion to `1 / rank^s`, by
/// rejection-inversion (Hörmann and Derflinger, 1996): no table, whatever `n`
/// is.
#[derive(Clone, Copy)]
struct Zipf {
    n: f64,
    s: f64,
    upper: f64,
    lower: f64,
    shortcut: f64,
}

impl Zipf {
    fn new(n: u64, s: f64) -> Self {
        let n = n as f64;
        Self {
            n,
            s,
            upper: Self::integral(1.5, s) - 1.0,
            lower: Self::integral(n + 0.5, s),
            shortcut: 2.0 - Self::inverse(Self::integral(2.5, s) - 2f64.powf(-s), s),
        }
    }

    /// The integral of `x^-s`, up to a constant.
    fn integral(x: f64, s: f64) -> f64 {
        if (s - 1.0).abs() < 1e-9 {
            x.ln()
        } else {
            (x.powf(1.0 - s) - 1.0) / (1.0 - s)
        }
    }

    fn inverse(y: f64, s: f64) -> f64 {
        if (s - 1.0).abs() < 1e-9 {
            y.exp()
        } else {
            (1.0 + y * (1.0 - s)).max(0.0).powf(1.0 / (1.0 - s))
        }
    }

    fn sample(&self, rng: &mut Rng) -> u64 {
        loop {
            let u = self.lower + rng.unit() * (self.upper - self.lower);
            let x = Self::inverse(u, self.s);
            let k = x.round().clamp(1.0, self.n);
            if k - x <= self.shortcut || u >= Self::integral(k + 0.5, self.s) - k.powf(-self.s) {
                return k as u64;
            }
        }
    }
}

/// Counts of latencies in buckets that are 1/32 of their value wide.
#[derive(Clone)]
struct Histogram {
    counts: Vec<u64>,
    total: u64,
}

impl Histogram {
    const FINE: u32 = 5;

    fn new() -> Self {
        Self {
            counts: vec![0; 64 << Self::FINE],
            total: 0,
        }
    }

    fn add(&mut self, nanos: u64, times: u64) {
        let nanos = nanos.max(1 << Self::FINE);
        let shift = nanos.ilog2() - Self::FINE;
        let bucket = ((shift as usize) << Self::FINE) + (nanos >> shift) as usize;
        self.counts[bucket] += times;
        self.total += times;
    }

    fn merge(&mut self, other: &Self) {
        for (count, more) in self.counts.iter_mut().zip(&other.counts) {
            *count += more;
        }
        self.total += other.total;
    }

    /// The latency in milliseconds that the share `q` does not exceed: the
    /// upper end of its bucket.
    fn quantile(&self, q: f64) -> f64 {
        let wanted = (self.total as f64 * q).ceil() as u64;
        let mut seen = 0;
        for (bucket, count) in self.counts.iter().enumerate() {
            seen += count;
            if seen >= wanted.max(1) {
                let fine = 1usize << Self::FINE;
                let shift = (bucket >> Self::FINE).saturating_sub(1);
                let top = (bucket - (shift << Self::FINE)) + 1;
                debug_assert!(top <= 2 * fine);
                return ((top as u64) << shift) as f64 / 1e6;
            }
        }
        0.0
    }
}

struct Tally {
    hits: u64,
    misses: u64,
    refused: u64,
    reads: Histogram,
    writes: Histogram,
}

impl Tally {
    fn new() -> Self {
        Self {
            hits: 0,
            misses: 0,
            refused: 0,
            reads: Histogram::new(),
            writes: Histogram::new(),
        }
    }
}

struct Conn {
    stream: TcpStream,
    reader: BufReader<TcpStream>,
    line: String,
    /// The value read last, or about to be written.
    value: Vec<u8>,
    out: Vec<u8>,
    ttl: String,
}

enum Reply {
    Value,
    Null,
    Ok,
    OutOfMemory,
}

impl Conn {
    fn open(args: &Args) -> std::io::Result<Self> {
        let stream = TcpStream::connect(&args.addr)?;
        stream.set_nodelay(true)?;
        Ok(Self {
            reader: BufReader::with_capacity(1 << 16, stream.try_clone()?),
            stream,
            line: String::new(),
            value: vec![b'v'; args.value_bytes],
            out: Vec::new(),
            ttl: match args.ttl {
                0 => String::new(),
                ttl => format!("$2\r\nEX\r\n${}\r\n{ttl}\r\n", ttl.to_string().len()),
            },
        })
    }

    fn push_get(&mut self, key: u64) {
        let _ = write!(self.out, "*2\r\n$3\r\nGET\r\n$14\r\nkey:{key:010}\r\n");
    }

    fn push_set(&mut self, key: u64) {
        let parts = if self.ttl.is_empty() { 3 } else { 5 };
        let _ = write!(
            self.out,
            "*{parts}\r\n$3\r\nSET\r\n$14\r\nkey:{key:010}\r\n${}\r\n",
            self.value.len()
        );
        self.out.extend_from_slice(&self.value);
        self.out.extend_from_slice(b"\r\n");
        self.out.extend_from_slice(self.ttl.as_bytes());
    }

    fn send(&mut self) -> std::io::Result<Instant> {
        let began = Instant::now();
        self.stream.write_all(&self.out)?;
        self.out.clear();
        Ok(began)
    }

    fn reply(&mut self) -> std::io::Result<Reply> {
        self.line.clear();
        self.reader.read_line(&mut self.line)?;
        let line = self.line.trim_end();
        let bad = |line: &str| std::io::Error::other(format!("unexpected reply '{line}'"));
        if line == "$-1" {
            return Ok(Reply::Null);
        }
        if let Some(len) = line.strip_prefix('$') {
            let len: usize = len.parse().map_err(|_| bad(line))?;
            let mut value = std::mem::take(&mut self.value);
            value.resize(len + 2, 0);
            self.reader.read_exact(&mut value)?;
            value.truncate(len);
            self.value = value;
            return Ok(Reply::Value);
        }
        match line {
            "+OK" => Ok(Reply::Ok),
            _ if line.starts_with("-OOM") => Ok(Reply::OutOfMemory),
            _ => Err(bad(line)),
        }
    }
}

/// Every connection writes its part of the keys once.
fn load(args: &Args, part: u64) -> std::io::Result<()> {
    let mut conn = Conn::open(args)?;
    let mut keys = (1 + part..=args.keys).step_by(args.connections as usize);
    loop {
        let mut sent = 0;
        for key in keys.by_ref().take(64) {
            conn.push_set(key);
            sent += 1;
        }
        if sent == 0 {
            return Ok(());
        }
        conn.send()?;
        for _ in 0..sent {
            conn.reply()?;
        }
    }
}

const MEASURE: u8 = 1;
const STOP: u8 = 2;

fn run(args: &Args, part: u64, phase: &AtomicU8) -> std::io::Result<Tally> {
    let zipf = Zipf::new(args.keys, args.zipf);
    let mut rng = Rng(args.seed.wrapping_mul(0x9E37_79B9).wrapping_add(part));
    let mut conn = Conn::open(args)?;
    let mut tally = Tally::new();
    let mut keys = vec![0; args.pipeline];
    let mut missed = Vec::new();
    loop {
        let measure = match phase.load(Ordering::Relaxed) {
            STOP => return Ok(tally),
            phase => phase == MEASURE,
        };
        for key in &mut keys {
            *key = zipf.sample(&mut rng);
            conn.push_get(*key);
        }
        let began = conn.send()?;
        missed.clear();
        for &key in &keys {
            let hit = matches!(conn.reply()?, Reply::Value);
            if !hit {
                missed.push(key);
            }
            if measure {
                tally.reads.add(began.elapsed().as_nanos() as u64, 1);
                tally.hits += u64::from(hit);
                tally.misses += u64::from(!hit);
            }
        }
        if missed.is_empty() {
            continue;
        }
        conn.value.resize(args.value_bytes, b'v');
        for &key in &missed {
            conn.push_set(key);
        }
        let began = conn.send()?;
        for _ in &missed {
            let refused = matches!(conn.reply()?, Reply::OutOfMemory);
            if measure {
                tally.writes.add(began.elapsed().as_nanos() as u64, 1);
                tally.refused += u64::from(refused);
            }
        }
    }
}

fn measure(args: &Args) -> std::io::Result<()> {
    fn joined<T>(result: std::thread::Result<std::io::Result<T>>) -> std::io::Result<T> {
        result.unwrap_or_else(|_| Err(std::io::Error::other("a thread panicked")))
    }
    if args.load {
        std::thread::scope(|scope| {
            let parts: Vec<_> = (0..args.connections)
                .map(|part| scope.spawn(move || load(args, part)))
                .collect();
            parts.into_iter().try_for_each(|part| joined(part.join()))
        })?;
    }
    let phase = AtomicU8::new(0);
    let mut sum = Tally::new();
    let mut seconds = 0.0;
    std::thread::scope(|scope| {
        let parts: Vec<_> = (0..args.connections)
            .map(|part| {
                let phase = &phase;
                scope.spawn(move || run(args, part, phase))
            })
            .collect();
        std::thread::sleep(Duration::from_secs_f64(args.warmup));
        let began = Instant::now();
        phase.store(MEASURE, Ordering::Relaxed);
        std::thread::sleep(Duration::from_secs_f64(args.duration));
        phase.store(STOP, Ordering::Relaxed);
        seconds = began.elapsed().as_secs_f64();
        for part in parts {
            let tally = joined(part.join())?;
            sum.hits += tally.hits;
            sum.misses += tally.misses;
            sum.refused += tally.refused;
            sum.reads.merge(&tally.reads);
            sum.writes.merge(&tally.writes);
        }
        Ok::<_, std::io::Error>(())
    })?;
    let reads = sum.hits + sum.misses;
    println!(
        "hit ratio {:.2}% of {reads} reads; {:.0} GET/s, {:.0} SET/s, {} writes refused",
        sum.hits as f64 * 100.0 / reads.max(1) as f64,
        reads as f64 / seconds,
        sum.writes.total as f64 / seconds,
        sum.refused,
    );
    for (name, latencies) in [("GET", &sum.reads), ("SET", &sum.writes)] {
        println!(
            "{name} latency in ms: p50 {:.3}, p99 {:.3}, p99.9 {:.3}",
            latencies.quantile(0.5),
            latencies.quantile(0.99),
            latencies.quantile(0.999),
        );
    }
    Ok(())
}

fn main() -> ExitCode {
    let args = match parse() {
        Ok(args) => args,
        Err(message) => {
            eprintln!("cache_load: {message}");
            return ExitCode::from(2);
        }
    };
    match measure(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("cache_load: {}: {error}", args.addr);
            ExitCode::FAILURE
        }
    }
}
