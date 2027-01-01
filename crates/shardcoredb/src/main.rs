//! ShardcoreDB server binary.
//!
//! The server is built on io_uring and therefore runs on Linux only. On other
//! systems the binary still builds, so the workspace can be developed
//! anywhere, but it only reports that it cannot run.

use std::process::ExitCode;

/// Exit status when io_uring is unavailable in this environment. Tests use it
/// to tell "cannot run here" apart from a real failure.
#[cfg(target_os = "linux")]
const EXIT_URING_UNAVAILABLE: u8 = 3;

#[cfg(target_os = "linux")]
const USAGE: &str = "\
Usage: shardcoredb [OPTIONS]

Options:
      --bind <ADDR>              Address to listen on [default: 127.0.0.1]
      --port <PORT>              Port to listen on; 0 picks a free port [default: 6379]
      --threads <N>              Number of threads, each owning one shard of the keys
                                 [default: one per available core]
      --no-pin                   Do not pin threads to cores
      --recv-buffers <N>         Number of receive buffers per thread, shared by its
                                 connections; a power of two up to 32768 [default: 1024]
      --recv-buffer-size <BYTES> Size of each receive buffer [default: 16384]
      --ring-capacity <N>        Capacity, in batches, of the ring between each pair of
                                 threads [default: 64]
      --spin-us <MICROS>         How long a thread waiting for results from other threads
                                 polls for them before it sleeps [default: 0]
      --snapshot-dir <DIR>       Directory for snapshots: BGSAVE and SAVE write the keys
                                 there, and the server loads them from there when it
                                 starts [default: none, no snapshots]
      --output-buffer-limit <BYTES>
                                 Replies a connection may have waiting to be read by
                                 its client before the server stops taking requests
                                 from it; it resumes at half of this. 0 disables the
                                 limit [default: 1048576]
      --output-buffer-hard-limit <BYTES>
                                 Replies waiting to be read above which a connection
                                 is closed; a single reply larger than this cannot be
                                 delivered. 0 disables the limit [default: 67108864]
      --max-memory <BYTES>       Most memory the stored items may take up, divided
                                 evenly between the threads; at least 4194304 per
                                 thread. What happens to a write that would exceed
                                 it is up to --max-memory-policy. 0 means no limit
                                 [default: 0]
      --max-memory-policy <noeviction|allkeys-clock|volatile-clock>
                                 What to do with a write that would exceed the memory
                                 limit: answer it with an OOM error, or evict keys
                                 that have not been used lately, among all keys or
                                 among those with a time to live. A policy that evicts
                                 needs --max-memory with at least 8388608 per thread,
                                 and cannot be used with --peers [default: noeviction]
      --hot-keys <on|off>        Copy the keys that are read far more than others to
                                 every thread, which then answers reads of them itself;
                                 a write to such a key is answered once every copy has
                                 it [default: on; off with --peers]
      --multi-key <atomic|split> What happens to MGET, MSET, DEL, EXISTS and MSETNX on
                                 keys of more than one thread. atomic: other clients
                                 see such a command whole or not at all, at the price
                                 of a third message between threads. split: every
                                 thread does its part at its own time, and MSETNX on
                                 such keys is refused with CROSSSLOT
                                 [default: atomic; split with --peers, which refuses
                                 atomic]
      --exact-queue-size         Fail to start, instead of running with smaller io_uring
                                 queues, if the kernel cannot allocate the preferred
                                 size; use it when measuring performance

Replication (--peers names every node of the cluster, this one included. The
server keeps every shard in a log in the data directory, replicates it to the
other nodes, answers a write once a majority of the nodes has it in its log,
snapshots each shard on its own to cut its log short, and restores the shards
from their snapshots and logs when it starts. A node that is too far behind
for the logs of the others is sent a snapshot. One node serves clients at a
time; the others answer -READONLY with the id of that node, or -TRYAGAIN
while they know none. With --peers naming this node alone it is a cluster of
one. A build without the 'replication' feature refuses --peers):
      --peers <ID>=<HOST>:<PORT>,...
                                 Every node of the cluster, this one included, each
                                 with the first port of its peer port range: thread i
                                 of a node listens for the other nodes on PORT + i,
                                 on the address of --bind. Giving this option turns
                                 replication on
      --peer-listen <ADDR>:<PORT>
                                 Where this node listens for the other nodes, if not
                                 where they reach it (behind a proxy, in a container
                                 that publishes other ports, on all addresses with
                                 0.0.0.0 or [::]): thread i listens on ADDR at
                                 PORT + i. The others are told nothing of it, and it
                                 can change between starts [default: the address of
                                 --bind, at the port of this node in --peers]
      --node-id <N>              This node's id among --peers, 1 or higher
      --cluster-id <ID>          A number all nodes of one cluster share
      --data-dir <DIR>           Directory for the logs and snapshots of a replicated
                                 server; --snapshot-dir and --hot-keys on cannot be
                                 used with --peers. One server at a time runs on it
      --cluster-state <new|existing|join>
                                 'new' at the first start of a new cluster, on every
                                 node: the data directory is empty or missing, and
                                 becomes this node's. 'join' at the first start of a
                                 node that is to be added to a running cluster, with
                                 an id the cluster never had: the data directory is
                                 empty or missing, --peers names this node and nodes
                                 of the cluster, and the node holds nothing until the
                                 cluster adds it. Otherwise a node starts only on the
                                 data directory it had, where it keeps the members of
                                 the cluster: --peers may then name other nodes than
                                 it did, which is said and gives further addresses to
                                 try. A node that lost its data cannot rejoin under
                                 its id, and one that was removed stops
                                 [default: existing]
      --wal-sync <always|interval:<MS>|never>
                                 When the log is synced to the disk: before a write is
                                 answered, at most every MS milliseconds, or never.
                                 'interval' is not available yet [default: always]
      --raft-tick-ms <MS>        Length of one tick [default: 100]
      --raft-election-ticks <N>  Ticks without a leader after which a node asks to
                                 be elected [default: 10]
      --raft-heartbeat-ticks <N> Ticks between the heartbeats of a leader [default: 1]
      --raft-snapshot-bytes <BYTES>
                                 Bytes of log after which a shard writes a snapshot
                                 and cuts its log short behind it; BGSAVE and SAVE ask
                                 every shard for one at once [default: 67108864]

  -h, --help                     Print this help
  -V, --version                  Print the version
";

#[cfg(target_os = "linux")]
fn main() -> ExitCode {
    use shardcoredb::server::{self, Server};

    let config = match parse_args(std::env::args().skip(1)) {
        Ok(Some(config)) => config,
        Ok(None) => return ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("shardcoredb: {message}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };

    // Before any thread exists, so that all of them inherit the mask and
    // the signals can be picked up by the thread started below.
    server::block_termination_signals();
    // Also before any thread exists: it changes a setting of the allocator.
    server::return_freed_pages_to_os();

    let server = match Server::start(&config) {
        Ok(server) => server,
        Err(error) => {
            eprintln!("shardcoredb: {error}");
            return ExitCode::from(if error.is_uring_unavailable() {
                EXIT_URING_UNAVAILABLE
            } else {
                1
            });
        }
    };
    // Tools that start the server on port 0 read the address from this line.
    println!(
        "shardcoredb {} with {} thread{} listening on {}",
        env!("CARGO_PKG_VERSION"),
        server.threads(),
        if server.threads() == 1 { "" } else { "s" },
        server.local_addr()
    );

    let shutdown = server.shutdown_handle();
    let signals = std::thread::Builder::new()
        .name("shardcoredb-signals".to_owned())
        .spawn(move || {
            server::wait_for_termination_signal();
            shutdown.shutdown();
        });
    if let Err(error) = signals {
        eprintln!("shardcoredb: cannot start the signal thread: {error}");
        return ExitCode::FAILURE;
    }

    match server.wait() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("shardcoredb: event loop failed: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Parses the command line. `Ok(None)` means the request was answered
/// (`--help`, `--version`) and the process should exit successfully.
#[cfg(target_os = "linux")]
fn parse_args(
    mut args: impl Iterator<Item = String>,
) -> Result<Option<shardcoredb::server::Config>, String> {
    use std::net::{IpAddr, SocketAddr};
    use std::str::FromStr;
    use std::time::Duration;

    fn value<T: FromStr>(option: &str, value: Option<String>) -> Result<T, String> {
        let value = value.ok_or_else(|| format!("{option} needs a value"))?;
        value
            .parse()
            .map_err(|_| format!("invalid value '{value}' for {option}"))
    }

    let mut config = shardcoredb::server::Config::default();
    let mut ip = config.addr.ip();
    let mut port = config.addr.port();
    let mut replication = shardcoredb::cluster::Options::default();
    let mut hot_keys = None;
    while let Some(option) = args.next() {
        match option.as_str() {
            "--bind" => ip = value::<IpAddr>(&option, args.next())?,
            "--port" => port = value(&option, args.next())?,
            "--threads" => {
                config.threads = value(&option, args.next())?;
                if config.threads == 0 {
                    return Err("--threads must be at least 1".to_owned());
                }
            }
            "--no-pin" => config.pin = false,
            "--recv-buffers" => config.recv_buffers = value(&option, args.next())?,
            "--recv-buffer-size" => config.recv_buffer_size = value(&option, args.next())?,
            "--ring-capacity" => config.ring_capacity = value(&option, args.next())?,
            "--spin-us" => config.spin = Duration::from_micros(value(&option, args.next())?),
            "--output-buffer-limit" => config.output_buffer_limit = value(&option, args.next())?,
            "--output-buffer-hard-limit" => {
                config.output_buffer_hard_limit = value(&option, args.next())?;
            }
            "--max-memory" => config.max_memory = value(&option, args.next())?,
            "--max-memory-policy" => {
                let name: String = value(&option, args.next())?;
                config.max_memory_policy = shardcoredb::eviction::parse_policy(&name)?;
            }
            "--exact-queue-size" => config.exact_queue_size = true,
            "--hot-keys" => {
                hot_keys = Some(match args.next().as_deref() {
                    Some("on") => true,
                    Some("off") => false,
                    Some(other) => return Err(format!("invalid value '{other}' for --hot-keys")),
                    None => return Err("--hot-keys needs a value".to_owned()),
                });
            }
            "--multi-key" => {
                config.multi_key = Some(match args.next() {
                    Some(given) => shardcoredb::dispatch::MultiKey::parse(&given)
                        .ok_or_else(|| format!("invalid value '{given}' for --multi-key"))?,
                    None => return Err("--multi-key needs a value".to_owned()),
                });
            }
            "--snapshot-dir" => {
                config.snapshot_dir = Some(value::<std::path::PathBuf>(&option, args.next())?);
            }
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "-V" | "--version" => {
                println!("shardcoredb {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            other => {
                if !replication.accept(other, &mut args)? {
                    return Err(format!("unknown option '{other}'"));
                }
            }
        }
    }
    config.replication = replication.finish(config.snapshot_dir.is_some(), hot_keys)?;
    if config.replication.is_some()
        && config.multi_key == Some(shardcoredb::dispatch::MultiKey::Atomic)
    {
        return Err(format!(
            "--multi-key atomic cannot be used with --peers: {}",
            shardcoredb::server::NO_ATOMIC_MULTI_KEY
        ));
    }
    // On unless the command line says otherwise or the server replicates.
    config.hot_keys = hot_keys.unwrap_or(config.hot_keys && config.replication.is_none());
    config.addr = SocketAddr::new(ip, port);
    Ok(Some(config))
}

#[cfg(not(target_os = "linux"))]
fn main() -> ExitCode {
    if std::env::args().any(|arg| arg == "--peers") {
        eprintln!("shardcoredb: {}", shardcoredb::cluster::NEEDS_LINUX);
    }
    eprintln!(
        "shardcoredb {}: the server is built on io_uring and runs on Linux only \
         (kernel 6.0 or later). See docker/dev/README.md for running it in a \
         Linux container.",
        env!("CARGO_PKG_VERSION")
    );
    ExitCode::FAILURE
}
