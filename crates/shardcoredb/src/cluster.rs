//! The settings of a replicated server, and the file that ties a data
//! directory to them.
//!
//! A server replicates when it is started with `--peers`. This module holds
//! what such a server is told on the command line ([`Settings`]), the checks
//! that make a set of options usable ([`Options::finish`],
//! [`Settings::validate`], [`Settings::validate_ports`]), and `node.meta`
//! ([`NodeMeta`]).
//!
//! # `node.meta`
//!
//! The logs and snapshots in a data directory are only valid for the node
//! that wrote them: for its cluster and node id, for its number of threads
//! (one log per thread) and for the rule that assigns keys to shards. A log
//! cannot be read under other settings the way a standalone snapshot can be
//! loaded with another number of threads. So the first start writes these
//! values to the file `node.meta` in the data directory, and every later
//! start compares the file with the command line and refuses to run on any
//! difference, naming both values.
//!
//! The file is text, one field per line in a fixed order, closed by a
//! checksum of everything before it:
//!
//! ```text
//! shardcoredb-node-meta 1
//! cluster-id 7
//! node-id 1
//! threads 4
//! shard-layout ef7665726b696c6c
//! log-format 1
//! entry-format 1
//! snapshot-format 2
//! peers 3
//! peer 1 10.0.0.1:7000
//! peer 2 10.0.0.2:7000
//! peer 3 10.0.0.3:7000
//! checksum 0123456789abcdef
//! ```
//!
//! The number in the first line is the version of this file's own format.
//! The checksum is the xxh3 hash, in hexadecimal, of the bytes before the
//! checksum line. A file that does not read back exactly as this code would
//! write it is damaged, and a server does not start with a damaged file.
//!
//! The file is written under a temporary name, synced, renamed, and the
//! directory is synced. A server that dies before the rename leaves no
//! `node.meta`, and its next start is a first start again.

use std::fmt;
use std::fs::{self, File};
use std::io::{self, Write as _};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use shardcoredb_replication::{entry, wal};
use xxhash_rust::xxh3::xxh3_64;

use crate::dispatch::SHARD_LAYOUT;
use crate::snapshot::REPLICATED_FORMAT_VERSION;

/// Name of the file in the data directory.
pub const META_NAME: &str = "node.meta";
/// Name the file is written under before it is renamed.
pub const META_TMP_NAME: &str = "node.meta.tmp";
/// Version of the format of `node.meta` itself.
pub const META_VERSION: u32 = 1;

const META_MAGIC: &str = "shardcoredb-node-meta";

/// What a build without io_uring says to `--peers`.
pub const NEEDS_LINUX: &str =
    "--peers: replication needs the io_uring build of the server, which runs on Linux only";

/// Why a replicated server keeps no copies of hot keys (see [`crate::hot`]).
pub const NO_HOT_KEYS: &str = "hot keys are not available with replication: a thread would answer \
     a read from its copy of a hot key without asking the shard's group whether the copy is \
     current";

/// One node of the cluster, as `--peers` names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Peer {
    /// The node's id, 1 or higher.
    pub id: u64,
    /// Host name or IP address, without the brackets of an IPv6 address;
    /// a host name is in lower case.
    pub host: String,
    /// First port of the node's peer port range: its thread `i` listens for
    /// the other nodes on `port + i`.
    pub port: u16,
}

impl Peer {
    /// `host:port`, an IPv6 address in brackets.
    fn address(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    /// Parses `<id>=<host>:<port>`.
    fn parse(entry: &str) -> Result<Self, String> {
        let (id, address) = entry.split_once('=').ok_or("expected <id>=<host>:<port>")?;
        let id = match id.parse::<u64>() {
            Ok(0) => return Err("a node id must be at least 1".to_owned()),
            Ok(id) => id,
            Err(_) => return Err(format!("'{id}' is not a node id")),
        };
        let (host, port) = parse_address(address)?;
        Ok(Self { id, host, port })
    }
}

impl fmt::Display for Peer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}={}", self.id, self.address())
    }
}

/// Parses `<host>:<port>` into a host as [`Peer::host`] holds it and a port.
fn parse_address(address: &str) -> Result<(String, u16), String> {
    let (host, port) = address
        .rsplit_once(':')
        .ok_or_else(|| format!("'{address}' is not <host>:<port>"))?;
    let port = match port.parse::<u16>() {
        Ok(0) | Err(_) => return Err(format!("'{port}' is not a port from 1 to 65535")),
        Ok(port) => port,
    };
    let host = if let Some(inner) = host.strip_prefix('[') {
        let inner = inner
            .strip_suffix(']')
            .ok_or_else(|| format!("'{host}' is not a host"))?;
        inner
            .parse::<Ipv6Addr>()
            .map_err(|_| format!("'{inner}' is not an IPv6 address"))?
            .to_string()
    } else if is_host_name(host) {
        host.to_ascii_lowercase()
    } else if host.contains(':') {
        return Err(format!(
            "'{host}' is not a host (an IPv6 address goes in brackets)"
        ));
    } else {
        return Err(format!("'{host}' is not a host"));
    };
    Ok((host, port))
}

/// A host name or an IPv4 address. Something made of numbers and dots only
/// must be an IPv4 address.
fn is_host_name(host: &str) -> bool {
    let label = |label: &str| {
        (1..=63).contains(&label.len())
            && label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    };
    let numeric = host
        .bytes()
        .all(|byte| byte.is_ascii_digit() || byte == b'.');
    host.len() <= 253
        && host.split('.').all(label)
        && (!numeric || host.parse::<Ipv4Addr>().is_ok())
}

fn peer_list(peers: &[Peer]) -> String {
    let peers: Vec<String> = peers.iter().map(Peer::to_string).collect();
    peers.join(",")
}

/// When the write-ahead log is synced to the disk (`--wal-sync`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WalSync {
    /// Before a write is acknowledged.
    #[default]
    Always,
    /// At most this long after a write.
    Interval(Duration),
    /// When the operating system decides to.
    Never,
}

impl FromStr for WalSync {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, ()> {
        match value {
            "always" => Ok(Self::Always),
            "never" => Ok(Self::Never),
            _ => match value.strip_prefix("interval:").map(str::parse::<u64>) {
                Some(Ok(ms)) if ms > 0 => Ok(Self::Interval(Duration::from_millis(ms))),
                _ => Err(()),
            },
        }
    }
}

/// How a server replicates: what `--peers` and the options that go with it
/// say.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
    /// A number all nodes of one cluster share (`--cluster-id`).
    pub cluster_id: u64,
    /// This node's id, 1 or higher (`--node-id`). It is the id of the
    /// node's member in the group of every shard.
    pub node_id: u64,
    /// Every node of the cluster, this one included, by ascending id
    /// (`--peers`).
    pub peers: Vec<Peer>,
    /// Directory of the logs, the snapshots and `node.meta`
    /// (`--data-dir`). Created if it does not exist.
    pub data_dir: PathBuf,
    /// `--wal-sync`.
    pub wal_sync: WalSync,
    /// Length of one tick, the unit of the two timeouts below
    /// (`--raft-tick-ms`).
    pub tick: Duration,
    /// A node that has heard nothing from a leader for this many ticks
    /// asks to be elected (`--raft-election-ticks`).
    pub election_ticks: usize,
    /// A leader sends a heartbeat every this many ticks
    /// (`--raft-heartbeat-ticks`).
    pub heartbeat_ticks: usize,
    /// Bytes of log after which a shard writes a snapshot
    /// (`--raft-snapshot-bytes`). `None`: the server chooses.
    pub snapshot_bytes: Option<u64>,
}

impl Settings {
    /// Default of `--raft-tick-ms`.
    pub const DEFAULT_TICK: Duration = Duration::from_millis(100);
    /// Default of `--raft-election-ticks`.
    pub const DEFAULT_ELECTION_TICKS: usize = 10;
    /// Default of `--raft-heartbeat-ticks`.
    pub const DEFAULT_HEARTBEAT_TICKS: usize = 1;

    /// This node's entry in [`peers`](Self::peers).
    pub fn this_node(&self) -> Option<&Peer> {
        self.peers.iter().find(|peer| peer.id == self.node_id)
    }

    /// Checks everything that does not depend on the number of threads.
    /// The message names the option and the value at fault.
    pub fn validate(&self) -> Result<(), String> {
        if self.node_id == 0 {
            return Err("--node-id must be at least 1, not 0".to_owned());
        }
        if self.peers.is_empty() {
            return Err("--peers must name at least one node".to_owned());
        }
        for (index, peer) in self.peers.iter().enumerate() {
            if peer.id == 0 {
                return Err(format!(
                    "--peers: a node id must be at least 1, not 0 (in '{peer}')"
                ));
            }
            if let Some(other) = self.peers[..index].iter().find(|other| other.id == peer.id) {
                return Err(format!(
                    "--peers names node {} twice ('{other}' and '{peer}')",
                    peer.id
                ));
            }
        }
        if self.this_node().is_none() {
            return Err(format!(
                "--node-id {} is not one of the nodes of --peers ({})",
                self.node_id,
                peer_list(&self.peers)
            ));
        }
        if self.tick.is_zero() {
            return Err("--raft-tick-ms must be at least 1, not 0".to_owned());
        }
        if self.heartbeat_ticks == 0 {
            return Err("--raft-heartbeat-ticks must be at least 1, not 0".to_owned());
        }
        if self.election_ticks <= self.heartbeat_ticks {
            return Err(format!(
                "--raft-election-ticks ({}) must be greater than --raft-heartbeat-ticks ({})",
                self.election_ticks, self.heartbeat_ticks
            ));
        }
        if self.wal_sync == WalSync::Interval(Duration::ZERO) {
            return Err("--wal-sync interval:0 is not an interval; use 'always'".to_owned());
        }
        if self.snapshot_bytes == Some(0) {
            return Err("--raft-snapshot-bytes must be at least 1, not 0".to_owned());
        }
        Ok(())
    }

    /// Checks the peer port ranges of a server with `threads` threads whose
    /// clients connect to `client`: every node takes the ports `port` to
    /// `port + threads - 1`.
    ///
    /// Nodes are taken to share a machine when `--peers` gives them the
    /// same host. With client port 0 the operating system picks the client
    /// port, and nothing is compared with it.
    pub fn validate_ports(&self, threads: usize, client: SocketAddr) -> Result<(), String> {
        let last = |peer: &Peer| peer.port as usize + threads - 1;
        for (index, peer) in self.peers.iter().enumerate() {
            if last(peer) > u16::MAX as usize {
                return Err(format!(
                    "--peers: '{peer}' with {threads} threads needs the ports {} to {}, and \
                     the highest port is 65535",
                    peer.port,
                    last(peer)
                ));
            }
            let overlapping = self.peers[..index].iter().find(|other| {
                other.host == peer.host
                    && other.port as usize <= last(peer)
                    && peer.port as usize <= last(other)
            });
            if let Some(other) = overlapping {
                return Err(format!(
                    "--peers: '{other}' and '{peer}' are on the same host and, with {threads} \
                     threads, their port ranges {} to {} and {} to {} overlap",
                    other.port,
                    last(other),
                    peer.port,
                    last(peer)
                ));
            }
        }
        let Some(this) = self.this_node() else {
            return Ok(());
        };
        let taken = self.peers.iter().find(|peer| {
            peer.host == this.host
                && (peer.port as usize..=last(peer)).contains(&(client.port() as usize))
        });
        match taken {
            Some(peer) if client.port() != 0 => Err(format!(
                "--port {} is one of the ports {} to {} that '{peer}' of --peers takes with \
                 {threads} threads",
                client.port(),
                peer.port,
                last(peer)
            )),
            _ => Ok(()),
        }
    }

    /// What is allowed but worth saying when the server starts.
    pub fn warning(&self) -> Option<String> {
        let nodes = self.peers.len();
        (nodes.is_multiple_of(2)).then(|| {
            let failures = (nodes - 1) / 2;
            format!(
                "--peers names {nodes} nodes: a cluster of an even number of nodes stays \
                 available through the loss of {failures} node{}, no more than a cluster of \
                 {} would",
                if failures == 1 { "" } else { "s" },
                nodes - 1
            )
        })
    }

    /// Everything a replicated server checks before it starts its threads:
    /// the settings, the port ranges, and that the data directory is this
    /// node's, which on the first start means writing `node.meta` there.
    pub fn prepare(&self, threads: usize, client: SocketAddr) -> Result<NodeMeta, Error> {
        self.validate().map_err(Error::Invalid)?;
        self.validate_ports(threads, client)
            .map_err(Error::Invalid)?;
        let meta = NodeMeta::of(self, threads);
        meta.open(&self.data_dir)?;
        Ok(meta)
    }
}

/// The replication options of a command line, as they are met.
///
/// The argument parser offers every option it does not know to
/// [`accept`](Self::accept) and, once the command line is read, turns what
/// was collected into the settings with [`finish`](Self::finish).
#[derive(Debug, Default)]
pub struct Options {
    node_id: Option<u64>,
    peers: Option<Vec<Peer>>,
    cluster_id: Option<u64>,
    data_dir: Option<PathBuf>,
    wal_sync: Option<WalSync>,
    tick_ms: Option<u64>,
    election_ticks: Option<usize>,
    heartbeat_ticks: Option<usize>,
    snapshot_bytes: Option<u64>,
    /// The first replication option other than `--peers` on the command
    /// line.
    first: Option<&'static str>,
}

impl Options {
    /// The options this type takes, each with a value.
    pub const NAMES: [&'static str; 9] = [
        "--node-id",
        "--peers",
        "--cluster-id",
        "--data-dir",
        "--wal-sync",
        "--raft-tick-ms",
        "--raft-election-ticks",
        "--raft-heartbeat-ticks",
        "--raft-snapshot-bytes",
    ];

    /// Takes `option` if it is a replication option, with its value from
    /// `args`. `Ok(false)`: it is not one, and nothing was read from `args`.
    pub fn accept(
        &mut self,
        option: &str,
        args: &mut impl Iterator<Item = String>,
    ) -> Result<bool, String> {
        let Some(name) = Self::NAMES.into_iter().find(|name| *name == option) else {
            return Ok(false);
        };
        let value = args.next().ok_or_else(|| format!("{name} needs a value"))?;
        let invalid = || format!("invalid value '{value}' for {name}");
        fn parsed<T: FromStr>(value: &str, invalid: impl Fn() -> String) -> Result<T, String> {
            value.parse().map_err(|_| invalid())
        }
        match name {
            "--node-id" => self.node_id = Some(parsed(&value, invalid)?),
            "--peers" => {
                let mut peers = Vec::new();
                for entry in value.split(',') {
                    peers.push(Peer::parse(entry).map_err(|reason| {
                        format!("invalid value '{entry}' for --peers: {reason}")
                    })?);
                }
                peers.sort_by_key(|peer| peer.id);
                self.peers = Some(peers);
            }
            "--cluster-id" => self.cluster_id = Some(parsed(&value, invalid)?),
            "--data-dir" => self.data_dir = Some(PathBuf::from(&value)),
            "--wal-sync" => self.wal_sync = Some(parsed(&value, invalid)?),
            "--raft-tick-ms" => self.tick_ms = Some(parsed(&value, invalid)?),
            "--raft-election-ticks" => self.election_ticks = Some(parsed(&value, invalid)?),
            "--raft-heartbeat-ticks" => self.heartbeat_ticks = Some(parsed(&value, invalid)?),
            "--raft-snapshot-bytes" => self.snapshot_bytes = Some(parsed(&value, invalid)?),
            _ => unreachable!("{name} is in NAMES"),
        }
        if name != "--peers" {
            self.first.get_or_insert(name);
        }
        Ok(true)
    }

    /// The settings the options add up to, checked as far as they can be
    /// without the number of threads; `None` if the command line asks for
    /// no replication. `snapshot_dir` says whether `--snapshot-dir` was
    /// given, `hot_keys` what `--hot-keys` was given, if it was.
    pub fn finish(
        self,
        snapshot_dir: bool,
        hot_keys: Option<bool>,
    ) -> Result<Option<Settings>, String> {
        let Some(peers) = self.peers else {
            return match self.first {
                Some(option) => Err(format!(
                    "{option} is an option of a replicated server and needs --peers"
                )),
                None => Ok(None),
            };
        };
        if snapshot_dir {
            return Err(
                "--snapshot-dir cannot be used with --peers: a replicated server keeps its \
                 snapshots in --data-dir"
                    .to_owned(),
            );
        }
        if hot_keys == Some(true) {
            return Err(format!(
                "--hot-keys on cannot be used with --peers: {NO_HOT_KEYS}"
            ));
        }
        let settings = Settings {
            cluster_id: self.cluster_id.ok_or("--peers needs --cluster-id")?,
            node_id: self.node_id.ok_or("--peers needs --node-id")?,
            peers,
            data_dir: self.data_dir.ok_or("--peers needs --data-dir")?,
            wal_sync: self.wal_sync.unwrap_or_default(),
            tick: self
                .tick_ms
                .map_or(Settings::DEFAULT_TICK, Duration::from_millis),
            election_ticks: self
                .election_ticks
                .unwrap_or(Settings::DEFAULT_ELECTION_TICKS),
            heartbeat_ticks: self
                .heartbeat_ticks
                .unwrap_or(Settings::DEFAULT_HEARTBEAT_TICKS),
            snapshot_bytes: self.snapshot_bytes,
        };
        settings.validate()?;
        Ok(Some(settings))
    }
}

/// Why a replicated server cannot use its settings or its data directory.
#[derive(Debug)]
pub enum Error {
    /// An option has a value the server cannot run with. The message names
    /// the option and the value.
    Invalid(String),
    /// A file operation in the data directory failed.
    Io {
        /// What was being done, as in "cannot <action> <path>".
        action: &'static str,
        /// The file or directory.
        path: PathBuf,
        /// The failure.
        error: io::Error,
    },
    /// `node.meta` was written in a version of its format this server does
    /// not read.
    MetaVersion {
        /// The file.
        path: PathBuf,
        /// The version in the file.
        found: String,
    },
    /// `node.meta` is not what a server wrote.
    Damaged {
        /// The file.
        path: PathBuf,
        /// What is wrong with it.
        reason: String,
    },
    /// The data directory was written under other settings than the ones
    /// this server is started with.
    Mismatch {
        /// The `node.meta` of the directory.
        path: PathBuf,
        /// Every value that differs.
        differences: Vec<Difference>,
    },
}

/// One value of `node.meta` that is not the value the server is started
/// with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Difference {
    /// The option or the property, for example `--threads`.
    pub what: &'static str,
    /// The value in `node.meta`.
    pub stored: String,
    /// The value of this start.
    pub given: String,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(message) => f.write_str(message),
            Self::Io {
                action,
                path,
                error,
            } => write!(f, "cannot {action} {}: {error}", path.display()),
            Self::MetaVersion { path, found } => write!(
                f,
                "{} has format version {found}, this server reads version {META_VERSION}",
                path.display()
            ),
            Self::Damaged { path, reason } => write!(
                f,
                "{} is damaged: {reason} (the server does not start on a data directory it \
                 cannot identify)",
                path.display()
            ),
            Self::Mismatch { path, differences } => {
                write!(
                    f,
                    "the data directory was written with other settings ({}): ",
                    path.display()
                )?;
                for (index, difference) in differences.iter().enumerate() {
                    let Difference {
                        what,
                        stored,
                        given,
                    } = difference;
                    let separator = if index == 0 { "" } else { "; " };
                    write!(
                        f,
                        "{separator}{what} is {given} for this start and {stored} in the file"
                    )?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for Error {}

/// What `node.meta` records about the node a data directory belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeMeta {
    /// See [`Settings::cluster_id`].
    pub cluster_id: u64,
    /// See [`Settings::node_id`].
    pub node_id: u64,
    /// Number of threads of the server, and so of shards and of logs.
    pub threads: u32,
    /// The rule that assigns keys to shards
    /// ([`SHARD_LAYOUT`](crate::dispatch::SHARD_LAYOUT)).
    pub shard_layout: u64,
    /// Version of the format of the write-ahead log.
    pub log_format: u32,
    /// Version of the format of the entries in the log.
    pub entry_format: u32,
    /// Version of the format of the snapshot of a replicated shard.
    pub snapshot_format: u32,
    /// See [`Settings::peers`].
    pub peers: Vec<Peer>,
}

/// Whether [`NodeMeta::open`] found the data directory new.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opened {
    /// There was no `node.meta`: it was written.
    Created,
    /// `node.meta` was there and agrees with this start.
    Matched,
}

impl NodeMeta {
    /// What a server with these settings and `threads` threads records,
    /// with the layout and the format versions of this build.
    pub fn of(settings: &Settings, threads: usize) -> Self {
        let mut peers = settings.peers.clone();
        peers.sort_by_key(|peer| peer.id);
        Self {
            cluster_id: settings.cluster_id,
            node_id: settings.node_id,
            threads: u32::try_from(threads).unwrap_or(u32::MAX),
            shard_layout: SHARD_LAYOUT,
            log_format: wal::FORMAT_VERSION,
            entry_format: u32::from(entry::FORMAT_VERSION),
            snapshot_format: REPLICATED_FORMAT_VERSION,
            peers,
        }
    }

    /// The contents of the file.
    pub fn encode(&self) -> String {
        let mut text = format!(
            "{META_MAGIC} {META_VERSION}\n\
             cluster-id {}\n\
             node-id {}\n\
             threads {}\n\
             shard-layout {:016x}\n\
             log-format {}\n\
             entry-format {}\n\
             snapshot-format {}\n\
             peers {}\n",
            self.cluster_id,
            self.node_id,
            self.threads,
            self.shard_layout,
            self.log_format,
            self.entry_format,
            self.snapshot_format,
            self.peers.len()
        );
        for peer in &self.peers {
            text.push_str(&format!("peer {} {}\n", peer.id, peer.address()));
        }
        let checksum = xxh3_64(text.as_bytes());
        text.push_str(&format!("checksum {checksum:016x}\n"));
        text
    }

    /// Reads the contents of the file `path`; the path is only for the
    /// error.
    pub fn decode(bytes: &[u8], path: &Path) -> Result<Self, Error> {
        let damaged = |reason: String| Error::Damaged {
            path: path.to_owned(),
            reason,
        };
        let text = std::str::from_utf8(bytes).map_err(|_| damaged("it is not text".to_owned()))?;
        let first = text.lines().next().unwrap_or_default();
        match first.strip_prefix(META_MAGIC).map(str::trim_start) {
            None if text.is_empty() => return Err(damaged("it is empty".to_owned())),
            None => return Err(damaged("it does not begin as a node.meta file".to_owned())),
            Some(version) if version != META_VERSION.to_string() => {
                return Err(Error::MetaVersion {
                    path: path.to_owned(),
                    found: version.to_owned(),
                });
            }
            Some(_) => {}
        }
        let meta = Self::fields(text).map_err(damaged)?;
        // Whatever else differs from what this code writes: other spacing,
        // a number with leading zeros, bytes behind the checksum.
        if meta.encode() != text {
            return Err(damaged(
                "its contents are not in the form the server writes".to_owned(),
            ));
        }
        Ok(meta)
    }

    /// The fields of a file whose first line has been checked.
    fn fields(text: &str) -> Result<Self, String> {
        let body_len = text
            .trim_end_matches('\n')
            .rfind('\n')
            .map(|at| at + 1)
            .ok_or("it ends after its first line")?;
        let (body, last) = text.split_at(body_len);
        let checksum = last
            .strip_prefix("checksum ")
            .and_then(|value| u64::from_str_radix(value.trim_end_matches('\n'), 16).ok())
            .ok_or("it does not end with a checksum (it may be cut short)")?;
        let computed = xxh3_64(body.as_bytes());
        if checksum != computed {
            return Err(format!(
                "its checksum is {checksum:016x}, its contents have {computed:016x}"
            ));
        }

        let mut lines = body.lines().skip(1);
        let mut field = |name: &str| {
            lines
                .next()
                .and_then(|line| line.strip_prefix(name)?.strip_prefix(' '))
                .ok_or_else(|| format!("the field '{name}' is missing"))
        };
        fn number<T: FromStr>(name: &str, value: &str) -> Result<T, String> {
            value
                .parse()
                .map_err(|_| format!("the field '{name}' has the value '{value}'"))
        }
        let cluster_id = number("cluster-id", field("cluster-id")?)?;
        let node_id = number("node-id", field("node-id")?)?;
        let threads = number("threads", field("threads")?)?;
        let layout = field("shard-layout")?;
        let shard_layout = u64::from_str_radix(layout, 16)
            .map_err(|_| format!("the field 'shard-layout' has the value '{layout}'"))?;
        let log_format = number("log-format", field("log-format")?)?;
        let entry_format = number("entry-format", field("entry-format")?)?;
        let snapshot_format = number("snapshot-format", field("snapshot-format")?)?;
        let count: usize = number("peers", field("peers")?)?;
        let mut peers = Vec::new();
        for _ in 0..count {
            let peer = field("peer")?;
            let invalid = || format!("the field 'peer' has the value '{peer}'");
            let (id, address) = peer.split_once(' ').ok_or_else(invalid)?;
            let (host, port) = parse_address(address).map_err(|_| invalid())?;
            peers.push(Peer {
                id: id.parse().map_err(|_| invalid())?,
                host,
                port,
            });
        }
        if !peers.is_sorted_by(|a, b| a.id < b.id) {
            return Err("its peers are not in ascending order of their ids".to_owned());
        }
        Ok(Self {
            cluster_id,
            node_id,
            threads,
            shard_layout,
            log_format,
            entry_format,
            snapshot_format,
            peers,
        })
    }

    /// Every value in which the file's contents, `self`, differ from what
    /// the server is started with.
    pub fn differences(&self, given: &Self) -> Vec<Difference> {
        let mut differences = Vec::new();
        let mut compare = |what, stored: String, given: String| {
            if stored != given {
                differences.push(Difference {
                    what,
                    stored,
                    given,
                });
            }
        };
        compare(
            "--cluster-id",
            self.cluster_id.to_string(),
            given.cluster_id.to_string(),
        );
        compare(
            "--node-id",
            self.node_id.to_string(),
            given.node_id.to_string(),
        );
        compare(
            "--threads",
            self.threads.to_string(),
            given.threads.to_string(),
        );
        compare("--peers", peer_list(&self.peers), peer_list(&given.peers));
        compare(
            "the rule that assigns keys to shards",
            format!("{:016x}", self.shard_layout),
            format!("{:016x}", given.shard_layout),
        );
        compare(
            "the version of the log format",
            self.log_format.to_string(),
            given.log_format.to_string(),
        );
        compare(
            "the version of the log entry format",
            self.entry_format.to_string(),
            given.entry_format.to_string(),
        );
        compare(
            "the version of the snapshot format",
            self.snapshot_format.to_string(),
            given.snapshot_format.to_string(),
        );
        differences
    }

    /// Makes `dir` the data directory of the node `self` describes, or
    /// finds that it already is: creates the directory and writes
    /// `node.meta` if there is none, and otherwise compares the file with
    /// `self`.
    pub fn open(&self, dir: &Path) -> Result<Opened, Error> {
        let io = |action, path: &Path| {
            let path = path.to_owned();
            move |error| Error::Io {
                action,
                path,
                error,
            }
        };
        fs::create_dir_all(dir).map_err(io("create the data directory", dir))?;
        let path = dir.join(META_NAME);
        match fs::read(&path) {
            Ok(bytes) => {
                let stored = Self::decode(&bytes, &path)?;
                let differences = stored.differences(self);
                if differences.is_empty() {
                    Ok(Opened::Matched)
                } else {
                    Err(Error::Mismatch { path, differences })
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // A temporary file may be there, left by a server that died
                // before it renamed it; it is written anew.
                let tmp = dir.join(META_TMP_NAME);
                self.write_temporary(dir).map_err(io("write", &tmp))?;
                publish(dir).map_err(io("put in place", &path))?;
                Ok(Opened::Created)
            }
            Err(error) => Err(io("read", &path)(error)),
        }
    }

    /// First half of writing the file: its contents, synced, under the
    /// temporary name.
    fn write_temporary(&self, dir: &Path) -> io::Result<()> {
        let mut file = File::create(dir.join(META_TMP_NAME))?;
        file.write_all(self.encode().as_bytes())?;
        file.sync_all()
    }
}

/// Second half of writing the file: the rename, which is what makes the
/// directory this node's, and the sync that makes the rename last.
fn publish(dir: &Path) -> io::Result<()> {
    fs::rename(dir.join(META_TMP_NAME), dir.join(META_NAME))?;
    File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const PEERS: &str = "1=10.0.0.1:7000,2=10.0.0.2:7000,3=10.0.0.3:7000";

    fn parse(args: &[&str]) -> Result<Option<Settings>, String> {
        parse_beside(args, false, None)
    }

    /// Reads a command line of replication options the way the server's
    /// argument parser does, beside a `--snapshot-dir` or a `--hot-keys`.
    fn parse_beside(
        args: &[&str],
        snapshot_dir: bool,
        hot_keys: Option<bool>,
    ) -> Result<Option<Settings>, String> {
        let mut options = Options::default();
        let mut args = args.iter().map(|arg| (*arg).to_owned());
        while let Some(option) = args.next() {
            assert!(options.accept(&option, &mut args)?, "{option} not taken");
        }
        options.finish(snapshot_dir, hot_keys)
    }

    /// A valid command line with `more` behind it; a later option replaces
    /// an earlier one.
    fn with(more: &[&str]) -> Result<Option<Settings>, String> {
        let mut args = vec!["--node-id", "1", "--cluster-id", "7"];
        args.extend(["--data-dir", "/data", "--peers", PEERS]);
        args.extend(more);
        parse(&args)
    }

    fn settings() -> Settings {
        with(&[]).unwrap().unwrap()
    }

    #[track_caller]
    fn refused(result: Result<Option<Settings>, String>, parts: &[&str]) {
        let message = result.expect_err("the options are refused");
        for part in parts {
            assert!(message.contains(part), "'{part}' is not in: {message}");
        }
    }

    fn client(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    /// A directory of its own for one test, removed when dropped.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "shardcoredb-cluster-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn meta(&self) -> PathBuf {
            self.0.join(META_NAME)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn no_replication_options_mean_no_replication() {
        assert_eq!(parse(&[]), Ok(None));
        assert_eq!(parse_beside(&[], true, Some(true)), Ok(None));
        assert_eq!(parse_beside(&[], false, Some(false)), Ok(None));
    }

    #[test]
    fn other_options_are_left_to_the_caller() {
        let mut options = Options::default();
        let mut args = ["4".to_owned()].into_iter();
        assert_eq!(options.accept("--threads", &mut args), Ok(false));
        assert_eq!(options.accept("--peer", &mut args), Ok(false));
        assert_eq!(args.next().as_deref(), Some("4"), "no value was consumed");
        assert_eq!(options.finish(false, None), Ok(None));
    }

    #[test]
    fn the_defaults() {
        let settings = settings();
        assert_eq!(settings.cluster_id, 7);
        assert_eq!(settings.node_id, 1);
        assert_eq!(settings.data_dir, PathBuf::from("/data"));
        assert_eq!(settings.wal_sync, WalSync::Always);
        assert_eq!(settings.tick, Duration::from_millis(100));
        assert_eq!(settings.election_ticks, 10);
        assert_eq!(settings.heartbeat_ticks, 1);
        assert_eq!(settings.snapshot_bytes, None);
        assert_eq!(peer_list(&settings.peers), PEERS);
        assert_eq!(settings.this_node().unwrap().port, 7000);
        assert_eq!(settings.warning(), None);
    }

    #[test]
    fn every_option_is_read() {
        let settings = parse(&[
            "--peers",
            "3=c.example:7200,1=A.Example:7000,2=[::1]:7100",
            "--node-id",
            "2",
            "--cluster-id",
            "18446744073709551615",
            "--data-dir",
            "relative/dir",
            "--wal-sync",
            "interval:250",
            "--raft-tick-ms",
            "20",
            "--raft-election-ticks",
            "50",
            "--raft-heartbeat-ticks",
            "5",
            "--raft-snapshot-bytes",
            "1048576",
        ])
        .unwrap()
        .unwrap();
        assert_eq!(settings.cluster_id, u64::MAX);
        assert_eq!(settings.node_id, 2);
        assert_eq!(settings.data_dir, PathBuf::from("relative/dir"));
        assert_eq!(
            settings.wal_sync,
            WalSync::Interval(Duration::from_millis(250))
        );
        assert_eq!(settings.tick, Duration::from_millis(20));
        assert_eq!(settings.election_ticks, 50);
        assert_eq!(settings.heartbeat_ticks, 5);
        assert_eq!(settings.snapshot_bytes, Some(1_048_576));
        // By id, host names in lower case, an IPv6 address in brackets.
        assert_eq!(
            peer_list(&settings.peers),
            "1=a.example:7000,2=[::1]:7100,3=c.example:7200"
        );
        assert_eq!(
            settings.this_node(),
            Some(&Peer {
                id: 2,
                host: "::1".to_owned(),
                port: 7100
            })
        );
        assert_eq!(
            with(&["--wal-sync", "never"]).unwrap().unwrap().wal_sync,
            WalSync::Never
        );
        assert_eq!(
            with(&["--wal-sync", "always"]).unwrap().unwrap().wal_sync,
            WalSync::Always
        );
    }

    #[test]
    fn a_single_node_is_a_cluster() {
        let settings = with(&["--peers", "1=localhost:7000"]).unwrap().unwrap();
        assert_eq!(settings.peers.len(), 1);
        assert_eq!(settings.warning(), None);
    }

    #[test]
    fn an_option_without_its_value() {
        for name in Options::NAMES {
            refused(parse(&[name]), &[name, "needs a value"]);
        }
    }

    #[test]
    fn values_that_do_not_parse() {
        for (option, value) in [
            ("--node-id", "one"),
            ("--node-id", "-1"),
            ("--cluster-id", "seven"),
            ("--cluster-id", "18446744073709551616"),
            ("--wal-sync", "sometimes"),
            ("--wal-sync", "interval"),
            ("--wal-sync", "interval:"),
            ("--wal-sync", "interval:soon"),
            ("--wal-sync", "interval:0"),
            ("--wal-sync", "Always"),
            ("--raft-tick-ms", "fast"),
            ("--raft-election-ticks", "1.5"),
            ("--raft-heartbeat-ticks", "-1"),
            ("--raft-snapshot-bytes", "1GiB"),
        ] {
            refused(
                with(&[option, value]),
                &[option, &format!("invalid value '{value}'")],
            );
        }
    }

    #[test]
    fn peers_that_do_not_parse() {
        for (value, entry, reason) in [
            ("", "", "expected <id>=<host>:<port>"),
            ("1=a:7000,", "", "expected <id>=<host>:<port>"),
            ("a:7000", "a:7000", "expected <id>=<host>:<port>"),
            ("1=a:7000,b:7001", "b:7001", "expected <id>=<host>:<port>"),
            ("x=a:7000", "x=a:7000", "'x' is not a node id"),
            ("0=a:7000", "0=a:7000", "a node id must be at least 1"),
            ("1=a", "1=a", "'a' is not <host>:<port>"),
            ("1=a:", "1=a:", "'' is not a port"),
            ("1=a:http", "1=a:http", "'http' is not a port"),
            ("1=a:0", "1=a:0", "'0' is not a port"),
            ("1=a:65536", "1=a:65536", "'65536' is not a port"),
            ("1=:7000", "1=:7000", "'' is not a host"),
            ("1=a b:7000", "1=a b:7000", "'a b' is not a host"),
            ("1=a..b:7000", "1=a..b:7000", "'a..b' is not a host"),
            (
                "1=300.1.1.1:7000",
                "1=300.1.1.1:7000",
                "'300.1.1.1' is not a host",
            ),
            (
                "1=::1:7000",
                "1=::1:7000",
                "an IPv6 address goes in brackets",
            ),
            ("1=[::1:7000", "1=[::1:7000", "is not a host"),
            (
                "1=[fe80::x]:7000",
                "1=[fe80::x]:7000",
                "'fe80::x' is not an IPv6 address",
            ),
            (
                "1=[10.0.0.1]:7000",
                "1=[10.0.0.1]:7000",
                "is not an IPv6 address",
            ),
        ] {
            refused(
                with(&["--peers", value]),
                &[&format!("invalid value '{entry}' for --peers"), reason],
            );
        }
    }

    #[test]
    fn replication_options_need_peers() {
        for name in Options::NAMES {
            if name == "--peers" {
                continue;
            }
            let value = if name == "--wal-sync" { "never" } else { "5" };
            refused(parse(&[name, value]), &[name, "needs --peers"]);
        }
        // The first one is named.
        refused(
            parse(&["--cluster-id", "7", "--node-id", "1"]),
            &["--cluster-id is an option of a replicated server"],
        );
    }

    #[test]
    fn peers_need_the_node_the_cluster_and_the_directory() {
        let all = ["--node-id", "1", "--cluster-id", "7", "--data-dir", "/data"];
        for missing in ["--node-id", "--cluster-id", "--data-dir"] {
            let mut args = vec!["--peers", PEERS];
            for pair in all.chunks(2).filter(|pair| pair[0] != missing) {
                args.extend(pair);
            }
            refused(parse(&args), &[&format!("--peers needs {missing}")]);
        }
    }

    #[test]
    fn the_snapshot_directory_and_hot_keys_are_refused_with_peers() {
        let args = ["--node-id", "1", "--cluster-id", "7", "--data-dir", "/data"];
        let args = [&args[..], &["--peers", PEERS]].concat();
        refused(
            parse_beside(&args, true, None),
            &["--snapshot-dir cannot be used with --peers", "--data-dir"],
        );
        refused(
            parse_beside(&args, false, Some(true)),
            &[
                "--hot-keys on cannot be used with --peers",
                "hot keys are not available with replication",
            ],
        );
        assert!(parse_beside(&args, false, Some(false)).unwrap().is_some());
        assert!(parse_beside(&args, false, None).unwrap().is_some());
    }

    #[test]
    fn node_ids_are_at_least_one_and_unique() {
        refused(
            with(&["--node-id", "0"]),
            &["--node-id must be at least 1, not 0"],
        );
        refused(
            with(&["--peers", "1=a:7000,2=b:7000,1=c:7000"]),
            &["--peers names node 1 twice", "'1=a:7000'", "'1=c:7000'"],
        );
        // Not reachable from the command line, where the entry is refused
        // when it is read.
        let mut settings = settings();
        settings.peers[0].id = 0;
        let message = settings.validate().unwrap_err();
        assert!(
            message.contains("--peers: a node id must be at least 1"),
            "{message}"
        );
        settings.peers.clear();
        let message = settings.validate().unwrap_err();
        assert!(
            message.contains("--peers must name at least one node"),
            "{message}"
        );
    }

    #[test]
    fn this_node_is_one_of_the_peers() {
        refused(
            with(&["--node-id", "4"]),
            &["--node-id 4 is not one of the nodes of --peers", PEERS],
        );
    }

    #[test]
    fn the_timing_must_make_sense() {
        refused(
            with(&["--raft-tick-ms", "0"]),
            &["--raft-tick-ms must be at least 1, not 0"],
        );
        refused(
            with(&["--raft-heartbeat-ticks", "0"]),
            &["--raft-heartbeat-ticks must be at least 1, not 0"],
        );
        refused(
            with(&["--raft-election-ticks", "1"]),
            &["--raft-election-ticks (1) must be greater than --raft-heartbeat-ticks (1)"],
        );
        refused(
            with(&["--raft-heartbeat-ticks", "12"]),
            &["--raft-election-ticks (10) must be greater than --raft-heartbeat-ticks (12)"],
        );
        refused(
            with(&["--raft-election-ticks", "0"]),
            &["--raft-election-ticks (0) must be greater"],
        );
        assert!(with(&["--raft-election-ticks", "2"]).is_ok());
        refused(
            with(&["--raft-snapshot-bytes", "0"]),
            &["--raft-snapshot-bytes must be at least 1, not 0"],
        );
        let mut settings = settings();
        settings.wal_sync = WalSync::Interval(Duration::ZERO);
        let message = settings.validate().unwrap_err();
        assert!(message.contains("--wal-sync interval:0"), "{message}");
    }

    #[test]
    fn an_even_number_of_nodes_is_allowed_with_a_warning() {
        let two = with(&["--peers", "1=a:7000,2=b:7000"]).unwrap().unwrap();
        let warning = two.warning().unwrap();
        assert!(warning.contains("--peers names 2 nodes"), "{warning}");
        assert!(warning.contains("the loss of 0 nodes"), "{warning}");
        assert!(warning.contains("a cluster of 1 would"), "{warning}");
        let four = with(&["--peers", "1=a:7000,2=b:7000,3=c:7000,4=d:7000"]);
        let warning = four.unwrap().unwrap().warning().unwrap();
        assert!(warning.contains("--peers names 4 nodes"), "{warning}");
        assert!(warning.contains("the loss of 1 node,"), "{warning}");
        assert!(warning.contains("a cluster of 3 would"), "{warning}");
    }

    #[test]
    fn the_port_range_fits_in_the_port_numbers() {
        let settings = with(&["--peers", "1=a:65532,2=b:7000,3=c:7000"])
            .unwrap()
            .unwrap();
        assert_eq!(settings.validate_ports(4, client(6379)), Ok(()));
        let message = settings.validate_ports(5, client(6379)).unwrap_err();
        for part in ["--peers", "'1=a:65532'", "5 threads", "65532 to 65536"] {
            assert!(message.contains(part), "'{part}' is not in: {message}");
        }
        // Another node's range counts as much as this node's.
        let settings = with(&["--peers", "1=a:7000,2=b:65535,3=c:7000"]);
        let message = settings.unwrap().unwrap().validate_ports(2, client(6379));
        assert!(message.unwrap_err().contains("'2=b:65535'"));
    }

    #[test]
    fn the_client_port_is_not_a_peer_port_of_this_host() {
        let settings = settings();
        assert_eq!(settings.validate_ports(4, client(6999)), Ok(()));
        assert_eq!(settings.validate_ports(4, client(7004)), Ok(()));
        for port in [7000, 7003] {
            let message = settings.validate_ports(4, client(port)).unwrap_err();
            for part in [
                &format!("--port {port}"),
                "7000 to 7003",
                "'1=10.0.0.1:7000'",
                "4 threads",
            ] {
                assert!(message.contains(part), "'{part}' is not in: {message}");
            }
        }
        // With one thread the range is one port.
        assert_eq!(settings.validate_ports(1, client(7001)), Ok(()));

        // Another node on this node's host takes its ports from the same
        // machine; one on another host does not.
        let local = with(&["--peers", "1=localhost:7000,2=localhost:7100,3=other:7200"]);
        let local = local.unwrap().unwrap();
        let message = local.validate_ports(4, client(7102)).unwrap_err();
        assert!(message.contains("--port 7102"), "{message}");
        assert!(message.contains("'2=localhost:7100'"), "{message}");
        assert_eq!(local.validate_ports(4, client(7202)), Ok(()));

        // Port 0: the operating system picks the client port.
        assert_eq!(settings.validate_ports(4, client(0)), Ok(()));
    }

    #[test]
    fn the_port_ranges_of_one_host_do_not_overlap() {
        let settings = with(&["--peers", "1=localhost:7000,2=localhost:7002,3=other:7001"]);
        let settings = settings.unwrap().unwrap();
        assert_eq!(settings.validate_ports(2, client(6379)), Ok(()));
        let message = settings.validate_ports(3, client(6379)).unwrap_err();
        for part in [
            "'1=localhost:7000'",
            "'2=localhost:7002'",
            "7000 to 7002",
            "7002 to 7004",
        ] {
            assert!(message.contains(part), "'{part}' is not in: {message}");
        }
        // The same address twice overlaps with any number of threads.
        let same = with(&["--peers", "1=a:7000,2=a:7000"]).unwrap().unwrap();
        assert!(same.validate_ports(1, client(6379)).is_err());
    }

    #[test]
    fn prepare_checks_before_it_touches_the_directory() {
        let dir = TempDir::new();
        let mut settings = settings();
        settings.data_dir = dir.0.join("data");
        let error = settings.prepare(4, client(7001)).unwrap_err();
        assert!(matches!(error, Error::Invalid(_)), "{error}");
        settings.election_ticks = 1;
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(
            error.to_string().contains("--raft-election-ticks"),
            "{error}"
        );
        assert!(!settings.data_dir.exists());

        settings.election_ticks = 10;
        let meta = settings.prepare(4, client(6379)).unwrap();
        assert_eq!(meta, NodeMeta::of(&settings, 4));
        assert!(settings.data_dir.join(META_NAME).is_file());
    }

    #[test]
    fn the_file_holds_what_the_server_was_started_with() {
        let meta = NodeMeta::of(&settings(), 4);
        assert_eq!(meta.threads, 4);
        assert_eq!(meta.shard_layout, SHARD_LAYOUT);
        assert_eq!(meta.log_format, wal::FORMAT_VERSION);
        assert_eq!(meta.entry_format, u32::from(entry::FORMAT_VERSION));
        assert_eq!(meta.snapshot_format, REPLICATED_FORMAT_VERSION);
        let text = meta.encode();
        let expected = format!(
            "shardcoredb-node-meta 1\ncluster-id 7\nnode-id 1\nthreads 4\n\
             shard-layout {SHARD_LAYOUT:016x}\nlog-format 1\nentry-format 1\n\
             snapshot-format 2\npeers 3\npeer 1 10.0.0.1:7000\npeer 2 10.0.0.2:7000\n\
             peer 3 10.0.0.3:7000\nchecksum "
        );
        assert!(text.starts_with(&expected), "{text}");
        assert_eq!(text.len(), expected.len() + 17);
        assert_eq!(
            NodeMeta::decode(text.as_bytes(), Path::new("f")).unwrap(),
            meta
        );
    }

    #[test]
    fn the_file_round_trips() {
        let dir = TempDir::new();
        let data = dir.0.join("a").join("b");
        let settings = with(&[
            "--peers",
            "2=[fe80::1]:7100,1=node-1.example:7000,3=10.0.0.3:1",
        ]);
        let meta = NodeMeta::of(&settings.unwrap().unwrap(), 256);
        // The first start creates the directory and the file; the next ones
        // find it.
        assert_eq!(meta.open(&data).unwrap(), Opened::Created);
        assert!(!data.join(META_TMP_NAME).exists());
        let written = fs::read(data.join(META_NAME)).unwrap();
        assert_eq!(written, meta.encode().as_bytes());
        assert_eq!(NodeMeta::decode(&written, Path::new("f")).unwrap(), meta);
        assert_eq!(meta.open(&data).unwrap(), Opened::Matched);
        assert_eq!(meta.open(&data).unwrap(), Opened::Matched);
        assert_eq!(fs::read(data.join(META_NAME)).unwrap(), written);
    }

    /// Opens a directory written by `settings()` with 4 threads as `given`
    /// and returns the differences found.
    fn mismatch(given: &NodeMeta) -> Vec<Difference> {
        let dir = TempDir::new();
        NodeMeta::of(&settings(), 4).open(&dir.0).unwrap();
        let before = fs::read(dir.meta()).unwrap();
        let error = given.open(&dir.0).unwrap_err();
        assert_eq!(fs::read(dir.meta()).unwrap(), before, "the file is kept");
        let message = error.to_string();
        let Error::Mismatch { path, differences } = error else {
            panic!("not a mismatch: {message}");
        };
        assert_eq!(path, dir.meta());
        for difference in &differences {
            let Difference {
                what,
                stored,
                given,
            } = difference;
            let part = format!("{what} is {given} for this start and {stored} in the file");
            assert!(message.contains(&part), "'{part}' is not in: {message}");
        }
        differences
    }

    fn difference(what: &'static str, stored: &str, given: &str) -> Difference {
        Difference {
            what,
            stored: stored.to_owned(),
            given: given.to_owned(),
        }
    }

    #[test]
    fn every_difference_from_the_command_line_is_named() {
        let of = |more: &[&str], threads| NodeMeta::of(&with(more).unwrap().unwrap(), threads);
        assert_eq!(
            mismatch(&of(&["--cluster-id", "8"], 4)),
            [difference("--cluster-id", "7", "8")]
        );
        assert_eq!(
            mismatch(&of(&["--node-id", "2"], 4)),
            [difference("--node-id", "1", "2")]
        );
        assert_eq!(mismatch(&of(&[], 8)), [difference("--threads", "4", "8")]);
        // A node more, a node fewer, another host, another port, another id.
        for peers in [
            "1=10.0.0.1:7000,2=10.0.0.2:7000,3=10.0.0.3:7000,4=10.0.0.4:7000,5=10.0.0.5:7000",
            "1=10.0.0.1:7000",
            "1=10.0.0.1:7000,2=10.0.0.2:7000,3=10.0.0.9:7000",
            "1=10.0.0.1:7001,2=10.0.0.2:7000,3=10.0.0.3:7000",
            "1=10.0.0.1:7000,2=10.0.0.2:7000,4=10.0.0.3:7000",
        ] {
            assert_eq!(
                mismatch(&of(&["--peers", peers], 4)),
                [difference("--peers", PEERS, peers)]
            );
        }
        // The order on the command line is not a difference.
        let reordered = "3=10.0.0.3:7000,1=10.0.0.1:7000,2=10.0.0.2:7000";
        let dir = TempDir::new();
        of(&[], 4).open(&dir.0).unwrap();
        assert_eq!(
            of(&["--peers", reordered], 4).open(&dir.0).unwrap(),
            Opened::Matched
        );
        // Nor is anything that is not recorded.
        let timing = of(
            &[
                "--wal-sync",
                "never",
                "--raft-tick-ms",
                "5",
                "--data-dir",
                "x",
            ],
            4,
        );
        assert_eq!(timing.open(&dir.0).unwrap(), Opened::Matched);

        let mut build = of(&[], 4);
        build.shard_layout = 0x1234;
        assert_eq!(
            mismatch(&build),
            [difference(
                "the rule that assigns keys to shards",
                &format!("{SHARD_LAYOUT:016x}"),
                "0000000000001234"
            )]
        );
        let mut build = of(&[], 4);
        build.log_format = 9;
        assert_eq!(
            mismatch(&build),
            [difference("the version of the log format", "1", "9")]
        );
        let mut build = of(&[], 4);
        build.entry_format = 9;
        assert_eq!(
            mismatch(&build),
            [difference("the version of the log entry format", "1", "9")]
        );
        let mut build = of(&[], 4);
        build.snapshot_format = 9;
        assert_eq!(
            mismatch(&build),
            [difference("the version of the snapshot format", "2", "9")]
        );

        // Several at once are all named.
        let mut all = of(
            &["--cluster-id", "8", "--node-id", "3", "--peers", "3=c:1"],
            2,
        );
        (
            all.shard_layout,
            all.log_format,
            all.entry_format,
            all.snapshot_format,
        ) = (1, 2, 3, 4);
        let names: Vec<_> = mismatch(&all).iter().map(|found| found.what).collect();
        assert_eq!(
            names,
            [
                "--cluster-id",
                "--node-id",
                "--threads",
                "--peers",
                "the rule that assigns keys to shards",
                "the version of the log format",
                "the version of the log entry format",
                "the version of the snapshot format",
            ]
        );
    }

    #[track_caller]
    fn damaged(contents: &[u8], reason: &str) {
        let dir = TempDir::new();
        fs::write(dir.meta(), contents).unwrap();
        let error = NodeMeta::of(&settings(), 4).open(&dir.0).unwrap_err();
        let message = error.to_string();
        assert!(matches!(error, Error::Damaged { .. }), "{message}");
        assert!(
            message.contains(&dir.meta().display().to_string()),
            "{message}"
        );
        assert!(message.contains("is damaged"), "{message}");
        assert!(message.contains(reason), "'{reason}' is not in: {message}");
        assert_eq!(fs::read(dir.meta()).unwrap(), contents, "the file is kept");
    }

    /// `text` with a checksum that fits it.
    fn sealed(text: &str) -> String {
        format!("{text}checksum {:016x}\n", xxh3_64(text.as_bytes()))
    }

    #[test]
    fn a_damaged_file_refuses_the_start() {
        let good = NodeMeta::of(&settings(), 4).encode();
        let body = &good[..good.rfind("checksum").unwrap()];
        assert_eq!(sealed(body), good);

        damaged(b"", "it is empty");
        damaged(b"\xff\xfe", "it is not text");
        damaged(b"something else\n", "does not begin as a node.meta file");
        damaged(b"shardcoredb-node-meta 1\n", "it ends after its first line");
        damaged(b"shardcoredb-node-meta 1", "it ends after its first line");

        // Every byte, changed: never accepted, whatever the reason given.
        for at in 0..good.len() {
            let mut bytes = good.clone().into_bytes();
            bytes[at] ^= 1;
            let dir = TempDir::new();
            fs::write(dir.meta(), &bytes).unwrap();
            let error = NodeMeta::of(&settings(), 4).open(&dir.0).unwrap_err();
            assert!(
                matches!(error, Error::Damaged { .. } | Error::MetaVersion { .. }),
                "byte {at}: {error}"
            );
        }
        // Cut short anywhere.
        for len in 0..good.len() {
            let dir = TempDir::new();
            fs::write(dir.meta(), &good[..len]).unwrap();
            let error = NodeMeta::of(&settings(), 4).open(&dir.0).unwrap_err();
            assert!(
                matches!(error, Error::Damaged { .. } | Error::MetaVersion { .. }),
                "length {len}: {error}"
            );
        }

        let changed = good.replace("threads 4", "threads 8");
        damaged(changed.as_bytes(), "its checksum is");
        damaged(body.as_bytes(), "does not end with a checksum");
        damaged(
            format!("{good}\n").as_bytes(),
            "not in the form the server writes",
        );
        damaged(
            format!("{good}x").as_bytes(),
            "does not end with a checksum",
        );

        // With a checksum that fits, the contents still have to be exact.
        let field = |from: &str, to: &str| sealed(&body.replace(from, to));
        damaged(
            field("node-id 1\n", "").as_bytes(),
            "the field 'node-id' is missing",
        );
        damaged(
            field("threads 4", "threads four").as_bytes(),
            "the field 'threads' has the value 'four'",
        );
        damaged(
            field("shard-layout ", "shard-layout x").as_bytes(),
            "the field 'shard-layout' has the value 'x",
        );
        damaged(
            field("peers 3", "peers 4").as_bytes(),
            "the field 'peer' is missing",
        );
        damaged(
            field("peer 2 10.0.0.2:7000", "peer 2 10.0.0.2").as_bytes(),
            "the field 'peer' has the value '2 10.0.0.2'",
        );
        damaged(
            field("peers 3", "peers 2").as_bytes(),
            "not in the form the server writes",
        );
        damaged(
            field("threads 4", "threads 04").as_bytes(),
            "not in the form the server writes",
        );
        damaged(
            field(
                "peer 1 10.0.0.1:7000\npeer 2 10.0.0.2:7000",
                "peer 2 10.0.0.2:7000\npeer 1 10.0.0.1:7000",
            )
            .as_bytes(),
            "its peers are not in ascending order of their ids",
        );
        damaged(
            field("peer 2 10.0.0.2:7000", "peer 1 10.0.0.2:7000").as_bytes(),
            "its peers are not in ascending order of their ids",
        );
    }

    #[test]
    fn a_file_of_another_version_is_not_read() {
        let dir = TempDir::new();
        fs::write(
            dir.meta(),
            sealed("shardcoredb-node-meta 2\ncluster-id 7\n"),
        )
        .unwrap();
        let error = NodeMeta::of(&settings(), 4).open(&dir.0).unwrap_err();
        let message = error.to_string();
        assert!(matches!(error, Error::MetaVersion { .. }), "{message}");
        assert!(
            message.contains("has format version 2, this server reads version 1"),
            "{message}"
        );
    }

    #[test]
    fn a_crash_before_the_rename_leaves_a_first_start() {
        let meta = NodeMeta::of(&settings(), 4);

        // The temporary file is complete, the server died before renaming.
        let dir = TempDir::new();
        meta.write_temporary(&dir.0).unwrap();
        assert!(dir.0.join(META_TMP_NAME).is_file());
        assert!(!dir.meta().exists());
        assert_eq!(meta.open(&dir.0).unwrap(), Opened::Created);
        assert!(!dir.0.join(META_TMP_NAME).exists());
        assert_eq!(fs::read(dir.meta()).unwrap(), meta.encode().as_bytes());
        assert_eq!(meta.open(&dir.0).unwrap(), Opened::Matched);

        // The directory is not this node's until the rename: a start with
        // other settings takes it.
        let dir = TempDir::new();
        meta.write_temporary(&dir.0).unwrap();
        let other = NodeMeta::of(&settings(), 8);
        assert_eq!(other.open(&dir.0).unwrap(), Opened::Created);
        assert_eq!(fs::read(dir.meta()).unwrap(), other.encode().as_bytes());
        assert!(matches!(meta.open(&dir.0), Err(Error::Mismatch { .. })));

        // The temporary file is cut short or empty.
        for len in [0, 10] {
            let dir = TempDir::new();
            fs::write(dir.0.join(META_TMP_NAME), &meta.encode()[..len]).unwrap();
            assert_eq!(meta.open(&dir.0).unwrap(), Opened::Created);
            assert_eq!(fs::read(dir.meta()).unwrap(), meta.encode().as_bytes());
            assert!(!dir.0.join(META_TMP_NAME).exists());
        }
    }

    #[test]
    fn a_directory_that_cannot_be_used_is_an_error() {
        let dir = TempDir::new();
        let file = dir.0.join("file");
        fs::write(&file, b"").unwrap();
        let meta = NodeMeta::of(&settings(), 4);
        let error = meta.open(&file).unwrap_err();
        assert!(
            error.to_string().starts_with(&format!(
                "cannot create the data directory {}",
                file.display()
            )),
            "{error}"
        );
        // `node.meta` is there but is not a file.
        fs::create_dir(dir.meta()).unwrap();
        let error = meta.open(&dir.0).unwrap_err();
        assert!(matches!(error, Error::Io { action: "read", .. }), "{error}");
    }
}
