//! The settings of a replicated server, and the file that ties a data
//! directory to them.
//!
//! A server replicates when it is started with `--peers`. This module holds
//! what such a server is told on the command line ([`Settings`]), the checks
//! that make a set of options usable ([`Options::finish`],
//! [`Settings::validate`], [`Settings::validate_ports`]), and `node.meta`,
//! the file in the data directory that records which node the directory
//! belongs to (`NodeMeta`, in the submodule `meta`).
//!
//! # A directory without `node.meta`
//!
//! A node of a cluster must come back with the log it had: the others count on what it acknowledged and on whom it voted for.
//! A directory that has no `node.meta` holds none of that, so a node starts
//! on one only when it is told why there is none: this is the first start
//! of a new cluster ([`ClusterState::New`], `--cluster-state new`), or the
//! node joins a cluster that exists, under an id that was never used in it
//! ([`ClusterState::Join`], `--cluster-state join`). Neither is taken on a
//! directory that is already a node's. A node that is alone in `--peers` is
//! told so as well: its cluster may have grown since, and then it is not
//! alone. Having lost its directory, it would begin another cluster and
//! answer writes that the one it is of never has.
//!
//! # `--peers` after the first start
//!
//! The members of a cluster change, and a node keeps them in its data
//! directory: in the snapshots and logs of its shards, and, for the
//! addresses to begin with at a start, in `node.meta`. So only the first
//! start takes the members from `--peers`. At every later start the list
//! is a hint: it must still name this node, the node id, the cluster id
//! and the number of threads must still be those of the directory, and a
//! list that is not the members the directory knows is said
//! ([`Claim::warnings`]) and then used for one thing, the addresses of
//! nodes the directory does not know of. A start script written before
//! the members changed keeps working.
//!
//! # Where a node listens, and where it is reached
//!
//! `--peers` names every node with the address at which the others reach
//! it, and a node listens there for them unless it is told otherwise: on
//! the address of `--bind`, at the port of its own entry. A node that is
//! reached through something else (a proxy, a port that a container
//! publishes under another number, an address that is not one of the
//! machine's) listens elsewhere, and says where with `--peer-listen`
//! ([`Settings::peer_listen`]). That address is the node's own business:
//! no other node is told it, it is not recorded in `node.meta`, and it may
//! be another one at every start.
//!
//! Without the `replication` feature of this crate only the options and
//! their checks are compiled: `node.meta` records format versions that the
//! replication crate defines, and a server built without that crate
//! refuses to start with `--peers`.
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

#[cfg(feature = "replication")]
mod lock;
#[cfg(feature = "replication")]
pub use lock::DirLock;
#[cfg(feature = "replication")]
pub(crate) mod logs;
#[cfg(feature = "replication")]
mod meta;
#[cfg(feature = "replication")]
pub use meta::{
    CatchingUp, Claim, NodeMeta, Opened, Roster, discard_first_start, peers_of, table_of,
};
#[cfg(feature = "replication")]
pub mod names;
#[cfg(feature = "replication")]
pub mod reach;
#[cfg(feature = "replication")]
mod status;
#[cfg(feature = "replication")]
pub use status::{FoundingStatus, MemberFigures, NodeStatus, ShardFigures, ShardMembers};

/// Name of the file in the data directory.
pub const META_NAME: &str = "node.meta";
/// Name the file is written under before it is renamed.
pub const META_TMP_NAME: &str = "node.meta.tmp";
/// Version of the format of `node.meta` itself. A file of version 1, which
/// has the members the node was started with and nothing of what became of
/// them, and one of version 2, which says nothing of how the cluster was
/// founded, are read and written anew in this version.
pub const META_VERSION: u32 = 4;
/// Name of the file in the data directory that a running server holds a
/// lock on.
pub const LOCK_NAME: &str = "LOCK";

/// What a build without the `replication` feature says to `--peers`.
pub const NOT_BUILT: &str = "this build of the server has no replication and cannot be started \
     with --peers: build it with the feature 'replication' (cargo build -p shardcoredb \
     --features replication)";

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
    pub fn address(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    /// Node `id` at `address`, which is `<host>:<port>` as
    /// [`address`](Self::address) writes it.
    pub fn at(id: u64, address: &str) -> Result<Self, String> {
        let (host, port) = parse_address(address)?;
        Ok(Self { id, host, port })
    }

    /// Parses `<id>=<host>:<port>`.
    fn parse(entry: &str) -> Result<Self, String> {
        let (id, address) = entry.split_once('=').ok_or("expected <id>=<host>:<port>")?;
        let id = match id.parse::<u64>() {
            Ok(0) => return Err("a node id must be at least 1".to_owned()),
            // An id is above every id before it: after the last there is,
            // no node could be added.
            Ok(u64::MAX) => return Err(format!("a node id must be below {}", u64::MAX)),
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

/// Parses the value of `--peer-listen`: `<address>:<port>`, the address
/// one of the machine's, or all of them (`0.0.0.0`, `[::]`).
fn parse_listen(value: &str) -> Result<SocketAddr, String> {
    let (host, port) = parse_address(value)?;
    let ip = host.parse::<IpAddr>().map_err(|_| {
        format!(
            "'{host}' is not an address to listen on: give an IP address of this machine (an \
             IPv6 address in brackets), or 0.0.0.0 or [::] for all of them"
        )
    })?;
    Ok(SocketAddr::new(ip, port))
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

/// What the operator says the cluster is (`--cluster-state`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ClusterState {
    /// The cluster exists, and this node is started again: its data
    /// directory has to be the one it had.
    #[default]
    Existing,
    /// The cluster is started for the first time: the data directory of
    /// this node is new.
    New,
    /// The cluster exists and this node is new to it: its data directory
    /// is empty or missing, it has no members and no log, and it waits to
    /// be added and to be sent what the members have.
    Join,
}

impl FromStr for ClusterState {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, ()> {
        match value {
            "existing" => Ok(Self::Existing),
            "new" => Ok(Self::New),
            "join" => Ok(Self::Join),
            _ => Err(()),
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
    /// What `--peers` names, by ascending id, this node included: every
    /// node of the cluster at the first start of a new cluster; members to
    /// reach for a node that joins; and at any later start a hint, see the
    /// [module](self).
    pub peers: Vec<Peer>,
    /// Where this node listens for the others, if not where they reach
    /// it (`--peer-listen`): thread `i` listens on this address at this
    /// port plus `i`. `None`: on the address the clients connect to, at
    /// the port of the node's entry in [`peers`](Self::peers). See *Where
    /// a node listens* in the [module](self) documentation.
    pub peer_listen: Option<SocketAddr>,
    /// Directory of the logs, the snapshots and `node.meta`
    /// (`--data-dir`). Created if it does not exist.
    pub data_dir: PathBuf,
    /// `--cluster-state`.
    pub cluster_state: ClusterState,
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

    /// Where thread 0 of this node listens for the other nodes, on a
    /// server whose clients connect to the address `bind`; thread `i`
    /// listens at the same address, `i` ports on. `None` if
    /// [`peers`](Self::peers) does not name this node.
    pub fn listens_at(&self, bind: IpAddr) -> Option<SocketAddr> {
        let announced = || Some(SocketAddr::new(bind, self.this_node()?.port));
        self.peer_listen.or_else(announced)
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
        if self.cluster_state == ClusterState::Join && self.peers.len() == 1 {
            return Err(format!(
                "--cluster-state join: --peers names node {} alone. A node that joins a \
                 cluster is told at least one member to reach, besides itself",
                self.node_id
            ));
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
    ///
    /// The ports of `--peer-listen` are checked in the same way: against
    /// the client port where the two addresses can be the same one, and
    /// against the ranges of the other nodes that `--peers` names at the
    /// address it listens on. This node's own entry in `--peers` is not
    /// among them: what listens there, if it is not this node, passes
    /// what it gets on to it.
    pub fn validate_ports(&self, threads: usize, client: SocketAddr) -> Result<(), String> {
        let last = |peer: &Peer| peer.port as usize + threads - 1;
        if let Some(listen) = self.peer_listen {
            let (first, end) = (listen.port() as usize, listen.port() as usize + threads - 1);
            if end > u16::MAX as usize {
                return Err(format!(
                    "--peer-listen: '{listen}' with {threads} threads needs the ports {first} \
                     to {end}, and the highest port is 65535"
                ));
            }
            let same_address = listen.ip() == client.ip()
                || listen.ip().is_unspecified()
                || client.ip().is_unspecified();
            if same_address && client.port() != 0 && (first..=end).contains(&client.port().into()) {
                return Err(format!(
                    "--port {} is one of the ports {first} to {end} that --peer-listen \
                     '{listen}' takes with {threads} threads",
                    client.port()
                ));
            }
            let host = listen.ip().to_string();
            let overlapping = self.peers.iter().find(|peer| {
                peer.id != self.node_id
                    && peer.host == host
                    && peer.port as usize <= end
                    && first <= last(peer)
            });
            if let Some(other) = overlapping {
                return Err(format!(
                    "--peer-listen: '{listen}' and '{other}' of --peers are the same address \
                     and, with {threads} threads, their port ranges {first} to {end} and {} to \
                     {} overlap",
                    other.port,
                    last(other)
                ));
            }
        }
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
        // A node that joins names members to reach, not the cluster.
        (nodes.is_multiple_of(2) && self.cluster_state != ClusterState::Join).then(|| {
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
    peer_listen: Option<SocketAddr>,
    cluster_id: Option<u64>,
    data_dir: Option<PathBuf>,
    cluster_state: Option<ClusterState>,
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
    pub const NAMES: [&'static str; 11] = [
        "--node-id",
        "--peers",
        "--peer-listen",
        "--cluster-id",
        "--data-dir",
        "--cluster-state",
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
            "--peer-listen" => {
                let listen = parse_listen(&value)
                    .map_err(|reason| format!("invalid value '{value}' for {name}: {reason}"))?;
                self.peer_listen = Some(listen);
            }
            "--cluster-id" => self.cluster_id = Some(parsed(&value, invalid)?),
            "--data-dir" => self.data_dir = Some(PathBuf::from(&value)),
            "--cluster-state" => self.cluster_state = Some(parsed(&value, invalid)?),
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
            peer_listen: self.peer_listen,
            data_dir: self.data_dir.ok_or("--peers needs --data-dir")?,
            cluster_state: self.cluster_state.unwrap_or_default(),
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
    /// The data directory has no `node.meta`, and the node is one of
    /// several that was not told that their cluster is new.
    NoMeta {
        /// The data directory.
        path: PathBuf,
        /// What is there in its place.
        found: Found,
    },
    /// The node was told that its cluster is new, and its data directory
    /// is a node's already.
    NotNew {
        /// The data directory.
        path: PathBuf,
        /// What says so: `node.meta`, or the directory of a shard.
        holds: String,
    },
    /// The cluster of the data directory is not founded yet, and the node
    /// is started with other nodes than it is to be founded with.
    Unfounded {
        /// The data directory.
        path: PathBuf,
        /// The nodes it was started with first.
        stored: Vec<Peer>,
        /// The nodes of this start.
        given: Vec<Peer>,
    },
    /// The node was told that it joins a cluster, and its data directory
    /// is not empty.
    NotEmpty {
        /// The data directory.
        path: PathBuf,
        /// What is in it.
        holds: String,
    },
    /// The logs of some shards are gone, or are not those that were there.
    ShardsLost {
        /// The data directory.
        path: PathBuf,
        /// What is missing, a sentence for each of those shards.
        missing: Vec<String>,
        /// `node.meta` is of an earlier version of the server, whose first
        /// start may have been ended before it had begun every log.
        earlier: bool,
    },
    /// The data directory is that of a node that was removed from its
    /// cluster.
    Removed {
        /// The node.
        node: u64,
        /// Its cluster.
        cluster: u64,
        /// The ids of the members as the directory last knew them.
        members: Vec<u64>,
    },
    /// Another server runs on the data directory.
    Locked {
        /// The lock file.
        path: PathBuf,
        /// What that server wrote into it: its process id.
        holder: String,
    },
}

/// What a start found where it looked for the `node.meta` of a data
/// directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Found {
    /// No directory.
    Missing,
    /// A directory with nothing in it but, at most, the lock file.
    Empty,
    /// A directory with files, none of them `node.meta`.
    Other,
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
                "{} has format version {found}, this server reads the versions 1 to {META_VERSION}",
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
            Self::NoMeta { path, found } => write!(
                f,
                "the data directory {} {}. A node of a cluster starts on such a directory only \
                 at the first start of a new cluster, which it has to be told: start every \
                 node of a new cluster with --cluster-state new. If this node was part of its \
                 cluster before and has lost its data, it cannot rejoin under its id, because \
                 the others count on what it had acknowledged and voted for. Do not start it \
                 with --cluster-state new: where no other node can tell it that the cluster \
                 exists, it begins another one, and the writes it then answers are lost. That \
                 goes for a node that is alone in --peers too, if nodes were added since. \
                 Replace it: start a new node under an id the cluster never had with --cluster-state \
                 join, add and promote it with MEMBER ADD and MEMBER PROMOTE on the node that \
                 leads, and take the lost one out with MEMBER REMOVE",
                path.display(),
                match found {
                    Found::Missing => "does not exist",
                    Found::Empty => "is empty",
                    Found::Other => "has no node.meta: it is not the directory of a node",
                }
            ),
            Self::NotNew { path, holds } => write!(
                f,
                "--cluster-state new is for the first start of a new cluster, and the data \
                 directory {} is a node's already: it holds {holds}. Start the node without \
                 --cluster-state new; to start a new cluster, give it a directory of its own",
                path.display()
            ),
            Self::Unfounded {
                path,
                stored,
                given,
            } => write!(
                f,
                "the cluster of this node is not founded yet: that needs every node that its \
                 first start named in --peers, and these were {} ({}). This start names {}. \
                 Start the node with the --peers it had; or, to found the cluster with other \
                 nodes, stop every node of it, empty the data directory of each, and start \
                 all of them with the same new --peers and --cluster-state new. Nothing is \
                 lost by that: no node has taken a write before the cluster is founded",
                peer_list(stored),
                path.display(),
                peer_list(given),
            ),
            Self::NotEmpty { path, holds } => write!(
                f,
                "--cluster-state join is for a node that is new to its cluster and has nothing \
                 yet, and the data directory {} holds {holds}. A node that has started before \
                 is started without --cluster-state join; a node that joins anew does so \
                 under an id that was never used in the cluster, with a directory of its own",
                path.display()
            ),
            Self::ShardsLost {
                path,
                missing,
                earlier,
            } => write!(
                f,
                "the data directory {} has lost what it held of its shards: {}. No shard was \
                 opened. If the files were moved or mixed up, put them back as they were when \
                 the server last stopped, all from this node and that moment. If they are \
                 gone, the node cannot rejoin its cluster under its id, because the others \
                 count on what it had acknowledged and voted for. Replace it: start a new node \
                 under an id the cluster never had with --cluster-state join, add and promote \
                 it with MEMBER ADD and MEMBER PROMOTE on the node that leads, and take this \
                 one out with MEMBER REMOVE{}",
                path.display(),
                missing.join("; "),
                match earlier {
                    true =>
                        ". There is one other case: node.meta was written by an earlier version \
                         of the server, and if that server was ended during the very first start \
                         of this node, before it said where it listens, it had not begun every \
                         log yet. Such a node has answered nothing: empty the directory and give \
                         the command of its first start again",
                    false => "",
                },
            ),
            Self::Removed {
                node,
                cluster,
                members,
            } => write!(f, "{}", removed_message(*node, *cluster, Some(members))),
            Self::Locked { path, holder } => write!(
                f,
                "the data directory is in use by another server{}: it holds the lock on {}. \
                 Two servers must never run on one data directory",
                if holder.is_empty() {
                    String::new()
                } else {
                    format!(" (process {holder})")
                },
                path.display()
            ),
        }
    }
}

impl std::error::Error for Error {}

/// Names a place for the tests that end the server at one (`killpoint`,
/// Linux only).
#[cfg(feature = "replication")]
pub(crate) fn place(name: &str) {
    #[cfg(target_os = "linux")]
    crate::killpoint::reached(name);
    #[cfg(not(target_os = "linux"))]
    let _ = name;
}

/// A random number, for what has to differ from one start of a node to
/// the next. Its source is what the standard library seeds its hash maps
/// from: the operating system.
#[cfg(feature = "replication")]
pub fn random() -> u64 {
    use std::hash::{BuildHasher as _, Hasher as _, RandomState};
    RandomState::new().build_hasher().finish()
}

/// What a node says when it finds that it is no longer a member of its
/// cluster, with the ids of the members if it knows them.
pub fn removed_message(node: u64, cluster: u64, members: Option<&[u64]>) -> String {
    let members = members.map_or_else(String::new, |members| {
        let ids: Vec<String> = members.iter().map(u64::to_string).collect();
        format!(" (members: {})", ids.join(", "))
    });
    format!(
        "node {node} is no longer a member of cluster {cluster}: it was removed{members}. The \
         server stops; its data directory is of no further use"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) const PEERS: &str = "1=10.0.0.1:7000,2=10.0.0.2:7000,3=10.0.0.3:7000";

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
    pub(super) fn with(more: &[&str]) -> Result<Option<Settings>, String> {
        let mut args = vec!["--node-id", "1", "--cluster-id", "7"];
        args.extend(["--data-dir", "/data", "--peers", PEERS]);
        args.extend(more);
        parse(&args)
    }

    pub(super) fn settings() -> Settings {
        with(&[]).unwrap().unwrap()
    }

    #[track_caller]
    fn refused(result: Result<Option<Settings>, String>, parts: &[&str]) {
        let message = result.expect_err("the options are refused");
        for part in parts {
            assert!(message.contains(part), "'{part}' is not in: {message}");
        }
    }

    pub(super) fn client(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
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
        assert_eq!(settings.peer_listen, None);
        assert_eq!(settings.warning(), None);
    }

    #[test]
    fn a_node_listens_where_it_is_reached_unless_it_is_told_otherwise() {
        let bind = IpAddr::from([127, 0, 0, 1]);
        let settings = settings();
        assert_eq!(settings.listens_at(bind), Some(SocketAddr::new(bind, 7000)));
        for (value, listen) in [
            ("10.0.0.9:7500", "10.0.0.9:7500"),
            ("0.0.0.0:7000", "0.0.0.0:7000"),
            ("[::]:7000", "[::]:7000"),
            ("[::1]:65535", "[::1]:65535"),
        ] {
            let settings = with(&["--peer-listen", value]).unwrap().unwrap();
            let listen: SocketAddr = listen.parse().unwrap();
            assert_eq!(settings.peer_listen, Some(listen), "{value}");
            assert_eq!(settings.listens_at(bind), Some(listen), "{value}");
            // It is this node's own business: the nodes are who they were.
            assert_eq!(peer_list(&settings.peers), PEERS);
        }
        // A later one replaces an earlier one.
        let twice = with(&["--peer-listen", "0.0.0.0:1", "--peer-listen", "0.0.0.0:2"]);
        let twice = twice.unwrap().unwrap().peer_listen.unwrap();
        assert_eq!(twice.port(), 2);
    }

    #[test]
    fn a_listening_address_that_does_not_parse() {
        for (value, reason) in [
            ("", "'' is not <host>:<port>"),
            ("7000", "'7000' is not <host>:<port>"),
            ("0.0.0.0", "'0.0.0.0' is not <host>:<port>"),
            ("0.0.0.0:", "'' is not a port"),
            ("0.0.0.0:0", "'0' is not a port"),
            ("0.0.0.0:65536", "'65536' is not a port"),
            ("::1:7000", "an IPv6 address goes in brackets"),
            ("[::1:7000", "is not a host"),
            (
                "localhost:7000",
                "'localhost' is not an address to listen on",
            ),
            ("node-1.example:7000", "is not an address to listen on"),
            ("1=10.0.0.1:7000", "is not a host"),
        ] {
            refused(
                with(&["--peer-listen", value]),
                &[
                    &format!("invalid value '{value}' for --peer-listen"),
                    reason,
                ],
            );
        }
        let mut options = Options::default();
        let message = options.accept("--peer-listen", &mut std::iter::empty());
        assert_eq!(message, Err("--peer-listen needs a value".to_owned()));
    }

    #[test]
    fn the_ports_a_node_listens_on_are_checked_like_those_it_is_reached_at() {
        let listening = |value: &str| with(&["--peer-listen", value]).unwrap().unwrap();
        // The range fits in the port numbers.
        let settings = listening("0.0.0.0:65532");
        assert_eq!(settings.validate_ports(4, client(6379)), Ok(()));
        let message = settings.validate_ports(5, client(6379)).unwrap_err();
        for part in [
            "--peer-listen",
            "'0.0.0.0:65532'",
            "5 threads",
            "65532 to 65536",
        ] {
            assert!(message.contains(part), "'{part}' is not in: {message}");
        }

        // The client port is not one of them, where the addresses can be
        // the same one: the same address, or all addresses on either side.
        for listen in ["127.0.0.1:7500", "0.0.0.0:7500"] {
            let settings = listening(listen);
            assert_eq!(settings.validate_ports(4, client(7499)), Ok(()));
            assert_eq!(settings.validate_ports(4, client(7504)), Ok(()));
            assert_eq!(settings.validate_ports(4, client(0)), Ok(()));
            for port in [7500, 7503] {
                let message = settings.validate_ports(4, client(port)).unwrap_err();
                for part in [
                    &format!("--port {port}"),
                    "7500 to 7503",
                    &format!("--peer-listen '{listen}'"),
                    "4 threads",
                ] {
                    assert!(message.contains(part), "'{part}' is not in: {message}");
                }
            }
        }
        let settings = listening("10.0.0.9:7500");
        assert_eq!(settings.validate_ports(4, client(7501)), Ok(()));
        let everywhere = SocketAddr::from(([0, 0, 0, 0], 7501));
        let message = settings.validate_ports(4, everywhere).unwrap_err();
        assert!(message.contains("--port 7501"), "{message}");

        // The ports the node is reached at still are not the client port.
        let message = listening("0.0.0.0:7500").validate_ports(4, client(7001));
        assert!(message.unwrap_err().contains("'1=10.0.0.1:7000'"));

        // Another node that --peers names at the address is in the way;
        // this node's own entry is not, whatever listens there.
        let settings = listening("10.0.0.2:7001");
        assert_eq!(settings.validate_ports(1, client(6379)), Ok(()));
        let message = settings.validate_ports(2, client(6379)).unwrap_err();
        for part in [
            "--peer-listen",
            "'10.0.0.2:7001'",
            "'2=10.0.0.2:7000'",
            "7001 to 7002 and 7000 to 7001",
        ] {
            assert!(message.contains(part), "'{part}' is not in: {message}");
        }
        let settings = listening("10.0.0.1:7000");
        assert_eq!(settings.validate_ports(4, client(6379)), Ok(()));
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
            let value = match name {
                "--wal-sync" => "never",
                "--cluster-state" => "new",
                "--peer-listen" => "0.0.0.0:7000",
                _ => "5",
            };
            refused(parse(&[name, value]), &[name, "needs --peers"]);
        }
        // The first one is named.
        refused(
            parse(&["--cluster-id", "7", "--node-id", "1"]),
            &["--cluster-id is an option of a replicated server"],
        );
    }

    #[test]
    fn the_first_start_of_a_new_cluster_has_to_be_said() {
        let node = ["--node-id", "1", "--cluster-id", "7", "--data-dir", "/data"];
        let with = |more: &[&str]| parse(&[&["--peers", PEERS], &node[..], more].concat());
        let state = |more: &[&str]| with(more).unwrap().unwrap().cluster_state;
        assert_eq!(state(&[]), ClusterState::Existing);
        assert_eq!(
            state(&["--cluster-state", "existing"]),
            ClusterState::Existing
        );
        assert_eq!(state(&["--cluster-state", "new"]), ClusterState::New);
        assert_eq!(state(&["--cluster-state", "join"]), ClusterState::Join);
        // A node that joins has someone to join.
        refused(
            with(&["--peers", "1=10.0.0.1:7000", "--cluster-state", "join"]),
            &["--cluster-state join", "names node 1 alone"],
        );
        // It names members to reach, as many as it likes.
        let two = "1=10.0.0.1:7000,2=10.0.0.2:7000";
        let joining = with(&["--peers", two, "--cluster-state", "join"]);
        assert_eq!(joining.unwrap().unwrap().warning(), None);
        refused(
            with(&["--cluster-state", "fresh"]),
            &["invalid value 'fresh' for --cluster-state"],
        );
    }

    #[test]
    fn an_address_reads_back_as_it_is_written() {
        for address in ["10.0.0.1:7000", "[::1]:7100", "node-1.example:65535"] {
            let peer = Peer::at(4, address).unwrap();
            assert_eq!((peer.id, peer.address().as_str()), (4, address));
        }
        assert!(Peer::at(4, "10.0.0.1").is_err());
        assert!(Peer::at(4, "").is_err());
        assert_eq!(
            removed_message(3, 7, Some(&[1, 2, 4])),
            "node 3 is no longer a member of cluster 7: it was removed (members: 1, 2, 4). The \
             server stops; its data directory is of no further use"
        );
        assert_eq!(
            removed_message(3, 7, None),
            "node 3 is no longer a member of cluster 7: it was removed. The server stops; its \
             data directory is of no further use"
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
}
