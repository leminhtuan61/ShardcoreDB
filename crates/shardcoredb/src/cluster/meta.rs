//! `node.meta`: the file that ties a data directory to the node that
//! writes it.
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
//! log-format 2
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

use std::fs::{self, File};
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::path::Path;
use std::str::FromStr;

use shardcoredb_replication::{entry, wal};
use xxhash_rust::xxh3::xxh3_64;

use super::{
    ClusterState, Difference, DirLock, Error, Found, LOCK_NAME, META_NAME, META_TMP_NAME,
    META_VERSION, Peer, Settings, parse_address, peer_list,
};
use crate::dispatch::SHARD_LAYOUT;
use crate::snapshot::REPLICATED_FORMAT_VERSION;

const META_MAGIC: &str = "shardcoredb-node-meta";

impl Settings {
    /// Everything a replicated server checks before it starts: the
    /// settings, the port ranges, that no other server runs on the data
    /// directory, that the directory, if it has a `node.meta`, is this
    /// node's, and that a directory without one is what
    /// [`cluster_state`](Settings::cluster_state) says it is.
    ///
    /// Nothing is created and nothing is written but the lock file of a
    /// directory that exists, which is locked before anything in it is
    /// read. The server that goes on to run makes the directory its own
    /// with [`Claim::open`].
    pub fn prepare(&self, threads: usize, client: SocketAddr) -> Result<Claim, Error> {
        self.validate().map_err(Error::Invalid)?;
        self.validate_ports(threads, client)
            .map_err(Error::Invalid)?;
        let meta = NodeMeta::of(self, threads);
        let dir = &self.data_dir;
        let lock = DirLock::acquire(dir)?;
        let found = meta.check(dir)?;
        let new = self.cluster_state == ClusterState::New;
        let shard = shard_directory(dir);
        if found && new {
            return Err(Error::NotNew {
                path: dir.clone(),
                holds: format!("{META_NAME}, the file of a node that has started"),
            });
        }
        if let (false, true, Some(shard)) = (found, new, &shard) {
            return Err(Error::NotNew {
                path: dir.clone(),
                holds: format!("{shard}, the logs and snapshots of a shard, and no {META_NAME}"),
            });
        }
        if !found && !new && self.peers.len() > 1 {
            let found = match (&lock, shard.is_some() || holds_files(dir)) {
                (None, _) => Found::Missing,
                (Some(_), false) => Found::Empty,
                (Some(_), true) => Found::Other,
            };
            return Err(Error::NoMeta {
                path: dir.clone(),
                found,
            });
        }
        Ok(Claim { meta, lock, found })
    }
}

/// The name of an entry of `dir` that is the directory of a shard, if
/// there is one.
fn shard_directory(dir: &Path) -> Option<String> {
    let entries = fs::read_dir(dir).ok()?;
    entries
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .find(|name| name.starts_with("shard-"))
}

/// `true` if `dir` holds anything but the lock file and what a start that
/// died before it had written `node.meta` left.
fn holds_files(dir: &Path) -> bool {
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    entries
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .any(|name| name != LOCK_NAME && name != META_TMP_NAME)
}

/// A data directory that was checked for a start
/// ([`Settings::prepare`]), and the lock on it if it exists.
#[derive(Debug)]
pub struct Claim {
    meta: NodeMeta,
    lock: Option<DirLock>,
    found: bool,
}

impl Claim {
    /// What the directory records, or will.
    pub fn meta(&self) -> &NodeMeta {
        &self.meta
    }

    /// `true` if the directory has no `node.meta` yet: this start is the
    /// node's first.
    pub fn first_start(&self) -> bool {
        !self.found
    }

    /// `true` if the directory was there when it was checked.
    pub fn directory_exists(&self) -> bool {
        self.lock.is_some()
    }

    /// Makes the directory this node's: creates it if it is missing, locks
    /// it if that was not done yet, and writes `node.meta` if there is
    /// none. Returns the lock, which the server holds for as long as it
    /// runs.
    pub fn open(self, dir: &Path) -> Result<DirLock, Error> {
        let lock = match self.lock {
            Some(lock) => lock,
            None => {
                fs::create_dir_all(dir).map_err(|error| Error::Io {
                    action: "create the data directory",
                    path: dir.to_owned(),
                    error,
                })?;
                DirLock::acquire(dir)?.ok_or_else(|| Error::Io {
                    action: "lock",
                    path: dir.to_owned(),
                    error: io::Error::from(io::ErrorKind::NotFound),
                })?
            }
        };
        self.meta.open(dir)?;
        Ok(lock)
    }
}

/// Removes what the first start of a node wrote to its data directory
/// `dir`: `node.meta` and the directories of the shards, and with
/// `created` the lock file and the directory itself, which that start
/// made. For a node that stops before it has taken part in its cluster;
/// the caller still holds the lock. Anything else in the directory stays,
/// and then so does the directory.
pub fn discard_first_start(dir: &Path, created: bool) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name == META_NAME || name == META_TMP_NAME {
            fs::remove_file(entry.path())?;
        } else if name.starts_with("shard-") {
            fs::remove_dir_all(entry.path())?;
        }
    }
    if created {
        fs::remove_file(dir.join(LOCK_NAME))?;
        fs::remove_dir(dir)?;
    }
    Ok(())
}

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

    /// Compares the `node.meta` of `dir` with `self`, without writing
    /// anything: `true` if the file is there and agrees, `false` if `dir`
    /// has none, which is also the case if `dir` does not exist.
    pub fn check(&self, dir: &Path) -> Result<bool, Error> {
        let path = dir.join(META_NAME);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => {
                return Err(Error::Io {
                    action: "read",
                    path,
                    error,
                });
            }
        };
        let differences = Self::decode(&bytes, &path)?.differences(self);
        if differences.is_empty() {
            Ok(true)
        } else {
            Err(Error::Mismatch { path, differences })
        }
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
        if self.check(dir)? {
            return Ok(Opened::Matched);
        }
        // A temporary file may be there, left by a server that died before
        // it renamed it; it is written anew.
        self.write_temporary(dir)
            .map_err(io("write", &dir.join(META_TMP_NAME)))?;
        publish(dir).map_err(io("put in place", &dir.join(META_NAME)))?;
        Ok(Opened::Created)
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
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::super::tests::{PEERS, client, settings, with};
    use super::*;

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
    fn what_a_first_start_wrote_is_removed_and_nothing_else() {
        let dir = TempDir::new();
        let mut settings = settings();
        settings.cluster_state = ClusterState::New;
        let shards = |data: &Path| {
            for shard in ["shard-0", "shard-1"] {
                fs::create_dir(data.join(shard)).unwrap();
                fs::write(data.join(shard).join("wal-0000000000000001.log"), b"log").unwrap();
            }
        };
        let names = |data: &Path| {
            let entries = fs::read_dir(data).unwrap();
            let mut names: Vec<String> = entries
                .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        };

        // A directory the start made: it goes.
        settings.data_dir = dir.0.join("data");
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(claim.first_start() && !claim.directory_exists());
        let lock = claim.open(&settings.data_dir).unwrap();
        shards(&settings.data_dir);
        discard_first_start(&settings.data_dir, false).unwrap();
        assert_eq!(names(&settings.data_dir), [LOCK_NAME]);
        shards(&settings.data_dir);
        discard_first_start(&settings.data_dir, true).unwrap();
        assert!(!settings.data_dir.exists());
        drop(lock);

        // A directory that was there, empty or with a file of someone
        // else: it stays, with that file and the lock file.
        fs::create_dir(&settings.data_dir).unwrap();
        fs::write(settings.data_dir.join("notes"), b"kept").unwrap();
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(claim.first_start() && claim.directory_exists());
        let _lock = claim.open(&settings.data_dir).unwrap();
        shards(&settings.data_dir);
        assert!(settings.data_dir.join(META_NAME).exists());
        discard_first_start(&settings.data_dir, false).unwrap();
        assert_eq!(names(&settings.data_dir), [LOCK_NAME, "notes"]);
        // And is as good as new for the next start.
        drop(_lock);
        assert!(settings.prepare(4, client(6379)).unwrap().first_start());
    }

    #[test]
    fn prepare_checks_everything_and_writes_nothing() {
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
        settings.election_ticks = 10;

        // For the first start of a new cluster, a directory that is not
        // there, or has no `node.meta`, is in order, and stays as it is.
        settings.cluster_state = ClusterState::New;
        let claim = settings.prepare(4, client(6379)).unwrap();
        let meta = claim.meta().clone();
        assert_eq!(meta, NodeMeta::of(&settings, 4));
        assert!(claim.first_start());
        assert!(!settings.data_dir.exists());
        drop(claim);
        settings.data_dir = dir.0.clone();
        meta.write_temporary(&dir.0).unwrap();
        assert_eq!(settings.prepare(4, client(6379)).unwrap().meta(), &meta);
        assert!(!meta.check(&dir.0).unwrap());
        assert!(!dir.meta().exists());
        assert!(dir.0.join(META_TMP_NAME).is_file());
        // Nothing but the lock file was added.
        assert_eq!(names(&dir.0), [LOCK_NAME, META_TMP_NAME]);

        // One that is there is compared, and kept.
        assert_eq!(meta.open(&dir.0).unwrap(), Opened::Created);
        let written = fs::read(dir.meta()).unwrap();
        assert!(meta.check(&dir.0).unwrap());
        settings.cluster_state = ClusterState::Existing;
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(claim.meta() == &meta && !claim.first_start());
        drop(claim);
        let error = settings.prepare(8, client(6379)).unwrap_err();
        assert!(matches!(error, Error::Mismatch { .. }), "{error}");
        assert!(error.to_string().contains("--threads is 8"), "{error}");
        assert_eq!(fs::read(dir.meta()).unwrap(), written);
        fs::write(dir.meta(), &written[..written.len() - 2]).unwrap();
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(matches!(error, Error::Damaged { .. }), "{error}");
        assert_eq!(fs::read(dir.meta()).unwrap().len(), written.len() - 2);
    }

    /// The names of the entries of `dir`, sorted.
    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_directory_without_node_meta_is_taken_only_for_a_new_cluster() {
        let dir = TempDir::new();
        let mut settings = settings();
        // No directory, an empty one, and one with something else in it.
        settings.data_dir = dir.0.join("data");
        let cases = [
            (Found::Missing, "does not exist"),
            (Found::Empty, "is empty"),
            (Found::Other, "has no node.meta"),
        ];
        for (expected, text) in cases {
            match expected {
                Found::Missing => {}
                Found::Empty => fs::create_dir(&settings.data_dir).unwrap(),
                Found::Other => fs::write(settings.data_dir.join("notes"), "x").unwrap(),
            }
            let error = settings.prepare(4, client(6379)).unwrap_err();
            let Error::NoMeta { found, .. } = &error else {
                panic!("{error}");
            };
            assert_eq!(*found, expected);
            let message = error.to_string();
            for part in [
                text,
                "--cluster-state new",
                "rejoining a node that lost its data is not supported",
            ] {
                assert!(message.contains(part), "'{part}' is not in: {message}");
            }
        }
        assert!(!settings.data_dir.join(META_NAME).exists());
        fs::remove_file(settings.data_dir.join("notes")).unwrap();

        // Told that the cluster is new, the node takes the directory, once.
        settings.cluster_state = ClusterState::New;
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(claim.first_start());
        let lock = claim.open(&settings.data_dir).unwrap();
        assert_eq!(names(&settings.data_dir), [LOCK_NAME, META_NAME]);
        drop(lock);
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(matches!(error, Error::NotNew { .. }), "{error}");
        assert!(error.to_string().contains("without --cluster-state new"));
        settings.cluster_state = ClusterState::Existing;
        assert!(!settings.prepare(4, client(6379)).unwrap().first_start());

        // Logs without the file are not a new directory either.
        fs::remove_file(settings.data_dir.join(META_NAME)).unwrap();
        fs::create_dir(settings.data_dir.join("shard-0")).unwrap();
        settings.cluster_state = ClusterState::New;
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(matches!(error, Error::NotNew { .. }), "{error}");
        assert!(error.to_string().contains("shard-0"), "{error}");
        settings.cluster_state = ClusterState::Existing;
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(
            matches!(
                error,
                Error::NoMeta {
                    found: Found::Other,
                    ..
                }
            ),
            "{error}"
        );
    }

    #[test]
    fn a_node_that_is_alone_starts_on_an_empty_directory() {
        let dir = TempDir::new();
        let mut settings = with(&["--peers", "1=10.0.0.1:7000"]).unwrap().unwrap();
        settings.data_dir = dir.0.join("data");
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(claim.first_start());
        drop(claim.open(&settings.data_dir).unwrap());
        assert!(!settings.prepare(4, client(6379)).unwrap().first_start());
        // The first start of a cluster is the first start of any cluster.
        settings.cluster_state = ClusterState::New;
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(matches!(error, Error::NotNew { .. }), "{error}");
    }

    #[test]
    fn a_directory_is_held_by_one_server_at_a_time() {
        let dir = TempDir::new();
        let mut settings = settings();
        settings.data_dir = dir.0.clone();
        settings.cluster_state = ClusterState::New;
        let lock = settings
            .prepare(4, client(6379))
            .unwrap()
            .open(&dir.0)
            .unwrap();
        assert_eq!(lock.path(), dir.0.join(LOCK_NAME));
        settings.cluster_state = ClusterState::Existing;
        // Before anything of the directory is read: also when what is
        // there would be refused for another reason.
        for threads in [4, 8] {
            let error = settings.prepare(threads, client(6379)).unwrap_err();
            let Error::Locked { path, holder } = &error else {
                panic!("{error}");
            };
            assert_eq!(path, &dir.0.join(LOCK_NAME));
            assert_eq!(holder, &std::process::id().to_string());
            assert!(error.to_string().contains("in use by another server"));
        }
        // The lock goes with its holder, the file stays.
        drop(lock);
        assert!(dir.0.join(LOCK_NAME).is_file());
        drop(settings.prepare(4, client(6379)).unwrap());
        let error = settings.prepare(8, client(6379)).unwrap_err();
        assert!(matches!(error, Error::Mismatch { .. }), "{error}");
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
             shard-layout {SHARD_LAYOUT:016x}\nlog-format 2\nentry-format 1\n\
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

    /// Where a node listens is not what it is: the file is the same with
    /// any `--peer-listen`, and a start with another one finds no
    /// difference, while `--peers` is compared as ever.
    #[test]
    fn where_the_node_listens_is_not_recorded() {
        let of = |more: &[&str]| NodeMeta::of(&with(more).unwrap().unwrap(), 4);
        let meta = of(&[]);
        let listening = of(&["--peer-listen", "0.0.0.0:7400"]);
        assert_eq!(listening, meta);
        assert_eq!(listening.encode(), meta.encode());
        assert_eq!(meta.differences(&listening), []);

        let dir = TempDir::new();
        assert_eq!(listening.open(&dir.0).unwrap(), Opened::Created);
        let written = fs::read_to_string(dir.meta()).unwrap();
        assert!(!written.contains("7400"), "{written}");
        assert!(!written.contains("0.0.0.0"), "{written}");
        for listen in [&[][..], &["--peer-listen", "127.0.0.1:9000"]] {
            assert_eq!(of(listen).open(&dir.0).unwrap(), Opened::Matched);
        }
        let other = [
            &["--peer-listen", "0.0.0.0:7400"][..],
            &["--peers", "1=10.0.0.1:7400"],
        ];
        let error = of(&other.concat()).open(&dir.0).unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains(&format!(
                "--peers is 1=10.0.0.1:7400 for this start and {PEERS}"
            )),
            "{message}"
        );
        assert_eq!(fs::read_to_string(dir.meta()).unwrap(), written);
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
            [difference("the version of the log format", "2", "9")]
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
        ) = (1, 9, 8, 7);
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
