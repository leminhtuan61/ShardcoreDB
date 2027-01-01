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
//! difference in them, naming both values.
//!
//! The file is text, one field per line in a fixed order, closed by a
//! checksum of everything before it:
//!
//! ```text
//! shardcoredb-node-meta 4
//! cluster-id 7
//! node-id 1
//! threads 4
//! shard-layout ef7665726b696c6c
//! log-format 2
//! entry-format 1
//! snapshot-format 3
//! peers 3
//! peer 1 10.0.0.1:7000
//! peer 2 10.0.0.2:7000
//! peer 3 10.0.0.3:7000
//! members-epoch 2
//! highest-id 4
//! members 3
//! member 1 10.0.0.1:7000 voter
//! member 2 10.0.0.2:7000 voter
//! member 4 10.0.0.4:7000 learner
//! founding founded 9a2b64f00c1d7e35 4410d9c1e07f2b68
//! founders 3
//! founder 1 9a2b64f00c1d7e35
//! founder 2 07e6b1524cf8a390
//! founder 3 c05d7719e28b346f
//! logs 1 4 2 1
//! checksum 0123456789abcdef
//! ```
//!
//! The number in the first line is the version of this file's own format.
//! The checksum is the xxh3 hash, in hexadecimal, of the bytes before the
//! checksum line. A file that does not read back exactly as this code would
//! write it is damaged, and a server does not start with a damaged file.
//!
//! # The two lists of members
//!
//! **`peer` lines: the members the node began with.** They are the
//! `--peers` of the first start of a node of a new cluster, and there are
//! none for a node that joined a cluster later
//! ([`ClusterState::Join`]). They are written once and never change, with
//! one exception: a node that came back empty, and was told of its cluster
//! by one that cannot name the first nodes of it, strikes its list out,
//! together with the members of today, in the write that says that it came
//! back ([`NodeMeta::founded`]). Its list may not be that of the cluster,
//! and it learns the members as a node that joins does. A
//! shard that has no snapshot executes its log from the first entry, the
//! changes of the members among them, and has to begin with the members
//! the log began with ([`Roster::first`]); the members of today would make
//! it apply every change a second time, to the wrong members. A snapshot
//! that names its members by id alone (format version 2) was written
//! before the members could change, so its members are these too, and
//! this is where their addresses are.
//!
//! **`member` lines: the members of today**, as the group of the first
//! shard had applied them when the file was last written, with the number
//! of changes so far (`members-epoch`) and the highest node id that was
//! ever a member (`highest-id`). They are for the next start, which finds
//! in them whom to connect to before any shard has read its files, and
//! for whoever reads the file. They decide nothing: each shard takes its
//! members from its own snapshot and log. A file that is behind those,
//! because the server went down between a change and the writing of the
//! file, is written again once the first shard has applied its log
//! ([`NodeMeta::write`]); a file that is ahead of them is left as it is.
//!
//! A file of version 1 has the `peer` lines and no members of today. It
//! is read as the file of a cluster whose members never changed, which is
//! what the servers that wrote it had.
//!
//! # The founding
//!
//! The `founding` line says how far the node is with the founding of its
//! cluster ([`founding`](shardcoredb_replication::founding)): the stage,
//! the number of the node and the mark of the cluster, both hexadecimal
//! and 0 where there is none. The `founder` lines are the founders with
//! the number of each, which a node that joined has as well, from the one
//! that told it of the cluster. There are none in a cluster without a mark.
//!
//! | Stage | The node |
//! |---|---|
//! | `joining` | was started to join a cluster and has not been told whose member it is |
//! | `alone` | is one of the nodes that found the cluster, and has written down its number |
//! | `prepared` | has written down the numbers of all of them |
//! | `founded` | is of the cluster with this mark |
//!
//! No shard of the node takes part in anything before the last stage. The
//! number is drawn by the first start and stands for this directory: a
//! node that is `founded`, and whose own number is not the one that its
//! `founder` line has, has lost its directory since.
//!
//! The servers that wrote the versions 1 and 2 did not found their
//! clusters this way. Such a file is read as that of a founded node of a
//! cluster without a mark, `founding founded` with two zeros, and the
//! nodes of such a cluster take each other for what they are. The start
//! that reads a file of an earlier version writes it anew in this one.
//!
//! # Shards that have not caught up
//!
//! **The `catching-up` line: the node is a member that holds nothing, and
//! these shards have not caught up since.** It names how that came about
//! (`join`: it was started to join the cluster; `back`: it was started as
//! one of the first members of a cluster that was founded already, so it
//! was a member before and has lost its directory) and the shards, in
//! ascending order:
//!
//! ```text
//! catching-up join 1 3
//! ```
//!
//! It is written with every shard, by the first start of a node that
//! joins, and together with the mark for a node that came back empty:
//! before any shard takes part. Until a shard has caught up with a leader
//! of its group it grants no vote and asks for none
//! ([`ShardConfig::began`](shardcoredb_replication::shard::ShardConfig::began)),
//! and that has to hold over a restart. A shard that has caught up is
//! taken off the line when the file is next written, and the line is
//! gone with the last one. A server that goes down between a shard
//! catching up and the writing of the file starts with that shard named
//! still; the shard catches up again with the first entries its leader
//! sends it. A founder, which has promised nothing before, has no such
//! line.
//!
//! # The logs
//!
//! The `logs` line says how many files the log of each shard has been
//! through, and with that that every shard has been opened: see
//! [`logs`](super::logs). It is the last line before the checksum, and is
//! missing only in a file whose first start ended before the logs were
//! made, and in one of an earlier version.
//!
//! ```text
//! logs 0 3 1 2
//! ```
//!
//! # Writing
//!
//! The file is written under a temporary name, synced, renamed, and the
//! directory is synced: at the first start, with every stage of the
//! founding, whenever the members have changed, when a shard has caught up
//! and when a shard has begun another log file. A server that dies before
//! the first rename leaves no `node.meta`, and its next start is a first
//! start again; one that dies before a later rename leaves the file as it
//! was. One that dies between a rename and the sync of the directory leaves
//! a file that can be read and that a power loss can still take back, so a
//! start that finds the file syncs the directory before it goes by what the
//! file says.

use std::fs::{self, File};
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::path::Path;
use std::str::FromStr;

use shardcoredb_replication::founding::{Founding, Mark, Numbers, Record, Stage};
use shardcoredb_replication::group::Began;
use shardcoredb_replication::members::{Member, MemberRole, MemberTable};
use shardcoredb_replication::{entry, wal};
use xxhash_rust::xxh3::xxh3_64;

use super::{
    ClusterState, Difference, DirLock, Error, Found, LOCK_NAME, META_NAME, META_TMP_NAME,
    META_VERSION, Peer, Settings, logs, parse_address, peer_list,
};
use crate::dispatch::SHARD_LAYOUT;
use crate::snapshot::{REPLICATED_FORMAT_VERSION, REPLICATED_IDS_FORMAT_VERSION};

/// The version of the file that has no members of today.
const META_VERSION_1: u32 = 1;

/// The version of the file that says nothing of a founding, and of no
/// shard that it has not caught up.
const META_VERSION_2: u32 = 2;

/// The version of the file that says nothing of the logs.
const META_VERSION_3: u32 = 3;

/// The members a cluster begins with when it is started with these
/// `--peers`: all of them vote, each at its address, and nothing has
/// changed yet.
pub fn table_of(peers: &[Peer]) -> MemberTable {
    let members = peers.iter().map(|peer| Member {
        id: peer.id,
        role: MemberRole::Voter,
        address: peer.address(),
    });
    MemberTable::new(0, 0, members.collect()).unwrap_or_default()
}

/// The members of `table` as `--peers` would name them. A member whose
/// address is not `<host>:<port>` is left out: nothing connects to it.
pub fn peers_of(table: &MemberTable) -> Vec<Peer> {
    let members = table.members().iter();
    members
        .filter_map(|member| Peer::at(member.id, &member.address).ok())
        .collect()
}

/// What a start knows of the members of the cluster before a shard has
/// read its files; see the [module](self).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Roster {
    /// The members the node began with; none for a node that joined.
    pub first: MemberTable,
    /// The members of today as `node.meta` has them; none for a node that
    /// joins and has not been told.
    pub known: MemberTable,
    /// What `--peers` names: further addresses, for nodes that are not in
    /// the members of a shard.
    pub hints: Vec<Peer>,
    /// Where thread 0 of this node listens for the other nodes
    /// ([`Settings::listens_at`]): what `--peer-listen` says, or else the
    /// node's own entry in `--peers`. Never what the members say of this
    /// node, which is where the others reach it.
    pub listen: Option<SocketAddr>,
    /// The shards that have not caught up since the node was empty, as
    /// `node.meta` has them.
    pub catching_up: Option<CatchingUp>,
    /// How far the node is with the founding of its cluster, as
    /// `node.meta` has it.
    pub founding: Record,
}

impl Default for Roster {
    fn default() -> Self {
        Self {
            first: MemberTable::default(),
            known: MemberTable::default(),
            hints: Vec::new(),
            listen: None,
            catching_up: None,
            founding: Record::unmarked(),
        }
    }
}

/// The shards of a node that have not caught up since the node was empty;
/// see the [module](self).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatchingUp {
    /// How the node came to be a member that holds nothing.
    pub began: Began,
    /// The shards, in ascending order; at least one.
    pub shards: Vec<u32>,
}

impl CatchingUp {
    /// Every shard of a node with `threads` threads; `None` for none.
    pub fn all(began: Began, threads: u32) -> Option<Self> {
        (threads > 0).then(|| Self {
            began,
            shards: (0..threads).collect(),
        })
    }

    /// What is left of `of` when `shard` has caught up.
    pub fn without(of: &Option<Self>, shard: u32) -> Option<Self> {
        let mut left = of.clone()?;
        left.shards.retain(|other| *other != shard);
        (!left.shards.is_empty()).then_some(left)
    }
}

impl Roster {
    /// The part of `node`, the node of this data directory, in the
    /// founding of its cluster.
    pub fn founding(&self, node: u64) -> Founding {
        Founding::new(node, &self.first.voters(), self.founding.clone())
    }

    /// `Some` if `shard` has not caught up since the node was empty, with
    /// how that came about.
    pub fn began(&self, shard: u32) -> Option<Began> {
        let catching_up = self.catching_up.as_ref()?;
        catching_up
            .shards
            .contains(&shard)
            .then_some(catching_up.began)
    }

    /// The other nodes to connect to for a shard whose group has the
    /// members `table` (none, on a node that joins and has not been
    /// told), each with the address to reach it at: the members, and
    /// every node that [`known`](Self::known) or `--peers` names and that
    /// the members have not left behind, since a later change may have
    /// added it.
    pub fn others(&self, node: u64, table: &MemberTable) -> Vec<Peer> {
        let mut others = peers_of(table);
        let hints = peers_of(&self.known).into_iter().chain(self.hints.clone());
        for hint in hints {
            let unknown = table.is_empty() || hint.id > table.highest_id();
            if unknown && !others.iter().any(|other| other.id == hint.id) {
                others.push(hint);
            }
        }
        others.retain(|other| other.id != node);
        others.sort_by_key(|other| other.id);
        others
    }
}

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
        let mut given = NodeMeta::of(self, threads);
        let dir = &self.data_dir;
        let lock = DirLock::acquire(dir)?;
        let stored = NodeMeta::read(dir)?;
        if let Some((stored, _)) = &stored {
            let differences = stored.differences(&given);
            if !differences.is_empty() {
                return Err(Error::Mismatch {
                    path: dir.join(META_NAME),
                    differences,
                });
            }
        }
        let found = stored.is_some();
        // A start that ended before the cluster was founded has left a
        // node that is as new as before: no shard has taken part.
        let unfounded = stored.as_ref().is_some_and(|(stored, _)| {
            matches!(stored.founding.stage, Stage::Alone | Stage::Prepared(_))
        });
        if let (true, Some((stored, _))) = (unfounded, &stored) {
            // It can only be founded between the nodes that the directory
            // and every other node has written down.
            if stored.peers != given.peers {
                return Err(Error::Unfounded {
                    path: dir.clone(),
                    stored: stored.peers.clone(),
                    given: given.peers,
                });
            }
        }
        let new = self.cluster_state == ClusterState::New;
        let join = self.cluster_state == ClusterState::Join;
        let shard = shard_directory(dir);
        if found && new && !unfounded {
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
        if join {
            let holds = match (found, &shard) {
                (true, _) => Some(format!("{META_NAME}, the file of a node that has started")),
                (false, Some(shard)) => Some(format!(
                    "{shard}, the logs and snapshots of a shard, and no {META_NAME}"
                )),
                (false, None) => first_file(dir).map(|name| format!("'{name}'")),
            };
            if let Some(holds) = holds {
                return Err(Error::NotEmpty {
                    path: dir.clone(),
                    holds,
                });
            }
        }
        if !found && !new && !join {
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
        let mut warnings = Vec::new();
        let (meta, version) = match stored {
            Some((stored, version)) => {
                // The directory knows that the node was removed: its first
                // shard had applied that when the file was written.
                let members = &stored.members;
                if !members.is_empty()
                    && !members.contains(self.node_id)
                    && self.node_id <= members.highest_id()
                {
                    let members = members.members().iter().map(|member| member.id);
                    return Err(Error::Removed {
                        node: self.node_id,
                        cluster: self.cluster_id,
                        members: members.collect(),
                    });
                }
                let (recorded, earlier) = (stored.logs.as_deref(), version != META_VERSION);
                let missing = logs::check(dir, stored.identity(), recorded, earlier);
                let missing = missing.map_err(|error| Error::Io {
                    action: "look for the logs of the shards in",
                    path: dir.clone(),
                    error,
                })?;
                if !missing.is_empty() {
                    return Err(Error::ShardsLost {
                        path: dir.clone(),
                        missing,
                        earlier,
                    });
                }
                warnings.extend(stored.peers_warning(self));
                (stored, Some(version))
            }
            None => {
                given.founding = self.founding(crate::cluster::random());
                (given, None)
            }
        };
        let roster = Roster {
            first: table_of(&meta.peers),
            known: meta.members.clone(),
            hints: self.peers.clone(),
            listen: self.listens_at(client.ip()),
            catching_up: meta.catching_up.clone(),
            founding: meta.founding.clone(),
        };
        Ok(Claim {
            meta,
            lock,
            version,
            roster,
            warnings,
        })
    }

    /// What the first start of a node with these settings writes down of
    /// the founding, with the number it has drawn.
    fn founding(&self, number: u64) -> Record {
        match self.cluster_state {
            ClusterState::Join => Record::joining(),
            ClusterState::New | ClusterState::Existing => {
                let founders: Vec<u64> = self.peers.iter().map(|peer| peer.id).collect();
                Record::founder(self.node_id, &founders, number)
            }
        }
    }
}

/// The name of an entry of `dir` other than the lock file and what a start
/// that died before it had written `node.meta` left, if there is one.
fn first_file(dir: &Path) -> Option<String> {
    let entries = fs::read_dir(dir).ok()?;
    let mut names: Vec<String> = entries
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| name != LOCK_NAME && name != META_TMP_NAME)
        .collect();
    names.sort();
    names.into_iter().next()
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
    /// The version of the `node.meta` that was found; `None` if there is
    /// none.
    version: Option<u32>,
    roster: Roster,
    warnings: Vec<String>,
}

impl Claim {
    /// What the directory records, or will: the file that was found, or,
    /// for a first start, what this start writes.
    pub fn meta(&self) -> &NodeMeta {
        &self.meta
    }

    /// `true` if the directory has no `node.meta` yet: this start is the
    /// node's first.
    pub fn first_start(&self) -> bool {
        self.version.is_none()
    }

    /// What the start knows of the members.
    pub fn roster(&self) -> &Roster {
        &self.roster
    }

    /// What is allowed but worth saying: a `--peers` that is not the
    /// members the directory knows.
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// `true` if the directory was there when it was checked.
    pub fn directory_exists(&self) -> bool {
        self.lock.is_some()
    }

    /// Makes the directory this node's: creates it if it is missing, locks
    /// it if that was not done yet, writes `node.meta` if there is none, and
    /// makes the log of every shard if that was not done yet. Returns the
    /// lock, which the server holds for as long as it runs.
    pub fn open(mut self, dir: &Path) -> Result<DirLock, Error> {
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
        let io = |action, name: &str| {
            let path = dir.join(name);
            move |error| Error::Io {
                action,
                path,
                error,
            }
        };
        match self.version {
            None => {
                self.meta.open(dir)?;
            }
            // A file of an earlier version is brought forward.
            Some(version) if version != META_VERSION => {
                self.meta.write(dir).map_err(io("write anew", META_NAME))?;
            }
            // The process that wrote it may have gone down between the
            // rename and the sync of the directory. What this start does
            // next relies on the file, which a power loss could still take
            // back to the one before.
            Some(_) => {
                let synced = File::open(dir).and_then(|dir| dir.sync_all());
                synced.map_err(|error| Error::Io {
                    action: "sync",
                    path: dir.to_owned(),
                    error,
                })?;
            }
        }
        if self.meta.logs.is_none() {
            // In this order: the file never speaks of a log that is not
            // there. What a log that goes on already has is brought
            // forward once its files are known to be synced.
            logs::create(dir, self.meta.identity()).map_err(io("make the logs in", ""))?;
            self.meta.logs = Some(vec![0; self.meta.threads as usize]);
            self.meta
                .write_logs(dir)
                .map_err(io("write anew", META_NAME))?;
        }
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
    /// The members the node began with: the `--peers` of its first start
    /// in a new cluster, none for a node that joined. Never changed; see
    /// the [module](self).
    pub peers: Vec<Peer>,
    /// The members of today, as the group of the first shard had applied
    /// them when the file was written.
    pub members: MemberTable,
    /// How far the node is with the founding of its cluster.
    pub founding: Record,
    /// The shards that have not caught up since the node was empty;
    /// `None` if all have.
    pub catching_up: Option<CatchingUp>,
    /// How many files the log of each shard has been through that are known
    /// to have been synced with records in them. `None` before the logs
    /// were made: no shard has run then, if the file is of this version.
    pub logs: Option<Vec<u64>>,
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
    /// with the layout and the format versions of this build. The number of
    /// a node that founds a cluster is 1 here; [`Settings::prepare`] draws
    /// one.
    pub fn of(settings: &Settings, threads: usize) -> Self {
        // A node that joins begins with no members: it is told them.
        let mut peers = match settings.cluster_state {
            ClusterState::Join => Vec::new(),
            ClusterState::New | ClusterState::Existing => settings.peers.clone(),
        };
        peers.sort_by_key(|peer| peer.id);
        let threads = u32::try_from(threads).unwrap_or(u32::MAX);
        // What the first start of a node that joins writes: no shard has
        // caught up with anybody.
        let catching_up = match settings.cluster_state {
            ClusterState::Join => CatchingUp::all(Began::Join, threads),
            ClusterState::New | ClusterState::Existing => None,
        };
        Self {
            cluster_id: settings.cluster_id,
            node_id: settings.node_id,
            threads,
            shard_layout: SHARD_LAYOUT,
            log_format: wal::FORMAT_VERSION,
            entry_format: u32::from(entry::FORMAT_VERSION),
            snapshot_format: REPLICATED_FORMAT_VERSION,
            members: table_of(&peers),
            peers,
            founding: settings.founding(1),
            catching_up,
            logs: None,
        }
    }

    /// Whose logs the directory holds; those of the first shard.
    fn identity(&self) -> wal::Identity {
        wal::Identity {
            cluster: self.cluster_id,
            node: self.node_id,
            shard: 0,
            shards: self.threads,
        }
    }

    /// Takes over what the founding has come to, to be written with the
    /// next [`write`](Self::write). A node that came back empty to a
    /// cluster that is founded has no shard that has caught up.
    ///
    /// With `unsure` it does not know which nodes have founded the cluster
    /// ([`Founding::unsure`]), and the members it was started with are
    /// struck out.
    pub fn founded(&mut self, record: Record, unsure: bool) {
        let was = self.founding.mark();
        self.founding = record;
        let back = was.is_none()
            && self.founding.mark().is_some()
            && !self.founding.founder_of(self.node_id)
            && self.catching_up.is_none();
        if back {
            self.catching_up = CatchingUp::all(Began::Back, self.threads);
        }
        if unsure {
            self.peers.clear();
            self.members = MemberTable::default();
        }
    }

    /// The contents of the file.
    pub fn encode(&self) -> String {
        self.encode_as(META_VERSION)
    }

    /// The contents of the file in `version` of its format.
    fn encode_as(&self, version: u32) -> String {
        let mut text = format!(
            "{META_MAGIC} {version}\n\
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
        if version != META_VERSION_1 {
            text.push_str(&format!(
                "members-epoch {}\nhighest-id {}\nmembers {}\n",
                self.members.epoch(),
                self.members.highest_id(),
                self.members.members().len()
            ));
            for member in self.members.members() {
                let role = match member.role {
                    MemberRole::Voter => "voter",
                    MemberRole::Learner => "learner",
                };
                text.push_str(&format!("member {} {} {role}\n", member.id, member.address));
            }
        }
        if version != META_VERSION_1 && version != META_VERSION_2 {
            self.encode_founding(&mut text);
            if let Some(catching_up) = &self.catching_up {
                let began = match catching_up.began {
                    Began::Back => "back",
                    Began::Join => "join",
                };
                text.push_str(&format!("catching-up {began}"));
                for shard in &catching_up.shards {
                    text.push_str(&format!(" {shard}"));
                }
                text.push('\n');
            }
        }
        if version == META_VERSION
            && let Some(logs) = &self.logs
        {
            text.push_str("logs");
            for number in logs {
                text.push_str(&format!(" {number}"));
            }
            text.push('\n');
        }
        let checksum = xxh3_64(text.as_bytes());
        text.push_str(&format!("checksum {checksum:016x}\n"));
        text
    }

    /// Appends the lines of the founding.
    fn encode_founding(&self, text: &mut String) {
        let (stage, numbers) = match &self.founding.stage {
            Stage::Joining => ("joining", None),
            Stage::Alone => ("alone", None),
            Stage::Prepared(numbers) => ("prepared", Some(numbers)),
            Stage::Founded { numbers, .. } => ("founded", numbers.as_ref()),
        };
        let mark = self.founding.mark().unwrap_or(Mark::NONE);
        let founders: Vec<(u64, u64)> = numbers.map_or_else(Vec::new, |all| all.iter().collect());
        text.push_str(&format!(
            "founding {stage} {:016x} {mark}\nfounders {}\n",
            self.founding.number,
            founders.len()
        ));
        for (node, number) in founders {
            text.push_str(&format!("founder {node} {number:016x}\n"));
        }
    }

    /// Reads the contents of the file `path`; the path is only for the
    /// error. A file of version 1 is read as that of a cluster whose
    /// members never changed, and one of version 1 or 2 as that of a
    /// cluster without a mark.
    pub fn decode(bytes: &[u8], path: &Path) -> Result<Self, Error> {
        Self::decode_version(bytes, path).map(|(meta, _)| meta)
    }

    /// As [`decode`](Self::decode), with the version of the file.
    fn decode_version(bytes: &[u8], path: &Path) -> Result<(Self, u32), Error> {
        let damaged = |reason: String| Error::Damaged {
            path: path.to_owned(),
            reason,
        };
        let text = std::str::from_utf8(bytes).map_err(|_| damaged("it is not text".to_owned()))?;
        let first = text.lines().next().unwrap_or_default();
        let version = match first.strip_prefix(META_MAGIC).map(str::trim_start) {
            None if text.is_empty() => return Err(damaged("it is empty".to_owned())),
            None => return Err(damaged("it does not begin as a node.meta file".to_owned())),
            Some(version) if version == META_VERSION.to_string() => META_VERSION,
            Some(version) if version == META_VERSION_3.to_string() => META_VERSION_3,
            Some(version) if version == META_VERSION_2.to_string() => META_VERSION_2,
            Some(version) if version == META_VERSION_1.to_string() => META_VERSION_1,
            Some(version) => {
                return Err(Error::MetaVersion {
                    path: path.to_owned(),
                    found: version.to_owned(),
                });
            }
        };
        let mut meta = Self::fields(text, version).map_err(damaged)?;
        // Whatever else differs from what this code writes: other spacing,
        // a number with leading zeros, bytes behind the checksum.
        if meta.encode_as(version) != text {
            return Err(damaged(
                "its contents are not in the form the server writes".to_owned(),
            ));
        }
        // The servers that wrote version 1 wrote snapshots that name their
        // members by id; this one reads those, and writes its own.
        if version == META_VERSION_1 && meta.snapshot_format == REPLICATED_IDS_FORMAT_VERSION {
            meta.snapshot_format = REPLICATED_FORMAT_VERSION;
        }
        Ok((meta, version))
    }

    /// The fields of a file of `version` whose first line has been
    /// checked.
    fn fields(text: &str, version: u32) -> Result<Self, String> {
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

        let mut lines = body.lines().skip(1).peekable();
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
        let members = if version == META_VERSION_1 {
            table_of(&peers)
        } else {
            let epoch = number("members-epoch", field("members-epoch")?)?;
            let highest_id = number("highest-id", field("highest-id")?)?;
            let count: usize = number("members", field("members")?)?;
            let mut members = Vec::new();
            for _ in 0..count {
                let member = field("member")?;
                let invalid = || format!("the field 'member' has the value '{member}'");
                let mut parts = member.split(' ');
                let (Some(id), Some(address), Some(role), None) =
                    (parts.next(), parts.next(), parts.next(), parts.next())
                else {
                    return Err(invalid());
                };
                let role = match role {
                    "voter" => MemberRole::Voter,
                    "learner" => MemberRole::Learner,
                    _ => return Err(invalid()),
                };
                parse_address(address).map_err(|_| invalid())?;
                members.push(Member {
                    id: id.parse().map_err(|_| invalid())?,
                    role,
                    address: address.to_owned(),
                });
            }
            if !members.is_sorted_by(|a, b| a.id < b.id) {
                return Err("its members are not in ascending order of their ids".to_owned());
            }
            if members.last().is_some_and(|last| last.id > highest_id) {
                return Err("it has a member above its highest id".to_owned());
            }
            MemberTable::new(epoch, highest_id, members)
                .ok_or("its members are not those of a cluster")?
        };
        let founding = match version {
            META_VERSION_1 | META_VERSION_2 => Record::unmarked(),
            _ => {
                let line = field("founding")?;
                let count: usize = number("founders", field("founders")?)?;
                let mut founders = Vec::new();
                for _ in 0..count {
                    let founder = field("founder")?;
                    let read = || {
                        let (node, number) = founder.split_once(' ')?;
                        let number = u64::from_str_radix(number, 16).ok()?;
                        Some((node.parse::<u64>().ok()?, number))
                    };
                    let invalid = || format!("the field 'founder' has the value '{founder}'");
                    founders.push(read().ok_or_else(invalid)?);
                }
                decode_founding(line, founders)
                    .ok_or_else(|| format!("the field 'founding' has the value '{line}'"))?
            }
        };
        // Not in every file: only while a shard has not caught up.
        let mut catching_up = None;
        if let Some(line) = lines.next_if(|line| line.starts_with("catching-up ")) {
            let invalid = || format!("the field 'catching-up' has the value '{line}'");
            let mut parts = line.split(' ').skip(1);
            let began = match parts.next() {
                Some("back") => Began::Back,
                Some("join") => Began::Join,
                _ => return Err(invalid()),
            };
            let shards: Result<Vec<u32>, _> = parts.map(str::parse).collect();
            let shards = shards.map_err(|_| invalid())?;
            let below = |shard: &u32| *shard < threads;
            if shards.is_empty() || !shards.is_sorted_by(|a, b| a < b) || !shards.iter().all(below)
            {
                return Err(invalid());
            }
            catching_up = Some(CatchingUp { began, shards });
        }
        let mut logs = None;
        if let Some(line) = lines.next_if(|line| line.starts_with("logs ")) {
            let numbers: Result<Vec<u64>, _> = line.split(' ').skip(1).map(str::parse).collect();
            let numbers = numbers.ok().filter(|all| all.len() == threads as usize);
            logs = Some(numbers.ok_or_else(|| format!("the field 'logs' has the value '{line}'"))?);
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
            members,
            founding,
            catching_up,
            logs,
        })
    }

    /// Every value in which the file's contents, `self`, differ from what
    /// the server is started with, of those that have to be the same at
    /// every start. The members are not among them: `--peers` names them
    /// at the first start only ([`peers_warning`](Self::peers_warning)).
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

    /// What there is to say about the `--peers` of a later start, if they
    /// are not the members this file, `self`, knows.
    pub fn peers_warning(&self, given: &Settings) -> Option<String> {
        let stored = match self.members.is_empty() {
            true => self.peers.clone(),
            false => peers_of(&self.members),
        };
        let mut named = given.peers.clone();
        named.sort_by_key(|peer| peer.id);
        if stored == named {
            return None;
        }
        if stored.is_empty() {
            // A node that joined and was not told the members before it
            // went down: `--peers` is all it has.
            return None;
        }
        Some(format!(
            "--peers names {}, and the members of the cluster are {} as the data directory \
             last knew them ({} changes since the cluster began). The members are taken from \
             the data directory; the addresses of --peers are tried for nodes that it does \
             not know",
            peer_list(&named),
            peer_list(&stored),
            self.members.epoch()
        ))
    }

    /// Reads the `node.meta` of `dir` with the version of its format;
    /// `None` if `dir` has none, which is also the case if `dir` does not
    /// exist.
    pub fn read(dir: &Path) -> Result<Option<(Self, u32)>, Error> {
        let path = dir.join(META_NAME);
        match fs::read(&path) {
            Ok(bytes) => Self::decode_version(&bytes, &path).map(Some),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(Error::Io {
                action: "read",
                path,
                error,
            }),
        }
    }

    /// Compares the `node.meta` of `dir` with `self`, without writing
    /// anything: `true` if the file is there and agrees, `false` if `dir`
    /// has none, which is also the case if `dir` does not exist.
    pub fn check(&self, dir: &Path) -> Result<bool, Error> {
        let Some((stored, _)) = Self::read(dir)? else {
            return Ok(false);
        };
        let differences = stored.differences(self);
        if differences.is_empty() {
            Ok(true)
        } else {
            Err(Error::Mismatch {
                path: dir.join(META_NAME),
                differences,
            })
        }
    }

    /// Writes the file anew in `dir`, where there is one: under its
    /// temporary name, synced, renamed over the file, and the directory
    /// synced. The file is the old one or the new one whenever the server
    /// goes down. For the members of today, after a change of them, and
    /// for a file of an earlier version at the start; one call at a time.
    pub fn write(&self, dir: &Path) -> io::Result<()> {
        self.write_at(dir, ["meta-write", "meta-rename"])
    }

    /// As [`write`](Self::write), for a step of the founding.
    pub fn write_founding(&self, dir: &Path) -> io::Result<()> {
        self.write_at(dir, ["founding-write", "founding-rename"])
    }

    /// As [`write`](Self::write), if only the logs have got further.
    pub fn write_logs(&self, dir: &Path) -> io::Result<()> {
        self.write_at(dir, ["logs-write", "logs-rename"])
    }

    /// Writes the file anew; `places` are the names of the two places at
    /// which a test may end the server.
    fn write_at(&self, dir: &Path, places: [&str; 2]) -> io::Result<()> {
        crate::cluster::place(places[0]);
        self.write_temporary(dir)?;
        crate::cluster::place(places[1]);
        publish(dir)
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

/// Reads the value of the field `founding` with the founders that follow
/// it. `None` if that is nothing a node writes.
fn decode_founding(line: &str, founders: Vec<(u64, u64)>) -> Option<Record> {
    let mut parts = line.split(' ');
    let (stage, number, mark) = (parts.next()?, parts.next()?, parts.next()?);
    let number = u64::from_str_radix(number, 16).ok()?;
    let mark = Mark(u64::from_str_radix(mark, 16).ok()?);
    let none = founders.is_empty();
    let numbers = Numbers::new(founders)?;
    let stage = match stage {
        "joining" if none => Stage::Joining,
        "alone" if none => Stage::Alone,
        "prepared" => Stage::Prepared(numbers),
        "founded" => Stage::Founded {
            mark,
            numbers: (!none).then_some(numbers),
        },
        _ => return None,
    };
    let record = Record { number, stage };
    // The rest of what makes one is checked where it is read from other
    // nodes.
    let mut bytes = Vec::new();
    record.encode(&mut bytes);
    let (read, _) = Record::decode(&bytes)?;
    (read == record && parts.next().is_none()).then_some(record)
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

    use shardcoredb_replication::members::MemberChange;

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
                fs::create_dir_all(data.join(shard)).unwrap();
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
        // All of it follows from the settings but the number it has drawn.
        let number = meta.founding.number;
        let expected = NodeMeta {
            founding: settings.founding(number),
            ..NodeMeta::of(&settings, 4)
        };
        assert_eq!(meta, expected);
        assert!(claim.first_start() && number != 0);
        assert!(!settings.data_dir.exists());
        drop(claim);
        settings.data_dir = dir.0.clone();
        meta.write_temporary(&dir.0).unwrap();
        let again = settings.prepare(4, client(6379)).unwrap();
        assert_ne!(again.meta().founding.number, number, "drawn anew");
        drop(again);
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
            for part in [text, "--cluster-state new", "it cannot rejoin under its id"] {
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
        let shards = ["shard-0", "shard-1", "shard-2", "shard-3"];
        let held = [&[LOCK_NAME, META_NAME], &shards[..]].concat();
        assert_eq!(names(&settings.data_dir), held);
        drop(lock);
        // As long as the cluster is not founded it is as new as before,
        // and a start may say so.
        let (mut meta, _) = NodeMeta::read(&settings.data_dir).unwrap().unwrap();
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(!claim.first_start() && claim.meta() == &meta);
        drop(claim);
        let numbers = vec![(1, meta.founding.number), (2, 22), (3, 33)];
        meta.founded(founded(numbers), false);
        meta.write(&settings.data_dir).unwrap();
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(matches!(error, Error::NotNew { .. }), "{error}");
        assert!(error.to_string().contains("without --cluster-state new"));
        settings.cluster_state = ClusterState::Existing;
        assert!(!settings.prepare(4, client(6379)).unwrap().first_start());

        // Logs without the file are not a new directory either.
        fs::remove_file(settings.data_dir.join(META_NAME)).unwrap();
        for shard in &shards[1..] {
            fs::remove_dir_all(settings.data_dir.join(shard)).unwrap();
        }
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

    /// What node 1 writes down whose cluster was founded with `numbers`.
    fn founded(numbers: Vec<(u64, u64)>) -> Record {
        let number = numbers.iter().find(|(node, _)| *node == 1).unwrap().1;
        let numbers = Numbers::new(numbers).unwrap();
        let mark = Mark::of(&numbers);
        let numbers = Some(numbers);
        let stage = Stage::Founded { mark, numbers };
        Record { number, stage }
    }

    #[test]
    fn every_stage_of_the_founding_is_written_and_read() {
        let dir = TempDir::new();
        let mut settings = settings();
        settings.data_dir = dir.0.clone();
        settings.cluster_state = ClusterState::New;
        drop(
            settings
                .prepare(4, client(6379))
                .unwrap()
                .open(&dir.0)
                .unwrap(),
        );
        let (mut meta, _) = NodeMeta::read(&dir.0).unwrap().unwrap();
        let number = meta.founding.number;
        let lines = |meta: &NodeMeta| {
            let text = meta.encode();
            let from = text.find("founding ").unwrap();
            let to = text.find("logs 0 0 0 0\nchecksum ").unwrap();
            text[from..to].to_owned()
        };
        let none = "0000000000000000";
        let alone = format!("founding alone {number:016x} {none}\nfounders 0\n");
        assert_eq!(lines(&meta), alone);
        let given = vec![(1, number), (2, 0x22), (3, 0x33)];
        let numbers = Numbers::new(given.clone()).unwrap();
        let founders = format!(
            "founders 3\nfounder 1 {number:016x}\nfounder 2 0000000000000022\n\
             founder 3 0000000000000033\n"
        );
        meta.founded(
            Record {
                number,
                stage: Stage::Prepared(numbers),
            },
            false,
        );
        let prepared = format!("founding prepared {number:016x} {none}\n{founders}");
        assert_eq!(lines(&meta), prepared);
        meta.write(&dir.0).unwrap();
        assert_eq!(NodeMeta::read(&dir.0).unwrap().unwrap().0, meta);

        // Until it is founded, it is so with the nodes it began with only.
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(!claim.roster().founding(1).founder());
        drop(claim);
        let first = settings.peers.clone();
        settings.peers.pop();
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(matches!(error, Error::Unfounded { .. }), "{error}");
        for part in [
            PEERS,
            "1=10.0.0.1:7000,2=10.0.0.2:7000. ",
            "empty the data directory",
        ] {
            assert!(error.to_string().contains(part), "'{part}': {error}");
        }

        // A founder is a member like any other, whatever `--peers` says
        // from now on.
        meta.founded(founded(given), false);
        let mark = meta.founding.mark().unwrap();
        let text = format!("founding founded {number:016x} {mark}\n{founders}");
        assert_eq!(lines(&meta), text);
        assert_eq!(meta.catching_up, None);
        meta.write(&dir.0).unwrap();
        assert_eq!(NodeMeta::read(&dir.0).unwrap().unwrap().0, meta);
        settings.cluster_state = ClusterState::Existing;
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(claim.roster().founding(1).founder());
        drop(claim);
        settings.peers = first;

        // One that comes back empty finds another number for itself, and
        // has every shard to catch up, by the very write that says so.
        meta.founding = Record {
            number: 0x44,
            stage: Stage::Alone,
        };
        let mut lost = founded(vec![(1, number), (2, 0x22), (3, 0x33)]);
        lost.number = 0x44;
        meta.founded(lost, false);
        assert_eq!(meta.catching_up, CatchingUp::all(Began::Back, 4));
        assert!(lines(&meta).ends_with("founder 3 0000000000000033\ncatching-up back 0 1 2 3\n"));
        meta.write(&dir.0).unwrap();
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(!claim.roster().founding(1).founder());
        assert_eq!(claim.roster().began(3), Some(Began::Back));

        // It had the members it was started with. If it is not known that
        // they are those of the cluster, it has none from now on, and has
        // come back all the same.
        assert_eq!(claim.roster().first, table_of(&meta.peers));
        drop(claim);
        let mut unsure = meta.clone();
        unsure.founding = Record {
            number: 0x44,
            stage: Stage::Alone,
        };
        unsure.catching_up = None;
        let told = Record {
            number: 0x44,
            stage: Record::unmarked().stage,
        };
        unsure.founded(told, true);
        unsure.write(&dir.0).unwrap();
        assert_eq!(NodeMeta::read(&dir.0).unwrap().unwrap().0, unsure);
        let claim = settings.prepare(4, client(6379)).unwrap();
        let roster = claim.roster();
        assert!(roster.first.is_empty() && roster.known.is_empty());
        assert_eq!(roster.began(3), Some(Began::Back));
        assert_eq!(roster.hints, settings.peers);
        assert!(roster.founding(1).says().founders.is_empty());
        drop(claim);

        // One that joins has the founders from the node that told it.
        let mut joins = unsure.clone();
        joins.founding = Record::joining();
        joins.catching_up = CatchingUp::all(Began::Join, 4);
        let mut told = meta.founding.clone();
        told.number = 0;
        joins.founded(told, false);
        assert!(lines(&joins).contains("\nfounders 3\nfounder 1 "));
        assert_eq!(joins.catching_up, CatchingUp::all(Began::Join, 4));
        joins.write(&dir.0).unwrap();
        assert_eq!(NodeMeta::read(&dir.0).unwrap().unwrap().0, joins);
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(!claim.roster().founding(1).founder());
        assert_eq!(claim.roster().founding(1).says().founders, [1, 2, 3]);
        drop(claim);

        // What no node writes is a damaged file.
        let good = lines(&meta);
        let path = Path::new("f");
        let with = |lines: &str| {
            sealed(
                &meta
                    .encode()
                    .split("checksum ")
                    .next()
                    .unwrap()
                    .replace(&good, lines),
            )
        };
        assert!(NodeMeta::decode(with(&good).as_bytes(), path).is_ok());
        let one = format!("{none}\nfounders 0\n");
        for line in [
            String::new(),
            format!("founding alone {one}"),
            format!("founding joining 0000000000000001 {one}"),
            format!("founding prepared 0000000000000001 {one}"),
            format!("founding begun 0000000000000001 {one}"),
            format!("founding founded 0000000000000001 {one} x"),
            good.replace("founders 3", "founders 2"),
            good.replace("founder 2 ", "founder 4 "),
            good.replace("founder 2 ", "founder x "),
            good.replace(&mark.to_string(), none),
            good.replace("000022", "000023"),
        ] {
            let error = NodeMeta::decode(with(&line).as_bytes(), path).unwrap_err();
            assert!(matches!(error, Error::Damaged { .. }), "{line}: {error}");
        }
    }

    #[test]
    fn a_node_that_is_alone_is_told_that_it_is_new_like_any_other() {
        let dir = TempDir::new();
        let mut settings = with(&["--peers", "1=10.0.0.1:7000"]).unwrap().unwrap();
        settings.data_dir = dir.0.join("data");
        // Its cluster may have grown, and it may have lost its disk.
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(matches!(error, Error::NoMeta { .. }), "{error}");
        settings.cluster_state = ClusterState::New;
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(claim.first_start());
        drop(claim.open(&settings.data_dir).unwrap());
        settings.cluster_state = ClusterState::Existing;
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
            "shardcoredb-node-meta 4\ncluster-id 7\nnode-id 1\nthreads 4\n\
             shard-layout {SHARD_LAYOUT:016x}\nlog-format 2\nentry-format 1\n\
             snapshot-format 3\npeers 3\npeer 1 10.0.0.1:7000\npeer 2 10.0.0.2:7000\n\
             peer 3 10.0.0.3:7000\nmembers-epoch 0\nhighest-id 3\nmembers 3\n\
             member 1 10.0.0.1:7000 voter\nmember 2 10.0.0.2:7000 voter\n\
             member 3 10.0.0.3:7000 voter\n\
             founding alone 0000000000000001 0000000000000000\nfounders 0\nchecksum "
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
    /// difference.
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
        // Nor is another `--peers` a difference after the first start.
        assert_eq!(of(&other.concat()).open(&dir.0).unwrap(), Opened::Matched);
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
        // Other nodes in `--peers` are not a difference: the members are
        // those of the directory.
        let dir = TempDir::new();
        of(&[], 4).open(&dir.0).unwrap();
        for peers in [
            "1=10.0.0.1:7000,2=10.0.0.2:7000,3=10.0.0.3:7000,4=10.0.0.4:7000,5=10.0.0.5:7000",
            "1=10.0.0.1:7000",
            "1=10.0.0.1:7000,2=10.0.0.2:7000,3=10.0.0.9:7000",
            "3=10.0.0.3:7000,1=10.0.0.1:7000,2=10.0.0.2:7000",
        ] {
            assert_eq!(
                of(&["--peers", peers], 4).open(&dir.0).unwrap(),
                Opened::Matched
            );
        }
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
            [difference("the version of the snapshot format", "3", "9")]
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
            "the field 'members-epoch' is missing",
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

        // The members of today.
        damaged(
            field("members-epoch 0\n", "").as_bytes(),
            "the field 'members-epoch' is missing",
        );
        damaged(
            field("highest-id 3", "highest-id three").as_bytes(),
            "the field 'highest-id' has the value 'three'",
        );
        damaged(
            field("members 3", "members 4").as_bytes(),
            "the field 'member' is missing",
        );
        damaged(
            field("members 3", "members 2").as_bytes(),
            "the field 'founding' is missing",
        );
        damaged(
            field(
                "member 2 10.0.0.2:7000 voter",
                "member 2 10.0.0.2:7000 leader",
            )
            .as_bytes(),
            "the field 'member' has the value '2 10.0.0.2:7000 leader'",
        );
        damaged(
            field("member 2 10.0.0.2:7000 voter", "member 2 10.0.0.2:7000").as_bytes(),
            "the field 'member' has the value '2 10.0.0.2:7000'",
        );
        damaged(
            field("member 2 10.0.0.2:7000 voter", "member 2 10.0.0.2 voter").as_bytes(),
            "the field 'member' has the value '2 10.0.0.2 voter'",
        );
        damaged(
            field(
                "member 2 10.0.0.2:7000 voter",
                "member 1 10.0.0.2:7000 voter",
            )
            .as_bytes(),
            "its members are not in ascending order of their ids",
        );
        damaged(
            field("highest-id 3", "highest-id 2").as_bytes(),
            "it has a member above its highest id",
        );
        // Not the highest of its members: an id that was a member once.
        let dir = TempDir::new();
        fs::write(dir.meta(), field("highest-id 3", "highest-id 9")).unwrap();
        let (read, version) = NodeMeta::read(&dir.0).unwrap().unwrap();
        assert_eq!((read.members.highest_id(), version), (9, META_VERSION));
    }

    /// The members of `settings()` after node 3 was removed and node 4
    /// added as a learner.
    fn changed() -> MemberTable {
        let table = table_of(&settings().peers);
        let table = table.change(&MemberChange::Remove { id: 3 }).unwrap();
        let add = MemberChange::Add {
            id: 4,
            address: "10.0.0.4:7000".to_owned(),
        };
        table.change(&add).unwrap()
    }

    #[test]
    fn the_members_of_today_are_written_beside_those_the_node_began_with() {
        let dir = TempDir::new();
        let mut meta = NodeMeta::of(&settings(), 4);
        meta.founding = Record::unmarked();
        meta.open(&dir.0).unwrap();
        let first = meta.peers.clone();
        meta.members = changed();
        meta.write(&dir.0).unwrap();
        assert!(!dir.0.join(META_TMP_NAME).exists());
        let text = fs::read_to_string(dir.meta()).unwrap();
        let expected = "peers 3\npeer 1 10.0.0.1:7000\npeer 2 10.0.0.2:7000\n\
             peer 3 10.0.0.3:7000\nmembers-epoch 2\nhighest-id 4\nmembers 3\n\
             member 1 10.0.0.1:7000 voter\nmember 2 10.0.0.2:7000 voter\n\
             member 4 10.0.0.4:7000 learner\nfounding founded 0000000000000000 0000000000000000\n\
             founders 0\nchecksum ";
        assert!(text.contains(expected), "{text}");
        let (read, version) = NodeMeta::read(&dir.0).unwrap().unwrap();
        assert_eq!((&read, version), (&meta, META_VERSION));
        // However often the members change, the first ones stay.
        for _ in 0..3 {
            let (mut read, _) = NodeMeta::read(&dir.0).unwrap().unwrap();
            let promote = MemberChange::Promote { id: 4 };
            read.members = read.members.change(&promote).unwrap_or(changed());
            read.write(&dir.0).unwrap();
            assert_eq!(NodeMeta::read(&dir.0).unwrap().unwrap().0.peers, first);
        }

        // The next start goes by them: the identity is compared, and the
        // roster has both lists.
        let mut settings = settings();
        settings.data_dir = dir.0.clone();
        let claim = settings.prepare(4, client(6379)).unwrap();
        let roster = claim.roster();
        assert_eq!(roster.first, table_of(&first));
        assert_eq!(roster.known.voters(), [1, 2, 4]);
        assert_eq!(roster.known.epoch(), 3);
        assert_eq!(roster.listen, Some(client(7000)));
        // `--peers` still names node 3 and not node 4: said, not refused.
        let [warning] = claim.warnings() else {
            panic!("{:?}", claim.warnings());
        };
        for part in [
            PEERS,
            "1=10.0.0.1:7000,2=10.0.0.2:7000,4=10.0.0.4:7000",
            "3 changes since the cluster began",
        ] {
            assert!(warning.contains(part), "'{part}' is not in: {warning}");
        }
        // Whom a shard connects to: its members, and of the rest only
        // nodes that may have been added since.
        let ids = |peers: Vec<Peer>| peers.iter().map(|peer| peer.id).collect::<Vec<_>>();
        assert_eq!(ids(roster.others(1, &roster.known)), [2, 4]);
        assert_eq!(ids(roster.others(1, &roster.first)), [2, 3, 4]);
        assert_eq!(ids(roster.others(1, &MemberTable::default())), [2, 3, 4]);
        let mut hinted = roster.clone();
        hinted.hints.push(Peer::at(9, "10.0.0.9:7000").unwrap());
        assert_eq!(ids(hinted.others(1, &roster.known)), [2, 4, 9]);
        drop(claim);

        // The same members on the command line: nothing to say.
        settings.peers = peers_of(&NodeMeta::read(&dir.0).unwrap().unwrap().0.members);
        assert!(
            settings
                .prepare(4, client(6379))
                .unwrap()
                .warnings()
                .is_empty()
        );
        // The identity is still compared.
        settings.cluster_id = 8;
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(matches!(error, Error::Mismatch { .. }), "{error}");
        settings.cluster_id = 7;
        // Where the node listens is what this start says: its own entry
        // in `--peers`, or `--peer-listen`; never what the members say
        // of it, which is where the others reach it.
        settings.peers[0].port = 7500;
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert_eq!(claim.roster().listen, Some(client(7500)));
        assert_eq!(
            claim.roster().known.get(1).unwrap().address,
            "10.0.0.1:7000"
        );
        assert_eq!(claim.warnings().len(), 1, "{:?}", claim.warnings());
        drop(claim);
        settings.peer_listen = Some("0.0.0.0:7600".parse().unwrap());
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert_eq!(claim.roster().listen, settings.peer_listen);
    }

    #[test]
    fn the_shards_that_have_not_caught_up_are_named_until_they_have() {
        let dir = TempDir::new();
        let mut settings = settings();
        settings.data_dir = dir.0.clone();
        settings.cluster_state = ClusterState::Join;
        // The first start of a node that joins names every shard, before
        // any of them runs.
        let claim = settings.prepare(4, client(6379)).unwrap();
        for shard in 0..4 {
            assert_eq!(claim.roster().began(shard), Some(Began::Join));
        }
        assert_eq!(claim.roster().began(4), None);
        drop(claim.open(&dir.0).unwrap());
        let (mut meta, _) = NodeMeta::read(&dir.0).unwrap().unwrap();
        assert_eq!(meta.catching_up, CatchingUp::all(Began::Join, 4));

        // A shard that has caught up is taken off, and the next start
        // knows which have not.
        meta.catching_up = CatchingUp::without(&meta.catching_up, 2);
        meta.catching_up = CatchingUp::without(&meta.catching_up, 0);
        meta.write(&dir.0).unwrap();
        let text = fs::read_to_string(dir.meta()).unwrap();
        assert!(
            text.contains("founders 0\ncatching-up join 1 3\nlogs 0 0 0 0\nchecksum "),
            "{text}"
        );
        settings.cluster_state = ClusterState::Existing;
        let claim = settings.prepare(4, client(6379)).unwrap();
        let began: Vec<_> = (0..4).map(|shard| claim.roster().began(shard)).collect();
        assert_eq!(began, [None, Some(Began::Join), None, Some(Began::Join)]);
        drop(claim);

        // With the last one the line is gone, and stays gone.
        meta.catching_up = CatchingUp::without(&meta.catching_up, 3);
        meta.catching_up = CatchingUp::without(&meta.catching_up, 1);
        assert_eq!(meta.catching_up, None);
        meta.write(&dir.0).unwrap();
        let text = fs::read_to_string(dir.meta()).unwrap();
        assert!(!text.contains("catching-up"), "{text}");
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!((0..4).all(|shard| claim.roster().began(shard).is_none()));
        assert_eq!(NodeMeta::read(&dir.0).unwrap().unwrap().0, meta);

        // A line that the server would not write is a damaged file.
        let good = "catching-up join 1 3\n";
        let with = |line: &str| {
            let mut meta = NodeMeta::of(&settings, 4);
            meta.catching_up = Some(CatchingUp {
                began: Began::Join,
                shards: vec![1, 3],
            });
            let text = meta.encode();
            let body = text.split("checksum ").next().unwrap().replace(good, line);
            sealed(&body)
        };
        let path = Path::new("f");
        assert!(NodeMeta::decode(with(good).as_bytes(), path).is_ok());
        for line in [
            "catching-up join\n",
            "catching-up join 3 1\n",
            "catching-up join 1 1\n",
            "catching-up join 1 4\n",
            "catching-up again 1 3\n",
            "catching-up join 1 x\n",
            "catching-up join 1 3\ncatching-up join 1 3\n",
        ] {
            let error = NodeMeta::decode(with(line).as_bytes(), path).unwrap_err();
            assert!(matches!(error, Error::Damaged { .. }), "{line}: {error}");
        }
    }

    #[test]
    fn a_file_of_an_earlier_version_is_read_and_brought_forward() {
        let dir = TempDir::new();
        let mut settings = settings();
        settings.data_dir = dir.0.clone();
        let mut old = NodeMeta::of(&settings, 4);
        old.snapshot_format = REPLICATED_IDS_FORMAT_VERSION;
        let text = old.encode_as(META_VERSION_1);
        assert!(text.starts_with("shardcoredb-node-meta 1\ncluster-id 7\n"));
        assert!(text.contains("snapshot-format 2\npeers 3\n") && !text.contains("member"));
        fs::write(dir.meta(), &text).unwrap();

        // Read as the file of a cluster whose members never changed.
        let (read, version) = NodeMeta::read(&dir.0).unwrap().unwrap();
        assert_eq!(version, META_VERSION_1);
        // It is founded, without a mark.
        let mut expected = NodeMeta {
            founding: Record::unmarked(),
            ..NodeMeta::of(&settings, 4)
        };
        assert_eq!(read, expected);
        // That server had begun the logs, and the start writes down that
        // they are there.
        logs::create(&dir.0, read.identity()).unwrap();
        expected.logs = Some(vec![0; 4]);
        // Checked like any other, and left alone until the server starts.
        let error = settings.prepare(8, client(6379)).unwrap_err();
        assert!(matches!(error, Error::Mismatch { .. }), "{error}");
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(!claim.first_start() && claim.warnings().is_empty());
        assert_eq!(claim.roster().first, claim.roster().known);
        assert_eq!(fs::read_to_string(dir.meta()).unwrap(), text);
        assert!(claim.roster().catching_up.is_none());
        assert_eq!(claim.roster().founding.mark(), Some(Mark::NONE));
        drop(claim.open(&dir.0).unwrap());
        assert_eq!(fs::read_to_string(dir.meta()).unwrap(), expected.encode());
        assert_eq!(
            NodeMeta::read(&dir.0).unwrap().unwrap().1,
            META_VERSION,
            "written anew"
        );
        // So is a file of version 2, which has the members of today.
        old.snapshot_format = REPLICATED_FORMAT_VERSION;
        let text = old.encode_as(META_VERSION_2);
        assert!(text.contains("\nhighest-id 3\n") && !text.contains("founding"));
        fs::write(dir.meta(), &text).unwrap();
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert_eq!(claim.roster().founding, Record::unmarked());
        drop(claim.open(&dir.0).unwrap());
        assert_eq!(fs::read_to_string(dir.meta()).unwrap(), expected.encode());
        // A start that says the cluster is new is refused.
        settings.cluster_state = ClusterState::New;
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(matches!(error, Error::NotNew { .. }), "{error}");
        settings.cluster_state = ClusterState::Existing;
        old.snapshot_format = REPLICATED_IDS_FORMAT_VERSION;
        let text = old.encode_as(META_VERSION_1);
        // A file of version 1 with something of version 2 in it is not
        // one.
        let mixed = text.replace("checksum", "members-epoch 0\nchecksum");
        fs::write(dir.meta(), mixed).unwrap();
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(matches!(error, Error::Damaged { .. }), "{error}");
    }

    /// A data directory of two shards that were opened, and its settings.
    fn opened(dir: &TempDir) -> Settings {
        let mut settings = settings();
        settings.data_dir = dir.0.clone();
        settings.cluster_state = ClusterState::New;
        drop(settings.prepare(2, client(6379)).unwrap().open(&dir.0));
        settings.cluster_state = ClusterState::Existing;
        settings
    }

    /// Log file `number` of `shard`, with something behind its header.
    fn log_file(dir: &TempDir, shard: u32, number: u64) {
        let (stored, _) = NodeMeta::read(&dir.0).unwrap().unwrap();
        let header = wal::SegmentHeader {
            identity: wal::Identity {
                shard,
                ..stored.identity()
            },
            sequence: number,
            first_index: number * 10 + 1,
        };
        let mut bytes = Vec::new();
        header.encode(&mut bytes);
        bytes.extend_from_slice(&[1; 40]);
        let path = dir.0.join(format!("shard-{shard}"));
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join(logs::segment_name(header.first_index)), bytes).unwrap();
    }

    /// What a start says is missing of the shards of `dir`.
    fn missing(settings: &Settings) -> Vec<String> {
        match settings.prepare(2, client(6379)) {
            Ok(_) => Vec::new(),
            Err(Error::ShardsLost { missing, .. }) => missing,
            Err(error) => panic!("{error}"),
        }
    }

    #[test]
    fn a_start_that_finds_the_logs_of_some_shards_gone_names_each_of_them() {
        let dir = TempDir::new();
        let settings = opened(&dir);
        let (mut stored, _) = NodeMeta::read(&dir.0).unwrap().unwrap();
        assert_eq!(stored.logs, Some(vec![0, 0]));
        assert!(stored.encode().contains("\nlogs 0 0\nchecksum "));
        // A server that went down before any shard had written a record.
        assert!(missing(&settings).is_empty());

        fs::remove_dir_all(dir.0.join("shard-1")).unwrap();
        let gone = "the directory shard-1 is not there";
        assert_eq!(missing(&settings), [gone]);
        fs::create_dir(dir.0.join("shard-1")).unwrap();
        assert_eq!(missing(&settings), ["shard-1 holds no log file"]);
        // A snapshot without the log behind it is not enough.
        fs::write(dir.0.join("shard-1/shard-1.snap"), b"x").unwrap();
        assert_eq!(missing(&settings), ["shard-1 holds no log file"]);
        fs::remove_dir_all(dir.0.join("shard-0")).unwrap();
        fs::remove_dir_all(dir.0.join("shard-1")).unwrap();
        let both = ["the directory shard-0 is not there", gone];
        assert_eq!(missing(&settings), both);

        let error = settings.prepare(2, client(6379)).unwrap_err().to_string();
        assert!(error.contains(&both.join("; ")), "{error}");
        assert!(error.contains("--cluster-state join"), "{error}");
        assert!(!error.contains("very first start"), "{error}");
        // Nothing was written by all of that.
        assert!(!dir.0.join("shard-0").exists());

        // The newest files: a log that is shorter than the file says.
        (0..3).for_each(|number| log_file(&dir, 0, number));
        log_file(&dir, 1, 0);
        stored.logs = Some(vec![3, 1]);
        stored.write(&dir.0).unwrap();
        assert!(missing(&settings).is_empty());
        let only = dir.0.join("shard-1").join(logs::segment_name(1));
        let whole = fs::read(&only).unwrap();
        fs::write(&only, &whole[..wal::SEGMENT_HEADER_LEN]).unwrap();
        let empty = "the newest log file in shard-1, number 0, has lost its records";
        assert_eq!(missing(&settings), [empty]);
        fs::write(&only, whole).unwrap();
        let newest = dir.0.join("shard-0").join(logs::segment_name(21));
        fs::write(&newest, b"no header").unwrap();
        let file = "the log file wal-0000000000000015.log in shard-0 does not begin as one";
        assert_eq!(missing(&settings), [file]);
        fs::remove_file(newest).unwrap();
        let short = "the newest log file in shard-0 is number 1, and number 2 was written";
        assert_eq!(missing(&settings), [short]);
    }

    #[test]
    fn shards_that_have_changed_places_are_refused() {
        let dir = TempDir::new();
        let settings = opened(&dir);
        let at = |name: &str| dir.0.join(name);
        fs::rename(at("shard-0"), at("aside")).unwrap();
        fs::rename(at("shard-1"), at("shard-0")).unwrap();
        fs::rename(at("aside"), at("shard-1")).unwrap();
        let missing = missing(&settings);
        assert_eq!(missing.len(), 2);
        let first = "shard-0 holds a log of shard 1 of 2 of node";
        assert!(missing[0].starts_with(first), "{missing:?}");
    }

    #[test]
    fn a_first_start_that_ended_early_is_taken_as_long_as_no_shard_has_run() {
        let dir = TempDir::new();
        let settings = opened(&dir);
        let (stored, _) = NodeMeta::read(&dir.0).unwrap().unwrap();
        let unrecorded = NodeMeta {
            logs: None,
            ..stored.clone()
        };
        let version_3 = NodeMeta {
            founding: Record::unmarked(),
            ..unrecorded.clone()
        };
        let version_3 = version_3.encode_as(META_VERSION_3);
        assert!(!version_3.contains("logs"));
        for text in [unrecorded.encode(), version_3] {
            let begin = || {
                let _ = fs::remove_dir_all(dir.0.join("shard-0"));
                let _ = fs::remove_dir_all(dir.0.join("shard-1"));
                fs::write(dir.meta(), &text).unwrap();
            };
            // It ended before the logs were made, or while they were.
            begin();
            fs::create_dir(dir.0.join("shard-0")).unwrap();
            let cut = dir.0.join("shard-0").join(logs::segment_name(1));
            fs::write(&cut, [0; 7]).unwrap();
            drop(settings.prepare(2, client(6379)).unwrap().open(&dir.0));
            let (read, version) = NodeMeta::read(&dir.0).unwrap().unwrap();
            assert_eq!((read.logs, version), (Some(vec![0, 0]), META_VERSION));
            assert_eq!(fs::read(&cut).unwrap().len(), wal::SEGMENT_HEADER_LEN);

            // No log file at all: the server of this version makes them
            // later than the file, one before it did so at once.
            begin();
            let none =
                ["shard-0", "shard-1"].map(|name| format!("the directory {name} is not there"));
            let earlier = !text.starts_with(&format!("{META_MAGIC} {META_VERSION}\n"));
            assert_eq!(missing(&settings), if earlier { &none[..] } else { &[] });
            if earlier {
                let said = settings.prepare(2, client(6379)).unwrap_err().to_string();
                assert!(said.contains("the very first start of this node"), "{said}");
            }

            // One shard has run, so both have: the other one is missed.
            begin();
            log_file(&dir, 1, 4);
            assert_eq!(missing(&settings), ["the directory shard-0 is not there"]);
            // With both there, the start goes on with what they hold.
            log_file(&dir, 0, 0);
            drop(settings.prepare(2, client(6379)).unwrap().open(&dir.0));
            assert!(missing(&settings).is_empty());
        }
    }

    #[test]
    fn a_node_joins_on_an_empty_directory_only() {
        let dir = TempDir::new();
        let mut settings = settings();
        settings.cluster_state = ClusterState::Join;
        settings.node_id = 3;
        settings.data_dir = dir.0.join("data");

        // No directory, and an empty one.
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(claim.first_start() && !settings.data_dir.exists());
        drop(claim);
        fs::create_dir(&settings.data_dir).unwrap();
        let claim = settings.prepare(4, client(6379)).unwrap();
        // It begins with no members, and has `--peers` to find some.
        let roster = claim.roster().clone();
        assert!(roster.first.is_empty() && roster.known.is_empty());
        assert_eq!(roster.hints, settings.peers);
        assert_eq!(roster.listen, Some(client(7000)));
        let others = roster.others(3, &MemberTable::default());
        assert_eq!(&others[..], &settings.peers[..2]);
        assert!(claim.meta().peers.is_empty() && claim.meta().members.is_empty());
        drop(claim.open(&settings.data_dir).unwrap());
        let text = fs::read_to_string(settings.data_dir.join(META_NAME)).unwrap();
        assert!(
            text.contains(
                "\npeers 0\nmembers-epoch 0\nhighest-id 0\nmembers 0\n\
                 founding joining 0000000000000000 0000000000000000\nfounders 0\n\
                 catching-up join 0 1 2 3\nlogs 0 0 0 0\nchecksum "
            ),
            "{text}"
        );

        // Not a second time, and not on what a node left.
        let refused = |settings: &Settings, part: &str| {
            let error = settings.prepare(4, client(6379)).unwrap_err();
            let message = error.to_string();
            assert!(matches!(error, Error::NotEmpty { .. }), "{message}");
            for part in [part, "--cluster-state join", "without --cluster-state join"] {
                assert!(message.contains(part), "'{part}' is not in: {message}");
            }
        };
        refused(&settings, "node.meta, the file of a node that has started");
        fs::remove_file(settings.data_dir.join(META_NAME)).unwrap();
        for shard in ["shard-0", "shard-2", "shard-3"] {
            fs::remove_dir_all(settings.data_dir.join(shard)).unwrap();
        }
        refused(&settings, "shard-1, the logs and snapshots of a shard");
        fs::remove_dir_all(settings.data_dir.join("shard-1")).unwrap();
        fs::write(settings.data_dir.join("notes"), "x").unwrap();
        refused(&settings, "'notes'");
        fs::remove_file(settings.data_dir.join("notes")).unwrap();

        // The later starts are those of any node, with no members of its
        // own until it is told: `--peers` is all it has, and says nothing.
        drop(
            settings
                .prepare(4, client(6379))
                .unwrap()
                .open(&settings.data_dir),
        );
        settings.cluster_state = ClusterState::Existing;
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(!claim.first_start() && claim.warnings().is_empty());
        assert!(claim.roster().first.is_empty() && claim.roster().known.is_empty());
        assert_eq!(claim.roster().hints.len(), 3);
        drop(claim);
        // Once told, it has the members of today and still none it began
        // with.
        let (mut meta, _) = NodeMeta::read(&settings.data_dir).unwrap().unwrap();
        let add = MemberChange::Add {
            id: 3,
            address: "10.0.0.3:7000".to_owned(),
        };
        let two = table_of(&settings.peers[..2]);
        meta.members = two.change(&add).unwrap();
        meta.write(&settings.data_dir).unwrap();
        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(claim.roster().first.is_empty());
        assert_eq!(claim.roster().known.learners(), [3]);
    }

    #[test]
    fn a_node_that_was_removed_is_not_started_again() {
        let dir = TempDir::new();
        let mut settings = settings();
        settings.data_dir = dir.0.clone();
        settings.node_id = 3;
        let mut meta = NodeMeta::of(&settings, 4);
        meta.open(&dir.0).unwrap();
        meta.members = changed();
        meta.write(&dir.0).unwrap();
        let error = settings.prepare(4, client(6379)).unwrap_err();
        assert!(matches!(error, Error::Removed { .. }), "{error}");
        assert_eq!(
            error.to_string(),
            "node 3 is no longer a member of cluster 7: it was removed (members: 1, 2, 4). The \
             server stops; its data directory is of no further use"
        );
        // The others start.
        settings.node_id = 1;
        let mut meta = NodeMeta::of(&settings, 4);
        meta.members = changed();
        meta.write(&dir.0).unwrap();
        assert!(settings.prepare(4, client(6379)).is_ok());
    }

    #[test]
    fn a_file_of_another_version_is_not_read() {
        let dir = TempDir::new();
        fs::write(
            dir.meta(),
            sealed("shardcoredb-node-meta 5\ncluster-id 7\n"),
        )
        .unwrap();
        let error = NodeMeta::of(&settings(), 4).open(&dir.0).unwrap_err();
        let message = error.to_string();
        assert!(matches!(error, Error::MetaVersion { .. }), "{message}");
        assert!(
            message.contains("has format version 5, this server reads the versions 1 to 4"),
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
    fn a_start_syncs_the_directory_before_it_goes_by_the_file_in_it() {
        let dir = TempDir::new();
        let mut settings = settings();
        settings.data_dir = dir.0.clone();
        settings.cluster_state = ClusterState::New;
        drop(settings.prepare(4, client(6379)).unwrap().open(&dir.0));

        let claim = settings.prepare(4, client(6379)).unwrap();
        assert!(!claim.first_start());
        // A directory that cannot be synced: it is not there any more.
        fs::remove_dir_all(&dir.0).unwrap();
        let error = claim.open(&dir.0).unwrap_err();
        assert!(
            matches!(&error, Error::Io { action: "sync", path, .. } if *path == dir.0),
            "{error}"
        );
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
