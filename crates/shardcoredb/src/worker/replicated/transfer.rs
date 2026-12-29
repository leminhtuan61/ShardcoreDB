//! Snapshots that travel between the nodes of a shard's group.
//!
//! The member decides when: it asks for the bytes of a snapshot that a
//! node needs which is too far behind for the log
//! ([`Output::reads`](shardcoredb_replication::shard::Output::reads)), and
//! it says what to do about a snapshot that arrives
//! ([`Output::loads`](shardcoredb_replication::shard::Output::loads)).
//! [`Transfers`] does both for the loop of the shard's thread. What
//! travels is the snapshot file of the sender, byte for byte.
//!
//! # Sending
//!
//! A piece is at most [`CHUNK_BYTES`] long and is read from the snapshot
//! file that ends at the entry the member names, with a read that blocks:
//! one piece per iteration, of a file the shard wrote itself. The file is
//! kept open for as long as a node is being sent it, so a later snapshot
//! of the shard, which removes the file, does not end the transfer. If
//! the file is gone before the first piece, or cannot be read, the member
//! is told ([`Replica::snapshot_unread`]) and the protocol tries again
//! with the snapshot the shard has then.
//!
//! The member asks for the next piece when it is told that the one before
//! has left ([`Replica::snapshot_sent`]). It is told once the frames were
//! handed to the connection and that connection has at most
//! [`SEND_AHEAD`] bytes the kernel has not taken: a snapshot travels as
//! fast as the other node takes it and is never dropped for a full
//! output, and the other frames of the shard go in between.
//!
//! # Installing
//!
//! ```text
//! Load::Begin   give up a snapshot of its own that the shard is writing,
//!               replace the store by an empty one, create
//!               "snap-<index>-<term>.scdb.tmp"
//! Load::Chunk   append to the file; load the keys the bytes complete
//! Load::End     on another thread: fsync, rename, fsync of the directory
//!               then: snapshot_loaded, and the older snapshot files go
//! Load::Abort   remove the temporary file, replace the store by an empty
//!               one
//! ```
//!
//! The bytes are checked as they are loaded, by the loader that reads a
//! snapshot file at the start of the server: a file of another shard or
//! layout, a checksum that does not match, an end that does not agree
//! with the beginning, or a snapshot that is not the one that was
//! announced make the load fail ([`Replica::snapshot_load_failed`]), and
//! the member asks for another.
//!
//! **Nothing here makes the thread wait for the disk longer than a write
//! into the page cache.** The sync of the file, the rename and the sync of
//! the directory run on a thread of their own, and the loop looks every
//! millisecond whether they are done; a store that holds many keys is
//! dropped on a thread of its own as well. The steps of the member that
//! come meanwhile wait in their order.
//!
//! **What is on the disk stays usable.** The snapshot the shard had, and
//! its log, are untouched until the new file is durable under its final
//! name. A node that goes down before that starts from what it had and is
//! sent the snapshot again; one that goes down after it starts from the
//! new snapshot, whether or not its log has the mark of it yet.

use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::thread;

use shardcoredb_replication::shard::{Load, SnapshotMeta, SnapshotRead};
use shardcoredb_storage::{Engine, SetCondition, SetExpiry, SetOptions, ShardStore};

use crate::dispatch::SHARD_LAYOUT;
use crate::dispatch::replicated::Replica;
use crate::killpoint;
use crate::persist::Shard;
use crate::shardsnap::file_name;
use crate::snapshot::{Expiry, ShardFile, ShardLoader, Step, TMP_SUFFIX};

/// The most bytes of a snapshot that travel in one frame, and so the most
/// that one iteration reads from a file or loads into the store.
pub(super) const CHUNK_BYTES: usize = 256 * 1024;

/// The next piece of a snapshot is read once the connection to its node
/// has at most this many bytes that the kernel has not taken.
const SEND_AHEAD: usize = 1 << 20;

/// How many records the loader passes on at a time.
const LOAD_RECORDS: usize = 4096;

/// A store with fewer keys than this is dropped where it is.
const DROP_ELSEWHERE_KEYS: usize = 4096;

/// A snapshot file that is being sent.
#[derive(Debug)]
struct Source {
    /// The log entry it ends at.
    index: u64,
    file: File,
    len: u64,
}

/// A snapshot that is arriving.
#[derive(Debug)]
struct Install {
    /// What it stands for, as the sender announced it.
    meta: SnapshotMeta,
    /// The name its file will have.
    name: String,
    /// The temporary file; `None` if it could not be created.
    file: Option<File>,
    loader: ShardLoader,
    /// The length that was announced, and how much of it has arrived.
    len: u64,
    received: u64,
    /// The beginning of the file was compared with `meta`.
    checked: bool,
    /// The loader has seen the end of the file, and it is intact.
    whole: bool,
    /// Why it will not be used; what arrives after that is not looked at.
    failed: Option<String>,
}

/// A snapshot that arrived in full and is being made durable on another
/// thread.
#[derive(Debug)]
struct Keeping {
    index: u64,
    name: String,
    file: ShardFile,
    done: Receiver<io::Result<()>>,
}

/// See the [module](self) documentation.
#[derive(Debug)]
pub(super) struct Transfers {
    /// The directory of the shard.
    dir: PathBuf,
    shard: usize,
    shards: usize,
    /// The memory limit of the shard's store, or 0.
    limit: usize,
    sources: Vec<Source>,
    /// The nodes that are being sent a snapshot, each with whether the
    /// frames of the last piece read for it were handed to its connection.
    leaving: Vec<(u64, bool)>,
    /// The steps of the member that could not be done yet.
    waiting: VecDeque<Load>,
    install: Option<Install>,
    keeping: Option<Keeping>,
}

impl Transfers {
    pub(super) fn new(dir: PathBuf, shard: usize, shards: usize, limit: usize) -> Self {
        Self {
            dir,
            shard,
            shards,
            limit,
            sources: Vec::new(),
            leaving: Vec::new(),
            waiting: VecDeque::new(),
            install: None,
            keeping: None,
        }
    }

    /// `true` while something waits that no completion announces: the
    /// loop looks again shortly.
    pub(super) fn busy(&self) -> bool {
        self.keeping.is_some() || !self.waiting.is_empty()
    }

    /// Answers the member's requests for bytes of a snapshot.
    pub(super) fn read(&mut self, store: &Shard, replica: &mut Replica, reads: &[SnapshotRead]) {
        for read in reads {
            match self.piece(store, read) {
                Ok((len, bytes)) => {
                    killpoint::reached("send-chunk");
                    replica.snapshot_bytes(read.to, read.index, read.offset, len, &bytes);
                    match self.leaving.iter_mut().find(|(node, _)| *node == read.to) {
                        Some(leaving) => leaving.1 = false,
                        None => self.leaving.push((read.to, false)),
                    }
                }
                Err(error) => {
                    eprintln!(
                        "shardcoredb: shard {}: cannot read the snapshot at log entry {} for \
                         node {}: {error}",
                        self.shard, read.index, read.to
                    );
                    replica.snapshot_unread(read.to);
                    self.lost(read.to);
                }
            }
        }
    }

    /// The bytes `read` asks for, and the length of the snapshot.
    fn piece(&mut self, store: &Shard, read: &SnapshotRead) -> io::Result<(u64, Vec<u8>)> {
        let open = self.sources.iter().position(|at| at.index == read.index);
        let at = match open {
            Some(at) => at,
            None => {
                let name = store.own_snapshot_file(read.index).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        "the shard no longer has a snapshot that ends there",
                    )
                })?;
                let file = File::open(self.dir.join(name))?;
                let len = file.metadata()?.len();
                self.sources.push(Source {
                    index: read.index,
                    file,
                    len,
                });
                self.sources.len() - 1
            }
        };
        let source = &self.sources[at];
        let left = source.len.saturating_sub(read.offset);
        let len = read.len.min(usize::try_from(left).unwrap_or(usize::MAX));
        let mut bytes = vec![0; len];
        source.file.read_exact_at(&mut bytes, read.offset)?;
        Ok((source.len, bytes))
    }

    /// The frames of this iteration, before they are handed to the
    /// connections: those of a piece that was read in the iteration before
    /// are among them.
    pub(super) fn routed(&mut self, frames: &[(u64, Vec<u8>)]) {
        for (node, routed) in &mut self.leaving {
            *routed |= frames.iter().any(|(to, _)| to == node);
        }
    }

    /// Tells the member which pieces have left, after the frames were
    /// handed to the connections; `unsent` is what the connection to a
    /// node has that the kernel has not taken. `true` if the member has
    /// something to hand out for it.
    pub(super) fn sent(&mut self, replica: &mut Replica, unsent: impl Fn(u64) -> usize) -> bool {
        if self.leaving.is_empty() && self.sources.is_empty() {
            return false;
        }
        let sending = replica.snapshots_sending();
        self.sources.retain(|at| sending.contains(&at.index));
        if sending.is_empty() {
            self.leaving.clear();
            return false;
        }
        let mut more = false;
        for (node, routed) in &mut self.leaving {
            if *routed && unsent(*node) <= SEND_AHEAD {
                replica.snapshot_sent(*node);
                *routed = false;
                more = true;
            }
        }
        more
    }

    /// The connection to `node` is gone, and with it what was on its way.
    pub(super) fn lost(&mut self, node: u64) {
        self.leaving.retain(|(to, _)| *to != node);
    }

    /// Does what the member says about a snapshot that arrives, in its
    /// order and as far as it can be done now, and looks whether a
    /// snapshot that arrived in full has become durable. Returns the file
    /// of a snapshot that the store now holds and the shard keeps.
    pub(super) fn load(
        &mut self,
        store: &mut Shard,
        replica: &mut Replica,
        loads: &mut Vec<Load>,
    ) -> Option<ShardFile> {
        self.waiting.extend(loads.drain(..));
        let mut installed = None;
        if let Some(keeping) = &self.keeping {
            let kept = match keeping.done.try_recv() {
                Err(TryRecvError::Empty) => return None,
                Ok(kept) => kept,
                Err(TryRecvError::Disconnected) => {
                    Err(io::Error::other("the thread that syncs the file has ended"))
                }
            };
            let Keeping {
                index, name, file, ..
            } = self.keeping.take()?;
            match kept {
                Ok(()) => {
                    eprintln!(
                        "shardcoredb: shard {}: loaded {} keys from a snapshot of another node \
                         that ends at log entry {index}",
                        self.shard, file.records
                    );
                    store.own_snapshot_installed(name);
                    replica.snapshot_loaded(index);
                    installed = Some(file);
                }
                Err(error) => {
                    self.failed(store, replica, index, &name, &error.to_string());
                }
            }
        }
        while self.keeping.is_none() {
            let begins = matches!(self.waiting.front(), Some(Load::Begin { .. }));
            if begins && !store.give_up_own_snapshot() {
                // Until the shard has let go of its store.
                break;
            }
            match self.waiting.pop_front() {
                None => break,
                Some(Load::Begin { meta, len }) => self.begin(store, meta, len),
                Some(Load::Chunk(bytes)) => {
                    if let Some(install) = &mut self.install
                        && install.failed.is_none()
                    {
                        killpoint::reached("install-chunk");
                        install.failed = install.take(store, &bytes).err();
                    }
                }
                Some(Load::End) => self.end(store, replica),
                Some(Load::Abort) => {
                    self.discard();
                    empty(store, self.limit, false);
                }
            }
        }
        installed
    }

    /// Removes what a snapshot that will not be used has left.
    fn discard(&mut self) {
        if let Some(install) = self.install.take() {
            drop(install.file);
            let _ = fs::remove_file(self.dir.join(format!("{}{TMP_SUFFIX}", install.name)));
        }
    }

    fn begin(&mut self, store: &mut Shard, meta: SnapshotMeta, len: u64) {
        self.discard();
        empty(store, self.limit, true);
        let name = file_name(meta.mark.index, meta.mark.term);
        let created = File::create(self.dir.join(format!("{name}{TMP_SUFFIX}")));
        let (file, failed) = match created {
            Ok(file) => (Some(file), None),
            Err(error) => (None, Some(format!("cannot create its file: {error}"))),
        };
        self.install = Some(Install {
            meta,
            name,
            file,
            loader: ShardLoader::new(len, self.shard, self.shards, SHARD_LAYOUT, Expiry::Keep),
            len,
            received: 0,
            checked: false,
            whole: false,
            failed,
        });
    }

    /// The snapshot has arrived: keeps it if it is whole.
    fn end(&mut self, store: &mut Shard, replica: &mut Replica) {
        let Some(mut install) = self.install.take() else {
            return;
        };
        let index = install.meta.mark.index;
        let short = (!install.whole || install.received != install.len)
            .then(|| "it ends before its end".to_owned());
        let problem = install.failed.take().or(short);
        let file = match (problem, install.file.take()) {
            (None, Some(file)) => file,
            (problem, _) => {
                let problem = problem.unwrap_or_else(|| "it has no file".to_owned());
                self.failed(store, replica, index, &install.name, &problem);
                return;
            }
        };
        let (dir, name) = (self.dir.clone(), install.name.clone());
        let (report, done) = mpsc::channel();
        let keep = move || -> io::Result<()> {
            killpoint::reached("install-sync");
            file.sync_all()?;
            drop(file);
            killpoint::reached("install-rename");
            fs::rename(dir.join(format!("{name}{TMP_SUFFIX}")), dir.join(&name))?;
            killpoint::reached("install-syncdir");
            File::open(&dir)?.sync_all()
        };
        let spawned = thread::Builder::new()
            .name("scdb-install".to_owned())
            .spawn(move || {
                // If nobody waits, nobody needs to know.
                let _ = report.send(keep());
            });
        match spawned {
            Ok(_) => {
                self.keeping = Some(Keeping {
                    index,
                    file: ShardFile {
                        len: install.len,
                        records: install.loader.loaded().keys,
                    },
                    name: install.name,
                    done,
                });
            }
            Err(error) => {
                let problem = format!("cannot start a thread to sync its file: {error}");
                self.failed(store, replica, index, &install.name, &problem);
            }
        }
    }

    /// A snapshot that arrived cannot be used: drops what was loaded of
    /// it and tells the member, which asks for another.
    fn failed(
        &mut self,
        store: &mut Shard,
        replica: &mut Replica,
        index: u64,
        name: &str,
        problem: &str,
    ) {
        eprintln!(
            "shardcoredb: shard {}: the snapshot of another node that ends at log entry {index} \
             cannot be used: {problem}. The shard asks for another",
            self.shard
        );
        let _ = fs::remove_file(self.dir.join(format!("{name}{TMP_SUFFIX}")));
        empty(store, self.limit, false);
        replica.snapshot_load_failed(index);
    }
}

impl Install {
    /// Takes the next bytes: into the file, and their keys into `store`,
    /// which holds them whatever its memory limit says, like the writes of
    /// the log.
    fn take(&mut self, store: &mut Shard, bytes: &[u8]) -> Result<(), String> {
        self.received += bytes.len() as u64;
        if self.received > self.len {
            return Err(format!(
                "it is longer than the {} bytes announced",
                self.len
            ));
        }
        let Some(file) = &mut self.file else {
            return Err("it has no file".to_owned());
        };
        file.write_all(bytes)
            .map_err(|error| format!("cannot write its file: {error}"))?;
        self.loader.feed(bytes);
        let now_ms = self.meta.now_ms;
        loop {
            let mut refused = None;
            let step = self.loader.step(LOAD_RECORDS, |key, value, deadline_ms| {
                let options = SetOptions {
                    condition: SetCondition::Always,
                    expiry: deadline_ms.map_or(SetExpiry::Never, SetExpiry::At),
                };
                if let Err(error) = store.set(key, value, options, now_ms) {
                    refused.get_or_insert(error);
                }
            })?;
            if let Some(error) = refused {
                return Err(format!("cannot load it: {error}"));
            }
            if !self.checked
                && let Some(header) = self.loader.header()
            {
                // The keys taken before this are dropped with the store.
                let mark = &self.meta.mark;
                let same = self.loader.last_included().is_some_and(|last| {
                    (last.index, last.term) == (mark.index, mark.term)
                        && last.voters == self.meta.voters
                });
                if !same || header.started_ms != now_ms {
                    return Err(format!(
                        "it is not the snapshot that was announced, which ends at log entry {} \
                         of term {}",
                        mark.index, mark.term
                    ));
                }
                self.checked = true;
            }
            match step {
                Step::Paused => {}
                Step::Starved => return Ok(()),
                Step::Done => {
                    self.whole = true;
                    return Ok(());
                }
            }
        }
    }
}

/// An empty store with the memory limit `limit`, or with none if that is 0.
pub(super) fn new_store(limit: usize) -> Engine {
    match limit {
        0 => Engine::new(),
        limit => Engine::with_memory_limit(limit),
    }
}

/// Replaces the store of the shard by an empty one, and drops the one it
/// had: here if it is small, and on a thread of its own otherwise, since
/// freeing every key of a large store takes long.
fn empty(store: &mut Shard, limit: usize, loading: bool) {
    let old = store.replace_store(new_store(limit), loading);
    if old.len() < DROP_ELSEWHERE_KEYS {
        return;
    }
    // If no thread can be started, the store is dropped here after all.
    let _ = thread::Builder::new()
        .name("scdb-drop".to_owned())
        .spawn(move || drop(old));
}
