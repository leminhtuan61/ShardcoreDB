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
//! file that ends at the entry the member names. **The thread does not
//! read the file itself.** Opening it and reading a piece are requests on
//! the thread's ring, on a file job of the node that the piece is for (a
//! *lane* of the shard; see `persist::replicated`), and their completions
//! arrive in the loop like any other:
//!
//! ```text
//! the member asks for a piece   open the file, if the lane does not have
//!                               it open; then a read of the piece at its
//!                               place in the file is queued
//! the read has completed        the member is given the bytes
//!                               (snapshot_bytes) and puts them into frames
//!                               in the same iteration
//! the frames are on their way   snapshot_sent: the member asks for the
//!                               next piece
//! ```
//!
//! So the loop goes on with everything else while the disk is read, and a
//! snapshot costs an iteration no more than the copy of one piece,
//! however long the file is. The file is kept open for as long as a node
//! is being sent it, so a later snapshot of the shard, which removes the
//! file, does not end the transfer. If the file is gone before the first
//! piece, cannot be read, or no longer has the length it had, the member is told
//! ([`Replica::snapshot_unread`]) and the protocol tries again with the
//! snapshot the shard has then. Every node that is sent a snapshot has a
//! lane of its own, so two nodes are sent theirs at the same time, each
//! as fast as it takes it. A node gets its lane when it is first sent a
//! snapshot, and the lane is free for another node once it has left the
//! group ([`Transfers::keep`]): the members of a group change.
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
//! **An iteration takes a bounded part.** The pieces arrive as fast as the
//! connection brings them, many in one iteration if the other node is
//! quick, and loading one means storing every key in it. An iteration
//! therefore writes and loads at most [`CHUNK_BYTES`] of what has arrived
//! (one piece, if the node that sends makes its pieces longer than that),
//! and the loop goes round again without sleeping while more waits
//! ([`Loaded::more`]), so that clients, the log and the other nodes are
//! looked after between two pieces. What has arrived and is not loaded
//! yet is kept in memory; above [`HOLD_ABOVE`] bytes of it the thread
//! stops receiving from the other nodes ([`Transfers::congested`]) until
//! it is down to [`RELEASE_BELOW`], so that the bytes wait in the kernel
//! and the sender, whose output then fills up, reads no further pieces.
//! The heartbeats of the leader wait in the kernel with them, so at every
//! tick of that time the member is told (`snapshot_waits`) and tells the
//! leader that it is there: otherwise a node that loads slowly is taken
//! for gone, the leader gives up its place if it needs the node for a
//! majority, and the snapshot is begun again by the next one.
//! That is all the memory a snapshot takes besides the store it becomes,
//! whatever its length.
//!
//! The bytes are checked as they are loaded, by the loader that reads a
//! snapshot file at the start of the server: a file of another shard or
//! layout, a checksum that does not match, an end that does not agree
//! with the beginning, or a snapshot that is not the one that was
//! announced make the load fail ([`Replica::snapshot_load_failed`]), and
//! the member asks for another.
//!
//! **Nothing here makes the thread wait for the disk longer than a write
//! of one piece into the page cache.** The sync of the file, the rename and the sync of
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
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, TryRecvError};
use std::thread;

use shardcoredb_replication::shard::{Load, SnapshotMeta, SnapshotRead};
use shardcoredb_storage::{Engine, SetCondition, SetExpiry, SetOptions, ShardStore};

use crate::dispatch::SHARD_LAYOUT;
use crate::dispatch::replicated::Replica;
use crate::filejob::{self, c_name};
use crate::killpoint;
use crate::persist::Shard;
use crate::shardsnap::file_name;
use crate::snapshot::{Expiry, ShardFile, ShardLoader, Step, TMP_SUFFIX};

/// The most bytes of a snapshot that this node puts into one frame, and
/// so the most that one iteration copies of a file it sends. An iteration
/// also loads no more than this of a snapshot that arrives, unless the
/// node that sends it makes its pieces longer: then one piece.
pub(super) const CHUNK_BYTES: usize = 64 * 1024;

/// The next piece of a snapshot is read once the connection to its node
/// has at most this many bytes that the kernel has not taken.
const SEND_AHEAD: usize = 1 << 20;

/// How many records the loader passes on at a time.
const LOAD_RECORDS: usize = 4096;

/// A store with fewer keys than this is dropped where it is.
const DROP_ELSEWHERE_KEYS: usize = 4096;

/// The thread stops receiving from other nodes while more bytes of a
/// snapshot than this have arrived and are not loaded,
const HOLD_ABOVE: usize = 4 << 20;

/// and receives again when no more than this many are left.
const RELEASE_BELOW: usize = 1 << 20;

/// A snapshot file that a node is being sent, on the lane of that node.
#[derive(Debug)]
struct Sending {
    /// The log entry it ends at.
    index: u64,
    /// The length of the file; known once it is open.
    len: Option<u64>,
    /// The piece the member has asked for and not been given.
    asked: Option<SnapshotRead>,
    /// The read of that piece is queued on the lane, or in the kernel.
    reading: bool,
}

/// What [`Transfers::load`] did.
#[derive(Debug, Default)]
pub(super) struct Loaded {
    /// The file of a snapshot that the store now holds and the shard
    /// keeps.
    pub installed: Option<ShardFile>,
    /// More of a snapshot has arrived than this iteration loaded, and
    /// nothing but the next iteration is needed to go on.
    pub more: bool,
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
    /// The node each lane of the shard belongs to; `None` for a lane that
    /// is free.
    lanes: Vec<Option<u64>>,
    /// What each lane is reading for its node.
    sending: Vec<Option<Sending>>,
    /// The nodes that are being sent a snapshot, each with whether the
    /// frames of the last piece read for it were handed to its connection.
    leaving: Vec<(u64, bool)>,
    /// The steps of the member that could not be done yet,
    waiting: VecDeque<Load>,
    /// and the bytes of snapshot in them.
    waiting_bytes: usize,
    /// The thread does not receive from other nodes because of them.
    congested: bool,
    install: Option<Install>,
    keeping: Option<Keeping>,
}

impl Transfers {
    /// For shard `shard` of `shards`, whose directory is `dir` and whose
    /// store has the memory limit `limit` (or none, if that is 0). The
    /// shard is given a lane for every node that is sent a snapshot
    /// ([`Shard::add_lane`]); it has none to begin with.
    pub(super) fn new(dir: PathBuf, shard: usize, shards: usize, limit: usize) -> Self {
        Self {
            dir,
            shard,
            shards,
            limit,
            lanes: Vec::new(),
            sending: Vec::new(),
            leaving: Vec::new(),
            waiting: VecDeque::new(),
            waiting_bytes: 0,
            congested: false,
            install: None,
            keeping: None,
        }
    }

    /// The lane of `node`: the one it has, or one that is free, or a new
    /// one; `None` if the shard has as many lanes as it can and all are
    /// taken.
    fn lane_of(&mut self, store: &mut Shard, node: u64) -> Option<usize> {
        let of = |wanted: Option<u64>| move |held: &Option<u64>| *held == wanted;
        let lane = (self.lanes.iter().position(of(Some(node))))
            .or_else(|| self.lanes.iter().position(of(None)))
            .or_else(|| {
                let lane = store.add_lane()?;
                debug_assert_eq!(lane, self.lanes.len());
                self.lanes.push(None);
                self.sending.push(None);
                Some(lane)
            })?;
        self.lanes[lane] = Some(node);
        Some(lane)
    }

    /// The nodes the shard connects to are `nodes` from now on: what was
    /// on its way to any other node is given up, and its lane is free.
    pub(super) fn keep(&mut self, store: &mut Shard, nodes: &[u64]) {
        for lane in 0..self.lanes.len() {
            let Some(node) = self.lanes[lane].filter(|node| !nodes.contains(node)) else {
                continue;
            };
            self.leaving.retain(|(to, _)| *to != node);
            if self.sending[lane].take().is_some() {
                store.lane_reset(lane);
            }
            self.lanes[lane] = None;
        }
    }

    /// `true` while something waits that no completion announces: the
    /// loop looks again shortly.
    pub(super) fn busy(&self) -> bool {
        self.keeping.is_some() || !self.waiting.is_empty()
    }

    /// `true` while a snapshot is on its way to another node or arrives
    /// from one.
    pub(super) fn active(&self) -> bool {
        self.busy() || self.install.is_some() || self.sending.iter().any(Option::is_some)
    }

    /// `true` while the thread is not to receive from other nodes: more of
    /// a snapshot has arrived than is to be kept in memory; see the
    /// [module](self) documentation.
    pub(super) fn congested(&mut self) -> bool {
        if self.waiting_bytes > HOLD_ABOVE {
            self.congested = true;
        } else if self.waiting_bytes <= RELEASE_BELOW {
            self.congested = false;
        }
        self.congested
    }

    /// Takes the member's requests for bytes of a snapshot: each is read
    /// on the lane of its node, and answered by [`pieces`](Self::pieces)
    /// when the read has completed.
    pub(super) fn read(
        &mut self,
        store: &mut Shard,
        replica: &mut Replica,
        reads: &[SnapshotRead],
    ) {
        for read in reads {
            let Some(lane) = self.lane_of(store, read.to) else {
                replica.snapshot_unread(read.to);
                continue;
            };
            // The lane goes on with the file it has open, unless that is
            // another one or a piece that nobody waits for any more is
            // still being read from it.
            let open = self.sending[lane].as_ref().is_some_and(|sending| {
                sending.index == read.index
                    && sending.asked.is_none()
                    && store.lane(lane).error.is_none()
            });
            if !open {
                store.lane_reset(lane);
                self.sending[lane] = None;
                let Some(name) = store.own_snapshot_file(read.index).map(c_name) else {
                    self.unread(
                        replica,
                        read,
                        &"the shard no longer has a snapshot that ends there",
                    );
                    continue;
                };
                store.lane_queue(lane, filejob::Step::Open(name));
                self.sending[lane] = Some(Sending {
                    index: read.index,
                    len: None,
                    asked: None,
                    reading: false,
                });
            }
            if let Some(sending) = &mut self.sending[lane] {
                sending.asked = Some(*read);
                sending.reading = false;
            }
            self.advance(store, lane);
        }
    }

    /// Starts what the lane can do next: the open of its file, or, once
    /// the file is open, the read of the piece that is asked for.
    fn advance(&mut self, store: &mut Shard, lane: usize) {
        let Some(sending) = &mut self.sending[lane] else {
            return;
        };
        let job = store.lane(lane);
        if let (Some(read), false, true) = (sending.asked, sending.reading, job.is_idle())
            && job.error.is_none()
            && let Some(len) = job.file_len()
        {
            // A length that cannot be told is taken for none: the piece
            // then comes out shorter than it should, and is reported.
            sending.len = Some(len.unwrap_or(0));
            sending.reading = true;
            store.lane_seek(lane, read.offset);
            store.lane_queue(lane, filejob::Step::read(Vec::new(), read.len));
        }
        store.lane_start(lane);
    }

    /// Gives the member the pieces whose reads have completed, and tells
    /// it of those that cannot be read. `true` if the member was given
    /// bytes. Before the member puts together what the iteration sends,
    /// so that they leave with it.
    pub(super) fn pieces(&mut self, store: &mut Shard, replica: &mut Replica) -> bool {
        let mut any = false;
        for lane in 0..self.sending.len() {
            let Some(sending) = &mut self.sending[lane] else {
                continue;
            };
            let Some(read) = sending.asked else {
                continue;
            };
            let job = store.lane(lane);
            if let Some(error) = &job.error {
                let error = error.to_string();
                self.unread(replica, &read, &error);
                store.lane_reset(lane);
                self.sending[lane] = None;
                continue;
            }
            let Some(bytes) = store.lane_read(lane) else {
                self.advance(store, lane);
                continue;
            };
            sending.asked = None;
            sending.reading = false;
            let len = sending.len.unwrap_or(0);
            let left = usize::try_from(len.saturating_sub(read.offset)).unwrap_or(usize::MAX);
            if bytes.len() != read.len.min(left) {
                self.unread(replica, &read, &"the file does not have the length it had");
                store.lane_reset(lane);
                self.sending[lane] = None;
                continue;
            }
            killpoint::reached("send-chunk");
            replica.snapshot_bytes(read.to, read.index, read.offset, len, &bytes);
            match self.leaving.iter_mut().find(|(node, _)| *node == read.to) {
                Some(leaving) => leaving.1 = false,
                None => self.leaving.push((read.to, false)),
            }
            any = true;
        }
        any
    }

    /// The piece that `read` asks for cannot be read.
    fn unread(
        &mut self,
        replica: &mut Replica,
        read: &SnapshotRead,
        error: &dyn std::fmt::Display,
    ) {
        eprintln!(
            "shardcoredb: shard {}: cannot read the snapshot at log entry {} for node {}: {error}",
            self.shard, read.index, read.to
        );
        replica.snapshot_unread(read.to);
        self.leaving.retain(|(to, _)| *to != read.to);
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
    /// something to hand out for it. A file that no node is sent any
    /// more is closed.
    pub(super) fn sent(
        &mut self,
        store: &mut Shard,
        replica: &mut Replica,
        unsent: impl Fn(u64) -> usize,
    ) -> bool {
        if self.leaving.is_empty() && self.sending.iter().all(Option::is_none) {
            return false;
        }
        let wanted = replica.snapshots_sending();
        for lane in 0..self.sending.len() {
            let gone = |sending: &Sending| !wanted.contains(&sending.index);
            if self.sending[lane].as_ref().is_some_and(gone) {
                store.lane_reset(lane);
                self.sending[lane] = None;
            }
        }
        if wanted.is_empty() {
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

    /// The connection to `node` is gone, and with it what was on its way:
    /// the member has given up the snapshot it was sending there, so a
    /// piece that is being read for it is not handed in.
    pub(super) fn lost(&mut self, store: &mut Shard, node: u64) {
        self.leaving.retain(|(to, _)| *to != node);
        if let Some(lane) = self.lanes.iter().position(|held| *held == Some(node))
            && self.sending[lane].take().is_some()
        {
            store.lane_reset(lane);
        }
    }

    /// Does what the member says about a snapshot that arrives, in its
    /// order and as far as it can be done now, and looks whether a
    /// snapshot that arrived in full has become durable. About
    /// [`CHUNK_BYTES`] of the snapshot are written and loaded at most; see
    /// the [module](self) documentation.
    pub(super) fn load(
        &mut self,
        store: &mut Shard,
        replica: &mut Replica,
        loads: &mut Vec<Load>,
    ) -> Loaded {
        for load in loads.drain(..) {
            if let Load::Chunk(bytes) = &load {
                self.waiting_bytes += bytes.len();
            }
            self.waiting.push_back(load);
        }
        let mut loaded = Loaded::default();
        if let Some(keeping) = &self.keeping {
            let kept = match keeping.done.try_recv() {
                Err(TryRecvError::Empty) => return loaded,
                Ok(kept) => kept,
                Err(TryRecvError::Disconnected) => {
                    Err(io::Error::other("the thread that syncs the file has ended"))
                }
            };
            let Some(Keeping {
                index, name, file, ..
            }) = self.keeping.take()
            else {
                return loaded;
            };
            match kept {
                Ok(()) => {
                    eprintln!(
                        "shardcoredb: shard {}: loaded {} keys from a snapshot of another node \
                         that ends at log entry {index}",
                        self.shard, file.records
                    );
                    store.own_snapshot_installed(name);
                    replica.snapshot_loaded(index);
                    loaded.installed = Some(file);
                }
                Err(error) => {
                    self.failed(store, replica, index, &name, &error.to_string());
                }
            }
        }
        let mut budget = CHUNK_BYTES;
        while self.keeping.is_none() {
            match self.waiting.front() {
                None => break,
                Some(Load::Begin { .. }) if !store.give_up_own_snapshot() => {
                    // Until the shard has let go of its store.
                    break;
                }
                Some(Load::Chunk(_)) if budget == 0 => {
                    loaded.more = true;
                    break;
                }
                Some(_) => {}
            }
            match self.waiting.pop_front() {
                None => break,
                Some(Load::Begin { meta, len }) => self.begin(store, meta, len),
                Some(Load::Chunk(bytes)) => {
                    self.waiting_bytes -= bytes.len();
                    budget = budget.saturating_sub(bytes.len().max(1));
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
        loaded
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
                // A file that names its members by id alone (written
                // before the members of a group could change) is compared
                // by the ids.
                let members = &self.meta.members;
                let same = self.loader.last_included().is_some_and(|last| {
                    (last.index, last.term) == (mark.index, mark.term)
                        && match last.details {
                            Some(_) => super::table_of_file(last, members).as_ref() == Ok(members),
                            None => {
                                last.voters == members.voters()
                                    && last.learners == members.learners()
                            }
                        }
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
