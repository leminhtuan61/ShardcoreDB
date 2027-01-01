//! Shards driven by hand: a few nodes in one thread, files that are byte
//! vectors, and connections that deliver what is sent.
//!
//! The simulation ([`crate::sim::shards`]) drives the same code under
//! faults; these tests pin down what an owner sees.

use std::collections::{BTreeMap, VecDeque};

use super::*;
use crate::group::silent;
use crate::peer::HELLO_LEN;
use crate::wal::SEGMENT_HEADER_LEN;

mod apply;
mod damage;
mod members;
mod sync;
mod time;
mod wal_failed;

/// What a client was told.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Reply {
    /// Its write was executed as this number of the shard's writes.
    Wrote(usize),
    /// Its read ran when the shard had executed this many writes.
    Read(usize),
    Refused(Refusal),
}

/// A store as the bytes of a snapshot: the index of the last entry applied
/// (8 bytes), then every request with its length (4 bytes) before it.
fn store_bytes(applied: u64, store: &[Vec<u8>]) -> Vec<u8> {
    let mut out = applied.to_le_bytes().to_vec();
    for request in store {
        out.extend_from_slice(&(request.len() as u32).to_le_bytes());
        out.extend_from_slice(request);
    }
    out
}

fn store_from(bytes: &[u8]) -> (u64, Vec<Vec<u8>>) {
    let (applied, mut rest) = bytes.split_first_chunk::<8>().unwrap();
    let mut store = Vec::new();
    while let Some((len, after)) = rest.split_first_chunk::<4>() {
        let (request, after) = after.split_at(u32::from_le_bytes(*len) as usize);
        store.push(request.to_vec());
        rest = after;
    }
    (u64::from_le_bytes(*applied), store)
}

/// A snapshot: what it stands for, and its bytes.
type Kept = (SnapshotMeta, Vec<u8>);

/// One node: its shards, their files and what was done to their stores.
struct Host {
    id: u64,
    node: NodeShards<u32>,
    /// Per shard: the file of the segment that is written to.
    files: Vec<Vec<u8>>,
    /// Per shard: the number of that segment, and the files of the
    /// segments before it that were not removed.
    segments: Vec<u64>,
    old: Vec<BTreeMap<u64, Vec<u8>>>,
    /// The place each shard has to be synced up to before it starts.
    starts: Vec<u64>,
    /// Per shard: the requests executed, in order.
    stores: Vec<Vec<Vec<u8>>>,
    /// Per shard: the index of the last entry applied in full.
    applied: Vec<u64>,
    replies: Vec<(u32, Reply)>,
    /// Appends to the files and syncs of them.
    writes: usize,
    syncs: usize,
    /// The time every write was executed with.
    times: Vec<u64>,
    /// Per shard: the latest snapshot that is kept, and the one that was
    /// asked for and is not reported as kept.
    snapshots: Vec<Option<Kept>>,
    taken: Vec<Option<Kept>>,
    /// Snapshots are reported as kept by the test, not at once.
    hold_snapshots: bool,
    /// Per shard: the snapshot that arrives.
    arriving: Vec<Option<Kept>>,
    /// Snapshots that arrived are reported as loaded by the test.
    hold_loads: bool,
    /// Per shard: how often a load was begun and given up.
    begun: Vec<usize>,
    aborted: Vec<usize>,
    /// Connections the shards said to close: the shard and the
    /// connection.
    closes: Vec<(u32, u64)>,
    /// Per shard: how often an output said that the members changed.
    changes: Vec<usize>,
}

fn settings(id: u64, shards: u32, shard: u32) -> ShardConfig {
    let mut node = NodeConfig::new(id, &[1, 2, 3], shards);
    node.election_seed = Some(id * 7);
    ShardConfig {
        cluster: 9,
        shard_layout: 0x1a,
        snapshot_format: 1,
        ..ShardConfig::new(node, shard)
    }
}

impl Host {
    /// Opens the shards of node `id` from `files` (empty for none) and
    /// does what their starts say, apart from reporting the sync.
    fn open(id: u64, files: Vec<Option<Vec<u8>>>, tune: fn(&mut ShardConfig)) -> Self {
        let files = files
            .into_iter()
            .map(|file| (None, file.into_iter().collect()))
            .collect();
        Self::open_with(id, files, tune)
    }

    /// As [`open`](Self::open), with the snapshot each store is loaded
    /// from and the segments of each log, oldest first.
    fn open_with(
        id: u64,
        files: Vec<(Option<Kept>, Vec<Vec<u8>>)>,
        tune: fn(&mut ShardConfig),
    ) -> Self {
        let shards = files.len();
        let mut host = Self {
            id,
            node: NodeShards::new(Vec::new(), 1),
            files: Vec::new(),
            segments: Vec::new(),
            old: Vec::new(),
            starts: Vec::new(),
            stores: Vec::new(),
            applied: Vec::new(),
            replies: Vec::new(),
            writes: 0,
            syncs: 0,
            times: Vec::new(),
            snapshots: Vec::new(),
            taken: vec![None; shards],
            hold_snapshots: false,
            arriving: vec![None; shards],
            hold_loads: false,
            begun: vec![0; shards],
            aborted: vec![0; shards],
            closes: Vec::new(),
            changes: vec![0; shards],
        };
        let mut opened = Vec::new();
        for (shard, (snapshot, segments)) in files.into_iter().enumerate() {
            let mut config = settings(id, shards as u32, shard as u32);
            tune(&mut config);
            let base = snapshot.as_ref().map(|(meta, _)| meta);
            let held: Vec<&[u8]> = segments.iter().map(Vec::as_slice).collect();
            let (shard, start) = Shard::open(config, base, &held, &silent()).unwrap();
            // The files are numbered from where the first one says.
            let first =
                start.segment + 1 + start.remove.len() as u64 - segments.len().max(1) as u64;
            let mut old: BTreeMap<u64, Vec<u8>> = (first..).zip(segments).collect();
            for segment in &start.remove {
                old.remove(segment).expect("a file that was handed in");
            }
            let mut file = old.remove(&start.segment).unwrap_or_default();
            file.truncate(start.len as usize);
            file.extend_from_slice(&start.write);
            assert_eq!(file.len() as u64, start.end);
            opened.push(shard);
            host.files.push(file);
            host.segments.push(start.segment);
            host.old.push(old);
            host.starts.push(start.end);
            let (applied, store) = match &snapshot {
                Some((meta, bytes)) => {
                    let (applied, store) = store_from(bytes);
                    assert_eq!(applied, meta.mark.index);
                    (applied, store)
                }
                None => (0, Vec::new()),
            };
            host.applied.push(applied);
            host.stores.push(store);
            host.snapshots.push(snapshot);
        }
        host.node = NodeShards::new(opened, id);
        host
    }

    /// Reports the sync every shard waits for at its start.
    fn start(&mut self) {
        for (shard, end) in self.starts.iter().enumerate() {
            let segment = self.segments[shard];
            self.node.shard_mut(shard as u32).wal_synced(segment, *end);
        }
    }

    /// Reports the snapshot that a shard asked for as kept.
    fn keep_snapshot(&mut self, shard: u32) -> u64 {
        let at = shard as usize;
        let (meta, bytes) = self.taken[at].take().expect("a snapshot was asked for");
        let index = meta.mark.index;
        self.snapshots[at] = Some((meta, bytes));
        self.node.shard_mut(shard).snapshot_durable(index);
        index
    }

    /// Loads the snapshot that arrived for a shard and reports it.
    fn load_snapshot(&mut self, shard: u32) -> u64 {
        let at = shard as usize;
        let (meta, bytes) = self.arriving[at].take().expect("a snapshot has arrived");
        let (applied, store) = store_from(&bytes);
        let index = meta.mark.index;
        assert_eq!(applied, index);
        self.applied[at] = applied;
        self.stores[at] = store;
        self.snapshots[at] = Some((meta, bytes));
        self.node.shard_mut(shard).snapshot_loaded(index);
        index
    }

    /// Ends an iteration of a shard and does what it asks for. Returns
    /// what to send, by connection, and whether there was anything to do.
    fn finish(&mut self, shard: u32, now_ms: u64) -> (Vec<(u64, Vec<u8>)>, bool) {
        let mut out = Output::new();
        self.node.finish(shard, now_ms, &mut out).unwrap();
        let busy = !out.is_empty();
        let at = shard as usize;
        self.changes[at] += usize::from(out.members_changed);
        let closes = out.closes.drain(..);
        self.closes
            .extend(closes.map(|connection| (shard, connection)));
        if out.wal_segment != self.segments[at] {
            assert_eq!(out.wal_segment, self.segments[at] + 1, "the next segment");
            assert_eq!(out.wal_offset, 0);
            let before = std::mem::take(&mut self.files[at]);
            self.old[at].insert(self.segments[at], before);
            self.segments[at] = out.wal_segment;
        }
        let segment = self.segments[at];
        let file = &mut self.files[at];
        if !out.wal.is_empty() {
            assert_eq!(out.wal_offset as usize, file.len(), "appended at the end");
            file.extend_from_slice(&out.wal);
            self.writes += 1;
        }
        if out.sync {
            self.syncs += 1;
            self.node
                .shard_mut(shard)
                .wal_synced(segment, out.wal_end());
        } else if !out.wal.is_empty() {
            self.node
                .shard_mut(shard)
                .wal_written(segment, out.wal_end());
        }
        for segment in &out.remove_segments {
            self.old[at].remove(segment).expect("a file that is there");
        }
        for step in &out.steps {
            match step {
                Do::Write {
                    entry,
                    kind,
                    bytes,
                    ticket,
                    now_ms,
                } => {
                    assert_eq!(*kind, OpKind::Command);
                    self.times.push(*now_ms);
                    self.stores[at].push(out.bytes(*entry, bytes).to_vec());
                    if let Some(ticket) = ticket {
                        let reply = Reply::Wrote(self.stores[at].len());
                        self.replies.push((*ticket, reply));
                    }
                }
                Do::Read(ticket) => {
                    let reply = Reply::Read(self.stores[at].len());
                    self.replies.push((*ticket, reply));
                }
                Do::Applied { entry } => {
                    let index = out.entries[*entry].index;
                    assert_eq!(index, self.applied[at] + 1, "entries in order");
                    self.applied[at] = index;
                }
                Do::Snapshot(meta) => {
                    assert_eq!(meta.mark.index, self.applied[at], "right behind an entry");
                    assert!(self.taken[at].is_none(), "one at a time");
                    let bytes = store_bytes(self.applied[at], &self.stores[at]);
                    self.taken[at] = Some((meta.clone(), bytes));
                    if !self.hold_snapshots {
                        self.keep_snapshot(shard);
                    }
                }
            }
        }
        for load in out.loads.drain(..) {
            match load {
                Load::Begin { meta, len } => {
                    self.stores[at].clear();
                    self.taken[at] = None;
                    self.arriving[at] = Some((meta, Vec::with_capacity(len as usize)));
                    self.begun[at] += 1;
                }
                Load::Chunk(bytes) => {
                    let (_, arrived) = self.arriving[at].as_mut().expect("a load was begun");
                    arrived.extend_from_slice(&bytes);
                }
                Load::End => {
                    assert!(self.arriving[at].is_some(), "a load was begun");
                    if !self.hold_loads {
                        self.load_snapshot(shard);
                    }
                }
                Load::Abort => {
                    self.stores[at].clear();
                    self.arriving[at] = None;
                    self.aborted[at] += 1;
                }
            }
        }
        // Between two iterations the shard knows where the store is.
        if let Some(mark) = self.node.shard(shard).applied_mark() {
            assert_eq!(mark.index, self.applied[at], "the end of an entry");
        }
        for read in out.reads.drain(..) {
            let driver = self.node.shard_mut(shard);
            match &self.snapshots[at] {
                Some((meta, bytes)) if meta.mark.index == read.index => {
                    let from = (read.offset as usize).min(bytes.len());
                    let to = (from + read.len).min(bytes.len());
                    let len = bytes.len() as u64;
                    driver.snapshot_bytes(read.to, read.index, read.offset, len, &bytes[from..to]);
                }
                _ => driver.snapshot_unread(read.to),
            }
        }
        for (ticket, refusal) in out.rejected.drain(..) {
            self.replies.push((ticket, Reply::Refused(refusal)));
        }
        (std::mem::take(&mut out.sends), busy)
    }

    fn shard(&mut self, shard: u32) -> &mut Shard<u32> {
        self.node.shard_mut(shard)
    }

    fn take_replies(&mut self) -> Vec<(u32, Reply)> {
        std::mem::take(&mut self.replies)
    }
}

/// Three nodes with connections between the same shards of each pair. A
/// connection is known at each end by the id of the node at the other.
struct Cluster {
    hosts: Vec<Host>,
    now_ms: u64,
    /// Nodes whose connections deliver nothing.
    cut: Vec<u64>,
    /// Bytes on their way: to this node, for this shard, from this node.
    wire: VecDeque<(u64, u32, u64, Vec<u8>)>,
}

impl Cluster {
    fn new(shards: u32) -> Self {
        Self::with(shards, |_| {})
    }

    fn with(shards: u32, tune: fn(&mut ShardConfig)) -> Self {
        let hosts = (1..=3)
            .map(|id| Host::open(id, vec![None; shards as usize], tune))
            .collect();
        let mut cluster = Self {
            hosts,
            now_ms: 1_000,
            cut: Vec::new(),
            wire: VecDeque::new(),
        };
        for id in 1..=3 {
            cluster.connect(id);
            cluster.host(id).start();
        }
        cluster
    }

    fn host(&mut self, id: u64) -> &mut Host {
        &mut self.hosts[id as usize - 1]
    }

    /// Opens the connections of node `id` to the other two, at its end.
    /// The node with the lower id made the connection.
    fn connect(&mut self, id: u64) {
        let host = self.host(id);
        for shard in 0..host.files.len() as u32 {
            for peer in (1..=3).filter(|&peer| peer != id) {
                let expected = (id < peer).then_some(peer);
                host.node.links_mut(shard).open(peer, expected);
            }
        }
    }

    /// One iteration of one shard of one node; what it sends is on its
    /// way afterwards.
    fn iterate(&mut self, id: u64, shard: u32, now_ms: u64) -> bool {
        let (sends, busy) = self.host(id).finish(shard, now_ms);
        for (to, bytes) in sends {
            self.wire.push_back((to, shard, id, bytes));
        }
        busy
    }

    /// Runs iterations and delivers bytes until nothing is left to do.
    fn settle(&mut self) {
        loop {
            let mut busy = false;
            for at in 0..self.hosts.len() {
                let id = self.hosts[at].id;
                for shard in 0..self.hosts[at].files.len() as u32 {
                    // What was sent of a snapshot has left.
                    let driver = self.hosts[at].node.shard_mut(shard);
                    if driver.sending() > 0 {
                        (1..=3).for_each(|peer| driver.snapshot_sent(peer));
                    }
                    let (sends, did) = self.hosts[at].finish(shard, self.now_ms);
                    busy |= did;
                    for (to, bytes) in sends {
                        self.wire.push_back((to, shard, id, bytes));
                    }
                }
            }
            while let Some((to, shard, from, bytes)) = self.wire.pop_front() {
                if self.cut.contains(&to) || self.cut.contains(&from) {
                    continue;
                }
                busy = true;
                self.host(to).node.received(shard, from, &bytes).unwrap();
            }
            if !busy {
                return;
            }
        }
    }

    fn tick(&mut self) {
        self.now_ms += 100;
        for host in &mut self.hosts {
            host.node.tick();
        }
        self.settle();
    }

    /// Ticks until a node serves `shard`, and returns that node.
    fn serving(&mut self, shard: u32) -> u64 {
        for _ in 0..300 {
            let serving = |host: &Host| host.node.shard(shard).status() == ShardStatus::Serving;
            if let Some(host) = self.hosts.iter().find(|host| serving(host)) {
                return host.id;
            }
            self.tick();
        }
        panic!("no node serves shard {shard}");
    }
}

#[test]
fn a_shard_does_nothing_before_its_file_is_synced() {
    let mut host = Host::open(1, vec![None], |_| {});
    assert_eq!(host.files[0].len(), SEGMENT_HEADER_LEN);
    assert_eq!(host.starts, [SEGMENT_HEADER_LEN as u64]);
    let shard = host.shard(0);
    assert!(!shard.started());
    assert_eq!(shard.status(), ShardStatus::NoLeader);
    shard.write(1, b"SET a 1");
    shard.read(2);
    for _ in 0..100 {
        host.node.tick();
    }
    let (sends, _) = host.finish(0, 0);
    assert!(sends.is_empty());
    assert_eq!((host.writes, host.syncs), (0, 0));
    assert_eq!(host.shard(0).group().term(), 0, "no tick was taken");
    let refused = Reply::Refused(Refusal::TryAgain);
    assert_eq!(host.take_replies(), [(1, refused.clone()), (2, refused)]);

    // Written is not synced.
    host.shard(0).wal_written(0, SEGMENT_HEADER_LEN as u64);
    assert!(!host.shard(0).started());
    host.start();
    assert!(host.shard(0).started());
    let mut asked = false;
    let mut out = Output::new();
    for _ in 0..100 {
        host.node.tick();
        host.node.shard_mut(0).finish(0, &mut out).unwrap();
        host.node.shard_mut(0).wal_synced(0, out.wal_end());
        asked |= !out.frames.is_empty();
    }
    assert!(asked, "it asked to be elected");
}

#[test]
fn operations_complete_in_the_order_they_were_handed_in() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    let (writes, syncs) = {
        let host = cluster.host(leader);
        (host.writes, host.syncs)
    };

    // One iteration: a write, a read, two writes and a read.
    let shard = cluster.host(leader).shard(0);
    shard.write(1, b"SET a 1");
    shard.read(2);
    shard.write(3, b"SET a 2");
    shard.write(4, b"SET b 1");
    shard.read(5);
    assert_eq!(shard.queued(), 5);
    assert!(cluster.iterate(leader, 0, 5_000));
    // One append and one sync for all of it.
    let host = cluster.host(leader);
    assert_eq!((host.writes, host.syncs), (writes + 1, syncs + 1));
    assert_eq!(host.take_replies(), [], "nothing is committed yet");
    cluster.settle();

    let host = cluster.host(leader);
    let expected = [
        (1, Reply::Wrote(1)),
        (2, Reply::Read(1)),
        (3, Reply::Wrote(2)),
        (4, Reply::Wrote(3)),
        (5, Reply::Read(3)),
    ];
    assert_eq!(host.take_replies(), expected);
    assert_eq!(host.shard(0).queued(), 0);
    let store = host.stores[0].clone();
    assert_eq!(store, [&b"SET a 1"[..], b"SET a 2", b"SET b 1"]);

    // The other nodes execute the same requests and answer nobody.
    cluster.tick();
    cluster.tick();
    for id in (1..=3).filter(|&id| id != leader) {
        let host = cluster.host(id);
        assert_eq!(host.stores[0], store, "node {id}");
        assert_eq!(host.take_replies(), []);
    }
    let applied = cluster.host(leader).applied[0];
    assert!(cluster.hosts.iter().all(|host| host.applied[0] == applied));
}

#[test]
fn the_time_of_an_entry_is_the_time_of_its_iteration_and_never_goes_back() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    let mut write_at = |now_ms: u64| {
        cluster.now_ms = now_ms;
        cluster.host(leader).shard(0).write(1, b"SET a 1");
        cluster.settle();
        cluster.host(leader).times.clone()
    };
    assert_eq!(write_at(70_000), [70_000]);
    // The clock of the node went back.
    assert_eq!(write_at(60_000), [70_000, 70_000]);
    assert_eq!(write_at(70_001), [70_000, 70_000, 70_001]);
}

#[test]
fn a_node_that_does_not_lead_says_where_to_go() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    cluster.tick();
    let other = (1..=3).find(|&id| id != leader).unwrap();
    let host = cluster.host(other);
    assert_eq!(host.shard(0).status(), ShardStatus::NotLeader { leader });
    host.shard(0).write(1, b"SET a 1");
    host.shard(0).read(2);
    host.finish(0, 0);
    let refused = Reply::Refused(Refusal::ReadOnly);
    assert_eq!(host.take_replies(), [(1, refused.clone()), (2, refused)]);
    assert_eq!(host.shard(0).leader(), leader);
    assert_eq!(
        Refusal::ReadOnly.client_error(),
        Some(ClientError::ReadOnly)
    );
    assert_eq!(
        Refusal::TryAgain.client_error(),
        Some(ClientError::TryAgain)
    );
    assert_eq!(Refusal::Unknown.client_error(), None);
}

/// Ticks after which a leader that was cut off has given up what waited:
/// one election timeout until it counts itself out of contact, one more
/// until it stops waiting, and a few for the answers that were on their
/// way when the cut began.
const GIVEN_UP_AFTER: usize = 2 * 10 + 4;

#[test]
fn a_leader_that_is_cut_off_gives_up_what_waits_within_a_bounded_time() {
    let mut cluster = Cluster::with(1, |config| config.admit_leading = true);
    let leader = cluster.serving(0);
    cluster.cut.push(leader);
    // Taken, since the node leads; the read cannot be confirmed and the
    // write cannot be committed.
    let host = cluster.host(leader);
    host.shard(0).read(1);
    host.shard(0).write(2, b"SET a 1");
    cluster.settle();
    assert_eq!(cluster.host(leader).take_replies(), []);

    // Nothing reaches the node, and still its clients are not left
    // waiting: the read did not happen, and of the write, which is in the
    // log, nothing is said.
    let mut ticks = 0;
    while cluster.host(leader).replies.len() < 2 {
        assert!(ticks < GIVEN_UP_AFTER, "the operations still wait");
        cluster.tick();
        ticks += 1;
    }
    let host = cluster.host(leader);
    assert_eq!(
        host.take_replies(),
        [
            (1, Reply::Refused(Refusal::TryAgain)),
            (2, Reply::Refused(Refusal::Unknown))
        ]
    );
    assert_eq!(host.shard(0).queued(), 0);
    // What arrives meanwhile is refused at once.
    host.shard(0).read(3);
    host.shard(0).write(4, b"SET a 2");
    cluster.settle();
    let replies = cluster.host(leader).take_replies();
    assert_eq!(replies.len(), 2, "{replies:?}");
    assert!(
        replies.iter().all(|(_, reply)| matches!(
            reply,
            Reply::Refused(Refusal::TryAgain | Refusal::ReadOnly)
        ))
    );

    // The others elect a leader; this node hears of it when the cut ends.
    for _ in 0..60 {
        cluster.tick();
    }
    assert_ne!(cluster.host(leader).shard(0).status(), ShardStatus::Serving);
    cluster.cut.clear();
    for _ in 0..60 {
        cluster.tick();
    }
    let new = cluster.serving(0);
    assert_ne!(new, leader);
    let host = cluster.host(leader);
    assert_eq!(
        host.shard(0).status(),
        ShardStatus::NotLeader { leader: new }
    );
    // The write's place in the log went to an entry of the new leader.
    // Nothing more is said about it.
    assert_eq!(host.take_replies(), []);
    assert!(host.stores[0].is_empty());
}

#[test]
fn a_write_that_was_given_up_can_still_be_committed() {
    let mut cluster = Cluster::new(1);
    let (leader, ..) = cluster.roles();
    // The entry reaches the other two; their answers do not come back.
    cluster.host(leader).shard(0).write(7, b"SET kept 1");
    cluster.iterate(leader, 0, 5_000);
    while let Some((to, shard, from, bytes)) = cluster.wire.pop_front() {
        cluster.host(to).node.received(shard, from, &bytes).unwrap();
    }
    cluster.cut.push(leader);
    let mut ticks = 0;
    while cluster.host(leader).replies.is_empty() {
        assert!(ticks < GIVEN_UP_AFTER, "the write still waits");
        cluster.tick();
        ticks += 1;
    }
    // Not a failure: the client is left without a reply.
    assert_eq!(
        cluster.host(leader).take_replies(),
        [(7, Reply::Refused(Refusal::Unknown))]
    );

    // The node that leads next has the entry and commits it; the node
    // that proposed it executes it like any other, with no reply to send.
    for _ in 0..60 {
        cluster.tick();
    }
    cluster.cut.clear();
    for _ in 0..60 {
        cluster.tick();
    }
    for id in 1..=3 {
        assert_eq!(cluster.host(id).stores[0], [b"SET kept 1".to_vec()]);
    }
    assert_eq!(cluster.host(leader).take_replies(), []);
}

/// The node that serves shard 1 of two, with the answers of the other
/// members to its last messages still on their way.
///
/// Shard 1 and not the anchor: its leader gives up its place only after
/// [`NodeConfig::shard_election_ticks`] without a majority, which is
/// longer than the shard waits before it gives up what it holds.
fn serving_with_answers_on_their_way(cluster: &mut Cluster) -> u64 {
    let leader = cluster.serving(1);
    for _ in 0..5 {
        cluster.tick();
    }
    assert_eq!(cluster.serving(1), leader);
    cluster.host(leader).node.tick_shard(1);
    let now_ms = cluster.now_ms;
    cluster.iterate(leader, 1, now_ms);
    for (to, shard, from, bytes) in std::mem::take(&mut cluster.wire) {
        assert_eq!((shard, from), (1, leader));
        cluster.host(to).node.received(shard, from, &bytes).unwrap();
        cluster.iterate(to, shard, now_ms);
    }
    assert!(!cluster.wire.is_empty(), "the members answer the leader");
    leader
}

/// Gives the shard the ticks that are due after its thread was kept from
/// running, one after another and with no iteration in between, until it
/// has given up what waits.
fn tick_until_given_up(cluster: &mut Cluster, leader: u64) {
    let mut ticks = 0;
    while cluster.host(leader).shard(1).queued() > 0 {
        assert!(ticks < GIVEN_UP_AFTER, "the write still waits");
        cluster.host(leader).node.tick_shard(1);
        ticks += 1;
    }
    // It leads still, so that it takes what it is asked to propose.
    assert_eq!(cluster.host(leader).shard(1).group().role(), Role::Leader);
}

#[test]
fn a_write_that_is_given_up_before_it_was_proposed_is_not_proposed() {
    let mut cluster = Cluster::new(2);
    let leader = serving_with_answers_on_their_way(&mut cluster);
    cluster.wire.clear();
    // Handed in after the iteration has ended, as by a connection that
    // was paused and has room again: it waits for the next one.
    cluster.host(leader).shard(1).write(7, b"SET late 1");
    tick_until_given_up(&mut cluster, leader);

    // The client is told that nothing was done, and nothing is done.
    cluster.settle();
    for _ in 0..5 {
        cluster.tick();
    }
    assert_eq!(
        cluster.host(leader).take_replies(),
        [(7, Reply::Refused(Refusal::TryAgain))]
    );
    for id in 1..=3 {
        assert_eq!(cluster.host(id).stores[1], [] as [Vec<u8>; 0], "node {id}");
    }
    assert_eq!(cluster.host(leader).shard(1).queued(), 0);
}

#[test]
fn a_write_is_not_answered_with_the_reply_of_one_that_was_given_up() {
    let mut cluster = Cluster::new(2);
    let leader = serving_with_answers_on_their_way(&mut cluster);
    cluster.host(leader).shard(1).write(7, b"SET late 1");
    tick_until_given_up(&mut cluster, leader);
    // The answers arrive, the member serves again, and the next write
    // goes into the same iteration.
    for (to, shard, from, bytes) in std::mem::take(&mut cluster.wire) {
        assert_eq!(to, leader);
        cluster.host(to).node.received(shard, from, &bytes).unwrap();
    }
    let host = cluster.host(leader);
    assert_eq!(host.shard(1).status(), ShardStatus::Serving);
    host.shard(1).write(8, b"SET next 2");

    cluster.settle();
    for _ in 0..5 {
        cluster.tick();
    }
    // The reply of the second write is that of its own request, the only
    // one that was executed.
    let mut replies = cluster.host(leader).take_replies();
    replies.sort_by_key(|(ticket, _)| *ticket);
    assert_eq!(
        replies,
        [(7, Reply::Refused(Refusal::TryAgain)), (8, Reply::Wrote(1))]
    );
    for id in 1..=3 {
        assert_eq!(cluster.host(id).stores[1], [b"SET next 2".to_vec()]);
    }
}

#[test]
fn a_shard_that_cannot_pair_its_writes_with_their_tickets_answers_nobody() {
    let mut cluster = Cluster::new(1);
    let (leader, ..) = cluster.roles();
    let host = cluster.host(leader);
    host.shard(0).write(7, b"SET a 1");
    // What nothing in the shard does: the ticket of a write is given up
    // and its request stays in the entry.
    host.shard(0).queue.leadership_lost();
    host.shard(0).write(8, b"SET b 2");
    let mut out = Output::new();
    let fatal = host.node.finish(0, 5_000, &mut out).unwrap_err();
    assert!(
        matches!(
            fatal,
            Fatal::Unpaired {
                ops: 2,
                waiting: 1,
                ..
            }
        ),
        "{fatal}"
    );
    // No reply, no refusal, no record for the log and nothing for the
    // other members; and so it stays.
    assert!(out.is_empty(), "{out:?}");
    assert!(out.rejected.is_empty());
    assert_eq!(host.node.finish(0, 5_000, &mut out), Err(fatal));
    assert!(out.is_empty(), "{out:?}");
}

#[test]
fn a_member_that_loses_leadership_and_hears_of_the_next_leader_answers_its_writes() {
    let mut cluster = Cluster::new(1);
    let (leader, other, _) = cluster.roles();
    // The entry reaches the others, and then another node takes over, as
    // it does when leadership is handed to it.
    cluster.host(leader).shard(0).write(7, b"SET kept 1");
    cluster.iterate(leader, 0, 5_000);
    while let Some((to, shard, from, bytes)) = cluster.wire.pop_front() {
        cluster.host(to).node.received(shard, from, &bytes).unwrap();
        // The answer is lost on its way.
        cluster.host(to).finish(shard, 5_000);
    }
    cluster.host(other).shard(0).group.take_over();
    cluster.settle();
    for _ in 0..5 {
        cluster.tick();
    }
    assert_eq!(cluster.serving(0), other);
    // The write was committed by the next leader, and is answered.
    assert_eq!(cluster.host(leader).take_replies(), [(7, Reply::Wrote(1))]);
}

/// Delivers what the leader sends to `to` in the ticks it takes, and
/// returns what `to` then says: the end of its iteration.
fn hear_from_leader(
    cluster: &mut Cluster,
    leader: u64,
    to: u64,
) -> (Result<(), Fatal>, Output<u32>) {
    let mut out = Output::new();
    for _ in 0..30 {
        cluster.host(leader).node.tick();
        let (sends, _) = cluster.host(leader).finish(0, 9_000);
        for (node, bytes) in sends {
            if node == to {
                cluster.host(to).node.received(0, leader, &bytes).unwrap();
            }
        }
        let result = cluster.host(to).node.finish(0, 9_000, &mut out);
        if result.is_err() {
            return (result, out);
        }
        // Its handshake and what it answers to entries it cannot take: the
        // leader goes by what the member acknowledged before.
        for (node, bytes) in out.sends.drain(..) {
            if node == leader {
                cluster.host(leader).node.received(0, to, &bytes).unwrap();
            }
        }
    }
    (Ok(()), out)
}

#[test]
fn a_member_that_comes_back_without_its_log_stops_before_it_says_anything() {
    let mut cluster = Cluster::new(1);
    let (leader, lost, _) = cluster.roles();
    for ticket in 0..5 {
        cluster.write(leader, ticket);
    }
    cluster.tick();
    let commit = cluster.host(leader).shard(0).group().commit_index();
    assert!(commit >= 5);

    // The node is started again on an empty directory.
    cluster.replace(Host::open(lost, vec![None], |_| {}));
    let (result, out) = hear_from_leader(&mut cluster, leader, lost);
    let Err(Fatal::Behind(behind)) = result else {
        panic!("the member went on: {result:?}");
    };
    assert_eq!((behind.from, behind.last_index), (leader, 0));
    assert!(behind.commit > 0 && behind.commit <= commit, "{behind:?}");
    // Nothing for the log, nothing for the other nodes, nothing to apply.
    assert!(out.is_empty(), "{out:?}");
    // And it stays that way, whatever arrives.
    let host = cluster.host(lost);
    host.node.tick();
    let mut out = Output::new();
    assert_eq!(
        host.node.finish(0, 9_100, &mut out),
        Err(Fatal::Behind(behind))
    );
    assert!(out.is_empty());
    assert!(host.stores[0].is_empty());
}

#[test]
fn a_member_that_comes_back_with_an_older_log_stops_before_it_says_anything() {
    let mut cluster = Cluster::new(1);
    let (leader, lost, _) = cluster.roles();
    for ticket in 0..3 {
        cluster.write(leader, ticket);
    }
    cluster.tick();
    // A copy of the node's log, as a backup would hold it.
    let copy = cluster.host(lost).files[0].clone();
    let had = cluster.host(lost).shard(0).group().log().last_index();
    for ticket in 3..8 {
        cluster.write(leader, ticket);
    }
    cluster.tick();
    assert!(cluster.host(lost).shard(0).group().log().last_index() > had);

    cluster.replace(Host::open(lost, vec![Some(copy)], |_| {}));
    let (result, out) = hear_from_leader(&mut cluster, leader, lost);
    let Err(Fatal::Behind(behind)) = result else {
        panic!("the member went on: {result:?}");
    };
    assert_eq!((behind.from, behind.last_index), (leader, had));
    assert!(behind.commit > had, "{behind:?}");
    assert!(out.is_empty(), "{out:?}");
}

#[test]
fn a_member_that_was_away_and_comes_back_with_its_log_goes_on() {
    let mut cluster = Cluster::new(1);
    let (leader, away, _) = cluster.roles();
    for ticket in 0..3 {
        cluster.write(leader, ticket);
    }
    cluster.tick();
    // It misses writes, and is started again with the log it had.
    let file = cluster.host(away).files[0].clone();
    cluster.cut.push(away);
    for ticket in 3..8 {
        cluster.write(leader, ticket);
    }
    cluster.cut.clear();
    cluster.replace(Host::open(away, vec![Some(file)], |_| {}));
    for _ in 0..30 {
        cluster.tick();
    }
    let store = cluster.host(leader).stores[0].clone();
    assert_eq!(store.len(), 8);
    assert_eq!(cluster.host(away).stores[0], store);
}

#[test]
fn a_restart_reads_the_log_back_and_applies_it_again() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    for ticket in 0..5 {
        cluster.host(leader).shard(0).write(ticket, b"INCR n");
        cluster.settle();
    }
    cluster.tick();
    let other = (1..=3).find(|&id| id != leader).unwrap();
    let before = cluster.host(other).stores[0].clone();
    assert_eq!(before.len(), 5);
    let applied = cluster.host(other).applied[0];
    let term = cluster.host(other).shard(0).group().term();

    // What a crash left: the file, and half a record behind it.
    let mut file = cluster.host(other).files[0].clone();
    let len = file.len();
    file.extend_from_slice(&[0x5a; 21]);
    let mut again = Host::open(other, vec![Some(file)], |_| {});
    assert_eq!(again.files[0].len(), len, "the tail was cut off");
    assert_eq!(again.starts, [len as u64]);
    assert_eq!(again.shard(0).group().term(), term);
    // Nothing is applied before the start is synced.
    again.finish(0, 0);
    assert!(again.stores[0].is_empty());
    again.start();
    again.finish(0, 0);
    // What the log says was committed is applied again, from the first
    // entry: the store was not kept.
    let again_applied = again.applied[0];
    assert!(again_applied <= applied, "{again_applied} of {applied}");
    assert_eq!(again.stores[0][..], before[..again.stores[0].len()]);
    cluster.hosts[other as usize - 1] = again;
    cluster.connect(other);
    // The other ends make their connections to this node again.
    for id in (1..=3).filter(|&id| id != other) {
        let expected = (id < other).then_some(other);
        cluster.host(id).node.links_mut(0).open(other, expected);
    }
    for _ in 0..5 {
        cluster.tick();
    }
    assert_eq!(cluster.host(other).stores[0], before);
    assert_eq!(cluster.host(other).applied[0], applied);
    assert_eq!(cluster.host(other).take_replies(), []);
}

#[test]
fn a_file_that_is_not_a_log_is_not_opened() {
    let open = |file: &[u8], shard: u32| {
        let config = settings(1, 2, shard);
        Shard::<u32>::open(config, None, &[file], &silent())
    };
    assert!(matches!(open(&[7; 200], 0), Err(OpenError::Header(_))));
    // An empty file is one that was never written to: a new log.
    let (_, start) = open(b"", 0).unwrap();
    assert_eq!((start.len, start.write.len()), (0, SEGMENT_HEADER_LEN));

    // The log of another shard.
    let host = Host::open(1, vec![None, None], |_| {});
    let error = open(&host.files[1], 0).unwrap_err();
    assert!(matches!(error, OpenError::Replay(_)), "{error}");
    assert!(error.to_string().contains("belongs to shard 1 of 2"));
    assert!(open(&host.files[0], 0).is_ok());
}

#[test]
fn the_writes_of_an_iteration_fill_entries_of_a_limited_size() {
    let mut cluster = Cluster::with(1, |config| config.max_entry_bytes = 64);
    let leader = cluster.serving(0);
    let applied = cluster.host(leader).applied[0];
    let request = [b'x'; 20];
    for ticket in 0..7 {
        cluster.host(leader).shard(0).write(ticket, &request);
    }
    let (writes, syncs) = (cluster.host(leader).writes, cluster.host(leader).syncs);
    cluster.iterate(leader, 0, 0);
    let host = cluster.host(leader);
    assert_eq!((host.writes, host.syncs), (writes + 1, syncs + 1));
    cluster.settle();
    let host = cluster.host(leader);
    let expected: Vec<(u32, Reply)> = (0..7)
        .map(|ticket| (ticket, Reply::Wrote(ticket as usize + 1)))
        .collect();
    assert_eq!(host.take_replies(), expected);
    // Two requests fit into an entry with its header, a third does not.
    assert_eq!(host.applied[0], applied + 4);
}

#[test]
fn a_request_that_does_not_fit_into_a_frame_is_refused() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    let host = cluster.host(leader);
    host.shard(0).write(1, &vec![0; MAX_REQUEST_LEN + 1]);
    host.shard(0).write(2, b"SET a 1");
    cluster.settle();
    let host = cluster.host(leader);
    let expected = [(1, Reply::Refused(Refusal::TooLarge)), (2, Reply::Wrote(1))];
    assert_eq!(host.take_replies(), expected);
    assert_eq!(host.shard(0).stats().messages_too_long, 0);
}

#[test]
fn the_longest_request_is_replicated() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    let request = vec![7; MAX_REQUEST_LEN];
    cluster.host(leader).shard(0).write(1, &request);
    cluster.settle();
    cluster.tick();
    for host in &mut cluster.hosts {
        assert_eq!(host.stores[0].len(), 1, "node {}", host.id);
        assert_eq!(host.stores[0][0], request, "node {}", host.id);
        assert_eq!(host.shard(0).stats().messages_too_long, 0);
    }
}

#[test]
fn the_shards_of_a_node_are_led_by_one_node() {
    let mut cluster = Cluster::new(3);
    let serves_all = |host: &Host| host.node.view().report().shards_served == 3;
    let mut leader = None;
    for _ in 0..1_000 {
        cluster.tick();
        leader = cluster
            .hosts
            .iter()
            .find(|host| serves_all(host))
            .map(|host| host.id);
        if leader.is_some() {
            break;
        }
    }
    let leader = leader.expect("a node that serves every shard");
    let host = cluster.host(leader);
    assert_eq!(host.node.view().report().shards_served, 3);
    assert!(host.node.view().serves_all(0..3));
    // Each shard has its own log and its own connections.
    for shard in 0..3 {
        let request = format!("SET k{shard} v");
        cluster
            .host(leader)
            .shard(shard)
            .write(shard, request.as_bytes());
    }
    cluster.settle();
    let host = cluster.host(leader);
    let expected: Vec<(u32, Reply)> = (0..3).map(|shard| (shard, Reply::Wrote(1))).collect();
    assert_eq!(host.take_replies(), expected);
    for (shard, store) in host.stores.iter().enumerate() {
        assert_eq!(store[..], [format!("SET k{shard} v").into_bytes()]);
    }
}

// ---- connections ----

fn hello(node: u64) -> Hello {
    settings(node, 1, 0).hello()
}

/// The members the shards of these tests begin with.
fn three() -> MemberTable {
    MemberTable::from_ids(&[1, 2, 3], &[])
}

#[test]
fn a_link_sends_its_handshake_once_and_reads_the_other_in_pieces() {
    let mut ours = Link::new(hello(1), Some(2));
    let mut theirs = Link::new(hello(2), None);
    assert_eq!((ours.peer(), theirs.peer()), (Some(2), None));

    let mut sent = Vec::new();
    ours.greet(&mut sent);
    ours.greet(&mut sent);
    assert_eq!(sent.len(), crate::peer::HELLO_LEN);
    encode_frame(&mut sent, FrameKind::Message, 0, b"one").unwrap();
    encode_frame(&mut sent, FrameKind::NodeState, 0, b"two").unwrap();

    let mut frames = Vec::new();
    for byte in &sent {
        theirs.push(std::slice::from_ref(byte));
        while let Some(frame) = theirs.next_frame(&three()).unwrap() {
            frames.push((frame.kind, frame.payload.to_vec()));
        }
    }
    let expected = [
        (FrameKind::Message, b"one".to_vec()),
        (FrameKind::NodeState, b"two".to_vec()),
    ];
    assert_eq!(frames, expected);
    assert_eq!(theirs.peer(), Some(1));
    assert_eq!(theirs.theirs(), Some(hello(1)));
    assert_eq!(theirs.buffered(), 0);
}

#[test]
fn a_link_fails_for_good_on_a_node_it_cannot_replicate_with() {
    type Change = fn(&mut Hello);
    let cases: [(Change, Option<u64>); 4] = [
        (|hello| hello.cluster += 1, None),
        (|hello| hello.shard_layout += 1, None),
        (|hello| hello.snapshot_format += 1, None),
        // Not the node the connection was made to.
        (|_| {}, Some(3)),
    ];
    for (change, expected) in cases {
        let mut other = hello(2);
        change(&mut other);
        let mut sent = Vec::new();
        other.encode(&mut sent);
        encode_frame(&mut sent, FrameKind::Message, 0, b"one").unwrap();
        let mut link = Link::new(hello(1), expected);
        link.push(&sent);
        let error = link.next_frame(&three()).unwrap_err();
        assert!(matches!(error, LinkError::Mismatch(_)), "{error}");
        assert_eq!(link.next_frame(&three()).unwrap_err(), error);
    }
    // Bytes that are no handshake at all.
    let mut link = Link::new(hello(1), None);
    link.push(&[1; 80]);
    let error = link.next_frame(&three()).unwrap_err();
    assert!(matches!(error, LinkError::Inbound(_)), "{error}");
}

/// What is sent on each connection without what the node says of the
/// founding of its cluster; a connection on which nothing else is sent is
/// left out.
fn besides_founding(sends: &[(u64, Vec<u8>)]) -> Vec<(u64, Vec<u8>)> {
    let strip = |bytes: &Vec<u8>| {
        let (mut left, mut kept) = (&bytes[..], Vec::new());
        if matches!(Hello::decode(left), Ok(Some(_))) {
            kept.extend_from_slice(&left[..HELLO_LEN]);
            left = &left[HELLO_LEN..];
        }
        while let Ok(Some((frame, len))) = Frame::decode(left) {
            if frame.kind != FrameKind::Founding {
                kept.extend_from_slice(&left[..len]);
            }
            left = &left[len..];
        }
        kept.extend_from_slice(left);
        kept
    };
    let stripped = sends.iter().map(|(to, bytes)| (*to, strip(bytes)));
    stripped.filter(|(_, bytes)| !bytes.is_empty()).collect()
}

#[test]
fn frames_go_out_on_the_newest_connection_to_their_node() {
    let (mut shard, start) = Shard::<u32>::open(settings(1, 1, 0), None, &[], &silent()).unwrap();
    shard.wal_synced(0, start.end);
    let mut links = Links::new(hello(1), 1);
    let mut out = Output::<u32>::new();
    let frames = |out: &mut Output<u32>| {
        out.frames.push((2, b"to two".to_vec()));
        out.frames.push((3, b"to three".to_vec()));
    };

    // No connection: nothing is sent.
    frames(&mut out);
    links.route(&mut out, &shard);
    assert!(out.sends.is_empty() && out.frames.is_empty());

    // A connection made to node 2, and one accepted from a node that has
    // not said who it is.
    links.open(10, Some(2));
    links.open(11, None);
    assert_eq!((links.peer(10), links.peer(11)), (Some(2), None));
    frames(&mut out);
    links.route(&mut out, &shard);
    // Behind the handshake, the members of the group.
    let mut greeting = Vec::new();
    hello(1).encode(&mut greeting);
    encode_frame(&mut greeting, FrameKind::Members, 0, &three().to_bytes()).unwrap();
    let mut first = greeting.clone();
    first.extend_from_slice(b"to two");
    assert_eq!(
        besides_founding(&out.sends),
        [(10, first), (11, greeting.clone())]
    );

    // It is node 3.
    let mut theirs = Vec::new();
    hello(3).encode(&mut theirs);
    links.received(11, &theirs, &mut shard).unwrap();
    assert_eq!(links.peer(11), Some(3));
    out.clear();
    frames(&mut out);
    links.route(&mut out, &shard);
    assert_eq!(
        besides_founding(&out.sends),
        [(10, b"to two".to_vec()), (11, b"to three".to_vec())]
    );

    // Node 2 connects as well; the newer connection is used.
    links.open(12, None);
    let mut theirs = Vec::new();
    hello(2).encode(&mut theirs);
    links.received(12, &theirs, &mut shard).unwrap();
    out.clear();
    frames(&mut out);
    links.route(&mut out, &shard);
    let mut newest = greeting.clone();
    newest.extend_from_slice(b"to two");
    assert_eq!(
        besides_founding(&out.sends),
        [(12, newest), (11, b"to three".to_vec())]
    );

    // A connection that fails is closed here.
    assert_eq!(links.len(), 3);
    let error = links.received(11, &[0xff; 16], &mut shard).unwrap_err();
    assert!(matches!(error, LinkError::Inbound(_)));
    assert_eq!(links.len(), 2);
    assert_eq!(links.received(11, b"", &mut shard), Err(LinkError::Closed));
    links.close(12);
    links.close(10);
    assert!(links.is_empty());
}

/// A limit that a few writes reach.
fn low_limit(config: &mut ShardConfig) {
    config.max_under_way_bytes = 300;
}

/// How a follower loses what is on its way to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lost {
    /// The connection is closed, and there is another one later.
    Closed,
    /// The other one is there before this one is closed.
    Replaced,
    /// The follower is killed and started again.
    Killed,
}

/// What was sent and not acknowledged is not under way any more when its
/// connection is lost, and when another one replaces it. A follower to
/// which as much was under way as may be is sent it again at once, and not
/// when the leader takes it for lost.
#[test]
fn a_connection_that_is_lost_or_replaced_gives_back_what_was_under_way() {
    for lost in [Lost::Closed, Lost::Replaced, Lost::Killed] {
        let mut cluster = Cluster::with(1, low_limit);
        let leader = cluster.serving(0);
        let follower = leader % 3 + 1;
        cluster.cut.push(follower);
        for ticket in 0..20 {
            cluster.write(leader, ticket);
        }
        let host = cluster.host(leader);
        let under_way = host.shard(0).group.under_way(follower);
        assert!((300..600).contains(&under_way), "{under_way} bytes");
        if lost == Lost::Replaced {
            let mut theirs = Vec::new();
            hello(follower).encode(&mut theirs);
            host.node.links_mut(0).open(20, None);
            host.node.received(0, 20, &theirs).unwrap();
        } else {
            host.shard(0).peer_lost(follower);
        }
        assert_eq!(host.shard(0).group.under_way(follower), 0);

        host.node.links_mut(0).close(20);
        cluster.cut.clear();
        if lost == Lost::Killed {
            let file = cluster.host(follower).files[0].clone();
            let files = vec![(None, vec![file])];
            cluster.replace(Host::open_with(follower, files, low_limit));
        }
        for _ in 0..3 {
            cluster.tick();
        }
        let stored = cluster.host(leader).stores[0].clone();
        assert_eq!(stored.len(), 20);
        assert_eq!(cluster.host(follower).stores[0], stored, "{lost:?}");
    }
}

/// A member that loads a snapshot drops the entries behind it. They are
/// sent one message at a time until it holds the snapshot, so no more than
/// that is lost, and the member has the rest as soon as it has loaded it.
#[test]
fn entries_that_arrive_while_a_snapshot_is_loaded_are_sent_again_at_once() {
    fn tune(config: &mut ShardConfig) {
        small_with_some_kept(config);
        low_limit(config);
        // The log is cut once in this test.
        config.snapshot_bytes = 4000;
    }
    let mut cluster = Cluster::with(1, tune);
    let (leader, behind, _) = cluster.roles();
    cluster.cut.push(behind);
    for ticket in 0..30 {
        cluster.write(leader, ticket);
    }
    cluster.host(behind).hold_loads = true;
    cluster.host(leader).shard(0).peer_lost(behind);
    cluster.cut.clear();
    for _ in 0..30 {
        cluster.tick();
    }
    assert_eq!(cluster.host(leader).shard(0).stats().snapshots_sent, 1);
    assert!(cluster.host(behind).shard(0).loading_whole());

    // More than the limit, and less than what has the log cut again.
    for ticket in 30..36 {
        cluster.write(leader, ticket);
        cluster.tick();
    }
    let host = cluster.host(leader);
    assert_eq!(host.shard(0).stats().snapshots_sent, 1);
    assert_eq!(host.shard(0).group.under_way(behind), 0);

    cluster.host(behind).load_snapshot(0);
    for _ in 0..3 {
        cluster.tick();
    }
    let stored = cluster.host(leader).stores[0].clone();
    assert_eq!(stored.len(), 36);
    assert_eq!(cluster.host(behind).stores[0], stored);
    assert_eq!(cluster.host(leader).shard(0).stats().snapshots_sent, 1);
}

#[test]
fn frames_that_are_not_messages_of_the_shard_are_counted() {
    let (mut shard, start) = Shard::<u32>::open(settings(1, 2, 1), None, &[], &silent()).unwrap();
    // Before the start nothing is even looked at.
    shard.frame(FrameKind::NodeState, 1, b"");
    assert_eq!(shard.stats(), Stats::default());
    shard.wal_synced(0, start.end);
    shard.frame(FrameKind::NodeState, 1, b"");
    shard.frame(FrameKind::SnapshotBegin, 1, b"");
    shard.frame(FrameKind::Message, 0, b"");
    shard.frame(FrameKind::Message, 1, &[0xff; 9]);
    assert_eq!(shard.stats().frames_refused, 4);
    assert_eq!(shard.stats().messages_refused, 0);
}

// ---- snapshots ----

/// A log that asks for a snapshot every few entries and keeps nothing
/// before one, and snapshots that travel in small pieces.
fn small(config: &mut ShardConfig) {
    config.snapshot_bytes = 400;
    config.keep_bytes = 0;
    config.snapshot_chunk_bytes = 16;
}

impl Cluster {
    /// Hands a write of some length to a node and lets it be done.
    fn write(&mut self, id: u64, ticket: u32) {
        let request = format!("SET key-{ticket:04} {:040}", ticket);
        self.host(id).shard(0).write(ticket, request.as_bytes());
        self.settle();
    }

    /// Puts a node that was opened again in the place of the one before,
    /// with connections at both ends.
    fn replace(&mut self, host: Host) {
        let id = host.id;
        self.hosts[id as usize - 1] = host;
        self.connect(id);
        for other in (1..=3).filter(|&other| other != id) {
            let expected = (other < id).then_some(id);
            self.host(other).node.links_mut(0).open(id, expected);
        }
        self.host(id).start();
    }

    /// The node that serves shard 0 and the two that do not.
    fn roles(&mut self) -> (u64, u64, u64) {
        let leader = self.serving(0);
        let mut others = (1..=3).filter(|&id| id != leader);
        (leader, others.next().unwrap(), others.next().unwrap())
    }
}

#[test]
fn a_log_is_cut_only_behind_a_snapshot_that_is_kept() {
    let mut cluster = Cluster::with(1, small);
    let (leader, ..) = cluster.roles();
    cluster.host(leader).hold_snapshots = true;
    let mut ticket = 0;
    while cluster.host(leader).taken[0].is_none() {
        cluster.write(leader, ticket);
        ticket += 1;
        assert!(ticket < 50, "no snapshot was asked for");
    }
    // The snapshot was asked for right behind an entry, of the store as
    // it is then.
    let (meta, bytes) = cluster.host(leader).taken[0].clone().unwrap();
    let now_ms = cluster.now_ms;
    let host = cluster.host(leader);
    assert_eq!(meta.members, three());
    assert_eq!(meta.now_ms, now_ms);
    let (applied, store) = store_from(&bytes);
    assert_eq!(applied, meta.mark.index);
    assert!(!store.is_empty() && store.len() <= ticket as usize);
    let asked = meta.mark.index;
    let term = host.shard(0).group().term();
    assert_eq!(meta.mark.term, term);

    // Until it is kept, nothing changes about the log, and no other one
    // is asked for.
    for more in 0..5 {
        cluster.write(leader, ticket + more);
    }
    let host = cluster.host(leader);
    let shard = host.node.shard(0);
    assert_eq!((shard.segment(), shard.snapshot()), (0, None));
    assert_eq!(shard.group().log().first_index(), 1);
    assert_eq!(shard.stats().snapshots_asked, 1);
    assert_eq!(shard.stats().compactions, 0);
    assert!(host.old[0].is_empty());
    // One that was not made is forgotten, and the next is asked for.
    host.taken[0] = None;
    host.shard(0).snapshot_failed(asked);
    cluster.write(leader, ticket + 5);
    let host = cluster.host(leader);
    let (meta, _) = host.taken[0].clone().unwrap();
    assert!(meta.mark.index > asked);
    assert_eq!(host.shard(0).stats().snapshots_asked, 2);

    // Kept: a new segment begins, and the one before it goes once the
    // new one is synced.
    let files = host.files[0].len();
    let kept = host.keep_snapshot(0);
    assert_eq!(host.shard(0).segment(), 0, "not before the next iteration");
    host.finish(0, 2_000);
    assert_eq!(host.segments[0], 1);
    assert_eq!(host.old[0].len(), 1, "named with the next iteration");
    assert_eq!(host.old[0][&0].len(), files);
    let shard = host.node.shard(0);
    assert_eq!(shard.snapshot().map(|meta| meta.mark.index), Some(kept));
    assert_eq!(shard.group().log().first_index(), kept + 1);
    assert_eq!(shard.stats().compactions, 1);
    host.finish(0, 2_000);
    assert!(host.old[0].is_empty());
    cluster.settle();

    // The node starts again from the snapshot and the segment.
    let host = cluster.host(leader);
    host.hold_snapshots = false;
    let store = host.stores[0].clone();
    let applied = host.applied[0];
    let snapshot = host.snapshots[0].clone();
    let file = host.files[0].clone();
    let mut again = Host::open_with(leader, vec![(snapshot, vec![file])], small);
    assert_eq!(again.segments[0], 1);
    assert_eq!(again.applied[0], kept);
    assert_eq!(again.shard(0).applied().0.index, kept);
    assert_eq!(again.shard(0).applied().1, now_ms);
    again.start();
    again.finish(0, 0);
    assert_eq!(again.stores[0][..], store[..again.stores[0].len()]);
    cluster.replace(again);
    for _ in 0..40 {
        cluster.tick();
    }
    assert_eq!(cluster.host(leader).stores[0], store);
    // A leader was elected in the meantime, with an entry of its own.
    assert!(cluster.host(leader).applied[0] >= applied);
    assert_eq!(cluster.host(leader).take_replies(), []);
}

#[test]
fn the_owner_takes_a_snapshot_between_two_iterations() {
    fn large(config: &mut ShardConfig) {
        config.keep_bytes = 0;
    }
    let mut host = Host::open(1, vec![None], large);
    // Before the shard has started the store is nowhere.
    assert_eq!(host.shard(0).applied_mark(), None);
    assert_eq!(host.shard(0).begin_snapshot(), None);
    drop(host);

    let mut cluster = Cluster::with(1, large);
    let (leader, ..) = cluster.roles();
    for ticket in 0..4 {
        cluster.write(leader, ticket);
    }
    let host = cluster.host(leader);
    let applied = host.applied[0];
    let mark = host
        .shard(0)
        .applied_mark()
        .expect("at the end of an entry");
    assert_eq!(mark.index, applied);
    // The shard has asked for none: the log is short.
    assert_eq!(host.shard(0).stats().snapshots_asked, 0);
    let meta = host.shard(0).begin_snapshot().expect("a snapshot to take");
    assert_eq!(meta.mark, mark);
    let bytes = store_bytes(applied, &host.stores[0]);
    host.taken[0] = Some((meta.clone(), bytes));
    assert_eq!(host.keep_snapshot(0), applied);
    host.finish(0, 0);
    let shard = host.node.shard(0);
    assert_eq!(shard.snapshot(), Some(&meta));
    assert_eq!((shard.segment(), shard.stats().compactions), (1, 1));
    assert_eq!(shard.group().log().first_index(), applied + 1);
    // The store holds nothing that the snapshot does not.
    assert_eq!(host.shard(0).begin_snapshot(), None);
    cluster.write(leader, 9);
    assert!(cluster.host(leader).shard(0).begin_snapshot().is_some());
}

#[test]
fn a_start_reads_the_segments_that_a_crash_left() {
    let mut cluster = Cluster::with(1, small);
    let (leader, ..) = cluster.roles();
    cluster.host(leader).hold_snapshots = true;
    let mut ticket = 0;
    while cluster.host(leader).taken[0].is_none() {
        cluster.write(leader, ticket);
        ticket += 1;
    }
    cluster.write(leader, ticket);
    let host = cluster.host(leader);
    let old = host.files[0].clone();
    let store = host.stores[0].clone();
    let before = host.snapshots[0].clone();
    assert!(before.is_none());
    host.keep_snapshot(0);
    host.finish(0, 2_000);
    let new = host.files[0].clone();
    let snapshot = host.snapshots[0].clone();
    assert_eq!(host.segments[0], 1);
    let header = SEGMENT_HEADER_LEN;

    // Whatever the node finds of the new segment next to the old one,
    // with the snapshot or (if the new segment does not say that the log
    // goes on from it) without, it has the log that it had.
    let check = |snapshot: &Option<Kept>, segments: Vec<Vec<u8>>, what: &str| {
        let count = segments.len();
        let mut again = Host::open_with(leader, vec![(snapshot.clone(), segments)], small);
        again.start();
        again.finish(0, 0);
        assert_eq!(again.stores[0], store, "{what}");
        assert_eq!(again.files[0].len() as u64, again.starts[0], "{what}");
        (again.segments[0], again.old[0].len() + 1 == count)
    };
    for len in 0..=new.len() {
        let segments = vec![old.clone(), new[..len].to_vec()];
        let (segment, all) = check(&snapshot, segments, &format!("{len} bytes, snapshot"));
        // A file without a header is not part of the log, and neither is
        // one whose beginning lost its end: the node may not go on in it.
        let whole = len >= header && crate::wal::holds_hard_state(&new[..len]);
        assert_eq!((segment, all), (u64::from(whole), whole), "{len} bytes");
    }
    for len in 0..=header {
        let segments = vec![old.clone(), new[..len].to_vec()];
        check(&before, segments, &format!("{len} bytes, no snapshot"));
    }
    check(&snapshot, vec![new.clone()], "the new segment alone");
    check(&snapshot, vec![old.clone()], "the old segment alone");
    check(&before, vec![old.clone()], "the old segment, no snapshot");

    // The log ends before a last file whose beginning lost its end: what
    // is appended there would need the file before it for as long as it
    // is read, and that file is removed first. The start names the file.
    let (meta, _) = snapshot.clone().unwrap();
    let mut cut = 0;
    for len in header..new.len() {
        let config = settings(leader, 1, 0);
        let segments = [&old[..], &new[..len]];
        let (_, start) = Shard::<u32>::open(config, Some(&meta), &segments, &silent()).unwrap();
        if crate::wal::holds_hard_state(&new[..len]) {
            assert_eq!(
                (start.segment, &start.remove[..]),
                (1, &[][..]),
                "{len} bytes"
            );
        } else {
            assert_eq!(
                (start.segment, &start.remove[..]),
                (0, &[1][..]),
                "{len} bytes"
            );
            assert_eq!(start.len, old.len() as u64, "{len} bytes");
            cut += 1;
        }
    }
    assert!(cut > 0);

    // A file from before an earlier snapshot that is still there, with
    // the ones between it and the last gone, is not part of the log.
    let config = settings(leader, 1, 0);
    let (meta, _) = snapshot.clone().unwrap();
    let mut later = Vec::new();
    let header = SegmentHeader {
        identity: config.identity(),
        sequence: 3,
        first_index: meta.mark.index + 1,
    };
    let mut writer = RecordWriter::new(header.encode(&mut later));
    writer.snapshot(&mut later, meta.mark);
    let (shard, start) =
        Shard::<u32>::open(config, Some(&meta), &[&old, &later], &silent()).unwrap();
    assert_eq!((start.segment, &start.remove[..]), (3, &[0][..]));
    assert_eq!(shard.group().log().first_index(), meta.mark.index + 1);
    // Segments in another order are not a log.
    let config = settings(leader, 1, 0);
    let error = Shard::<u32>::open(config, Some(&meta), &[&later, &old], &silent()).unwrap_err();
    assert!(matches!(error, OpenError::Replay(_)), "{error}");

    // The log does not go on from an earlier state of the store than the
    // one its first segment begins behind.
    let config = settings(leader, 1, 0);
    let error = Shard::<u32>::open(config, None, &[&new], &silent()).unwrap_err();
    assert!(matches!(error, OpenError::Recover(_)), "{error}");
    // A snapshot of a group that the node was removed from is opened, by
    // a member that stands back.
    let (mut meta, _) = snapshot.clone().unwrap();
    meta.members = three()
        .change(&MemberChange::Remove { id: leader })
        .unwrap();
    let config = settings(leader, 1, 0);
    let (shard, _) = Shard::<u32>::open(config, Some(&meta), &[&new], &silent()).unwrap();
    assert!(shard.removed() && !shard.removal_confirmed());
}

/// As [`small`], with a few entries kept before a snapshot: a member
/// that is one entry behind gets the entry.
fn small_with_some_kept(config: &mut ShardConfig) {
    small(config);
    config.keep_bytes = 200;
}

#[test]
fn a_member_behind_the_log_is_sent_a_snapshot_in_chunks() {
    let mut cluster = Cluster::with(1, small_with_some_kept);
    let (leader, behind, _) = cluster.roles();
    cluster.write(leader, 0);
    cluster.tick();
    cluster.cut.push(behind);
    for ticket in 1..30 {
        cluster.write(leader, ticket);
    }
    let host = cluster.host(leader);
    assert!(host.node.shard(0).stats().compactions >= 1);
    let first = host.node.shard(0).group().log().first_index();
    assert!(first > cluster.host(behind).applied[0] + 1);
    let store = cluster.host(leader).stores[0].clone();
    let applied = cluster.host(leader).applied[0];

    // The member loads the snapshot when the test says so.
    cluster.host(behind).hold_loads = true;
    cluster.cut.clear();
    for _ in 0..30 {
        cluster.tick();
        if cluster.host(leader).node.shard(0).stats().snapshots_sent == 1 {
            break;
        }
    }
    let sender = cluster.host(leader).node.shard(0).stats();
    assert_eq!((sender.snapshots_sent, sender.sends_failed), (1, 0));
    let host = cluster.host(behind);
    assert_eq!((host.begun[0], host.aborted[0]), (1, 0));
    let (meta, bytes) = host.arriving[0].clone().unwrap();
    let len = bytes.len();
    assert!(len > 20 * 16, "more than a few chunks: {len} bytes");
    assert_eq!(store_from(&bytes).0, meta.mark.index);

    // Until then it is a member without contents: it executes nothing,
    // serves nothing, and does not ask to be elected.
    let term = host.shard(0).group().term();
    assert!(host.stores[0].is_empty());
    assert!(host.shard(0).empty() && host.shard(0).loading());
    host.shard(0).read(900);
    host.shard(0).write(901, b"SET a 1");
    for _ in 0..100 {
        cluster.tick();
    }
    let host = cluster.host(behind);
    let refused = Reply::Refused(Refusal::TryAgain);
    assert_eq!(
        host.take_replies(),
        [(900, refused.clone()), (901, refused)]
    );
    assert!(host.stores[0].is_empty());
    assert_eq!(host.shard(0).group().term(), term);
    assert_eq!(host.shard(0).stats().loads_done, 0);

    // Loaded: the log goes on behind the snapshot, in a new segment.
    let index = host.load_snapshot(0);
    assert_eq!(index, meta.mark.index);
    for ticket in 30..33 {
        cluster.write(leader, ticket);
    }
    cluster.tick();
    let host = cluster.host(behind);
    let shard = host.node.shard(0);
    assert!(!shard.empty() && !shard.loading());
    assert_eq!(shard.stats().loads_done, 1);
    // It takes snapshots of its own from here on.
    assert!(shard.snapshot().unwrap().mark.index >= meta.mark.index);
    assert!(shard.segment() >= 1);
    assert!(host.old[0].is_empty());
    assert_eq!(host.stores[0][..store.len()], store[..]);
    assert_eq!(host.stores[0].len(), store.len() + 3);
    assert_eq!(host.applied[0], applied + 3);
    assert_eq!(host.take_replies(), []);

    // It starts again from that snapshot and that segment.
    let snapshot = host.snapshots[0].clone();
    let file = host.files[0].clone();
    let whole = host.stores[0].clone();
    let tune = small_with_some_kept;
    let mut again = Host::open_with(behind, vec![(snapshot, vec![file])], tune);
    again.start();
    again.finish(0, 0);
    assert_eq!(again.stores[0][..], whole[..again.stores[0].len()]);
    assert!(again.stores[0].len() >= store.len());
}

/// A cluster in which one member is cut off, far enough behind to need a
/// snapshot; returns the cluster, the leader and that member.
fn one_behind() -> (Cluster, u64, u64) {
    let mut cluster = Cluster::with(1, small);
    let (leader, behind, _) = cluster.roles();
    cluster.cut.push(behind);
    for ticket in 0..30 {
        cluster.write(leader, ticket);
    }
    (cluster, leader, behind)
}

#[test]
fn a_transfer_that_ends_early_is_begun_again() {
    let (mut cluster, leader, behind) = one_behind();
    // A connection that ends in the middle: the sender gives up, and the
    // receiver drops what it has when nothing more arrives.
    cluster.cut.clear();
    cluster.host(behind).hold_loads = true;
    let failed = cluster.host(leader).node.shard(0).stats().sends_failed;
    let mut sending = false;
    for _ in 0..200 {
        cluster.now_ms += 100;
        for id in 1..=3 {
            cluster.host(id).node.tick();
            cluster.iterate(id, 0, 0);
        }
        while let Some((to, shard, from, bytes)) = cluster.wire.pop_front() {
            cluster.host(to).node.received(shard, from, &bytes).unwrap();
        }
        let host = cluster.host(leader);
        if host.node.shard(0).sending() > 0 && cluster.host(behind).begun[0] > 0 {
            sending = true;
            break;
        }
        let driver = cluster.host(leader).node.shard_mut(0);
        (1..=3).for_each(|peer| driver.snapshot_sent(peer));
    }
    assert!(sending, "no transfer was begun");
    cluster.host(leader).node.shard_mut(0).peer_lost(behind);
    assert_eq!(cluster.host(leader).node.shard(0).sending(), 0);
    let sender = cluster.host(leader).node.shard(0).stats();
    assert_eq!(sender.sends_failed, failed + 1);
    cluster.cut.push(behind);
    for _ in 0..30 {
        cluster.tick();
    }
    let host = cluster.host(behind);
    assert_eq!((host.begun[0], host.aborted[0]), (1, 1));
    assert!(host.arriving[0].is_none());
    assert!(host.shard(0).empty() && !host.shard(0).loading());
    assert_eq!(host.shard(0).stats().loads_failed, 1);

    // It stays without contents until another one arrives in full.
    cluster.cut.clear();
    cluster.host(behind).hold_loads = false;
    for _ in 0..60 {
        cluster.tick();
    }
    let store = cluster.host(leader).stores[0].clone();
    let host = cluster.host(behind);
    assert_eq!(host.stores[0], store);
    assert!(!host.shard(0).empty());
    assert_eq!(host.shard(0).stats().loads_done, 1);
}

/// A member whose owner takes no frames for a while, because it loads
/// what it has of a snapshot, says so at every tick. Then the leader that
/// needs it for a majority keeps its place and the transfer goes on where
/// it was; without, the leader gives up its place and the member what it
/// has of the snapshot, and nothing is left of the transfer.
#[test]
fn a_member_that_loads_slowly_keeps_its_leader_and_its_snapshot() {
    for says in [true, false] {
        let (mut cluster, leader, behind) = one_behind();
        let third = (1..=3).find(|&id| id != leader && id != behind).unwrap();
        // The leader has the member that is behind and nobody else.
        cluster.cut = vec![third];
        let mut sending = false;
        for _ in 0..200 {
            cluster.now_ms += 100;
            for id in 1..=3 {
                cluster.host(id).node.tick();
                cluster.iterate(id, 0, 0);
            }
            while let Some((to, shard, from, bytes)) = cluster.wire.pop_front() {
                if to != third && from != third {
                    cluster.host(to).node.received(shard, from, &bytes).unwrap();
                }
            }
            if cluster.host(leader).node.shard(0).sending() > 0 && cluster.host(behind).begun[0] > 0
            {
                sending = true;
                break;
            }
            let driver = cluster.host(leader).node.shard_mut(0);
            (1..=3).for_each(|peer| driver.snapshot_sent(peer));
        }
        assert!(sending, "no transfer was begun");
        let term = cluster.host(leader).node.shard(0).group().term();
        let failed = cluster.host(leader).node.shard(0).stats().sends_failed;

        // The member takes nothing for four election timeouts: what the
        // leader sends it waits, heartbeats and all, and no further piece
        // of the snapshot leaves the leader.
        let ticks = 4 * cluster
            .host(leader)
            .node
            .shard(0)
            .config()
            .node
            .election_ticks;
        let mut waits = VecDeque::new();
        for _ in 0..ticks {
            cluster.now_ms += 100;
            for id in 1..=3 {
                cluster.host(id).node.tick();
                if says && id == behind {
                    cluster.host(id).node.shard_mut(0).snapshot_waits();
                }
                cluster.iterate(id, 0, 0);
            }
            while let Some((to, shard, from, bytes)) = cluster.wire.pop_front() {
                if to == behind {
                    waits.push_back((shard, from, bytes));
                } else if to != third && from != third {
                    cluster.host(to).node.received(shard, from, &bytes).unwrap();
                }
            }
        }
        let host = cluster.host(leader);
        let group = host.node.shard(0).group();
        let leads = group.role() == Role::Leader && group.term() == term;
        assert_eq!(leads, says, "the leader, told {says}");
        assert_eq!(host.node.shard(0).stats().sends_failed, failed);
        let host = cluster.host(behind);
        assert_eq!(host.begun[0], 1);
        assert_eq!(host.aborted[0], usize::from(!says), "told {says}");
        if !says {
            continue;
        }

        // What waited arrives, and the rest of the same snapshot after it.
        for (shard, from, bytes) in waits {
            cluster
                .host(behind)
                .node
                .received(shard, from, &bytes)
                .unwrap();
        }
        cluster.cut.clear();
        for _ in 0..60 {
            cluster.tick();
        }
        let group = cluster.host(leader).node.shard(0).group();
        assert_eq!((group.role(), group.term()), (Role::Leader, term));
        let sender = cluster.host(leader).node.shard(0).stats();
        assert_eq!(sender.sends_failed, failed);
        let store = cluster.host(leader).stores[0].clone();
        let host = cluster.host(behind);
        assert_eq!(host.stores[0], store);
        assert_eq!((host.begun[0], host.aborted[0]), (1, 0));
        assert_eq!(host.shard(0).stats().loads_done, 1);
    }
}

#[test]
fn a_start_from_a_snapshot_that_the_log_does_not_reach_goes_on_behind_it() {
    let (mut cluster, leader, behind) = one_behind();
    // The member went down with a snapshot that had arrived and was kept,
    // before its log said anything about it.
    let snapshot = cluster.host(leader).snapshots[0].clone();
    let index = snapshot.as_ref().unwrap().0.mark.index;
    let file = cluster.host(behind).files[0].clone();
    assert!(cluster.host(behind).applied[0] < index);
    let again = Host::open_with(behind, vec![(snapshot.clone(), vec![file.clone()])], small);
    // The log says so first of all.
    assert!(again.files[0].len() > file.len());
    assert_eq!(again.starts[0], again.files[0].len() as u64);
    assert_eq!(again.applied[0], index);
    cluster.replace(again);
    cluster.cut.clear();
    for _ in 0..40 {
        cluster.tick();
    }
    cluster.write(leader, 500);
    cluster.tick();
    let store = cluster.host(leader).stores[0].clone();
    assert_eq!(cluster.host(behind).stores[0], store);

    // What it wrote from there on reads back.
    let host = cluster.host(behind);
    let files: Vec<Vec<u8>> = host.old[0]
        .values()
        .cloned()
        .chain([host.files[0].clone()])
        .collect();
    let snapshot = host.snapshots[0].clone();
    let mut again = Host::open_with(behind, vec![(snapshot, files)], small);
    again.start();
    again.finish(0, 0);
    assert_eq!(again.stores[0][..], store[..again.stores[0].len()]);
}

#[test]
fn a_snapshot_that_cannot_be_read_or_loaded_is_given_up() {
    let (mut cluster, leader, behind) = one_behind();
    // The sender cannot read its snapshot: the protocol is told, and
    // tries again.
    let kept = cluster.host(leader).snapshots[0].take();
    cluster.cut.clear();
    for _ in 0..20 {
        cluster.tick();
    }
    let sender = cluster.host(leader).node.shard(0).stats();
    assert!(sender.sends_failed >= 1, "{sender:?}");
    assert_eq!(sender.snapshots_sent, 0);
    assert_eq!(cluster.host(behind).begun[0], 0);
    cluster.host(leader).snapshots[0] = kept;

    // The receiver cannot load what arrived.
    cluster.host(behind).hold_loads = true;
    for _ in 0..40 {
        cluster.tick();
        if cluster.host(behind).arriving[0].is_some() {
            break;
        }
    }
    let host = cluster.host(behind);
    let (meta, _) = host.arriving[0].take().expect("a snapshot arrived");
    host.shard(0).snapshot_load_failed(meta.mark.index);
    host.hold_loads = false;
    host.finish(0, 0);
    // The owner has dropped what it had; it is not told to.
    assert_eq!(host.aborted[0], 0);
    assert_eq!(host.shard(0).stats().loads_failed, 1);
    assert!(host.shard(0).empty() && !host.shard(0).loading());
    for _ in 0..80 {
        cluster.tick();
    }
    let store = cluster.host(leader).stores[0].clone();
    let host = cluster.host(behind);
    assert_eq!(host.stores[0], store);
    assert_eq!(host.shard(0).stats().loads_done, 1);
    assert!(host.begun[0] >= 2);
}

#[test]
fn a_write_that_a_snapshot_covers_has_no_reply() {
    let mut cluster = Cluster::with(1, small);
    let (leader, ..) = cluster.roles();
    cluster.write(leader, 0);
    cluster.tick();
    assert_eq!(cluster.host(leader).take_replies().len(), 1);
    // The leader is cut off with a write that it has proposed.
    cluster.cut.push(leader);
    cluster.host(leader).shard(0).write(1, b"SET lost 1");
    cluster.iterate(leader, 0, 5_000);
    cluster.wire.clear();
    assert_eq!(cluster.host(leader).shard(0).queued(), 1);
    // The others go on without it, far enough to cut their logs.
    let mut next = None;
    for _ in 0..300 {
        cluster.tick();
        let serving =
            |host: &Host| host.id != leader && host.node.shard(0).status() == ShardStatus::Serving;
        next = cluster
            .hosts
            .iter()
            .find(|host| serving(host))
            .map(|host| host.id);
        if next.is_some() {
            break;
        }
    }
    let next = next.expect("another node leads");
    for ticket in 100..130 {
        cluster.write(next, ticket);
    }
    assert!(cluster.host(next).node.shard(0).stats().compactions >= 1);
    assert_eq!(cluster.host(leader).take_replies(), []);

    // Back, it is sent a snapshot that ends behind the place of its write.
    cluster.cut.clear();
    for _ in 0..60 {
        cluster.tick();
    }
    let store = cluster.host(next).stores[0].clone();
    let host = cluster.host(leader);
    assert_eq!(host.shard(0).stats().loads_done, 1);
    assert_eq!(host.stores[0], store);
    assert!(!store.iter().any(|request| request == b"SET lost 1"));
    assert_eq!(host.take_replies(), [(1, Reply::Refused(Refusal::Unknown))]);
    assert_eq!(host.shard(0).queued(), 0);
}

#[test]
fn a_leader_stamps_entries_no_earlier_than_the_last_of_its_log() {
    fn early(config: &mut ShardConfig) {
        config.admit_leading = true;
    }
    let mut cluster = Cluster::with(1, early);
    let (leader, other, third) = cluster.roles();
    cluster.now_ms = 90_000;
    cluster.write(leader, 0);
    // An entry with a late time reaches one member and is not committed
    // there: the third member is away.
    cluster.cut.push(third);
    cluster.now_ms = 95_000;
    cluster.write(leader, 1);
    cluster.cut.clear();
    cluster.cut.push(leader);
    cluster.now_ms = 1_000;
    // That member leads next, with a clock that is behind, and takes a
    // write before it has applied the entry.
    let mut led = false;
    for _ in 0..300 {
        cluster.now_ms += 100;
        for id in [other, third] {
            cluster.host(id).node.tick();
        }
        if cluster.host(other).node.shard(0).group().role() == Role::Leader {
            cluster.host(other).shard(0).write(7, b"SET late 1");
            led = true;
            break;
        }
        cluster.settle();
    }
    assert!(led, "the member with the longer log leads");
    cluster.settle();
    for _ in 0..5 {
        cluster.tick();
    }
    let host = cluster.host(other);
    assert_eq!(host.take_replies(), [(7, Reply::Wrote(3))]);
    assert_eq!(host.times, [90_000, 95_000, 95_000]);
}
