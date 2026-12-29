//! Shards driven by hand: a few nodes in one thread, files that are byte
//! vectors, and connections that deliver what is sent.
//!
//! The simulation ([`crate::sim::shards`]) drives the same code under
//! faults; these tests pin down what an owner sees.

use std::collections::VecDeque;

use super::*;
use crate::group::silent;
use crate::wal::SEGMENT_HEADER_LEN;

mod damage;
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

/// One node: its shards, their files and what was done to their stores.
struct Host {
    id: u64,
    node: NodeShards<u32>,
    files: Vec<Vec<u8>>,
    /// The end each shard has to be synced up to before it starts.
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
        let shards = files.len() as u32;
        let mut opened = Vec::new();
        let mut held = Vec::new();
        let mut starts = Vec::new();
        for (shard, file) in files.into_iter().enumerate() {
            let mut config = settings(id, shards, shard as u32);
            tune(&mut config);
            let base = SnapshotMark::default();
            let (shard, start) = Shard::open(config, base, file.as_deref(), &silent()).unwrap();
            let mut file = file.unwrap_or_default();
            file.truncate(start.len as usize);
            file.extend_from_slice(&start.write);
            assert_eq!(file.len() as u64, start.end);
            opened.push(shard);
            held.push(file);
            starts.push(start.end);
        }
        Self {
            id,
            node: NodeShards::new(opened),
            stores: vec![Vec::new(); held.len()],
            applied: vec![0; held.len()],
            files: held,
            starts,
            replies: Vec::new(),
            writes: 0,
            syncs: 0,
            times: Vec::new(),
        }
    }

    /// Reports the sync every shard waits for at its start.
    fn start(&mut self) {
        for (shard, end) in self.starts.iter().enumerate() {
            self.node.shard_mut(shard as u32).wal_synced(*end);
        }
    }

    /// Ends an iteration of a shard and does what it asks for. Returns
    /// what to send, by connection, and whether there was anything to do.
    fn finish(&mut self, shard: u32, now_ms: u64) -> (Vec<(u64, Vec<u8>)>, bool) {
        let mut out = Output::new();
        self.node.finish(shard, now_ms, &mut out).unwrap();
        let busy = !out.is_empty();
        let at = shard as usize;
        let file = &mut self.files[at];
        if !out.wal.is_empty() {
            assert_eq!(out.wal_offset as usize, file.len(), "appended at the end");
            file.extend_from_slice(&out.wal);
            self.writes += 1;
        }
        if out.sync {
            self.syncs += 1;
            self.node.shard_mut(shard).wal_synced(out.wal_end());
        } else if !out.wal.is_empty() {
            self.node.shard_mut(shard).wal_written(out.wal_end());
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
    host.shard(0).wal_written(SEGMENT_HEADER_LEN as u64);
    assert!(!host.shard(0).started());
    host.start();
    assert!(host.shard(0).started());
    let mut asked = false;
    let mut out = Output::new();
    for _ in 0..100 {
        host.node.tick();
        host.node.shard_mut(0).finish(0, &mut out).unwrap();
        host.node.shard_mut(0).wal_synced(out.wal_end());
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
    assert_eq!(cluster.host(leader).shard(0).stats().time_went_back, 0);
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

#[test]
fn a_leader_that_is_cut_off_stops_taking_operations_and_gives_up_its_reads() {
    let mut cluster = Cluster::with(1, |config| config.admit_leading = true);
    let leader = cluster.serving(0);
    cluster.cut.push(leader);
    // Taken, since the node leads; the read cannot be confirmed.
    let host = cluster.host(leader);
    host.shard(0).read(1);
    host.shard(0).write(2, b"SET a 1");
    cluster.settle();
    assert_eq!(cluster.host(leader).take_replies(), []);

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
    // Both are known not to have happened: the read was given up, and
    // the write's place in the log went to an entry of the new leader.
    let replies = host.take_replies();
    assert_eq!(replies.len(), 2, "{replies:?}");
    assert!(replies.contains(&(1, Reply::Refused(Refusal::TryAgain))));
    assert!(replies.contains(&(2, Reply::Refused(Refusal::TryAgain))));
    assert_eq!(host.shard(0).queued(), 0);
    assert!(host.stores[0].is_empty());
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
        Shard::<u32>::open(config, SnapshotMark::default(), Some(file), &silent())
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
        while let Some(frame) = theirs.next_frame().unwrap() {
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
        let error = link.next_frame().unwrap_err();
        assert!(matches!(error, LinkError::Mismatch(_)), "{error}");
        assert_eq!(link.next_frame().unwrap_err(), error);
    }
    // Bytes that are no handshake at all.
    let mut link = Link::new(hello(1), None);
    link.push(&[1; 80]);
    let error = link.next_frame().unwrap_err();
    assert!(matches!(error, LinkError::Inbound(_)), "{error}");
}

#[test]
fn frames_go_out_on_the_newest_connection_to_their_node() {
    let (mut shard, start) =
        Shard::<u32>::open(settings(1, 1, 0), SnapshotMark::default(), None, &silent()).unwrap();
    shard.wal_synced(start.end);
    let mut links = Links::new(hello(1));
    let mut out = Output::<u32>::new();
    let frames = |out: &mut Output<u32>| {
        out.frames.push((2, b"to two".to_vec()));
        out.frames.push((3, b"to three".to_vec()));
    };

    // No connection: nothing is sent.
    frames(&mut out);
    links.route(&mut out);
    assert!(out.sends.is_empty() && out.frames.is_empty());

    // A connection made to node 2, and one accepted from a node that has
    // not said who it is.
    links.open(10, Some(2));
    links.open(11, None);
    assert_eq!((links.peer(10), links.peer(11)), (Some(2), None));
    frames(&mut out);
    links.route(&mut out);
    let mut greeting = Vec::new();
    hello(1).encode(&mut greeting);
    let mut first = greeting.clone();
    first.extend_from_slice(b"to two");
    assert_eq!(out.sends, [(10, first), (11, greeting.clone())]);

    // It is node 3.
    let mut theirs = Vec::new();
    hello(3).encode(&mut theirs);
    links.received(11, &theirs, &mut shard).unwrap();
    assert_eq!(links.peer(11), Some(3));
    out.clear();
    frames(&mut out);
    links.route(&mut out);
    assert_eq!(
        out.sends,
        [(10, b"to two".to_vec()), (11, b"to three".to_vec())]
    );

    // Node 2 connects as well; the newer connection is used.
    links.open(12, None);
    let mut theirs = Vec::new();
    hello(2).encode(&mut theirs);
    links.received(12, &theirs, &mut shard).unwrap();
    out.clear();
    frames(&mut out);
    links.route(&mut out);
    let mut newest = greeting.clone();
    newest.extend_from_slice(b"to two");
    assert_eq!(out.sends, [(12, newest), (11, b"to three".to_vec())]);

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

#[test]
fn frames_that_are_not_messages_of_the_shard_are_counted() {
    let (mut shard, start) =
        Shard::<u32>::open(settings(1, 2, 1), SnapshotMark::default(), None, &silent()).unwrap();
    // Before the start nothing is even looked at.
    shard.frame(FrameKind::NodeState, 1, b"");
    assert_eq!(shard.stats(), Stats::default());
    shard.wal_synced(start.end);
    shard.frame(FrameKind::NodeState, 1, b"");
    shard.frame(FrameKind::SnapshotBegin, 1, b"");
    shard.frame(FrameKind::Message, 0, b"");
    shard.frame(FrameKind::Message, 1, &[0xff; 9]);
    assert_eq!(shard.stats().frames_refused, 4);
    assert_eq!(shard.stats().messages_refused, 0);
}
