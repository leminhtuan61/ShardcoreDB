//! The shards of a node, driven as the server will drive them, under the
//! simulation.
//!
//! The default run tries every preset of faults on a few seeds. The long
//! run is ignored by default:
//!
//! ```sh
//! cargo test -p shardcoredb-replication --release -- --ignored many_seeds
//! SIM_SEEDS=1000..3000 cargo test -p shardcoredb-replication --release -- --ignored many_seeds
//! ```
//!
//! `failing_seeds` does not stop at the first run that fails and counts
//! them, per preset:
//!
//! ```sh
//! SIM_SEEDS=0..200 SIM_PRESET=threads cargo test -p shardcoredb-replication --release -- --ignored failing_seeds --nocapture
//! ```
//!
//! A failure names the preset and the seed; `one_seed` runs that one
//! again and prints the end of its trace:
//!
//! ```sh
//! SIM_PRESET=chaos SIM_SEED=17 cargo test -p shardcoredb-replication -- --ignored one_seed --nocapture
//! ```

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;

use super::*;
use crate::commit::ClientError;
use crate::group::{LOST_AFTER_ELECTIONS, Message};
use crate::peer::{Frame, FrameKind, HELLO_LEN, Hello, encode_frame};
use crate::sim::check::{Kind, Violation};
use crate::sim::disk::{Disk, DiskConfig, DiskOp};
use crate::sim::every_shard::ShardCheckers;
use crate::sim::net::NetConfig;
use crate::sim::world::{Config, Nemesis, Workload, World};
use crate::sim::{Crash, Micros};
use raft::protocompat::PbMessage;

mod driving;
mod faults;
mod founding;
mod members;
mod votes;

const SECOND: Micros = 1_000_000;
/// How long the faults of a run last.
const SPAN: Micros = 30 * SECOND;

type Settings = Config<ShardNodeConfig>;

/// How long it can take until entries that were lost are sent again, if
/// nobody says that they were. Connections say what was lost with them.
/// Packets do not, and then a leader waits before it takes the entries
/// under way to a follower for lost.
fn unsaid(node: &ShardNodeConfig) -> Micros {
    let ticks = LOST_AFTER_ELECTIONS * node.election_ticks.max(node.shard_election_ticks) as u64;
    match node.transport {
        Transport::Stream => 0,
        Transport::Datagram => ticks * node.tick_ms * 1000,
    }
}

/// How long a group has to come to rest when the faults of a run have
/// ended, for [`World::quiesce`], which starts the nodes again in the
/// middle.
fn rest_of(node: &ShardNodeConfig) -> Micros {
    2 * (10 * SECOND + unsaid(node))
}

fn node(fault: Fault) -> ShardNodeConfig {
    ShardNodeConfig {
        fault,
        ..ShardNodeConfig::default()
    }
}

/// The settings of the nodes of a run without a fault: the seed decides
/// how many shards a node has, which of them the checks look at, whether
/// a member takes requests as soon as it leads, how frames travel, and
/// how much log a shard keeps: in three of four runs so little that it
/// takes snapshots and a member that was away is caught up with one. It
/// also decides how the node drives its shards: how many entries it
/// applies per iteration (in three of four runs a few), whether it holds
/// apply now and then, how much may wait to be applied before writes are
/// refused, whether it asks for entries of nothing but the time, and, in
/// one run of four, that it syncs its log only now and then. And it
/// decides what the threads of the shards do: how often requests are
/// handed in after a pass has ended, how often a thread is kept from
/// running, and which of the two ways the ticks are given in that were
/// due meanwhile; each of the first two is off in one run of three. Nodes
/// with lasting connections found their cluster first, as servers do.
fn node_of(seed: u64) -> ShardNodeConfig {
    let shards = [1, 3, 1, 2, 1][(seed % 5) as usize];
    ShardNodeConfig {
        shards,
        checked_shard: (seed / 5 % u64::from(shards)) as u32,
        admit_early: seed.is_multiple_of(2),
        transport: if seed % 3 == 1 {
            Transport::Stream
        } else {
            Transport::Datagram
        },
        snapshot_bytes: [1 << 30, 700, 6_000, 2_000][(seed / 2 % 4) as usize],
        keep_bytes: [0, 400, 3_000][(seed / 8 % 3) as usize],
        apply_entries: [1, 1024, 3, 2][(seed % 4) as usize],
        apply_bytes: [1 << 20, 0, 200][(seed / 4 % 3) as usize],
        max_backlog: [4096, 6, 4096][((seed + 2) % 3) as usize],
        hold_permille: [0, 150, 400][(seed % 3) as usize],
        time_entries: !seed.is_multiple_of(4),
        lazy_sync: seed % 4 == 2,
        late_permille: [250, 0, 500][(seed / 5 % 3) as usize],
        stall_permille: [40, 100, 0][(seed / 3 % 3) as usize],
        ticks: [Ticks::MadeUp, Ticks::OneLate][(seed / 2 % 2) as usize],
        founding: seed % 3 == 1,
        ..ShardNodeConfig::default()
    }
}

/// The settings of a run of `preset` on `seed`. A node that syncs its
/// log only now and then loses what it acknowledged when the power
/// fails, and the group with it what it committed, so such a run has
/// crashes of the process in the place of power losses; what a power
/// loss leaves of such a node is looked at in `driving`.
fn settings_of(preset: Preset, seed: u64) -> Settings {
    let node = node_of(seed);
    let mut settings = (preset.1)(seed, nodes_of(seed), node);
    if let Some(nemesis) = &mut settings.nemesis
        && node.lazy_sync
    {
        nemesis.power_loss = false;
    }
    settings
}

/// The group that the frames of a node with one shard are for.
const GROUP: u32 = 0;

fn clients() -> Option<Workload> {
    Some(Workload {
        interval: (10_000, 300_000),
        payload: pipeline,
    })
}

/// No faults at all.
fn quiet(_seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    Config {
        workload: clients(),
        ..Config::new(nodes, node)
    }
}

/// A network that loses, duplicates and holds back, and nothing else.
fn lossy(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    Config {
        net: NetConfig {
            drop_permille: 100,
            duplicate_permille: 100,
            reorder_permille: 200,
            ..NetConfig::lossy()
        },
        ..quiet(seed, nodes, node)
    }
}

fn only(nemesis: Nemesis) -> Nemesis {
    Nemesis {
        crashes: false,
        partitions: false,
        stalls: false,
        clocks: false,
        ..nemesis
    }
}

/// Links that are cut, reset and healed.
fn partitions(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    Config {
        nemesis: Some(Nemesis {
            partitions: true,
            ..only(Nemesis::all(0))
        }),
        ..quiet(seed, nodes, node)
    }
}

/// Processes that die and start again; a minority at a time.
fn crashes(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    Config {
        nemesis: Some(Nemesis {
            crashes: true,
            power_loss: false,
            ..only(Nemesis::all(nodes / 2))
        }),
        ..quiet(seed, nodes, node)
    }
}

/// Power losses of any number of nodes, in quick succession, on disks
/// that take long to sync.
fn power(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    Config {
        disk: DiskConfig {
            sync_latency: (20_000, 300_000),
            ..DiskConfig::default()
        },
        nemesis: Some(Nemesis {
            interval: (50_000, 500_000),
            crashes: true,
            partitions: true,
            ..only(Nemesis::all(nodes))
        }),
        ..quiet(seed, nodes, node)
    }
}

/// Nodes that stall, and clocks that jump and run at other rates.
fn time(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    Config {
        clock_skew_ppm: 100_000,
        wall_offset_ms: 30_000,
        nemesis: Some(Nemesis {
            stalls: true,
            clocks: true,
            ..only(Nemesis::all(0))
        }),
        ..quiet(seed, nodes, node)
    }
}

/// Everything at once; in a third of the runs any number of nodes may be
/// down.
fn chaos(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    let max_down = [nodes / 2, nodes / 2, nodes][(seed % 3) as usize];
    Config {
        workload: clients(),
        ..Config::chaos(nodes, node, max_down)
    }
}

/// Members that are cut off, die and lose power while every shard takes
/// a snapshot every few entries and keeps next to nothing of its log
/// behind one: whoever was away is caught up with a snapshot, and nodes
/// go down while they write, send, receive and load one.
fn snapshots(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    let node = ShardNodeConfig {
        snapshot_bytes: [300, 700, 1_500][(seed % 3) as usize],
        keep_bytes: [0, 0, 200][(seed / 3 % 3) as usize],
        snapshot_chunk_bytes: [64, 256, 1 << 18][(seed / 9 % 3) as usize],
        ..node
    };
    Config {
        disk: DiskConfig {
            sync_latency: (5_000, 150_000),
            ..DiskConfig::default()
        },
        nemesis: Some(Nemesis {
            interval: (100_000, 1_500_000),
            crashes: true,
            partitions: true,
            ..only(Nemesis::all(nodes / 2))
        }),
        ..quiet(seed, nodes, node)
    }
}

/// The same with nodes that keep back the frames of a shard for a while
/// when a snapshot arrives for it, for longer than an election timeout at
/// times, and tell the shard so at every tick: the member that sends the
/// snapshot hears that this one is there.
fn snapshot_waits(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    let node = ShardNodeConfig {
        wait_permille: 500,
        ..node
    };
    snapshots(seed, nodes, node)
}

/// No faults but those of the threads, and many of them: half of the
/// arrivals are handed in after the pass has ended, and after one arrival
/// in five the thread is kept from running, on nodes with two or three
/// shards, whose threads stall each on its own.
fn threads(seed: u64, nodes: usize, node: ShardNodeConfig) -> Settings {
    let shards = [2, 3][(seed / 4 % 2) as usize];
    let node = ShardNodeConfig {
        shards,
        checked_shard: (seed % u64::from(shards)) as u32,
        late_permille: 500,
        stall_permille: 200,
        ..node
    };
    quiet(seed, nodes, node)
}

type Preset = (&'static str, fn(u64, usize, ShardNodeConfig) -> Settings);

const PRESETS: [Preset; 11] = [
    ("quiet", quiet),
    ("lossy", lossy),
    ("partitions", partitions),
    ("crashes", crashes),
    ("power", power),
    ("time", time),
    ("chaos", chaos),
    ("snapshots", snapshots),
    ("snapshot-waits", snapshot_waits),
    faults::DISK_ERRORS,
    ("threads", threads),
];

/// What a run that violated nothing did.
#[derive(Clone, Copy, Debug, Default)]
struct Tally {
    runs: u64,
    committed: u64,
    terms: u64,
    done: usize,
    refused: usize,
    unanswered: usize,
    reads: usize,
    /// Rounds of last reads it took until every key was read.
    last_rounds: u64,
    early_reads: u64,
    reads_lost: u64,
    holds: u64,
    policy_actions: u64,
    reconnects: u64,
    /// Iterations that left entries to apply for the next, times apply
    /// was held, writes refused for what waited to be applied, entries
    /// of nothing but the time, and syncs of a log written earlier.
    applies_cut: u64,
    holds_begun: u64,
    /// Times the frames of a shard were kept back while a snapshot
    /// arrived.
    waits_begun: u64,
    writes_shed: u64,
    time_entries: u64,
    late_syncs: u64,
    /// Snapshots that were kept and the log cut behind, snapshots sent
    /// in full, and stores loaded from one that arrived.
    compactions: u64,
    snapshots_sent: u64,
    loads_done: u64,
    /// Transfers that ended early, at the sender and at the receiver.
    sends_failed: u64,
    loads_failed: u64,
    /// Starts with a store loaded from a snapshot, and with a snapshot
    /// file that a crash had cut.
    starts_from_snapshot: u64,
    snapshots_cut: u64,
    /// Nodes that went down while they wrote a snapshot, sent one,
    /// received one, and stored and loaded one.
    down_at: [u64; 4],
    /// Arrivals handed in after a pass, times a thread was kept from
    /// running, those of them that ended with requests waiting that
    /// were handed in late, and the ticks that were then given at once
    /// or dropped.
    late_feeds: u64,
    stalls: u64,
    stalls_over_late: u64,
    ticks_made_up: u64,
    ticks_dropped: u64,
    /// Comparisons of what was under way to a member with what was sent
    /// to it, and those that found it at the limit.
    compared: u64,
    full: u64,
}

impl Tally {
    fn add(&mut self, other: Tally) {
        self.runs += other.runs;
        self.committed += other.committed;
        self.terms += other.terms;
        self.done += other.done;
        self.refused += other.refused;
        self.unanswered += other.unanswered;
        self.reads += other.reads;
        self.last_rounds += other.last_rounds;
        self.early_reads += other.early_reads;
        self.reads_lost += other.reads_lost;
        self.holds += other.holds;
        self.policy_actions += other.policy_actions;
        self.reconnects += other.reconnects;
        self.applies_cut += other.applies_cut;
        self.holds_begun += other.holds_begun;
        self.waits_begun += other.waits_begun;
        self.writes_shed += other.writes_shed;
        self.time_entries += other.time_entries;
        self.late_syncs += other.late_syncs;
        self.compactions += other.compactions;
        self.snapshots_sent += other.snapshots_sent;
        self.loads_done += other.loads_done;
        self.sends_failed += other.sends_failed;
        self.loads_failed += other.loads_failed;
        self.starts_from_snapshot += other.starts_from_snapshot;
        self.snapshots_cut += other.snapshots_cut;
        for (sum, one) in self.down_at.iter_mut().zip(other.down_at) {
            *sum += one;
        }
        self.late_feeds += other.late_feeds;
        self.stalls += other.stalls;
        self.stalls_over_late += other.stalls_over_late;
        self.ticks_made_up += other.ticks_made_up;
        self.ticks_dropped += other.ticks_dropped;
        self.compared += other.compared;
        self.full += other.full;
    }
}

fn not_converged(detail: String) -> Violation {
    Violation::new(Kind::NotConverged, detail)
}

/// The counters of the nodes that are up, added up.
fn counters(world: &World<ShardNode>) -> Counters {
    let mut sum = Counters::default();
    for node in (0..world.nodes()).filter_map(|node| world.node(node)) {
        sum.add(node.counters());
    }
    sum
}

/// Runs the groups under the faults of `settings`, lets them come to
/// rest, and checks everything: the safety properties of every shard at
/// every step, convergence of every shard, that no request is left
/// waiting, and the history of the clients. Of nodes that keep the rules
/// about the log, on disks whose bits stay as written, every vote is
/// looked for on the disk when it is said (see `votes`).
fn run(seed: u64, settings: Settings) -> (World<ShardNode>, Result<Tally, Violation>) {
    let shards = settings.node.shards;
    let sound = matches!(settings.node.fault, Fault::None | Fault::VoteBeforeSync);
    let flips = settings.nemesis.is_some_and(|nemesis| nemesis.corruption);
    let mut world: World<ShardNode> = World::new(seed, settings);
    let checkers = Rc::new(RefCell::new(ShardCheckers::new(world.nodes(), shards)));
    let watching = Rc::clone(&checkers);
    let mut votes = votes::Votes::new(world.nodes(), shards);
    world.watch(move |world| {
        watching.borrow_mut().observe(world)?;
        if sound && !flips {
            votes.observe(world)?;
        }
        Ok(())
    });
    let result = finish(&mut world).and_then(|tally| {
        ShardCheckers::come_to_rest(&checkers, &mut world, 5 * SECOND)?;
        Ok(tally)
    });
    (world, result)
}

/// The first id of the reads a run ends with.
const LAST: u64 = u64::MAX / 2;
/// How often the reads a run ends with are tried.
const LAST_ROUNDS: u64 = 12;

/// Reads every key once more, so that every acknowledged append is looked
/// for. Every node is asked, as a client that does not know who leads a
/// shard would; a shard that is changing its leader is asked again.
/// Returns the number of rounds it took.
fn last_reads(world: &mut World<ShardNode>) -> Result<u64, Violation> {
    let mut read = BTreeSet::new();
    for round in 0..LAST_ROUNDS {
        // A node that is down is not asked: `propose` leaves it out.
        for node in 0..world.nodes() {
            let first = LAST + (round * world.nodes() as u64 + node as u64) * 4;
            world.propose(node, final_reads(first))?;
        }
        world.run_for(5 * SECOND)?;
        // The ids of the reads of a pipeline follow each other, one per
        // key.
        read.extend(
            world
                .client_log()
                .iter()
                .filter(|event| event.reply)
                .filter_map(|event| Reply::decode(&event.payload))
                .filter(|reply| reply.id >= LAST && reply.result.is_ok())
                .map(|reply| (reply.id - LAST) % 4),
        );
        if read.len() == 3 {
            return Ok(round + 1);
        }
    }
    Err(not_converged(format!(
        "{} of the 3 keys could be read in the end",
        read.len()
    )))
}

/// Runs the faults of a run. Returns how many nodes went down while they
/// wrote a snapshot, sent one, received one, and stored and loaded one,
/// as far as looking every few milliseconds shows it.
fn faults(world: &mut World<ShardNode>) -> Result<[u64; 4], Violation> {
    let mut down_at = [0; 4];
    let mut working = vec![[false; 4]; world.nodes()];
    let end = world.now() + SPAN;
    while world.now() < end {
        world.run_until((world.now() + SECOND / 50).min(end))?;
        for (node, was) in working.iter_mut().enumerate() {
            match world.node(node) {
                Some(up) => *was = up.snapshot_work(),
                None => {
                    for (count, at) in down_at.iter_mut().zip(std::mem::take(was)) {
                        *count += u64::from(at);
                    }
                }
            }
        }
    }
    Ok(down_at)
}

fn finish(world: &mut World<ShardNode>) -> Result<Tally, Violation> {
    let down_at = faults(world)?;
    // The counters of a node end with it; these are of the nodes that
    // lived through the faults.
    let before = counters(world);
    world.settle(rest_of(world.node_config()))?;
    conclude(world, before, down_at)
}

/// The end of a run whose group has come to rest: the last reads, that
/// no request is left waiting, and the history of the clients. `before`
/// is what the nodes had counted when the faults ended, `down_at` what
/// the faults counted.
fn conclude(
    world: &mut World<ShardNode>,
    before: Counters,
    down_at: [u64; 4],
) -> Result<Tally, Violation> {
    let last_rounds = last_reads(world)?;
    let after = counters(world);

    for node in 0..world.nodes() {
        let queued = world.node(node).map_or(0, ShardNode::queued);
        if queued > 0 {
            return Err(not_converged(format!(
                "node {node} has {queued} requests waiting"
            )));
        }
    }
    let history = history(world.client_log());
    history.check()?;
    // What a client was told was not done is in no store, read or not.
    for node in 0..world.nodes() {
        let Some(up) = world.node(node) else {
            continue;
        };
        for shard in 0..up.shards() {
            for key in 0..3 {
                let key = format!("key{key}").into_bytes();
                let value = up.store_of(shard).get(&key).unwrap_or_default();
                history.check_held(&format!("node {node}, shard {shard}"), &key, value)?;
            }
        }
    }

    let (done, refused, unanswered) = history.outcomes();
    Ok(Tally {
        runs: 1,
        committed: world.checker().committed_index(),
        terms: world.checker().terms_led() as u64,
        done,
        refused,
        unanswered,
        reads: history.reads_done(),
        last_rounds,
        early_reads: before.shards.early_reads.max(after.shards.early_reads),
        reads_lost: before.shards.reads_lost.max(after.shards.reads_lost),
        holds: before.shards.holds.max(after.shards.holds),
        policy_actions: before
            .shards
            .policy_actions
            .max(after.shards.policy_actions),
        reconnects: before.reconnects.max(after.reconnects),
        applies_cut: before.shards.applies_cut.max(after.shards.applies_cut),
        holds_begun: before.holds_begun.max(after.holds_begun),
        waits_begun: before.waits_begun.max(after.waits_begun),
        writes_shed: before.shards.writes_shed.max(after.shards.writes_shed),
        time_entries: before.shards.time_entries.max(after.shards.time_entries),
        late_syncs: before.late_syncs.max(after.late_syncs),
        compactions: before.shards.compactions.max(after.shards.compactions),
        snapshots_sent: before
            .shards
            .snapshots_sent
            .max(after.shards.snapshots_sent),
        loads_done: before.shards.loads_done.max(after.shards.loads_done),
        sends_failed: before.shards.sends_failed.max(after.shards.sends_failed),
        loads_failed: before.shards.loads_failed.max(after.shards.loads_failed),
        starts_from_snapshot: before.starts_from_snapshot.max(after.starts_from_snapshot),
        snapshots_cut: before.snapshots_cut.max(after.snapshots_cut),
        down_at,
        late_feeds: before.late_feeds.max(after.late_feeds),
        stalls: before.stalls.max(after.stalls),
        stalls_over_late: before.stalls_over_late.max(after.stalls_over_late),
        ticks_made_up: before.ticks_made_up.max(after.ticks_made_up),
        ticks_dropped: before.ticks_dropped.max(after.ticks_dropped),
        compared: before.compared.max(after.compared),
        full: before.full.max(after.full),
    })
}

fn nodes_of(seed: u64) -> usize {
    [3, 3, 5, 4][(seed % 4) as usize]
}

/// Runs a preset on a range of seeds; panics with the preset and the seed
/// at the first violation.
fn sweep(preset: Preset, seeds: std::ops::Range<u64>) -> Tally {
    let (name, settings) = preset;
    let mut tally = Tally::default();
    for seed in seeds {
        let nodes = nodes_of(seed);
        match run(seed, settings_of((name, settings), seed)).1 {
            Ok(one) => tally.add(one),
            Err(violation) => panic!(
                "preset {name}, seed {seed}, {nodes} nodes, {:?}: {violation}",
                node_of(seed)
            ),
        }
    }
    tally
}

#[test]
fn a_quiet_group_serves_its_clients() {
    let (world, result) = run(1, quiet(1, 3, node(Fault::None)));
    let tally = result.unwrap();
    assert_eq!(tally.terms, 1, "no reason for a second election");
    assert_eq!(tally.unanswered, 0, "every request has a reply");
    assert_eq!(tally.last_rounds, 1, "{tally:?}");
    assert!(tally.done > 200, "{tally:?}");
    assert!(tally.reads > 50, "{tally:?}");
    assert!(tally.committed > 100, "{tally:?}");
    // Requests to members that do not lead are refused; most go to the
    // leader.
    assert!(
        tally.refused > 0 && tally.refused < tally.done / 2,
        "{tally:?}"
    );

    let store = world.node(0).unwrap().store();
    assert_eq!(store.applied(), tally.committed);
    assert_eq!(store.len(), 3);
    for node in 1..3 {
        assert_eq!(world.node(node).unwrap().store(), store);
    }
    let counted = counters(&world);
    assert_eq!(counted.packets_refused, 0);
    assert_eq!(counted.shards.frames_refused, 0);
    assert_eq!(counted.shards.messages_refused, 0);
    assert_eq!(counted.shards.messages_too_long, 0);
}

/// Requests that a node hands to a shard after the pass are proposed by
/// the next one, and answered.
#[test]
fn requests_handed_in_after_a_pass_are_served() {
    let late = ShardNodeConfig {
        late_permille: 1000,
        ..node(Fault::None)
    };
    let tally = run(1, quiet(1, 3, late)).1.unwrap();
    assert_eq!(tally.unanswered, 0, "every request has a reply");
    assert!(tally.done > 200 && tally.committed > 100, "{tally:?}");
    assert!(tally.late_feeds > 100, "{tally:?}");
    assert_eq!(tally.stalls, 0, "{tally:?}");
}

/// Threads that are kept from running, some of them with requests that
/// were handed in late, under both rules for the ticks they missed.
#[test]
fn threads_that_are_kept_from_running_serve_again() {
    for ticks in [Ticks::MadeUp, Ticks::OneLate] {
        let stalled = ShardNodeConfig {
            shards: 2,
            late_permille: 500,
            stall_permille: 200,
            ticks,
            ..node(Fault::None)
        };
        let tally = run(1, quiet(1, 3, stalled)).1.unwrap();
        assert!(tally.done > 100, "{ticks:?}: {tally:?}");
        assert!(
            tally.stalls > 10 && tally.stalls_over_late > 0,
            "{ticks:?}: {tally:?}"
        );
        let (made_up, dropped) = (tally.ticks_made_up, tally.ticks_dropped);
        match ticks {
            Ticks::MadeUp => assert!(made_up > 0 && dropped == 0, "{tally:?}"),
            Ticks::OneLate => assert!(dropped > 0 && made_up == 0, "{tally:?}"),
        }
    }
}

#[test]
fn every_preset_violates_nothing() {
    let mut all = Tally::default();
    for preset in PRESETS {
        let tally = sweep(preset, 0..3);
        println!("{}: {tally:?}", preset.0);
        assert!(tally.done > 100, "{}: {tally:?}", preset.0);
        all.add(tally);
    }
    // The faults made work for every part.
    assert!(all.terms > all.runs, "{all:?}");
    assert!(all.refused > 0 && all.unanswered > 0, "{all:?}");
    assert!(all.reads > 500 && all.holds > 0, "{all:?}");
    assert!(all.early_reads > 0, "{all:?}");
    // Leaders of shards were moved to where the first shard's leader is.
    assert!(all.policy_actions > 0, "{all:?}");
    // Entries were applied over several iterations and held back, the
    // time moved without a write, and logs were synced late.
    assert!(all.applies_cut > 0 && all.holds_begun > 0, "{all:?}");
    assert!(all.time_entries > 0 && all.late_syncs > 0, "{all:?}");
    // Frames were kept back while a snapshot arrived.
    assert!(all.waits_begun > 0, "{all:?}");
    // Requests were handed in after a pass, threads were kept from
    // running, some of them with such requests waiting, and the ticks
    // they missed were given in both ways.
    assert!(all.late_feeds > 0 && all.stalls > 0, "{all:?}");
    assert!(all.stalls_over_late > 0, "{all:?}");
    assert!(all.ticks_made_up > 0 && all.ticks_dropped > 0, "{all:?}");
    // Followers were sent as much as may be under way.
    assert!(all.compared > 1000 && all.full > 10, "{all:?}");
}

fn seeds_from_env() -> std::ops::Range<u64> {
    let Ok(range) = std::env::var("SIM_SEEDS") else {
        return 0..300;
    };
    let (from, to) = range.split_once("..").expect("SIM_SEEDS=from..to");
    from.parse().expect("a number")..to.parse().expect("a number")
}

#[test]
#[ignore = "long: every preset on hundreds of seeds; see the top of this file"]
fn many_seeds() {
    let seeds = seeds_from_env();
    for preset in PRESETS {
        let start = std::time::Instant::now();
        let tally = sweep(preset, seeds.clone());
        println!("{}: {tally:?} in {:?}", preset.0, start.elapsed());
    }
}

/// Runs every preset, or the one `SIM_PRESET` names, on the seeds of
/// `SIM_SEEDS` and goes on behind a run that fails, also behind one in
/// which a node gives up with a panic: for each preset it says how many
/// runs failed, which seed was the first, and why. For finding out how
/// many seeds it takes to see a fault that is known.
#[test]
#[ignore = "counts the runs that fail instead of stopping at the first; see the top of this file"]
fn failing_seeds() {
    let seeds = seeds_from_env();
    let runs = seeds.end.saturating_sub(seeds.start);
    let only = std::env::var("SIM_PRESET").ok();
    let mut failed = 0;
    for preset in PRESETS {
        if only.as_ref().is_some_and(|name| name != preset.0) {
            continue;
        }
        let mut failures: Vec<(u64, String)> = Vec::new();
        for seed in seeds.clone() {
            let run = || run(seed, settings_of(preset, seed)).1.map(|_| ());
            let why = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)) {
                Ok(Ok(())) => continue,
                Ok(Err(violation)) => violation.to_string(),
                Err(panic) => {
                    let text = panic.downcast_ref::<String>().cloned();
                    let text = text
                        .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()));
                    format!("panic: {}", text.unwrap_or_default())
                }
            };
            failures.push((seed, why));
        }
        failed += failures.len();
        match failures.first() {
            None => println!("{}: none of {} runs failed", preset.0, runs),
            Some((seed, why)) => {
                let after = seed - seeds.start + 1;
                println!(
                    "{}: {} of {} runs failed, the first after {after} seeds (seed {seed}): {why}",
                    preset.0,
                    failures.len(),
                    runs
                );
                let rest: Vec<u64> = failures.iter().map(|(seed, _)| *seed).collect();
                println!("{}: seeds that failed: {rest:?}", preset.0);
            }
        }
    }
    assert_eq!(failed, 0, "runs failed; see above");
}

#[test]
#[ignore = "runs the preset SIM_PRESET on the seed SIM_SEED and prints the end of the trace"]
fn one_seed() {
    let name = std::env::var("SIM_PRESET").expect("SIM_PRESET");
    let seed: u64 = std::env::var("SIM_SEED")
        .expect("SIM_SEED")
        .parse()
        .unwrap();
    let preset = PRESETS
        .into_iter()
        .chain([faults::CORRUPTION, faults::CORRUPTION_UNGUARDED])
        .find(|preset| preset.0 == name)
        .expect("a preset");
    let settings = Config {
        record_trace: true,
        ..settings_of(preset, seed)
    };
    // A run with flipped bits ends with the members that will not start
    // left down.
    let (world, result) = if name.starts_with("corruption") {
        let (world, result) = faults::run_refusing(seed, settings);
        let result = result.map(|end| {
            println!("refused: {:?}", end.refused);
            end.tally
        });
        (world, result)
    } else {
        run(seed, settings)
    };
    // The last 200 lines of the trace, or as many as SIM_TRACE says.
    let lines = std::env::var("SIM_TRACE").map_or(200, |lines| lines.parse().expect("a number"));
    let trace = world.trace();
    for line in &trace[trace.len().saturating_sub(lines)..] {
        println!("{line}");
    }
    // Why nodes ended by themselves, wherever in the run it was.
    for line in trace.iter().filter(|line| line.contains(" exit: ")).take(5) {
        println!("{line}");
    }
    println!(
        "{:?}",
        (0..world.nodes())
            .map(|node| world.node(node))
            .collect::<Vec<_>>()
    );
    println!("{result:?}");
    result.unwrap();
}

#[test]
fn the_same_seed_gives_the_same_run() {
    let trace = |seed: u64| {
        let settings = Config {
            record_trace: true,
            ..settings_of(CHAOS, seed)
        };
        let mut world: World<ShardNode> = World::new(seed, settings);
        world.run_for(10 * SECOND).unwrap();
        (
            world.trace().to_vec(),
            world.trace_hash(),
            world.client_log().to_vec(),
        )
    };
    let mut hashes = BTreeSet::new();
    for seed in 0..4 {
        let (first, hash, log) = trace(seed);
        let (second, hash_again, log_again) = trace(seed);
        if let Some(at) = (0..first.len().min(second.len())).find(|&at| first[at] != second[at]) {
            panic!(
                "seed {seed}: line {at} is {:?} and then {:?}",
                first[at], second[at]
            );
        }
        assert_eq!(
            (first.len(), hash),
            (second.len(), hash_again),
            "seed {seed}"
        );
        assert_eq!(log, log_again);
        assert!(first.len() > 300, "{} lines", first.len());
        hashes.insert(hash);
    }
    assert_eq!(hashes.len(), 4);
}

/// What a member that was elected in this very step, and has committed
/// nothing of its term, does with an append and a read.
fn first_requests_of_a_term(seed: u64, admit_early: bool) -> (Vec<Reply>, Counters) {
    let config = ShardNodeConfig {
        admit_early,
        ..ShardNodeConfig::default()
    };
    let mut world: World<ShardNode> = World::new(seed, Config::new(3, config));
    let leader = loop {
        assert!(
            world.step().unwrap() && world.now() < 10 * SECOND,
            "no leader"
        );
        let leader = (0..3).find(|&node| world.node(node).unwrap().view().leader);
        if let Some(leader) = leader {
            break leader;
        }
    };
    let group = world.node(leader).unwrap().group();
    assert_eq!(group.commit_index(), 0);
    assert!(!group.serving());
    let mut requests = Vec::new();
    for (id, action) in [
        Action::Append {
            key: b"k".to_vec(),
            element: b"1;".to_vec(),
        },
        Action::Read { key: b"k".to_vec() },
    ]
    .into_iter()
    .enumerate()
    {
        let id = id as u64;
        Request { id, action }.encode(&mut requests);
    }
    world.propose(leader, requests).unwrap();
    let queued = world.node(leader).unwrap().queued();
    assert_eq!(queued, if admit_early { 2 } else { 0 });
    world.run_for(SECOND).unwrap();
    assert_eq!(world.node(leader).unwrap().queued(), 0);
    let replies = world
        .client_log()
        .iter()
        .filter(|event| event.reply)
        .map(|event| Reply::decode(&event.payload).unwrap())
        .collect();
    (replies, world.node(leader).unwrap().counters())
}

/// A leader that has not committed an entry of its term cannot say yet
/// what a read may see. The group keeps the request for a read index
/// until it can, and the read is answered after the write before it.
#[test]
fn a_read_that_arrives_before_the_first_commit_of_a_term_is_answered() {
    for seed in 0..5 {
        let (replies, counters) = first_requests_of_a_term(seed, true);
        let expected = [
            // An append is answered with the element it appended.
            Reply {
                id: 0,
                result: Ok(b"1;".to_vec()),
            },
            Reply {
                id: 1,
                result: Ok(b"1;".to_vec()),
            },
        ];
        assert_eq!(replies, expected, "seed {seed}");
        let counted = counters.shards;
        assert_eq!((counted.early_reads, counted.reads_lost), (1, 0));
    }
}

/// As a server does it: nothing is taken before the shard is served.
#[test]
fn a_leader_that_does_not_serve_yet_asks_the_client_to_try_again() {
    for seed in 0..5 {
        let (replies, counters) = first_requests_of_a_term(seed, false);
        let expected = [0, 1].map(|id| Reply {
            id,
            result: Err(ClientError::TryAgain),
        });
        assert_eq!(replies, expected, "seed {seed}");
        assert_eq!(counters.shards.early_reads, 0);
    }
}

/// Three nodes with four shards each: twelve members in four groups. The
/// leaders of all shards end up on one node, and the clients are served
/// by whichever node that is.
#[test]
fn the_shards_of_a_node_are_led_together() {
    let mut actions = 0;
    for seed in 0..3 {
        let config = ShardNodeConfig {
            shards: 4,
            checked_shard: (seed % 4) as u32,
            ..ShardNodeConfig::default()
        };
        let (world, result) = run(seed, quiet(seed, 3, config));
        let tally = result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        assert!(tally.done > 200, "seed {seed}: {tally:?}");
        actions += tally.policy_actions;

        let led: Vec<u32> = (0..3)
            .map(|node| world.node(node).unwrap().shards_led())
            .collect();
        assert_eq!(led.iter().sum::<u32>(), 4, "seed {seed}: {led:?}");
        let leader = led.iter().position(|&led| led == 4);
        let leader = leader.unwrap_or_else(|| panic!("seed {seed}: {led:?}"));
        for node in 0..3 {
            let report = world.node(node).unwrap().report();
            assert_eq!(report.leads, node == leader, "seed {seed}: {report:?}");
        }
        let report = world.node(leader).unwrap().report();
        assert_eq!((report.shards_led, report.shards_served), (4, 4));

        // Every key is in the shard it belongs to, on every node.
        let mut keys = 0;
        for shard in 0..4 {
            let store = world.node(0).unwrap().store_of(shard);
            keys += store.len();
            for key in [&b"key0"[..], b"key1", b"key2"] {
                assert_eq!(store.get(key).is_some(), shard_of(key, 4) == shard);
            }
            for node in 1..3 {
                assert_eq!(world.node(node).unwrap().store_of(shard), store);
                let group = world.node(node).unwrap().group_of(shard);
                assert_eq!(group.leader(), leader as u64 + 1);
            }
        }
        assert_eq!(keys, 3);
    }
    assert!(actions > 0, "the leaders came together by themselves");
}

/// The terms of every shard on every node.
fn terms(world: &World<ShardNode>, shards: u32) -> Vec<u64> {
    let of = |node: NodeId| world.node(node).unwrap();
    (0..world.nodes())
        .flat_map(|node| (0..shards).map(move |shard| of(node).group_of(shard).term()))
        .collect()
}

/// A machine that stands still for longer than two election timeouts (the
/// processes were stopped, or kept off the processor) has heard nothing
/// from nobody, and nobody was missing: every node goes on where it was,
/// with the leader it had and without an election. A node that took the
/// time it was away for silence would give up its place if it led, and
/// ask for votes if it did not.
#[test]
fn nodes_that_stood_still_together_go_on_with_their_leader() {
    for seed in 0..6 {
        let config = ShardNodeConfig {
            shards: 2,
            ..ShardNodeConfig::default()
        };
        let mut world: World<ShardNode> = World::new(seed, quiet(seed, 3, config));
        world.run_for(8 * SECOND).unwrap();
        let led = |world: &World<ShardNode>| -> Vec<u32> {
            (0..3)
                .map(|node| world.node(node).unwrap().shards_led())
                .collect()
        };
        let (leaders, before) = (led(&world), terms(&world, 2));
        assert!(leaders.contains(&2), "seed {seed}: {leaders:?}");

        for round in 0..3 {
            for node in 0..3 {
                world.stall(node, 3 * SECOND);
            }
            world.run_for(5 * SECOND).unwrap();
            let context = format!("seed {seed}, round {round}");
            assert_eq!(terms(&world, 2), before, "{context}: an election happened");
            assert_eq!(led(&world), leaders, "{context}");
            let leader = leaders.iter().position(|&led| led == 2).unwrap();
            let report = world.node(leader).unwrap().report();
            assert_eq!(
                (report.shards_led, report.shards_served),
                (2, 2),
                "{context}"
            );
        }
        let tally =
            finish(&mut world).unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        assert!(tally.done > 100, "seed {seed}: {tally:?}");
    }
}

/// The node that serves every shard, if there is one.
fn serving(world: &World<ShardNode>, shards: u32) -> Option<NodeId> {
    (0..world.nodes()).find(|&node| {
        world
            .node(node)
            .is_some_and(|node| node.report().shards_served == shards)
    })
}

/// Runs until a node serves every shard, and returns how many ticks of
/// the nodes that took; `None` if none does within `limit` ticks.
fn ticks_until_served(world: &mut World<ShardNode>, shards: u32, limit: u64) -> Option<u64> {
    let tick = ShardNodeConfig::default().tick_ms * 1_000;
    for ticks in 0..=limit {
        if serving(world, shards).is_some() {
            return Some(ticks);
        }
        world.run_for(tick).unwrap();
    }
    None
}

/// From the moment two of three nodes run and hear each other, one of
/// them serves every shard within this many ticks: the election timeout
/// of the first shard, twice if the first vote is split, then the time
/// the other shards give that leader before they vote by themselves, and
/// the hand-overs that bring them to it. The runs below take 33 ticks at
/// most.
const GATHERED_TICKS: u64 = 75;

/// The node that leads goes down and comes back, and then the node that
/// took its place goes down for good: the shards have leaders on both of
/// the nodes that are left, or none, and one of the two was away a
/// moment ago and may be behind. Whenever the second node goes down, the
/// two that run bring every shard to one of them within a bound.
#[test]
fn two_nodes_of_three_gather_the_shards_after_the_leaders_went_down() {
    let shards = 2;
    let mut longest = 0;
    for seed in 0..40 {
        let config = ShardNodeConfig {
            shards,
            ..ShardNodeConfig::default()
        };
        let mut world: World<ShardNode> = World::new(seed, quiet(seed, 3, config));
        world.run_for(8 * SECOND).unwrap();
        let first = serving(&world, shards).unwrap_or_else(|| panic!("seed {seed}: no leader"));
        world.crash(first, Crash::Process);
        // Long enough for the others to elect, or not: the second node
        // goes down while the shards are led, in the middle of the
        // elections, or while they are handed over.
        let away = (seed % 8) * SECOND / 2;
        world.run_for(away).unwrap();
        world.restart(first).unwrap();
        let back = (seed / 8) * SECOND / 2;
        world.run_for(back).unwrap();
        // The node that leads the first shard now, or else the one next
        // to the node that came back.
        let second = (0..3)
            .filter(|&node| node != first)
            .max_by_key(|&node| world.node(node).unwrap().shards_led())
            .unwrap();
        world.crash(second, Crash::Process);

        let context = format!("seed {seed}: node {first} away for {away}, back for {back}");
        let ticks = ticks_until_served(&mut world, shards, GATHERED_TICKS)
            .unwrap_or_else(|| panic!("{context}: nobody serves after {GATHERED_TICKS} ticks"));
        longest = longest.max(ticks);
        // And it stays so.
        world.run_for(5 * SECOND).unwrap();
        assert!(serving(&world, shards).is_some(), "{context}");
        world.restart(second).unwrap();
        let tally = finish(&mut world).unwrap_or_else(|violation| panic!("{context}: {violation}"));
        assert!(tally.done > 0, "{context}: {tally:?}");
    }
    println!("gathered within {longest} ticks at most");
}

#[test]
fn a_member_that_does_not_lead_refuses_and_names_no_effect() {
    let mut world: World<ShardNode> = World::new(3, Config::new(3, node(Fault::None)));
    let mut requests = Vec::new();
    let action = Action::Read { key: b"k".to_vec() };
    Request { id: 7, action }.encode(&mut requests);
    // Before the node has synced what it started with, and before anyone
    // leads.
    world.propose(0, requests.clone()).unwrap();
    world.run_for(5 * SECOND).unwrap();
    let follower = (0..3)
        .find(|&node| !world.node(node).unwrap().view().leader)
        .unwrap();
    requests[0] = 8;
    world.propose(follower, requests).unwrap();
    let replies: Vec<Reply> = world
        .client_log()
        .iter()
        .filter(|event| event.reply)
        .map(|event| Reply::decode(&event.payload).unwrap())
        .collect();
    let expected = [
        Reply {
            id: 7,
            result: Err(ClientError::TryAgain),
        },
        Reply {
            id: 8,
            result: Err(ClientError::ReadOnly),
        },
    ];
    assert_eq!(replies, expected);
}

/// A node that starts with a log in several files syncs every one of
/// them that it keeps, the earlier ones before the one whose sync it
/// reports: the report says that they are synced in full, and a file
/// that the process went down over may not be.
#[test]
fn a_start_syncs_every_file_of_a_log_that_it_keeps() {
    let config = ShardNodeConfig {
        snapshot_bytes: 400,
        keep_bytes: 300,
        ..ShardNodeConfig::default()
    };
    let files = |disk: &Disk| -> Vec<String> {
        let names = disk.files().filter(|name| name.starts_with("wal-0-"));
        names.map(str::to_owned).collect()
    };
    let mut seen = 0;
    for seed in 0..20 {
        let mut world: World<ShardNode> = World::new(seed, quiet(seed, 3, config));
        // The moment at which a member has begun a file and still has the
        // one before it.
        let end = world.now() + 20 * SECOND;
        while files(world.disk(0)).len() < 2 && world.now() < end {
            world.run_until(world.now() + 1000).unwrap();
        }
        world.crash(0, Crash::Process);
        let disk = world.disk(0);
        let boot = Boot {
            id: 0,
            nodes: 3,
            founders: 3,
            join: false,
            emptied: false,
            peers: None,
            life: 1,
            seed,
            now: world.clock(0),
            disk,
            config: &config,
        };
        let mut out = Output::new();
        let _node = ShardNode::start(boot, &mut out);
        let ops = out.disk_ops();
        let removed = |name: &String| {
            let gone = |op: &DiskOp| matches!(op, DiskOp::Remove { file } if file == name);
            ops.iter().any(|(_, op)| gone(op))
        };
        let kept: Vec<String> = files(disk)
            .into_iter()
            .filter(|name| !removed(name))
            .collect();
        let synced = |name: &String| {
            let sync = |op: &DiskOp| matches!(op, DiskOp::Sync { file } if file == name);
            ops.iter().position(|(_, op)| sync(op))
        };
        let (last, earlier) = kept.split_last().expect("a log");
        let reported = ops
            .iter()
            .position(|(token, op)| {
                *token != NOTHING && matches!(op, DiskOp::Sync { file } if file == last)
            })
            .expect("the sync that the shard waits for");
        for name in earlier {
            let at = synced(name).unwrap_or_else(|| panic!("seed {seed}: {name} is not synced"));
            assert!(at < reported, "seed {seed}: {name}");
        }
        seen += earlier.len();
    }
    assert!(seen > 5, "{seen} starts with a log in several files");
}

/// Starts a node outside a world, on an empty disk.
fn lone_node(id: NodeId, seed: u64) -> ShardNode {
    let disk = Disk::new(DiskConfig::default());
    let now = Now {
        monotonic_ms: 0,
        wall_ms: 0,
    };
    let config = node(Fault::None);
    let boot = Boot {
        id,
        nodes: 3,
        founders: 3,
        join: false,
        emptied: false,
        peers: None,
        life: 1,
        seed,
        now,
        disk: &disk,
        config: &config,
    };
    let mut out = Output::new();
    let mut node = ShardNode::start(boot, &mut out);
    // The members the node is first started with: the length of their
    // file, the table and a sync. Then a new file of the log: its length,
    // its header, and a sync. Then the directory. When the log is synced,
    // the file that says so: its length, its contents, and the sync that
    // the shard waits for.
    let tokens: Vec<u64> = out.disk_ops().iter().map(|(token, _)| *token).collect();
    let synced = 1;
    let members = [NOTHING, NOTHING, NOTHING];
    assert_eq!(tokens[..3], members);
    assert_eq!(tokens[3..], [NOTHING, NOTHING, synced, NOTHING]);
    assert_eq!(segment_file(0, 0), "wal-0-00000000");
    assert!(!node.shards.shard(0).started());
    let done = |token| Input::Storage {
        token,
        result: Ok(()),
    };
    let mut out = Output::new();
    node.step(now, done(synced), &mut out);
    let tokens: Vec<u64> = out.disk_ops().iter().map(|(token, _)| *token).collect();
    let recorded = 2;
    assert_eq!(tokens, [NOTHING, NOTHING, recorded]);
    assert!(!node.shards.shard(0).started());
    node.step(now, done(recorded), &mut Output::new());
    assert!(node.shards.shard(0).started());
    node
}

#[test]
fn a_packet_is_a_handshake_and_checked_frames_with_encoded_messages() {
    let mut sender = lone_node(0, 1);
    let mut receiver = lone_node(1, 2);
    // Tick the sender until it asks for votes.
    let mut out = Output::new();
    let mut now = Now {
        monotonic_ms: 0,
        wall_ms: 0,
    };
    while out.messages().is_empty() {
        now.monotonic_ms += 100;
        sender.step(now, Input::Tick, &mut out);
        // Nothing leaves before the disk has what the shard wrote.
        let done: Vec<u64> = out.disk_ops().iter().map(|(token, _)| *token).collect();
        for token in done {
            let result = Ok(());
            sender.step(now, Input::Storage { token, result }, &mut out);
        }
        assert!(now.monotonic_ms < 10_000);
    }
    let (to, packet) = out
        .messages()
        .iter()
        .find(|(to, _)| *to == 1)
        .unwrap()
        .clone();
    assert_eq!(to, 1);
    assert_eq!((packet.shard, packet.kind), (0, PacketKind::Data));
    let hello = Hello::decode(&packet.bytes).unwrap().unwrap();
    assert_eq!((hello.node, hello.thread, hello.threads), (1, 0, 1));
    let (frame, len) = Frame::decode(&packet.bytes[HELLO_LEN..]).unwrap().unwrap();
    assert_eq!(
        (frame.kind, frame.group, HELLO_LEN + len),
        (FrameKind::Message, GROUP, packet.bytes.len())
    );
    let message = Message::decode(frame.payload).unwrap();
    assert_eq!((message.from, message.to), (1, 2));

    // How many packets and frames a node refused of what it is given.
    let receive = |node: &mut ShardNode, bytes: Vec<u8>| {
        let refused = |node: &ShardNode| {
            let counters = node.counters();
            counters.packets_refused + counters.shards.frames_refused
        };
        let before = refused(node);
        let mut out = Output::new();
        let message = Packet {
            bytes,
            ..packet.clone()
        };
        node.step(now, Input::Receive { from: 0, message }, &mut out);
        (refused(node) - before, out)
    };
    // Every single flipped bit is noticed.
    for bit in 0..packet.bytes.len() * 8 {
        let mut damaged = packet.bytes.clone();
        damaged[bit / 8] ^= 1 << (bit % 8);
        let (refused, out) = receive(&mut receiver, damaged);
        assert_eq!(refused, 1, "bit {bit}");
        assert!(out.messages().is_empty() && out.disk_ops().is_empty());
    }
    // So are a cut packet, one with something behind it, one without a
    // frame, a frame of another kind, one for another shard, one that is
    // not a message, and a handshake of a node with another layout.
    let with = |hello: Hello, kind: FrameKind, group: u32, payload: &[u8]| {
        let mut bytes = Vec::new();
        hello.encode(&mut bytes);
        encode_frame(&mut bytes, kind, group, payload).unwrap();
        bytes
    };
    let mut longer = packet.bytes.clone();
    longer.push(0);
    let other_layout = Hello {
        shard_layout: hello.shard_layout + 1,
        ..hello
    };
    for bad in [
        packet.bytes[..packet.bytes.len() - 1].to_vec(),
        longer,
        packet.bytes[..HELLO_LEN].to_vec(),
        with(hello, FrameKind::NodeState, GROUP, frame.payload),
        with(hello, FrameKind::Message, GROUP + 1, frame.payload),
        with(hello, FrameKind::Message, GROUP, &[0xff; 9]),
        with(other_layout, FrameKind::Message, GROUP, frame.payload),
        Vec::new(),
    ] {
        assert_eq!(receive(&mut receiver, bad).0, 1);
    }
    assert_eq!(receiver.counters().shards.messages_refused, 0);

    // The packet as it was sent is taken, and answered once the answer is
    // on disk.
    let (refused, out) = receive(&mut receiver, packet.bytes.clone());
    assert_eq!(refused, 0);
    let shown = format!(
        "shard 0 connection 0 packet 0 Data {} bytes ",
        packet.bytes.len()
    );
    assert!(format!("{packet:?}").starts_with(&shown));
    assert!(!out.disk_ops().is_empty() || !out.messages().is_empty());
}

/// Lasting connections over a network that loses and reorders: packets
/// are put back in order, a packet that stays missing ends its
/// connection, the next one begins with a handshake, and the clients are
/// served all the same.
#[test]
fn connections_are_made_again_when_packets_go_missing() {
    let stream = ShardNodeConfig {
        transport: Transport::Stream,
        ..ShardNodeConfig::default()
    };
    let (world, result) = run(3, quiet(3, 3, stream));
    let tally = result.unwrap();
    assert_eq!((tally.terms, tally.unanswered), (1, 0), "{tally:?}");
    assert!(tally.done > 200, "{tally:?}");
    // On a network that loses nothing, the connections that were there
    // at the start are still there.
    assert_eq!(tally.reconnects, 0, "{tally:?}");
    assert_eq!(counters(&world).packets_refused, 0);

    let mut reconnects = 0;
    for seed in 0..3 {
        let (world, result) = run(seed, lossy(seed, 3, stream));
        let tally = result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        assert!(tally.done > 100, "seed {seed}: {tally:?}");
        reconnects += tally.reconnects;
        let counted = counters(&world);
        assert_eq!(counted.shards.frames_refused, 0, "seed {seed}");
    }
    assert!(reconnects > 30, "{reconnects} connections were made again");
}

#[test]
fn requests_and_replies_are_read_back() {
    let mut rng = Rng::new(4);
    let mut ids = BTreeSet::new();
    for number in 0..200 {
        let bytes = pipeline(&mut rng, number);
        let requests = Request::decode_all(&bytes).unwrap();
        assert!((1..=4).contains(&requests.len()));
        let mut again = Vec::new();
        for request in &requests {
            assert!(ids.insert(request.id), "an id is used once");
            request.encode(&mut again);
        }
        assert_eq!(again, bytes);
        assert_eq!(Request::decode_all(&bytes[..bytes.len() - 1]), None);
    }
    assert_eq!(Request::decode_all(&[]), Some(Vec::new()));
    assert_eq!(Request::decode_all(&final_reads(9)).unwrap().len(), 3);

    for result in [
        Ok(b"1;2;".to_vec()),
        Ok(Vec::new()),
        Err(ClientError::TryAgain),
        Err(ClientError::ReadOnly),
    ] {
        let reply = Reply { id: 5, result };
        assert_eq!(Reply::decode(&reply.encode()), Some(reply));
    }
    assert_eq!(Reply::decode(&[0; 8]), None);
    assert_eq!(Reply::decode(&[0, 0, 0, 0, 0, 0, 0, 0, 1, b'x']), None);
}

// ---- the history check on histories written by hand ----

fn append(history: &mut History, id: u64, invoked: Micros, done: Option<Micros>) {
    let action = Action::Append {
        key: b"k".to_vec(),
        element: format!("{id};").into_bytes(),
    };
    history.invoke(id, invoked, action);
    if let Some(done) = done {
        history.complete(id, done, Outcome::Done(Vec::new()));
    }
}

fn read(history: &mut History, id: u64, invoked: Micros, done: Micros, value: &str) {
    history.invoke(id, invoked, Action::Read { key: b"k".to_vec() });
    history.complete(id, done, Outcome::Done(value.as_bytes().to_vec()));
}

fn verdict(history: &History) -> Option<String> {
    history.check().err().map(|violation| {
        assert_eq!(violation.kind, Kind::Linearizability);
        violation.detail
    })
}

#[test]
fn a_history_that_one_store_could_have_given_passes() {
    let mut history = History::new();
    assert!(history.is_empty());
    append(&mut history, 1, 10, Some(20));
    // Two appends at the same time, in either order.
    append(&mut history, 2, 30, Some(60));
    append(&mut history, 3, 35, Some(50));
    // An append without a reply that took effect, and one that did not.
    append(&mut history, 4, 40, None);
    append(&mut history, 5, 45, None);
    read(&mut history, 10, 25, 28, "1;");
    // A read during the two sees one of them, or none, or both.
    read(&mut history, 11, 36, 55, "1;3;");
    read(&mut history, 12, 70, 80, "1;3;2;4;");
    // A refused request, and a read of another key.
    history.invoke(6, 50, Action::Read { key: b"k".to_vec() });
    history.complete(6, 51, Outcome::Refused);
    history.invoke(
        13,
        90,
        Action::Read {
            key: b"other".to_vec(),
        },
    );
    history.complete(13, 91, Outcome::Done(Vec::new()));
    assert_eq!(verdict(&history), None);
    assert_eq!(history.len(), 10);
    assert_eq!(history.outcomes(), (7, 1, 2));
    assert_eq!(history.reads_done(), 4);
}

#[test]
fn a_history_that_no_store_could_have_given_fails() {
    let failure = |build: fn(&mut History)| {
        let mut history = History::new();
        append(&mut history, 1, 10, Some(20));
        append(&mut history, 2, 30, Some(40));
        build(&mut history);
        verdict(&history).expect("a violation")
    };
    let has = |detail: String, part: &str| assert!(detail.contains(part), "{detail}");

    // An acknowledged append is missing from a later read.
    has(
        failure(|h| read(h, 10, 50, 60, "1;")),
        "append 2 of element 2; was acknowledged",
    );
    has(
        failure(|h| read(h, 10, 50, 60, "")),
        "was acknowledged before read 10",
    );
    // A read sees an append that had not arrived.
    has(
        failure(|h| read(h, 10, 22, 25, "1;2;")),
        "arrived after the read was answered",
    );
    // Two reads that disagree on the order.
    has(
        failure(|h| {
            read(h, 10, 50, 60, "1;2;");
            read(h, 11, 50, 60, "2;1;");
        }),
        "neither begins the other",
    );
    // The appends took effect against the order of their replies.
    has(
        failure(|h| read(h, 10, 50, 60, "2;1;")),
        "append 1 was acknowledged before append 2",
    );
    // A read goes back in time.
    has(
        failure(|h| {
            append(h, 3, 41, None);
            read(h, 10, 50, 60, "1;2;3;");
            read(h, 11, 70, 80, "1;2;");
        }),
        "read 10 was answered before read 11 arrived, and was given more",
    );
    // An element nobody appended, one that is there twice, and one whose
    // append was refused.
    has(
        failure(|h| read(h, 10, 50, 60, "1;2;9;")),
        "element 9; was appended by no request",
    );
    has(
        failure(|h| read(h, 10, 50, 60, "1;2;1;")),
        "element 1; was appended twice",
    );
    has(
        failure(|h| {
            append(h, 3, 41, None);
            h.complete(3, 45, Outcome::Refused);
            read(h, 10, 50, 60, "1;2;3;");
        }),
        "append 3 of element 3; was refused and took effect",
    );
    // An append that is answered with the reply to another one.
    has(
        failure(|h| {
            append(h, 3, 41, None);
            h.complete(3, 45, Outcome::Done(b"1;".to_vec()));
        }),
        "append 3 of element 3; was answered with the reply to the append of element 1;",
    );
    // Replies that cannot be.
    has(
        failure(|h| h.complete(1, 30, Outcome::Refused)),
        "request 1 was answered twice",
    );
    has(
        failure(|h| h.complete(9, 30, Outcome::Refused)),
        "answered and never made",
    );
    has(
        failure(|h| append(h, 2, 50, None)),
        "request 2 was made twice",
    );
}

// ---- nodes that leave a rule out ----

/// What a store holds was appended by a request that was not refused,
/// whether a client read it or not.
#[test]
fn a_store_holds_only_what_was_appended_and_not_refused() {
    let mut history = History::new();
    append(&mut history, 1, 10, Some(20));
    // One without an answer may have taken effect.
    append(&mut history, 2, 30, None);
    append(&mut history, 3, 40, None);
    history.complete(3, 45, Outcome::Refused);
    let other = Action::Append {
        key: b"other".to_vec(),
        element: b"4;".to_vec(),
    };
    history.invoke(4, 50, other);

    let held = |value: &str| history.check_held("node 0", b"k", value.as_bytes());
    assert_eq!(held(""), Ok(()));
    assert_eq!(held("1;"), Ok(()));
    assert_eq!(held("2;1;"), Ok(()));
    let fails = |value: &str, part: &str| {
        let violation = held(value).expect_err("a violation");
        assert_eq!(violation.kind, Kind::Linearizability);
        assert!(violation.detail.contains("node 0"), "{violation:?}");
        assert!(violation.detail.contains(part), "{violation:?}");
    };
    fails("1;3;", "append 3 of element 3; was refused and took effect");
    fails("1;9;", "element 9; was appended by no request");
    // An append for another key.
    fails("1;4;", "element 4; was appended by no request");
}

/// The first seed with which a node with this fault is caught under this
/// preset, and what it is caught at: a violation, or the message of a
/// panic, where the protocol itself noticed that something cannot be.
fn caught(fault: Fault, preset: Preset, seeds: u64) -> (u64, Result<Violation, String>) {
    caught_among(fault, preset, 0..seeds)
}

/// As [`caught`], among other seeds than the first ones.
fn caught_among(
    fault: Fault,
    preset: Preset,
    mut seeds: std::ops::Range<u64>,
) -> (u64, Result<Violation, String>) {
    // A member that takes requests only while a majority has answered it
    // within the last second stops answering soon after it is cut off,
    // and a read from its own store is then seldom old enough to be seen.
    // The member that reads so takes requests whenever it leads.
    let config = faulty;
    let found = seeds.find_map(|seed| {
        let settings = (preset.1)(seed, 3, config(fault));
        let run = std::panic::AssertUnwindSafe(|| run(seed, settings).1);
        match std::panic::catch_unwind(run) {
            Ok(Ok(_)) => None,
            Ok(Err(violation)) => Some((seed, Ok(violation))),
            Err(panic) => {
                let message = panic
                    .downcast_ref::<String>()
                    .cloned()
                    .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
                    .unwrap_or_default();
                Some((seed, Err(message)))
            }
        }
    });
    let (seed, how) = found.unwrap_or_else(|| panic!("{fault:?} was not caught"));
    // Shown in the log of a run with --nocapture, and of one that fails.
    println!("{fault:?}: preset {}, seed {seed}: {how:?}", preset.0);

    // The same seed without the fault violates nothing.
    if let Err(violation) = run(seed, (preset.1)(seed, 3, config(Fault::None))).1 {
        panic!(
            "preset {}, seed {seed}, without a fault: {violation}",
            preset.0
        );
    }
    (seed, how)
}

/// The settings of the nodes that [`caught`] runs.
fn faulty(fault: Fault) -> ShardNodeConfig {
    // The rules about snapshots are left out by members that take one
    // every few entries.
    let small = matches!(
        fault,
        Fault::CutBeforeDurable
            | Fault::StepBeforeLoaded
            | Fault::AckCoveredWrite
            | Fault::ReadWhileLoading
    );
    ShardNodeConfig {
        admit_early: true,
        snapshot_bytes: if small { 400 } else { 1 << 30 },
        lazy_sync: fault == Fault::VoteBeforeSync,
        fault,
        ..ShardNodeConfig::default()
    }
}

const POWER: Preset = ("power", power);
const CHAOS: Preset = ("chaos", chaos);
const PARTITIONS: Preset = ("partitions", partitions);
const SNAPSHOTS: Preset = ("snapshots", snapshots);

/// What a node that lost part of a log it had acknowledged is caught at:
/// a safety property, or a refusal to go on: of the protocol, when a
/// leader tells the node to commit an entry that it acknowledged and no
/// longer holds, or of the node itself, when the log it reads back
/// contradicts itself.
fn lost_log(how: Result<Violation, String>) {
    match how {
        Ok(violation) => assert!(
            !matches!(violation.kind, Kind::NotConverged | Kind::Linearizability),
            "{violation}"
        ),
        Err(panic) => assert!(!panic.is_empty()),
    }
}

/// As [`lost_log`], for a node whose fault can also leave files that it
/// will not start from: it is caught as well when the run ends with it
/// down and its files refused.
fn lost_log_or_refused(fault: Fault, preset: Preset) {
    let (seed, how) = caught(fault, preset, 40);
    match how {
        Ok(violation) if violation.kind == Kind::NotConverged => {
            let config = faulty(fault);
            let (world, _) = run(seed, (preset.1)(seed, 3, config));
            let refused: Vec<String> = (0..3)
                .filter(|&node| !world.is_up(node))
                .filter_map(|node| refusal(node, 3, &config, world.disk(node)))
                .collect();
            println!("{refused:?}");
            assert!(!refused.is_empty(), "{violation}");
        }
        how => lost_log(how),
    }
}

#[test]
fn messages_sent_before_the_disk_has_them_are_caught() {
    lost_log(caught(Fault::SendBeforePersist, POWER, 40).1);
}

#[test]
fn a_torn_tail_that_is_written_behind_is_caught() {
    lost_log(caught(Fault::KeepTornTail, POWER, 40).1);
}

#[test]
fn a_write_acknowledged_before_it_is_committed_is_caught() {
    let violation = caught(Fault::AckBeforeCommit, CHAOS, 40).1.unwrap();
    assert_eq!(violation.kind, Kind::Linearizability, "{violation}");
}

#[test]
fn a_write_that_was_refused_and_is_proposed_is_caught() {
    let violation = caught(Fault::ProposeRefused, CHAOS, 40).1.unwrap();
    assert_eq!(violation.kind, Kind::Linearizability, "{violation}");
    assert!(
        violation.detail.contains("was refused and took effect"),
        "{violation}"
    );
}

#[test]
fn a_write_answered_with_the_reply_to_another_is_caught() {
    let violation = caught(Fault::ReplyOfTheLast, CHAOS, 40).1.unwrap();
    assert_eq!(violation.kind, Kind::Linearizability, "{violation}");
    assert!(
        violation.detail.contains("was answered with the reply to"),
        "{violation}"
    );
}

#[test]
fn a_read_without_a_read_index_is_caught() {
    let violation = caught(Fault::LocalRead, PARTITIONS, 40).1.unwrap();
    assert_eq!(violation.kind, Kind::Linearizability, "{violation}");
}

#[test]
fn a_log_cut_before_its_snapshot_is_kept_is_caught() {
    lost_log_or_refused(Fault::CutBeforeDurable, POWER);
}

#[test]
fn a_snapshot_followed_before_the_store_holds_it_is_caught() {
    let violation = caught(Fault::StepBeforeLoaded, SNAPSHOTS, 40).1.unwrap();
    assert_eq!(violation.kind, Kind::StateMachineSafety, "{violation}");
}

#[test]
fn a_write_under_a_snapshot_that_is_answered_as_done_is_caught() {
    let violation = caught(Fault::AckCoveredWrite, SNAPSHOTS, 40).1.unwrap();
    assert_eq!(violation.kind, Kind::Linearizability, "{violation}");
}

#[test]
fn a_read_from_a_store_that_is_being_replaced_is_caught() {
    let violation = caught(Fault::ReadWhileLoading, SNAPSHOTS, 40).1.unwrap();
    assert_eq!(violation.kind, Kind::Linearizability, "{violation}");
}

// ---- nodes that go down in the middle of a snapshot ----

/// A world of three nodes whose shard takes a snapshot every few
/// entries, with one node cut off until the others have cut their logs
/// behind what it holds.
fn one_behind(seed: u64, disk: DiskConfig) -> World<ShardNode> {
    let node = ShardNodeConfig {
        snapshot_bytes: 400,
        keep_bytes: 300,
        snapshot_chunk_bytes: 64,
        ..ShardNodeConfig::default()
    };
    let settings = Config {
        disk,
        ..quiet(seed, 3, node)
    };
    let mut world: World<ShardNode> = World::new(seed, settings);
    world.run_for(2 * SECOND).unwrap();
    world.isolate(2);
    world.run_for(6 * SECOND).unwrap();
    let cut = (0..2).any(|node| world.node(node).unwrap().group().log().first_index() > 1);
    assert!(cut, "no log was cut");
    world
}

/// Runs until a node does the `work`-th kind of work on a snapshot (see
/// [`ShardNode::snapshot_work`]) and returns the node.
fn until_work(world: &mut World<ShardNode>, work: usize) -> NodeId {
    let end = world.now() + 20 * SECOND;
    loop {
        let at = (0..world.nodes())
            .find(|&node| world.node(node).is_some_and(|up| up.snapshot_work()[work]));
        if let Some(node) = at {
            return node;
        }
        assert!(world.now() < end, "no node got to work {work}");
        world.step().unwrap();
    }
}

#[test]
fn a_member_that_was_cut_off_is_caught_up_by_a_snapshot() {
    let mut world = one_behind(3, DiskConfig::default());
    world.heal();
    let tally = finish(&mut world).unwrap();
    assert!(
        tally.snapshots_sent >= 1 && tally.loads_done >= 1,
        "{tally:?}"
    );
    assert_eq!(
        (tally.sends_failed, tally.loads_failed),
        (0, 0),
        "{tally:?}"
    );
    assert!(world.node(2).unwrap().counters().shards.loads_done >= 1);
}

#[test]
fn nodes_that_go_down_in_the_middle_of_a_snapshot_recover() {
    let slow = DiskConfig {
        sync_latency: (50_000, 200_000),
        ..DiskConfig::default()
    };
    // The work a node is doing as it goes down: writing a snapshot of its
    // own, sending one, receiving one, and storing and loading one.
    for work in 0..4 {
        for crash in [Crash::Process, Crash::Power] {
            for seed in 0..3 {
                let mut world = one_behind(seed, slow);
                if work > 0 {
                    world.heal();
                }
                let node = until_work(&mut world, work);
                assert_eq!(node == 2, work >= 2, "work {work}");
                world.crash(node, crash);
                world.run_for(SECOND).unwrap();
                world.heal();
                world.restart(node).unwrap();
                let tally = finish(&mut world)
                    .unwrap_or_else(|violation| panic!("work {work}, seed {seed}: {violation}"));
                // The member that was behind holds everything in the end,
                // and got it as a snapshot.
                let behind = world.node(2).unwrap();
                let got = behind.counters();
                assert!(
                    got.shards.loads_done + got.starts_from_snapshot >= 1,
                    "work {work}, seed {seed}: {got:?}, {tally:?}"
                );
            }
        }
    }
}

/// A follower writes an entry and goes down, as a process, before its sync
/// of the entry is done. It comes back and finds the entry in its file.
/// Whether it may acknowledge the entry now decides whether the entry can
/// be lost after it was committed: the script goes on with a power loss of
/// the follower and of the leader, and an election among the other two.
///
/// Returns whether the client was told that its append was done before
/// the follower's disk had it, and what the checks say; `None` if the run
/// did not get to that point.
fn recovery_before_sync(seed: u64, fault: Fault) -> Option<(bool, Result<(), Violation>)> {
    let mut world: World<ShardNode> = World::new(seed, Config::new(3, node(fault)));
    world.run_for(5 * SECOND).unwrap();
    let leader = (0..3).find(|&node| world.node(node).unwrap().view().leader)?;
    let (follower, third) = ((leader + 1) % 3, (leader + 2) % 3);
    // The entry can only be committed with the follower.
    world.crash(third, Crash::Power);
    let slow = DiskConfig {
        sync_latency: (5 * SECOND, 5 * SECOND),
        ..DiskConfig::default()
    };
    world.disk_mut(follower).set_config(slow);
    let mut request = Vec::new();
    let action = Action::Append {
        key: b"k".to_vec(),
        element: b"1;".to_vec(),
    };
    Request { id: 1, action }.encode(&mut request);
    world.propose(leader, request).unwrap();
    world.run_for(SECOND / 5).unwrap();
    world.crash(follower, Crash::Process);
    let disk = world.disk(follower);
    let file = segment_file(0, 0);
    let (written, synced) = (disk.read(&file)?.len(), disk.durable(&file)?.len());
    if written == synced {
        // The sync was done as the process died; nothing to see here.
        return None;
    }

    let script = |world: &mut World<ShardNode>| {
        world.restart(follower)?;
        world.run_for(SECOND)?;
        let done = world
            .client_log()
            .iter()
            .filter(|event| event.reply)
            .any(|event| Reply::decode(&event.payload).is_some_and(|reply| reply.result.is_ok()));
        world.crash(follower, Crash::Power);
        world.crash(leader, Crash::Power);
        world.disk_mut(follower).set_config(DiskConfig::default());
        world.restart(follower)?;
        world.restart(third)?;
        world.run_for(10 * SECOND)?;
        world.settle(10 * SECOND)?;
        Ok(done)
    };
    Some(match script(&mut world) {
        Ok(done) => (done, Ok(())),
        Err(violation) => (true, Err(violation)),
    })
}

#[test]
fn a_log_acted_on_before_it_is_synced_is_caught() {
    let outcomes = |fault| -> Vec<(bool, Result<(), Violation>)> {
        (0..24)
            .filter_map(|seed| recovery_before_sync(seed, fault))
            .collect()
    };
    // A node that syncs first acknowledges nothing it could still lose.
    let correct = outcomes(Fault::None);
    assert!(
        correct.len() >= 3,
        "the script got to its point {} times",
        correct.len()
    );
    for (done, result) in correct {
        assert_eq!((done, result), (false, Ok(())));
    }
    // One that does not is caught as soon as the power loss takes the
    // entry.
    let faulty = outcomes(Fault::SkipStartSync);
    assert!(faulty.iter().all(|(done, _)| *done), "{faulty:?}");
    let caught: Vec<&Violation> = faulty
        .iter()
        .filter_map(|(_, result)| result.as_ref().err())
        .collect();
    assert!(!caught.is_empty(), "{faulty:?}");
    for violation in caught {
        println!("SkipStartSync: {violation}");
        assert_eq!(violation.kind, Kind::LeaderCompleteness, "{violation}");
    }
}

#[test]
fn a_node_whose_disk_fails_starts_over() {
    let mut world: World<ShardNode> = World::new(5, quiet(5, 3, node(Fault::None)));
    world.run_for(3 * SECOND).unwrap();
    let failing = DiskConfig {
        sync_error_permille: 1000,
        ..DiskConfig::default()
    };
    world.disk_mut(1).set_config(failing);
    world.run_for(3 * SECOND).unwrap();
    assert!(!world.is_up(1), "the node went on after a failed sync");
    world.crash(2, Crash::Power);
    world.run_for(SECOND).unwrap();
    finish(&mut world).unwrap();
}
