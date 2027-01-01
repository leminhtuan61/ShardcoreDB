//! How a cluster is founded, by nodes that lose each other, go down and
//! lose their disks meanwhile, and what becomes of a node that comes back
//! with an empty disk under a start that is meant for a new cluster.
//!
//! The protocol itself is taken through every state in
//! [`founding`](crate::founding); here the nodes run it as servers do,
//! with their files, their connections and the elections behind it. The
//! long run is ignored by default:
//!
//! ```sh
//! SIM_SEEDS=0..1000 cargo test -p shardcoredb-replication --release -- --ignored foundings_many --nocapture
//! SIM_SEED=17 cargo test -p shardcoredb-replication -- --ignored foundings_one --nocapture
//! ```

use super::members::{Cluster, MemberTally, connected, scripted};
use super::*;
use crate::founding::{Mark, Numbers, Stage};
use crate::sim::members::{Duties, Operator, leads_an_earlier_term};

/// Which disks a founding can lose, and go on. Before the cluster is
/// founded that is any of them without a list of the founders, any number
/// of times. Once a node has written a list, the cluster can be founded
/// with it, and a majority of the nodes of that list has to keep its disk,
/// or to have caught up since: what the protocol promises rests on no more
/// than that.
struct Disks {
    list: Option<Numbers>,
    /// The mark that was seen on a founder, and on no other since.
    marks: Vec<Option<Mark>>,
    /// The lists that each node has written, under the number that it has.
    written: Vec<BTreeSet<Numbers>>,
}

impl Disks {
    fn new(nodes: usize) -> Self {
        Self {
            list: None,
            marks: vec![None; nodes],
            written: vec![BTreeSet::new(); nodes],
        }
    }

    /// Looks at what the disks hold. Two nodes that founded a cluster and
    /// kept their disks have founded the same.
    fn look(&mut self, world: &World<ShardNode>) -> Result<(), Violation> {
        let records: Vec<_> = (0..self.marks.len())
            .map(|node| founding_record(world.disk(node)))
            .collect();
        for (node, record) in records.iter().enumerate() {
            let founder = |record: &&Record| record.founder_of(node as u64 + 1);
            self.marks[node] = record.as_ref().filter(founder).and_then(Record::mark);
        }
        for (node, record) in records.iter().enumerate() {
            let id = node as u64 + 1;
            let number = record.as_ref().map(|record| record.number);
            let written = &mut self.written[node];
            written.retain(|list| list.iter().any(|own| own == (id, number.unwrap_or(0))));
            if let Some(Stage::Prepared(list)) = record.as_ref().map(|r| &r.stage) {
                written.insert(list.clone());
            }
        }
        let mut marks: Vec<Mark> = self.marks.iter().flatten().copied().collect();
        marks.dedup();
        if marks.len() > 1 {
            return Err(Violation::new(
                Kind::ElectionSafety,
                format!("founders that kept their disks have the marks {marks:?}"),
            ));
        }
        let stages = || records.iter().flatten().map(|record| &record.stage);
        let founded = stages().find_map(|stage| match stage {
            Stage::Founded { numbers, .. } => numbers.clone(),
            _ => None,
        });
        let prepared = || {
            let mut lists = stages().map(|stage| match stage {
                Stage::Prepared(numbers) => Some(numbers),
                _ => None,
            });
            let first = lists.next().flatten()?;
            let same = stages().count() == records.len() && lists.all(|list| list == Some(first));
            same.then(|| first.clone())
        };
        if let Some(list) = founded.or_else(prepared) {
            self.list = Some(list);
        }
        Ok(())
    }

    /// Whether the founding gets over the loss of the disk of `node`. The
    /// others may have heard of every list that the node has written, and
    /// may found the cluster with it, now or later. A majority of the
    /// nodes of each such list has to be left. A disk without a list may
    /// go at any time.
    fn can_lose(&self, world: &World<ShardNode>, node: NodeId) -> bool {
        if leads_an_earlier_term(world) {
            // See `Operator::can_lose`.
            return false;
        }
        let survives = |list: &Numbers| {
            let keeps = |(other, number): &(u64, u64)| {
                let at = (*other - 1) as NodeId;
                let kept = founding_record(world.disk(at)).is_some_and(|r| r.number == *number);
                at != node && (kept || world.node(at).is_some_and(ShardNode::caught_up))
            };
            2 * list.iter().filter(keeps).count() > list.iter().count()
        };
        self.list.iter().chain(&self.written[node]).all(survives)
    }
}

/// How often a founding lost a disk, before it was settled which nodes
/// found the cluster and after.
#[derive(Clone, Copy, Debug, Default)]
struct Losses {
    before: u64,
    after: u64,
    /// Runs in which a node was founded and then learned from others that
    /// it had lost its disk.
    back: u64,
    /// Nodes that a leader stopped, for it counted on what they had lost.
    stopped: u64,
}

fn quiet_duties() -> Duties {
    Duties {
        removals: false,
        wipes: false,
        returns: false,
        mistakes: false,
        ..Duties::default()
    }
}

/// Two to five nodes found a cluster under crashes, power losses, cut
/// links and a network that loses packets, while disks are lost that the
/// protocol gets over, most of them in the first moments. Every machine is
/// started again a moment later, as it was started first. Then the faults
/// end, and the cluster has to be there.
fn losses(seed: u64) -> (Cluster, Losses, Result<MemberTally, Violation>) {
    let nodes = [3, 2, 3, 5][(seed % 4) as usize];
    let shards = [1, 2, 3][(seed / 4 % 3) as usize];
    let node = ShardNodeConfig {
        shards,
        checked_shard: (seed / 12 % u64::from(shards)) as u32,
        ..connected(Fault::None)
    };
    let settings = Config {
        net: [NetConfig::reliable(), NetConfig::lossy()][(seed / 2 % 2) as usize],
        disk: DiskConfig {
            sync_latency: [(500, 5_000), (20_000, 200_000)][(seed / 3 % 2) as usize],
            ..DiskConfig::default()
        },
        nemesis: Some(Nemesis {
            interval: (50_000, 800_000),
            crashes: true,
            partitions: true,
            ..only(Nemesis::all(nodes))
        }),
        ..quiet(seed, nodes, node)
    };
    let mut cluster = Cluster::new(seed, settings, quiet_duties());
    let mut rng = Rng::new(seed ^ 0x6469_736b_7321);
    let mut disks = Disks::new(nodes);
    let mut sum = Losses::default();
    let mut due: Vec<(Micros, NodeId)> = Vec::new();
    let mut next = rng.between(0, 200_000);
    let end = 8 * SECOND;
    let result = (|| {
        while cluster.world.now() < end {
            let now = cluster.world.now();
            if let Some(at) = due.iter().position(|(time, _)| *time <= now) {
                let (_, node) = due.remove(at);
                cluster.world.enlist(node, false)?;
            }
            disks.look(&cluster.world)?;
            let node = rng.index(nodes);
            let here =
                !cluster.world.is_absent(node) && cluster.world.disk(node).files().count() > 0;
            if now >= next && here {
                next = now + rng.between(1_000, 1_500_000);
                if disks.can_lose(&cluster.world, node) {
                    let after = disks.list.is_some();
                    sum.before += u64::from(!after);
                    sum.after += u64::from(after);
                    cluster.world.wipe(node);
                    due.push((now + rng.between(0, 400_000), node));
                }
            }
            if !cluster.world.step()? {
                // Every node is down, and the next one is still to come.
                cluster.world.run_for(10_000)?;
            }
        }
        for (_, node) in due.drain(..) {
            cluster.world.enlist(node, false)?;
        }
        // A leader that counts on what a node has lost stops it, and the
        // node is taken out of the cluster.
        cluster.world.quiesce(10 * SECOND)?;
        for node in 0..nodes {
            if !cluster.world.is_up(node) {
                cluster.remove(node)?;
                sum.stopped += 1;
            }
        }
        let tally = cluster.rest([0; 4])?;
        disks.look(&cluster.world)?;
        let marks: BTreeSet<Option<Mark>> = (0..nodes)
            .map(|node| founding_record(cluster.world.disk(node)).and_then(|r| r.mark()))
            .collect();
        if marks.len() != 1 || marks.contains(&None) {
            return Err(not_converged(format!("the nodes have the marks {marks:?}")));
        }
        sum.back += disks.marks.iter().filter(|mark| mark.is_none()).count() as u64;
        Ok(tally)
    })();
    (cluster, sum, result)
}

fn sweep_losses(seeds: std::ops::Range<u64>) -> Losses {
    let mut sum = Losses::default();
    for seed in seeds {
        let (_, one, result) = losses(seed);
        if let Err(violation) = result {
            panic!("founding, seed {seed}: {violation}");
        }
        sum.before += one.before;
        sum.after += one.after;
        sum.back += one.back;
        sum.stopped += one.stopped;
    }
    sum
}

#[test]
fn a_cluster_is_founded_while_disks_are_lost() {
    let sum = sweep_losses(0..40);
    println!("{sum:?}");
    assert!(
        sum.before > 20 && sum.after > 20 && sum.back > 5 && sum.stopped > 0,
        "{sum:?}"
    );
}

#[test]
#[ignore = "long: hundreds of foundings that lose disks; see the top of this file"]
fn foundings_many() {
    let seeds = seeds_from_env();
    let start = std::time::Instant::now();
    let mut failed = Vec::new();
    let mut sum = Losses::default();
    for seed in seeds.clone() {
        let (_, one, result) = losses(seed);
        failed.extend(result.err().map(|violation| (seed, violation)));
        sum.before += one.before;
        sum.after += one.after;
        sum.back += one.back;
        sum.stopped += one.stopped;
    }
    println!("{seeds:?}: {sum:?} in {:?}", start.elapsed());
    for (seed, violation) in &failed {
        println!("founding, seed {seed}: {violation}");
    }
    assert!(failed.is_empty(), "{} runs failed", failed.len());
}

#[test]
#[ignore = "runs the founding of the seed SIM_SEED and prints the end of the trace"]
fn foundings_one() {
    let seed: u64 = std::env::var("SIM_SEED")
        .expect("SIM_SEED")
        .parse()
        .unwrap();
    let (cluster, sum, result) = losses(seed);
    let lines = std::env::var("SIM_TRACE").map_or(0, |lines| lines.parse().expect("a number"));
    let trace = cluster.world.trace();
    for line in &trace[trace.len().saturating_sub(lines)..] {
        println!("{line}");
    }
    for node in 0..cluster.world.founders() {
        let record = founding_record(cluster.world.disk(node));
        println!("node {node}: {:?} {record:?}", cluster.world.is_up(node));
    }
    println!("{sum:?} {result:?}");
    result.unwrap();
}

/// A new cluster of three nodes of one shard after `events` events.
/// `None` once every node is founded and a write was committed, some
/// events ago.
fn after(seed: u64, events: u64) -> Option<Cluster> {
    let settings = quiet(seed, 3, connected(Fault::None));
    let mut cluster = Cluster::new(seed, settings, quiet_duties());
    let mut done = 0;
    for _ in 0..events {
        cluster.world.step().expect("the founding");
        let world = &cluster.world;
        let all = (0..3).all(|node| world.node(node).is_some_and(ShardNode::caught_up));
        done += u64::from(all && world.checker().committed_index() > 1);
        if done > 30 {
            return None;
        }
    }
    Some(cluster)
}

fn leads_within(cluster: &mut Cluster, span: Micros) -> bool {
    let leads = |world: &World<ShardNode>| Operator::leader(world).is_some();
    cluster.until(span, leads).expect("no violation")
}

/// The nodes of a new cluster all go down at any moment, with or without
/// power, and come back: the cluster begins, with what its clients were
/// told. Without one of them it begins if the others knew, or can learn
/// from each other, that it is founded, and waits for that node otherwise.
#[test]
fn a_new_cluster_whose_nodes_all_go_down_at_any_moment_begins() {
    let (mut moments, mut waits) = (0, 0);
    for seed in 0..2 {
        for events in 0.. {
            let Some(mut cluster) = after(seed, events) else {
                break;
            };
            moments += 1;
            let crash = [Crash::Power, Crash::Process][(events % 2) as usize];
            for node in 0..3 {
                cluster.world.crash(node, crash);
            }
            let missing = (events % 3) as NodeId;
            let mut founded = false;
            for node in (0..3).filter(|node| *node != missing) {
                let record = founding_record(cluster.world.disk(node));
                founded |= record.is_some_and(|record| record.mark().is_some());
                cluster.world.restart(node).expect("a start");
            }
            let at = format!("seed {seed}, {events} events, {crash:?}");
            let led = leads_within(&mut cluster, 8 * SECOND);
            assert_eq!(led, founded, "without node {missing}: {at}");
            waits += u64::from(!led);
            cluster.world.restart(missing).expect("a start");
            assert!(leads_within(&mut cluster, 20 * SECOND), "no leader: {at}");
            cluster.rest([0; 4]).unwrap_or_else(|v| panic!("{at}: {v}"));
        }
    }
    println!("{moments} moments, {waits} waits for the node that is missing");
    assert!(moments > 200 && waits > 20, "{moments} {waits}");
}

/// A founder loses its disk right after it has given its first vote, with
/// nothing committed, and comes back within a second. The link between the
/// two others is cut. It gives no second vote.
#[test]
fn a_founder_that_loses_its_first_vote_gives_no_other() {
    let mut hits = 0;
    for seed in 0..40 {
        let settings = quiet(seed, 3, connected(Fault::None));
        let mut cluster = Cluster::new(seed, settings, quiet_duties());
        let victim = 1;
        let run: Result<bool, Violation> = (|| {
            let founded = |world: &World<ShardNode>| {
                (0..3).all(|node| world.node(node).is_some_and(ShardNode::caught_up))
            };
            if !cluster.until(5 * SECOND, founded)? {
                return Err(not_converged("the cluster is not founded".to_owned()));
            }
            cluster.world.block(0, 2);
            cluster.world.block(2, 0);
            let voted = |world: &World<ShardNode>| {
                let vote = |up: &ShardNode| up.group_of(0).log().hard_state().vote;
                let other = |vote: u64| vote != 0 && vote != victim as u64 + 1;
                let leads = |up: &ShardNode| up.group_of(0).role() == Role::Leader;
                world.node(victim).is_some_and(|up| other(vote(up)))
                    && [0, 2]
                        .iter()
                        .any(|node| world.node(*node).is_some_and(leads))
            };
            if !cluster.until(10 * SECOND, voted)? || cluster.world.checker().committed_index() > 0
            {
                return Ok(false);
            }
            cluster.operator.wipe(&mut cluster.world, victim);
            cluster.world.run_for(seed % 20 * SECOND / 20)?;
            cluster.world.enlist(victim, false)?;
            cluster.world.run_for(5 * SECOND)?;
            cluster.world.heal();
            cluster.world.run_for(5 * SECOND)?;
            Ok(true)
        })();
        match run {
            Ok(hit) => hits += u64::from(hit),
            Err(violation) => panic!("seed {seed}: {violation}"),
        }
    }
    assert!(hits > 10, "{hits} of 40 runs got to the moment");
}

/// A cluster that began with the nodes 0, 1 and 2 and has the voters 1 to
/// 5 now. Nodes 1 and 2 lose their disks, two of five, and are started as
/// they were started first. They reach each other before they reach the
/// three that hold everything: without node 0 they found nothing, and then
/// they are told.
#[test]
fn two_founders_of_a_moved_cluster_that_come_back_empty_found_nothing() {
    for seed in 0..4 {
        let settings = quiet(seed, 3, connected(Fault::None));
        let (cluster, result) = scripted(seed, settings, |cluster| {
            cluster.world.run_for(2 * SECOND)?;
            for _ in 0..3 {
                let new = cluster.add()?;
                cluster.world.run_for(SECOND)?;
                cluster.promote(new)?;
            }
            cluster.remove(0)?;
            let all = |world: &World<ShardNode>| {
                (1..6).all(|node| world.node(node).is_some_and(ShardNode::caught_up))
            };
            assert!(cluster.until(20 * SECOND, all)?, "seed {seed}");
            cluster.operator.wipe(&mut cluster.world, 1);
            cluster.operator.wipe(&mut cluster.world, 2);
            cluster.world.run_for(5 * SECOND)?;
            cluster.leader()?;
            for lost in [1, 2] {
                for other in 3..6 {
                    cluster.world.block(lost, other);
                    cluster.world.block(other, lost);
                }
            }
            cluster.world.enlist(1, false)?;
            cluster.world.enlist(2, false)?;
            cluster.world.run_for(3 * SECOND)?;
            for lost in [1, 2] {
                let up = cluster.world.node(lost).expect("the node is up");
                let waits = up.founding().expect("a founding").waits_for();
                assert_eq!(waits, [1], "seed {seed}");
            }
            cluster.world.heal();
            cluster.world.run_for(10 * SECOND)
        });
        result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        for node in [1, 2] {
            let record = founding_record(cluster.world.disk(node)).expect("a record");
            assert_eq!(
                record.mark(),
                founding_record(cluster.world.disk(3)).unwrap().mark()
            );
        }
    }
}

/// A cluster that began with one node and grew to three. The first node
/// loses its disk and is started as it was started first, which begins
/// another cluster. Returns the trace and the first violation.
fn only_founder(seed: u64, alone: Micros) -> (Vec<String>, Option<Violation>) {
    let settings = Config {
        record_trace: true,
        ..quiet(seed, 1, connected(Fault::None))
    };
    let mut cluster = Cluster::new(seed, settings, quiet_duties());
    let result = (|| {
        cluster.world.run_for(2 * SECOND)?;
        for _ in 0..2 {
            let new = cluster.add()?;
            cluster.world.run_for(SECOND)?;
            cluster.promote(new)?;
        }
        let all = |world: &World<ShardNode>| {
            (0..3).all(|node| world.node(node).is_some_and(ShardNode::caught_up))
        };
        assert!(cluster.until(20 * SECOND, all)?, "seed {seed}");
        cluster.operator.wipe(&mut cluster.world, 0);
        cluster.world.run_for(5 * SECOND)?;
        cluster.leader()?;
        if alone > 0 {
            cluster.world.isolate(0);
        }
        cluster.world.enlist(0, false)?;
        cluster.world.run_for(alone)?;
        cluster.world.heal();
        cluster.world.run_for(3 * SECOND)?;
        assert!(!cluster.world.is_up(0), "seed {seed}: the node is up");
        // The others have gone on.
        cluster.leader()?;
        Ok(())
    })();
    (cluster.world.trace().to_vec(), result.err())
}

/// It stops with a message as soon as it meets a node that counts it as a
/// member of the cluster that exists, before it has answered anything.
#[test]
fn the_only_founder_of_a_grown_cluster_that_comes_back_as_such_stops() {
    for seed in 0..4 {
        let (trace, violation) = only_founder(seed, 0);
        assert!(violation.is_none(), "seed {seed}: {violation:?}");
        let said = |line: &String| {
            line.contains(" exit: ") && line.contains("counts it as a member of the cluster")
        };
        assert!(trace.iter().any(said), "seed {seed}");
    }
}

/// What stays open: while it meets nobody it is a cluster of its own, and
/// answers. The checks say so.
#[test]
fn the_only_founder_of_a_grown_cluster_that_is_alone_serves_another_cluster() {
    for seed in 0..4 {
        let (_, violation) = only_founder(seed, 5 * SECOND);
        let violation = violation.expect("the node has begun another cluster");
        let kinds = [
            Kind::ElectionSafety,
            Kind::LogMatching,
            Kind::LeaderCompleteness,
            Kind::CommitSafety,
            Kind::StateMachineSafety,
            Kind::Members,
        ];
        assert!(kinds.contains(&violation.kind), "seed {seed}: {violation}");
    }
}

// ---- a node that comes back empty: who the members are ----

/// A cluster of three nodes, or one that began before there were marks.
fn three(seed: u64, unmarked: bool) -> Cluster {
    let node = ShardNodeConfig {
        unmarked,
        ..connected(Fault::None)
    };
    three_of(seed, node)
}

fn three_of(seed: u64, node: ShardNodeConfig) -> Cluster {
    let settings = Config {
        record_trace: true,
        ..quiet(seed, 3, node)
    };
    Cluster::new(seed, settings, quiet_duties())
}

fn all_caught_up(world: &World<ShardNode>, nodes: std::ops::Range<NodeId>) -> bool {
    nodes
        .into_iter()
        .all(|node| world.node(node).is_some_and(ShardNode::caught_up))
}

/// What a node said when it ended by itself.
fn last_words(cluster: &Cluster, node: NodeId) -> String {
    let of = format!("n{node} exit: ");
    let trace = cluster.world.trace();
    let said = trace.iter().rev().find(|line| line.contains(&of));
    said.cloned().unwrap_or_default()
}

/// The members of a new cluster have never changed: no entry and no
/// snapshot says who they are. A node that lost its disk has them from its
/// own list, which the others confirm, and catches up from the log alone.
#[test]
fn a_founder_that_comes_back_to_members_that_never_changed_catches_up() {
    for seed in 0..12 {
        let mut cluster = three(seed, seed % 2 == 1);
        let result = (|| {
            cluster.world.run_for(3 * SECOND)?;
            assert!(
                cluster.until(20 * SECOND, |world| all_caught_up(world, 0..3))?,
                "seed {seed}"
            );
            // Another leader than the one that counted on the node.
            let old = cluster.leader()?;
            let lost = (old + 1) % 3;
            cluster.operator.wipe(&mut cluster.world, lost);
            cluster.world.crash(old, Crash::Process);
            cluster.world.run_for(SECOND)?;
            cluster.world.enlist(lost, false)?;
            cluster.world.restart(old)?;
            assert!(
                cluster.until(20 * SECOND, |world| world
                    .node(lost)
                    .is_some_and(ShardNode::caught_up))?,
                "seed {seed}: {}",
                last_words(&cluster, lost)
            );
            let up = cluster.world.node(lost).expect("up");
            // After no change: the table says of how many it is made.
            assert_eq!(up.members_of(0), &crate::sim::shards::founding(3));
            assert_eq!(up.group_of(0).log().first_index(), 1, "seed {seed}");
            cluster.rest([0; 4])
        })();
        result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
    }
}

/// A cluster that began with one node and has the voters 1 to 5; the first
/// node is gone. Node 4 loses its disk, a leader is elected that has
/// counted nothing of it, and it is started with the list `peers`. Then it
/// and node 5 are cut off from the others.
fn moved(seed: u64, unmarked: bool, peers: &[u64]) -> (Cluster, Result<bool, Violation>) {
    let node = ShardNodeConfig {
        unmarked,
        ..connected(Fault::None)
    };
    let settings = Config {
        record_trace: true,
        ..quiet(seed, 1, node)
    };
    let mut cluster = Cluster::new(seed, settings, quiet_duties());
    let result = (|| {
        cluster.world.run_for(2 * SECOND)?;
        for _ in 0..5 {
            let new = cluster.add()?;
            cluster.world.run_for(SECOND)?;
            cluster.promote(new)?;
        }
        cluster.remove(0)?;
        cluster.world.run_for(2 * SECOND)?;
        cluster.world.dismiss(0);
        assert!(cluster.until(20 * SECOND, |world| all_caught_up(world, 1..6))?);
        cluster.operator.wipe(&mut cluster.world, 4);
        let leader = cluster.leader()?;
        cluster.world.crash(leader, Crash::Process);
        cluster.world.run_for(3 * SECOND)?;
        cluster.world.restart(leader)?;
        cluster.leader()?;
        cluster.world.enlist_among(4, peers.to_vec())?;
        let back = cluster.until(20 * SECOND, |world| {
            world.node(4).is_none_or(ShardNode::caught_up)
        })?;
        assert!(back, "seed {seed}: node 4 neither stopped nor caught up");
        let stays = cluster.world.is_up(4);
        if stays {
            let members = |node| cluster.world.node(node).map(|up| up.members_of(0));
            assert_eq!(members(4), members(1), "seed {seed}");
        }
        for one in [4, 5] {
            for other in [1, 2, 3] {
                cluster.world.block(one, other);
                cluster.world.block(other, one);
            }
        }
        cluster.world.run_for(10 * SECOND)?;
        cluster.world.heal();
        cluster.world.run_for(10 * SECOND)?;
        Ok(stays)
    })();
    (cluster, result)
}

/// With a mark the nodes that joined can name the founder as well.
#[test]
fn a_node_back_with_other_first_nodes_than_the_cluster_had_stops() {
    for (seed, peers) in [
        (0, &[5, 6][..]),
        (1, &[5, 6]),
        (2, &[2, 3, 4, 5, 6]),
        (3, &[3, 5]),
    ] {
        let (cluster, result) = moved(seed, false, peers);
        let stays = result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        let said = last_words(&cluster, 4);
        assert!(!stays, "seed {seed}");
        assert!(
            said.contains("[1]") && said.contains(&format!("{peers:?}")),
            "{said}"
        );
    }
}

/// Without a mark none of them can, and the founder is gone. The list of
/// the node counts for nothing: it has no members until the log names them,
/// and makes no group of its own with the one other node in its list.
#[test]
fn a_node_back_with_some_peers_makes_no_group_of_its_own() {
    for (seed, peers) in [
        (0, &[5, 6][..]),
        (1, &[5, 6]),
        (2, &[2, 3, 4, 5, 6]),
        (3, &[5, 6]),
    ] {
        let (_, result) = moved(seed, true, peers);
        let stays = result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        assert!(stays, "seed {seed}");
    }
}

/// A voter loses its disk and is told of the cluster by a node that joined,
/// which cannot name the first members. It begins without members and gets
/// the log from its first entry, which is long enough for a snapshot before
/// it comes to the first change of the members.
#[test]
fn a_node_back_without_members_takes_its_first_snapshot_when_it_has_them() {
    let mut long = 0;
    for seed in 0..8 {
        let node = ShardNodeConfig {
            unmarked: true,
            snapshot_bytes: 300,
            keep_bytes: 1 << 30,
            apply_entries: 1,
            ..connected(Fault::None)
        };
        let mut cluster = three_of(seed, node);
        let result = (|| {
            cluster.world.run_for(4 * SECOND)?;
            let joined = cluster.add()?;
            cluster.promote(joined)?;
            assert!(cluster.until(20 * SECOND, |world| all_caught_up(world, 0..4))?);
            // Another leader than one that counted on the node.
            let old = cluster.leader()?;
            let lost = (0..3).find(|node| *node != old).expect("three nodes");
            cluster.operator.wipe(&mut cluster.world, lost);
            cluster.world.crash(old, Crash::Process);
            cluster.world.run_for(3 * SECOND)?;
            cluster.world.restart(old)?;
            cluster.leader()?;
            let others: Vec<NodeId> = (0..3).filter(|node| *node != lost).collect();
            for &other in &others {
                cluster.world.block(lost, other);
                cluster.world.block(other, lost);
            }
            cluster.world.enlist_among(lost, vec![1, 2, 3])?;
            let met = |world: &World<ShardNode>| {
                founding_record(world.disk(lost)).is_some_and(|record| record.mark().is_some())
            };
            assert!(cluster.until(20 * SECOND, met)?, "seed {seed}");
            cluster.world.heal();
            let seen = cluster.until(5 * SECOND, |world| {
                world
                    .node(lost)
                    .is_some_and(ShardNode::long_without_members)
            })?;
            long += u32::from(seen);
            let taken = |world: &World<ShardNode>| {
                world.node(lost).is_none_or(|up| {
                    up.snapshot_members_of(0) == world.node(joined).map(|up| up.members_of(0))
                })
            };
            assert!(cluster.until(20 * SECOND, taken)?, "seed {seed}");
            Ok(())
        })();
        result.unwrap_or_else(|violation: Violation| panic!("seed {seed}: {violation}"));
    }
    assert!(long >= 3, "{long} nodes had a long log and no members");
}

/// A cluster without a mark has nodes that can name the founders and one
/// that joined and cannot, which is the first that the node meets when it
/// is back. It goes on in either case. When it meets the others it stops
/// if its list was wrong.
#[test]
fn a_node_back_that_meets_one_that_joined_first_goes_by_no_list() {
    for seed in 0..8 {
        let right = seed % 2 == 0;
        let mut cluster = three(seed, true);
        let result = (|| {
            cluster.world.run_for(2 * SECOND)?;
            let joined = cluster.add()?;
            cluster.promote(joined)?;
            assert!(cluster.until(20 * SECOND, |world| all_caught_up(world, 0..4))?);
            cluster.operator.wipe(&mut cluster.world, 2);
            cluster.world.run_for(3 * SECOND)?;
            for other in [0, 1] {
                cluster.world.block(2, other);
                cluster.world.block(other, 2);
            }
            let peers = if right { vec![1, 2, 3] } else { vec![3, 4] };
            cluster.world.enlist_among(2, peers)?;
            let met = |world: &World<ShardNode>| {
                founding_record(world.disk(2)).is_some_and(|record| record.mark().is_some())
            };
            assert!(cluster.until(20 * SECOND, met)?, "seed {seed}");
            cluster.world.run_for(SECOND / 10)?;
            if let Some(up) = cluster.world.node(2) {
                let (members, others) = (up.members_of(0), cluster.world.node(3));
                let none = members.is_empty() && !up.caught_up();
                assert!(none || Some(members) == others.map(|up| up.members_of(0)));
            }
            cluster.world.heal();
            cluster.world.run_for(5 * SECOND)?;
            Ok(())
        })();
        result.unwrap_or_else(|violation: Violation| panic!("seed {seed}: {violation}"));
        let said = last_words(&cluster, 2);
        let counted = said.contains("acknowledged");
        assert!(
            counted || cluster.world.is_up(2) == right,
            "seed {seed}: {said}"
        );
        if !right && !counted {
            assert!(
                said.contains("[1, 2, 3]") && said.contains("[3, 4]"),
                "{said}"
            );
        }
    }
}
