//! Clusters whose members change under the simulation: nodes in reserve
//! are added, promoted and removed, disks are lost, and the node that
//! drives a change goes down in the middle of it.
//!
//! Every run is checked as the runs of the other presets are, in every
//! shard, and by [`MemberChecks`] for what the members are; at the end the
//! cluster has to come to rest with one set of members, one node that
//! leads every shard, and a history of its clients that one store could
//! have given.
//!
//! The default run tries every preset on a few seeds. The long run is
//! ignored by default:
//!
//! ```sh
//! SIM_SEEDS=0..1000 cargo test -p shardcoredb-replication --release -- --ignored member_changes_many --nocapture
//! SIM_PRESET=members-chaos SIM_SEEDS=0..1000 cargo test -p shardcoredb-replication --release -- --ignored member_changes_many --nocapture
//! SIM_PRESET=members-chaos SIM_SEED=17 cargo test -p shardcoredb-replication -- --ignored member_changes_one --nocapture
//! ```

use super::*;
use crate::members::{MemberChange, MemberTable};
use crate::sim::members::{Duties, MemberChecks, MembersSeen, Operated, Operator};

/// Nodes in reserve.
const SPARES: usize = 8;
/// How long the changes of a run of the two presets with an operator of
/// its own last.
const CHANGES: Micros = 20 * SECOND;
/// How long a change is given to be made.
const PATIENCE: Micros = 60 * SECOND;

/// What a run that violated nothing did.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct MemberTally {
    tally: Tally,
    operated: Operated,
    seen: MembersSeen,
    /// What the nodes that were up at the end counted of the members.
    changes_followed: u64,
    removed_answered: u64,
    knocks: u64,
    waits_begun: u64,
    /// Voters and learners at the end, added up over the runs.
    voters: u64,
    learners: u64,
    /// How often a script got to the moment it is about.
    hits: u64,
}

impl MemberTally {
    fn add(&mut self, other: MemberTally) {
        self.tally.add(other.tally);
        self.operated.add(other.operated);
        self.seen.epoch += other.seen.epoch;
        self.seen.led_behind += other.seen.led_behind;
        self.seen.changes_cut += other.seen.changes_cut;
        self.seen.told_removed += other.seen.told_removed;
        self.seen.caught_up_again += other.seen.caught_up_again;
        self.changes_followed += other.changes_followed;
        self.removed_answered += other.removed_answered;
        self.knocks += other.knocks;
        self.waits_begun += other.waits_begun;
        self.voters += other.voters;
        self.learners += other.learners;
        self.hits += other.hits;
    }
}

/// A cluster with nodes in reserve, its checks, and its operator.
pub(super) struct Cluster {
    pub(super) world: World<ShardNode>,
    shards: Rc<RefCell<ShardCheckers>>,
    members: Rc<RefCell<MemberChecks>>,
    pub(super) operator: Operator,
    count: u32,
    hits: u64,
}

impl Cluster {
    pub(super) fn new(seed: u64, settings: Settings, duties: Duties) -> Self {
        let settings = Config {
            spares: SPARES,
            // For `member_changes_one`.
            record_trace: settings.record_trace || std::env::var_os("SIM_TRACE").is_some(),
            ..settings
        };
        let count = settings.node.shards;
        let sound = matches!(settings.node.fault, Fault::None);
        let mut world: World<ShardNode> = World::new(seed, settings);
        let shards = Rc::new(RefCell::new(ShardCheckers::new(world.nodes(), count)));
        let members = Rc::new(RefCell::new(MemberChecks::new(world.nodes(), count)));
        let (logs, tables) = (Rc::clone(&shards), Rc::clone(&members));
        let mut votes = votes::Votes::new(world.nodes(), count);
        world.watch(move |world| {
            logs.borrow_mut().observe(world)?;
            tables.borrow_mut().observe(world)?;
            if sound {
                votes.observe(world)?;
            }
            Ok(())
        });
        let operator = Operator::new(seed, &world, duties);
        Self {
            world,
            shards,
            members,
            operator,
            count,
            hits: 0,
        }
    }

    /// The faults and the changes of a run with an operator that acts by
    /// itself.
    fn changes(&mut self, span: Micros) -> Result<[u64; 4], Violation> {
        let mut down_at = [0; 4];
        let mut working = vec![[false; 4]; self.world.nodes()];
        let end = self.world.now() + span;
        while self.world.now() < end {
            let until = (self.world.now() + SECOND / 50).min(end);
            self.operator.run(&mut self.world, until)?;
            for (node, was) in working.iter_mut().enumerate() {
                match self.world.node(node) {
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

    /// The node that leads every shard, once there is one.
    pub(super) fn leader(&mut self) -> Result<NodeId, Violation> {
        let end = self.world.now() + PATIENCE;
        loop {
            let shards = self.count;
            let all = (0..self.world.nodes()).find(|&node| {
                self.world
                    .node(node)
                    .is_some_and(|up| up.shards_led() == shards && up.group_of(0).serving())
            });
            if let Some(leader) = all {
                return Ok(leader);
            }
            if self.world.now() >= end {
                return Err(not_converged("no node leads every shard".to_owned()));
            }
            self.world.run_for(SECOND / 20)?;
        }
    }

    /// Asks for a change until it is reported as done.
    fn ensure(&mut self, change: MemberChange) -> Result<(), Violation> {
        let slow = self
            .operator
            .ensure(&mut self.world, change, PATIENCE / 3)
            .err();
        match slow {
            None => Ok(()),
            // An operator whose change is not made looks after the
            // cluster: the faults of a run may have left too few nodes up
            // for longer than that. It starts the nodes that are down and
            // mends the links, and the faults go on.
            Some(slow) if slow.kind == Kind::NotConverged => {
                self.world.heal();
                for node in 0..self.world.nodes() {
                    self.world.restart(node)?;
                }
                self.operator.finish(&mut self.world, PATIENCE)
            }
            Some(violation) => Err(violation),
        }
    }

    /// Adds the next node in reserve as a learner, on its own machine,
    /// and starts it.
    pub(super) fn add(&mut self) -> Result<NodeId, Violation> {
        self.add_on(None)
    }

    /// Adds the next node in reserve on the machine of `machine`, a node
    /// that is no member any more.
    fn add_on(&mut self, machine: Option<NodeId>) -> Result<NodeId, Violation> {
        let node = self.operator.next_spare(&mut self.world, false)?;
        let node = node.expect("a node in reserve");
        self.ensure(MemberChange::Add {
            id: node as u64 + 1,
            address: address(machine.unwrap_or(node)),
        })?;
        Ok(node)
    }

    pub(super) fn promote(&mut self, node: NodeId) -> Result<(), Violation> {
        self.ensure(MemberChange::Promote {
            id: node as u64 + 1,
        })
    }

    pub(super) fn remove(&mut self, node: NodeId) -> Result<(), Violation> {
        self.ensure(MemberChange::Remove {
            id: node as u64 + 1,
        })
    }

    /// Runs until `done`, one event at a time, for at most `span`.
    /// Returns whether it got there.
    pub(super) fn until(
        &mut self,
        span: Micros,
        done: impl Fn(&World<ShardNode>) -> bool,
    ) -> Result<bool, Violation> {
        let end = self.world.now() + span;
        while !done(&self.world) {
            if self.world.now() >= end || !self.world.step()? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The members of shard 0 on a node.
    fn members_on(world: &World<ShardNode>, node: NodeId) -> Option<&MemberTable> {
        world.node(node).map(|up| up.members_of(0))
    }

    /// The end of a run: the faults stop, the operator ends what it has
    /// begun, and the cluster has to come to rest with one set of
    /// members; then the last reads and the history of the clients.
    pub(super) fn rest(&mut self, down_at: [u64; 4]) -> Result<MemberTally, Violation> {
        let before = counters(&self.world);
        let unsaid = unsaid(self.world.node_config());
        self.world.quiesce(10 * SECOND + 2 * unsaid)?;
        self.operator.heal(&mut self.world, PATIENCE)?;
        let mut left = 30 * SECOND;
        loop {
            // A removed node that was never told is stopped, once the
            // members that stay have the removal.
            self.operator.retire(&mut self.world);
            let rest = self.at_rest();
            if rest.is_ok() {
                break;
            }
            if left == 0 {
                return rest.map(|()| MemberTally::default());
            }
            self.world.run_for(SECOND / 10)?;
            left -= SECOND / 10;
        }
        let tally = conclude(&mut self.world, before, down_at)?;
        // The reads at the end have not changed the members. An entry
        // that carries the time may be on its way.
        let mut left = 5 * SECOND;
        while let Err(violation) = self.at_rest() {
            if left == 0 {
                return Err(violation);
            }
            self.world.run_for(SECOND / 10)?;
            left -= SECOND / 10;
        }
        let after = counters(&self.world);
        let members = self.members.borrow();
        let table = members.members().expect("members");
        if table != self.operator.known() {
            return Err(Violation::new(
                Kind::Members,
                format!(
                    "the cluster has the members ({table}) and the operator was told ({})",
                    self.operator.known()
                ),
            ));
        }
        Ok(MemberTally {
            tally,
            operated: self.operator.done(),
            seen: members.seen(),
            changes_followed: after.shards.changes_followed,
            removed_answered: after.removed_answered.max(before.removed_answered),
            knocks: after.knocks.max(before.knocks),
            waits_begun: after.waits_begun.max(before.waits_begun),
            voters: table.voters().len() as u64,
            learners: table.learners().len() as u64,
            hits: self.hits,
        })
    }

    fn at_rest(&self) -> Result<(), Violation> {
        let members = self.members.borrow();
        members.at_rest(&self.world)?;
        let nodes = members.member_nodes();
        self.shards.borrow().converged_among(&self.world, &nodes)?;
        self.world.check_converged_among(&nodes)
    }
}

/// The settings of the nodes of a run with changing members: as
/// [`node_of`] draws them, with one to four shards, and a removed node
/// that ends at once, after a few ticks, or after a few seconds. The
/// threads of the shards are kept from running a quarter as often as
/// there: a change of the members that a script asks for has to get
/// through in the time the script gives it.
fn member_node(seed: u64) -> ShardNodeConfig {
    let shards = [2, 1, 3, 4][(seed % 4) as usize];
    let node = node_of(seed);
    ShardNodeConfig {
        shards,
        stall_permille: node.stall_permille / 4,
        checked_shard: (seed / 4 % u64::from(shards)) as u32,
        leave_ticks: [0, 3, 0, 30][(seed / 2 % 4) as usize],
        wait_permille: [0, 400][(seed / 3 % 2) as usize],
        ..node
    }
}

/// How a script takes a node of [`member_node`] down: without power if
/// that is `wanted`, unless the node acknowledges entries before they are
/// synced. Such a node comes back without entries it had acknowledged,
/// and what the group then does is not what these runs are about.
fn crash_of(seed: u64, wanted: bool) -> Crash {
    if wanted && !member_node(seed).lazy_sync {
        Crash::Power
    } else {
        Crash::Process
    }
}

type Run = (Cluster, Result<MemberTally, Violation>);

/// Runs a script on a cluster and lets the cluster come to rest.
pub(super) fn scripted(
    seed: u64,
    settings: Settings,
    script: impl FnOnce(&mut Cluster) -> Result<(), Violation>,
) -> Run {
    let quiet = Duties {
        removals: false,
        wipes: false,
        returns: false,
        mistakes: false,
        ..Duties::default()
    };
    let mut cluster = Cluster::new(seed, settings, quiet);
    let result = script(&mut cluster).and_then(|()| cluster.rest([0; 4]));
    (cluster, result)
}

/// Add, promote and remove in a loop, with clients and no faults: every
/// step has to be made, and a machine that lost its disk comes back
/// under a new id, and under the old one to be refused.
fn calm(seed: u64) -> Run {
    let settings = quiet(seed, nodes_of(seed), member_node(seed));
    let duties = Duties {
        interval: (200_000, 1_200_000),
        ..Duties::default()
    };
    let mut cluster = Cluster::new(seed, settings, duties);
    let result = cluster
        .changes(CHANGES)
        .and_then(|down_at| cluster.rest(down_at));
    (cluster, result)
}

/// The same under every fault at once: crashes, power losses that take
/// what a node had not synced, partitions, stalls and clocks, on disks
/// that are slow to sync, so that a node often goes down with entries,
/// changes of the members among them, written and not synced.
///
/// A machine does not come back under the id it lost here. With links cut
/// and nodes stalled, a node that was removed and has not been told can
/// still be up, and to such a node an empty node under an id of its
/// members is a member that agrees to everything. Ids are not used again
/// so that this cannot happen; the cluster can refuse the id only where a
/// member is there to answer.
fn chaos_members(seed: u64) -> Run {
    let mut settings = settings_of(CHAOS, seed);
    settings.node = ShardNodeConfig {
        lazy_sync: false,
        ..member_node(seed)
    };
    settings.disk = DiskConfig {
        sync_latency: [(2_000, 20_000), (20_000, 300_000)][(seed / 3 % 2) as usize],
        ..DiskConfig::default()
    };
    if let Some(nemesis) = &mut settings.nemesis {
        nemesis.power_loss = true;
    }
    let duties = Duties {
        returns: false,
        ..Duties::default()
    };
    let mut cluster = Cluster::new(seed, settings, duties);
    let result = cluster
        .changes(CHANGES)
        .and_then(|down_at| cluster.rest(down_at));
    (cluster, result)
}

/// The node that drives a change goes down when `k` of its shards have
/// made it, for `k` from none to all, and another node has to finish.
fn partial(seed: u64) -> Run {
    let node = ShardNodeConfig {
        shards: 4,
        checked_shard: (seed / 5 % 4) as u32,
        ..member_node(seed)
    };
    let settings = quiet(seed, 3, node);
    scripted(seed, settings, |cluster| {
        let mut rng = Rng::new(seed ^ 0x7061_7274);
        let mut cut = |cluster: &mut Cluster, change: MemberChange| {
            let k = rng.below(6) as u32;
            let power = rng.chance(500);
            let back_first = rng.chance(500);
            let leader = cluster.leader()?;
            let before = cluster.operator.known().epoch();
            let made = |world: &World<ShardNode>| {
                let Some(up) = world.node(leader) else {
                    return 5;
                };
                (0..4)
                    .filter(|shard| up.members_of(*shard).epoch() > before)
                    .count() as u32
            };
            let world = &mut cluster.world;
            cluster.operator.begin(world, change)?;
            // None: the change is in the log of shard 0, at most.
            let end = world.now() + 10 * SECOND;
            while made(world) < k.min(4) && world.now() < end {
                world.step()?;
            }
            cluster.hits += u64::from(made(world) == k.min(4));
            cluster.world.crash(leader, crash_of(seed, power));
            if back_first {
                cluster.world.restart(leader)?;
            }
            cluster.operator.finish(&mut cluster.world, PATIENCE)?;
            cluster.world.restart(leader)
        };
        let spare = cluster
            .operator
            .next_spare(&mut cluster.world, seed.is_multiple_of(2))?;
        let spare = spare.expect("a node in reserve");
        let id = spare as u64 + 1;
        cut(
            cluster,
            MemberChange::Add {
                id,
                address: address(spare),
            },
        )?;
        cut(cluster, MemberChange::Promote { id })?;
        // One of the nodes the cluster began with goes: sometimes the
        // one that leads.
        let leader = cluster.leader()?;
        let other = (leader + 1 + (seed % 2) as usize) % 3;
        let gone = if seed.is_multiple_of(3) {
            leader
        } else {
            other
        };
        cut(
            cluster,
            MemberChange::Remove {
                id: gone as u64 + 1,
            },
        )
    })
}

/// The node that leads every shard is removed; then a node is removed
/// while it leads shard 0 and not every other shard.
fn leader(seed: u64) -> Run {
    let shards = [2, 3, 4][(seed % 3) as usize];
    let node = ShardNodeConfig {
        shards,
        checked_shard: (seed / 3 % u64::from(shards)) as u32,
        ..member_node(seed)
    };
    let settings = quiet(seed, [3, 5, 4][(seed / 3 % 3) as usize], node);
    scripted(seed, settings, |cluster| {
        cluster.world.run_for(2 * SECOND)?;
        // A fourth voter, so that two can go.
        let fourth = cluster.add()?;
        cluster.promote(fourth)?;
        let first = cluster.leader()?;
        cluster.remove(first)?;
        // It ends by itself.
        let ended = cluster.until(10 * SECOND, |world| !world.is_up(first))?;
        if !ended {
            return Err(not_converged(format!(
                "node {first} led, was removed and is up"
            )));
        }

        // The next leader goes down; whoever takes shard 0 first leads
        // it alone for a moment.
        let second = cluster.leader()?;
        cluster.world.crash(second, Crash::Process);
        let split = |world: &World<ShardNode>| {
            Operator::leader(world).is_some_and(|node| {
                world
                    .node(node)
                    .is_some_and(|up| up.shards_led() < shards && up.group_of(0).serving())
            })
        };
        let seen = cluster.until(20 * SECOND, split)?;
        cluster.world.restart(second)?;
        let anchor = Operator::leader(&cluster.world);
        let Some(anchor) = anchor.filter(|_| seen) else {
            return Ok(());
        };
        let before = cluster.world.node(anchor).map(ShardNode::shards_led);
        cluster.operator.begin(
            &mut cluster.world,
            MemberChange::Remove {
                id: anchor as u64 + 1,
            },
        )?;
        // It was taken by a node that led shard 0 and not every shard.
        let taken = cluster.operator.pending().is_some()
            && Cluster::members_on(&cluster.world, anchor)
                .is_none_or(|table| table.epoch() == cluster.operator.known().epoch());
        cluster.hits += u64::from(taken && before.is_some_and(|led| led < shards));
        cluster.operator.finish(&mut cluster.world, PATIENCE)
    })
}

/// A learner that has to be sent a snapshot: by itself, with the leader
/// going down while it is sent, with the learner going down while it
/// takes it, and with the learner removed in the middle.
fn snapshot(seed: u64) -> Run {
    let node = ShardNodeConfig {
        snapshot_bytes: [300, 700][(seed / 4 % 2) as usize],
        keep_bytes: 0,
        snapshot_chunk_bytes: [64, 256][(seed / 8 % 2) as usize],
        ..member_node(seed)
    };
    let settings = Config {
        disk: DiskConfig {
            sync_latency: (5_000, 150_000),
            ..DiskConfig::default()
        },
        ..quiet(seed, 3, node)
    };
    scripted(seed, settings, |cluster| {
        // Until the log of a shard no longer begins at its first entry.
        let cut = |world: &World<ShardNode>| {
            Operator::leader(world).is_some_and(|leader| {
                let up = world.node(leader).expect("a leader is up");
                (0..node.shards).any(|shard| up.group_of(shard).log().first_index() > 1)
            })
        };
        if !cluster.until(30 * SECOND, cut)? {
            return Err(not_converged("no log was cut".to_owned()));
        }
        let learner = cluster.add()?;
        let taking = |world: &World<ShardNode>| {
            world.node(learner).is_some_and(|up| {
                let work = up.snapshot_work();
                work[2] || work[3]
            })
        };
        let seen = cluster.until(20 * SECOND, taking)?;
        cluster.hits += u64::from(seen);
        let crash = crash_of(seed, seed % 2 == 1);
        match seed % 4 {
            1 => {
                let leader = cluster.leader()?;
                cluster.world.crash(leader, crash);
                cluster.world.run_for(3 * SECOND)?;
                cluster.world.restart(leader)?;
            }
            2 => {
                cluster.world.crash(learner, crash);
                cluster.world.run_for(SECOND)?;
                cluster.world.restart(learner)?;
            }
            3 => {
                cluster.remove(learner)?;
                // It was told nothing but the snapshot it was taking,
                // and still finds out and ends.
                let world = &mut cluster.world;
                let end = world.now() + 20 * SECOND;
                while world.is_up(learner) {
                    if world.now() >= end {
                        return Err(not_converged(format!(
                            "node {learner} was removed while it joined and is up"
                        )));
                    }
                    world.run_for(SECOND / 10)?;
                }
                return Ok(());
            }
            _ => {}
        }
        cluster.promote(learner)
    })
}

/// A learner that gets the log from its first entry, although every node
/// takes snapshots all the time: the others keep what is before them in
/// memory. The learner's own log is long enough for a snapshot before it
/// has applied the entry that adds it, which is the first that names the
/// members. There it goes on by itself, or goes down, or the leader does.
fn joins_long(seed: u64) -> Run {
    let node = ShardNodeConfig {
        snapshot_bytes: [300, 700][(seed / 4 % 2) as usize],
        keep_bytes: 1 << 30,
        apply_entries: [1, 2, 3][(seed % 3) as usize],
        ..member_node(seed)
    };
    scripted(seed, quiet(seed, 3, node), |cluster| {
        cluster.world.run_for(5 * SECOND)?;
        let learner = cluster.add()?;
        let long = |world: &World<ShardNode>| {
            world
                .node(learner)
                .is_some_and(ShardNode::long_without_members)
        };
        let seen = cluster.until(5 * SECOND, long)?;
        cluster.hits += u64::from(seen);
        let down = match seed % 4 {
            1 => Some(cluster.leader()?),
            2 | 3 => Some(learner),
            _ => None,
        };
        if let Some(down) = down {
            cluster.world.crash(down, crash_of(seed, seed % 4 == 3));
            cluster.world.run_for(SECOND)?;
            cluster.world.restart(down)?;
        }
        cluster.promote(learner)?;
        // It takes snapshots like every other node from then on.
        let taken = |world: &World<ShardNode>| {
            world.node(learner).is_some_and(|up| {
                (0..node.shards).all(|shard| up.snapshot_members_of(shard).is_some())
            })
        };
        if !cluster.until(20 * SECOND + unsaid(&node), taken)? {
            return Err(not_converged(format!(
                "node {learner} has members and a shard without a snapshot"
            )));
        }
        Ok(())
    })
}

/// The faults of a run in which a node loses its disk: crashes and cut
/// links.
fn lost_disk_settings(seed: u64, nodes: usize) -> Settings {
    Config {
        nemesis: Some(Nemesis {
            crashes: true,
            power_loss: !member_node(seed).lazy_sync,
            partitions: true,
            interval: (500_000, 3_000_000),
            // With the node that lost its disk, of four nodes two would
            // be left: the faults take one more at most.
            ..only(Nemesis::all((nodes - 1) / 2))
        }),
        ..quiet(seed, nodes, member_node(seed))
    }
}

/// A node loses its disk under crashes and cut links: it is removed, the
/// machine comes back under a new id, as a learner, and is promoted. In
/// half of the runs the machine is first started under the id it had,
/// at once, while that id is a member: as a node that joins, or as one of
/// those the cluster began with. Nobody waits for anything, and nobody
/// keeps the machine from starting again when it has ended.
fn lost_disk(seed: u64) -> Run {
    loses(seed, |cluster, victim| {
        cluster.operator.wipe(&mut cluster.world, victim);
        if seed.is_multiple_of(2) {
            cluster.world.enlist(victim, seed.is_multiple_of(4))?;
            cluster.hits += 1;
        }
        Ok(())
    })
}

/// A node loses the log and the snapshots of one of its shards, and nothing
/// else, and is started again and again by whoever starts nodes: it ends
/// each time, until it is replaced.
fn lost_shard(seed: u64) -> Run {
    let shard = (seed / 2) as u32 % member_node(seed).shards;
    loses(seed, |cluster, victim| {
        (cluster.operator).lose_shard(&mut cluster.world, victim, shard);
        cluster.hits += 1;
        cluster.world.restart(victim)
    })
}

/// What [`lost_disk`] and [`lost_shard`] have in common: `lose` has a node
/// lose what it loses, and perhaps starts it again.
fn loses(seed: u64, lose: impl FnOnce(&mut Cluster, NodeId) -> Result<(), Violation>) -> Run {
    let nodes = [3, 5, 4][(seed % 3) as usize];
    scripted(seed, lost_disk_settings(seed, nodes), |cluster| {
        cluster.world.run_for(3 * SECOND)?;
        let victim = (seed / 3 % nodes as u64) as NodeId;
        // A disk is lost that the cluster gets over: the cluster is
        // founded.
        let end = cluster.world.now() + PATIENCE;
        while !cluster.operator.can_lose(&cluster.world, victim) {
            if cluster.world.now() >= end {
                return Err(not_converged(format!(
                    "the nodes other than {victim} that vote are no majority"
                )));
            }
            cluster.world.heal();
            for node in 0..nodes {
                cluster.world.restart(node)?;
            }
            cluster.world.run_for(SECOND / 10)?;
        }
        lose(cluster, victim)?;
        cluster.world.run_for(SECOND)?;
        cluster.remove(victim)?;
        let new = cluster.add_on(Some(victim))?;
        cluster.world.run_for(2 * SECOND)?;
        cluster.promote(new)
    })
}

/// Machines lose their disks and come back at once under the ids they
/// had, as nodes that join or as nodes the cluster began with, while the
/// operator goes on adding, promoting and removing, under crashes and cut
/// links. Of the voters, those that have their disks, or have caught up
/// since they lost them, stay a majority.
fn returns(seed: u64) -> Run {
    let nodes = [3, 5, 4][(seed % 3) as usize];
    let duties = Duties {
        interval: (300_000, 1_500_000),
        at_once: true,
        mistakes: false,
        ..Duties::default()
    };
    let mut cluster = Cluster::new(seed, lost_disk_settings(seed, nodes), duties);
    let result = cluster
        .changes(CHANGES)
        .and_then(|down_at| cluster.rest(down_at));
    (cluster, result)
}

/// As [`returns`], in a cluster that was founded, or was begun before
/// there were marks: most machines that lost their disks are started with a
/// list of first nodes that is not the one the cluster began with. A node
/// of it that can name the founders stops such a machine, which is then
/// removed; told by one that cannot, it joins again. No node ever goes by
/// members that the cluster did not have.
fn peers(seed: u64) -> Run {
    let nodes = [3, 5, 4, 2][(seed / 2 % 4) as usize];
    let duties = Duties {
        interval: (300_000, 1_500_000),
        at_once: true,
        wrong_peers: true,
        mistakes: false,
        ..Duties::default()
    };
    let mut settings = lost_disk_settings(seed, nodes);
    settings.node.transport = Transport::Stream;
    settings.node.founding = true;
    settings.node.unmarked = !seed.is_multiple_of(4);
    let mut cluster = Cluster::new(seed, settings, duties);
    let result = cluster
        .changes(CHANGES)
        .and_then(|down_at| cluster.rest(down_at));
    (cluster, result)
}

/// Down to two voters and back. The third is removed while one of the
/// two that stay is cut off, and the node that drove the removal goes
/// down when the removal is committed: the cluster stops until it is
/// back, and loses nothing.
fn two(seed: u64) -> Run {
    let node = ShardNodeConfig {
        hold_permille: 600,
        apply_entries: 1,
        ..member_node(seed)
    };
    scripted(seed, quiet(seed, 3, node), |cluster| {
        cluster.world.run_for(2 * SECOND)?;
        // The cluster has to be founded before one of them is cut off.
        let all = |world: &World<ShardNode>| {
            (0..3).all(|node| world.node(node).is_some_and(ShardNode::caught_up))
        };
        if !cluster.until(PATIENCE, all)? {
            return Err(not_converged("the cluster is not founded".to_owned()));
        }
        let leader = cluster.leader()?;
        let (stays, goes) = ((leader + 1) % 3, (leader + 2) % 3);
        cluster.world.isolate(stays);
        let epoch = cluster.operator.known().epoch();
        cluster.operator.begin(
            &mut cluster.world,
            MemberChange::Remove {
                id: goes as u64 + 1,
            },
        )?;
        // The removal is committed on the node that leads, and applied or
        // not.
        let committed = |world: &World<ShardNode>| {
            world.node(leader).is_none_or(|up| {
                let group = up.group_of(0);
                let log = group.log();
                let open =
                    (up.applied_of(0) + 1..=group.commit_index()).any(|index| log.is_conf(index));
                open || up.members_of(0).epoch() > epoch
            })
        };
        cluster.until(10 * SECOND, committed)?;
        let applied =
            Cluster::members_on(&cluster.world, leader).is_some_and(|table| table.epoch() > epoch);
        cluster.hits += u64::from(!applied);
        cluster.world.crash(leader, crash_of(seed, seed % 2 == 1));
        cluster.world.heal();
        cluster.world.run_for(5 * SECOND)?;
        cluster.world.restart(leader)?;
        cluster.operator.finish(&mut cluster.world, PATIENCE)?;
        cluster.world.run_for(2 * SECOND)?;
        // And back to three.
        let third = cluster.add()?;
        cluster.promote(third)
    })
}

/// A cluster that begins with one node and grows, under crashes and cut
/// links, while disks are lost and the machines come back at once under
/// their ids, as [`returns`] has it. The first node comes back as one that
/// joins: started as the only founder again it would begin another cluster
/// (see `the_only_founder_of_a_grown_cluster_that_comes_back_as_such_stops`).
fn one(seed: u64) -> Run {
    let duties = Duties {
        interval: (200_000, 1_000_000),
        at_once: true,
        mistakes: false,
        ..Duties::default()
    };
    let mut cluster = Cluster::new(seed, lost_disk_settings(seed, 1), duties);
    let result = cluster
        .changes(CHANGES)
        .and_then(|down_at| cluster.rest(down_at));
    (cluster, result)
}

type MemberPreset = (&'static str, fn(u64) -> Run);

const MEMBER_PRESETS: [MemberPreset; 12] = [
    ("members-calm", calm),
    ("members-chaos", chaos_members),
    ("members-partial", partial),
    ("members-leader", leader),
    ("members-snapshot", snapshot),
    ("members-joins-long", joins_long),
    ("members-lost-disk", lost_disk),
    ("members-lost-shard", lost_shard),
    ("members-returns", returns),
    ("members-peers", peers),
    ("members-two", two),
    ("members-one", one),
];

fn member_sweep(preset: MemberPreset, seeds: std::ops::Range<u64>) -> MemberTally {
    let (name, run) = preset;
    let mut sum = MemberTally::default();
    for seed in seeds {
        match run(seed).1 {
            Ok(one) => sum.add(one),
            Err(violation) => panic!(
                "preset {name}, seed {seed}, {:?}: {violation}",
                member_node(seed)
            ),
        }
    }
    sum
}

#[test]
fn every_preset_of_changing_members_violates_nothing() {
    let mut all = MemberTally::default();
    for preset in MEMBER_PRESETS {
        let sum = member_sweep(preset, 0..3);
        println!("{}: {sum:?}", preset.0);
        all.add(sum);
    }
    let done = all.operated;
    assert!(done.added > 10 && done.promoted > 10, "{all:?}");
    assert!(done.removed > 10 && done.leaders_removed > 0, "{all:?}");
    assert!(done.wiped > 0 && done.replaced > 0, "{all:?}");
    assert!(all.changes_followed > 0 && all.hits > 5, "{all:?}");
}

#[test]
fn a_learner_with_a_long_log_and_no_members_yet_takes_no_snapshot() {
    let sum = member_sweep(("members-joins-long", joins_long), 0..12);
    assert!(sum.hits >= 6, "{sum:?}");
}

#[test]
fn a_calm_cluster_makes_every_change_it_is_asked_for() {
    let mut sum = MemberTally::default();
    for seed in 0..4 {
        let (cluster, result) = calm(seed);
        let one = result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        // Without faults, a client is refused only by a node that does
        // not lead, and no change takes long.
        assert!(one.seen.epoch >= 4, "seed {seed}: {one:?}");
        assert!(one.tally.done > 100, "seed {seed}: {one:?}");
        assert!(one.voters >= 2, "seed {seed}: {one:?}");
        assert!(cluster.operator.pending().is_none());
        sum.add(one);
    }
    let done = sum.operated;
    assert!(
        done.added > 8 && done.promoted > 4 && done.removed > 8,
        "{sum:?}"
    );
    assert!(
        done.leaders_removed > 0 && done.learners_removed > 0,
        "{sum:?}"
    );
    assert!(done.started_early > 0 && done.replaced > 0, "{sum:?}");
    // Commands that were sent twice and to the wrong node did nothing,
    // and what the members do not allow was refused.
    assert!(
        done.twice > 0 && done.not_leader > 0 && done.refused > 0,
        "{sum:?}"
    );
    // A machine that came back under the id it had lost ends by itself;
    // the preset of the lost disk is where every run has one.
    assert!(done.returned >= done.returns_refused, "{sum:?}");
}

fn member_presets_from_env() -> Vec<MemberPreset> {
    let name = std::env::var("SIM_PRESET").ok();
    let wanted = |preset: &MemberPreset| name.as_ref().is_none_or(|name| name == preset.0);
    MEMBER_PRESETS.into_iter().filter(wanted).collect()
}

#[test]
#[ignore = "long: every preset of changing members on hundreds of seeds; see the top of this file"]
fn member_changes_many() {
    let seeds = seeds_from_env();
    for preset in member_presets_from_env() {
        let start = std::time::Instant::now();
        let sum = member_sweep(preset, seeds.clone());
        println!(
            "{}: {} seeds, {sum:?} in {:?}",
            preset.0,
            seeds.end - seeds.start,
            start.elapsed()
        );
    }
}

#[test]
#[ignore = "runs the preset SIM_PRESET on the seed SIM_SEED and prints the end of the trace"]
fn member_changes_one() {
    let seed: u64 = std::env::var("SIM_SEED")
        .expect("SIM_SEED")
        .parse()
        .unwrap();
    let preset = member_presets_from_env();
    let [(name, run)] = preset.as_slice() else {
        panic!("SIM_PRESET names one preset");
    };
    let (cluster, result) = run(seed);
    // With SIM_TRACE=n, the last n lines of the trace.
    let lines = std::env::var("SIM_TRACE").map_or(0, |lines| lines.parse().expect("a number"));
    let trace = cluster.world.trace();
    for line in &trace[trace.len().saturating_sub(lines)..] {
        println!("{line}");
    }
    println!("{name}, seed {seed}: {:?}", member_node(seed));
    println!("{:?}", cluster.operator);
    for node in 0..cluster.world.nodes() {
        let Some(up) = cluster.world.node(node) else {
            continue;
        };
        for shard in 0..cluster.count {
            let group = up.group_of(shard);
            println!(
                "node {node} shard {shard}: {:?} term {} applied {} commit {} last {} \
                 removed {} caught up {} snapshot {:?} members ({})",
                group.role(),
                group.term(),
                up.applied_of(shard),
                group.commit_index(),
                group.log().last_index(),
                up.removed_of(shard),
                up.caught_up_in(shard),
                up.snapshot_work(),
                up.members_of(shard)
            );
        }
    }
    println!("{result:?}");
    result.unwrap();
}

// ---- what the checks catch ----

/// A node that hands shard 0 the next change while its other shards have
/// not made the one before leaves them two changes behind.
#[test]
fn a_change_handed_in_before_the_last_was_followed_is_caught() {
    let found = (0..20).find_map(|seed| {
        let node = ShardNodeConfig {
            shards: 4,
            fault: Fault::ChangeBeforeFollowed,
            ..ShardNodeConfig::default()
        };
        let duties = Duties {
            interval: (0, 20_000),
            wipes: false,
            returns: false,
            ..Duties::default()
        };
        let mut cluster = Cluster::new(seed, quiet(seed, 3, node), duties);
        let run = std::panic::AssertUnwindSafe(|| cluster.changes(CHANGES));
        match std::panic::catch_unwind(run) {
            Ok(Ok(_)) => None,
            Ok(Err(violation)) => Some((seed, violation)),
            Err(_) => Some((
                seed,
                Violation::new(Kind::Members, "a node gave up".to_owned()),
            )),
        }
    });
    let (seed, violation) = found.expect("the fault was not caught");
    println!("seed {seed}: {violation}");
    assert_eq!(violation.kind, Kind::Members, "{violation}");
}

/// A node that ends when shard 0 has removed it, and not when all its
/// shards have, takes its vote from the groups that have not made the
/// removal. With one more node down they cannot make it: here the node
/// that leads is removed from four voters while another is down, and the
/// two that are left are no majority of the four the other shards count.
#[test]
fn a_node_that_ends_before_all_its_shards_have_removed_it_stops_them() {
    let run = |fault: Fault| {
        let node = ShardNodeConfig {
            shards: 3,
            ..node(fault)
        };
        let (_, result) = scripted(1, quiet(1, 3, node), |cluster| {
            cluster.world.run_for(2 * SECOND)?;
            let new = cluster.add()?;
            cluster.promote(new)?;
            let leader = cluster.leader()?;
            let down = (leader + 1) % 3;
            cluster.world.crash(down, Crash::Process);
            // Not `remove`, which would start the node that is down.
            let id = leader as u64 + 1;
            let change = MemberChange::Remove { id };
            cluster
                .operator
                .ensure(&mut cluster.world, change, PATIENCE)?;
            cluster.world.restart(down)
        });
        result
    };
    let violation = run(Fault::LeaveBeforeFollowed).expect_err("the removal was made");
    assert_eq!(violation.kind, Kind::NotConverged, "{violation}");
    let tally = run(Fault::None).unwrap();
    assert_eq!((tally.voters, tally.learners), (3, 0));
}

/// A node that leads two voters is removed. Its first shard makes the
/// removal and keeps a snapshot behind it; then the node is cut off and
/// goes down, before its other shards have made the removal. They count
/// two voters still, and the node that stays cannot make the removal
/// without the one that goes. So the node has to start again: the shard
/// with the snapshot stands back, the others are the members they are,
/// and when they have made the removal too the node ends. A node that
/// refuses to start on such a snapshot leaves the cluster stopped.
#[test]
fn a_removed_node_that_goes_down_between_its_shards_starts_again() {
    let run = |fault: Fault| {
        let node = ShardNodeConfig {
            shards: 3,
            // A snapshot behind every entry.
            snapshot_bytes: 1,
            keep_bytes: 0,
            ..node(fault)
        };
        let (cluster, result) = scripted(2, quiet(2, 3, node), |cluster| {
            cluster.world.run_for(2 * SECOND)?;
            let leader = cluster.leader()?;
            // Down to two voters.
            cluster.remove((leader + 1) % 3)?;
            cluster.world.run_for(SECOND)?;
            let leader = cluster.leader()?;
            let id = leader as u64 + 1;
            let epoch = cluster.operator.known().epoch();
            let world = &mut cluster.world;
            cluster.operator.begin(world, MemberChange::Remove { id })?;
            // Shard 0 of the node has made the removal,
            let made = |world: &World<ShardNode>| {
                Cluster::members_on(world, leader).is_none_or(|table| table.epoch() > epoch)
            };
            if !cluster.until(10 * SECOND, made)? {
                return Err(not_converged("the removal was not made".to_owned()));
            }
            // and no other shard does while the node is cut off.
            cluster.world.isolate(leader);
            let kept = |world: &World<ShardNode>| {
                world.node(leader).is_none_or(|up| {
                    let gone = |table: &MemberTable| table.epoch() > epoch;
                    up.snapshot_members_of(0).is_some_and(gone)
                })
            };
            if !cluster.until(10 * SECOND, kept)? {
                return Err(not_converged("no snapshot behind the removal".to_owned()));
            }
            let up = cluster.world.node(leader).expect("the node is up");
            let behind = (1..3).any(|shard| up.members_of(shard).epoch() == epoch);
            cluster.hits += u64::from(behind && up.removed_of(0));
            cluster.world.crash(leader, Crash::Process);
            cluster.world.heal();
            cluster.world.run_for(2 * SECOND)?;
            cluster.world.restart(leader)?;
            cluster.operator.finish(&mut cluster.world, PATIENCE)
        });
        assert_eq!(cluster.hits, 1, "the node went down elsewhere");
        result
    };
    let violation = run(Fault::RefuseRemovedSnapshot).expect_err("the removal was made");
    assert_eq!(violation.kind, Kind::NotConverged, "{violation}");
    let tally = run(Fault::None).unwrap();
    assert_eq!((tally.voters, tally.learners), (1, 0));
}

// ---- the wrong ways to bring a machine back ----

/// A node that comes back on an emptied disk under its id while that id
/// is still a member is told by the leader's first heartbeat that it has
/// lost what it acknowledged, and ends.
#[test]
fn a_node_that_comes_back_empty_under_the_id_of_a_member_ends() {
    let mut ended = 0;
    for seed in 0..6 {
        let settings = Config {
            record_trace: true,
            ..quiet(seed, 3, node(Fault::None))
        };
        let (cluster, result) = scripted(seed, settings, |cluster| {
            cluster.world.run_for(3 * SECOND)?;
            let leader = cluster.leader()?;
            let victim = (leader + 1) % 3;
            cluster.operator.wipe(&mut cluster.world, victim);
            cluster.world.run_for(SECOND)?;
            cluster.world.enlist(victim, true)?;
            cluster.world.run_for(3 * SECOND)?;
            cluster.hits += u64::from(!cluster.world.is_up(victim));
            // The right way from here on.
            cluster.world.wipe(victim);
            cluster.remove(victim)?;
            let new = cluster.add_on(Some(victim))?;
            cluster.promote(new)
        });
        let tally = result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        ended += tally.hits;
        let said = |line: &&String| {
            line.contains(" exit: ") && line.contains("has lost entries that it had acknowledged")
        };
        assert_eq!(
            cluster.world.trace().iter().filter(said).count() as u64,
            tally.hits,
            "seed {seed}"
        );
        assert_eq!((tally.voters, tally.learners), (3, 0), "seed {seed}");
    }
    assert_eq!(ended, 6, "the node ended in {ended} of 6 runs");
}

/// A node in reserve that is started as if the cluster had begun with it
/// has members of its own making. Nothing in the groups refuses it; the
/// checks see at once that its members are not those of the others.
#[test]
fn a_node_that_is_started_as_a_founder_and_is_none_is_seen() {
    let (_, result) = scripted(1, quiet(1, 3, node(Fault::None)), |cluster| {
        cluster.world.run_for(2 * SECOND)?;
        let spare = cluster.operator.next_spare(&mut cluster.world, false)?;
        cluster
            .world
            .enlist(spare.expect("a node in reserve"), false)?;
        cluster.world.run_for(5 * SECOND)
    });
    let violation = result.expect_err("members that no change made");
    assert_eq!(violation.kind, Kind::Members, "{violation}");
    assert!(violation.detail.contains("after 0 changes"), "{violation}");
}

/// Promoting the new node before the lost one is removed makes four
/// voters of which three must answer. With the new node down as well,
/// nothing is committed; it is when the node is back.
#[test]
fn promoting_before_removing_stops_the_cluster_while_the_new_node_is_down() {
    for seed in 0..3 {
        let (_, result) = scripted(seed, quiet(seed, 3, node(Fault::None)), |cluster| {
            cluster.world.run_for(3 * SECOND)?;
            let leader = cluster.leader()?;
            let victim = (leader + 1) % 3;
            cluster.operator.wipe(&mut cluster.world, victim);
            let new = cluster.add()?;
            cluster.promote(new)?;
            cluster.world.run_for(SECOND)?;
            cluster.world.crash(new, Crash::Power);
            cluster.world.run_for(3 * SECOND)?;
            let committed = cluster.world.checker().committed_index();
            cluster.world.run_for(5 * SECOND)?;
            let stopped = cluster.world.checker().committed_index() == committed;
            cluster.hits += u64::from(stopped);
            cluster.world.restart(new)?;
            cluster.remove(victim)
        });
        let tally = result.unwrap_or_else(|violation| panic!("seed {seed}: {violation}"));
        assert_eq!(tally.hits, 1, "seed {seed}: something was committed");
        assert_eq!((tally.voters, tally.learners), (3, 0), "seed {seed}");
    }
}

// ---- a node that starts empty ----

/// A node of one shard whose frames travel on connections, as those of a
/// server do: the members are told behind the handshake, and the cluster
/// is founded before its first election.
pub(super) fn connected(fault: Fault) -> ShardNodeConfig {
    ShardNodeConfig {
        transport: Transport::Stream,
        // A node with the fault does not look at how it was started.
        founding: fault == Fault::None,
        ..node(fault)
    }
}

/// Three nodes of one shard each. The node that leads and `lost` commit
/// writes that `behind`, which is cut off, does not get. Then `lost`
/// loses its disk, the node that led goes down, `behind` is reachable
/// again and `lost` is started under its id. Returns whether one of the
/// two was seen to lead in the five seconds that follow, and the trace.
fn empty_beside_a_node_that_is_behind(
    seed: u64,
    fault: Fault,
    join: bool,
) -> (bool, Vec<String>, Result<MemberTally, Violation>) {
    let settings = Config {
        record_trace: true,
        ..quiet(seed, 3, connected(fault))
    };
    let mut led = false;
    let (cluster, result) = scripted(seed, settings, |cluster| {
        cluster.world.run_for(3 * SECOND)?;
        let leader = cluster.leader()?;
        let (behind, lost) = ((leader + 1) % 3, (leader + 2) % 3);
        cluster.world.isolate(behind);
        cluster.world.run_for(3 * SECOND)?;
        cluster.operator.wipe(&mut cluster.world, lost);
        cluster.world.crash(leader, Crash::Process);
        cluster.world.heal();
        cluster.world.enlist(lost, join)?;
        led = cluster.until(5 * SECOND, |world| Operator::leader(world).is_some())?;
        // The node that led is back; the one that lost its disk is
        // replaced.
        cluster.world.restart(leader)?;
        cluster.world.run_for(3 * SECOND)?;
        cluster.remove(lost)?;
        let new = cluster.add_on(Some(lost))?;
        cluster.promote(new)
    });
    (led, cluster.world.trace().to_vec(), result)
}

/// A node that lost its disk and is started under its id gives no vote
/// to a node that lacks what it had acknowledged, started as a node that
/// joins or as one of those the cluster began with: nobody leads until
/// the node that holds the writes is back, and nothing is lost.
#[test]
fn a_node_that_comes_back_empty_elects_nobody() {
    for seed in 0..4 {
        for join in [false, true] {
            let (led, trace, result) = empty_beside_a_node_that_is_behind(seed, Fault::None, join);
            let tally = result.unwrap_or_else(|v| panic!("seed {seed}, join {join}: {v}"));
            assert!(!led, "seed {seed}, join {join}: a node led");
            assert_eq!((tally.voters, tally.learners), (3, 0), "seed {seed}");
            // Started to join, it ended when a member told it that it
            // votes. Started as one of the first nodes, it is sent the log
            // by the node that led, which counts nothing of it after its
            // own restart, and votes again when it holds it.
            let said = |line: &String| {
                line.contains(" exit: ")
                    && line.contains("has lost entries that it had acknowledged")
            };
            assert_eq!(trace.iter().any(said), join, "seed {seed}, join {join}");
        }
    }
}

/// With a node that does not look at how it was started, the same run
/// loses what was acknowledged, and the checks say so.
#[test]
fn a_node_that_forgets_that_it_started_empty_is_caught() {
    let mut caught = 0;
    for seed in 0..4 {
        for join in [false, true] {
            let (led, _, result) =
                empty_beside_a_node_that_is_behind(seed, Fault::ForgetEmptyStart, join);
            if let Err(violation) = result {
                let _ = led;
                let kinds = [
                    Kind::LeaderCompleteness,
                    Kind::CommitSafety,
                    Kind::StateMachineSafety,
                    Kind::Members,
                ];
                assert!(kinds.contains(&violation.kind), "seed {seed}: {violation}");
                caught += 1;
            }
        }
    }
    assert!(caught >= 6, "caught in {caught} of 8 runs");
}

/// A leader and a node acknowledge writes that the third node does not
/// get. The node that acknowledged loses what it has of one shard, and is
/// started beside the node that is behind, as it is started every day.
/// Returns whether that shard had a leader, and how the run ended.
fn a_shard_is_lost(seed: u64, fault: Fault) -> (bool, Vec<String>, Result<MemberTally, Violation>) {
    let settings = Config {
        record_trace: true,
        ..quiet(seed, 3, connected(fault))
    };
    let mut led = false;
    let (cluster, result) = scripted(seed, settings, |cluster| {
        cluster.world.run_for(3 * SECOND)?;
        let leader = cluster.leader()?;
        let (behind, lost) = ((leader + 1) % 3, (leader + 2) % 3);
        let shard = seed as u32 % cluster.count;
        cluster.world.isolate(behind);
        cluster.world.run_for(3 * SECOND)?;
        (cluster.operator).lose_shard(&mut cluster.world, lost, shard);
        cluster.world.crash(leader, Crash::Process);
        cluster.world.heal();
        cluster.world.restart(lost)?;
        let leads = |world: &World<ShardNode>| {
            let of = |node| world.node(node).map(|up| up.group_of(shard).role());
            (0..3).any(|node| of(node) == Some(Role::Leader))
        };
        led = cluster.until(5 * SECOND, leads)?;
        cluster.world.restart(leader)?;
        cluster.world.run_for(3 * SECOND)?;
        cluster.remove(lost)?;
        let new = cluster.add_on(Some(lost))?;
        cluster.promote(new)
    });
    (led, cluster.world.trace().to_vec(), result)
}

/// A node that finds the log of a shard gone ends, and says which.
#[test]
fn a_node_that_lost_one_shard_does_not_start() {
    for seed in 0..8 {
        let (led, trace, result) = a_shard_is_lost(seed, Fault::None);
        let tally = result.unwrap_or_else(|v| panic!("seed {seed}: {v}"));
        assert!(!led, "seed {seed}: the shard had a leader");
        assert_eq!((tally.voters, tally.learners), (3, 0), "seed {seed}");
        let said = |line: &String| line.contains(" exit: ") && line.contains("are gone");
        assert!(trace.iter().any(said), "seed {seed}");
    }
}

/// With a node that opens such a shard as if it had never run, the same run
/// loses what was acknowledged, or two logs meet that differ.
#[test]
fn a_node_that_opens_a_lost_shard_as_a_new_one_is_caught() {
    let mut caught = 0;
    for seed in 0..8 {
        let run = std::panic::catch_unwind(|| a_shard_is_lost(seed, Fault::ForgetOpened));
        caught += u64::from(!matches!(run, Ok((_, _, Ok(_)))));
    }
    assert!(caught >= 6, "caught in {caught} of 8 runs");
}

/// A leader that is kept from running beyond an election, while the node
/// that follows it in the new term loses its disk and the new leader goes
/// away. `counted` says whether the old leader had counted entries of the
/// node in its term: if not, the answers of the node never reached it.
fn stale_leader(
    seed: u64,
    counted: bool,
    join: bool,
) -> (Vec<String>, Result<MemberTally, Violation>) {
    let settings = Config {
        record_trace: true,
        ..quiet(seed, 3, connected(Fault::None))
    };
    let (cluster, result) = scripted(seed, settings, |cluster| {
        cluster.world.run_for(3 * SECOND)?;
        let first = cluster.leader()?;
        let lost = (first + 1) % 3;
        let all = |world: &World<ShardNode>| {
            (0..3).all(|node| world.node(node).is_some_and(ShardNode::caught_up))
        };
        if !cluster.until(10 * SECOND, all)? {
            return Err(not_converged("the nodes have not caught up".to_owned()));
        }
        // A new term, led by one of the two others, in which the node
        // that will lose its disk is heard of or not.
        let term = cluster
            .world
            .node(first)
            .map_or(0, |up| up.group_of(0).term());
        cluster.world.isolate(lost);
        cluster.world.crash(first, Crash::Process);
        cluster.world.restart(first)?;
        let later = move |world: &World<ShardNode>| {
            Operator::leader(world)
                .and_then(|node| world.node(node))
                .is_some_and(|up| up.group_of(0).term() > term && up.group_of(0).serving())
        };
        if !cluster.until(20 * SECOND, later)? {
            return Err(not_converged("no leader of a later term".to_owned()));
        }
        let old = Operator::leader(&cluster.world).expect("a leader");
        let next = 3 - old - lost;
        if counted {
            cluster.world.heal();
            let follows = move |world: &World<ShardNode>| {
                let (Some(leader), Some(member)) = (world.node(old), world.node(lost)) else {
                    return false;
                };
                let heard = leader.group_of(0).matched(lost as u64 + 1);
                member.group_of(0).leader() == old as u64 + 1 && heard.is_some_and(|at| at > 0)
            };
            if !cluster.until(20 * SECOND, follows)? {
                return Err(not_converged(format!(
                    "node {lost} does not follow node {old}"
                )));
            }
            cluster.world.block(old, lost);
        }
        // Otherwise the node is still cut off, and the leader is kept from
        // running before it has heard of it in its term. Either way the
        // third node gets ahead of it, so that the third is the one that
        // is elected next.
        let ahead = move |world: &World<ShardNode>| {
            let last = |node| {
                world
                    .node(node)
                    .map(|up: &ShardNode| up.group_of(0).log().last_index())
            };
            last(next) > last(lost) && last(lost).is_some()
        };
        if !cluster.until(20 * SECOND, ahead)? {
            return Err(not_converged(format!(
                "node {next} is not ahead of node {lost}"
            )));
        }
        // The leader is kept from running, and hears nothing of the node
        // that takes over.
        let old_term = cluster
            .world
            .node(old)
            .map_or(0, |up| up.group_of(0).term());
        cluster.world.stall(old, 12 * SECOND);
        cluster.world.heal();
        cluster.world.block(next, old);
        let taken = move |world: &World<ShardNode>| {
            let (Some(leader), Some(member)) = (world.node(next), world.node(lost)) else {
                return false;
            };
            let leads = leader.group_of(0);
            leads.role() == Role::Leader
                && leads.term() > old_term
                && leads.serving()
                && member.group_of(0).leader() == next as u64 + 1
        };
        if !cluster.until(6 * SECOND, taken)? {
            return Err(not_converged(format!("node {next} does not lead")));
        }
        cluster.world.run_for(SECOND)?;
        // The node that followed loses its disk and is back at once; the
        // node that leads goes away; the one that led before runs again.
        cluster.operator.wipe(&mut cluster.world, lost);
        cluster.world.enlist(lost, join)?;
        cluster.world.crash(next, Crash::Process);
        cluster.world.run_for(14 * SECOND)?;
        cluster.hits += u64::from(!cluster.world.is_up(lost));
        cluster.world.heal();
        cluster.world.restart(next)?;
        cluster.world.run_for(3 * SECOND)?;
        cluster.remove(lost)?;
        let new = cluster.add_on(Some(lost))?;
        cluster.promote(new)
    });
    (cluster.world.trace().to_vec(), result)
}

/// The leader of an earlier term that had counted entries of a node tells
/// the node, when it is back without them, that it has lost them: the
/// node ends, the leader is left without a majority, and nothing is lost.
#[test]
fn a_leader_of_an_earlier_term_that_counted_on_a_node_stops_it_when_it_is_back_empty() {
    for seed in 0..4 {
        for join in [false, true] {
            let (trace, result) = stale_leader(seed, true, join);
            let tally = result.unwrap_or_else(|v| panic!("seed {seed}, join {join}: {v}"));
            assert_eq!(
                tally.hits, 1,
                "seed {seed}, join {join}: the node did not end"
            );
            let said = |line: &String| {
                line.contains(" exit: ")
                    && line.contains("has lost entries that it had acknowledged")
            };
            assert!(trace.iter().any(said), "seed {seed}, join {join}");
        }
    }
}

/// What stays open: the leader of an earlier term that has counted
/// nothing of the node in its term. The node, started as one of the nodes
/// the cluster began with, has forgotten the later term and follows that
/// leader, and the checks report it by its name. Started as a node that
/// joins it is told that it votes, and ends.
#[test]
fn a_leader_of_an_earlier_term_that_never_counted_on_a_node_is_followed_and_reported() {
    for seed in 0..4 {
        let (_, result) = stale_leader(seed, false, false);
        let violation = result.expect_err("the node follows the leader of an earlier term");
        assert_eq!(
            violation.kind,
            Kind::ForgottenTerm,
            "seed {seed}: {violation}"
        );
        let (_, result) = stale_leader(seed, false, true);
        let tally = result.unwrap_or_else(|v| panic!("seed {seed}, join: {v}"));
        assert_eq!(
            tally.hits, 1,
            "seed {seed}: the node that joins did not end"
        );
    }
}

/// Two runs in which the machine is started under its id while the id is
/// a member and before its removal has been applied everywhere: a script
/// that waited for that, and took the machine away when it had ended,
/// got around what these runs do.
#[test]
fn a_machine_that_is_back_before_its_removal_is_applied_loses_nothing() {
    for seed in [608, 1470] {
        let (_, result) = lost_disk(seed);
        let tally = result.unwrap_or_else(|v| panic!("seed {seed}: {v}"));
        assert_eq!(tally.hits, 1, "seed {seed}");
    }
}

/// Whether a node leads within `span`.
fn leads_within(cluster: &mut Cluster, span: Micros) -> bool {
    let leads = |world: &World<ShardNode>| Operator::leader(world).is_some();
    cluster.until(span, leads).expect("no violation")
}

/// A node that lost its disk is sent the log in pieces. It goes down with
/// a part of it and comes back: it gives no vote, so nobody is elected
/// while the node that led is down, and it votes when it holds what that
/// node has committed.
#[test]
fn a_node_that_goes_down_with_a_part_of_the_log_gives_no_vote_when_it_is_back() {
    let mut parts = 0;
    for seed in 0..6 {
        let settings = quiet(seed, 3, node(Fault::None));
        let mut cluster = Cluster::new(seed, settings, Duties::default());
        cluster.world.run_for(2 * SECOND).expect("no violation");
        let leader = Operator::leader(&cluster.world).expect("a leader");
        let late = (leader + 1) % 3;
        cluster.world.wipe(late);
        // A leader that counts on entries of the node would stop it: the
        // one that sends it the log is of another term.
        cluster.world.crash(leader, Crash::Process);
        cluster.world.restart(leader).expect("a start");
        cluster.world.run_for(6 * SECOND).expect("no violation");
        let leader = Operator::leader(&cluster.world).expect("a leader");
        cluster.world.enlist(late, false).expect("a start");
        let part = move |world: &World<ShardNode>| {
            let (Some(leads), Some(up)) = (world.node(leader), world.node(late)) else {
                return false;
            };
            let last = up.group_of(0).log().last_index();
            last > 0 && last + 3 < leads.group_of(0).commit_index()
        };
        if !cluster.until(5 * SECOND, part).expect("no violation") {
            continue;
        }
        parts += 1;
        assert!(
            !cluster.world.node(late).expect("up").caught_up(),
            "seed {seed}"
        );
        let crash = [Crash::Power, Crash::Process][(seed % 2) as usize];
        cluster.world.crash(late, crash);
        cluster.world.restart(late).expect("a start");
        assert!(
            !cluster.world.node(late).expect("up").caught_up(),
            "seed {seed}"
        );
        // The node that leads goes down at once.
        cluster.world.crash(leader, Crash::Process);
        assert!(
            !leads_within(&mut cluster, 5 * SECOND),
            "seed {seed}: a node leads"
        );
        cluster.world.restart(leader).expect("a start");
        cluster
            .rest([0; 4])
            .unwrap_or_else(|v| panic!("seed {seed}: {v}"));
        assert!(
            cluster.world.node(late).expect("up").caught_up(),
            "seed {seed}"
        );
    }
    assert!(parts >= 4, "a part of the log in {parts} of 6 runs");
}

/// Five nodes found a cluster and two of them are cut off at once: they
/// hold nothing. The other three commit writes, one of them loses its
/// disk, the two that hold the writes go down, and the node is started
/// under its id beside the two that were cut off; then the two that hold
/// the writes are back. Returns whether a node was seen to lead before and
/// after that, and the trace.
fn empty_beside_nodes_that_hold_nothing(
    seed: u64,
    join: bool,
) -> Result<(bool, bool, Vec<String>), Violation> {
    let settings = Config {
        record_trace: true,
        ..quiet(seed, 5, connected(Fault::None))
    };
    let quiet = Duties {
        removals: false,
        wipes: false,
        returns: false,
        mistakes: false,
        ..Duties::default()
    };
    let mut cluster = Cluster::new(seed, settings, quiet);
    let founded = |world: &World<ShardNode>| {
        (0..5).all(|node| world.node(node).is_some_and(ShardNode::caught_up))
    };
    assert!(cluster.until(5 * SECOND, founded)?, "seed {seed}");
    assert_eq!(cluster.world.checker().committed_index(), 0, "seed {seed}");
    cluster.world.isolate(3);
    cluster.world.isolate(4);
    cluster.world.run_for(4 * SECOND)?;
    let leader = cluster.leader()?;
    let (holds, lost) = ((leader + 1) % 3, (leader + 2) % 3);
    cluster.world.run_for(2 * SECOND)?;
    cluster.operator.wipe(&mut cluster.world, lost);
    cluster.world.crash(leader, Crash::Process);
    cluster.world.crash(holds, Crash::Process);
    cluster.world.heal();
    cluster.world.enlist(lost, join)?;
    let leads = |world: &World<ShardNode>| Operator::leader(world).is_some();
    let led = cluster.until(8 * SECOND, leads)?;
    cluster.world.restart(leader)?;
    cluster.world.restart(holds)?;
    let led_again = cluster.until(10 * SECOND, leads)?;
    cluster.world.run_for(5 * SECOND)?;
    Ok((led, led_again, cluster.world.trace().to_vec()))
}

/// Three of the five know of nothing that was committed, and do not begin
/// the cluster again among themselves: two have voted in it, and the third
/// is told by them that it is not new. The two that hold the writes come
/// back and lead. A node that was started to join ends, since it votes.
#[test]
fn a_node_that_comes_back_empty_beside_nodes_that_hold_nothing_elects_nobody() {
    for seed in 0..4 {
        for join in [false, true] {
            let (led, led_again, trace) = empty_beside_nodes_that_hold_nothing(seed, join)
                .unwrap_or_else(|v| panic!("seed {seed}, join {join}: {v}"));
            assert!(!led && led_again, "seed {seed}, join {join}");
            let said = |line: &String| {
                line.contains(" exit: ")
                    && line.contains("has lost entries that it had acknowledged")
            };
            assert_eq!(trace.iter().any(said), join, "seed {seed}, join {join}");
        }
    }
}
