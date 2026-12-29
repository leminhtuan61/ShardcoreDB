//! Several nodes, each with a member in the group of every shard, in one
//! process. Each shard's group is a `Cluster` of the group tests, with its
//! own network and disks; the nodes add their views and policies.

use raft::eraftpb::MessageType;

use super::*;
use crate::group::Dropped;
use crate::group::tests::Cluster;

struct World {
    nodes: u64,
    shards: u32,
    /// The group of every shard.
    clusters: Vec<Cluster>,
    /// Per node: its settings, its view, and the policy of each shard.
    configs: Vec<NodeConfig>,
    views: Vec<NodeView>,
    policies: Vec<Vec<ShardPolicy>>,
    up: Vec<bool>,
    /// Ticks so far.
    now: u64,
    /// What the policies did: tick, node, shard, action.
    actions: Vec<(u64, u64, u32, Action)>,
}

impl World {
    fn new(nodes: u64, shards: u32, seed: u64) -> Self {
        let voters: Vec<u64> = (1..=nodes).collect();
        let configs: Vec<NodeConfig> = voters
            .iter()
            .map(|id| NodeConfig::new(*id, &voters, shards))
            .collect();
        let clusters = (0..shards)
            .map(|shard| {
                let seed = seed.wrapping_mul(31).wrapping_add(u64::from(shard));
                let ticks = configs[0].group(shard).election_ticks;
                Cluster::build(nodes, Some(seed), ticks)
            })
            .collect();
        let mut world = Self {
            nodes,
            shards,
            clusters,
            configs,
            views: Vec::new(),
            policies: Vec::new(),
            up: vec![true; nodes as usize],
            now: 0,
            actions: Vec::new(),
        };
        for id in 1..=nodes {
            world.views.push(NodeView::new(shards));
            world.policies.push(world.new_policies(id));
        }
        world
    }

    fn new_policies(&self, id: u64) -> Vec<ShardPolicy> {
        let config = &self.configs[(id - 1) as usize];
        (0..self.shards)
            .map(|shard| ShardPolicy::new(config, shard))
            .collect()
    }

    fn group(&mut self, id: u64, shard: u32) -> &mut Group {
        self.clusters[shard as usize].group(id)
    }

    /// One tick on node `id`: on each of its members, then its policies.
    fn tick_node(&mut self, id: u64) {
        let at = (id - 1) as usize;
        if !self.up[at] {
            return;
        }
        for cluster in &mut self.clusters {
            cluster.group(id).tick();
        }
        for shard in 0..self.shards {
            let group = self.clusters[shard as usize].group(id);
            let policy = &mut self.policies[at][shard as usize];
            if let Some(action) = policy.tick(group, &self.views[at]) {
                self.actions.push((self.now, id, shard, action));
            }
        }
    }

    /// Lets every group work until nothing moves.
    fn pump(&mut self) {
        for cluster in &mut self.clusters {
            cluster.pump();
        }
    }

    /// One tick on every node, and what follows from it.
    fn tick(&mut self) {
        for id in 1..=self.nodes {
            self.tick_node(id);
        }
        self.pump();
        self.now += 1;
    }

    fn ticks(&mut self, count: u64) {
        for _ in 0..count {
            self.tick();
        }
    }

    /// The node that leads `shard`, if the reachable members agree on one.
    fn leader_of(&self, shard: u32) -> Option<u64> {
        let cluster = &self.clusters[shard as usize];
        cluster.leader().filter(|id| cluster.settled_on(*id))
    }

    /// The node that leads every shard, if there is one.
    fn leader_node(&self) -> Option<u64> {
        let leader = self.leader_of(ANCHOR)?;
        (1..self.shards)
            .all(|shard| self.leader_of(shard) == Some(leader))
            .then_some(leader)
    }

    /// Ticks until one node leads every shard, at most `limit` ticks.
    /// Returns the node.
    fn converge(&mut self, limit: u64) -> u64 {
        for _ in 0..limit {
            self.tick();
            if let Some(leader) = self.leader_node() {
                return leader;
            }
        }
        panic!(
            "no leader node after {limit} ticks: {:?}, actions {:?}",
            self.leaders(),
            self.actions
        );
    }

    fn leaders(&self) -> Vec<Option<u64>> {
        (0..self.shards)
            .map(|shard| self.leader_of(shard))
            .collect()
    }

    /// The highest term in each shard's group.
    fn terms(&self) -> Vec<u64> {
        let term = |cluster: &Cluster| {
            let groups = cluster.nodes.iter().filter_map(|node| node.group.as_ref());
            groups.map(|group| group.term()).max().unwrap_or(0)
        };
        self.clusters.iter().map(term).collect()
    }

    fn crash(&mut self, id: u64) {
        for cluster in &mut self.clusters {
            cluster.crash(id, 0);
        }
        self.up[(id - 1) as usize] = false;
    }

    fn restart(&mut self, id: u64) {
        for cluster in &mut self.clusters {
            cluster.restart(id);
        }
        let at = (id - 1) as usize;
        self.views[at] = NodeView::new(self.shards);
        self.policies[at] = self.new_policies(id);
        self.up[at] = true;
    }

    /// Cuts node `id` off from the others, in every shard.
    fn isolate(&mut self, id: u64) {
        for cluster in &mut self.clusters {
            cluster.cut.push(id);
        }
    }

    fn heal(&mut self) {
        for cluster in &mut self.clusters {
            cluster.cut.clear();
            cluster.cut_links.clear();
        }
    }

    fn report(&self, id: u64) -> NodeReport {
        self.views[(id - 1) as usize].report()
    }

    fn status(&mut self, id: u64, shard: u32) -> ShardStatus {
        status(self.group(id, shard))
    }

    /// The node `leader` leads everything, and every node says so.
    fn assert_one_leader_node(&mut self, leader: u64) {
        // A tick, so that every member has published where it is now.
        self.tick();
        assert_eq!(self.leader_node(), Some(leader));
        for id in 1..=self.nodes {
            if !self.up[(id - 1) as usize] {
                continue;
            }
            let report = self.report(id);
            assert_eq!(report.leader, leader, "node {id}");
            assert_eq!(report.leads, id == leader, "node {id}");
            let led = if id == leader { self.shards } else { 0 };
            assert_eq!(report.shards_led, led, "node {id}");
            assert_eq!(report.shards_served, led, "node {id}");
            for shard in 0..self.shards {
                let expected = if id == leader {
                    ShardStatus::Serving
                } else {
                    ShardStatus::NotLeader { leader }
                };
                assert_eq!(self.status(id, shard), expected, "node {id} shard {shard}");
            }
            let view = &self.views[(id - 1) as usize];
            assert_eq!(view.serves_all(0..self.shards), id == leader);
        }
    }

    /// Nothing changes for `ticks` ticks: no policy acts, no group gets a
    /// new term, the leader node stays.
    fn assert_quiet(&mut self, ticks: u64) {
        let leader = self.leader_node().expect("a leader node");
        let terms = self.terms();
        let actions = self.actions.len();
        self.ticks(ticks);
        assert_eq!(self.actions[actions..], [], "the policy acted");
        assert_eq!(self.terms(), terms, "an election took place");
        self.assert_one_leader_node(leader);
    }

    /// A write on every shard through the leader node reaches all members.
    fn assert_writes_go_through(&mut self) {
        let leader = self.leader_node().expect("a leader node");
        for cluster in &mut self.clusters {
            let index = cluster.propose(leader, b"written");
            cluster.read(leader).unwrap();
            cluster.pump();
            cluster.assert_applied_alike(index);
            assert!(cluster.reading.is_empty());
        }
    }
}

#[test]
fn the_settings_of_a_group_follow_from_those_of_the_node() {
    let mut config = NodeConfig::new(2, &[1, 2, 3], 4);
    config.election_seed = Some(7);
    config.heartbeat_ticks = 2;
    let anchor = config.group(ANCHOR);
    assert_eq!(anchor.id, 2);
    assert_eq!(anchor.election_ticks, 10);
    assert_eq!(anchor.heartbeat_ticks, 2);
    assert_eq!(anchor.contact_ticks, 10);
    assert_eq!(config.group(3).contact_ticks, 10);
    assert_eq!(anchor.election_seed, Some(7));
    let mut seeds = vec![7];
    for shard in 1..4 {
        let group = config.group(shard);
        assert_eq!(group.id, 2);
        assert_eq!(group.election_ticks, 25);
        seeds.push(group.election_seed.unwrap());
    }
    seeds.sort_unstable();
    seeds.dedup();
    assert_eq!(seeds.len(), 4);
    // The other shards wait until the anchor has decided, at the latest
    // after twice its timeout, and the node has settled on that.
    let decided = 2 * config.election_ticks + config.settle_ticks as usize;
    assert!(config.shard_election_ticks > decided);
    config.election_seed = None;
    assert_eq!(config.group(3).election_seed, None);
}

#[test]
fn a_view_holds_what_each_shard_published() {
    let view = NodeView::new(3);
    assert_eq!(view.shards(), 3);
    assert_eq!(view.shard(1), ShardState::default());
    let report = view.report();
    assert_eq!(
        (report.leads, report.leader, report.shards_led),
        (false, 0, 0)
    );
    let led = ShardState {
        leader: 2,
        term: 5,
        led: true,
        serving: false,
    };
    view.publish(ANCHOR, led);
    view.publish(
        2,
        ShardState {
            serving: true,
            term: u64::MAX,
            ..led
        },
    );
    assert_eq!(view.shard(ANCHOR), led);
    assert_eq!(view.shard(1), ShardState::default());
    assert!(view.shard(2).serving);
    assert_eq!(view.shard(2).term, u64::MAX);
    assert_eq!(
        view.report(),
        NodeReport {
            leads: true,
            leader: 2,
            shards: 3,
            shards_led: 2,
            shards_served: 1,
        }
    );
    assert!(view.serves_all([2]));
    assert!(!view.serves_all([2, 0]));
    assert!(view.serves_all([]));
}

#[test]
fn nodes_that_start_together_end_up_with_one_leader_node() {
    for seed in 0..40 {
        let mut world = World::new(3, 4, seed);
        // Before the anchor has a leader, nothing is served anywhere.
        world.ticks(5);
        for id in 1..=3 {
            assert_eq!(world.status(id, 2), ShardStatus::NoLeader);
            assert_eq!(world.report(id).shards_served, 0);
        }
        let leader = world.converge(40);
        world.tick();
        world.assert_one_leader_node(leader);
        // The anchor was elected, and its node asked for the others: no
        // shard was won by a timer of its own, so each is in its first
        // term, and nothing had to be handed over.
        assert_eq!(world.terms(), [1; 4], "seed {seed}");
        let acts: Vec<Action> = world.actions.iter().map(|a| a.3).collect();
        assert_eq!(acts, [Action::Take; 3], "seed {seed}");
        assert!(world.actions.iter().all(|a| a.1 == leader && a.2 != ANCHOR));
        world.assert_writes_go_through();
    }
}

#[test]
fn a_stable_node_does_nothing() {
    let mut world = World::new(3, 4, 100);
    world.converge(40);
    world.assert_quiet(5000);
    world.assert_writes_go_through();
}

#[test]
fn five_nodes_and_one_shard_work_too() {
    let mut world = World::new(5, 8, 101);
    let leader = world.converge(40);
    world.tick();
    world.assert_one_leader_node(leader);
    world.assert_quiet(500);

    let mut world = World::new(3, 1, 102);
    let leader = world.converge(40);
    world.tick();
    world.assert_one_leader_node(leader);
    assert_eq!(world.actions, []);
    world.assert_quiet(500);
}

#[test]
fn when_the_leader_node_fails_another_takes_every_shard() {
    let mut clean = 0;
    for seed in 0..40 {
        let mut world = World::new(3, 4, 200 + seed);
        let old = world.converge(40);
        world.assert_writes_go_through();
        let terms = world.terms();
        world.actions.clear();
        let failed_at = world.now;
        world.crash(old);

        let new = world.converge(60);
        assert_ne!(new, old);
        world.tick();
        world.assert_one_leader_node(new);
        // The anchor chose, and the node it chose took the other shards
        // before their own timers ran out: one election per shard, all won
        // by that node.
        let after: Vec<u64> = terms.iter().map(|term| term + 1).collect();
        let acts: Vec<Action> = world.actions.iter().map(|a| a.3).collect();
        let took = world.now - failed_at;
        if world.terms() == after {
            // The anchor chose in one round, and the node it chose took the
            // other shards before their own timers ran out: one election
            // per shard, all won by that node, within two election
            // timeouts of the anchor and a little.
            assert_eq!(acts, [Action::Take; 3], "seed {seed}");
            assert!(world.actions.iter().all(|a| a.1 == new));
            assert!(took <= 25, "seed {seed}: {took}");
            clean += 1;
        }
        world.assert_writes_go_through();

        // The old leader node comes back as a follower and changes nothing.
        world.restart(old);
        world.ticks(3);
        world.assert_quiet(300);
        assert_eq!(world.report(old).shards_led, 0);
        world.assert_writes_go_through();
    }
    // Two nodes that ask for the anchor in the same tick split the vote and
    // need a second round, during which timers of other shards run out.
    // That is the exception.
    assert!(clean >= 32, "{clean}");
}

#[test]
fn a_leader_node_that_is_cut_off_is_replaced_and_follows_when_it_is_back() {
    for seed in 0..40 {
        let mut world = World::new(3, 4, 300 + seed);
        let old = world.converge(40);
        world.isolate(old);

        // For an election timeout of the anchor after the last answers,
        // the old leader node goes on as before.
        world.ticks(10);
        assert_eq!(world.report(old).shards_served, 4, "seed {seed}");
        // Then it serves no shard any more, although it still leads the
        // groups, the anchor's perhaps excepted: nobody has told it
        // otherwise.
        world.tick();
        let report = world.report(old);
        assert_eq!(report.shards_served, 0, "seed {seed}");
        assert!(report.shards_led >= 3, "seed {seed}");
        assert_ne!(world.status(old, ANCHOR), ShardStatus::Serving);
        for shard in 1..4 {
            assert_eq!(world.status(old, shard), ShardStatus::ChangingLeader);
            assert_eq!(world.group(old, shard).role(), Role::Leader);
        }
        assert!(!world.views[(old - 1) as usize].serves_all([1]));

        let new = world.converge(60);
        assert_ne!(new, old);

        // The groups of the old one notice within two election timeouts
        // each that nobody answers. Then it says that it knows no leader.
        world.ticks(55);
        let report = world.report(old);
        assert_eq!(
            (report.leads, report.leader, report.shards_led),
            (false, 0, 0)
        );
        for shard in 0..4 {
            assert_eq!(world.status(old, shard), ShardStatus::NoLeader);
        }
        let terms = world.terms();
        world.actions.clear();

        // Back among the others it follows; nobody loses leadership for it.
        world.heal();
        world.ticks(5);
        world.assert_one_leader_node(new);
        world.assert_quiet(300);
        assert_eq!(world.terms(), terms, "seed {seed}");
        world.assert_writes_go_through();
    }
}

#[test]
fn a_shard_led_elsewhere_is_handed_to_the_leader_node() {
    let mut world = World::new(3, 4, 400);
    let leader = world.converge(40);
    let other = if leader == 1 { 2 } else { 1 };
    world.assert_quiet(10);

    // Another node takes shard 2.
    world.group(other, 2).take_over();
    world.pump();
    assert_eq!(world.leader_of(2), Some(other));
    assert_eq!(world.leader_node(), None);

    // The next tick publishes it, and the node that has the shard starts
    // to give it back. Both nodes say where they are.
    world.clusters[2].hold = true;
    world.tick();
    let report = world.report(other);
    assert_eq!(
        (report.leads, report.leader, report.shards_led),
        (false, leader, 1)
    );
    assert_eq!(world.status(other, 2), ShardStatus::ChangingLeader);
    let report = world.report(leader);
    assert_eq!((report.leads, report.shards_led), (true, 3));
    assert_eq!(
        world.status(leader, 2),
        ShardStatus::NotLeader { leader: other }
    );
    assert!(!world.views[(leader - 1) as usize].serves_all([1, 2]));
    assert!(world.views[(leader - 1) as usize].serves_all([1, 3]));
    world.clusters[2].hold = false;

    // The node that has the shard gives it back; the leader node does not
    // have to do anything.
    let back = world.converge(10);
    assert_eq!(back, leader);
    assert_eq!(
        world.actions.last().map(|a| (a.1, a.2, a.3)),
        Some((other, 2, Action::Give { to: leader }))
    );
    assert_eq!(world.actions.len(), 4);
    world.tick();
    world.assert_one_leader_node(leader);
    world.assert_quiet(300);
    world.assert_writes_go_through();
}

#[test]
fn a_shard_is_not_served_while_it_is_handed_over() {
    let mut world = World::new(3, 2, 401);
    let leader = world.converge(40);
    let other = if leader == 1 { 2 } else { 1 };
    world.group(other, 1).take_over();
    world.pump();
    world.clusters[1].hold = true;
    // The hand-over is asked for, and its messages are on their way.
    world.ticks(4);
    assert_eq!(world.group(other, 1).transferring(), Some(leader));
    assert_eq!(world.status(other, 1), ShardStatus::ChangingLeader);
    assert_eq!(world.group(other, 1).propose(b"w".to_vec()), Err(Dropped));
    let report = world.report(other);
    assert_eq!((report.shards_led, report.shards_served), (1, 0));
    assert!(!world.views[(other - 1) as usize].serves_all([1]));

    world.clusters[1].hold = false;
    world.tick();
    world.tick();
    world.assert_one_leader_node(leader);
}

#[test]
fn a_new_leader_serves_only_after_it_has_applied_an_entry_of_its_term() {
    let mut world = World::new(3, 2, 402);
    let leader = world.converge(40);
    let other = if leader == 1 { 2 } else { 1 };
    // The other node is elected in shard 1, but the acknowledgements of
    // its first entry do not reach it.
    world.clusters[1].hold = true;
    world.group(other, 1).take_over();
    for _ in 0..4 {
        world.clusters[1].pump();
        world.clusters[1].deliver_where(|m| m.get_msg_type() != MessageType::MsgAppendResponse);
    }
    world.clusters[1].pump();
    assert_eq!(world.group(other, 1).role(), Role::Leader);
    assert_eq!(world.status(other, 1), ShardStatus::ChangingLeader);
    assert!(!world.group(other, 1).serving());

    world.clusters[1].hold = false;
    world.pump();
    assert_eq!(world.status(other, 1), ShardStatus::Serving);
}

#[test]
fn a_hand_over_that_fails_is_tried_again_with_longer_pauses() {
    let mut world = World::new(3, 2, 403);
    let leader = world.converge(40);
    let (other, third) = match leader {
        1 => (2, 3),
        2 => (1, 3),
        _ => (1, 2),
    };
    // The leader node's member for shard 1 cannot be reached by the node
    // that has taken the shard, so the shard cannot be handed back.
    world.clusters[1].cut = vec![leader];
    let _ = third;
    world.group(other, 1).take_over();
    world.pump();
    world.actions.clear();
    // Long enough to try often, not long enough for the anchor to move.
    world.configs[(leader - 1) as usize].split_ticks = 10_000;
    world.policies[(leader - 1) as usize] = world.new_policies(leader);

    let mut served = 0;
    for _ in 0..600 {
        world.tick();
        if world.status(other, 1) == ShardStatus::Serving {
            served += 1;
        }
    }
    let gives: Vec<u64> = world
        .actions
        .iter()
        .filter(|a| a.1 == other && a.3 == Action::Give { to: leader })
        .map(|a| a.0)
        .collect();
    let pauses: Vec<u64> = gives.windows(2).map(|pair| pair[1] - pair[0]).collect();
    // The group gives up after its election timeout of 25 ticks; the
    // pauses between two tries are 25, 50, then 100 at most.
    assert!(pauses.len() >= 4, "{pauses:?}");
    assert!(pauses[0] >= 25 && pauses[0] < 50, "{pauses:?}");
    assert!(pauses[1] >= 50 && pauses[1] < 100, "{pauses:?}");
    assert!(
        pauses[2..].iter().all(|p| (100..=125).contains(p)),
        "{pauses:?}"
    );
    // Between the tries the shard is served where it is: most of the time.
    assert!(served >= 380, "{served}");
    assert_eq!(world.leader_of(1), Some(other));

    // Once the member can be reached, the next try goes through.
    world.heal();
    let back = world.converge(130);
    assert_eq!(back, leader);
    world.assert_quiet(300);
}

#[test]
fn the_anchor_moves_when_its_node_cannot_get_a_shard() {
    for seed in 0..20 {
        let mut world = World::new(3, 4, 500 + seed);
        let old = world.converge(40);
        let (a, b) = match old {
            1 => (2, 3),
            2 => (1, 3),
            _ => (1, 2),
        };
        // The leader node's member for shard 2 loses its links.
        world.clusters[2].cut = vec![old];
        let _ = (a, b);
        world.actions.clear();
        let cut_at = world.now;

        // The others elect a leader for the shard, which cannot hand it
        // to the leader node. The split lasts until the anchor moves.
        world.ticks(99);
        assert_eq!(world.leader_of(ANCHOR), Some(old));
        assert_eq!(world.leader_node(), None);
        let holder = world.clusters[2].leader().unwrap();
        assert_ne!(holder, old);
        assert_eq!(world.report(old).shards_led, 3);
        assert_eq!(world.report(holder).shards_led, 1);
        assert!(
            !world
                .actions
                .iter()
                .any(|x| matches!(x.3, Action::MoveAnchor { .. }))
        );

        let new = world.converge(170);
        assert_ne!(new, old, "seed {seed}");
        let moves: Vec<_> = world
            .actions
            .iter()
            .filter(|x| matches!(x.3, Action::MoveAnchor { .. }))
            .collect();
        assert_eq!(moves.len(), 1, "seed {seed}: {:?}", world.actions);
        assert_eq!((moves[0].1, moves[0].2), (old, ANCHOR));
        // 100 ticks after the leader node first saw that it had lost the
        // shard, which it did within two election timeouts of the shard.
        let waited = moves[0].0 - cut_at;
        assert!((100..=155).contains(&waited), "seed {seed}: {waited}");
        world.tick();
        let report = world.report(new);
        assert_eq!((report.leads, report.shards_led), (true, 4));

        // It stays there, also when the links are back.
        let quiet_from = world.actions.len();
        world.ticks(300);
        world.heal();
        world.ticks(300);
        assert_eq!(world.leader_node(), Some(new), "seed {seed}");
        let later = &world.actions[quiet_from..];
        assert!(
            !later
                .iter()
                .any(|x| matches!(x.3, Action::MoveAnchor { .. })),
            "seed {seed}: {later:?}"
        );
        world.assert_quiet(300);
        world.assert_writes_go_through();
    }
}

#[test]
fn the_anchor_is_moved_ever_more_rarely_while_a_shard_has_no_leader() {
    let mut world = World::new(3, 2, 600);
    world.converge(40);
    // Shard 1 loses every link: no node can lead it, wherever the anchor
    // is.
    world.clusters[1].cut_links = vec![(1, 2), (1, 3), (2, 3)];
    world.actions.clear();
    world.ticks(6000);
    let moves: Vec<(u64, u64)> = world
        .actions
        .iter()
        .filter(|x| matches!(x.3, Action::MoveAnchor { .. }))
        .map(|x| (x.0, x.1))
        .collect();
    // With a move every 100 ticks there would be 60. Each node doubles
    // its patience each time, up to 800 ticks.
    assert!(moves.len() >= 6 && moves.len() <= 24, "{moves:?}");
    let last = moves[moves.len() - 1].0 - moves[moves.len() - 2].0;
    assert!(last >= 400, "{moves:?}");
    // The anchor itself is led and served all along.
    assert!(world.leader_of(ANCHOR).is_some());
    let anchor = world.leader_of(ANCHOR).unwrap();
    assert_eq!(world.status(anchor, ANCHOR), ShardStatus::Serving);

    // With the links back, one node gets everything, and its patience is
    // what it was.
    world.heal();
    let leader = world.converge(200);
    world.assert_quiet(300);
    assert_eq!(world.policies[(leader - 1) as usize][0].moves, 0);
}

/// SplitMix64, as in the group's own tests.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

/// A run in which, chosen by `seed`, messages are lost and reordered,
/// disks are slow, nodes crash and restart and are cut off and joined
/// again, and single links of single shards fail; then everything is
/// repaired.
///
/// During the faults the checks are those of `Cluster::process` and
/// `Cluster::read` for every shard: no two members apply different entries
/// at one index, a term has one leader, a read is answered once and not
/// below what was applied before it was asked. After the repair one node
/// must come to lead every shard, and then nothing may change any more.
///
/// Returns the number of ticks from the repair until one node led all,
/// and what the policies did during the faults.
fn random_run(seed: u64) -> (u64, Vec<Action>) {
    let mut random = Random(seed ^ 0x5851_F42D_4C95_7F2D);
    let (nodes, shards) = (3u64, 3u32);
    let mut world = World::new(nodes, shards, seed);
    for cluster in &mut world.clusters {
        cluster.hold = true;
        for id in 1..=nodes {
            cluster.node(id).auto_sync = false;
        }
    }
    let mut down: Option<u64> = None;
    let mut cut: Option<u64> = None;

    for _ in 0..12_000 {
        let id = 1 + random.below(nodes);
        let shard = random.below(u64::from(shards)) as usize;
        let up = world.up[(id - 1) as usize];
        match random.below(100) {
            0..25 => world.tick_node(id),
            25..60 => {
                // Deliver one of the oldest few messages of a shard.
                let cluster = &mut world.clusters[shard];
                if !cluster.network.is_empty() {
                    let at = random.below(4) as usize % cluster.network.len();
                    let message = cluster.network.remove(at).unwrap();
                    cluster.deliver(message);
                }
            }
            60..62 => {
                world.clusters[shard].network.pop_front();
            }
            62..82 if up => world.clusters[shard].sync(id),
            82..90 if up => {
                let cluster = &mut world.clusters[shard];
                let _ = cluster.group(id).propose(vec![1]);
                let _ = cluster.read(id);
            }
            90 if up && down.is_none() => {
                world.crash(id);
                down = Some(id);
            }
            91..94 if !up => {
                world.restart(id);
                for cluster in &mut world.clusters {
                    cluster.node(id).auto_sync = false;
                }
                down = None;
            }
            94 if cut.is_none() => {
                world.isolate(id);
                cut = Some(id);
            }
            95 => {
                let other = 1 + id % nodes;
                world.clusters[shard].cut_links.push((id, other));
            }
            96..98 => {
                world.heal();
                cut = None;
            }
            _ => {}
        }
        for cluster in &mut world.clusters {
            for id in 1..=nodes {
                cluster.process(id);
            }
        }
    }
    let during: Vec<Action> = world.actions.iter().map(|a| a.3).collect();

    // Repair: every node up and reachable, fast disks, a network that
    // delivers.
    if let Some(id) = down {
        world.restart(id);
    }
    world.heal();
    for cluster in &mut world.clusters {
        for id in 1..=nodes {
            cluster.node(id).auto_sync = true;
            cluster.sync(id);
        }
        cluster.hold = false;
    }
    let repaired_at = world.now;
    let mut ticks = 0;
    while world.leader_node().is_none() {
        world.tick();
        ticks += 1;
        assert!(
            ticks <= 200,
            "seed {seed}: no leader node {ticks} ticks after the repair: {:?} {:?}",
            world.leaders(),
            world
                .actions
                .iter()
                .filter(|a| a.0 >= repaired_at)
                .collect::<Vec<_>>()
        );
    }
    world.tick();
    let leader = world.leader_node().expect("it stays");
    world.assert_one_leader_node(leader);
    world.assert_quiet(200);
    world.assert_writes_go_through();
    for cluster in &world.clusters {
        assert!(cluster.reading.is_empty(), "seed {seed}");
    }
    (ticks, during)
}

#[test]
fn after_random_faults_one_node_leads_everything_again() {
    let mut slowest = 0;
    let (mut gives, mut takes, mut moves) = (0, 0, 0);
    for seed in 0..150 {
        let (ticks, during) = random_run(seed);
        slowest = slowest.max(ticks);
        for action in during {
            match action {
                Action::Give { .. } => gives += 1,
                Action::Take => takes += 1,
                Action::MoveAnchor { .. } => moves += 1,
            }
        }
    }
    // The faults made every rule act, and after the repair it never took
    // long.
    assert!(gives > 300, "{gives}");
    assert!(takes > 1000, "{takes}");
    assert!(moves > 0, "{moves}");
    assert!(slowest <= 100, "{slowest}");
}

#[test]
fn a_run_of_nodes_follows_from_its_seed() {
    let run = |seed| {
        let mut world = World::new(3, 3, seed);
        let first = world.converge(40);
        world.isolate(first);
        world.ticks(80);
        world.heal();
        world.ticks(80);
        let trace: Vec<String> = world
            .clusters
            .iter()
            .flat_map(|c| c.trace.clone())
            .collect();
        (trace, world.actions.clone(), world.leaders())
    };
    let one = run(1);
    assert_eq!(run(1), one);
    assert_ne!(run(2).0, one.0);
}
