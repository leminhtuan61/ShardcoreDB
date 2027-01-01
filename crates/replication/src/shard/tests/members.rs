//! Shards whose members change: nodes are added, promoted and removed,
//! killed and started again, and every shard of every node ends up with
//! the members that shard 0 was given.

use std::collections::HashSet;

use xxhash_rust::xxh3::xxh3_64;

use super::*;
use crate::founding::Founding;
use crate::group::ConfChange;
use crate::members::{Member, MemberRole};

fn address(id: u64) -> String {
    format!("n{id}:7000")
}

/// The members the clusters of these tests begin with: voters 1, 2 and
/// 3, each with an address.
fn began() -> MemberTable {
    let member = |id: u64| Member {
        id,
        role: MemberRole::Voter,
        address: address(id),
    };
    MemberTable::new(0, 0, (1..=3).map(member).collect()).unwrap()
}

fn add(id: u64) -> MemberChange {
    MemberChange::Add {
        id,
        address: address(id),
    }
}

fn promote(id: u64) -> MemberChange {
    MemberChange::Promote { id }
}

fn remove(id: u64) -> MemberChange {
    MemberChange::Remove { id }
}

type Tune = fn(&mut ShardConfig);

/// A node that was a member when the cluster began.
fn member(config: &mut ShardConfig) {
    config.node.members = began();
}

/// A node that joins: it is told no members.
fn joiner(config: &mut ShardConfig) {
    config.node.members = MemberTable::default();
}

/// As [`member`] and [`joiner`], with a log that is cut short behind a
/// snapshot after a few entries, and nothing kept before it.
fn small_member(config: &mut ShardConfig) {
    member(config);
    small(config);
}

fn small_joiner(config: &mut ShardConfig) {
    joiner(config);
    small(config);
}

/// Nodes that come and go, with connections between the same shards of
/// each pair. A connection is known at each end by the id of the node at
/// the other; the node with the lower id made it.
struct Net {
    shards: u32,
    hosts: BTreeMap<u64, Host>,
    /// Nodes that are down, as they went down.
    down: BTreeMap<u64, Host>,
    tunes: BTreeMap<u64, Tune>,
    now_ms: u64,
    /// Nodes whose connections deliver nothing, and shards of nodes whose
    /// connections do not.
    cut: Vec<u64>,
    cut_shards: Vec<(u64, u32)>,
    /// Bytes on their way: to this node, for this shard, from this node.
    wire: VecDeque<(u64, u32, u64, Vec<u8>)>,
    /// Connections that a shard said to close: the node, the shard, and
    /// the node at the other end.
    closed: Vec<(u64, u32, u64)>,
    /// While set, the rounds of `settle` are counted, and the node of
    /// `restart_at` is started again at the round it names.
    counting: bool,
    rounds: u64,
    restart_at: Option<(u64, u64)>,
}

impl Net {
    /// Nodes 1, 2 and 3 with `shards` shards each.
    fn new(shards: u32) -> Self {
        Self::with(shards, member)
    }

    fn with(shards: u32, tune: Tune) -> Self {
        let mut net = Self {
            shards,
            hosts: BTreeMap::new(),
            down: BTreeMap::new(),
            tunes: BTreeMap::new(),
            now_ms: 1_000,
            cut: Vec::new(),
            cut_shards: Vec::new(),
            wire: VecDeque::new(),
            closed: Vec::new(),
            counting: false,
            rounds: 0,
            restart_at: None,
        };
        for id in 1..=3 {
            net.add_host(id, tune);
        }
        net
    }

    /// Starts a node with empty disks and connects it to the others.
    fn add_host(&mut self, id: u64, tune: Tune) {
        let mut host = Host::open(id, vec![None; self.shards as usize], tune);
        host.start();
        self.tunes.insert(id, tune);
        self.hosts.insert(id, host);
        self.connect(id);
    }

    fn host(&mut self, id: u64) -> &mut Host {
        self.hosts.get_mut(&id).expect("a node that is up")
    }

    /// Makes the connections between node `id` and every other node that
    /// is up, anew at both ends.
    fn connect(&mut self, id: u64) {
        let others: Vec<u64> = self.hosts.keys().copied().collect();
        for other in others.into_iter().filter(|other| *other != id) {
            for (here, there) in [(id, other), (other, id)] {
                let expected = (here < there).then_some(there);
                for shard in 0..self.shards {
                    let node = &mut self.host(here).node;
                    node.peer_lost(shard, there);
                    node.links_mut(shard).open(there, expected);
                }
            }
        }
    }

    /// The node goes down with what its files hold.
    fn kill(&mut self, id: u64) {
        let host = self.hosts.remove(&id).expect("a node that is up");
        self.down.insert(id, host);
        self.wire
            .retain(|(to, _, from, _)| *to != id && *from != id);
        for host in self.hosts.values_mut() {
            for shard in 0..self.shards {
                host.node.links_mut(shard).close(id);
                host.node.peer_lost(shard, id);
            }
        }
    }

    /// The node starts again from its files and its snapshots.
    fn start(&mut self, id: u64) {
        let before = self.down.remove(&id).expect("a node that is down");
        let files = (0..self.shards as usize)
            .map(|at| {
                let mut segments: Vec<Vec<u8>> = before.old[at].values().cloned().collect();
                segments.push(before.files[at].clone());
                (before.snapshots[at].clone(), segments)
            })
            .collect();
        let mut host = Host::open_with(id, files, self.tunes[&id]);
        host.start();
        self.hosts.insert(id, host);
        self.connect(id);
    }

    fn restart(&mut self, id: u64) {
        self.kill(id);
        self.start(id);
    }

    /// Runs iterations and delivers bytes until nothing is left to do.
    fn settle(&mut self) {
        loop {
            if self.counting {
                self.rounds += 1;
                if let Some((_, id)) = self.restart_at.take_if(|(at, _)| *at == self.rounds)
                    && self.hosts.contains_key(&id)
                {
                    self.restart(id);
                }
            }
            let mut busy = false;
            let mut closes = Vec::new();
            let ids: Vec<u64> = self.hosts.keys().copied().collect();
            let now_ms = self.now_ms;
            for id in ids {
                for shard in 0..self.shards {
                    let host = self.host(id);
                    // What was sent of a snapshot has left.
                    let driver = host.node.shard_mut(shard);
                    if driver.sending() > 0 {
                        (1..=9).for_each(|peer| driver.snapshot_sent(peer));
                    }
                    let (sends, did) = host.finish(shard, now_ms);
                    busy |= did;
                    for (shard, peer) in host.closes.drain(..) {
                        closes.push((id, shard, peer));
                    }
                    for (to, bytes) in sends {
                        self.wire.push_back((to, shard, id, bytes));
                    }
                }
            }
            while let Some((to, shard, from, bytes)) = self.wire.pop_front() {
                let cut =
                    |id: u64| self.cut.contains(&id) || self.cut_shards.contains(&(id, shard));
                if cut(to) || cut(from) {
                    continue;
                }
                let Some(host) = self.hosts.get_mut(&to) else {
                    continue;
                };
                busy = true;
                match host.node.received(shard, from, &bytes) {
                    // The end that was closed hears no more.
                    Ok(()) | Err(LinkError::Closed) => {}
                    Err(error) => panic!("node {to}, from node {from}: {error}"),
                }
            }
            // What a node sent before it closed has arrived; now the other
            // end sees the connection go.
            for (id, shard, peer) in closes {
                self.host(id).node.peer_lost(shard, peer);
                if let Some(host) = self.hosts.get_mut(&peer) {
                    host.node.links_mut(shard).close(id);
                    host.node.peer_lost(shard, id);
                }
                self.closed.push((id, shard, peer));
            }
            if !busy {
                return;
            }
        }
    }

    fn tick(&mut self) {
        self.now_ms += 100;
        for host in self.hosts.values_mut() {
            host.node.tick();
        }
        self.settle();
    }

    fn ticks(&mut self, count: usize) {
        for _ in 0..count {
            self.tick();
        }
    }

    /// Ticks until `done`, which `what` describes.
    fn until(&mut self, what: &str, done: impl Fn(&mut Self) -> bool) {
        for _ in 0..1500 {
            if done(self) {
                return;
            }
            self.tick();
        }
        let tables: Vec<String> = self
            .hosts
            .iter()
            .flat_map(|(id, host)| {
                (0..self.shards).map(move |shard| {
                    let driver = host.node.shard(shard);
                    format!("node {id} shard {shard}: {driver:?}")
                })
            })
            .collect();
        panic!("not after 1500 ticks: {what}\n{}", tables.join("\n"));
    }

    /// The node that serves `shard`, if one does.
    fn serving(&self, shard: u32) -> Option<u64> {
        let serves = |host: &&Host| host.node.shard(shard).status() == ShardStatus::Serving;
        self.hosts.values().find(serves).map(|host| host.id)
    }

    /// Ticks until one node serves every shard, and returns it.
    fn leader(&mut self) -> u64 {
        let all = |net: &Self| {
            let leader = net.serving(0)?;
            (1..net.shards)
                .all(|shard| net.serving(shard) == Some(leader))
                .then_some(leader)
        };
        self.until("one node serves every shard", |net| all(net).is_some());
        all(self).expect("it did a moment ago")
    }

    /// Hands `change` to whichever node leads shard 0, again and again,
    /// until the members of shard 0 on that node show it: what an owner
    /// does that was told nothing, or whose leader went away.
    fn ensure(&mut self, change: &MemberChange) {
        let done = |table: &MemberTable| match change {
            MemberChange::Add { id, .. } => table.contains(*id),
            MemberChange::Promote { id } => table.is_voter(*id),
            MemberChange::Remove { id } => table.standing(*id) == Standing::Removed,
        };
        for _ in 0..1500 {
            if let Some(leader) = self.serving(0) {
                let shard = self.host(leader).shard(0);
                if done(shard.members()) {
                    return;
                }
                match shard.change_members(change) {
                    Ok(_) | Err(ChangeError::Group(_)) => {}
                    Err(error) => panic!("{change:?} on node {leader}: {error}"),
                }
            }
            self.tick();
        }
        panic!("{change:?} was not made");
    }

    /// Ticks until every shard of `nodes` has `members`.
    fn await_members(&mut self, nodes: &[u64], members: &MemberTable) {
        let what = format!("nodes {nodes:?} have the members {members}");
        self.until(&what, |net| {
            nodes.iter().all(|id| {
                let host = &net.hosts[id];
                (0..net.shards).all(|shard| host.node.shard(shard).members() == members)
            })
        });
    }

    /// A write on every shard through the node that serves them all;
    /// each is done when this returns.
    fn write_all(&mut self, ticket: u32) {
        for attempt in 0..20 {
            let leader = self.leader();
            let shards = self.shards;
            let host = self.host(leader);
            host.take_replies();
            for shard in 0..shards {
                let request = format!("SET key-{ticket:04}-{attempt} {:040}", shard);
                host.shard(shard).write(shard, request.as_bytes());
            }
            self.settle();
            let replies = self.host(leader).take_replies();
            let wrote = |reply: &(u32, Reply)| matches!(reply.1, Reply::Wrote(_));
            if replies.len() == self.shards as usize && replies.iter().all(wrote) {
                return;
            }
            // Leadership moved under it.
            self.ticks(5);
        }
        panic!("no write went through");
    }

    /// Every shard of `nodes` holds the same writes and the same members.
    fn assert_alike(&mut self, nodes: &[u64]) {
        let first = nodes[0];
        let alike = |net: &Self| {
            nodes.iter().all(|id| {
                net.hosts[id].applied == net.hosts[&first].applied
                    && net.hosts[id].stores == net.hosts[&first].stores
            })
        };
        self.until("every node has applied the same", |net| alike(net));
        for id in nodes {
            for shard in 0..self.shards {
                let members = self.hosts[id].node.shard(shard).members();
                let expected = self.hosts[&first].node.shard(0).members();
                assert_eq!(members, expected, "node {id}, shard {shard}");
            }
        }
    }

    fn stats(&self, id: u64, shard: u32) -> Stats {
        self.hosts[&id].node.shard(shard).stats()
    }
}

#[test]
fn every_shard_follows_a_change_of_shard_0() {
    let mut net = Net::new(3);
    net.write_all(1);
    let leader = net.leader();

    // A node that joins knows nobody, and is nobody's member yet.
    net.add_host(4, joiner);
    net.ticks(3);
    for shard in 0..3 {
        let joining = net.host(4).shard(shard);
        assert!(joining.members().is_empty());
        assert!(!joining.group().votes() && !joining.removed());
        assert_eq!(joining.applied().0.index, 0, "nothing was sent to it");
    }

    // One change, handed to shard 0 only.
    net.host(leader).shard(0).change_members(&add(4)).unwrap();
    let one = began().change(&add(4)).unwrap();
    net.await_members(&[1, 2, 3, 4], &one);
    assert_eq!((one.epoch(), one.highest_id()), (1, 4));
    assert_eq!(one.get(4).unwrap().address, "n4:7000");
    // The other shards were not asked: the member that led each proposed
    // the change, once.
    for shard in 1..3 {
        let followed: u64 = (1..=3)
            .map(|id| net.stats(id, shard).changes_followed)
            .sum();
        assert_eq!(followed, 1, "shard {shard}");
    }
    for id in 1..=4 {
        assert_eq!(net.host(id).changes, [1, 1, 1], "node {id}");
        for shard in 0..3 {
            assert_eq!(net.stats(id, shard).changes_applied, 1, "node {id}");
            assert_eq!(net.stats(id, shard).changes_ignored, 0, "node {id}");
            assert!(!net.host(id).shard(shard).members_diverged());
        }
    }
    // The joiner has the members from the log, addresses and all, and
    // was not sent a snapshot. It is a learner: it does not vote.
    net.write_all(2);
    net.assert_alike(&[1, 2, 3, 4]);
    assert_eq!(net.host(4).begun, [0, 0, 0]);
    for shard in 0..3 {
        let learner = net.host(4).shard(shard);
        assert!(!learner.group().votes());
        assert_eq!(learner.group().members(), &Members::new(&[1, 2, 3], &[4]));
    }

    // Promoted, in every shard.
    net.ensure(&promote(4));
    let two = one.change(&promote(4)).unwrap();
    net.await_members(&[1, 2, 3, 4], &two);
    for shard in 0..3 {
        assert!(net.host(4).shard(shard).group().votes());
    }
    net.write_all(3);
    net.assert_alike(&[1, 2, 3, 4]);
    // Leadership stayed where it was through all of it.
    assert_eq!(net.leader(), leader);
}

#[test]
fn a_change_of_another_shard_than_shard_0_is_not_taken() {
    let mut net = Net::new(2);
    let leader = net.leader();
    let shard = net.host(leader).shard(1);
    assert_eq!(shard.change_members(&add(4)), Err(ChangeError::NotAnchor));
    // Nor from a member that does not lead, nor one that does not fit.
    let other = (1..=3).find(|id| *id != leader).unwrap();
    let error = net.host(other).shard(0).change_members(&add(4));
    assert!(
        matches!(error, Err(ChangeError::Group(ConfError::NotLeader(_)))),
        "{error:?}"
    );
    let shard = net.host(leader).shard(0);
    let used = MemberError::IdUsed { id: 2, highest: 3 };
    assert_eq!(
        shard.change_members(&add(2)),
        Err(ChangeError::Members(used))
    );
    let error = shard.change_members(&promote(2));
    assert_eq!(error, Err(ChangeError::Members(MemberError::NotLearner(2))));
    // One at a time.
    shard.change_members(&add(4)).unwrap();
    let error = shard.change_members(&add(5));
    assert_eq!(error, Err(ChangeError::Group(ConfError::Pending)));
    net.settle();
    assert_eq!(net.host(leader).shard(0).members().epoch(), 1);
}

#[test]
fn a_shard_says_that_it_is_about_to_follow_shard_0_before_it_proposes_the_change() {
    let mut net = Net::new(3);
    net.write_all(1);
    let leader = net.leader();
    net.host(leader).shard(0).change_members(&add(4)).unwrap();
    // Each of the other shards says so once, with the change, at the tick
    // that proposes it; shard 0 follows nobody, and neither does a node
    // that does not lead.
    let mut said = Vec::new();
    for _ in 0..100 {
        net.now_ms += 100;
        let ids: Vec<u64> = net.hosts.keys().copied().collect();
        for id in ids {
            let node = &mut net.host(id).node;
            let before: Vec<u64> = (0..3)
                .map(|shard| node.shard(shard).stats().changes_followed)
                .collect();
            let mut now = Vec::new();
            node.tick_with(&mut |shard, change| now.push((shard, change.clone())));
            for (shard, change) in &now {
                assert_eq!((id, change), (leader, &add(4)));
                let followed = node.shard(*shard).stats().changes_followed;
                assert_eq!(followed, before[*shard as usize] + 1);
            }
            said.extend(now.into_iter().map(|(shard, _)| shard));
        }
        net.settle();
    }
    said.sort_unstable();
    assert_eq!(said, [1, 2]);
    let with = began().change(&add(4)).unwrap();
    net.await_members(&[1, 2, 3], &with);
}

#[test]
fn a_change_cut_short_is_finished_by_the_next_leader() {
    let mut net = Net::new(3);
    net.write_all(1);
    let leader = net.leader();
    net.add_host(4, joiner);
    let one = began().change(&add(4)).unwrap();
    let epochs = |net: &Net, id: u64| -> Vec<u64> {
        let host = &net.hosts[&id];
        (0..3)
            .map(|shard| host.node.shard(shard).members().epoch())
            .collect()
    };

    // Shard 0 has the change. No time passes, so no other shard has
    // looked yet.
    net.host(leader).shard(0).change_members(&add(4)).unwrap();
    net.settle();
    for id in 1..=3 {
        assert_eq!(epochs(&net, id), [1, 0, 0], "node {id}");
    }
    // Time passes for shards 0 and 1 of the leader node: shard 1 follows.
    net.host(leader).node.tick_shard(0);
    net.host(leader).node.tick_shard(1);
    net.settle();
    for id in 1..=3 {
        assert_eq!(epochs(&net, id), [1, 1, 0], "node {id}");
    }
    assert_eq!(net.stats(leader, 1).changes_followed, 1);
    assert_eq!(net.stats(leader, 2).changes_followed, 0);

    // The node that began the change goes down before shard 2 has it.
    net.kill(leader);
    let rest: Vec<u64> = (1..=4).filter(|id| *id != leader).collect();
    net.await_members(&rest, &one);
    // Whoever leads shard 2 now proposed it there, knowing nothing of
    // what the node that went down was asked.
    let followed: u64 = rest
        .iter()
        .map(|id| net.stats(*id, 2).changes_followed)
        .sum();
    assert_eq!(followed, 1);
    let next = net.leader();
    assert_ne!(next, leader);
    net.write_all(2);
    net.assert_alike(&rest);

    // The node comes back, finds the change made, and proposes nothing.
    net.start(leader);
    net.await_members(&[1, 2, 3, 4], &one);
    net.write_all(3);
    net.assert_alike(&[1, 2, 3, 4]);
    for shard in 0..3 {
        assert_eq!(net.stats(leader, shard).changes_followed, 0);
    }
}

#[test]
fn a_leader_that_is_removed_stops_leading_and_another_node_takes_every_shard() {
    let mut net = Net::new(3);
    net.write_all(1);
    let leader = net.leader();
    let rest: Vec<u64> = (1..=3).filter(|id| *id != leader).collect();

    // Straight to the shard; an owner hands leadership over first.
    let change = remove(leader);
    net.host(leader).shard(0).change_members(&change).unwrap();
    let one = began().change(&change).unwrap();
    net.await_members(&rest, &one);

    // It led every shard, and leads none: in shard 0 it stepped down
    // when it applied its own removal, and the other shards went the
    // same way or were taken from it.
    net.until("the removed node has stopped", |net| {
        (0..3).all(|shard| {
            let driver = net.host(leader).shard(shard);
            driver.removed() && driver.group().role() != Role::Leader
        })
    });
    let next = net.leader();
    assert_ne!(next, leader);
    net.write_all(2);
    net.assert_alike(&rest);
    for shard in 0..3 {
        let driver = net.host(leader).shard(shard);
        assert!(!driver.group().votes(), "shard {shard}");
        assert_ne!(driver.status(), ShardStatus::Serving);
    }
    // The others closed their connections to it, in every shard.
    for id in &rest {
        for shard in 0..3 {
            assert!(
                net.closed.contains(&(*id, shard, leader)),
                "node {id}, shard {shard}: {:?}",
                net.closed
            );
        }
    }
    // It is not heard of again: no election, and the leader stays.
    let terms = |net: &mut Net| -> Vec<u64> {
        (0..3)
            .map(|shard| net.host(next).shard(shard).group().term())
            .collect()
    };
    let before = terms(&mut net);
    net.connect(leader);
    net.ticks(120);
    assert_eq!(terms(&mut net), before);
    assert_eq!(net.leader(), next);
}

#[test]
fn a_leader_says_what_it_knows_of_the_members_and_hands_its_shard_to_a_voter() {
    let mut net = Net::new(2);
    net.write_all(1);
    let leader = net.leader();
    let rest: Vec<u64> = (1..=3).filter(|id| *id != leader).collect();
    net.ensure(&add(4));
    net.add_host(4, joiner);
    let one = began().change(&add(4)).unwrap();
    net.await_members(&[1, 2, 3, 4], &one);
    net.write_all(2);
    net.ticks(5);

    // Every member holds the log and answers; only the leader knows.
    for shard in 0..2 {
        let group = net.host(leader).shard(shard).group();
        let own = group.follower(leader).expect("the leader itself");
        for id in 1..=4 {
            let follower = group.follower(id).expect("a member");
            assert!(follower.answers && follower.replicating, "node {id}");
            assert_eq!(follower.matched, own.matched, "node {id}");
        }
        assert_eq!(group.follower(9), None);
        let other = net.host(rest[0]).shard(shard).group();
        assert_eq!(other.follower(leader), None);
    }
    // A node that is down stops answering after an election timeout, and
    // not before.
    net.kill(rest[1]);
    let timeout = net.host(leader).shard(0).config().node.election_ticks;
    net.ticks(timeout / 2);
    let answers = |net: &mut Net, id: u64| {
        let group = net.host(leader).shard(0).group();
        group.follower(id).expect("a member").answers
    };
    assert!(answers(&mut net, rest[1]));
    // Asked, it is the one that does not answer: what the leader knows
    // from then on is newer than its question.
    let fresh = |net: &mut Net, id: u64| {
        let group = net.host(leader).shard(0).group();
        group.follower(id).expect("a member").fresh
    };
    assert!(fresh(&mut net, leader));
    net.host(leader).shard(0).ask_members();
    net.settle();
    for id in 1..=4 {
        assert_eq!(fresh(&mut net, id), id != rest[1], "node {id}");
    }
    net.host(leader).shard(0).ask_members();
    assert!(
        !fresh(&mut net, rest[0]),
        "an answer from before the question"
    );
    net.settle();
    assert!(fresh(&mut net, rest[0]));
    net.host(rest[0]).shard(0).ask_members();
    assert_eq!(net.host(rest[0]).shard(0).group().follower(leader), None);
    net.ticks(timeout);
    assert!(!answers(&mut net, rest[1]));
    assert!(answers(&mut net, rest[0]) && answers(&mut net, 4));

    // Not handed to itself, to a learner, to a node that is no member,
    // nor by a member that does not lead.
    for to in [leader, 4, 9] {
        assert!(!net.host(leader).shard(0).hand_over(to), "to node {to}");
    }
    assert!(!net.host(rest[0]).shard(0).hand_over(leader));
    assert_eq!(net.serving(0), Some(leader));

    // Handed to a voter, the first shard is led there, and the other
    // follows it.
    assert!(net.host(leader).shard(0).hand_over(rest[0]));
    net.until("the voter leads the first shard", |net| {
        net.serving(0) == Some(rest[0])
    });
    assert_eq!(net.leader(), rest[0]);
    net.write_all(3);
}

#[test]
fn a_joiner_behind_the_log_catches_up_through_a_snapshot() {
    let mut net = Net::with(2, small_member);
    // Enough for every log to be cut short behind a snapshot.
    for ticket in 0..30 {
        net.write_all(ticket);
    }
    let leader = net.leader();
    for shard in 0..2 {
        let log = net.host(leader).shard(shard).group().log();
        assert!(log.first_index() > 1, "shard {shard}");
    }

    net.add_host(4, small_joiner);
    net.ensure(&add(4));
    let one = began().change(&add(4)).unwrap();
    net.await_members(&[1, 2, 3, 4], &one);
    net.write_all(100);
    net.assert_alike(&[1, 2, 3, 4]);
    // Both shards came as snapshots, which name the joiner: with the
    // members as of the entry each ends at, addresses included.
    let host = net.host(4);
    assert!(
        host.begun.iter().all(|begun| *begun >= 1),
        "{:?}",
        host.begun
    );
    for shard in 0..2 {
        assert!(net.stats(4, shard).loads_done >= 1);
        let kept = net.host(4).snapshots[shard as usize].clone().unwrap().0;
        assert_eq!(kept.members, one, "shard {shard}");
        // No change was applied from the log.
        assert_eq!(net.stats(4, shard).changes_applied, 0);
        assert!(net.host(4).changes[shard as usize] >= 1);
    }

    // It starts again from those snapshots, as the learner they name.
    net.restart(4);
    net.await_members(&[1, 2, 3, 4], &one);
    net.ensure(&promote(4));
    let two = one.change(&promote(4)).unwrap();
    net.await_members(&[1, 2, 3, 4], &two);
    net.write_all(200);
    net.assert_alike(&[1, 2, 3, 4]);
}

/// A node that joins gets the log from its first entry, and its own log is
/// long enough for a snapshot many entries before the one that adds it. It
/// has no members until then, and a snapshot names them.
#[test]
fn a_joiner_takes_no_snapshot_before_it_has_members_and_one_right_after() {
    fn slow_joiner(config: &mut ShardConfig) {
        small_joiner(config);
        // A few entries in each iteration.
        config.apply_entries = 2;
    }
    // The logs of the others are never cut short.
    let mut net = Net::new(2);
    for ticket in 0..30 {
        net.write_all(ticket);
    }
    net.ensure(&add(4));
    let one = began().change(&add(4)).unwrap();
    net.await_members(&[1, 2, 3], &one);

    net.add_host(4, slow_joiner);
    net.host(4).hold_snapshots = true;
    // Nothing is written from here on.
    net.await_members(&[1, 2, 3, 4], &one);
    net.assert_alike(&[1, 2, 3, 4]);
    for shard in 0..2 {
        let host = net.host(4);
        assert_eq!(host.begun[shard as usize], 0, "it came from the log");
        let (meta, _) = host.taken[shard as usize]
            .clone()
            .expect("the log is long and there are members");
        assert_eq!(meta.members, one, "shard {shard}");
        assert!(!host.shard(shard).without_members());
        assert_eq!(host.shard(shard).stats().snapshots_asked, 1);
        // The log is cut short behind it.
        host.keep_snapshot(shard);
        host.finish(shard, 2_000);
        let driver = host.shard(shard);
        assert_eq!(driver.stats().compactions, 1);
        assert_eq!(driver.group().log().first_index(), meta.mark.index + 1);
    }
    net.write_all(100);
    net.assert_alike(&[1, 2, 3, 4]);
}

/// Who asks a shard without members for a snapshot gets none, whether the
/// log is long or not.
#[test]
fn a_shard_without_members_begins_no_snapshot() {
    let mut net = Net::new(1);
    for ticket in 0..30 {
        net.write_all(ticket);
    }
    net.add_host(4, joiner);
    // Nothing is applied: there is nothing to take, members or not.
    assert!(!net.host(4).shard(0).without_members());
    assert_eq!(net.host(4).shard(0).begin_snapshot(), None);
    net.ensure(&add(4));
    let one = began().change(&add(4)).unwrap();
    net.await_members(&[1, 2, 3, 4], &one);

    // The same log on a node that is started with it, entry by entry.
    fn stepped(config: &mut ShardConfig) {
        joiner(config);
        config.apply_entries = 1;
    }
    let file = net.host(4).files[0].clone();
    let mut again = Host::open(4, vec![Some(file)], stepped);
    again.start();
    let (mut without, mut with) = (0, 0);
    for now_ms in 0..200 {
        again.finish(0, now_ms);
        let shard = again.shard(0);
        let some = shard.applied_mark().is_some_and(|mark| mark.index > 0);
        if !some {
            continue;
        }
        assert_eq!(shard.without_members(), shard.members().is_empty());
        if shard.without_members() {
            assert_eq!(shard.begin_snapshot(), None);
            without += 1;
        } else {
            assert_eq!(shard.begin_snapshot().unwrap().members, one);
            with += 1;
        }
    }
    assert!(without > 20 && with > 0, "{without} and {with}");
}

#[test]
fn a_removed_node_that_comes_back_is_told_and_stands_back() {
    let mut net = Net::new(2);
    net.write_all(1);
    let leader = net.leader();
    let gone = (1..=3).find(|id| *id != leader).unwrap();
    let rest: Vec<u64> = (1..=3).filter(|id| *id != gone).collect();

    // It is cut off while it is removed, and never has the entry.
    net.cut.push(gone);
    net.ensure(&remove(gone));
    let one = began().change(&remove(gone)).unwrap();
    net.await_members(&rest, &one);
    net.ticks(60);
    for shard in 0..2 {
        let driver = net.host(gone).shard(shard);
        assert_eq!(driver.members(), &began(), "it knows nothing of it");
        assert!(!driver.removed() && driver.group().votes());
    }
    let terms = |net: &mut Net| -> Vec<u64> {
        (0..2)
            .map(|shard| net.host(leader).shard(shard).group().term())
            .collect()
    };
    let before = terms(&mut net);

    // It is back and connects. Each member tells it the members and
    // closes; from that it knows.
    net.cut.clear();
    net.closed.clear();
    net.connect(gone);
    net.ticks(2);
    for shard in 0..2 {
        let driver = net.host(gone).shard(shard);
        assert!(driver.removed(), "shard {shard}");
        assert_eq!(driver.stats().removals_told, 1);
        // It was sent nothing else: its log and its members are as old.
        assert_eq!(driver.members(), &began());
        for id in &rest {
            assert!(net.closed.contains(&(*id, shard, gone)), "{:?}", net.closed);
        }
    }
    // What it had begun before it was told runs out within an election
    // timeout. It asks for no election from there on, connected or not.
    net.ticks(50);
    for round in 0..3 {
        for _ in 0..100 {
            net.tick();
            for shard in 0..2 {
                let role = net.host(gone).shard(shard).group().role();
                assert_eq!(role, Role::Follower, "round {round}");
            }
        }
        assert_eq!(terms(&mut net), before, "round {round}");
        assert_eq!(net.leader(), leader);
        net.connect(gone);
    }
    net.write_all(2);
    net.assert_alike(&rest);

    // Started again from its files, it is a member by what it holds, and
    // is told again.
    net.restart(gone);
    net.ticks(2);
    for shard in 0..2 {
        assert!(net.host(gone).shard(shard).removed());
    }
    net.ticks(100);
    assert_eq!(terms(&mut net), before);

    // With empty disks under its old id it gets no further: it joins
    // with no members, and is told that the id was used.
    net.kill(gone);
    net.down.remove(&gone);
    net.add_host(gone, joiner);
    net.ticks(2);
    for shard in 0..2 {
        let driver = net.host(gone).shard(shard);
        assert!(driver.removed() && driver.members().is_empty());
        assert_eq!(driver.applied().0.index, 0);
    }
    assert_eq!(net.leader(), leader);
    assert_eq!(terms(&mut net), before);
}

#[test]
fn a_shard_led_by_a_node_that_shard_0_removed_is_taken_from_it_and_follows() {
    let mut net = Net::new(2);
    net.write_all(1);
    let leader = net.leader();
    let gone = (1..=3).find(|id| *id != leader).unwrap();
    let rest: Vec<u64> = (1..=3).filter(|id| *id != gone).collect();

    // A node is cut off in shard 0 only, long enough to give up on the
    // leader there, and gets to lead shard 1. It does not know whom to
    // hand the shard to.
    net.cut_shards.push((gone, 0));
    net.ticks(25);
    assert_eq!(net.host(gone).shard(0).leader(), 0);
    net.host(gone).shard(1).group.take_over();
    net.settle();
    net.ticks(3);
    assert_eq!(net.serving(1), Some(gone));
    assert_eq!(net.serving(0), Some(leader));

    // Shard 0 removes it. The node never has that entry: its member of
    // shard 0 hears nothing. The leader node takes shard 1 from it, and
    // then removes it there as well.
    net.host(leader)
        .shard(0)
        .change_members(&remove(gone))
        .unwrap();
    let one = began().change(&remove(gone)).unwrap();
    net.await_members(&rest, &one);
    assert_eq!(net.leader(), leader);
    assert_eq!(net.stats(leader, 1).changes_followed, 1);
    net.write_all(2);
    net.assert_alike(&rest);

    // The node is told in shard 1, by the members that closed their
    // connections there, and in shard 0 once it can be reached.
    net.ticks(3);
    assert!(net.host(gone).shard(1).removed());
    assert!(!net.host(gone).shard(0).removed());
    assert_ne!(net.host(gone).shard(1).group().role(), Role::Leader);
    net.cut_shards.clear();
    net.connect(gone);
    net.ticks(3);
    assert!(net.host(gone).shard(0).removed());
    assert_eq!(net.leader(), leader);
}

/// Replaces a member of a cluster of three: a node is added, promoted,
/// and node 3 is removed. Returns the members at the end.
fn replace_a_member(net: &mut Net) -> MemberTable {
    net.write_all(1);
    net.counting = true;
    net.add_host(4, joiner);
    let mut members = began();
    for (change, nodes) in [
        (add(4), [1, 2, 3, 4].as_slice()),
        (promote(4), &[1, 2, 3, 4]),
        (remove(3), &[1, 2, 4]),
    ] {
        net.ensure(&change);
        members = members.change(&change).unwrap();
        net.await_members(nodes, &members);
    }
    net.until("the removed node knows", |net| {
        (0..net.shards).all(|shard| net.host(3).shard(shard).removed())
    });
    net.counting = false;
    net.write_all(2);
    net.assert_alike(&[1, 2, 4]);
    members
}

#[test]
fn a_member_is_replaced_whichever_node_restarts_at_whichever_point() {
    let mut net = Net::new(3);
    let expected = replace_a_member(&mut net);
    assert_eq!(expected.voters(), [1, 2, 4]);
    assert_eq!((expected.epoch(), expected.highest_id()), (3, 4));
    let rounds = net.rounds;
    assert!(rounds > 30, "{rounds} rounds");

    // The same again, with one node started again from its files at one
    // round of it: every node, at every round.
    let mut restarted = 0;
    for round in 1..=rounds {
        for id in 1..=4 {
            let mut net = Net::new(3);
            net.restart_at = Some((round, id));
            let members = replace_a_member(&mut net);
            assert_eq!(members, expected, "node {id} restarted at round {round}");
            restarted += u64::from(net.restart_at.is_none());
            for shard in 0..3 {
                for id in [1, 2, 4] {
                    assert!(
                        !net.host(id).shard(shard).removed(),
                        "node {id} restarted at round {round}"
                    );
                }
            }
        }
    }
    // A node that was not up at its round was not started; the others
    // all were.
    assert!(restarted >= 3 * rounds, "{restarted} restarts");
}

/// One shard of a node that is the only member, started, and the view
/// its node would have.
fn solo() -> (Shard<u32>, NodeView, Output<u32>) {
    let mut config = settings(1, 1, 0);
    config.node.members = MemberTable::from_ids(&[1], &[]);
    let (mut shard, start) = Shard::open(config, None, &[], &silent()).unwrap();
    shard.wal_synced(0, start.end);
    let view = NodeView::new(1);
    let mut out = Output::new();
    for _ in 0..40 {
        shard.tick(&view);
        pump(&mut shard, &mut out).unwrap();
    }
    assert_eq!(shard.status(), ShardStatus::Serving);
    (shard, view, out)
}

/// Iterations of a shard whose file takes everything at once, until
/// there is nothing to do. `out` is that of the last one with anything
/// in it.
fn pump(shard: &mut Shard<u32>, out: &mut Output<u32>) -> Result<(), Fatal> {
    let mut next = Output::new();
    loop {
        shard.finish(5_000, &mut next)?;
        if next.is_empty() {
            return Ok(());
        }
        shard.wal_synced(next.wal_segment, next.wal_end());
        std::mem::swap(out, &mut next);
    }
}

/// A change that is in the log twice changes nothing the second time, and
/// every member has what it asks for. One that does not fit otherwise shows
/// that the members of this node are not those of the group.
#[test]
fn a_change_that_does_not_fit_ends_the_shard_unless_it_was_made_before() {
    let (mut shard, view, mut out) = solo();
    let handed = |shard: &mut Shard<u32>, change: &MemberChange, table: &MemberTable| {
        let change = ConfChange {
            step: change.step(),
            id: change.id(),
            context: table.to_bytes(),
        };
        shard.group.hand_conf(&change).unwrap()
    };
    let with = shard.members().change(&add(2)).unwrap();
    let first = handed(&mut shard, &add(2), &with);
    shard.tick(&view);
    pump(&mut shard, &mut out).unwrap();
    assert_eq!(shard.members(), &with);
    // The next leader, as it were, did not wait for it.
    assert_eq!(handed(&mut shard, &add(2), &with), first + 1);
    shard.tick(&view);
    pump(&mut shard, &mut out).unwrap();
    assert_eq!(shard.members(), &with);
    let stats = shard.stats();
    assert_eq!((stats.changes_applied, stats.changes_ignored), (1, 1));

    // The removal of a node that this one does not know.
    let other = MemberTable::new(6, 9, with.members().to_vec()).unwrap();
    let index = handed(&mut shard, &remove(9), &other);
    shard.tick(&view);
    let error = pump(&mut shard, &mut out).unwrap_err();
    assert_eq!(error, Fatal::Unfit { index, epoch: 1 });
    assert_eq!(shard.members(), &with);
}

#[test]
fn a_change_is_applied_alone_and_takes_no_place_among_the_operations() {
    let (mut shard, view, mut out) = solo();
    let applied = shard.applied().0.index;
    let time = shard.applied_time();
    assert_eq!(view.members_version(), 1, "published once, at the start");

    // A write, a change and a read in one iteration: the change is
    // proposed at once, the write with the iteration.
    shard.write(1, b"SET a 1");
    let index = shard.change_members(&add(2)).unwrap();
    shard.read(2);
    assert_eq!(index, applied + 1);
    let mut steps = Vec::new();
    let mut changed = 0;
    let mut next = Output::new();
    loop {
        shard.finish(9_000, &mut next).unwrap();
        if next.is_empty() {
            break;
        }
        shard.wal_synced(next.wal_segment, next.wal_end());
        changed += usize::from(next.members_changed);
        for step in next.steps.drain(..) {
            steps.push(match step {
                Do::Write { entry, ticket, .. } => (next.entries[entry].index, 'w', ticket),
                Do::Read(ticket) => (0, 'r', Some(ticket)),
                Do::Applied { entry } => (next.entries[entry].index, 'a', None),
                Do::Snapshot(_) => unreachable!("the log is short"),
            });
        }
    }
    let expected = [
        // The change: nothing for the store.
        (index, 'a', None),
        (index + 1, 'w', Some(1)),
        (index + 1, 'a', None),
        (0, 'r', Some(2)),
    ];
    assert_eq!(steps, expected);
    assert_eq!(changed, 1);
    assert_eq!(shard.applied().0.index, index + 1);
    // A change has no time: the store's moved with the write only.
    assert_eq!(shard.applied_time(), 9_000);
    assert!(time < 9_000);
    let table = shard.members().clone();
    assert_eq!(
        table,
        MemberTable::from_ids(&[1], &[]).change(&add(2)).unwrap()
    );
    assert_eq!(shard.group().members(), &Members::new(&[1], &[2]));
    assert_eq!(shard.members_version(), 2);
    assert_eq!(shard.stats().changes_applied, 1);

    // Shard 0 publishes what it applied with the next tick.
    shard.tick(&view);
    assert_eq!(view.members_version(), 2);
    assert_eq!(*view.members().unwrap().1, table);
    shard.tick(&view);
    assert_eq!(view.members_version(), 2, "once");
    pump(&mut shard, &mut out).unwrap();

    // A snapshot taken now stands for the members as they are.
    let meta = shard.begin_snapshot().unwrap();
    assert_eq!(meta.members, table);
    assert_eq!(meta.mark.index, shard.applied().0.index);
}

#[test]
fn a_change_that_does_not_carry_its_members_stops_the_shard() {
    let (mut shard, _, mut out) = solo();
    // Not what this crate proposes: the step is one the group takes, and
    // nothing says what the table is afterwards.
    let change = ConfChange {
        step: crate::group::Step::AddLearner,
        id: 2,
        context: b"node 2".to_vec(),
    };
    let index = shard.group.propose_conf(&change).unwrap();
    let error = pump(&mut shard, &mut out).unwrap_err();
    assert_eq!(error, Fatal::Members { index });
    assert_eq!(
        error.to_string(),
        format!(
            "the committed log entry {index} changes the members and does not say what they \
             are afterwards"
        )
    );
    assert_eq!(shard.finish(0, &mut out), Err(error), "for good");

    // Nor one whose table names other members than the step makes.
    let (mut shard, _, mut out) = solo();
    let change = ConfChange {
        step: crate::group::Step::AddLearner,
        id: 2,
        context: MemberTable::from_ids(&[1], &[3]).to_bytes(),
    };
    let index = shard.group.propose_conf(&change).unwrap();
    let error = pump(&mut shard, &mut out).unwrap_err();
    assert_eq!(error, Fatal::Members { index });
}

#[test]
fn a_leader_whose_members_are_two_changes_from_those_of_shard_0_says_so_and_proposes_nothing() {
    let mut net = Net::new(2);
    net.write_all(1);
    let leader = net.leader();
    let one = began().change(&add(4)).unwrap();
    let two = one.change(&promote(4)).unwrap();

    // As if shard 0 of the node had applied two changes that shard 1 has
    // not seen: no owner lets that happen.
    let node = &mut net.host(leader).node;
    node.view().publish_members(&two);
    for round in 0..3 {
        net.host(leader).node.tick_shard(1);
        net.settle();
        let driver = net.host(leader).shard(1);
        assert!(driver.members_diverged(), "round {round}");
        assert_eq!(driver.members(), &began());
        let stats = driver.stats();
        assert_eq!((stats.members_diverged, stats.changes_followed), (1, 0));
    }
    // A member that does not lead has nothing to say about it.
    let other = (1..=3).find(|id| *id != leader).unwrap();
    net.host(other).node.view().publish_members(&two);
    net.host(other).node.tick_shard(1);
    assert!(!net.host(other).shard(1).members_diverged());

    // One change apart, it follows; then the next.
    net.host(leader).node.view().publish_members(&one);
    net.host(leader).node.tick_shard(1);
    net.settle();
    let driver = net.host(leader).shard(1);
    assert!(!driver.members_diverged());
    assert_eq!(driver.members(), &one);
    net.host(leader).node.view().publish_members(&two);
    net.host(leader).node.tick_shard(1);
    net.settle();
    let driver = net.host(leader).shard(1);
    assert_eq!(driver.members(), &two);
    let stats = driver.stats();
    assert_eq!((stats.members_diverged, stats.changes_followed), (1, 2));
}

#[test]
fn a_snapshot_names_the_node_it_is_opened_by() {
    let meta = |members: MemberTable| SnapshotMeta {
        mark: SnapshotMark { index: 7, term: 2 },
        members,
        now_ms: 5,
    };
    let open = |id: u64, members: MemberTable| {
        let mut config = settings(id, 1, 0);
        config.node.members = began();
        Shard::<u32>::open(config, Some(&meta(members)), &[], &silent())
    };
    // A member, voter or learner.
    let one = began().change(&add(4)).unwrap();
    let (shard, _) = open(2, one.clone()).unwrap();
    assert_eq!(shard.members(), &one, "not those the node began with");
    assert!(shard.group().votes() && !shard.removed());
    let (shard, _) = open(4, one.clone()).unwrap();
    assert!(!shard.group().votes() && !shard.removed());
    assert_eq!(shard.snapshot().unwrap().members, one);

    // A node that was removed opens and stands back: the other shards of
    // its node may not have made the removal yet.
    let two = one.change(&remove(2)).unwrap();
    let (mut shard, start) = open(2, two.clone()).unwrap();
    assert!(shard.removed() && !shard.group().votes());
    assert_eq!(shard.members(), &two);
    // Nobody that stays has said that it has the removal,
    assert!(!shard.removal_confirmed());
    shard.wal_synced(start.segment, start.end);
    // and members that are behind do not say so,
    shard.frame(FrameKind::Members, 0, &one.to_bytes());
    assert!(!shard.removal_confirmed());
    // while those of the same change do.
    shard.frame(FrameKind::Members, 0, &two.to_bytes());
    assert!(shard.removal_confirmed());
    assert_eq!(shard.removed_by(), None, "it knew by itself");
}

#[test]
fn a_snapshot_that_does_not_name_the_node_is_not_taken() {
    let mut net = Net::new(1);
    net.write_all(1);
    let leader = net.leader();
    let behind = (1..=3).find(|id| *id != leader).unwrap();
    let applied = net.host(behind).applied[0];
    let begin = |members: MemberTable| {
        let meta = SnapshotMeta {
            mark: SnapshotMark {
                index: applied + 50,
                term: 9,
            },
            members,
            now_ms: 0,
        };
        Incoming::encode_begin(leader, &meta, 100)
    };
    let without = began().change(&remove(behind)).unwrap();
    let shard = net.host(behind).shard(0);
    shard.frame(FrameKind::SnapshotBegin, 0, &begin(without));
    net.settle();
    let shard = net.host(behind).shard(0);
    assert!(!shard.empty());
    assert_eq!(shard.stats().snapshots_declined, 1);
    assert_eq!(net.host(behind).begun, [0]);
    // The same snapshot with members that name it is begun.
    let shard = net.host(behind).shard(0);
    shard.frame(FrameKind::SnapshotBegin, 0, &begin(began()));
    net.settle();
    assert!(net.host(behind).shard(0).empty());
    assert_eq!(net.host(behind).begun, [1]);
}

#[test]
fn a_node_learns_that_it_was_removed_only_from_later_members_without_it() {
    let (mut shard, ..) = solo();
    // The shard is that of node 1, at epoch 0.
    let table = |epoch: u64, highest: u64, voters: &[u64]| {
        let member = |id: &u64| Member {
            id: *id,
            role: MemberRole::Voter,
            address: String::new(),
        };
        MemberTable::new(epoch, highest, voters.iter().map(member).collect()).unwrap()
    };
    let cases = [
        // As many changes: the same members, or another group's.
        (table(0, 3, &[2, 3]), false),
        // Later, and it is a member.
        (table(4, 5, &[1, 5]), false),
        // A node with nothing to say.
        (MemberTable::default(), false),
        // Later, without it, and its id was used.
        (table(1, 3, &[2, 3]), true),
    ];
    for (theirs, removed) in cases {
        assert_eq!(shard.removed_by(), None);
        shard.frame(FrameKind::Members, 0, &theirs.to_bytes());
        assert_eq!(shard.removed(), removed, "{theirs}");
    }
    assert_eq!(shard.stats().removals_told, 1);
    // The members it was told are kept: its own are behind them.
    assert_eq!(shard.removed_by(), Some(&table(1, 3, &[2, 3])));
    // Other members after as many changes are counted, and that is all.
    assert_eq!(shard.stats().members_differed, 1);
    shard.frame(FrameKind::Members, 0, &shard.members().to_bytes());
    assert_eq!(shard.stats().members_differed, 1);
    // Told again, it has heard it before.
    shard.frame(FrameKind::Members, 0, &table(2, 3, &[3]).to_bytes());
    assert_eq!(shard.stats().removals_told, 1);
    assert_eq!(shard.stats().frames_refused, 0);
    // Bytes that are no members, and members of another shard.
    shard.frame(FrameKind::Members, 0, b"members");
    shard.frame(FrameKind::Members, 1, &table(9, 3, &[3]).to_bytes());
    assert_eq!(shard.stats().frames_refused, 2);

    // A node that joins is not removed by members that do not name it
    // yet: its id is above every id they have held.
    let mut config = settings(4, 1, 0);
    joiner(&mut config);
    let (mut shard, start) = Shard::<u32>::open(config, None, &[], &silent()).unwrap();
    shard.wal_synced(0, start.end);
    shard.frame(FrameKind::Members, 0, &table(6, 3, &[1, 2]).to_bytes());
    assert!(!shard.removed());
    // Under an id that was used, it is.
    shard.frame(FrameKind::Members, 0, &table(6, 4, &[1, 2]).to_bytes());
    assert!(shard.removed());
}

/// A shard of node 1 with these members, started, and its connections.
fn linked(members: MemberTable) -> (Shard<u32>, Links) {
    let mut config = settings(1, 1, 0);
    config.node.members = members;
    let (mut shard, start) = Shard::open(config, None, &[], &silent()).unwrap();
    shard.wal_synced(0, start.end);
    (shard, Links::new(hello(1), 1))
}

/// The handshake of `node`, of a cluster without a mark like that of
/// these tests, and a frame that a shard counts as refused, so that it
/// shows whether the shard was handed it.
fn greeting(node: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    hello(node).encode(&mut bytes);
    let mut said = [7u64.to_le_bytes(), 0u64.to_le_bytes()].concat();
    Says::of(Record::unmarked()).encode(&mut said);
    encode_frame(&mut bytes, FrameKind::Founding, 0, &said).unwrap();
    encode_frame(&mut bytes, FrameKind::NodeState, 0, b"state").unwrap();
    bytes
}

/// What a connection sends first: the handshake, then the members.
fn told(members: &MemberTable) -> Vec<u8> {
    let mut bytes = Vec::new();
    hello(1).encode(&mut bytes);
    encode_frame(&mut bytes, FrameKind::Members, 0, &members.to_bytes()).unwrap();
    bytes
}

#[test]
fn a_connection_is_kept_with_members_and_with_nodes_that_may_be_added() {
    // Voters 1 and 2, a learner 5; 3 was removed and 4 was never used.
    let members = MemberTable::from_ids(&[1, 2], &[5]);
    let (mut shard, mut links) = linked(members.clone());
    let mut out = Output::<u32>::new();
    for (connection, node) in [(10, 2), (11, 5), (12, 6), (13, 900)] {
        links.open(connection, None);
        links
            .received(connection, &greeting(node), &mut shard)
            .unwrap();
        assert_eq!(links.peer(connection), Some(node));
    }
    // Every one of them was listened to.
    assert_eq!(shard.stats().frames_refused, 4);
    links.route(&mut out, &shard);
    assert!(out.closes.is_empty());
    assert_eq!(links.len(), 4);
    // And told the members, once.
    let expected: Vec<(u64, Vec<u8>)> = (10..14).map(|at| (at, told(&members))).collect();
    assert_eq!(besides_founding(&out.sends), expected);
    out.clear();
    links.route(&mut out, &shard);
    assert!(out.sends.is_empty());
}

#[test]
fn a_connection_to_a_removed_node_is_told_the_members_and_closed() {
    let members = MemberTable::from_ids(&[1, 2], &[5]);
    let (mut shard, mut links) = linked(members.clone());
    let mut out = Output::<u32>::new();

    // Accepted from nodes 3 and 4: one that was removed, and an id that
    // was passed over. Nothing they send reaches the shard.
    for (connection, node) in [(10, 3), (11, 4)] {
        links.open(connection, None);
        links
            .received(connection, &greeting(node), &mut shard)
            .unwrap();
        links
            .received(connection, &greeting(node)[HELLO_LEN..], &mut shard)
            .unwrap();
    }
    assert_eq!(shard.stats().frames_refused, 0);
    // Made to node 3, which has not answered.
    links.open(12, Some(3));
    // And one that is kept.
    links.open(13, Some(2));

    out.frames.push((3, b"for node 3".to_vec()));
    links.route(&mut out, &shard);
    assert_eq!(out.closes, [10, 11, 12]);
    // Each got the handshake and the members, and nothing behind them.
    let expected: Vec<(u64, Vec<u8>)> = (10..14).map(|at| (at, told(&members))).collect();
    assert_eq!(besides_founding(&out.sends), expected);
    assert_eq!(links.len(), 1);
    for connection in 10..13 {
        assert_eq!(links.peer(connection), None);
        let late = links.received(connection, b"more", &mut shard);
        assert_eq!(late, Err(LinkError::Closed));
    }
    assert_eq!(links.peer(13), Some(2));
}

#[test]
fn a_node_that_joins_takes_every_node_of_its_cluster() {
    let (mut shard, mut links) = linked(MemberTable::default());
    let mut out = Output::<u32>::new();
    for (connection, node) in [(10, 2), (11, 3), (12, 77)] {
        links.open(connection, None);
        links
            .received(connection, &greeting(node), &mut shard)
            .unwrap();
    }
    assert_eq!(shard.stats().frames_refused, 3);
    links.route(&mut out, &shard);
    assert!(out.closes.is_empty());
    // It says that it knows no members.
    let expected: Vec<(u64, Vec<u8>)> = (10..13)
        .map(|at| (at, told(&MemberTable::default())))
        .collect();
    assert_eq!(besides_founding(&out.sends), expected);
    // A node of another cluster is still refused.
    let mut other = hello(2);
    other.cluster += 1;
    let mut bytes = Vec::new();
    other.encode(&mut bytes);
    links.open(13, None);
    let error = links.received(13, &bytes, &mut shard).unwrap_err();
    assert!(matches!(error, LinkError::Mismatch(_)), "{error}");
}

#[test]
fn the_members_are_sent_again_after_every_change_and_a_removed_node_is_closed_then() {
    let (mut shard, _, mut out) = solo();
    let mut links = Links::new(hello(1), 1);
    let members = shard.members().clone();
    links.open(10, None);
    links.received(10, &greeting(2), &mut shard).unwrap();
    links.route(&mut out, &shard);
    assert_eq!(besides_founding(&out.sends), [(10, told(&members))]);

    // A change: every connection is told the members as they are now.
    let frame = |members: &MemberTable| told(members)[HELLO_LEN..].to_vec();
    let mut members = members;
    for change in [add(2), promote(2)] {
        shard.change_members(&change).unwrap();
        // Node 2 acknowledges nothing here; the member alone decides
        // while it is the only voter.
        pump(&mut shard, &mut out).unwrap();
        members = members.change(&change).unwrap();
        assert_eq!(shard.members(), &members);
        out.clear();
        links.route(&mut out, &shard);
        let sent: Vec<&[u8]> = out.sends.iter().map(|(_, bytes)| &bytes[..]).collect();
        assert_eq!(out.sends.len(), 1);
        assert!(sent[0].ends_with(&frame(&members)), "{change:?}");
        assert!(out.closes.is_empty());
    }
    // A member that is removed is told so and closed: here by members
    // that are set as a snapshot would set them, since no node is there
    // to commit the removal with.
    let gone = began().change(&remove(2)).unwrap();
    let (mut shard, mut links) = linked(began());
    links.open(10, None);
    links.received(10, &greeting(2), &mut shard).unwrap();
    out.clear();
    links.route(&mut out, &shard);
    assert!(out.closes.is_empty());
    shard.set_members(gone.clone());
    out.clear();
    links.route(&mut out, &shard);
    assert_eq!(besides_founding(&out.sends), [(10, frame(&gone))]);
    assert_eq!(out.closes, [10]);
    assert!(links.is_empty());
}

#[test]
fn a_link_tells_the_members_once_for_each_version_of_them() {
    let mut link = Link::new(hello(1), Some(2));
    let members = began();
    let mut sent = Vec::new();
    link.greet(&mut sent);
    link.tell(&mut sent, 0, 1, &members);
    assert_eq!(sent, told(&members));
    link.tell(&mut sent, 0, 1, &members);
    assert_eq!(sent.len(), told(&members).len());
    let next = members.change(&add(4)).unwrap();
    link.tell(&mut sent, 0, 2, &next);
    let (frame, _) = Frame::decode(&sent[told(&members).len()..])
        .unwrap()
        .unwrap();
    assert_eq!((frame.kind, frame.group), (FrameKind::Members, 0));
    assert_eq!(MemberTable::decode(frame.payload), Some(next));

    // What a removed node sends is not given out, whatever arrives.
    let mut link = Link::new(hello(1), None);
    let without = began().change(&remove(2)).unwrap();
    link.push(&greeting(2));
    assert_eq!(link.next_frame(&without), Ok(None));
    assert!(link.refused());
    assert_eq!(link.peer(), Some(2));
    link.push(&greeting(2)[HELLO_LEN..]);
    assert_eq!(link.next_frame(&began()), Ok(None), "for good");
    // A member is removed while its frames are being read.
    let mut link = Link::new(hello(1), None);
    link.push(&greeting(2));
    link.push(&greeting(2)[HELLO_LEN..]);
    assert!(matches!(link.next_frame(&began()), Ok(Some(_))));
    assert_eq!(link.next_frame(&without), Ok(None));
    assert!(link.refused());
}

// ---- what the nodes say of their cluster ----

/// Two nodes of a cluster of two, each with the connections of its shard.
/// The shards wait for the founding.
struct Pair {
    shards: [Shard<u32>; 2],
    links: [Links; 2],
    /// What was sent and has not arrived, by the node it is for.
    sent: [Vec<(u64, Vec<u8>)>; 2],
}

impl Pair {
    fn new(says: [Says; 2], members: [MemberTable; 2]) -> Self {
        let [one, two] = members;
        let shard = |node: u64, members: MemberTable| {
            let mut config = settings(node, 1, 0);
            config.node.members = members;
            config.founded = false;
            let (mut shard, start) = Shard::open(config, None, &[], &silent()).unwrap();
            shard.wal_synced(0, start.end);
            shard
        };
        let mut links = [1, 2].map(|node| Links::new(hello(node), 40 + node));
        for (links, says) in links.iter_mut().zip(says) {
            links.say(says);
        }
        Self {
            shards: [shard(1, one), shard(2, two)],
            links,
            sent: Default::default(),
        }
    }

    /// Node 1 makes a connection to node 2, which accepts it.
    fn connect(&mut self, connection: u64) {
        self.links[0].open(connection, Some(2));
        self.links[1].open(connection, None);
    }

    /// Each node sends what it has to say.
    fn route(&mut self) {
        for at in 0..2 {
            let mut out = Output::new();
            self.links[at].route(&mut out, &self.shards[at]);
            self.sent[1 - at].extend(out.sends);
        }
    }

    /// What was sent to node `at + 1` arrives. Returns what it learns.
    fn arrive(&mut self, at: usize) -> Result<Vec<LinkNews>, LinkError> {
        let mut result = Ok(());
        for (connection, bytes) in std::mem::take(&mut self.sent[at]) {
            let received = self.links[at].received(connection, &bytes, &mut self.shards[at]);
            result = result.and(received);
        }
        result.map(|()| self.links[at].take_news())
    }

    /// Everything said arrives, until there is nothing more to say.
    fn talk(&mut self) -> [Vec<LinkNews>; 2] {
        let mut news = <[Vec<LinkNews>; 2]>::default();
        for _ in 0..4 {
            self.route();
            for (at, news) in news.iter_mut().enumerate() {
                news.extend(self.arrive(at).unwrap());
            }
        }
        assert!(self.sent.iter().all(Vec::is_empty), "they go on talking");
        news
    }
}

/// What a founder of two nodes says at first.
fn alone(node: u64, number: u64) -> Says {
    Founding::new(node, &[1, 2], Record::founder(node, &[1, 2], number)).says()
}

/// What the only founder of a cluster says.
fn only(node: u64, number: u64) -> Says {
    Founding::new(node, &[node], Record::founder(node, &[node], number)).says()
}

#[test]
fn what_a_node_says_of_the_founding_counts_as_an_answer_only() {
    let two = MemberTable::from_ids(&[1, 2], &[]);
    let (one, other) = (alone(1, 11), alone(2, 22));
    let mut pair = Pair::new([one.clone(), other.clone()], [two.clone(), two]);
    pair.connect(5);
    // The first word of each crosses that of the other, and answers
    // nothing.
    pair.route();
    assert_eq!(pair.arrive(0), Ok(vec![]));
    assert_eq!(pair.arrive(1), Ok(vec![]));
    let heard = |from, order, says: &Says| LinkNews::Says {
        from,
        order,
        says: says.clone(),
    };
    let news = pair.talk();
    assert_eq!(news[0], [heard(2, 1, &other)]);
    assert_eq!(news[1], [heard(1, 1, &one)]);
    // What changes is said again, once.
    let next = alone(2, 23);
    pair.links[1].say(next.clone());
    pair.links[1].say(next.clone());
    let news = pair.talk();
    assert_eq!(news[0], [heard(2, 1, &next)]);
    assert!(news[1].is_empty());

    // On another connection both have to answer again. The one before is
    // told from it, also by what its end says.
    pair.connect(6);
    let news = pair.talk();
    assert_eq!(news[0], [heard(2, 2, &next)]);
    assert_eq!(news[1], [heard(1, 2, &one)]);
    pair.links[0].close(5);
    let lost = LinkNews::Lost { from: 2, order: 1 };
    assert_eq!(pair.links[0].take_news(), [lost]);
    // Nothing of this was for the shards.
    for shard in &pair.shards {
        assert_eq!(shard.stats(), Stats::default());
        assert!(shard.held());
    }
}

#[test]
fn what_does_not_read_as_a_word_of_the_founding_ends_the_connection() {
    let mut said = [7u64.to_le_bytes(), 0u64.to_le_bytes()].concat();
    Says::of(Record::unmarked()).encode(&mut said);
    let begins = |nonce: u64| [&nonce.to_le_bytes()[..], &said[8..]].concat();
    let cases = [
        vec![said[..said.len() - 1].to_vec()],
        vec![[&said[..], &[0]].concat()],
        vec![b"short".to_vec()],
        vec![begins(0)],
        vec![begins(7), begins(0)],
    ];
    for frames in cases {
        let (mut shard, mut links) = linked(began());
        links.open(1, None);
        let mut bytes = Vec::new();
        hello(2).encode(&mut bytes);
        for frame in &frames {
            encode_frame(&mut bytes, FrameKind::Founding, 0, frame).unwrap();
        }
        let received = links.received(1, &bytes, &mut shard);
        assert_eq!(received, Err(LinkError::Founding), "{frames:?}");
        assert!(links.is_empty());
    }
}

/// Takes what the connections of a node have shown to its founding.
fn learn(founding: &mut Founding, news: Vec<LinkNews>) {
    for news in news {
        match news {
            LinkNews::Says { from, order, says } => founding.hear(from, order, says).unwrap(),
            LinkNews::Lost { from, order } => founding.lost(from, order),
            _ => unreachable!("{news:?}"),
        }
    }
}

/// Two nodes of three that found a cluster, and the connections between
/// them, in the middle of an order of events.
#[derive(Clone, Debug)]
struct Talk {
    links: [Links; 2],
    founding: [Founding; 2],
    /// By node and connection: what is on its way to the node, in pieces;
    /// an empty one is the end of the connection.
    sent: [Vec<VecDeque<Vec<u8>>>; 2],
    /// By node and connection: whether the node has it, had it, or is still
    /// to learn of it.
    has: [Vec<Option<bool>>; 2],
    /// Node 2 was started again, on an empty disk.
    again: bool,
}

#[derive(Clone, Copy, Debug)]
enum Turn {
    /// The node learns that the connection is there.
    Open(usize, usize),
    /// The next piece arrives.
    Arrive(usize, usize),
    /// The node ends the connection.
    Close(usize, usize),
    /// Node 2 ends, and is started on an empty disk.
    Again,
}

const FOUNDERS: [u64; 3] = [1, 2, 3];

/// What node `at + 1` begins with, with the number `number`.
fn begins(at: usize, number: u64) -> (Links, Founding) {
    let node = at as u64 + 1;
    let founding = Founding::new(node, &FOUNDERS, Record::founder(node, &FOUNDERS, number));
    let mut links = Links::new(hello(node), number);
    links.say(founding.says());
    (links, founding)
}

impl Talk {
    fn new(connections: usize) -> Self {
        let [(one, first), (two, second)] = [begins(0, 11), begins(1, 12)];
        Self {
            links: [one, two],
            founding: [first, second],
            sent: [
                vec![VecDeque::new(); connections],
                vec![VecDeque::new(); connections],
            ],
            has: [vec![None; connections], vec![None; connections]],
            again: false,
        }
    }

    /// What can happen next. `closes` is the connection that either node
    /// may end at any time; with `restarts`, the last connection is made by
    /// node 2 after it was started again.
    fn turns(&self, closes: Option<usize>, restarts: bool) -> Vec<Turn> {
        let mut turns = Vec::new();
        let last = self.has[0].len() - 1;
        for at in 0..2 {
            for (connection, has) in self.has[at].iter().enumerate() {
                let there = !restarts || self.again || connection != last;
                match has {
                    None if there => turns.push(Turn::Open(at, connection)),
                    Some(true) => {
                        if !self.sent[at][connection].is_empty() {
                            turns.push(Turn::Arrive(at, connection));
                        }
                        if closes == Some(connection) {
                            turns.push(Turn::Close(at, connection));
                        }
                    }
                    _ => {}
                }
            }
        }
        if restarts && !self.again {
            turns.push(Turn::Again);
        }
        turns
    }

    fn take(&mut self, turn: Turn, shards: &mut [Shard<u32>; 2]) {
        let at = match turn {
            Turn::Open(at, connection) => {
                // Each node has made every second one.
                let expected = (connection % 2 == at).then_some(2 - at as u64);
                self.links[at].open(connection as u64, expected);
                self.has[at][connection] = Some(true);
                at
            }
            Turn::Arrive(at, connection) => {
                let piece = self.sent[at][connection].pop_front().unwrap();
                if piece.is_empty() {
                    self.close(at, connection);
                } else {
                    let links = &mut self.links[at];
                    links
                        .received(connection as u64, &piece, &mut shards[at])
                        .unwrap();
                }
                at
            }
            Turn::Close(at, connection) => {
                self.close(at, connection);
                self.sent[1 - at][connection].push_back(Vec::new());
                at
            }
            Turn::Again => {
                // What it had sent may still arrive.
                for connection in 0..self.has[1].len() - 1 {
                    self.has[1][connection] = Some(false);
                    self.sent[1][connection].clear();
                    self.sent[0][connection].push_back(Vec::new());
                }
                (self.links[1], self.founding[1]) = begins(1, 22);
                self.again = true;
                1
            }
        };
        let news = self.links[at].take_news();
        learn(&mut self.founding[at], news);
        self.links[at].ask(&self.founding[at].waits_for(), false);
        let mut out = Output::new();
        self.links[at].route(&mut out, &shards[at]);
        for (connection, mut bytes) in out.sends {
            let to = &mut self.sent[1 - at][connection as usize];
            // The handshake may arrive before what follows it.
            let first = bytes.starts_with(b"SCDBPEER");
            if first && bytes.len() > HELLO_LEN {
                let rest = bytes.split_off(HELLO_LEN);
                to.push_back(bytes);
                to.push_back(rest);
            } else {
                to.push_back(bytes);
            }
        }
    }

    fn close(&mut self, at: usize, connection: usize) {
        self.links[at].close(connection as u64);
        self.has[at][connection] = Some(false);
        self.sent[at][connection].clear();
    }
}

/// Goes through every order in which the events of `connections`
/// connections can reach two nodes, and returns the number of states. In
/// each in which nothing is on its way, a connection is open on both sides,
/// and each node has heard the other on it. With `restarts`, a node that was
/// heard after it lost its disk is not taken for the one before.
fn every_order(connections: usize, closes: Option<usize>, restarts: bool) -> usize {
    let mut shards = [1, 2].map(|node| {
        let mut config = settings(node, 1, 0);
        config.node.members = MemberTable::from_ids(&FOUNDERS, &[]);
        config.founded = false;
        Shard::open(config, None, &[], &silent()).unwrap().0
    });
    let mut seen = HashSet::new();
    let mut left = vec![(Talk::new(connections), Vec::new())];
    let mut ends = 0;
    while let Some((talk, way)) = left.pop() {
        // They do not ask each other for ever.
        assert!(way.len() < 80, "{way:?}");
        let turns = talk.turns(closes, restarts);
        let waits = turns.iter().all(|turn| matches!(turn, Turn::Close(..)));
        if waits {
            ends += 1;
            let open = |connection| talk.has.iter().all(|has| has[connection] == Some(true));
            assert!((0..connections).any(open), "{way:?}");
            for founding in &talk.founding {
                assert_eq!(founding.waits_for(), [3], "{way:?}");
            }
            let number = if restarts { 22 } else { 12 };
            assert_eq!(talk.founding[0].number_of(2), Some(number), "{way:?}");
        }
        for turn in turns {
            let mut next = talk.clone();
            next.take(turn, &mut shards);
            let mut way: Vec<Turn> = way.clone();
            way.push(turn);
            let before = talk.founding[0].number_of(2);
            let now = next.founding[0].number_of(2);
            assert!((before, now) != (Some(22), Some(12)), "{way:?}");
            if seen.insert(xxh3_64(format!("{next:?}").as_bytes())) {
                left.push((next, way));
            }
        }
    }
    assert!(ends > 0);
    seen.len()
}

/// As long as one connection between two nodes stays, each hears the other,
/// in whatever order the two connections that they make to each other at the
/// same time are opened, used and closed.
#[test]
fn a_connection_that_stays_is_heard_in_every_order_of_events() {
    for closes in [None, Some(0), Some(1)] {
        let states = every_order(2, closes, false);
        println!("two connections, {closes:?} may end: {states} states");
    }
    for (connections, closes) in [(2, None), (2, Some(0)), (3, None)] {
        let states = every_order(connections, closes, true);
        println!("{connections} connections, {closes:?} may end, a lost disk: {states} states");
    }
}

/// A question or its answer that is lost, which nothing known does on a
/// connection that stays, is asked again when the owner says so.
#[test]
fn a_question_without_an_answer_is_asked_again() {
    let [(one, mut founding), (two, _)] = [begins(0, 11), begins(1, 12)];
    let none = MemberTable::from_ids(&FOUNDERS, &[]);
    let mut pair = Pair::new([one.says.clone(), two.says.clone()], [none.clone(), none]);
    pair.connect(5);
    pair.route();
    // The handshake arrives, and nothing behind it.
    for (_, bytes) in pair.sent.iter_mut().flatten() {
        bytes.truncate(HELLO_LEN);
    }
    let [news, _] = pair.talk();
    learn(&mut founding, news);
    pair.links[0].ask(&founding.waits_for(), false);
    let [news, _] = pair.talk();
    learn(&mut founding, news);
    assert_eq!(founding.waits_for(), [2, 3]);
    pair.links[0].ask(&founding.waits_for(), true);
    let [news, _] = pair.talk();
    learn(&mut founding, news);
    assert_eq!(founding.waits_for(), [3]);
}

/// An answer that is taken only after its connection was asked again goes
/// with that connection all the same.
#[test]
fn an_answer_taken_after_asking_again_goes_with_its_connection() {
    let [(one, mut founding), (two, _)] = [begins(0, 11), begins(1, 12)];
    let none = MemberTable::from_ids(&FOUNDERS, &[]);
    let mut pair = Pair::new([one.says.clone(), two.says.clone()], [none.clone(), none]);
    pair.connect(5);
    let [news, _] = pair.talk();
    pair.links[0].ask(&founding.waits_for(), true);
    learn(&mut founding, news);
    assert_eq!(founding.waits_for(), [3]);
    pair.links[0].close(5);
    learn(&mut founding, pair.links[0].take_news());
    assert_eq!(founding.waits_for(), [2, 3], "node 2 is gone");
}

#[test]
fn a_node_without_a_mark_learns_from_the_members_whose_it_is() {
    let marked = only(1, 11);
    let joins = Says::of(Record::joining());
    // Node 2 is not a member yet.
    let one = MemberTable::from_ids(&[1], &[]);
    let members = [one.clone(), MemberTable::default()];
    let mut pair = Pair::new([marked.clone(), joins], members);
    pair.shards[0].founded(None, true);
    pair.connect(5);
    let news = pair.talk();
    let counted =
        |news: &[LinkNews]| news.contains(&LinkNews::CountedBy(marked.record.stage.clone()));
    assert!(!counted(&news[1]), "{news:?}");
    // It is added, and is told so.
    let added = one.change(&add(2)).unwrap();
    pair.shards[0].set_members(added.clone());
    let news = pair.talk();
    assert!(counted(&news[1]), "{news:?}");
    assert!(pair.shards[1].held() && pair.shards[1].members().is_empty());

    // Nothing else of node 1 is for its shard, before it has the mark.
    let frame = |pair: &mut Pair| {
        let mut bytes = Vec::new();
        encode_frame(&mut bytes, FrameKind::NodeState, 0, b"state").unwrap();
        pair.sent[1].push((5, bytes));
        pair.arrive(1).unwrap();
        pair.shards[1].stats().frames_refused
    };
    assert_eq!(frame(&mut pair), 0);
    let mut founding = Founding::new(2, &[], Record::joining());
    founding.counted_by(marked.record.stage.clone());
    assert_eq!(founding.says().founders, []);
    founding.to_record().unwrap();
    founding.recorded();
    // It can name the founders from here on.
    assert_eq!(founding.says().founders, [1]);
    pair.links[1].say(founding.says());
    pair.shards[1].founded(Some(Began::Join), true);
    let _ = pair.talk();
    assert_eq!(pair.shards[1].catching_up(), Some(Began::Join));
    assert_eq!(frame(&mut pair), 1);
}

/// A node that waits for the founding, or to be told whose member it is,
/// takes nothing but that it was removed.
#[test]
fn a_node_without_a_mark_is_told_that_it_was_removed() {
    let marked = only(1, 11);
    let gone = MemberTable::new(3, 2, MemberTable::from_ids(&[1], &[]).members().to_vec());
    let members = [gone.unwrap(), MemberTable::default()];
    let joins = Says::of(Record::joining());
    let mut pair = Pair::new([marked, joins], members);
    pair.shards[0].founded(None, true);
    pair.connect(5);
    pair.route();
    let _ = pair.arrive(1);
    let _ = pair.arrive(0);
    pair.route();
    let _ = pair.arrive(1);
    assert!(pair.shards[1].held() && pair.shards[1].removed());
}

#[test]
fn nodes_of_different_clusters_take_nothing_from_each_other() {
    let (one, other) = (only(1, 11), only(2, 22));
    let marks = [&one, &other].map(|says| says.record.mark().unwrap());
    let two = MemberTable::from_ids(&[1, 2], &[]);
    let alone = MemberTable::from_ids(&[1], &[]);
    // Node 2 counts node 1, which knows of node 2 as well or does not.
    for (ours, displaced) in [(alone, true), (two.clone(), false)] {
        let mut pair = Pair::new([one.clone(), other.clone()], [ours, two.clone()]);
        for shard in &mut pair.shards {
            shard.founded(None, true);
        }
        pair.connect(5);
        pair.route();
        let error = pair.arrive(0).unwrap_err();
        let stranger = LinkError::Stranger {
            ours: marks[0],
            theirs: marks[1],
        };
        assert_eq!(error, stranger);
        assert!(pair.links[0].is_empty());
        let news = pair.links[0].take_news();
        let says = LinkNews::Displaced {
            from: 2,
            theirs: marks[1],
            ours: marks[0],
        };
        assert_eq!(news.contains(&says), displaced, "{news:?}");
        assert_eq!(pair.shards[0].stats(), Stats::default());
    }
}

/// What a node says once on a connection is said again when it was
/// dropped on the way out.
#[test]
fn what_was_dropped_for_want_of_room_is_said_again() {
    let (shard, mut links) = linked(MemberTable::from_ids(&[1, 2], &[]));
    links.open(10, Some(2));
    let said = |links: &mut Links| {
        let mut out = Output::<u32>::new();
        links.route(&mut out, &shard);
        out.sends
    };
    let first = said(&mut links);
    assert!(said(&mut links).is_empty());
    // Of another connection, which is nothing to this one.
    links.unsent(11);
    assert!(said(&mut links).is_empty());
    links.unsent(10);
    let again = said(&mut links);
    // All but the handshake, which nothing can be sent before.
    assert_eq!(again[0].1, first[0].1[HELLO_LEN..]);
    assert!(said(&mut links).is_empty());
}

/// A shard that is held opens its log and does nothing: no ticks, nothing
/// of what arrives, no requests. When the cluster is founded it goes on
/// like one that has just started.
#[test]
fn a_shard_waits_for_the_founding() {
    let mut config = settings(1, 1, 0);
    config.node.members = MemberTable::from_ids(&[1], &[]);
    config.founded = false;
    let view = NodeView::new(1);
    let (mut shard, start) = Shard::<u32>::open(config, None, &[], &silent()).unwrap();
    shard.wal_synced(0, start.end);
    let mut out = Output::new();
    for _ in 0..100 {
        shard.tick(&view);
        pump(&mut shard, &mut out).unwrap();
        assert!(out.frames.is_empty());
    }
    assert_eq!((shard.group().term(), shard.leader()), (0, 0));
    assert_ne!(shard.status(), ShardStatus::Serving);
    shard.founded(None, true);
    assert!(!shard.held());
    for _ in 0..100 {
        shard.tick(&view);
        pump(&mut shard, &mut out).unwrap();
    }
    assert_eq!(shard.status(), ShardStatus::Serving);
    // Once is enough.
    shard.founded(Some(Began::Back), true);
    assert_eq!(shard.catching_up(), None);
}
