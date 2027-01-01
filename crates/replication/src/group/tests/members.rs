//! Changes of the members of a group: a member is added as a learner,
//! promoted, removed; members restart in between; and what the protocol
//! leaves to its caller.

use std::collections::BTreeSet;

use raft::eraftpb::MessageType;

use super::*;
use crate::log::KIND_NORMAL;

fn change(step: Step, id: u64) -> ConfChange {
    ConfChange {
        step,
        id,
        context: format!("address of {id}").into_bytes(),
    }
}

fn add(id: u64) -> ConfChange {
    change(Step::AddLearner, id)
}

fn promote(id: u64) -> ConfChange {
    change(Step::Promote, id)
}

fn remove(id: u64) -> ConfChange {
    change(Step::Remove, id)
}

fn members(voters: &[u64], learners: &[u64]) -> Members {
    Members::new(voters, learners)
}

/// `true` if `members` are what `change` makes them.
fn made(change: &ConfChange, members: &Members) -> bool {
    match change.step {
        Step::AddLearner => members.contains(change.id),
        Step::Promote => members.is_voter(change.id),
        Step::Remove => !members.contains(change.id),
    }
}

impl Cluster {
    /// Asks whoever leads for `change` until a leader has applied it,
    /// whatever happens to leaders on the way.
    fn reach(&mut self, change: &ConfChange) {
        for _ in 0..600 {
            let leader = self.elect();
            if made(change, self.group(leader).members()) {
                return;
            }
            let _ = self.group(leader).propose_conf(change);
            self.tick();
        }
        panic!("{change:?} was not made");
    }

    /// Proposes a write on whoever leads; it may get lost.
    fn write(&mut self, data: &[u8]) {
        let leader = self.elect();
        let _ = self.group(leader).propose(data.to_vec());
        self.tick();
    }

    /// The leader and its members, once every member the leader counts has
    /// applied what the leader has and found the same members.
    fn agree(&mut self) -> (u64, Members) {
        for _ in 0..300 {
            let leader = self.elect();
            let group = self.group(leader);
            let (applied, table) = (group.applied_index(), group.members().clone());
            let all = table.voters().iter().chain(table.learners());
            let alike = all.clone().all(|id| {
                let node = &self.nodes[(*id - 1) as usize];
                node.group.as_ref().is_some_and(|group| {
                    group.applied_index() == applied && *group.members() == table
                })
            });
            if alike && table.is_voter(leader) && applied == self.group(leader).commit_index() {
                return (leader, table);
            }
            self.tick();
        }
        panic!("the members do not come to agree");
    }

    fn up(&self, id: u64) -> &Group {
        self.nodes[(id - 1) as usize].group.as_ref().unwrap()
    }
}

// ---------------------------------------------------------------------
// The steps.
// ---------------------------------------------------------------------

#[test]
fn a_node_is_added_as_a_learner_promoted_and_removed() {
    let mut cluster = Cluster::new(3, 101);
    cluster.disk_checked = true;
    let leader = cluster.elect();
    cluster.propose(leader, b"before");
    cluster.tick();

    // A learner: it is sent the log from its beginning and applies it.
    assert_eq!(cluster.join(), 4);
    assert!(cluster.group(4).members().is_empty());
    let added = cluster.group(leader).propose_conf(&add(4)).unwrap();
    assert!(cluster.group(leader).conf_pending());
    cluster.ticks(3);
    assert!(!cluster.group(leader).conf_pending());
    let table = members(&[1, 2, 3], &[4]);
    for id in 1..=4 {
        assert_eq!(cluster.group(id).members(), &table, "member {id}");
        let applied = ConfApplied {
            change: add(4),
            members: table.clone(),
        };
        assert_eq!(cluster.node(id).changes, [(added, Ok(applied))]);
        assert_eq!(cluster.node(id).last_applied(), added);
        assert_eq!(cluster.group(id).votes(), id != 4);
    }
    let payloads = cluster.node(leader).payloads();
    assert_eq!(payloads.len(), 2, "a write and the change");
    assert_eq!(cluster.node(4).payloads(), payloads);
    assert_eq!(cluster.group(leader).matched(4), Some(added));
    assert_eq!(cluster.group(4).matched(leader), None);

    // It does not count: what only the leader and the learner hold is not
    // committed.
    let others: Vec<u64> = (1..=3).filter(|id| *id != leader).collect();
    cluster.cut = others.clone();
    let alone = cluster.propose(leader, b"leader and learner");
    cluster.ticks(3);
    assert_eq!(cluster.group(leader).matched(4), Some(alone));
    assert_eq!(cluster.group(leader).commit_index(), added);
    cluster.cut.clear();
    cluster.ticks(2);
    assert_eq!(cluster.group(leader).commit_index(), alone);

    // A voter: it counts, and can lead.
    let promoted = cluster.group(leader).propose_conf(&promote(4)).unwrap();
    cluster.ticks(3);
    let table = members(&[1, 2, 3, 4], &[]);
    for id in 1..=4 {
        assert_eq!(cluster.group(id).members(), &table, "member {id}");
        assert!(cluster.group(id).votes());
    }
    // Three of four: the leader, the new voter and one of the old ones.
    cluster.cut = vec![others[0]];
    let three = cluster.propose(leader, b"three of four");
    cluster.ticks(2);
    assert_eq!(cluster.group(leader).commit_index(), three);
    // Two of four are not enough.
    cluster.cut = others.clone();
    let two = cluster.propose(leader, b"two of four");
    cluster.ticks(3);
    assert_eq!(cluster.group(leader).commit_index(), three);
    cluster.cut.clear();
    cluster.ticks(2);
    assert_eq!(cluster.group(leader).commit_index(), two);
    cluster.group(4).take_over();
    assert_eq!(cluster.elect(), 4);

    // Removed: the others go on without it, and it is told nothing more.
    let gone = others[0];
    let removed = cluster.group(4).propose_conf(&remove(gone)).unwrap();
    assert!(removed > promoted);
    cluster.ticks(3);
    let table = members(&[leader, others[1], 4], &[]);
    for id in 1..=4 {
        assert_eq!(cluster.group(id).members(), &table, "member {id}");
        assert_eq!(cluster.group(id).votes(), id != gone);
    }
    let after = cluster.propose(4, b"after");
    cluster.ticks(3);
    for id in 1..=4 {
        let expected = if id == gone { removed } else { after };
        assert_eq!(cluster.node(id).last_applied(), expected, "member {id}");
    }
    // The node that was removed stays quiet, also when it is asked to
    // lead.
    let term = cluster.group(4).term();
    cluster.group(gone).campaign();
    cluster.group(gone).take_over();
    cluster.ticks(60);
    assert_eq!(cluster.group(gone).role(), Role::Follower);
    assert_eq!(cluster.leader(), Some(4));
    assert_eq!(cluster.group(4).term(), term);
}

#[test]
fn a_change_comes_back_with_its_context_when_it_is_applied() {
    let mut cluster = Cluster::new(3, 102);
    let leader = cluster.elect();
    cluster.join();
    let mut change = add(4);
    change.context = vec![0, 255, 7, 0];
    let index = cluster.group(leader).propose_conf(&change).unwrap();
    cluster.ticks(2);
    assert!(cluster.up(leader).log().is_conf(index));
    assert!(!cluster.up(leader).log().is_conf(index - 1));
    for id in 1..=4 {
        let (at, outcome) = cluster.node(id).changes[0].clone();
        assert_eq!(at, index);
        assert_eq!(outcome.unwrap().change, change);
    }

    // An empty context as well.
    let mut change = promote(4);
    change.context = Vec::new();
    cluster.group(leader).propose_conf(&change).unwrap();
    cluster.ticks(2);
    let (_, outcome) = cluster.node(4).changes[1].clone();
    assert_eq!(outcome.unwrap().change, change);
}

#[test]
fn a_ready_names_the_changes_among_its_entries() {
    let (mut group, mut wal, mut segment) = alone(|_| {});
    group.campaign();
    let first = group.ready(&mut wal, &mut segment).unwrap();
    group.persisted(first.number);
    let second = group.ready(&mut wal, &mut segment).unwrap();
    assert_eq!(second.committed.len(), 1);
    assert_eq!(second.conf_changes, []);
    group.applied(1);
    assert_eq!(group.propose(b"a".to_vec()), Ok(2));
    assert_eq!(group.propose_conf(&add(2)), Ok(3));
    assert_eq!(group.propose(b"b".to_vec()), Ok(4));
    let third = group.ready(&mut wal, &mut segment).unwrap();
    group.persisted(third.number);
    let fourth = group.ready(&mut wal, &mut segment).unwrap();
    let indices: Vec<u64> = fourth.committed.iter().map(|entry| entry.index).collect();
    assert_eq!(indices, [2, 3, 4]);
    assert_eq!(fourth.conf_changes, [3]);
    // The entry holds the change as the protocol writes it; the group
    // reads it.
    assert!(!fourth.committed[1].data.is_empty());
    group.applied(2);
    let applied = group.apply_conf_change(3).unwrap();
    assert_eq!(applied.change, add(2));
    assert_eq!(applied.members, members(&[1], &[2]));
    assert_eq!(group.members(), &applied.members);
    group.applied(3);
    group.applied(4);
}

#[test]
fn the_changes_are_found_in_the_log_where_a_ready_does_not_carry_the_entries() {
    let (mut group, mut wal, mut segment) = alone(|config| config.committed_in_ready = false);
    group.campaign();
    let first = group.ready(&mut wal, &mut segment).unwrap();
    group.persisted(first.number);
    let second = group.ready(&mut wal, &mut segment).unwrap();
    assert_eq!(second.committed_to, Some(1));
    group.applied(1);
    assert_eq!(group.propose_conf(&add(2)), Ok(2));
    assert_eq!(group.propose(b"a".to_vec()), Ok(3));
    let third = group.ready(&mut wal, &mut segment).unwrap();
    group.persisted(third.number);
    let fourth = group.ready(&mut wal, &mut segment).unwrap();
    assert_eq!(fourth.committed, []);
    assert_eq!(fourth.conf_changes, []);
    assert_eq!(fourth.committed_to, Some(3));
    let kinds: Vec<bool> = (1..=3).map(|index| group.log().is_conf(index)).collect();
    assert_eq!(kinds, [false, true, false]);
    assert_eq!(group.apply_conf_change(2).unwrap().change, add(2));
    group.applied(2);
    group.applied(3);
    assert_eq!(group.members(), &members(&[1], &[2]));
}

#[test]
#[should_panic(expected = "in the order of the log")]
fn a_change_is_applied_when_its_turn_comes_and_not_before() {
    let (mut group, mut wal, mut segment) = alone(|_| {});
    group.campaign();
    let first = group.ready(&mut wal, &mut segment).unwrap();
    group.persisted(first.number);
    let _ = group.ready(&mut wal, &mut segment).unwrap();
    group.applied(1);
    group.propose(b"a".to_vec()).unwrap();
    group.propose_conf(&add(2)).unwrap();
    let third = group.ready(&mut wal, &mut segment).unwrap();
    group.persisted(third.number);
    let _ = group.ready(&mut wal, &mut segment).unwrap();
    // Entry 2 is not applied yet.
    let _ = group.apply_conf_change(3);
}

#[test]
fn a_learner_and_a_node_that_joins_never_ask_to_be_elected() {
    let mut cluster = Cluster::new(3, 103);
    let leader = cluster.elect();
    cluster.join();
    cluster.join();
    cluster.group(leader).propose_conf(&add(4)).unwrap();
    cluster.ticks(3);
    assert_eq!(cluster.group(4).members(), &members(&[1, 2, 3], &[4]));
    assert!(cluster.group(5).members().is_empty());
    let term = cluster.group(leader).term();

    // Without any voter, for many election timeouts.
    cluster.cut = vec![1, 2, 3];
    for round in 0..100 {
        if round % 10 == 0 {
            cluster.group(4).campaign();
            cluster.group(5).campaign();
            cluster.group(4).take_over();
            cluster.group(5).take_over();
        }
        cluster.tick();
        for id in [4, 5] {
            assert_eq!(cluster.group(id).role(), Role::Follower);
            assert_eq!(cluster.group(id).term(), term.min(cluster.group(id).term()));
            assert!(!cluster.group(id).votes());
            assert!(!cluster.group(id).in_contact());
            assert!(!cluster.group(id).serving());
        }
    }
    // A node that has not been added has heard nothing at all.
    assert_eq!(cluster.group(5).term(), 0);
    assert_eq!(cluster.group(5).log().last_index(), 0);
}

#[test]
fn a_change_that_does_not_fit_the_members_is_ignored_by_every_member_alike() {
    // No leader that runs this code proposes one; the protocol alone would
    // take it.
    let mut cluster = Cluster::new(3, 104);
    let leader = cluster.elect();
    cluster.join();
    cluster.tick();
    let before = cluster.group(leader).log().last_index();
    // A node that is not a learner made a voter in one step.
    cluster.group(leader).hand_conf(&promote(4)).unwrap();
    cluster.ticks(2);
    // A change of two members.
    let table = members(&[1, 2, 3], &[]);
    let mut two = add(4).encode(&table);
    two.changes.push(add(5).single().changes.remove(0));
    cluster
        .group(leader)
        .raw
        .propose_conf_change(Vec::new(), two)
        .unwrap();
    cluster.ticks(2);
    // The removal of a node that is not a member.
    cluster.group(leader).hand_conf(&remove(9)).unwrap();
    cluster.ticks(2);
    for id in 1..=3 {
        assert_eq!(
            cluster.node(id).changes,
            [
                (before + 1, Err(ConfIgnored::Unfit(Unfit::NotLearner))),
                (before + 2, Err(ConfIgnored::Unreadable)),
                (before + 3, Err(ConfIgnored::Unfit(Unfit::NotMember))),
            ]
        );
        assert_eq!(cluster.group(id).members(), &members(&[1, 2, 3], &[]));
        assert_eq!(cluster.node(id).last_applied(), before + 3);
    }
    // The group goes on.
    let index = cluster.propose(leader, b"after");
    cluster.ticks(2);
    for id in 1..=3 {
        assert_eq!(cluster.node(id).last_applied(), index);
    }
}

// ---------------------------------------------------------------------
// What a leader checks before it proposes: the protocol does not say when
// it refuses a change.
// ---------------------------------------------------------------------

#[test]
fn the_protocol_replaces_a_change_it_does_not_want_and_reports_success() {
    let mut cluster = Cluster::new(3, 110);
    let leader = cluster.elect();
    cluster.join();
    cluster.join();
    cluster.tick();
    let before = cluster.group(leader).log().last_index();
    let raw = &mut cluster.group(leader).raw;
    let table = members(&[1, 2, 3], &[]);
    raw.propose_conf_change(Vec::new(), add(4).encode(&table))
        .unwrap();
    // The first is not applied yet. The second is taken, the protocol
    // says, ...
    raw.propose_conf_change(Vec::new(), add(5).encode(&table))
        .unwrap();
    cluster.ticks(3);
    // ... and what is in the log is an entry without anything.
    let log = cluster.up(leader).log();
    assert!(log.is_conf(before + 1));
    let second = log.entry(before + 2).unwrap();
    assert_eq!((second.kind, second.data.len()), (KIND_NORMAL, 0));
    assert_eq!(cluster.group(leader).members(), &members(&[1, 2, 3], &[4]));
}

#[test]
fn a_change_that_the_protocol_replaced_is_reported_as_dropped() {
    let mut cluster = Cluster::new(3, 111);
    let leader = cluster.elect();
    cluster.join();
    cluster.join();
    cluster.tick();
    let before = cluster.group(leader).log().last_index();
    // Past the checks of `propose_conf`, as if they had missed something.
    assert_eq!(cluster.group(leader).hand_conf(&add(4)), Ok(before + 1));
    assert_eq!(
        cluster.group(leader).hand_conf(&add(5)),
        Err(ConfError::Dropped)
    );
    assert_eq!(
        cluster.group(leader).hand_conf(&promote(4)),
        Err(ConfError::Dropped)
    );
    cluster.ticks(3);
    for id in 1..=4 {
        assert_eq!(cluster.group(id).members(), &members(&[1, 2, 3], &[4]));
        assert_eq!(cluster.node(id).changes.len(), 1);
    }
    assert!(cluster.group(5).members().is_empty());
}

#[test]
fn one_change_is_under_way_at_a_time() {
    let mut cluster = Cluster::new(3, 112);
    let leader = cluster.elect();
    cluster.join();
    cluster.join();
    cluster.tick();
    cluster.hold = true;
    let first = cluster.group(leader).propose_conf(&add(4)).unwrap();
    let last = |cluster: &mut Cluster| cluster.group(leader).raw.raft.raft_log.last_index();
    // Whatever the next is, also one that would not fit.
    for next in [add(5), add(4), promote(4), remove(2), remove(9)] {
        assert_eq!(
            cluster.group(leader).propose_conf(&next),
            Err(ConfError::Pending)
        );
        assert_eq!(last(&mut cluster), first, "nothing was added to the log");
    }
    // Committed is not applied: the leader's own disk is behind.
    cluster.node(leader).auto_sync = false;
    cluster.hold = false;
    cluster.pump();
    assert_eq!(cluster.group(leader).commit_index(), first);
    assert_eq!(cluster.group(leader).applied_index(), first - 1);
    assert_eq!(
        cluster.group(leader).propose_conf(&add(5)),
        Err(ConfError::Pending)
    );
    cluster.sync(leader);
    cluster.pump();
    assert_eq!(cluster.group(leader).applied_index(), first);
    assert_eq!(cluster.group(leader).propose_conf(&add(5)), Ok(first + 1));
    cluster.node(leader).auto_sync = true;
    cluster.ticks(3);
    assert_eq!(
        cluster.group(5).members(),
        &members(&[1, 2, 3], &[4, 5]),
        "both, one behind the other"
    );
}

#[test]
fn only_a_leader_that_has_applied_an_entry_of_its_term_takes_a_change() {
    let (mut cluster, leader) = leader_before_its_first_commit(113);
    cluster.join();
    let follower = if leader == 1 { 2 } else { 1 };
    assert_eq!(
        cluster.group(follower).propose_conf(&add(4)),
        Err(ConfError::NotLeader(NotLeader { leader }))
    );
    // Elected, and what it held when it was elected is not committed: it
    // cannot tell which changes are among it.
    assert_eq!(
        cluster.group(leader).propose_conf(&add(4)),
        Err(ConfError::NewTerm)
    );
    assert_eq!(cluster.group(leader).raw.raft.raft_log.last_index(), 1);
    cluster.hold = false;
    cluster.pump();
    assert_eq!(cluster.group(leader).propose_conf(&add(4)), Ok(2));

    // Nor one that is handing leadership over.
    cluster.ticks(3);
    cluster.hold = true;
    cluster.group(leader).transfer_leader(follower);
    assert_eq!(cluster.group(leader).transferring(), Some(follower));
    assert_eq!(
        cluster.group(leader).propose_conf(&promote(4)),
        Err(ConfError::Transferring)
    );
    cluster.hold = false;
    cluster.pump();
    assert_eq!(cluster.elect(), follower);
    // The next leader has to apply an entry of its own first as well; it
    // has by now.
    assert!(cluster.group(follower).propose_conf(&promote(4)).is_ok());
    cluster.ticks(3);
    assert_eq!(cluster.group(4).members(), &members(&[1, 2, 3, 4], &[]));
}

#[test]
fn a_change_that_does_not_fit_the_members_is_not_proposed() {
    let mut cluster = Cluster::new(3, 114);
    let leader = cluster.elect();
    cluster.join();
    cluster.group(leader).propose_conf(&add(4)).unwrap();
    cluster.ticks(3);
    let before = cluster.group(leader).log().last_index();
    let unfit = [
        (add(0), Unfit::NoId),
        (add(2), Unfit::Member),
        (add(4), Unfit::Member),
        (promote(2), Unfit::NotLearner),
        (promote(5), Unfit::NotLearner),
        (remove(5), Unfit::NotMember),
    ];
    for (change, why) in unfit {
        assert_eq!(
            cluster.group(leader).propose_conf(&change),
            Err(ConfError::Unfit(why)),
            "{change:?}"
        );
    }
    cluster.ticks(2);
    assert_eq!(cluster.group(leader).log().last_index(), before);

    // The last voter stays, with or without learners.
    let mut one = Cluster::new(1, 115);
    assert_eq!(one.elect(), 1);
    one.join();
    assert_eq!(
        one.group(1).propose_conf(&remove(1)),
        Err(ConfError::Unfit(Unfit::LastVoter))
    );
    one.group(1).propose_conf(&add(2)).unwrap();
    one.ticks(2);
    assert_eq!(
        one.group(1).propose_conf(&remove(1)),
        Err(ConfError::Unfit(Unfit::LastVoter))
    );
    // A second voter makes the first one removable.
    one.group(1).propose_conf(&promote(2)).unwrap();
    one.ticks(2);
    assert!(one.group(1).propose_conf(&remove(1)).is_ok());
}

// ---------------------------------------------------------------------
// A leader that is removed. The protocol leaves it in place.
// ---------------------------------------------------------------------

#[test]
fn a_leader_that_removes_itself_hands_leadership_over() {
    let mut cluster = Cluster::new(3, 120);
    cluster.disk_checked = true;
    let leader = cluster.elect();
    let others: Vec<u64> = (1..=3).filter(|id| *id != leader).collect();
    cluster.propose(leader, b"before");
    cluster.tick();
    let term = cluster.group(leader).term();
    let removed = cluster.group(leader).propose_conf(&remove(leader)).unwrap();
    cluster.pump();

    // It has applied its removal, and does not lead any more.
    let group = cluster.group(leader);
    assert_eq!(group.members(), &members(&others, &[]));
    assert_eq!(group.role(), Role::Follower);
    assert!(!group.votes());
    assert!(!group.serving());
    assert_eq!(group.propose(b"no".to_vec()), Err(Dropped));
    assert_eq!(
        group.propose_conf(&remove(others[0])),
        Err(ConfError::NotLeader(NotLeader { leader: 0 }))
    );
    assert_eq!(cluster.node(leader).role, (Role::Follower, 0));

    // It asks a voter that holds its log to take over, again at the next
    // tick: no election timeout passes.
    cluster.tick();
    let next = cluster.leader().unwrap();
    assert!(others.contains(&next));
    assert!(cluster.settled_on(next));
    assert_eq!(cluster.group(next).term(), term + 1);

    // The two that are left commit by themselves.
    let after = cluster.propose(next, b"after");
    cluster.ticks(2);
    for id in &others {
        assert_eq!(cluster.node(*id).last_applied(), after);
    }
    assert_eq!(cluster.node(leader).last_applied(), removed);
    // The removed node never asks to be elected, and what it goes on
    // asking for a while changes nothing.
    cluster.ticks(100);
    assert_eq!(cluster.leader(), Some(next));
    assert_eq!(cluster.group(next).term(), term + 1);
    assert_eq!(cluster.group(leader).role(), Role::Follower);
    assert_eq!(cluster.group(leader).term(), term);
    assert!(cluster.network.is_empty());
}

#[test]
fn a_removed_leader_asks_again_while_no_voter_can_take_over() {
    let mut cluster = Cluster::new(3, 121);
    let leader = cluster.elect();
    let others: Vec<u64> = (1..=3).filter(|id| *id != leader).collect();
    cluster.tick();
    let term = cluster.group(leader).term();
    cluster.hold = true;
    let removed = cluster.group(leader).propose_conf(&remove(leader)).unwrap();
    // The others acknowledge the entry; the leader commits and applies it.
    cluster.pump();
    cluster.deliver_where(|m| m.to != leader);
    cluster.pump();
    cluster.deliver_where(|m| m.to == leader);
    cluster.pump();
    assert_eq!(cluster.group(leader).role(), Role::Follower);
    for id in &others {
        assert!(cluster.group(*id).commit_index() < removed);
    }
    // What says that the entry is committed reaches the others together
    // with the request to take over. They have not applied the removal
    // when they read the request, and the protocol does not let a member
    // ask for votes while a change waits to be applied.
    let sent: Vec<Message> = cluster.network.iter().cloned().collect();
    let asked: Vec<&Message> = sent
        .iter()
        .filter(|m| m.get_msg_type() == MessageType::MsgTimeoutNow)
        .collect();
    assert_eq!(asked.len(), 1, "{:?}", kinds(&sent));
    assert!(others.contains(&asked[0].to));
    let queued = std::mem::take(&mut cluster.network);
    for message in queued {
        cluster.deliver(message);
    }
    cluster.pump();
    for id in &others {
        assert_eq!(cluster.group(*id).role(), Role::Follower);
        assert_eq!(cluster.group(*id).term(), term);
        assert_eq!(cluster.group(*id).members(), &members(&others, &[]));
    }

    // The next tick asks again, and now the voter can.
    cluster.hold = false;
    cluster.tick();
    assert_eq!(cluster.leader(), Some(asked[0].to));
    assert_eq!(cluster.group(asked[0].to).term(), term + 1);
}

#[test]
fn a_removed_leader_that_reaches_no_voter_is_replaced_after_an_election_timeout() {
    let mut cluster = Cluster::new(3, 122);
    let leader = cluster.elect();
    cluster.tick();
    let term = cluster.group(leader).term();
    cluster.hold = true;
    cluster.group(leader).propose_conf(&remove(leader)).unwrap();
    cluster.pump();
    cluster.deliver_where(|m| m.to != leader);
    cluster.pump();
    cluster.deliver_where(|m| m.to == leader);
    cluster.pump();
    assert_eq!(cluster.group(leader).role(), Role::Follower);
    // Nothing of what it sends from here on arrives.
    cluster.network.clear();
    cluster.cut = vec![leader];
    cluster.hold = false;
    cluster.ticks(cluster.election_ticks - 1);
    assert_eq!(cluster.leader(), None);
    // The others elect one of themselves, with the members they have:
    // they still count the old leader, and do not need it.
    let next = cluster.elect();
    assert_ne!(next, leader);
    assert!(cluster.group(next).term() > term);
    cluster.cut.clear();
    cluster.ticks(50);
    assert_eq!(cluster.leader(), Some(next));
    assert_eq!(cluster.group(next).members().voters().len(), 2);
    assert_eq!(cluster.group(leader).role(), Role::Follower);
}

// ---------------------------------------------------------------------
// Contact with a majority.
// ---------------------------------------------------------------------

#[test]
fn contact_is_counted_over_the_voters_the_leader_has_applied() {
    // An election timeout of 40 ticks, so that the leader does not give up
    // while this looks at it; contact is asked for within 10.
    let mut cluster = Cluster::build(3, Some(130), 40);
    let leader = cluster.elect();
    let (a, b) = match leader {
        1 => (2, 3),
        2 => (1, 3),
        _ => (1, 2),
    };
    cluster.join();
    cluster.group(leader).propose_conf(&add(4)).unwrap();
    cluster.ticks(3);

    // A learner that answers is no contact with a voter.
    cluster.cut = vec![a, b];
    cluster.ticks(11);
    assert_eq!(cluster.group(leader).role(), Role::Leader);
    assert!(!cluster.group(leader).in_contact());
    cluster.cut.clear();
    cluster.ticks(2);
    assert!(cluster.group(leader).serving());

    // Four voters: three are a majority, two are not.
    cluster.group(leader).propose_conf(&promote(4)).unwrap();
    cluster.ticks(3);
    cluster.cut = vec![a];
    cluster.ticks(15);
    assert!(cluster.group(leader).serving());
    cluster.cut = vec![a, b];
    cluster.ticks(11);
    assert!(!cluster.group(leader).in_contact());
    cluster.cut.clear();
    cluster.ticks(2);

    // Two voters: both. Then one of three that are left is not missed.
    cluster.group(leader).propose_conf(&remove(a)).unwrap();
    cluster.ticks(3);
    cluster.group(leader).propose_conf(&remove(b)).unwrap();
    cluster.ticks(3);
    assert_eq!(cluster.group(leader).members(), &members(&[leader, 4], &[]));
    assert!(cluster.group(leader).serving());
    cluster.cut = vec![4];
    cluster.ticks(11);
    assert!(!cluster.group(leader).in_contact());
    // The nodes that were removed do not make up for it.
    cluster.cut.clear();
    cluster.ticks(2);
    assert!(cluster.group(leader).serving());
}

#[test]
fn a_learner_that_is_promoted_counts_from_its_last_answer() {
    let mut cluster = Cluster::new(1, 131);
    assert_eq!(cluster.elect(), 1);
    cluster.join();
    cluster.group(1).propose_conf(&add(2)).unwrap();
    cluster.ticks(3);
    assert!(cluster.group(1).serving());
    cluster.group(1).propose_conf(&promote(2)).unwrap();
    // Not a tick passes in which the leader does not serve: of the two
    // voters there are now, the new one has answered as a learner.
    cluster.pump();
    assert_eq!(cluster.group(1).members(), &members(&[1, 2], &[]));
    assert!(cluster.group(1).in_contact());
    assert!(cluster.group(1).serving());
    // From now on it is needed.
    cluster.cut = vec![2];
    cluster.ticks(9);
    assert!(cluster.group(1).in_contact());
    cluster.ticks(2);
    assert!(!cluster.group(1).in_contact());
}

// ---------------------------------------------------------------------
// Snapshots.
// ---------------------------------------------------------------------

#[test]
fn a_snapshot_is_sent_with_the_members_as_of_its_end() {
    let mut cluster = Cluster::new(4, 140);
    let leader = cluster.elect();
    let behind = if leader == 1 { 2 } else { 1 };
    // One member misses everything from here on.
    cluster.cut = vec![behind];
    for i in 0..4u8 {
        cluster.propose(leader, &[i]);
        cluster.tick();
    }
    let mark = cluster.checkpoint(leader);
    // The members change behind the snapshot.
    cluster.join();
    let added = cluster.group(leader).propose_conf(&add(5)).unwrap();
    cluster.ticks(2);
    assert!(added > mark.index);
    let now = members(&[1, 2, 3, 4], &[5]);
    let then = members(&[1, 2, 3, 4], &[]);
    assert_eq!(cluster.group(leader).members(), &now);
    assert_eq!(cluster.group(leader).log().snapshot_members(), &then);
    assert_eq!(cluster.group(leader).log().base_members(), &then);

    // The member that was cut off is sent the snapshot: as of its end, the
    // fifth node was not a member.
    cluster.cut.clear();
    cluster.hold = true;
    let mut sent = None;
    for _ in 0..20 {
        cluster.tick();
        let snapshot = |m: &Message| m.get_msg_type() == MessageType::MsgSnapshot;
        if let Some(message) = cluster.network.iter().find(|m| snapshot(m)) {
            sent = Some(message.clone());
            cluster.deliver_where(snapshot);
            break;
        }
        cluster.deliver_where(|m| m.to == behind || m.from == behind);
    }
    let sent = sent.expect("a snapshot for the member that is behind");
    assert_eq!(sent.to, behind);
    let metadata = sent.get_snapshot().get_metadata();
    assert_eq!((metadata.index, metadata.term), (mark.index, mark.term));
    let state = metadata.get_conf_state();
    assert_eq!(Members::from_conf_state(state), then);
    assert!(state.voters_outgoing.is_empty() && state.learners_next.is_empty());

    // It goes on from there with the members of the snapshot, ...
    cluster.process(behind);
    assert_eq!(cluster.node(behind).snapshot, Some((mark, then.clone())));
    assert_eq!(cluster.group(behind).members(), &then);
    assert_eq!(cluster.group(behind).applied_index(), mark.index);
    // ... also after a restart, ...
    cluster.crash(behind, 0);
    cluster.restart(behind);
    assert_eq!(cluster.group(behind).members(), &then);
    // ... and applies the change when it gets to it.
    cluster.hold = false;
    cluster.ticks(30);
    assert_eq!(cluster.group(behind).members(), &now);
    let applied = ConfApplied {
        change: add(5),
        members: now.clone(),
    };
    assert_eq!(cluster.node(behind).changes, [(added, Ok(applied))]);
    assert_eq!(
        cluster.node(behind).last_applied(),
        cluster.node(leader).last_applied()
    );
}

#[test]
fn a_node_that_was_added_behind_a_snapshot_waits_for_one_that_names_it() {
    let mut cluster = Cluster::new(3, 141);
    let leader = cluster.elect();
    for i in 0..4u8 {
        cluster.propose(leader, &[i]);
        cluster.tick();
    }
    // The log begins behind a snapshot, so a new node cannot be sent the
    // log from its beginning.
    let old = cluster.checkpoint(leader);
    assert_eq!(cluster.group(leader).snapshot_wanted(), None);
    cluster.join();
    let added = cluster.group(leader).propose_conf(&add(4)).unwrap();
    cluster.ticks(5);
    // Nor the snapshot there is: as of its end the node was no member, and
    // it would not take a snapshot that does not name it.
    assert!(cluster.network.is_empty());
    assert!(cluster.group(4).members().is_empty());
    assert_eq!(cluster.group(4).log().last_index(), 0);
    assert_eq!(cluster.group(leader).log().snapshot_mark(), Some(old));
    // A snapshot that ends at the change or behind it is wanted.
    assert_eq!(cluster.group(leader).snapshot_wanted(), Some(added));

    let new = cluster.checkpoint(leader);
    assert!(new.index >= added);
    cluster.ticks(5);
    let table = members(&[1, 2, 3], &[4]);
    assert_eq!(cluster.node(4).snapshot, Some((new, table.clone())));
    assert_eq!(cluster.group(4).members(), &table);
    assert_eq!(cluster.group(leader).snapshot_wanted(), None);
    // It goes on as a learner, also from its own disk.
    cluster.crash(4, 0);
    cluster.restart(4);
    assert_eq!(cluster.group(4).members(), &table);
    assert!(!cluster.group(4).votes());
    let index = cluster.propose(leader, b"after");
    cluster.ticks(3);
    assert_eq!(cluster.node(4).last_applied(), index);
}

// ---------------------------------------------------------------------
// Restarts.
// ---------------------------------------------------------------------

/// Three members are replaced by three others, one step at a time, with
/// writes in between: 4 and 5 are added and promoted, 1 and 2 removed, 6
/// added and promoted, 3 removed. So the group has three to five voters,
/// and at some point removes its leader. `restart_at` names a member to
/// stop and start again, and the ready after which that happens. Returns
/// the number of readies the run took.
fn replacement(restart_at: Option<(u64, u64)>) -> u64 {
    let mut cluster = Cluster::new(3, 150);
    cluster.disk_checked = true;
    cluster.restart_at = restart_at;
    let mut writes = 0u8;
    let mut step = |cluster: &mut Cluster, change: ConfChange| {
        cluster.reach(&change);
        writes += 1;
        cluster.write(&[writes]);
    };
    for id in [4, 5] {
        assert_eq!(cluster.join(), id);
        step(&mut cluster, add(id));
        step(&mut cluster, promote(id));
    }
    step(&mut cluster, remove(1));
    step(&mut cluster, remove(2));
    assert_eq!(cluster.join(), 6);
    step(&mut cluster, add(6));
    step(&mut cluster, promote(6));
    step(&mut cluster, remove(3));

    let (leader, table) = cluster.agree();
    assert_eq!(table, members(&[4, 5, 6], &[]), "{restart_at:?}");
    // The changes that took effect are the nine of the script, in its
    // order, on every member that saw them all.
    let steps: Vec<(Step, u64)> = cluster
        .tables
        .values()
        .filter_map(|outcome| outcome.as_ref().ok())
        .map(|applied| (applied.change.step, applied.change.id))
        .collect();
    let script = [
        (Step::AddLearner, 4),
        (Step::Promote, 4),
        (Step::AddLearner, 5),
        (Step::Promote, 5),
        (Step::Remove, 1),
        (Step::Remove, 2),
        (Step::AddLearner, 6),
        (Step::Promote, 6),
        (Step::Remove, 3),
    ];
    assert_eq!(steps, script, "{restart_at:?}");
    // And the group works. A restart that is still to come may take the
    // leader, and a write with it.
    let _ = leader;
    let written = |cluster: &Cluster| cluster.ledger.values().any(|(_, data)| data == b"last");
    for _ in 0..20 {
        if written(&cluster) {
            break;
        }
        cluster.write(b"last");
    }
    assert!(written(&cluster), "{restart_at:?}");
    let (leader, table) = cluster.agree();
    assert_eq!(table, members(&[4, 5, 6], &[]), "{restart_at:?}");
    for id in 4..=6 {
        let applied = cluster.node(id).last_applied();
        assert_eq!(applied, cluster.node(leader).last_applied());
    }
    cluster.steps
}

#[test]
fn members_are_replaced_one_step_at_a_time() {
    assert!(replacement(None) > 200);
}

#[test]
fn a_member_that_restarts_at_any_point_of_a_change_goes_on_with_the_right_members() {
    let steps = replacement(None);
    // Every member, old and new, after every ready of the run without a
    // restart.
    for at in 1..=steps {
        for victim in 1..=6 {
            replacement(Some((at, victim)));
        }
    }
}

// ---------------------------------------------------------------------
// The commit index and the entries behind a change.
// ---------------------------------------------------------------------

#[test]
fn the_commit_of_a_change_reaches_the_disk_with_the_entries_behind_it() {
    let mut cluster = Cluster::new(3, 160);
    let leader = cluster.elect();
    let behind = if leader == 1 { 2 } else { 1 };
    cluster.propose(leader, b"before");
    cluster.tick();
    // One member misses two changes, ...
    cluster.cut = vec![behind];
    cluster.join();
    cluster.join();
    let first = cluster.group(leader).propose_conf(&add(4)).unwrap();
    cluster.ticks(2);
    let second = cluster.group(leader).propose_conf(&add(5)).unwrap();
    cluster.ticks(2);
    assert_eq!(cluster.group(leader).applied_index(), second);
    assert!(cluster.group(behind).log().last_index() < first);

    // ... and is sent both. Its disk is slow: nothing is synced.
    cluster.cut.clear();
    cluster.node(behind).auto_sync = false;
    cluster.hold = true;
    let synced = cluster.node(behind).synced;
    for _ in 0..20 {
        if cluster.group(behind).log().last_index() >= second {
            break;
        }
        cluster.group(leader).tick();
        cluster.pump();
        cluster.deliver_where(|m| m.to == behind);
        cluster.pump();
        cluster.deliver_where(|m| m.from == behind);
    }
    assert!(cluster.group(behind).log().last_index() >= second);
    assert!(cluster.group(behind).commit_index() >= first);
    assert_eq!(cluster.group(behind).applied_index(), first - 1);
    assert_eq!(cluster.node(behind).synced, synced, "nothing was synced");

    // What it wrote, cut off at every byte: whenever the second change is
    // there, the log that is read back knows the first to be committed.
    // If the whole write is there, the hard state says so. It is written
    // behind the entries, so a write that was cut short can hold the
    // entries without it; then the log says so by itself.
    let segment = cluster.node(behind).segment.clone();
    let identity = Node::identity(behind);
    let initial = cluster.node(behind).initial.clone();
    let mut without_hard_state = Vec::new();
    for len in synced..=segment.len() {
        let mut replay = Replay::new(identity);
        replay.segment(&segment[..len]).unwrap();
        let state = replay.into_state();
        if state.last_index() < Some(second) {
            continue;
        }
        let written = state.hard_state().map_or(0, |hard_state| hard_state.commit);
        if written < first {
            without_hard_state.push(len);
        }
        let log = ShardLog::recover_with(initial.clone(), &state, SnapshotMark::default());
        assert!(log.unwrap().hard_state().commit >= first, "{len} bytes");
    }
    assert!(!without_hard_state.is_empty());
    let mut replay = Replay::new(identity);
    replay.segment(&segment).unwrap();
    let whole = replay.into_state().hard_state().unwrap();
    assert!(whole.commit >= first);

    // The member goes down with the entries on its disk and the hard
    // state not. Alone, it asks to be elected, and not before it has
    // applied the first change: `Cluster::process` fails if a member asks
    // with more than one change in its log that it has not applied.
    let kept = without_hard_state[0] - synced;
    cluster.crash(behind, kept);
    cluster.restart(behind);
    assert!(cluster.group(behind).log().last_index() >= second);
    assert!(cluster.group(behind).commit_index() >= first);
    cluster.network.clear();
    cluster.cut = vec![behind];
    cluster.node(behind).auto_sync = true;
    cluster.ticks(2 * cluster.election_ticks);
    assert_eq!(cluster.node(behind).role.0, Role::PreCandidate);
    assert!(cluster.group(behind).applied_index() >= first);
    assert_eq!(cluster.group(behind).members(), &members(&[1, 2, 3], &[4]));
}

// ---------------------------------------------------------------------
// Random runs.
// ---------------------------------------------------------------------

/// What a random run had.
#[derive(Default)]
struct Had {
    added: usize,
    promoted: usize,
    removed: usize,
    /// Removals of the member that proposed them.
    leaders_removed: usize,
    /// Snapshots that a member went on from.
    snapshots: usize,
    restarts: usize,
    terms: usize,
}

/// A change that the leader `id` may want next: mostly one that fits its
/// members, so that the group has two to five voters and at most two
/// learners.
fn next_change(cluster: &mut Cluster, id: u64, random: &mut Sequence) -> ConfChange {
    let table = cluster.group(id).members().clone();
    let (voters, learners) = (table.voters(), table.learners());
    let pick =
        |from: &[u64], random: &mut Sequence| from[(random.next() % from.len() as u64) as usize];
    match random.next() % 10 {
        0..4 if learners.len() < 2 && voters.len() + learners.len() < 6 => {
            // A node that has never been a member: the last one started,
            // if no member has found it in its members, or a new one.
            let last = cluster.nodes.len() as u64;
            let used = |outcome: &Result<ConfApplied, ConfIgnored>| {
                outcome
                    .as_ref()
                    .is_ok_and(|applied| applied.members.contains(last))
            };
            let initial = cluster.voters.contains(&last);
            if initial || cluster.tables.values().any(used) {
                add(cluster.join())
            } else {
                add(last)
            }
        }
        0..7 if !learners.is_empty() && voters.len() < 5 => promote(pick(learners, random)),
        7 if !learners.is_empty() => remove(pick(learners, random)),
        _ if voters.len() > 2 => remove(pick(voters, random)),
        // One that does not fit.
        _ => promote(pick(voters, random)),
    }
}

/// A run as `random_run`, of a group that begins with three to five
/// members and changes them all the time: the network loses and reorders
/// messages, disks are slow, members crash with a part of what they wrote
/// and restart, snapshots are made, sent and gone on from; then everything
/// is repaired. The checks are those of `Cluster::process` and
/// `Cluster::check_disk`, and that the members agree in the end.
fn random_changes(seed: u64) -> Had {
    let mut random = Sequence(seed ^ 0x6A09_E667_F3BC_C909);
    let mut cluster = Cluster::new(3 + seed % 3, seed);
    cluster.disk_checked = true;
    for node in &mut cluster.nodes {
        node.auto_sync = false;
    }
    cluster.hold = true;
    cluster.reorders = true;
    let mut had = Had::default();
    let mut down: Vec<u64> = Vec::new();
    let mut writes = 0u32;

    for _ in 0..5000 {
        let id = 1 + random.next() % cluster.nodes.len() as u64;
        let up = cluster.node(id).group.is_some();
        match random.next() % 100 {
            0..25 if up => cluster.group(id).tick(),
            25..58 => {
                if !cluster.network.is_empty() {
                    let at = (random.next() % 4) as usize % cluster.network.len();
                    let message = cluster.network.remove(at).unwrap();
                    cluster.deliver(message);
                }
            }
            58..61 => {
                if let Some(message) = cluster.network.pop_front()
                    && message.get_msg_type() == MessageType::MsgSnapshot
                {
                    cluster.report_snapshot(message.from, message.to, false);
                }
            }
            61..76 if up => cluster.sync(id),
            76..82 if up => {
                writes += 1;
                let _ = cluster.group(id).propose(writes.to_le_bytes().to_vec());
            }
            82..90 if up && cluster.group(id).role() == Role::Leader => {
                let change = next_change(&mut cluster, id, &mut random);
                if cluster.group(id).propose_conf(&change).is_ok() && change == remove(id) {
                    had.leaders_removed += 1;
                }
            }
            90..92 if up && cluster.group(id).applied_index() > 0 => {
                cluster.checkpoint(id);
            }
            92..94 if up && down.is_empty() => {
                let node = cluster.node(id);
                let unsynced = node.segment.len() - node.synced;
                let kept = (random.next() % (unsynced as u64 + 1)) as usize;
                cluster.crash(id, kept);
                down.push(id);
            }
            94..100 if !up => {
                cluster.restart(id);
                down.retain(|other| *other != id);
                had.restarts += 1;
            }
            _ => {}
        }
        for id in 1..=cluster.nodes.len() as u64 {
            let mark = |node: &Node| node.snapshot.as_ref().map(|(mark, _)| *mark);
            let before = mark(cluster.node(id));
            cluster.process(id);
            let node = cluster.node(id);
            let taken = mark(node) != before;
            had.snapshots += usize::from(taken && node.base > 0 && node.applied.is_empty());
        }
    }

    // Repair: every member up, fast disks, a network that delivers, and a
    // snapshot wherever one is wanted.
    for id in down {
        cluster.restart(id);
    }
    for id in 1..=cluster.nodes.len() as u64 {
        cluster.node(id).auto_sync = true;
        cluster.sync(id);
    }
    cluster.hold = false;
    let mut last = None;
    for _ in 0..400 {
        cluster.tick();
        for id in 1..=cluster.nodes.len() as u64 {
            if cluster.group(id).snapshot_wanted().is_some() {
                cluster.checkpoint(id);
            }
        }
        let Some(leader) = cluster.leader() else {
            continue;
        };
        if last.is_none() {
            last = cluster.group(leader).propose(b"last".to_vec()).ok();
        }
        let group = cluster.group(leader);
        let applied = group.applied_index();
        let committed = last.is_some_and(|index| {
            applied >= index
                && cluster
                    .ledger
                    .get(&index)
                    .is_some_and(|(_, data)| data == b"last")
        });
        if last.is_some_and(|index| applied >= index) && !committed {
            // Another entry got the index: the proposer was replaced.
            last = None;
        }
        if committed && cluster.settled_on(leader) {
            break;
        }
    }
    let (leader, table) = cluster.agree();
    assert!(last.is_some(), "seed {seed}");
    let voters = table.voters().len();
    assert!((2..=5).contains(&voters), "seed {seed}: {table:?}");

    // Every change that took effect was one step of one member from the
    // members before it; every member has found the same (`tables`).
    let mut before = Members::new(&cluster.voters, &[]);
    let mut ever: BTreeSet<u64> = cluster.voters.iter().copied().collect();
    for (index, outcome) in &cluster.tables {
        let Ok(applied) = outcome else {
            continue;
        };
        let (step, id) = (applied.change.step, applied.change.id);
        let (mut voters, mut learners) = (before.voters().to_vec(), before.learners().to_vec());
        match step {
            Step::AddLearner => {
                assert!(ever.insert(id), "seed {seed}: {id} is a member again");
                learners.push(id);
                had.added += 1;
            }
            Step::Promote => {
                learners.retain(|learner| *learner != id);
                voters.push(id);
                had.promoted += 1;
            }
            Step::Remove => {
                learners.retain(|learner| *learner != id);
                voters.retain(|voter| *voter != id);
                had.removed += 1;
            }
        }
        before = Members::new(&voters, &learners);
        assert_eq!(applied.members, before, "seed {seed}, entry {index}");
    }
    assert_eq!(before, table, "seed {seed}");
    assert_eq!(cluster.group(leader).members(), &table);
    had.terms = cluster.leaders.len();
    had
}

#[test]
fn random_faults_and_changes_never_make_members_disagree() {
    let mut total = Had::default();
    for seed in 0..300 {
        let had = random_changes(seed);
        total.added += had.added;
        total.promoted += had.promoted;
        total.removed += had.removed;
        total.leaders_removed += had.leaders_removed;
        total.snapshots += had.snapshots;
        total.restarts += had.restarts;
        total.terms += had.terms;
    }
    // The runs had what they are meant to have.
    assert!(total.added > 600, "{}", total.added);
    assert!(total.promoted > 300, "{}", total.promoted);
    assert!(total.removed > 600, "{}", total.removed);
    assert!(total.leaders_removed > 100, "{}", total.leaders_removed);
    assert!(total.snapshots > 500, "{}", total.snapshots);
    assert!(total.restarts > 5000, "{}", total.restarts);
    assert!(total.terms > 1000, "{}", total.terms);
}
