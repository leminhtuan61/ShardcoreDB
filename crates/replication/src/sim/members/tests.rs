//! The checks of the members on tables written by hand: each of them
//! fails on what it is there to find.

use super::*;

fn voter(id: u64) -> Member {
    Member {
        id,
        role: MemberRole::Voter,
        address: format!("machine-{id}"),
    }
}

fn learner(id: u64) -> Member {
    Member {
        role: MemberRole::Learner,
        ..voter(id)
    }
}

fn table(epoch: u64, highest_id: u64, members: Vec<Member>) -> MemberTable {
    MemberTable::new(epoch, highest_id, members).unwrap()
}

/// Voters 1, 2 and 3 before any change.
fn began() -> MemberTable {
    table(0, 0, vec![voter(1), voter(2), voter(3)])
}

/// Checks that have seen `began` in both of two shards.
fn seen_began() -> MemberChecks {
    let mut checks = MemberChecks::new(5, 2);
    checks.table_seen(0, &began()).unwrap();
    checks.table_seen(1, &began()).unwrap();
    checks
}

fn caught(result: Result<(), Violation>, part: &str) {
    let violation = result.expect_err(part);
    assert_eq!(violation.kind, Kind::Members, "{violation}");
    assert!(violation.detail.contains(part), "{violation}");
}

#[test]
fn changes_made_one_at_a_time_in_shard_0_first_pass() {
    let mut checks = seen_began();
    let added = table(1, 0, vec![voter(1), voter(2), voter(3), learner(4)]);
    let promoted = table(2, 0, vec![voter(1), voter(2), voter(3), voter(4)]);
    let removed = table(3, 4, vec![voter(1), voter(3), voter(4)]);
    for made in [&added, &promoted, &removed] {
        checks.table_seen(0, made).unwrap();
        checks.table_seen(1, made).unwrap();
        // A member that is behind shows an earlier table again.
        checks.table_seen(1, &began()).unwrap();
    }
    // A node that joins has no members to show.
    checks.table_seen(1, &MemberTable::default()).unwrap();
    assert_eq!(checks.epoch(), 3);
    assert_eq!(checks.member_nodes(), [0, 2, 3]);
    // A member that was sent a snapshot skips tables.
    let mut checks = MemberChecks::new(5, 1);
    checks.table_seen(0, &began()).unwrap();
    checks.table_seen(0, &removed).unwrap();
    checks.table_seen(0, &promoted).unwrap();
}

#[test]
fn two_tables_at_one_epoch_are_caught() {
    let mut checks = seen_began();
    let one = table(1, 0, vec![voter(1), voter(2), voter(3), learner(4)]);
    let other = table(1, 0, vec![voter(1), voter(2), voter(3), learner(5)]);
    checks.table_seen(0, &one).unwrap();
    caught(checks.table_seen(0, &other), "on one member and");
    // In another shard as well: it has to be the table of shard 0.
    caught(checks.table_seen(1, &other), "and shard 0 had");
}

#[test]
fn an_id_that_comes_back_is_caught() {
    // In the change itself.
    let mut checks = seen_began();
    let removed = table(1, 3, vec![voter(1), voter(2)]);
    checks.table_seen(0, &removed).unwrap();
    let back = table(2, 3, vec![voter(1), voter(2), learner(3)]);
    caught(checks.table_seen(0, &back), "the id was used");
    // And across tables that were not seen one after the other.
    let mut checks = seen_began();
    checks.table_seen(0, &removed).unwrap();
    let later = table(4, 4, vec![voter(1), voter(3), voter(4)]);
    caught(checks.table_seen(0, &later), "an id came back");
    // A table that says less about the ids there were than one before.
    let mut checks = MemberChecks::new(5, 1);
    checks
        .table_seen(0, &table(2, 6, vec![voter(1), voter(2)]))
        .unwrap();
    let forgot = table(5, 4, vec![voter(1), voter(2), voter(4)]);
    caught(checks.table_seen(0, &forgot), "the highest id went back");
}

#[test]
fn an_id_with_two_addresses_is_caught() {
    let mut checks = seen_began();
    let moved = Member {
        address: "elsewhere".to_owned(),
        ..voter(3)
    };
    let other = table(1, 3, vec![voter(1), moved]);
    caught(checks.table_seen(0, &other), "has the address elsewhere");
    let shared = Member {
        address: "machine-1".to_owned(),
        ..learner(4)
    };
    let twice = table(1, 0, vec![voter(1), voter(2), voter(3), shared]);
    caught(checks.table_seen(0, &twice), "have the address machine-1");
}

#[test]
fn two_changes_at_once_are_caught() {
    let mut checks = seen_began();
    let both = table(1, 0, vec![voter(1), voter(2), learner(4)]);
    caught(checks.table_seen(0, &both), "is not one change");
    let as_voter = table(1, 0, vec![voter(1), voter(2), voter(3), voter(4)]);
    caught(checks.table_seen(0, &as_voter), "was added as a voter");
}

#[test]
fn a_shard_that_does_not_follow_shard_0_by_one_change_is_caught() {
    let one = table(1, 0, vec![voter(1), voter(2), voter(3), learner(4)]);
    let two = table(2, 0, vec![voter(1), voter(2), voter(3), voter(4)]);
    // A change that shard 0 has not made.
    let mut checks = seen_began();
    caught(checks.table_seen(1, &one), "and shard 0 only 0");
    // Shard 0 two changes on.
    let mut checks = seen_began();
    checks.table_seen(0, &one).unwrap();
    caught(checks.table_seen(0, &two), "more than one behind");
}

#[test]
fn a_leader_that_does_not_vote_or_was_elected_with_old_members_is_caught() {
    let mut checks = seen_began();
    let one = table(1, 0, vec![voter(1), voter(2), voter(3), learner(4)]);
    let two = table(2, 0, vec![voter(1), voter(2), voter(3), voter(4)]);
    let nobody = |_: u64| None;
    checks.leader_seen(0, (0, 1, 1), &began(), nobody).unwrap();
    checks.table_seen(0, &one).unwrap();
    checks.table_seen(1, &one).unwrap();
    // A learner, and a node that is no member.
    caught(
        checks.leader_seen(0, (3, 4, 2), &one, nobody),
        "is no voter",
    );
    caught(
        checks.leader_seen(0, (4, 5, 2), &one, nobody),
        "is no voter",
    );
    // One change behind when it is elected, and the leader of before
    // that has not applied the second change yet.
    checks.leader_seen(0, (1, 2, 3), &began(), nobody).unwrap();
    checks.table_seen(0, &two).unwrap();
    checks.leader_seen(0, (1, 2, 3), &began(), nobody).unwrap();
    assert_eq!(checks.seen().led_behind, 1);
    // Two behind when it is elected.
    caught(
        checks.leader_seen(0, (2, 3, 4), &began(), nobody),
        "when the group had made 2 changes",
    );
}

#[test]
fn a_node_that_lost_its_disk_and_is_counted_or_leads_is_caught() {
    let mut checks = seen_began();
    let held = |index: u64| move |id: u64| (id != 1).then_some(index);
    checks.holds(0, 3, 9);
    checks.leader_seen(0, (0, 1, 1), &began(), held(7)).unwrap();
    checks.lose(3);
    // An acknowledgement that was on its way is counted, by any leader.
    checks.leader_seen(0, (0, 1, 1), &began(), held(9)).unwrap();
    checks.leader_seen(0, (1, 2, 2), &began(), held(9)).unwrap();
    // One for an entry that no node under the id was seen to hold is not.
    caught(
        checks.leader_seen(0, (0, 1, 1), &began(), held(10)),
        "which lost its disk, never held more than entry 9",
    );
    // What the node is sent under the id since, it holds and acknowledges.
    checks.holds(0, 3, 20);
    checks
        .leader_seen(0, (0, 1, 1), &began(), held(20))
        .unwrap();
    caught(
        checks.leader_seen(0, (0, 1, 1), &began(), held(21)),
        "which lost its disk, never held more than entry 20",
    );
    // In another group the node held nothing.
    caught(
        checks.leader_seen(1, (1, 2, 2), &began(), held(1)),
        "which lost its disk, never held more than entry 0",
    );
    // It leads nothing where it held entries; where it held none it has
    // lost none.
    caught(
        checks.leader_seen(0, (2, 3, 5), &began(), |_| None),
        "which it had when it lost its disk",
    );
    checks
        .leader_seen(1, (2, 3, 5), &began(), |_| None)
        .unwrap();
}
