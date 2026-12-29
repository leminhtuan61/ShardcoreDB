//! The time of a shard's store, the time of its reads, and entries that
//! hold nothing but the time.

use super::*;

#[test]
fn the_time_of_the_store_is_that_of_the_last_entry_applied() {
    let mut cluster = Cluster::new(1);
    let (leader, other, _) = cluster.roles();
    cluster.now_ms = 70_000;
    cluster.write(leader, 0);
    cluster.tick();
    cluster.tick();
    for id in [leader, other] {
        assert_eq!(
            cluster.host(id).shard(0).applied_time(),
            70_000,
            "node {id}"
        );
        let (_, time) = cluster.host(id).shard(0).applied();
        assert_eq!(time, 70_000);
    }
}

#[test]
fn a_read_sees_a_time_that_never_goes_back_and_no_later_entry_is_before_it() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    cluster.now_ms = 70_000;
    cluster.write(leader, 0);

    let shard = cluster.host(leader).shard(0);
    // The clock is behind the store's time.
    assert_eq!(shard.read_time(60_000), 70_000);
    assert_eq!(shard.read_time(80_000), 80_000);
    // The clock went back after a read.
    assert_eq!(shard.read_time(75_000), 80_000);
    // A write that follows is not before what the read saw.
    cluster.now_ms = 75_000;
    cluster.write(leader, 1);
    let host = cluster.host(leader);
    assert_eq!(host.times, [70_000, 80_000]);
    assert_eq!(host.shard(0).applied_time(), 80_000);

    // An entry that is proposed and not applied yet is ahead of the
    // store: a read that runs now is not before it either.
    host.shard(0).hold_apply();
    host.shard(0).write(2, b"SET a 2");
    cluster.now_ms = 90_000;
    cluster.settle();
    let shard = cluster.host(leader).shard(0);
    assert_eq!(shard.applied_time(), 80_000);
    assert_eq!(shard.read_time(85_000), 90_000);
}

#[test]
fn an_idle_shard_moves_its_time_with_an_entry_of_nothing_else() {
    let mut cluster = Cluster::new(1);
    let (leader, other, third) = cluster.roles();
    cluster.now_ms = 40_000;
    cluster.write(leader, 0);
    cluster.tick();
    cluster.host(leader).take_replies();
    let applied = cluster.host(leader).applied[0];

    // Only the member that takes writes proposes.
    assert!(!cluster.host(other).shard(0).advance_time());
    cluster.now_ms = 50_000;
    assert!(cluster.host(leader).shard(0).advance_time());
    cluster.settle();
    cluster.tick();
    cluster.tick();
    for id in [leader, other, third] {
        let host = cluster.host(id);
        assert_eq!(host.shard(0).applied_time(), 50_000, "node {id}");
        assert_eq!(host.applied[0], applied + 1, "one entry more");
        assert_eq!(host.stores[0].len(), 1, "and nothing done to the store");
        assert_eq!(host.take_replies(), []);
    }
    let shard = cluster.host(leader).shard(0);
    assert_eq!(shard.stats().time_entries, 1);
    assert_eq!(shard.queued(), 0);

    // A clock that has not moved past the last entry moves nothing.
    assert!(cluster.host(leader).shard(0).advance_time());
    cluster.now_ms = 50_000;
    cluster.settle();
    let host = cluster.host(leader);
    assert_eq!(host.applied[0], applied + 1);
    assert_eq!(host.shard(0).stats().time_entries, 1);
    assert_eq!(host.shard(0).group().log().last_index(), applied + 1);

    // The time of a write that follows is not before it.
    cluster.now_ms = 45_000;
    cluster.write(leader, 1);
    assert_eq!(cluster.host(leader).times, [40_000, 50_000]);
}

#[test]
fn one_entry_of_the_time_is_on_its_way_at_a_time() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    let last = cluster.host(leader).shard(0).group().log().last_index();
    assert!(cluster.host(leader).shard(0).advance_time());
    assert!(cluster.iterate(leader, 0, 50_000));
    // Proposed, and not committed.
    let shard = cluster.host(leader).shard(0);
    assert_eq!(shard.group().log().last_index(), last + 1);
    assert!(!shard.advance_time(), "the one before is not applied");
    cluster.iterate(leader, 0, 60_000);
    assert_eq!(
        cluster.host(leader).shard(0).group().log().last_index(),
        last + 1
    );
    cluster.settle();
    assert!(cluster.host(leader).shard(0).advance_time());
}

#[test]
fn an_entry_of_the_time_takes_the_place_of_no_write() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    let last = cluster.host(leader).shard(0).group().log().last_index();

    // Asked for in an iteration that also brings a write: the write's
    // entry carries the time.
    let shard = cluster.host(leader).shard(0);
    assert!(shard.advance_time());
    shard.write(1, b"SET a 1");
    cluster.now_ms = 50_000;
    cluster.settle();
    let host = cluster.host(leader);
    assert_eq!(host.take_replies(), [(1, Reply::Wrote(1))]);
    assert_eq!(host.shard(0).group().log().last_index(), last + 1);
    assert_eq!(host.shard(0).stats().time_entries, 0);
    assert_eq!(host.shard(0).applied_time(), 50_000);

    // Proposed, and operations arrive before it is applied: each gets
    // its own reply, in order, and the entry of the time none.
    assert!(host.shard(0).advance_time());
    assert!(cluster.iterate(leader, 0, 60_000));
    let shard = cluster.host(leader).shard(0);
    assert_eq!(shard.stats().time_entries, 1);
    shard.write(2, b"SET a 2");
    shard.read(3);
    shard.write(4, b"SET a 3");
    assert!(!shard.advance_time(), "a write is on its way");
    cluster.now_ms = 70_000;
    cluster.settle();
    let host = cluster.host(leader);
    let expected = [
        (2, Reply::Wrote(2)),
        (3, Reply::Read(2)),
        (4, Reply::Wrote(3)),
    ];
    assert_eq!(host.take_replies(), expected);
    assert_eq!(host.stores[0], [&b"SET a 1"[..], b"SET a 2", b"SET a 3"]);
    assert_eq!(host.times, [50_000, 70_000, 70_000]);
    assert_eq!(host.shard(0).queued(), 0);
    assert_eq!(host.shard(0).group().log().last_index(), last + 3);
}

#[test]
fn a_restart_applies_an_entry_of_the_time_like_any_other() {
    let mut cluster = Cluster::new(1);
    let (leader, other, _) = cluster.roles();
    cluster.now_ms = 40_000;
    cluster.write(leader, 0);
    cluster.now_ms = 50_000;
    assert!(cluster.host(leader).shard(0).advance_time());
    cluster.settle();
    cluster.tick();
    cluster.tick();
    let applied = cluster.host(other).applied[0];
    let file = cluster.host(other).files[0].clone();
    let mut again = Host::open(other, vec![Some(file)], |_| {});
    again.start();
    again.finish(0, 0);
    assert_eq!(again.applied[0], applied);
    assert_eq!(again.stores[0].len(), 1);
    assert_eq!(again.shard(0).applied_time(), 50_000);
}
