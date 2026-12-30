//! How much a shard hands out to be applied at a time, and an owner that
//! holds apply.

use super::*;

/// Ends an iteration of a shard, reports what it wrote as synced and
/// returns the output without running its steps.
fn finish(host: &mut Host, now_ms: u64) -> Output<u32> {
    let mut out = Output::new();
    host.node.finish(0, now_ms, &mut out).unwrap();
    let (segment, end) = (out.wal_segment, out.wal_end());
    host.shard(0).wal_synced(segment, end);
    out
}

/// A member whose log holds `writes` entries with a request of 50 bytes
/// each, behind the entry its leader began with, opened again from its
/// file and started. Returns it with the requests in order.
fn restarted(writes: u32, tune: fn(&mut ShardConfig)) -> (Host, Vec<Vec<u8>>) {
    let mut cluster = Cluster::new(1);
    let (leader, other, _) = cluster.roles();
    for ticket in 0..writes {
        cluster.write(leader, ticket);
    }
    cluster.tick();
    cluster.tick();
    let store = cluster.host(other).stores[0].clone();
    assert_eq!(store.len(), writes as usize);
    let file = cluster.host(other).files[0].clone();
    let mut again = Host::open(other, vec![Some(file)], tune);
    again.start();
    (again, store)
}

/// The requests of the operations an output hands out, and the number of
/// entries it ends.
fn handed_out(out: &Output<u32>) -> (Vec<Vec<u8>>, usize) {
    let mut requests = Vec::new();
    let mut ended = 0;
    for step in &out.steps {
        match step {
            Do::Write { entry, bytes, .. } => requests.push(out.bytes(*entry, bytes).to_vec()),
            Do::Applied { .. } => ended += 1,
            other => panic!("{other:?}"),
        }
    }
    (requests, ended)
}

#[test]
fn a_long_log_is_applied_a_few_entries_at_a_time() {
    fn three(config: &mut ShardConfig) {
        config.apply_entries = 3;
    }
    let (mut host, store) = restarted(10, three);
    let commit = host.shard(0).group().commit_index();
    assert!(commit >= 10, "the log is committed up to {commit}");

    let mut applied = Vec::new();
    let mut iterations = 0;
    loop {
        let out = finish(&mut host, 0);
        let (requests, ended) = handed_out(&out);
        assert!(ended <= 3 && out.entries.len() <= 3, "{ended} entries");
        applied.extend(requests);
        iterations += 1;
        let left = commit - host.shard(0).applied().0.index;
        assert_eq!(out.more, left > 0, "{left} entries are left");
        assert_eq!(out.is_empty(), ended == 0);
        if !out.more {
            break;
        }
        assert_eq!(ended, 3, "as many as an iteration may");
    }
    assert_eq!(applied, store);
    assert_eq!(iterations, commit.div_ceil(3));
    assert_eq!(host.shard(0).stats().applies_cut, iterations - 1);
    assert_eq!(host.shard(0).backlog(), 0);
    // Nothing is left, and nothing asks for another iteration.
    assert!(finish(&mut host, 0).is_empty());
}

#[test]
fn the_bytes_of_the_entries_bound_an_iteration_and_one_entry_always_goes() {
    fn bytes(config: &mut ShardConfig) {
        // An entry with one request has 71 bytes: behind two of them no
        // further entry begins.
        config.apply_bytes = 130;
    }
    let (mut host, store) = restarted(6, bytes);
    let mut applied = Vec::new();
    loop {
        let out = finish(&mut host, 0);
        let handed: usize = out.entries.iter().map(|entry| entry.data.len()).sum();
        // The entry that goes over the bound is the last.
        let before = handed - out.entries.last().map_or(0, |entry| entry.data.len());
        assert!(before < 130, "{handed} bytes in {:?}", out.entries.len());
        // The entry a leader began with has no bytes.
        assert!(out.entries.len() <= 3);
        applied.extend(handed_out(&out).0);
        if !out.more {
            break;
        }
    }
    assert_eq!(applied, store);

    fn none(config: &mut ShardConfig) {
        config.apply_bytes = 0;
    }
    let (mut host, store) = restarted(4, none);
    let mut applied = Vec::new();
    loop {
        let out = finish(&mut host, 0);
        assert!(out.entries.len() <= 1, "one entry, whatever its size");
        applied.extend(handed_out(&out).0);
        if !out.more {
            break;
        }
    }
    assert_eq!(applied, store);
}

#[test]
fn a_member_applies_within_its_bound_while_it_follows() {
    fn two(config: &mut ShardConfig) {
        config.apply_entries = 2;
    }
    let mut cluster = Cluster::with(1, two);
    let (leader, other, third) = cluster.roles();
    // One member is away for a while and then gets all of it at once.
    cluster.cut.push(third);
    for ticket in 0..9 {
        cluster.write(leader, ticket);
    }
    cluster.cut.clear();
    for _ in 0..3 {
        cluster.tick();
    }
    let store = cluster.host(leader).stores[0].clone();
    assert_eq!(store.len(), 9);
    for id in [other, third] {
        assert_eq!(cluster.host(id).stores[0], store, "node {id}");
    }
    let cut = cluster.host(third).shard(0).stats().applies_cut;
    assert!(cut >= 4, "nine entries, two at a time: {cut}");
    let expected: Vec<(u32, Reply)> = (0..9)
        .map(|ticket| (ticket, Reply::Wrote(ticket as usize + 1)))
        .collect();
    assert_eq!(cluster.host(leader).take_replies(), expected);
}

#[test]
fn while_apply_is_held_the_store_stands_still_and_the_group_goes_on() {
    let mut cluster = Cluster::new(1);
    let (leader, other, _) = cluster.roles();
    cluster.write(leader, 0);
    cluster.tick();
    cluster.host(leader).take_replies();
    let applied = cluster.host(leader).applied[0];
    let term = cluster.host(leader).shard(0).group().term();

    for id in [leader, other] {
        cluster.host(id).shard(0).hold_apply();
        assert!(cluster.host(id).shard(0).apply_held());
    }
    let shard = cluster.host(leader).shard(0);
    shard.write(1, b"SET a 1");
    shard.read(2);
    cluster.settle();
    // A read that waits for nothing but its read index is answered.
    cluster.host(leader).shard(0).write(3, b"SET a 2");
    cluster.settle();
    for _ in 0..30 {
        cluster.tick();
    }
    // The entries are committed, by the member that holds apply as well,
    // and none of them is applied on the two.
    for id in [leader, other] {
        let host = cluster.host(id);
        assert_eq!(
            host.shard(0).group().commit_index(),
            applied + 2,
            "node {id}"
        );
        assert_eq!(host.applied[0], applied, "node {id}");
        assert_eq!(host.stores[0].len(), 1, "node {id}");
        assert_eq!(host.shard(0).applied().0.index, applied);
        assert_eq!(host.shard(0).backlog(), 2);
        assert_eq!(host.take_replies(), []);
    }
    let host = cluster.host(leader);
    assert_eq!(host.shard(0).queued(), 3, "the clients wait");
    // The member still leads and serves: heartbeats were answered.
    assert_eq!(host.shard(0).status(), ShardStatus::Serving);
    assert_eq!(host.shard(0).group().term(), term);
    // Nothing asks for an iteration that would do nothing.
    let mut out = Output::new();
    host.node.finish(0, 0, &mut out).unwrap();
    assert!(out.is_empty() && !out.more, "{out:?}");

    for id in [leader, other] {
        cluster.host(id).shard(0).release_apply();
    }
    cluster.settle();
    let expected = [
        (1, Reply::Wrote(2)),
        (2, Reply::Read(2)),
        (3, Reply::Wrote(3)),
    ];
    assert_eq!(cluster.host(leader).take_replies(), expected);
    for id in [leader, other] {
        assert_eq!(cluster.host(id).applied[0], applied + 2, "node {id}");
        assert_eq!(cluster.host(id).shard(0).backlog(), 0);
    }
}

#[test]
fn a_read_that_needs_no_entry_is_answered_while_apply_is_held() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    cluster.write(leader, 0);
    cluster.host(leader).take_replies();
    cluster.host(leader).shard(0).hold_apply();
    cluster.host(leader).shard(0).read(7);
    cluster.settle();
    assert_eq!(cluster.host(leader).take_replies(), [(7, Reply::Read(1))]);
}

#[test]
fn writes_are_refused_while_too_much_of_the_log_is_not_applied() {
    fn two(config: &mut ShardConfig) {
        config.max_backlog = 2;
    }
    let mut cluster = Cluster::with(1, two);
    let leader = cluster.serving(0);
    cluster.now_ms = 50_000;
    cluster.host(leader).shard(0).hold_apply();
    for ticket in 0..3 {
        cluster.write(leader, ticket);
    }
    let host = cluster.host(leader);
    assert_eq!(host.shard(0).backlog(), 3);
    assert_eq!(host.take_replies(), [], "three writes wait");

    let last = host.shard(0).group().log().last_index();
    host.shard(0).write(3, b"SET b 1");
    host.shard(0).read(4);
    assert!(!host.shard(0).advance_time());
    cluster.now_ms = 60_000;
    cluster.settle();
    let host = cluster.host(leader);
    assert_eq!(
        host.take_replies(),
        [(3, Reply::Refused(Refusal::TryAgain))],
        "the write is refused, the read waits"
    );
    assert_eq!(host.shard(0).group().log().last_index(), last);
    assert_eq!(host.shard(0).stats().writes_shed, 1);

    host.shard(0).release_apply();
    cluster.settle();
    let host = cluster.host(leader);
    let expected = [
        (0, Reply::Wrote(1)),
        (1, Reply::Wrote(2)),
        (2, Reply::Wrote(3)),
        (4, Reply::Read(3)),
    ];
    assert_eq!(host.take_replies(), expected);
    cluster.write(leader, 5);
    assert_eq!(cluster.host(leader).take_replies(), [(5, Reply::Wrote(4))]);
}

#[test]
fn an_entry_is_handed_out_as_the_bytes_the_log_holds() {
    let (mut host, store) = restarted(4, |_| {});
    let mut requests = Vec::new();
    let mut entries = 0;
    for now_ms in 0..10 {
        let out = finish(&mut host, 1000 + now_ms);
        requests.extend(handed_out(&out).0);
        for entry in &out.entries {
            let log = host.shard(0).group().log();
            let held = &log.entry(entry.index).expect("still in the log").data;
            assert_eq!(entry.data, *held);
            // Not a copy: the same allocation.
            assert_eq!(entry.data.as_ptr(), held.as_ptr());
            entries += usize::from(!entry.data.is_empty());
        }
    }
    assert_eq!(requests, store);
    assert_eq!(entries, 4);
}
