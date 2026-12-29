//! A shard whose owner reports that the log file failed.

use super::*;

/// Ends an iteration of a shard without doing anything it asks for.
fn finish(host: &mut Host, shard: u32, now_ms: u64) -> Output<u32> {
    let mut out = Output::new();
    host.node.finish(shard, now_ms, &mut out).unwrap();
    out
}

/// Delivers what is on its way to node `to` and drops the rest.
fn deliver_to(cluster: &mut Cluster, to: u64) {
    while let Some((node, shard, from, bytes)) = cluster.wire.pop_front() {
        if node == to {
            cluster.host(to).node.received(shard, from, &bytes).unwrap();
        }
    }
}

#[test]
fn a_shard_whose_first_sync_failed_does_not_start() {
    let mut host = Host::open(1, vec![None], |_| {});
    host.shard(0).wal_failed();
    // The sync of something written later, which went well.
    host.start();
    assert!(!host.shard(0).started());
    assert!(host.shard(0).stopped());
    for _ in 0..100 {
        host.node.tick();
    }
    assert!(finish(&mut host, 0, 0).is_empty());
    assert_eq!(host.shard(0).group().term(), 0, "no tick was taken");
}

#[test]
fn a_leader_whose_write_failed_stops_and_gives_its_operations_back() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    let term = cluster.host(leader).shard(0).group().term();
    let commit = cluster.host(leader).shard(0).group().commit_index();
    let now = cluster.now_ms;

    cluster.host(leader).shard(0).write(1, b"SET a 1");
    cluster.host(leader).shard(0).read(2);
    let out = finish(cluster.host(leader), 0, now);
    assert!(!out.wal.is_empty() && out.sync, "an entry for the disk");
    // The entry is on its way to the others; the write of it fails here.
    for (to, bytes) in out.sends {
        cluster.wire.push_back((to, 0, leader, bytes));
    }
    let end = out.wal_offset + out.wal.len() as u64;
    let host = cluster.host(leader);
    host.shard(0).wal_failed();
    // What was written and synced behind the write that failed says
    // nothing.
    host.shard(0).wal_written(0, end + 100);
    host.shard(0).wal_synced(0, end + 100);
    assert!(host.shard(0).stopped());
    assert_eq!(host.shard(0).status(), ShardStatus::NoLeader);

    // The write was proposed and may yet happen; the read did not run.
    host.shard(0).write(3, b"SET a 2");
    host.shard(0).read(4);
    let out = finish(host, 0, now);
    assert!(out.wal.is_empty() && !out.sync && out.sends.is_empty());
    assert!(out.steps.is_empty());
    assert_eq!(
        out.rejected,
        [
            (3, Refusal::TryAgain),
            (4, Refusal::TryAgain),
            (2, Refusal::TryAgain),
            (1, Refusal::Unknown),
        ]
    );
    assert_eq!(host.shard(0).queued(), 0);

    // The others go on without it: they hold the entry, elect a leader
    // and commit it. The member that stopped hears and says nothing.
    let mut next = leader;
    for _ in 0..300 {
        cluster.tick();
        let serving = |host: &Host| host.node.shard(0).status() == ShardStatus::Serving;
        if let Some(host) = cluster.hosts.iter().find(|host| serving(host)) {
            next = host.id;
            break;
        }
    }
    assert_ne!(next, leader, "the others elected no leader");
    assert_eq!(cluster.host(next).stores[0], [b"SET a 1".to_vec()]);
    let stopped = cluster.host(leader);
    assert_eq!(stopped.shard(0).group().term(), term);
    assert_eq!(stopped.shard(0).group().commit_index(), commit);
    assert!(stopped.stores[0].is_empty());
    assert_eq!(stopped.take_replies(), []);
}

#[test]
fn a_follower_whose_write_failed_acknowledges_nothing() {
    let mut cluster = Cluster::new(1);
    let leader = cluster.serving(0);
    let follower = (1..=3).find(|&id| id != leader).unwrap();
    let third = (1..=3).find(|&id| id != leader && id != follower).unwrap();
    // The entry can only be committed with the follower.
    cluster.cut.push(third);
    let now = cluster.now_ms;
    cluster.host(leader).shard(0).write(1, b"SET a 1");
    assert!(cluster.iterate(leader, 0, now));
    deliver_to(&mut cluster, follower);

    let out = finish(cluster.host(follower), 0, now);
    assert!(!out.wal.is_empty() && out.sync, "an entry for the disk");
    let end = out.wal_offset + out.wal.len() as u64;
    let host = cluster.host(follower);
    host.shard(0).wal_failed();
    host.shard(0).wal_synced(0, end);
    assert!(finish(host, 0, now).is_empty(), "nothing is acknowledged");
    for _ in 0..5 {
        cluster.tick();
    }
    assert_eq!(cluster.host(leader).take_replies(), []);
    assert!(cluster.host(leader).stores[0].is_empty());

    // The follower starts over from its file, which does not hold the
    // entry, is sent it again, and now the write is done.
    let file = cluster.host(follower).files[0].clone();
    let mut again = Host::open(follower, vec![Some(file)], |_| {});
    again.start();
    cluster.hosts[follower as usize - 1] = again;
    cluster.connect(follower);
    let expected = (leader < follower).then_some(follower);
    cluster
        .host(leader)
        .node
        .links_mut(0)
        .open(follower, expected);
    for _ in 0..5 {
        cluster.tick();
    }
    assert_eq!(cluster.host(leader).take_replies(), [(1, Reply::Wrote(1))]);
    assert_eq!(cluster.host(follower).stores[0], [b"SET a 1".to_vec()]);
}
