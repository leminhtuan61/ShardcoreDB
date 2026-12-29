//! Members of replication groups, opened the way a server thread opens
//! the member of its shard, with a log that exists only as offsets: the
//! test says when its bytes count as synced.

use shardcoredb::dispatch::replicated::Replica;
use shardcoredb_replication::group::silent;
use shardcoredb_replication::node::NodeConfig;
use shardcoredb_replication::shard::{Shard, ShardConfig};

/// The member of node `id` in the group of `shard` out of `shards`, whose
/// members are the nodes `voters`. Its log is new, and the sync it asks
/// for before anything else has been reported.
pub fn member(id: u64, voters: &[u64], shard: usize, shards: usize) -> Replica {
    let mut node = NodeConfig::new(id, voters, shards as u32);
    // Each member gets its own sequence of election timeouts.
    node.election_seed = Some(id * 7919 + 1);
    let config = ShardConfig::new(node, shard as u32);
    let (mut replica, start) = Shard::open(config, None, &[], &silent()).expect("a new log");
    replica.wal_synced(start.segment, start.end);
    replica
}

/// [`member`] of a group of one node, which elects itself.
pub fn only_member(shard: usize, shards: usize) -> Replica {
    member(1, &[1], shard, shards)
}
