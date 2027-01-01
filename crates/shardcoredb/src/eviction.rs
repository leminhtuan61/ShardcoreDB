//! `--max-memory-policy`: what the server does when a write finds its shard
//! full.
//!
//! The policies are those of the store
//! ([`EvictionPolicy`](shardcoredb_storage::EvictionPolicy)); this module
//! reads their names and says with what they cannot be combined.

use shardcoredb_storage::{Engine, EvictionPolicy};

/// The smallest share of the memory limit a shard needs to evict well.
pub const MIN_MEMORY_PER_THREAD: usize = Engine::MIN_EVICTION_LIMIT;

/// The policies Redis has and this server does not, each with the one that
/// comes nearest to it.
const REDIS_POLICIES: [(&str, EvictionPolicy); 9] = [
    ("allkeys-lru", EvictionPolicy::AllKeysClock),
    ("allkeys-lfu", EvictionPolicy::AllKeysClock),
    ("allkeys-lrm", EvictionPolicy::AllKeysClock),
    ("allkeys-random", EvictionPolicy::AllKeysClock),
    ("volatile-lru", EvictionPolicy::VolatileClock),
    ("volatile-lfu", EvictionPolicy::VolatileClock),
    ("volatile-lrm", EvictionPolicy::VolatileClock),
    ("volatile-random", EvictionPolicy::VolatileClock),
    ("volatile-ttl", EvictionPolicy::VolatileClock),
];

/// The policy called `name`, in any case.
///
/// # Errors
///
/// What to tell the user. A policy of Redis that this server does not have is
/// refused rather than run as another one under its name; the message names
/// the nearest.
pub fn parse_policy(name: &str) -> Result<EvictionPolicy, String> {
    let lower = name.to_ascii_lowercase();
    if let Some(policy) = EvictionPolicy::parse(&lower) {
        return Ok(policy);
    }
    if let Some((_, nearest)) = REDIS_POLICIES.iter().find(|(redis, _)| *redis == lower) {
        return Err(format!(
            "--max-memory-policy: '{name}' is a policy of Redis that this server does not \
             have; the nearest is '{}'",
            nearest.name()
        ));
    }
    let names = EvictionPolicy::ALL.map(EvictionPolicy::name).join("', '");
    Err(format!(
        "invalid value '{name}' for --max-memory-policy: it must be one of '{names}'"
    ))
}

/// Checks `policy` against the rest of the configuration: the memory limit
/// (0: none) with the number of threads it is divided between, and whether
/// the server replicates its shards.
///
/// # Errors
///
/// What to tell the user.
pub fn check(
    policy: EvictionPolicy,
    max_memory: usize,
    threads: usize,
    replicated: bool,
) -> Result<(), &'static str> {
    if !policy.evicts() {
        return Ok(());
    }
    if replicated {
        return Err(
            "--max-memory-policy: a server with --peers evicts nothing. Every copy of a shard \
             has to hold the same keys, and what is evicted depends on the reads a node has \
             seen; use 'noeviction', which is the default",
        );
    }
    if max_memory == 0 {
        return Err(
            "--max-memory-policy: a policy that evicts needs a memory limit; set --max-memory",
        );
    }
    if max_memory / threads < MIN_MEMORY_PER_THREAD {
        return Err(
            "--max-memory-policy: with a policy that evicts the memory limit must be at least \
             8 MiB (8388608 bytes) per thread; raise --max-memory or use fewer --threads",
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use EvictionPolicy::{AllKeysClock, NoEviction, VolatileClock};

    #[test]
    fn names_are_read_in_any_case() {
        assert_eq!(parse_policy("noeviction"), Ok(NoEviction));
        assert_eq!(parse_policy("allkeys-clock"), Ok(AllKeysClock));
        assert_eq!(parse_policy("Volatile-CLOCK"), Ok(VolatileClock));
    }

    #[test]
    fn a_policy_of_redis_is_refused_with_the_nearest_named() {
        for (name, nearest) in REDIS_POLICIES {
            let error = parse_policy(name).unwrap_err();
            assert!(error.contains(&format!("'{name}'")), "{error}");
            assert!(error.contains(&format!("'{}'", nearest.name())), "{error}");
            assert_eq!(
                name.split('-').next(),
                nearest.name().split('-').next(),
                "the nearest policy evicts from the same keys"
            );
        }
        for name in ["", "lru", "allkeys", "allkeys-clock "] {
            let error = parse_policy(name).unwrap_err();
            for policy in EvictionPolicy::ALL {
                assert!(error.contains(policy.name()), "{error}");
            }
        }
    }

    #[test]
    fn what_a_policy_cannot_be_combined_with() {
        const MIB: usize = 1 << 20;
        // Without eviction everything is as it was.
        assert_eq!(check(NoEviction, 0, 4, false), Ok(()));
        assert_eq!(check(NoEviction, 16 * MIB, 4, true), Ok(()));
        for policy in [AllKeysClock, VolatileClock] {
            assert_eq!(check(policy, 32 * MIB, 4, false), Ok(()));
            let refused = |max, threads, replicated| {
                check(policy, max, threads, replicated).expect_err("refused")
            };
            assert!(refused(32 * MIB - 1, 4, false).contains("8 MiB"));
            assert!(refused(0, 4, false).contains("--max-memory"));
            assert!(refused(64 * MIB, 1, true).contains("--peers"));
        }
    }
}
