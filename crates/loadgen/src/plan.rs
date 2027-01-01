//! What is sent, when and on which connection, and how the answers are
//! counted: everything that needs no socket.

use std::fmt::Write as _;

/// The groups of requests that are reported one by one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Group {
    /// Requests for the hot key.
    Hot,
    /// Other keys of the shard that owns the hot key.
    SameShard,
    /// Keys of other shards, on connections of other threads than the hot key's.
    OtherThread,
    /// Keys of other shards, on connections of the hot key's thread.
    HotThread,
    /// Every key but the hot one, on a server that does not say where its keys
    /// and connections are.
    Other,
}

pub const GROUPS: [Group; 5] = [
    Group::Hot,
    Group::SameShard,
    Group::OtherThread,
    Group::HotThread,
    Group::Other,
];

impl Group {
    pub fn name(self) -> &'static str {
        match self {
            Group::Hot => "hot",
            Group::SameShard => "same_shard",
            Group::OtherThread => "other_thread",
            Group::HotThread => "hot_thread",
            Group::Other => "other",
        }
    }
}

/// One connection of the plan.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Slot {
    pub group: Group,
    /// The server thread that has to serve it; `None` if the server does not
    /// say which one does.
    pub thread: Option<usize>,
    /// Requests per second on this connection.
    pub rate: f64,
}

/// Where the server says its keys are.
#[derive(Clone, Copy, Debug)]
pub struct Shards {
    pub count: usize,
    pub hot: usize,
    /// Share of the other keys that the hot key's shard owns, 0 to 1.
    pub same_shard_keys: f64,
}

/// Divides `connections` and `rate` between the groups.
///
/// A connection carries requests of one group only, so that no request waits
/// behind one of another group on its own connection. Every group gets
/// connections in proportion to its requests (at least one per server thread
/// it is spread over), so that all connections send at about the same rate.
/// Within a group the connections are spread evenly over the server threads.
pub fn slots(connections: usize, rate: f64, hot_share: f64, shards: Option<Shards>) -> Vec<Slot> {
    let part = |share: f64, least: usize| {
        if share <= 0.0 {
            0
        } else {
            ((connections as f64 * share).round() as usize).max(least)
        }
    };
    let threads = shards.map_or(1, |s| s.count);
    let hot = if hot_share >= 1.0 {
        connections
    } else {
        part(hot_share, threads)
    };
    let others = connections.saturating_sub(hot);
    let mut out = Vec::with_capacity(connections);
    // The thread of the next connection: one turn through all groups, so that
    // the threads also get the same number of connections in total.
    let mut next = 0;
    let mut add = |n: usize, share: f64, group: &dyn Fn(Option<usize>) -> Group| {
        for _ in 0..n {
            let thread = shards.map(|s| next % s.count);
            next += 1;
            out.push(Slot {
                group: group(thread),
                thread,
                rate: rate * share / n as f64,
            });
        }
    };
    add(hot, hot_share, &|_| Group::Hot);
    let rest = 1.0 - hot_share;
    match shards {
        None => add(others, rest, &|_| Group::Other),
        // One shard: every key is on it.
        Some(s) if s.count == 1 => add(others, rest, &|_| Group::SameShard),
        Some(s) => {
            let same = part(rest * s.same_shard_keys, s.count).min(others);
            add(same, rest * s.same_shard_keys, &|_| Group::SameShard);
            add(others - same, rest * (1.0 - s.same_shard_keys), &|t| {
                if t == Some(s.hot) {
                    Group::HotThread
                } else {
                    Group::OtherThread
                }
            });
        }
    }
    out
}

/// SplitMix64: a small seeded generator, one per connection.
pub struct Random(pub u64);

impl Random {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn below(&mut self, n: usize) -> usize {
        ((u128::from(self.next()) * n as u128) >> 64) as usize
    }

    /// Nanoseconds to the next request of a connection that sends `rate`
    /// requests per second at random times (a Poisson process).
    pub fn gap_ns(&mut self, rate: f64) -> u64 {
        let u = (self.next() >> 11) as f64 / (1u64 << 53) as f64; // 0 <= u < 1
        (-(1.0 - u).ln() / rate * 1e9) as u64
    }

    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i + 1));
        }
    }
}

/// What one reply says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reply {
    Value,
    Missing,
    Error,
    Integer(i64),
}

/// The first reply in `buf` and its length, or `None` if it is not complete.
/// Arrays are not understood: no command sent here is answered with one.
pub fn reply(buf: &[u8]) -> Option<(Reply, usize)> {
    let end = buf.windows(2).position(|w| w == b"\r\n")?;
    let line = &buf[1..end];
    let number = || std::str::from_utf8(line).ok()?.parse::<i64>().ok();
    let head = end + 2;
    match buf[0] {
        b'+' => Some((Reply::Value, head)),
        b':' => Some((number().map_or(Reply::Error, Reply::Integer), head)),
        b'$' => match number() {
            Some(n) if n >= 0 => {
                let len = head + n as usize + 2;
                (buf.len() >= len).then_some((Reply::Value, len))
            }
            Some(_) => Some((Reply::Missing, head)),
            None => Some((Reply::Error, head)),
        },
        _ => Some((Reply::Error, head)),
    }
}

/// A command as an array of bulk strings.
pub fn command(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// The value below or at which `per_mille` thousandths of the sorted samples
/// are.
pub fn percentile(sorted: &[u64], per_mille: usize) -> Option<u64> {
    let rank = (sorted.len() * per_mille).div_ceil(1000);
    sorted.get(rank.max(1) - 1).copied()
}

/// `"p50_ms":..,"p99_ms":..,"p999_ms":..,"max_ms":..` of samples in
/// nanoseconds, which are sorted here.
pub fn percentiles_json(samples: &mut [u64]) -> String {
    samples.sort_unstable();
    let mut out = String::new();
    for (name, per_mille) in [
        ("p50_ms", 500),
        ("p99_ms", 990),
        ("p999_ms", 999),
        ("max_ms", 1000),
    ] {
        if !out.is_empty() {
            out.push(',');
        }
        match percentile(samples, per_mille) {
            Some(ns) => write!(out, "\"{name}\":{:.4}", ns as f64 / 1e6),
            None => write!(out, "\"{name}\":null"),
        }
        .expect("writing to a string");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn count(slots: &[Slot], group: Group) -> usize {
        slots.iter().filter(|s| s.group == group).count()
    }

    fn rate(slots: &[Slot], group: Group) -> f64 {
        slots
            .iter()
            .filter(|s| s.group == group)
            .map(|s| s.rate)
            .sum()
    }

    #[test]
    fn the_total_rate_and_the_connections_stay_the_same_for_every_share() {
        let shards = Some(Shards {
            count: 4,
            hot: 2,
            same_shard_keys: 0.25,
        });
        for shards in [None, shards] {
            for share in [0.0, 0.25, 0.5, 0.75, 0.9] {
                let slots = slots(150, 100_000.0, share, shards);
                assert_eq!(slots.len(), 150, "{share} {shards:?}");
                let total: f64 = slots.iter().map(|s| s.rate).sum();
                assert!((total - 100_000.0).abs() < 1e-3, "{share}: {total}");
                assert!((rate(&slots, Group::Hot) - share * 100_000.0).abs() < 1e-3);
            }
        }
    }

    #[test]
    fn every_group_is_spread_over_the_threads_it_is_defined_by() {
        let shards = Shards {
            count: 4,
            hot: 2,
            same_shard_keys: 0.25,
        };
        let slots = slots(150, 100_000.0, 0.9, Some(shards));
        assert_eq!(count(&slots, Group::Hot), 135);
        assert_eq!(count(&slots, Group::SameShard), 4);
        assert_eq!(
            count(&slots, Group::HotThread) + count(&slots, Group::OtherThread),
            11
        );
        assert!(count(&slots, Group::HotThread) >= 2);
        for slot in &slots {
            match slot.group {
                Group::HotThread => assert_eq!(slot.thread, Some(2)),
                Group::OtherThread => assert_ne!(slot.thread, Some(2)),
                _ => {}
            }
        }
        for thread in 0..4 {
            let n = slots.iter().filter(|s| s.thread == Some(thread)).count();
            assert!((37..=38).contains(&n), "thread {thread}: {n}");
        }
    }

    #[test]
    fn a_server_that_says_nothing_about_shards_has_two_groups() {
        let slots = slots(150, 1000.0, 0.5, None);
        assert_eq!(count(&slots, Group::Hot), 75);
        assert_eq!(count(&slots, Group::Other), 75);
    }

    #[test]
    fn replies_are_taken_apart() {
        assert_eq!(reply(b"+OK\r\n+OK"), Some((Reply::Value, 5)));
        assert_eq!(reply(b"$3\r\nabc\r\n$"), Some((Reply::Value, 9)));
        assert_eq!(reply(b"$3\r\nabc\r"), None);
        assert_eq!(reply(b"$-1\r\n"), Some((Reply::Missing, 5)));
        assert_eq!(reply(b":12\r\n"), Some((Reply::Integer(12), 5)));
        assert_eq!(reply(b"-ERR no\r\n"), Some((Reply::Error, 9)));
        assert_eq!(reply(b""), None);
    }

    #[test]
    fn percentiles_are_samples() {
        let sorted: Vec<u64> = (1..=1000).collect();
        assert_eq!(percentile(&sorted, 500), Some(500));
        assert_eq!(percentile(&sorted, 999), Some(999));
        assert_eq!(percentile(&sorted, 1000), Some(1000));
        assert_eq!(percentile(&[7], 500), Some(7));
        assert_eq!(percentile(&[], 500), None);
    }

    #[test]
    fn gaps_have_the_mean_of_the_rate() {
        let mut random = Random(1);
        let total: u64 = (0..100_000).map(|_| random.gap_ns(1000.0)).sum();
        let mean = total as f64 / 100_000.0;
        assert!((mean - 1e6).abs() < 2e4, "{mean}");
    }
}
