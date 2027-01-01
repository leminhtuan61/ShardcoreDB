//! A trace simulator for eviction policies on a log of segments.
//!
//! It replays seeded traces against models of the policies that were
//! candidates for the engine, and against exact LRU, FIFO and random
//! eviction, and reports the hit ratio of each at several cache sizes.
//!
//! The models count items, not bytes: every item has the same size. The
//! log is modelled with what decides its behaviour in the engine: a fixed
//! number of segments, of which one is kept for the cleaner and two are
//! open; dead entries that take room until their segment is walked;
//! compaction when a fifth of the log is dead; the walk that evicts ahead
//! of the writes, a few entries per write and a step per iteration of the
//! event loop; and the walk on demand of a write that still finds no
//! segment, which finishes the segment in hand and then takes segments
//! without second chance. The other policies get the same number of items
//! as the log has room for in all of its segments.
//!
//! A request is a read or a write. A read that misses is followed by a
//! write of the key, as a cache in front of a database is used. A write of
//! a key that is there appends a new version, as a `SET` of a value of
//! another length does (one of the same length is written in place, and is
//! then no different from a read here).
//!
//! The full table is printed by
//!
//! ```text
//! cargo test -p shardcoredb-storage --release --test eviction_sim -- --ignored --nocapture
//! ```
//!
//! and the tests that are not ignored hold the chosen policy to what the
//! table showed, on smaller traces, and the engine to its model.

use std::collections::VecDeque;

use shardcoredb_storage::{Engine, EvictionPolicy, SetOptions, ShardStore};

// ---- Traces ----

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

/// Ranks drawn from a Zipf distribution over `n` keys with exponent `alpha`.
struct Zipf {
    cdf: Vec<f64>,
}

impl Zipf {
    fn new(n: usize, alpha: f64) -> Self {
        let mut cdf = Vec::with_capacity(n);
        let mut sum = 0.0;
        for rank in 1..=n {
            sum += 1.0 / (rank as f64).powf(alpha);
            cdf.push(sum);
        }
        for value in &mut cdf {
            *value /= sum;
        }
        Self { cdf }
    }

    fn sample(&self, rng: &mut Rng) -> usize {
        let u = rng.unit();
        self.cdf.partition_point(|&c| c < u).min(self.cdf.len() - 1)
    }
}

/// A request of a trace: a key, and whether it counts towards the hit
/// ratio (the requests of a scan do not: what is measured there is what the
/// scan does to the others).
#[derive(Clone, Copy)]
struct Request {
    key: u32,
    counted: bool,
    write: bool,
}

struct Trace {
    name: String,
    requests: Vec<Request>,
    /// Keys are below this.
    universe: usize,
}

/// Spreads ranks over the key space, so that neighbours in rank are not
/// neighbours in the order of first use.
fn scatter(rank: usize, n: usize) -> u32 {
    ((rank as u64 * 2_654_435_761) % n as u64) as u32
}

fn zipf_trace(n: usize, alpha: f64, len: usize, seed: u64) -> Trace {
    write_trace(n, alpha, len, 0.0, seed)
}

/// Zipf requests of which the share `writes` are writes of the key.
fn write_trace(n: usize, alpha: f64, len: usize, writes: f64, seed: u64) -> Trace {
    let zipf = Zipf::new(n, alpha);
    let mut rng = Rng(seed);
    let requests = (0..len)
        .map(|_| {
            let key = scatter(zipf.sample(&mut rng), n);
            let write = rng.unit() < writes;
            Request {
                key,
                counted: !write,
                write,
            }
        })
        .collect();
    let name = if writes == 0.0 {
        format!("zipf {alpha}")
    } else {
        format!("zipf {alpha}, {:.0}% writes", writes * 100.0)
    };
    Trace {
        name,
        requests,
        universe: n,
    }
}

/// Zipf requests with, after every `every` of them, a scan of `scan` keys
/// that are asked for once each and never again.
fn scan_trace(n: usize, alpha: f64, len: usize, every: usize, scan: usize, seed: u64) -> Trace {
    let zipf = Zipf::new(n, alpha);
    let mut rng = Rng(seed);
    let mut requests = Vec::new();
    let mut cold = n as u32;
    for i in 0..len {
        requests.push(Request {
            key: scatter(zipf.sample(&mut rng), n),
            counted: true,
            write: false,
        });
        if (i + 1) % every == 0 {
            for _ in 0..scan {
                requests.push(Request {
                    key: cold,
                    counted: false,
                    write: false,
                });
                cold += 1;
            }
        }
    }
    Trace {
        name: format!("zipf {alpha} + scans of {scan}"),
        requests,
        universe: cold as usize,
    }
}

/// Zipf requests whose hot set moves: every `every` requests the ranks are
/// shifted by `step` keys.
fn shift_trace(n: usize, alpha: f64, len: usize, every: usize, step: usize, seed: u64) -> Trace {
    let zipf = Zipf::new(n, alpha);
    let mut rng = Rng(seed);
    let requests = (0..len)
        .map(|i| Request {
            key: scatter((zipf.sample(&mut rng) + (i / every) * step) % n, n),
            counted: true,
            write: false,
        })
        .collect();
    Trace {
        name: format!("zipf {alpha}, hot set moves by {step} every {every}"),
        requests,
        universe: n,
    }
}

/// Requests for keys that are popular because they are new: a new key comes
/// every `every` requests, and the age of the key asked for is Zipf.
fn recent_trace(n: usize, alpha: f64, len: usize, every: usize, seed: u64) -> Trace {
    let zipf = Zipf::new(n, alpha);
    let mut rng = Rng(seed);
    let mut newest = n;
    let requests = (0..len)
        .map(|i| {
            newest += usize::from(i % every == 0);
            Request {
                key: (newest - zipf.sample(&mut rng)) as u32,
                counted: true,
                write: false,
            }
        })
        .collect();
    Trace {
        name: format!("newest keys most popular, zipf {alpha}"),
        requests,
        universe: newest + 1,
    }
}

/// The worst case for a clock: `hot` keys, all of them read over and over
/// until every one carries the mark, then `burst` writes of new keys with
/// no read in between, and so on.
fn burst_trace(hot: usize, burst: usize, rounds: usize, seed: u64) -> Trace {
    let mut rng = Rng(seed);
    let mut requests = Vec::new();
    let mut new = hot as u32;
    for _ in 0..rounds {
        for _ in 0..10 * hot {
            requests.push(Request {
                key: rng.below(hot) as u32,
                counted: true,
                write: false,
            });
        }
        for _ in 0..burst {
            requests.push(Request {
                key: new,
                counted: false,
                write: true,
            });
            new += 1;
        }
    }
    Trace {
        name: format!("{hot} keys all in use, bursts of {burst} writes"),
        requests,
        universe: new as usize,
    }
}

// ---- Policies ----

trait Cache {
    /// A read: `true` if the key is in the cache.
    fn get(&mut self, key: u32) -> bool;
    /// A write of a key, in the cache or not.
    fn set(&mut self, key: u32);
    /// The end of an iteration of the event loop.
    fn tick(&mut self) {}
    /// What the walks of a log have done.
    fn counters(&self) -> Option<Counters> {
        None
    }
}

/// What the walks of a [`LogModel`] have done.
#[derive(Clone, Copy, Default)]
struct Counters {
    /// Keys evicted.
    evicted: u64,
    /// Of those, by a walk without second chance, and those of them that
    /// had been used.
    forced: u64,
    forced_used: u64,
    /// Entries copied to a survivor segment, by a walk that evicts and by
    /// compaction.
    copied: u64,
    /// Writes that found nothing to evict.
    refused: u64,
}

const NONE: u32 = u32::MAX;

/// Exact LRU: a doubly linked list through arrays indexed by key.
struct Lru {
    capacity: usize,
    len: usize,
    prev: Vec<u32>,
    next: Vec<u32>,
    present: Vec<bool>,
    newest: u32,
    oldest: u32,
}

impl Lru {
    fn new(capacity: usize, universe: usize) -> Self {
        Self {
            capacity,
            len: 0,
            prev: vec![NONE; universe],
            next: vec![NONE; universe],
            present: vec![false; universe],
            newest: NONE,
            oldest: NONE,
        }
    }

    fn unlink(&mut self, key: u32) {
        let (prev, next) = (self.prev[key as usize], self.next[key as usize]);
        if prev == NONE {
            self.oldest = next;
        } else {
            self.next[prev as usize] = next;
        }
        if next == NONE {
            self.newest = prev;
        } else {
            self.prev[next as usize] = prev;
        }
    }

    fn push(&mut self, key: u32) {
        self.prev[key as usize] = self.newest;
        self.next[key as usize] = NONE;
        if self.newest == NONE {
            self.oldest = key;
        } else {
            self.next[self.newest as usize] = key;
        }
        self.newest = key;
    }
}

impl Cache for Lru {
    fn get(&mut self, key: u32) -> bool {
        if !self.present[key as usize] {
            return false;
        }
        self.unlink(key);
        self.push(key);
        true
    }

    fn set(&mut self, key: u32) {
        if self.get(key) {
            return;
        }
        if self.len == self.capacity {
            let victim = self.oldest;
            self.unlink(victim);
            self.present[victim as usize] = false;
            self.len -= 1;
        }
        self.push(key);
        self.present[key as usize] = true;
        self.len += 1;
    }
}

/// FIFO, and with `second_chance` the classical CLOCK over single items.
struct Fifo {
    capacity: usize,
    queue: VecDeque<u32>,
    present: Vec<bool>,
    used: Vec<bool>,
    second_chance: bool,
}

impl Fifo {
    fn new(capacity: usize, universe: usize, second_chance: bool) -> Self {
        Self {
            capacity,
            queue: VecDeque::new(),
            present: vec![false; universe],
            used: vec![false; universe],
            second_chance,
        }
    }
}

impl Cache for Fifo {
    fn get(&mut self, key: u32) -> bool {
        if self.present[key as usize] {
            self.used[key as usize] = true;
        }
        self.present[key as usize]
    }

    fn set(&mut self, key: u32) {
        if self.get(key) {
            return;
        }
        while self.queue.len() == self.capacity {
            let victim = self.queue.pop_front().unwrap();
            if self.second_chance && self.used[victim as usize] {
                self.used[victim as usize] = false;
                self.queue.push_back(victim);
            } else {
                self.present[victim as usize] = false;
            }
        }
        self.queue.push_back(key);
        self.present[key as usize] = true;
        self.used[key as usize] = false;
    }
}

struct Random {
    capacity: usize,
    keys: Vec<u32>,
    present: Vec<bool>,
    rng: Rng,
}

impl Cache for Random {
    fn get(&mut self, key: u32) -> bool {
        self.present[key as usize]
    }

    fn set(&mut self, key: u32) {
        if self.present[key as usize] {
            return;
        }
        if self.keys.len() == self.capacity {
            let at = self.rng.below(self.keys.len());
            let victim = self.keys.swap_remove(at);
            self.present[victim as usize] = false;
        }
        self.keys.push(key);
        self.present[key as usize] = true;
    }
}

/// S3-FIFO as published (Yang et al., SOSP 2023, algorithm 1), over single
/// items: a small queue of a tenth of the cache, a main queue, a ghost
/// queue as long as the main one, and a counter of two bits per item.
struct S3Fifo {
    capacity: usize,
    small: VecDeque<u32>,
    main: VecDeque<u32>,
    present: Vec<bool>,
    freq: Vec<u8>,
    /// The number of the eviction from the small queue that put the key
    /// into the ghost queue; 0 if it is not there.
    ghost_at: Vec<u64>,
    ghosted: u64,
}

impl S3Fifo {
    fn new(capacity: usize, universe: usize) -> Self {
        Self {
            capacity,
            small: VecDeque::new(),
            main: VecDeque::new(),
            present: vec![false; universe],
            freq: vec![0; universe],
            ghost_at: vec![0; universe],
            ghosted: 0,
        }
    }

    fn evict(&mut self) {
        loop {
            if self.small.len() * 10 >= self.capacity || self.main.is_empty() {
                let Some(key) = self.small.pop_front() else {
                    continue;
                };
                if self.freq[key as usize] > 1 {
                    self.freq[key as usize] = 0;
                    self.main.push_back(key);
                } else {
                    self.present[key as usize] = false;
                    self.ghosted += 1;
                    self.ghost_at[key as usize] = self.ghosted;
                    return;
                }
            } else {
                let key = self.main.pop_front().unwrap();
                if self.freq[key as usize] > 0 {
                    self.freq[key as usize] -= 1;
                    self.main.push_back(key);
                } else {
                    self.present[key as usize] = false;
                    return;
                }
            }
        }
    }
}

impl Cache for S3Fifo {
    fn get(&mut self, key: u32) -> bool {
        if self.present[key as usize] {
            self.freq[key as usize] = (self.freq[key as usize] + 1).min(3);
        }
        self.present[key as usize]
    }

    fn set(&mut self, key: u32) {
        if self.get(key) {
            return;
        }
        if self.small.len() + self.main.len() == self.capacity {
            self.evict();
        }
        let ghost = self.ghost_at[key as usize];
        let in_ghost = ghost != 0 && self.ghosted - ghost < (self.capacity * 9 / 10) as u64;
        self.ghost_at[key as usize] = 0;
        self.freq[key as usize] = 0;
        self.present[key as usize] = true;
        if in_ghost {
            self.main.push_back(key);
        } else {
            self.small.push_back(key);
        }
    }
}

/// Which segment an evicting walk takes, and which entries it keeps.
#[derive(Clone, Copy, PartialEq)]
enum LogPolicy {
    /// CLOCK over the order of the log: the oldest segment goes; an entry
    /// that has been used is copied to the survivor segment.
    Clock,
    /// Two classes of segment: those filled with new keys (probation) and
    /// survivor segments. While the closed segments on probation are
    /// `share` percent of the log or more the oldest of them goes,
    /// otherwise the oldest survivor segment; an entry is kept if it was
    /// used at least `promote` times (probation) or once (survivor). With
    /// `ghost`, a key that comes back soon after it was evicted from
    /// probation is written to the survivor segment at once: S3-FIFO on
    /// segments.
    Probation {
        promote: u8,
        ghost: bool,
        share: usize,
    },
    /// The merge of Segcache (Yang et al., NSDI 2021): the four oldest
    /// segments become one, which keeps the entries used most often.
    Merge,
}

/// What a walk does with the live entries of its segment.
#[derive(Clone, Copy, PartialEq)]
enum Walk {
    /// Keeps those that have been used and evicts the others.
    Evict,
    /// Evicts all of them.
    Forced,
    /// Keeps all of them: the segment is taken for its dead entries.
    Compact,
}

#[derive(Clone, Copy, PartialEq)]
enum State {
    Open,
    Closed,
    Victim,
    Gone,
}

struct Segment {
    id: u32,
    keys: Vec<u32>,
    survivor: bool,
}

/// How the walks of a [`LogModel`] are paced.
#[derive(Clone, Copy)]
struct Pacing {
    /// Entries a write walks first while the head could not open another
    /// segment.
    per_write: usize,
    /// Entries the step of one iteration of the event loop walks.
    per_tick: usize,
}

const PACED: Pacing = Pacing {
    per_write: 8,
    per_tick: 1024,
};

/// No step of the event loop: the writes alone pace the walk, as within one
/// long pipeline.
const UNTICKED: Pacing = Pacing {
    per_write: 8,
    per_tick: 0,
};

/// A log of `max_segments` segments of `per_segment` items.
struct LogModel {
    policy: LogPolicy,
    pacing: Pacing,
    per_segment: usize,
    max_segments: usize,
    max_freq: u8,
    /// Segments that hold memory.
    held: usize,
    /// Per key: the segment and the slot of its live entry, and its uses.
    segment_of: Vec<u32>,
    slot_of: Vec<u32>,
    freq: Vec<u8>,
    ghost_at: Vec<u64>,
    ghosted: u64,
    /// Per segment, by id: its live entries and its state.
    live: Vec<u32>,
    state: Vec<State>,
    /// The open segments: head and survivor.
    open: [Option<Segment>; 2],
    /// The closed ones, oldest first, by class; without classes all are in
    /// the first.
    closed: [VecDeque<Segment>; 2],
    /// Entries written to closed segments, and those of them that are live.
    closed_slots: usize,
    closed_live: usize,
    /// The segment being walked, how far, and how.
    victim: Option<(Segment, usize, Walk)>,
    counters: Counters,
}

impl LogModel {
    fn new(
        policy: LogPolicy,
        max_freq: u8,
        pacing: Pacing,
        per_segment: usize,
        max_segments: usize,
        universe: usize,
    ) -> Self {
        Self {
            policy,
            pacing,
            per_segment,
            max_segments,
            max_freq,
            held: 0,
            segment_of: vec![NONE; universe],
            slot_of: vec![0; universe],
            freq: vec![0; universe],
            ghost_at: vec![0; universe],
            ghosted: 0,
            live: Vec::new(),
            state: Vec::new(),
            open: [None, None],
            closed: [VecDeque::new(), VecDeque::new()],
            closed_slots: 0,
            closed_live: 0,
            victim: None,
            counters: Counters::default(),
        }
    }

    /// `true` if one more segment may be opened and `reserve` still left.
    fn can_open(&self, reserve: usize) -> bool {
        self.held + 1 + reserve <= self.max_segments
    }

    /// The head could not open another segment: the last one is the
    /// cleaner's.
    fn low(&self) -> bool {
        !self.can_open(1)
    }

    fn full(&self, target: usize) -> bool {
        self.open[target]
            .as_ref()
            .is_none_or(|segment| segment.keys.len() == self.per_segment)
    }

    /// Appends an entry for `key`; `false` if that needs a segment and
    /// there is none.
    fn append(&mut self, key: u32, survivor: bool) -> bool {
        let target = usize::from(survivor);
        if self.full(target) {
            if !self.can_open(usize::from(!survivor)) {
                return false;
            }
            self.close(target);
            let id = self.live.len() as u32;
            self.live.push(0);
            self.state.push(State::Open);
            self.held += 1;
            self.open[target] = Some(Segment {
                id,
                keys: Vec::with_capacity(self.per_segment),
                survivor,
            });
        }
        let segment = self.open[target].as_mut().unwrap();
        self.segment_of[key as usize] = segment.id;
        self.slot_of[key as usize] = segment.keys.len() as u32;
        self.live[segment.id as usize] += 1;
        segment.keys.push(key);
        true
    }

    fn close(&mut self, target: usize) {
        let Some(segment) = self.open[target].take() else {
            return;
        };
        self.state[segment.id as usize] = State::Closed;
        self.closed_slots += segment.keys.len();
        self.closed_live += self.live[segment.id as usize] as usize;
        let class = match self.policy {
            LogPolicy::Probation { .. } => target,
            _ => 0,
        };
        // One class can hold segments of both kinds: keep it in the order
        // in which the segments were opened.
        let queue = &mut self.closed[class];
        let at = queue.partition_point(|other| other.id < segment.id);
        queue.insert(at, segment);
    }

    /// The entry of `key` is dead: overwritten, or evicted.
    fn kill(&mut self, key: u32) {
        let id = self.segment_of[key as usize] as usize;
        self.segment_of[key as usize] = NONE;
        self.live[id] -= 1;
        if self.state[id] == State::Closed {
            self.closed_live -= 1;
        }
    }

    fn take(&mut self, class: usize, at: usize, walk: Walk) {
        let segment = self.closed[class].remove(at).unwrap();
        self.state[segment.id as usize] = State::Victim;
        self.closed_slots -= segment.keys.len();
        self.closed_live -= self.live[segment.id as usize] as usize;
        self.victim = Some((segment, 0, walk));
    }

    /// Chooses the next segment to walk. Garbage first: over a fifth of
    /// the log dead, the segment with the fewest live entries is
    /// compacted. Otherwise, if the log is short of segments (or a write
    /// waits, `demand`), a segment to evict from, `forced` or not.
    fn pick(&mut self, demand: bool, forced: bool) -> bool {
        if self.policy == LogPolicy::Merge {
            return false;
        }
        let dead = self.closed_slots - self.closed_live;
        if dead > (self.held * self.per_segment / 5).max(self.per_segment) {
            let live = &self.live;
            let best = (0..2)
                .flat_map(|class| (0..self.closed[class].len()).map(move |at| (class, at)))
                .min_by_key(|&(class, at)| live[self.closed[class][at].id as usize]);
            if let Some((class, at)) = best {
                self.take(class, at, Walk::Compact);
                return true;
            }
        }
        if !demand && !self.low() {
            return false;
        }
        if self.closed[0].is_empty() && self.closed[1].is_empty() {
            if !demand {
                return false;
            }
            // Nothing is closed: the head is, so that the walk can have it.
            self.close(0);
            if self.closed[0].is_empty() {
                self.close(1);
            }
        }
        let share = match self.policy {
            LogPolicy::Probation { share, .. } => share,
            _ => 0,
        };
        let probation_first = self.closed[0].len() * 100 >= self.max_segments * share;
        let class = match (self.closed[0].is_empty(), self.closed[1].is_empty()) {
            (true, true) => return false,
            (false, true) => 0,
            (true, false) => 1,
            _ => usize::from(!probation_first),
        };
        self.take(class, 0, if forced { Walk::Forced } else { Walk::Evict });
        true
    }

    /// Looks at one entry of the segment being walked, and releases the
    /// segment after its last.
    fn step(&mut self) {
        let (segment, at, walk) = self.victim.as_mut().unwrap();
        let (id, survivor, walk) = (segment.id, segment.survivor, *walk);
        if let Some(&key) = segment.keys.get(*at) {
            *at += 1;
            let slot = *at as u32 - 1;
            if self.segment_of[key as usize] == id && self.slot_of[key as usize] == slot {
                let freq = self.freq[key as usize];
                let keep = match (walk, self.policy) {
                    (Walk::Compact, _) => true,
                    (Walk::Forced, _) => false,
                    (Walk::Evict, LogPolicy::Probation { promote, .. }) if !survivor => {
                        freq >= promote
                    }
                    (Walk::Evict, _) => freq > 0,
                };
                self.kill(key);
                if keep {
                    if walk == Walk::Evict {
                        // A survivor that is kept loses one use; a key
                        // that leaves probation starts anew.
                        self.freq[key as usize] = if survivor { freq - 1 } else { 0 };
                    }
                    self.counters.copied += 1;
                    assert!(self.append(key, true), "no segment for a survivor");
                } else {
                    self.counters.evicted += 1;
                    if walk == Walk::Forced {
                        self.counters.forced += 1;
                        self.counters.forced_used += u64::from(freq > 0);
                    }
                    if !survivor {
                        self.ghosted += 1;
                        self.ghost_at[key as usize] = self.ghosted;
                    }
                }
            }
        }
        let (segment, at, _) = self.victim.as_ref().unwrap();
        if *at >= segment.keys.len() {
            assert_eq!(self.live[id as usize], 0);
            self.state[id as usize] = State::Gone;
            self.held -= 1;
            self.victim = None;
        }
    }

    /// Walks up to `budget` entries, if there is anything to walk for.
    fn walk(&mut self, budget: usize) {
        for _ in 0..budget {
            if self.victim.is_none() && !self.pick(false, false) {
                return;
            }
            self.step();
        }
    }

    /// A write has found no segment for the head: finishes the segment in
    /// hand, or one segment with second chance, and after that takes
    /// segments without, until the head can open one.
    fn on_demand(&mut self) {
        self.close(0);
        let mut evicting = 0;
        while !self.can_open(1) {
            if self.policy == LogPolicy::Merge {
                if !self.merge() {
                    return;
                }
                continue;
            }
            if self.victim.is_none() && !self.pick(true, evicting >= 1) {
                return;
            }
            if self.victim.as_ref().unwrap().2 != Walk::Compact {
                evicting += 1;
            }
            while self.victim.is_some() {
                self.step();
            }
        }
    }

    /// Makes one segment of the four oldest, keeping the entries used most.
    fn merge(&mut self) -> bool {
        let mut entries = Vec::new();
        for _ in 0..4 {
            let Some(segment) = self.closed[0].pop_front() else {
                break;
            };
            self.closed_slots -= segment.keys.len();
            self.closed_live -= self.live[segment.id as usize] as usize;
            self.state[segment.id as usize] = State::Gone;
            self.held -= 1;
            for (slot, &key) in segment.keys.iter().enumerate() {
                if self.segment_of[key as usize] == segment.id
                    && self.slot_of[key as usize] == slot as u32
                {
                    self.live[segment.id as usize] -= 1;
                    self.segment_of[key as usize] = NONE;
                    entries.push(key);
                }
            }
        }
        if entries.is_empty() {
            return self.held < self.max_segments - 1;
        }
        // The most used first; among equals, the order of the log.
        entries.sort_by_key(|&key| std::cmp::Reverse(self.freq[key as usize]));
        self.close(1);
        for (i, key) in entries.into_iter().enumerate() {
            if i < self.per_segment && self.freq[key as usize] > 0 {
                self.freq[key as usize] /= 2;
                self.counters.copied += 1;
                assert!(self.append(key, true), "no segment for the merged one");
            } else {
                self.counters.evicted += 1;
            }
        }
        self.close(1);
        true
    }

    /// Appends a new entry at the head, making room first.
    fn write(&mut self, key: u32, survivor: bool) {
        if self.low() {
            self.walk(self.pacing.per_write);
        }
        if !survivor && self.full(0) && !self.can_open(1) {
            self.on_demand();
        }
        if !self.append(key, survivor) && !(survivor && self.append(key, false)) {
            self.counters.refused += 1;
        }
    }
}

impl Cache for LogModel {
    fn get(&mut self, key: u32) -> bool {
        let present = self.segment_of[key as usize] != NONE;
        if present {
            self.freq[key as usize] = (self.freq[key as usize] + 1).min(self.max_freq);
        }
        present
    }

    fn set(&mut self, key: u32) {
        if self.get(key) {
            // A new version at the head. It keeps the uses of the old one,
            // and the write has just counted as one more.
            self.kill(key);
            self.write(key, false);
            return;
        }
        self.freq[key as usize] = 0;
        let ghost = self.ghost_at[key as usize];
        self.ghost_at[key as usize] = 0;
        let back = matches!(self.policy, LogPolicy::Probation { ghost: true, .. })
            && ghost != 0
            && self.ghosted - ghost < (self.max_segments * self.per_segment) as u64;
        self.write(key, back);
    }

    fn tick(&mut self) {
        self.walk(self.pacing.per_tick);
    }

    fn counters(&self) -> Option<Counters> {
        Some(self.counters)
    }
}

// ---- Replay ----

/// The policies of the table, by name.
const POLICIES: &[&str] = &[
    "exact LRU",
    "FIFO",
    "random",
    "CLOCK, per item",
    "S3-FIFO, per item (published)",
    "log: CLOCK",
    "log: probation 10%",
    "log: probation 20%",
    "log: probation 30%",
    "log: probation 40%",
    "log: probation 30%, two uses",
    "log: probation 10%, ghost",
    "log: merge of 4 (Segcache), 8 bits",
];

/// The policy that was chosen for the engine.
const CHOSEN: &str = "log: probation 30%";

/// Requests one iteration of the event loop executes.
const BATCH: usize = 256;

/// A cache with the policy `name` and the memory of `segments` segments of
/// `per_segment` items.
fn build(
    name: &str,
    pacing: Pacing,
    per_segment: usize,
    segments: usize,
    universe: usize,
) -> Box<dyn Cache> {
    let capacity = per_segment * segments;
    let log = |policy, max_freq| {
        Box::new(LogModel::new(
            policy,
            max_freq,
            pacing,
            per_segment,
            segments,
            universe,
        ))
    };
    let probation = |promote, ghost, share| LogPolicy::Probation {
        promote,
        ghost,
        share,
    };
    match name {
        "exact LRU" => Box::new(Lru::new(capacity, universe)),
        "FIFO" => Box::new(Fifo::new(capacity, universe, false)),
        "random" => Box::new(Random {
            capacity,
            keys: Vec::new(),
            present: vec![false; universe],
            rng: Rng(7),
        }),
        "CLOCK, per item" => Box::new(Fifo::new(capacity, universe, true)),
        "S3-FIFO, per item (published)" => Box::new(S3Fifo::new(capacity, universe)),
        "log: CLOCK" => log(LogPolicy::Clock, 1),
        "log: probation 10%" => log(probation(1, false, 10), 1),
        "log: probation 20%" => log(probation(1, false, 20), 1),
        "log: probation 30%" => log(probation(1, false, 30), 1),
        "log: probation 40%" => log(probation(1, false, 40), 1),
        "log: probation 30%, two uses" => log(probation(2, false, 30), 3),
        "log: probation 10%, ghost" => log(probation(1, true, 10), 1),
        "log: merge of 4 (Segcache), 8 bits" => log(LogPolicy::Merge, 255),
        other => panic!("no policy {other}"),
    }
}

/// The result of one replay.
struct Outcome {
    /// The share of the counted requests that hit.
    hit_ratio: f64,
    counters: Option<Counters>,
}

/// Replays `trace` against the policy `name` with room for `capacity`
/// items in `segments` segments. The first tenth of the trace warms the
/// cache up and is not counted.
fn replay(trace: &Trace, name: &str, pacing: Pacing, capacity: usize, segments: usize) -> Outcome {
    let per_segment = (capacity / segments).max(4);
    let mut cache = build(name, pacing, per_segment, segments, trace.universe);
    let warm = trace.requests.len() / 10;
    let (mut hits, mut counted) = (0u64, 0u64);
    for (i, request) in trace.requests.iter().enumerate() {
        if request.write {
            cache.set(request.key);
        } else {
            let hit = cache.get(request.key);
            if !hit {
                cache.set(request.key);
            }
            if i >= warm && request.counted {
                counted += 1;
                hits += u64::from(hit);
            }
        }
        if (i + 1) % BATCH == 0 {
            cache.tick();
        }
    }
    Outcome {
        hit_ratio: hits as f64 / counted as f64,
        counters: cache.counters(),
    }
}

/// Bytes of an item of [`replay_engine`], or one less. Under Miri, which
/// takes long for each of them, the items are large.
const ENGINE_ITEM: usize = if cfg!(miri) { 64_016 } else { 1_016 };

/// Items of [`replay_engine`] in one segment of the engine's log.
const ENGINE_ITEMS: usize = (1 << 20) / ENGINE_ITEM;

/// [`replay`] against the engine itself, with a limit of `segments` MiB and
/// items of [`ENGINE_ITEM`] bytes or one less: each write of a key that is there changes
/// the length, so that it is not made in place.
fn replay_engine(trace: &Trace, segments: usize) -> f64 {
    let mut engine = Engine::with_memory_limit(segments << 20);
    engine.set_eviction(EvictionPolicy::AllKeysClock);
    let value = [7u8; ENGINE_ITEM - 16];
    let mut longer = vec![false; trace.universe];
    let warm = trace.requests.len() / 10;
    let (mut hits, mut counted) = (0u64, 0u64);
    for (i, request) in trace.requests.iter().enumerate() {
        let key = u64::from(request.key).to_le_bytes();
        let hit = !request.write && engine.get(&key, 0).is_some();
        if !hit {
            let longer = &mut longer[request.key as usize];
            *longer = !*longer;
            let value = &value[usize::from(!*longer)..];
            engine
                .set_evicting(&key, value, SetOptions::new(), 0)
                .expect("a cache takes every write");
        }
        if i >= warm && request.counted && !request.write {
            counted += 1;
            hits += u64::from(hit);
        }
        if (i + 1) % BATCH == 0 {
            engine.clean(64 * 1024, 0);
        }
    }
    hits as f64 / counted as f64
}

fn hit_ratio(trace: &Trace, name: &str, capacity: usize) -> f64 {
    replay(trace, name, PACED, capacity, 64).hit_ratio
}

fn traces(keys: usize, len: usize) -> Vec<Trace> {
    let mut traces: Vec<Trace> = [0.6, 0.8, 1.0, 1.2]
        .iter()
        .enumerate()
        .map(|(i, &alpha)| zipf_trace(keys, alpha, len, 11 + i as u64))
        .collect();
    traces.push(scan_trace(keys, 1.0, len, len / 10, keys / 2, 21));
    traces.push(shift_trace(keys, 1.0, len, len / 20, keys / 50, 31));
    traces.push(shift_trace(keys, 1.0, len, len / 200, keys / 500, 32));
    traces.push(shift_trace(keys, 0.8, len, len / 20, keys / 50, 33));
    traces.push(recent_trace(keys, 1.0, len, 10, 61));
    traces.push(recent_trace(keys, 0.8, len, 4, 62));
    traces.push(write_trace(keys, 1.0, len, 0.1, 41));
    traces.push(write_trace(keys, 1.0, len, 0.5, 51));
    traces
}

/// Prints the tables. Not a test of anything: run it to see the figures.
#[test]
#[ignore = "prints the tables of hit ratios; takes a minute or two in a release build"]
fn report() {
    let keys = 100_000;
    let sizes = [keys / 100, keys * 3 / 100, keys / 10, keys * 3 / 10];
    let traces = traces(keys, 2_000_000);
    // The mean over all traces and sizes of the hit ratio relative to LRU,
    // and in how many of them the policy is within a point of the best log.
    let mut relative = vec![0.0; POLICIES.len()];
    let mut cells = 0;
    println!("Hit ratio, log of 64 segments, {keys} keys");
    for trace in &traces {
        println!("\n{}", trace.name);
        print!("{:<38}", "cache size, in keys");
        for size in sizes {
            print!("{size:>9}");
        }
        println!("   evicted without second chance | copies per eviction");
        let mut lru = Vec::new();
        for (p, name) in POLICIES.iter().enumerate() {
            print!("{name:<38}");
            let mut notes = String::new();
            for (s, &size) in sizes.iter().enumerate() {
                let outcome = replay(trace, name, PACED, size, 64);
                if p == 0 {
                    lru.push(outcome.hit_ratio);
                }
                relative[p] += outcome.hit_ratio / lru[s];
                print!("{:>8.2}%", outcome.hit_ratio * 100.0);
                if let Some(c) = outcome.counters {
                    let evicted = c.evicted.max(1) as f64;
                    notes += &format!(
                        " {:.2}%|{:.2}",
                        c.forced as f64 * 100.0 / evicted,
                        c.copied as f64 / evicted
                    );
                    assert_eq!(c.refused, 0, "{name}: a write found nothing to evict");
                }
            }
            println!("  {notes}");
        }
        cells += sizes.len();
    }
    println!("\nMean hit ratio relative to exact LRU, all traces and sizes");
    for (name, sum) in POLICIES.iter().zip(&relative) {
        println!("{name:<38}{:>8.3}", sum / cells as f64);
    }

    println!("\nSmall shares: hit ratio with room for 10000 keys in N segments,");
    println!("and the share of evictions made without second chance");
    let writes = traces.last().unwrap();
    for trace in [&traces[2], &traces[4], &traces[5], writes] {
        println!("\n{}", trace.name);
        println!(
            "{:<26}{:>9}{:>9}{:>9}{:>9}{:>9}",
            "segments", 4, 8, 16, 32, 64
        );
        for name in ["exact LRU", "log: CLOCK", CHOSEN] {
            print!("{name:<26}");
            let mut notes = String::new();
            for segments in [4, 8, 16, 32, 64] {
                let outcome = replay(trace, name, PACED, 10_000, segments);
                print!("{:>8.2}%", outcome.hit_ratio * 100.0);
                if let Some(c) = outcome.counters {
                    notes += &format!(" {:.2}%", c.forced as f64 * 100.0 / c.evicted.max(1) as f64);
                }
            }
            println!("  {notes}");
        }
    }

    println!("\nWrites that outrun the walk: evictions without second chance, with the");
    println!("step of the event loop after every 256 requests, and with none at all");
    let size = 10_000;
    let mut all = traces;
    for burst in [size / 64, size / 10, size, 3 * size] {
        all.push(burst_trace(size * 8 / 10, burst, 20, 71));
    }
    for trace in &all {
        print!("{:<54}", trace.name);
        print!(
            "LRU {:>6.2}%",
            replay(trace, "exact LRU", PACED, size, 64).hit_ratio * 100.0
        );
        for pacing in [PACED, UNTICKED] {
            let outcome = replay(trace, CHOSEN, pacing, size, 64);
            let c = outcome.counters.unwrap();
            print!(
                " | {:>6.2}% forced {:>5.2}%, used {:>5.2}%",
                outcome.hit_ratio * 100.0,
                c.forced as f64 * 100.0 / c.evicted.max(1) as f64,
                c.forced_used as f64 * 100.0 / c.evicted.max(1) as f64,
            );
        }
        println!();
    }
}

/// Small traces for the tests that are not ignored.
fn small() -> (usize, Vec<Trace>) {
    let keys = 20_000;
    (keys, traces(keys, 300_000))
}

#[test]
#[cfg_attr(miri, ignore = "runs models alone, which have no unsafe code")]
fn the_chosen_policy_is_close_to_lru_and_above_fifo() {
    let (keys, traces) = small();
    for trace in &traces {
        for size in [keys / 20, keys / 5] {
            let lru = hit_ratio(trace, "exact LRU", size);
            let fifo = hit_ratio(trace, "FIFO", size);
            let chosen = hit_ratio(trace, CHOSEN, size);
            assert!(
                chosen >= fifo,
                "{}, {size} keys: {chosen:.4} is below FIFO's {fifo:.4}",
                trace.name
            );
            assert!(
                chosen >= 0.9 * lru,
                "{}, {size} keys: {chosen:.4} is far below LRU's {lru:.4}",
                trace.name
            );
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "runs models alone, which have no unsafe code")]
fn the_chosen_policy_keeps_the_hot_set_through_a_scan() {
    let (keys, _) = small();
    let size = keys / 10;
    let quiet = zipf_trace(keys, 1.0, 300_000, 21);
    let scanned = scan_trace(keys, 1.0, 300_000, 30_000, keys / 2, 21);
    let without = hit_ratio(&quiet, CHOSEN, size);
    let with = hit_ratio(&scanned, CHOSEN, size);
    // Each scan is five times the cache. It may cost a little, not the
    // hot set.
    assert!(
        with >= without - 0.03,
        "hit ratio {with:.4} with scans, {without:.4} without"
    );
    // LRU, which a scan flushes, loses more.
    let lru = hit_ratio(&scanned, "exact LRU", size);
    assert!(with > lru, "{with:.4} against LRU's {lru:.4}");
}

#[test]
#[cfg_attr(miri, ignore = "runs models alone, which have no unsafe code")]
fn the_walk_on_demand_is_rare_and_no_write_is_refused() {
    let (keys, traces) = small();
    for trace in &traces {
        let outcome = replay(trace, CHOSEN, PACED, keys / 10, 64);
        let c = outcome.counters.unwrap();
        assert_eq!(c.refused, 0, "{}", trace.name);
        assert!(
            c.forced * 100 <= c.evicted,
            "{}: {} of {} evictions without second chance",
            trace.name,
            c.forced,
            c.evicted
        );
    }
}

/// The model of the chosen policy is one of the engine: both have the same
/// hit ratio on the same requests. Under Miri there are too few of them for a
/// ratio, and the engine alone is what is run.
#[test]
fn the_engine_does_what_the_model_does() {
    let limits: &[usize] = if cfg!(miri) { &[8] } else { &[8, 16] };
    for &segments in limits {
        let capacity = segments * ENGINE_ITEMS;
        let (keys, len) = if cfg!(miri) { (2, 2) } else { (10, 40) };
        let (keys, len) = (keys * capacity, len * capacity);
        for trace in [
            zipf_trace(keys, 1.0, len, 71),
            scan_trace(keys, 1.0, len, len / 10, keys / 4, 72),
            shift_trace(keys, 1.0, len, len / 20, keys / 50, 73),
            write_trace(keys, 1.0, len, 0.5, 74),
        ] {
            let engine = replay_engine(&trace, segments);
            if cfg!(miri) {
                continue;
            }
            let model = replay(&trace, CHOSEN, PACED, capacity, segments).hit_ratio;
            println!(
                "{:<45} {segments:>3} segments: engine {:.2}%, model {:.2}%",
                trace.name,
                engine * 100.0,
                model * 100.0
            );
            assert!(
                (engine - model).abs() < 0.015,
                "{}, {segments} segments: {engine:.4}, the model {model:.4}",
                trace.name
            );
        }
    }
}
