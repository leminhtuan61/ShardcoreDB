//! Simulated time.
//!
//! The simulation has one time line, in microseconds, that only the
//! scheduler advances. A node does not see it. It sees its own two clocks:
//! a monotonic clock that may run a little fast or slow, and a wall clock
//! that is the monotonic clock plus an offset that can jump in either
//! direction.

/// A point in, or a span of, simulated time, in microseconds.
pub type Micros = u64;

/// The wall clock of a node whose offset is zero, at the start of a
/// simulation: a time in milliseconds since the Unix epoch.
pub const WALL_EPOCH_MS: u64 = 1_700_000_000_000;

/// What a node's clocks show at the moment it is given an input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Now {
    /// The node's monotonic clock, in milliseconds. It never goes back and
    /// goes on while the node is stalled or down.
    pub monotonic_ms: u64,
    /// The node's wall clock, in milliseconds since the Unix epoch. It can
    /// jump forwards and backwards.
    pub wall_ms: u64,
}

/// The clocks of one node.
#[derive(Clone, Debug)]
pub struct NodeClock {
    /// The simulated time at which the rate was last set.
    anchor: Micros,
    /// What the monotonic clock showed then.
    monotonic_at_anchor: Micros,
    /// How much faster (or, negative, slower) than simulated time the
    /// monotonic clock runs, in parts per million.
    rate_ppm: i64,
    /// What the wall clock is ahead of the monotonic clock, apart from
    /// [`WALL_EPOCH_MS`].
    wall_offset_ms: i64,
}

impl NodeClock {
    /// Clocks that run at `rate_ppm` parts per million faster than
    /// simulated time, with the wall clock `wall_offset_ms` ahead.
    pub fn new(rate_ppm: i64, wall_offset_ms: i64) -> Self {
        Self {
            anchor: 0,
            monotonic_at_anchor: 0,
            rate_ppm: clamp_rate(rate_ppm),
            wall_offset_ms,
        }
    }

    /// The monotonic clock at simulated time `at`, in microseconds.
    pub fn monotonic(&self, at: Micros) -> Micros {
        let elapsed = u128::from(at.saturating_sub(self.anchor));
        let scaled = elapsed * self.factor() / 1_000_000;
        self.monotonic_at_anchor + scaled as u64
    }

    /// Both clocks at simulated time `at`.
    pub fn now(&self, at: Micros) -> Now {
        let monotonic_ms = self.monotonic(at) / 1000;
        let wall = WALL_EPOCH_MS as i64 + monotonic_ms as i64 + self.wall_offset_ms;
        Now {
            monotonic_ms,
            wall_ms: wall.max(0) as u64,
        }
    }

    /// How much simulated time passes while the monotonic clock advances
    /// by `span`; at least one microsecond.
    pub fn simulated(&self, span: Micros) -> Micros {
        let simulated = (u128::from(span) * 1_000_000).div_ceil(self.factor());
        (simulated as u64).max(1)
    }

    /// Changes the rate of the monotonic clock from simulated time `at`
    /// on. What the clock shows at `at` does not change.
    pub fn set_rate(&mut self, at: Micros, rate_ppm: i64) {
        self.monotonic_at_anchor = self.monotonic(at);
        self.anchor = at;
        self.rate_ppm = clamp_rate(rate_ppm);
    }

    /// The rate of the monotonic clock, in parts per million over
    /// simulated time.
    pub fn rate_ppm(&self) -> i64 {
        self.rate_ppm
    }

    /// Moves the wall clock by `delta_ms`, forwards or backwards.
    pub fn jump(&mut self, delta_ms: i64) {
        self.wall_offset_ms = self.wall_offset_ms.saturating_add(delta_ms);
    }

    fn factor(&self) -> u128 {
        (1_000_000 + self.rate_ppm) as u128
    }
}

/// A clock runs at between half and twice the speed of simulated time.
fn clamp_rate(rate_ppm: i64) -> i64 {
    rate_ppm.clamp(-500_000, 1_000_000)
}
