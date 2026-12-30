//! When the ticks of a member are due.
//!
//! A member counts time in ticks: how long it has heard nothing from its
//! leader, for how long a majority has not answered it, how long a
//! handshake or a piece of a snapshot is outstanding. Each of these counts
//! silence, and silence is something the thread that gives the ticks has
//! to have been there for. A thread that was away for two seconds (the
//! process was stopped, the machine was busy, the disk held it up, or one
//! pass of its own loop took that long) has not heard two seconds of
//! silence: what the others sent meanwhile lies unread in its sockets.
//!
//! If such a thread gave the twenty ticks that are overdue before it
//! reads, a leader would find that no majority has answered it for two
//! election timeouts and give up its place, a follower would ask to be
//! elected against a leader whose heartbeats it has not read, and every
//! handshake under way would time out. So a [`Ticker`] gives
//!
//! * at most one tick per pass of the loop: the ticks that were missed
//!   are not made up for;
//! * and when more than one interval is overdue, a tick that is
//!   [late](Due::Late): the thread takes what has arrived first, and then
//!   gives it.
//!
//! # Why late ticks are safe
//!
//! With this a member's clock runs slow whenever its thread is late, and
//! never fast. Nothing here is right only as long as a tick is not longer
//! than its interval:
//!
//! * **Reads** are confirmed by a majority for every batch
//!   (the read index of the protocol, [`ReadOnlyOption::Safe`]); no member
//!   answers a read because of the time at which it last heard from the
//!   others. A leader that was away and is no longer the leader finds out
//!   from the answers to that question, however few ticks it counted.
//! * **Writes** are acknowledged when a majority has them in its log.
//! * **Elections.** A member that still counts on its leader ignores a
//!   request for its vote for one election timeout after it last heard
//!   from that leader. A slow clock makes that longer, so a member that
//!   was away votes later; the others do not need its vote unless it is
//!   one of the only two that run, and then it votes, or asks itself,
//!   one election timeout of its own ticks after it is back. The term of
//!   every message is checked before anything else, so a leader that was
//!   replaced while it was away steps down at the first message it reads.
//! * **Everything else** that is counted in ticks waits for something and
//!   then tries again or gives up: the hand-over of leadership, the
//!   pieces of a snapshot, handshakes and connections, operations that
//!   wait for a leader, a node that was removed and waits to be told so.
//!   Fewer ticks make each of them wait longer and none of them act
//!   sooner.
//!
//! What it costs is time, and it is bounded: a thread that is late in
//! every pass still gives one tick in every pass.
//!
//! [`ReadOnlyOption::Safe`]: raft::ReadOnlyOption::Safe

use std::ops::Add;
use std::time::Duration;

/// Whether a tick is to be given in a pass of the loop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Due {
    /// No tick: the interval has not passed.
    No,
    /// One tick, now.
    Now,
    /// One tick, once the pass has taken what arrived: more than one
    /// interval has passed, so the thread was away.
    Late,
}

/// Says in which passes of a loop a tick is due. `T` is a point in time
/// on a clock that does not go back: an [`Instant`](std::time::Instant),
/// or a [`Duration`] since some beginning.
#[derive(Clone, Copy, Debug)]
pub struct Ticker<T> {
    interval: Duration,
    /// When the next tick is due.
    next: T,
}

impl<T: Copy + Ord + Add<Duration, Output = T>> Ticker<T> {
    /// A ticker whose first tick is due one `interval` after `now`.
    pub fn new(now: T, interval: Duration) -> Self {
        Self {
            interval,
            next: now + interval,
        }
    }

    /// Whether a tick is to be given in the pass that begins at `now`. To
    /// be asked once per pass, before the pass takes what has arrived.
    pub fn due(&mut self, now: T) -> Due {
        if now < self.next {
            Due::No
        } else if now < self.next + self.interval {
            self.next = self.next + self.interval;
            Due::Now
        } else {
            // The intervals that were missed are not made up for.
            self.next = now + self.interval;
            Due::Late
        }
    }

    /// Until when the loop may sleep: the time at which the next tick is
    /// due.
    pub fn next(&self) -> T {
        self.next
    }

    /// Begins anew: the next tick is due one interval after `now`.
    pub fn restart(&mut self, now: T) {
        self.next = now + self.interval;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TICK: Duration = Duration::from_millis(100);

    fn at(ms: u64) -> Duration {
        Duration::from_millis(ms)
    }

    /// What the passes at `times` (milliseconds) are told.
    fn passes(ticker: &mut Ticker<Duration>, times: &[u64]) -> Vec<Due> {
        times.iter().map(|&ms| ticker.due(at(ms))).collect()
    }

    #[test]
    fn a_loop_that_is_on_time_ticks_once_per_interval() {
        let mut ticker = Ticker::new(at(0), TICK);
        let times: Vec<u64> = (0..=50).map(|pass| pass * 20).collect();
        let told = passes(&mut ticker, &times);
        for (time, due) in times.iter().zip(told) {
            let tick = *time > 0 && time % 100 == 0;
            assert_eq!(due, if tick { Due::Now } else { Due::No }, "at {time}");
        }
        assert_eq!(ticker.next(), at(1100));
    }

    #[test]
    fn a_pass_that_is_a_little_late_does_not_move_the_ticks() {
        let mut ticker = Ticker::new(at(0), TICK);
        let told = passes(&mut ticker, &[130, 199, 205, 330]);
        assert_eq!(told, [Due::Now, Due::No, Due::Now, Due::Now]);
        assert_eq!(ticker.next(), at(400));
    }

    #[test]
    fn a_thread_that_was_away_ticks_once_and_after_it_has_read() {
        let mut ticker = Ticker::new(at(0), TICK);
        assert_eq!(passes(&mut ticker, &[50, 100]), [Due::No, Due::Now]);
        // Two seconds without a pass: twenty ticks are overdue.
        assert_eq!(ticker.due(at(2150)), Due::Late);
        // One tick, and the next one a whole interval later.
        assert_eq!(ticker.next(), at(2250));
        let told = passes(&mut ticker, &[2151, 2200, 2249, 2250, 2300, 2350]);
        let (no, now) = (Due::No, Due::Now);
        assert_eq!(told, [no, no, no, now, no, now]);
    }

    #[test]
    fn a_thread_that_is_late_in_every_pass_ticks_in_every_pass() {
        let mut ticker = Ticker::new(at(0), TICK);
        let times: Vec<u64> = (1..=10).map(|pass| pass * 1500).collect();
        assert_eq!(passes(&mut ticker, &times), [Due::Late; 10]);
    }

    #[test]
    fn a_ticker_that_is_restarted_forgets_what_was_due() {
        let mut ticker = Ticker::new(at(0), TICK);
        ticker.restart(at(5000));
        let told = passes(&mut ticker, &[5001, 5099, 5100]);
        assert_eq!(told, [Due::No, Due::No, Due::Now]);
    }
}
