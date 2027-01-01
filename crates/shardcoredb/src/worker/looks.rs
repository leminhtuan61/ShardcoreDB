//! Finds the sockets whose last wake-up the kernel has lost.
//!
//! # The fault
//!
//! A multishot request of io_uring stays in the wait queue of its socket.
//! The kernel counts the wake-ups that arrive while none of them has been
//! handled, but only up to 128 (`IO_POLL_REF_BIAS` in `io_uring/poll.c`);
//! from there it sets a flag instead. The thread that handles them clears
//! the flag, takes what the socket has, subtracts what it found counted, and
//! is done if nothing is left: it does not look at the flag again. A
//! wake-up between the last look at the socket and that subtraction is lost
//! if there were 128 before it. What it announced stays in the socket until
//! the next one arrives, and a client that waits for its reply sends
//! nothing more.
//!
//! It takes a client that sends at least 128 small segments while the thread
//! is away from the kernel, and the last of them at the wrong moment, so it
//! is rare. Commit 937d38dcacd6 of Linux repairs it.
//!
//! # The way round it
//!
//! A socket from which something was received is looked at once when it has
//! been quiet for [`EVERY`] to twice that. If there is something in it, and
//! the next iteration does not receive it either, the request is cancelled
//! and made anew, and a new request begins with a look at the socket.
//!
//! One look is enough. The wake-up is lost while the kernel handles others,
//! which ends with a completion, so it happened before the look if it
//! happened at all. Since then the count is zero (the flag may still be
//! set), and a wake-up that finds it so makes the kernel handle the request
//! whether or not the flag is set. Whatever arrives after the look, or
//! between the look and the moment the socket is taken off, has such a
//! wake-up: it is received, and that puts the socket on again. Only what
//! arrived just before the look can be found although its wake-up is on its
//! way. That is why there is a second iteration: entering the kernel handles
//! every wake-up there is.
//!
//! # What it costs
//!
//! Receiving stores two bytes. Going round reads one byte per connection
//! every [`EVERY`]. Looking is a system call, at most [`LOOKS_PER_STEP`] per
//! millisecond, and only for sockets that have just become quiet: the
//! connections that receive all the time are never looked at. The rounds
//! are started by a timer on the ring, so a thread waits for completions as
//! it always does; when no socket is left to be looked at there is no timer,
//! and the thread sleeps until there is work.
//!
//! # Files that are put away late
//!
//! The timer serves a second purpose. A request that waited too long for a
//! socket, or that is an operation on a file, is handed to a worker thread
//! of the kernel, and then the worker can be the last to let go of it: after
//! the completion has been read, and after this thread has closed the file.
//! The kernel then closes the file in this thread, when it returns from its
//! wait. Linux 6.3 and later, up to the repair in commit 04beb6e0e08c, do
//! not notice that there is something to do and go on waiting, for as long
//! as nothing else happens. A connection is ended on the wire before that
//! (`Worker::remove`), but the file remains, with the memory of a socket or
//! the space of a file that was deleted. So a thread that has closed
//! something ([`Looks::closed`]) gets a timer for the next two rounds,
//! whether or not there is a socket to look at: it returns from its wait at
//! least [`EVERY`] after the file was closed, and at most twice that.

use std::mem;

use io_uring::types::Timespec;

/// How often the sockets are gone through.
static EVERY: Timespec = Timespec::new().nsec(50_000_000);
/// The wait before a round that was interrupted goes on, and before sockets
/// that had something in them are tried again.
static SOON: Timespec = Timespec::new().nsec(1_000_000);

/// How long until the next step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Wait {
    Every,
    Soon,
}

impl Wait {
    pub fn timespec(self) -> &'static Timespec {
        match self {
            Self::Every => &EVERY,
            Self::Soon => &SOON,
        }
    }
}

/// Most sockets that are looked at in one step.
const LOOKS_PER_STEP: usize = 32;

/// Stands for the listening socket where others are named by their slot.
pub(super) const LISTENER: u32 = u32::MAX;

/// What is known of a socket.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Heard {
    /// Nothing was received from it since it was looked at, or ever.
    #[default]
    Nothing,
    /// Something was received since the last round.
    Lately,
    /// Nothing was received since the last round, but before it.
    Before,
    /// It was quiet, and there was something in it.
    Suspect,
}

/// The sockets of a thread that are still to be looked at.
#[derive(Debug, Default)]
pub(super) struct Looks {
    /// By slot; those beyond the end are `Nothing`.
    heard: Vec<Heard>,
    listener: Heard,
    /// Where the round that is under way goes on.
    at: Option<usize>,
    /// Those that are `Suspect`.
    suspects: Vec<u32>,
    /// When a socket or a file was closed.
    closed: Heard,
    /// Some are neither `Nothing` nor `Suspect`, or `closed` is not
    /// `Nothing`.
    any: bool,
    /// A timer is on the ring.
    timer: bool,
}

impl Looks {
    /// Something was received from the connection at `slot`.
    #[inline]
    pub fn heard(&mut self, slot: u32) {
        if let Some(heard) = self.heard.get_mut(slot as usize) {
            *heard = Heard::Lately;
            self.any = true;
        }
    }

    /// A connection was accepted.
    pub fn heard_listener(&mut self) {
        self.listener = Heard::Lately;
        self.any = true;
    }

    /// A socket or a file was closed, or may have been: the thread returns
    /// from its wait when whoever else had it will have let go of it.
    pub fn closed(&mut self) {
        self.closed = Heard::Lately;
        self.any = true;
    }

    /// There is a new connection at `slot`.
    pub fn insert(&mut self, slot: u32) {
        let slot = slot as usize;
        if self.heard.len() <= slot {
            self.heard.resize(slot + 1, Heard::Nothing);
        }
        self.heard[slot] = Heard::Nothing;
    }

    /// The timer to be put on the ring, if one is needed and there is none.
    /// It counts as being there from here on, until [`timer_ended`].
    ///
    /// [`timer_ended`]: Self::timer_ended
    #[inline]
    pub fn take_timer(&mut self) -> Option<Wait> {
        if self.timer || !(self.any || self.at.is_some() || !self.suspects.is_empty()) {
            return None;
        }
        self.timer = true;
        Some(if self.at.is_some() || !self.suspects.is_empty() {
            Wait::Soon
        } else {
            Wait::Every
        })
    }

    pub fn timer_ended(&mut self) {
        self.timer = false;
    }

    /// The sockets that had something in them in the last step and from
    /// which nothing was received since.
    pub fn take_lost(&mut self) -> Vec<u32> {
        let mut suspects = mem::take(&mut self.suspects);
        suspects.retain(|&slot| {
            let heard = match slot {
                LISTENER => Some(&mut self.listener),
                _ => self.heard.get_mut(slot as usize),
            };
            heard.is_some_and(|heard| {
                let lost = *heard == Heard::Suspect;
                if lost {
                    *heard = Heard::Nothing;
                }
                lost
            })
        });
        suspects
    }

    /// Begins a round or goes on with one. `look` says whether there is
    /// something in the socket; it is asked for those that have been quiet.
    pub fn step(&mut self, mut look: impl FnMut(u32) -> bool) {
        let begin = self.at.take().unwrap_or_else(|| {
            self.any = false;
            if self.listener == Heard::Before && look(LISTENER) {
                self.listener = Heard::Suspect;
                self.suspects.push(LISTENER);
            } else {
                self.any |= age(&mut self.listener);
            }
            self.any |= age(&mut self.closed);
            0
        });
        let mut looks = 0;
        for (slot, heard) in self.heard.iter_mut().enumerate().skip(begin) {
            if *heard == Heard::Nothing {
                continue;
            }
            if *heard == Heard::Before {
                if looks == LOOKS_PER_STEP {
                    self.at = Some(slot);
                    return;
                }
                looks += 1;
                // Slots are numbered by `u32`.
                let slot = slot as u32;
                if look(slot) {
                    *heard = Heard::Suspect;
                    self.suspects.push(slot);
                    continue;
                }
            }
            self.any |= age(heard);
        }
    }
}

/// A round has passed: `true` if there has to be another one for this socket.
fn age(heard: &mut Heard) -> bool {
    *heard = match *heard {
        Heard::Lately => Heard::Before,
        Heard::Suspect => Heard::Suspect,
        Heard::Before | Heard::Nothing => Heard::Nothing,
    };
    *heard == Heard::Before
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs one step; returns the sockets that were looked at. Those in
    /// `full` have something in them.
    fn step(looks: &mut Looks, full: &[u32]) -> Vec<u32> {
        let mut asked = Vec::new();
        looks.timer_ended();
        looks.step(|slot| {
            asked.push(slot);
            full.contains(&slot)
        });
        asked
    }

    fn with_connections(number: u32) -> Looks {
        let mut looks = Looks::default();
        (0..number).for_each(|slot| looks.insert(slot));
        looks
    }

    #[test]
    fn a_socket_is_looked_at_once_when_it_has_become_quiet() {
        let mut looks = with_connections(3);
        assert!(looks.take_timer().is_none(), "nothing was received");
        looks.heard(1);
        assert_eq!(looks.take_timer(), Some(Wait::Every));
        assert!(looks.take_timer().is_none(), "there is a timer");
        assert!(step(&mut looks, &[]).is_empty());
        // It received again: not quiet.
        looks.heard(1);
        assert!(step(&mut looks, &[]).is_empty());
        assert_eq!(looks.take_timer(), Some(Wait::Every));
        assert_eq!(step(&mut looks, &[]), [1]);
        assert!(looks.take_lost().is_empty());
        assert!(looks.take_timer().is_none(), "nothing is left to look at");
        assert!(step(&mut looks, &[]).is_empty());
    }

    #[test]
    fn what_is_received_after_all_was_not_lost() {
        let mut looks = with_connections(3);
        (0..3).for_each(|slot| looks.heard(slot));
        looks.heard_listener();
        step(&mut looks, &[]);
        let asked = step(&mut looks, &[0, 2, LISTENER]);
        assert_eq!(asked, [LISTENER, 0, 1, 2]);
        assert_eq!(looks.take_timer(), Some(Wait::Soon));
        looks.heard(0);
        assert_eq!(looks.take_lost(), [LISTENER, 2]);
        assert!(looks.take_lost().is_empty());
        // The one that received is looked at again, the others are not.
        step(&mut looks, &[]);
        assert_eq!(step(&mut looks, &[]), [0]);
    }

    #[test]
    fn a_connection_does_not_inherit_what_its_slot_had() {
        let mut looks = with_connections(2);
        looks.heard(0);
        looks.heard(1);
        step(&mut looks, &[]);
        looks.insert(0);
        assert_eq!(step(&mut looks, &[0, 1]), [1]);
        looks.insert(1);
        assert!(looks.take_lost().is_empty());
    }

    #[test]
    fn a_thread_that_closed_something_returns_from_its_wait_twice() {
        let mut looks = with_connections(2);
        looks.closed();
        assert_eq!(looks.take_timer(), Some(Wait::Every));
        // However many are closed meanwhile, there is one timer.
        looks.closed();
        assert!(looks.take_timer().is_none());
        assert!(step(&mut looks, &[0, 1]).is_empty());
        // The timer had been there before the last one was closed.
        assert_eq!(looks.take_timer(), Some(Wait::Every));
        assert!(step(&mut looks, &[0, 1]).is_empty());
        assert!(looks.take_timer().is_none(), "the thread sleeps");
    }

    #[test]
    fn a_step_looks_at_a_bounded_number_of_sockets() {
        const MANY: u32 = 100;
        let mut looks = with_connections(MANY);
        (0..MANY).for_each(|slot| looks.heard(slot));
        assert!(step(&mut looks, &[]).is_empty());
        let mut asked = Vec::new();
        for left in [68, 36, 4, 0] {
            let some = step(&mut looks, &[]);
            assert!(some.len() <= LOOKS_PER_STEP);
            asked.extend(some);
            assert_eq!(asked.len(), (MANY - left) as usize);
            // At the end of the round there is the one that received after
            // the round had passed it: not forgotten.
            let wait = if left > 0 { Wait::Soon } else { Wait::Every };
            assert_eq!(looks.take_timer(), Some(wait));
            if left == 4 {
                looks.heard(0);
            }
        }
        assert_eq!(asked, (0..MANY).collect::<Vec<_>>());
    }
}
