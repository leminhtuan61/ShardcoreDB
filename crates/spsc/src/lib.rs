//! A bounded, lock-free, single-producer/single-consumer ring.
//!
//! [`channel`] returns the two ends of a ring: a [`Producer`] and a
//! [`Consumer`]. Each end is owned by one thread at a time (both are `Send`
//! but not `Clone`), which is what makes the ring wait-free with nothing more
//! than two counters.
//!
//! ```
//! let (mut tx, mut rx) = shardcoredb_spsc::channel::<u32>(4);
//! tx.push(1).unwrap();
//! tx.push(2).unwrap();
//! assert_eq!(rx.pop(), None); // not published yet
//! tx.publish();
//! assert_eq!(rx.pop(), Some(1));
//! assert_eq!(rx.pop(), Some(2));
//! assert_eq!(rx.pop(), None);
//! ```
//!
//! # Batched publication
//!
//! [`Producer::push`] writes a value into the ring but does not make it
//! visible. [`Producer::publish`] makes everything pushed so far visible with
//! one atomic store. A producer that pushes many values per loop iteration
//! therefore dirties the cache line shared with the consumer once per
//! iteration instead of once per value.
//!
//! # Sleeping consumers
//!
//! The ring never blocks. A consumer that wants to sleep when the ring is
//! empty needs a flag of its own, and the classic protocol to avoid a lost
//! wake-up:
//!
//! | Consumer | Producer |
//! |---|---|
//! | 1. set `sleeping` | 1. [`publish`](Producer::publish) |
//! | 2. if [`is_empty`](Consumer::is_empty): block | 2. if `sleeping`: wake the consumer |
//!
//! Each side writes one variable and then reads the other's. That is only
//! correct if neither read can miss a write that came before it in a single
//! global order, so `publish` and `is_empty` use sequentially consistent
//! operations; the caller's `sleeping` flag must do the same.
//!
//! # Memory layout
//!
//! The two counters live on separate cache lines, and each end keeps a private
//! copy of the other end's counter that it refreshes only when the ring looks
//! full (producer) or empty (consumer).

#![warn(missing_docs)]

use std::cell::UnsafeCell;
use std::fmt;
use std::mem::MaybeUninit;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Keeps a value on a cache line of its own (128 bytes also covers the
/// adjacent-line prefetcher on x86 and the 128-byte lines of some arm64 CPUs).
#[repr(align(128))]
struct CachePadded<T>(T);

struct Shared<T> {
    slots: Box<[UnsafeCell<MaybeUninit<T>>]>,
    /// `slots.len() - 1`; the length is a power of two.
    mask: usize,
    /// Number of values popped so far. Written only by the consumer.
    head: CachePadded<AtomicUsize>,
    /// Number of values published so far. Written only by the producer.
    tail: CachePadded<AtomicUsize>,
}

// SAFETY: the ring hands values of type `T` from one thread to another, so it
// is as thread-safe as sending a `T`. Shared access to a slot is governed by
// the protocol described on `Producer::push` and `Consumer::pop`.
unsafe impl<T: Send> Send for Shared<T> {}
// SAFETY: as above.
unsafe impl<T: Send> Sync for Shared<T> {}

impl<T> Drop for Shared<T> {
    fn drop(&mut self) {
        // Both ends are gone. `Producer::drop` published everything that was
        // pushed, so the values still in the ring are exactly `head..tail`.
        let tail = *self.tail.0.get_mut();
        let mut head = *self.head.0.get_mut();
        while head != tail {
            // SAFETY: slots in `head..tail` hold initialised values that
            // nobody else can reach any more.
            unsafe { self.slots[head & self.mask].get_mut().assume_init_drop() };
            head = head.wrapping_add(1);
        }
    }
}

/// Creates a ring that holds at least `capacity` values (rounded up to a
/// power of two, and at least one).
///
/// # Panics
///
/// If the rounded capacity does not fit in `usize`.
pub fn channel<T>(capacity: usize) -> (Producer<T>, Consumer<T>) {
    let capacity = capacity
        .max(1)
        .checked_next_power_of_two()
        .expect("ring capacity overflows usize");
    let shared = Arc::new(Shared {
        slots: (0..capacity)
            .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
            .collect(),
        mask: capacity - 1,
        head: CachePadded(AtomicUsize::new(0)),
        tail: CachePadded(AtomicUsize::new(0)),
    });
    (
        Producer {
            shared: Arc::clone(&shared),
            tail: 0,
            published: 0,
            head: 0,
        },
        Consumer {
            shared,
            head: 0,
            tail: 0,
        },
    )
}

/// The sending end of a ring.
pub struct Producer<T> {
    shared: Arc<Shared<T>>,
    /// Number of values pushed so far, published or not.
    tail: usize,
    /// The value last stored in `shared.tail`.
    published: usize,
    /// A possibly stale copy of `shared.head`.
    head: usize,
}

impl<T> Producer<T> {
    /// Number of values the ring can hold.
    pub fn capacity(&self) -> usize {
        self.shared.mask + 1
    }

    /// Writes `value` into the ring without making it visible to the
    /// consumer; see [`publish`](Self::publish).
    ///
    /// # Errors
    ///
    /// Gives `value` back if the ring is full. Unpublished values count
    /// towards the capacity.
    pub fn push(&mut self, value: T) -> Result<(), T> {
        if self.tail.wrapping_sub(self.head) == self.capacity() {
            self.head = self.shared.head.0.load(Ordering::Acquire);
            if self.tail.wrapping_sub(self.head) == self.capacity() {
                return Err(value);
            }
        }
        let slot = &self.shared.slots[self.tail & self.shared.mask];
        // SAFETY: the slot at `tail` is not in `head..tail`, so it holds no
        // value, and the consumer does not touch it: the consumer only reads
        // slots below the published tail, which is at most `self.tail`. A
        // previous occupant of the slot was fully read before the consumer
        // advanced `head` past it (the `Acquire` load above pairs with the
        // consumer's `Release` store), and only this producer writes slots.
        unsafe { (*slot.get()).write(value) };
        self.tail = self.tail.wrapping_add(1);
        Ok(())
    }

    /// Makes every value pushed so far visible to the consumer. Returns
    /// `true` if there was anything to publish.
    pub fn publish(&mut self) -> bool {
        if self.tail == self.published {
            return false;
        }
        // Sequentially consistent so that it can be combined with a
        // "consumer is sleeping" flag; see the crate documentation.
        self.shared.tail.0.store(self.tail, Ordering::SeqCst);
        self.published = self.tail;
        true
    }

    /// `true` if the consumer has taken every value pushed so far.
    ///
    /// This reads the consumer's counter, so the answer can be out of date
    /// in one direction only: a ring reported as not drained may have been
    /// emptied since, one reported as drained stays so until the next
    /// [`push`](Self::push).
    pub fn is_drained(&mut self) -> bool {
        if self.head != self.tail {
            self.head = self.shared.head.0.load(Ordering::Acquire);
        }
        self.head == self.tail
    }

    /// [`push`](Self::push) followed by [`publish`](Self::publish).
    ///
    /// # Errors
    ///
    /// Gives `value` back if the ring is full.
    pub fn send(&mut self, value: T) -> Result<(), T> {
        self.push(value)?;
        self.publish();
        Ok(())
    }
}

impl<T> Drop for Producer<T> {
    fn drop(&mut self) {
        // Values that were pushed belong to the ring: let the consumer have
        // them, or the ring drop them.
        self.publish();
    }
}

impl<T> fmt::Debug for Producer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Producer")
            .field("capacity", &self.capacity())
            .field("unpublished", &self.tail.wrapping_sub(self.published))
            .finish_non_exhaustive()
    }
}

/// The receiving end of a ring.
pub struct Consumer<T> {
    shared: Arc<Shared<T>>,
    /// Number of values popped so far; equal to `shared.head`.
    head: usize,
    /// A possibly stale copy of `shared.tail`.
    tail: usize,
}

impl<T> Consumer<T> {
    /// Number of values the ring can hold.
    pub fn capacity(&self) -> usize {
        self.shared.mask + 1
    }

    /// Takes the oldest published value, if there is one.
    pub fn pop(&mut self) -> Option<T> {
        if self.head == self.tail {
            self.tail = self.shared.tail.0.load(Ordering::Acquire);
            if self.head == self.tail {
                return None;
            }
        }
        let slot = &self.shared.slots[self.head & self.shared.mask];
        // SAFETY: `head` is below the published tail, so the producer wrote a
        // value into this slot before publishing (the load above pairs with
        // the producer's store). The producer does not write the slot again
        // until it sees `head` move past it, which happens below, after the
        // read. Only this consumer reads slots, and each one once.
        let value = unsafe { (*slot.get()).assume_init_read() };
        self.head = self.head.wrapping_add(1);
        self.shared.head.0.store(self.head, Ordering::Release);
        Some(value)
    }

    /// `true` if no published value is waiting.
    ///
    /// Unlike [`pop`](Self::pop) this always reads the shared counter, with a
    /// sequentially consistent load, so it can be used for the check before
    /// going to sleep described in the crate documentation.
    pub fn is_empty(&self) -> bool {
        self.shared.tail.0.load(Ordering::SeqCst) == self.head
    }
}

impl<T> fmt::Debug for Consumer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer")
            .field("capacity", &self.capacity())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::thread;

    use super::*;

    /// Counts how many of its instances are alive.
    #[derive(Debug)]
    struct Counted<'a>(&'a AtomicUsize, usize);

    impl<'a> Counted<'a> {
        fn new(live: &'a AtomicUsize, id: usize) -> Self {
            live.fetch_add(1, Ordering::Relaxed);
            Self(live, id)
        }
    }

    impl Drop for Counted<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn capacity_is_rounded_up_to_a_power_of_two() {
        for (asked, got) in [(0, 1), (1, 1), (2, 2), (3, 4), (5, 8), (64, 64), (65, 128)] {
            let (tx, rx) = channel::<u8>(asked);
            assert_eq!(tx.capacity(), got);
            assert_eq!(rx.capacity(), got);
        }
    }

    #[test]
    fn values_come_out_in_order() {
        let (mut tx, mut rx) = channel(8);
        assert!(rx.is_empty());
        assert_eq!(rx.pop(), None);
        for i in 0..8 {
            tx.send(i).unwrap();
        }
        assert!(!rx.is_empty());
        for i in 0..8 {
            assert_eq!(rx.pop(), Some(i));
        }
        assert_eq!(rx.pop(), None);
        assert!(rx.is_empty());
    }

    #[test]
    fn a_full_ring_gives_the_value_back() {
        let (mut tx, mut rx) = channel(2);
        tx.send("a").unwrap();
        tx.send("b").unwrap();
        assert_eq!(tx.send("c"), Err("c"));
        assert_eq!(rx.pop(), Some("a"));
        tx.send("c").unwrap();
        assert_eq!(tx.push("d"), Err("d"));
        assert_eq!(rx.pop(), Some("b"));
        assert_eq!(rx.pop(), Some("c"));
        assert_eq!(rx.pop(), None);
    }

    #[test]
    fn the_producer_sees_when_everything_was_taken() {
        let (mut tx, mut rx) = channel(4);
        assert!(tx.is_drained());
        tx.push(1).unwrap();
        // Not published yet, and not taken either.
        assert!(!tx.is_drained());
        tx.publish();
        tx.send(2).unwrap();
        assert!(!tx.is_drained());
        assert_eq!(rx.pop(), Some(1));
        assert!(!tx.is_drained());
        assert_eq!(rx.pop(), Some(2));
        assert!(tx.is_drained());
        assert!(tx.is_drained());
        tx.send(3).unwrap();
        assert!(!tx.is_drained());
    }

    #[test]
    fn capacity_one() {
        let (mut tx, mut rx) = channel(1);
        for i in 0..10 {
            tx.send(i).unwrap();
            assert_eq!(tx.send(99), Err(99));
            assert_eq!(rx.pop(), Some(i));
        }
    }

    #[test]
    fn the_counters_wrap_around_the_buffer_many_times() {
        let (mut tx, mut rx) = channel(4);
        let mut next = 0u32;
        for round in 0..1000u32 {
            let burst = round % 4 + 1;
            for i in 0..burst {
                tx.push(round * 10 + i).unwrap();
            }
            tx.publish();
            for i in 0..burst {
                assert_eq!(rx.pop(), Some(round * 10 + i));
                next += 1;
            }
            assert_eq!(rx.pop(), None);
        }
        assert_eq!(next, (0..1000).map(|round| round % 4 + 1).sum::<u32>());
    }

    #[test]
    fn pushed_values_are_invisible_until_published() {
        let (mut tx, mut rx) = channel(4);
        assert!(!tx.publish());
        tx.push(1).unwrap();
        tx.push(2).unwrap();
        assert!(rx.is_empty());
        assert_eq!(rx.pop(), None);
        assert!(tx.publish());
        assert!(!tx.publish());
        assert!(!rx.is_empty());
        tx.push(3).unwrap();
        assert_eq!(rx.pop(), Some(1));
        assert_eq!(rx.pop(), Some(2));
        assert_eq!(rx.pop(), None);
        // Unpublished values take up room all the same.
        tx.push(4).unwrap();
        tx.push(5).unwrap();
        tx.push(6).unwrap();
        assert_eq!(tx.push(7), Err(7));
        tx.publish();
        assert_eq!(rx.pop(), Some(3));
    }

    #[test]
    fn values_left_in_the_ring_are_dropped_with_it() {
        let live = AtomicUsize::new(0);
        {
            let (mut tx, mut rx) = channel(8);
            for i in 0..6 {
                tx.send(Counted::new(&live, i)).unwrap();
            }
            // Wrap around, so that the leftovers straddle the end of the
            // buffer.
            for i in 0..5 {
                assert_eq!(rx.pop().unwrap().1, i);
            }
            for i in 6..11 {
                tx.send(Counted::new(&live, i)).unwrap();
            }
            // Pushed but never published.
            tx.push(Counted::new(&live, 11)).unwrap();
            assert_eq!(live.load(Ordering::Relaxed), 7);
            drop(tx);
            assert_eq!(live.load(Ordering::Relaxed), 7);
            // The consumer still gets what the producer left behind.
            assert_eq!(rx.pop().unwrap().1, 5);
            assert_eq!(live.load(Ordering::Relaxed), 6);
        }
        assert_eq!(live.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn either_end_may_be_dropped_first() {
        let live = AtomicUsize::new(0);
        let (mut tx, rx) = channel(4);
        tx.send(Counted::new(&live, 0)).unwrap();
        drop(rx);
        // Nobody will read it, but pushing still works.
        tx.send(Counted::new(&live, 1)).unwrap();
        assert_eq!(live.load(Ordering::Relaxed), 2);
        drop(tx);
        assert_eq!(live.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn heap_values_cross_threads_in_order() {
        let count: usize = if cfg!(miri) { 300 } else { 200_000 };
        let (mut tx, mut rx) = channel::<Box<usize>>(8);

        let producer = thread::spawn(move || {
            let mut next = 0;
            while next < count {
                // Batches of up to five values per publication.
                for _ in 0..(next % 5 + 1) {
                    if next == count {
                        break;
                    }
                    match tx.push(Box::new(next)) {
                        Ok(()) => next += 1,
                        Err(_) => break,
                    }
                }
                tx.publish();
                thread::yield_now();
            }
        });

        let mut expected = 0;
        while expected < count {
            match rx.pop() {
                Some(value) => {
                    assert_eq!(*value, expected);
                    expected += 1;
                }
                None => thread::yield_now(),
            }
        }
        producer.join().unwrap();
        assert_eq!(rx.pop(), None);
    }

    /// The sleep/wake protocol from the crate documentation: with it, a
    /// consumer that blocks is always woken up for a value published around
    /// the time it decided to sleep.
    #[test]
    fn a_sleeping_consumer_is_always_woken() {
        let rounds: usize = if cfg!(miri) { 100 } else { 20_000 };
        let (mut tx, mut rx) = channel::<usize>(2);
        let sleeping = Arc::new(AtomicBool::new(false));
        let consumer_thread = thread::current();

        let producer = {
            let sleeping = Arc::clone(&sleeping);
            thread::spawn(move || {
                for i in 0..rounds {
                    while tx.send(i).is_err() {
                        thread::yield_now();
                    }
                    if sleeping.swap(false, Ordering::SeqCst) {
                        consumer_thread.unpark();
                    }
                }
            })
        };

        let mut expected = 0;
        while expected < rounds {
            while let Some(value) = rx.pop() {
                assert_eq!(value, expected);
                expected += 1;
            }
            sleeping.store(true, Ordering::SeqCst);
            if rx.is_empty() && expected < rounds {
                // Without the protocol this could wait forever; `park` keeps
                // an `unpark` that arrived early. A lost wake-up shows up as
                // this test hanging.
                while sleeping.load(Ordering::SeqCst) {
                    thread::park();
                }
            } else {
                sleeping.store(false, Ordering::SeqCst);
            }
        }
        producer.join().unwrap();
    }
}
