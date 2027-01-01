//! What commands on keys of several shards cost the shards they run on:
//! time in proportion to their keys, also when other commands wait for
//! these keys, and no memory once they are done. The dispatchers are wired
//! together in one thread, as in `ordering.rs`.
//!
//! Times are compared with each other, not with a clock: sixteen times the
//! keys may take a few times sixteen times as long, where a step that goes
//! through all keys for each of them takes 256 times as long. On Linux it
//! is the time the processor has worked for the test, so that other programs
//! on the machine do not count.

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use common::script::request;
use shardcoredb::dispatch::{Batch, Dispatcher, MultiKey, key_hash, shard_of};
use shardcoredb::replies::ReplyQueue;
use shardcoredb_resp::{Parsed, Parser};
use shardcoredb_storage::Engine;

/// The allocator of the system, counting for each thread. A test runs its
/// dispatchers on its own thread, and sees nothing of what the test harness
/// allocates meanwhile to start other tests and to report on them.
struct Counting;

thread_local! {
    // Without a destructor and without an allocation of their own, so the
    // allocator can use them at any time.
    /// Bytes this thread has allocated less those it has freed.
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

// SAFETY: every call is passed on to the allocator of the system as it is.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.set(LIVE.get() + layout.size() as isize);
        ALLOCATIONS.set(ALLOCATIONS.get() + 1);
        // SAFETY: the caller's promise is the one `System` asks for.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, memory: *mut u8, layout: Layout) {
        LIVE.set(LIVE.get() - layout.size() as isize);
        // SAFETY: as above.
        unsafe { System.dealloc(memory, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The tests of this file run one at a time, because they measure times.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

type Thread = Dispatcher<Engine>;

fn threads(n: usize, multi_key: MultiKey) -> Vec<Thread> {
    (0..n)
        .map(|id| {
            let mut thread = Dispatcher::new(id, n, Engine::new());
            thread.set_multi_key(multi_key);
            thread.set_now_ms(1_000_000);
            thread
        })
        .collect()
}

fn key_on(shard: usize, shards: usize, tag: &str) -> Vec<u8> {
    (0..)
        .map(|n| format!("{tag}:{n}").into_bytes())
        .find(|key| shard_of(key, shards) == shard)
        .unwrap()
}

fn send(thread: &mut Thread, conn: usize, queue: &mut ReplyQueue, args: &[&[u8]]) {
    let raw = request(args);
    let mut parser = Parser::new();
    let Ok(Parsed::Request(parsed)) = parser.parse(&raw) else {
        panic!("an incomplete request");
    };
    thread.dispatch(conn as u32, queue, parsed, &raw);
}

/// Hands the open batch of `from` over to `to`.
fn hand_over(d: &mut [Thread], queues: &mut [ReplyQueue], from: usize, to: usize) -> bool {
    let mut batch = std::mem::take(d[from].outgoing_mut(to));
    let moved = !batch.is_empty();
    d[to].receive(from, &mut batch, |ticket, body| {
        queues[ticket.conn as usize].complete(ticket.slot, body);
    });
    moved
}

/// Hands batches over until there are none.
fn settle(d: &mut [Thread], queues: &mut [ReplyQueue]) {
    let mut moved = true;
    while moved {
        moved = false;
        for from in 0..d.len() {
            for to in (0..d.len()).filter(|&to| to != from) {
                moved |= hand_over(d, queues, from, to);
            }
        }
    }
    assert!(d.iter().all(Dispatcher::ordered_idle));
}

/// How long the processor has worked for this thread.
#[cfg(target_os = "linux")]
fn cpu_time() -> Duration {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `time` can be written to for the length of the call.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
    assert_eq!(result, 0, "the clock of the thread cannot be read");
    Duration::new(time.tv_sec as u64, time.tv_nsec as u32)
}

/// Time since the first call, where the clock of a thread is not read.
#[cfg(not(target_os = "linux"))]
fn cpu_time() -> Duration {
    use std::{sync::OnceLock, time::Instant};
    static FIRST: OnceLock<Instant> = OnceLock::new();
    FIRST.get_or_init(Instant::now).elapsed()
}

/// Fails if `run` takes much more than sixteen times as long for sixteen
/// times `n` keys. Each size has three tries.
fn grows_with_its_keys(what: &str, n: usize, run: impl Fn(usize) -> Duration) {
    let best = |n| (0..3).map(|_| run(n)).min().unwrap();
    let (few, many) = (best(n), best(16 * n));
    println!("{what}: {n} keys {few:?}, {} keys {many:?}", 16 * n);
    assert!(
        many < few * 80 + Duration::from_millis(5),
        "{what}: {n} keys take {few:?} and {} keys {many:?}",
        16 * n
    );
}

fn named(n: usize) -> Vec<Vec<u8>> {
    (0..n)
        .map(|i| format!("key:{i:010}").into_bytes())
        .collect()
}

fn with_keys<'k>(name: &'k [u8], keys: &'k [Vec<u8>]) -> Vec<&'k [u8]> {
    let mut args = vec![name];
    args.extend(keys.iter().map(|key| &key[..]));
    args
}

#[test]
fn a_del_takes_time_in_proportion_to_its_keys() {
    let _alone = alone();
    // The second time every key is named twice.
    for twice in [false, true] {
        grows_with_its_keys(&format!("DEL, twice: {twice}"), 2500, |n| {
            let mut d = threads(4, MultiKey::Atomic);
            let mut queues = [ReplyQueue::new()];
            let mut keys = named(n);
            for chunk in keys.chunks(1000) {
                let mut args: Vec<&[u8]> = vec![b"MSET"];
                for key in chunk {
                    args.extend([&key[..], b"v"]);
                }
                send(&mut d[0], 0, &mut queues[0], &args);
                settle(&mut d, &mut queues);
            }
            queues[0].ready_mut().clear();
            if twice {
                keys.extend_from_within(..);
            }
            let start = cpu_time();
            send(&mut d[0], 0, &mut queues[0], &with_keys(b"DEL", &keys));
            settle(&mut d, &mut queues);
            let took = cpu_time() - start;
            assert_eq!(*queues[0].ready_mut(), format!(":{n}\r\n").into_bytes());
            took
        });
    }
}

/// A command holds many keys of a shard, and one that waits for all of them
/// also waits for a key that a third command holds: letting go of the many
/// keys is one look at the waiting command, not one per key at all of its
/// keys.
#[test]
fn keys_are_let_go_in_proportion_to_their_number() {
    let _alone = alone();
    // What waits: a reservation, or a command on keys of one shard.
    for whole in [false, true] {
        grows_with_its_keys(&format!("letting go, whole: {whole}"), 1000, |n| {
            let mut d = threads(3, MultiKey::Atomic);
            let mut queues: Vec<ReplyQueue> = (0..3).map(|_| ReplyQueue::new()).collect();
            let mut keys: Vec<Vec<u8>> = (0..)
                .map(|i| format!("key:{i}").into_bytes())
                .filter(|key| shard_of(key, 3) == 1)
                .take(n + 1)
                .collect();
            // One in the middle of the order in which they are looked at.
            keys.sort_by_key(|key| key_hash(key));
            let blocked = keys.remove(n / 2);
            let far = [key_on(2, 3, "a"), key_on(2, 3, "b"), key_on(2, 3, "c")];
            let mset = |keys: &[&Vec<u8>]| {
                let mut args = vec![b"MSET".to_vec()];
                for key in keys {
                    args.extend([key.to_vec(), b"v".to_vec()]);
                }
                args
            };
            let mut all: Vec<&Vec<u8>> = keys.iter().collect();
            all.push(&far[0]);
            let first = mset(&all);
            let second = mset(&[&blocked, &far[1]]);
            all.pop();
            all.push(&blocked);
            if !whole {
                all.push(&far[2]);
            }
            let third = mset(&all);
            for (conn, args) in [&first, &second, &third].into_iter().enumerate() {
                let args: Vec<&[u8]> = args.iter().map(|arg| &arg[..]).collect();
                send(&mut d[0], conn, &mut queues[conn], &args);
                hand_over(&mut d, &mut queues, 0, 1);
                // Shard 2 hears of the first command only, so the second
                // keeps its key.
                if conn == 0 {
                    hand_over(&mut d, &mut queues, 0, 2);
                }
            }
            hand_over(&mut d, &mut queues, 1, 0);
            hand_over(&mut d, &mut queues, 2, 0);
            assert_eq!(*queues[0].ready_mut(), b"+OK\r\n");
            let start = cpu_time();
            hand_over(&mut d, &mut queues, 0, 1);
            let took = cpu_time() - start;
            assert!(queues[2].ready_mut().is_empty());
            settle(&mut d, &mut queues);
            assert_eq!(*queues[2].ready_mut(), b"+OK\r\n");
            took
        });
    }
}

/// A pipeline goes on after a command with many keys: whether the next
/// command names one of them is not found out by going through all.
#[test]
fn a_command_after_one_with_many_keys_is_compared_in_proportion() {
    let _alone = alone();
    grows_with_its_keys("following", 2000, |n| {
        let mut d = threads(2, MultiKey::Atomic);
        let mut queues = [ReplyQueue::new()];
        let far = named(n);
        let near: Vec<Vec<u8>> = (0..)
            .map(|i| format!("near:{i}").into_bytes())
            .filter(|key| shard_of(key, 2) == 1)
            .take(n)
            .collect();
        send(&mut d[0], 0, &mut queues[0], &with_keys(b"EXISTS", &far));
        let args = with_keys(b"EXISTS", &near);
        let start = cpu_time();
        send(&mut d[0], 0, &mut queues[0], &args);
        let took = cpu_time() - start;
        settle(&mut d, &mut queues);
        assert_eq!(*queues[0].ready_mut(), b":0\r\n:0\r\n");
        took
    });
}

/// The tables of a shard have grown for a command with many keys, and give
/// the memory back when it is done. (A thread keeps some bytes per key of
/// its largest command with either way of handling it.)
#[test]
fn a_command_with_many_keys_leaves_no_memory_behind() {
    let _alone = alone();
    let keys = named(200_000);
    let kept = |multi_key| {
        let mut d = threads(4, multi_key);
        let mut queues = [ReplyQueue::new()];
        let before = LIVE.get();
        for name in [&b"EXISTS"[..], b"DEL"] {
            send(&mut d[0], 0, &mut queues[0], &with_keys(name, &keys));
            settle(&mut d, &mut queues);
            assert_eq!(*queues[0].ready_mut(), b":0\r\n");
            queues[0] = ReplyQueue::new();
            for thread in &mut d {
                for to in 0..4 {
                    *thread.outgoing_mut(to) = Batch::new();
                }
            }
        }
        LIVE.get() - before
    };
    let (split, atomic) = (kept(MultiKey::Split), kept(MultiKey::Atomic));
    println!("kept: {split} bytes split, {atomic} atomic");
    assert!(
        atomic < split + (1 << 19),
        "{atomic} bytes are kept for {} keys, {split} when they are split",
        keys.len()
    );
}

/// A command on one key that arrives while the shard holds another key is
/// executed without an allocation of its own.
#[test]
fn a_plain_command_next_to_a_reservation_allocates_nothing() {
    let _alone = alone();
    let mut d = threads(2, MultiKey::Atomic);
    let mut queues: Vec<ReplyQueue> = (0..3).map(|_| ReplyQueue::new()).collect();
    let (near, far) = (key_on(0, 2, "near"), key_on(1, 2, "far"));
    let other = key_on(1, 2, "other");
    send(&mut d[0], 0, &mut queues[0], &[b"SET", &other, b"v"]);
    settle(&mut d, &mut queues);
    send(&mut d[0], 1, &mut queues[1], &[b"MGET", &near, &far]);
    hand_over(&mut d, &mut queues, 0, 1);
    // While the answer is on its way the key is held.
    let mut answer = std::mem::take(d[1].outgoing_mut(0));
    assert!(!d[1].ordered_idle());
    let mut allocated = Vec::new();
    for _ in 0..3 {
        for _ in 0..16 {
            send(&mut d[0], 2, &mut queues[2], &[b"GET", &other]);
        }
        let mut batch = std::mem::take(d[0].outgoing_mut(1));
        let before = ALLOCATIONS.get();
        d[1].receive(0, &mut batch, |_, _| unreachable!("nothing was asked"));
        allocated.push(ALLOCATIONS.get() - before);
        // The batch for the way back is emptied and keeps its memory.
        let mut back = std::mem::take(d[1].outgoing_mut(0));
        d[0].receive(1, &mut back, |ticket, body| {
            queues[ticket.conn as usize].complete(ticket.slot, body);
        });
        *d[1].outgoing_mut(0) = back;
    }
    assert_eq!(*queues[2].ready_mut(), b"$1\r\nv\r\n".repeat(48));
    assert_eq!(allocated.last(), Some(&0), "{allocated:?}");
    d[0].receive(1, &mut answer, |ticket, body| {
        queues[ticket.conn as usize].complete(ticket.slot, body);
    });
    settle(&mut d, &mut queues);
}
