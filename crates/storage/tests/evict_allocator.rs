//! An allocator that has less to give than the memory limit allows: a write
//! on an engine that evicts is refused, as without a policy, and does not
//! try for ever.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use shardcoredb_storage::{
    Demand, Engine, EvictionPolicy, Room, SetOptions, SetOutcome, ShardStore, StoreError,
};

const MIB: usize = 1 << 20;
const PLAIN: SetOptions = SetOptions::new();

/// The system's allocator, but for blocks of [`REFUSED`] bytes or more.
struct Refusing;

static REFUSED: AtomicUsize = AtomicUsize::new(usize::MAX);

// SAFETY: every call goes to the system's allocator with the arguments it
// came with, or returns null, which says that there is no memory.
unsafe impl GlobalAlloc for Refusing {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if layout.size() >= REFUSED.load(Relaxed) {
            return std::ptr::null_mut();
        }
        // SAFETY: the caller keeps the contract of `alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        // SAFETY: the block comes from `System.alloc` with this layout.
        unsafe { System.dealloc(block, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Refusing = Refusing;

/// One test, as the allocator is the same for all threads.
#[test]
fn a_write_the_allocator_refuses_is_refused() {
    for policy in EvictionPolicy::ALL {
        let mut engine = Engine::with_memory_limit(64 * MIB);
        engine.set_eviction(policy);
        let deadline = PLAIN.expire_at(1 << 40);
        for i in 0..40 * 1024u32 {
            engine
                .set(&i.to_le_bytes(), &[1; 1000], deadline, 0)
                .unwrap();
        }
        let keys = engine.len();

        // There is room for the first under the limit, and there would be
        // for the second after an eviction. Neither block is to be had.
        for size in [8 * MIB, 40 * MIB] {
            let value = vec![2; size];
            let mut demand = Demand::default();
            let mut attempts = 0;
            REFUSED.store(8 * MIB, Relaxed);
            let result = loop {
                attempts += 1;
                let result = engine.set(b"value", &value, PLAIN, 0);
                if result.is_ok() || attempts == 1_000 {
                    break result;
                }
                let room = loop {
                    match engine.evict_step(&mut demand, 0) {
                        Room::Working => {}
                        room => break room,
                    }
                };
                if room == Room::Full {
                    break result;
                }
            };
            REFUSED.store(usize::MAX, Relaxed);
            assert_eq!(result, Err(StoreError::OutOfMemory), "{policy:?}");
            assert!(attempts <= 2, "{policy:?}: {attempts} attempts");
            if size == 8 * MIB {
                assert_eq!(engine.len(), keys, "{policy:?}");
            }
        }
        // It goes on once there is memory.
        let result = engine.set_evicting(b"value", &[3; 8 * MIB], PLAIN, 0);
        assert_eq!(result, Ok(SetOutcome::Stored), "{policy:?}");
    }
}
