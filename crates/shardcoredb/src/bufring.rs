//! Memory for an io_uring provided buffer ring (`IORING_REGISTER_PBUF_RING`).
//!
//! A provided buffer ring lets the kernel pick a receive buffer itself when
//! data arrives, which is what makes multishot receive possible: one request
//! keeps producing completions, each naming the buffer it filled.
//!
//! The ring is an array of `entries` 16-byte descriptors shared with the
//! kernel:
//!
//! ```text
//! struct io_uring_buf { u64 addr; u32 len; u16 bid; u16 resv; }
//! ```
//!
//! The application appends descriptors of free buffers at `tail` and publishes
//! the new tail; the kernel consumes them from its private head. The tail is
//! stored inside the ring itself, overlaying the `resv` field of descriptor 0.
//!
//! This module owns the two allocations (the descriptor ring and the buffers)
//! and tracks which buffers are lent to the application. It makes no system
//! calls: registering the ring with the kernel is done by the event loop. That
//! keeps the module portable, so its tests run on any host and under Miri.
//!
//! Ownership protocol: every buffer starts out available to the kernel. A
//! completion hands one buffer to the application ([`BufRing::take`]); the
//! application gives it back with [`BufRing::recycle`].

use std::alloc::{self, Layout};
use std::ptr::NonNull;
use std::slice;
use std::sync::atomic::{AtomicU16, Ordering};

/// Size of one `io_uring_buf` descriptor.
const ENTRY_SIZE: usize = 16;
const ADDR_OFFSET: usize = 0;
const LEN_OFFSET: usize = 8;
const BID_OFFSET: usize = 12;
/// Offset of the shared tail from the start of the ring.
const TAIL_OFFSET: usize = 14;
/// The kernel requires the ring to be page aligned. 4 KiB alignment is enough
/// on 4 KiB-page systems; 64 KiB also covers arm64 kernels with large pages.
const RING_ALIGN: usize = 64 * 1024;
/// Kernel limit on the number of descriptors in one ring.
pub const MAX_ENTRIES: u16 = 1 << 15;

pub struct BufRing {
    /// `entries` descriptors; shared with the kernel once registered.
    ring: NonNull<u8>,
    ring_layout: Layout,
    /// `entries` buffers of `buf_len` bytes each, back to back. Buffer `bid`
    /// starts at `bid * buf_len`.
    bufs: NonNull<u8>,
    bufs_layout: Layout,
    entries: u16,
    buf_len: usize,
    /// Free-running count of descriptors published so far.
    tail: u16,
    /// `lent[bid]`: the buffer is owned by the application, not the kernel.
    lent: Box<[bool]>,
}

impl BufRing {
    /// Whether a ring of `entries` buffers of `buf_len` bytes can be asked
    /// for: what [`new`](Self::new) refuses, without allocating anything.
    pub fn check(entries: u16, buf_len: usize) -> Result<(), &'static str> {
        Self::layouts(entries, buf_len).map(|_| ())
    }

    /// The memory of the ring and of the buffers.
    fn layouts(entries: u16, buf_len: usize) -> Result<(Layout, Layout), &'static str> {
        if !entries.is_power_of_two() || entries > MAX_ENTRIES {
            return Err("buffer count must be a power of two between 1 and 32768");
        }
        if buf_len == 0 || u32::try_from(buf_len).is_err() {
            return Err("buffer size must be between 1 and 4294967295 bytes");
        }
        let count = usize::from(entries);
        let too_large = "buffer ring is too large";
        let ring_layout =
            Layout::from_size_align(count * ENTRY_SIZE, RING_ALIGN).map_err(|_| too_large)?;
        let bufs_size = count.checked_mul(buf_len).ok_or(too_large)?;
        let bufs_layout = Layout::from_size_align(bufs_size, 1).map_err(|_| too_large)?;
        Ok((ring_layout, bufs_layout))
    }

    /// Allocates `entries` zeroed buffers of `buf_len` bytes and a ring that
    /// offers all of them to the kernel.
    ///
    /// `entries` must be a power of two no larger than [`MAX_ENTRIES`];
    /// `buf_len` must be in `1..=u32::MAX`.
    pub fn new(entries: u16, buf_len: usize) -> Result<Self, &'static str> {
        let (ring_layout, bufs_layout) = Self::layouts(entries, buf_len)?;
        let count = usize::from(entries);

        // SAFETY: both layouts have a non-zero size (`entries >= 1` and
        // `buf_len >= 1`).
        let (ring, bufs) = unsafe {
            let ring = alloc::alloc_zeroed(ring_layout);
            let Some(ring) = NonNull::new(ring) else {
                alloc::handle_alloc_error(ring_layout)
            };
            let bufs = alloc::alloc_zeroed(bufs_layout);
            let Some(bufs) = NonNull::new(bufs) else {
                alloc::dealloc(ring.as_ptr(), ring_layout);
                alloc::handle_alloc_error(bufs_layout)
            };
            (ring, bufs)
        };

        let mut this = Self {
            ring,
            ring_layout,
            bufs,
            bufs_layout,
            entries,
            buf_len,
            tail: 0,
            // Mark everything as lent so that `recycle` can publish each
            // buffer exactly once.
            lent: vec![true; count].into_boxed_slice(),
        };
        for bid in 0..entries {
            this.recycle(bid);
        }
        Ok(this)
    }

    /// Address of the descriptor ring, to be registered with the kernel.
    pub fn ring_addr(&self) -> *mut u8 {
        self.ring.as_ptr()
    }

    /// Number of descriptors in the ring, which is also the number of buffers.
    pub fn entries(&self) -> u16 {
        self.entries
    }

    /// Size of each buffer in bytes.
    pub fn buf_len(&self) -> usize {
        self.buf_len
    }

    /// Takes ownership of buffer `bid` back from the kernel and returns its
    /// first `len` bytes. The buffer stays with the application until
    /// [`recycle`](Self::recycle).
    ///
    /// # Panics
    ///
    /// Panics if `bid` or `len` is out of range or the buffer is already
    /// taken.
    ///
    /// # Safety
    ///
    /// If the ring is registered with the kernel, `bid` must come from a
    /// completion that selected this buffer from this ring, and each such
    /// completion may be redeemed only once. The kernel then no longer writes
    /// to the buffer.
    pub unsafe fn take(&mut self, bid: u16, len: usize) -> &[u8] {
        let lent = &mut self.lent[usize::from(bid)];
        assert!(!*lent, "buffer {bid} taken twice");
        assert!(len <= self.buf_len, "length {len} exceeds the buffer size");
        *lent = true;
        // SAFETY: `bid < entries` (checked by the index above), so the range
        // lies inside the `bufs` allocation, which was zero-initialised. The
        // kernel does not write to it per this function's contract, and no
        // `&mut` to it exists: this module never creates one. The returned
        // borrow keeps `self` mutably borrowed, so the buffer cannot be
        // recycled while the slice is alive.
        unsafe { slice::from_raw_parts(self.bufs.as_ptr().add(self.offset(bid)), len) }
    }

    /// Gives buffer `bid` back to the kernel.
    ///
    /// # Panics
    ///
    /// Panics if the buffer is not currently taken.
    pub fn recycle(&mut self, bid: u16) {
        let lent = &mut self.lent[usize::from(bid)];
        assert!(*lent, "buffer {bid} recycled without being taken");
        *lent = false;

        let slot = usize::from(self.tail & (self.entries - 1));
        // SAFETY:
        // - `slot < entries` and `bid < entries`, so every pointer stays
        //   inside its allocation; the ring is aligned to `RING_ALIGN` and the
        //   field offsets are multiples of the field alignments.
        // - The kernel only reads descriptors between its head and the
        //   published tail. `slot` is outside that window: at most `entries`
        //   buffers exist and this one was not available, so fewer than
        //   `entries` descriptors are outstanding and the slot at `tail` has
        //   already been consumed.
        // - The descriptor is written field by field because bytes 14..16 of
        //   descriptor 0 hold the shared tail and must not be clobbered.
        // - The tail is read concurrently by the kernel, hence the atomic
        //   store; `Release` publishes the descriptor written just before.
        unsafe {
            let entry = self.ring.as_ptr().add(slot * ENTRY_SIZE);
            let addr = self.bufs.as_ptr().add(self.offset(bid)) as u64;
            entry.add(ADDR_OFFSET).cast::<u64>().write(addr);
            entry
                .add(LEN_OFFSET)
                .cast::<u32>()
                .write(self.buf_len as u32);
            entry.add(BID_OFFSET).cast::<u16>().write(bid);

            self.tail = self.tail.wrapping_add(1);
            let tail = self.ring.as_ptr().add(TAIL_OFFSET).cast::<u16>();
            AtomicU16::from_ptr(tail).store(self.tail, Ordering::Release);
        }
    }

    fn offset(&self, bid: u16) -> usize {
        usize::from(bid) * self.buf_len
    }
}

impl Drop for BufRing {
    fn drop(&mut self) {
        // SAFETY: both pointers come from `alloc_zeroed` with these layouts
        // and are freed only here.
        unsafe {
            alloc::dealloc(self.ring.as_ptr(), self.ring_layout);
            alloc::dealloc(self.bufs.as_ptr(), self.bufs_layout);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Plays the kernel's side of the ring: consumes descriptors from a
    /// private head and fills the buffers they point to.
    struct Kernel {
        head: u16,
    }

    impl Kernel {
        fn published_tail(ring: &BufRing) -> u16 {
            // SAFETY: the tail lies inside the ring allocation.
            unsafe {
                let tail = ring.ring_addr().add(TAIL_OFFSET).cast::<u16>();
                AtomicU16::from_ptr(tail).load(Ordering::Acquire)
            }
        }

        fn available(&self, ring: &BufRing) -> u16 {
            Self::published_tail(ring).wrapping_sub(self.head)
        }

        /// Consumes the next descriptor and writes `data` into its buffer;
        /// returns the buffer id, or `None` if no buffer is available.
        fn receive(&mut self, ring: &BufRing, data: &[u8]) -> Option<u16> {
            if self.available(ring) == 0 {
                return None;
            }
            let slot = usize::from(self.head & (ring.entries() - 1));
            self.head = self.head.wrapping_add(1);
            // SAFETY: `slot < entries`; the descriptor was published, so it
            // names a buffer of `len` bytes that the application is not using.
            unsafe {
                let entry = ring.ring_addr().add(slot * ENTRY_SIZE);
                let addr = entry.add(ADDR_OFFSET).cast::<u64>().read();
                let len = entry.add(LEN_OFFSET).cast::<u32>().read() as usize;
                let bid = entry.add(BID_OFFSET).cast::<u16>().read();
                assert_eq!(len, ring.buf_len());
                assert!(data.len() <= len);
                let expected = ring.bufs.as_ptr().add(ring.offset(bid));
                assert_eq!(addr, expected as u64);
                expected.copy_from_nonoverlapping(data.as_ptr(), data.len());
                Some(bid)
            }
        }
    }

    #[test]
    fn rejects_invalid_sizes() {
        assert!(BufRing::new(0, 16).is_err());
        assert!(BufRing::new(3, 16).is_err());
        assert!(BufRing::new(MAX_ENTRIES + 1, 16).is_err());
        assert!(BufRing::new(4, 0).is_err());
        assert!(BufRing::new(4, usize::MAX).is_err());
        assert!(BufRing::new(1, 1).is_ok());
    }

    #[test]
    fn starts_with_every_buffer_available() {
        let ring = BufRing::new(8, 32).unwrap();
        assert_eq!(ring.ring_addr() as usize % RING_ALIGN, 0);
        let mut kernel = Kernel { head: 0 };
        assert_eq!(kernel.available(&ring), 8);
        let mut seen: Vec<u16> = (0..8)
            .map(|_| kernel.receive(&ring, b"").unwrap())
            .collect();
        seen.sort_unstable();
        assert_eq!(seen, (0..8).collect::<Vec<u16>>());
        assert_eq!(kernel.receive(&ring, b""), None);
    }

    #[test]
    fn take_returns_what_the_kernel_wrote() {
        let mut ring = BufRing::new(4, 8).unwrap();
        let mut kernel = Kernel { head: 0 };
        let first = kernel.receive(&ring, b"hello").unwrap();
        let second = kernel.receive(&ring, b"12345678").unwrap();
        assert_ne!(first, second);
        // SAFETY: the buffer ids were handed out by the simulated kernel.
        unsafe {
            assert_eq!(ring.take(second, 8), b"12345678");
            assert_eq!(ring.take(first, 5), b"hello");
            assert_eq!(ring.take(kernel.receive(&ring, b"").unwrap(), 0), b"");
        }
    }

    #[test]
    fn buffers_cycle_through_the_ring_and_the_tail_wraps() {
        let mut ring = BufRing::new(4, 4).unwrap();
        let mut kernel = Kernel { head: 0 };
        // Far more rounds than `u16::MAX / entries`, so both the slot index
        // and the 16-bit tail wrap around. Hold two buffers at a time so
        // descriptors are published out of their original order.
        let rounds: u32 = if cfg!(miri) { 300 } else { 70_000 };
        let mut held: Option<u16> = None;
        for round in 0..rounds {
            let payload = round.to_le_bytes();
            let bid = kernel
                .receive(&ring, &payload)
                .expect("a buffer is available");
            // SAFETY: the buffer id was handed out by the simulated kernel.
            assert_eq!(unsafe { ring.take(bid, 4) }, payload);
            if let Some(previous) = held.replace(bid) {
                ring.recycle(previous);
            }
            assert_eq!(kernel.available(&ring), 3);
        }
        ring.recycle(held.unwrap());
        assert_eq!(kernel.available(&ring), 4);
    }

    #[test]
    fn running_out_of_buffers() {
        let mut ring = BufRing::new(2, 4).unwrap();
        let mut kernel = Kernel { head: 0 };
        let a = kernel.receive(&ring, b"a").unwrap();
        let b = kernel.receive(&ring, b"b").unwrap();
        assert_eq!(kernel.receive(&ring, b"c"), None);
        // SAFETY: the buffer ids were handed out by the simulated kernel.
        unsafe {
            ring.take(a, 1);
            ring.take(b, 1);
        }
        ring.recycle(b);
        assert_eq!(kernel.receive(&ring, b"c"), Some(b));
        assert_eq!(kernel.receive(&ring, b"d"), None);
        ring.recycle(a);
        assert_eq!(kernel.receive(&ring, b"d"), Some(a));
    }

    #[test]
    #[should_panic(expected = "taken twice")]
    fn taking_a_buffer_twice_panics() {
        let mut ring = BufRing::new(2, 4).unwrap();
        // SAFETY: the ring is not registered with any kernel.
        unsafe {
            ring.take(0, 1);
            ring.take(0, 1);
        }
    }

    #[test]
    #[should_panic(expected = "without being taken")]
    fn recycling_an_available_buffer_panics() {
        let mut ring = BufRing::new(2, 4).unwrap();
        ring.recycle(1);
    }

    #[test]
    #[should_panic(expected = "exceeds the buffer size")]
    fn taking_more_than_a_buffer_holds_panics() {
        let mut ring = BufRing::new(2, 4).unwrap();
        // SAFETY: the ring is not registered with any kernel.
        unsafe {
            ring.take(0, 5);
        }
    }
}
