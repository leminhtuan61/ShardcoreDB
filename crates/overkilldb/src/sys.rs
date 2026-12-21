//! The few system calls the server makes directly: an eventfd used to wake a
//! sleeping thread, waiting for a termination signal, and one setting of the
//! memory allocator.

use std::fs::File;
use std::io::{self, Write};
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};

/// Wakes one thread out of its blocking wait for io_uring completions.
///
/// The thread keeps a read on the eventfd queued in its ring, so a write to
/// the eventfd produces a completion like any other I/O. A write is a system
/// call, so other threads only make one when the waiting thread says it is
/// going to sleep:
///
/// | The waiting thread, before blocking | Another thread, after handing work over |
/// |---|---|
/// | 1. [`begin_sleep`](Self::begin_sleep) | 1. publish the work |
/// | 2. check for work; if none, block | 2. [`wake_if_sleeping`](Self::wake_if_sleeping) |
/// | 3. [`end_sleep`](Self::end_sleep) | |
///
/// Whatever the interleaving, either the waiting thread sees the work in
/// step 2 or the other thread sees the flag in its step 2. That needs sequentially
/// consistent operations on both sides, here and for publishing the work.
///
/// Aligned to keep the flags of different threads on different cache lines.
#[repr(align(128))]
#[derive(Debug)]
pub struct Waker {
    eventfd: File,
    sleeping: AtomicBool,
}

impl Waker {
    pub fn new() -> io::Result<Self> {
        // SAFETY: `eventfd` takes no pointers.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            // SAFETY: `fd` is a descriptor just created, owned by nobody else.
            eventfd: unsafe { File::from_raw_fd(fd) },
            sleeping: AtomicBool::new(false),
        })
    }

    /// The eventfd, for the waiting thread to read from.
    pub fn fd(&self) -> RawFd {
        self.eventfd.as_raw_fd()
    }

    /// Announces that the calling thread is about to block. It must look for
    /// work once more after this call and before blocking.
    pub fn begin_sleep(&self) {
        self.sleeping.store(true, Ordering::SeqCst);
    }

    pub fn end_sleep(&self) {
        self.sleeping.store(false, Ordering::SeqCst);
    }

    /// Wakes the waiting thread if it is blocked or about to block.
    pub fn wake_if_sleeping(&self) {
        // The plain load keeps the cache line shared in the common case of
        // a thread that is busy; at most one thread wins the swap and pays
        // for the system call.
        if self.sleeping.load(Ordering::SeqCst) && self.sleeping.swap(false, Ordering::SeqCst) {
            self.wake();
        }
    }

    /// Wakes the waiting thread unconditionally.
    pub fn wake(&self) {
        // Adds 1 to the eventfd counter, which makes the queued read
        // complete. The only possible failure is a counter at its maximum,
        // and then a wake-up is pending anyway.
        let _ = (&self.eventfd).write(&1u64.to_ne_bytes());
    }
}

/// The signals that ask the server to stop.
fn termination_signals() -> libc::sigset_t {
    let mut set = MaybeUninit::<libc::sigset_t>::uninit();
    // SAFETY: `sigemptyset` initialises the set it is given, and `sigaddset`
    // is passed that initialised set and valid signal numbers.
    unsafe {
        libc::sigemptyset(set.as_mut_ptr());
        libc::sigaddset(set.as_mut_ptr(), libc::SIGINT);
        libc::sigaddset(set.as_mut_ptr(), libc::SIGTERM);
        set.assume_init()
    }
}

/// Blocks `SIGINT` and `SIGTERM` in the calling thread and in every thread
/// it starts afterwards, so that they can be received with
/// [`wait_for_termination_signal`] instead of killing the process. Call it
/// before starting any thread.
pub fn block_termination_signals() {
    let set = termination_signals();
    // SAFETY: `set` is a valid signal set, and a null pointer is allowed for
    // the old mask.
    unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &set, ptr::null_mut()) };
}

/// Blocks until `SIGINT` or `SIGTERM` is sent to the process; returns the
/// signal number. The signals must have been blocked with
/// [`block_termination_signals`].
pub fn wait_for_termination_signal() -> i32 {
    let set = termination_signals();
    let mut signal = 0;
    loop {
        // SAFETY: both pointers refer to live, initialised values.
        if unsafe { libc::sigwait(&set, &mut signal) } == 0 {
            return signal;
        }
    }
}

/// Makes the memory of freed log segments go back to the operating system.
///
/// The storage engine frees a segment of its log (1 MiB) as soon as the last
/// item in it is gone or has been moved out by the cleaner. Whether the process then shrinks is up to the allocator.
/// glibc gives a block back at once if it was a mapping of its own, which is
/// what blocks above its "mmap threshold" are; but by default it raises
/// that threshold to the size of the first such block that is freed, and
/// from then on segments come out of the heap, where a freed block is only
/// returned once everything above it is free too. Setting the threshold
/// explicitly, to less than a segment, switches that adjustment off: every
/// segment is a mapping, and freeing it unmaps it.
///
/// Call it once, before the server's threads are started. It does nothing
/// with allocators other than glibc's.
pub fn return_freed_pages_to_os() {
    /// Half a log segment. Smaller blocks (items too large for the log,
    /// connection buffers) are served from the heap as before.
    #[cfg(target_env = "gnu")]
    const MMAP_THRESHOLD: libc::c_int = 512 * 1024;
    // SAFETY: `mallopt` takes no pointers. It changes a setting of the
    // allocator, which is only safe to do while no other thread allocates;
    // the caller does it before starting any.
    #[cfg(target_env = "gnu")]
    unsafe {
        libc::mallopt(libc::M_MMAP_THRESHOLD, MMAP_THRESHOLD);
    }
}
