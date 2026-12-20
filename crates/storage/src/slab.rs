//! The slab arena of one shard.
//!
//! Memory is handed out memcached-style: the arena owns fixed-size *pages*,
//! each page is dedicated to one *size class* and carved into equal chunks,
//! and freed chunks go onto the free list of their page. There is no
//! per-chunk header: the free list is threaded through the freed chunks
//! themselves, and a live chunk is located by an 8-byte-granular offset
//! ([`ItemRef`]) that fits in 40 bits.
//!
//! A page whose chunks have all been freed is released: its memory goes back
//! to the allocator (one such page is kept as a spare) and its entry in the
//! page table becomes vacant, to be reused by the next page of any class.
//! That is what lets memory go down after many items are removed at once.
//! Nothing is ever moved, so a page with a single live chunk stays; how much
//! is given back depends on how the removed items were spread over pages.
//!
//! Requests larger than [`MAX_CHUNK`] bypass the classes and get their own
//! heap block.
//!
//! The arena belongs to one shard and one thread, so nothing here is locked or
//! atomic.

/// Default page size: 1 MiB, as in memcached.
pub(crate) const DEFAULT_PAGE_SIZE: usize = 1 << 20;

/// Largest request served from a size class. Anything bigger is a large item.
pub(crate) const MAX_CHUNK: usize = 4096;

/// Smallest chunk. Must be able to hold a free-list link (4 bytes).
const MIN_CHUNK: usize = 16;

/// Classes `0..LINEAR_CLASSES` are every multiple of 8 from 16 to 64.
const LINEAR_CLASSES: usize = 7;
const LINEAR_MAX: usize = 64;

/// Above 64 bytes there are four evenly spaced classes per power of two
/// (80, 96, 112, 128, 160, …, 4096), which bounds internal waste to 20% of
/// the chunk in the worst case and about 10% on average.
const STEPS_PER_DOUBLING: usize = 4;

/// Number of size classes.
pub(crate) const NUM_CLASSES: usize = LINEAR_CLASSES + 6 * STEPS_PER_DOUBLING;

/// Estimated bookkeeping cost of one heap allocation made through the global
/// allocator. Used only for memory accounting.
pub(crate) const ALLOC_OVERHEAD: usize = 16;

/// The class that serves a request of `size` bytes (`size <= MAX_CHUNK`).
#[inline]
pub(crate) const fn class_of(size: usize) -> usize {
    debug_assert!(size <= MAX_CHUNK);
    if size <= LINEAR_MAX {
        let size = if size < MIN_CHUNK { MIN_CHUNK } else { size };
        size.div_ceil(8) - 2
    } else {
        let n = size - 1;
        let log2 = n.ilog2() as usize; // 6 for 65..=128, 7 for 129..=256, …
        let step = (n >> (log2 - 2)) & (STEPS_PER_DOUBLING - 1);
        LINEAR_CLASSES + (log2 - 6) * STEPS_PER_DOUBLING + step
    }
}

/// The chunk size of a class.
#[inline]
pub(crate) const fn class_size(class: usize) -> usize {
    if class < LINEAR_CLASSES {
        (class + 2) * 8
    } else {
        let doubling = (class - LINEAR_CLASSES) / STEPS_PER_DOUBLING;
        let step = (class - LINEAR_CLASSES) % STEPS_PER_DOUBLING;
        (LINEAR_MAX << doubling) + (step + 1) * ((LINEAR_MAX / STEPS_PER_DOUBLING) << doubling)
    }
}

/// Where an item lives. Only the low [`ItemRef::BITS`] bits are ever set, so
/// the index can pack a reference together with hash bits into one `u64`.
///
/// * Small item: byte offset into the arena divided by 8 (bit 39 clear). The
///   arena offset is `page_index * page_size + offset_in_page`.
/// * Large item: bit 39 set, the rest is an index into the large-item table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ItemRef(u64);

impl ItemRef {
    /// Number of significant bits in a reference.
    pub(crate) const BITS: u32 = 40;
    const LARGE: u64 = 1 << (Self::BITS - 1);

    #[inline]
    pub(crate) const fn from_raw(raw: u64) -> Self {
        debug_assert!(raw >> Self::BITS == 0);
        Self(raw)
    }

    #[inline]
    pub(crate) const fn raw(self) -> u64 {
        self.0
    }

    #[inline]
    const fn is_large(self) -> bool {
        self.0 & Self::LARGE != 0
    }
}

/// "No chunk" in a page's free list.
const NIL: u32 = u32::MAX;

/// Empty pages kept for reuse instead of being returned to the allocator.
///
/// One page is enough to keep a workload that allocates and frees right at a
/// page boundary from allocating and releasing a page on every operation.
/// The spare page is shared by all size classes, so the memory an idle slab
/// holds on to is bounded by one page however many classes were in use.
const SPARE_PAGES: usize = 1;

/// One page of the arena, or a vacant entry of the page table.
struct Page {
    /// The memory of the page; empty while the entry is vacant.
    mem: Box<[u8]>,
    /// The size class the page is carved into.
    class: u8,
    /// The page is listed in its class's `avail`, at `avail_pos`.
    in_avail: bool,
    avail_pos: u32,
    /// Offset of the first freed chunk, or [`NIL`]. Each freed chunk holds
    /// the offset of the next one in its first four bytes.
    free: u32,
    /// Offset of the first chunk that has never been handed out.
    bump: u32,
    /// Chunks currently handed out.
    in_use: u32,
}

#[derive(Default)]
struct Class {
    /// Pages of this class with at least one chunk to hand out.
    avail: Vec<u32>,
}

pub(crate) struct Slab {
    page_size: usize,
    page_shift: u32,
    /// The page table. An [`ItemRef`] names a page by its index here, so an
    /// entry keeps its index for as long as the page has live chunks.
    pages: Vec<Page>,
    /// Indices of vacant entries in `pages`.
    vacant: Vec<u32>,
    /// Memory of released pages, at most [`SPARE_PAGES`].
    spare: Vec<Box<[u8]>>,
    /// Pages that currently have memory, not counting `spare`.
    mapped: usize,
    classes: [Class; NUM_CLASSES],
    large: Vec<Option<Box<[u8]>>>,
    /// Indices of vacant entries in `large`.
    large_vacant: Vec<u32>,
    large_bytes: usize,
    large_count: usize,
}

impl Slab {
    /// `page_size` must be a power of two and at least [`MAX_CHUNK`].
    pub(crate) fn new(page_size: usize) -> Self {
        assert!(page_size.is_power_of_two() && page_size >= MAX_CHUNK);
        assert!(page_size < NIL as usize);
        Self {
            page_size,
            page_shift: page_size.trailing_zeros(),
            pages: Vec::new(),
            vacant: Vec::new(),
            spare: Vec::new(),
            mapped: 0,
            classes: std::array::from_fn(|_| Class::default()),
            large: Vec::new(),
            large_vacant: Vec::new(),
            large_bytes: 0,
            large_count: 0,
        }
    }

    /// Allocates room for `size` bytes. The contents are unspecified (but
    /// initialised) and must be overwritten by the caller.
    pub(crate) fn alloc(&mut self, size: usize) -> ItemRef {
        if size > MAX_CHUNK {
            return self.alloc_large(size);
        }
        let class_id = class_of(size);
        let chunk = class_size(class_id) as u32;
        let page_id = match self.classes[class_id].avail.last() {
            Some(&page_id) => page_id,
            None => self.add_page(class_id),
        };
        let page = &mut self.pages[page_id as usize];
        let at = if page.free != NIL {
            let at = page.free as usize;
            let mut link = [0u8; 4];
            link.copy_from_slice(&page.mem[at..at + 4]);
            page.free = u32::from_le_bytes(link);
            at
        } else {
            let at = page.bump;
            page.bump += chunk;
            at as usize
        };
        page.in_use += 1;
        let exhausted = page.free == NIL && page.bump as usize + chunk as usize > self.page_size;
        if exhausted {
            // `avail.last()` was this page.
            self.classes[class_id].avail.pop();
            page.in_avail = false;
        }
        ItemRef((((page_id as u64) << self.page_shift) + at as u64) >> 3)
    }

    /// Gives `class_id` a fresh page and lists it as available.
    fn add_page(&mut self, class_id: usize) -> u32 {
        let mem = self
            .spare
            .pop()
            .unwrap_or_else(|| vec![0u8; self.page_size].into_boxed_slice());
        let class = &mut self.classes[class_id];
        let page = Page {
            mem,
            class: class_id as u8,
            in_avail: true,
            avail_pos: class.avail.len() as u32,
            free: NIL,
            bump: 0,
            in_use: 0,
        };
        let page_id = match self.vacant.pop() {
            Some(page_id) => {
                self.pages[page_id as usize] = page;
                page_id
            }
            None => {
                let end = (self.pages.len() as u64 + 1) << self.page_shift;
                assert!(
                    end >> 3 <= ItemRef::LARGE,
                    "slab arena exceeds the addressable range"
                );
                self.pages.push(page);
                self.pages.len() as u32 - 1
            }
        };
        class.avail.push(page_id);
        self.mapped += 1;
        page_id
    }

    /// Takes a page without live chunks out of its class and gives its memory
    /// back: to the spare pool if that has room, to the allocator otherwise.
    fn release_page(&mut self, page_id: u32) {
        let page = &mut self.pages[page_id as usize];
        debug_assert!(page.in_use == 0 && page.in_avail);
        let avail = &mut self.classes[page.class as usize].avail;
        let pos = page.avail_pos as usize;
        page.in_avail = false;
        let mem = std::mem::take(&mut page.mem);
        avail.swap_remove(pos);
        if let Some(&moved) = avail.get(pos) {
            self.pages[moved as usize].avail_pos = pos as u32;
        }
        if self.spare.len() < SPARE_PAGES {
            self.spare.push(mem);
        }
        self.vacant.push(page_id);
        self.mapped -= 1;
    }

    fn alloc_large(&mut self, size: usize) -> ItemRef {
        let block = vec![0u8; size].into_boxed_slice();
        self.large_bytes += size;
        self.large_count += 1;
        let index = match self.large_vacant.pop() {
            Some(index) => {
                self.large[index as usize] = Some(block);
                index as u64
            }
            None => {
                self.large.push(Some(block));
                self.large.len() as u64 - 1
            }
        };
        assert!(index < ItemRef::LARGE, "too many large items");
        ItemRef(ItemRef::LARGE | index)
    }

    /// Releases an allocation. `size` must be the size it was allocated with.
    pub(crate) fn free(&mut self, item: ItemRef, size: usize) {
        if item.is_large() {
            let index = (item.0 & !ItemRef::LARGE) as usize;
            let block = self.large[index].take().expect("large item freed twice");
            debug_assert_eq!(block.len(), size);
            self.large_bytes -= block.len();
            self.large_count -= 1;
            self.large_vacant.push(index as u32);
            return;
        }
        let class_id = class_of(size);
        let offset = item.0 << 3;
        let page_id = (offset >> self.page_shift) as u32;
        let at = offset as usize & (self.page_size - 1);
        let page = &mut self.pages[page_id as usize];
        debug_assert_eq!(page.class as usize, class_id);
        page.mem[at..at + 4].copy_from_slice(&page.free.to_le_bytes());
        page.free = at as u32;
        page.in_use -= 1;
        let class = &mut self.classes[class_id];
        if !page.in_avail {
            page.in_avail = true;
            page.avail_pos = class.avail.len() as u32;
            class.avail.push(page_id);
        }
        if page.in_use == 0 {
            self.release_page(page_id);
        }
    }

    /// The bytes of an allocation. The slice starts at the allocation and may
    /// extend past its end (up to the end of the page).
    #[inline]
    pub(crate) fn bytes(&self, item: ItemRef) -> &[u8] {
        if item.is_large() {
            let index = (item.0 & !ItemRef::LARGE) as usize;
            return self.large[index].as_deref().expect("dangling large item");
        }
        let offset = item.0 << 3;
        let page = &self.pages[(offset >> self.page_shift) as usize];
        &page.mem[offset as usize & (self.page_size - 1)..]
    }

    /// Mutable variant of [`Slab::bytes`]. The caller must stay within the
    /// size it allocated.
    #[inline]
    pub(crate) fn bytes_mut(&mut self, item: ItemRef) -> &mut [u8] {
        if item.is_large() {
            let index = (item.0 & !ItemRef::LARGE) as usize;
            return self.large[index]
                .as_deref_mut()
                .expect("dangling large item");
        }
        let offset = item.0 << 3;
        let page = &mut self.pages[(offset >> self.page_shift) as usize];
        &mut page.mem[offset as usize & (self.page_size - 1)..]
    }

    /// `true` if an allocation of `old_size` can be reused as is for
    /// `new_size` bytes.
    #[inline]
    pub(crate) fn fits_in_place(old_size: usize, new_size: usize) -> bool {
        old_size <= MAX_CHUNK && new_size <= MAX_CHUNK && class_of(old_size) == class_of(new_size)
    }

    /// Number of live allocations.
    #[cfg(test)]
    pub(crate) fn live(&self) -> usize {
        self.pages.iter().map(|p| p.in_use as usize).sum::<usize>() + self.large_count
    }

    /// Bytes held by slab pages (including the spare one) and the tables
    /// that describe them.
    pub(crate) fn page_bytes(&self) -> usize {
        (self.mapped + self.spare.len()) * (self.page_size + ALLOC_OVERHEAD)
            + self.pages.capacity() * size_of::<Page>()
            + self.vacant.capacity() * size_of::<u32>()
            + self
                .classes
                .iter()
                .map(|class| class.avail.capacity() * size_of::<u32>())
                .sum::<usize>()
    }

    /// Number of pages that hold memory, not counting the spare pool.
    #[cfg(test)]
    pub(crate) fn mapped_pages(&self) -> usize {
        self.mapped
    }

    /// Bytes held by large items, including their table.
    pub(crate) fn large_bytes(&self) -> usize {
        self.large_bytes
            + self.large_count * ALLOC_OVERHEAD
            + self.large.capacity() * size_of::<Option<Box<[u8]>>>()
            + self.large_vacant.capacity() * size_of::<u32>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn class_table() {
        let sizes: Vec<usize> = (0..NUM_CLASSES).map(class_size).collect();
        assert_eq!(
            &sizes[..11],
            &[16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128]
        );
        assert_eq!(sizes[NUM_CLASSES - 1], MAX_CHUNK);
        assert!(sizes.windows(2).all(|w| w[0] < w[1]));
        assert!(sizes.iter().all(|s| s % 8 == 0));

        // Every size maps to the smallest class that holds it.
        for size in 0..=MAX_CHUNK {
            let class = class_of(size);
            assert!(class_size(class) >= size, "size {size}");
            if class > 0 {
                assert!(class_size(class - 1) < size.max(1), "size {size}");
            }
            // Internal waste is at most 20% of the chunk above the linear range.
            if size > LINEAR_MAX {
                assert!(
                    (class_size(class) - size) * 5 <= class_size(class),
                    "size {size}"
                );
            }
        }
    }

    fn fill(slab: &mut Slab, item: ItemRef, size: usize, byte: u8) {
        slab.bytes_mut(item)[..size].fill(byte);
    }

    fn check(slab: &Slab, item: ItemRef, size: usize, byte: u8) {
        assert!(slab.bytes(item)[..size].iter().all(|&b| b == byte));
    }

    #[test]
    fn chunks_do_not_overlap_and_are_reused() {
        let mut slab = Slab::new(MAX_CHUNK);
        // Sizes straddling several classes, enough of each to need many pages.
        let sizes = [1usize, 16, 17, 60, 64, 65, 100, 1000, 4096];
        let mut live = Vec::new();
        for round in 0..200usize {
            let size = sizes[round % sizes.len()];
            let item = slab.alloc(size);
            fill(&mut slab, item, size, round as u8);
            live.push((item, size, round as u8));
        }
        for &(item, size, byte) in &live {
            check(&slab, item, size, byte);
        }
        assert_eq!(slab.live(), 200);
        let pages = slab.mapped_pages();

        // Free every other allocation; the rest must be untouched.
        let mut kept = Vec::new();
        for (i, entry) in live.into_iter().enumerate() {
            if i % 2 == 0 {
                slab.free(entry.0, entry.1);
            } else {
                kept.push(entry);
            }
        }
        for &(item, size, byte) in &kept {
            check(&slab, item, size, byte);
        }

        // Allocating the same sizes again reuses freed chunks: no new pages.
        for round in (0..200usize).step_by(2) {
            let size = sizes[round % sizes.len()];
            let item = slab.alloc(size);
            fill(&mut slab, item, size, 0xEE);
            kept.push((item, size, 0xEE));
        }
        assert_eq!(slab.mapped_pages(), pages);
        assert_eq!(slab.live(), 200);
        for &(item, size, byte) in &kept {
            check(&slab, item, size, byte);
        }
        let mut refs: Vec<u64> = kept.iter().map(|e| e.0.raw()).collect();
        refs.sort_unstable();
        refs.dedup();
        assert_eq!(refs.len(), 200, "two live allocations share a chunk");
    }

    #[test]
    fn page_is_carved_exactly() {
        let mut slab = Slab::new(MAX_CHUNK);
        let per_page = MAX_CHUNK / 64;
        for _ in 0..per_page {
            slab.alloc(64);
        }
        assert_eq!(slab.mapped_pages(), 1);
        slab.alloc(64);
        assert_eq!(slab.mapped_pages(), 2);
    }

    #[test]
    fn empty_pages_are_released_and_their_slots_reused() {
        let mut slab = Slab::new(MAX_CHUNK);
        let empty = slab.page_bytes();
        let per_page = MAX_CHUNK / 64;
        let pages = 10;
        let items: Vec<ItemRef> = (0..pages * per_page).map(|_| slab.alloc(64)).collect();
        assert_eq!(slab.mapped_pages(), pages);
        let full = slab.page_bytes();
        assert!(full >= pages * MAX_CHUNK);

        // Free all but one chunk of every page: nothing can be released.
        for (i, &item) in items.iter().enumerate() {
            if i % per_page != 0 {
                slab.free(item, 64);
            }
        }
        assert_eq!(slab.mapped_pages(), pages);
        assert!(slab.page_bytes() >= full);

        // The last chunk of each page releases it; one page is kept as a spare.
        for &item in items.iter().step_by(per_page) {
            slab.free(item, 64);
        }
        assert_eq!((slab.mapped_pages(), slab.spare.len()), (0, SPARE_PAGES));
        assert_eq!(slab.live(), 0);
        let after = slab.page_bytes();
        assert!(after < empty + 2 * MAX_CHUNK, "{after} bytes after release");

        // New pages, of another class, reuse the spare memory and the vacant
        // table entries: the table does not grow.
        let table = slab.pages.len();
        let again: Vec<ItemRef> = (0..pages * (MAX_CHUNK / 128))
            .map(|_| slab.alloc(128))
            .collect();
        assert_eq!(slab.mapped_pages(), pages);
        assert_eq!(slab.pages.len(), table);
        for (i, &item) in again.iter().enumerate() {
            fill(&mut slab, item, 128, i as u8);
        }
        for (i, &item) in again.iter().enumerate() {
            check(&slab, item, 128, i as u8);
        }
    }

    #[test]
    fn alloc_and_free_at_a_page_boundary_reuses_the_spare_page() {
        let mut slab = Slab::new(MAX_CHUNK);
        let per_page = MAX_CHUNK / 64;
        for _ in 0..per_page {
            slab.alloc(64);
        }
        let bytes = slab.page_bytes();
        for _ in 0..100 {
            let item = slab.alloc(64);
            assert_eq!(slab.mapped_pages(), 2);
            slab.free(item, 64);
            assert_eq!((slab.mapped_pages(), slab.spare.len()), (1, 1));
        }
        // One spare page more than before, and it stays that way.
        assert!(slab.page_bytes() <= bytes + MAX_CHUNK + 128);
    }

    /// Random allocation and release against a list of what is live.
    #[test]
    fn random_churn_keeps_chunks_apart() {
        let mut slab = Slab::new(MAX_CHUNK);
        let mut live: Vec<(ItemRef, usize, u8)> = Vec::new();
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let sizes = [16usize, 24, 64, 200, 1000, 4096];
        let rounds = if cfg!(miri) { 400 } else { 20_000 };
        for round in 0..rounds {
            // Phases of growth and of shrinking down to nothing.
            let grow = (round / 500) % 2 == 0;
            if (next() % 100 < if grow { 70 } else { 25 }) || live.is_empty() {
                let size = sizes[(next() % sizes.len() as u64) as usize];
                let item = slab.alloc(size);
                fill(&mut slab, item, size, round as u8);
                live.push((item, size, round as u8));
            } else {
                let (item, size, byte) = live.swap_remove((next() % live.len() as u64) as usize);
                check(&slab, item, size, byte);
                slab.free(item, size);
            }
            assert_eq!(slab.live(), live.len());
        }
        for &(item, size, byte) in &live {
            check(&slab, item, size, byte);
        }
        for (item, size, _) in live {
            slab.free(item, size);
        }
        assert_eq!((slab.live(), slab.mapped_pages()), (0, 0));
    }

    #[test]
    fn large_items() {
        let mut slab = Slab::new(MAX_CHUNK);
        let small = slab.alloc(MAX_CHUNK);
        let a = slab.alloc(MAX_CHUNK + 1);
        let b = slab.alloc(100_000);
        assert!(!small.is_large() && a.is_large() && b.is_large());
        assert_eq!(slab.bytes(a).len(), MAX_CHUNK + 1);
        fill(&mut slab, a, MAX_CHUNK + 1, 1);
        fill(&mut slab, b, 100_000, 2);
        check(&slab, a, MAX_CHUNK + 1, 1);
        assert!(slab.large_bytes() >= MAX_CHUNK + 1 + 100_000);

        slab.free(a, MAX_CHUNK + 1);
        check(&slab, b, 100_000, 2);
        // The vacant table entry is reused.
        let c = slab.alloc(5_000);
        assert_eq!(c, a);
        assert_eq!(slab.bytes(c).len(), 5_000);
        slab.free(b, 100_000);
        slab.free(c, 5_000);
        slab.free(small, MAX_CHUNK);
        assert_eq!(slab.live(), 0);
        assert_eq!(slab.large_bytes, 0);
    }
}
