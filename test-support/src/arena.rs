//! A global allocator that reports which glibc arena owns each block a thread
//! grows or frees.
//!
//! glibc's `realloc` locks the arena that owns the block and grows it there,
//! and a free above the tcache size locks the owning arena too. A thread whose
//! blocks belong to another thread's arena takes that arena's lock on every
//! growth. When many threads' blocks sit in one arena, the threads contend on
//! one lock, and the cost shows as system time and context switches instead of
//! in any count of allocations.
//!
//! [`Probe`] forwards every call to `System`. Before a `realloc`, and before a
//! free above the tcache size, it reads the owning arena from glibc's chunk
//! header and compares it with the calling thread's own arena. [`snapshot`]
//! sums what it has seen across threads.
//!
//! [`check`] reads a known layout once and fails when the reading does not
//! match, when a tunable moves a bound the probe relies on, or when `Probe` is
//! not the process's allocator. A run calls it before it measures anything, so
//! a glibc whose layout differs fails the run instead of reporting wrong
//! figures.
//!
//! The counting allocator in [`crate::alloc`] answers a different question:
//! how many blocks one thread's code allocates. This one counts no
//! allocations, only where the blocks a thread grows or frees come from.
//!
//! # The layout read
//!
//! The figures below are glibc 2.39's and 2.41's on 64-bit Linux, the same in
//! both (`malloc/malloc.c` and `malloc/arena.c`):
//!
//! - The word before a block holds the chunk size, with `IS_MMAPPED` (0x2) and
//!   `NON_MAIN_ARENA` (0x4) in its low bits.
//! - A block that `mmap` served takes no arena lock, so it is left out.
//! - A block with `NON_MAIN_ARENA` clear belongs to the main arena.
//! - Any other block lies in a heap aligned to 64 MiB (`HEAP_MAX_SIZE`), whose
//!   first word, `heap_info.ar_ptr`, is the arena that owns it.
//! - The usable size of a block outside `mmap` is its chunk size less 8.
//! - The `glibc.malloc.hugetlb` tunable at 2 or above aligns heaps to four huge
//!   pages instead. `glibc.malloc.tcache_max` moves the largest free the
//!   tcache holds, `glibc.malloc.tcache_count` sets how many blocks of each
//!   size it holds, and `glibc.mem.tagging` changes a block's usable size.
//!   [`check`] refuses each of them.
//!
//! A free at or below the tcache size goes to the thread's tcache while its
//! bin has room. When the bin is full, the free takes the owning arena's lock,
//! and the probe does not read it.
//!
//! A `realloc` is read when `System` hands it to glibc's `realloc`: an
//! alignment of 16 or less, and no larger than the new size. glibc returns the
//! block before it takes a lock when the new size fits in the block with less
//! than 16 bytes to spare, so that call is not read. Any other alignment goes
//! through `System`'s copying fallback, which frees the old block, and that
//! free is read when it is above the tcache size.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fmt;
use std::hint::black_box;
use std::ptr::read_volatile;
use std::sync::atomic::{AtomicU64, Ordering};

use spate_bench::Padded;
use spate_bench::alloc::{SHARDS, thread_shard};

/// `IS_MMAPPED` in the chunk size word.
const IS_MMAPPED: usize = 0x2;
/// `NON_MAIN_ARENA` in the chunk size word.
const NON_MAIN_ARENA: usize = 0x4;
/// The flag bits of the chunk size word, glibc's `SIZE_BITS`.
const SIZE_BITS: usize = 0x7;
/// What a chunk outside `mmap` holds beyond its usable bytes: its header, less
/// the next chunk's `prev_size` word it may use.
const CHUNK_OVERHEAD: usize = 8;
/// The spare bytes below which glibc's `realloc` returns the block unchanged:
/// `2 * sizeof (INTERNAL_SIZE_T)`.
const IN_PLACE_SLACK: usize = 16;
/// `HEAP_MAX_SIZE` on 64-bit: twice `DEFAULT_MMAP_THRESHOLD_MAX`, 32 MiB.
const HEAP_MAX_SIZE: usize = 64 << 20;
/// The largest alignment glibc's `malloc` meets, and `System`'s `MIN_ALIGN`.
const MIN_ALIGN: usize = 16;
/// The largest request tcache holds: `tidx2usize(63)`, 63 × 16 + 32 − 8.
const TCACHE_MAX_BYTES: usize = 1032;
/// A request above `DEFAULT_MMAP_THRESHOLD_MAX`, which `mmap` always serves.
const ALWAYS_MAPPED: usize = 64 << 20;
/// The size of the block [`own_arena`] reads its arena from.
const PROBE_BYTES: usize = 4096;

/// The arena that owns a block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owner {
    /// Served by `mmap`, outside every arena.
    Mapped,
    /// glibc's main arena.
    Main,
    /// The arena at this address.
    Heap(usize),
}

/// The owner a chunk size word names. `heap_arena` reads `heap_info.ar_ptr`,
/// and is called only for a block in a non-main heap.
fn owner_from(size_word: usize, heap_arena: impl FnOnce() -> usize) -> Owner {
    if size_word & IS_MMAPPED != 0 {
        Owner::Mapped
    } else if size_word & NON_MAIN_ARENA == 0 {
        Owner::Main
    } else {
        Owner::Heap(heap_arena())
    }
}

/// Whether glibc's `realloc` returns a block with this size word unchanged
/// for `new_size`, before it takes any lock.
fn stays_in_place(size_word: usize, new_size: usize) -> bool {
    if size_word & IS_MMAPPED != 0 {
        return false;
    }
    let usable = (size_word & !SIZE_BITS).saturating_sub(CHUNK_OVERHEAD);
    new_size <= usable && usable - new_size < IN_PLACE_SLACK
}

/// The chunk size word of a block glibc's `malloc` returned.
///
/// # Safety
///
/// `block` is live and came from glibc's `malloc` family.
unsafe fn size_word(block: *const u8) -> usize {
    // `black_box` hides where `block` came from. Without it, a block this
    // function's caller has just allocated reads as a fresh allocation, and
    // the optimizer may fold a read before its start.
    let block = black_box(block);
    // SAFETY: glibc keeps the chunk size word in the `usize` before every
    // block it returns, inside memory it has mapped.
    unsafe { read_volatile(block.cast::<usize>().sub(1)) }
}

/// The owner of a block glibc's `malloc` returned.
///
/// # Safety
///
/// `block` is live and came from glibc's `malloc` family, on a process whose
/// heaps are aligned to [`HEAP_MAX_SIZE`].
unsafe fn owner(block: *const u8) -> Owner {
    // SAFETY: passed on from the caller.
    let size_word = unsafe { size_word(block) };
    owner_from(size_word, || {
        let heap = black_box(((block as usize) & !(HEAP_MAX_SIZE - 1)) as *const usize);
        // SAFETY: a block with `NON_MAIN_ARENA` set and `IS_MMAPPED` clear
        // lies in a heap of `HEAP_MAX_SIZE`, aligned to that size, which
        // starts with its `heap_info`.
        unsafe { read_volatile(heap) }
    })
}

/// One thread's share of the counters.
struct Shard {
    reallocs: AtomicU64,
    foreign_reallocs: AtomicU64,
    large_frees: AtomicU64,
    foreign_large_frees: AtomicU64,
}

static COUNTERS: [Padded<Shard>; SHARDS] = [const {
    Padded(Shard {
        reallocs: AtomicU64::new(0),
        foreign_reallocs: AtomicU64::new(0),
        large_frees: AtomicU64::new(0),
        foreign_large_frees: AtomicU64::new(0),
    })
}; SHARDS];

/// [`OWN`] before the thread's first reading.
const UNSET: usize = usize::MAX;

/// The type of [`OWN`], named so the assertion below checks the real one.
type Word = Cell<usize>;

thread_local! {
    /// This thread's own arena, as [`key`] encodes it.
    static OWN: Word = const { Cell::new(UNSET) };
}

// The allocator reads `OWN` on every call it reads a block for, so it must
// register no destructor: registering one can allocate, which would re-enter
// the allocator.
const _: () = assert!(!std::mem::needs_drop::<Word>());

/// An owner as one word, for comparing arenas. A mapped block has none.
fn key(owner: Owner) -> Option<usize> {
    match owner {
        Owner::Mapped => None,
        // Address 1 is never an arena.
        Owner::Main => Some(1),
        Owner::Heap(arena) => Some(arena),
    }
}

/// The calling thread's own arena, read once from a block it allocates.
fn own_arena() -> Option<usize> {
    OWN.try_with(|own| {
        if own.get() == UNSET {
            own.set(read_new(PROBE_BYTES).and_then(|(_, read)| key(read))?);
        }
        Some(own.get())
    })
    .ok()
    .flatten()
}

/// Adds one read block to the calling thread's figures.
///
/// # Safety
///
/// As [`owner`].
unsafe fn record(
    block: *const u8,
    total: fn(&Shard) -> &AtomicU64,
    foreign: fn(&Shard) -> &AtomicU64,
) {
    // SAFETY: passed on from the caller.
    let Some(owner) = key(unsafe { owner(block) }) else {
        return;
    };
    let Some(own) = own_arena() else {
        return;
    };
    let shard = &COUNTERS[thread_shard()].0;
    total(shard).fetch_add(1, Ordering::Relaxed);
    if owner != own {
        foreign(shard).fetch_add(1, Ordering::Relaxed);
    }
}

/// A `System` allocator that reads which arena owns each block a thread grows
/// or frees.
///
/// Install it with `#[global_allocator] static ALLOC: Probe = Probe;`, and
/// call [`check`] before measuring.
#[derive(Debug, Default, Clone, Copy)]
pub struct Probe;

// SAFETY: every method forwards to `System`, a valid `GlobalAlloc`, with the
// layout and pointer arguments it was given. The reads before a forwarded call
// touch only glibc's bookkeeping around a live block, and the thread-locals
// they use have no destructor, so they allocate nothing.
unsafe impl GlobalAlloc for Probe {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: `layout` is forwarded unchanged, under the contract this
        // method is called with.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: as `alloc`.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if layout.size() > TCACHE_MAX_BYTES {
            // SAFETY: `ptr` is live until the call below, and every block
            // this allocator hands out comes from glibc's `malloc` family.
            unsafe {
                record(ptr, |s| &s.large_frees, |s| &s.foreign_large_frees);
            }
        }
        // SAFETY: `ptr` was allocated by this allocator, hence by `System`,
        // with `layout`.
        unsafe { System.dealloc(ptr, layout) };
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if layout.align() <= MIN_ALIGN && layout.align() <= new_size {
            // SAFETY: as in `dealloc`.
            if !stays_in_place(unsafe { size_word(ptr) }, new_size) {
                // SAFETY: as in `dealloc`.
                unsafe {
                    record(ptr, |s| &s.reallocs, |s| &s.foreign_reallocs);
                }
            }
        } else if layout.size() > TCACHE_MAX_BYTES {
            // `System` copies into a new block and frees this one.
            // SAFETY: as in `dealloc`.
            unsafe {
                record(ptr, |s| &s.large_frees, |s| &s.foreign_large_frees);
            }
        }
        // SAFETY: `ptr` and `layout` come from an allocation by this allocator
        // and `new_size` meets the caller's obligations, all forwarded
        // unchanged.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

/// What [`Probe`] has read so far, summed across threads.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    /// Reallocations glibc's `realloc` served under an arena's lock, of
    /// blocks in an arena.
    pub reallocs: u64,
    /// Those whose block belonged to an arena other than the thread's own.
    pub foreign_reallocs: u64,
    /// Frees above the tcache size, of blocks in an arena, including the old
    /// block of a growth `System` makes by copying. A smaller free that finds
    /// its tcache bin full also takes a lock, and is not counted.
    pub large_frees: u64,
    /// Those whose block belonged to an arena other than the thread's own.
    pub foreign_large_frees: u64,
}

impl Counts {
    /// The figures since `earlier`.
    #[must_use]
    pub const fn since(self, earlier: Self) -> Self {
        Self {
            reallocs: self.reallocs - earlier.reallocs,
            foreign_reallocs: self.foreign_reallocs - earlier.foreign_reallocs,
            large_frees: self.large_frees - earlier.large_frees,
            foreign_large_frees: self.foreign_large_frees - earlier.foreign_large_frees,
        }
    }
}

/// The sum of every thread's figures.
#[must_use]
pub fn snapshot() -> Counts {
    let mut counts = Counts::default();
    for Padded(shard) in &COUNTERS {
        counts.reallocs += shard.reallocs.load(Ordering::Relaxed);
        counts.foreign_reallocs += shard.foreign_reallocs.load(Ordering::Relaxed);
        counts.large_frees += shard.large_frees.load(Ordering::Relaxed);
        counts.foreign_large_frees += shard.foreign_large_frees.load(Ordering::Relaxed);
    }
    counts
}

/// Why [`check`] refused this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckError {
    /// `GLIBC_TUNABLES` sets this tunable to a value that moves a bound the
    /// probe relies on.
    Tunable(&'static str),
    /// A new thread's block read as this owner, where a heap was expected.
    NotInAHeap(Owner),
    /// A new thread's block named an arena outside the heap the block lies
    /// in, so the heap alignment is not the one read.
    ArenaOutsideItsHeap,
    /// Two blocks of one new thread read as different arenas.
    Unsteady,
    /// A block above the `mmap` threshold read as this owner.
    MappedInAnArena(Owner),
    /// The reading thread failed.
    NoReading,
    /// A growth through the global allocator read nothing, so [`Probe`] is not
    /// the process's allocator and every figure would read zero.
    NotInstalled,
}

impl fmt::Display for CheckError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tunable(name) => write!(
                f,
                "GLIBC_TUNABLES sets {name}, which moves a bound the probe relies on"
            ),
            Self::NotInAHeap(owner) => write!(f, "a new thread's block read as {owner:?}, not a heap"),
            Self::ArenaOutsideItsHeap => f.write_str(
                "a new thread's arena lies outside the 64 MiB heap of its block; glibc's heap layout is not the one this probe reads",
            ),
            Self::Unsteady => f.write_str("two blocks of one new thread read as different arenas"),
            Self::MappedInAnArena(owner) => {
                write!(f, "a block above the mmap threshold read as {owner:?}")
            }
            Self::NoReading => f.write_str("the thread taking the reading failed"),
            Self::NotInstalled => f.write_str(
                "a growth through the global allocator read nothing; install Probe with #[global_allocator]",
            ),
        }
    }
}

impl std::error::Error for CheckError {}

/// What a new thread reads for [`check`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Reading {
    /// The address of the thread's first block.
    block: usize,
    /// The owner of that block.
    first: Owner,
    /// The owner of a second block the thread allocates.
    second: Owner,
    /// The owner of a block above the `mmap` threshold.
    mapped: Owner,
}

/// The first tunable in `tunables`, the value of `GLIBC_TUNABLES`, that moves
/// a bound the probe relies on.
fn refused_tunable(tunables: Option<&str>) -> Option<&'static str> {
    tunables?.split(':').find_map(|entry| {
        let (name, value) = entry.split_once('=')?;
        match name {
            "glibc.malloc.hugetlb" if !matches!(value, "0" | "1") => Some("glibc.malloc.hugetlb"),
            "glibc.malloc.tcache_max" => Some("glibc.malloc.tcache_max"),
            "glibc.malloc.tcache_count" => Some("glibc.malloc.tcache_count"),
            "glibc.mem.tagging" if value != "0" => Some("glibc.mem.tagging"),
            _ => None,
        }
    })
}

/// Whether a reading matches the layout this probe reads.
fn verify(reading: Reading) -> Result<(), CheckError> {
    let Owner::Heap(arena) = reading.first else {
        return Err(CheckError::NotInAHeap(reading.first));
    };
    // A new arena's `malloc_state` follows the `heap_info` of its first heap,
    // so it shares the aligned region of a block from that heap.
    if arena & !(HEAP_MAX_SIZE - 1) != reading.block & !(HEAP_MAX_SIZE - 1) {
        return Err(CheckError::ArenaOutsideItsHeap);
    }
    if reading.second != reading.first {
        return Err(CheckError::Unsteady);
    }
    if reading.mapped != Owner::Mapped {
        return Err(CheckError::MappedInAnArena(reading.mapped));
    }
    Ok(())
}

/// Allocates `bytes` through `System`, reads its owner, and frees it.
fn read_new(bytes: usize) -> Option<(usize, Owner)> {
    let layout = Layout::from_size_align(bytes, MIN_ALIGN).ok()?;
    // SAFETY: `layout` has a non-zero size.
    let block = unsafe { System.alloc(layout) };
    if block.is_null() {
        return None;
    }
    // SAFETY: `block` is live and came from glibc's `malloc`. The heap
    // alignment this read relies on is what `check` verifies.
    let owner = unsafe { owner(block) };
    // SAFETY: `block` was allocated above with `layout`.
    unsafe { System.dealloc(block, layout) };
    Some((block as usize, owner))
}

/// Fails unless [`Probe`] is installed and this process has the layout it
/// reads.
///
/// It refuses a tunable that moves a bound the probe relies on. Then a new
/// thread allocates two small blocks and one above the `mmap` threshold. Both
/// small blocks must read as one non-main arena that lies in the same aligned
/// heap as the first block, and the large one as mapped. Last, a growth
/// through the global allocator must add to [`snapshot`]. Call it early,
/// before the process has grown an arena past one heap.
///
/// # Errors
///
/// A [`CheckError`] naming the reading that failed.
pub fn check() -> Result<(), CheckError> {
    if let Some(name) = refused_tunable(std::env::var("GLIBC_TUNABLES").ok().as_deref()) {
        return Err(CheckError::Tunable(name));
    }
    verify(read_layout()?)?;
    if installed() {
        Ok(())
    } else {
        Err(CheckError::NotInstalled)
    }
}

/// What a new thread reads of the layout.
fn read_layout() -> Result<Reading, CheckError> {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let (block, first) = read_new(PROBE_BYTES)?;
                let (_, second) = read_new(PROBE_BYTES)?;
                let (_, mapped) = read_new(ALWAYS_MAPPED)?;
                Some(Reading {
                    block,
                    first,
                    second,
                    mapped,
                })
            })
            .join()
    })
    .ok()
    .flatten()
    .ok_or(CheckError::NoReading)
}

/// Whether a growth through the global allocator adds to [`snapshot`]. A
/// growth on another thread can add to it too, and that also means `Probe` is
/// installed.
fn installed() -> bool {
    let before = snapshot().reallocs;
    let mut grown: Vec<u8> = Vec::with_capacity(64);
    black_box(&grown);
    // A growth this far is past any spare bytes, so glibc takes the lock and
    // the probe reads it.
    grown.reserve_exact(PROBE_BYTES);
    black_box(&grown);
    snapshot().reallocs > before
}

#[cfg(test)]
mod tests {
    use std::alloc::{GlobalAlloc, Layout};
    use std::sync::{Barrier, Mutex, mpsc};
    use std::thread;

    use super::{
        CheckError, Counts, HEAP_MAX_SIZE, IS_MMAPPED, NON_MAIN_ARENA, Owner, Probe, Reading,
        check, owner, owner_from, read_layout, refused_tunable, snapshot, stays_in_place, verify,
    };

    /// The live tests read process-wide counters, so they take turns.
    static SERIAL: Mutex<()> = Mutex::new(());

    /// A pointer handed between threads.
    struct Block(*mut u8);
    // SAFETY: the block is owned by whichever thread holds this value.
    unsafe impl Send for Block {}

    fn layout(size: usize) -> Layout {
        Layout::from_size_align(size, 8).expect("valid layout")
    }

    /// Runs `worker` on a new thread while a second thread, kept alive until
    /// the worker is done, allocates `seed` bytes through `Probe` and hands
    /// the block over. Returns what the worker's run added to the figures.
    ///
    /// The seeding thread stays alive so glibc cannot hand its arena to the
    /// worker, which happens to a new thread once an arena's thread exits.
    fn with_seed(seed: usize, worker: impl FnOnce(*mut u8) + Send) -> Counts {
        let _turn = SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let done = &Barrier::new(2);
        let (tx, rx) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(move || {
                // SAFETY: a non-zero size and a power-of-two alignment.
                tx.send(Block(unsafe { Probe.alloc(layout(seed)) }))
                    .unwrap();
                done.wait();
            });
            let block = rx.recv().unwrap();
            let before = snapshot();
            scope
                .spawn(move || {
                    let block = block;
                    worker(block.0);
                    done.wait();
                })
                .join()
                .unwrap();
            snapshot().since(before)
        })
    }

    /// Frees the seed on the worker, so it waits in the worker's tcache, then
    /// takes a block of the same size and grows it.
    fn free_then_grow(seed: *mut u8) {
        // SAFETY: `seed` came from `Probe.alloc(layout(352))`, and each later
        // pointer is freed once with the layout it was last given.
        unsafe {
            Probe.dealloc(seed, layout(352));
            let taken = Probe.alloc(layout(352));
            let grown = Probe.realloc(taken, layout(352), 704);
            Probe.dealloc(grown, layout(704));
        }
    }

    #[test]
    fn a_block_from_another_threads_arena_reads_as_foreign() {
        let counts = with_seed(352, free_then_grow);
        assert_eq!(counts.reallocs, 1, "{counts:?}");
        assert_eq!(counts.foreign_reallocs, 1, "{counts:?}");
    }

    #[test]
    fn a_threads_own_block_reads_as_its_own() {
        let counts = with_seed(352, |seed| {
            // SAFETY: as in `free_then_grow`. The seed is freed after the
            // growth, so the grown block is the worker's own.
            unsafe {
                let taken = Probe.alloc(layout(352));
                let grown = Probe.realloc(taken, layout(352), 704);
                Probe.dealloc(grown, layout(704));
                Probe.dealloc(seed, layout(352));
            }
        });
        assert_eq!(counts.reallocs, 1, "{counts:?}");
        assert_eq!(counts.foreign_reallocs, 0, "{counts:?}");
    }

    #[test]
    fn a_large_free_of_another_threads_block_reads_as_foreign() {
        let counts = with_seed(4096, |seed| {
            // SAFETY: `seed` came from `Probe.alloc(layout(4096))`; the own
            // block is freed once with its layout.
            unsafe {
                Probe.dealloc(seed, layout(4096));
                let own = Probe.alloc(layout(4096));
                Probe.dealloc(own, layout(4096));
            }
        });
        assert_eq!(counts.large_frees, 2, "{counts:?}");
        assert_eq!(counts.foreign_large_frees, 1, "{counts:?}");
    }

    /// A free at the tcache size goes to the thread's tcache while its bin has
    /// room, so it is not read.
    #[test]
    fn a_free_within_the_tcache_size_is_not_read() {
        let counts = with_seed(1032, |seed| {
            // SAFETY: `seed` came from `Probe.alloc(layout(1032))`.
            unsafe { Probe.dealloc(seed, layout(1032)) };
        });
        assert_eq!(counts, Counts::default());
    }

    #[test]
    fn a_mapped_block_is_left_out() {
        let counts = with_seed(352, |seed| {
            // SAFETY: as in `free_then_grow`.
            unsafe {
                Probe.dealloc(seed, layout(352));
                let big = Probe.alloc(layout(64 << 20));
                let bigger = Probe.realloc(big, layout(64 << 20), 128 << 20);
                Probe.dealloc(bigger, layout(128 << 20));
            }
        });
        assert_eq!(counts, Counts::default());
    }

    /// `System` grows an over-aligned block by copying, so glibc's `realloc`
    /// never sees it, and the growth is not read.
    #[test]
    fn an_over_aligned_growth_is_not_read() {
        let counts = with_seed(352, |seed| {
            let wide = Layout::from_size_align(352, 32).expect("valid layout");
            // SAFETY: as in `free_then_grow`, with `wide` for the new block.
            unsafe {
                Probe.dealloc(seed, layout(352));
                let taken = Probe.alloc(wide);
                let grown = Probe.realloc(taken, wide, 704);
                Probe.dealloc(
                    grown,
                    Layout::from_size_align(704, 32).expect("valid layout"),
                );
            }
        });
        assert_eq!(counts.reallocs, 0, "{counts:?}");
    }

    /// The copy frees the old block, and a free above the tcache size takes
    /// its arena's lock, so that free is read.
    #[test]
    fn an_over_aligned_growth_reads_the_old_blocks_free() {
        let counts = with_seed(352, |seed| {
            let wide = Layout::from_size_align(2048, 32).expect("valid layout");
            // SAFETY: as in `free_then_grow`, with `wide` for the new block.
            unsafe {
                Probe.dealloc(seed, layout(352));
                let taken = Probe.alloc(wide);
                let grown = Probe.realloc(taken, wide, 4096);
                Probe.dealloc(
                    grown,
                    Layout::from_size_align(4096, 32).expect("valid layout"),
                );
            }
        });
        assert_eq!(counts.reallocs, 0, "{counts:?}");
        assert_eq!(counts.large_frees, 2, "{counts:?}");
    }

    /// A 352-byte block aligned to 16 goes to glibc's `realloc` when the new
    /// size is at least 16, and through `System`'s copying path below that.
    /// Either size leaves more than 16 bytes spare, so glibc's `realloc`
    /// takes the lock.
    fn resize_aligned_to(new_size: usize) -> Counts {
        with_seed(352, move |seed| {
            let old = Layout::from_size_align(352, 16).expect("valid layout");
            let new = Layout::from_size_align(new_size, 16).expect("valid layout");
            // SAFETY: as in `free_then_grow`.
            unsafe {
                Probe.dealloc(seed, layout(352));
                let taken = Probe.alloc(old);
                let moved = Probe.realloc(taken, old, new_size);
                Probe.dealloc(moved, new);
            }
        })
    }

    #[test]
    fn a_resize_to_its_alignment_is_read() {
        let counts = resize_aligned_to(16);
        assert_eq!(counts.reallocs, 1, "{counts:?}");
    }

    #[test]
    fn a_resize_below_its_alignment_is_not_read() {
        let counts = resize_aligned_to(15);
        assert_eq!(counts.reallocs, 0, "{counts:?}");
    }

    /// An 8-byte block has 24 usable bytes, so growing it to 16 returns it
    /// before glibc takes a lock.
    #[test]
    fn a_growth_within_the_blocks_spare_bytes_is_not_read() {
        let counts = with_seed(8, |seed| {
            // SAFETY: `seed` came from `Probe.alloc(layout(8))`, and is
            // freed once with the layout it was last given.
            unsafe {
                let grown = Probe.realloc(seed, layout(8), 16);
                Probe.dealloc(grown, layout(16));
            }
        });
        assert_eq!(counts.reallocs, 0, "{counts:?}");
    }

    /// A chunk of 32 bytes has 24 usable. glibc keeps it for a new size of 9
    /// to 24, and takes the lock for 8 or less and 25 or more.
    #[test]
    fn a_new_size_within_sixteen_spare_bytes_stays_in_place() {
        let word = 32 | 0x1;
        assert!(!stays_in_place(word, 8));
        assert!(stays_in_place(word, 9));
        assert!(stays_in_place(word, 24));
        assert!(!stays_in_place(word, 25));
        assert!(!stays_in_place(word | NON_MAIN_ARENA, 25));
        assert!(stays_in_place(word | NON_MAIN_ARENA, 24));
        assert!(!stays_in_place(32 | IS_MMAPPED, 24));
    }

    #[test]
    fn since_subtracts_each_figure() {
        let earlier = Counts {
            reallocs: 1,
            foreign_reallocs: 2,
            large_frees: 3,
            foreign_large_frees: 4,
        };
        let later = Counts {
            reallocs: 10,
            foreign_reallocs: 20,
            large_frees: 30,
            foreign_large_frees: 40,
        };
        assert_eq!(
            later.since(earlier),
            Counts {
                reallocs: 9,
                foreign_reallocs: 18,
                large_frees: 27,
                foreign_large_frees: 36,
            }
        );
    }

    /// A refusal names what it read, so a failed run says which layout
    /// differed.
    #[test]
    fn a_refusal_names_its_reading() {
        assert_eq!(
            CheckError::NotInAHeap(Owner::Main).to_string(),
            "a new thread's block read as Main, not a heap"
        );
        assert!(
            CheckError::Tunable("glibc.malloc.hugetlb")
                .to_string()
                .contains("glibc.malloc.hugetlb")
        );
    }

    /// The size word decides the owner, and only a block in a non-main heap
    /// reads `heap_info`.
    #[test]
    fn the_size_word_names_the_owner() {
        let unread = || panic!("a block outside a heap read heap_info");
        assert_eq!(owner_from(0x170 | IS_MMAPPED, unread), Owner::Mapped);
        assert_eq!(
            owner_from(0x170 | IS_MMAPPED | NON_MAIN_ARENA, unread),
            Owner::Mapped
        );
        assert_eq!(owner_from(0x171, unread), Owner::Main);
        assert_eq!(
            owner_from(0x171 | NON_MAIN_ARENA, || 0xabc0),
            Owner::Heap(0xabc0)
        );
    }

    /// A main-arena block is foreign to a thread whose own arena is a heap,
    /// so a worker growing blocks the main arena owns counts each growth.
    #[test]
    fn a_main_arena_block_is_foreign_to_a_heap_thread() {
        assert_ne!(super::key(Owner::Main), super::key(Owner::Heap(0xabc0)));
        assert_eq!(super::key(Owner::Main), super::key(Owner::Main));
        assert_eq!(super::key(Owner::Mapped), None);
    }

    /// The probe reads a real heap block on this platform as its arena's
    /// first heap.
    #[test]
    fn a_new_threads_block_reads_as_a_heap() {
        let read = thread::scope(|scope| {
            scope
                .spawn(|| {
                    let block = Box::new([0_u8; 4096]);
                    // SAFETY: `block` is live and came from glibc's `malloc`.
                    unsafe { owner(block.as_ptr()) }
                })
                .join()
                .unwrap()
        });
        assert!(matches!(read, Owner::Heap(_)), "{read:?}");
    }

    #[test]
    fn this_glibc_has_the_layout_the_probe_reads() {
        assert_eq!(read_layout().and_then(verify), Ok(()));
    }

    /// This test binary's allocator is `System`, so the probe reads nothing.
    #[test]
    fn check_refuses_a_process_without_the_probe() {
        assert_eq!(check(), Err(CheckError::NotInstalled));
    }

    /// The refusal reads `GLIBC_TUNABLES`, which glibc reads at start-up, so
    /// it is set in a child process.
    #[test]
    fn check_refuses_huge_page_heaps() {
        crate::run_in_child(
            "arena::tests::check_refuses_huge_page_heaps_in_child",
            |command| {
                command
                    .env("GLIBC_TUNABLES", "glibc.malloc.hugetlb=2")
                    .env("SPATE_ARENA_CHILD", "1")
            },
        );
    }

    #[test]
    fn check_refuses_huge_page_heaps_in_child() {
        if std::env::var_os("SPATE_ARENA_CHILD").is_none() {
            return;
        }
        assert_eq!(check(), Err(CheckError::Tunable("glibc.malloc.hugetlb")));
    }

    #[test]
    fn each_tunable_that_moves_a_bound_is_refused() {
        assert_eq!(refused_tunable(None), None);
        assert_eq!(refused_tunable(Some("")), None);
        assert_eq!(refused_tunable(Some("glibc.malloc.hugetlb=0")), None);
        assert_eq!(refused_tunable(Some("glibc.malloc.hugetlb=1")), None);
        assert_eq!(refused_tunable(Some("glibc.malloc.arena_max=4")), None);
        assert_eq!(refused_tunable(Some("glibc.mem.tagging=0")), None);
        assert_eq!(
            refused_tunable(Some("glibc.malloc.hugetlb=2")),
            Some("glibc.malloc.hugetlb")
        );
        assert_eq!(
            refused_tunable(Some(
                "glibc.malloc.arena_max=4:glibc.malloc.hugetlb=1048576"
            )),
            Some("glibc.malloc.hugetlb")
        );
        assert_eq!(
            refused_tunable(Some("glibc.malloc.tcache_max=4194304")),
            Some("glibc.malloc.tcache_max")
        );
        assert_eq!(
            refused_tunable(Some("glibc.malloc.tcache_count=0")),
            Some("glibc.malloc.tcache_count")
        );
        assert_eq!(
            refused_tunable(Some("glibc.mem.tagging=1")),
            Some("glibc.mem.tagging")
        );
    }

    fn healthy() -> Reading {
        Reading {
            block: 0x7f00_0400_1000,
            first: Owner::Heap(0x7f00_0400_0020),
            second: Owner::Heap(0x7f00_0400_0020),
            mapped: Owner::Mapped,
        }
    }

    #[test]
    fn verify_accepts_the_layout_it_reads() {
        assert_eq!(verify(healthy()), Ok(()));
    }

    #[test]
    fn verify_refuses_each_wrong_reading() {
        let main = Reading {
            first: Owner::Main,
            ..healthy()
        };
        assert_eq!(verify(main), Err(CheckError::NotInAHeap(Owner::Main)));

        let elsewhere = Reading {
            first: Owner::Heap(0x7f00_0400_0020 + HEAP_MAX_SIZE),
            second: Owner::Heap(0x7f00_0400_0020 + HEAP_MAX_SIZE),
            ..healthy()
        };
        assert_eq!(verify(elsewhere), Err(CheckError::ArenaOutsideItsHeap));

        let unsteady = Reading {
            second: Owner::Main,
            ..healthy()
        };
        assert_eq!(verify(unsteady), Err(CheckError::Unsteady));

        let mapped = Reading {
            mapped: Owner::Main,
            ..healthy()
        };
        assert_eq!(
            verify(mapped),
            Err(CheckError::MappedInAnArena(Owner::Main))
        );
    }
}
