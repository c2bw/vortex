//! Reuse large buffers across workers. Successive jobs from one caller can run on
//! different workers. A freed buffer is often needed on another thread immediately.
//! Nothing on this path may allocate recursively, block on another worker or panic.

use std::alloc::{GlobalAlloc, Layout};
use std::ptr::null_mut;
use std::sync::atomic::{AtomicPtr, AtomicUsize, Ordering};

#[global_allocator]
static GLOBAL: Shared = Shared;
struct Shared;
static MI: mimalloc::MiMalloc = mimalloc::MiMalloc;

const ALIGN: usize = 64;
const MIN: usize = 32 * 1024;
const MAX: usize = 2 * 1024 * 1024;
const BUDGET: usize = 32 * 1024 * 1024;
const SLOTS: usize = 8;
const CLASSES: usize = 1 + 4 * (MAX.ilog2() - MIN.ilog2()) as usize;

/// Three-state slot encoding:
/// - `UNRESERVED` (`0`): empty, not counted against `CACHED`.
/// - `RESERVED` (`1`): empty, `class.layout().size()` bytes already reserved in `CACHED`.
/// - any other pointer (`> 1`): owns a cached block whose size is reserved in `CACHED`.
///
/// In steady state, `take()` transitions `ptr -> RESERVED` and `put()` transitions
/// `RESERVED -> ptr` without ever touching the global `CACHED` counter.
const UNRESERVED: *mut u8 = null_mut();
const RESERVED: *mut u8 = 1usize as *mut u8;

#[repr(align(128))]
struct AlignedAtomicUsize(AtomicUsize);

#[repr(align(64))]
struct Slot(AtomicPtr<u8>);

#[repr(align(128))]
struct Bin {
    slots: [Slot; SLOTS],
}

static CACHED: AlignedAtomicUsize = AlignedAtomicUsize(AtomicUsize::new(0));
static BINS: [Bin; CLASSES] = [const {
    Bin {
        slots: [const { Slot(AtomicPtr::new(UNRESERVED)) }; SLOTS],
    }
}; CLASSES];

#[inline(always)]
fn home_slot() -> usize {
    let anchor = 0u8;
    let addr = (&raw const anchor) as u64;
    ((addr >> 18).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 61) as usize & (SLOTS - 1)
}

#[inline(always)]
fn is_block(ptr: *mut u8) -> bool {
    (ptr as usize) > 1
}

/// Reclaims empty `RESERVED` slots from other classes when `CACHED` approaches `BUDGET`.
#[cold]
fn reclaim_reserved(skip_class: usize, needed: usize) -> usize {
    let mut reclaimed = 0usize;
    for index in 0..CLASSES {
        if index == skip_class {
            continue;
        }
        let size = Class(index).layout().size();
        for slot in &BINS[index].slots {
            if slot.0.load(Ordering::Relaxed) == RESERVED
                && slot
                    .0
                    .compare_exchange(RESERVED, UNRESERVED, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
            {
                CACHED.0.fetch_sub(size, Ordering::Relaxed);
                reclaimed += size;
                if reclaimed >= needed {
                    return reclaimed;
                }
            }
        }
    }
    reclaimed
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Class(usize);

impl Class {
    // Four intervals per doubling. At most 25% padding, independent of the worker count.
    #[inline(always)]
    fn of(layout: Layout) -> Option<Self> {
        let n = layout.size();
        if !(MIN..=MAX).contains(&n) || layout.align() > ALIGN {
            return None;
        }
        let power = (n - 1).ilog2().max(MIN.ilog2());
        Some(Self(
            (power - MIN.ilog2()) as usize * 4 + ((n - 1) >> (power - 2)) - 3,
        ))
    }

    #[inline(always)]
    fn layout(self) -> Layout {
        let step = (MIN / 4) << (self.0 / 4);
        // SAFETY: Class indices span MIN through MAX with a power-of-two alignment.
        unsafe { Layout::from_size_align_unchecked(step * (4 + self.0 % 4), ALIGN) }
    }

    #[inline]
    fn take(self) -> *mut u8 {
        let bin = &BINS[self.0];
        let home = home_slot();
        for offset in 0..SLOTS {
            let slot = &bin.slots[(home + offset) & (SLOTS - 1)].0;
            let ptr = slot.load(Ordering::Relaxed);
            if is_block(ptr)
                && slot
                    .compare_exchange(ptr, RESERVED, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
            {
                return ptr;
            }
        }
        null_mut()
    }

    // SAFETY: The caller gives up exclusive ownership of a block of self.layout() on success.
    #[inline]
    unsafe fn put(self, ptr: *mut u8) -> bool {
        debug_assert!(is_block(ptr));
        let bin = &BINS[self.0];
        let home = home_slot();

        // Fast path: refill an already-reserved slot (zero global `CACHED` atomics!).
        let mut unreserved_idx = None;
        for offset in 0..SLOTS {
            let idx = (home + offset) & (SLOTS - 1);
            let slot = &bin.slots[idx].0;
            let cur = slot.load(Ordering::Relaxed);
            if cur == RESERVED {
                if slot
                    .compare_exchange(RESERVED, ptr, Ordering::Release, Ordering::Relaxed)
                    .is_ok()
                {
                    return true;
                }
            } else if cur == UNRESERVED && unreserved_idx.is_none() {
                unreserved_idx = Some(idx);
            }
        }

        // Slow path: claim budget for an `UNRESERVED` slot.
        let Some(first_unreserved) = unreserved_idx else {
            return false;
        };
        let size = self.layout().size();
        if CACHED.0.load(Ordering::Relaxed) > BUDGET - size {
            if reclaim_reserved(self.0, size) == 0
                && CACHED.0.load(Ordering::Relaxed) > BUDGET - size
            {
                return false;
            }
        }
        let prev = CACHED.0.fetch_add(size, Ordering::Relaxed);
        if prev > BUDGET - size {
            CACHED.0.fetch_sub(size, Ordering::Relaxed);
            return false;
        }
        for offset in 0..SLOTS {
            let idx = (first_unreserved + offset) & (SLOTS - 1);
            let slot = &bin.slots[idx].0;
            if slot.load(Ordering::Relaxed) == UNRESERVED
                && slot
                    .compare_exchange(UNRESERVED, ptr, Ordering::Release, Ordering::Relaxed)
                    .is_ok()
            {
                return true;
            }
        }
        CACHED.0.fetch_sub(size, Ordering::Relaxed);
        false
    }
}

pub(super) fn drain() {
    for index in 0..CLASSES {
        let class = Class(index);
        let bin = &BINS[index];
        let layout = class.layout();
        let size = layout.size();
        for slot in &bin.slots {
            let ptr = slot.0.swap(UNRESERVED, Ordering::Acquire);
            if is_block(ptr) {
                CACHED.0.fetch_sub(size, Ordering::Relaxed);
                // SAFETY: swap transferred exclusive ownership from this class.
                unsafe { MI.dealloc(ptr, layout) }
            } else if ptr == RESERVED {
                CACHED.0.fetch_sub(size, Ordering::Relaxed);
            }
        }
    }
}

// SAFETY: Every pooled allocation uses the same larger, sufficiently aligned backing
// layout for both allocation and free. Only a successful release CAS publishes a block.
// Only an acquire CAS/swap can take ownership. No thread dereferences a speculative load.
unsafe impl GlobalAlloc for Shared {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let Some(class) = Class::of(layout) else {
            return unsafe { MI.alloc(layout) };
        };
        let ptr = class.take();
        if ptr.is_null() {
            unsafe { MI.alloc(class.layout()) }
        } else {
            ptr
        }
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let Some(class) = Class::of(layout) else {
            return unsafe { MI.alloc_zeroed(layout) };
        };
        let ptr = class.take();
        if ptr.is_null() {
            return unsafe { MI.alloc_zeroed(class.layout()) };
        }
        unsafe { ptr.write_bytes(0, layout.size()) };
        ptr
    }

    #[inline]
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let Some(class) = Class::of(layout) else {
            return unsafe { MI.dealloc(ptr, layout) };
        };
        if !unsafe { class.put(ptr) } {
            unsafe { MI.dealloc(ptr, class.layout()) }
        }
    }

    #[inline]
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: GlobalAlloc::realloc requires a valid new size at this alignment.
        let new = unsafe { Layout::from_size_align_unchecked(size, layout.align()) };
        match (Class::of(layout), Class::of(new)) {
            (None, None) => unsafe { MI.realloc(ptr, layout, size) },
            (a, b) if a == b => ptr,
            _ => unsafe {
                let fresh = self.alloc(new);
                if !fresh.is_null() {
                    ptr.copy_to_nonoverlapping(fresh, layout.size().min(size));
                    self.dealloc(ptr, layout);
                }
                fresh
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn classes_cover_the_range_without_excessive_padding() {
        let class = |n, align| Class::of(Layout::from_size_align(n, align).unwrap());
        assert!(class(MIN - 1, 1).is_none());
        assert!(class(MAX + 1, 8).is_none());
        assert!(class(MIN, ALIGN * 2).is_none());
        for i in 0..CLASSES {
            let layout = Class(i).layout();
            let start = if i == 0 {
                MIN
            } else {
                Class(i - 1).layout().size() + 1
            };
            assert!(layout.size() >= start && layout.size() <= start * 5 / 4);
            for size in [start, layout.size()] {
                assert_eq!(class(size, 1).unwrap().0, i);
                assert_eq!(class(size, ALIGN).unwrap().0, i);
            }
        }
        assert_eq!(Class(CLASSES - 1).layout().size(), MAX);
    }

    #[test]
    fn grow_and_shrink_across_pool_boundaries() {
        let _guard = TEST_LOCK.lock().unwrap();
        for align in [1, ALIGN, ALIGN * 2] {
            let mut layout = Layout::from_size_align(MIN - 1, align).unwrap();
            // SAFETY: Each successful realloc transfers ownership to the next layout.
            unsafe {
                let mut ptr = GLOBAL.alloc(layout);
                assert!(!ptr.is_null());
                for n in [MIN, MIN + 1, MIN + 2, MAX, MAX + 1, MAX, MIN, MIN - 1] {
                    ptr.write_bytes(0x5a, layout.size());
                    ptr = GLOBAL.realloc(ptr, layout, n);
                    assert!(!ptr.is_null() && (ptr as usize).is_multiple_of(align));
                    let kept = std::slice::from_raw_parts(ptr, n.min(layout.size()));
                    assert!(kept.iter().all(|&b| b == 0x5a));
                    layout = Layout::from_size_align(n, align).unwrap();
                }
                GLOBAL.dealloc(ptr, layout);
            }
        }
        drain();
    }

    #[test]
    fn drain_resets_cached_and_bin_counts() {
        let _guard = TEST_LOCK.lock().unwrap();
        drain();
        let layouts = [
            Layout::from_size_align(MIN, 8).unwrap(),
            Layout::from_size_align(MIN * 3, 16).unwrap(),
            Layout::from_size_align(MAX, ALIGN).unwrap(),
        ];
        // SAFETY: Each allocated pointer is returned to the allocator before drain.
        unsafe {
            let ptrs: Vec<_> = layouts.iter().map(|&l| (l, GLOBAL.alloc(l))).collect();
            for &(l, p) in &ptrs {
                assert!(!p.is_null());
                GLOBAL.dealloc(p, l);
            }
        }
        assert!(CACHED.0.load(Ordering::Acquire) > 0);
        drain();
        assert_eq!(CACHED.0.load(Ordering::Acquire), 0);
        for bin in &BINS {
            for slot in &bin.slots {
                assert_eq!(slot.0.load(Ordering::Acquire), UNRESERVED);
            }
        }
    }

    #[test]
    fn concurrent_reuse_and_collection() {
        let _guard = TEST_LOCK.lock().unwrap();
        std::thread::scope(|scope| {
            for id in 1..=12 {
                scope.spawn(move || {
                    for i in 0..100 {
                        let layout = Layout::from_size_align(MIN + i, 8).unwrap();
                        // SAFETY: Each non-null allocation belongs to this task up to dealloc.
                        unsafe {
                            let ptr = GLOBAL.alloc_zeroed(layout);
                            assert!(!ptr.is_null());
                            let bytes = std::slice::from_raw_parts_mut(ptr, layout.size());
                            assert!(bytes.iter().all(|&b| b == 0));
                            bytes.fill(id);
                            std::thread::yield_now();
                            assert!(bytes.iter().all(|&b| b == id));
                            GLOBAL.dealloc(ptr, layout);
                        }
                        if id == 1 {
                            drain();
                        }
                    }
                });
            }
        });
        drain();
    }
}
