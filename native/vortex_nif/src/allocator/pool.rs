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

static CACHED: AtomicUsize = AtomicUsize::new(0);
static BINS: [[AtomicPtr<u8>; SLOTS]; CLASSES] =
    [const { [const { AtomicPtr::new(null_mut()) }; SLOTS] }; CLASSES];

#[derive(Clone, Copy, PartialEq, Eq)]
struct Class(usize);

impl Class {
    // Four intervals per doubling. At most 25% padding, independent of the worker count.
    fn of(layout: Layout) -> Option<Self> {
        let n = layout.size();
        if !(MIN..=MAX).contains(&n) || layout.align() > ALIGN {
            return None;
        }
        let power = (n - 1).ilog2().max(MIN.ilog2());
        let step = 1 << (power - 2);
        Some(Self(
            (power - MIN.ilog2()) as usize * 4 + n.div_ceil(step) - 4,
        ))
    }

    fn layout(self) -> Layout {
        let step = (MIN / 4) << (self.0 / 4);
        // SAFETY: Class indices span MIN through MAX with a power-of-two alignment.
        unsafe { Layout::from_size_align_unchecked(step * (4 + self.0 % 4), ALIGN) }
    }

    fn take(self) -> *mut u8 {
        for slot in &BINS[self.0] {
            if !slot.load(Ordering::Relaxed).is_null() {
                let ptr = slot.swap(null_mut(), Ordering::Acquire);
                if !ptr.is_null() {
                    CACHED.fetch_sub(self.layout().size(), Ordering::Relaxed);
                    return ptr;
                }
            }
        }
        null_mut()
    }

    // SAFETY: The caller gives up exclusive ownership of a block of self.layout() on success.
    unsafe fn put(self, ptr: *mut u8) -> bool {
        let size = self.layout().size();
        // Reserve before publishing. The counter bounds bytes, the slots synchronize data.
        if CACHED
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                (used <= BUDGET - size).then_some(used + size)
            })
            .is_err()
        {
            return false;
        }
        for slot in &BINS[self.0] {
            if slot.load(Ordering::Relaxed).is_null()
                && slot
                    .compare_exchange(null_mut(), ptr, Ordering::Release, Ordering::Relaxed)
                    .is_ok()
            {
                return true;
            }
        }
        CACHED.fetch_sub(size, Ordering::Relaxed);
        false
    }
}

pub(super) fn drain() {
    for index in 0..CLASSES {
        let class = Class(index);
        for _ in 0..SLOTS {
            let ptr = class.take();
            if ptr.is_null() {
                break;
            }
            // SAFETY: take transferred exclusive ownership from this class.
            unsafe { MI.dealloc(ptr, class.layout()) }
        }
    }
}

// SAFETY: Every pooled allocation uses the same larger, sufficiently aligned backing
// layout for both allocation and free. Only a successful release CAS publishes a block.
// Only an acquire swap can take ownership. No thread dereferences a speculative load.
unsafe impl GlobalAlloc for Shared {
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

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let Some(class) = Class::of(layout) else {
            return unsafe { MI.dealloc(ptr, layout) };
        };
        if !unsafe { class.put(ptr) } {
            unsafe { MI.dealloc(ptr, class.layout()) }
        }
    }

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
    }

    #[test]
    fn concurrent_reuse_and_collection() {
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
