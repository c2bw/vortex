//! The allocator of the native library, separate from the one the BEAM uses.
//!
//! The BEAM tunes the system allocator to give large free blocks back to the OS at once, so
//! every scan would fault its buffers in again. mimalloc caches them briefly and returns
//! them only when a later allocation prompts it to. `release_when_idle` is that prompt when no
//! later allocation comes.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rustler::sys::{ERL_NIF_THR_NORMAL_SCHEDULER, enif_thread_type};
use tokio::sync::Notify;

#[cfg(target_os = "linux")]
mod pool;

#[cfg(not(target_os = "linux"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

unsafe extern "C" {
    /// Part of mimalloc's public API, which the `mimalloc` crate links but does not expose.
    fn mi_collect(force: bool);
    fn mi_thread_done();
}

/// Work that is shorter than this does not leave much memory behind, and is not worth the few
/// microseconds that `leave_thread` takes.
const BRIEF: Duration = Duration::from_millis(1);

/// Gives up the free memory that the current thread keeps for later, after work that began at
/// `started`, and lets whichever thread frees the last block of a page give up the rest.
///
/// mimalloc keeps an empty page of up to 4 MiB for each size of block and thread, and one thread
/// cannot release those of another. The BEAM has a dirty scheduler for each core. They live as
/// long as the VM, but may not run another function of this library for hours.
///
/// Normal schedulers keep theirs. One of them loaded the library, which makes it the main thread
/// of mimalloc. The state of that thread is static and cannot be set up again: its next
/// allocation would read a null pointer.
pub fn leave_thread(started: Instant) {
    if started.elapsed() > BRIEF {
        // SAFETY: May be called from any thread.
        if unsafe { enif_thread_type() } != ERL_NIF_THR_NORMAL_SCHEDULER {
            // SAFETY: Meant for the end of a thread, but the next allocation sets every thread
            // but the main one up again.
            unsafe { mi_thread_done() }
        }
        freed();
    }
}

/// Longer than the default purge delay on all platforms.
const IDLE: Duration = Duration::from_millis(1500);

/// How long an unused helper thread waits for work. Each keeps free memory of its own, which
/// comes back when it ends.
pub const HELPER_IDLE: Duration = Duration::from_secs(2);

/// Without frees for this long after `IDLE`, the helper threads have ended.
const QUIET: Duration = Duration::from_secs(3);

#[repr(align(128))]
struct AlignedAtomicBool(AtomicBool);

static FREED: Notify = Notify::const_new();
static NEEDS_WAKE: AlignedAtomicBool = AlignedAtomicBool(AtomicBool::new(true));

/// Records that native memory may have been freed.
#[inline]
pub fn freed() {
    if NEEDS_WAKE.0.load(Ordering::Relaxed) && NEEDS_WAKE.0.swap(false, Ordering::AcqRel) {
        FREED.notify_one();
    }
}

/// Returns free memory to the OS some time after `freed`. Sleeps while nothing is freed, and
/// runs at most once per `IDLE` under load. Once it is quiet, it returns all that it can, for
/// which the `workers` of the runtime give up what they keep.
pub async fn release_when_idle(workers: usize) {
    loop {
        {
            let notified = FREED.notified();
            tokio::pin!(notified);
            if !notified.as_mut().enable() {
                NEEDS_WAKE.0.store(true, Ordering::Release);
            }
            notified.await;
        }
        NEEDS_WAKE.0.store(false, Ordering::Relaxed);
        loop {
            tokio::time::sleep(IDLE).await;
            // Only returns blocks that have been free for longer than the delay.
            collect(false).await;
            let quiet = {
                let notified = FREED.notified();
                tokio::pin!(notified);
                if !notified.as_mut().enable() {
                    NEEDS_WAKE.0.store(true, Ordering::Release);
                }
                tokio::time::timeout(QUIET, notified).await.is_err()
            };
            if quiet {
                // Leave NEEDS_WAKE armed so any free during final cleanup triggers another cycle.
                break;
            }
            NEEDS_WAKE.0.store(false, Ordering::Relaxed);
        }
        #[cfg(target_os = "linux")]
        pool::drain();
        let leaving: Vec<_> = (0..workers).map(|_| tokio::spawn(leave_worker())).collect();
        for worker in leaving {
            let _ = worker.await;
        }
        collect(true).await;
    }
}

async fn leave_worker() {
    // SAFETY: See `leave_thread`.
    unsafe { mi_thread_done() }
    // Occupies this worker, so that another one runs the next of these tasks.
    std::thread::sleep(Duration::from_millis(1));
}

async fn collect(force: bool) {
    // Unmapping hundreds of megabytes takes milliseconds.
    let _ = tokio::task::spawn_blocking(move || {
        // mimalloc ignores the call on a thread that has not allocated anything.
        drop(std::hint::black_box(Box::new(0_u64)));
        // SAFETY: `mi_collect` has no preconditions.
        unsafe { mi_collect(force) }
    })
    .await;
}

/// Set defaults before Rustler allocates the first arena. The NIF load callback is too late.
/// Run after mimalloc's priority 101 constructor on Clang. GCC uses ordinary priority,
/// so explicitly initialize first. This keeps the THP change local to future mappings:
/// disabling it during mimalloc OS initialization would disable it for the entire VM.
#[cfg(target_os = "linux")]
#[used]
#[unsafe(link_section = ".init_array.00102")]
static CONFIGURE: extern "C" fn() = {
    extern "C" fn configure() {
        unsafe extern "C" {
            fn getenv(name: *const std::ffi::c_char) -> *const std::ffi::c_char;
            fn mi_process_init();
            fn mi_option_set_default(option: std::ffi::c_int, value: std::ffi::c_long);
        }
        // std::env::var_os allocates the result, which would create the first arena.
        // SAFETY: Read the NUL-terminated value immediately, without retaining the pointer.
        let low_memory = unsafe {
            let value = getenv(c"VORTEX_LOW_MEMORY".as_ptr());
            !value.is_null() && std::ffi::CStr::from_ptr(value) == c"1"
        };
        // mi_option_t in libmimalloc-sys 0.1.49, c_src/mimalloc/v3/include/mimalloc.h.
        const PURGE_DELAY: i32 = 15;
        const ALLOW_THP: i32 = 43;
        // SAFETY: Initialization is idempotent. Set defaults before worker threads start,
        // preserving explicit environment settings. No allocation or Rust runtime needed.
        unsafe {
            mi_process_init();
            if low_memory {
                mi_option_set_default(PURGE_DELAY, 18);
            }
            mi_option_set_default(ALLOW_THP, 0);
        }
    }
    configure
};
