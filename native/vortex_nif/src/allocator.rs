//! The allocator of the native library, separate from the one the BEAM uses.
//!
//! The BEAM tunes the system allocator to give large free blocks back to the OS at once, so
//! every scan would fault its buffers in again. mimalloc keeps them for a second, but returns
//! them only when a later allocation prompts it to. `release_when_idle` is that prompt when no
//! later allocation comes.

use std::time::{Duration, Instant};

use tokio::sync::Notify;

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
pub fn leave_thread(started: Instant) {
    if started.elapsed() > BRIEF {
        // SAFETY: Meant for the end of a thread, but the next allocation sets the thread up again.
        unsafe { mi_thread_done() }
        freed();
    }
}

/// Longer than mimalloc keeps free memory (its `purge_delay`, one second).
const IDLE: Duration = Duration::from_millis(1500);

/// How long an unused helper thread waits for work. Each keeps free memory of its own, which
/// comes back when it ends.
pub const HELPER_IDLE: Duration = Duration::from_secs(2);

/// Without frees for this long after `IDLE`, the helper threads have ended.
const QUIET: Duration = Duration::from_secs(3);

static FREED: Notify = Notify::const_new();

/// Records that native memory may have been freed.
pub fn freed() {
    FREED.notify_one();
}

/// Returns free memory to the OS some time after `freed`. Sleeps while nothing is freed, and
/// runs at most once per `IDLE` under load. Once it is quiet, it returns all that it can, for
/// which the `workers` of the runtime give up what they keep.
pub async fn release_when_idle(workers: usize) {
    loop {
        FREED.notified().await;
        loop {
            tokio::time::sleep(IDLE).await;
            // Only returns blocks that have been free for longer than the delay.
            collect(false).await;
            if tokio::time::timeout(QUIET, FREED.notified()).await.is_err() {
                break;
            }
        }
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
