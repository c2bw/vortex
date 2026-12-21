//! The allocator of the native library, separate from the one the BEAM uses.
//!
//! The BEAM tunes the system allocator to give large free blocks back to the OS at once, so
//! every scan would fault its buffers in again. mimalloc keeps them for a second, but returns
//! them only when a later allocation prompts it to. `release_when_idle` is that prompt when no
//! later allocation comes.

use std::time::Duration;

use tokio::sync::Notify;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

unsafe extern "C" {
    /// Part of mimalloc's public API, which the `mimalloc` crate links but does not expose.
    fn mi_collect(force: bool);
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
/// runs at most once per `IDLE` under load. Once it is quiet, it returns all that it can.
pub async fn release_when_idle() {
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
        collect(true).await;
    }
}

async fn collect(force: bool) {
    // Unmapping hundreds of megabytes takes milliseconds.
    // SAFETY: `mi_collect` has no preconditions.
    let _ = tokio::task::spawn_blocking(move || unsafe { mi_collect(force) }).await;
}
