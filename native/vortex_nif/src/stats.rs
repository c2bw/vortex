//! Process-wide native resource and outcome counters.
//!
//! Live counts are maintained by a `Tracked` field in each resource: it increments on
//! construction and decrements on drop, so a count returns to its baseline only after the
//! BEAM has released the final reference. Array bytes are upstream physical estimates and
//! may double count buffers shared between arrays (for example a slice and its parent).

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use rustler::{Encoder, Env, Term};

#[derive(Clone, Copy)]
pub enum Kind {
    File = 0,
    Array = 1,
    Plan = 2,
    Cursor = 3,
    Writer = 4,
    Storage = 5,
    Job = 6,
    Stage = 7,
}

const KINDS: usize = 8;

mod stat_atoms {
    rustler::atoms! {
        files,
        arrays,
        plans,
        cursors,
        writers,
        storage_clients,
        jobs,
        stages,
        array_bytes,
        reader_bytes,
        pending_cleanup,
        cancellations,
        timeouts,
        busy_rejections,
    }
}

static LIVE: [AtomicI64; KINDS] = [const { AtomicI64::new(0) }; KINDS];
static ARRAY_BYTES: AtomicI64 = AtomicI64::new(0);
static PENDING_CLEANUP: AtomicI64 = AtomicI64::new(0);

pub static CANCELLATIONS: AtomicU64 = AtomicU64::new(0);
pub static TIMEOUTS: AtomicU64 = AtomicU64::new(0);
pub static BUSY_REJECTIONS: AtomicU64 = AtomicU64::new(0);

pub struct Tracked {
    kind: Kind,
    bytes: i64,
}

impl Tracked {
    pub fn new(kind: Kind) -> Self {
        LIVE[kind as usize].fetch_add(1, Ordering::Relaxed);
        Self { kind, bytes: 0 }
    }

    pub fn array(bytes: u64) -> Self {
        let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
        ARRAY_BYTES.fetch_add(bytes, Ordering::Relaxed);
        LIVE[Kind::Array as usize].fetch_add(1, Ordering::Relaxed);
        Self {
            kind: Kind::Array,
            bytes,
        }
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        LIVE[self.kind as usize].fetch_sub(1, Ordering::Relaxed);
        if self.bytes != 0 {
            ARRAY_BYTES.fetch_sub(self.bytes, Ordering::Relaxed);
        }
        let holds_native_data = match self.kind {
            Kind::Job | Kind::Plan => false,
            Kind::Array => self.bytes != 0,
            Kind::File | Kind::Cursor | Kind::Writer | Kind::Storage | Kind::Stage => true,
        };
        if holds_native_data {
            // This runs before the resource drops its data, well within the allocator's delay.
            crate::allocator::freed();
        }
    }
}

/// Counts deferred destructor work, such as a staging file dropped on a blocking thread.
pub struct PendingCleanup;

impl PendingCleanup {
    pub fn start() -> Self {
        PENDING_CLEANUP.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

impl Drop for PendingCleanup {
    fn drop(&mut self) {
        PENDING_CLEANUP.fetch_sub(1, Ordering::Relaxed);
    }
}

#[rustler::nif]
fn runtime_stats(env: Env<'_>) -> Term<'_> {
    let pairs = [
        (
            stat_atoms::files().encode(env),
            LIVE[Kind::File as usize]
                .load(Ordering::Relaxed)
                .encode(env),
        ),
        (
            stat_atoms::arrays().encode(env),
            LIVE[Kind::Array as usize]
                .load(Ordering::Relaxed)
                .encode(env),
        ),
        (
            stat_atoms::plans().encode(env),
            LIVE[Kind::Plan as usize]
                .load(Ordering::Relaxed)
                .encode(env),
        ),
        (
            stat_atoms::cursors().encode(env),
            LIVE[Kind::Cursor as usize]
                .load(Ordering::Relaxed)
                .encode(env),
        ),
        (
            stat_atoms::writers().encode(env),
            LIVE[Kind::Writer as usize]
                .load(Ordering::Relaxed)
                .encode(env),
        ),
        (
            stat_atoms::storage_clients().encode(env),
            LIVE[Kind::Storage as usize]
                .load(Ordering::Relaxed)
                .encode(env),
        ),
        (
            stat_atoms::jobs().encode(env),
            LIVE[Kind::Job as usize].load(Ordering::Relaxed).encode(env),
        ),
        (
            stat_atoms::stages().encode(env),
            LIVE[Kind::Stage as usize]
                .load(Ordering::Relaxed)
                .encode(env),
        ),
        (
            stat_atoms::array_bytes().encode(env),
            ARRAY_BYTES.load(Ordering::Relaxed).encode(env),
        ),
        (
            stat_atoms::reader_bytes().encode(env),
            crate::shared_reads::held_bytes().encode(env),
        ),
        (
            stat_atoms::pending_cleanup().encode(env),
            PENDING_CLEANUP.load(Ordering::Relaxed).encode(env),
        ),
        (
            stat_atoms::cancellations().encode(env),
            (CANCELLATIONS.load(Ordering::Relaxed) as i64).encode(env),
        ),
        (
            stat_atoms::timeouts().encode(env),
            (TIMEOUTS.load(Ordering::Relaxed) as i64).encode(env),
        ),
        (
            stat_atoms::busy_rejections().encode(env),
            (BUSY_REJECTIONS.load(Ordering::Relaxed) as i64).encode(env),
        ),
    ];
    Term::map_from_pairs(env, &pairs).expect("unique keys")
}
