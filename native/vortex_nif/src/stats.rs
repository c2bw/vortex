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
const NAMES: [&str; KINDS] = [
    "files",
    "arrays",
    "plans",
    "cursors",
    "writers",
    "storage_clients",
    "jobs",
    "stages",
];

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
        // This runs before the resource drops its data, well within the allocator's delay.
        crate::allocator::freed();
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
    let mut pairs: Vec<(Term, Term)> = NAMES
        .iter()
        .zip(LIVE.iter())
        .map(|(name, value)| {
            (
                rustler::types::atom::Atom::from_str(env, name)
                    .expect("static atom")
                    .encode(env),
                value.load(Ordering::Relaxed).encode(env),
            )
        })
        .collect();
    let extra: [(&str, i64); 5] = [
        ("array_bytes", ARRAY_BYTES.load(Ordering::Relaxed)),
        ("pending_cleanup", PENDING_CLEANUP.load(Ordering::Relaxed)),
        (
            "cancellations",
            CANCELLATIONS.load(Ordering::Relaxed) as i64,
        ),
        ("timeouts", TIMEOUTS.load(Ordering::Relaxed) as i64),
        (
            "busy_rejections",
            BUSY_REJECTIONS.load(Ordering::Relaxed) as i64,
        ),
    ];
    for (name, value) in extra {
        pairs.push((
            rustler::types::atom::Atom::from_str(env, name)
                .expect("static atom")
                .encode(env),
            value.encode(env),
        ));
    }
    Term::map_from_pairs(env, &pairs).expect("unique keys")
}
