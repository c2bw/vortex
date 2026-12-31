//! Internal deterministic barriers for lifecycle race tests.
//!
//! A test arms one stage with an observer process. The next native operation that reaches
//! that stage takes the arming, sends `{:vortex_barrier, stage, gate}` to the observer and
//! parks until the test releases the gate. Unarmed stages cost one atomic load.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex};

use futures::future::BoxFuture;
use rustler::{Atom, LocalPid, OwnedEnv, Resource, ResourceArc};
use tokio::sync::Notify;

use crate::atoms;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    FirstPoll,
    Delivery,
    Teardown,
    Publication,
}

impl Stage {
    fn atom(self) -> Atom {
        match self {
            Self::FirstPoll => atoms::first_poll(),
            Self::Delivery => atoms::delivery(),
            Self::Teardown => atoms::teardown(),
            Self::Publication => atoms::publication(),
        }
    }

    fn decode(atom: Atom) -> Option<Self> {
        [
            Self::FirstPoll,
            Self::Delivery,
            Self::Teardown,
            Self::Publication,
        ]
        .into_iter()
        .find(|stage| stage.atom() == atom)
    }
}

static ANY_ARMED: AtomicBool = AtomicBool::new(false);
static ARMED: Mutex<Vec<(Stage, LocalPid)>> = Mutex::new(Vec::new());

pub struct Gate {
    open: Mutex<bool>,
    condvar: Condvar,
    notify: Notify,
}

#[rustler::resource_impl]
impl Resource for Gate {}

impl Gate {
    fn release(&self) {
        if let Ok(mut open) = self.open.lock() {
            *open = true;
        }
        self.condvar.notify_all();
        self.notify.notify_waiters();
    }

    fn is_open(&self) -> bool {
        self.open.lock().map(|open| *open).unwrap_or(true)
    }
}

/// Fast check for whether any test barrier is currently armed.
#[inline]
pub fn is_armed() -> bool {
    ANY_ARMED.load(Ordering::Acquire)
}

#[cold]
#[inline(never)]
fn take(stage: Stage) -> Option<ResourceArc<Gate>> {
    if !ANY_ARMED.load(Ordering::Acquire) {
        return None;
    }
    let mut armed = ARMED.lock().ok()?;
    let position = armed.iter().position(|(armed, _)| *armed == stage)?;
    let (_, observer) = armed.remove(position);
    ANY_ARMED.store(!armed.is_empty(), Ordering::Release);
    drop(armed);
    let gate = ResourceArc::new(Gate {
        open: Mutex::new(false),
        condvar: Condvar::new(),
        notify: Notify::new(),
    });
    let message_gate = gate.clone();
    let _ = OwnedEnv::new().send_and_clear(&observer, |_| {
        (atoms::vortex_barrier(), stage.atom(), message_gate)
    });
    Some(gate)
}

/// Parks an async task at `stage` when a test armed it.
/// Returns a boxed future so caller state machines remain compact when no barrier is armed.
#[cold]
#[inline(never)]
pub fn barrier(stage: Stage) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let Some(gate) = take(stage) else { return };
        loop {
            let notified = gate.notify.notified();
            if gate.is_open() {
                return;
            }
            notified.await;
        }
    })
}

/// Parks a blocking thread at `stage` when a test armed it.
pub fn barrier_blocking(stage: Stage) {
    let Some(gate) = take(stage) else { return };
    let Ok(mut open) = gate.open.lock() else {
        return;
    };
    while !*open {
        match gate.condvar.wait(open) {
            Ok(next) => open = next,
            Err(_) => return,
        }
    }
}

#[rustler::nif]
fn test_barrier_arm(stage: Atom, observer: LocalPid) -> Result<Atom, Atom> {
    let stage = Stage::decode(stage).ok_or_else(atoms::unsupported_operation)?;
    let mut armed = ARMED.lock().map_err(|_| atoms::internal())?;
    armed.push((stage, observer));
    ANY_ARMED.store(true, Ordering::Release);
    Ok(atoms::ok())
}

#[rustler::nif]
fn test_barrier_release(gate: ResourceArc<Gate>) -> Atom {
    gate.release();
    atoms::ok()
}

#[rustler::nif]
fn test_barrier_reset() -> Result<Atom, Atom> {
    ARMED.lock().map_err(|_| atoms::internal())?.clear();
    ANY_ARMED.store(false, Ordering::Release);
    Ok(atoms::ok())
}

/// Where a test can inject one failure: an I/O error of a writer, or a step that takes all the
/// time it has. `SmallTop` is none: it makes one `top/4` of a file treat it like a larger one.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    Append,
    Footer,
    Close,
    FileSync,
    Publish,
    DirSync,
    StageFull,
    TaskPanic,
    ExecutorUnavailable,
    SlowBatch,
    SlowMerge,
    SlowFinish,
    SlowSort,
    SmallTop,
}

impl Fault {
    fn decode(atom: Atom) -> Option<Self> {
        [
            (atoms::append(), Self::Append),
            (atoms::footer(), Self::Footer),
            (atoms::close(), Self::Close),
            (atoms::file_sync(), Self::FileSync),
            (atoms::publish(), Self::Publish),
            (atoms::dir_sync(), Self::DirSync),
            (atoms::stage_full(), Self::StageFull),
            (atoms::task_panic(), Self::TaskPanic),
            (atoms::executor_unavailable(), Self::ExecutorUnavailable),
            (atoms::slow_batch(), Self::SlowBatch),
            (atoms::slow_merge(), Self::SlowMerge),
            (atoms::slow_finish(), Self::SlowFinish),
            (atoms::slow_sort(), Self::SlowSort),
            (atoms::small_top(), Self::SmallTop),
        ]
        .into_iter()
        .find_map(|(name, fault)| (name == atom).then_some(fault))
    }
}

static ANY_FAULT: AtomicBool = AtomicBool::new(false);
static FAULTS: Mutex<Vec<Fault>> = Mutex::new(Vec::new());

/// Returns true once for each armed occurrence of `fault`.
pub fn fault(fault: Fault) -> bool {
    if !ANY_FAULT.load(Ordering::Acquire) {
        return false;
    }
    let Ok(mut faults) = FAULTS.lock() else {
        return false;
    };
    let Some(position) = faults.iter().position(|armed| *armed == fault) else {
        return false;
    };
    faults.remove(position);
    ANY_FAULT.store(!faults.is_empty(), Ordering::Release);
    true
}

#[rustler::nif]
fn test_fault_arm(fault: Atom) -> Result<Atom, Atom> {
    let fault = Fault::decode(fault).ok_or_else(atoms::unsupported_operation)?;
    FAULTS.lock().map_err(|_| atoms::internal())?.push(fault);
    ANY_FAULT.store(true, Ordering::Release);
    Ok(atoms::ok())
}

#[rustler::nif]
fn test_fault_reset() -> Result<Atom, Atom> {
    FAULTS.lock().map_err(|_| atoms::internal())?.clear();
    ANY_FAULT.store(false, Ordering::Release);
    Ok(atoms::ok())
}
