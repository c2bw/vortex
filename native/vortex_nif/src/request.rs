use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures::FutureExt;
use rustler::{Atom, Encoder, Env, LocalPid, Monitor, OwnedEnv, Resource, ResourceArc, Term};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use vortex::session::VortexSession;

use crate::hooks::{self, Fault, Stage};
use crate::{atoms, engine, stats};

const PENDING: u8 = 0;
const CANCELLED: u8 = 1;
const FINISHED: u8 = 2;
/// Runs a computation on data that may be damaged. A panic in a decoder becomes an error, as it
/// does for jobs.
pub fn caught<T>(work: impl FnOnce() -> Result<T, Atom>) -> Result<T, Atom> {
    let started = Instant::now();
    let result =
        std::panic::catch_unwind(AssertUnwindSafe(work)).unwrap_or_else(|_| Err(atoms::internal()));
    crate::allocator::leave_thread(started);
    result
}

/// `caught` for functions whose result or error needs an encoder of its own.
pub fn guarded<'a, T: Encoder, E: Encoder>(
    env: Env<'a>,
    work: impl FnOnce() -> Result<T, E>,
) -> Term<'a> {
    guarded_term(env, || work().encode(env))
}

/// `caught` for functions that build their own reply.
pub fn guarded_term<'a>(env: Env<'a>, work: impl FnOnce() -> Term<'a>) -> Term<'a> {
    let started = Instant::now();
    let term = std::panic::catch_unwind(AssertUnwindSafe(work))
        .unwrap_or_else(|_| Err::<Atom, Atom>(atoms::internal()).encode(env));
    crate::allocator::leave_thread(started);
    term
}

/// Where recent panics happened, until Elixir reports them as telemetry.
static PANICS: Mutex<Vec<String>> = Mutex::new(Vec::new());
const MAX_PANICS: usize = 16;

/// Records panics instead of printing them. Every one is caught and becomes an error, and its
/// message, which may hold values of the data, is dropped. The hook belongs to this library's
/// own copy of the standard library, so it does not touch other NIFs.
fn record_panics() {
    if std::env::var_os("VORTEX_PRINT_PANICS").is_some() {
        return;
    }
    std::panic::set_hook(Box::new(|info| {
        let Some(location) = info.location() else {
            return;
        };
        // Leaves out the folders of the machine that built the library.
        let file = location.file().replace('\\', "/");
        let mut parts: Vec<&str> = file.rsplitn(2, "/src/").collect();
        parts.reverse();
        let package = parts[0].rsplit('/').next().unwrap_or_default();
        let place = match parts.get(1) {
            Some(path) => format!("{package}/src/{path}:{}", location.line()),
            // This crate's own files, whose paths start at its folder.
            None => format!("vortex_nif/{file}:{}", location.line()),
        };
        if let Ok(mut panics) = PANICS.lock()
            && panics.len() < MAX_PANICS
        {
            panics.push(place);
        }
    }));
}

/// Returns the places of the panics since the last call.
#[rustler::nif]
fn take_panics() -> Vec<String> {
    PANICS
        .lock()
        .map(|mut panics| std::mem::take(&mut *panics))
        .unwrap_or_default()
}

/// Tells work that nothing can interrupt from outside when to give up. It asks between steps, so
/// it overruns by one step at most.
pub struct Watch {
    until: Option<Instant>,
    cancelled: Option<Arc<AtomicBool>>,
}

impl Watch {
    /// Gives up `left` milliseconds from now, or never.
    pub fn new(left: Option<u64>) -> Self {
        Self {
            until: left.map(|left| Instant::now() + Duration::from_millis(left)),
            cancelled: None,
        }
    }

    /// `check` at the start of a step, which a test can make last until the deadline.
    pub fn begin(&self, step: Fault) -> Result<(), Atom> {
        if hooks::fault(step) {
            while self.until.is_some() && self.check().is_ok() {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        self.check()
    }

    pub fn check(&self) -> Result<(), Atom> {
        if self
            .cancelled
            .as_ref()
            .is_some_and(|cancelled| cancelled.load(Ordering::Acquire))
        {
            return Err(atoms::cancelled());
        }
        if self.until.is_some_and(|until| Instant::now() >= until) {
            return Err(atoms::timeout());
        }
        Ok(())
    }
}

const CAPACITY: usize = 16;
/// Default cap on worker threads. `:worker_threads` can raise it.
const DEFAULT_MAX_WORKERS: usize = 8;

pub struct Executor {
    pub runtime: Runtime,
    pub session: VortexSession,
    permits: Arc<Semaphore>,
    queue: Queue,
    workers: usize,
}

/// Counts requests waiting for admission and bounds how many may wait.
struct Queue {
    waiting: Arc<AtomicUsize>,
    limit: usize,
}

/// One place in a queue, released when the request is admitted or gives up.
struct Waiting(Arc<AtomicUsize>);

impl Queue {
    fn new(limit: usize) -> Self {
        Self {
            waiting: Arc::new(AtomicUsize::new(0)),
            limit,
        }
    }

    fn len(&self) -> usize {
        self.waiting.load(Ordering::Relaxed)
    }

    fn enter(&self) -> Option<Waiting> {
        self.waiting
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |waiting| {
                (waiting < self.limit).then_some(waiting + 1)
            })
            .ok()
            .map(|_| Waiting(self.waiting.clone()))
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A request's claim on a semaphore: admitted at once, or a place in the queue.
enum Admission {
    Admitted(OwnedSemaphorePermit),
    Queued(Arc<Semaphore>, Waiting),
}

impl Admission {
    fn request(permits: &Arc<Semaphore>, queue: &Queue) -> Option<Self> {
        match permits.clone().try_acquire_owned() {
            Ok(permit) => Some(Self::Admitted(permit)),
            Err(_) => queue
                .enter()
                .map(|place| Self::Queued(permits.clone(), place)),
        }
    }

    /// Waits in arrival order. The semaphore is never closed.
    async fn wait(self) -> Result<OwnedSemaphorePermit, Atom> {
        match self {
            Self::Admitted(permit) => Ok(permit),
            Self::Queued(permits, _place) => {
                permits.acquire_owned().await.map_err(|_| atoms::internal())
            }
        }
    }
}

static EXECUTOR: OnceLock<Executor> = OnceLock::new();
static TRACE_SPANS: OnceLock<bool> = OnceLock::new();

#[inline]
pub fn trace_spans() -> bool {
    *TRACE_SPANS.get_or_init(|| std::env::var_os("VORTEX_TRACE_SPANS").is_some())
}

pub fn executor() -> Result<&'static Executor, Atom> {
    if hooks::fault(Fault::ExecutorUnavailable) {
        return Err(atoms::internal());
    }
    EXECUTOR.get().ok_or_else(atoms::internal)
}

/// Effective CPU parallelism available to this process, respecting both OS CPU affinity
/// (`available_parallelism`) and Linux cgroup v2/v1 CPU quotas when configured.
fn available_cpus() -> usize {
    let affinity = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(2);
    let quota = cgroup_cpu_quota();
    quota.map_or(affinity, |q| affinity.min(q)).max(1)
}

fn cgroup_cpu_quota() -> Option<usize> {
    if let Ok(text) = std::fs::read_to_string("/sys/fs/cgroup/cpu.max") {
        let mut parts = text.split_whitespace();
        let max_str = parts.next()?;
        let period_str = parts.next()?;
        if max_str != "max" {
            let max_us: u64 = max_str.parse().ok()?;
            let period_us: u64 = period_str.parse().ok()?;
            if let Some(cpus) = max_us.checked_div(period_us) {
                return Some(cpus.max(1) as usize);
            }
        }
    }
    if let (Ok(q_str), Ok(p_str)) = (
        std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"),
        std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_period_us"),
    ) {
        let quota: i64 = q_str.trim().parse().ok()?;
        let period: i64 = p_str.trim().parse().ok()?;
        if quota > 0
            && period > 0
            && let Some(cpus) = quota.checked_div(period)
        {
            return Some(cpus.max(1) as usize);
        }
    }
    None
}

/// Uses half of the CPUs, at least two on hosts with three or more, and always leaves one CPU
/// uncontended for BEAM schedulers on small hosts (for example 2-vCPU CI runners).
fn default_workers(cpus: usize) -> usize {
    (cpus / 2)
        .clamp(2, DEFAULT_MAX_WORKERS)
        .min(cpus.saturating_sub(1))
        .max(1)
}

/// `info` is `{worker_threads | nil, max_queued_jobs}`, validated by `Vortex.RuntimeConfig`.
pub fn load(_env: Env, info: rustler::Term) -> bool {
    record_panics();
    let Ok((workers, max_queued)) = info.decode::<(Option<usize>, usize)>() else {
        return false;
    };
    let workers = workers.unwrap_or_else(|| default_workers(available_cpus()));
    let blocking_threads = available_cpus().clamp(4, 32);
    let Ok(runtime) = Builder::new_multi_thread()
        .worker_threads(workers)
        .max_blocking_threads(blocking_threads)
        .thread_keep_alive(crate::allocator::HELPER_IDLE)
        .enable_all()
        .build()
    else {
        return false;
    };

    let session = {
        let _entered = runtime.enter();
        engine::session()
    };
    runtime.spawn(crate::allocator::release_when_idle(workers));

    EXECUTOR
        .set(Executor {
            runtime,
            session,
            permits: Arc::new(Semaphore::new(CAPACITY)),
            queue: Queue::new(max_queued),
            workers,
        })
        .is_ok()
}

pub struct Job {
    state: AtomicU8,
    cancelled_flag: Arc<AtomicBool>,
    cancelled: Notify,
    _tracked: stats::Tracked,
}

impl Job {
    pub fn cancel(&self) {
        if self
            .state
            .compare_exchange(PENDING, CANCELLED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.cancelled_flag.store(true, Ordering::Release);
            stats::CANCELLATIONS.fetch_add(1, Ordering::Relaxed);
            self.cancelled.notify_one();
        }
    }
}

#[rustler::resource_impl]
impl Resource for Job {
    const IMPLEMENTS_DOWN: bool = true;

    fn down(&self, _env: Env, _pid: LocalPid, _monitor: Monitor) {
        self.cancel();
    }
}

pub fn submit<T, F>(
    env: Env,
    owner: LocalPid,
    timeout_ms: u64,
    operation: F,
) -> Result<ResourceArc<Job>, Atom>
where
    T: Encoder + Send + 'static,
    F: Future<Output = Result<T, Atom>> + Send + 'static,
{
    submit_with(env, owner, timeout_ms, || operation)
}

pub fn submit_with<T, F>(
    env: Env,
    owner: LocalPid,
    timeout_ms: u64,
    prepare: impl FnOnce() -> F,
) -> Result<ResourceArc<Job>, Atom>
where
    T: Encoder + Send + 'static,
    F: Future<Output = Result<T, Atom>> + Send + 'static,
{
    submit_operation(env, owner, timeout_ms, None, prepare)
}

pub fn submit_cancellable<T, F>(
    env: Env,
    owner: LocalPid,
    timeout_ms: u64,
    operation: impl FnOnce(Arc<AtomicBool>) -> F,
) -> Result<ResourceArc<Job>, Atom>
where
    T: Encoder + Send + 'static,
    F: Future<Output = Result<T, Atom>> + Send + 'static,
{
    let cancelled = Arc::new(AtomicBool::new(false));
    submit_operation_with_cancel(env, owner, timeout_ms, None, cancelled.clone(), || {
        operation(cancelled)
    })
}

/// Submits work that has long steps between its awaits, and checks its deadline itself.
pub fn submit_watched<T, F>(
    env: Env,
    owner: LocalPid,
    timeout_ms: u64,
    operation: impl FnOnce(Watch) -> F,
) -> Result<ResourceArc<Job>, Atom>
where
    T: Encoder + Send + 'static,
    F: Future<Output = Result<T, Atom>> + Send + 'static,
{
    submit_cancellable(env, owner, timeout_ms, |cancelled| {
        operation(Watch {
            cancelled: Some(cancelled),
            ..Watch::new(Some(timeout_ms))
        })
    })
}

pub fn submit_publication<T, F>(
    env: Env,
    owner: LocalPid,
    timeout_ms: u64,
    operation: impl FnOnce(Arc<AtomicBool>) -> F,
) -> Result<ResourceArc<Job>, Atom>
where
    T: Encoder + Send + 'static,
    F: Future<Output = Result<T, Atom>> + Send + 'static,
{
    let publishing = Arc::new(AtomicBool::new(false));
    submit_operation(env, owner, timeout_ms, Some(publishing.clone()), || {
        operation(publishing)
    })
}

fn submit_operation<T, F>(
    env: Env,
    owner: LocalPid,
    timeout_ms: u64,
    publishing: Option<Arc<AtomicBool>>,
    prepare: impl FnOnce() -> F,
) -> Result<ResourceArc<Job>, Atom>
where
    T: Encoder + Send + 'static,
    F: Future<Output = Result<T, Atom>> + Send + 'static,
{
    submit_operation_with_cancel(
        env,
        owner,
        timeout_ms,
        publishing,
        Arc::new(AtomicBool::new(false)),
        prepare,
    )
}

fn submit_operation_with_cancel<T, F>(
    env: Env,
    owner: LocalPid,
    timeout_ms: u64,
    publishing: Option<Arc<AtomicBool>>,
    cancelled_flag: Arc<AtomicBool>,
    prepare: impl FnOnce() -> F,
) -> Result<ResourceArc<Job>, Atom>
where
    T: Encoder + Send + 'static,
    F: Future<Output = Result<T, Atom>> + Send + 'static,
{
    let executor = executor()?;
    let admission = Admission::request(&executor.permits, &executor.queue).ok_or_else(|| {
        stats::BUSY_REJECTIONS.fetch_add(1, Ordering::Relaxed);
        atoms::busy()
    })?;
    let reply = env.pid();
    let job = ResourceArc::new(Job {
        _tracked: stats::Tracked::new(stats::Kind::Job),
        state: AtomicU8::new(PENDING),
        cancelled_flag,
        cancelled: Notify::new(),
    });
    let owner_monitor = job
        .monitor(Some(env), &owner)
        .ok_or_else(atoms::cancelled)?;
    let task_job = job.clone();
    let operation = prepare();
    let operation = async move {
        hooks::barrier(Stage::FirstPoll).await;
        if hooks::fault(Fault::TaskPanic) {
            panic!("injected native task panic");
        }
        operation.await
    };

    let submitted_at = if trace_spans() {
        Some(std::time::Instant::now())
    } else {
        None
    };

    executor.runtime.spawn(async move {
        let poll_start = submitted_at.map(|t| (t, t.elapsed().as_micros()));
        // Holds the admission until the operation is dropped. The operation is not polled
        // before that, so a request that leaves the queue early has had no effect.
        let mut permit = None;
        let work = async {
            permit = Some(admission.wait().await?);
            AssertUnwindSafe(operation)
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err(atoms::internal()))
        };
        let result = tokio::select! {
            biased;
            _ = task_job.cancelled.notified() => Err(atoms::cancelled()),
            _ = tokio::time::sleep(Duration::from_millis(timeout_ms)) => Err(atoms::timeout()),
            result = work => result,
        };
        let expired = result.as_ref().is_err_and(|code| *code == atoms::timeout());
        let result = if expired && permit.is_none() {
            stats::BUSY_REJECTIONS.fetch_add(1, Ordering::Relaxed);
            Err(atoms::queue_expired())
        } else {
            if expired {
                stats::TIMEOUTS.fetch_add(1, Ordering::Relaxed);
            }
            result
        };
        let op_done_us = poll_start.map(|(t, q)| (t, q, t.elapsed().as_micros()));
        hooks::barrier(Stage::Delivery).await;

        // Release admission after dropping the operation and before notifying the caller.
        let result = if task_job.state.swap(FINISHED, Ordering::AcqRel) == CANCELLED {
            Err(atoms::cancelled())
        } else {
            result
        };
        let result = result.map_err(|code| {
            if (code == atoms::timeout() || code == atoms::cancelled() || code == atoms::internal())
                && publishing.is_some_and(|phase| phase.load(Ordering::Acquire))
            {
                atoms::commit_unknown()
            } else {
                code
            }
        });
        task_job.demonitor(None, &owner_monitor);
        drop(permit);

        let _ =
            OwnedEnv::new().send_and_clear(&reply, |_| (atoms::vortex_reply(), task_job, result));
        if let Some((t, q_us, op_us)) = op_done_us {
            let total_us = t.elapsed().as_micros();
            eprintln!(
                "[vortex_span] queue_us={q_us} op_us={} send_us={} total_us={total_us}",
                op_us.saturating_sub(q_us),
                total_us.saturating_sub(op_us),
            );
        }
        hooks::barrier(Stage::Teardown).await;
    });
    Ok(job)
}

#[rustler::nif]
fn job_cancel(job: ResourceArc<Job>) -> Atom {
    job.cancel();
    atoms::ok()
}

#[rustler::nif]
fn active_jobs() -> Result<usize, Atom> {
    Ok(CAPACITY - executor()?.permits.available_permits())
}

/// Returns `{queued_jobs, max_queued_jobs, worker_threads}`.
#[rustler::nif]
fn runtime_limits() -> Result<(usize, usize, usize), Atom> {
    let executor = executor()?;
    Ok((executor.queue.len(), executor.queue.limit, executor.workers))
}

/// Admission control for one `Vortex.Session`, beneath the process-wide cap.
struct Limiter {
    permits: Arc<Semaphore>,
    capacity: usize,
    queue: Queue,
}

#[rustler::resource_impl]
impl Resource for Limiter {}

/// An admitted session request. Released explicitly, or when the BEAM drops the reference.
struct Permit(Mutex<Option<OwnedSemaphorePermit>>);

#[rustler::resource_impl]
impl Resource for Permit {}

impl Permit {
    fn new(permit: OwnedSemaphorePermit) -> ResourceArc<Self> {
        ResourceArc::new(Self(Mutex::new(Some(permit))))
    }
}

#[rustler::nif]
fn limiter_new(capacity: usize, max_queued: usize) -> ResourceArc<Limiter> {
    ResourceArc::new(Limiter {
        permits: Arc::new(Semaphore::new(capacity)),
        capacity,
        queue: Queue::new(max_queued),
    })
}

/// Returns `{active, queued}`.
#[rustler::nif]
fn limiter_stats(limiter: ResourceArc<Limiter>) -> (usize, usize) {
    (
        limiter
            .capacity
            .saturating_sub(limiter.permits.available_permits()),
        limiter.queue.len(),
    )
}

/// Returns `{:permit, permit}` when the session has room. Otherwise the caller waits for
/// `{:vortex_reply, limiter, {:ok, permit} | {:error, code}}`.
#[rustler::nif]
fn limiter_acquire(
    env: Env,
    limiter: ResourceArc<Limiter>,
    owner: LocalPid,
    timeout: u64,
) -> Result<(Atom, Option<ResourceArc<Permit>>), Atom> {
    let executor = executor()?;
    let admission = Admission::request(&limiter.permits, &limiter.queue).ok_or_else(atoms::busy)?;
    if let Admission::Admitted(permit) = admission {
        return Ok((atoms::permit(), Some(Permit::new(permit))));
    }
    // Watches the caller, whose request must leave the queue when it exits.
    let job = ResourceArc::new(Job {
        _tracked: stats::Tracked::new(stats::Kind::Job),
        state: AtomicU8::new(PENDING),
        cancelled_flag: Arc::new(AtomicBool::new(false)),
        cancelled: Notify::new(),
    });
    let monitor = job
        .monitor(Some(env), &owner)
        .ok_or_else(atoms::cancelled)?;
    let reply = env.pid();
    executor.runtime.spawn(async move {
        let result = tokio::select! {
            biased;
            _ = job.cancelled.notified() => Err(atoms::cancelled()),
            _ = tokio::time::sleep(Duration::from_millis(timeout)) => Err(atoms::queue_expired()),
            permit = admission.wait() => permit.map(Permit::new),
        };
        job.state.store(FINISHED, Ordering::Release);
        job.demonitor(None, &monitor);
        let _ =
            OwnedEnv::new().send_and_clear(&reply, |_| (atoms::vortex_reply(), limiter, result));
    });
    Ok((atoms::queued(), None))
}

#[rustler::nif]
fn permit_release(permit: ResourceArc<Permit>) -> Atom {
    if let Ok(mut permit) = permit.0.lock() {
        permit.take();
    }
    atoms::ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_workers_leave_a_cpu_for_schedulers() {
        let expected = [(1, 1), (2, 1), (3, 2), (4, 2), (8, 4), (16, 8), (64, 8)];
        for (cpus, workers) in expected {
            assert_eq!(default_workers(cpus), workers, "{cpus} CPUs");
        }
    }

    #[test]
    fn queue_is_bounded_and_releases_places() {
        let queue = Queue::new(1);
        let place = queue.enter();
        assert!(place.is_some());
        assert!(queue.enter().is_none());
        drop(place);
        assert_eq!(queue.len(), 0);
        assert!(Queue::new(0).enter().is_none());
    }
}
