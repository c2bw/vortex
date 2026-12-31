use std::future::Future;
use std::ops::Deref;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures::FutureExt;
use rustler::sys::{ErlNifEnv, enif_alloc_env, enif_free_env, enif_send};
use rustler::{
    Atom, Decoder, Encoder, Env, LocalPid, Monitor, NifResult, Resource, ResourceArc, Term,
};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, SemaphorePermit};
use vortex::session::VortexSession;

use crate::hooks::{self, Fault, Stage};
use crate::{atoms, engine, stats};

const PENDING: u8 = 0;
const CANCELLED: u8 = 1;
const FINISHED: u8 = 2;
const ABANDONED: u8 = 3;

struct RawEnv(*mut ErlNifEnv);

impl Drop for RawEnv {
    fn drop(&mut self) {
        // SAFETY: `self.0` was allocated by `enif_alloc_env` and has not been freed yet.
        unsafe { enif_free_env(self.0) };
    }
}

/// Sends `message` to `recipient` from a non-BEAM worker thread without `OwnedEnv`'s
/// two `Arc` allocations and redundant `enif_clear_env`.
fn send_reply<T: Encoder>(recipient: &LocalPid, message: T) {
    // SAFETY: `enif_alloc_env` may be called from any thread.
    let c_env = unsafe { enif_alloc_env() };
    if c_env.is_null() {
        return;
    }
    let raw = RawEnv(c_env);
    let marker = ();
    // SAFETY: `raw.0` is a fresh process-independent environment valid until `raw` drops,
    // and `&marker` provides a unique lifetime for `env`.
    let env = unsafe { Env::new(&marker, raw.0) };
    let msg = message.encode(env).as_c_arg();
    // SAFETY: Called from a non-BEAM Tokio worker thread; `raw.0` holds `msg`.
    unsafe {
        enif_send(ptr::null_mut(), recipient.as_c_arg(), raw.0, msg);
    }
    drop(raw);
}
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
    cancelled: Option<CancelFlag>,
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

/// The process whose exit cancels a request: a pid, or `{pid, :extra}` for a request that only
/// makes an operation faster, whose places are not counted. See `StaticPlaces`.
pub struct Owner {
    pub pid: LocalPid,
    extra: bool,
}

impl From<LocalPid> for Owner {
    fn from(pid: LocalPid) -> Self {
        Self { pid, extra: false }
    }
}

impl<'a> Decoder<'a> for Owner {
    fn decode(term: Term<'a>) -> NifResult<Self> {
        if let Ok(pid) = term.decode::<LocalPid>() {
            return Ok(pid.into());
        }
        let (pid, extra): (LocalPid, Atom) = term.decode()?;
        if extra != atoms::extra() {
            return Err(rustler::Error::BadArg);
        }
        Ok(Self { pid, extra: true })
    }
}

const CAPACITY: usize = 16;
/// Default cap on worker threads. `:worker_threads` can raise it.
const DEFAULT_MAX_WORKERS: usize = 8;

pub struct Executor {
    pub runtime: Runtime,
    pub session: VortexSession,
    permits: Semaphore,
    places: StaticPlaces,
    workers: usize,
}

/// Bounds the requests that run or wait, for the `'static` process executor (no `Arc` refcount
/// traffic). Only the running ones hold a permit of the semaphore.
///
/// A permit that is given back goes to the first waiting request at once, but the task of that
/// request runs a little later. If it gave up a place in a queue only then, a request in between
/// would find the queue full and be turned away without need. So each request has one place from
/// its start to its end, and the number of waiting ones follows from the permits in use.
///
/// Extra requests are counted apart, without a bound: while they run, others may have to wait for
/// a permit, but none is turned away because of them. An operation has only a few at a time.
struct StaticPlaces {
    taken: AtomicUsize,
    extra: AtomicUsize,
    most: usize,
}

struct StaticPlace(&'static AtomicUsize);

fn take_place(taken: &AtomicUsize, most: usize) -> bool {
    taken
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |taken| {
            (taken < most).then_some(taken + 1)
        })
        .is_ok()
}

impl StaticPlaces {
    fn take(&'static self, extra: bool) -> Option<StaticPlace> {
        if extra {
            self.extra.fetch_add(1, Ordering::AcqRel);
            return Some(StaticPlace(&self.extra));
        }
        take_place(&self.taken, self.most).then_some(StaticPlace(&self.taken))
    }

    fn all(&self) -> usize {
        self.taken.load(Ordering::Relaxed) + self.extra.load(Ordering::Relaxed)
    }
}

impl Drop for StaticPlace {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Gives back the permit first, as fields are dropped in order.
struct StaticAdmitted {
    _permit: SemaphorePermit<'static>,
    _place: StaticPlace,
}

/// Admission claim on the `'static` process executor.
enum StaticAdmission {
    Admitted(StaticAdmitted),
    Queued(&'static Semaphore, StaticPlace),
}

impl StaticAdmission {
    fn request(executor: &'static Executor, extra: bool) -> Option<Self> {
        let _place = executor.places.take(extra)?;
        Some(match executor.permits.try_acquire() {
            Ok(_permit) => Self::Admitted(StaticAdmitted { _permit, _place }),
            Err(_) => Self::Queued(&executor.permits, _place),
        })
    }

    async fn wait(self) -> Result<StaticAdmitted, Atom> {
        match self {
            Self::Admitted(admitted) => Ok(admitted),
            Self::Queued(permits, _place) => {
                let _permit = permits.acquire().await.map_err(|_| atoms::internal())?;
                Ok(StaticAdmitted { _permit, _place })
            }
        }
    }
}

/// Bounds the requests that run or wait, for a per-session `Limiter`. See `StaticPlaces`.
struct Places {
    taken: Arc<AtomicUsize>,
    extra: Arc<AtomicUsize>,
    most: usize,
}

struct Place(Arc<AtomicUsize>);

impl Places {
    fn new(most: usize) -> Self {
        Self {
            taken: Arc::default(),
            extra: Arc::default(),
            most,
        }
    }

    fn take(&self, extra: bool) -> Option<Place> {
        if extra {
            self.extra.fetch_add(1, Ordering::AcqRel);
            return Some(Place(self.extra.clone()));
        }
        take_place(&self.taken, self.most).then(|| Place(self.taken.clone()))
    }

    fn all(&self) -> usize {
        self.taken.load(Ordering::Relaxed) + self.extra.load(Ordering::Relaxed)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Gives back the permit first, as fields are dropped in order.
struct Admitted {
    _permit: OwnedSemaphorePermit,
    _place: Place,
}

/// A request's claim on a semaphore: admitted at once, or waiting.
enum Admission {
    Admitted(Admitted),
    Queued(Arc<Semaphore>, Place),
}

impl Admission {
    fn request(permits: &Arc<Semaphore>, places: &Places, extra: bool) -> Option<Self> {
        let _place = places.take(extra)?;
        Some(match permits.clone().try_acquire_owned() {
            Ok(_permit) => Self::Admitted(Admitted { _permit, _place }),
            Err(_) => Self::Queued(permits.clone(), _place),
        })
    }

    /// Waits in arrival order. The semaphore is never closed.
    async fn wait(self) -> Result<Admitted, Atom> {
        match self {
            Self::Admitted(admitted) => Ok(admitted),
            Self::Queued(permits, _place) => {
                let _permit = permits
                    .acquire_owned()
                    .await
                    .map_err(|_| atoms::internal())?;
                Ok(Admitted { _permit, _place })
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

/// The threads that one call may keep busy.
pub fn workers() -> usize {
    EXECUTOR.get().map_or(1, |executor| executor.workers)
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
            permits: Semaphore::new(CAPACITY),
            places: StaticPlaces {
                taken: AtomicUsize::new(0),
                extra: AtomicUsize::new(0),
                most: CAPACITY + max_queued,
            },
            workers,
        })
        .is_ok()
}

pub struct Job {
    state: AtomicU8,
    cancelled_flag: AtomicBool,
    cancelled: Notify,
    _tracked: stats::Tracked,
}

/// Lightweight handle to a `Job`'s inline cancellation flag (no separate `Arc<AtomicBool>` alloc).
#[derive(Clone)]
pub struct CancelFlag(ResourceArc<Job>);

impl Deref for CancelFlag {
    type Target = AtomicBool;

    #[inline]
    fn deref(&self) -> &AtomicBool {
        &self.0.cancelled_flag
    }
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

    /// Transitions `PENDING | CANCELLED -> ABANDONED` so the worker skips sending a reply.
    /// Returns `true` if the reply is suppressed, or `false` if already `FINISHED` (reply sent).
    pub fn abandon(&self) -> bool {
        let mut current = self.state.load(Ordering::Acquire);
        loop {
            match current {
                PENDING | CANCELLED => {
                    match self.state.compare_exchange_weak(
                        current,
                        ABANDONED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            self.cancelled_flag.store(true, Ordering::Release);
                            if current == PENDING {
                                stats::CANCELLATIONS.fetch_add(1, Ordering::Relaxed);
                            }
                            self.cancelled.notify_one();
                            self.cancelled.notify_waiters();
                            return true;
                        }
                        Err(actual) => current = actual,
                    }
                }
                ABANDONED => return true,
                _ => return false,
            }
        }
    }
}

/// Polls `work` once before allocating/registering a Tokio `Sleep` timer and `Notify` waiter.
/// Fast operations that complete on their first poll pay zero timer-wheel and waiter overhead.
struct TimedWork<'a, F> {
    work: F,
    job: &'a Job,
    timeout_ms: u64,
    sleep: Option<tokio::time::Sleep>,
    notified: Option<tokio::sync::futures::Notified<'a>>,
}

impl<'a, T, F> Future for TimedWork<'a, F>
where
    F: Future<Output = Result<T, Atom>>,
{
    type Output = Result<T, Atom>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `work`, `sleep`, and `notified` are structurally pinned; once pinned, none of
        // them are moved out of `self` (`Option::insert` is only called when `is_none()`).
        let this = unsafe { self.get_unchecked_mut() };

        if this.job.state.load(Ordering::Acquire) != PENDING {
            return Poll::Ready(Err(atoms::cancelled()));
        }
        if this.timeout_ms == 0 {
            return Poll::Ready(Err(atoms::timeout()));
        }

        if let Some(notified) = this.notified.as_mut() {
            // SAFETY: `notified` is structurally pinned inside `self`.
            let notified = unsafe { Pin::new_unchecked(notified) };
            if notified.poll(cx).is_ready() {
                return Poll::Ready(Err(atoms::cancelled()));
            }
        }
        if let Some(sleep) = this.sleep.as_mut() {
            // SAFETY: `sleep` is structurally pinned inside `self`.
            let sleep = unsafe { Pin::new_unchecked(sleep) };
            if sleep.poll(cx).is_ready() {
                return Poll::Ready(Err(atoms::timeout()));
            }
        }

        // SAFETY: `work` is structurally pinned inside `self`.
        let work = unsafe { Pin::new_unchecked(&mut this.work) };
        if let Poll::Ready(result) = work.poll(cx) {
            return Poll::Ready(result);
        }

        if this.notified.is_none() {
            let notified = this.notified.insert(this.job.cancelled.notified());
            // SAFETY: `notified` is structurally pinned inside `self` from this point on.
            let notified = unsafe { Pin::new_unchecked(notified) };
            if notified.poll(cx).is_ready() {
                return Poll::Ready(Err(atoms::cancelled()));
            }
            if this.job.state.load(Ordering::Acquire) != PENDING {
                return Poll::Ready(Err(atoms::cancelled()));
            }
        }
        if this.sleep.is_none() {
            let sleep = this
                .sleep
                .insert(tokio::time::sleep(Duration::from_millis(this.timeout_ms)));
            // SAFETY: `sleep` is structurally pinned inside `self` from this point on.
            let sleep = unsafe { Pin::new_unchecked(sleep) };
            if sleep.poll(cx).is_ready() {
                return Poll::Ready(Err(atoms::timeout()));
            }
        }

        Poll::Pending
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
    owner: impl Into<Owner>,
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
    owner: impl Into<Owner>,
    timeout_ms: u64,
    prepare: impl FnOnce() -> F,
) -> Result<ResourceArc<Job>, Atom>
where
    T: Encoder + Send + 'static,
    F: Future<Output = Result<T, Atom>> + Send + 'static,
{
    submit_operation(env, owner, timeout_ms, None, |_| prepare())
}

pub fn submit_cancellable<T, F>(
    env: Env,
    owner: impl Into<Owner>,
    timeout_ms: u64,
    operation: impl FnOnce(CancelFlag) -> F,
) -> Result<ResourceArc<Job>, Atom>
where
    T: Encoder + Send + 'static,
    F: Future<Output = Result<T, Atom>> + Send + 'static,
{
    submit_operation(env, owner, timeout_ms, None, |job| {
        operation(CancelFlag(job.clone()))
    })
}

/// Submits work that has long steps between its awaits, and checks its deadline itself.
pub fn submit_watched<T, F>(
    env: Env,
    owner: impl Into<Owner>,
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
    owner: impl Into<Owner>,
    timeout_ms: u64,
    operation: impl FnOnce(Arc<AtomicBool>) -> F,
) -> Result<ResourceArc<Job>, Atom>
where
    T: Encoder + Send + 'static,
    F: Future<Output = Result<T, Atom>> + Send + 'static,
{
    let publishing = Arc::new(AtomicBool::new(false));
    submit_operation(env, owner, timeout_ms, Some(publishing.clone()), |_| {
        operation(publishing)
    })
}

fn submit_operation<T, F>(
    env: Env,
    owner: impl Into<Owner>,
    timeout_ms: u64,
    publishing: Option<Arc<AtomicBool>>,
    prepare: impl FnOnce(&ResourceArc<Job>) -> F,
) -> Result<ResourceArc<Job>, Atom>
where
    T: Encoder + Send + 'static,
    F: Future<Output = Result<T, Atom>> + Send + 'static,
{
    let executor = executor()?;
    let owner = owner.into();
    let admission = StaticAdmission::request(executor, owner.extra).ok_or_else(|| {
        stats::BUSY_REJECTIONS.fetch_add(1, Ordering::Relaxed);
        atoms::busy()
    })?;
    let reply = env.pid();
    let job = ResourceArc::new(Job {
        _tracked: stats::Tracked::new(stats::Kind::Job),
        state: AtomicU8::new(PENDING),
        cancelled_flag: AtomicBool::new(false),
        cancelled: Notify::new(),
    });
    let owner_monitor = job
        .monitor(Some(env), &owner.pid)
        .ok_or_else(atoms::cancelled)?;
    let task_job = job.clone();
    let operation = prepare(&job);
    let operation = async move {
        if hooks::is_armed() {
            hooks::barrier(Stage::FirstPoll).await;
        }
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
        let result = {
            let work = async {
                permit = Some(admission.wait().await?);
                AssertUnwindSafe(operation)
                    .catch_unwind()
                    .await
                    .unwrap_or_else(|_| Err(atoms::internal()))
            };
            TimedWork {
                work,
                job: &task_job,
                timeout_ms,
                sleep: None,
                notified: None,
            }
            .await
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
        if hooks::is_armed() {
            hooks::barrier(Stage::Delivery).await;
        }

        // Atomically claim terminal delivery unless the caller already abandoned the job.
        let prev = {
            let mut cur = task_job.state.load(Ordering::Acquire);
            loop {
                if cur == ABANDONED {
                    break ABANDONED;
                }
                match task_job.state.compare_exchange_weak(
                    cur,
                    FINISHED,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(p) => break p,
                    Err(actual) => cur = actual,
                }
            }
        };

        // Release admission after dropping the operation and before notifying the caller.
        task_job.demonitor(None, &owner_monitor);
        drop(permit);

        if prev != ABANDONED {
            let result = if prev == CANCELLED {
                Err(atoms::cancelled())
            } else {
                result
            };
            let result = result.map_err(|code| {
                if (code == atoms::timeout()
                    || code == atoms::cancelled()
                    || code == atoms::internal())
                    && publishing.is_some_and(|phase| phase.load(Ordering::Acquire))
                {
                    atoms::commit_unknown()
                } else {
                    code
                }
            });
            send_reply(&reply, (atoms::vortex_reply(), task_job, result));
        }

        if let Some((t, q_us, op_us)) = op_done_us {
            let total_us = t.elapsed().as_micros();
            eprintln!(
                "[vortex_span] queue_us={q_us} op_us={} send_us={} total_us={total_us}",
                op_us.saturating_sub(q_us),
                total_us.saturating_sub(op_us),
            );
        }
        if hooks::is_armed() {
            hooks::barrier(Stage::Teardown).await;
        }
    });
    Ok(job)
}

#[rustler::nif]
fn job_cancel(job: ResourceArc<Job>) -> Atom {
    job.cancel();
    atoms::ok()
}

#[rustler::nif]
fn job_abandon(job: ResourceArc<Job>) -> Atom {
    if job.abandon() {
        atoms::ok()
    } else {
        atoms::sent()
    }
}

#[rustler::nif]
fn active_jobs() -> Result<usize, Atom> {
    Ok(CAPACITY - executor()?.permits.available_permits())
}

/// Returns `{queued_jobs, max_queued_jobs, worker_threads}`.
#[rustler::nif]
fn runtime_limits() -> Result<(usize, usize, usize), Atom> {
    let executor = executor()?;
    let taken = executor.places.all();
    let running = CAPACITY - executor.permits.available_permits();
    Ok((
        taken.saturating_sub(running),
        executor.places.most - CAPACITY,
        executor.workers,
    ))
}

/// Admission control for one `Vortex.Session`, beneath the process-wide cap.
struct Limiter {
    permits: Arc<Semaphore>,
    capacity: usize,
    places: Places,
}

#[rustler::resource_impl]
impl Resource for Limiter {}

/// An admitted session request. Released explicitly, or when the BEAM drops the reference.
struct Permit(Mutex<Option<Admitted>>);

#[rustler::resource_impl]
impl Resource for Permit {}

impl Permit {
    fn new(permit: Admitted) -> ResourceArc<Self> {
        ResourceArc::new(Self(Mutex::new(Some(permit))))
    }
}

#[rustler::nif]
fn limiter_new(capacity: usize, max_queued: usize) -> ResourceArc<Limiter> {
    ResourceArc::new(Limiter {
        permits: Arc::new(Semaphore::new(capacity)),
        capacity,
        places: Places::new(capacity + max_queued),
    })
}

/// Returns `{active, queued}`.
#[rustler::nif]
fn limiter_stats(limiter: ResourceArc<Limiter>) -> (usize, usize) {
    let taken = limiter.places.all();
    let running = limiter
        .capacity
        .saturating_sub(limiter.permits.available_permits());
    (running, taken.saturating_sub(running))
}

/// Returns `{:permit, permit}` when the session has room. Otherwise the caller waits for
/// `{:vortex_reply, limiter, {:ok, permit} | {:error, code}}`.
#[rustler::nif]
fn limiter_acquire(
    env: Env,
    limiter: ResourceArc<Limiter>,
    owner: Owner,
    timeout: u64,
) -> Result<(Atom, Option<ResourceArc<Permit>>), Atom> {
    let executor = executor()?;
    let admission = Admission::request(&limiter.permits, &limiter.places, owner.extra)
        .ok_or_else(atoms::busy)?;
    if let Admission::Admitted(permit) = admission {
        return Ok((atoms::permit(), Some(Permit::new(permit))));
    }
    // Watches the caller, whose request must leave the queue when it exits.
    let job = ResourceArc::new(Job {
        _tracked: stats::Tracked::new(stats::Kind::Job),
        state: AtomicU8::new(PENDING),
        cancelled_flag: AtomicBool::new(false),
        cancelled: Notify::new(),
    });
    let monitor = job
        .monitor(Some(env), &owner.pid)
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
        send_reply(&reply, (atoms::vortex_reply(), limiter, result));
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
    fn requests_that_run_or_wait_are_bounded() {
        let (permits, places) = (Arc::new(Semaphore::new(1)), Places::new(2));
        let running = Admission::request(&permits, &places, false);
        assert!(matches!(running, Some(Admission::Admitted(_))));
        let waiting = Admission::request(&permits, &places, false);
        assert!(matches!(waiting, Some(Admission::Queued(..))));
        assert!(Admission::request(&permits, &places, false).is_none());
        // One that gives up leaves its place.
        drop(waiting);
        assert!(Admission::request(&permits, &places, false).is_some());
        drop(running);
        assert_eq!(places.taken.load(Ordering::Relaxed), 0);
        assert_eq!(permits.available_permits(), 1);
    }

    #[test]
    fn a_place_is_free_before_the_next_request_wakes_up() {
        let (permits, places) = (Arc::new(Semaphore::new(1)), Places::new(2));
        let running = Admission::request(&permits, &places, false);
        let mut next = Box::pin(Admission::request(&permits, &places, false).unwrap().wait());
        assert!(next.as_mut().now_or_never().is_none());

        // The permit goes to `next`, whose task has not run since. Nobody waits any more.
        drop(running);
        assert_eq!(permits.available_permits(), 0);
        let last = Admission::request(&permits, &places, false);
        assert!(matches!(last, Some(Admission::Queued(..))));
        assert!(matches!(next.now_or_never(), Some(Ok(_))));
    }

    #[test]
    fn extra_requests_take_no_place_of_others() {
        let (permits, places) = (Arc::new(Semaphore::new(2)), Places::new(3));
        let extra = Admission::request(&permits, &places, true);
        assert!(matches!(extra, Some(Admission::Admitted(_))));
        let others: Vec<_> = (0..4)
            .map(|_| Admission::request(&permits, &places, false))
            .collect();
        assert!(matches!(others[0], Some(Admission::Admitted(_))));
        assert!(matches!(others[1], Some(Admission::Queued(..))));
        assert!(matches!(others[2], Some(Admission::Queued(..))));
        assert!(others[3].is_none());
        // Nor does the end of one make room for more.
        assert_eq!(places.all(), 4);
        drop(extra);
        assert_eq!(places.all(), 3);
        assert!(Admission::request(&permits, &places, false).is_none());
        drop(others);
        assert_eq!(places.all(), 0);
        assert_eq!(permits.available_permits(), 2);
    }
}
