use crate::request::guarded;
use std::ops::Range;
use std::panic::AssertUnwindSafe;
use std::sync::Mutex;

use futures::{FutureExt, StreamExt};
use rustler::{Atom, Env, LocalPid, Monitor, Resource, ResourceArc, Term};
use tokio::sync::{Notify, Semaphore, mpsc};
use vortex::array::ArrayRef;
use vortex::array::stream::SendableArrayStream;
use vortex::dtype::Nullability;
use vortex::expr::{BoundExpression, bound::pack as bound_pack, root};
use vortex::file::VortexFile;
use vortex::session::VortexSession;

use crate::compact::compact_sparse;
use crate::expr::{Compiler, Failure};
use crate::local::{File, engine_error, read_error};
use crate::selection::Selection;
use crate::{Array, atoms, convert, engine, request, stats};

pub struct Plan {
    file: ResourceArc<File>,
    filter: Option<BoundExpression>,
    projection: BoundExpression,
    range: Option<Range<u64>>,
    limit: Option<u64>,
    /// The top-level field that a single-value projection reads, if it is one.
    column: Option<String>,
    _tracked: stats::Tracked,
}

#[rustler::resource_impl]
impl Resource for Plan {}

#[rustler::nif(schedule = "DirtyCpu")]
fn scan_compile<'a>(
    env: Env<'a>,
    file: ResourceArc<File>,
    filter: Term<'a>,
    projection: Term<'a>,
    range: Option<(u64, u64)>,
    limit: Option<u64>,
) -> Term<'a> {
    let optional =
        |term: Term<'a>| (term.decode::<Atom>().ok() != Some(atoms::nil())).then_some(term);
    guarded(env, || {
        compile(file, optional(filter), optional(projection), range, limit)
    })
}

fn compile(
    file: ResourceArc<File>,
    filter: Option<Term>,
    projection: Option<Term>,
    range: Option<(u64, u64)>,
    limit: Option<u64>,
) -> Result<ResourceArc<Plan>, Failure> {
    let lease = file.lease()?;
    let scope = lease.dtype();
    let mut compiler = Compiler::new(scope);
    let filter = filter.map(|term| compiler.compile(term)).transpose()?;
    if filter
        .as_ref()
        .is_some_and(|predicate| !predicate.dtype().is_boolean())
    {
        return Err(atoms::invalid_expression().into());
    }
    let mut column = None;
    let projection = if let Some(value) = projection.filter(|term| !term.is_list()) {
        column = value
            .decode::<(Atom, Vec<String>)>()
            .ok()
            .filter(|(tag, path)| *tag == atoms::path() && path.len() == 1)
            .and_then(|(_, mut path)| path.pop());
        compiler.compile(value)?
    } else if let Some(fields) = projection {
        let count = fields
            .list_length()
            .map_err(|_| atoms::invalid_expression())?;
        if count == 0 || count > convert::MAX_FIELDS {
            return Err(atoms::invalid_expression().into());
        }
        compiler.allow_fields(count);
        let fields: Vec<(String, Term)> =
            fields.decode().map_err(|_| atoms::invalid_expression())?;
        let mut names = std::collections::HashSet::with_capacity(fields.len());
        let mut children = Vec::with_capacity(fields.len());
        for (name, term) in fields {
            if name.len() > 4096 || !names.insert(name.clone()) {
                return Err(atoms::invalid_expression().into());
            }
            children.push((name, compiler.compile(term)?));
        }
        bound_pack(children, Nullability::NonNullable)
    } else {
        root()
            .bind(scope)
            .map_err(|_| atoms::invalid_expression())?
    };
    let range = range.map(|(start, count)| {
        let rows = lease.row_count();
        start.min(rows)..start.saturating_add(count).min(rows)
    });

    Ok(ResourceArc::new(Plan {
        _tracked: stats::Tracked::new(stats::Kind::Plan),
        file,
        filter,
        projection,
        range,
        limit,
        column,
    }))
}

#[rustler::nif(schedule = "DirtyCpu")]
fn scan_dtype(env: Env<'_>, plan: ResourceArc<Plan>) -> Term<'_> {
    convert::schema(env, plan.projection.dtype(), 0)
}

impl Plan {
    pub fn dtype(&self) -> &vortex::dtype::DType {
        self.projection.dtype()
    }
    pub fn lease(&self) -> Result<std::sync::Arc<VortexFile>, Atom> {
        self.file.lease()
    }

    /// The field whose values this plan selects in full, if it is that simple.
    pub fn whole_column(&self) -> Option<&str> {
        (self.filter.is_none() && self.range.is_none() && self.limit.is_none())
            .then_some(self.column.as_deref())
            .flatten()
    }

    pub fn stream(
        &self,
        file: &VortexFile,
        count_only: bool,
        max_splits_in_flight: Option<usize>,
    ) -> Result<SendableArrayStream, Atom> {
        engine::scan_stream(
            file,
            self.filter.as_ref(),
            &self.projection,
            self.range.as_ref(),
            self.limit,
            count_only,
            max_splits_in_flight,
        )
        .map_err(engine_error)
    }
}

pub struct PreparedSelection(Selection);

#[rustler::resource_impl]
impl Resource for PreparedSelection {}

/// Decodes an Elixir list of non-negative integers in a single `ListIterator` pass after one
/// `list_length` check (which also validates proper-list structure and row limits upfront).
pub fn decode_indices_fast(indices: Term, limits: (u64, u64)) -> Result<Vec<u64>, Atom> {
    let len = indices.list_length().map_err(|_| atoms::out_of_bounds())?;
    if len > 1_000_000 {
        return Err(atoms::resource_limit());
    }
    Selection::check_index_budget(len, limits).map_err(engine_error)?;
    let iter: rustler::ListIterator = indices.decode().map_err(|_| atoms::out_of_bounds())?;
    let mut out = Vec::with_capacity(len);
    for item in iter {
        let val: u64 = item.decode().map_err(|_| atoms::out_of_bounds())?;
        out.push(val);
    }
    Ok(out)
}

#[rustler::nif(schedule = "DirtyCpu")]
fn selection_prepare<'a>(
    env: Env<'a>,
    file: ResourceArc<File>,
    indices: Term<'a>,
    limits: (u64, u64),
) -> Term<'a> {
    guarded(env, || prepare_selection(file, indices, limits))
}

fn prepare_selection(
    file: ResourceArc<File>,
    indices: Term,
    limits: (u64, u64),
) -> Result<ResourceArc<PreparedSelection>, Atom> {
    let file = file.lease()?;
    let indices = decode_indices_fast(indices, limits)?;
    let selection = Selection::new(indices, file.row_count(), limits).map_err(engine_error)?;
    Ok(ResourceArc::new(PreparedSelection(selection)))
}

#[rustler::nif]
fn file_take_prepared(
    env: Env,
    file: ResourceArc<File>,
    selection: ResourceArc<PreparedSelection>,
    limits: (u64, u64),
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let splits = file.take_splits;
    let file = file.lease()?;
    request::submit_cancellable(env, owner, timeout, |cancelled| async move {
        let t0 = request::trace_spans().then(std::time::Instant::now);
        let session = &request::executor()?.session;
        let array = engine::file_take_with_cancel(
            session,
            &file,
            &selection.0,
            limits,
            splits,
            Some(&cancelled),
        )
        .await
        .map_err(engine_error)?;
        let t1 = t0.map(|t| t.elapsed().as_micros());
        let wrapped = ResourceArc::new(Array::new(array));
        if let (Some(t0), Some(take_us)) = (t0, t1) {
            let wrap_us = t0.elapsed().as_micros().saturating_sub(take_us);
            eprintln!("[file_take] take_us={take_us} wrap_us={wrap_us}");
        }
        Ok(wrapped)
    })
}

#[rustler::nif]
fn scan_collect(
    env: Env,
    plan: ResourceArc<Plan>,
    limits: (u64, u64),
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let lease = plan.file.lease()?;
    request::submit(env, owner, timeout, async move {
        let t0 = request::trace_spans().then(std::time::Instant::now);
        let array = engine::scan_collect(
            &lease,
            plan.filter.as_ref(),
            &plan.projection,
            plan.range.as_ref(),
            plan.limit,
            limits,
        )
        .await
        .map_err(engine_error)?;
        let t1 = t0.map(|t| t.elapsed().as_micros());
        let wrapped = ResourceArc::new(Array::new(array));
        if let (Some(t0), Some(collect_us)) = (t0, t1) {
            let wrap_us = t0.elapsed().as_micros().saturating_sub(collect_us);
            eprintln!("[scan_collect] collect_us={collect_us} wrap_us={wrap_us}");
        }
        Ok(wrapped)
    })
}

#[rustler::nif]
fn scan_count(
    env: Env,
    plan: ResourceArc<Plan>,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let lease = plan.file.lease()?;
    request::submit(env, owner, timeout, async move {
        engine::scan_count(
            &lease,
            plan.filter.as_ref(),
            plan.range.as_ref(),
            plan.limit,
        )
        .await
        .map_err(engine_error)
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn file_take(
    env: Env,
    file: ResourceArc<File>,
    indices: Term,
    limits: (u64, u64),
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let splits = file.take_splits;
    let file = file.lease()?;
    let indices = decode_indices_fast(indices, limits)?;
    let selection = Selection::new(indices, file.row_count(), limits).map_err(engine_error)?;
    request::submit_cancellable(env, owner, timeout, |cancelled| async move {
        let session = &request::executor()?.session;
        let array = engine::file_take_with_cancel(
            session,
            &file,
            &selection,
            limits,
            splits,
            Some(&cancelled),
        )
        .await
        .map_err(engine_error)?;
        Ok(ResourceArc::new(Array::new(array)))
    })
}

struct BatchStream {
    stream: SendableArrayStream,
    /// Set for filtered scans, whose batches may retain far more than their rows.
    sparse: Option<VortexSession>,
    tail: Option<ArrayRef>,
}

const PREFETCH_WORKERS: usize = 16;
/// Row splits that a cursor decodes at once, unless its byte budget holds fewer.
const READ_AHEAD: u64 = 4;
static PREFETCH_SLOTS: Semaphore = Semaphore::const_new(PREFETCH_WORKERS);

type PendingBatch = Result<ArrayRef, Atom>;

enum BatchSource {
    Direct(BatchStream),
    Prefetched(mpsc::Receiver<PendingBatch>),
}

impl BatchSource {
    /// Returns a batch that needs no further reading or decoding, if there is one.
    fn ready(&mut self, max_rows: usize, max_bytes: u64) -> Option<PendingBatch> {
        match self {
            Self::Direct(stream) => {
                let tail = stream.tail.take()?;
                Some(cut(stream, tail, max_rows, max_bytes))
            }
            Self::Prefetched(receiver) => receiver.try_recv().ok(),
        }
    }

    async fn next(&mut self, max_rows: usize, max_bytes: u64) -> Result<Option<ArrayRef>, Atom> {
        match self {
            Self::Direct(stream) => pull(stream, max_rows, max_bytes).await,
            Self::Prefetched(receiver) => receiver.recv().await.transpose(),
        }
    }

    fn new(
        mut stream: BatchStream,
        depth: usize,
        max_rows: usize,
        max_bytes: u64,
    ) -> Result<Self, Atom> {
        if depth == 0 {
            return Ok(Self::Direct(stream));
        }
        let slot = PREFETCH_SLOTS.try_acquire().map_err(|_| atoms::busy())?;
        let (sender, receiver) = mpsc::channel(depth);
        request::executor()?.runtime.spawn(async move {
            let _slot = slot;
            // Reserve capacity before pulling any input so a parked consumer cannot
            // accumulate one extra decoded batch in the sender.
            while let Ok(permit) = sender.reserve().await {
                let item = tokio::select! {
                    biased;
                    _ = sender.closed() => break,
                    result = AssertUnwindSafe(pull(&mut stream, max_rows, max_bytes)).catch_unwind() =>
                        result.unwrap_or_else(|_| Err(atoms::internal())),
                };
                match item {
                    Ok(Some(batch)) => permit.send(Ok(batch)),
                    Ok(None) => break,
                    Err(error) => {
                        permit.send(Err(error));
                        break;
                    }
                }
            }
        });
        Ok(Self::Prefetched(receiver))
    }
}

#[rustler::nif]
fn prefetch_workers() -> usize {
    PREFETCH_WORKERS - PREFETCH_SLOTS.available_permits()
}

enum CursorState {
    Ready(BatchSource),
    Reading,
    Exhausted,
    Cancelled,
    Failed,
    Closed,
}

struct Cursor {
    owner: LocalPid,
    state: Mutex<CursorState>,
    cancel: Notify,
    batch_size: usize,
    max_bytes: u64,
    _tracked: stats::Tracked,
}

#[rustler::resource_impl]
impl Resource for Cursor {
    const IMPLEMENTS_DOWN: bool = true;

    fn down(&self, _env: Env, _pid: LocalPid, _monitor: Monitor) {
        let _ = self.stop(false);
    }
}

impl Cursor {
    fn check_owner(&self, owner: LocalPid) -> Result<(), Atom> {
        if owner == self.owner {
            Ok(())
        } else {
            Err(atoms::not_owner())
        }
    }

    fn stop(&self, close: bool) -> Result<Atom, Atom> {
        let mut state = self.state.lock().map_err(|_| atoms::internal())?;
        if !matches!(*state, CursorState::Closed | CursorState::Cancelled) || close {
            let state_to_set = if close {
                CursorState::Closed
            } else {
                CursorState::Cancelled
            };
            let old = std::mem::replace(&mut *state, state_to_set);
            drop(state);
            self.cancel.notify_one();
            if let CursorState::Ready(stream) = old {
                request::executor()?
                    .runtime
                    .spawn(async move { drop(stream) });
            }
        }
        Ok(atoms::ok())
    }

    fn begin(&self) -> Result<Option<BatchSource>, Atom> {
        let mut state = self.state.lock().map_err(|_| atoms::internal())?;
        match &*state {
            CursorState::Reading => return Err(atoms::busy()),
            CursorState::Exhausted => return Ok(None),
            CursorState::Cancelled => return Err(atoms::cancelled()),
            CursorState::Closed | CursorState::Failed => return Err(atoms::closed()),
            CursorState::Ready(_) => {}
        }
        if let CursorState::Ready(stream) = std::mem::replace(&mut *state, CursorState::Reading) {
            Ok(Some(stream))
        } else {
            Err(atoms::internal())
        }
    }
}

struct ReadGuard<'a>(&'a Cursor);

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut state) = self.0.state.lock()
            && matches!(*state, CursorState::Reading)
        {
            *state = CursorState::Failed;
        }
    }
}

#[rustler::nif(schedule = "DirtyCpu")]
fn cursor_open(
    env: Env<'_>,
    plan: ResourceArc<Plan>,
    batch_size: usize,
    max_bytes: u64,
    prefetch: usize,
) -> Term<'_> {
    guarded(env, || {
        open_cursor(env, plan, batch_size, max_bytes, prefetch)
    })
}

fn open_cursor(
    env: Env,
    plan: ResourceArc<Plan>,
    batch_size: usize,
    max_bytes: u64,
    prefetch: usize,
) -> Result<ResourceArc<Cursor>, Atom> {
    if batch_size == 0 || prefetch > 16 {
        return Err(atoms::resource_limit());
    }
    let owner = env.pid();
    let lease = plan.file.lease()?;
    let split_bytes = plan.file.split_bytes(&lease)?;
    let read_ahead = (max_bytes / split_bytes.max(1)).clamp(1, READ_AHEAD) as usize;
    let stream = BatchStream {
        stream: plan.stream(&lease, false, Some(prefetch.max(read_ahead)))?,
        sparse: plan.filter.as_ref().map(|_| lease.session().clone()),
        tail: None,
    };
    let stream = BatchSource::new(stream, prefetch, batch_size, max_bytes)?;
    let cursor = ResourceArc::new(Cursor {
        _tracked: stats::Tracked::new(stats::Kind::Cursor),
        owner,
        batch_size,
        max_bytes,
        cancel: Notify::new(),
        state: Mutex::new(CursorState::Ready(stream)),
    });
    cursor
        .monitor(Some(env), &owner)
        .ok_or_else(atoms::cancelled)?;
    Ok(cursor)
}

async fn pull(
    stream: &mut BatchStream,
    max_rows: usize,
    max_bytes: u64,
) -> Result<Option<ArrayRef>, Atom> {
    let array = loop {
        if let Some(tail) = stream.tail.take() {
            break tail;
        }
        match stream.stream.next().await {
            None => return Ok(None),
            Some(Ok(array)) if array.is_empty() => {}
            Some(Ok(array)) => {
                break match &stream.sparse {
                    Some(session) => compact_sparse(session, array).map_err(read_error)?,
                    None => array,
                };
            }
            Some(Err(error)) => return Err(read_error(error)),
        }
    };
    cut(stream, array, max_rows, max_bytes).map(Some)
}

/// Returns the first rows of `array` within both limits and keeps the rest as the tail.
fn cut(stream: &mut BatchStream, array: ArrayRef, max_rows: usize, max_bytes: u64) -> PendingBatch {
    let mut len = array.len().min(max_rows);
    let result = loop {
        let batch = if len == array.len() {
            array.clone()
        } else {
            array.slice(0..len).map_err(read_error)?
        };
        if batch.nbytes() <= max_bytes {
            break batch;
        }
        if len <= 1 {
            return Err(atoms::resource_limit());
        }
        len /= 2;
    };
    if len < array.len() {
        stream.tail = Some(array.slice(len..array.len()).map_err(read_error)?);
    }
    Ok(result)
}

#[rustler::nif]
fn cursor_next(
    env: Env,
    cursor: ResourceArc<Cursor>,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    cursor.check_owner(owner)?;
    request::submit(env, owner, timeout, async move {
        let Some(mut stream) = cursor.begin()? else {
            return Ok(None);
        };
        let _guard = ReadGuard(&cursor);
        let batch = tokio::select! {
            biased;
            _ = cursor.cancel.notified() => return Err(atoms::cancelled()),
            result = stream.next(cursor.batch_size, cursor.max_bytes) => result?,
        };
        let mut state = cursor.state.lock().map_err(|_| atoms::internal())?;
        if !matches!(*state, CursorState::Reading) {
            return Err(atoms::cancelled());
        }
        *state = if batch.is_some() {
            CursorState::Ready(stream)
        } else {
            CursorState::Exhausted
        };
        Ok(batch.map(|array| ResourceArc::new(Array::new(array))))
    })
}

/// Returns the next batch without a job when its rows are already decoded, or nil.
#[rustler::nif(schedule = "DirtyCpu")]
fn cursor_ready(env: Env<'_>, cursor: ResourceArc<Cursor>) -> Term<'_> {
    guarded(env, || ready_batch(env, cursor))
}

fn ready_batch(env: Env, cursor: ResourceArc<Cursor>) -> Result<Option<ResourceArc<Array>>, Atom> {
    cursor.check_owner(env.pid())?;
    let mut state = cursor.state.lock().map_err(|_| atoms::internal())?;
    let CursorState::Ready(source) = &mut *state else {
        return Ok(None);
    };
    match source.ready(cursor.batch_size, cursor.max_bytes) {
        None => Ok(None),
        Some(Ok(array)) => Ok(Some(ResourceArc::new(Array::new(array)))),
        Some(Err(code)) => {
            let failed = std::mem::replace(&mut *state, CursorState::Failed);
            drop(state);
            request::executor()?
                .runtime
                .spawn(async move { drop(failed) });
            Err(code)
        }
    }
}

#[rustler::nif]
fn cursor_stop(env: Env, cursor: ResourceArc<Cursor>, close: bool) -> Result<Atom, Atom> {
    cursor.check_owner(env.pid())?;
    cursor.stop(close)
}
