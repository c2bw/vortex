use crate::request::guarded;
use std::ffi::c_int;
use std::mem::MaybeUninit;
use std::ops::Range;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};

use futures::FutureExt;
use rustler::sys::{
    ERL_NIF_TERM, ErlNifBinary, enif_get_int64, enif_get_list_cell, enif_get_list_length,
    enif_get_tuple, enif_get_uint64, enif_inspect_binary,
};
use rustler::{Atom, Env, LocalPid, Monitor, Resource, ResourceArc, Term};
use tokio::sync::{Notify, Semaphore, mpsc};
use vortex::array::stream::{ArrayStreamAdapter, ArrayStreamExt, SendableArrayStream};
use vortex::array::{ArrayRef, IntoArray, RecursiveCanonical, VortexSessionExecute};
use vortex::dtype::Nullability;
use vortex::error::VortexResult;
use vortex::expr::{BoundExpression, bound::and as bound_and, bound::pack as bound_pack, root};
use vortex::file::VortexFile;
use vortex::session::VortexSession;

use crate::compact::compact_sparse_with_bytes;
use crate::expr::{Compiler, Failure};
use crate::local::{File, engine_error, read_error};
use crate::selection::Selection;
use crate::shared_reads::Readers;
use crate::splits::{Ahead, Splits};
use crate::{EncodedArray, atoms, convert, engine, nesting, request, stats};

pub struct Plan {
    file: ResourceArc<File>,
    filter: Option<BoundExpression>,
    projection: BoundExpression,
    range: Option<Range<u64>>,
    limit: Option<u64>,
    /// The top-level field that a single-value projection reads, if it is one.
    column: Option<String>,
    /// The top-level field behind each field of the projection, where it is one as stored.
    columns: Vec<Option<String>>,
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
    let mut columns = Vec::new();
    let projection = if let Some(value) = projection.filter(|term| !term.is_list()) {
        column = top_level(value);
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
            columns.push(top_level(term));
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
        columns,
    }))
}

/// The name of a top-level field, if the expression is one.
fn top_level(term: Term) -> Option<String> {
    let (tag, mut path) = term.decode::<(Atom, Vec<String>)>().ok()?;
    (tag == atoms::path() && path.len() == 1)
        .then(|| path.pop())
        .flatten()
}

#[rustler::nif]
fn scan_dtype(env: Env<'_>, plan: ResourceArc<Plan>) -> Term<'_> {
    convert::schema(env, plan.projection.dtype(), 0)
}

impl Plan {
    pub fn dtype(&self) -> &vortex::dtype::DType {
        self.projection.dtype()
    }
    pub fn lease(&self) -> Result<Arc<VortexFile>, Atom> {
        self.file.lease()
    }

    /// The expressions of the fields that a plan with several selects.
    pub fn fields(&self) -> &[BoundExpression] {
        match &self.projection {
            BoundExpression::Scalar { children, .. } if children.len() == self.columns.len() => {
                children
            }
            _ => &[],
        }
    }

    pub fn filter(&self) -> Option<&BoundExpression> {
        self.filter.as_ref()
    }

    /// The most splits of the file that a take decodes at a time.
    pub fn take_splits(&self) -> Option<usize> {
        self.file.take_splits
    }

    /// A plan for the same rows with other fields, named by their position.
    pub fn with_fields(&self, fields: Vec<BoundExpression>) -> ResourceArc<Self> {
        let columns = vec![None; fields.len()];
        let fields = fields.into_iter().enumerate();
        let fields = fields.map(|(index, field)| (index.to_string(), field));
        ResourceArc::new(Self {
            file: self.file.clone(),
            filter: self.filter.clone(),
            projection: bound_pack(fields, Nullability::NonNullable),
            range: self.range.clone(),
            limit: self.limit,
            column: None,
            columns,
            _tracked: stats::Tracked::new(stats::Kind::Plan),
        })
    }

    /// This plan for only the rows that also match `filter`, which is bound to the file.
    pub fn narrowed(&self, filter: BoundExpression) -> ResourceArc<Self> {
        let filter = match self.filter.clone() {
            Some(other) => bound_and(other, filter),
            None => filter,
        };
        ResourceArc::new(Self {
            file: self.file.clone(),
            filter: Some(filter),
            projection: self.projection.clone(),
            range: self.range.clone(),
            limit: self.limit,
            column: self.column.clone(),
            columns: self.columns.clone(),
            _tracked: stats::Tracked::new(stats::Kind::Plan),
        })
    }

    /// The rows of the file that this plan looks at, before its filter.
    pub fn rows(&self, file: &VortexFile) -> Range<u64> {
        self.range.clone().unwrap_or(0..file.row_count())
    }

    /// The field whose values this plan selects in full, if it is that simple.
    pub fn whole_column(&self) -> Option<&str> {
        self.is_whole().then_some(self.column.as_deref()).flatten()
    }

    /// Whether this plan reads all rows of the file.
    pub fn is_whole(&self) -> bool {
        self.filter.is_none() && self.range.is_none() && self.limit.is_none()
    }

    /// The top-level field that a field of the projection holds, if it is one as stored.
    pub fn stored_column(&self, field: usize) -> Option<&str> {
        self.columns.get(field)?.as_deref()
    }

    pub fn stream(
        &self,
        file: &VortexFile,
        count_only: bool,
        max_splits_in_flight: Option<usize>,
    ) -> Result<SendableArrayStream, Atom> {
        // A lease outlives the close of its file, whose readers are gone then.
        let (Ok(readers), None, false) = (self.file.readers(), self.limit, count_only) else {
            return self.stream_of(file, self.range.as_ref(), count_only, max_splits_in_flight);
        };
        // Like upstream, except that a split does not fail for the reads of another query.
        let most = max_splits_in_flight.unwrap_or_else(engine::most_splits);
        let ahead = Ahead {
            first: most,
            most,
            known: usize::MAX,
        };
        let filter = self.filter.as_ref();
        let projection = self.projection.clone();
        let splits = Splits::new(&readers, filter, projection, self.rows(file), ahead, Ok);
        let splits = futures::stream::unfold(splits, |mut splits| async move {
            splits.next().await.map(|batch| (batch, splits))
        });
        let stream = ArrayStreamAdapter::new(self.dtype().clone(), splits);
        Ok(ArrayStreamExt::boxed(stream))
    }

    /// Like `stream`, for `range` instead of the range of the plan, and with the readers of
    /// `file`, which are not shared with other queries.
    pub fn stream_of(
        &self,
        file: &VortexFile,
        range: Option<&Range<u64>>,
        count_only: bool,
        max_splits_in_flight: Option<usize>,
    ) -> Result<SendableArrayStream, Atom> {
        let reader = file.layout_reader();
        let nothing = count_only.then(|| {
            let fields = std::iter::empty::<(String, BoundExpression)>();
            bound_pack(fields, Nullability::NonNullable)
        });
        engine::scan_stream(
            file,
            reader.map_err(read_error)?,
            self.filter.as_ref(),
            nothing.as_ref().unwrap_or(&self.projection),
            range,
            self.limit,
            max_splits_in_flight,
        )
        .map_err(engine_error)
    }
}

impl Plan {
    /// The splits that a cursor reads, and what bounds how far it goes ahead.
    fn blocks(
        &self,
        readers: &Arc<Readers>,
        max_rows: usize,
        max_bytes: u64,
        prefetch: usize,
    ) -> Result<(Splits<Block>, Pace), Atom> {
        let file = readers.file();
        let split_bytes = self.file.split_bytes(file)?.max(1);
        let within = |bytes: u64, most: usize| -> usize {
            (bytes / split_bytes).clamp(1, most as u64) as usize
        };
        let remote = self.file.is_remote();
        let remote_bytes = max_bytes.min(REMOTE_READ_AHEAD);
        let mut most = within(max_bytes, READ_AHEAD);
        if remote {
            most = most.max(within(remote_bytes, MAX_REMOTE_READS));
        }
        // Most of the work of a filter is done by the time its rows are there, and they are few.
        // Splits that are done wait for those before them, so it takes twice the workers.
        if self.filter.is_some() {
            let workers = request::executor()?.runtime.metrics().num_workers();
            most = most.max(within(max_bytes, 2 * workers));
        }
        let most = most.max(prefetch);
        let ahead = Ahead {
            // Nothing hides the latency of the first requests but more of them, and one split is
            // seldom enough for a filter, unless there is a limit.
            first: if remote || (self.filter.is_some() && self.limit.is_none()) {
                most.min(READ_AHEAD)
            } else {
                1
            }
            .max(prefetch),
            most,
            known: if remote { MAX_REMOTE_READS } else { 1 },
        };
        let pace = Pace {
            least: prefetch.max(1),
            most,
            max_bytes,
            remote_bytes: (remote && self.filter.is_none()).then_some(remote_bytes),
        };

        let range = match (self.limit, &self.range) {
            (Some(0), _) => 0..0,
            (_, Some(range)) => range.clone(),
            _ => 0..file.row_count(),
        };
        let projection = self.projection.clone();
        let filter = self.filter.as_ref();
        let limit = self.limit.unwrap_or(u64::MAX);
        let session = filter.is_some().then(|| file.session().clone());
        let splits = Splits::new(
            readers,
            filter,
            projection,
            range,
            ahead,
            move |mut batch| {
                if batch.len() as u64 > limit {
                    batch = batch.slice(0..limit as usize)?;
                }
                // Filtered rows may keep far more memory alive than they need, and they are decoded
                // here, on the workers. Others are decoded as they are taken, or those that wait
                // could take much more memory than their part of the file.
                match &session {
                    Some(session) => {
                        let (batch, bytes) = compact_sparse_with_bytes(session, batch)?;
                        Block::new(batch, bytes, max_bytes).settled(max_rows, max_bytes, session)
                    }
                    None => {
                        let bytes = batch.nbytes();
                        Ok(Block::new(batch, bytes, max_bytes))
                    }
                }
            },
        );
        Ok((splits, pace))
    }
}

pub struct PreparedSelection(Selection);

#[rustler::resource_impl]
impl Resource for PreparedSelection {}

/// Decodes row indices from an Elixir list, a native-endian `u64` binary, or a
/// `{:range, first, count, step}` tuple directly into a pre-sized `Vec<u64>`.
pub fn decode_indices_fast(indices: Term, limits: (u64, u64)) -> Result<Vec<u64>, Atom> {
    let raw_env = indices.get_env().as_c_arg();
    let raw_term = indices.as_c_arg();

    // 1. Elixir list of non-negative integers.
    let mut raw_len: u32 = 0;
    if unsafe { enif_get_list_length(raw_env, raw_term, &mut raw_len) } != 0 {
        let len = raw_len as usize;
        if len > 1_000_000 {
            return Err(atoms::resource_limit());
        }
        Selection::check_index_budget(len, limits).map_err(engine_error)?;
        let mut out = Vec::<u64>::with_capacity(len);
        let spare = &mut out.spare_capacity_mut()[..len];
        let mut list = raw_term;
        let mut head: ERL_NIF_TERM = 0;
        for slot in spare.iter_mut() {
            let ok = unsafe { enif_get_list_cell(raw_env, list, &mut head, &mut list) };
            debug_assert_ne!(ok, 0);
            let mut val: u64 = 0;
            if unsafe { enif_get_uint64(raw_env, head, &mut val) } == 0 {
                return Err(atoms::out_of_bounds());
            }
            slot.write(val);
        }
        // SAFETY: Every slot in `0..len` was initialized above.
        unsafe { out.set_len(len) };
        return Ok(out);
    }

    // 2. Native-endian `u64` binary.
    let mut bin = MaybeUninit::<ErlNifBinary>::uninit();
    if unsafe { enif_inspect_binary(raw_env, raw_term, bin.as_mut_ptr()) } != 0 {
        let bin = unsafe { bin.assume_init() };
        if !bin.size.is_multiple_of(8) {
            return Err(atoms::out_of_bounds());
        }
        let len = bin.size / 8;
        if len > 1_000_000 {
            return Err(atoms::resource_limit());
        }
        Selection::check_index_budget(len, limits).map_err(engine_error)?;
        let mut out = Vec::<u64>::with_capacity(len);
        if len > 0 {
            // SAFETY: `bin.data` has `bin.size` readable bytes and `out` has capacity `len` u64s
            // (`bin.size` bytes); `copy_nonoverlapping` handles arbitrary binary alignment.
            unsafe {
                std::ptr::copy_nonoverlapping(bin.data, out.as_mut_ptr().cast::<u8>(), bin.size);
                out.set_len(len);
            }
        }
        return Ok(out);
    }

    // 3. `{:range, first, count, step}` tuple.
    let mut arity: c_int = 0;
    let mut elems_ptr = MaybeUninit::<*const ERL_NIF_TERM>::uninit();
    if unsafe { enif_get_tuple(raw_env, raw_term, &mut arity, elems_ptr.as_mut_ptr()) } != 0 {
        if arity != 4 {
            return Err(atoms::out_of_bounds());
        }
        // SAFETY: `enif_get_tuple` succeeded with `arity == 4`.
        let elems = unsafe { std::slice::from_raw_parts(elems_ptr.assume_init(), 4) };
        if elems[0] != atoms::range().as_c_arg() {
            return Err(atoms::out_of_bounds());
        }
        let mut count: u64 = 0;
        if unsafe { enif_get_uint64(raw_env, elems[2], &mut count) } == 0 {
            return Err(atoms::out_of_bounds());
        }
        let mut step: i64 = 0;
        if unsafe { enif_get_int64(raw_env, elems[3], &mut step) } == 0 {
            return Err(atoms::out_of_bounds());
        }
        if count == 0 {
            let mut dummy_u: u64 = 0;
            let mut dummy_i: i64 = 0;
            if unsafe {
                enif_get_uint64(raw_env, elems[1], &mut dummy_u) == 0
                    && enif_get_int64(raw_env, elems[1], &mut dummy_i) == 0
            } {
                return Err(atoms::out_of_bounds());
            }
            return Ok(Vec::new());
        }
        if count > 1_000_000 {
            return Err(atoms::resource_limit());
        }
        let len = count as usize;
        Selection::check_index_budget(len, limits).map_err(engine_error)?;
        let mut first: u64 = 0;
        if unsafe { enif_get_uint64(raw_env, elems[1], &mut first) } == 0 {
            return Err(atoms::out_of_bounds());
        }
        let mut out = Vec::<u64>::with_capacity(len);
        let spare = &mut out.spare_capacity_mut()[..len];
        if step >= 0 {
            let ustep = step as u64;
            ustep
                .checked_mul(count - 1)
                .and_then(|span| first.checked_add(span))
                .ok_or_else(atoms::out_of_bounds)?;
            let mut cur = first;
            for slot in spare.iter_mut() {
                slot.write(cur);
                cur = cur.wrapping_add(ustep);
            }
        } else {
            let ustep = step.unsigned_abs();
            let span = ustep
                .checked_mul(count - 1)
                .ok_or_else(atoms::out_of_bounds)?;
            if span > first {
                return Err(atoms::out_of_bounds());
            }
            let mut cur = first;
            for slot in spare.iter_mut() {
                slot.write(cur);
                cur = cur.wrapping_sub(ustep);
            }
        }
        // SAFETY: Every slot in `0..len` was initialized above.
        unsafe { out.set_len(len) };
        return Ok(out);
    }

    Err(atoms::out_of_bounds())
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
    let readers = file.readers()?;
    request::submit_cancellable(env, owner, timeout, |cancelled| async move {
        let t0 = request::trace_spans().then(std::time::Instant::now);
        let session = &request::executor()?.session;
        let (array, nbytes) = engine::file_take_with_cancel_with_nbytes(
            session,
            &readers,
            &selection.0,
            limits,
            splits,
            Some(&*cancelled),
        )
        .await
        .map_err(engine_error)?;
        let t1 = t0.map(|t| t.elapsed().as_micros());
        let wrapped = EncodedArray::with_nbytes(array, nbytes);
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
    let readers = plan.file.readers()?;
    request::submit(env, owner, timeout, async move {
        let t0 = request::trace_spans().then(std::time::Instant::now);
        let (array, nbytes) = engine::scan_collect_with_nbytes(
            &readers,
            plan.filter.as_ref(),
            &plan.projection,
            plan.range.as_ref(),
            plan.limit,
            limits,
        )
        .await
        .map_err(engine_error)?;
        let t1 = t0.map(|t| t.elapsed().as_micros());
        let wrapped = EncodedArray::with_nbytes(array, nbytes);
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
    let readers = plan.file.readers()?;
    request::submit(env, owner, timeout, async move {
        engine::count_rows(
            &readers,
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
    let readers = file.readers()?;
    let indices = decode_indices_fast(indices, limits)?;
    request::submit_cancellable(env, owner, timeout, |cancelled| async move {
        let selection =
            Selection::new(indices, readers.file().row_count(), limits).map_err(engine_error)?;
        let session = &request::executor()?.session;
        let (array, nbytes) = engine::file_take_with_cancel_with_nbytes(
            session,
            &readers,
            &selection,
            limits,
            splits,
            Some(&*cancelled),
        )
        .await
        .map_err(engine_error)?;
        Ok(EncodedArray::with_nbytes(array, nbytes))
    })
}

/// A block of the file, which can take several batches, and the first row that none has returned
/// yet. Each batch is a slice of the block itself: slices of the rest of the last one would nest.
struct Block {
    rows: ArrayRef,
    bytes: u64,
    start: usize,
    /// True when the block is known to have `nbytes() <= max_bytes`.
    within_budget: bool,
    /// Whether it is settled if `rows` are decoded.
    settled: bool,
}

/// A block that takes at least this many batches is decoded as a whole first.
const DECODE_ONCE: usize = 4;
/// Blocks that may decode to this many bytes can be decoded, however small they are encoded.
const MIN_DECODED: u64 = 1024 * 1024;

impl Block {
    fn new(rows: ArrayRef, bytes: u64, max_bytes: u64) -> Self {
        Self {
            rows,
            bytes,
            start: 0,
            within_budget: bytes <= max_bytes,
            settled: false,
        }
    }

    fn len(&self) -> usize {
        self.rows.len() - self.start
    }

    /// A slice of an encoded block may decode much more than its rows, and copying rows out of it
    /// decodes all of it. A block that takes several batches is therefore decoded once.
    fn settled(
        mut self,
        max_rows: usize,
        max_bytes: u64,
        session: &VortexSession,
    ) -> VortexResult<Self> {
        let rows = self.len();
        if self.settled || (self.within_budget && rows / rows.clamp(1, max_rows) < DECODE_ONCE) {
            return Ok(self);
        }
        self.settled = true;
        if crate::compact::decodes_within(&self.rows, self.bytes.max(MIN_DECODED)) {
            let mut ctx = session.create_execution_ctx();
            let decoded = nesting::slice(&self.rows, self.start..self.rows.len())?
                .execute::<RecursiveCanonical>(&mut ctx)?
                .0
                .into_array();
            let bytes = decoded.nbytes();
            // Repeated values can fit only while they are encoded.
            if bytes <= max_bytes || !self.within_budget {
                self.rows = decoded;
                self.bytes = bytes;
                self.start = 0;
                self.within_budget = bytes <= max_bytes;
            }
        }
        Ok(self)
    }
}

/// How far a cursor may go ahead, given the blocks that it gets.
struct Pace {
    least: usize,
    most: usize,
    max_bytes: u64,
    /// Bytes to have on the way from a remote file, if its blocks tell how much was read.
    remote_bytes: Option<u64>,
}

impl Pace {
    fn after(&self, bytes: u64) -> usize {
        let within = |budget: u64| usize::try_from(budget / bytes.max(1)).unwrap_or(usize::MAX);
        let mut most = self.most;
        // The estimate by the size of the file covers all columns, and few may be read.
        if let Some(budget) = self.remote_bytes {
            most = most.max(within(budget).min(MAX_REMOTE_READS));
        }
        most.min(within(self.max_bytes)).max(self.least)
    }
}

struct BatchStream {
    splits: Splits<Block>,
    pace: Pace,
    /// Rows that a limit leaves, if there is one.
    left: u64,
    limited: bool,
    session: VortexSession,
    tail: Option<Block>,
}

const PREFETCH_WORKERS: usize = 16;
/// Row splits that a cursor decodes at once, unless its byte budget holds fewer.
const READ_AHEAD: usize = 4;
/// The same for a remote file with small splits, as far as this many bytes go.
const MAX_REMOTE_READS: usize = 32;
const REMOTE_READ_AHEAD: u64 = 32 * 1024 * 1024;
static PREFETCH_SLOTS: Semaphore = Semaphore::const_new(PREFETCH_WORKERS);

type PendingBatch = Result<(ArrayRef, u64), Atom>;

enum BatchSource {
    Direct(Box<BatchStream>),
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

    async fn next(
        &mut self,
        max_rows: usize,
        max_bytes: u64,
    ) -> Result<Option<(ArrayRef, u64)>, Atom> {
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
            return Ok(Self::Direct(Box::new(stream)));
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
    let readers = plan.file.readers()?;
    let (splits, pace) = plan.blocks(&readers, batch_size, max_bytes, prefetch)?;
    let stream = BatchStream {
        splits,
        pace,
        left: plan.limit.unwrap_or(u64::MAX),
        limited: plan.limit.is_some(),
        session: readers.file().session().clone(),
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
) -> Result<Option<(ArrayRef, u64)>, Atom> {
    let tail = loop {
        if let Some(tail) = stream.tail.take() {
            break tail;
        }
        if stream.left == 0 {
            return Ok(None);
        }
        let mut block = match stream.splits.next().await {
            None => return Ok(None),
            Some(block) => block.map_err(read_error)?,
        };
        stream.splits.set_most(stream.pace.after(block.bytes));
        if block.len() as u64 > stream.left {
            let rows = (block.rows, block.bytes);
            let (rows, bytes) =
                engine::first_rows(&stream.session, rows, stream.left).map_err(read_error)?;
            block = Block::new(rows, bytes, max_bytes);
        }
        let rows = block.len() as u64;
        stream.left -= rows;
        if stream.limited {
            stream.splits.need(engine::splits_for(stream.left, rows));
        }
        if stream.left == 0 {
            stream.splits.stop();
        }
        if block.len() > 0 {
            break block;
        }
    };
    cut(stream, tail, max_rows, max_bytes).map(Some)
}

/// Returns the first rows of `tail` within both limits and keeps the rest.
fn cut(stream: &mut BatchStream, tail: Block, max_rows: usize, max_bytes: u64) -> PendingBatch {
    let mut tail = tail
        .settled(max_rows, max_bytes, &stream.session)
        .map_err(read_error)?;
    let rows = tail.len();
    let mut len = rows.min(max_rows);
    let batch = |tail: &Block, len: usize| {
        nesting::slice(&tail.rows, tail.start..tail.start + len).map_err(read_error)
    };

    let result = if tail.within_budget {
        let batch = batch(&tail, len)?;
        let bytes = batch.nbytes();
        (batch, bytes)
    } else {
        let mut ctx = request::executor()?.session.create_execution_ctx();
        loop {
            let batch = batch(&tail, len)?;
            let bytes = batch.nbytes();
            if bytes <= max_bytes {
                break (batch, bytes);
            }
            let compacted = crate::compact::compact(batch, &mut ctx).map_err(read_error)?;
            let bytes = compacted.nbytes();
            if bytes <= max_bytes {
                break (compacted, bytes);
            }
            if len <= 1 {
                return Err(atoms::resource_limit());
            }
            len /= 2;
        }
    };
    if len < rows {
        tail.start += len;
        stream.tail = Some(tail);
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
        Ok(batch.map(|(array, nbytes)| EncodedArray::with_nbytes(array, nbytes)))
    })
}

/// Returns the next batch without a job when its rows are already decoded, or nil.
#[rustler::nif]
fn cursor_ready(env: Env<'_>, cursor: ResourceArc<Cursor>) -> Term<'_> {
    guarded(env, || ready_batch(env, cursor))
}

fn ready_batch(env: Env, cursor: ResourceArc<Cursor>) -> Result<Option<EncodedArray>, Atom> {
    cursor.check_owner(env.pid())?;
    let mut state = cursor.state.lock().map_err(|_| atoms::internal())?;
    let CursorState::Ready(source) = &mut *state else {
        return Ok(None);
    };
    match source.ready(cursor.batch_size, cursor.max_bytes) {
        None => Ok(None),
        Some(Ok((array, nbytes))) => Ok(Some(EncodedArray::with_nbytes(array, nbytes))),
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
