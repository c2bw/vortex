mod aggregate;
mod allocator;
mod arrays;
mod arrow;
mod arrow_view;
mod buffers;
mod calendar;
pub mod compact;
mod compute;
mod convert;
mod crew;
mod distinct;
pub mod engine;
mod expr;
mod functions;
mod group;
mod guard;
mod hooks;
mod infer;
mod keys;
mod layout;
mod local;
mod lookup;
mod native_ipc;
mod nesting;
mod order;
mod output;
mod parallel;
mod policy;
mod remote;
mod request;
mod scan;
pub mod selection;
pub mod shared_reads;
mod sorting;
mod sparse;
pub mod splits;
mod stats;
mod structs;
mod sums;
mod text;
mod writer;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::future::BoxFuture;
use rustler::{Atom, Encoder, Env, LocalPid, Resource, ResourceArc, Term};
use vortex::array::buffer::BufferHandle;
use vortex::array::memory::MemorySessionExt;
use vortex::array::stream::ArrayStreamExt;
use vortex::array::{ArrayRef, VortexSessionExecute};
use vortex::buffer::Alignment;
use vortex::error::VortexResult;
use vortex::io::session::RuntimeSessionExt;
use vortex::io::{VortexReadAt, std_file::FileReadAt};

mod atoms {
    rustler::atoms! {
        ok, nil, null, bool, utf8, binary, nullable, struct_ = "struct", list, fixed_size_list,
        u8, u16, u32, u64, i8, i16, i32, i64, f16, f32, f64, nan, infinity, neg_infinity,
        uuid, decimal, timestamp, date, time, duration, extension, ns, us, ms, seconds, days,
        unsupported_type, schema_mismatch, overflow, resource_limit, out_of_bounds,
        expr_root, call, quarter, weekday, week, start_of, time_bucket, change_time_unit, round, floor, ceil, abs, rem, upper, trim, concat, matches, path, literal, eq, neq, gt, gte, lt, lte, logical_and = "and", logical_or = "or", negate, is_null, is_valid, in_set, cast,
        add, subtract, multiply, divide, float_divide, invalid_expression, arithmetic,
        compress, canonicalize, compact, min, max, sum, count, null_count, mean, first, last, count_distinct, key, aggregate, quantile, variance, stddev, exact, inexact, unknown,
        id, encoding, dtype, length, estimated_bytes, children, truncated, shared,
        invalid_key, commit_unknown, source_changed, not_owner, closed, not_found, permission_denied, unsupported_operation, already_exists,
        vortex_reply, vortex_read_started, vortex_barrier, first_poll, delivery, teardown, publication,
        open, working, publishing, durability_unknown, aborted, committed,
        append, footer, close, file_sync, publish, dir_sync, stage_full, task_panic, executor_unavailable, slow_batch, slow_merge, slow_finish, slow_sort, small_top, default, none,
        division_by_zero, depth, nodes, if_else, coalesce, like, ilike, strpos, lower,
        timestamp_to_date, timestamp_to_time, convert_time_zone, replace_time_zone, byte_length, list_length, is_nan, list_contains, type_mismatch, invalid_cast, upstream,
        lz4, zstd, field, operator, left, right, unknown_field, literal_mismatch, infer, pack, exclude, list_sum,
        __struct__, time_zone, true_ = "true", false_ = "false", calendar, year, month, day, hour, minute, second, microsecond, utc_offset, std_offset, sign, coef, exp,
        iso = "Elixir.Calendar.ISO", date_module = "Elixir.Date", time_module = "Elixir.Time",
        naive_module = "Elixir.NaiveDateTime", datetime_module = "Elixir.DateTime", decimal_module = "Elixir.Decimal",
        queue_expired, extra, permit, queued, dtype_mismatch, reason, name, rows, metadata, segments, segment_count, segment_bytes, footer_bytes, statistics, layout, edition, unavailable, busy, cancelled, timeout, internal, invalid_format, io, sent, range,
    }
}

pub(crate) struct Array(pub(crate) ArrayRef, u64, #[allow(dead_code)] stats::Tracked);

impl Array {
    fn new(array: ArrayRef) -> Self {
        let nbytes = array.nbytes();
        Self::with_nbytes(array, nbytes)
    }

    pub(crate) fn with_nbytes(array: ArrayRef, nbytes: u64) -> Self {
        let tracked = stats::Tracked::array(nbytes);
        Self(array, nbytes, tracked)
    }

    fn nbytes(&self) -> u64 {
        self.1
    }
}

pub(crate) struct EncodedArray(pub(crate) ResourceArc<Array>);

impl std::panic::UnwindSafe for EncodedArray {}
impl std::panic::RefUnwindSafe for EncodedArray {}

impl EncodedArray {
    pub(crate) fn new(array: ArrayRef) -> Self {
        Self(ResourceArc::new(Array::new(array)))
    }

    pub(crate) fn with_nbytes(array: ArrayRef, nbytes: u64) -> Self {
        Self(ResourceArc::new(Array::with_nbytes(array, nbytes)))
    }
}

impl Encoder for EncodedArray {
    fn encode<'a>(&self, env: Env<'a>) -> Term<'a> {
        let encoding_id = self.0.0.encoding_id();
        let encoding: &str = encoding_id.as_ref();
        (
            self.0.clone(),
            self.0.0.len(),
            convert::schema(env, self.0.0.dtype(), 0),
            encoding,
            self.0.nbytes(),
        )
            .encode(env)
    }
}

#[rustler::resource_impl]
impl Resource for Array {}

/// Test reader that allows footer discovery and parks the first payload read.
struct GatedReader {
    file: FileReadAt,
    armed: AtomicBool,
    observer: LocalPid,
}

impl VortexReadAt for GatedReader {
    fn concurrency(&self) -> usize {
        1
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        self.file.size()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        if self.armed.load(Ordering::Acquire) {
            let _ = rustler::OwnedEnv::new()
                .send_and_clear(&self.observer, |_| atoms::vortex_read_started());
            return Box::pin(std::future::pending());
        }
        self.file.read_at(offset, length, alignment)
    }
}

#[rustler::nif]
fn reference_submit(
    env: Env,
    path: String,
    owner: LocalPid,
    observer: Option<LocalPid>,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    use vortex::file::OpenOptionsSessionExt;

    request::submit(env, owner, timeout, async move {
        let session = &request::executor()?.session;
        let file = if let Some(observer) = observer {
            let reader = FileReadAt::open_with_allocator(
                Path::new(&path),
                session.handle(),
                session.allocator(),
            )
            .map_err(|_| atoms::io())?;
            let reader = Arc::new(GatedReader {
                file: reader,
                armed: AtomicBool::new(false),
                observer,
            });
            let file = session
                .open_options()
                .without_segment_cache()
                .open_read(reader.clone())
                .await
                .map_err(|_| atoms::invalid_format())?;
            reader.armed.store(true, Ordering::Release);
            file
        } else {
            engine::open_path(session, Path::new(&path))
                .await
                .map_err(|_| atoms::invalid_format())?
        };

        let array = engine::reference_scan(&file)
            .map_err(|_| atoms::invalid_format())?
            .read_all()
            .await
            .map_err(|_| atoms::invalid_format())?;
        Ok(ResourceArc::new(Array::new(array)))
    })
}

#[rustler::nif(schedule = "DirtyCpu")]
fn reference_ids(array: ResourceArc<Array>) -> Result<Vec<u64>, Atom> {
    let session = &request::executor()?.session;
    let mut ctx = session.create_execution_ctx();
    (0..array.0.len())
        .map(|index| {
            let scalar = array
                .0
                .execute_scalar(index, &mut ctx)
                .map_err(|_| atoms::internal())?;
            scalar
                .as_struct()
                .field_by_idx(0)
                .and_then(|field| field.as_primitive().typed_value::<u64>())
                .ok_or_else(atoms::internal)
        })
        .collect()
}

rustler::init!("Elixir.Vortex.Native", load = request::load);
