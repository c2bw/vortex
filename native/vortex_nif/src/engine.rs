//! Shared Vortex engine entry points, usable without ERTS.

use std::num::NonZeroUsize;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use futures::stream::BoxStream;
use futures::{Stream, StreamExt};
use vortex::VortexSessionDefault;
use vortex::array::arrays::ChunkedArray;
use vortex::array::optimizer::ArrayOptimizer;
use vortex::array::stream::{ArrayStream, ArrayStreamAdapter, ArrayStreamExt, SendableArrayStream};
use vortex::array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex::buffer::{Buffer, ByteBuffer, ByteBufferMut};
use vortex::dtype::{DType, FieldNames, Nullability};
use vortex::error::{VortexError, VortexResult};
use vortex::expr::{BoundExpression, bound::pack as bound_pack, col, gt_eq, lit, root, select};
use vortex::file::{OpenOptionsSessionExt, VortexFile, VortexWriteOptions};
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::LayoutReaderRef;
use vortex::layout::scan::scan_builder::ScanBuilder;
use vortex::layout::scan::split_by::DEFAULT_MAX_SPLIT_ROWS;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::session::VortexSession;

use crate::compact::{
    compact, compact_cut, compact_sparse_with_bytes, decodes_within, is_sparse_with_bytes,
};
use crate::selection::Selection;
use crate::shared_reads::{Readers, Watch};
use crate::splits::{Ahead, Splits};

#[derive(Debug)]
pub enum EngineError {
    ResourceLimit,
    OutOfBounds,
    Overflow,
    Cancelled,
    Internal,
    Vortex(VortexError),
}

pub fn session() -> VortexSession {
    let session = VortexSession::default().with_tokio();
    // Unknown extension dtypes open as foreign placeholders that keep their ID, metadata and
    // storage instead of failing the whole file.
    session.allow_unknown();
    {
        use vortex::array::session::SessionRegisterExt;
        session.register_scalar_fn(crate::guard::NonZero);
        session.register_scalar_fn(crate::functions::Call);
    }
    crate::sparse::initialize(&session);
    session
}

pub async fn open_path(session: &VortexSession, path: &Path) -> VortexResult<VortexFile> {
    session
        .open_options()
        .without_segment_cache()
        .open_path(path)
        .await
}

pub fn open_buffer(
    session: &VortexSession,
    bytes: impl Into<ByteBuffer>,
) -> VortexResult<VortexFile> {
    session
        .open_options()
        .without_segment_cache()
        .open_buffer(bytes)
}

pub fn projected(file: &VortexFile, names: Vec<String>) -> VortexResult<BoundExpression> {
    let names = FieldNames::from_iter(names.iter().map(String::as_str));
    select(names, root()).bind(file.dtype())
}

pub fn reference_scan(file: &VortexFile) -> VortexResult<SendableArrayStream> {
    let filter = gt_eq(col("status"), lit(500u16)).bind(file.dtype())?;
    let projection = projected(file, vec!["id".into()])?;
    Ok(ArrayStreamExt::boxed(
        file.scan()?
            .with_filter(filter)
            .with_projection(projection)
            .into_array_stream()?,
    ))
}

pub async fn to_bytes(options: VortexWriteOptions, data: ArrayRef) -> VortexResult<ByteBuffer> {
    let mut bytes = ByteBufferMut::empty();
    options.write(&mut bytes, data.to_array_stream()).await?;
    Ok(bytes.freeze())
}

pub fn schema_fields(dtype: &DType) -> Option<impl Iterator<Item = (&str, DType)>> {
    let fields = dtype.as_struct_fields_opt()?;
    Some(
        fields
            .names()
            .iter()
            .map(|name| name.as_ref())
            .zip(fields.fields()),
    )
}

/// Shared bounded stream collector used by both the NIF and Layer B benchmarks.
///
/// With `sparse` set, chunks that keep far more memory alive than their rows need are compacted
/// first, so the byte budget measures what the result retains.
pub async fn collect_bounded(
    stream: SendableArrayStream,
    max_rows: u64,
    max_bytes: u64,
    sparse: Option<&VortexSession>,
) -> Result<ArrayRef, EngineError> {
    collect_bounded_with_nbytes(stream, max_rows, max_bytes, sparse)
        .await
        .map(|(array, _)| array)
}

/// Like [`collect_bounded`], also returning the exact retained `nbytes()` of the collected array.
pub async fn collect_bounded_with_nbytes(
    mut stream: SendableArrayStream,
    max_rows: u64,
    max_bytes: u64,
    sparse: Option<&VortexSession>,
) -> Result<(ArrayRef, u64), EngineError> {
    let dtype = stream.dtype().clone();
    if let Some(session) = sparse {
        let mut stream = compact_batches(stream, session.clone());
        let mut rows = 0u64;
        let mut bytes = 0u64;
        let mut retained_bytes = 0u64;
        let mut chunks = Vec::new();
        while let Some(batch) = stream.next().await {
            let (batch, batch_bytes) = batch?;
            rows = rows.saturating_add(batch.len() as u64);
            bytes = bytes.saturating_add(batch_bytes);
            if rows > max_rows || bytes > max_bytes || chunks.len() >= 65_536 {
                return Err(EngineError::ResourceLimit);
            }
            if !batch.is_empty() {
                retained_bytes = retained_bytes.saturating_add(batch_bytes);
                chunks.push(batch);
            }
        }
        return finish_chunks(chunks, dtype, retained_bytes);
    }
    let mut rows = 0u64;
    let mut bytes = 0u64;
    let mut retained_bytes = 0u64;
    let mut chunks = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(EngineError::Vortex)?;
        let batch_bytes = batch.nbytes();
        rows = rows.saturating_add(batch.len() as u64);
        bytes = bytes.saturating_add(batch_bytes);
        if rows > max_rows || bytes > max_bytes || chunks.len() >= 65_536 {
            return Err(EngineError::ResourceLimit);
        }
        if !batch.is_empty() {
            retained_bytes = retained_bytes.saturating_add(batch_bytes);
            chunks.push(batch);
        }
    }
    finish_chunks(chunks, dtype, retained_bytes)
}

async fn collect_sized_stream(
    stream: impl Stream<Item = VortexResult<(ArrayRef, u64)>>,
    dtype: DType,
    max_rows: u64,
    max_bytes: u64,
) -> Result<(ArrayRef, u64), EngineError> {
    let mut stream = std::pin::pin!(stream);
    let mut rows = 0u64;
    let mut bytes = 0u64;
    let mut retained_bytes = 0u64;
    let mut chunks = Vec::new();
    while let Some(item) = stream.next().await {
        let (batch, batch_bytes) = item.map_err(EngineError::Vortex)?;
        rows = rows.saturating_add(batch.len() as u64);
        bytes = bytes.saturating_add(batch_bytes);
        if rows > max_rows || bytes > max_bytes || chunks.len() >= 65_536 {
            return Err(EngineError::ResourceLimit);
        }
        if !batch.is_empty() {
            retained_bytes = retained_bytes.saturating_add(batch_bytes);
            chunks.push(batch);
        }
    }
    finish_chunks(chunks, dtype, retained_bytes)
}

/// Collects `wanted` rows from `start` on, of which the first and the last batch may be a part of a
/// block. Those are compacted if they are a small part, or if the result is over budget without.
async fn collect_cut_stream(
    mut stream: SendableArrayStream,
    file: &VortexFile,
    (start, wanted): (u64, u64),
    max_rows: u64,
    max_bytes: u64,
) -> Result<(ArrayRef, u64), EngineError> {
    let dtype = stream.dtype().clone();
    let session = file.session();
    // Reading these takes longer than reading a few numbers, which do not need them.
    let mut splits: Option<Vec<Range<u64>>> = None;
    let mut block_rows = |rows: Range<u64>| -> VortexResult<u64> {
        if splits.is_none() {
            splits = Some(file.splits()?);
        }
        Ok(splits.as_deref().map_or(0, |splits| covering(splits, rows)))
    };
    let mut end = start;
    let mut bytes = 0u64;
    let mut chunks: Vec<ArrayRef> = Vec::new();
    // The size and rows of each chunk, and whether it was compacted.
    let mut parts: Vec<(u64, Range<u64>, bool)> = Vec::new();
    while let Some(batch) = stream.next().await {
        let mut batch = batch.map_err(EngineError::Vortex)?;
        if batch.is_empty() {
            continue;
        }
        let rows = end..end.saturating_add(batch.len() as u64);
        end = rows.end;
        if end - start > max_rows || chunks.len() >= 65_536 {
            return Err(EngineError::ResourceLimit);
        }
        let compacted = compact_cut(session, &batch, batch.len() as u64 == wanted, || {
            block_rows(rows.clone())
        })
        .map_err(EngineError::Vortex)?;
        let small = compacted.is_some();
        let size = match compacted {
            Some((compacted, size)) => {
                batch = compacted;
                size
            }
            None => batch.nbytes(),
        };
        chunks.push(batch);
        parts.push((size, rows, small));
        bytes = bytes.saturating_add(size);
        for index in [0, chunks.len() - 1] {
            let (size, rows, small) = &mut parts[index];
            if bytes <= max_bytes || *small {
                continue;
            }
            let part = chunks[index].len() as u64;
            if block_rows(rows.clone()).map_err(EngineError::Vortex)? <= part
                || !decodes_within(&chunks[index], max_bytes)
            {
                continue;
            }
            *small = true;
            let mut ctx = session.create_execution_ctx();
            let compacted =
                compact(chunks[index].clone(), &mut ctx).map_err(EngineError::Vortex)?;
            let less = compacted.nbytes();
            if less < *size {
                bytes = bytes - *size + less;
                *size = less;
                chunks[index] = compacted;
            }
        }
        if bytes > max_bytes {
            return Err(EngineError::ResourceLimit);
        }
    }
    finish_chunks(chunks, dtype, bytes)
}

/// Rows of the blocks that hold `rows`.
fn covering(splits: &[Range<u64>], rows: Range<u64>) -> u64 {
    let first = splits.partition_point(|split| split.end <= rows.start);
    let last = splits.partition_point(|split| split.start < rows.end);
    match (
        splits.get(first),
        last.checked_sub(1).and_then(|i| splits.get(i)),
    ) {
        (Some(first), Some(last)) => last.end.saturating_sub(first.start),
        _ => 0,
    }
}

fn finish_chunks(
    mut chunks: Vec<ArrayRef>,
    dtype: DType,
    retained_bytes: u64,
) -> Result<(ArrayRef, u64), EngineError> {
    if chunks.len() == 1 {
        return Ok((chunks.pop().ok_or(EngineError::Internal)?, retained_bytes));
    }
    let array = ChunkedArray::try_new(chunks, dtype)
        .map(IntoArray::into_array)
        .map_err(EngineError::Vortex)?;
    Ok((array, retained_bytes))
}

/// Compacts sparse batches on the runtime's workers, in order. One at a time would undo the
/// parallelism of the scan.
fn compact_batches(
    stream: SendableArrayStream,
    session: VortexSession,
) -> BoxStream<'static, Result<(ArrayRef, u64), EngineError>> {
    let workers = tokio::runtime::Handle::current().metrics().num_workers();
    stream
        .map(move |batch| {
            let session = session.clone();
            async move {
                let batch = batch.map_err(EngineError::Vortex)?;
                let retained = batch.nbytes();
                if !is_sparse_with_bytes(&batch, retained) {
                    return Ok((batch, retained));
                }
                tokio::spawn(async move { compact_sparse_with_bytes(&session, batch) })
                    .await
                    .map_err(|_| EngineError::Internal)?
                    .map_err(EngineError::Vortex)
            }
        })
        .buffered(workers)
        .boxed()
}

/// Stored bytes of the file's largest row split: an estimate of what one split read ahead of
/// its consumer retains.
pub fn split_bytes(file: &VortexFile) -> VortexResult<u64> {
    let stored: u64 = file
        .footer()
        .segment_map()
        .iter()
        .map(|segment| u64::from(segment.length))
        .sum();
    let rows = file
        .splits()?
        .iter()
        .map(|split| split.end - split.start)
        .max()
        .unwrap_or(0);
    let bytes = u128::from(stored) * u128::from(rows) / u128::from(file.row_count().max(1));
    Ok(u64::try_from(bytes).unwrap_or(u64::MAX))
}

/// Builds the production scan stream with explicit concurrency and optional split cap.
///
/// Pull cursors pass a small bound because upstream decodes that many splits ahead of the
/// consumer; eager `scan_collect` and `scan_count` pass `None` to allow split pipelining
/// while `collect_bounded` enforces row/byte limits and cancellation.
pub fn scan_stream(
    file: &VortexFile,
    reader: LayoutReaderRef,
    filter: Option<&BoundExpression>,
    projection: &BoundExpression,
    range: Option<&Range<u64>>,
    limit: Option<u64>,
    max_splits_in_flight: Option<usize>,
) -> Result<SendableArrayStream, EngineError> {
    if limit == Some(0) || range.is_some_and(Range::is_empty) || file.row_count() == 0 {
        return Ok(ArrayStreamExt::boxed(ArrayStreamAdapter::new(
            projection.dtype().clone(),
            futures::stream::empty(),
        )));
    }
    let mut builder = ScanBuilder::new(file.session().clone(), reader)
        .with_some_max_splits_in_flight(max_splits_in_flight.and_then(NonZeroUsize::new))
        .with_projection(projection.clone())
        .with_some_filter(filter.cloned())
        .with_some_limit(limit);
    if let Some(range) = range {
        builder = builder.with_row_range(range.clone());
    }
    Ok(ArrayStreamExt::boxed(
        builder.into_array_stream().map_err(EngineError::Vortex)?,
    ))
}

/// Shared production scan collection used by both `scan_collect` NIF and Layer B.
pub async fn scan_collect(
    file: &VortexFile,
    filter: Option<&BoundExpression>,
    projection: &BoundExpression,
    range: Option<&Range<u64>>,
    limit: Option<u64>,
    limits: (u64, u64),
) -> Result<ArrayRef, EngineError> {
    let readers = Readers::alone(Arc::new(file.clone()));
    scan_collect_with_nbytes(&readers, filter, projection, range, limit, limits)
        .await
        .map(|(array, _)| array)
}

/// Like [`scan_collect`], also returning the exact retained `nbytes()` of the collected array.
/// Fuses sparse compaction and `nbytes()` calculation directly into `ScanBuilder::map` so both
/// run in parallel on the scan's split worker tasks.
pub async fn scan_collect_with_nbytes(
    readers: &Arc<Readers>,
    filter: Option<&BoundExpression>,
    projection: &BoundExpression,
    range: Option<&Range<u64>>,
    limit: Option<u64>,
    limits: (u64, u64),
) -> Result<(ArrayRef, u64), EngineError> {
    let file = readers.file();
    let dtype = projection.dtype().clone();
    if limit == Some(0) || range.is_some_and(Range::is_empty) || file.row_count() == 0 {
        let empty = ChunkedArray::try_new(Vec::new(), dtype)
            .map(IntoArray::into_array)
            .map_err(EngineError::Vortex)?;
        return Ok((empty, 0));
    }
    if filter.is_none() && (range.is_some() || limit.is_some()) {
        let rows = range.cloned().unwrap_or(0..file.row_count());
        let wanted = (rows.end - rows.start).min(limit.unwrap_or(u64::MAX));
        let mut attempts = Attempts::new(readers);
        loop {
            let reader = attempts.reader()?;
            let result = async {
                let stream = scan_stream(file, reader, None, projection, range, limit, None)?;
                collect_cut_stream(stream, file, (rows.start, wanted), limits.0, limits.1).await
            }
            .await;
            if attempts.is_final(&result) {
                return result;
            }
        }
    }
    if let (Some(filter), Some(limit)) = (filter, limit) {
        let range = range.cloned().unwrap_or(0..file.row_count());
        let ahead = ahead_to_limit(limit);
        let splits = limited_splits(readers, filter, projection.clone(), range, limit, ahead);
        let session = file.session().clone();
        let stream = futures::stream::try_unfold((splits, limit), move |(mut splits, left)| {
            let session = session.clone();
            async move {
                if left == 0 {
                    return Ok(None);
                }
                let Some(batch) = splits.next().await.transpose()? else {
                    return Ok(None);
                };
                let batch = first_rows(&session, batch, left)?;
                let rows = batch.0.len() as u64;
                let left = left - rows;
                splits.need(splits_for(left, rows));
                Ok(Some((batch, (splits, left))))
            }
        });
        return collect_sized_stream(stream, dtype, limits.0, limits.1).await;
    }
    let mut attempts = Attempts::new(readers);
    loop {
        let reader = attempts.reader()?;
        let result = async {
            let mut builder = ScanBuilder::new(file.session().clone(), reader)
                .with_projection(projection.clone())
                .with_some_filter(filter.cloned());
            if let Some(range) = range {
                builder = builder.with_row_range(range.clone());
            }
            let session = filter.map(|_| file.session().clone());
            let stream = builder
                .map(move |batch| match &session {
                    Some(session) => compact_sparse_with_bytes(session, batch),
                    None => {
                        let bytes = batch.nbytes();
                        Ok((batch, bytes))
                    }
                })
                .into_stream()
                .map_err(EngineError::Vortex)?;
            collect_sized_stream(stream, dtype.clone(), limits.0, limits.1).await
        }
        .await;
        if attempts.is_final(&result) {
            return result;
        }
    }
}

/// Runs a query with the readers of a file. If it fails, and that may come from a read that
/// another query has started, it runs again with its own readers.
struct Attempts<'a> {
    readers: &'a Arc<Readers>,
    watch: Option<Watch>,
    last: bool,
}

impl<'a> Attempts<'a> {
    fn new(readers: &'a Arc<Readers>) -> Self {
        Self {
            readers,
            watch: None,
            last: false,
        }
    }

    fn reader(&mut self) -> Result<LayoutReaderRef, EngineError> {
        let lease = if self.last {
            self.readers.apart().get()
        } else {
            self.readers.get()
        };
        let lease = lease.map_err(EngineError::Vortex)?;
        self.watch = Some(lease.watch());
        Ok(lease.reader().clone())
    }

    fn is_final<T>(&mut self, result: &Result<T, EngineError>) -> bool {
        let failed = matches!(result, Err(EngineError::Vortex(_)));
        let others = self.watch.as_ref().is_some_and(Watch::may_fail_for_others);
        !failed || !others || std::mem::replace(&mut self.last, true)
    }
}

/// The splits that upstream decodes at a time.
pub fn most_splits() -> usize {
    4 * std::thread::available_parallelism().map_or(1, NonZeroUsize::get)
}

/// The splits of a scan that ends at a limit which its filter may reach soon, or never. Few start
/// at first, and in the end as many as in a scan without a limit.
fn ahead_to_limit(limit: u64) -> Ahead {
    let most = most_splits();
    // It takes at least this many.
    let first = usize::try_from(limit.div_ceil(DEFAULT_MAX_SPLIT_ROWS)).unwrap_or(usize::MAX);
    Ahead {
        first,
        most,
        known: 1,
    }
}

/// How many splits it takes for `left` more rows, if they are like the one that had `rows`.
pub fn splits_for(left: u64, rows: u64) -> usize {
    usize::try_from(left.div_ceil(rows.max(1))).unwrap_or(usize::MAX)
}

/// The rows that pass a filter, by split, compacted if they are sparse. No split returns more than
/// `limit`, but all of them together can.
fn limited_splits(
    readers: &Arc<Readers>,
    filter: &BoundExpression,
    projection: BoundExpression,
    range: Range<u64>,
    limit: u64,
    ahead: Ahead,
) -> Splits<(ArrayRef, u64)> {
    let session = readers.file().session().clone();
    Splits::new(
        readers,
        Some(filter),
        projection,
        range,
        ahead,
        move |batch| {
            let batch = cut(&session, batch, limit)?;
            compact_sparse_with_bytes(&session, batch)
        },
    )
}

/// The first `rows` rows of a batch, as their encodings store them. Without that step, encoded
/// rows count with all that they were cut from, and are decoded because of it.
pub fn cut(session: &VortexSession, batch: ArrayRef, rows: u64) -> VortexResult<ArrayRef> {
    if batch.len() as u64 <= rows {
        return Ok(batch);
    }
    batch.slice(0..rows as usize)?.optimize_ctx(session)
}

/// The first `rows` rows of a batch and their bytes.
pub fn first_rows(
    session: &VortexSession,
    (batch, bytes): (ArrayRef, u64),
    rows: u64,
) -> VortexResult<(ArrayRef, u64)> {
    if batch.len() as u64 <= rows {
        return Ok((batch, bytes));
    }
    compact_sparse_with_bytes(session, cut(session, batch, rows)?)
}

/// The count of the `scan_count` NIF, for Layer B.
pub async fn scan_count(
    file: &VortexFile,
    filter: Option<&BoundExpression>,
    range: Option<&Range<u64>>,
    limit: Option<u64>,
) -> Result<u64, EngineError> {
    let readers = Readers::alone(Arc::new(file.clone()));
    count_rows(&readers, filter, range, limit).await
}

pub async fn count_rows(
    readers: &Arc<Readers>,
    filter: Option<&BoundExpression>,
    range: Option<&Range<u64>>,
    limit: Option<u64>,
) -> Result<u64, EngineError> {
    let file = readers.file();
    if limit == Some(0) || range.is_some_and(Range::is_empty) || file.row_count() == 0 {
        return Ok(0);
    }
    if filter.is_none() {
        let rows = range.map_or_else(|| file.row_count(), |r| r.end - r.start);
        return Ok(rows.min(limit.unwrap_or(u64::MAX)));
    }
    let empty_pack = bound_pack(
        std::iter::empty::<(String, BoundExpression)>(),
        Nullability::NonNullable,
    );
    if let Some(limit) = limit {
        let range = range.cloned().unwrap_or(0..file.row_count());
        let ahead = ahead_to_limit(limit);
        let count = |batch: ArrayRef| Ok(batch.len() as u64);
        let mut splits = Splits::new(readers, filter, empty_pack, range, ahead, count);
        let mut rows = 0u64;
        while rows < limit
            && let Some(count) = splits.next().await
        {
            let count = count.map_err(EngineError::Vortex)?;
            rows = rows.saturating_add(count);
            splits.need(splits_for(limit.saturating_sub(rows), count));
        }
        return Ok(rows.min(limit));
    }
    let mut attempts = Attempts::new(readers);
    loop {
        let reader = attempts.reader()?;
        let result = async {
            let mut builder = ScanBuilder::new(file.session().clone(), reader)
                .with_projection(empty_pack.clone())
                .with_some_filter(filter.cloned())
                .with_ordered(false);
            if let Some(range) = range {
                builder = builder.with_row_range(range.clone());
            }
            let stream = builder
                .map(|batch| Ok(batch.len() as u64))
                .into_stream()
                .map_err(EngineError::Vortex)?;
            let mut stream = std::pin::pin!(stream);
            let mut rows = 0u64;
            while let Some(count) = stream.next().await {
                rows = rows
                    .checked_add(count.map_err(EngineError::Vortex)?)
                    .ok_or(EngineError::Overflow)?;
            }
            Ok(rows)
        }
        .await;
        if attempts.is_final(&result) {
            return result;
        }
    }
}

/// The take of the `file_take` NIF from a local file, for Layer B.
pub async fn file_take(
    session: &VortexSession,
    file: &VortexFile,
    selection: &Selection,
    limits: (u64, u64),
) -> Result<ArrayRef, EngineError> {
    let splits = Some(LOCAL_TAKE_SPLITS);
    file_take_with_cancel(session, file, selection, limits, splits, None).await
}

/// The splits that a take from a local file decodes at a time, at most. Rows far apart each need a
/// whole chunk decoded, and by default four of those are in progress for each CPU. On 24 CPUs this
/// bound held a third less memory in large files at the same speed; 16 was up to 40% slower.
/// Filtered scans were slower with any bound.
pub const LOCAL_TAKE_SPLITS: usize = 32;

pub async fn file_take_with_cancel(
    session: &VortexSession,
    file: &VortexFile,
    selection: &Selection,
    limits: (u64, u64),
    max_splits_in_flight: Option<usize>,
    cancelled: Option<&AtomicBool>,
) -> Result<ArrayRef, EngineError> {
    file_take_with_cancel_with_nbytes(
        session,
        &Readers::alone(Arc::new(file.clone())),
        selection,
        limits,
        max_splits_in_flight,
        cancelled,
    )
    .await
    .map(|(array, _)| array)
}

/// Like [`file_take_with_cancel`], fusing sparse compaction into `ScanBuilder::map` and returning
/// the exact retained `nbytes()` of the restored array.
pub async fn file_take_with_cancel_with_nbytes(
    session: &VortexSession,
    readers: &Arc<Readers>,
    selection: &Selection,
    limits: (u64, u64),
    max_splits_in_flight: Option<usize>,
    cancelled: Option<&AtomicBool>,
) -> Result<(ArrayRef, u64), EngineError> {
    let dtype = readers.file().dtype().clone();
    if selection.sorted.is_empty() {
        let empty = ChunkedArray::try_new(Vec::new(), dtype)
            .map(IntoArray::into_array)
            .map_err(EngineError::Vortex)?;
        return Ok((empty, 0));
    }
    let rows = selection.sorted.clone();
    let all = BoundExpression::new_root(dtype);
    let mut attempts = Attempts::new(readers);
    let (unique, unique_bytes) = loop {
        let reader = attempts.reader()?;
        let result = async {
            let (all, rows) = (all.clone(), rows.clone());
            read_rows(session, reader, all, rows, limits, max_splits_in_flight).await
        }
        .await;
        if attempts.is_final(&result) {
            break result?;
        }
    };
    selection.restore_with_cancel_with_bytes(session, unique, unique_bytes, limits.1, cancelled)
}

/// Reads fields of the rows at some positions, which are in ascending order without duplicates.
pub async fn rows_at(
    session: &VortexSession,
    file: &VortexFile,
    projection: BoundExpression,
    rows: Buffer<u64>,
    limits: (u64, u64),
    max_splits_in_flight: Option<usize>,
) -> Result<(ArrayRef, u64), EngineError> {
    let reader = file.layout_reader().map_err(EngineError::Vortex)?;
    read_rows(
        session,
        reader,
        projection,
        rows,
        limits,
        max_splits_in_flight,
    )
    .await
}

async fn read_rows(
    session: &VortexSession,
    reader: LayoutReaderRef,
    projection: BoundExpression,
    rows: Buffer<u64>,
    limits: (u64, u64),
    max_splits_in_flight: Option<usize>,
) -> Result<(ArrayRef, u64), EngineError> {
    let dtype = projection.dtype().clone();
    let rows = StrictSortedBuffer::try_new(rows).map_err(|_| EngineError::Internal)?;
    let compact_session = session.clone();
    let stream = ScanBuilder::new(session.clone(), reader)
        .with_projection(projection)
        .with_row_indices(rows)
        .with_some_max_splits_in_flight(max_splits_in_flight.and_then(NonZeroUsize::new))
        .map(move |batch| compact_sparse_with_bytes(&compact_session, batch))
        .into_stream()
        .map_err(EngineError::Vortex)?;
    collect_sized_stream(stream, dtype, limits.0, limits.1).await
}

/// Shared production in-memory array take used by both `array_take` NIF and Layer B.
pub fn array_take(
    session: &VortexSession,
    array: &ArrayRef,
    indices: Vec<u64>,
    limits: (u64, u64),
) -> Result<ArrayRef, EngineError> {
    let selection = Selection::new(indices, array.len() as u64, limits)?;
    let (unique, unique_bytes) = array
        .take(selection.sorted_array())
        .and_then(|unique| compact_sparse_with_bytes(session, unique))
        .map_err(EngineError::Vortex)?;
    selection
        .restore_with_cancel_with_bytes(session, unique, unique_bytes, limits.1, None)
        .map(|(restored, _)| restored)
}
