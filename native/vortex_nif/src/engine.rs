//! Shared Vortex engine entry points, usable without ERTS.

use std::num::NonZeroUsize;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use futures::StreamExt;
use futures::stream::BoxStream;
use vortex::VortexSessionDefault;
use vortex::array::arrays::ChunkedArray;
use vortex::array::stream::{ArrayStream, ArrayStreamAdapter, ArrayStreamExt, SendableArrayStream};
use vortex::array::{ArrayRef, IntoArray};
use vortex::buffer::{ByteBuffer, ByteBufferMut};
use vortex::dtype::{DType, FieldNames, Nullability};
use vortex::error::{VortexError, VortexResult};
use vortex::expr::{BoundExpression, bound::pack as bound_pack, col, gt_eq, lit, root, select};
use vortex::file::{OpenOptionsSessionExt, VortexFile, VortexWriteOptions};
use vortex::io::session::RuntimeSessionExt;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;
use vortex::session::VortexSession;

use crate::compact::{compact_sparse, is_sparse};
use crate::selection::Selection;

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

pub async fn to_bytes(options: VortexWriteOptions, data: ArrayRef) -> VortexResult<Vec<u8>> {
    let mut bytes = ByteBufferMut::empty();
    options.write(&mut bytes, data.to_array_stream()).await?;
    Ok(bytes.as_slice().to_vec())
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
    let mut rows = 0u64;
    let mut bytes = 0u64;
    let mut chunks = Vec::new();
    let dtype = stream.dtype().clone();
    let mut stream = match sparse {
        Some(session) => compact_batches(stream, session.clone()),
        None => stream
            .map(|batch| batch.map_err(EngineError::Vortex))
            .boxed(),
    };
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        rows = rows.saturating_add(batch.len() as u64);
        bytes = bytes.saturating_add(batch.nbytes());
        if rows > max_rows || bytes > max_bytes || chunks.len() >= 65_536 {
            return Err(EngineError::ResourceLimit);
        }
        if !batch.is_empty() {
            chunks.push(batch);
        }
    }
    if chunks.len() == 1 {
        return chunks.pop().ok_or(EngineError::Internal);
    }
    ChunkedArray::try_new(chunks, dtype)
        .map(IntoArray::into_array)
        .map_err(EngineError::Vortex)
}

/// Compacts sparse batches on the runtime's workers, in order. One at a time would undo the
/// parallelism of the scan.
fn compact_batches(
    stream: SendableArrayStream,
    session: VortexSession,
) -> BoxStream<'static, Result<ArrayRef, EngineError>> {
    let workers = tokio::runtime::Handle::current().metrics().num_workers();
    stream
        .map(move |batch| {
            let session = session.clone();
            async move {
                let batch = batch.map_err(EngineError::Vortex)?;
                if !is_sparse(&batch) {
                    return Ok(batch);
                }
                tokio::spawn(async move { compact_sparse(&session, batch) })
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
    filter: Option<&BoundExpression>,
    projection: &BoundExpression,
    range: Option<&Range<u64>>,
    limit: Option<u64>,
    count_only: bool,
    max_splits_in_flight: Option<usize>,
) -> Result<SendableArrayStream, EngineError> {
    let projection = if count_only {
        bound_pack(
            std::iter::empty::<(String, BoundExpression)>(),
            Nullability::NonNullable,
        )
    } else {
        projection.clone()
    };
    if limit == Some(0) || range.is_some_and(Range::is_empty) || file.row_count() == 0 {
        return Ok(ArrayStreamExt::boxed(ArrayStreamAdapter::new(
            projection.dtype().clone(),
            futures::stream::empty(),
        )));
    }
    let mut builder = file
        .scan()
        .map_err(EngineError::Vortex)?
        .with_some_max_splits_in_flight(max_splits_in_flight.and_then(NonZeroUsize::new))
        .with_projection(projection)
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
    let stream = scan_stream(file, filter, projection, range, limit, false, None)?;
    let sparse = filter.map(|_| file.session());
    collect_bounded(stream, limits.0, limits.1, sparse).await
}

/// Shared production scan count used by both `scan_count` NIF and Layer B.
pub async fn scan_count(
    file: &VortexFile,
    filter: Option<&BoundExpression>,
    range: Option<&Range<u64>>,
    limit: Option<u64>,
) -> Result<u64, EngineError> {
    if filter.is_none() {
        let rows = range.map_or_else(|| file.row_count(), |r| r.end - r.start);
        return Ok(rows.min(limit.unwrap_or(u64::MAX)));
    }
    let dummy_proj = bound_pack(
        std::iter::empty::<(String, BoundExpression)>(),
        Nullability::NonNullable,
    );
    let mut stream = scan_stream(file, filter, &dummy_proj, range, limit, true, None)?;
    let mut rows = 0u64;
    while let Some(batch) = stream.next().await {
        rows = rows
            .checked_add(batch.map_err(EngineError::Vortex)?.len() as u64)
            .ok_or(EngineError::Overflow)?;
    }
    Ok(rows)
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
    if selection.sorted.is_empty() {
        let stream = ArrayStreamExt::boxed(ArrayStreamAdapter::new(
            file.dtype().clone(),
            futures::stream::empty(),
        ));
        return collect_bounded(stream, limits.0, limits.1, None).await;
    }
    let sorted_buffer =
        StrictSortedBuffer::try_new(selection.sorted.clone()).map_err(|_| EngineError::Internal)?;
    let builder = file
        .scan()
        .map_err(EngineError::Vortex)?
        .with_row_indices(sorted_buffer)
        .with_some_max_splits_in_flight(max_splits_in_flight.and_then(NonZeroUsize::new));
    let stream = ArrayStreamExt::boxed(builder.into_array_stream().map_err(EngineError::Vortex)?);
    let unique = collect_bounded(stream, limits.0, limits.1, Some(session)).await?;
    selection.restore_with_cancel(session, unique, limits.1, cancelled)
}

/// Shared production in-memory array take used by both `array_take` NIF and Layer B.
pub fn array_take(
    session: &VortexSession,
    array: &ArrayRef,
    indices: Vec<u64>,
    limits: (u64, u64),
) -> Result<ArrayRef, EngineError> {
    let selection = Selection::new(indices, array.len() as u64, limits)?;
    let unique = array
        .take(selection.sorted_array())
        .and_then(|unique| compact_sparse(session, unique))
        .map_err(EngineError::Vortex)?;
    selection.restore(session, unique, limits.1)
}
