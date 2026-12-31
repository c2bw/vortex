//! Copies the visible values of an array into new, minimal buffers.
//!
//! Filters, takes and slices are lazy or share buffers upstream, so a handful of rows can keep
//! every buffer of the chunks they came from alive.

use vortex::array::arrays::bool::BoolDataParts;
use vortex::array::arrays::decimal::DecimalDataParts;
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListDataParts};
use vortex::array::arrays::list::ListArraySlotsExt;
use vortex::array::arrays::listview::{
    ListViewArraySlotsExt, ListViewDataParts, ListViewRebuildMode,
};
use vortex::array::arrays::primitive::PrimitiveDataParts;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::struct_::StructDataParts;
use vortex::array::arrays::varbin::{VarBinArrayExt, VarBinArraySlotsExt};
use vortex::array::arrays::varbinview::{BinaryView, VarBinViewDataParts};
use vortex::array::arrays::{
    BoolArray, Constant, DecimalArray, Dict, ExtensionArray, FixedSizeListArray, List, ListView,
    ListViewArray, PrimitiveArray, StructArray, VarBin, VarBinArray, VarBinView, VarBinViewArray,
};
use vortex::array::buffer::BufferHandle;
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex::buffer::{Buffer, ByteBuffer};
use vortex::dtype::DType;
use vortex::encodings::fsst::{FSST, FSSTArrayExt, FSSTArraySlotsExt};
use vortex::encodings::sequence::Sequence;
use vortex::encodings::zstd::Zstd;
use vortex::error::VortexResult;
use vortex::mask::Mask;
use vortex::session::VortexSession;

/// Results smaller than this are returned as they are.
const MIN_RETAINED_BYTES: u64 = 16 * 1024;
/// A compacted copy replaces the original only if it retains at most 1/N of the bytes.
const MIN_REDUCTION: u64 = 2;
/// Minimum slack bytes before detaching an oversized backing allocation.
const MIN_OVERSIZED_SLACK_BYTES: usize = 4096;

/// Replaces a sparse result by a compacted copy when that releases most of its memory. Dense
/// and well-compressed results keep their encodings.
pub fn compact_sparse(session: &VortexSession, array: ArrayRef) -> VortexResult<ArrayRef> {
    compact_sparse_with_bytes(session, array).map(|(array, _)| array)
}

/// Like [`compact_sparse`], returning both the resulting array and its exact `nbytes()` so callers
/// avoid a redundant tree traversal.
pub fn compact_sparse_with_bytes(
    session: &VortexSession,
    array: ArrayRef,
) -> VortexResult<(ArrayRef, u64)> {
    let retained = array.nbytes();
    if !is_sparse_with_bytes(&array, retained) {
        return Ok((array, retained));
    }
    let min_canonical = min_canonical_bytes(array.dtype()).saturating_mul(array.len() as u64);
    let mut ctx = session.create_execution_ctx();
    // When the dtype has an exact canonical byte bound and retained memory is far above it
    // (>= 4x), compaction is guaranteed to shrink the array; skip cloning `array` so Vortex
    // can consume or reuse buffers in-place where possible.
    if has_exact_canonical_bound(array.dtype()) && retained >= min_canonical.saturating_mul(4) {
        let compacted = compact_inner(array, &mut ctx, true)?;
        let compacted_bytes = compacted.nbytes();
        return Ok((compacted, compacted_bytes));
    }
    let compacted = compact_inner(array.clone(), &mut ctx, true)?;
    let compacted_bytes = compacted.nbytes();
    if compacted_bytes.saturating_mul(MIN_REDUCTION) <= retained {
        Ok((compacted, compacted_bytes))
    } else {
        Ok((array, retained))
    }
}

/// Compacts the rows that a range or limit cut from a block, unless they are most of it or keep
/// little memory alive. Returns `None` for rows that are fine as they are. `block_rows` counts the
/// rows of the block, and is only called if that matters. `alone` tells that no other rows are in
/// the result.
pub(crate) fn compact_cut(
    session: &VortexSession,
    array: &ArrayRef,
    alone: bool,
    block_rows: impl FnOnce() -> VortexResult<u64>,
) -> VortexResult<Option<(ArrayRef, u64)>> {
    // A slice of a buffer keeps all of it.
    let retained: u64 = array
        .depth_first_traversal()
        .flat_map(|node| node.buffer_handles())
        .map(|buffer| {
            buffer
                .as_host_opt()
                .map_or(buffer.len(), ByteBuffer::backing_capacity) as u64
        })
        .sum();
    if !is_sparse_with_bytes(array, retained) || !decodes_within(array, retained) {
        return Ok(None);
    }
    // Decoding the ends of a long range of numbers takes a good part of the time to read it, and
    // they hold little beside the rest.
    let share = if alone || !has_exact_canonical_bound(array.dtype()) {
        MIN_REDUCTION
    } else {
        4 * MIN_REDUCTION
    };
    if (array.len() as u64).saturating_mul(share) > block_rows()? {
        return Ok(None);
    }
    let mut ctx = session.create_execution_ctx();
    let compacted = compact_inner(array.clone(), &mut ctx, true)?;
    let bytes = compacted.nbytes();
    // Text can be larger decoded, such as a whole block of it in a range of several.
    let smaller = bytes <= array.nbytes() && bytes.saturating_mul(MIN_REDUCTION) <= retained;
    Ok(smaller.then_some((compacted, bytes)))
}

/// Whether compaction can release enough of the `retained` bytes to be worth trying.
#[inline]
pub(crate) fn is_sparse_with_bytes(array: &ArrayRef, retained: u64) -> bool {
    retained >= MIN_RETAINED_BYTES
        && min_canonical_bytes(array.dtype())
            .saturating_mul(array.len() as u64)
            .saturating_mul(MIN_REDUCTION)
            <= retained
}

/// Whether `min_canonical_bytes` closely reflects the true canonical byte size per row
/// (no variable-width payloads, decimals, or bit-packed bools whose canonical size can exceed
/// the lower bound).
fn has_exact_canonical_bound(dtype: &DType) -> bool {
    match dtype {
        DType::Primitive(..) | DType::FixedSizeBinary(..) => true,
        DType::FixedSizeList(child, _, _) => has_exact_canonical_bound(child),
        DType::Struct(fields, _) => {
            fields.nfields() > 0
                && fields
                    .fields()
                    .all(|field| has_exact_canonical_bound(&field))
        }
        DType::Extension(ext) => has_exact_canonical_bound(ext.storage_dtype()),
        _ => false,
    }
}

/// Lower bound of the canonical bytes per row, which bounds the work spent on compaction.
fn min_canonical_bytes(dtype: &DType) -> u64 {
    match dtype {
        DType::Primitive(ptype, _) => ptype.byte_width() as u64,
        DType::Decimal(..) => 1,
        DType::Utf8(_) | DType::Binary(_) | DType::List(..) => 16,
        DType::FixedSizeBinary(size, _) => u64::from(*size),
        DType::FixedSizeList(child, size, _) => {
            min_canonical_bytes(child).saturating_mul(u64::from(*size))
        }
        DType::Struct(fields, _) => fields
            .fields()
            .map(|field| min_canonical_bytes(&field))
            .fold(0, u64::saturating_add),
        DType::Extension(ext) => min_canonical_bytes(ext.storage_dtype()),
        _ => 0,
    }
}

/// Whether decoding `array` is unlikely to need far more memory than `bytes`. Encodings of
/// repeated values can be tiny beside what they stand for.
pub(crate) fn decodes_within(array: &ArrayRef, bytes: u64) -> bool {
    min_canonical_bytes(array.dtype()).saturating_mul(array.len() as u64) / 4 <= bytes
}

/// The bytes of the rows of `array` once decoded, without those of text and lists beside the views.
pub(crate) fn decoded_bytes(array: &ArrayRef) -> u64 {
    fn row(dtype: &DType) -> u64 {
        match dtype {
            // The bound for compaction counts one byte, as a file may store narrower values.
            DType::Decimal(decimal, _) => match decimal.precision() {
                0..=2 => 1,
                3..=4 => 2,
                5..=9 => 4,
                10..=18 => 8,
                19..=38 => 16,
                _ => 32,
            },
            DType::FixedSizeList(child, size, _) => row(child).saturating_mul(u64::from(*size)),
            DType::Struct(fields, _) => fields
                .fields()
                .map(|field| row(&field))
                .fold(0, u64::saturating_add),
            DType::Extension(ext) => row(ext.storage_dtype()),
            other => min_canonical_bytes(other),
        }
    }
    row(array.dtype()).saturating_mul(array.len() as u64)
}

/// Canonicalizes `array` and copies its values into buffers that hold nothing else.
pub fn compact(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    compact_inner(array, ctx, false)
}

fn compact_inner(
    array: ArrayRef,
    ctx: &mut ExecutionCtx,
    sparse_mode: bool,
) -> VortexResult<ArrayRef> {
    Ok(match array.execute::<Canonical>(ctx)? {
        Canonical::Bool(array) => {
            let validity = compact_validity(array.validity()?, ctx)?;
            let array = array.trim_bits()?;
            let len = array.len();
            let BoolDataParts { bits, meta } = array.into_data().into_parts(len);
            BoolArray::try_new_from_handle(copy(bits), meta.offset(), meta.len(), validity)?
                .into_array()
        }
        Canonical::Primitive(array) => {
            let PrimitiveDataParts {
                ptype,
                buffer,
                validity,
            } = array.into_data_parts();
            let validity = compact_validity(validity, ctx)?;
            PrimitiveArray::try_from_buffer_handle(copy(buffer), ptype, validity)?.into_array()
        }
        Canonical::Decimal(array) => {
            let DecimalDataParts {
                decimal_dtype,
                values,
                values_type,
                validity,
            } = array.into_data_parts();
            let validity = compact_validity(validity, ctx)?;
            DecimalArray::try_new_handle(copy(values), values_type, decimal_dtype, validity, ctx)?
                .into_array()
        }
        Canonical::VarBinView(array) => compact_strings(array, ctx)?,
        Canonical::List(array) => {
            let array = array.rebuild(ListViewRebuildMode::MakeExact, ctx)?;
            let ListViewDataParts {
                elements,
                offsets,
                sizes,
                validity,
                ..
            } = array.into_data_parts();
            ListViewArray::try_new(
                compact_inner(elements, ctx, sparse_mode)?,
                compact_inner(offsets, ctx, false)?,
                compact_inner(sizes, ctx, false)?,
                compact_validity(validity, ctx)?,
                ctx,
            )?
            .into_array()
        }
        Canonical::FixedSizeList(array) => {
            let (size, len) = (array.list_size(), array.len());
            let FixedSizeListDataParts {
                elements, validity, ..
            } = array.into_data_parts();
            FixedSizeListArray::try_new(
                compact_inner(elements, ctx, sparse_mode)?,
                size,
                compact_validity(validity, ctx)?,
                len,
            )?
            .into_array()
        }
        Canonical::Struct(array) => {
            let len = array.len();
            let StructDataParts {
                struct_fields,
                fields,
                validity,
            } = array.into_data_parts();
            let fields = fields
                .into_iter()
                .map(|field| {
                    if sparse_mode && !field_needs_sparse_compaction(&field) {
                        Ok(field)
                    } else {
                        compact_inner(field, ctx, sparse_mode)
                    }
                })
                .collect::<VortexResult<Vec<_>>>()?;
            StructArray::try_new_with_dtype(
                fields,
                struct_fields,
                len,
                compact_validity(validity, ctx)?,
            )?
            .into_array()
        }
        Canonical::Extension(array) => ExtensionArray::try_new(
            array.ext_dtype().clone(),
            compact_inner(array.storage_array().clone(), ctx, sparse_mode)?,
        )?
        .into_array(),
        other => other.compact(ctx)?.into_array(),
    })
}

/// Checks whether a struct field needs compaction during `compact_sparse`.
/// Skips `Constant`/`Sequence` and compact fields that neither exceed the sparsity threshold
/// nor pin an oversized backing allocation.
fn field_needs_sparse_compaction(field: &ArrayRef) -> bool {
    if field.is::<Constant>() || field.is::<Sequence>() {
        return false;
    }
    let mut retained = 0u64;
    for node in field.depth_first_traversal() {
        for buffer in node.buffer_handles() {
            retained = retained.saturating_add(buffer.len() as u64);
            if buffer.as_host_opt().is_none_or(has_oversized_backing) {
                return true;
            }
        }
    }
    is_sparse_with_bytes(field, retained)
}

/// Drops what `array` itself keeps of rows that are not in it: a slice of text shares the text of
/// the whole block, and a slice of lists all of their elements. Returns `None` if there is nothing
/// to gain. The children of the result can have more to drop. Text stays encoded where that is
/// possible, and a dictionary stays where it takes less than the text of the rows.
pub fn trim(array: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Option<ArrayRef>> {
    if let Some(text) = array.as_opt::<VarBinView>() {
        let stored: u64 = text
            .data_buffers()
            .iter()
            .map(|buffer| buffer.len() as u64)
            .sum();
        // Repeated values refer to the same text, which then is not copied for each of them.
        return if stored > 0 && referenced(&text.into_owned(), ctx)? < stored {
            let text = text.into_owned();
            // Keeps buffers in full use and cuts off unused ends, which is faster than a copy.
            let text = text.compact_with_threshold(1.0, ctx)?;
            Ok(Some(text.into_array()))
        } else {
            Ok(None)
        };
    }
    if let Some(text) = array.as_opt::<VarBin>() {
        let trimmed = trim_offsets(&text.into_owned(), ctx)?;
        return Ok(trimmed.map(IntoArray::into_array));
    }
    if let Some(text) = array.as_opt::<FSST>() {
        let Some(codes) = trim_offsets(&text.codes(), ctx)? else {
            return Ok(None);
        };
        let text = FSST::try_new_with_symbol_table(
            array.dtype().clone(),
            text.symbol_table(),
            codes,
            text.uncompressed_lengths().clone(),
            ctx,
        )?;
        return Ok(Some(text.into_array()));
    }
    if let Some(lists) = array.as_opt::<List>() {
        let elements = lists.elements().len();
        let lists = lists.into_owned().compact(ctx)?;
        return Ok((lists.elements().len() < elements).then(|| lists.into_array()));
    }
    if let Some(lists) = array.as_opt::<ListView>() {
        let elements = lists.elements().len();
        let sizes = lists.sizes().clone().execute::<PrimitiveArray>(ctx)?;
        let shown = vortex::array::match_each_integer_ptype!(sizes.ptype(), |T| {
            sizes
                .as_slice::<T>()
                .iter()
                .fold(0usize, |sum, size| sum.saturating_add(*size as usize))
        });
        // Lists that share elements would take more when written out.
        if shown >= elements {
            return Ok(None);
        }
        let lists = lists
            .into_owned()
            .rebuild(ListViewRebuildMode::MakeExactWithEmptyNulls, ctx)?;
        return Ok((lists.elements().len() < elements).then(|| lists.into_array()));
    }
    // What is left can only be decoded, which is worth trying for a part of a block.
    let part = if let Some(rows) = array.as_opt::<Dict>() {
        rows.len() < rows.values().len()
    } else if array.is::<Constant>() || array.is::<Zstd>() {
        // The second is written with only its own rows, compressed again.
        false
    } else {
        matches!(array.dtype(), DType::Utf8(_) | DType::Binary(_))
            && min_canonical_bytes(array.dtype())
                .saturating_mul(array.len() as u64)
                .saturating_mul(MIN_REDUCTION)
                <= array.nbytes()
    };
    if !part {
        return Ok(None);
    }
    let decoded = compact(array.clone(), ctx)?;
    Ok((decoded.nbytes() < array.nbytes()).then_some(decoded))
}

/// Returns `text` with only the bytes between its first and last offset, unless those are all.
fn trim_offsets(text: &VarBinArray, ctx: &mut ExecutionCtx) -> VortexResult<Option<VarBinArray>> {
    let stored = text.bytes_handle().len();
    let (start, end) = (text.offset_at(0, ctx), text.offset_at(text.len(), ctx));
    if (start == 0 && end == stored) || start > end || end > stored {
        return Ok(None);
    }
    let offsets = if start == 0 {
        text.offsets().clone()
    } else {
        let offsets = text.offsets().clone().execute::<PrimitiveArray>(ctx)?;
        // The original offsets may be packed, so these are as small as they can be without that.
        vortex::array::match_each_integer_ptype!(offsets.ptype(), |T| {
            let moved = offsets
                .as_slice::<T>()
                .iter()
                .map(|offset| i128::from(*offset) - start as i128);
            if end - start <= usize::from(u16::MAX) {
                let moved: Buffer<u16> = moved.map(|offset| offset as u16).collect();
                PrimitiveArray::new(moved, Validity::NonNullable).into_array()
            } else if u32::try_from(end - start).is_ok() {
                let moved: Buffer<u32> = moved.map(|offset| offset as u32).collect();
                PrimitiveArray::new(moved, Validity::NonNullable).into_array()
            } else {
                let moved: Buffer<u64> = moved.map(|offset| offset as u64).collect();
                PrimitiveArray::new(moved, Validity::NonNullable).into_array()
            }
        })
    };
    VarBinArray::try_new(
        offsets,
        text.bytes().slice_unaligned(start..end),
        text.dtype().clone(),
        text.varbin_validity(),
        ctx,
    )
    .map(Some)
}

/// The bytes of text outside of the views that valid rows refer to.
fn referenced(text: &VarBinViewArray, ctx: &mut ExecutionCtx) -> VortexResult<u64> {
    let valid = text
        .as_ref()
        .validity()?
        .execute_mask(text.as_ref().len(), ctx)?;
    Ok(referenced_by(text.views(), &valid))
}

/// `referenced` of the `valid` ones of some views.
pub fn referenced_by(views: &[BinaryView], valid: &Mask) -> u64 {
    let views = views.iter().enumerate();
    views
        .filter(|(row, view)| !view.is_inlined() && valid.value(*row))
        .map(|(_, view)| u64::from(view.len()))
        .sum()
}

/// Rows that repeat values, such as those of a dictionary, share payloads. Writing every payload
/// out would then take more memory than the buffers it frees, so those are copied as they are.
fn compact_strings(array: VarBinViewArray, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    if array.data_buffers().is_empty() {
        let VarBinViewDataParts {
            dtype,
            buffers,
            views,
            validity,
        } = array.into_data_parts();
        let validity = compact_validity(validity, ctx)?;
        return Ok(VarBinViewArray::new_handle(copy(views), buffers, dtype, validity).into_array());
    }
    let stored: u64 = array
        .data_buffers()
        .iter()
        .map(|buffer| buffer.len() as u64)
        .sum();
    if stored < MIN_OVERSIZED_SLACK_BYTES as u64
        && array.data_buffers().iter().all(|buffer| {
            buffer
                .as_host_opt()
                .is_some_and(|h| !has_oversized_backing(h))
        })
    {
        let VarBinViewDataParts {
            dtype,
            buffers,
            views,
            validity,
        } = array.into_data_parts();
        let validity = compact_validity(validity, ctx)?;
        return Ok(VarBinViewArray::new_handle(copy(views), buffers, dtype, validity).into_array());
    }
    if referenced(&array, ctx)? <= stored {
        // No buffer reaches this utilization, so every payload is copied.
        return Ok(array
            .compact_with_threshold(f64::INFINITY, ctx)?
            .into_array());
    }
    let VarBinViewDataParts {
        dtype,
        buffers,
        views,
        validity,
    } = array.into_data_parts();
    let buffers = buffers.iter().cloned().map(copy).collect();
    let validity = compact_validity(validity, ctx)?;
    Ok(VarBinViewArray::new_handle(copy(views), buffers, dtype, validity).into_array())
}

/// Compacts rows that were just copied into place if they share payloads that are mostly those of
/// other rows. All else is as small as it can be.
pub fn compact_gathered(array: Canonical, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    match array {
        Canonical::Bool(_) | Canonical::Primitive(_) | Canonical::Decimal(_) => {
            compact_inner(array.into_array(), ctx, true)
        }
        Canonical::VarBinView(array) => {
            let VarBinViewDataParts {
                dtype,
                buffers,
                views,
                validity,
            } = array.into_data_parts();
            let validity = compact_validity(validity, ctx)?;
            let array = VarBinViewArray::new_handle(views, buffers, dtype, validity);
            let stored: u64 = array
                .data_buffers()
                .iter()
                .map(|buffer| buffer.len() as u64)
                .sum();
            // Nulls count too: they mostly have no length.
            let referenced = array.views().iter().filter(|view| !view.is_inlined());
            let referenced: u64 = referenced.map(|view| u64::from(view.len())).sum();
            if stored < MIN_RETAINED_BYTES || referenced.saturating_mul(MIN_REDUCTION) > stored {
                return Ok(array.into_array());
            }
            compact_strings(array, ctx)
        }
        Canonical::List(array) => {
            let ListViewDataParts {
                elements,
                offsets,
                sizes,
                validity,
                ..
            } = array.into_data_parts();
            let (offsets, sizes) = (compact(offsets, ctx)?, compact(sizes, ctx)?);
            let validity = compact_validity(validity, ctx)?;
            let array = ListViewArray::try_new(elements, offsets, sizes, validity, ctx)?;
            let session = ctx.session().clone();
            compact_sparse(&session, array.into_array())
        }
        Canonical::FixedSizeList(array) => {
            let (size, len) = (array.list_size(), array.len());
            let FixedSizeListDataParts {
                elements, validity, ..
            } = array.into_data_parts();
            let elements = compact_gathered(elements.execute::<Canonical>(ctx)?, ctx)?;
            let validity = compact_validity(validity, ctx)?;
            Ok(FixedSizeListArray::try_new(elements, size, validity, len)?.into_array())
        }
        // These are the elements of lists of a fixed size, whose own values are not in place yet.
        Canonical::Struct(array) => {
            let fields = array
                .iter_unmasked_fields()
                .map(|field| compact_gathered(field.clone().execute::<Canonical>(ctx)?, ctx))
                .collect::<VortexResult<Vec<_>>>()?;
            let names = array.names().clone();
            let (len, validity) = (array.len(), array.validity()?);
            let validity = compact_validity(validity, ctx)?;
            StructArray::try_new(names, fields, len, validity).map(IntoArray::into_array)
        }
        Canonical::Extension(array) => {
            let storage = array.storage_array().clone().execute::<Canonical>(ctx)?;
            let storage = compact_gathered(storage, ctx)?;
            let dtype = array.ext_dtype().clone();
            ExtensionArray::try_new(dtype, storage).map(IntoArray::into_array)
        }
        other => {
            let session = ctx.session().clone();
            compact_sparse(&session, other.into_array())
        }
    }
}

/// Decodes the validity, so that it keeps nothing else alive.
pub(crate) fn compact_validity(
    validity: Validity,
    ctx: &mut ExecutionCtx,
) -> VortexResult<Validity> {
    Ok(match validity {
        Validity::Array(array) => Validity::Array(compact(array, ctx)?),
        other => other,
    })
}

#[inline]
/// Returns `array` as it is, or a compact copy if it keeps much more memory than its rows take,
/// such as a slice of a large table.
pub fn compact_slice(array: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    let decoded = min_canonical_bytes(array.dtype()).saturating_mul(array.len() as u64);
    let retained = allocated(array);
    if retained >= MIN_RETAINED_BYTES && retained >= decoded.saturating_mul(MIN_REDUCTION) {
        compact(array.clone(), ctx)
    } else {
        Ok(array.clone())
    }
}

/// The bytes of all allocations that the buffers of `array` are parts of.
fn allocated(array: &ArrayRef) -> u64 {
    let mut buffers: Vec<(usize, usize)> = array
        .depth_first_traversal()
        .flat_map(|array| array.buffer_handles())
        .filter_map(|buffer| {
            let host = buffer.as_host_opt()?;
            Some((host.backing_capacity(), host.as_ptr().addr()))
        })
        .collect();
    buffers.sort_unstable();
    // Buffers of one read share its allocation: they have its size and lie within it.
    let mut last = (0, 0);
    let mut total = 0u64;
    for (capacity, address) in buffers {
        if last.0 != capacity || address - last.1 >= capacity {
            last = (capacity, address);
            total = total.saturating_add(capacity as u64);
        }
    }
    total
}

fn has_oversized_backing(host: &ByteBuffer) -> bool {
    !host.is_empty()
        && host.backing_capacity() > host.len().saturating_mul(2)
        && host.backing_capacity().saturating_sub(host.len()) >= MIN_OVERSIZED_SLACK_BYTES
}

fn copy(handle: BufferHandle) -> BufferHandle {
    if let Some(host) = handle.as_host_opt()
        && !has_oversized_backing(host)
    {
        return handle;
    }
    let alignment = handle.alignment();
    let host = handle.to_host_sync();
    if !has_oversized_backing(&host) {
        return BufferHandle::new_host(host);
    }
    BufferHandle::new_host(ByteBuffer::copy_from_aligned(host.as_slice(), alignment))
}
