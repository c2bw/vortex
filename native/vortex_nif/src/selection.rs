//! Sparse selection with explicit working-memory and logical-output budgets.
//!
//! `max_bytes` for a take covers three separate quantities, each checked with checked
//! arithmetic before the corresponding allocation or expansion:
//!
//! * native working memory for the requested, sorted unique and inverse index buffers;
//! * the estimated physical bytes of the gathered unique rows;
//! * the logical decoded bytes after multiplicity is restored.
//!
//! ## Exact logical-byte units
//!
//! Logical size matches upstream `Scalar::approx_nbytes()` for every value:
//!
//! * `Null`: `0` bytes;
//! * `Bool`: `1` byte per row;
//! * `Primitive(P)`: `P::byte_width()` bytes per row;
//! * `Decimal(p, _)`: `16` bytes (`p <= 38`) or `32` bytes (`p > 38`) per row;
//! * `FixedSizeBinary(n)`: `n` bytes per row;
//! * `Utf8` / `Binary`: `0` for null rows, payload byte length for valid rows;
//! * `Struct`: `0` for null parent rows, sum of field logical bytes for valid parent rows;
//! * `List` / `FixedSizeList`: `0` for null parent rows, sum of element logical bytes for valid
//!   parent rows;
//! * `Extension`: logical bytes of the underlying storage array.
//!
//! Offsets and validity bitmaps belong to the physical representation and are excluded
//! from this logical measure.
//!
//! Supported encodings (`Primitive`, `Bool`, `Decimal`, `FixedSizeBinary`, `VarBinView`,
//! `VarBin`, `FSST`, `Dict`, `Constant`, `Struct`, `List`, `ListView`, `FixedSizeList`,
//! `Chunked`, `Extension`, `Masked`, `Slice`) are measured directly in columnar passes with
//! zero per-row scalar execution. Any unsupported encoding falls back to the bounded per-row
//! `repeated_probe().execute_scalar(...)` checker with early exit and cancellation checkpoints.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};

use vortex::array::arrays::chunked::ChunkedArrayExt;
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::fixed_size_list::{FixedSizeListArrayExt, FixedSizeListArraySlotsExt};
use vortex::array::arrays::list::{ListArrayExt, ListArraySlotsExt};
use vortex::array::arrays::listview::{ListViewArrayExt, ListViewArraySlotsExt};
use vortex::array::arrays::masked::{MaskedArrayExt, MaskedArraySlotsExt};
use vortex::array::arrays::slice::SliceArraySlotsExt;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::varbin::{VarBinArrayExt, VarBinArraySlotsExt};
use vortex::array::arrays::{
    Chunked, Constant, ConstantArray, Dict, Extension, FixedSizeList, List, ListView, Masked,
    PrimitiveArray, Slice, Struct, VarBin, VarBinView,
};
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex::buffer::Buffer;
use vortex::dtype::{DType, PType};
use vortex::encodings::fsst::{FSST, FSSTArraySlotsExt};
use vortex::mask::{AllOr, Mask};
use vortex::scalar::Scalar;
use vortex::session::VortexSession;

use crate::engine::EngineError;

/// Three index buffers at peak: order during sorting or weights during restoration,
/// plus sorted unique rows and the request buffer reused for the inverse mapping.
const INDEX_STATE_BYTES: u64 = 3 * 8;

/// Maximum temporary weight-vector memory allocated during nested dict/list logical-size
/// accounting before falling back to the bounded per-row scalar checker.
const MAX_TEMP_WEIGHT_BYTES: usize = 32 * 1024 * 1024;
const MAX_RECURSION_DEPTH: usize = 32;

/// Diagnostic counters from logical-size evaluation (used by profiling & regression tests).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct LogicalStats {
    pub logical_bytes: u64,
    pub scalar_probes: u64,
    pub fast_path_nodes: u64,
    pub fallback_nodes: u64,
    pub temp_bytes_allocated: usize,
}

/// Multiplicity of each unique row in `sorted`.
#[derive(Clone, Copy)]
pub enum Weights<'a> {
    /// Every unique row `0..len` has multiplicity 1 (strictly sorted unique input).
    Unit(usize),
    /// Per-row multiplicity (may contain zeros when masked by parent nulls or unused dict codes).
    Weighted(&'a [u64]),
}

impl<'a> Weights<'a> {
    #[inline]
    pub fn len(&self) -> usize {
        match *self {
            Self::Unit(n) => n,
            Self::Weighted(ws) => ws.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn weight(&self, idx: usize) -> u64 {
        match *self {
            Self::Unit(_) => 1,
            Self::Weighted(ws) => ws[idx],
        }
    }

    pub fn total(&self) -> Result<u64, EngineError> {
        match *self {
            Self::Unit(n) => Ok(n as u64),
            Self::Weighted(ws) => ws.iter().try_fold(0u64, |acc, &w| {
                acc.checked_add(w).ok_or(EngineError::ResourceLimit)
            }),
        }
    }

    pub fn slice(&self, range: Range<usize>) -> Self {
        match *self {
            Self::Unit(_) => Self::Unit(range.len()),
            Self::Weighted(ws) => Self::Weighted(&ws[range]),
        }
    }
}

pub struct Selection {
    pub requested_len: usize,
    pub sorted: Buffer<u64>,
    /// `None` when every requested row is unique (unit weights).
    multiplicity: Option<Vec<u64>>,
    /// Precomputed narrowed inverse codes (`None` for identity).
    inverse: Option<ArrayRef>,
    /// Exact `nbytes()` of `inverse` (0 for identity or `ConstantArray`).
    inverse_bytes: u64,
}

impl Selection {
    /// Validates positions and working memory before building the sorted unique set.
    ///
    /// Strictly sorted unique, strictly reverse-sorted unique, and all-equal inputs are detected
    /// in one bounds-checked pass in O(N) without sorting. Unsorted or duplicate inputs sort a
    /// permutation, deduplicate with inline multiplicity counting, and narrow inverse codes to
    /// the smallest integer width that fits `sorted.len() - 1`.
    pub fn new(
        mut requested: Vec<u64>,
        row_count: u64,
        limits: (u64, u64),
    ) -> Result<Self, EngineError> {
        let requested_len = requested.len();
        Self::check_index_budget(requested_len, limits)?;

        // Single pass: validate bounds AND detect strictly sorted unique,
        // strictly reverse-sorted unique, and all-equal inputs.
        let mut is_sorted_unique = true;
        let mut is_reverse_unique = requested_len > 1;
        let mut all_equal = requested_len > 1;
        let mut prev = 0u64;
        for (i, &idx) in requested.iter().enumerate() {
            if idx >= row_count {
                return Err(EngineError::OutOfBounds);
            }
            if i > 0 {
                if idx <= prev {
                    is_sorted_unique = false;
                }
                if idx >= prev {
                    is_reverse_unique = false;
                }
                if idx != prev {
                    all_equal = false;
                }
            }
            prev = idx;
        }

        if is_sorted_unique {
            return Ok(Self {
                requested_len,
                sorted: requested.into(),
                multiplicity: None,
                inverse: None,
                inverse_bytes: 0,
            });
        }

        if all_equal {
            let idx = requested[0];
            drop(requested);
            let inverse = ConstantArray::new(Scalar::from(0u8), requested_len).into_array();
            return Ok(Self {
                requested_len,
                sorted: vec![idx].into(),
                multiplicity: Some(vec![requested_len as u64]),
                inverse: Some(inverse),
                inverse_bytes: 0,
            });
        }

        if is_reverse_unique {
            requested.reverse();
            let (inverse, inverse_bytes) = reverse_inverse_array(requested_len);
            return Ok(Self {
                requested_len,
                sorted: requested.into(),
                multiplicity: None,
                inverse: Some(inverse),
                inverse_bytes,
            });
        }

        // Defer `sorted` allocation until after `sorted_positions` finishes sorting so the sort
        // step only holds 2 buffers (`requested` + `order`) instead of 3.
        let positions = sorted_positions(&requested, row_count);
        let mut sorted = Vec::with_capacity(requested_len);
        let mut multiplicity: Option<Vec<u64>> = None;

        for position in positions {
            let index = requested[position];
            if sorted.last() == Some(&index) {
                let counts = multiplicity.get_or_insert_with(|| vec![1u64; sorted.len()]);
                if let Some(last) = counts.last_mut() {
                    *last += 1;
                }
            } else {
                sorted.push(index);
                if let Some(counts) = &mut multiplicity {
                    counts.push(1);
                }
            }
            // The permutation visits each original position once.
            requested[position] = (sorted.len() - 1) as u64;
        }

        if sorted.len().saturating_mul(2) < sorted.capacity() {
            sorted.shrink_to_fit();
        }
        if sorted.len() == requested_len {
            multiplicity = None;
        } else if let Some(counts) = &mut multiplicity
            && counts.len().saturating_mul(2) < counts.capacity()
        {
            counts.shrink_to_fit();
        }

        let (inverse, inverse_bytes) = narrow_inverse(requested, sorted.len());

        Ok(Self {
            requested_len,
            sorted: sorted.into(),
            multiplicity,
            inverse: Some(inverse),
            inverse_bytes,
        })
    }

    pub fn check_index_budget(count: usize, limits: (u64, u64)) -> Result<(), EngineError> {
        let count = count as u64;
        if count > limits.0 || count > limits.1 / INDEX_STATE_BYTES {
            return Err(EngineError::ResourceLimit);
        }
        Ok(())
    }

    pub fn is_identity(&self) -> bool {
        self.inverse.is_none()
    }

    pub fn weights(&self) -> Weights<'_> {
        match &self.multiplicity {
            None => Weights::Unit(self.sorted.len()),
            Some(ws) => Weights::Weighted(ws.as_slice()),
        }
    }

    /// Restores request order and multiplicity after checking the logical output size.
    /// `unique` must contain exactly the rows of `sorted`, in sorted order.
    pub fn restore(
        &self,
        session: &VortexSession,
        unique: ArrayRef,
        max_bytes: u64,
    ) -> Result<ArrayRef, EngineError> {
        self.restore_with_cancel(session, unique, max_bytes, None)
    }

    pub fn restore_with_cancel(
        &self,
        session: &VortexSession,
        unique: ArrayRef,
        max_bytes: u64,
        cancelled: Option<&AtomicBool>,
    ) -> Result<ArrayRef, EngineError> {
        let unique_bytes = if self.inverse.is_some() {
            unique.nbytes()
        } else {
            0
        };
        self.restore_with_cancel_with_bytes(session, unique, unique_bytes, max_bytes, cancelled)
            .map(|(restored, _)| restored)
    }

    /// Like [`Self::restore_with_cancel`], accepting the precomputed `unique_bytes` and returning
    /// the exact retained `nbytes()` of the restored array without re-walking `unique`.
    pub fn restore_with_cancel_with_bytes(
        &self,
        session: &VortexSession,
        unique: ArrayRef,
        unique_bytes: u64,
        max_bytes: u64,
        cancelled: Option<&AtomicBool>,
    ) -> Result<(ArrayRef, u64), EngineError> {
        if unique.len() != self.sorted.len() {
            return Err(EngineError::Internal);
        }
        check_logical_weights(session, &unique, self.weights(), max_bytes, cancelled)?;
        let Some(inverse) = &self.inverse else {
            return Ok((unique, unique_bytes));
        };
        let restored_bytes = unique_bytes.saturating_add(self.inverse_bytes);
        if restored_bytes > max_bytes {
            return Err(EngineError::ResourceLimit);
        }
        let restored = unique.take(inverse.clone()).map_err(EngineError::Vortex)?;
        if restored.len() != self.requested_len {
            return Err(EngineError::ResourceLimit);
        }
        Ok((restored, restored_bytes))
    }

    pub fn sorted_array(&self) -> ArrayRef {
        PrimitiveArray::new(self.sorted.clone(), Validity::NonNullable).into_array()
    }
}

fn reverse_inverse_array(n: usize) -> (ArrayRef, u64) {
    let max_code = n.saturating_sub(1);
    if max_code <= usize::from(u8::MAX) {
        let codes: Vec<u8> = (0..n).rev().map(|i| i as u8).collect();
        (
            PrimitiveArray::new(Buffer::from(codes), Validity::NonNullable).into_array(),
            n as u64,
        )
    } else if max_code <= usize::from(u16::MAX) {
        let codes: Vec<u16> = (0..n).rev().map(|i| i as u16).collect();
        (
            PrimitiveArray::new(Buffer::from(codes), Validity::NonNullable).into_array(),
            (n as u64) * 2,
        )
    } else if u32::try_from(max_code).is_ok() {
        let codes: Vec<u32> = (0..n).rev().map(|i| i as u32).collect();
        (
            PrimitiveArray::new(Buffer::from(codes), Validity::NonNullable).into_array(),
            (n as u64) * 4,
        )
    } else {
        let codes: Vec<u64> = (0..n).rev().map(|i| i as u64).collect();
        (
            PrimitiveArray::new(Buffer::from(codes), Validity::NonNullable).into_array(),
            (n as u64) * 8,
        )
    }
}

fn narrow_inverse(requested: Vec<u64>, unique_len: usize) -> (ArrayRef, u64) {
    let n = requested.len();
    let max_code = unique_len.saturating_sub(1);
    if max_code <= usize::from(u8::MAX) {
        let codes: Vec<u8> = requested.into_iter().map(|v| v as u8).collect();
        (
            PrimitiveArray::new(Buffer::from(codes), Validity::NonNullable).into_array(),
            n as u64,
        )
    } else if max_code <= usize::from(u16::MAX) {
        let codes: Vec<u16> = requested.into_iter().map(|v| v as u16).collect();
        (
            PrimitiveArray::new(Buffer::from(codes), Validity::NonNullable).into_array(),
            (n as u64) * 2,
        )
    } else if u32::try_from(max_code).is_ok() {
        let codes: Vec<u32> = requested.into_iter().map(|v| v as u32).collect();
        (
            PrimitiveArray::new(Buffer::from(codes), Validity::NonNullable).into_array(),
            (n as u64) * 4,
        )
    } else {
        (
            PrimitiveArray::new(Buffer::from(requested), Validity::NonNullable).into_array(),
            (n as u64) * 8,
        )
    }
}

/// Positions of `requested` in the order of the rows they name, all below `row_count`.
fn sorted_positions(requested: &[u64], row_count: u64) -> impl Iterator<Item = usize> + use<> {
    let position_bits = usize::BITS - requested.len().leading_zeros();
    // One word holds the row above its position, which sorts several times faster than looking
    // rows up while comparing. The lookup is only for
    // files too long for that: over 2^44 rows with a million positions.
    let packed = row_count.leading_zeros() >= position_bits;
    let mut order: Vec<u64> = if packed {
        (0u64..)
            .zip(requested)
            .map(|(position, &row)| (row << position_bits) | position)
            .collect()
    } else {
        (0..requested.len() as u64).collect()
    };
    if packed {
        order.sort_unstable();
    } else {
        order.sort_unstable_by_key(|&position| requested[position as usize]);
    }
    let mask = if packed {
        (1u64 << position_bits) - 1
    } else {
        u64::MAX
    };
    order.into_iter().map(move |entry| (entry & mask) as usize)
}

/// Fixed logical width of one row of `dtype` when every value (valid or null) contributes a
/// constant number of bytes matching `Scalar::approx_nbytes()`.
///
/// Note: `Struct` and `FixedSizeList` are only constant-width across valid & null rows when
/// non-nullable (a null parent struct/list has `approx_nbytes() == 0`). Nullable structs and
/// fixed-size lists are handled separately by multiplying by the valid-row weight sum.
pub fn fixed_width(dtype: &DType) -> Option<u64> {
    match dtype {
        DType::Null => Some(0),
        DType::Bool(_) => Some(1),
        DType::Primitive(ptype, _) => Some(ptype.byte_width() as u64),
        DType::Decimal(decimal, _) => Some(if decimal.precision() <= 38 { 16 } else { 32 }),
        DType::FixedSizeBinary(size, _) => Some(*size as u64),
        DType::FixedSizeList(child, size, nullability) if !nullability.is_nullable() => {
            fixed_width(child)?.checked_mul(*size as u64)
        }
        DType::Struct(fields, nullability) if !nullability.is_nullable() => fields
            .fields()
            .try_fold(0u64, |sum, child| sum.checked_add(fixed_width(&child)?)),
        DType::Extension(ext) => fixed_width(ext.storage_dtype()),
        _ => None,
    }
}

/// Fixed width of a valid (non-null) instance of `dtype`, if every non-null value has the same size.
fn valid_row_fixed_width(dtype: &DType) -> Option<u64> {
    match dtype {
        DType::Null => Some(0),
        DType::Bool(_) => Some(1),
        DType::Primitive(ptype, _) => Some(ptype.byte_width() as u64),
        DType::Decimal(decimal, _) => Some(if decimal.precision() <= 38 { 16 } else { 32 }),
        DType::FixedSizeBinary(size, _) => Some(*size as u64),
        DType::FixedSizeList(child, size, _) => fixed_width(child)?.checked_mul(*size as u64),
        DType::Struct(fields, _) => fields
            .fields()
            .try_fold(0u64, |sum, child| sum.checked_add(fixed_width(&child)?)),
        DType::Extension(ext) => valid_row_fixed_width(ext.storage_dtype()),
        _ => None,
    }
}

/// Rejects a selection whose decoded logical size exceeds `max_bytes` (slice-weights wrapper).
pub fn check_logical(
    session: &VortexSession,
    unique: &ArrayRef,
    multiplicity: &[u64],
    max_bytes: u64,
) -> Result<(), EngineError> {
    check_logical_weights(
        session,
        unique,
        Weights::Weighted(multiplicity),
        max_bytes,
        None,
    )?;
    Ok(())
}

/// Evaluates logical output size against `max_bytes` using columnar fast paths with bounded
/// fallback and optional cancellation checkpoints. Returns diagnostic stats on success.
pub fn check_logical_weights(
    session: &VortexSession,
    unique: &ArrayRef,
    weights: Weights<'_>,
    max_bytes: u64,
    cancelled: Option<&AtomicBool>,
) -> Result<LogicalStats, EngineError> {
    if unique.len() != weights.len() {
        return Err(EngineError::Internal);
    }
    let mut ctx = session.create_execution_ctx();
    let mut stats = LogicalStats::default();
    let mut acc = 0u64;
    measure_array(
        unique, weights, max_bytes, &mut acc, &mut ctx, cancelled, &mut stats, 0,
    )?;
    stats.logical_bytes = acc;
    Ok(stats)
}

/// Original per-row scalar checker retained for isolated M2.1 benchmarking and oracle tests.
pub fn check_logical_scalar(
    session: &VortexSession,
    unique: &ArrayRef,
    weights: Weights<'_>,
    max_bytes: u64,
    cancelled: Option<&AtomicBool>,
) -> Result<LogicalStats, EngineError> {
    if unique.len() != weights.len() {
        return Err(EngineError::Internal);
    }
    let mut ctx = session.create_execution_ctx();
    let mut stats = LogicalStats::default();
    let mut acc = 0u64;
    measure_scalar_fallback(
        unique, weights, max_bytes, &mut acc, &mut ctx, cancelled, &mut stats,
    )?;
    stats.logical_bytes = acc;
    Ok(stats)
}

#[inline]
fn add_checked(acc: &mut u64, delta: u64, max_bytes: u64) -> Result<(), EngineError> {
    *acc = acc.checked_add(delta).ok_or(EngineError::ResourceLimit)?;
    if *acc > max_bytes {
        return Err(EngineError::ResourceLimit);
    }
    Ok(())
}

#[inline]
fn check_cancel(cancelled: Option<&AtomicBool>) -> Result<(), EngineError> {
    if cancelled.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
        Err(EngineError::Cancelled)
    } else {
        Ok(())
    }
}

fn valid_weight_sum(weights: Weights<'_>, mask: &Mask) -> Result<u64, EngineError> {
    match mask.bit_buffer() {
        AllOr::All => weights.total(),
        AllOr::None => Ok(0),
        AllOr::Some(bits) => match weights {
            Weights::Unit(_) => Ok(mask.true_count() as u64),
            Weights::Weighted(ws) => {
                let mut sum = 0u64;
                for (i, &w) in ws.iter().enumerate() {
                    if w != 0 && bits.value(i) {
                        sum = sum.checked_add(w).ok_or(EngineError::ResourceLimit)?;
                    }
                }
                Ok(sum)
            }
        },
    }
}

/// Returns `Ok(None)` if all rows are null (short-circuit 0), `Ok(Some(None))` if all rows
/// are valid (keep `weights` unchanged), or `Ok(Some(Some(masked)))` with null rows zeroed.
fn mask_weights(
    weights: Weights<'_>,
    mask: &Mask,
    stats: &mut LogicalStats,
) -> Result<Option<Option<Vec<u64>>>, EngineError> {
    match mask.bit_buffer() {
        AllOr::All => Ok(Some(None)),
        AllOr::None => Ok(None),
        AllOr::Some(bits) => {
            let bytes = weights
                .len()
                .checked_mul(size_of::<u64>())
                .ok_or(EngineError::ResourceLimit)?;
            if bytes > MAX_TEMP_WEIGHT_BYTES {
                return Err(EngineError::ResourceLimit);
            }
            stats.temp_bytes_allocated = stats.temp_bytes_allocated.saturating_add(bytes);
            let mut out = Vec::with_capacity(weights.len());
            match weights {
                Weights::Unit(n) => {
                    for i in 0..n {
                        out.push(u64::from(bits.value(i)));
                    }
                }
                Weights::Weighted(ws) => {
                    for (i, &w) in ws.iter().enumerate() {
                        out.push(if bits.value(i) { w } else { 0 });
                    }
                }
            }
            Ok(Some(Some(out)))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn measure_array(
    array: &ArrayRef,
    weights: Weights<'_>,
    max_bytes: u64,
    acc: &mut u64,
    ctx: &mut ExecutionCtx,
    cancelled: Option<&AtomicBool>,
    stats: &mut LogicalStats,
    depth: usize,
) -> Result<(), EngineError> {
    if array.is_empty() || weights.is_empty() {
        stats.fast_path_nodes += 1;
        return Ok(());
    }
    if depth >= MAX_RECURSION_DEPTH {
        return measure_scalar_fallback(array, weights, max_bytes, acc, ctx, cancelled, stats);
    }

    // 1. Constant-time fixed-width path (exact for non-nullable Struct/FSL and all primitives/bool/decimal/FSB).
    if let Some(width) = fixed_width(array.dtype()) {
        stats.fast_path_nodes += 1;
        let total = weights.total()?;
        let delta = width.checked_mul(total).ok_or(EngineError::ResourceLimit)?;
        return add_checked(acc, delta, max_bytes);
    }

    // 2. Fixed-width nullable Struct or FixedSizeList: multiply by valid parent weight sum.
    if let Some(width) = valid_row_fixed_width(array.dtype()) {
        stats.fast_path_nodes += 1;
        let mask = array
            .validity()
            .and_then(|v| v.execute_mask(array.len(), ctx))
            .map_err(EngineError::Vortex)?;
        let total = valid_weight_sum(weights, &mask)?;
        let delta = width.checked_mul(total).ok_or(EngineError::ResourceLimit)?;
        return add_checked(acc, delta, max_bytes);
    }

    // 3. Extension & Shared wrappers: measure underlying child array directly.
    if let Some(ext) = array.as_opt::<Extension>() {
        stats.fast_path_nodes += 1;
        return measure_array(
            ext.storage_array(),
            weights,
            max_bytes,
            acc,
            ctx,
            cancelled,
            stats,
            depth + 1,
        );
    }
    if array.encoding_id().as_ref() == "vortex.shared"
        && let Some(inner) = array.children_iter().next()
    {
        stats.fast_path_nodes += 1;
        return measure_array(
            inner,
            weights,
            max_bytes,
            acc,
            ctx,
            cancelled,
            stats,
            depth + 1,
        );
    }

    // 4. Constant: measure scalar ONCE in O(1).
    if let Some(constant) = array.as_opt::<Constant>() {
        stats.fast_path_nodes += 1;
        let row_bytes = constant.scalar().approx_nbytes() as u64;
        let total = weights.total()?;
        let delta = row_bytes
            .checked_mul(total)
            .ok_or(EngineError::ResourceLimit)?;
        return add_checked(acc, delta, max_bytes);
    }

    // 5. Chunked: walk each chunk with its corresponding slice of weights.
    if let Some(chunked) = array.as_opt::<Chunked>() {
        stats.fast_path_nodes += 1;
        let mut offset = 0usize;
        for chunk in chunked.chunks() {
            check_cancel(cancelled)?;
            let len = chunk.len();
            if len == 0 {
                continue;
            }
            let sub = weights.slice(offset..offset + len);
            measure_array(
                &chunk,
                sub,
                max_bytes,
                acc,
                ctx,
                cancelled,
                stats,
                depth + 1,
            )?;
            offset += len;
        }
        return Ok(());
    }

    // 6. Masked: zero out masked rows and recurse into child.
    if let Some(masked) = array.as_opt::<Masked>() {
        stats.fast_path_nodes += 1;
        let mask = masked
            .masked_validity()
            .execute_mask(array.len(), ctx)
            .map_err(EngineError::Vortex)?;
        let Some(owned) = mask_weights(weights, &mask, stats)? else {
            return Ok(());
        };
        let eff = match &owned {
            None => weights,
            Some(vec) => Weights::Weighted(vec.as_slice()),
        };
        return measure_array(
            masked.child(),
            eff,
            max_bytes,
            acc,
            ctx,
            cancelled,
            stats,
            depth + 1,
        );
    }

    // 7. Slice: slice underlying child or preserve local offset base without copying payload.
    if let Some(sliced) = array.as_opt::<Slice>() {
        let range = sliced.slice_range().clone();
        let child = sliced.child();
        if let Some(chunked) = child.as_opt::<Chunked>() {
            stats.fast_path_nodes += 1;
            let mut pos = 0usize;
            let mut w_off = 0usize;
            for chunk in chunked.chunks() {
                let clen = chunk.len();
                let c_start = pos;
                let c_end = pos + clen;
                pos = c_end;
                let o_start = c_start.max(range.start);
                let o_end = c_end.min(range.end);
                if o_start < o_end {
                    let sub_chunk = if o_start == c_start && o_end == c_end {
                        chunk
                    } else {
                        chunk
                            .slice((o_start - c_start)..(o_end - c_start))
                            .map_err(EngineError::Vortex)?
                    };
                    let sub_len = o_end - o_start;
                    measure_array(
                        &sub_chunk,
                        weights.slice(w_off..w_off + sub_len),
                        max_bytes,
                        acc,
                        ctx,
                        cancelled,
                        stats,
                        depth + 1,
                    )?;
                    w_off += sub_len;
                }
            }
            return Ok(());
        }
        if let Some(vbv) = child.as_opt::<VarBinView>() {
            stats.fast_path_nodes += 1;
            let mask = child
                .validity()
                .and_then(|v| v.execute_mask(child.len(), ctx))
                .map_err(EngineError::Vortex)?;
            let sub_mask = mask.slice(range.clone());
            return measure_varbinview_views(
                &vbv.views()[range],
                &sub_mask,
                weights,
                max_bytes,
                acc,
            );
        }
        // Other sliced children: check if executing one layer resolves Slice cleanly (e.g. Struct/Dict/VarBin).
        // Fall through to bounded scalar fallback if still Slice to avoid infinite recursion.
        if let Ok(resolved) = array.clone().execute::<ArrayRef>(ctx)
            && !resolved.is::<Slice>()
        {
            stats.fast_path_nodes += 1;
            return measure_array(
                &resolved,
                weights,
                max_bytes,
                acc,
                ctx,
                cancelled,
                stats,
                depth + 1,
            );
        }
        return measure_scalar_fallback(array, weights, max_bytes, acc, ctx, cancelled, stats);
    }

    // 8. Struct (with at least one variable-width or nullable child):
    // Propagate parent validity once, batch all fixed-width children in O(1), recurse into variable children.
    if let Some(struct_arr) = array.as_opt::<Struct>() {
        stats.fast_path_nodes += 1;
        let mask = array
            .validity()
            .and_then(|v| v.execute_mask(array.len(), ctx))
            .map_err(EngineError::Vortex)?;
        let Some(owned) = mask_weights(weights, &mask, stats)? else {
            return Ok(());
        };
        let eff = match &owned {
            None => weights,
            Some(vec) => Weights::Weighted(vec.as_slice()),
        };

        let mut fixed_sum = 0u64;
        let mut variable_indices = Vec::new();
        let fields = struct_arr.struct_fields();
        for idx in 0..fields.nfields() {
            let field_dtype = fields.field_by_index(idx).ok_or(EngineError::Internal)?;
            if let Some(w) = fixed_width(&field_dtype) {
                fixed_sum = fixed_sum.checked_add(w).ok_or(EngineError::ResourceLimit)?;
            } else {
                variable_indices.push(idx);
            }
        }
        if fixed_sum > 0 {
            let eff_total = eff.total()?;
            let delta = fixed_sum
                .checked_mul(eff_total)
                .ok_or(EngineError::ResourceLimit)?;
            add_checked(acc, delta, max_bytes)?;
        }
        for idx in variable_indices {
            check_cancel(cancelled)?;
            let child = struct_arr.unmasked_field(idx);
            measure_array(child, eff, max_bytes, acc, ctx, cancelled, stats, depth + 1)?;
        }
        return Ok(());
    }

    // 9. VarBinView (Utf8 / Binary): read inline 4-byte lengths directly from &[BinaryView].
    if let Some(vbv) = array.as_opt::<VarBinView>() {
        stats.fast_path_nodes += 1;
        let mask = array
            .validity()
            .and_then(|v| v.execute_mask(array.len(), ctx))
            .map_err(EngineError::Vortex)?;
        return measure_varbinview_views(vbv.views(), &mask, weights, max_bytes, acc);
    }

    // 10. VarBin (Utf8 / Binary): read contiguous offsets slice directly.
    if let Some(vb) = array.as_opt::<VarBin>() {
        stats.fast_path_nodes += 1;
        let mask = vb
            .varbin_validity()
            .execute_mask(array.len(), ctx)
            .map_err(EngineError::Vortex)?;
        let offsets = vb
            .offsets()
            .clone()
            .execute::<PrimitiveArray>(ctx)
            .map_err(EngineError::Vortex)?;
        return measure_varbin_offsets(&offsets, &mask, weights, max_bytes, acc);
    }

    // 11. FSST-compressed strings/binary: sum uncompressed_lengths without decompressing payloads!
    if let Some(fsst) = array.as_opt::<FSST>() {
        stats.fast_path_nodes += 1;
        let mask = array
            .validity()
            .and_then(|v| v.execute_mask(array.len(), ctx))
            .map_err(EngineError::Vortex)?;
        let lengths = fsst
            .uncompressed_lengths()
            .clone()
            .execute::<PrimitiveArray>(ctx)
            .map_err(EngineError::Vortex)?;
        return measure_primitive_lengths(&lengths, &mask, weights, max_bytes, acc);
    }

    // 12. Dict: aggregate weights per dictionary code and measure `values` ONCE!
    if let Some(dict) = array.as_opt::<Dict>() {
        let values = dict.values();
        let temp_bytes = values
            .len()
            .checked_mul(size_of::<u64>())
            .ok_or(EngineError::ResourceLimit)?;
        if temp_bytes <= MAX_TEMP_WEIGHT_BYTES {
            stats.fast_path_nodes += 1;
            stats.temp_bytes_allocated = stats.temp_bytes_allocated.saturating_add(temp_bytes);
            let mask = array
                .validity()
                .and_then(|v| v.execute_mask(array.len(), ctx))
                .map_err(EngineError::Vortex)?;
            if matches!(mask.bit_buffer(), AllOr::None) {
                return Ok(());
            }
            let codes = dict
                .codes()
                .clone()
                .execute::<PrimitiveArray>(ctx)
                .map_err(EngineError::Vortex)?;
            let mut value_weights = vec![0u64; values.len()];
            accumulate_dict_weights(&codes, &mask, weights, &mut value_weights)?;
            return measure_array(
                values,
                Weights::Weighted(&value_weights),
                max_bytes,
                acc,
                ctx,
                cancelled,
                stats,
                depth + 1,
            );
        }
    }

    // 13. List: fixed-width elements in O(N) with zero temp allocation, or weighted child recursion.
    if let Some(list) = array.as_opt::<List>() {
        let mask = list
            .list_validity()
            .execute_mask(array.len(), ctx)
            .map_err(EngineError::Vortex)?;
        if matches!(mask.bit_buffer(), AllOr::None) {
            stats.fast_path_nodes += 1;
            return Ok(());
        }
        let offsets = list
            .offsets()
            .clone()
            .execute::<PrimitiveArray>(ctx)
            .map_err(EngineError::Vortex)?;
        let elements = list.elements();
        if let Some(ew) = fixed_width(elements.dtype()) {
            stats.fast_path_nodes += 1;
            return measure_list_fixed_elements(&offsets, &mask, weights, ew, max_bytes, acc);
        }
        if let Some((min_off, elem_weights)) =
            build_list_element_weights(&offsets, &mask, weights, elements.len(), stats)?
        {
            stats.fast_path_nodes += 1;
            if elem_weights.is_empty() {
                return Ok(());
            }
            let sub_elems = if min_off == 0 && elem_weights.len() == elements.len() {
                elements.clone()
            } else {
                elements
                    .slice(min_off..(min_off + elem_weights.len()))
                    .map_err(EngineError::Vortex)?
            };
            return measure_array(
                &sub_elems,
                Weights::Weighted(&elem_weights),
                max_bytes,
                acc,
                ctx,
                cancelled,
                stats,
                depth + 1,
            );
        }
    }

    // 14. ListView: offsets + sizes.
    if let Some(lv) = array.as_opt::<ListView>() {
        let mask = lv
            .listview_validity()
            .execute_mask(array.len(), ctx)
            .map_err(EngineError::Vortex)?;
        if matches!(mask.bit_buffer(), AllOr::None) {
            stats.fast_path_nodes += 1;
            return Ok(());
        }
        let sizes = lv
            .sizes()
            .clone()
            .execute::<PrimitiveArray>(ctx)
            .map_err(EngineError::Vortex)?;
        let elements = lv.elements();
        if let Some(ew) = fixed_width(elements.dtype()) {
            stats.fast_path_nodes += 1;
            return measure_listview_fixed_elements(&sizes, &mask, weights, ew, max_bytes, acc);
        }
        let offsets = lv
            .offsets()
            .clone()
            .execute::<PrimitiveArray>(ctx)
            .map_err(EngineError::Vortex)?;
        if let Some((min_off, elem_weights)) =
            build_listview_element_weights(&offsets, &sizes, &mask, weights, elements.len(), stats)?
        {
            stats.fast_path_nodes += 1;
            if elem_weights.is_empty() {
                return Ok(());
            }
            let sub_elems = if min_off == 0 && elem_weights.len() == elements.len() {
                elements.clone()
            } else {
                elements
                    .slice(min_off..(min_off + elem_weights.len()))
                    .map_err(EngineError::Vortex)?
            };
            return measure_array(
                &sub_elems,
                Weights::Weighted(&elem_weights),
                max_bytes,
                acc,
                ctx,
                cancelled,
                stats,
                depth + 1,
            );
        }
    }

    // 15. FixedSizeList with variable-width element dtype.
    if let Some(fsl) = array.as_opt::<FixedSizeList>() {
        let list_size = fsl.list_size() as usize;
        let mask = fsl
            .fixed_size_list_validity()
            .execute_mask(array.len(), ctx)
            .map_err(EngineError::Vortex)?;
        if list_size == 0 || matches!(mask.bit_buffer(), AllOr::None) {
            stats.fast_path_nodes += 1;
            return Ok(());
        }
        let elements = fsl.elements();
        let total_elems = array
            .len()
            .checked_mul(list_size)
            .ok_or(EngineError::ResourceLimit)?;
        let temp_bytes = total_elems
            .checked_mul(size_of::<u64>())
            .ok_or(EngineError::ResourceLimit)?;
        if temp_bytes <= MAX_TEMP_WEIGHT_BYTES && total_elems <= elements.len() {
            stats.fast_path_nodes += 1;
            stats.temp_bytes_allocated = stats.temp_bytes_allocated.saturating_add(temp_bytes);
            let mut elem_weights = Vec::with_capacity(total_elems);
            for i in 0..array.len() {
                let w = if mask.value(i) { weights.weight(i) } else { 0 };
                for _ in 0..list_size {
                    elem_weights.push(w);
                }
            }
            let sub_elems = if total_elems == elements.len() {
                elements.clone()
            } else {
                elements
                    .slice(0..total_elems)
                    .map_err(EngineError::Vortex)?
            };
            return measure_array(
                &sub_elems,
                Weights::Weighted(&elem_weights),
                max_bytes,
                acc,
                ctx,
                cancelled,
                stats,
                depth + 1,
            );
        }
    }

    // 16. Fallback for unsupported/exotic encodings: original bounded scalar walk with early exit
    // and periodic cancellation checkpoints.
    measure_scalar_fallback(array, weights, max_bytes, acc, ctx, cancelled, stats)
}

const VIEW_SUM_CHUNK: usize = 1024;

fn measure_varbinview_views(
    views: &[vortex::array::arrays::varbinview::BinaryView],
    mask: &Mask,
    weights: Weights<'_>,
    max_bytes: u64,
    acc: &mut u64,
) -> Result<(), EngineError> {
    match mask.bit_buffer() {
        AllOr::None => Ok(()),
        AllOr::All => match weights {
            Weights::Unit(_) => {
                // At most 1024 * u32::MAX (< 2^42) per chunk, so `sum` cannot overflow u64.
                for chunk in views.chunks(VIEW_SUM_CHUNK) {
                    let mut sum = 0u64;
                    for view in chunk {
                        sum += u64::from(view.len());
                    }
                    add_checked(acc, sum, max_bytes)?;
                }
                Ok(())
            }
            Weights::Weighted(ws) => {
                // At most 1024 * u32::MAX * u64::MAX (< 2^106) per chunk, so `sum` cannot overflow u128.
                for (v_chunk, w_chunk) in
                    views.chunks(VIEW_SUM_CHUNK).zip(ws.chunks(VIEW_SUM_CHUNK))
                {
                    let mut sum = 0u128;
                    for (view, &w) in v_chunk.iter().zip(w_chunk.iter()) {
                        sum += u128::from(view.len()) * u128::from(w);
                    }
                    let delta = u64::try_from(sum).map_err(|_| EngineError::ResourceLimit)?;
                    add_checked(acc, delta, max_bytes)?;
                }
                Ok(())
            }
        },
        AllOr::Some(bits) => match weights {
            Weights::Unit(_) => {
                for (chunk_idx, chunk) in views.chunks(VIEW_SUM_CHUNK).enumerate() {
                    let base = chunk_idx * VIEW_SUM_CHUNK;
                    let mut sum = 0u64;
                    for (j, view) in chunk.iter().enumerate() {
                        if bits.value(base + j) {
                            sum += u64::from(view.len());
                        }
                    }
                    add_checked(acc, sum, max_bytes)?;
                }
                Ok(())
            }
            Weights::Weighted(ws) => {
                for (chunk_idx, (v_chunk, w_chunk)) in views
                    .chunks(VIEW_SUM_CHUNK)
                    .zip(ws.chunks(VIEW_SUM_CHUNK))
                    .enumerate()
                {
                    let base = chunk_idx * VIEW_SUM_CHUNK;
                    let mut sum = 0u128;
                    for (j, (view, &w)) in v_chunk.iter().zip(w_chunk.iter()).enumerate() {
                        if w != 0 && bits.value(base + j) {
                            sum += u128::from(view.len()) * u128::from(w);
                        }
                    }
                    let delta = u64::try_from(sum).map_err(|_| EngineError::ResourceLimit)?;
                    add_checked(acc, delta, max_bytes)?;
                }
                Ok(())
            }
        },
    }
}

trait IntToU64: Copy {
    fn to_u64(self) -> Result<u64, EngineError>;
}

impl IntToU64 for u8 {
    #[inline(always)]
    fn to_u64(self) -> Result<u64, EngineError> {
        Ok(u64::from(self))
    }
}
impl IntToU64 for u16 {
    #[inline(always)]
    fn to_u64(self) -> Result<u64, EngineError> {
        Ok(u64::from(self))
    }
}
impl IntToU64 for u32 {
    #[inline(always)]
    fn to_u64(self) -> Result<u64, EngineError> {
        Ok(u64::from(self))
    }
}
impl IntToU64 for u64 {
    #[inline(always)]
    fn to_u64(self) -> Result<u64, EngineError> {
        Ok(self)
    }
}
impl IntToU64 for i8 {
    #[inline(always)]
    fn to_u64(self) -> Result<u64, EngineError> {
        u64::try_from(self).map_err(|_| EngineError::Internal)
    }
}
impl IntToU64 for i16 {
    #[inline(always)]
    fn to_u64(self) -> Result<u64, EngineError> {
        u64::try_from(self).map_err(|_| EngineError::Internal)
    }
}
impl IntToU64 for i32 {
    #[inline(always)]
    fn to_u64(self) -> Result<u64, EngineError> {
        u64::try_from(self).map_err(|_| EngineError::Internal)
    }
}
impl IntToU64 for i64 {
    #[inline(always)]
    fn to_u64(self) -> Result<u64, EngineError> {
        u64::try_from(self).map_err(|_| EngineError::Internal)
    }
}

macro_rules! dispatch_int_prim {
    ($arr:expr, $slice:ident => $body:expr) => {
        match $arr.ptype() {
            PType::U8 => {
                let $slice = $arr.as_slice::<u8>();
                $body
            }
            PType::U16 => {
                let $slice = $arr.as_slice::<u16>();
                $body
            }
            PType::U32 => {
                let $slice = $arr.as_slice::<u32>();
                $body
            }
            PType::U64 => {
                let $slice = $arr.as_slice::<u64>();
                $body
            }
            PType::I8 => {
                let $slice = $arr.as_slice::<i8>();
                $body
            }
            PType::I16 => {
                let $slice = $arr.as_slice::<i16>();
                $body
            }
            PType::I32 => {
                let $slice = $arr.as_slice::<i32>();
                $body
            }
            PType::I64 => {
                let $slice = $arr.as_slice::<i64>();
                $body
            }
            _ => return Err(EngineError::Internal),
        }
    };
}

#[inline]
fn offset_at_prim(offsets: &PrimitiveArray, idx: usize) -> Result<u64, EngineError> {
    dispatch_int_prim!(offsets, s => s[idx].to_u64())
}

fn measure_varbin_offsets_typed<T: IntToU64>(
    offsets: &[T],
    mask: &Mask,
    weights: Weights<'_>,
    max_bytes: u64,
    acc: &mut u64,
) -> Result<(), EngineError> {
    let n = weights.len();
    match mask.bit_buffer() {
        AllOr::None => Ok(()),
        AllOr::All => match weights {
            Weights::Unit(_) => {
                // O(1) range difference for contiguous non-null unit-weight VarBin!
                let start = offsets[0].to_u64()?;
                let end = offsets[n].to_u64()?;
                let delta = end.checked_sub(start).ok_or(EngineError::Internal)?;
                add_checked(acc, delta, max_bytes)
            }
            Weights::Weighted(ws) => {
                for (i, &w) in ws.iter().enumerate() {
                    if w != 0 {
                        let len = offsets[i + 1]
                            .to_u64()?
                            .checked_sub(offsets[i].to_u64()?)
                            .ok_or(EngineError::Internal)?;
                        let delta = len.checked_mul(w).ok_or(EngineError::ResourceLimit)?;
                        add_checked(acc, delta, max_bytes)?;
                    }
                }
                Ok(())
            }
        },
        AllOr::Some(bits) => match weights {
            Weights::Unit(_) => {
                for i in 0..n {
                    if bits.value(i) {
                        let len = offsets[i + 1]
                            .to_u64()?
                            .checked_sub(offsets[i].to_u64()?)
                            .ok_or(EngineError::Internal)?;
                        add_checked(acc, len, max_bytes)?;
                    }
                }
                Ok(())
            }
            Weights::Weighted(ws) => {
                for (i, &w) in ws.iter().enumerate() {
                    if w != 0 && bits.value(i) {
                        let len = offsets[i + 1]
                            .to_u64()?
                            .checked_sub(offsets[i].to_u64()?)
                            .ok_or(EngineError::Internal)?;
                        let delta = len.checked_mul(w).ok_or(EngineError::ResourceLimit)?;
                        add_checked(acc, delta, max_bytes)?;
                    }
                }
                Ok(())
            }
        },
    }
}

fn measure_varbin_offsets(
    offsets: &PrimitiveArray,
    mask: &Mask,
    weights: Weights<'_>,
    max_bytes: u64,
    acc: &mut u64,
) -> Result<(), EngineError> {
    let n = weights.len();
    if offsets.len() < n + 1 {
        return Err(EngineError::Internal);
    }
    dispatch_int_prim!(offsets, s => measure_varbin_offsets_typed(s, mask, weights, max_bytes, acc))
}

fn measure_primitive_lengths_typed<T: IntToU64>(
    lengths: &[T],
    mask: &Mask,
    weights: Weights<'_>,
    max_bytes: u64,
    acc: &mut u64,
) -> Result<(), EngineError> {
    match mask.bit_buffer() {
        AllOr::None => Ok(()),
        AllOr::All => match weights {
            Weights::Unit(_) => {
                for &raw in lengths {
                    add_checked(acc, raw.to_u64()?, max_bytes)?;
                }
                Ok(())
            }
            Weights::Weighted(ws) => {
                for (&raw, &w) in lengths.iter().zip(ws.iter()) {
                    if w != 0 {
                        let delta = raw
                            .to_u64()?
                            .checked_mul(w)
                            .ok_or(EngineError::ResourceLimit)?;
                        add_checked(acc, delta, max_bytes)?;
                    }
                }
                Ok(())
            }
        },
        AllOr::Some(bits) => match weights {
            Weights::Unit(_) => {
                for (i, &raw) in lengths.iter().enumerate() {
                    if bits.value(i) {
                        add_checked(acc, raw.to_u64()?, max_bytes)?;
                    }
                }
                Ok(())
            }
            Weights::Weighted(ws) => {
                for (i, (&raw, &w)) in lengths.iter().zip(ws.iter()).enumerate() {
                    if w != 0 && bits.value(i) {
                        let delta = raw
                            .to_u64()?
                            .checked_mul(w)
                            .ok_or(EngineError::ResourceLimit)?;
                        add_checked(acc, delta, max_bytes)?;
                    }
                }
                Ok(())
            }
        },
    }
}

fn measure_primitive_lengths(
    lengths: &PrimitiveArray,
    mask: &Mask,
    weights: Weights<'_>,
    max_bytes: u64,
    acc: &mut u64,
) -> Result<(), EngineError> {
    let n = weights.len();
    if lengths.len() != n {
        return Err(EngineError::Internal);
    }
    dispatch_int_prim!(lengths, s => measure_primitive_lengths_typed(s, mask, weights, max_bytes, acc))
}

fn accumulate_dict_weights(
    codes: &PrimitiveArray,
    mask: &Mask,
    weights: Weights<'_>,
    value_weights: &mut [u64],
) -> Result<(), EngineError> {
    let n = weights.len();
    if codes.len() != n {
        return Err(EngineError::Internal);
    }
    let val_len = value_weights.len();
    macro_rules! accum_codes {
        ($ty:ty) => {{
            let slice = codes.as_slice::<$ty>();
            match mask.bit_buffer() {
                AllOr::None => {}
                AllOr::All => {
                    for (i, &c) in slice.iter().enumerate() {
                        let w = weights.weight(i);
                        if w != 0 {
                            let idx = usize::try_from(c).map_err(|_| EngineError::Internal)?;
                            if idx >= val_len {
                                return Err(EngineError::Internal);
                            }
                            value_weights[idx] = value_weights[idx]
                                .checked_add(w)
                                .ok_or(EngineError::ResourceLimit)?;
                        }
                    }
                }
                AllOr::Some(bits) => {
                    for (i, &c) in slice.iter().enumerate() {
                        let w = weights.weight(i);
                        if w != 0 && bits.value(i) {
                            let idx = usize::try_from(c).map_err(|_| EngineError::Internal)?;
                            if idx >= val_len {
                                return Err(EngineError::Internal);
                            }
                            value_weights[idx] = value_weights[idx]
                                .checked_add(w)
                                .ok_or(EngineError::ResourceLimit)?;
                        }
                    }
                }
            }
        }};
    }
    match codes.ptype() {
        PType::U8 => accum_codes!(u8),
        PType::U16 => accum_codes!(u16),
        PType::U32 => accum_codes!(u32),
        PType::U64 => accum_codes!(u64),
        PType::I8 => accum_codes!(i8),
        PType::I16 => accum_codes!(i16),
        PType::I32 => accum_codes!(i32),
        PType::I64 => accum_codes!(i64),
        _ => return Err(EngineError::Internal),
    }
    Ok(())
}

fn measure_list_fixed_elements_typed<T: IntToU64>(
    offsets: &[T],
    mask: &Mask,
    weights: Weights<'_>,
    elem_width: u64,
    max_bytes: u64,
    acc: &mut u64,
) -> Result<(), EngineError> {
    let n = weights.len();
    match mask.bit_buffer() {
        AllOr::None => Ok(()),
        AllOr::All => match weights {
            Weights::Unit(_) => {
                let total_elems = offsets[n]
                    .to_u64()?
                    .checked_sub(offsets[0].to_u64()?)
                    .ok_or(EngineError::Internal)?;
                let delta = total_elems
                    .checked_mul(elem_width)
                    .ok_or(EngineError::ResourceLimit)?;
                add_checked(acc, delta, max_bytes)
            }
            Weights::Weighted(ws) => {
                for (i, &w) in ws.iter().enumerate() {
                    if w != 0 {
                        let span = offsets[i + 1]
                            .to_u64()?
                            .checked_sub(offsets[i].to_u64()?)
                            .ok_or(EngineError::Internal)?;
                        let delta = span
                            .checked_mul(w)
                            .and_then(|v| v.checked_mul(elem_width))
                            .ok_or(EngineError::ResourceLimit)?;
                        add_checked(acc, delta, max_bytes)?;
                    }
                }
                Ok(())
            }
        },
        AllOr::Some(bits) => match weights {
            Weights::Unit(_) => {
                for i in 0..n {
                    if bits.value(i) {
                        let span = offsets[i + 1]
                            .to_u64()?
                            .checked_sub(offsets[i].to_u64()?)
                            .ok_or(EngineError::Internal)?;
                        let delta = span
                            .checked_mul(elem_width)
                            .ok_or(EngineError::ResourceLimit)?;
                        add_checked(acc, delta, max_bytes)?;
                    }
                }
                Ok(())
            }
            Weights::Weighted(ws) => {
                for (i, &w) in ws.iter().enumerate() {
                    if w != 0 && bits.value(i) {
                        let span = offsets[i + 1]
                            .to_u64()?
                            .checked_sub(offsets[i].to_u64()?)
                            .ok_or(EngineError::Internal)?;
                        let delta = span
                            .checked_mul(w)
                            .and_then(|v| v.checked_mul(elem_width))
                            .ok_or(EngineError::ResourceLimit)?;
                        add_checked(acc, delta, max_bytes)?;
                    }
                }
                Ok(())
            }
        },
    }
}

fn measure_list_fixed_elements(
    offsets: &PrimitiveArray,
    mask: &Mask,
    weights: Weights<'_>,
    elem_width: u64,
    max_bytes: u64,
    acc: &mut u64,
) -> Result<(), EngineError> {
    let n = weights.len();
    if offsets.len() < n + 1 {
        return Err(EngineError::Internal);
    }
    if elem_width == 0 {
        return Ok(());
    }
    dispatch_int_prim!(offsets, s => measure_list_fixed_elements_typed(s, mask, weights, elem_width, max_bytes, acc))
}

fn measure_listview_fixed_elements_typed<T: IntToU64>(
    sizes: &[T],
    mask: &Mask,
    weights: Weights<'_>,
    elem_width: u64,
    max_bytes: u64,
    acc: &mut u64,
) -> Result<(), EngineError> {
    match mask.bit_buffer() {
        AllOr::None => Ok(()),
        AllOr::All => match weights {
            Weights::Unit(_) => {
                for &raw in sizes {
                    let delta = raw
                        .to_u64()?
                        .checked_mul(elem_width)
                        .ok_or(EngineError::ResourceLimit)?;
                    add_checked(acc, delta, max_bytes)?;
                }
                Ok(())
            }
            Weights::Weighted(ws) => {
                for (&raw, &w) in sizes.iter().zip(ws.iter()) {
                    if w != 0 {
                        let delta = raw
                            .to_u64()?
                            .checked_mul(w)
                            .and_then(|v| v.checked_mul(elem_width))
                            .ok_or(EngineError::ResourceLimit)?;
                        add_checked(acc, delta, max_bytes)?;
                    }
                }
                Ok(())
            }
        },
        AllOr::Some(bits) => match weights {
            Weights::Unit(_) => {
                for (i, &raw) in sizes.iter().enumerate() {
                    if bits.value(i) {
                        let delta = raw
                            .to_u64()?
                            .checked_mul(elem_width)
                            .ok_or(EngineError::ResourceLimit)?;
                        add_checked(acc, delta, max_bytes)?;
                    }
                }
                Ok(())
            }
            Weights::Weighted(ws) => {
                for (i, (&raw, &w)) in sizes.iter().zip(ws.iter()).enumerate() {
                    if w != 0 && bits.value(i) {
                        let delta = raw
                            .to_u64()?
                            .checked_mul(w)
                            .and_then(|v| v.checked_mul(elem_width))
                            .ok_or(EngineError::ResourceLimit)?;
                        add_checked(acc, delta, max_bytes)?;
                    }
                }
                Ok(())
            }
        },
    }
}

fn measure_listview_fixed_elements(
    sizes: &PrimitiveArray,
    mask: &Mask,
    weights: Weights<'_>,
    elem_width: u64,
    max_bytes: u64,
    acc: &mut u64,
) -> Result<(), EngineError> {
    let n = weights.len();
    if sizes.len() != n {
        return Err(EngineError::Internal);
    }
    if elem_width == 0 {
        return Ok(());
    }
    dispatch_int_prim!(sizes, s => measure_listview_fixed_elements_typed(s, mask, weights, elem_width, max_bytes, acc))
}

fn build_list_element_weights_typed<T: IntToU64>(
    offsets: &[T],
    mask: &Mask,
    weights: Weights<'_>,
    elements_len: usize,
    stats: &mut LogicalStats,
) -> Result<Option<(usize, Vec<u64>)>, EngineError> {
    let n = weights.len();
    let mut min_off = usize::MAX;
    let mut max_end = 0usize;
    for i in 0..n {
        let w = weights.weight(i);
        if w != 0 && mask.value(i) {
            let s = usize::try_from(offsets[i].to_u64()?).map_err(|_| EngineError::Internal)?;
            let e = usize::try_from(offsets[i + 1].to_u64()?).map_err(|_| EngineError::Internal)?;
            if e > elements_len || e < s {
                return Err(EngineError::Internal);
            }
            if s < e {
                min_off = min_off.min(s);
                max_end = max_end.max(e);
            }
        }
    }
    if min_off >= max_end {
        return Ok(Some((0, Vec::new())));
    }
    let span = max_end - min_off;
    let temp_bytes = span
        .checked_mul(size_of::<u64>())
        .ok_or(EngineError::ResourceLimit)?;
    if temp_bytes > MAX_TEMP_WEIGHT_BYTES {
        return Ok(None);
    }
    stats.temp_bytes_allocated = stats.temp_bytes_allocated.saturating_add(temp_bytes);
    let mut elem_weights = vec![0u64; span];
    for i in 0..n {
        let w = weights.weight(i);
        if w != 0 && mask.value(i) {
            let s = usize::try_from(offsets[i].to_u64()?).map_err(|_| EngineError::Internal)?;
            let e = usize::try_from(offsets[i + 1].to_u64()?).map_err(|_| EngineError::Internal)?;
            if s < e {
                for weight in &mut elem_weights[(s - min_off)..(e - min_off)] {
                    *weight = weight.checked_add(w).ok_or(EngineError::ResourceLimit)?;
                }
            }
        }
    }
    Ok(Some((min_off, elem_weights)))
}

fn build_list_element_weights(
    offsets: &PrimitiveArray,
    mask: &Mask,
    weights: Weights<'_>,
    elements_len: usize,
    stats: &mut LogicalStats,
) -> Result<Option<(usize, Vec<u64>)>, EngineError> {
    let n = weights.len();
    if offsets.len() < n + 1 {
        return Err(EngineError::Internal);
    }
    dispatch_int_prim!(offsets, s => build_list_element_weights_typed(s, mask, weights, elements_len, stats))
}

fn build_listview_element_weights_same_typed<T: IntToU64>(
    offsets: &[T],
    sizes: &[T],
    mask: &Mask,
    weights: Weights<'_>,
    elements_len: usize,
    stats: &mut LogicalStats,
) -> Result<Option<(usize, Vec<u64>)>, EngineError> {
    let n = weights.len();
    let mut min_off = usize::MAX;
    let mut max_end = 0usize;
    for i in 0..n {
        let w = weights.weight(i);
        if w != 0 && mask.value(i) {
            let s = usize::try_from(offsets[i].to_u64()?).map_err(|_| EngineError::Internal)?;
            let len = usize::try_from(sizes[i].to_u64()?).map_err(|_| EngineError::Internal)?;
            let e = s.checked_add(len).ok_or(EngineError::ResourceLimit)?;
            if e > elements_len {
                return Err(EngineError::Internal);
            }
            if s < e {
                min_off = min_off.min(s);
                max_end = max_end.max(e);
            }
        }
    }
    if min_off >= max_end {
        return Ok(Some((0, Vec::new())));
    }
    let span = max_end - min_off;
    let temp_bytes = span
        .checked_mul(size_of::<u64>())
        .ok_or(EngineError::ResourceLimit)?;
    if temp_bytes > MAX_TEMP_WEIGHT_BYTES {
        return Ok(None);
    }
    stats.temp_bytes_allocated = stats.temp_bytes_allocated.saturating_add(temp_bytes);
    let mut elem_weights = vec![0u64; span];
    for i in 0..n {
        let w = weights.weight(i);
        if w != 0 && mask.value(i) {
            let s = usize::try_from(offsets[i].to_u64()?).map_err(|_| EngineError::Internal)?;
            let len = usize::try_from(sizes[i].to_u64()?).map_err(|_| EngineError::Internal)?;
            if len > 0 {
                for weight in &mut elem_weights[(s - min_off)..(s + len - min_off)] {
                    *weight = weight.checked_add(w).ok_or(EngineError::ResourceLimit)?;
                }
            }
        }
    }
    Ok(Some((min_off, elem_weights)))
}

fn build_listview_element_weights(
    offsets: &PrimitiveArray,
    sizes: &PrimitiveArray,
    mask: &Mask,
    weights: Weights<'_>,
    elements_len: usize,
    stats: &mut LogicalStats,
) -> Result<Option<(usize, Vec<u64>)>, EngineError> {
    let n = weights.len();
    if offsets.len() != n || sizes.len() != n {
        return Err(EngineError::Internal);
    }
    if offsets.ptype() == sizes.ptype() {
        return match offsets.ptype() {
            PType::U8 => build_listview_element_weights_same_typed(
                offsets.as_slice::<u8>(),
                sizes.as_slice::<u8>(),
                mask,
                weights,
                elements_len,
                stats,
            ),
            PType::U16 => build_listview_element_weights_same_typed(
                offsets.as_slice::<u16>(),
                sizes.as_slice::<u16>(),
                mask,
                weights,
                elements_len,
                stats,
            ),
            PType::U32 => build_listview_element_weights_same_typed(
                offsets.as_slice::<u32>(),
                sizes.as_slice::<u32>(),
                mask,
                weights,
                elements_len,
                stats,
            ),
            PType::U64 => build_listview_element_weights_same_typed(
                offsets.as_slice::<u64>(),
                sizes.as_slice::<u64>(),
                mask,
                weights,
                elements_len,
                stats,
            ),
            PType::I8 => build_listview_element_weights_same_typed(
                offsets.as_slice::<i8>(),
                sizes.as_slice::<i8>(),
                mask,
                weights,
                elements_len,
                stats,
            ),
            PType::I16 => build_listview_element_weights_same_typed(
                offsets.as_slice::<i16>(),
                sizes.as_slice::<i16>(),
                mask,
                weights,
                elements_len,
                stats,
            ),
            PType::I32 => build_listview_element_weights_same_typed(
                offsets.as_slice::<i32>(),
                sizes.as_slice::<i32>(),
                mask,
                weights,
                elements_len,
                stats,
            ),
            PType::I64 => build_listview_element_weights_same_typed(
                offsets.as_slice::<i64>(),
                sizes.as_slice::<i64>(),
                mask,
                weights,
                elements_len,
                stats,
            ),
            _ => Err(EngineError::Internal),
        };
    }
    let mut min_off = usize::MAX;
    let mut max_end = 0usize;
    for i in 0..n {
        let w = weights.weight(i);
        if w != 0 && mask.value(i) {
            let s =
                usize::try_from(offset_at_prim(offsets, i)?).map_err(|_| EngineError::Internal)?;
            let len =
                usize::try_from(offset_at_prim(sizes, i)?).map_err(|_| EngineError::Internal)?;
            let e = s.checked_add(len).ok_or(EngineError::ResourceLimit)?;
            if e > elements_len {
                return Err(EngineError::Internal);
            }
            if s < e {
                min_off = min_off.min(s);
                max_end = max_end.max(e);
            }
        }
    }
    if min_off >= max_end {
        return Ok(Some((0, Vec::new())));
    }
    let span = max_end - min_off;
    let temp_bytes = span
        .checked_mul(size_of::<u64>())
        .ok_or(EngineError::ResourceLimit)?;
    if temp_bytes > MAX_TEMP_WEIGHT_BYTES {
        return Ok(None);
    }
    stats.temp_bytes_allocated = stats.temp_bytes_allocated.saturating_add(temp_bytes);
    let mut elem_weights = vec![0u64; span];
    for i in 0..n {
        let w = weights.weight(i);
        if w != 0 && mask.value(i) {
            let s =
                usize::try_from(offset_at_prim(offsets, i)?).map_err(|_| EngineError::Internal)?;
            let len =
                usize::try_from(offset_at_prim(sizes, i)?).map_err(|_| EngineError::Internal)?;
            if len > 0 {
                for weight in &mut elem_weights[(s - min_off)..(s + len - min_off)] {
                    *weight = weight.checked_add(w).ok_or(EngineError::ResourceLimit)?;
                }
            }
        }
    }
    Ok(Some((min_off, elem_weights)))
}

fn measure_scalar_fallback(
    unique: &ArrayRef,
    weights: Weights<'_>,
    max_bytes: u64,
    acc: &mut u64,
    ctx: &mut ExecutionCtx,
    cancelled: Option<&AtomicBool>,
    stats: &mut LogicalStats,
) -> Result<(), EngineError> {
    stats.fallback_nodes += 1;
    let mut probe = unique.repeated_probe();
    for row in 0..weights.len() {
        if row & 1023 == 0 {
            check_cancel(cancelled)?;
        }
        let count = weights.weight(row);
        if count == 0 {
            continue;
        }
        stats.scalar_probes += 1;
        let scalar = probe
            .execute_scalar(row, ctx)
            .map_err(EngineError::Vortex)?;
        let row_bytes = (scalar.approx_nbytes() as u64)
            .checked_mul(count)
            .ok_or(EngineError::ResourceLimit)?;
        add_checked(acc, row_bytes, max_bytes)?;
    }
    Ok(())
}
