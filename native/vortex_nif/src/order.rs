//! Sorting, and the first rows of a query in an order.

use std::cmp::Ordering;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, PoisonError, RwLock};

use futures::StreamExt;
use hashbrown::{HashMap, HashSet};
use rustler::{Atom, Env, LocalPid, Resource, ResourceArc, Term};
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::arrays::extension::ExtensionArrayExt;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::varbinview::{BinaryView, VarBinViewDataParts};
use vortex::array::arrays::{
    Chunked, ChunkedArray, Constant, ConstantArray, Dict, DictArray, Extension, ExtensionArray,
    PrimitiveArray, Struct, StructArray, VarBinView, VarBinViewArray,
};
use vortex::array::buffer::BufferHandle;
use vortex::array::scalar_fn::builtin::cast::Cast;
use vortex::array::scalar_fn::builtin::get_item::GetItem;
use vortex::array::scalar_fn::builtin::operators::{CompareMode, CompareOperator, FloatOrder};
use vortex::array::scalar_fn::builtin::pack::Pack;
use vortex::array::validity::Validity;
use vortex::array::{
    AnyCanonical, ArrayRef, ArrayView, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute,
    match_each_integer_ptype, match_each_signed_integer_ptype, match_each_unsigned_integer_ptype,
};
use vortex::buffer::{Buffer, ByteBuffer};
use vortex::dtype::half::f16;
use vortex::dtype::{DType, Nullability, PType};
use vortex::error::VortexResult;
use vortex::expr::{BoundExpression, bound};
use vortex::extension::datetime::AnyTemporal;
use vortex::file::VortexFile;
use vortex::functions::dynamic_expression::{DynamicExpressionSource, input_field_name};
use vortex::layout::layouts::row_idx::row_idx;
use vortex::mask::Mask;
use vortex::scalar::Scalar;
use vortex::session::VortexSession;

use crate::compact::{
    compact, compact_gathered, compact_slice, compact_sparse, compact_validity, decoded_bytes,
    decodes_within,
};
use crate::crew::Crew;
use crate::group::{Cells, Column, Slot, WIDE, fields, from_float, from_signed};
use crate::hooks::{self, Fault};
use crate::local::{engine_error, read_error};
use crate::request::{self, Watch, caught, guarded};
use crate::scan::Plan;
use crate::sorting::{each_run, entries, nulls_last, sort_rows, tie_break};
use crate::{Array, EncodedArray, atoms, convert, engine};

pub const RADIX_THRESHOLD: usize = 64;

pub fn row_indices(rows: Vec<u64>) -> ArrayRef {
    PrimitiveArray::new(Buffer::from(rows), Validity::NonNullable).into_array()
}

pub fn row_indices_u32(rows: Vec<u32>) -> ArrayRef {
    PrimitiveArray::new(Buffer::from(rows), Validity::NonNullable).into_array()
}

enum RowIndices {
    U32(Vec<u32>),
    U64(Vec<u64>),
}

impl RowIndices {
    fn is_empty(&self) -> bool {
        match self {
            Self::U32(v) => v.is_empty(),
            Self::U64(v) => v.is_empty(),
        }
    }

    fn all_less_than(&self, limit: u64) -> bool {
        match self {
            Self::U32(v) => v.iter().all(|&r| u64::from(r) < limit),
            Self::U64(v) => v.iter().all(|&r| r < limit),
        }
    }

    fn into_array(self) -> ArrayRef {
        match self {
            Self::U32(v) => row_indices_u32(v),
            Self::U64(v) => row_indices(v),
        }
    }
}

/// Orders the rows of `array` by the columns of `keys`, each ascending or descending. Equal rows
/// keep their order. With `count`, returns only the first rows.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_sort<'a>(
    env: Env<'a>,
    array: ResourceArc<Array>,
    keys: ResourceArc<Array>,
    descending: Vec<bool>,
    count: Option<usize>,
    left: Option<u64>,
) -> Term<'a> {
    guarded(env, || {
        let count = count.unwrap_or(usize::MAX).min(array.0.len());
        sort(
            &array.0,
            keys.0.clone(),
            &descending,
            count,
            &Watch::new(left),
        )
        .and_then(crate::nesting::bounded)
        .map(EncodedArray::new)
    })
}

fn sort(
    array: &ArrayRef,
    keys: ArrayRef,
    descending: &[bool],
    count: usize,
    watch: &Watch,
) -> Result<ArrayRef, Atom> {
    watch.begin(Fault::SlowSort)?;
    let session = &request::executor()?.session;
    let mut ctx = session.create_execution_ctx();
    if keys.len() != array.len() {
        return Err(atoms::internal());
    }
    // Data often is in order already, such as batches that arrive by time.
    let columns = key_columns(keys, descending, &mut ctx)?;
    if in_order(&columns, descending, false) {
        let first = crate::nesting::slice(array, 0..count);
        return first
            .and_then(|first| compact_slice(&first, &mut ctx))
            .map_err(read_error);
    }
    let crew = Crew::new(request::workers(), watch);
    let rows = order_with(&columns, descending, count, &crew)?;
    watch.check()?;
    if count < array.len() {
        return pick_rows(array, rows.into_array(), session);
    }
    // The keys are no longer needed, and the gathered rows take memory.
    drop(columns);
    let rows = rows.into_array();
    if leaves(array.dtype()) > GATHERED_COLUMNS {
        let array = unchunked(array, &mut ctx).map_err(read_error)?;
        return pick_rows(&array, rows, session);
    }
    gather(array, rows, session, &crew)
}

fn pick_rows(
    array: &ArrayRef,
    indices: ArrayRef,
    session: &VortexSession,
) -> Result<ArrayRef, Atom> {
    array
        .take(indices)
        .and_then(|picked| compact_sparse(session, picked))
        .map_err(read_error)
}

/// Sorts `slice` in-place by `(key, row)` ascending using American Flag MSD radix sort on 8 bits
/// of `key` at a time, from the highest one that differs, falling back to `sort_unstable` for
/// buckets `<= 64` or when all keys match (tie-breaking by `row`). Uses 0 bytes of heap scratch
/// memory and ~3 KiB of stack per recursion level (max depth 8 = 24 KiB).
pub fn radix_sort_u64_u32(slice: &mut [(u64, u32)]) {
    if slice.len() <= RADIX_THRESHOLD {
        slice.sort_unstable();
        return;
    }
    if slice.is_sorted() {
        return;
    }
    let first = slice[0].0;
    let differing = slice.iter().fold(0, |bits, entry| bits | (entry.0 ^ first));
    let highest = u64::BITS - differing.leading_zeros();
    msd_radix_pass(slice, highest.saturating_sub(8));
}

fn msd_radix_pass(slice: &mut [(u64, u32)], shift: u32) {
    let len = slice.len();
    let mut ends = [0u32; 256];
    for &(key, _) in slice.iter() {
        ends[((key >> shift) & 0xFF) as usize] += 1;
    }

    let first_bucket = ((slice[0].0 >> shift) & 0xFF) as usize;
    if ends[first_bucket] as usize == len {
        if shift > 0 {
            msd_radix_pass(slice, shift.saturating_sub(8));
        } else {
            slice.sort_unstable();
        }
        return;
    }

    let mut starts = [0u32; 256];
    let mut offset = 0u32;
    for b in 0..256 {
        let count = ends[b];
        starts[b] = offset;
        offset += count;
        ends[b] = offset;
    }

    let mut cursors = starts;
    for b in 0..256 {
        let end = ends[b];
        while cursors[b] < end {
            let i = cursors[b] as usize;
            let target = ((slice[i].0 >> shift) & 0xFF) as usize;
            if target == b {
                cursors[b] += 1;
            } else {
                let dest = cursors[target] as usize;
                cursors[target] += 1;
                slice.swap(i, dest);
            }
        }
    }

    for b in 0..256 {
        let start = starts[b] as usize;
        let end = ends[b] as usize;
        let count = end - start;
        if count <= 1 {
            continue;
        }
        let bucket = &mut slice[start..end];
        if count <= RADIX_THRESHOLD {
            bucket.sort_unstable();
        } else if shift > 0 {
            msd_radix_pass(bucket, shift.saturating_sub(8));
        } else {
            bucket.sort_unstable();
        }
    }
}

/// Fills `valid_out` with `(encoded_key ^ flip, row as u32)` for valid rows and optionally
/// `nulls_out` with null row indices in original order.
#[allow(clippy::unnecessary_cast)]
fn fill_fixed_entries(
    column: &Column,
    descending: bool,
    valid_out: &mut Vec<(u64, u32)>,
    mut nulls_out: Option<&mut Vec<u32>>,
) {
    let flip = if descending { u64::MAX } else { 0 };
    let rows = column.valid.len();
    let all = column.valid.all_true();
    macro_rules! scan {
        ($get:expr) => {
            if all {
                valid_out.extend((0..rows).map(|r| ($get(r) ^ flip, r as u32)));
            } else if let Some(nulls) = nulls_out.as_deref_mut() {
                for r in 0..rows {
                    if column.valid.value(r) {
                        valid_out.push(($get(r) ^ flip, r as u32));
                    } else {
                        nulls.push(r as u32);
                    }
                }
            } else {
                for r in 0..rows {
                    if column.valid.value(r) {
                        valid_out.push(($get(r) ^ flip, r as u32));
                    }
                }
            }
        };
    }
    match &column.cells {
        Cells::Bool(bits) => scan!(|r| u64::from(bits.value(r))),
        Cells::Primitive(prim) => match prim.ptype() {
            PType::F64 => {
                let slice = prim.as_slice::<f64>();
                scan!(|r| from_float(slice[r]));
            }
            PType::F32 => {
                let slice = prim.as_slice::<f32>();
                scan!(|r| from_float(f64::from(slice[r])));
            }
            PType::F16 => {
                let slice: &[f16] = prim.as_slice::<f16>();
                scan!(|r: usize| from_float(slice[r].to_f64()));
            }
            ptype if ptype.is_unsigned_int() => {
                match_each_unsigned_integer_ptype!(ptype, |T| {
                    let slice = prim.as_slice::<T>();
                    scan!(|r| slice[r] as u64);
                });
            }
            ptype => {
                match_each_signed_integer_ptype!(ptype, |T| {
                    let slice = prim.as_slice::<T>();
                    scan!(|r| from_signed(slice[r] as i64));
                });
            }
        },
        _ => {}
    }
}

/// Scans a fixed-width column directly and collects only `(encoded_key, row)` strictly beating
/// the cached cutoff. Returns empty `Vec` with 0 allocations if no row beats cutoff.
#[allow(clippy::unnecessary_cast)]
fn collect_fixed_below_cutoff(
    column: &Column,
    descending: bool,
    cut_is_null: bool,
    cut_key: u64,
) -> Vec<(u64, u32)> {
    let mut winners = Vec::new();
    if cut_is_null {
        // Every non-null row beats a null cutoff; null rows tie and lose.
        let valid_count = column.valid.true_count();
        if valid_count == 0 {
            return winners;
        }
        winners.reserve(valid_count);
        fill_fixed_entries(column, descending, &mut winners, None);
        return winners;
    }
    let flip = if descending { u64::MAX } else { 0 };
    let rows = column.valid.len();
    let all = column.valid.all_true();
    macro_rules! scan_cut {
        ($get:expr) => {
            if all {
                for r in 0..rows {
                    let k = $get(r) ^ flip;
                    if k < cut_key {
                        winners.push((k, r as u32));
                    }
                }
            } else {
                for r in 0..rows {
                    if column.valid.value(r) {
                        let k = $get(r) ^ flip;
                        if k < cut_key {
                            winners.push((k, r as u32));
                        }
                    }
                }
            }
        };
    }
    match &column.cells {
        Cells::Bool(bits) => scan_cut!(|r| u64::from(bits.value(r))),
        Cells::Primitive(prim) => match prim.ptype() {
            PType::F64 => {
                let slice = prim.as_slice::<f64>();
                scan_cut!(|r| from_float(slice[r]));
            }
            PType::F32 => {
                let slice = prim.as_slice::<f32>();
                scan_cut!(|r| from_float(f64::from(slice[r])));
            }
            PType::F16 => {
                let slice: &[f16] = prim.as_slice::<f16>();
                scan_cut!(|r: usize| from_float(slice[r].to_f64()));
            }
            ptype if ptype.is_unsigned_int() => {
                match_each_unsigned_integer_ptype!(ptype, |T| {
                    let slice = prim.as_slice::<T>();
                    scan_cut!(|r| slice[r] as u64);
                });
            }
            ptype => {
                match_each_signed_integer_ptype!(ptype, |T| {
                    let slice = prim.as_slice::<T>();
                    scan_cut!(|r| from_signed(slice[r] as i64));
                });
            }
        },
        _ => {}
    }
    winners
}

/// Replaces each valid byte slice by its rank among distinct ones using `u32` indices.
/// Avoids zero-filling when `valid.all_true()`.
pub fn positions_u32<'a>(rows: usize, valid: &Mask, get: impl Fn(usize) -> &'a [u8]) -> Vec<u32> {
    let mut known: HashMap<&'a [u8], u32> = HashMap::new();
    let mut distinct: Vec<(u64, &'a [u8], u32)> = Vec::new();
    let all = valid.all_true();
    let mut numbers = Vec::with_capacity(rows);
    if all {
        for row in 0..rows {
            let value = get(row);
            let id = *known.entry(value).or_insert_with(|| {
                let id = distinct.len() as u32;
                let mut prefix = [0u8; 8];
                let len = value.len().min(8);
                prefix[..len].copy_from_slice(&value[..len]);
                distinct.push((u64::from_be_bytes(prefix), value, id));
                id
            });
            numbers.push(id);
        }
    } else {
        for row in 0..rows {
            if valid.value(row) {
                let value = get(row);
                let id = *known.entry(value).or_insert_with(|| {
                    let id = distinct.len() as u32;
                    let mut prefix = [0u8; 8];
                    let len = value.len().min(8);
                    prefix[..len].copy_from_slice(&value[..len]);
                    distinct.push((u64::from_be_bytes(prefix), value, id));
                    id
                });
                numbers.push(id);
            } else {
                numbers.push(0);
            }
        }
    }
    distinct.sort_unstable();
    let mut position = vec![0u32; distinct.len()];
    for (index, (_, _, id)) in distinct.iter().enumerate() {
        position[*id as usize] = index as u32;
    }
    if !position.is_empty() {
        for number in &mut numbers {
            *number = position[*number as usize];
        }
    }
    numbers
}

/// Pairs of rows that `in_order` compares before it looks at the result.
const PAIRS: usize = 1024;

/// Whether the rows are in the order that `sort` gives them, and none are equal if `strict`.
fn in_order(columns: &[Column], descending: &[bool], strict: bool) -> bool {
    let pairs = columns[0].valid.len().saturating_sub(1);
    if let ([first, second], [false, false]) = (columns, descending)
        && let (Some(first), Some(second)) = (plain_i64(first), plain_i64(second))
    {
        // Such as a time and a sequence number.
        return in_order_i64(first, second, strict);
    }
    let mut start = 0;
    // Most data that is not in order shows that early.
    while start < pairs {
        let count = PAIRS.min(pairs - start);
        // Whether the rows of a pair are equal in the columns so far.
        let mut equal = [true; PAIRS];
        let equal = &mut equal[..count];
        let mut wrong = false;
        for (column, &descending) in columns.iter().zip(descending) {
            wrong |= compare_pairs(column, descending, start, equal);
        }
        if wrong || (strict && equal.contains(&true)) {
            return false;
        }
        start += count;
    }
    true
}

/// Compares two columns at once, without a branch for each row.
fn in_order_i64(first: &[i64], second: &[i64], strict: bool) -> bool {
    let pairs = first.len().min(second.len()).saturating_sub(1);
    (0..pairs).step_by(PAIRS).all(|start| {
        let end = pairs.min(start + PAIRS);
        let left = first[start..end].iter().zip(&second[start..end]);
        let right = first[start + 1..=end].iter().zip(&second[start + 1..=end]);
        let mut wrong = false;
        for ((a, b), (c, d)) in left.zip(right) {
            let later = if strict { b >= d } else { b > d };
            wrong |= (a > c) | ((a == c) & later);
        }
        !wrong
    })
}

/// The values of a column of `i64` without nulls.
fn plain_i64(column: &Column) -> Option<&[i64]> {
    match &column.cells {
        Cells::Primitive(values) if values.ptype() == PType::I64 && column.valid.all_true() => {
            Some(values.as_slice::<i64>())
        }
        _ => None,
    }
}

/// Compares the rows from `start` with the next ones where the columns before are `equal`.
/// Returns whether any two are in the wrong order.
fn compare_pairs(column: &Column, descending: bool, start: usize, equal: &mut [bool]) -> bool {
    if let Cells::Primitive(values) = &column.cells
        && values.ptype().is_int()
        && column.valid.all_true()
    {
        return match_each_integer_ptype!(values.ptype(), |T| {
            let values = &values.as_slice::<T>()[start..=start + equal.len()];
            let (left, right) = (&values[..equal.len()], &values[1..]);
            let mut wrong = false;
            for ((equal, a), b) in equal.iter_mut().zip(left).zip(right) {
                wrong |= *equal & if descending { a < b } else { a > b };
                *equal &= a == b;
            }
            wrong
        });
    }
    for (index, equal) in equal.iter_mut().enumerate() {
        if *equal {
            match cmp_col_rows(column, start + index, start + index + 1, descending) {
                Ordering::Greater => return true,
                order => *equal = order == Ordering::Equal,
            }
        }
    }
    false
}

/// Whether the rows are in the order of the columns of `keys`.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_in_order(
    keys: ResourceArc<Array>,
    descending: Vec<bool>,
    strict: bool,
) -> Result<bool, Atom> {
    caught(|| {
        let mut ctx = request::executor()?.session.create_execution_ctx();
        let columns = key_columns(keys.0.clone(), &descending, &mut ctx)?;
        Ok(in_order(&columns, &descending, strict))
    })
}

/// How many rows of an array in ascending order come before `value`, and with `after` also those
/// equal to it. Reads one row for each halving of the array.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_search<'a>(
    env: Env<'a>,
    array: ResourceArc<Array>,
    value: Term<'a>,
    after: bool,
) -> Term<'a> {
    guarded(env, || search(&array.0, value, after))
}

fn search(array: &ArrayRef, value: Term, after: bool) -> Result<usize, Atom> {
    let mut budget = convert::MAX_INPUT_BYTES;
    let value = convert::scalar_input(value, array.dtype(), &mut budget)?;
    let mut ctx = request::executor()?.session.create_execution_ctx();
    let value = Column::read(ConstantArray::new(value, 1).into_array(), &mut ctx)?;
    let (mut low, mut high) = (0, array.len());
    while low < high {
        let middle = low + (high - low) / 2;
        let row = crate::nesting::slice(array, middle..middle + 1).map_err(read_error)?;
        let row = Column::read(row, &mut ctx)?;
        let before = match cmp_col_across(&row, 0, &value, 0, false) {
            Ordering::Less => true,
            Ordering::Equal => after,
            Ordering::Greater => false,
        };
        if before {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    Ok(low)
}

/// Compares two rows of one column with nulls last in both directions.
#[inline]
pub fn cmp_col_rows(col: &Column, a: usize, b: usize, descending: bool) -> Ordering {
    let va = col.valid.value(a);
    let vb = col.valid.value(b);
    match (va, vb) {
        (false, false) => Ordering::Equal,
        (false, true) => Ordering::Greater,
        (true, false) => Ordering::Less,
        (true, true) => {
            let ord = match &col.cells {
                Cells::Bool(_) | Cells::Primitive(_) => {
                    col.cells.fixed_at(a).cmp(&col.cells.fixed_at(b))
                }
                Cells::Decimal(_) => col.cells.wide_at(a).cmp(&col.cells.wide_at(b)),
                Cells::Uuid(_) => col.cells.uuid_at(a).cmp(col.cells.uuid_at(b)),
                Cells::Bytes(strings) => strings.get(a).cmp(strings.get(b)),
            };
            if descending { ord.reverse() } else { ord }
        }
    }
}

/// Sorts `run` in-place by `cols` (with `desc`), breaking final ties by original row index.
fn tie_break_all(run: &mut [u32], cols: &[Column], desc: &[bool]) {
    if run.len() <= 1 {
        return;
    }
    if cols.is_empty() {
        run.sort_unstable();
        return;
    }
    if run.len() > RADIX_THRESHOLD {
        tie_break(run, cols, desc, 0);
    } else {
        compare_all(run, cols, desc);
    }
}

/// `tie_break_all` that compares the values of two rows at a time, without memory for the keys.
pub fn compare_all(run: &mut [u32], cols: &[Column], desc: &[bool]) {
    let col = &cols[0];
    let d = desc[0];
    run.sort_unstable_by(|&a, &b| cmp_col_rows(col, a as usize, b as usize, d).then(a.cmp(&b)));
    if cols.len() > 1 {
        let mut i = 0;
        while i < run.len() {
            let first = run[i] as usize;
            let mut j = i + 1;
            while j < run.len() && cmp_col_rows(col, first, run[j] as usize, d) == Ordering::Equal {
                j += 1;
            }
            if j - i > 1 {
                tie_break_all(&mut run[i..j], &cols[1..], &desc[1..]);
            }
            i = j;
        }
    }
}

/// Keeps the best `need` rows of `run` ordered by `cols` (`desc`) with stable tie-breaking.
fn tie_break_top(run: &mut Vec<u32>, cols: &[Column], desc: &[bool], need: usize) {
    if need == 0 {
        run.clear();
        return;
    }
    if run.len() <= need {
        tie_break_all(run, cols, desc);
        return;
    }
    if cols.is_empty() {
        run.select_nth_unstable(need - 1);
        run.truncate(need);
        run.sort_unstable();
        return;
    }
    let col = &cols[0];
    let d = desc[0];
    run.select_nth_unstable_by(need - 1, |&a, &b| {
        cmp_col_rows(col, a as usize, b as usize, d)
    });
    let pivot = run[need - 1] as usize;
    let mut strict = Vec::new();
    let mut tied = Vec::new();
    for &r in run.iter() {
        match cmp_col_rows(col, r as usize, pivot, d) {
            Ordering::Less => strict.push(r),
            Ordering::Equal => tied.push(r),
            Ordering::Greater => {}
        }
    }
    tie_break_all(&mut strict, cols, desc);
    let rem = need - strict.len();
    tie_break_top(&mut tied, &cols[1..], &desc[1..], rem);
    strict.extend_from_slice(&tied);
    *run = strict;
}

/// The first `count` rows in the order of the key columns. Equal rows keep their order.
fn order(
    keys: ArrayRef,
    descending: &[bool],
    count: usize,
    ctx: &mut ExecutionCtx,
) -> Result<RowIndices, Atom> {
    order_columns(&key_columns(keys, descending, ctx)?, descending, count)
}

fn key_columns(
    keys: ArrayRef,
    descending: &[bool],
    ctx: &mut ExecutionCtx,
) -> Result<Vec<Column>, Atom> {
    let keys = fields(keys, ctx)?;
    if keys.is_empty() || keys.len() != descending.len() {
        return Err(atoms::internal());
    }
    keys.into_iter().map(|key| Column::read(key, ctx)).collect()
}

fn order_columns(
    columns: &[Column],
    descending: &[bool],
    count: usize,
) -> Result<RowIndices, Atom> {
    order_with(columns, descending, count, &Crew::alone())
}

/// `order_columns` on the threads of `crew`.
fn order_with(
    columns: &[Column],
    descending: &[bool],
    count: usize,
    crew: &Crew,
) -> Result<RowIndices, Atom> {
    let rows = columns[0].valid.len();
    let count = count.min(rows);
    if count == 0 {
        return Ok(RowIndices::U32(Vec::new()));
    }
    if rows > u32::MAX as usize {
        return order_u64(columns, descending, count);
    }
    let mut all: Vec<u32> = (0..rows as u32).collect();
    if count == rows {
        if let Some(rows) = merge_runs(columns, descending, &all) {
            return Ok(RowIndices::U32(rows));
        }
        sort_rows(&mut all, columns, descending, crew)?;
        return Ok(RowIndices::U32(all));
    }

    // Sort by the first key, then tie-break only contiguous equal-key runs.
    let valid = nulls_last(&mut all, &columns[0].valid);
    let mut nulls = all.split_off(valid);
    let next = (&columns[1..], &descending[1..]);
    let (mut entries, ties) = match entries(&columns[0], &all, descending[0], 0) {
        Some((entries, true)) => (entries, next),
        // Different values can have the same key, so ties compare them too.
        Some((entries, false)) => (entries, (columns, descending)),
        None => (all.iter().map(|&row| (0, row)).collect(), next),
    };
    drop(all);
    let mut tied = Vec::new();
    if count < valid {
        entries.select_nth_unstable_by_key(count - 1, |entry| entry.0);
        let cut = entries[count - 1].0;
        tied.extend(entries.iter().filter(|entry| entry.0 == cut).map(|e| e.1));
        entries.retain(|entry| entry.0 < cut);
    }
    radix_sort_u64_u32(&mut entries);
    let mut out: Vec<u32> = Vec::with_capacity(count);
    out.extend(entries.iter().map(|entry| entry.1));
    each_run(&entries, |places| {
        tie_break_all(&mut out[places], ties.0, ties.1);
    });
    let need = count - out.len();
    if count < valid {
        tie_break_top(&mut tied, ties.0, ties.1, need);
        out.extend_from_slice(&tied);
    } else {
        tie_break_top(&mut nulls, next.0, next.1, need);
        out.extend_from_slice(&nulls);
    }
    Ok(RowIndices::U32(out))
}

/// Sorted runs up to which it is faster to merge them than to sort all rows.
const MAX_RUNS: usize = 64;
/// Rows up to which `merge_runs` copies the keys, which is faster but takes more memory.
const COPIED_KEYS: usize = 1 << 20;

/// Orders rows that consist of a few sorted runs, such as batches that overlap in time, by two
/// fixed-width keys without nulls. `all` holds the numbers of all rows.
fn merge_runs(columns: &[Column], descending: &[bool], all: &[u32]) -> Option<Vec<u32>> {
    let ([first, second], [descends, flip]) = (columns, descending) else {
        return None;
    };
    if [first, second]
        .iter()
        .any(|column| !column.cells.is_fixed() || !column.valid.all_true())
    {
        return None;
    }
    // Most data that does not consist of few runs shows that before its keys are copied.
    let mut last = 0;
    let ends = all.iter().filter(|&&row| {
        let key = first.cells.fixed_at(row as usize) ^ if *descends { u64::MAX } else { 0 };
        std::mem::replace(&mut last, key) > key
    });
    if ends.take(MAX_RUNS).count() == MAX_RUNS {
        return None;
    }
    let (entries, _) = entries(first, all, *descends, 0)?;
    // Without nulls, the entry of a row is at its number.
    let flip = if *flip { u64::MAX } else { 0 };
    let keys = |row: u32| {
        let second = second.cells.fixed_at(row as usize) ^ flip;
        (entries[row as usize].0, second)
    };
    let (mut runs, mut last) = (1, (0, 0));
    for &row in all {
        let key = keys(row);
        if key < last {
            runs += 1;
            if runs > MAX_RUNS {
                return None;
            }
        }
        last = key;
    }
    // The standard sort is stable, finds the runs and merges them.
    if all.len() <= COPIED_KEYS {
        let mut rows: Vec<_> = all.iter().map(|&row| (keys(row), row)).collect();
        rows.sort_by_key(|row| row.0);
        return Some(rows.into_iter().map(|(_, row)| row).collect());
    }
    let mut rows = all.to_vec();
    rows.sort_by_key(|&row| keys(row));
    Some(rows)
}

/// Decodes the chunked columns of a table. To take rows in any order out of many chunks takes
/// several times longer than out of one.
fn unchunked(array: &ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    let array = if array.is::<Chunked>() {
        array.clone().execute::<Canonical>(ctx)?.into_array()
    } else {
        array.clone()
    };
    let Some(table) = array.as_opt::<Struct>() else {
        return Ok(array);
    };
    if !table
        .iter_unmasked_fields()
        .any(|field| field.is::<Chunked>())
    {
        return Ok(array);
    }
    let fields = table
        .iter_unmasked_fields()
        .map(|field| match field.is::<Chunked>() {
            true => Ok(field.clone().execute::<Canonical>(ctx)?.into_array()),
            false => Ok(field.clone()),
        })
        .collect::<VortexResult<Vec<_>>>()?;
    let validity = array.validity()?;
    let names = table.names().clone();
    StructArray::try_new(names, fields, array.len(), validity).map(IntoArray::into_array)
}

/// Columns up to which a sort puts the rows in place. For wider tables that takes longer than the
/// sort itself, for nothing if little of the result is used.
const GATHERED_COLUMNS: usize = 16;
/// Values below which one thread gathers all columns.
const GATHERED_ALONE: usize = 262_144;
/// Texts below which each is quick to read wherever it is.
const SCATTERED_TEXTS: usize = 262_144;
/// Texts that one thread copies at once.
const COPIED_TEXTS: usize = 65_536;
/// Bytes of a text, on average, from which it matters little that the next one is elsewhere.
const LONG_TEXT: u64 = 256;

/// Puts the `rows` of an array in place, one column on each thread. A lazy `take` would leave that
/// to every later use of the result, and keep the row numbers beside the values in their old order.
fn gather(
    array: &ArrayRef,
    rows: ArrayRef,
    session: &VortexSession,
    crew: &Crew,
) -> Result<ArrayRef, Atom> {
    let mut ctx = session.create_execution_ctx();
    let array = if in_parts(array) {
        let table = array.clone().execute::<Canonical>(&mut ctx);
        &table.map_err(read_error)?.into_array()
    } else {
        array
    };
    let table = array.as_opt::<Struct>();
    let columns: Vec<_> = match table {
        Some(table) => table.iter_unmasked_fields().cloned().collect(),
        None => vec![array.clone()],
    };
    let alone = Crew::alone();
    let crew = match rows.len().saturating_mul(columns.len()) < GATHERED_ALONE {
        true => &alone,
        false => crew,
    };
    let mut gathered: Vec<Option<ArrayRef>> = vec![None; columns.len()];
    // Decided here, so that it does not depend on which thread is first.
    let mut growth = Growth::of(array);
    let work: Vec<_> = columns
        .into_iter()
        .zip(&mut gathered)
        .map(|(column, gathered)| (growth.planned(&column), column, gathered))
        .collect();
    let growth = growth;
    crew.each(work, |(planned, column, gathered)| {
        let mut ctx = session.create_execution_ctx();
        *gathered = Some(match planned {
            Some(planned) => {
                let placed = gather_column(&column, &rows, &mut ctx).map_err(read_error)?;
                // Text and lists can take more than their number of rows tells.
                match growth.allows(placed.nbytes(), planned) {
                    true => placed,
                    false => pick_rows(&column, rows.clone(), session)?,
                }
            }
            None => {
                let column = unchunked(&column, &mut ctx).map_err(read_error)?;
                pick_rows(&column, rows.clone(), session)?
            }
        });
        Ok(())
    })?;
    let mut columns = Vec::with_capacity(gathered.len());
    for column in gathered.into_iter().flatten() {
        columns.push(gather_text(column, crew, &mut ctx)?);
    }
    let Some(table) = table else {
        return columns.pop().ok_or_else(atoms::internal);
    };
    let validity = array
        .validity()
        .and_then(|validity| validity.take(&rows))
        .and_then(|validity| compact_validity(validity, &mut ctx));
    let validity = validity.map_err(read_error)?;
    StructArray::try_new(table.names().clone(), columns, rows.len(), validity)
        .map(IntoArray::into_array)
        .map_err(read_error)
}

/// How much more memory the columns of a table may take in place than they do encoded. Few bytes
/// can stand for many values, and such columns are then better left as they are.
struct Growth(AtomicU64);

impl Growth {
    /// Always allowed, however few bytes the table is in.
    const LEAST: u64 = 64 * 1024 * 1024;

    fn of(table: &ArrayRef) -> Self {
        Self(AtomicU64::new(Self::LEAST.max(3 * table.nbytes())))
    }

    /// The bytes that a column may take, of which this table then has less left. Returns `None`
    /// if it has too little.
    fn planned(&mut self, column: &ArrayRef) -> Option<u64> {
        let encoded = column.nbytes();
        let placed = encoded.max(placed_bytes(column));
        self.allows(placed, encoded).then_some(placed)
    }

    fn allows(&self, bytes: u64, planned: u64) -> bool {
        let more = bytes.saturating_sub(planned);
        let take = |left: u64| left.checked_sub(more);
        let taken = self
            .0
            .fetch_update(AtomicOrdering::Relaxed, AtomicOrdering::Relaxed, take);
        taken.is_ok()
    }
}

/// The least bytes that `gather_column` needs for the values of a column.
fn placed_bytes(column: &ArrayRef) -> u64 {
    if column.is::<Constant>() {
        return 0;
    }
    if let Some(dictionary) = dictionary(column) {
        return placed_bytes(dictionary.codes()) + dictionary.values().nbytes();
    }
    if let Some(extension) = column.as_opt::<Extension>() {
        return placed_bytes(extension.storage_array());
    }
    if let Some(table) = column.as_opt::<Struct>() {
        return table.iter_unmasked_fields().map(placed_bytes).sum();
    }
    decoded_bytes(column)
}

/// The number of columns, counting those within columns.
fn leaves(dtype: &DType) -> usize {
    match dtype {
        DType::Struct(fields, _) => fields.fields().map(|field| leaves(&field)).sum(),
        DType::Extension(extension) => leaves(extension.storage_dtype()),
        _ => 1,
    }
}

/// `array` as a dictionary, whose values are worth keeping. With as many values as rows, it is an
/// earlier `take`.
fn dictionary(array: &ArrayRef) -> Option<ArrayView<'_, Dict>> {
    array
        .as_opt::<Dict>()
        .filter(|dictionary| dictionary.values().len() < array.len())
}

/// Copies the text of many rows in their order, a range of rows on each thread. Until then, only
/// the views of the text are in order, and each use would read it from all over memory.
fn gather_text(array: ArrayRef, crew: &Crew, ctx: &mut ExecutionCtx) -> Result<ArrayRef, Atom> {
    let rows = array.len();
    let Some(text) = array.as_opt::<VarBinView>() else {
        return Ok(array);
    };
    if rows < SCATTERED_TEXTS || text.data_buffers().is_empty() {
        return Ok(array);
    }
    let valid = array
        .validity()
        .and_then(|validity| validity.execute_mask(rows, ctx))
        .map_err(read_error)?;
    let stored: u64 = text.data_buffers().iter().map(|b| b.len() as u64).sum();
    let referenced: u64 = text
        .views()
        .iter()
        .enumerate()
        .filter(|(row, view)| !view.is_inlined() && valid.value(*row))
        .map(|(_, view)| u64::from(view.len()))
        .sum();
    // Rows that share their text, as those of a dictionary do, would take more memory. The
    // positions in a view have 32 bits.
    if referenced > stored.min(u64::from(u32::MAX)) || referenced > LONG_TEXT * rows as u64 {
        return Ok(array);
    }
    let Ok(text) = array.try_downcast::<VarBinView>() else {
        return Err(atoms::internal());
    };
    let VarBinViewDataParts {
        dtype,
        buffers,
        views,
        validity,
    } = text.into_data_parts();
    let sources: Vec<ByteBuffer> = buffers.iter().map(BufferHandle::to_host_sync).collect();
    drop(buffers);
    let mut views = Buffer::<BinaryView>::from_byte_buffer(views.into_host_sync()).into_mut();
    let chunk = COPIED_TEXTS.max(rows.div_ceil(4 * crew.threads()));
    let mut copies = vec![ByteBuffer::empty(); rows.div_ceil(chunk)];
    let work = views
        .chunks_mut(chunk)
        .zip(&mut copies)
        .enumerate()
        .collect();
    crew.each(work, |(index, (views, copy))| {
        let row = index * chunk;
        let taken = views.iter().enumerate();
        let taken = taken.filter(|(at, view)| !view.is_inlined() && valid.value(row + at));
        let mut bytes = Vec::with_capacity(taken.map(|(_, view)| view.len() as usize).sum());
        for (at, view) in views.iter_mut().enumerate() {
            if !valid.value(row + at) {
                *view = BinaryView::empty_view();
            } else if !view.is_inlined() {
                let place = view.as_view();
                let text = &sources[place.buffer_index as usize].as_slice()[place.as_range()];
                *view = BinaryView::make_view(text, index as u32, bytes.len() as u32);
                bytes.extend_from_slice(text);
            }
        }
        *copy = ByteBuffer::from(bytes);
        Ok(())
    })?;
    // SAFETY: Each view is that of a valid value before, with the place of its copy.
    let text =
        unsafe { VarBinViewArray::new_unchecked(views.freeze(), copies.into(), dtype, validity) };
    Ok(text.into_array())
}

/// Rows, and bytes of them, that a writer puts in place at once.
const WRITTEN_ROWS: usize = 65_536;
const WRITTEN_BYTES: u64 = 64 * 1024 * 1024;

/// The ranges of rows in which to write a table whose columns are the rows of others in another
/// order, as those of a wide sorted table are. The writer reads its input several times, and would
/// gather the same rows each time. Returns `None` if the table can be written as it is.
pub fn scattered_ranges(table: &ArrayRef) -> Option<Vec<Range<usize>>> {
    let rows = table.len();
    if !is_scattered(table, rows) {
        return None;
    }
    let row = decoded_bytes(table).div_ceil(rows.max(1) as u64).max(1);
    let most = usize::try_from(WRITTEN_BYTES / row).unwrap_or(WRITTEN_ROWS);
    let step = most.clamp(8192, WRITTEN_ROWS);
    let ranges = (0..rows).step_by(step);
    Some(ranges.map(|row| row..rows.min(row + step)).collect())
}

/// Whether `array`, a column of a table with this many rows, picks them out of decoded values. A
/// dictionary has fewer values.
fn is_scattered(array: &ArrayRef, rows: usize) -> bool {
    if let Some(picked) = array.as_opt::<Dict>() {
        return picked.values().len() >= rows && picked.values().is::<AnyCanonical>();
    }
    if let Some(extension) = array.as_opt::<Extension>() {
        return is_scattered(extension.storage_array(), rows);
    }
    array.as_opt::<Struct>().is_some_and(|table| {
        table
            .iter_unmasked_fields()
            .any(|field| is_scattered(field, rows))
    })
}

/// The rows of a range from `scattered_ranges`, with the scattered columns in place.
pub fn placed_range(
    table: &ArrayRef,
    range: Range<usize>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let part = crate::nesting::slice(table, range)?;
    let part = part.execute::<Canonical>(ctx)?.into_array();
    place_scattered(&part, table.len(), ctx)
}

fn place_scattered(
    array: &ArrayRef,
    rows: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if !is_scattered(array, rows) {
        return Ok(array.clone());
    }
    if let Some(extension) = array.as_opt::<Extension>() {
        let storage = place_scattered(extension.storage_array(), rows, ctx)?;
        let dtype = extension.ext_dtype().clone();
        return Ok(ExtensionArray::try_new(dtype, storage)?.into_array());
    }
    if let Some(table) = array.as_opt::<Struct>() {
        let fields = table
            .iter_unmasked_fields()
            .map(|field| place_scattered(field, rows, ctx))
            .collect::<VortexResult<Vec<_>>>()?;
        let names = table.names().clone();
        return StructArray::try_new(names, fields, array.len(), array.validity()?)
            .map(IntoArray::into_array);
    }
    Ok(array.clone().execute::<Canonical>(ctx)?.into_array())
}

/// Whether the columns or values of `array` are not at hand until it is decoded.
fn in_parts(array: &ArrayRef) -> bool {
    array.is::<Chunked>() || (matches!(array.dtype(), DType::Struct(..)) && !array.is::<Struct>())
}

fn gather_column(
    values: &ArrayRef,
    rows: &ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if values.is::<Constant>() {
        return values.take(rows.clone());
    }
    if in_parts(values) {
        // To take rows in any order out of many chunks takes several times longer than out of one.
        let values = values.clone().execute::<Canonical>(ctx)?.into_array();
        return gather_column(&values, rows, ctx);
    }
    if let Some(dictionary) = dictionary(values) {
        let codes = gather_column(dictionary.codes(), rows, ctx)?;
        return Ok(DictArray::try_new(codes, dictionary.values().clone())?.into_array());
    }
    if let Some(extension) = values.as_opt::<Extension>() {
        let storage = gather_column(extension.storage_array(), rows, ctx)?;
        let dtype = extension.ext_dtype().clone();
        return Ok(ExtensionArray::try_new(dtype, storage)?.into_array());
    }
    if let Some(table) = values.as_opt::<Struct>() {
        let fields = table
            .iter_unmasked_fields()
            .map(|field| gather_column(field, rows, ctx))
            .collect::<VortexResult<Vec<_>>>()?;
        let validity = compact_validity(values.validity()?.take(rows)?, ctx)?;
        let names = table.names().clone();
        return StructArray::try_new(names, fields, rows.len(), validity)
            .map(IntoArray::into_array);
    }
    let gathered = values.take(rows.clone())?;
    compact_gathered(gathered.execute::<Canonical>(ctx)?, ctx)
}

/// Fallback for arrays exceeding `u32::MAX` rows.
fn order_u64(columns: &[Column], descending: &[bool], count: usize) -> Result<RowIndices, Atom> {
    let rows = columns[0].valid.len();
    let mut indices: Vec<u64> = (0..rows as u64).collect();
    let cmp = |&a: &u64, &b: &u64| {
        for (col, &desc) in columns.iter().zip(descending) {
            let ord = cmp_col_rows(col, a as usize, b as usize, desc);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        a.cmp(&b)
    };
    if count < rows {
        indices.select_nth_unstable_by(count - 1, cmp);
        indices.truncate(count);
    }
    indices.sort_unstable_by(cmp);
    Ok(RowIndices::U64(indices))
}

/// Compares row `a` of `lcol` against row `b` of `rcol` with nulls last in both directions.
#[inline]
fn cmp_col_across(lcol: &Column, a: usize, rcol: &Column, b: usize, descending: bool) -> Ordering {
    let va = lcol.valid.value(a);
    let vb = rcol.valid.value(b);
    match (va, vb) {
        (false, false) => Ordering::Equal,
        (false, true) => Ordering::Greater,
        (true, false) => Ordering::Less,
        (true, true) => {
            let ord = match (&lcol.cells, &rcol.cells) {
                (Cells::Bool(_) | Cells::Primitive(_), Cells::Bool(_) | Cells::Primitive(_)) => {
                    lcol.cells.fixed_at(a).cmp(&rcol.cells.fixed_at(b))
                }
                (Cells::Decimal(_), Cells::Decimal(_)) => {
                    lcol.cells.wide_at(a).cmp(&rcol.cells.wide_at(b))
                }
                (Cells::Uuid(_), Cells::Uuid(_)) => {
                    lcol.cells.uuid_at(a).cmp(rcol.cells.uuid_at(b))
                }
                (Cells::Bytes(ls), Cells::Bytes(rs)) => ls.get(a).cmp(rs.get(b)),
                _ => Ordering::Equal,
            };
            if descending { ord.reverse() } else { ord }
        }
    }
}

/// Compares row `a` of `left` against row `b` of `right` across all key columns (nulls last).
#[inline]
fn compare_row_across(
    left: &[Column],
    a: usize,
    right: &[Column],
    b: usize,
    descending: &[bool],
) -> Ordering {
    for ((lcol, rcol), &desc) in left.iter().zip(right).zip(descending) {
        let ord = cmp_col_across(lcol, a, rcol, b, desc);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/// O(K) merge of two already-sorted single fixed-width key columns into `u32` indices over
/// `[left, right]`. Ties always pick `left` (earlier rows win). Nulls are always last.
#[allow(clippy::unnecessary_cast)]
fn merge_two_sorted_fixed_u32(
    left: &Column,
    right: &Column,
    descending: bool,
    out_len: usize,
) -> Vec<u32> {
    let left_len = left.valid.len();
    let right_len = right.valid.len();
    // Both columns are sorted with nulls last, so valid rows occupy `0..valid_count` and
    // null rows occupy `valid_count..len`.
    let left_valid = if left.valid.all_true() {
        left_len
    } else {
        left.valid.true_count()
    };
    let right_valid = if right.valid.all_true() {
        right_len
    } else {
        right.valid.true_count()
    };
    let base = left_len as u32;
    let flip = if descending { u64::MAX } else { 0 };
    let mut out = Vec::with_capacity(out_len);

    macro_rules! merge_keys {
        ($left_get:expr, $right_get:expr) => {{
            let mut i = 0usize;
            let mut j = 0usize;
            if i < left_valid && j < right_valid {
                let mut lk = $left_get(0) ^ flip;
                let mut rk = $right_get(0) ^ flip;
                while out.len() < out_len {
                    if lk <= rk {
                        out.push(i as u32);
                        i += 1;
                        if i == left_valid {
                            break;
                        }
                        lk = $left_get(i) ^ flip;
                    } else {
                        out.push(base + j as u32);
                        j += 1;
                        if j == right_valid {
                            break;
                        }
                        rk = $right_get(j) ^ flip;
                    }
                }
            }
            if out.len() < out_len {
                let rem = out_len - out.len();
                if i < left_valid {
                    let take = rem.min(left_valid - i);
                    out.extend((i..i + take).map(|idx| idx as u32));
                } else if j < right_valid {
                    let take = rem.min(right_valid - j);
                    out.extend((j..j + take).map(|idx| base + idx as u32));
                }
            }
        }};
    }

    match (&left.cells, &right.cells) {
        (Cells::Bool(lb), Cells::Bool(rb)) => {
            merge_keys!(|i| u64::from(lb.value(i)), |j| u64::from(rb.value(j)));
        }
        (Cells::Primitive(lp), Cells::Primitive(rp)) if lp.ptype() == rp.ptype() => {
            match lp.ptype() {
                PType::F64 => {
                    let ls = lp.as_slice::<f64>();
                    let rs = rp.as_slice::<f64>();
                    merge_keys!(|i| from_float(ls[i]), |j| from_float(rs[j]));
                }
                PType::F32 => {
                    let ls = lp.as_slice::<f32>();
                    let rs = rp.as_slice::<f32>();
                    merge_keys!(|i| from_float(f64::from(ls[i])), |j| from_float(f64::from(
                        rs[j]
                    )));
                }
                PType::F16 => {
                    let ls: &[f16] = lp.as_slice::<f16>();
                    let rs: &[f16] = rp.as_slice::<f16>();
                    merge_keys!(
                        |i: usize| from_float(ls[i].to_f64()),
                        |j: usize| from_float(rs[j].to_f64())
                    );
                }
                ptype if ptype.is_unsigned_int() => {
                    match_each_unsigned_integer_ptype!(ptype, |T| {
                        let ls = lp.as_slice::<T>();
                        let rs = rp.as_slice::<T>();
                        merge_keys!(|i| ls[i] as u64, |j| rs[j] as u64);
                    });
                }
                ptype => {
                    match_each_signed_integer_ptype!(ptype, |T| {
                        let ls = lp.as_slice::<T>();
                        let rs = rp.as_slice::<T>();
                        merge_keys!(|i| from_signed(ls[i] as i64), |j| from_signed(rs[j] as i64));
                    });
                }
            }
        }
        _ => {
            merge_keys!(|i| left.cells.fixed_at(i), |j| right.cells.fixed_at(j));
        }
    }

    // Drain nulls: `left` nulls strictly precede `right` nulls for tie-breaking.
    if out.len() < out_len {
        let take_left = (out_len - out.len()).min(left_len - left_valid);
        out.extend((left_valid..left_valid + take_left).map(|idx| idx as u32));
        if out.len() < out_len {
            let take_right = (out_len - out.len()).min(right_len - right_valid);
            out.extend((right_valid..right_valid + take_right).map(|idx| base + idx as u32));
        }
    }
    out
}

/// O(K) two-way merge of two already-sorted key structs, producing up to `count` indices into
/// the concatenated `[left_keys, right_keys]`. Equal keys always pick `left_keys` first.
fn merge_two_sorted(
    left_keys: &ArrayRef,
    right_keys: &ArrayRef,
    descending: &[bool],
    count: usize,
    ctx: &mut ExecutionCtx,
) -> Result<RowIndices, Atom> {
    let left_arrays = fields(left_keys.clone(), ctx)?;
    let right_arrays = fields(right_keys.clone(), ctx)?;
    if left_arrays.is_empty()
        || left_arrays.len() != descending.len()
        || right_arrays.len() != descending.len()
    {
        return Err(atoms::internal());
    }
    let left_len = left_keys.len();
    let right_len = right_keys.len();
    let total = left_len.saturating_add(right_len);
    let out_len = count.min(total);
    if out_len == 0 {
        return Ok(RowIndices::U32(Vec::new()));
    }
    if left_len == 0 || right_len == 0 {
        return if total <= u32::MAX as usize {
            Ok(RowIndices::U32((0..out_len as u32).collect()))
        } else {
            Ok(RowIndices::U64((0..out_len as u64).collect()))
        };
    }

    let left_cols: Vec<Column> = left_arrays
        .into_iter()
        .map(|k| Column::read(k, ctx))
        .collect::<Result<_, _>>()?;
    let right_cols: Vec<Column> = right_arrays
        .into_iter()
        .map(|k| Column::read(k, ctx))
        .collect::<Result<_, _>>()?;

    if total <= u32::MAX as usize {
        if descending.len() == 1 && left_cols[0].cells.is_fixed() && right_cols[0].cells.is_fixed()
        {
            return Ok(RowIndices::U32(merge_two_sorted_fixed_u32(
                &left_cols[0],
                &right_cols[0],
                descending[0],
                out_len,
            )));
        }
        let base = left_len as u32;
        let mut out = Vec::with_capacity(out_len);
        let mut i = 0usize;
        let mut j = 0usize;
        while out.len() < out_len && i < left_len && j < right_len {
            match compare_row_across(&left_cols, i, &right_cols, j, descending) {
                Ordering::Less | Ordering::Equal => {
                    out.push(i as u32);
                    i += 1;
                }
                Ordering::Greater => {
                    out.push(base + j as u32);
                    j += 1;
                }
            }
        }
        if out.len() < out_len {
            let rem = out_len - out.len();
            if i < left_len {
                let take = rem.min(left_len - i);
                out.extend((i..i + take).map(|idx| idx as u32));
            } else if j < right_len {
                let take = rem.min(right_len - j);
                out.extend((j..j + take).map(|idx| base + idx as u32));
            }
        }
        return Ok(RowIndices::U32(out));
    }

    let base = left_len as u64;
    let mut out = Vec::with_capacity(out_len);
    let mut i = 0usize;
    let mut j = 0usize;
    while out.len() < out_len && i < left_len && j < right_len {
        match compare_row_across(&left_cols, i, &right_cols, j, descending) {
            Ordering::Less | Ordering::Equal => {
                out.push(i as u64);
                i += 1;
            }
            Ordering::Greater => {
                out.push(base + j as u64);
                j += 1;
            }
        }
    }
    if out.len() < out_len {
        let rem = out_len - out.len();
        if i < left_len {
            let take = rem.min(left_len - i);
            out.extend((i..i + take).map(|idx| idx as u64));
        } else if j < right_len {
            let take = rem.min(right_len - j);
            out.extend((j..j + take).map(|idx| base + idx as u64));
        }
    }
    Ok(RowIndices::U64(out))
}

/// Cached cutoff value from `held.keys[count - 1]` for O(log N) `wanted()` and O(N) pre-filtering.
enum Cutoff {
    Fixed { is_null: bool, key: u64 },
    Multi(Vec<CutoffVal>),
}

#[derive(Clone)]
enum CutoffVal {
    Null,
    Fixed(u64),
    Wide([u8; WIDE]),
    Uuid([u8; 16]),
    Bytes(Box<[u8]>),
}

fn extract_cutoff(
    keys: &ArrayRef,
    row: usize,
    descending: &[bool],
    ctx: &mut ExecutionCtx,
) -> Result<Cutoff, Atom> {
    let last = keys.slice(row..row + 1).map_err(read_error)?;
    let key_arrays = fields(last, ctx)?;
    if key_arrays.len() != descending.len() {
        return Err(atoms::internal());
    }
    let cols: Vec<Column> = key_arrays
        .into_iter()
        .map(|k| Column::read(k, ctx))
        .collect::<Result<_, _>>()?;
    if cols.len() == 1 && cols[0].cells.is_fixed() {
        let col = &cols[0];
        let flip = if descending[0] { u64::MAX } else { 0 };
        if col.valid.value(0) {
            return Ok(Cutoff::Fixed {
                is_null: false,
                key: col.cells.fixed_at(0) ^ flip,
            });
        } else {
            return Ok(Cutoff::Fixed {
                is_null: true,
                key: 0,
            });
        }
    }
    let vals = cols
        .iter()
        .zip(descending)
        .map(|(col, &desc)| cutoff_value(col, desc))
        .collect();
    Ok(Cutoff::Multi(vals))
}

/// The value of a column with one row.
fn cutoff_value(col: &Column, desc: bool) -> CutoffVal {
    if !col.valid.value(0) {
        return CutoffVal::Null;
    }
    match &col.cells {
        Cells::Bool(_) | Cells::Primitive(_) => {
            let flip = if desc { u64::MAX } else { 0 };
            CutoffVal::Fixed(col.cells.fixed_at(0) ^ flip)
        }
        Cells::Decimal(_) => CutoffVal::Wide(col.cells.wide_at(0)),
        Cells::Uuid(_) => {
            let mut u = [0u8; 16];
            u.copy_from_slice(col.cells.uuid_at(0));
            CutoffVal::Uuid(u)
        }
        Cells::Bytes(strings) => CutoffVal::Bytes(strings.get(0).into()),
    }
}

#[inline]
fn compare_row_to_cutoff(
    cols: &[Column],
    row: usize,
    cutoff: &Cutoff,
    descending: &[bool],
) -> Ordering {
    match cutoff {
        Cutoff::Fixed { is_null, key } => {
            let col = &cols[0];
            let valid = col.valid.value(row);
            match (valid, *is_null) {
                (false, true) => Ordering::Equal,
                (false, false) => Ordering::Greater,
                (true, true) => Ordering::Less,
                (true, false) => {
                    let flip = if descending[0] { u64::MAX } else { 0 };
                    (col.cells.fixed_at(row) ^ flip).cmp(key)
                }
            }
        }
        Cutoff::Multi(vals) => {
            for ((col, cut), &desc) in cols.iter().zip(vals).zip(descending) {
                let valid = col.valid.value(row);
                let ord = match (valid, cut) {
                    (false, CutoffVal::Null) => Ordering::Equal,
                    (false, _) => Ordering::Greater,
                    (true, CutoffVal::Null) => Ordering::Less,
                    (true, CutoffVal::Fixed(c)) => {
                        let flip = if desc { u64::MAX } else { 0 };
                        (col.cells.fixed_at(row) ^ flip).cmp(c)
                    }
                    (true, CutoffVal::Wide(c)) => {
                        let o = col.cells.wide_at(row).cmp(c);
                        if desc { o.reverse() } else { o }
                    }
                    (true, CutoffVal::Uuid(c)) => {
                        let o = col.cells.uuid_at(row).cmp(c.as_slice());
                        if desc { o.reverse() } else { o }
                    }
                    (true, CutoffVal::Bytes(c)) => {
                        let o = col.cells.bytes_at(row).cmp(c.as_ref());
                        if desc { o.reverse() } else { o }
                    }
                };
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            Ordering::Equal
        }
    }
}

/// The most rows, and the bytes that they may always take, for which `pick_best` decodes them.
const DECODED_ROWS: usize = 4_096;
const DECODED_BYTES: u64 = 64 * 1024;

/// How many rows of other files wait before they are sorted into the best, if they are small.
const WAITING_ROWS: usize = 512;

/// Picks rows that are among the best so far. Those may be compared and picked from many times,
/// and each time would decode the whole block that encoded rows come from, so few rows are
/// decoded here, unless they would take noticeably more of `max_bytes`.
fn pick_best(
    array: &ArrayRef,
    indices: ArrayRef,
    max_bytes: u64,
    session: &VortexSession,
    ctx: &mut ExecutionCtx,
) -> Result<ArrayRef, Atom> {
    let picked = pick_rows(array, indices, session)?;
    let most = picked.nbytes().max(DECODED_BYTES.min(max_bytes / 8));
    if picked.len() > DECODED_ROWS || !decodes_within(&picked, most) {
        return Ok(picked);
    }
    let decoded = compact(picked.clone(), ctx).map_err(read_error)?;
    Ok(if decoded.nbytes() <= most {
        decoded
    } else {
        picked
    })
}

/// The best rows seen so far. Holds at most `count` rows in order, and fewer than that again (or
/// `max_bytes`) that wait to be sorted into them, so that a large `count` is not sorted anew for
/// every batch.
struct Best {
    count: usize,
    descending: Vec<bool>,
    max_bytes: u64,
    dtype: DType,
    /// Keys and rows, in order.
    held: Option<Part>,
    /// Cached cutoff from `held.keys[count - 1]` once `held` reaches `count` rows.
    cutoff: Option<Arc<Cutoff>>,
    /// Later parts, each in order.
    waiting: Vec<Part>,
    /// How many rows may wait: `count` within a file, where each batch gains from a new cutoff.
    patience: usize,
}

/// Keys and rows, in order.
struct Part {
    keys: ArrayRef,
    rows: ArrayRef,
    /// The size of both, which takes a while to add up.
    nbytes: u64,
}

impl Part {
    fn new(keys: ArrayRef, rows: ArrayRef) -> Self {
        Self {
            nbytes: keys.nbytes() + rows.nbytes(),
            keys,
            rows,
        }
    }
}

impl Best {
    fn new(
        dtype: &DType,
        count: usize,
        descending: Vec<bool>,
        max_bytes: u64,
    ) -> Result<Self, Atom> {
        let dtype = dtype
            .as_struct_fields_opt()
            .and_then(|fields| fields.field_by_index(1))
            .ok_or_else(atoms::internal)?;
        Ok(Self {
            count,
            descending,
            max_bytes,
            dtype,
            held: None,
            cutoff: None,
            waiting: Vec::new(),
            patience: count,
        })
    }

    /// Whether the rows of `plan` are compared by a single number.
    fn by_number(&self, plan: &Plan) -> bool {
        let keys = plan.fields().first().map(BoundExpression::dtype);
        let keys = keys.and_then(DType::as_struct_fields_opt);
        self.descending.len() == 1
            && keys
                .and_then(|keys| keys.field_by_index(0))
                .is_some_and(|key| is_fixed_dtype(&key))
    }

    /// Filters a sorted later `part` against the current cutoff and adds any surviving prefix.
    fn add_part(
        &mut self,
        part: Part,
        watch: &Watch,
        session: &VortexSession,
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        let wanted = self.wanted(&part.keys, ctx)?;
        if wanted == 0 {
            return Ok(());
        }
        let waiting_rows: usize = self.waiting.iter().map(|p| p.keys.len()).sum::<usize>() + wanted;
        let will_settle = self.held.is_none() || waiting_rows >= self.patience;
        let part = if wanted < part.keys.len() {
            if will_settle {
                // `settle` runs immediately and compacts the surviving rows, so avoid an
                // extra copy of the slice right before settling.
                Part::new(
                    part.keys.slice(0..wanted).map_err(read_error)?,
                    part.rows.slice(0..wanted).map_err(read_error)?,
                )
            } else {
                // A copy, because a slice kept in `waiting` would pin the whole part.
                let first = |array: &ArrayRef, ctx: &mut ExecutionCtx| {
                    array
                        .slice(0..wanted)
                        .and_then(|array| compact(array, ctx))
                        .map_err(read_error)
                };
                Part::new(first(&part.keys, ctx)?, first(&part.rows, ctx)?)
            }
        } else {
            part
        };
        self.add(part, watch, session, ctx)
    }

    /// Adds the best rows of a later part of the data.
    fn merge(
        &mut self,
        other: Self,
        watch: &Watch,
        session: &VortexSession,
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        self.patience = self.count.max(WAITING_ROWS);
        for part in other.held.into_iter().chain(other.waiting) {
            self.add_part(part, watch, session, ctx)?;
        }
        Ok(())
    }

    /// How many rows of a later part, whose keys are in order, can be among the best: those
    /// strictly before the last of `count` rows that are held. Computed in O(log N) via binary
    /// search against the cached cutoff (equal rows lose because `held` came earlier).
    fn wanted(&self, keys: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<usize, Atom> {
        let Some(cutoff) = &self.cutoff else {
            return Ok(keys.len());
        };
        if keys.is_empty() {
            return Ok(0);
        }
        let key_arrays = fields(keys.clone(), ctx)?;
        if key_arrays.len() != self.descending.len() {
            return Err(atoms::internal());
        }
        let cols: Vec<Column> = key_arrays
            .into_iter()
            .map(|k| Column::read(k, ctx))
            .collect::<Result<_, _>>()?;
        let mut lo = 0usize;
        let mut hi = keys.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if compare_row_to_cutoff(&cols, mid, cutoff, &self.descending) == Ordering::Less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo)
    }

    fn add(
        &mut self,
        part: Part,
        watch: &Watch,
        session: &VortexSession,
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        self.waiting.push(part);
        let rows: usize = self.waiting.iter().map(|part| part.keys.len()).sum();
        let bytes: u64 = self.waiting.iter().map(|part| part.nbytes).sum();
        if self.held.is_none()
            || rows >= self.patience
            || (rows >= self.count && bytes > DECODED_BYTES)
            || bytes > self.max_bytes
        {
            self.settle(watch, session, ctx)?;
        }
        Ok(())
    }

    /// Sorts the rows that wait into those that are held.
    fn settle(
        &mut self,
        watch: &Watch,
        session: &VortexSession,
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        if !self.waiting.is_empty() {
            watch.check()?;
            let known = self.held.as_ref().map_or(0, |held| held.keys.len()) as u64;
            let mut parts: Vec<Part> = self.held.take().into_iter().collect();
            parts.append(&mut self.waiting);
            if parts.len() > 1 {
                let (keys_opt, chosen) = if parts.len() == 2 {
                    let chosen = merge_two_sorted(
                        &parts[0].keys,
                        &parts[1].keys,
                        &self.descending,
                        self.count,
                        ctx,
                    )?;
                    (None, chosen)
                } else {
                    let keys = join(parts.iter().map(|part| part.keys.clone()).collect())?;
                    let chosen = order(keys.clone(), &self.descending, self.count, ctx)?;
                    (Some(keys), chosen)
                };
                watch.check()?;
                if chosen.all_less_than(known) {
                    parts.truncate(1);
                } else {
                    let keys = match keys_opt {
                        Some(keys) => keys,
                        None => join(parts.iter().map(|part| part.keys.clone()).collect())?,
                    };
                    let idx = chosen.into_array();
                    let rows = join(parts.into_iter().map(|part| part.rows).collect())?;
                    parts = vec![Part::new(
                        pick_best(&keys, idx.clone(), self.max_bytes, session, ctx)?,
                        pick_best(&rows, idx, self.max_bytes, session, ctx)?,
                    )];
                }
            }
            self.held = parts.pop();
            self.cutoff = match &self.held {
                Some(held) if self.count > 0 && held.keys.len() == self.count => Some(Arc::new(
                    extract_cutoff(&held.keys, self.count - 1, &self.descending, ctx)?,
                )),
                _ => None,
            };
        }
        if self.nbytes() > self.max_bytes {
            return Err(atoms::resource_limit());
        }
        Ok(())
    }

    /// Adds the rows of a plan. Workers look for the best ones of each batch, and only those are
    /// put in order here.
    async fn scan(
        &mut self,
        plan: &Plan,
        file: &VortexFile,
        range: &Range<u64>,
        thresholds: Option<&Thresholds>,
        watch: &Arc<Watch>,
        session: &VortexSession,
    ) -> Result<(), Atom> {
        let ctx = &mut session.create_execution_ctx();
        let workers = tokio::runtime::Handle::current()
            .metrics()
            .num_workers()
            .max(1);
        // Fewer splits at a time give a cutoff sooner, but a remote file more round trips.
        let splits = (plan.take_splits().is_some() || self.by_number(plan)).then_some(workers);
        let (count, max_bytes) = (self.count, self.max_bytes);
        let descending: Arc<[bool]> = self.descending.as_slice().into();
        // The latest cutoff. Batches come in order, so it is always that of earlier rows.
        let cutoff = Arc::new(RwLock::new(self.cutoff.clone()));
        let latest = cutoff.clone();
        let mut parts = plan
            .stream_of(file, Some(range), false, splits)?
            .map(|batch| {
                let (watch, session) = (watch.clone(), session.clone());
                let (descending, latest) = (descending.clone(), latest.clone());
                async move {
                    let batch = batch.map_err(read_error)?;
                    tokio::spawn(async move {
                        watch.check()?;
                        let cutoff = latest
                            .read()
                            .unwrap_or_else(PoisonError::into_inner)
                            .clone();
                        let cutoff = cutoff.as_deref();
                        prefilter(batch, &descending, count, max_bytes, cutoff, &session)
                    })
                    .await
                    .map_err(|_| atoms::internal())?
                }
            })
            .buffered(workers);
        while let Some(part) = parts.next().await {
            watch.begin(Fault::SlowBatch)?;
            if let Some(part) = part? {
                let before = self.cutoff.clone();
                self.add_part(part, watch, session, ctx)?;
                if self.cutoff.as_ref().map(Arc::as_ptr) != before.as_ref().map(Arc::as_ptr) {
                    *cutoff.write().unwrap_or_else(PoisonError::into_inner) = self.cutoff.clone();
                    if let Some(thresholds) = thresholds
                        && let Some(bound) = self.bound(ctx)?
                    {
                        thresholds.improve(bound);
                    }
                }
            }
            if let Some(thresholds) = thresholds {
                thresholds.refresh();
            }
        }
        drop(parts);
        self.settle(watch, session, ctx)
    }

    /// The first key of the last of `count` rows that are held, unless it is null.
    fn bound(&self, ctx: &mut ExecutionCtx) -> Result<Option<Bound>, Atom> {
        let Some(held) = self.held.as_ref().filter(|_| self.cutoff.is_some()) else {
            return Ok(None);
        };
        let last = self.count - 1;
        let last = held.keys.slice(last..last + 1).map_err(read_error)?;
        let first = fields(last, ctx)?;
        let first = first.first().ok_or_else(atoms::internal)?;
        let column = Column::read(first.clone(), ctx)?;
        Ok(match cutoff_value(&column, self.descending[0]) {
            CutoffVal::Null => None,
            key => Some(Bound {
                key,
                scalar: first.execute_scalar(0, ctx).map_err(read_error)?,
                // Of rows with the same single key, the earlier ones win.
                strict: self.descending.len() == 1,
            }),
        })
    }

    /// Replaces the positions of the rows that are held by the rows.
    async fn read_rows(
        &mut self,
        fields: BoundExpression,
        file: &VortexFile,
        splits: Option<usize>,
        session: &VortexSession,
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        let Some(held) = &mut self.held else {
            return Ok(());
        };
        let positions = held.rows.clone().execute::<PrimitiveArray>(ctx);
        let positions = positions.map_err(read_error)?;
        let positions = positions.as_slice::<u64>();
        let mut order: Vec<usize> = (0..positions.len()).collect();
        order.sort_unstable_by_key(|&place| positions[place]);
        let sorted: Buffer<u64> = order.iter().map(|&place| positions[place]).collect();
        let limits = (positions.len() as u64, self.max_bytes);
        let (rows, _) = engine::rows_at(session, file, fields, sorted, limits, splits)
            .await
            .map_err(engine_error)?;
        if rows.len() != positions.len() {
            return Err(atoms::invalid_format());
        }
        let mut places = vec![0; order.len()];
        for (row, place) in order.into_iter().enumerate() {
            places[place] = row as u64;
        }
        let rows = pick_rows(&rows, row_indices(places), session)?;
        *held = Part::new(held.keys.clone(), rows);
        if self.nbytes() > self.max_bytes {
            return Err(atoms::resource_limit());
        }
        Ok(())
    }

    fn nbytes(&self) -> u64 {
        self.held
            .iter()
            .chain(&self.waiting)
            .map(|part| part.nbytes)
            .sum()
    }
}

fn join(parts: Vec<ArrayRef>) -> Result<ArrayRef, Atom> {
    let dtype = parts.first().ok_or_else(atoms::internal)?.dtype().clone();
    ChunkedArray::try_new(parts, dtype)
        .map(IntoArray::into_array)
        .map_err(read_error)
}

/// The best rows of one file, until they are merged with those of the others.
struct Leaders(Slot<Best>);

#[rustler::resource_impl]
impl Resource for Leaders {}

fn is_fixed_dtype(dtype: &DType) -> bool {
    match dtype {
        DType::Bool(_) | DType::Primitive(..) => true,
        DType::Extension(ext) => is_fixed_dtype(ext.storage_dtype()),
        _ => false,
    }
}

/// Finds the rows of a batch that can be among the best, in order. The batch holds a struct of
/// keys and the rows. `cutoff` holds the keys of a row that at least `count` earlier ones are as
/// good as.
fn prefilter(
    batch: ArrayRef,
    descending: &[bool],
    count: usize,
    max_bytes: u64,
    cutoff: Option<&Cutoff>,
    session: &VortexSession,
) -> Result<Option<Part>, Atom> {
    if batch.is_empty() || count == 0 {
        return Ok(None);
    }
    let mut ctx = session.create_execution_ctx();
    let mut parts = fields(batch, &mut ctx)?;
    let (Some(rows), Some(keys), None) = (parts.pop(), parts.pop(), parts.pop()) else {
        return Err(atoms::internal());
    };
    let columns = key_columns(keys.clone(), descending, &mut ctx)?;
    let first = match cutoff.filter(|_| keys.len() <= u32::MAX as usize) {
        None => order_columns(&columns, descending, count)?,
        Some(&Cutoff::Fixed { is_null, key }) => {
            let mut winners = collect_fixed_below_cutoff(&columns[0], descending[0], is_null, key);
            if winners.len() > count {
                winners.select_nth_unstable(count - 1);
                winners.truncate(count);
            }
            radix_sort_u64_u32(&mut winners);
            RowIndices::U32(winners.into_iter().map(|(_, row)| row).collect())
        }
        Some(cutoff) => {
            let mut winners: Vec<u32> = (0..keys.len() as u32)
                .filter(|&row| {
                    compare_row_to_cutoff(&columns, row as usize, cutoff, descending)
                        == Ordering::Less
                })
                .collect();
            tie_break_top(&mut winners, &columns, descending, count);
            RowIndices::U32(winners)
        }
    };
    drop(columns);
    if first.is_empty() {
        return Ok(None);
    }
    let first = first.into_array();
    let picked_keys = pick_best(&keys, first.clone(), max_bytes, session, &mut ctx)?;
    drop(keys);
    Ok(Some(Part::new(
        picked_keys,
        pick_best(&rows, first, max_bytes, session, &mut ctx)?,
    )))
}

/// The first key of a row that `count` others are as good as.
#[derive(Clone)]
struct Bound {
    key: CutoffVal,
    scalar: Scalar,
    /// Whether rows with the same first key lose too.
    strict: bool,
}

/// The best bound so far on the first key of the rows that are still wanted. As the filter of a
/// scan, it keeps blocks from being read whose statistics rule them out.
struct Threshold {
    descending: bool,
    bound: RwLock<Option<Bound>>,
    /// Counts the changes of `bound`.
    generation: AtomicU64,
}

impl Threshold {
    fn new(descending: bool) -> Self {
        Self {
            descending,
            bound: RwLock::new(None),
            generation: AtomicU64::new(0),
        }
    }

    fn bound(&self) -> Option<Bound> {
        self.bound
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Takes over `new` if it rules out more.
    fn improve(&self, new: Bound) {
        let mut bound = self.bound.write().unwrap_or_else(PoisonError::into_inner);
        let better = match &*bound {
            None => true,
            Some(old) => match compare_values(&new.key, &old.key, self.descending) {
                Some(Ordering::Less) => true,
                Some(Ordering::Equal) => new.strict && !old.strict,
                _ => false,
            },
        };
        if better {
            *bound = Some(new);
            self.generation.fetch_add(1, AtomicOrdering::Release);
        }
    }
}

/// Which of two values of a key comes first, or `None` for values of different types.
fn compare_values(a: &CutoffVal, b: &CutoffVal, descending: bool) -> Option<Ordering> {
    let order = match (a, b) {
        // These are flipped already.
        (CutoffVal::Fixed(a), CutoffVal::Fixed(b)) => return Some(a.cmp(b)),
        (CutoffVal::Wide(a), CutoffVal::Wide(b)) => a.cmp(b),
        (CutoffVal::Bytes(a), CutoffVal::Bytes(b)) => a.cmp(b),
        _ => return None,
    };
    Some(if descending { order.reverse() } else { order })
}

impl fmt::Debug for Threshold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for Threshold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("threshold")
    }
}

impl DynamicExpressionSource for Threshold {
    fn generation(&self) -> u64 {
        self.generation.load(AtomicOrdering::Acquire)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let Some(Bound { scalar, strict, .. }) = self.bound() else {
            return Ok(bound::lit(true));
        };
        let key = bound::get_item(
            input_field_name(0),
            BoundExpression::new_root(scope.clone()),
        );
        if !key.dtype().eq_ignore_nullability(scalar.dtype()) {
            return Ok(bound::lit(true));
        }
        let operator = match (self.descending, strict) {
            (true, true) => CompareOperator::Gt,
            (true, false) => CompareOperator::Gte,
            (false, true) => CompareOperator::Lt,
            (false, false) => CompareOperator::Lte,
        };
        // The order of `from_float`: one zero, and one NaN that comes last.
        let mode = CompareMode::new(FloatOrder::Canonical).for_dtype(scalar.dtype());
        Ok(bound::compare_with_mode(
            operator,
            mode,
            key,
            bound::lit(scalar),
        ))
    }
}

/// The threshold that all files of a dataset share. Files are read at the same time, so a bound
/// may come from a later file than the one that uses it, and equal rows of that one win.
struct Shared(Arc<Threshold>);

#[rustler::resource_impl]
impl Resource for Shared {}

#[rustler::nif]
fn top_shared(descending: bool) -> ResourceArc<Shared> {
    ResourceArc::new(Shared(Arc::new(Threshold::new(descending))))
}

struct Thresholds {
    own: Arc<Threshold>,
    shared: Arc<Threshold>,
}

impl Thresholds {
    fn improve(&self, bound: Bound) {
        self.shared.improve(Bound {
            strict: false,
            ..bound.clone()
        });
        self.own.improve(bound);
    }

    /// Keeps the rows whose first key is within the bound, whatever that is at the time.
    fn filter(&self, key: &BoundExpression) -> BoundExpression {
        let source: Arc<dyn DynamicExpressionSource> = self.own.clone();
        bound::dynamic_expression(source, [key.clone()])
    }

    /// Takes over what other files have found.
    fn refresh(&self) {
        if let Some(bound) = self.shared.bound() {
            self.own.improve(bound);
        }
    }
}

/// Sizes from which rows are left out. Smaller ones let tests do with small files.
#[derive(Clone, Copy)]
struct Sizes {
    /// Fewer rows are read without a filter, unless there is a bound already: most of them are
    /// being read before there is one.
    filtered: u64,
    /// The same for a remote file, where this has to save more time than it takes to wait for
    /// both ends and for the statistics.
    remote: u64,
    /// Rows at each end of a file that are read first to find a bound. Often the best rows are
    /// the first or the last ones.
    probe: u64,
}

const SIZES: Sizes = Sizes {
    filtered: 65_536,
    remote: 1 << 22,
    probe: 8_192,
};
const SMALL_SIZES: Sizes = Sizes {
    filtered: SIZES.filtered / 64,
    remote: SIZES.filtered / 64,
    probe: SIZES.probe / 64,
};

/// A file needs this many times the rows of both ends to read those first, and more if all rows
/// are compared by a single number, which is fast.
const PROBE_SHARE: u64 = 8;
const PROBE_SHARE_OF_NUMBERS: u64 = 32;

/// The first key of a plan of keys and rows, if rows can be left out by it: it is a column whose
/// values compare as they sort, and nothing in the plan can fail for a row, which would go
/// unnoticed.
fn threshold_key(plan: &Plan) -> Option<BoundExpression> {
    let [keys, rows] = plan.fields() else {
        return None;
    };
    let BoundExpression::Scalar { children, .. } = keys else {
        return None;
    };
    let first = children.first()?;
    let comparable = match first.dtype() {
        DType::Bool(_)
        | DType::Primitive(..)
        | DType::Decimal(..)
        | DType::Utf8(_)
        | DType::Binary(_) => true,
        DType::Extension(ext) => ext.metadata_opt::<AnyTemporal>().is_some(),
        _ => false,
    };
    let safe = cannot_fail(keys) && cannot_fail(rows) && plan.filter().is_none_or(cannot_fail);
    let column = match first {
        BoundExpression::Scalar { children, .. } if adds_nulls(first) => &children[0],
        _ => first,
    };
    (comparable && safe && !column.is_root() && only_columns(column)).then(|| first.clone())
}

/// Whether an expression has a value for every row, whatever its columns hold.
fn cannot_fail(expression: &BoundExpression) -> bool {
    match expression {
        BoundExpression::Root { .. } => true,
        BoundExpression::Scalar {
            scalar_fn,
            children,
            ..
        } => {
            (scalar_fn.signature().is_infallible() || adds_nulls(expression))
                && children.iter().all(cannot_fail)
        }
    }
}

/// Whether an expression only casts to the same type with nulls, as datasets do.
fn adds_nulls(expression: &BoundExpression) -> bool {
    expression.is::<Cast>() && *expression.dtype() == expression.child(0).dtype().as_nullable()
}

/// Looks for the best rows at both ends of the file, which give a first threshold.
async fn probe(
    plan: &Plan,
    key: &BoundExpression,
    file: &VortexFile,
    best: &Best,
    (thresholds, size): (&Thresholds, u64),
    watch: &Arc<Watch>,
    session: &VortexSession,
) -> Result<(), Atom> {
    let rows = plan.rows(file);
    let size = size.max((best.count as u64).saturating_mul(2));
    let share = if best.by_number(plan) {
        PROBE_SHARE_OF_NUMBERS
    } else {
        PROBE_SHARE
    };
    if rows.end - rows.start < size.saturating_mul(2 * share) {
        return Ok(());
    }
    let positions = row_idx()
        .bind(file.dtype())
        .map_err(|_| atoms::internal())?;
    let keys = bound::pack([("0", key.clone())], Nullability::NonNullable);
    let plan = plan.with_fields(vec![keys, positions]);
    let end = async |range: Range<u64>| {
        let mut end = Best::new(
            plan.dtype(),
            best.count,
            vec![best.descending[0]],
            best.max_bytes,
        )?;
        end.scan(&plan, file, &range, None, watch, session).await?;
        Ok(end)
    };
    let found = futures::try_join!(
        end(rows.start..rows.start + size),
        end(rows.end - size..rows.end)
    );
    let found = found.and_then(|(mut first, last)| {
        let mut ctx = session.create_execution_ctx();
        first.merge(last, watch, session, &mut ctx)?;
        first.settle(watch, session, &mut ctx)?;
        first.bound(&mut ctx)
    });
    match found {
        // Rows with other columns may still tie.
        Ok(Some(bound)) => thresholds.improve(Bound {
            strict: false,
            ..bound
        }),
        Ok(None) => {}
        // Keys that are worse than those of the result may take more memory.
        Err(error) if error == atoms::resource_limit() => {}
        Err(error) => return Err(error),
    }
    Ok(())
}

/// Adds the rows of a plan to `best`, except for blocks that a bound on the first key rules out.
async fn scan_filtered(
    best: &mut Best,
    plan: &Plan,
    key: &BoundExpression,
    file: &VortexFile,
    (thresholds, sizes): (&Thresholds, Sizes),
    watch: &Arc<Watch>,
    session: &VortexSession,
) -> Result<(), Atom> {
    let rows = plan.rows(file);
    // These scans share the statistics that they read.
    let file = file.clone().with_caching();
    let filter = thresholds.filter(key);
    let filtered = plan.narrowed(filter.clone());
    // Workers check a single number faster than a filter does, so that one has to leave out
    // blocks. For other keys, it saves decoding those of the rows that it leaves out.
    let by_number = best.by_number(plan);
    let ends = if by_number { plan } else { &filtered };
    let probed = (thresholds, sizes.probe);
    probe(ends, key, &file, best, probed, watch, session).await?;
    let useful = !by_number
        || (thresholds.own.bound().is_some() && rules_out_half(&filter, &file, &rows).await?);
    let plan = if useful { &filtered } else { plan };
    best.scan(plan, &file, &rows, Some(thresholds), watch, session)
        .await
}

/// Whether the statistics of the file rule out `filter` for at least half of `rows`.
async fn rules_out_half(
    filter: &BoundExpression,
    file: &VortexFile,
    rows: &Range<u64>,
) -> Result<bool, Atom> {
    /// Bounds the size of a mask.
    const STEP: usize = 1 << 24;
    let reader = file.layout_reader().map_err(read_error)?;
    let mut left = 0;
    for start in rows.clone().step_by(STEP) {
        let range = start..rows.end.min(start + STEP as u64);
        let all = Mask::new_true((range.end - range.start) as usize);
        let kept = reader
            .pruning_evaluation(&range, filter, all)
            .map_err(read_error)?;
        left += kept.await.map_err(read_error)?.true_count() as u64;
    }
    Ok(left <= (rows.end - rows.start) / 2)
}

/// Files with fewer rows are read at once: few of them can be left out.
const LATE_ROWS: u64 = 32_768;
/// Rows of the file for each wanted one from which they are read last.
const LATE_ROWS_PER_WANTED: u64 = 64;
/// Columns of numbers from which rows are read last. One of text or nested values is enough.
const LATE_COLUMNS: usize = 4;

/// Splits a plan of keys and rows into one of keys and positions, and the fields to read of the
/// rows that are found. Returns `None` if that would not help. Rows with computed fields are not
/// split either: they may fail for a row that is not among the first.
fn read_late(
    plan: &Plan,
    file: &VortexFile,
    count: usize,
) -> Option<(ResourceArc<Plan>, BoundExpression)> {
    let [keys, rows] = plan.fields() else {
        return None;
    };
    let wanted = (count as u64).saturating_mul(LATE_ROWS_PER_WANTED);
    if count == 0 || file.row_count() < wanted.max(LATE_ROWS) || !only_columns(rows) {
        return None;
    }
    let mut read = HashSet::new();
    let mut all = columns_of(keys, &mut read);
    if let Some(filter) = plan.filter() {
        all |= columns_of(filter, &mut read);
    }
    let mut more = HashSet::new();
    let whole = columns_of(rows, &mut more);
    // Another pass over the file only pays off if it leaves out enough to read.
    let columns = file.dtype().as_struct_fields_opt()?;
    let columns = columns.names().iter().zip(columns.fields());
    let left_out: usize = columns
        .filter(|(name, _)| {
            let name: &str = name.as_ref();
            !read.contains(name) && (whole || more.contains(name))
        })
        .map(|(_, dtype)| {
            if is_fixed_dtype(&dtype) {
                1
            } else {
                LATE_COLUMNS
            }
        })
        .sum();
    if all || left_out < LATE_COLUMNS {
        return None;
    }
    let positions = row_idx().bind(file.dtype()).ok()?;
    Some((
        plan.with_fields(vec![keys.clone(), positions]),
        rows.clone(),
    ))
}

/// Whether an expression only selects columns, or fields of them.
fn only_columns(expression: &BoundExpression) -> bool {
    match expression {
        BoundExpression::Root { .. } => true,
        BoundExpression::Scalar {
            scalar_fn,
            children,
            ..
        } => {
            (scalar_fn.is::<GetItem>() || scalar_fn.is::<Pack>())
                && children.iter().all(only_columns)
        }
    }
}

/// Collects the columns of the file that an expression reads. Returns whether it reads all.
fn columns_of(expression: &BoundExpression, columns: &mut HashSet<String>) -> bool {
    let BoundExpression::Scalar {
        scalar_fn,
        children,
        ..
    } = expression
    else {
        return true;
    };
    if let Some(name) = scalar_fn.as_opt::<GetItem>()
        && matches!(children.as_slice(), [BoundExpression::Root { .. }])
    {
        columns.insert(name.to_string());
        return false;
    }
    let mut all = false;
    for child in children.iter() {
        all |= columns_of(child, columns);
    }
    all
}

/// Finds the first `count` rows of a plan in the order of its keys. The projection holds a
/// struct of keys and the rows. The files of a dataset get the same `shared`.
#[rustler::nif]
fn scan_top(
    env: Env,
    plan: ResourceArc<Plan>,
    (count, max_bytes): (usize, u64),
    descending: Vec<bool>,
    shared: Option<ResourceArc<Shared>>,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let lease = plan.lease()?;
    let remote = plan.take_splits().is_none();
    let sizes = if hooks::fault(Fault::SmallTop) {
        SMALL_SIZES
    } else {
        SIZES
    };
    let first = *descending.first().ok_or_else(atoms::internal)?;
    let shared = shared.map_or_else(
        || Arc::new(Threshold::new(first)),
        |shared| shared.0.clone(),
    );
    let thresholds = Thresholds {
        own: Arc::new(Threshold::new(first)),
        shared,
    };
    let key = threshold_key(&plan).map(|key| (key, thresholds));
    let mut best = Best::new(plan.dtype(), count, descending, max_bytes)?;
    let (plan, late) = match read_late(&plan, &lease, count) {
        Some((plan, rows)) => (plan, Some(rows)),
        None => (plan, None),
    };
    request::submit_watched(env, owner, timeout, |watch| async move {
        let watch = Arc::new(watch);
        let session = lease.session();
        let mut ctx = session.create_execution_ctx();
        let rows = plan.rows(&lease);
        let size = rows.end - rows.start;
        let bounded = key.as_ref().is_some_and(|(_, thresholds)| {
            thresholds.refresh();
            thresholds.own.bound().is_some()
        });
        // The footer is known already, so this reads nothing.
        if bounded
            && let Some((key, thresholds)) = &key
            && lease
                .can_prune_bound(&thresholds.filter(key))
                .map_err(read_error)?
        {
            return Ok(ResourceArc::new(Leaders(Slot::new(best, 0))));
        }
        let enough = if remote {
            size >= sizes.remote
        } else {
            // The statistics of one block say no more than those of the file.
            size >= sizes.filtered || (bounded && size > sizes.probe)
        };
        match &key {
            Some((key, thresholds)) if enough => {
                let bound = (thresholds, sizes);
                scan_filtered(&mut best, &plan, key, &lease, bound, &watch, session).await?;
            }
            _ => {
                let publish = key.as_ref().map(|(_, thresholds)| thresholds);
                best.scan(&plan, &lease, &rows, publish, &watch, session)
                    .await?;
            }
        }
        if let Some(rows) = late {
            watch.check()?;
            best.read_rows(rows, &lease, plan.take_splits(), session, &mut ctx)
                .await?;
        }
        let bytes = best.nbytes();
        Ok(ResourceArc::new(Leaders(Slot::new(best, bytes))))
    })
}

/// Adds the best rows of a later part of the data to `into`. The later part is used up. Files
/// with fewer rows than wanted only have a bound together, which `shared` gets here.
#[rustler::nif(schedule = "DirtyCpu")]
fn top_merge(
    into: ResourceArc<Leaders>,
    part: ResourceArc<Leaders>,
    shared: ResourceArc<Shared>,
    left: Option<u64>,
) -> Result<Atom, Atom> {
    caught(|| {
        let watch = Watch::new(left);
        watch.begin(Fault::SlowMerge)?;
        let session = &request::executor()?.session;
        let mut ctx = session.create_execution_ctx();
        let later = part.0.take()?;
        into.0.update(Best::nbytes, |best| {
            let before = best.cutoff.clone();
            best.merge(later, &watch, session, &mut ctx)?;
            if best.cutoff.as_ref().map(Arc::as_ptr) != before.as_ref().map(Arc::as_ptr)
                && let Some(bound) = best.bound(&mut ctx)?
            {
                shared.0.improve(Bound {
                    strict: false,
                    ..bound
                });
            }
            Ok(())
        })?;
        Ok(atoms::ok())
    })
}

/// Returns the best rows in order, without their keys.
#[rustler::nif(schedule = "DirtyCpu")]
fn top_finish(env: Env<'_>, part: ResourceArc<Leaders>, left: Option<u64>) -> Term<'_> {
    guarded(env, || finish(&part, &Watch::new(left)))
}

fn finish(part: &Leaders, watch: &Watch) -> Result<EncodedArray, Atom> {
    watch.begin(Fault::SlowFinish)?;
    let session = &request::executor()?.session;
    let mut best = part.0.take()?;
    best.settle(watch, session, &mut session.create_execution_ctx())?;
    let rows = match best.held {
        None => Canonical::empty(&best.dtype).into_array(),
        Some(held) => held.rows,
    };
    Ok(EncodedArray::new(rows))
}
