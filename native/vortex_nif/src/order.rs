//! Sorting, and the first rows of a query in an order.

use std::cmp::Ordering;

use arrow_buffer::i256;
use futures::StreamExt;
use hashbrown::HashMap;
use rustler::{Atom, Env, LocalPid, Resource, ResourceArc, Term};
use vortex::array::arrays::{ChunkedArray, PrimitiveArray};
use vortex::array::validity::Validity;
use vortex::array::{
    ArrayRef, Canonical, ExecutionCtx, IntoArray, VortexSessionExecute,
    match_each_decimal_value_type, match_each_signed_integer_ptype,
    match_each_unsigned_integer_ptype,
};
use vortex::buffer::Buffer;
use vortex::dtype::half::f16;
use vortex::dtype::{DType, PType};
use vortex::mask::Mask;
use vortex::scalar::DecimalValue;
use vortex::session::VortexSession;

use crate::compact::{compact, compact_sparse};
use crate::group::{Cells, Column, Slot, WIDE, fields, from_decimal, from_float, from_signed};
use crate::hooks::Fault;
use crate::local::read_error;
use crate::request::{self, Watch, caught, guarded};
use crate::scan::Plan;
use crate::{Array, EncodedArray, atoms};

const RADIX_THRESHOLD: usize = 64;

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
/// keep their order.
#[rustler::nif(schedule = "DirtyCpu")]
fn array_sort<'a>(
    env: Env<'a>,
    array: ResourceArc<Array>,
    keys: ResourceArc<Array>,
    descending: Vec<bool>,
    left: Option<u64>,
) -> Term<'a> {
    guarded(env, || {
        sort(&array.0, keys.0.clone(), &descending, &Watch::new(left)).map(EncodedArray::new)
    })
}

fn sort(
    array: &ArrayRef,
    keys: ArrayRef,
    descending: &[bool],
    watch: &Watch,
) -> Result<ArrayRef, Atom> {
    watch.begin(Fault::SlowSort)?;
    let session = &request::executor()?.session;
    let mut ctx = session.create_execution_ctx();
    if keys.len() != array.len() {
        return Err(atoms::internal());
    }
    let rows = order(keys, descending, array.len(), &mut ctx)?;
    watch.check()?;
    pick_rows(array, rows.into_array(), session)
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

/// Sorts `slice` in-place by `(key, row)` ascending using American Flag MSD radix sort on the
/// 8 bytes of `key` (byte 7 down to byte 0), falling back to `sort_unstable` for buckets `<= 64`
/// or when all key bytes match (tie-breaking by `row`). Uses 0 bytes of heap scratch memory and
/// ~3 KiB of stack per recursion level (max depth 8 = 24 KiB).
fn radix_sort_u64_u32(slice: &mut [(u64, u32)]) {
    if slice.len() <= RADIX_THRESHOLD {
        slice.sort_unstable();
        return;
    }
    msd_radix_pass(slice, 56);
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
            msd_radix_pass(slice, shift - 8);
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
            msd_radix_pass(bucket, shift - 8);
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
fn positions_u32<'a>(rows: usize, valid: &Mask, get: impl Fn(usize) -> &'a [u8]) -> Vec<u32> {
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

/// Builds `(encoded_key, row)` for valid rows and `nulls` for null rows of any column type.
fn extract_primary_u32(
    column: &Column,
    descending: bool,
    need_nulls: bool,
) -> (Vec<(u64, u32)>, Vec<u32>) {
    let rows = column.valid.len();
    let valid_count = column.valid.true_count();
    let mut valid_out = Vec::with_capacity(valid_count);
    let mut nulls = if need_nulls {
        Vec::with_capacity(rows - valid_count)
    } else {
        Vec::new()
    };
    if valid_count == 0 {
        if need_nulls {
            nulls.extend(0..rows as u32);
        }
        return (valid_out, nulls);
    }
    if column.cells.is_fixed() {
        fill_fixed_entries(
            column,
            descending,
            &mut valid_out,
            need_nulls.then_some(&mut nulls),
        );
        return (valid_out, nulls);
    }
    let flip = if descending { u64::MAX } else { 0 };
    let all = column.valid.all_true();
    match &column.cells {
        Cells::Bytes(strings) => {
            let pos = positions_u32(rows, &column.valid, |r| strings.get(r));
            if all {
                valid_out.extend(
                    pos.into_iter()
                        .enumerate()
                        .map(|(r, p)| (u64::from(p) ^ flip, r as u32)),
                );
            } else {
                for (r, p) in pos.into_iter().enumerate() {
                    if column.valid.value(r) {
                        valid_out.push((u64::from(p) ^ flip, r as u32));
                    } else if need_nulls {
                        nulls.push(r as u32);
                    }
                }
            }
        }
        Cells::Uuid(bytes) => {
            let raw = bytes.as_slice::<u8>();
            let pos = positions_u32(rows, &column.valid, |r| &raw[r * 16..r * 16 + 16]);
            if all {
                valid_out.extend(
                    pos.into_iter()
                        .enumerate()
                        .map(|(r, p)| (u64::from(p) ^ flip, r as u32)),
                );
            } else {
                for (r, p) in pos.into_iter().enumerate() {
                    if column.valid.value(r) {
                        valid_out.push((u64::from(p) ^ flip, r as u32));
                    } else if need_nulls {
                        nulls.push(r as u32);
                    }
                }
            }
        }
        Cells::Decimal(dec) => {
            // Narrow decimals fit directly in i64 without dictionary ranking!
            match dec.values_type() {
                vortex::dtype::DecimalType::I8 => {
                    let buf = dec.buffer::<i8>();
                    let slice = buf.as_slice();
                    for r in 0..rows {
                        if all || column.valid.value(r) {
                            valid_out.push((from_signed(i64::from(slice[r])) ^ flip, r as u32));
                        } else if need_nulls {
                            nulls.push(r as u32);
                        }
                    }
                }
                vortex::dtype::DecimalType::I16 => {
                    let buf = dec.buffer::<i16>();
                    let slice = buf.as_slice();
                    for r in 0..rows {
                        if all || column.valid.value(r) {
                            valid_out.push((from_signed(i64::from(slice[r])) ^ flip, r as u32));
                        } else if need_nulls {
                            nulls.push(r as u32);
                        }
                    }
                }
                vortex::dtype::DecimalType::I32 => {
                    let buf = dec.buffer::<i32>();
                    let slice = buf.as_slice();
                    for r in 0..rows {
                        if all || column.valid.value(r) {
                            valid_out.push((from_signed(i64::from(slice[r])) ^ flip, r as u32));
                        } else if need_nulls {
                            nulls.push(r as u32);
                        }
                    }
                }
                vortex::dtype::DecimalType::I64 => {
                    let buf = dec.buffer::<i64>();
                    let slice = buf.as_slice();
                    for r in 0..rows {
                        if all || column.valid.value(r) {
                            valid_out.push((from_signed(slice[r]) ^ flip, r as u32));
                        } else if need_nulls {
                            nulls.push(r as u32);
                        }
                    }
                }
                _ => {
                    // I128 / I256: rank distinct values via sorted entries.
                    let wide: Vec<[u8; WIDE]> =
                        match_each_decimal_value_type!(dec.values_type(), |T| {
                            dec.buffer::<T>()
                                .as_slice()
                                .iter()
                                .map(|&v| {
                                    let w = DecimalValue::from(v)
                                        .cast::<vortex::dtype::i256>()
                                        .map(i256::from)
                                        .unwrap_or(i256::ZERO);
                                    from_decimal(w)
                                })
                                .collect()
                        });
                    let pos = positions_u32(rows, &column.valid, |r| wide[r].as_slice());
                    for (r, p) in pos.into_iter().enumerate() {
                        if all || column.valid.value(r) {
                            valid_out.push((u64::from(p) ^ flip, r as u32));
                        } else if need_nulls {
                            nulls.push(r as u32);
                        }
                    }
                }
            }
        }
        Cells::Bool(_) | Cells::Primitive(_) => unreachable!(),
    }
    (valid_out, nulls)
}

/// Compares two rows of one column with nulls last in both directions.
#[inline]
fn cmp_col_rows(col: &Column, a: usize, b: usize, descending: bool) -> Ordering {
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
    let col = &cols[0];
    let d = desc[0];
    if run.len() > RADIX_THRESHOLD && col.cells.is_fixed() {
        let flip = if d { u64::MAX } else { 0 };
        let mut valid = Vec::with_capacity(run.len());
        let mut nulls = Vec::new();
        for &r in run.iter() {
            if col.valid.value(r as usize) {
                valid.push((col.cells.fixed_at(r as usize) ^ flip, r));
            } else {
                nulls.push(r);
            }
        }
        radix_sort_u64_u32(&mut valid);
        let valid_len = valid.len();
        for (dst, &(_, r)) in run[..valid_len].iter_mut().zip(&valid) {
            *dst = r;
        }
        run[valid_len..].copy_from_slice(&nulls);
        if cols.len() > 1 {
            let mut i = 0;
            while i < valid_len {
                let key = valid[i].0;
                let mut j = i + 1;
                while j < valid_len && valid[j].0 == key {
                    j += 1;
                }
                if j - i > 1 {
                    tie_break_all(&mut run[i..j], &cols[1..], &desc[1..]);
                }
                i = j;
            }
            if nulls.len() > 1 {
                tie_break_all(&mut run[valid_len..], &cols[1..], &desc[1..]);
            }
        } else if nulls.len() > 1 {
            run[valid_len..].sort_unstable();
        }
        return;
    }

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
    let key_arrays = fields(keys, ctx)?;
    if key_arrays.is_empty() || key_arrays.len() != descending.len() {
        return Err(atoms::internal());
    }
    let rows = key_arrays[0].len();
    let count = count.min(rows);
    if count == 0 {
        return Ok(RowIndices::U32(Vec::new()));
    }
    let columns: Vec<Column> = key_arrays
        .into_iter()
        .map(|k| Column::read(k, ctx))
        .collect::<Result<_, _>>()?;

    if rows > u32::MAX as usize {
        return order_u64(&columns, descending, count);
    }

    // Single-key fast path (in-place MSD radix sort, zero copy, nulls partitioned to tail).
    if columns.len() == 1 {
        let col = &columns[0];
        let valid_count = col.valid.true_count();
        if valid_count == 0 {
            return Ok(RowIndices::U32((0..count as u32).collect()));
        }
        let need_nulls = count > valid_count;
        let (mut valid_entries, nulls) = extract_primary_u32(col, descending[0], need_nulls);
        if count < valid_entries.len() {
            valid_entries.select_nth_unstable(count - 1);
            valid_entries.truncate(count);
        }
        radix_sort_u64_u32(&mut valid_entries);
        let mut out = Vec::with_capacity(count);
        out.extend(valid_entries.into_iter().map(|(_, r)| r));
        if need_nulls {
            let take_nulls = count - out.len();
            out.extend_from_slice(&nulls[..take_nulls]);
        }
        return Ok(RowIndices::U32(out));
    }

    // Multi-key path: sort by primary key first, then tie-break only contiguous equal-key runs.
    let primary = &columns[0];
    let valid_count = primary.valid.true_count();
    let need_nulls = count > valid_count;
    let (mut valid_entries, mut nulls) = extract_primary_u32(primary, descending[0], need_nulls);

    if count < rows {
        if count <= valid_entries.len() {
            valid_entries.select_nth_unstable_by_key(count - 1, |&(k, _)| k);
            let cut_key = valid_entries[count - 1].0;
            let mut strict = Vec::new();
            let mut tied = Vec::new();
            for &(k, r) in &valid_entries {
                match k.cmp(&cut_key) {
                    Ordering::Less => strict.push((k, r)),
                    Ordering::Equal => tied.push(r),
                    Ordering::Greater => {}
                }
            }
            radix_sort_u64_u32(&mut strict);
            let mut out = Vec::with_capacity(count);
            let mut i = 0;
            while i < strict.len() {
                let key = strict[i].0;
                let start = out.len();
                while i < strict.len() && strict[i].0 == key {
                    out.push(strict[i].1);
                    i += 1;
                }
                if out.len() - start > 1 {
                    tie_break_all(&mut out[start..], &columns[1..], &descending[1..]);
                }
            }
            let need = count - out.len();
            if need > 0 {
                tie_break_top(&mut tied, &columns[1..], &descending[1..], need);
                out.extend_from_slice(&tied);
            }
            return Ok(RowIndices::U32(out));
        }

        // All valid entries win, plus `count - valid_entries.len()` from nulls.
        radix_sort_u64_u32(&mut valid_entries);
        let mut out = Vec::with_capacity(count);
        let mut i = 0;
        while i < valid_entries.len() {
            let key = valid_entries[i].0;
            let start = out.len();
            while i < valid_entries.len() && valid_entries[i].0 == key {
                out.push(valid_entries[i].1);
                i += 1;
            }
            if out.len() - start > 1 {
                tie_break_all(&mut out[start..], &columns[1..], &descending[1..]);
            }
        }
        let need = count - out.len();
        if need > 0 {
            tie_break_top(&mut nulls, &columns[1..], &descending[1..], need);
            out.extend_from_slice(&nulls);
        }
        return Ok(RowIndices::U32(out));
    }

    // Full multi-key sort (`count == rows`).
    radix_sort_u64_u32(&mut valid_entries);
    let mut out = Vec::with_capacity(rows);
    let mut i = 0;
    while i < valid_entries.len() {
        let key = valid_entries[i].0;
        let start = out.len();
        while i < valid_entries.len() && valid_entries[i].0 == key {
            out.push(valid_entries[i].1);
            i += 1;
        }
        if out.len() - start > 1 {
            tie_break_all(&mut out[start..], &columns[1..], &descending[1..]);
        }
    }
    let valid_end = out.len();
    out.extend_from_slice(&nulls);
    if nulls.len() > 1 {
        tie_break_all(&mut out[valid_end..], &columns[1..], &descending[1..]);
    }
    Ok(RowIndices::U32(out))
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

/// Cached cutoff value from `held.keys[count - 1]` for O(log N) `wanted()` and O(N) pre-filtering.
enum Cutoff {
    Fixed { is_null: bool, key: u64 },
    Multi(Vec<CutoffVal>),
}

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
        .map(|(col, &desc)| {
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
        })
        .collect();
    Ok(Cutoff::Multi(vals))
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
    cutoff: Option<Cutoff>,
    /// Later parts, each in order.
    waiting: Vec<Part>,
}

struct Part {
    keys: ArrayRef,
    rows: ArrayRef,
}

impl Part {
    fn nbytes(&self) -> u64 {
        self.keys.nbytes() + self.rows.nbytes()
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
        })
    }

    /// Adds a batch that holds a struct of keys and the rows.
    fn update(
        &mut self,
        batch: ArrayRef,
        watch: &Watch,
        session: &VortexSession,
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        if batch.is_empty() || self.count == 0 {
            return Ok(());
        }
        let parts = fields(batch, ctx)?;
        let [keys, rows] = parts.as_slice() else {
            return Err(atoms::internal());
        };
        let batch_len = keys.len();

        // Pre-filter against the cached cutoff once `held` has reached `count` rows, so losing
        // batches and losing rows are never sorted or materialized.
        if self.cutoff.is_some() && batch_len <= u32::MAX as usize {
            let winning_idx = match self.cutoff.as_ref().ok_or_else(atoms::internal)? {
                Cutoff::Fixed { is_null, key } => {
                    let key_cols = fields(keys.clone(), ctx)?;
                    let [key_arr] = key_cols.as_slice() else {
                        return Err(atoms::internal());
                    };
                    let col = Column::read(key_arr.clone(), ctx)?;
                    let mut winners =
                        collect_fixed_below_cutoff(&col, self.descending[0], *is_null, *key);
                    if winners.is_empty() {
                        None
                    } else {
                        if winners.len() > self.count {
                            winners.select_nth_unstable(self.count - 1);
                            winners.truncate(self.count);
                        }
                        radix_sort_u64_u32(&mut winners);
                        Some(row_indices_u32(
                            winners.into_iter().map(|(_, r)| r).collect(),
                        ))
                    }
                }
                cutoff @ Cutoff::Multi(_) => {
                    let key_arrays = fields(keys.clone(), ctx)?;
                    if key_arrays.len() != self.descending.len() {
                        return Err(atoms::internal());
                    }
                    let cols: Vec<Column> = key_arrays
                        .into_iter()
                        .map(|k| Column::read(k, ctx))
                        .collect::<Result<_, _>>()?;
                    let mut winners = Vec::new();
                    for r in 0..batch_len {
                        if compare_row_to_cutoff(&cols, r, cutoff, &self.descending)
                            == Ordering::Less
                        {
                            winners.push(r as u32);
                        }
                    }
                    if winners.is_empty() {
                        None
                    } else {
                        tie_break_top(&mut winners, &cols, &self.descending, self.count);
                        Some(row_indices_u32(winners))
                    }
                }
            };
            if let Some(idx) = winning_idx {
                let keys = pick_rows(keys, idx.clone(), session)?;
                let rows = pick_rows(rows, idx, session)?;
                self.add(Part { keys, rows }, watch, session, ctx)?;
            }
            return Ok(());
        }

        let first = order(keys.clone(), &self.descending, self.count, ctx)?;
        if first.is_empty() {
            return Ok(());
        }
        let idx = first.into_array();
        let mut keys_picked = pick_rows(keys, idx.clone(), session)?;
        let wanted = self.wanted(&keys_picked, ctx)?;
        if wanted > 0 {
            let idx = if wanted < keys_picked.len() {
                keys_picked = keys_picked.slice(0..wanted).map_err(read_error)?;
                idx.slice(0..wanted).map_err(read_error)?
            } else {
                idx
            };
            let rows = pick_rows(rows, idx, session)?;
            self.add(
                Part {
                    keys: keys_picked,
                    rows,
                },
                watch,
                session,
                ctx,
            )?;
        }
        Ok(())
    }

    /// Adds the best rows of a later part of the data.
    fn merge(
        &mut self,
        other: Self,
        watch: &Watch,
        session: &VortexSession,
        ctx: &mut ExecutionCtx,
    ) -> Result<(), Atom> {
        for part in other.held.into_iter().chain(other.waiting) {
            let wanted = self.wanted(&part.keys, ctx)?;
            if wanted == 0 {
                continue;
            }
            let waiting_rows: usize =
                self.waiting.iter().map(|p| p.keys.len()).sum::<usize>() + wanted;
            let will_settle = self.held.is_none() || waiting_rows >= self.count;
            let part = if wanted < part.keys.len() {
                if will_settle {
                    // `settle` runs immediately and compacts the surviving rows, so avoid an
                    // extra copy of the slice right before settling.
                    Part {
                        keys: part.keys.slice(0..wanted).map_err(read_error)?,
                        rows: part.rows.slice(0..wanted).map_err(read_error)?,
                    }
                } else {
                    // A copy, because a slice kept in `waiting` would pin the whole part.
                    let first = |array: &ArrayRef, ctx: &mut ExecutionCtx| {
                        array
                            .slice(0..wanted)
                            .and_then(|array| compact(array, ctx))
                            .map_err(read_error)
                    };
                    Part {
                        keys: first(&part.keys, ctx)?,
                        rows: first(&part.rows, ctx)?,
                    }
                }
            } else {
                part
            };
            self.add(part, watch, session, ctx)?;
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
        let bytes: u64 = self.waiting.iter().map(Part::nbytes).sum();
        if self.held.is_none() || rows >= self.count || bytes > self.max_bytes {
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
                let keys = join(parts.iter().map(|part| part.keys.clone()).collect())?;
                let chosen = order(keys.clone(), &self.descending, self.count, ctx)?;
                watch.check()?;
                if chosen.all_less_than(known) {
                    parts.truncate(1);
                } else {
                    let idx = chosen.into_array();
                    let rows = join(parts.into_iter().map(|part| part.rows).collect())?;
                    parts = vec![Part {
                        keys: pick_rows(&keys, idx.clone(), session)?,
                        rows: pick_rows(&rows, idx, session)?,
                    }];
                }
            }
            self.held = parts.pop();
            self.cutoff = match &self.held {
                Some(held) if self.count > 0 && held.keys.len() == self.count => Some(
                    extract_cutoff(&held.keys, self.count - 1, &self.descending, ctx)?,
                ),
                _ => None,
            };
        }
        if self.nbytes() > self.max_bytes {
            return Err(atoms::resource_limit());
        }
        Ok(())
    }

    fn nbytes(&self) -> u64 {
        self.held
            .iter()
            .chain(&self.waiting)
            .map(Part::nbytes)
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

/// Finds the first `count` rows of a plan in the order of its keys. The projection holds a
/// struct of keys and the rows.
#[rustler::nif]
fn scan_top(
    env: Env,
    plan: ResourceArc<Plan>,
    count: usize,
    descending: Vec<bool>,
    max_bytes: u64,
    owner: LocalPid,
    timeout: u64,
) -> Result<ResourceArc<request::Job>, Atom> {
    let lease = plan.lease()?;
    let mut best = Best::new(plan.dtype(), count, descending, max_bytes)?;
    request::submit_watched(env, owner, timeout, |watch| async move {
        let session = lease.session();
        let mut ctx = session.create_execution_ctx();
        let mut stream = plan.stream(&lease, false, None)?;
        while let Some(batch) = stream.next().await {
            watch.begin(Fault::SlowBatch)?;
            best.update(batch.map_err(read_error)?, &watch, session, &mut ctx)?;
        }
        best.settle(&watch, session, &mut ctx)?;
        let bytes = best.nbytes();
        Ok(ResourceArc::new(Leaders(Slot::new(best, bytes))))
    })
}

/// Adds the best rows of a later part of the data to `into`. The later part is used up.
#[rustler::nif(schedule = "DirtyCpu")]
fn top_merge(
    into: ResourceArc<Leaders>,
    part: ResourceArc<Leaders>,
    left: Option<u64>,
) -> Result<Atom, Atom> {
    caught(|| {
        let watch = Watch::new(left);
        watch.begin(Fault::SlowMerge)?;
        let session = &request::executor()?.session;
        let mut ctx = session.create_execution_ctx();
        let later = part.0.take()?;
        into.0.update(Best::nbytes, |best| {
            best.merge(later, &watch, session, &mut ctx)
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
